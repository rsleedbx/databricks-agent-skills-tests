"""The synthetic producer's settings end to end on a local Spark, the real SQL: round_sql's events, ZerobusLog into a
change log, read back through CdcLog (its position kind, its watermark) and each key's newest change taken, against
synth_sql.expected_sql at the state a reader up to the complete position holds (Landing.complete_sql). Each setting
balanced (the default) and skewed: every position kind, a round landed in part (head), replays, a transaction across
tables, hot keys, before images. Skipped without pyspark and Java.

    python3 -m unittest skills/lfc-change-source/tests/test_synth_settings.py
"""
import os
import sys
import unittest
from dataclasses import replace

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from lfc_change_source import synth_sql  # noqa: E402
from lfc_change_source.cdc_log import SEQUENCES, CdcLog  # noqa: E402
from lfc_change_source.contract import DELETE, OP, SEQ, Position  # noqa: E402
from lfc_change_source.synth_source import Landing, SynthSource, ZerobusLog  # noqa: E402
from test_synth_landing import spark  # noqa: E402

COLS = [{"name": "id", "type": "long", "primary_key": True}, {"name": "v", "type": "varchar"}]
SOURCES = ["mssql1.tpce.tpce1", "mssql1.tpce.tpce2"]
TABLES = ("t", "u")
ROUNDS = 3
BASE = synth_sql.Spec({"t": COLS, "u": COLS}, {"t": 40, "u": 12}, SOURCES, creates=6, snapshot_updates=10)


class Settings(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.s = spark()
        if cls.s is None:
            raise unittest.SkipTest("pyspark and Java")

    def land(self, spec, landing, name):
        """Rounds 1..ROUNDS landed; after each, every table and source rebuilt from the log up to its watermark and
        compared with the expected state. Yields (round, events, log) after each check."""
        s = self.s
        events, log = f"ev_{name}", f"log_{name}"
        for q in (f"DROP TABLE IF EXISTS {events}", f"DROP TABLE IF EXISTS {log}"):
            s.sql(q)
        s.sql(f"CREATE TABLE {log} (target_table STRING, destination STRING, partition INT, operation STRING, "
              "key VARIANT, value VARIANT) USING parquet")
        src = SynthSource(spec, events, run=lambda q: s.sql(q.replace(" CLUSTER BY (tbl)", " USING parquet")),
                          rows=lambda q: s.sql(q).collect())
        for t in TABLES:   # the snapshot at T, every source's rows (_source)
            s.sql(f"DROP TABLE IF EXISTS snap_{name}_{t}")
            s.sql(synth_sql.snapshot_table_sql(spec, t, f"snap_{name}_{t}").replace(
                "CREATE OR REPLACE TABLE", "CREATE TABLE").replace(" CLUSTER BY (_source)", " USING parquet"))
        for n in range(1, ROUNDS + 1):
            src.round(n, ZerobusLog(log, landing))
            for t in TABLES:
                want = self.rows(f"SELECT _source, id, v FROM ({synth_sql.expected_sql(spec, t, events, landing.complete_sql(n, events))})")
                got = set()
                for prefix in SOURCES:
                    cdc = self.cdc(spec, log, prefix, t, producer="partition" if landing.producers > 1 else "")
                    wm = cdc.watermark(s)
                    newest = (f"SELECT * FROM ({cdc.changes_sql(None, wm)}) QUALIFY row_number() OVER "
                              f"(PARTITION BY id ORDER BY {SEQ}.v DESC, {SEQ}.o DESC) = 1")
                    snap = f"SELECT id, v FROM snap_{name}_{t} WHERE _source = '{prefix}'"
                    q = (f"SELECT id, v FROM ({newest}) WHERE {OP} <> '{DELETE}' UNION ALL SELECT * FROM ({snap}) "
                         f"WHERE id NOT IN (SELECT id FROM ({newest}))")   # a key never changed: its snapshot row
                    got |= {(prefix, r[0], r[1]) for r in s.sql(q).collect()}
                self.assertEqual(got, want, (name, n, t, len(got ^ want)))
            yield n, events, log

    def cdc(self, spec, log, prefix, t, before=False, producer=""):
        return CdcLog(prefix, log, t, f"{prefix}.{t}", ["id"], {"id": "BIGINT", "v": "STRING"}, seq=spec.position,
                      before=before, producer=producer)

    def rows(self, q):
        return {tuple(r) for r in self.s.sql(q).collect()}

    def run_all(self, spec, landing, name):
        return [n for n, _, _ in self.land(spec, landing, name)]

    def test_every_position_kind(self):
        for kind in synth_sql.POSITIONS:
            with self.subTest(kind):
                self.assertEqual(self.run_all(replace(BASE, position=kind), Landing(), f"pos_{kind}"), [1, 2, 3])

    def test_a_round_landed_in_part(self):   # streaming: the read inside the round's burst; the rest the next round
        self.run_all(BASE, Landing(head=40), "head")
        self.run_all(replace(BASE, position="hlc"), Landing(head=40), "head_hlc")   # its resolved marks at the cut
        self.assertEqual([Landing(head=40).complete(n) for n in (1, 2)], [0, 1])

    def test_replays_land_again_and_change_nothing(self):
        for n, events, log in self.land(BASE, Landing(replay=30), "replay"):
            dup = self.s.sql(f"SELECT count(*) - count(DISTINCT destination, to_json(key), value:ts_ns::BIGINT) "
                             f"FROM {log} WHERE operation <> 'resolved'").collect()[0][0]
            self.assertEqual(dup > 0, n > 1, n)   # from round 2: the round before's last 30% again
        self.run_all(BASE, Landing(3, 1, replay=50), "replay_lag")   # with a slow producer: its own batches again

    def test_late_keys_land_below_the_watermark(self):   # a lookback's case (CdcLog.late): a round's position past them
        seen = {}
        for n, events, log in self.land(BASE, Landing(late=30), "late"):
            below = {p: self.s.sql(f"SELECT count(*) FROM {log} WHERE destination = '{p}.t' AND operation <> "
                                   f"'resolved' AND value:ts_ns::BIGINT <= {seen[p][0]}").collect()[0][0]
                     for p in seen}
            if n > 1:   # the round before's late keys landed under the watermark a reader had then
                self.assertTrue(all(below[p] > seen[p][1] for p in seen), (n, below, seen))
            for p in SOURCES:
                wm = int(self.cdc(BASE, log, p, "t").watermark(self.s).value)
                seen[p] = (wm, self.s.sql(f"SELECT count(*) FROM {log} WHERE destination = '{p}.t' AND operation <> "
                                          f"'resolved' AND value:ts_ns::BIGINT <= {wm}").collect()[0][0])
        self.assertEqual(Landing(late=30).complete(2), 1)

    def test_a_transaction_across_tables(self):
        spec = replace(BASE, txn=("t", "u"))
        for n, events, log in self.land(spec, Landing(), "txn"):
            shared = self.s.sql(f"SELECT count(*) FROM (SELECT src, n FROM {events} WHERE round = {n} GROUP BY 1, 2 "
                                "HAVING count(DISTINCT tbl) = 2)").collect()[0][0]
            self.assertGreater(shared, 0)   # positions both tables' events share
            per = self.s.sql(f"SELECT count(*) - count(DISTINCT tbl, src, n) FROM {events}").collect()[0][0]
            self.assertEqual(per, 0)        # a table's positions still one an event
        with self.assertRaises(ValueError):   # the transaction's tables in one group of counts
            synth_sql.round_sql(replace(spec, changes={"t": (5, 10, 0)}), 1, "e")

    def test_hot_keys(self):
        spec = replace(BASE, hot_keys=2, hot_share=80)
        for n, events, log in self.land(spec, Landing(), "hot"):
            hot = self.s.sql(f"SELECT count(*) FROM {events} WHERE round = {n} AND tbl = 't' AND operation = 'update' "
                             f"AND k < 2").collect()[0][0]
            self.assertGreaterEqual(hot, 2 * 10 * 0.5)   # most of each source's 10 snapshot updates

    def test_before_images(self):   # each key's row before its first change after round 1 is its row after round 1
        spec = replace(BASE, before=True)
        for n, events, log in self.land(spec, Landing(), "before"):
            if n < 2:
                continue
            end1 = synth_sql.T0 + 2 * synth_sql.ROUND_SPAN - 1
            at1 = self.rows(f"SELECT _source, id, v FROM ({synth_sql.expected_sql(spec, 't', events, 1)})")
            for prefix in SOURCES:
                cdc = self.cdc(spec, log, prefix, "t", before=True)
                after = Position(spec.position, str(end1))
                got = self.s.sql(f"SELECT id, v, _was FROM ({cdc.before_sql(after, cdc.watermark(self.s))})").collect()
                self.assertTrue(got)
                for r in got:
                    if r[2] == 1:
                        self.assertIn((prefix, r[0], r[1]), at1)
                    else:   # a create: new since, or created again after a delete
                        self.assertFalse(any(x[0] == prefix and x[1] == r[0] for x in at1) and r[2] is None)

    def test_settings_refuse(self):
        for bad in (dict(head=0), dict(head=50, producers=2), dict(replay=101), dict(late=100), dict(late=5, head=50)):
            with self.assertRaises(ValueError, msg=bad):
                Landing(**bad)
        with self.assertRaises(ValueError):
            synth_sql.log_sql(replace(BASE, position="nope"), "t", "e", 1, "l")


if __name__ == "__main__":
    unittest.main()
