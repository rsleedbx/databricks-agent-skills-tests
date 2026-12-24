"""Synthetic rounds landed through several producers on a local Spark (synth_source.Landing), the real SQL: round_sql's
events, ZerobusLog's per-producer batches and completeness marks into a change log, CdcLog(producer="partition")'s
watermark. Balanced (no lag) and skewed (the last producer a round behind): the watermark is the round every producer
has landed (Landing.complete), every event at or below it is in the log, an event above it only from a producer
ahead, and so_far counts what landed. Skipped without pyspark and Java.

    python3 -m unittest skills/lfc-change-source/tests/test_synth_landing.py
"""
import os
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from lfc_change_source import synth_sql  # noqa: E402
from lfc_change_source.cdc_log import SEQUENCES, CdcLog  # noqa: E402
from lfc_change_source.synth_source import Landing, SynthSource, ZerobusLog  # noqa: E402

COLS = [{"name": "id", "type": "long", "primary_key": True}, {"name": "v", "type": "varchar"}]
SOURCES = ["mssql1.tpce.tpce1", "mssql1.tpce.tpce2"]
ROUNDS = 4


def spark():
    try:
        from pyspark.sql import SparkSession
    except ImportError:
        return None
    if not shutil.which("java") and not os.environ.get("JAVA_HOME"):
        return None
    return (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
            .config("spark.sql.warehouse.dir", tempfile.mkdtemp(prefix="landing-")).getOrCreate())


class Landed(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.s = spark()
        if cls.s is None:
            raise unittest.SkipTest("pyspark and Java")

    def run_rounds(self, landing, name):
        s = self.s
        spec = synth_sql.Spec({"t": COLS, "u": COLS}, {"t": 40, "u": 0}, SOURCES, creates=6, snapshot_updates=10)
        events, log = f"ev_{name}", f"log_{name}"
        for q in (f"DROP TABLE IF EXISTS {events}", f"DROP TABLE IF EXISTS {log}"):
            s.sql(q)
        s.sql(f"CREATE TABLE {log} (target_table STRING, destination STRING, partition INT, operation STRING, "
              "key VARIANT, value VARIANT) USING parquet")
        src = SynthSource(spec, events, run=lambda q: s.sql(q.replace(" CLUSTER BY (tbl)", " USING parquet")),
                          rows=lambda q: s.sql(q).collect())
        prod = ZerobusLog(log, landing)
        for n in range(1, ROUNDS + 1):
            src.round(n, prod)
            yield n, src, log, events   # checked before the next round lands

    def check(self, landing, name):
        seq = SEQUENCES["change_lsn"]
        for n, src, log, events in self.run_rounds(landing, name):
            done = landing.complete(n)
            for i, prefix in enumerate(SOURCES):
                for t in ("t", "u"):
                    cdc = CdcLog(prefix, log, t, f"{prefix}.{t}", ["id"], {"id": "BIGINT", "v": "STRING"},
                                 seq="change_lsn", producer="partition" if landing.producers > 1 else "")
                    wm = cdc.watermark(self.s)
                    top = synth_sql.T0 + done * synth_sql.ROUND_SPAN + (synth_sql.ROUND_SPAN - 1)
                    if landing.producers > 1:   # the complete round's marks
                        self.assertEqual(int(wm.value), top, (name, n, t))
                    else:                       # the newest event's
                        self.assertLessEqual(int(wm.value), top)
                    below = self.s.sql(f"SELECT count(*) FROM {log} WHERE destination = '{prefix}.{t}' AND operation "
                                       f"<> 'resolved' AND {seq} <= {wm.value}").collect()[0][0]
                    want = self.s.sql(f"SELECT count(*) FROM {events} WHERE src = {i} AND tbl = '{t}' AND "
                                      f"n <= {wm.value}").collect()[0][0]
                    self.assertEqual(below, want, (name, n, t))   # nothing at or below it still to land
            landed = self.s.sql(f"SELECT count(*) FROM {log} WHERE operation <> 'resolved'").collect()[0][0]
            so = sum(k for tbls in src.so_far(n, landing).values() for ops in tbls.values() for k in ops.values())
            self.assertEqual(landed, so, (name, n))

    def test_one_producer(self):
        self.check(Landing(), "one")

    def test_balanced_producers(self):
        self.check(Landing(3, 0), "balanced")

    def test_a_slow_producer(self):   # skewed: the last of 3 producers a round behind
        L = Landing(3, 1)
        self.check(L, "skewed")
        self.assertEqual([L.complete(n) for n in (1, 2, 3)], [0, 1, 2])

    def test_landing_refuses(self):
        with self.assertRaises(ValueError):
            Landing(1, 1)


if __name__ == "__main__":
    unittest.main()
