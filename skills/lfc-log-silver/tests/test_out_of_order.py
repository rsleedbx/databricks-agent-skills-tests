"""Events that land in the log out of the source's order, against silver's 1:1 MERGE (silver.merge_sql) on a local
Spark: the real CdcLog over VARIANT events (seq lsn), two rounds, the MERGE's source rows applied by hand as MERGE
would (MERGE needs Delta). A round reads the source's own order, seq in (after, to], not the order events landed in:

- an older update that lands after a newer one was merged sits at or below `after`: not read, the newer value stays;
- an older upsert that lands after a delete was merged: not read, the row stays deleted (no tombstone needed);
- an event that lands after the round that read past its position: not read either. The round's `to` must be a point
  below which every event of the table has landed (CdcLog.watermark: the latest event's position for an ordered log,
  RESOLVED for a changefeed); a producer that lands a table's events out of order needs RESOLVED-style positions.

AUTO CDC reads by arrival and compares each event's SEQUENCE BY value with the target row's, keeping a deleted key's
sequence for a while (its docs: out-of-sequence records are handled): the first two end the same; the third is applied.
Skipped without pyspark and Java.

    python3 -m unittest skills/lfc-log-silver/tests/test_out_of_order.py
"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-change-source", "scripts"))
sys.path.insert(0, HERE)
from lfc_change_source.cdc_log import CdcLog  # noqa: E402
from lfc_change_source.contract import DELETE, OP, Position, last_change_sql  # noqa: E402
from lfc_log_silver import silver  # noqa: E402
from test_history_replays import spark  # noqa: E402

# (lsn, operation, id, v): what lands before round 1 (to = 30), then what lands before round 2 (to = 40)
ROUND_1 = [(10, "create", 1, "a"), (30, "update", 1, "c"),     # key 1: lsn 20 lands late
           (11, "create", 2, "a"), (29, "delete", 2, None),    # key 2: deleted; an older update lands late
           (12, "create", 3, "a")]                             # key 3: lsn 25 lands after round 1 read up to 30
ROUND_2 = [(20, "update", 1, "b"), (21, "update", 2, "b"), (25, "update", 3, "z"), (40, "create", 4, "a")]
TRUTH = {1: "c", 3: "z", 4: "a"}   # every event in lsn order: what the source holds, and what AUTO CDC ends with


def value(lsn, op, i, v):
    after = "null" if op == "delete" else f'{{"id": {i}, "v": "{v}"}}'
    before = f'{{"id": {i}, "v": "x"}}' if op != "create" else "null"
    return (f"('d.public.t', '{op}', parse_json('{{\"id\": {i}}}'), parse_json('{{\"before\": {before}, "
            f"\"after\": {after}, \"source\": {{\"lsn\": {lsn}}}}}'))")


def source():
    return CdcLog("d", "olog", "t", "d.public.t", ["id"], {"id": "INT", "v": "STRING"}, seq="lsn")


class OutOfOrder(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.s = spark()
        if cls.s is None:
            raise unittest.SkipTest("pyspark and Java")

    def landed(self, events):
        self.s.sql(f"CREATE OR REPLACE TEMP VIEW olog AS SELECT * FROM VALUES {', '.join(value(*e) for e in events)} "
                   "AS t(destination, operation, key, value)")

    def merged(self, have, src, after, to):
        """silver after merge_sql's MERGE of the round: matched and a delete deleted, matched updated, not matched and
        not a delete inserted."""
        sql = silver.merge_sql(src, "`c`.`s`.`t`", after, to)
        self.assertIn(f"WHEN MATCHED AND c.{OP} = '{DELETE}' THEN DELETE", sql)
        self.assertIn("WHEN MATCHED THEN UPDATE SET", sql)
        self.assertNotIn("c._seq >", sql)   # no sequence compare with the target: the window keeps older events out
        have = dict(have)
        for i, v, op in self.s.sql(f"SELECT id, v, {OP} FROM ({last_change_sql(src.changes_sql(after, to), src.keys)})").collect():
            if op == DELETE:
                have.pop(i, None)
            else:
                have[i] = v
        return have

    def test_two_rounds(self):
        src = source()
        self.landed(ROUND_1)
        to1 = src.watermark(self.s)
        self.assertEqual(to1, Position("lsn", "30"))
        r1 = self.merged({}, src, None, to1)
        self.assertEqual(r1, {1: "c", 3: "a"})
        self.landed(ROUND_1 + ROUND_2)
        to2 = src.watermark(self.s)
        r2 = self.merged(r1, src, to1, to2)
        self.assertEqual(r2[1], TRUTH[1])   # the late older update not read: the newer value stays
        self.assertNotIn(2, r2)             # the late older update after a delete not read: still deleted
        self.assertEqual(r2[4], TRUTH[4])
        self.assertEqual(r2[3], "a")        # lsn 25 landed after round 1 read up to 30: not read (TRUTH has "z")
        self.assertNotEqual(r2, TRUTH)

    def test_in_order_landing_reaches_the_source(self):   # the same events landed in lsn order: the source's rows
        src = source()
        events = sorted(ROUND_1 + ROUND_2)
        self.landed([e for e in events if e[0] <= 30])
        r1 = self.merged({}, src, None, Position("lsn", "30"))
        self.landed(events)
        self.assertEqual(self.merged(r1, src, Position("lsn", "30"), src.watermark(self.s)), TRUTH)


if __name__ == "__main__":
    unittest.main()
