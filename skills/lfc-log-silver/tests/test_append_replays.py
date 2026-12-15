"""A keyless table kept append-only (no before images) on a local Spark: the real CdcLog over VARIANT events whose
positions are when the producer sent each one (CockroachDB's ts_ns, replays_ns > 0). A restart re-sends inserts
under new positions; silver's append (silver.append_sql's read) counts each insert once and keeps a real insert of
the same row after the window. Two events of one row at one position are one (silver's DISTINCT, as before): with no
source block they look the same as a replay at that position. Skipped without pyspark and Java.

    python3 -m unittest skills/lfc-log-silver/tests/test_append_replays.py
"""
import os
import sys
import unittest
from collections import Counter
from types import SimpleNamespace

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-change-source", "scripts"))
sys.path.insert(0, HERE)
from lfc_change_source.cdc_log import CdcLog  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_log_silver import silver  # noqa: E402
from test_history_replays import spark  # noqa: E402

W = 1000   # replays_ns: a restart re-sends within this many
# (position, row): round 1 up to 200, the restart's copies at 300 and 301, a real insert of row 1 again at 5000
EVENTS = [(110, (1, "x")), (120, (2, "y")), (130, (3, "z")), (130, (3, "z")),   # row 3 twice at one position: once
          (300, (1, "x")), (301, (2, "y")),                                        # the restart's replays
          (400, (4, "w")),                                                         # a new insert after the restart
          (5000, (1, "x"))]                                                        # row 1 inserted again, much later
ROUND_1 = Counter({(1, "x"): 1, (2, "y"): 1, (3, "z"): 1})
ROUND_2 = Counter({(4, "w"): 1, (1, "x"): 1})   # the replays left out; the later real insert kept


def log_values(events=EVENTS):
    return ", ".join(f"('d.public.h', 'create', CAST(NULL AS VARIANT), parse_json('{{\"before\": null, \"after\": "
                     f"{{\"a\": {a}, \"b\": \"{b}\"}}, \"ts_ns\": {p}}}'))" for p, (a, b) in events)


def source(replays_ns=W):
    return CdcLog("d", "hlog", "h", "d.public.h", [], {"a": "INT", "b": "STRING"}, replays_ns=replays_ns)


class AppendReplays(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.s = spark()
        if cls.s is None:
            raise unittest.SkipTest("pyspark and Java")
        cls.s.sql(f"CREATE OR REPLACE TEMP VIEW hlog AS SELECT * FROM VALUES {log_values()} "
                  "AS t(destination, operation, key, value)")

    def appended(self, src, after, to):
        """What silver.append_sql inserts for a round: its SELECT, run."""
        sql = silver.append_sql(SimpleNamespace(src=src), "unused", after, to)
        read = sql[sql.index(" SELECT ") + 1:]
        return Counter((r[0], r[1]) for r in self.s.sql(read).collect())

    def test_a_restart_s_replays_count_once(self):
        src = source()
        self.assertEqual(self.appended(src, None, Position("ts_ns", "200")), ROUND_1)
        self.assertEqual(self.appended(src, Position("ts_ns", "200"), Position("ts_ns", "6000")), ROUND_2)

    def test_one_read_of_every_round_is_the_same(self):   # the build (no kept position) sees the same rows
        self.assertEqual(self.appended(source(), None, Position("ts_ns", "6000")), ROUND_1 + ROUND_2)

    def test_without_a_window_every_position_counts(self):   # replays_ns 0: a replay keeps its position (an LSN)
        got = self.appended(source(0), Position("ts_ns", "200"), Position("ts_ns", "6000"))
        self.assertEqual(got, Counter({(1, "x"): 2, (2, "y"): 1, (4, "w"): 1}))


if __name__ == "__main__":
    unittest.main()
