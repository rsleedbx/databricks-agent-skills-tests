"""lfc_change_source.land.log_version and landed offline: what a round wrote into the change log, from its history
(every write after a version, not OPTIMIZE's rewrites).

    python3 -m unittest skills/lfc-change-source/tests/test_land_landed.py
"""
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
from lfc_change_source import land  # noqa: E402


def row(version, op, metrics):   # DESCRIBE HISTORY's columns by place: version 0, operation 4, operationMetrics 13
    r = [None] * 14
    r[0], r[4], r[13] = str(version), op, json.dumps(metrics)
    return r


class S:
    def __init__(self, rows):
        self.rows, self.seen = rows, []

    def sql(self, q):
        self.seen.append(q)
        rows = self.rows[:1] if "LIMIT 1" in q else self.rows
        return type("R", (), {"collect": lambda _: rows})()


class Landed(unittest.TestCase):
    def test_the_writes_after_a_version_counted_and_optimize_left_out(self):
        s = S([row(5, "COPY INTO", {"numOutputRows": "30", "numOutputBytes": "900"}),
               row(4, "OPTIMIZE", {"numOutputRows": "999", "numOutputBytes": "99999"}),
               row(3, "WRITE", {"numOutputRows": "10", "numOutputBytes": "300"}),
               row(2, "COPY INTO", {"numOutputRows": "7", "numOutputBytes": "70"})])
        self.assertEqual(land.log_version(s, "`c`.`s`.`cdc_log`"), 5)
        self.assertEqual(land.landed(s, "`c`.`s`.`cdc_log`", 2), {"rows": 40, "bytes": 1200, "commits": 2})
        self.assertEqual(land.landed(s, "`c`.`s`.`cdc_log`", None)["rows"], 47)   # no version yet: every write

    def test_a_log_with_no_history_has_no_version(self):
        self.assertIsNone(land.log_version(S([]), "`c`.`s`.`cdc_log`"))


if __name__ == "__main__":
    unittest.main()
