"""lfc_change_source.cdc_log.log_version and land.landed offline: what a round wrote into the change log, from its history
(every write after a version, not OPTIMIZE's rewrites).

    python3 -m unittest skills/lfc-change-source/tests/test_land_landed.py
"""
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
from lfc_change_source import cdc_log, land  # noqa: E402


def row(version, op, metrics, at=13):   # version 0, operation 4, operationParameters 5; operationMetrics at 12
    # (Delta's list) or 13 (a Unity Catalog table's, a column more before it)
    r = [None] * 15
    r[0], r[4], r[5], r[at] = str(version), op, json.dumps({"statsOnLoad": "true"}), json.dumps(metrics)
    r[at + 1 if at == 12 else 12] = "true"   # isBlindAppend beside it: not an object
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
        self.assertEqual(cdc_log.log_version(s, "`c`.`s`.`cdc_log`"), 5)
        self.assertEqual(land.landed(s, "`c`.`s`.`cdc_log`", 2), {"rows": 40, "bytes": 1200, "commits": 2})
        self.assertEqual(land.landed(s, "`c`.`s`.`cdc_log`", None)["rows"], 47)   # no version yet: every write

    def test_the_metrics_found_wherever_they_sit(self):
        for at in (12, 13):
            s = S([row(3, "WRITE", {"numOutputRows": "10", "numOutputBytes": "300"}, at=at)])
            self.assertEqual(land.landed(s, "`c`.`s`.`cdc_log`", None), {"rows": 10, "bytes": 300, "commits": 1}, at)

    def test_a_log_with_no_history_has_no_version(self):
        self.assertIsNone(cdc_log.log_version(S([]), "`c`.`s`.`cdc_log`"))


if __name__ == "__main__":
    unittest.main()
