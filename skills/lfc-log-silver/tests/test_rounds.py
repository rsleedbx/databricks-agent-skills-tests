"""flowthrough's _rounds offline: one row a round, its kind, its seconds from its start, its position and each
method's timing, numbered after the rows before it.

    python3 -m unittest skills/lfc-log-silver/tests/test_rounds.py
"""
import json
import os
import sys
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
for d in ("lfc-log-silver", "lfc-change-source", "lfc-routing"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", d, "scripts"))
from lfc_change_source.contract import Position  # noqa: E402
from lfc_log_silver import flowthrough  # noqa: E402


class Session:
    def __init__(self):
        self.seen = []

    def sql(self, q):
        self.seen.append(q)
        return type("R", (), {"collect": lambda self: []})()


class Rounds(unittest.TestCase):
    def test_a_round_s_row(self):
        s = Session()
        row = flowthrough.record_round(s, "`c`.`s`", "build", time.time() - 2.5, Position("hlc", "17.0000000001"), 9,
                                       93, {"shared": {"tables": 8, "done": 1, "seconds": 1.2}})
        self.assertEqual((row["kind"], row["tables"], row["events"]), ("build", 9, 93))
        self.assertGreaterEqual(row["seconds"], 2.5)
        create, insert = s.seen
        self.assertIn("CREATE TABLE IF NOT EXISTS `c`.`s`._rounds", create)
        self.assertIn("COMMENT", create)   # Genie reads what each column means
        self.assertIn("coalesce(max(round), 0) + 1, 'build'", insert)
        self.assertIn("'hlc', '17.0000000001', 9, 93", insert)
        self.assertIn(json.dumps({"shared": {"tables": 8, "done": 1, "seconds": 1.2}}).replace("'", "''"), insert)

    def test_an_observe_round_counts_no_events(self):
        s = Session()
        flowthrough.record_round(s, "`c`.`s`", "observe", time.time(), None, 3, None, {})
        self.assertIn("'observe', ", s.seen[1])
        self.assertIn("NULL, NULL, 3, NULL", s.seen[1])


if __name__ == "__main__":
    unittest.main()
