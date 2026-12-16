"""lfc_routing.rounds.steady: a table's speed (slow, fast) changes in the plan only after steady_rounds rounds in a row
at its new speed, so a burst doesn't move it out of its group and back (each move rebuilds it). Offline.

    python3 -m unittest skills/lfc-routing/tests/test_steady.py
"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
for s in ("lfc-routing", "lfc-medallion", "lfc-change-source", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", s, "scripts"))
from lfc_routing import rounds  # noqa: E402
from lfc_routing.routing import Policy  # noqa: E402

FAST = 1.0


class Steady(unittest.TestCase):
    def test_a_burst_keeps_a_slow_table_slow(self):   # crdb:TPC-C: busy one round, idle before
        got, why = rounds.steady({"s.order": 40.0}, {"s.order": [0.0, 0.0]}, {"s.order": "slow"}, FAST, 3)
        self.assertLess(got["s.order"], FAST)
        self.assertIn("fast for 1 of the last 3 rounds", why["s.order"])
        self.assertIn("stays slow", why["s.order"])

    def test_three_rounds_in_a_row_move_it(self):
        got, why = rounds.steady({"s.order": 40.0}, {"s.order": [5.0, 12.0]}, {"s.order": "slow"}, FAST, 3)
        self.assertEqual((got["s.order"], why), (40.0, {}))

    def test_a_quiet_round_keeps_a_fast_table_fast(self):   # the workload stopped: one idle round
        got, why = rounds.steady({"s.order": 0.0}, {"s.order": [30.0, 40.0]}, {"s.order": "fast"}, FAST, 3)
        self.assertGreaterEqual(got["s.order"], FAST)
        self.assertIn("stays fast", why["s.order"])

    def test_too_few_rounds_yet_hold_it(self):   # the run's first rounds: not enough history to move
        _, why = rounds.steady({"s.order": 40.0}, {}, {"s.order": "slow"}, FAST, 3)
        self.assertIn("fast for 1 of the last 3", why["s.order"])

    def test_unchanged_new_or_off_is_left_alone(self):
        self.assertEqual(rounds.steady({"s.a": 0.1}, {}, {"s.a": "slow"}, FAST, 3), ({"s.a": 0.1}, {}))   # same speed
        self.assertEqual(rounds.steady({"s.b": 9.0}, {}, {}, FAST, 3), ({"s.b": 9.0}, {}))   # no plan before
        self.assertEqual(rounds.steady({"s.c": 9.0}, {}, {"s.c": "slow"}, FAST, 1), ({"s.c": 9.0}, {}))   # off

    def test_the_default_is_three_rounds(self):
        self.assertEqual(Policy(shared_log="x").steady_rounds, 3)


class History(unittest.TestCase):
    def test_a_rate_between_each_two_rounds(self):
        rows = [{"round": 3, "source": "s", "tbl": "t", "events": 130, "at": 300.0},
                {"round": 1, "source": "s", "tbl": "t", "events": 10, "at": 100.0},
                {"round": 2, "source": "s", "tbl": "t", "events": 30, "at": 200.0}]
        self.assertEqual(rounds._history(rows), {"s.t": [0.2, 1.0]})


if __name__ == "__main__":
    unittest.main()
