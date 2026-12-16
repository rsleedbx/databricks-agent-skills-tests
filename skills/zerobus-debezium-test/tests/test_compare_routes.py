"""zerobus_debezium.compare_routes offline: the comparison table and a change log's rate (fake warehouse).

    python3 -m unittest skills/zerobus-debezium-test/tests/test_compare_routes.py
"""
import os
import sys
import types
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
from zerobus_debezium import compare_routes  # noqa: E402


class Table(unittest.TestCase):
    def test_a_route_behind_the_source_is_no(self):
        rows = [("orders", {"source": (3, 30), "vm": (3, 30), "ws": (2, 20)}),
                ("lines", {"source": (5, 50), "vm": (5, 50), "ws": (5, 50)})]
        out = compare_routes.table(rows, ["vm", "ws"]).splitlines()
        self.assertEqual(out[0], "| table | source | vm | ws | same |")
        self.assertEqual(out[2], "| orders | 3/30 | 3/30 | 2/20 | NO |")
        self.assertEqual(out[3], "| lines | 5/50 | 5/50 | 5/50 | yes |")

    def test_a_set_says_how_many_source_rows_repeat(self):   # a keyless table kept by its whole row
        rows = [("history", {"source": (4, 40), "copies": 2, "vm": (4, 40), "ws": (4, 40)})]
        self.assertEqual(compare_routes.table(rows, ["vm", "ws"]).splitlines()[2],
                         "| history | 4/40 | 4/40 | 4/40 | yes (a set: 2 source rows repeat another) |")


class Rate(unittest.TestCase):
    def test_events_a_second_and_the_drain(self):
        row = (1000, 10_000, 20_000, 15_000)   # 1000 events sent over 10 s; the last 5 s after the last commit
        wh = types.SimpleNamespace(sql=lambda q: types.SimpleNamespace(collect=lambda: [row]))
        self.assertEqual(compare_routes.rate(wh, "`c`.`s`.`cdc_log`"),
                         {"events": 1000, "per_s": 100, "over_s": 10, "drain_s": 5})


if __name__ == "__main__":
    unittest.main()


class StopOnTerm(unittest.TestCase):
    def test_a_terminated_route_still_runs_its_finally(self):   # its producer stopped, not left running
        import subprocess
        import tempfile
        with tempfile.TemporaryDirectory() as d:
            mark = os.path.join(d, "stopped")
            code = ("import sys, time; sys.path.insert(0, sys.argv[1]); from zerobus_debezium import route\n"
                    "route.stop_on_term()\ntry:\n    print('up', flush=True); time.sleep(60)\n"
                    "finally:\n    open(sys.argv[2], 'w').close()\n")
            p = subprocess.Popen([sys.executable, "-c", code, os.path.join(HERE, "..", "scripts"), mark],
                                 stdout=subprocess.PIPE, text=True)
            self.assertEqual(p.stdout.readline().strip(), "up")
            p.terminate()
            self.assertEqual(p.wait(timeout=30), 143)
            self.assertTrue(os.path.exists(mark))


class WaitForClaim(unittest.TestCase):
    def test_a_later_claim_or_an_exit_ends_the_wait(self):
        import tempfile
        import types
        with tempfile.NamedTemporaryFile("w", suffix=".log", delete=False) as f:
            f.write("keys through c\nPASS sqlserver config: introspection [1]\n")
        alive = types.SimpleNamespace(poll=lambda: None)
        compare_routes.wait_for_claim(f.name, alive, ("capture", "config"), timeout_s=5)   # returns at once
        compare_routes.wait_for_claim(f.name, types.SimpleNamespace(poll=lambda: 1), ("streaming",), timeout_s=5)
        os.unlink(f.name)
