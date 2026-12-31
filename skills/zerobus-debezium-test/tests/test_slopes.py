"""slopes: a run's phases from its claim markers, and each phase's slope and growth class over runs."""
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from zerobus_debezium import slopes  # noqa: E402


def out(n: int, at: dict) -> str:
    lines = [f"run 17000000{n:02d}: schema s, VM containers a and b; {n} source database(s), bronze shared"]
    lines += [f"PASS {k}: something [+{v}s]" if k != "connection" else f"LINK connection c: https://x [+{v}s]"
              for k, v in at.items()]
    return "\n".join(lines) + "\n"


class Phases(unittest.TestCase):
    def test_a_phase_is_the_time_between_its_two_markers(self):
        rows = {r["phase"]: r["seconds"] for r in slopes.phases(out(10, {
            "model-fill": 100, "changes-1": 150, "connection": 151, "schema-from-connection": 160, "plan-1": 200}))}
        self.assertEqual((rows["setup"], rows["changes-1 wait"], rows["schema via connection"], rows["plan-1"]),
                         (100, 50, 9, 40))
        self.assertEqual(rows["whole run"], 200)                                  # start to the last marker
        self.assertNotIn("snapshot", rows)                                        # its marker never came

    def test_a_failed_check_still_ends_its_phase(self):
        rows = {r["phase"]: r["seconds"] for r in slopes.phases(out(3, {"model-fill": 10}) + "FAIL changes-1: short [+70s]\n")}
        self.assertEqual(rows["changes-1 wait"], 60)

    def test_the_first_of_a_claim_seen_twice(self):
        at, n, run = slopes.markers(out(3, {"model-fill": 10}) + "PASS model-fill: again [+99s]\n")
        self.assertEqual((at["model-fill"], n, run), (10, 3, 1700000003))


class Fit(unittest.TestCase):
    def test_steady_flat_and_rising(self):
        f = slopes.fit([(10, 300), (20, 400), (40, 600)])                         # a fixed part and 10 s a source
        self.assertEqual((f["class"], f["slope"], f["steps"]), ("steady slope", 10.0, [10.0, 10.0]))
        self.assertEqual(slopes.fit([(10, 100), (40, 110)])["class"], "flat")
        self.assertEqual(slopes.fit([(10, 500), (20, 900), (40, 2100)])["steps"], [40.0, 60.0])
        self.assertEqual(slopes.fit([(10, 500), (20, 900), (40, 2100)])["class"], "rising slope")
        self.assertEqual(slopes.fit([(40, 100), (40, 120), (100, 220)])["steps"], [1.8])   # a count's times averaged

    def test_one_source_count_has_no_fit(self):
        self.assertIsNone(slopes.fit([(40, 100), (40, 120)]))

    def test_main_writes_a_row_a_phase_a_run(self):
        with tempfile.TemporaryDirectory() as w:
            paths = []
            for n, k in ((10, 1), (20, 2)):
                paths.append(os.path.join(w, f"n{n}.out"))
                with open(paths[-1], "w") as f:
                    f.write(out(n, {"model-fill": 100 * k, "changes-1": 150 * k}))
            self.assertEqual(slopes.main(["--jsonl", os.path.join(w, "rows.jsonl"), *paths]), 0)
            with open(os.path.join(w, "rows.jsonl")) as f:
                self.assertEqual(len(f.readlines()), 6)                          # 3 phases each



class Growth(unittest.TestCase):
    def test_ratio_for_2x_n_and_its_class(self):
        self.assertAlmostEqual(slopes.ratio_2x(10, 5, 20, 10), 2.0)
        self.assertAlmostEqual(slopes.ratio_2x(10, 5, 40, 20), 2.0)     # 4x N scaled to 2x
        self.assertIsNone(slopes.ratio_2x(20, 5, 10, 10))                # N must grow
        self.assertEqual([slopes.growth_class(r) for r in (1.0, 1.49, 1.5, 2.0, 2.004, 2.01, 2.5, None)],
                         ["log/flat", "log/flat", "linear", "linear", "linear", "superlinear", "superlinear", "-"])


if __name__ == "__main__":
    unittest.main()
