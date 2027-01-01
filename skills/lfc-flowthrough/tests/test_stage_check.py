"""Offline checks of lfc_flowthrough.stage_check: the marks of a times file and each stage's seconds (a missing mark gives
None), the expectation's adjustments (a part replaced, the change load's difference), the band's slack and floor, a
borrowed band for an excluded cell, the total as the sum of its stages, the growth classes, a run flagged over its high
end (exit 1), and build's round trip on a throwaway directory. The real file must load and have a band per row.

    python3 -m unittest discover -s skills/lfc-flowthrough/tests
"""
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from lfc_flowthrough import skill_paths as skills

skills.add()
from lfc_flowthrough import stage_check as sc  # noqa: E402

STAGES = [
    {"name": "plan", "from": "start", "to": "plan_ok"},
    {"name": "apply", "from": "plan_ok", "to": "applied"},
    {"name": "churn", "from": ["check1", "churn_start"], "to": "churned"},
    {"name": "land_2", "from": ["update_done", "landed_c1"], "from_rule": "latest", "to": "landed_c2"},
    {"name": "total", "from": "start", "to": "removed"},
]
SLACK = {"ratio": 1.3, "seconds": 10, "low_ratio": 0.7}
TIMES = ("start 00:00:00 1000\nplan_ok 00:00:06 1006\napplied 00:03:46 1226\ncheck1 00:10:00 1600\n"
         "churned 00:12:16 1696\nlanded_c1 00:12:20 1700\nlanded_c2 00:12:50 1730\nremoved 00:13:00 1740\n")


class Reading(unittest.TestCase):
    def test_marks_and_stages(self):
        marks = sc.marks_of(TIMES)
        self.assertEqual(marks["applied"], 1226)
        got = sc.stage_seconds(marks, STAGES)
        self.assertEqual(got["plan"], 6)
        self.assertEqual(got["apply"], 220)
        self.assertEqual(got["churn"], 96)          # from check1 (no churn_start in this run)
        self.assertEqual(got["land_2"], 30)         # from landed_c1: update_done absent
        self.assertEqual(got["total"], 740)

    def test_a_failed_run_keeps_its_completed_stages_and_has_no_total(self):   # B24
        failed = sc.marks_of("start x 1000\nplan_ok x 1006\napplied x 1226\nfailed_at x 1300\n")
        got = sc.stage_seconds(failed, STAGES)
        self.assertEqual((got["plan"], got["apply"]), (6, 220))   # the stages it completed are shown
        self.assertIsNone(got["total"])                            # a failed run's end-to-end time isn't judged
        self.assertEqual(sc.stage_seconds(sc.marks_of(TIMES), STAGES)["total"], 740)   # a complete run's still is

    def test_x_time_field_and_missing_mark(self):
        marks = sc.marks_of("start x 1000\nplan_ok x 1010\n")
        self.assertEqual(sc.stage_seconds(marks, STAGES)["plan"], 10)
        self.assertIsNone(sc.stage_seconds(marks, STAGES)["apply"])

    def test_parts_from_apply_log_and_first_copy_poll(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d)
            (p / "gateway-n3.apply.log").write_text('noise\n{"timings": {"code_s": 117.5, "schemas_s": 13.2}}\n')
            (p / "gateway-n3.snapshots.s1.log").write_text('{"snapshots": {"copied": 0, "s": 15.1}}\n')
            (p / "gateway-n3.snapshots.s2.log").write_text('{"snapshots": {"copied": 149, "s": 104.3}}\n')
            (p / "gateway-n3.snapshots.summary.log").write_text('{"x": 1}\n')
            parts = sc.parts_of(p, "gateway-n3")
            self.assertEqual(parts, {"code_s": 117.5, "schemas_s": 13.2, "snapshot_first_copy_s": 104.3})


class Bands(unittest.TestCase):
    def test_slack_high_and_low(self):
        self.assertEqual(sc.band_of(100, 100, SLACK), {"low": 70, "high": 130})
        self.assertEqual(sc.band_of(10, 10, SLACK), {"low": 7, "high": 20})   # +10 s floor beats x1.3
        self.assertEqual(sc.band_of(1, 1, SLACK)["low"], 0)

    def test_part_and_change_load_adjustments(self):
        parts = {"code_s": 128.1, "schemas_s": 24.6}
        adj = [
            {"id": "code", "for_iteration": 2, "stage": "apply", "part": "code_s", "expected_s": [0, 15]},
            {"id": "schema", "for_iteration": 2, "stage": "apply", "part": "schemas_s", "expected_s": [7, 7]},
            {"id": "cl", "for_iteration": 2, "stage": "churn", "change_load_s": 30},
            {"id": "other", "for_iteration": 3, "stage": "apply", "part": "code_s", "expected_s": [0, 0]},
        ]
        lo, hi, ids = sc.estimate("gateway", 1, parts, "apply", 226, adj, 2, 120)
        self.assertAlmostEqual(lo, 226 - 128.1 - 24.6 + 0 + 7)
        self.assertAlmostEqual(hi, 226 - 128.1 - 24.6 + 15 + 7)
        self.assertEqual(ids, ["code", "schema"])
        lo, hi, ids = sc.estimate("gateway", 1, {}, "churn", 136, adj, 2, 120)
        self.assertEqual((lo, hi, ids), (46, 46, ["cl"]))

    def test_routes_and_n_filters(self):
        adj = [{"id": "copy", "for_iteration": 2, "stage": "snapshot", "part": "snapshot_first_copy_s",
                "routes": ["gateway"], "n": [3], "expected_s": [30, 40]}]
        parts = {"snapshot_first_copy_s": 104.3}
        self.assertEqual(sc.estimate("gateway", 3, parts, "snapshot", 186, adj, 2, None)[:2], (111.7, 121.7))
        self.assertEqual(sc.estimate("gateway", 2, parts, "snapshot", 99, adj, 2, None)[:2], (99, 99))
        self.assertEqual(sc.estimate("integrated_cdc", 3, parts, "snapshot", 237, adj, 2, None)[:2], (237, 237))


class Expectations(unittest.TestCase):
    def meas(self):
        cells = {
            "gateway-n1": {"route": "gateway", "n": 1, "stages": {"check_1": None, "apply": 100}, "parts": {},
                           "excluded": {"check_1": {"measured_s": 189, "reason": "bug"}}},
            "gateway-n2": {"route": "gateway", "n": 2, "stages": {"check_1": 20, "apply": 120}, "parts": {}},
            "gateway-n3": {"route": "gateway", "n": 3, "stages": {"check_1": 30, "apply": 140}, "parts": {}},
            "debezium_zerobus-n1": {"route": "debezium_zerobus", "n": 1, "stages": {"check_1": 5}, "parts": {}},
        }
        cells["gateway-n1"]["stages"].pop("check_1")
        return {"iteration": 1, "change_load_s": 120, "runs": cells}

    def test_borrowed_band_and_partial_route(self):
        st = [{"name": "check_1"}, {"name": "apply"}]
        exp = sc.expectations(self.meas(), st, [], SLACK, {"gateway": "complete",
                                                           "debezium_zerobus": "partial"}, 2)
        self.assertTrue(exp["gateway"]["n1"]["check_1"]["excluded"])
        self.assertEqual(exp["gateway"]["n1"]["check_1"]["high"], exp["gateway"]["n2"]["check_1"]["high"])
        self.assertIn("borrowed from n2", exp["gateway"]["n1"]["check_1"]["basis"])
        self.assertIsNone(exp["debezium_zerobus"]["n1"]["check_1"]["high"])

    def test_total_is_sum_of_stage_bands(self):
        # two 5 s stages: each band is 3-15; their sum 6-30 differs from the band of the 10 s total (7-20)
        meas = {"iteration": 1, "change_load_s": 120, "runs": {"gateway-n2": {
            "route": "gateway", "n": 2, "stages": {"apply": 5, "churn": 5, "total": 10}, "parts": {}}}}
        st = [{"name": "apply"}, {"name": "churn"}, {"name": "total"}]
        exp = sc.expectations(meas, st, [], SLACK, {}, 2)
        total = exp["gateway"]["n2"]["total"]
        self.assertEqual((total["low"], total["high"]), (6, 30))
        self.assertEqual(sc.band_of(10, 10, SLACK), {"low": 7, "high": 20})

    def test_from_rule_first_and_latest(self):
        marks = sc.marks_of("check1 x 100\nchurn_start x 150\nchurned x 200\n")
        self.assertEqual(sc.stage_seconds(marks, STAGES)["churn"], 100)   # first in the list: check1 (contiguous total)
        marks = sc.marks_of("landed_c1 x 100\nupdate_done x 150\nlanded_c2 x 200\n")
        self.assertEqual(sc.stage_seconds(marks, STAGES)["land_2"], 50)   # latest: update_done

    def test_conflicting_duplicate_marks_are_refused(self):
        with self.assertRaises(ValueError):
            sc.marks_of("start x 1\nstart x 2\n")
        self.assertEqual(sc.marks_of("start x 1\nstart x 1\n"), {"start": 1.0})

    def test_growth_classes(self):
        meas = {"iteration": 1, "runs": {
            "gateway-n1": {"route": "gateway", "n": 1, "stages": {"x": 10}, "parts": {}},
            "gateway-n2": {"route": "gateway", "n": 2, "stages": {"x": 25}, "parts": {}},
            "gateway-n3": {"route": "gateway", "n": 3, "stages": {"x": 50}, "parts": {}}}}
        rows = sc.growth(meas, [{"name": "x"}])["gateway"]["x"]
        self.assertEqual(rows[0]["class"], "superlinear")     # 2x N -> 2.5x time
        self.assertEqual(rows[1]["n1"], 2)
        self.assertEqual(rows[1]["class"], "superlinear")


class Check(unittest.TestCase):
    def setUp(self):
        self.data = {"stages": STAGES, "route_status": {"gateway": "complete"},
                     "expectations": [{"for_iteration": 2, "estimated": True, "cells": {
            "gateway": {"n1": {"plan": {"measured_s": 6, "low": 4, "high": 16, "basis": "x"},
                               "churn": {"measured_s": 96, "low": 30, "high": 60, "basis": "x"}}}}}]}

    def test_over_high_end_flagged_and_under_noted(self):
        seconds = sc.stage_seconds(sc.marks_of(TIMES), STAGES)
        rows = sc.check_rows(seconds, self.data["expectations"][-1]["cells"], "gateway", 1, STAGES)
        status = {r["stage"]: r["status"] for r in rows}
        self.assertEqual(status["plan"], "ok")
        self.assertEqual(status["churn"], "OVER")
        self.assertEqual(status["apply"], "no band")    # measured, but no band in this cell set

    def test_cli_exit_code(self):
        with tempfile.TemporaryDirectory() as d:
            ex = os.path.join(d, "e.yaml")
            sc.save(ex, self.data)
            t = os.path.join(d, "gateway-n1.times")
            Path(t).write_text(TIMES)
            self.assertEqual(sc.main(["check", t, "--expect", ex]), 1)   # churn 96 s over 60 s
            Path(t).write_text("start x 1\nplan_ok x 3\n")
            self.assertEqual(sc.main(["check", t, "--expect", ex]), 0)
            Path(t).write_text(TIMES)
            data = sc.load(ex)
            data["route_status"]["gateway"] = "comparison"
            sc.save(ex, data)
            self.assertEqual(sc.main(["check", t, "--expect", ex]), 0)      # over, but not gating
            other = Path(d) / "gateway-n9.times"
            other.write_text(TIMES)
            self.assertEqual(sc.main(["check", str(other), "--expect", ex]), 2)   # no band for N 9


class Build(unittest.TestCase):
    def test_older_iteration_is_refused(self):
        with tempfile.TemporaryDirectory() as d:
            folder = Path(d) / "runs"
            folder.mkdir()
            (folder / "gateway-n1.times").write_text(TIMES)
            expect = Path(d) / "expect.yaml"
            sc.save(expect, sc.load(sc.DEFAULT_EXPECT))
            newest = max(m["iteration"] for m in sc.load(expect)["measurements"])
            sc.build(folder, expect, newest + 1, 30, "2027-01-02")
            with self.assertRaises(SystemExit):
                sc.build(folder, expect, newest, 120, "2026-12-31")

    def test_round_trip_and_rebuild_is_stable(self):
        with tempfile.TemporaryDirectory() as d:
            folder = Path(d) / "runs"
            folder.mkdir()
            (folder / "gateway-n1.times").write_text(TIMES)
            (folder / "gateway-n2.times").write_text(TIMES.replace("removed 00:13:00 1740", "removed 00:14:00 1800"))
            (folder / "gateway-n2.apply.log").write_text('{"timings": {"code_s": 119.3, "schemas_s": 13.9}}\n')
            expect = Path(d) / "expect.yaml"
            data = fresh()
            data["exclusions"] = [{"iteration": 1, "run": "gateway-n2", "stage": "churn", "reason": "test"}]
            sc.save(expect, data)
            first = sc.build(folder, expect, 1, 120, "2026-12-31")
            self.assertEqual(first["expectations"][-1]["for_iteration"], 2)
            self.assertEqual(first["measurements"][0]["runs"]["gateway-n2"]["excluded"]["churn"]["measured_s"], 96)
            self.assertNotIn("churn", first["measurements"][0]["runs"]["gateway-n2"]["stages"])
            text1 = expect.read_text()
            second = sc.build(folder, expect, 1, 120, "2026-12-31")
            self.assertEqual(text1, expect.read_text())          # rebuilding the same iteration changes nothing
            self.assertEqual(len(second["expectations"]), 1)

    def test_iteration_two_added_keeps_one_prediction(self):
        with tempfile.TemporaryDirectory() as d:
            folder = Path(d) / "runs"
            folder.mkdir()
            (folder / "gateway-n1.times").write_text(TIMES)
            expect = Path(d) / "expect.yaml"
            base = fresh()
            base["exclusions"] = []   # this fixture has no silver marks: the real exclusions don't match it
            sc.save(expect, base)
            sc.build(folder, expect, 1, 120, "2026-12-31")
            data = sc.build(folder, expect, 2, 30, "2027-01-02")
            self.assertEqual([e["for_iteration"] for e in data["expectations"]], [2, 3])
            self.assertEqual(data["expectations"][0]["measured_in"], 2)
            self.assertTrue(data["expectations"][1]["estimated"])


def fresh() -> dict:
    """The real file's stage list, adjustments and slack with no measurements or expectations: a build starts from it."""
    data = sc.load(sc.DEFAULT_EXPECT)
    data.update({"measurements": [], "expectations": [], "growth": {}})
    return data


class Split(unittest.TestCase):
    def test_split_apply_from_marks_or_from_the_apply_log_parts(self):
        stages = sc.load(sc.DEFAULT_EXPECT)["stages"]
        names = [s["name"] for s in stages]
        self.assertEqual(names[1:5], ["apply_schema", "apply_gateways", "apply_code", "apply_jobs"])
        marks = sc.marks_of("plan_ok 00:00:06 1006\nschema_done 00:00:20 1020\ngateways_up 00:03:00 1200\n"
                            "code_up 00:03:10 1210\napplied 00:03:20 1220\n")
        got = sc.with_parts(sc.stage_seconds(marks, stages), stages, {"schemas_s": 99.0})
        self.assertEqual((got["apply_schema"], got["apply_gateways"], got["apply_code"], got["apply_jobs"]),
                         (14, 180, 10, 10))
        # a driver's times file: only plan_ok and applied; its apply log's parts give the split
        marks = sc.marks_of("plan_ok 00:00:06 1006\napplied 00:03:46 1226\n")
        got = sc.with_parts(sc.stage_seconds(marks, stages),
                            stages, {"schemas_s": 13.0, "change_log_s": 3.0, "gateways_up_s": 200.0,
                                     "code_s": 9.0, "jobs_s": 7.0})
        self.assertEqual((got["apply_schema"], got["apply_gateways"], got["apply_code"], got["apply_jobs"]),
                         (16.0, 200.0, 9.0, 7.0))
        self.assertIsNone(sc.with_parts({}, stages, {"schemas_s": 1.0}).get("apply_gateways"))

    def test_results_line_marks_read_as_a_times_file(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "results.jsonl"
            p.write_text('{"route": "gateway", "n": 2, "marks": {"plan_ok": 1006.0, "applied": 1226.0}}\n')
            marks = sc.marks_of(sc.read_marks(p))
            self.assertEqual(marks, {"plan_ok": 1006.0, "applied": 1226.0})


class Totals(unittest.TestCase):
    def test_total_band_is_the_bands_of_the_stages_the_run_has(self):
        stages = [{"name": "a"}, {"name": "b"}, {"name": "total"}]
        cells = {"gateway": {"n1": {"a": {"low": 10, "high": 20, "basis": "x"},
                                    "b": {"low": 30, "high": 40, "basis": "x"},
                                    "total": {"low": 40, "high": 60, "basis": "x"}}}}
        rows = sc.check_rows({"a": 15, "total": 15}, cells, "gateway", 1, stages)   # b (with a band) has no time
        self.assertEqual((rows[-1]["stage"], rows[-1]["high"], rows[-1]["status"]), ("total", None, "no band"))
        opt = [{"name": "a"}, {"name": "b", "optional": True}, {"name": "total"}]
        rows = sc.check_rows({"a": 15, "total": 15}, cells, "gateway", 1, opt)
        total = rows[-1]
        self.assertEqual((total["stage"], total["low"], total["high"], total["status"]), ("total", 10, 20, "ok"))
        rows = sc.check_rows({"a": 15, "b": 35, "total": 50}, cells, "gateway", 1, stages)
        self.assertEqual((rows[-1]["low"], rows[-1]["high"], rows[-1]["status"]), (40, 60, "ok"))
        # an optional stage with time but no band (extra rounds) is left out of the total, which is then judged
        xr = [{"name": "a"}, {"name": "extra_rounds", "optional": True}, {"name": "total"}]
        rows = sc.check_rows({"a": 15, "extra_rounds": 30, "total": 45}, cells, "gateway", 1, xr)
        total = rows[-1]
        self.assertEqual((total["low"], total["high"], total["status"]), (10, 20, "ok"))
        self.assertIn("extra_rounds left out", total["basis"])
        self.assertEqual(total["seconds"], 15)   # B12: the total shown is the total judged (the stages it sums)
        self.assertIn("sum of a (the bands", total["basis"])
        rows = sc.check_rows({"a": 15, "extra_rounds": 30, "total": 75}, cells, "gateway", 1, xr)
        self.assertEqual(rows[-1]["status"], "OVER")


class Save(unittest.TestCase):
    def test_floats_one_decimal_and_text_on_one_line(self):   # B18
        text = "lob grows with the count of tables and every table's rows, the whole sentence kept as written " * 2
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "e.yaml"
            sc.save(path, {"measurements": [{"seconds": 20.700000047683716}], "note": text})
            out = path.read_text()
            self.assertIn("seconds: 20.7", out)
            self.assertNotIn("20.700000047683716", out)
            self.assertEqual(sum(1 for ln in out.splitlines() if ln.startswith("note: ")), 1)   # one line, not folded
            self.assertEqual(sc.load(path)["note"], text)


class ResultsLine(unittest.TestCase):
    def test_check_reads_a_results_line_and_its_apply_log(self):
        import contextlib
        import io
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "results.jsonl"
            p.write_text('{"route": "gateway", "n": 2, "marks": {"plan_ok": 1006.0, "applied": 1226.0}}\n')
            (Path(d) / "gateway-n2.apply.log").write_text('{"timings": {"schemas_s": 13.0, "change_log_s": 3.0, '
                                                          '"gateways_up_s": 200.0, "code_s": 9.0, "jobs_s": 7.0}}\n')
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                # iteration 3's bands, fixed: the latest ones move with each build (gateways_up 200 s was in them)
                rc = sc.main(["check", str(p), "--expect", str(sc.DEFAULT_EXPECT), "--iteration", "3"])
            self.assertEqual(rc, 0)
            # the marks give plan and the whole apply; the apply log's parts give the split stages
            self.assertIn("apply_gateways", out.getvalue())
            self.assertIn("200", out.getvalue())
            empty = Path(d) / "empty.jsonl"
            empty.write_text("nothing\n")
            self.assertEqual(sc.main(["check", str(empty), "--route", "gateway", "--n", "2"]), 2)


class RealFile(unittest.TestCase):
    def test_real_file_has_bands_for_gateway_rows(self):
        data = sc.load(sc.DEFAULT_EXPECT)
        self.assertEqual(data["route_status"]["debezium_zerobus"], "complete")   # iteration 7: its first complete run
        newest = max(m["iteration"] for m in data["measurements"])
        self.assertEqual(sc.latest_expectation(data)["for_iteration"], newest + 1)   # bands for the next iteration
        self.assertIn("n3", sc.latest_expectation(data, route="debezium_zerobus", n=3)["cells"]["debezium_zerobus"])
        exp = sc.latest_expectation(data, route="gateway", n=1)                 # the gateway's newest bands
        for n in ("n1", "n2", "n3"):
            for st in ("apply_schema", "apply_gateways", "apply_code", "apply_jobs", "snapshot", "churn", "silver_2", "total"):
                cell = exp["cells"]["gateway"][n][st]
                self.assertIsNotNone(cell["high"], (n, st))
                self.assertLess(cell["low"], cell["high"])
        # the iteration 2 prediction, kept and relabelled with the split stages, still has the partial route's no band
        two = sc.latest_expectation(data, 2)   # kept as it was predicted: the apply stage under its old name
        self.assertIsNone(two["cells"]["debezium_zerobus"]["n1"]["churn"]["high"])
        self.assertIsNotNone(two["cells"]["gateway"]["n1"]["apply"]["high"])
        self.assertEqual(two["cells"]["gateway"]["n1"]["total"]["high"], 944)


class SaveIsStable(unittest.TestCase):
    def test_a_rebuild_changes_only_what_it_measured(self):   # B18: no re-wrap of the text already there
        import tempfile
        data = sc.load(sc.DEFAULT_EXPECT)
        with tempfile.TemporaryDirectory() as t:
            p = os.path.join(t, "e.yaml")
            sc.save(p, data)
            first = open(p).read()
            sc.save(p, sc.load(p))
            self.assertEqual(open(p).read(), first)
            self.assertLessEqual(max(len(x) for x in first.splitlines()), 120)


if __name__ == "__main__":
    unittest.main()

