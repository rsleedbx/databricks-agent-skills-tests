"""Offline checks of lfc_flowthrough.harness: a flowthrough_test section mapped onto the zerobus_debezium.vm
harness's argv, plan making nothing, warehouses found or made only with --yes and removed unless keep, rounds read
from the harness's output, results written; the gate refused when missing, and a ladder's steps, growth classes,
stop rule and skip rule (lfc_flowthrough.ladder).

    python3 -m unittest discover -s skills/lfc-flowthrough/tests
"""
import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from lfc_flowthrough import skill_paths as skills

skills.add()
from lfc_flowthrough import harness as h  # noqa: E402
from lfc_flowthrough import ladder as lad  # noqa: E402
from zerobus_debezium import slopes  # noqa: E402

SHAPE = "table\tlike\trows\trow_bytes\tpad\tcreates\tsnapshot_updates\trecent_updates\n" + \
        "".join(f"t{i}\ttrade\t10\t100\t0\t1\t0\t1\n" for i in range(60))


def yaml_text(test: str, tenants: int = 3) -> str:
    objs = "".join(f"""
    - schema: {{source_catalog: sales, source_schema: t{i:03}, destination_catalog: cat, destination_schema: silver}}"""
                   for i in range(1, tenants + 1))
    return f"""name: ft
catalog: cat
schema: silver
configuration:
  flowthrough.transport: gateway
  flowthrough.gateway.tables_per_gateway: "250"
ingestion_definition:
  connection_name: janedoe-sales
  connector_type: FLOWTHROUGH
  source_type: SQLSERVER
  objects:{objs}
flowthrough_test:
{test}
"""


OUTPUT = """run 1767052800: schema cat.silver_mssql_tpce_dbz_1767052800, ...
loading [+10s]
PASS changes-1 written [+100s]
OBSERVED silver-work-round-1 [+160s]
writing round 2 [+170s]
PASS changes-2 landed [+200s]
OBSERVED silver-work-round-2 [+230s]
PASS changes-3 landed [+260s]
OBSERVED silver-work-round-3 [+281s]
FAIL silver-3 rows differ
"""


GATE = """  gate: {prediction: round under budget, decision: warehouse size, why_not_known: no run of this shape}"""


def output(n: int, land, silver, warm: float = 1.5, rounds: int = 4) -> str:
    """A harness run's output at n tenants: rounds 2.. with land(n) and silver(n) seconds, round 2 warm times slower."""
    lines, t = [f"run 17670528{n:02d}: schema cat.silver_mssql_tpce_dbz_x", "PASS changes-1 written [+100s]",
                "OBSERVED silver-work-round-1 [+160s]"], 160
    for r in range(2, rounds + 1):
        f = warm if r == 2 else 1
        t += int(land(n) * f)
        lines.append(f"PASS changes-{r} landed [+{t}s]")
        t += int(silver(n) * f)
        lines.append(f"OBSERVED silver-work-round-{r} [+{t}s]")
    return "\n".join(lines) + "\n"


# the fakes run no producer: this interpreter's packages (runs.need_python) are not what these tests check
_no_producer_check = mock.patch("zerobus_debezium.runs.need_python", return_value="")


def setUpModule():
    _no_producer_check.start()


def tearDownModule():
    _no_producer_check.stop()


class Api:
    def __init__(self, have=()):
        self.whs = [{"name": n, "id": f"id-{n}"} for n in have]
        self.calls = []

    def me(self):
        return {"userName": "jane.doe@example.com"}

    def get(self, path, **q):
        self.calls.append(("GET", path))
        return {"warehouses": self.whs}

    def post(self, path, body=None, **q):
        self.calls.append(("POST", path, body))
        self.whs.append({"name": body["name"], "id": f"new-{body['name']}"})
        return {"id": f"new-{body['name']}"}

    def patch(self, path, body=None, **q):
        self.calls.append(("PATCH", path, body))

    def delete(self, path, **q):
        self.calls.append(("DELETE", path))

    def upload(self, path, data, overwrite=True):
        self.calls.append(("UPLOAD", path, data))

    def download(self, path):
        self.calls.append(("DOWNLOAD", path))
        return SHAPE.encode()

    def made(self):
        return [c for c in self.calls if c[0] in ("POST", "PATCH", "DELETE", "UPLOAD")]


class Harness(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp()
        self.shape = os.path.join(self.d, "shape.tsv")
        with open(self.shape, "w") as f:
            f.write(SHAPE)
        self.runs = []

    def write(self, test, tenants=3):
        p = os.path.join(self.d, "ft.yaml")
        with open(p, "w") as f:
            f.write(yaml_text(test.replace("SHAPE", self.shape), tenants))
        return p

    def vm(self, argv):
        self.runs.append(argv)
        print(OUTPUT)
        os.write(1, b"a child's line\n")
        return 0

    def main(self, argv, api):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            rc = h.main(argv, vm_main=self.vm, connect=lambda p: api)
        return rc, out.getvalue()

    SWEEP = GATE + """
  synth: {shape: SHAPE, master: cat.lfc_synth_masters, tenants: 500, gateways: 2}
  warehouse: [{size: 2xs}, {size: xs}, {id: abc123}]
  rounds: 3"""

    def test_plan_makes_nothing(self):
        api = Api(have=["janedoe-ft-test-xs"])
        rc, out = self.main(["plan", self.write(self.SWEEP, 500), "--profile", "P", "--out-dir", self.d], api)
        self.assertEqual(rc, 0, out)
        self.assertEqual(api.made(), [])
        self.assertEqual(self.runs, [])
        self.assertIn("warehouse janedoe-ft-test-2xs (2X-Small) TO MAKE, removed after the sweep", out)
        self.assertIn("warehouse janedoe-ft-test-xs (id-janedoe-ft-test-xs, found)", out)
        self.assertIn("warehouse abc123 (given)", out)

    def test_argv(self):
        from lfc_log_silver import flowthrough_config as fc
        s = fc.settings(fc.load(open(self.write(self.SWEEP, 500)).read()))
        pts = h.points(s, s.test, "P", self.shape, self.d)
        self.assertEqual([p.label for p in pts], ["2xs", "xs", "abc123"])
        a = pts[0].argv

        def val(k):
            return a[a.index(k) + 1]
        for k, v in (("--profile", "P"), ("--catalog", "cat"), ("--engine", "sqlserver"), ("--model", "tpce"),
                     ("--nsrc", "500"), ("--synth-producer", "gateway"), ("--synth-gateways", "2"),
                     ("--synth-capture", "ct"), ("--synth-rounds", "3"), ("--prefix", "silver"),
                     ("--synth-master", "cat.lfc_synth_masters"), ("--synth-shape", self.shape),
                     ("--out", os.path.join(self.d, "2xs.md"))):
            self.assertEqual(val(k), v, k)
        self.assertIn("--synth", a)
        self.assertNotIn("--keep", a)
        self.assertNotIn("--warehouse", a)   # filled in at run time

    def test_gateways_default_from_tables_per_gateway(self):
        from lfc_log_silver import flowthrough_config as fc
        s = fc.settings(fc.load(open(self.write("  synth: {shape: SHAPE, master: c.m, tenants: 100}")).read()))
        self.assertEqual(h.gateways_for(s, s.test, 60, 250), 24)   # 100 x 60 / 250
        s.test["synth"]["tenants"] = 2
        self.assertEqual(h.gateways_for(s, s.test, 60, 250), 1)

    def test_run_needs_yes_to_make(self):
        api = Api()
        rc, out = self.main(["run", self.write(self.SWEEP, 500), "--profile", "P", "--out-dir", self.d], api)
        self.assertEqual(rc, 2)
        self.assertIn("again with --yes", out)
        self.assertEqual((api.made(), self.runs), ([], []))

    def test_run_sweep(self):
        api = Api(have=["janedoe-ft-test-xs"])
        rc, out = self.main(["run", self.write(self.SWEEP + "\n  results: /Volumes/cat/silver/ft/", 500), "--profile", "P",
                             "--out-dir", self.d, "--yes"], api)
        self.assertEqual(rc, 0, out)
        self.assertEqual([r[r.index("--warehouse") + 1] for r in self.runs],
                         ["new-janedoe-ft-test-2xs", "id-janedoe-ft-test-xs", "abc123"])
        posts = [c for c in api.calls if c[0] == "POST"]
        self.assertEqual(len(posts), 1)
        body = posts[0][2]
        self.assertEqual((body["cluster_size"], body["enable_serverless_compute"], body["max_num_clusters"]),
                         ("2X-Small", True, 1))
        self.assertIn("RemoveAfter", [t["key"] for t in body["tags"]["custom_tags"]])
        self.assertIn(("PATCH", "/api/2.0/permissions/warehouses/new-janedoe-ft-test-2xs",
                       {"access_control_list": [{"group_name": "users", "permission_level": "CAN_VIEW"}]}), api.calls)
        self.assertIn(("DELETE", "/api/2.0/sql/warehouses/new-janedoe-ft-test-2xs"), api.calls)   # made, not kept
        self.assertNotIn(("DELETE", "/api/2.0/sql/warehouses/id-janedoe-ft-test-xs"), api.calls)
        with open(os.path.join(self.d, "results.jsonl")) as f:
            rows = [json.loads(x) for x in f]
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0]["rounds"], [{"round": 2, "land_s": 30, "silver_s": 30},
                                             {"round": 3, "land_s": 30, "silver_s": 21}])
        self.assertEqual((rows[0]["build_s"], rows[0]["epoch"], rows[0]["fail"]), (60, "1767052800", 1))
        up = [c for c in api.calls if c[0] == "UPLOAD"]
        self.assertTrue(up and up[0][1].startswith("/Volumes/cat/silver/ft/results-"))
        with open(os.path.join(self.d, "2xs.out")) as f:
            log = f.read()
        self.assertIn("a child's line", log)   # the harness's children's output lands in the log too

    def test_keep(self):
        api = Api()
        rc, out = self.main(["run", self.write(self.SWEEP.replace("rounds: 3", "rounds: 3\n  keep: true"), 500),
                             "--profile", "P", "--out-dir", self.d, "--yes"], api)
        self.assertIn("--keep", self.runs[0])
        self.assertFalse([c for c in api.calls if c[0] == "DELETE"])
        self.assertIn("kept: --cleanup 1767052800", out)

    def test_volume_shape_downloaded(self):
        api = Api()
        p = self.write("  synth: {shape: /Volumes/c/s/v/shape.tsv, master: c.m, tenants: 2}\n  warehouse: {id: w1}")
        rc, out = self.main(["plan", p, "--profile", "P", "--out-dir", self.d], api)
        self.assertEqual(rc, 0, out)
        self.assertIn(("DOWNLOAD", "/Volumes/c/s/v/shape.tsv"), api.calls)
        self.assertIn(f"--synth-shape {os.path.join(self.d, 'shape.tsv')}", out)

    def test_refusals(self):
        api = Api()
        p = self.write("  source: connection\n  warehouse: {id: w1}")   # mode merge, tables "*": jobs
        rc, out = self.main(["plan", p, "--profile", "P"], api)
        self.assertEqual(rc, 2)                                                  # plan refuses what run refuses
        self.assertIn("refused: flowthrough_test.gate: missing (run refuses)", out)
        rc, out = self.main(["run", p, "--profile", "P"], api)
        self.assertEqual(rc, 2)
        self.assertIn("flowthrough_test.gate: required to run", out)
        p = os.path.join(self.d, "plain.yaml")
        with open(p, "w") as f:
            f.write(yaml_text("").replace("flowthrough_test:\n", ""))
        rc, out = self.main(["plan", p, "--profile", "P"], api)
        self.assertEqual(rc, 2)
        self.assertIn("no flowthrough_test section", out)

    def test_plan_and_run_refuse_a_python_without_the_packages(self):   # before any connect or apply
        from zerobus_debezium import runs
        p = self.write(self.SWEEP, 500)
        for cmd in ("plan", "run"):
            connect = mock.Mock()
            out = io.StringIO()
            with mock.patch.object(runs, "need_python", return_value="python x can't import sqlglot"), \
                 contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
                rc = h.main([cmd, p, "--profile", "P", "--out-dir", self.d], vm_main=self.vm, connect=connect)
            self.assertEqual(rc, 2, cmd)
            self.assertIn("can't import sqlglot", out.getvalue())
            connect.assert_not_called()
            self.assertEqual(self.runs, [])

    def test_no_profile_in_a_workspace(self):
        from lfc_log_silver import flowthrough_config as fc
        api = Api()
        rc, out = self.main(["plan", self.write("  synth: {shape: SHAPE, master: c.m, tenants: 2}"), "--out-dir", self.d], api)
        self.assertEqual(rc, 0, out)
        self.assertNotIn("--profile", out.split("harness:")[1])
        self.assertIn("the harness picks a running warehouse", out)


class FakeHotCheck:
    """lfc_flowthrough.hot_check.HotCheck's stand-in: what the harness gives it and reads back."""
    made: list = []

    def __init__(self, tables, keep=False):
        self.tables, self.keep, self.torn = tables, keep, 0
        FakeHotCheck.made.append(self)

    def result(self):
        return {"pipelines": [{"name": "run_hot", "source": "staging"}], "rounds": [], "ok": self.ok,
                "measured": {"latency_s": 12.0 if self.ok else None, "steady_rounds": int(self.ok)},
                "teardown": ["stopped and deleted hot pipeline hp-1"] if self.torn else []}

    def teardown_quietly(self):
        self.torn += 1
        return [] if self.torn > 1 else ["stopped and deleted hot pipeline hp-1"]


class Hot(unittest.TestCase):
    """configuration flowthrough.mode auto_cdc (or hot tables): the hot check as the harness's round hook."""
    TEST = GATE + """
  synth: {shape: SHAPE, master: cat.lfc_synth_masters, tenants: 3, gateways: 2}
  warehouse: [{id: abc123}]
  rounds: 4"""

    def setUp(self):
        self.d = tempfile.mkdtemp()
        self.shape = os.path.join(self.d, "shape.tsv")
        with open(self.shape, "w") as f:
            f.write(SHAPE)
        self.hooks = []
        FakeHotCheck.made = []

    def write(self, mode="auto_cdc"):
        p = os.path.join(self.d, "ft.yaml")
        text = yaml_text(self.TEST.replace("SHAPE", self.shape))
        if mode:
            text = text.replace("  flowthrough.transport: gateway\n",
                                f"  flowthrough.transport: gateway\n  flowthrough.mode: {mode}\n")
        with open(p, "w") as f:
            f.write(text)
        return p

    def vm(self, argv, round_hook=None):
        self.hooks.append((argv, round_hook))
        print(OUTPUT)
        return 0

    def main(self, argv, ok=True):
        FakeHotCheck.ok = ok
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out), \
                mock.patch("lfc_flowthrough.hot_check.HotCheck", FakeHotCheck):
            rc = h.main(argv, vm_main=self.vm, connect=lambda p: Api())
        return rc, out.getvalue()

    def test_plan_names_the_hot_pipeline_its_staging_and_gateways_and_no_land_job(self):
        rc, out = self.main(["plan", self.write(), "--profile", "P", "--out-dir", self.d])
        self.assertEqual(rc, 0, out)
        self.assertIn("hot pipeline <run schema>_hot (AUTO CDC, continuous, CAN_VIEW for users): 60 table(s): t0, t1,", out)
        self.assertIn("  source: staging (each gateway's snapshot, then its change files)", out)
        self.assertIn("  gateways: <prefix>-gw1-<epoch>, <prefix>-gw2-<epoch> (synthetic", out)
        self.assertIn("  no land job is made", out)
        self.assertIn("--synth-engine sqlserver", out)   # the snapshot in staging too
        self.assertEqual(self.hooks, [])

    def test_no_hot_check_without_a_mode_or_hot_tables(self):
        rc, out = self.main(["plan", self.write(mode=None), "--profile", "P", "--out-dir", self.d])
        self.assertEqual(rc, 0, out)
        self.assertNotIn("hot pipeline", out)
        self.assertNotIn("--synth-engine", out)
        from lfc_log_silver import flowthrough_config as fc
        with open(self.write("merge")) as f:
            self.assertEqual(h.hot_of(fc.settings(fc.load(f.read())), self.shape), [])
        with open(self.write("hybrid")) as f:   # every synth tenant has every table: all on AUTO CDC
            self.assertEqual(len(h.hot_of(fc.settings(fc.load(f.read())), self.shape)), 60)

    def test_run_hooks_the_check_and_records_its_latency(self):
        rc, out = self.main(["run", self.write(), "--profile", "P", "--out-dir", self.d])
        self.assertEqual(rc, 0, out)
        (argv, hook), = self.hooks
        self.assertIs(hook, FakeHotCheck.made[0])
        self.assertEqual((len(hook.tables), hook.tables[0], hook.keep), (60, "t0", False))   # every table; not kept
        self.assertIn("--synth-engine", argv)
        self.assertEqual(hook.torn, 1)   # once after the run (its own last round tore it down already)
        with open(os.path.join(self.d, "results.jsonl")) as f:
            r = json.loads(f.readline())
        self.assertEqual((r["status"], r["hot"]["measured"]["latency_s"], r["hot"]["ok"]), ("run", 12.0, True))
        self.assertEqual(r["hot"]["teardown"], ["stopped and deleted hot pipeline hp-1"])
        self.assertIn("hot silver caught up every round; steady latency 12.0s (1 round(s)); teardown: stopped", out)

    def test_a_round_not_caught_up_fails_the_run(self):
        rc, out = self.main(["run", self.write(), "--profile", "P", "--out-dir", self.d], ok=False)
        self.assertEqual(rc, 1, out)
        self.assertIn("hot silver NOT caught up; steady latency none (0 round(s))", out)

    def test_a_run_that_raises_still_tears_the_check_down(self):
        def boom(argv, round_hook=None):
            raise KeyboardInterrupt
        self.vm = boom
        with self.assertRaises(KeyboardInterrupt):
            self.main(["run", self.write(), "--profile", "P", "--out-dir", self.d])
        self.assertEqual(FakeHotCheck.made[0].torn, 1)


class Ladder(unittest.TestCase):
    """The gate, a ladder's steps, growth classes, and its stop and skip rules (lfc-perf-method)."""

    def setUp(self):
        self.d = tempfile.mkdtemp()
        self.shape = os.path.join(self.d, "shape.tsv")
        with open(self.shape, "w") as f:
            f.write(SHAPE)
        self.runs = []
        self.land = lambda n: 20 + 0.1 * n
        self.silver = lambda n: 30 + 0.2 * n

    def write(self, test):
        p = os.path.join(self.d, "ft.yaml")
        with open(p, "w") as f:
            f.write(yaml_text(test.replace("SHAPE", self.shape)))
        return p

    def vm(self, argv):
        n = int(argv[argv.index("--nsrc") + 1])
        self.runs.append(n)
        print(output(n, self.land, self.silver))
        return 0

    def main(self, argv, api=None):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            rc = h.main(argv, vm_main=self.vm, connect=lambda p: api or Api())
        return rc, out.getvalue()

    def rows(self):
        with open(os.path.join(self.d, "results.jsonl")) as f:
            return [json.loads(x) for x in f]

    def ladder(self, extra="", gate=GATE):
        return self.write((gate + "\n" if gate else "") + """  synth: {shape: SHAPE, master: c.m, gateways: 2}
  warehouse: {id: w1}
  ladder: {start: 50, target: 400""" + extra + "}")

    def test_steps(self):
        self.assertEqual(lad.steps({"start": 50, "target": 800}), [50, 100, 200, 400, 800])
        self.assertEqual(lad.steps({"start": 50, "target": 1000}), [50, 100, 200, 400, 800, 1000])
        self.assertEqual(lad.steps({"start": 10, "target": 90, "factor": 3}), [10, 30, 90])
        self.assertEqual(lad.steps({"start": 5, "target": 5}), [5])

    def test_growth_class(self):
        self.assertEqual(slopes.growth_class(slopes.ratio_2x(100, 10, 200, 11)), "log/flat")
        self.assertEqual(slopes.growth_class(slopes.ratio_2x(100, 10, 200, 20)), "linear")
        self.assertEqual(slopes.growth_class(slopes.ratio_2x(100, 10, 200, 45)), "superlinear")
        self.assertAlmostEqual(slopes.ratio_2x(100, 10, 400, 40), 2.0)     # 4x N, 4x time: linear, scaled to 2x
        self.assertAlmostEqual(slopes.ratio_2x(800, 10, 1000, 12.5), 2.0)  # a last step under 2x
        self.assertIsNone(slopes.ratio_2x(100, 0, 200, 10))
        self.assertEqual(slopes.growth_class(None), "-")

    def test_steady_rounds_leave_the_warm_round_out(self):
        m = lad.steady([{"round": 2, "land_s": 90, "silver_s": 90}, {"round": 3, "land_s": 30, "silver_s": 40},
                        {"round": 4, "land_s": 34, "silver_s": 40}])
        self.assertEqual((m["land_s"], m["silver_s"], m["round_s"], m["steady_rounds"]), (32, 40, 72, 2))
        self.assertEqual(m["warm"], {"land_s": 90, "silver_s": 90, "round_s": 180})
        self.assertIsNone(lad.steady([{"round": 2, "land_s": 9, "silver_s": 9}])["round_s"])

    def test_run_refuses_without_a_gate(self):
        api = Api()
        rc, out = self.main(["run", self.ladder(gate=""), "--profile", "P", "--out-dir", self.d], api)
        self.assertEqual(rc, 2)
        self.assertIn("flowthrough_test.gate: required to run; add gate: {prediction:", out)
        self.assertEqual((api.calls, self.runs), ([], []))
        rc, out = self.main(["plan", self.ladder(gate=""), "--profile", "P", "--out-dir", self.d])
        self.assertEqual(rc, 0, out)
        self.assertIn("gate: missing; run refuses", out)

    def test_plan_shows_the_gate_and_steps(self):
        rc, out = self.main(["plan", self.ladder(", budget_s: 900"), "--profile", "P", "--out-dir", self.d])
        self.assertEqual(rc, 0, out)
        self.assertIn("  decision: warehouse size", out)
        self.assertIn("steps 50, 100, 200, 400 on one warehouse", out)
        self.assertIn("round budget 900s", out)
        self.assertIn("--nsrc 400", out)
        self.assertEqual(self.runs, [])

    def test_linear_ladder_runs_every_step(self):
        rc, out = self.main(["run", self.ladder(), "--profile", "P", "--out-dir", self.d])
        self.assertEqual(rc, 0, out)
        self.assertEqual(self.runs, [50, 100, 200, 400])
        rows = self.rows()
        self.assertEqual([r["status"] for r in rows], ["run"] * 4)
        self.assertEqual(rows[0]["gate"]["decision"], "warehouse size")
        self.assertEqual(rows[1]["step"], {"index": 1, "vary": "tenants", "value": 100, "tenants": 100, "warehouse": "w1"})
        self.assertEqual(rows[0]["workload"], "synth:tpce shape shape.tsv capture ct")
        self.assertEqual(rows[1]["measured"]["round_s"], 80)            # 30 + 50 steady; the warm round apart
        self.assertEqual(rows[1]["measured"]["warm"]["round_s"], 120)
        self.assertIsNone(rows[1]["predicted"])                          # one step before it: no fit
        self.assertAlmostEqual(rows[2]["predicted"]["round_s"], rows[2]["measured"]["round_s"], delta=2)
        self.assertEqual({g["class"] for g in rows[3]["growth"]}, {"linear"})
        self.assertNotIn("growth", rows[0])
        self.assertIn("growth 200 -> 400 tenants", out)
        self.assertIn("every step run", out)

    def test_superlinear_stops_the_ladder(self):
        self.silver = lambda n: 10 + n * n / 100
        rc, out = self.main(["run", self.ladder(), "--profile", "P", "--out-dir", self.d])
        self.assertEqual(rc, h.SUPERLINEAR_EXIT, out)
        rows = self.rows()
        stop = next(i for i, r in enumerate(rows) if r.get("growth") and "superlinear" in {g["class"] for g in r["growth"]})
        self.assertEqual(self.runs, [r["step"]["value"] for r in rows[:stop + 1]])
        self.assertTrue(all(r["status"] == "not run" and "design problem" in r["reason"] for r in rows[stop + 1:]))
        self.assertTrue(rows[stop + 1:])
        self.assertIn("ladder stopped: silver, round grew superlinearly from 50 to 100 tenants", out)
        self.runs = []
        rc, out = self.main(["run", self.ladder(", continue_on_superlinear: true, budget_s: 5000"), "--profile", "P", "--out-dir", self.d])
        self.assertEqual((rc, self.runs), (0, [50, 100, 200, 400]))

    def test_steps_over_the_budget_are_predicted_not_run(self):
        # steady rounds 65 s at 50 and 80 s at 100: the fit gives 110 s at 200 (under the budget: run); with 200's
        # 110 s, 170 s at 400 (over: predicted)
        rc, out = self.main(["run", self.ladder(", budget_s: 120"), "--profile", "P", "--out-dir", self.d])
        self.assertEqual(rc, 0, out)
        self.assertEqual(self.runs, [50, 100, 200])
        rows = self.rows()
        self.assertEqual([r["status"] for r in rows], ["run", "run", "run", "predicted"])
        self.assertEqual((rows[3]["step"]["value"], rows[3]["predicted"]["round_s"], rows[3]["budget_s"]), (400, 170, 120))
        self.assertNotIn("measured", rows[3])
        self.assertIn("predicted, not run", out)

    def test_a_failed_step_stops_the_ladder(self):
        def vm(argv):
            print(output(50, self.land, self.silver) + "FAIL silver-3 rows differ\n")
            return 0
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            rc = h.main(["run", self.ladder(), "--profile", "P", "--out-dir", self.d], vm_main=vm, connect=lambda p: Api())
        self.assertEqual(rc, 1)
        self.assertEqual([r["status"] for r in self.rows()], ["run", "not run", "not run", "not run"])

    def test_rules(self):
        from lfc_log_silver import flowthrough_config as fc

        def errs(test):
            return fc.test_rules({"flowthrough_test": test})
        syn = {"shape": "s", "master": "c.m"}
        self.assertEqual(errs({"synth": syn, "ladder": {"start": 2, "target": 8}, "warehouse": {"size": "xs"}}), [])
        self.assertIn("flowthrough_test.ladder: one variable a sweep; a ladder over tenants runs on one warehouse (got 2)",
                      errs({"synth": syn, "ladder": {"start": 2, "target": 8}, "warehouse": [{"size": "xs"}, {"size": "s"}]}))
        self.assertIn("flowthrough_test.synth.tenants: the ladder gives the tenants; leave it out",
                      errs({"synth": {**syn, "tenants": 4}, "ladder": {"start": 2, "target": 8}}))
        self.assertIn("flowthrough_test.synth.tenants: required without a ladder", errs({"synth": syn}))
        self.assertIn("flowthrough_test.ladder.target: at least start (8)", errs({"synth": syn, "ladder": {"start": 8, "target": 2}}))
        self.assertIn("flowthrough_test.rounds: a ladder needs 3 or more (the first measured round warms, later ones are fit)",
                      errs({"synth": syn, "ladder": {"start": 2, "target": 8}, "rounds": 2}))
        with self.assertRaises(fc.ConfigError):
            fc.load(yaml_text(GATE + "\n  synth: {shape: s, master: c.m}\n  ladder: {start: 2, target: 8}\n"
                              "  warehouse: [{size: xs}, {size: s}]"))

    def test_the_waits_must_be_positive_whole_seconds(self):
        from lfc_log_silver import flowthrough_config as fc

        def errs(test):
            return fc.test_rules({"flowthrough_test": test})
        self.assertIn("flowthrough_test.wait_s: a positive whole number of seconds", errs({"wait_s": 0}))
        self.assertIn("flowthrough_test.snapshot_wait_s: a positive whole number of seconds", errs({"snapshot_wait_s": -5}))
        self.assertIn("flowthrough_test.wait_s: a positive whole number of seconds", errs({"wait_s": 1.5}))
        self.assertIn("flowthrough_test.wait_s: a positive whole number of seconds", errs({"wait_s": True}))
        self.assertFalse([x for x in errs({"wait_s": 1200, "snapshot_wait_s": 2400}) if "wait" in x])

    def test_the_skills_example_is_valid(self):
        from lfc_log_silver import flowthrough_config as fc
        ex = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "lfc-perf-method", "examples", "ladder.yaml")
        with open(ex) as f:
            s = fc.settings(fc.load(f.read()))
        self.assertEqual(lad.steps(s.test["ladder"]), [50, 100, 200, 400, 800])
        self.assertTrue(h.gate_of(s.test))



class ConnectionWaits(unittest.TestCase):
    """connection_main hands the check the config's waits (flowthrough_test.wait_s, snapshot_wait_s) or the defaults, and
    the plan text shows them."""

    class Fake:
        made = []

        def __init__(self, text, w, session, runner, **kw):
            self.kw = kw
            ConnectionWaits.Fake.made.append(self)

        def run(self):
            pass

        def result(self):
            return {"ok": True, "measured": {"latency_s": 1.0, "steady_rounds": 1}}

        def times_text(self):
            return ""

    def run_with(self, test):
        from lfc_log_silver import flowthrough_config as fc
        ex = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "examples", "e2e-merge-connection.yaml")
        with open(ex) as f:
            text = f.read()
        s = fc.settings(fc.load(text))
        a = SimpleNamespace(cmd="run", yes=True, profile="P", out_dir=tempfile.mkdtemp())
        self.Fake.made = []
        out = io.StringIO()
        with mock.patch.object(h, "connection_refusals", return_value=[]), \
             mock.patch.object(h, "workspace", return_value=object()), \
             mock.patch.object(h, "source_runner", return_value=None), \
             mock.patch.object(h, "Warehouse") as wh, mock.patch("lfc_rest.Rest.of", return_value=object()), \
             contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            wh.pick.return_value = SimpleNamespace(id="w1")
            h.connection_main(a, text, s, test, check=self.Fake)
        return self.Fake.made[0].kw, out.getvalue()

    def test_the_configured_waits_reach_the_check_and_the_plan_text(self):
        kw, out = self.run_with({"rounds": 3, "wait_s": 1200, "snapshot_wait_s": 2400})
        self.assertEqual((kw["wait_s"], kw["snapshot_wait_s"]), (1200.0, 2400.0))
        self.assertIn("waits: a change round reaches silver within 1200 s (flowthrough_test.wait_s), the snapshot within "
                      "2400 s (flowthrough_test.snapshot_wait_s)", out)

    def test_without_them_the_defaults_are_the_checks(self):
        kw, out = self.run_with({"rounds": 3})
        self.assertEqual((kw["wait_s"], kw["snapshot_wait_s"]), (900.0, 1800.0))
        self.assertIn("a change round reaches silver within 900 s", out)


class HistoryRecord(unittest.TestCase):
    """result["history"] for an SCD type 2 run: from the check's summary (connection) or the run's own claim lines
    (a synthetic run); None for a deployment that keeps no history; a failure when the claims are missing."""

    def test_no_history_is_no_record(self):
        self.assertIsNone(h.history_of_hot({"ok": True}, False))
        self.assertIsNone(h.history_of_output("PASS history-t1: x\n", False))

    def test_a_connection_check_summary_is_the_record(self):
        self.assertEqual(h.history_of_hot({"history": {"ok": True, "rounds": [0]}}, True),
                         {"ok": True, "rounds": [0]})
        self.assertFalse(h.history_of_hot({"history": {"ok": False, "problems": ["x"]}}, True)["ok"])

    def test_a_connection_check_with_no_summary_fails(self):
        got = h.history_of_hot({"ok": True}, True)
        self.assertFalse(got["ok"])
        self.assertIn("recorded no history claim", got["error"])

    def test_output_claims_pass_when_none_fails(self):
        text = "PASS history-t1: every version equals\nPASS history-current-t1-3: equal\nFAIL history-t2: differs\n"
        got = h.history_of_output(text, True)
        self.assertFalse(got["ok"])
        self.assertEqual((got["claims"], got["failed"]), (3, ["history-t2"]))
        self.assertTrue(h.history_of_output("PASS history-t1: x\nPASS history-current-t1-3: y\n", True)["ok"])

    def test_output_with_no_history_claim_is_a_failure(self):
        got = h.history_of_output("PASS changes-1: events\nPASS silver-1: rows\n", True)
        self.assertFalse(got["ok"])
        self.assertEqual(got["claims"], 0)
        self.assertIn("no history claim", got["error"])


if __name__ == "__main__":
    unittest.main()
