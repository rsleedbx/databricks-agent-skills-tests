"""The callers offline: runs (engines, routes, a run's result file read, ports), matrix's summary and records,
run_all's page rows, and sweep's plan against a fake workspace and host.

    python -m pytest skills/zerobus-debezium-test/tests/test_callers.py
"""
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))

from zerobus_debezium import matrix, names, run_all, runs, settings, sweep  # noqa: E402

REPORT = """# zerobus_debezium.vm run 1795989963 (CockroachDB)

- Source: CockroachDB CockroachDB CCL v25.4.13 (x86_64-pc-linux-gnu, built 2026/07/14), image docker.io/x:v25.4.13
- Model: shop at SF 0.001, filled by lfc-source-datagen's fill.py; gold: customer_orders

| Claim | Result | Observation |
|---|---|---|
| `round-1` | PASS | 4 events |
| `history` | FAIL | 2 of 17 versions differ |
| `move` | PASS | moved |
"""


class Runs(unittest.TestCase):
    def test_engines_by_either_name(self):
        self.assertEqual([runs.engine(x) for x in ("crdb", "yb", "mssql", "postgres")],
                         ["cockroachdb", "yugabytedb", "sqlserver", "postgres"])
        with self.assertRaises(ValueError):
            runs.engine("sqlite")

    def test_routes(self):
        self.assertEqual(runs.route("cockroachdb", []), ["--silver", "merge"])
        self.assertEqual(runs.route("postgres", []), ["--silver", "merge", "--snap", "remote_query"])
        self.assertEqual(runs.route("yugabytedb", ["--silver", "merge"]), ["--snap", "remote_query", "--sink", "zerobus"])
        self.assertEqual(runs.route("informix", []), ["--silver", "merge"])   # files: export.py's CSV
        self.assertEqual(runs.route("postgres", ["--snap", "remote_query", "--silver", "merge"]), [])
        self.assertEqual(runs.route("postgres", ["--silver=pipeline", "--snap=files"]), [])   # the = form too
        for e in settings.VM_RUNS:   # every engine's route is one vm.py runs
            from zerobus_debezium import vm
            argv = ["--catalog", "c", "--vm-ip", "203.0.113.1", "--engine", e, *runs.route(e, [])]
            self.assertEqual(vm.refuse(settings.parse(argv)), "", e)

    def test_a_result_file(self):
        with tempfile.TemporaryDirectory() as d:
            md, log = os.path.join(d, "r.md"), os.path.join(d, "r.log")
            open(md, "w").write(REPORT)
            open(log, "w").write("run 1795989963: schema c.s, ...\nPASS round-1: 4 events\n")
            r = runs.result("crdb", md, log, 1, 12)
        self.assertEqual((r.passed, r.failed, r.epoch, r.rc, r.minutes, r.gold), (2, 1, "1795989963", 1, 12,
                                                                                 "customer_orders"))
        self.assertEqual(r.first_failure, "history: 2 of 17 versions differ")
        self.assertEqual(r.failures, ["history: 2 of 17 versions differ"])
        self.assertTrue(r.version.startswith("CockroachDB CockroachDB CCL v25.4.13"))

    def test_no_report_the_logs_first_stop(self):
        with tempfile.TemporaryDirectory() as d:
            log = os.path.join(d, "r.log")
            open(log, "w").write("starting\nvm: --silver merge only so far\n")
            r = runs.result("x", os.path.join(d, "none.md"), log, 2)
        self.assertEqual((r.passed, r.failed, r.first_failure), (0, 0, "vm: --silver merge only so far"))

    def test_ports_wrap_in_the_range(self):
        p = runs.ports(30062)
        self.assertEqual([next(p) for _ in range(4)], [30062, 30063, 30040, 30041])

    def test_runs_start_apart_from_one_copy(self):
        with tempfile.TemporaryDirectory() as d:
            skills = os.path.join(d, "skills")
            os.makedirs(os.path.join(skills, "a"))
            open(os.path.join(skills, "a", "f.txt"), "w").write("x")
            rs = runs.Runs(os.path.join(d, "out"), skills)
            try:
                self.assertTrue(os.path.exists(os.path.join(rs.copy, "skills", "a", "f.txt")))
                open(os.path.join(skills, "a", "f.txt"), "w").write("edited")   # the copy keeps what it had
                self.assertEqual(open(os.path.join(rs.copy, "skills", "a", "f.txt")).read(), "x")
                starts = []
                import subprocess
                real = subprocess.Popen
                subprocess.Popen = lambda *a, **k: starts.append(__import__("time").time()) or real(["true"])
                try:
                    rs.start("one", [], 30040)
                    rs.start("two", [], 30041)
                finally:
                    subprocess.Popen = real
                self.assertGreaterEqual(starts[1] - starts[0], runs.GAP_S - 0.01)   # their epochs differ
                rs.wait(every=0.1, say=lambda _: None)
                self.assertEqual(sorted(rs.done), ["one", "two"])
                with self.assertRaises(ValueError):
                    rs.start("one", [], 30042)   # one name a run
            finally:
                rs.close()
            self.assertFalse(os.path.exists(rs.copy))

    def test_the_next_start_waits_for_the_last_epoch(self):   # a run's epoch comes after its sign-in
        import time
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(os.path.join(d, "skills"))
            rs = runs.Runs(os.path.join(d, "out"), os.path.join(d, "skills"))
            try:
                rs.last_name = "one"
                e = int(time.time()) + 5
                open(os.path.join(rs.results, "one.log"), "w").write(f"x\nrun {e}: schema c.s\n")
                slept = []
                rs.after_last_epoch(sleep=slept.append)
                self.assertGreater(slept[-1], 4)   # until the second after its epoch
            finally:
                rs.close()

    def test_close_stops_what_still_runs_first(self):   # a Ctrl-C between starts: no run left under a removed copy
        import subprocess
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(os.path.join(d, "skills"))
            rs = runs.Runs(os.path.join(d, "out"), os.path.join(d, "skills"))
            real = subprocess.Popen
            subprocess.Popen = lambda *a, **k: real(["sleep", "60"], **{x: k[x] for x in ("stdout", "start_new_session")})
            try:
                rs.start("long", [], 30040)
            finally:
                subprocess.Popen = real
            p = rs.running["long"][0]
            rs.close()
            self.assertIsNotNone(p.poll())
            self.assertEqual(rs.running, {})
            self.assertIn("long", rs.done)


class Matrix(unittest.TestCase):
    def test_summary_and_record(self):
        r = runs.Result("pg-tpch-n2", 1, 30, 1, "history: differ", "1795989963", "PostgreSQL 17.2", 9, "g")
        self.assertIn("| pg | tpch | 2 | 1 | 30 | 1 | history: differ | 9 |", matrix.summary([(("pg", "tpch", 2), r)]))
        s = settings.parse(["--catalog", "c", "--vm-ip", "x", "--engine", "postgres", "--model", "tpch", "--nsrc", "2",
                            "--silver", "merge", "--snap", "remote_query"])
        rec = matrix.record(s, r, "2026-12-01-zerobus-matrix")
        self.assertEqual((rec["outcome"], rec["subject"]["engine"], rec["setup"]["topology"], rec["error"]),
                         ("fail", "postgres", "n:1", "history: differ"))
        self.assertEqual(rec["setup"]["layers"], ["bronze", "silver", "gold"])
        self.assertNotIn("1795989963", str(rec))   # no names, no epochs

    def test_args_pass_the_rest_through(self):
        a, rest = matrix.args(["--profile", "p", "--catalog", "c", "--vm-ip", "x", "--rounds", "3", "--keep"])
        self.assertEqual((a.parallel, rest), (2, ["--rounds", "3", "--keep"]))


class RunAll(unittest.TestCase):
    def test_rows_go_under_the_tables_header(self):
        r = runs.Result("crdb", 0, 57, 0, "", "1795989963", "CockroachDB CockroachDB CCL v25.4.13 (x86_64)")
        self.assertEqual(run_all.version(r), "CockroachDB v25.4.13")
        new = run_all.rows({"crdb": r}, "abc1234", "Cloud VM")
        self.assertIn("| `abc1234` | CockroachDB v25.4.13 | Debezium Server → Zerobus (gRPC) | Cloud VM → serverless "
                      "| 57 of 57 | 1795989963, [run_all.py]", new[0])
        with tempfile.TemporaryDirectory() as d:
            page = os.path.join(d, "p.md")
            open(page, "w").write("# x\n\n| a |\n|---|\n\n## Successful runs\n\n| Date |\n|---|\n| old |\n")
            self.assertTrue(run_all.record(page, new))
            got = open(page).read().split("\n")
        self.assertEqual(got[3], "|---|")   # the table above the section is left alone
        self.assertEqual(got[got.index("| Date |") + 2], new[0])
        self.assertEqual(got[got.index("| Date |") + 3], "| old |")


class Summary(unittest.TestCase):
    def test_every_failure_listed(self):
        a = run_all.args(["--profile", "p", "--catalog", "c", "--vm-ip", "x"])[0]
        r = runs.Result("pg", 1, 54, 2, "a: x", "1", "", failures=["a: x", "b: y"])
        text = run_all.summary(a, [], "unknown", "not a git checkout", 0, "\nPASS z", {"pg": r}, [])
        self.assertIn("## pg failures\n\n- a: x\n- b: y", text)
        self.assertIn("`unknown` (with uncommitted changes)", text)


class FakeApi:
    def __init__(self):
        self.calls = []

    def me(self):
        return {"userName": "r.lee@example.com"}

    def pages(self, path, key, limit=None, **q):
        data = {"/api/2.0/pipelines": [{"name": f"rlee-pg-tpch-dbz-silver-{OLD}", "pipeline_id": "p1"},
                                       {"name": f"rlee-pg-tpch-dbz-silver-{NEW}", "pipeline_id": "p2"}],
                "/api/2.1/jobs/list": [{"job_id": 7, "settings": {"name": f"rlee-pg-tpch-dbz-silver-{OLD}-merge"}},
                                       {"job_id": 8, "settings": {"name": "someone-elses-job"}}],
                "/api/2.1/unity-catalog/connections": [{"name": f"rlee-pg-dbz-{OLD}"}, {"name": f"other-pg-dbz-{OLD}"}],
                "/api/2.1/unity-catalog/schemas": [{"name": f"rlee_pg_tpch_dbz_{OLD}_silver1"},
                                                   {"name": f"rlee_pg_tpch_dbz_{KEPT}"}, {"name": "default"}]}
        yield from data.get(path, [])

    def get(self, path, /, **q):
        if "ServicePrincipals" in path:
            return {"Resources": [{"id": "9", "displayName": f"rlee-zerobus-dbz-{OLD}"}]}
        if path == "/api/2.0/workspace/list" and q.get("path", "").endswith("/flowthrough"):
            return {"objects": [{"path": f"/Users/r.lee@example.com/flowthrough/FlowThrough c.rlee_pg_tpch_dbz_{OLD}"
                                         "_silver1.lvdash.json", "object_type": "DASHBOARD", "resource_id": "d9"},
                                {"path": "/Users/r.lee@example.com/flowthrough/FlowThrough c.mine.lvdash.json",
                                 "object_type": "DASHBOARD", "resource_id": "d8"}]}
        if path == "/api/2.0/workspace/list":
            return {"objects": [{"path": f"/Users/r.lee@example.com/pg_dbz_{OLD}"},
                                {"path": "/Users/r.lee@example.com/notes"}]}
        return {}

    def post(self, path, body=None, **q):
        self.calls.append(("POST", path, body))

    def delete(self, path, **q):
        self.calls.append(("DELETE", path))


NOW = 1795990000
OLD, NEW, KEPT = NOW - 10000, NOW - 60, NOW - 20000


class Sweep(unittest.TestCase):
    def run_sweep(self, *flags, go=None):
        a = sweep.args(["--profile", "p", "--catalog", "c", *flags])
        api, out = FakeApi(), []
        sw = sweep.Sweep(a, now=NOW)
        import builtins
        real = builtins.print
        builtins.print = lambda *x, **k: out.append(" ".join(map(str, x)))
        try:
            if go:
                sweep.sweep_host(sw, go, names.patterns("rlee"), "podman")
            sweep.sweep_workspace(sw, api, names.patterns("rlee"), "rlee", "r.lee@example.com", "c")
        finally:
            builtins.print = real
        return out, api.calls

    def test_the_plan_removes_nothing(self):
        out, calls = self.run_sweep("--keep-runs", str(KEPT))
        self.assertEqual(calls, [])
        want = {f"would remove  pipeline rlee-pg-tpch-dbz-silver-{OLD}",
                f"would remove  job rlee-pg-tpch-dbz-silver-{OLD}-merge",
                f"would remove  connection rlee-pg-dbz-{OLD}", f"would remove  service principal rlee-zerobus-dbz-{OLD}",
                f"would remove  folder /Users/r.lee@example.com/pg_dbz_{OLD}",
                f"would remove  schema c.rlee_pg_tpch_dbz_{OLD}_silver1",
                f"would remove  dashboard /Users/r.lee@example.com/flowthrough/FlowThrough c.rlee_pg_tpch_dbz_{OLD}"
                "_silver1.lvdash.json"}
        self.assertEqual(set(out), want)   # the young run, the kept one and others' objects are left

    def test_apply_and_only_runs(self):
        out, calls = self.run_sweep("--apply", "--only-runs", str(KEPT))
        self.assertEqual(out, [f"removed  schema c.rlee_pg_tpch_dbz_{KEPT}"])
        self.assertEqual(len(calls), 1)

    def test_the_host(self):
        ran = []

        def go(cmd):
            ran.append(cmd)
            if "ps -a" in cmd:
                return f"rlee-pg-{OLD}\nrlee-debezium2-{OLD}-s1\nrlee-pg-{NEW}\nother-pg-{OLD}\n"
            if "network ls" in cmd:
                return f"rlee-pg-dbz-{OLD}\n"
            if cmd.startswith("ls -d"):
                return f"/tmp/dbz-rlee-pg-{OLD}\n/tmp/dbz-other-pg-{OLD}\n"
            return ""
        out, _ = self.run_sweep("--apply", go=go)
        self.assertIn(f"removed  container rlee-debezium2-{OLD}-s1", out)
        self.assertIn(f"removed  host dir /tmp/dbz-rlee-pg-{OLD}", out)
        self.assertIn(f"podman run --rm -v /tmp:/p docker.io/library/alpine:3 rm -rf /p/dbz-rlee-pg-{OLD}", ran)
        self.assertFalse([c for c in ran if "sudo" in c])
        self.assertNotIn(f"removed  container rlee-pg-{NEW}", out)
        self.assertFalse([c for c in ran if "other-" in c])

    def test_rm_only_below_a_folder(self):
        for bad in ("/", "/tmp", "tmp/x", "/tmp/.."):
            with self.assertRaises(ValueError):
                sweep.rm_from_container("podman", bad)

    def test_epoch_of(self):
        self.assertEqual(names.epoch_of(f"rlee_pg_tpch_dbz_{OLD}_silver1"), OLD)
        self.assertIsNone(names.epoch_of("default"))


if __name__ == "__main__":
    unittest.main()
