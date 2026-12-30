"""Offline checks of lfc_flowthrough.harness: a flowthrough_test section mapped onto the zerobus_debezium.vm
harness's argv, plan making nothing, warehouses found or made only with --yes and removed unless keep, rounds read
from the harness's output, results written.

    python3 -m unittest discover -s skills/lfc-flowthrough/tests
"""
import contextlib
import io
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from lfc_flowthrough import _skills as skills

skills.add()
from lfc_flowthrough import harness as h  # noqa: E402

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

    SWEEP = """  synth: {shape: SHAPE, master: cat.lfc_synth_masters, tenants: 500, gateways: 2}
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
        p = self.write("  source: connection\n  warehouse: {id: w1}")
        rc, out = self.main(["plan", p, "--profile", "P"], api)
        self.assertEqual(rc, 2)
        self.assertIn("not mapped onto the harness yet", out)
        p = os.path.join(self.d, "plain.yaml")
        with open(p, "w") as f:
            f.write(yaml_text("").replace("flowthrough_test:\n", ""))
        rc, out = self.main(["plan", p, "--profile", "P"], api)
        self.assertEqual(rc, 2)
        self.assertIn("no flowthrough_test section", out)

    def test_no_profile_in_a_workspace(self):
        from lfc_log_silver import flowthrough_config as fc
        api = Api()
        rc, out = self.main(["plan", self.write("  synth: {shape: SHAPE, master: c.m, tenants: 2}"), "--out-dir", self.d], api)
        self.assertEqual(rc, 0, out)
        self.assertNotIn("--profile", out.split("harness:")[1])
        self.assertIn("the harness picks a running warehouse", out)


if __name__ == "__main__":
    unittest.main()
