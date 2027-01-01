"""Parts (a) spec and (b) hot work with parts (c) merge and (d) test absent (docs/flowthrough-parts.md): in a fresh
interpreter where the merge tier, the test code and the composing apply can't be imported, a mode auto_cdc config is
planned, and its hot pipelines are made and given their table lists from the gateways' staging alone (hot.hot_up:
no round, no land job), on fakes."""
from __future__ import annotations

import os
import subprocess
import sys
import textwrap
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..", "scripts")

ABSENT = ["lfc_flowthrough.rounds", "lfc_flowthrough.deploy", "lfc_flowthrough.harness", "lfc_flowthrough.ladder",
          "lfc_log_silver.flowthrough", "lfc_log_silver.flowthrough_run", "lfc_gateway_control", "zerobus_debezium"]

PROGRAM = textwrap.dedent("""
    import importlib.abc, json, sys
    from unittest import mock
    ABSENT = %r

    class Absent(importlib.abc.MetaPathFinder):
        def find_spec(self, name, path=None, target=None):
            if any(name == a or name.startswith(a + ".") for a in ABSENT):
                raise ImportError(f"{name}: absent in a hot-only deployment")
            return None

    sys.meta_path.insert(0, Absent())
    sys.path.insert(0, %r)
    from lfc_flowthrough import skill_paths
    skill_paths.add()
    from lfc_log_silver import flowthrough_plan as fp
    from lfc_flowthrough import hot

    dest = {"destination_catalog": "cat", "destination_schema": "silver"}
    config = {"name": "ft", "catalog": "cat", "schema": "silver",
              "configuration": {"flowthrough.mode": "auto_cdc", "flowthrough.capture": "ct",
                                "flowthrough.transport": "gateway", "flowthrough.gateway.tables_per_gateway": "4",
                                "flowthrough.round_minutes": "10", "flowthrough.hot.flows_per_pipeline": "10"},
              "ingestion_definition": {"connection_name": "src-conn", "connector_type": "FLOWTHROUGH",
                                       "source_type": "SQLSERVER",
                                       "objects": [{"schema": {"source_catalog": "db", "source_schema": t, **dest,
                                                               "include_tables": [{"exact_name": "a"},
                                                                                  {"exact_name": "b"}]}}
                                                   for t in ("t1", "t2")]}}
    p = fp.plan(config, epoch=1000)
    n = fp.names(p)
    made, synced = [], {}
    api = mock.MagicMock()
    with mock.patch("lfc_change_source.pipeline.create", side_effect=lambda a, s: made.append(s) or "pid"), \\
         mock.patch("lfc_change_source.pipeline.spec", return_value={"continuous": False}), \\
         mock.patch("lfc_change_source.pipeline.edit"), \\
         mock.patch("lfc_change_source.pipeline.newest_update", return_value=None), \\
         mock.patch("lfc_change_source.pipeline.start_update"), \\
         mock.patch("lfc_change_source.jobs.upload_file"), \\
         mock.patch("lfc_rest.Rest.of", return_value=api):
        hots = []
        for h in p.hot:
            d = {"name": h.name, "flows": list(h.flows), "tables_json": f"/Workspace/x/hot/{h.name}.json",
                 "source": h.source, "gateways": list(h.gateways)}
            d["id"] = hot.ensure(api, n, d, "/Workspace/x", [])
            hots.append(d)

        class Session:
            def sql(self, text):
                return type("R", (), {"collect": lambda self: []})()

        gws = [{"name": g.name, "id": f"id-{g.name}", "tenants": list(g.tenants)} for g in p.gateways]
        deploy = {"catalog": n["catalog"], "control": n["control"], "database": "db", "log": n["log"],
                  "hot": hots, "gateways": gws, "absent": []}
        cols = [["id", "INT", "c1"], ["v", "STRING", "c2"]]
        entries = lambda root: {("db", t, x): {"id": f"{t}{x}", "keys": ["id"], "columns": cols}
                                for g in gws if root.endswith(g["id"]) for t in g["tenants"] for x in ("a", "b")}
        with mock.patch("lfc_watch.core.staging_root", side_effect=lambda api, gid: f"/Volumes/cat/st/{gid}"), \
             mock.patch("lfc_change_source.gateway_staging.schemas", side_effect=lambda s, root: entries(root)), \
             mock.patch("lfc_change_source.gateway_staging.newest_snapshots",
                        side_effect=lambda s, root: {e["id"]: "100" for e in entries(root).values()}), \
             mock.patch("lfc_change_source.jobs.upload_file", side_effect=lambda a, p, b: written.append(json.loads(b))):
            written = []
            up = hot.hot_up(None, Session(), deploy)   # no round: the lists from staging alone
            synced = up["pipelines"]
    loaded = sorted(m for m in sys.modules if any(m == a or m.startswith(a + ".") for a in ABSENT))
    logs = sorted({x["gateway_root"] for lst in written for e in lst for x in e["logs"]})
    snaps = sorted({x["path"] for lst in written for e in lst for x in e["snapshot"]["staging"]})
    print(json.dumps({"hot": [list(h.flows) for h in p.hot], "made": [s["name"] for s in made],
                      "source": sorted({h.source for h in p.hot}), "gateways": len(gws), "logs": logs,
                      "snapshots": len(snaps), "skipped": up["not_auto_cdc"], "sources": sorted({s["configuration"]["cdc.source"] for s in made}),
                      "started": sorted(k for k, v in synced.items() if v["started"]), "loaded": loaded}))
""")


class HotWithoutMergeAndTest(unittest.TestCase):
    def test_spec_and_hot_build_a_hot_deployment_with_merge_and_test_absent(self):
        import json
        r = subprocess.run([sys.executable, "-c", PROGRAM % (ABSENT, SCRIPTS)], capture_output=True, text=True,
                           timeout=120)
        self.assertEqual(r.returncode, 0, r.stderr)
        got = json.loads(r.stdout.strip().splitlines()[-1])
        self.assertEqual(got["loaded"], [])
        # mode auto_cdc: every table hot
        self.assertEqual(sorted(x for flows in got["hot"] for x in flows), ["a", "b"])
        self.assertEqual(len(got["made"]), len(got["hot"]))
        self.assertEqual(got["started"], got["made"])
        # the gateway route: every hot pipeline on the gateways' staging, its snapshot and change files, no land job
        self.assertEqual((got["source"], got["sources"]), (["staging"], ["staging"]))
        self.assertEqual(len(got["logs"]), got["gateways"])
        self.assertEqual(got["snapshots"], 4)                                    # t1, t2 x a, b
        self.assertEqual(got["skipped"], [])


class ImportedAlone(unittest.TestCase):
    def test_apply_rounds_and_hot_import_before_the_siblings_are_on_the_path(self):
        # a caller imports apply, then skill_paths.add() (deploy.settings) puts lfc_change_source and the rest on the path
        r = subprocess.run([sys.executable, "-I", "-c", f"import sys; sys.path.insert(0, {SCRIPTS!r}); "
                            "from lfc_flowthrough import deploy, hot, rounds"], capture_output=True, text=True,
                           timeout=60)
        self.assertEqual(r.returncode, 0, r.stderr)


if __name__ == "__main__":
    unittest.main()
