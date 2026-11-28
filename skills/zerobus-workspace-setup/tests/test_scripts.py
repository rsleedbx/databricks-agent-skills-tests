"""zerobus-workspace-setup offline: enable.py, grant.py and check.py against a fake Rest (no workspace, no network: the
check runs with --interfaces "" so it opens no socket). A plan changes nothing; --apply makes the calls."""
import io
import os
import sys
import unittest
from contextlib import redirect_stdout

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-rest", "scripts"))

import check
import enable
import grant
from lfc_rest import Rest


class Fake:
    def __init__(self, settings=None, grants=None, table=None, sp=None):
        self.calls, self.settings, self.grants = [], settings or {}, grants or {}
        self.table, self.sp = table, sp
        self.rest = Rest(self.do, name="fake", host="https://fake.example")

    def do(self, method, path, query, body, **kw):
        self.calls.append((method, path, body))
        if path.startswith("/api/2.1/settings/") and method == "GET":
            name = path.rsplit("/", 1)[1]
            return {"boolean_val": {"value": self.settings[name]}} if name in self.settings else {}
        if path.startswith("/api/2.1/settings/") and method == "PATCH":
            self.settings[path.rsplit("/", 1)[1]] = True
            return {}
        if "/permissions/" in path and method == "GET":
            return {"privilege_assignments": [{"privileges": self.grants.get(path, [])}]}
        if path.endswith("current-metastore-assignment"):
            return {"metastore_id": "m1", "workspace_id": 42}
        if path.endswith("metastore_summary"):
            return {"cloud": "aws", "region": "us-east-1"}
        if path.endswith("__databricks_managed_storage_location"):
            return {"url": "s3://root/"}
        if "/tables/" in path:
            if self.table is None:
                raise Exception("TABLE_DOES_NOT_EXIST")
            return self.table
        if path == "/api/2.0/preview/scim/v2/ServicePrincipals":
            return {"Resources": [self.sp] if self.sp else []}
        return {}


def out_of(fn, *a, **kw):
    buf = io.StringIO()
    with redirect_stdout(buf):
        rc = fn(*a, **kw)
    return rc, buf.getvalue()


class ZerobusScripts(unittest.TestCase):
    def test_enable_plan_then_apply(self):
        api = Fake(settings={"zerobus_ingest_core": False})
        rc, out = out_of(enable.main, ["core"], api=api.rest)
        self.assertEqual(rc, 0)
        self.assertIn("plan: turn on", out)
        self.assertFalse([c for c in api.calls if c[0] == "PATCH"])
        rc, out = out_of(enable.main, ["core", "--apply"], api=api.rest)
        patches = [c for c in api.calls if c[0] == "PATCH"]
        self.assertEqual(patches[0][1], "/api/2.1/settings/zerobus_ingest_core")
        self.assertEqual(patches[0][2], {"name": "zerobus_ingest_core", "boolean_val": {"value": True}})
        self.assertIn("-> true (set here)", out)

    def test_grant_plan_lists_only_what_is_missing(self):
        cat_path = "/api/2.1/unity-catalog/permissions/catalog/c"
        api = Fake(grants={cat_path: ["USE_CATALOG"]})
        rc, out = out_of(grant.main, ["--table", "c.s.t", "--sp", "app1"], api=api.rest)
        self.assertEqual(rc, 0)
        self.assertIn("already: USE_CATALOG", out)
        self.assertIn("grant: USE_SCHEMA", out)
        self.assertIn("grant: SELECT MODIFY", out)
        self.assertIn("plan only", out)
        self.assertFalse([c for c in api.calls if c[0] == "PATCH"])

    def test_grant_apply_sends_changes(self):
        api = Fake()
        out_of(grant.main, ["--table", "c.s.t", "--sp", "app1", "--apply"], api=api.rest)
        patches = [c for c in api.calls if c[0] == "PATCH"]
        self.assertEqual(patches[0][2], {"changes": [{"principal": "app1", "add": ["USE_CATALOG"]}]})
        self.assertEqual(len(patches), 3)

    def test_check_passes_on_a_ready_table(self):
        table = {"table_type": "MANAGED", "data_source_format": "DELTA", "storage_location": "s3://root/t",
                 "owner": "o"}
        grants = {"/api/2.1/unity-catalog/permissions/catalog/c": ["USE_CATALOG"],
                  "/api/2.1/unity-catalog/permissions/schema/c.s": ["USE_SCHEMA"],
                  "/api/2.1/unity-catalog/permissions/table/c.s.t": ["SELECT", "MODIFY"]}
        settings = {"zerobus_ingest_core": True, "zerobus_rescue_column_json": True,
                    "zerobus_default_storage_write": True}
        api = Fake(settings=settings, grants=grants, table=table, sp={"displayName": "svc", "id": "9"})
        rc, out = out_of(check.main, ["--table", "c.s.t", "--sp", "app1", "--interfaces", "", "--from", ""],
                         api=api.rest)
        self.assertEqual(rc, 0, out)
        self.assertIn("ready: nothing failed", out)
        self.assertIn("table is managed Delta", out)

    def test_check_fails_with_fix_when_table_missing(self):
        api = Fake(settings={"zerobus_ingest_core": False})
        rc, out = out_of(check.main, ["--table", "c.s.t", "--interfaces", ""], api=api.rest)
        self.assertEqual(rc, 1)
        self.assertIn("table exists", out)
        self.assertIn("enable.py", out)


if __name__ == "__main__":
    unittest.main()
