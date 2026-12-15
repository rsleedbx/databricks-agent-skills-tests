"""zerobus_debezium.workspace offline (fake REST, warehouse and snapshot methods): the snapshot's dispatch and its
tables, the CDC layer's temporal kinds, the producer's settings, and a cleanup that removes the dashboard and keeps
going past a failure; run_in_ws --cleanup by the producer's names.

    python3 -m unittest skills/zerobus-debezium-test/tests/test_workspace.py
"""
import os
import sys
import types
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
from zerobus_debezium import engines, run_in_ws, workspace  # noqa: E402


class Wh:
    def __init__(self):
        self.done = []

    def sql(self, q):
        self.done.append(q)


class FakeQbc:
    def source_names(self, engine, database, schema, table):
        return {"catalog": database, "schema": schema, "table": table.upper()}

    def snapshot(self, api, pipeline, conn, catalog, schema, src_catalog, src_schema, tables, full_refresh):
        self.called = (pipeline, conn, catalog, schema, src_catalog, src_schema, tables, full_refresh)
        return {"state": "COMPLETED", "pipeline_id": "p1", "seconds": 5}

    def snapshot_table(self, catalog, schema, table):
        return f"{catalog}.{schema}.{table.lower()}"


class FakeJdbc:
    def snapshot(self, api, conn, tables, catalog, schema, notebook, package):
        self.called = (conn, tables, notebook, package)
        return {"state": "COMPLETED", "url": "https://h/jobs/runs/9", "seconds": 7}

    def snapshot_table(self, catalog, schema, table):
        return f"{catalog}.{schema}.{table.split('.')[-1].lower()}"


API = types.SimpleNamespace(host="https://h")


class Snapshot(unittest.TestCase):
    def test_qbc_one_pipeline_for_every_table(self):
        q, wh = FakeQbc(), Wh()
        with mock.patch.dict(workspace.SNAPSHOTS, {"qbc": q}):
            got = workspace.snapshot(API, wh, "postgres", "qbc", "conn", "c", "s_snap", "dbz-pg-x-snapshot",
                                     {"a": ("db", "public", "a"), "b": ("db", "public", "b")}, {"a": ["id"]})
        self.assertEqual(q.called, ("dbz-pg-x-snapshot", "conn", "c", "s_snap", "db", "public", {"A": ["id"], "B": []}, True))
        self.assertEqual(got["tables"], {"a": "c.s_snap.a", "b": "c.s_snap.b"})
        self.assertEqual((got["how"], got["state"], got["link"]), ("qbc", "COMPLETED", "https://h/pipelines/p1"))
        self.assertIn("CREATE SCHEMA IF NOT EXISTS", wh.done[0])

    def test_jdbc_one_job(self):
        j = FakeJdbc()
        with mock.patch.dict(workspace.SNAPSHOTS, {"jdbc": j}):
            got = workspace.snapshot(API, Wh(), "db2", "jdbc", "conn-jdbc", "c", "s_snap_jdbc", "unused",
                                     {"customers": ("LFCDB", "DBZ", "CUSTOMERS")}, {}, "/Users/me/jdbc_snapshot", "pkg")
        self.assertEqual(j.called, ("conn-jdbc", ["DBZ.CUSTOMERS"], "/Users/me/jdbc_snapshot", "pkg"))
        self.assertEqual((got["tables"], got["link"]), ({"customers": "c.s_snap_jdbc.customers"}, "https://h/jobs/runs/9"))

    def test_another_method_is_refused(self):
        with self.assertRaises(ValueError):
            workspace.snapshot(API, Wh(), "postgres", "files", "c", "c", "s", "p", {"a": ("d", "s", "a")}, {})


class Layers(unittest.TestCase):
    def test_a_temporal_column_gets_its_kind_and_precision(self):
        src = workspace.cdc_source(engines.get("postgres"), "`c`.`s`.`cdc_log`", "dbz_pg", "t", "dbz_pg.public.t", ["id"],
                                   {"id": "INT", "at": "TIMESTAMP", "d": "DATE"}, {"at": 3})
        self.assertEqual(src.kinds, {"at": "timestamptz", "d": "date"})   # debezium.kind_of
        self.assertEqual(src.precision, {"at": 3, "d": 6})

    def test_producer_settings_name_no_secret_and_leave_out_what_is_not_given(self):
        p = workspace.producer_params("postgres", "pkg", "c", "s", "v", {"host": "h", "port": 5432, "user": "u"}, "db",
                                      "scope", "x-dbz-password", "app-id", "dbz_x", "dbz_pub", 2400)
        self.assertEqual((p["db_port"], p["max_runtime_sec"], p["secret_key"]), ("5432", "2400", "x-dbz-password"))
        self.assertNotIn("tables", p)
        self.assertNotIn("db_schema", p)
        self.assertEqual(workspace.producer_params("oracle", "pkg", "c", "s", "v", {"host": "h", "port": 1, "user": "u"},
                                                   "PDB", "sc", "k", "a", "s", "p", 7200, db_schema="", tables="T")["tables"], "T")


class Cleanup(unittest.TestCase):
    def test_dashboard_first_schemas_last_and_a_failure_does_not_stop_the_rest(self):
        done = []
        api = types.SimpleNamespace(rm_tree=lambda f: done.append(("folder", f)),
                                    post=lambda path, body: done.append(("secret", body["key"])))
        with mock.patch.object(workspace.dashboard, "deployed", lambda api, cat, me: {"s_silver": "d1", "other": "d2"}), \
                mock.patch.object(workspace, "trash_dashboard", lambda api, d: done.append(("dashboard", d))), \
                mock.patch.object(workspace.pipeline, "find", lambda api, n: ["p1"]), \
                mock.patch.object(workspace.pipeline, "delete", lambda api, i: (_ for _ in ()).throw(RuntimeError("gone"))), \
                mock.patch.object(workspace.uc, "delete_schema", lambda api, n: done.append(("schema", n))):
            failed = workspace.cleanup(api, "c", "me", ["s_silver", "s_snap"], pipelines=["x-snapshot"],
                                       folders=["/Volumes/c/s/v/x"], secrets=[("scope", "x-dbz-password")])
        self.assertEqual(done, [("dashboard", "d1"), ("folder", "/Volumes/c/s/v/x"), ("secret", "x-dbz-password"),
                                ("schema", "c.s_silver"), ("schema", "c.s_snap")])   # only this producer's dashboard
        self.assertEqual(len(failed), 1)
        self.assertIn("pipeline x-snapshot", failed[0])

    def test_run_in_ws_cleanup_finds_the_producer_by_its_names(self):
        got = {}
        api = types.SimpleNamespace(me=lambda: {"userName": "me@x"})
        a = types.SimpleNamespace(engine="postgres", slot_name="pg-a", schema="s", volume="debezium", scope="sc")
        with mock.patch.object(workspace, "cleanup", lambda *x, **k: got.update(args=x, kw=k) or []):
            self.assertEqual(run_in_ws.cleanup(api, a, "c", "qbc"), 0)
        self.assertEqual(got["args"][1:], ("c", "me@x", ["s_silver_dbz_pg_a", "s_snap_dbz_pg_a"]))
        self.assertEqual(got["kw"], {"pipelines": ["dbz-postgres-pg-a-snapshot"],
                                     "folders": ["/Volumes/c/s/debezium/dbz-postgres-pg-a"],
                                     "secrets": [("sc", "pg-a-dbz-password")]})


if __name__ == "__main__":
    unittest.main()
