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
from zerobus_debezium import engines, route, run_in_vm, workspace  # noqa: E402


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
    def snapshot(self, api, conn, tables, catalog, schema, notebook, package, at_once=1):
        self.called = (conn, tables, notebook, package, at_once)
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
                                     {"customers": ("LFCDB", "DBZ", "CUSTOMERS")}, {}, "/Users/me/jdbc_snapshot", "pkg",
                                     at_once=4)
        self.assertEqual(j.called, ("conn-jdbc", ["DBZ.CUSTOMERS"], "/Users/me/jdbc_snapshot", "pkg", 4))
        self.assertEqual((got["tables"], got["link"]), ({"customers": "c.s_snap_jdbc.customers"}, "https://h/jobs/runs/9"))

    def test_remote_query_reads_in_parallel_under_the_source_cap(self):
        # one columns read a schema, then the tables' reads at once, at most the connection's cap
        import threading
        import time

        from lfc_change_source import source_cap
        source_cap.limit("conn-rq", 3)
        lock, state, seen = threading.Lock(), {"now": 0, "most": 0}, []

        def read(wh, conn, database, src, target, typed, option):
            with lock:
                state["now"] += 1
                state["most"] = max(state["most"], state["now"])
            time.sleep(0.02)
            with lock:
                state["now"] -= 1
                seen.append(target)
            return {"rows": len(target)}
        names = [f"t{i}" for i in range(9)]
        cols = mock.Mock(return_value={n: {"id": "INT"} for n in names})
        with mock.patch.object(workspace.remote_schema, "columns", cols), \
                mock.patch.object(workspace.remote_schema, "stored", lambda c: c), \
                mock.patch.object(workspace.intake, "remote_query", read):
            got = workspace.snapshot(API, Wh(), "sqlserver", "remote_query", "conn-rq", "c", "s_snap", "unused",
                                     {n: ("db", "dbo", n) for n in names}, {})
        self.assertEqual(cols.call_count, 1)
        self.assertEqual(state["most"], 3)
        self.assertEqual(len(seen), 9)
        self.assertEqual(list(got["tables"]), names)
        self.assertEqual(got["rows"], {n: len(workspace.destination.q("c", "s_snap", n)) for n in names})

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
        self.assertNotIn("log_table", p)                     # the notebook's cdc_log, as before
        q = workspace.producer_params("postgres", "pkg", "c", "s", "v", {"host": "h", "port": 5432, "user": "u"}, "db",
                                      "scope", "x-dbz-password", "app-id", "dbz_x", "dbz_pub", 2400, log_table="cdc_log_dz")
        self.assertEqual(q["log_table"], "cdc_log_dz")      # the Zerobus sink writes this table (the notebook's widget)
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

    def test_what_is_gone_already_is_not_a_failure(self):   # a cleanup run twice, or after a run that stopped early
        api = types.SimpleNamespace(rm_tree=lambda f: None, post=lambda path, body: (_ for _ in ()).throw(
            RuntimeError("Secret x does not exist in scope s!")))
        with mock.patch.object(workspace.dashboard, "deployed", lambda api, cat, me: {}), \
                mock.patch.object(workspace.uc, "delete_schema", lambda api, n: (_ for _ in ()).throw(
                    RuntimeError("Schema 'c.s' does not exist."))):
            self.assertEqual(workspace.cleanup(api, "c", "me", ["s"], secrets=[("s", "x")]), [])

    def test_route_cleanup_finds_the_producer_by_its_names(self):
        got = {}
        api = types.SimpleNamespace(me=lambda: {"userName": "me@x"})
        a = types.SimpleNamespace(engine="postgres", slot_name="pg-a", schema="s", volume="debezium", cleanup=True,
                                  observe=0, rounds=2, change_source_package=None, snap=None, profile="p", catalog="c")
        with mock.patch.object(route.Rest, "connect", lambda p: api), \
                mock.patch.object(route, "target_catalog", lambda api, c: c), \
                mock.patch.object(workspace, "cleanup", lambda *x, **k: got.update(args=x, kw=k) or []):
            r = route.Route(a, "dbz", "run_in_ws")
            self.assertEqual(r.cleanup(folders=[r.names["folder"]], secrets=[("sc", r.names["pw_key"])]), 0)
        self.assertEqual(got["args"][1:], ("c", "me@x", ["s_silver_dbz_pg_a", "s_snap_dbz_pg_a"]))
        self.assertEqual(got["kw"], {"pipelines": ["dbz-postgres-pg-a-s-snapshot"],
                                     "folders": ["/Volumes/c/s/debezium/dbz-postgres-pg-a"],
                                     "secrets": [("sc", "pg-a-dbz-password")]})
        with mock.patch.object(route.Rest, "connect", lambda p: api), mock.patch.object(route, "target_catalog", lambda api, c: c):
            vm = route.Route(a, "dbzvm", "run_in_vm").names   # the other route's producer: its own names
        self.assertEqual((vm["silver"], vm["name"]), ("s_silver_dbzvm_pg_a", "dbzvm-postgres-pg-a"))

    def test_a_source_on_the_host_is_reached_from_its_container(self):
        a = types.SimpleNamespace(dbz_db_host=None, host=None, slot_host="203.0.113.10", vm_ip="203.0.113.10")
        self.assertEqual(run_in_vm.host_of(a), "host.containers.internal")
        self.assertEqual(run_in_vm.host_of(types.SimpleNamespace(**{**vars(a), "vm_ip": "198.51.100.1"})), "203.0.113.10")


class CatchUp(unittest.TestCase):
    def test_a_round_waits_until_the_producer_is_near_its_source(self):
        lags = iter([(None, None), (635.0, 1.0), (120.0, 2.0), (12.5, 1.0)])
        with mock.patch.object(route, "lag_s", lambda wh, log, p: next(lags)):
            ok, why, _ = route.caught_up(None, "log", "p", 60, 900, sleep=lambda s: None)
        self.assertTrue(ok)
        self.assertIn("12.5 s behind", why)

    def test_a_quiet_source_is_caught_up_once_the_producer_has_sent_everything(self):   # its last lag stays at the drain
        with mock.patch.object(route, "lag_s", lambda wh, log, p: (306.0, 45.0)):
            ok, why, _ = route.caught_up(None, "log", "p", 60, 900, alive=lambda: True, sleep=lambda s: None)
        self.assertTrue(ok)
        self.assertIn("the source is quiet", why)

    def test_a_stopped_or_busy_producer_fails_the_claim(self):
        for idle, alive in ((45.0, False), (2.0, True)):   # stopped, or still sending its backlog
            with mock.patch.object(route, "lag_s", lambda wh, log, p, i=idle: (306.0, i)), \
                    mock.patch.object(route.time, "time", side_effect=[0, 0, 1000]):
                ok, why, waited = route.caught_up(None, "log", "p", 60, 900, alive=lambda a=alive: a, sleep=lambda s: None)
            self.assertEqual((ok, waited), (False, 1000), (idle, alive))


class PipelineEvents(unittest.TestCase):
    def test_each_flow_s_last_status_and_the_warnings(self):
        rows = [(1, "INFO", "flow_progress", "c.s.orders", "", "RUNNING"),
                (2, "WARN", "flow_progress", "c.s.lines", "slow", None),
                (3, "INFO", "flow_progress", "c.s.orders", "", "COMPLETED")]
        wh = types.SimpleNamespace(sql=lambda q: types.SimpleNamespace(collect=lambda: rows))
        self.assertEqual(workspace.pipeline_events(wh, "p1"), {"flows": {"orders": "COMPLETED"},
                                                                "errors": ["WARN c.s.lines: slow"]})


class RemoteSnapshot(unittest.TestCase):
    def test_each_table_typed_by_its_columns_char_as_string(self):
        calls = []
        cols = {"order": [{"name": "o_id", "type": "INT", "pk": True, "default": ""},
                          {"name": "o_c", "type": "CHAR", "pk": False, "default": ""}]}
        with mock.patch.object(workspace.remote_schema, "columns", lambda *x, **k: cols), \
                mock.patch.object(workspace.intake, "remote_query",
                                  lambda wh, conn, db, src, target, typed, option: calls.append((db, src, target, typed, option)) or {"rows": 3}):
            got = workspace.snapshot(API, Wh(), "cockroachdb", "remote_query", "conn", "c", "s_snap", "unused",
                                     {"order": ("tpcc", "public", "order")}, {})
        self.assertEqual(calls, [("tpcc", '"public"."order"', "`c`.`s_snap`.`order`",
                                  [{"name": "o_id", "type": "INT"}, {"name": "o_c", "type": "STRING", "kind": "char"}], "database")])
        self.assertEqual((got["how"], got["tables"], got["rows"]), ("remote_query", {"order": "`c`.`s_snap`.`order`"}, {"order": 3}))
        self.assertEqual(workspace.remote_schema.keys(cols), {"order": ["o_id"]})

if __name__ == "__main__":
    unittest.main()


class Precision(unittest.TestCase):
    def test_each_engines_digits_of_fraction(self):
        from types import SimpleNamespace
        from zerobus_debezium import remote_schema
        seen = []
        wh = SimpleNamespace(sql=lambda q: seen.append(q) or SimpleNamespace(
            collect=lambda: [("orders", "placed", 7), ("orders", "x", None)]))
        self.assertEqual(remote_schema.precision(wh, "sqlserver", "c", "d", "dbo"), {("orders", "placed"): 7})
        self.assertIn("information_schema.columns WHERE table_schema = 'dbo'", seen[-1])
        got = [("t", 1, "id", "INT", 1, "", None), ("t", 2, "at", "TIMESTAMP_NTZ", 0, "", 3)]
        self.assertEqual(remote_schema.precision(None, "mysql", "c", "d", "s", got=got), {("t", "at"): 3})
        self.assertEqual(remote_schema.precision(None, "postgres", "c", "d", "s"), {})   # microseconds: none to read


class Landed(unittest.TestCase):
    """route.landed: a table the source hasn't changed starts at the start of its log, named beside a landed one."""

    def run_it(self, seen):
        from unittest import mock
        from zerobus_debezium import route
        calls = iter(seen)
        with mock.patch.object(route.workspace, "destinations", lambda *a: next(calls)), \
                mock.patch.object(route, "caught_up", lambda *a, **k: (True, "", 0)):
            return route.landed(None, "log", "ms", [(t, "dbo", t) for t in ("a", "b", "quiet")], 60, 180,
                                sleep=lambda s: None)

    def test_the_quiet_table_named_beside_the_landed_ones(self):
        got = self.run_it([{}, {"a": "ms.db.dbo.a"}, {"a": "ms.db.dbo.a", "b": "ms.db.dbo.b"}])
        self.assertEqual(got, ({"a": "ms.db.dbo.a", "b": "ms.db.dbo.b", "quiet": "ms.db.dbo.quiet"}, ["quiet"]))

    def test_every_table_landed_needs_no_catch_up(self):
        every = {t: f"ms.db.dbo.{t}" for t in ("a", "b", "quiet")}
        self.assertEqual(self.run_it([every]), (every, []))

    def test_no_event_at_all_is_nothing(self):
        from unittest import mock
        from zerobus_debezium import route
        with mock.patch.object(route.workspace, "destinations", lambda *a: {}), mock.patch.object(route.time, "time",
                                                                                                  side_effect=[0, 0, 700]):
            self.assertEqual(route.landed(None, "log", "ms", [("a", "dbo", "a")], 60, 180, sleep=lambda s: None),
                             ({}, ["a"]))


class Changefeed(unittest.TestCase):
    """run_cdf: a changefeed a table from the cursor with before images, each table's key in its key's order, the
    log caught up by its RESOLVED marks, and a round read up to the oldest table's mark."""

    def test_changefeed_sql(self):
        from zerobus_debezium import run_cdf
        q = run_cdf.changefeed_sql("lfc", "tpcc", "order", "nodelocal://self/f/order", "17.0000000001", 10)
        self.assertTrue(q.startswith('CREATE CHANGEFEED FOR TABLE "lfc"."tpcc"."order" INTO \'nodelocal://self/f/order\''))
        for w in ("format = 'json'", "updated", "diff", "resolved = '10s'", "initial_scan = 'no'",
                  "cursor = '17.0000000001'"):
            self.assertIn(w, q)

    def test_key_order_and_a_keyless_table_s_rowid(self):
        from zerobus_debezium import run_cdf
        slot = mock.Mock(sql=lambda q, db=None: "table_name\tcolumn_name\ndistrict\td_w_id\ndistrict\td_id\n")
        self.assertEqual(run_cdf.key_order(slot, "lfc", "tpcc", ["district", "history"]),
                         {"district": ["d_w_id", "d_id"], "history": ["rowid"]})

    def test_resolved_lag_and_the_oldest_mark(self):
        from lfc_change_source.contract import Position
        rows = [(1_000_000_000_000_000_000 - 30_000_000_000, 3, 1_000_000_000_000)]   # the oldest mark 30 s ago
        wh = types.SimpleNamespace(sql=lambda q: types.SimpleNamespace(collect=lambda: rows))
        self.assertEqual(route.resolved_lag_s(wh, "log", "cdf"), (30.0, None))
        marks = [Position("hlc", "0000000000000000200.0000000000"), Position("hlc", "0000000000000000100.0000000000")]
        self.assertEqual(route.round_to(marks, "hlc").value, "0000000000000000100.0000000000")
        self.assertEqual(route.round_to([Position("lsn", "9"), Position("lsn", "10")], "lsn").value, "10")


class CrdbExport(unittest.TestCase):
    """The snapshot's EXPORT INTO PARQUET: numeric and time as text, a folder a table, as of the given time."""

    def test_statements(self):
        from zerobus_debezium import crdb_export
        rows = ("table_name\tcolumn_name\tdata_type\nitem\ti_id\tbigint\nitem\ti_price\tnumeric\n"
                "item\ti_at\ttime without time zone\n")
        q = crdb_export.statements(rows, "lfc", "tpcc", lambda t: f"nodelocal://self/x/_snapshot/{t}", "17.0000000001")
        self.assertEqual(q["item"], 'EXPORT INTO PARQUET \'nodelocal://self/x/_snapshot/item\' FROM SELECT "i_id", '
                                    '"i_price"::STRING AS "i_price", "i_at"::STRING AS "i_at" FROM "lfc"."tpcc"."item" '
                                    "AS OF SYSTEM TIME '17.0000000001';\n")
        self.assertIn("table_name <> 'audit'", crdb_export.columns_sql("d", "public", leave_out=("audit",)))


class PlanPolicy(unittest.TestCase):
    """The plan says the run's snapshot method when the run takes one for every table, else chooses by size."""

    def test_one_method_or_by_size(self):
        r = route.Route.__new__(route.Route)
        r.e, r.before_images = engines.get("cockroachdb"), True   # the engine; the changefeed's diff
        r.a, r.how = types.SimpleNamespace(small_max_bytes=31457280, snap=None), "files"   # run_cdf's export
        self.assertEqual(r.plan_policy(), {"engine": "cockroachdb", "keyless_whole_row": True,
                                           "snapshot_small_bytes": 31457280, "snapshot_method": "volume",
                                           "snapshot_small": ""})
        r.a, r.how, r.before_images = types.SimpleNamespace(small_max_bytes=None, snap=None), "remote_query", False
        self.assertEqual(r.plan_policy(), {"engine": "cockroachdb", "keyless_whole_row": False})
        from lfc_change_source import snapshot
        self.assertFalse(snapshot.check("volume", "cockroachdb"))   # the plan takes it for CockroachDB


class PlannedMethods(unittest.TestCase):
    def test_a_mixed_case_table_takes_the_plan_s_method(self):   # TPC-DI's DimAccount, planned as dimaccount
        r = route.Route.__new__(route.Route)
        r.a, r.how, r.plan = types.SimpleNamespace(snap=None, change_source_package=None, catalog="c", schema="s"), "qbc", {"round": 1}
        r.catalog, r.e, r.tables = "c", engines.get("cockroachdb"), ["DimAccount", "DimMessage"]
        rows = [("dimaccount", "remote_query"), ("dimmessage", "remote_query")]
        r.wh = types.SimpleNamespace(sql=lambda q: types.SimpleNamespace(collect=lambda: rows))
        self.assertEqual(r.methods(), {"remote_query": ["DimAccount", "DimMessage"]})


class TimeOfDay(unittest.TestCase):
    """A source TIME column (kept as STRING) is decoded by its kind in the snapshot and in the log alike: Debezium's
    microseconds of the day and a changefeed's or an export's text both become HH:mm:ss.SSSSSS (TPC-DI's DimTime)."""

    def test_snapshot_and_log_both_take_the_time_kind(self):
        from zerobus_debezium import remote_schema
        cols = [{"name": "SK_TimeID", "type": "BIGINT"}, {"name": "TimeValue", "type": "TIME"}]
        self.assertEqual(remote_schema.stored(cols)[1], {"name": "TimeValue", "type": "STRING", "kind": "time"})
        src = workspace.cdc_source(engines.get("cockroachdb"), "`c`.`s`.`cdc_log`", "p", "DimTime", "p.tpcdi.DimTime",
                                   ["SK_TimeID"], {"SK_TimeID": "BIGINT", "TimeValue": "STRING"},
                                   kinds=remote_schema.column_kinds(cols))
        sql = src.column_values()["TimeValue"]
        self.assertIn("date_format(", sql)
        self.assertIn("'HH:mm:ss.SSSSSS'", sql)


class CharPadding(unittest.TestCase):
    """A CHAR column loses its padding in the log and the snapshot alike (Debezium's events pad it, remote_query's
    snapshot doesn't): a keyless table kept as a set would otherwise hold one row twice (TPC-B's history.h_filler)."""

    def test_char_is_trimmed_in_both(self):
        from lfc_change_source import intake
        from zerobus_debezium import remote_schema
        cols = [{"name": "h_t_id", "type": "INT"}, {"name": "h_filler", "type": "CHAR"}]
        typed = remote_schema.stored(cols)
        self.assertEqual(typed[1], {"name": "h_filler", "type": "STRING", "kind": "char"})
        self.assertIn("rtrim(", intake.value_sql(typed[1], {"h_filler"}))
        src = workspace.cdc_source(engines.get("cockroachdb"), "`c`.`s`.`cdc_log`", "p", "history", "p.tpcb.history",
                                   [], {"h_t_id": "INT", "h_filler": "STRING"}, kinds=remote_schema.column_kinds(cols))
        self.assertIn("rtrim(", src.column_values()["h_filler"])


class TenantDestinations(unittest.TestCase):
    """Several schemas with the same table names: a destination matched on its schema and table, and a quiet table
    named in its own schema."""

    class Wh:
        def __init__(self, rows):
            self.rows = rows

        def sql(self, q):
            return types.SimpleNamespace(collect=lambda: [[d] for d in self.rows])

    def test_each_tenant_table_matched_to_its_own_destination(self):
        from zerobus_debezium import workspace
        rows = ["dbz_x.t001.customers", "dbz_x.t002.customers", "dbz_x.t003.customers"]
        got = workspace.destinations(self.Wh(rows), "log", "dbz_x",
                                     [("t002__customers", "t002", "customers"), ("t009__customers", "t009", "customers")])
        self.assertEqual(got, {"t002__customers": "dbz_x.t002.customers"})

    def test_a_quiet_tenant_table_named_in_its_own_schema(self):
        from unittest import mock

        from zerobus_debezium import route
        targets = [("t001__c", "t001", "c"), ("t002__c", "t002", "c")]
        seen = iter([{"t001__c": "ms.t001.c"}, {"t001__c": "ms.t001.c"}])
        with mock.patch.object(route.workspace, "destinations", lambda *a: next(seen)), \
                mock.patch.object(route, "caught_up", lambda *a, **k: (True, "", 0)):
            got = route.landed(None, "log", "ms", targets, 60, 180, sleep=lambda s: None)
        self.assertEqual(got, ({"t001__c": "ms.t001.c", "t002__c": "ms.t002.c"}, ["t002__c"]))
