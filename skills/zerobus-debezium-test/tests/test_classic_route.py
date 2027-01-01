"""The route with its source on a classic cluster's driver, offline: --classic-cluster takes --slot-host's place
(not required), Route.slot() is a ClassicSlot of the cluster found by name (its files in a Volume: in_volume), and a
claim names the cluster; without either, --slot-host is asked for; with --slot-host, the VM's Slot.

    python3 -m unittest skills/zerobus-debezium-test/tests/test_classic_route.py
"""
import os
import sys
import types
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
from zerobus_debezium import route  # noqa: E402  (first: it puts the sibling skills on the path)
from lfc_rest import compute  # noqa: E402
from lfc_source_contract.classic_slot import ClassicSlot  # noqa: E402
from lfc_source_contract.slot import Slot  # noqa: E402


def args(**kw):
    a = dict(engine="cockroachdb", slot_name="crdb-a", schema="s", volume="io", cleanup=False, observe=0, rounds=2,
             change_source_package=None, snap=None, profile="p", catalog="c", source_catalog="/Volumes/c/s/io/x.json",
             source_schema="public", connection=None, database="tpcc", service="", slot_host=None, tables="orders",
             classic_cluster="", classic_slot="", slot_key="~/.ssh/k", owner=None, admin_user="azureuser")
    a.update(kw)
    return types.SimpleNamespace(**a)


def route_of(a):
    api = types.SimpleNamespace(me=lambda: {"userName": "me@x"})
    with mock.patch.object(route.Rest, "connect", lambda p: api), \
            mock.patch.object(route, "target_catalog", lambda api, c: c):
        return route.Route(a, "cdf", "run_cdf")


class ClassicRoute(unittest.TestCase):
    def test_a_classic_cluster_needs_no_slot_host(self):
        r = route_of(args(classic_cluster="robertlee-lfc-classic-cockroachdb"))
        with mock.patch.object(compute, "find", lambda api, name: {"cluster_id": "1224-x", "cluster_name": name}):
            s = r.slot()
        self.assertIsInstance(s, ClassicSlot)
        self.assertEqual((s.cid, s.name, s.in_volume), ("1224-x", "cockroachdb", True))
        self.assertIs(r.slot(), s)   # one a run
        self.assertEqual(r.source_host, "classic cluster robertlee-lfc-classic-cockroachdb")
        r.close_slot()   # never opened: nothing to close

    def test_its_slot_record_named_and_a_cluster_id_taken_as_is(self):
        r = route_of(args(classic_cluster="1224-y", classic_slot="crdb3"))
        with mock.patch.object(compute, "find", lambda api, name: None):
            s = r.slot()
        self.assertEqual((s.cid, s.name), ("1224-y", "crdb3"))

    def test_neither_asks_for_the_slot_host(self):
        with self.assertRaisesRegex(SystemExit, "--slot-host"):
            route_of(args())

    def test_a_slot_host_is_the_vm_s_slot(self):
        r = route_of(args(slot_host="203.0.113.10"))
        s = r.slot()
        self.assertIsInstance(s, Slot)
        self.assertNotIsInstance(s, ClassicSlot)
        self.assertFalse(getattr(s, "in_volume", False))
        self.assertEqual(r.source_host, "203.0.113.10")


    def test_several_schemas_need_the_log_snapshot(self):
        with self.assertRaisesRegex(SystemExit, "need --classic-snapshot"):
            route_of(args(source_schema="t1,t2", classic_cluster="c1"))
        with self.assertRaisesRegex(SystemExit, "need --rounds 0"):
            route_of(args(source_schema="t1,t2", classic_cluster="c1", classic_snapshot="debezium"))
        r = route_of(args(source_schema=" t1, t2 ,", classic_cluster="c1", classic_snapshot="debezium", rounds=0))
        self.assertEqual((r.schemas, r.schema), (["t1", "t2"], "t1"))
        self.assertEqual(r.scope_prefix(), f"{r.names['prefix']}.")
        one = route_of(args(source_schema="public", classic_cluster="c1"))
        self.assertEqual((one.schemas, one.schema), (["public"], "public"))
        self.assertEqual(one.scope_prefix(), f"{one.names['prefix']}.public.")

    def test_another_tenant_schema_takes_the_catalog_files_columns(self):
        from zerobus_debezium import remote_schema
        rows = [("customer", 1, "id", "INTEGER", 1, "")]

        def file_rows(doc, schema=None):   # the file's check, as remote_schema.file_rows makes it
            if schema is not None and schema != doc["schema"]:
                raise ValueError(f"the catalog file is schema {doc['schema']}'s, not {schema}'s")
            return rows
        r = route_of(args(engine="postgres", source_schema="t1,t2", classic_cluster="c1", classic_snapshot="debezium",
                          rounds=0, source_catalog="/Volumes/c/s/io/x.json"))
        r._catalog_doc = {"engine": "postgres", "schema": "app"}
        with mock.patch.object(remote_schema, "file_rows", file_rows):
            self.assertEqual(sorted(r.columns_read({"customer"}, "t2")), ["customer"])
            r.schemas = ["t1"]
            with self.assertRaisesRegex(ValueError, "catalog file is schema"):
                r.columns_read({"customer"}, "t2")

    def test_files_in_place_said_without_copy_times(self):
        from zerobus_debezium import run_cdf
        st = {"files": 7, "bytes": 1_700_000, "get_s": 0.0, "put_s": 0.0, "get_mb_s": None, "put_mb_s": None}
        self.assertEqual(run_cdf.copy_text(st, in_place=True), "7 file(s), 1.7 MB")
        self.assertIn("off the VM", run_cdf.copy_text(st))


if __name__ == "__main__":
    unittest.main()


class RunInWsFlowThrough(unittest.TestCase):   # B16, B21 and D9 (run_in_ws)
    def test_debezium_snapshot_needs_no_classic_cluster(self):   # B16: Debezium's own snapshot runs through the log
        from zerobus_debezium import run_in_ws
        take = run_in_ws.classic_snapshot(types.SimpleNamespace(), args(classic_snapshot="debezium", engine="postgres"), {})
        self.assertTrue(callable(take))
        with self.assertRaisesRegex(SystemExit, "jdbc: with --classic-cluster"):
            run_in_ws.classic_snapshot(types.SimpleNamespace(), args(classic_snapshot="jdbc", engine="postgres"), {})

    def test_cleanup_cancels_the_producers_runs_then_checks_none_is_active(self):   # B21
        from unittest import mock as m
        from zerobus_debezium import run_in_ws
        api = m.MagicMock()
        active = [{"run_id": 5, "run_name": "debezium-dbz-postgres-ft-1000-17"},
                  {"run_id": 6, "run_name": "other-job"}]
        with m.patch.object(run_in_ws.jobs, "runs", side_effect=[active, []]) as runs, \
             m.patch.object(run_in_ws.jobs, "cancel") as cancel:
            ok, detail = run_in_ws.stop_producer_runs(api, "dbz-postgres-ft-1000", "/Volumes/c/s/io/p")
        self.assertTrue(ok)
        cancel.assert_called_once_with(api, 5)                          # the other job's run is not ours
        api.upload.assert_called_once_with("/Volumes/c/s/io/p/STOP", b"stop")
        self.assertEqual(runs.call_args.kwargs, {"active_only": "true", "run_type": "SUBMIT_RUN"})
        self.assertIn("cancelled 5", detail)

    def test_cleanup_says_when_a_run_is_still_active(self):
        from unittest import mock as m
        from zerobus_debezium import run_in_ws
        still = [{"run_id": 5, "run_name": "debezium-dbz-postgres-ft-1000-17"}]
        with m.patch.object(run_in_ws.jobs, "runs", side_effect=[still, still]), m.patch.object(run_in_ws.jobs, "cancel"):
            ok, detail = run_in_ws.stop_producer_runs(m.MagicMock(), "dbz-postgres-ft-1000", "/Volumes/c/s/io/p")
        self.assertFalse(ok)
        self.assertIn("still active: [5]", detail)

    def test_under_flowthrough_no_snapshot_tables_and_no_silver_view(self):   # D9
        from unittest import mock as m
        from zerobus_debezium import classic_snap
        r = types.SimpleNamespace(a=args(under_flowthrough=True), catalog="c", names={"snap": "s_snap_dbz_x"},
                                  wh=m.MagicMock(), claim=lambda *a: None, e=None, api=None)
        with m.patch.object(classic_snap, "schema_columns", return_value={}), \
             m.patch.object(classic_snap, "source_names", return_value={}), m.patch.object(classic_snap, "contract",
                                                                                          return_value="/Volumes/x"):
            got = classic_snap.log_snapshot(r)({})
        self.assertEqual(got["tables"], {})
        r.wh.sql.assert_not_called()                                    # no snap schema, no snapshot tables


class ConfigureKeepsMissingModules(unittest.TestCase):
    """configure() makes each failure a claim and goes on without silver, but a missing package is this interpreter's
    (flowthrough_test and the producer check it first): it must stop the run, not become a claim."""

    def fake(self):
        return types.SimpleNamespace(a=args(database="db", service="", under_flowthrough=True), catalog="c",
                                     names={"name": "n", "prefix": "p", "silver": "s_silver"},
                                     wh=mock.MagicMock(), control="`c`.`s`", source_name="conn", schema="s",
                                     e=types.SimpleNamespace(name="cockroachdb"), api=mock.MagicMock(),
                                     catalog_file=lambda: None, claims=[], log="`c`.`s`.`cdc_log`",
                                     claim=lambda cid, ok, detail: None)

    def test_a_missing_module_stops_configure(self):
        r = self.fake()
        with mock.patch.object(route.control, "introspect", side_effect=ModuleNotFoundError("No module named 'sqlglot'")):
            with self.assertRaises(ModuleNotFoundError):
                route.Route.configure(r)

    def test_another_failure_is_still_a_claim(self):
        r = self.fake()
        r.claim = lambda cid, ok, detail: r.claims.append((cid, ok, detail))
        with mock.patch.object(route.control, "introspect", side_effect=RuntimeError("source down")):
            route.Route.configure(r)
        self.assertEqual(r.claims[0][:2], ("config", False))
        self.assertIn("source down", r.claims[0][2])

