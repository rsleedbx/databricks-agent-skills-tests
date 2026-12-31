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
