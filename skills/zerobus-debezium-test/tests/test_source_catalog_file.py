"""A source catalog file (lfc_source_catalog.source_file) in the route, offline: remote_schema.file_rows maps its rows
as FETCH maps them through a connection (types, the key, literal defaults), route.Route.columns_read reads a local
file instead of the connection, and control.introspect records the file's documents (no connection).

    python3 -m unittest skills/zerobus-debezium-test/tests/test_source_catalog_file.py
"""
import json
import os
import sys
import tempfile
import types
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
SK = os.path.join(HERE, "..", "..")
sys.path.insert(0, os.path.join(SK, "zerobus-debezium-test", "scripts"))
sys.path.insert(0, os.path.join(SK, "lfc-source-catalog", "scripts"))
from lfc_source_catalog import source_file  # noqa: E402
from zerobus_debezium import route  # noqa: E402  (first: it puts the sibling skills on the path)
from zerobus_debezium import control, remote_schema  # noqa: E402

# crdb-columns.sql's rows (table, ordinal, column, data_type, length, precision, scale, datetime digits, nullable,
# default) and pg-keys.sql's, as a client prints them (text, NULL as None)
DOC = {"format": 1, "engine": "cockroachdb", "database": "tpcc", "schema": "public", "service": None,
       "read_at": "2026-12-24T12:00:00Z",
       "columns": [["orders", "2", "o_d_id", "bigint", None, "64", "0", None, "NO", None],
                   ["orders", "1", "o_id", "bigint", None, "64", "0", None, "NO", None],
                   ["orders", "3", "o_total", "numeric", None, "12", "2", None, "YES", "0:::DECIMAL"],
                   ["orders", "4", "o_entry", "timestamp without time zone", None, None, None, "6", "YES",
                    "now():::TIMESTAMP"],
                   ["orders", "5", "o_note", "character varying", "24", None, None, None, "YES", "'x':::STRING"],
                   ["history", "1", "h_amount", "numeric", None, "6", "2", None, "YES", None]],
       "keys": [["P", "orders", "orders_pkey", "o_d_id", "2", None, None, None, None],
                ["P", "orders", "orders_pkey", "o_id", "1", None, None, None, None]],
       "sizes": [{"table_schema": "public", "table_name": "orders", "rows_est": "300", "row_bytes": "4096"}]}


class FileRows(unittest.TestCase):
    def test_rows_as_fetch_gives_them(self):
        got = remote_schema.file_rows(DOC, "public")
        self.assertEqual(got, [("history", 1, "h_amount", "DECIMAL(6,2)", 0, ""),
                               ("orders", 1, "o_id", "BIGINT", 1, ""),
                               ("orders", 2, "o_d_id", "BIGINT", 1, ""),
                               ("orders", 3, "o_total", "DECIMAL(12,2)", 0, "0"),   # a literal, its cast cut off
                               ("orders", 4, "o_entry", "TIMESTAMP_NTZ", 0, ""),   # a function: no default
                               ("orders", 5, "o_note", "STRING", 0, "'x'")])
        cols = remote_schema.columns_of(got, {"orders"})
        self.assertEqual(remote_schema.keys(cols), {"orders": ["o_id", "o_d_id"]})

    def test_unconstrained_numeric_is_string_in_both_paths(self):
        from zerobus_debezium import remote_schema
        self.assertEqual(remote_schema.pg_type("numeric", None, None), "STRING")
        self.assertEqual(remote_schema.pg_type("numeric", 10, None), "DECIMAL(10,0)")
        self.assertEqual(remote_schema.pg_type("numeric", 12, 2), "DECIMAL(12,2)")
        self.assertIn("COALESCE(CONCAT('DECIMAL(', numeric_precision, ',', COALESCE(numeric_scale, 0), ')'),"
                      " 'STRING')", remote_schema.TYPE_CASE)

    def test_another_schema_or_dialect_refused(self):
        with self.assertRaises(ValueError):
            remote_schema.file_rows(DOC, "tpcc")
        with self.assertRaises(ValueError):
            remote_schema.file_rows({**DOC, "engine": "oracle"})

    def test_mysql_and_sqlserver_types(self):
        self.assertEqual([remote_schema.mysql_type(t) for t in ("int", "int unsigned", "tinyint(1)", "tinyint(4)",
                                                                 "decimal(12,2)", "varchar(100)", "datetime(6)")],
                         ["INT", "INT", "BOOLEAN", "SMALLINT", "DECIMAL(12,2)", "STRING", "TIMESTAMP_NTZ"])
        self.assertEqual([remote_schema.file_type("sqlserver", t, p, s) for t, p, s in
                          (("int", "10", "0"), ("decimal", "12", "2"), ("bit", None, None), ("datetime2", None, None),
                           ("nvarchar", None, None))],
                         ["INT", "DECIMAL(12,2)", "BOOLEAN", "TIMESTAMP_NTZ", "STRING"])


class Route(unittest.TestCase):
    def route(self, path):
        api = types.SimpleNamespace(me=lambda: {"userName": "me@x"})
        a = types.SimpleNamespace(engine="cockroachdb", slot_name="crdb-a", schema="s", volume="debezium",
                                  cleanup=False, observe=0, rounds=2, change_source_package=None, snap=None,
                                  profile="p", catalog="c", source_catalog=path, source_schema="public",
                                  connection=None, database="tpcc", service="", slot_host="203.0.113.10",
                                  tables="orders")
        with mock.patch.object(route.Rest, "connect", lambda p: api), \
                mock.patch.object(route, "target_catalog", lambda api, c: c):
            return route.Route(a, "cdf", "run_in_vm")

    def test_columns_from_a_local_file_not_the_connection(self):
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
            f.write(source_file.dumps(DOC))
        try:
            r = self.route(f.name)
            with mock.patch.object(remote_schema, "columns", side_effect=AssertionError("no connection read")):
                got = r.columns_read({"orders"})
                r.tables = ["orders"]
                drift = r.source_columns()
            self.assertEqual([c["name"] for c in got["orders"]], ["o_id", "o_d_id", "o_total", "o_entry", "o_note"])
            self.assertEqual(drift, {"orders": ["o_id", "o_d_id", "o_total", "o_entry", "o_note"]})
        finally:
            os.unlink(f.name)

    def test_a_volume_path_through_the_files_api(self):
        r = self.route("/Volumes/c/s/io/cockroachdb/catalog/tpcc.public.json")
        r.api.download = lambda p: source_file.dumps(DOC).encode()
        self.assertEqual(r.catalog_file()["schema"], "public")


class Introspect(unittest.TestCase):
    def test_the_file_s_documents_recorded_without_a_connection(self):
        got = {}

        class Wh:
            def sql(self, q):
                return types.SimpleNamespace(collect=lambda: [[0]])

        def pending(session, schema, introspect=None, **kw):
            got["docs"], got["kw"] = introspect(session, "x", "cockroachdb", "tpcc", "public", None, via="?"), kw
            return [{"status": "ok"}]
        with mock.patch.object(control.history, "run_pending", pending):
            self.assertEqual(control.introspect(Wh(), "`c`.`s`", "crdb", "cockroachdb", "tpcc", "public", doc=DOC),
                             [{"status": "ok"}])
        self.assertEqual(got["docs"], source_file.documents(DOC))
        self.assertNotIn("via", got["kw"])   # no remote_query
        self.assertEqual(json.loads(json.dumps(got["docs"][0]))["tables"][1]["name"], "orders")


if __name__ == "__main__":
    unittest.main()
