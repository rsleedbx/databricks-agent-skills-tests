"""bronze_landing.read_tables: an lfc_bronze landing's tables read for the record (each table's primary key and columns
through the landing's connection, one read per tenant schema). Offline: zerobus_debezium.remote_schema.columns is
replaced by a fake that answers per tenant schema.

    python3 -m unittest skills/lfc-flowthrough/tests/test_bronze_landing.py
"""
from __future__ import annotations

import os
import sys
import unittest
from types import SimpleNamespace
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "zerobus-debezium-test", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-medallion", "scripts"))

from lfc_flowthrough import bronze_landing  # noqa: E402
from zerobus_debezium import remote_schema  # noqa: E402,F401  (mock.patch resolves it by name)


def col(name, typ, pk=False):
    return {"name": name, "type": typ, "pk": pk, "default": ""}


def landing(tenants=("t016", "t017")):
    return SimpleNamespace(connection="robertlee-agsplit-p", database="fis", tenants=list(tenants))


def plan(tables=("security_2",), kind="sqlserver"):
    return SimpleNamespace(settings=SimpleNamespace(type=kind), tables=list(tables))


class ReadTables(unittest.TestCase):
    def fake(self, per_tenant):
        def columns(session, engine, conn, database, schema, tables=None, pdb=""):
            self.assertEqual((engine, conn, database), ("sqlserver", "robertlee-agsplit-p", "fis"))
            return per_tenant[schema]
        return mock.patch("zerobus_debezium.remote_schema.columns", side_effect=columns)

    def test_keys_and_columns_of_each_table_come_from_the_connection(self):
        cols = [col("id", "BIGINT", pk=True), col("name", "STRING")]
        with self.fake({"t016": {"security_2": cols}, "t017": {"security_2": cols}}):
            got = bronze_landing.read_tables(object(), plan(), landing())
        self.assertEqual(got, {"security_2": {"keys": ["id"], "columns": {"id": "BIGINT", "name": "STRING"}}})

    def test_another_source_type_is_refused(self):
        with self.assertRaisesRegex(ValueError, "its source must be one of sqlserver, not 'postgresql'"):
            bronze_landing.read_tables(object(), plan(kind="postgresql"), landing())

    def test_a_tenant_without_the_table_is_named(self):
        cols = [col("id", "BIGINT", pk=True)]
        with self.fake({"t016": {"security_2": cols}, "t017": {}}):
            with self.assertRaisesRegex(ValueError, "security_2: not in t017 through robertlee-agsplit-p"):
                bronze_landing.read_tables(object(), plan(), landing())

    def test_tenants_with_different_columns_are_refused(self):
        with self.fake({"t016": {"security_2": [col("id", "BIGINT", pk=True)]},
                        "t017": {"security_2": [col("id", "BIGINT", pk=True), col("x", "INT")]}}):
            with self.assertRaisesRegex(ValueError, "the tenants' columns differ"):
                bronze_landing.read_tables(object(), plan(), landing())

    def test_a_keyless_table_is_refused(self):
        cols = [col("name", "STRING")]
        with self.fake({"t016": {"security_2": cols}, "t017": {"security_2": cols}}):
            with self.assertRaisesRegex(ValueError, "security_2: no primary key"):
                bronze_landing.read_tables(object(), plan(), landing())


if __name__ == "__main__":
    unittest.main()
