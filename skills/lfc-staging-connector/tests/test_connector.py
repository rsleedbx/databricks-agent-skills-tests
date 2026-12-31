"""Offline checks of lfc_staging_connector.connector, the community framework's LakeflowConnect over the staging
reader: the connection's options, the schema as Spark types with the key columns not nullable, the metadata the
framework's ingestion pipeline reads (keys with the tenant column, the cursor, cdc_with_deletes), and reads through
read_table and read_table_deletes. Skipped without pyspark and the framework (lakeflow-community-connectors: its
wheel, wheelhouse/_framework/ in its repo), which the repo's offline checks don't install.

    uv run --no-project --with pyarrow --with pyspark --with <framework wheel> python -m unittest \
        skills/lfc-staging-connector/tests/test_connector.py
"""
import os
import shutil
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from test_staging import Fixture, cur, pq  # noqa: E402  (puts the skills on sys.path)

try:
    from lfc_staging_connector import connector
    from pyspark.sql.types import DecimalType, IntegerType, StringType
except ImportError:
    connector = None


@unittest.skipIf(connector is None or pq is None, "needs pyspark, pyarrow and the community framework")
class Connector(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp()
        f = Fixture(self.d)
        for t in ("t1", "t2"):
            f.schema("g1", t, "orders")
        f.snapshot("g1", "t1", "orders", [{"id": 1, "amount": "1.50", "note": "a"}], cur(5))
        f.snapshot("g1", "t2", "orders", [{"id": 1, "amount": "2.50", "note": "b"}], cur(5))
        f.changes("g1", [("t1", "orders", "DELETE", cur(6), {"id": 1})])
        self.c = connector.StagingLakeflowConnect({"staging_schema": "", "staging_roots": f.roots["g1"]})

    def tearDown(self):
        shutil.rmtree(self.d)

    def test_tables_schema_metadata(self):
        self.assertEqual(self.c.list_tables(), ["orders"])
        s = self.c.get_table_schema("orders", {})
        self.assertEqual([f.name for f in s.fields], ["tenant", "id", "amount", "note", "_seq"])
        self.assertEqual((s["id"].dataType, s["amount"].dataType, s["tenant"].dataType),
                         (IntegerType(), DecimalType(12, 2), StringType()))
        self.assertEqual((s["tenant"].nullable, s["id"].nullable, s["note"].nullable), (False, False, True))
        self.assertEqual(self.c.read_table_metadata("orders", {}),
                         {"primary_keys": ["tenant", "id"], "cursor_field": "_seq", "ingestion_type": "cdc_with_deletes"})

    def test_reads(self):
        rows, off = self.c.read_table("orders", None, {"max_records_per_batch": "100"})
        self.assertEqual(sorted((r["tenant"], r["id"]) for r in rows), [("t1", 1), ("t2", 1)])
        gone, _ = self.c.read_table_deletes("orders", None, {})
        self.assertEqual([(r["tenant"], r["id"]) for r in gone], [("t1", 1)])
        rows, again = self.c.read_table("orders", off, {})
        self.assertEqual((list(rows), again), ([], off))

    def test_spark_types(self):
        self.assertEqual(connector.spark_type("DECIMAL(38, 10)"), DecimalType(38, 10))
        self.assertEqual(connector.spark_type("GEOGRAPHY"), StringType())

    def test_data_source_binds_the_connector(self):
        self.assertIs(connector.StagingDataSource._lakeflow_connect_cls, connector.StagingLakeflowConnect)


if __name__ == "__main__":
    unittest.main()
