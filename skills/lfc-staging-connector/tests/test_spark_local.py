"""The staging connector through the community framework's lakeflow_connect data source on a local Spark session: the
metadata virtual table the ingestion pipeline reads, a batch read, a streaming read (availableNow) and its delete flow,
and a stream resumed from its checkpoint giving only the new change. Skipped without pyspark (the framework's: 4.2
prerelease), the framework's wheel and Java; the repo's offline checks don't install them. The AUTO CDC flows
themselves (apply_changes) need a Lakeflow pipeline, so they aren't run here.

    PYTHONPATH= JAVA_HOME=<a JDK 17> uv run --no-project --prerelease allow --with pyarrow \
        --with 'pyspark==4.2.0.dev4' --with <lakeflow_community_connectors-0.2.0 wheel> \
        python -m unittest skills/lfc-staging-connector/tests/test_spark_local.py
"""
import json
import os
import shutil
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from test_staging import SKILLS, Fixture, cur, pq  # noqa: E402

try:
    from lfc_staging_connector.connector import StagingDataSource
    from pyspark.sql import SparkSession
except ImportError:
    StagingDataSource = None


@unittest.skipIf(StagingDataSource is None or pq is None or not os.environ.get("JAVA_HOME"),
                 "needs pyspark, pyarrow, the community framework and JAVA_HOME")
class SparkLocal(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # the Python workers import the connector too
        paths = [os.path.join(SKILLS, s, "scripts") for s in ("lfc-staging-connector", "lfc-change-source",
                                                             "lfc-medallion")] + [HERE]
        os.environ["PYTHONPATH"] = os.pathsep.join(paths + [os.environ.get("PYTHONPATH", "")])
        cls.spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.spark.dataSource.register(StagingDataSource)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.d = tempfile.mkdtemp()
        f = self.f = Fixture(self.d)
        for t in ("t1", "t2"):
            f.schema("g1", t, "orders")
        f.snapshot("g1", "t1", "orders", [{"id": 1, "amount": "1.50", "note": "a"}], cur(5))
        f.snapshot("g1", "t2", "orders", [{"id": 1, "amount": "2.50", "note": "b"}], cur(5))
        f.changes("g1", [("t2", "orders", "UPDATE", cur(6), {"id": 1, "amount": "2.75", "note": "b2"}),
                         ("t1", "orders", "DELETE", cur(7), {"id": 1})])
        self.opt = {"staging_roots": f.roots["g1"], "tableName": "orders"}

    def tearDown(self):
        shutil.rmtree(self.d)

    def _stream(self, name, deletes=False):
        r = self.spark.readStream.format("lakeflow_connect").options(**self.opt)
        if deletes:
            r = r.option("isDeleteFlow", "true")
        out, ck = os.path.join(self.d, name), os.path.join(self.d, name + "_ck")
        r.load().writeStream.format("parquet").option("path", out).option("checkpointLocation", ck) \
            .trigger(availableNow=True).start().awaitTermination()
        return sorted((r["tenant"], r["id"], r["note"]) for r in self.spark.read.parquet(out).collect())

    def test_metadata_batch_stream_deletes_resume(self):
        md = self.spark.read.format("lakeflow_connect").option("staging_roots", self.f.roots["g1"]) \
            .option("tableName", "_community_table_metadata").option("tableNameList", json.dumps(["orders"])) \
            .option("tableConfigs", "{}").load().collect()
        self.assertEqual([(r["primary_keys"], r["cursor_field"], r["ingestion_type"]) for r in md],
                         [(["tenant", "id"], "_seq", "cdc_with_deletes")])
        df = self.spark.read.format("lakeflow_connect").options(**self.opt).load()
        self.assertEqual(df.schema.simpleString(), "struct<tenant:string,id:int,amount:decimal(12,2),note:string,"
                                                   "_seq:string>")
        want = [("t1", 1, "a"), ("t2", 1, "b"), ("t2", 1, "b2")]
        self.assertEqual(sorted((r["tenant"], r["id"], r["note"]) for r in df.collect()), want)
        self.assertEqual(self._stream("up"), want)
        self.assertEqual(self._stream("del", deletes=True), [("t1", 1, None)])
        self.f.changes("g1", [("t2", "orders", "INSERT", cur(8), {"id": 2, "amount": "9.00", "note": "n"})])
        self.assertEqual(self._stream("up"), want + [("t2", 2, "n")])


if __name__ == "__main__":
    unittest.main()
