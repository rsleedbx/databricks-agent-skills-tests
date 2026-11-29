"""Offline checks of lfc_medallion's evidence with a fake spark: bronze (keys from Lakeflow Connect's table property,
columns up to the first section, row counts, history after the snapshot, foreign keys inferred from names), the
source through a UC connection (lfc-source-catalog's remote_query reads), the plan's roles and routes, and hints.

    uv run --no-project --with pyyaml --with sqlglot python -m unittest skills/lfc-medallion/tests/test_evidence.py
"""
import json
import os
import re
import sys
import types
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
for _sib in ("lfc-change-source", "lfc-source-catalog", "lfc-source-statschema"):   # the connection path: [catalog]
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", _sib, "scripts"))
from lfc_medallion import evidence, table_plan

R = types.SimpleNamespace
# a TPC-H-shaped bronze schema: table -> (key, [(column, type)], rows, history [(operation, metrics)])
SNAP = ("MERGE", {"numTargetRowsInserted": "100"})
TPCH = {
    "region": (["r_regionkey"], [("r_regionkey", "int"), ("r_name", "string")], 5, [SNAP]),
    "nation": (["n_nationkey"], [("n_nationkey", "int"), ("n_name", "string"), ("n_regionkey", "int")], 25,
               [SNAP, ("MERGE", {"numTargetRowsMatchedUpdated": "25"})]),
    "supplier": (["s_suppkey"], [("s_suppkey", "int"), ("s_name", "string"), ("s_nationkey", "int")], 500, [SNAP]),
    "customer": (["c_custkey"], [("c_custkey", "int"), ("c_name", "string"), ("c_nationkey", "int")], 7500, [SNAP]),
    "part": (["p_partkey"], [("p_partkey", "int"), ("p_name", "string")], 10000, [SNAP]),
    "partsupp": (["ps_partkey", "ps_suppkey"], [("ps_partkey", "int"), ("ps_suppkey", "int"), ("ps_availqty", "int"),
                                                ("ps_supplycost", "decimal(15,2)")], 40000, [SNAP]),
    "orders": (["o_orderkey"], [("o_orderkey", "int"), ("o_custkey", "int"), ("o_totalprice", "decimal(15,2)"),
                                ("o_orderdate", "date")], 75000, [SNAP, ("MERGE", {"numTargetRowsInserted": "1"})]),
    "lineitem": (["l_orderkey", "l_linenumber"],
                 [("l_orderkey", "int"), ("l_linenumber", "int"), ("l_partkey", "int"), ("l_suppkey", "int"),
                  ("l_quantity", "decimal(15,2)"),
                  ("l_extendedprice", "decimal(15,2)")], 300000,
                 [("CREATE TABLE", {}), SNAP, ("DELETE", {}), ("MERGE", {"numTargetRowsInserted": "4"}),
                  ("MERGE", {"numTargetRowsMatchedUpdated": "2", "numTargetRowsDeleted": "1"})]),
}


class BronzeSpark:
    """Answers the queries bronze_schema runs, for one schema `sales_bronze_east` holding TPCH."""

    def __init__(self, tables=TPCH):
        self.t = tables
        self.queries = []

    def sql(self, q):
        self.queries.append(q)
        quoted = re.findall(r"`([^`]+)`", q)
        name = quoted[-1] if len(quoted) == 3 else None   # `catalog`.`schema`.`table`
        if "information_schema.tables" in q:   # every table, plus a view the plan must leave out
            rows = [R(table_name=n, table_type="STREAMING_TABLE") for n in self.t] + \
                   [R(table_name="recent_orders", table_type="VIEW"),
                    R(table_name="__materialization_mat_1a2b_lineitem_1", table_type="MANAGED"),
                    R(table_name="event_log_ac7b7c4c_5e82_4203_90fe_ca87989b9f72", table_type="MANAGED")]
        elif q.startswith("SHOW TBLPROPERTIES"):
            rows = [R(key="delta.enableChangeDataFeed", value="true"),
                    R(key=evidence.KEYS_PROPERTY, value=json.dumps(self.t[name][0]))]
        elif q.startswith("DESCRIBE TABLE"):
            rows = [R(col_name=c, data_type=t) for c, t in self.t[name][1]] + \
                   [R(col_name="", data_type=""), R(col_name="# Clustering Information", data_type=""),
                    R(col_name=self.t[name][1][0][0], data_type="int")]
        elif q.startswith("SELECT COUNT(*)"):
            rows = [R(n=self.t[name][2])]
        elif "DESCRIBE HISTORY" in q:
            rows = [R(version=i, operation=h[0], operationMetrics=json.dumps(h[1]),
                      operationParameters=json.dumps(h[2] if len(h) > 2 else {}))
                    for i, h in enumerate(self.t[name][3])]
        else:
            raise AssertionError(q)
        return R(collect=lambda: rows)


class Bronze(unittest.TestCase):
    def setUp(self):
        self.s = evidence.bronze_schema(BronzeSpark(), "main", "sales_bronze_east")
        self.by = {t["name"]: t for t in self.s["tables"]}

    def test_keys_from_the_table_property(self):
        pk = {n: [c["name"] for c in t["columns"] if c.get("primary_key")] for n, t in self.by.items()}
        self.assertEqual(pk["lineitem"], ["l_orderkey", "l_linenumber"])
        self.assertEqual(pk["nation"], ["n_nationkey"])

    def test_columns_stop_at_the_first_section(self):
        self.assertEqual([c["name"] for c in self.by["region"]["columns"]], ["r_regionkey", "r_name"])
        self.assertEqual(self.by["orders"]["columns"][2]["type"], "decimal")

    def test_activity_skips_the_snapshot(self):
        # the 4 inserts before the first update count as snapshot: a lower bound
        self.assertEqual(self.s["activity"]["lineitem"], {"inserts": 0, "updates": 2, "deletes": 1})
        self.assertEqual(self.s["activity"]["nation"], {"inserts": 0, "updates": 25, "deletes": 0})
        self.assertEqual(self.s["activity"]["region"], {"inserts": 0, "updates": 0, "deletes": 0})

    def test_foreign_keys_inferred_from_names(self):
        fks = {(n, tuple(fk["columns"]), fk["parent_table"])
               for n, t in self.by.items() for fk in t.get("fk_constraints") or []}
        self.assertTrue({("nation", ("n_regionkey",), "region"), ("supplier", ("s_nationkey",), "nation"),
                         ("orders", ("o_custkey",), "customer"), ("lineitem", ("l_orderkey",), "orders"),
                         ("lineitem", ("l_suppkey",), "supplier"), ("partsupp", ("ps_suppkey",), "supplier"),
                         ("lineitem", ("l_partkey", "l_suppkey"), "partsupp")} <= fks, fks)
        self.assertNotIn(("lineitem", ("l_linenumber",), "orders"), fks)


class HiddenProperty(BronzeSpark):
    """SHOW TBLPROPERTIES without the keys property (as on a workspace); the Unity Catalog API has it."""

    def sql(self, q):
        r = super().sql(q)
        if q.startswith("SHOW TBLPROPERTIES"):
            rows = [x for x in r.collect() if x.key != evidence.KEYS_PROPERTY]
            return R(collect=lambda: rows)
        return r


class FakeWorkspace:
    def __init__(self, tables=TPCH):
        self.asked = []
        self.tables = self
        self.t = tables

    def get(self, full_name):
        self.asked.append(full_name)
        return R(properties={evidence.KEYS_PROPERTY: json.dumps(self.t[full_name.split(".")[-1]][0])})


class KeysFromTheApi(unittest.TestCase):
    def test_api_when_show_tblproperties_hides_it(self):
        w = FakeWorkspace()
        s = evidence.bronze_schema(HiddenProperty(), "main", "sales_bronze_east", workspace=w)
        lineitem = next(t for t in s["tables"] if t["name"] == "lineitem")
        pk = [c["name"] for c in lineitem["columns"] if c.get("primary_key")]
        self.assertEqual(pk, ["l_orderkey", "l_linenumber"])
        self.assertIn("main.sales_bronze_east.lineitem", w.asked)


class History(unittest.TestCase):
    """Where the snapshot ends: several insert-only batches, and a full refresh that starts a new one."""

    def activity(self, history):
        t = {"t": (["k"], [("k", "int")], 10, history)}
        return evidence.bronze_schema(BronzeSpark(t), "main", "s")["activity"]["t"]

    def test_snapshot_in_several_batches(self):
        h = [("MERGE", {"numTargetRowsInserted": "50"}), ("MERGE", {"numTargetRowsInserted": "50"}),
             ("MERGE", {"numTargetRowsMatchedUpdated": "3"}), ("MERGE", {"numTargetRowsInserted": "2"})]
        self.assertEqual(self.activity(h), {"inserts": 2, "updates": 3, "deletes": 0})

    def test_full_refresh_starts_over(self):
        h = [("MERGE", {"numTargetRowsInserted": "50"}), ("MERGE", {"numTargetRowsMatchedUpdated": "3"}),
             ("CREATE OR REPLACE TABLE", {}), ("MERGE", {"numTargetRowsInserted": "50"}),
             ("MERGE", {"numTargetRowsDeleted": "1"})]
        self.assertEqual(self.activity(h), {"inserts": 0, "updates": 0, "deletes": 1})

    def test_inserts_only_is_no_change_evidence(self):
        h = [("MERGE", {"numTargetRowsInserted": "50"}), ("MERGE", {"numTargetRowsInserted": "5"})]
        self.assertEqual(self.activity(h), {"inserts": 0, "updates": 0, "deletes": 0})


class InferByName(unittest.TestCase):
    def test_full_key_name_before_the_bare_one(self):   # ORM keys: customer_id, product_id both strip to "id"
        tables = [{"name": "customer", "columns": [{"name": "customer_id", "primary_key": True}]},
                  {"name": "product", "columns": [{"name": "product_id", "primary_key": True}]},
                  {"name": "orders", "columns": [{"name": "order_id", "primary_key": True}, {"name": "customer_id"},
                                                 {"name": "product_id"}]}]
        evidence.infer_foreign_keys(tables)
        fks = {(tuple(f["columns"]), f["parent_table"]) for f in tables[2]["fk_constraints"]}
        self.assertEqual(fks, {(("customer_id",), "customer"), (("product_id",), "product")})


class NotKeysOfOthers(unittest.TestCase):
    def test_own_key_and_unprefixed_columns(self):
        tables = [{"name": "a", "columns": [{"name": "id", "primary_key": True}, {"name": "external_id"}]},
                  {"name": "b", "columns": [{"name": "id", "primary_key": True}]}]
        evidence.infer_foreign_keys(tables)
        self.assertEqual([t.get("fk_constraints") for t in tables], [None, None])   # no a.id -> b, no external_id -> b


class Plan(unittest.TestCase):
    def test_roles_and_routes(self):
        p = table_plan(BronzeSpark(), "main", "sales_bronze_east")
        t = p["tables"]
        self.assertNotIn("recent_orders", t)   # a view: no history, not planned
        self.assertEqual(sorted(t), sorted(TPCH))   # nor the pipeline's backing tables
        self.assertEqual((t["lineitem"]["role"], t["lineitem"]["route"]), ("fact", "pipeline"))
        self.assertEqual(t["orders"]["role"], "fact")
        self.assertEqual((t["partsupp"]["role"], t["partsupp"]["route"]), ("bridge", "merge"))
        for n in ("supplier", "customer", "nation", "region", "part"):
            self.assertIn(t[n]["role"], ("dimension", "lookup"), (n, t[n]["why"]))
            self.assertEqual(t[n]["route"], "merge")
        self.assertIn("inferred from names", t["lineitem"]["why"])
        self.assertEqual(p["evidence"], "bronze main.sales_bronze_east")

    def test_hint_wins(self):
        hints = {"nation": "lookup", "orders": {"role": "log"}}
        p = table_plan(BronzeSpark(), "main", "sales_bronze_east", hints=hints)
        self.assertEqual((p["tables"]["nation"]["role"], p["tables"]["nation"]["decided_by"]), ("lookup", "hint"))
        self.assertEqual((p["tables"]["orders"]["silver"], p["tables"]["orders"]["route"]), (["append"], "pipeline"))
        self.assertIn("guessed", p["tables"]["orders"])

    def test_bad_hints(self):
        with self.assertRaisesRegex(ValueError, "no such table"):
            table_plan(BronzeSpark(), "main", "sales_bronze_east", hints={"nope": "fact"})
        with self.assertRaisesRegex(ValueError, "isn't one of"):
            table_plan(BronzeSpark(), "main", "sales_bronze_east", hints={"nation": "reference"})

    def test_routes_override(self):
        routes = {"dimension": "pipeline", "lookup": "pipeline", "bridge": "pipeline"}
        p = table_plan(BronzeSpark(), "main", "sales_bronze_east", routes=routes)
        self.assertTrue(all(t["route"] == "pipeline" for t in p["tables"].values()))


class Row(tuple):
    """A remote_query row: by position (the catalog's column and key queries) and by name (sizes, activity)."""

    def __new__(cls, names, values):
        r = super().__new__(cls, values)
        r._names = names
        return r

    def asDict(self):  # noqa: N802  (pyspark's name)
        return dict(zip(self._names, self))


COLS = ("table_name", "ordinal_position", "column_name", "data_type", "character_maximum_length", "numeric_precision",
        "numeric_scale", "datetime_precision", "is_nullable", "column_default")
KEYS = ("kind", "table_name", "constraint_name", "column_name", "ordinal_position", "ref_table", "ref_column",
        "on_delete", "on_update")


def col(t, n, name, typ, prec=None, scale=None):
    return Row(COLS, (t, n, name, typ, None, prec, scale, None, "NO", None))


class Connection(unittest.TestCase):
    """The source's catalog through remote_query, read by lfc-source-catalog: declared keys and foreign keys, sizes,
    the counters."""

    class Spark:
        refuse = ()   # the queries (by a word in them) refused as a login without the privilege is

        def __init__(self):
            self.queries = []

        def sql(self, q):
            self.queries.append(q)
            if any(w in q for w in self.refuse):
                raise RuntimeError("SELECT command denied to user (permission denied)")
            if "version()" in q:   # the flavor of a POSTGRESQL connection
                rows = [Row(("version",), ("PostgreSQL 16.4 on x86_64-pc-linux-gnu",))]
            elif "information_schema.columns" in q:   # out of order: sorted by ordinal_position
                rows = [col("supplier", 3, "s_acctbal", "numeric", 15, 2), col("nation", 1, "n_nationkey", "integer"),
                        col("nation", 2, "n_name", "character"), col("supplier", 1, "s_suppkey", "integer"),
                        col("supplier", 2, "s_nationkey", "integer")]
            elif "pg_constraint" in q:
                rows = [Row(KEYS, ("P", "nation", "nation_pkey", "n_nationkey", 1, None, None, None, None)),
                        Row(KEYS, ("P", "supplier", "supplier_pkey", "s_suppkey", 1, None, None, None, None)),
                        Row(KEYS, ("F", "supplier", "supplier_fk1", "s_nationkey", 1, "nation", "n_nationkey",
                                   "NO ACTION", "NO ACTION"))]
            elif "pg_relation_size" in q:   # the size query
                rows = [Row(("table_schema", "table_name", "rows_est"), ("east", "nation", 25)),
                        Row(("table_schema", "table_name", "rows_est"), ("east", "supplier", 500))]
            elif "pg_stat_user_tables" in q:   # the counters; nation: only its load, which is no evidence
                n = ("table_name", "live", "ins", "upd", "del")
                rows = [Row(n, ("nation", 25, 25, 0, 0)), Row(n, ("supplier", 500, 500, 3, 0))]
            else:
                raise AssertionError(q)
            return R(collect=lambda: rows)

    def test_declared_keys_and_activity(self):
        spark = self.Spark()
        s = evidence.connection_schema(spark, "pg_conn", "sales", "east", "POSTGRESQL")
        by = {t["name"]: t for t in s["tables"]}
        fk = by["supplier"]["fk_constraints"][0]
        self.assertEqual((fk["columns"], fk["parent_table"]), (["s_nationkey"], "nation"))
        self.assertTrue(by["nation"]["columns"][0]["primary_key"])
        self.assertEqual(by["supplier"]["columns"][2]["type"], "decimal")   # statschema's name: a measure to the rules
        self.assertEqual({n: t["row_count"] for n, t in by.items()}, {"nation": 25, "supplier": 500})
        self.assertEqual(s["activity"]["supplier"]["updates"], 3)
        self.assertNotIn("nation", s["activity"])
        start = "SELECT * FROM remote_query('pg_conn', database => 'sales'"
        self.assertTrue(all(q.startswith(start) for q in spark.queries))
        self.assertTrue(all("'east'" in q for q in spark.queries if "version()" not in q))
        self.assertTrue(any("relispartition" in q for q in spark.queries))   # a partitioned table's partitions aren't tables

    def test_plan_through_the_connection(self):
        p = table_plan(self.Spark(), "main", "sales_bronze_east", connection="pg_conn", database="sales",
                       source_schema="east", connection_type="POSTGRESQL")
        self.assertEqual(p["evidence"], "connection pg_conn (POSTGRESQL)")
        self.assertEqual(p["tables"]["nation"]["route"], "merge")
        self.assertNotIn("inferred", p["tables"]["supplier"]["why"])


class Engines(unittest.TestCase):
    """The connection types with catalog reads, a login without the counters, the database as MySQL's schema."""

    def test_the_connection_types(self):
        self.assertEqual(evidence.CONNECTION_TYPES, ("POSTGRESQL", "MYSQL", "SQLSERVER"))

    def test_no_counters_privilege_gives_no_activity(self):
        class Spark(Connection.Spark):
            refuse = ("pg_stat_user_tables WHERE",)   # the counters' query, not the sizes' join
        s = evidence.connection_schema(Spark(), "pg_conn", "sales", "east", "POSTGRESQL")
        self.assertEqual(s["activity"], {})
        self.assertEqual({t["name"]: t.get("row_count") for t in s["tables"]}, {"nation": 25, "supplier": 500})
        self.assertIn("no counters", s["evidence"])

    def test_mysql_schema_is_the_database(self):
        spark = Connection.Spark()
        with self.assertRaises(AssertionError):   # the fake answers PostgreSQL's queries only; the first query counts
            table_plan(spark, "main", "sales_bronze_east", connection="my", database="shop", connection_type="MYSQL")
        self.assertIn("'shop'", spark.queries[0])
        self.assertNotIn("database =>", spark.queries[0])   # MySQL: the connection's database, the schema named

    def test_no_tables_found_is_an_error(self):
        class Empty(Connection.Spark):
            def sql(self, q):
                return R(collect=list)
        with self.assertRaisesRegex(ValueError, "no tables in database shop, schema nope"):
            table_plan(Empty(), "main", "b", connection="c", database="shop", source_schema="nope", connection_type="POSTGRESQL")

    def test_engine_from_the_connection_and_fallback(self):
        class W:
            def __init__(self, kind):
                self.connections = self
                self.kind = kind

            def get(self, name):
                return R(connection_type=R(value=self.kind))
        self.assertEqual(evidence.connection_type_of("c", W("SQLSERVER")), "SQLSERVER")
        p = table_plan(BronzeSpark(), "main", "sales_bronze_east", connection="snow", workspace=W("SNOWFLAKE"))
        self.assertIn("connection type SNOWFLAKE: no catalog queries for it, bronze used", p["evidence"])
        self.assertEqual(p["tables"]["lineitem"]["role"], "fact")


class Situations(unittest.TestCase):
    def test_appends_and_overwrite(self):   # an append-only destination: WRITE / STREAMING UPDATE; an overwrite resets
        h = [("WRITE", {"numOutputRows": "100"}, {"mode": "Append"}), ("UPDATE", {"numUpdatedRows": "2"}),
             ("STREAMING UPDATE", {"numOutputRows": "7"}), ("WRITE", {"numOutputRows": "50"}, {"mode": "Overwrite"}),
             ("DELETE", {"numDeletedRows": "1"})]
        t = {"t": (["k"], [("k", "int")], 10, h)}
        self.assertEqual(evidence.bronze_schema(BronzeSpark(t), "main", "s")["activity"]["t"],
                         {"inserts": 0, "updates": 0, "deletes": 1})
        self.assertEqual(evidence.bronze_schema(BronzeSpark({"t": (["k"], [("k", "int")], 10, h[:3])}), "main", "s")
                         ["activity"]["t"], {"inserts": 7, "updates": 2, "deletes": 0})

    def test_system_columns_left_out(self):   # SCD type 2 and file sources add these
        cols = [("k", "int"), ("v", "string"), ("__START_AT", "timestamp"), ("__END_AT", "timestamp"),
                ("_rescued_data", "string")]
        s = evidence.bronze_schema(BronzeSpark({"t": (["k"], cols, 3, [SNAP])}), "main", "s")
        self.assertEqual([c["name"] for c in s["tables"][0]["columns"]], ["k", "v"])

    def test_orm_table_id(self):   # Rails and most ORMs: orders.customer_id -> customers.id
        tables = [{"name": "customers", "columns": [{"name": "id", "primary_key": True}, {"name": "name"}]},
                  {"name": "categories", "columns": [{"name": "id", "primary_key": True}]},
                  {"name": "orders", "columns": [{"name": "id", "primary_key": True}, {"name": "customer_id"},
                                                 {"name": "category_id"}, {"name": "external_id"}]}]
        evidence.infer_foreign_keys(tables)
        fks = {(tuple(f["columns"]), f["parent_table"]) for f in tables[2]["fk_constraints"]}
        self.assertEqual(fks, {(("customer_id",), "customers"), (("category_id",), "categories")})

    def test_no_row_counts(self):
        spark = BronzeSpark()
        s = evidence.bronze_schema(spark, "main", "sales_bronze_east", count_rows=False)
        self.assertFalse(any("COUNT(*)" in q for q in spark.queries))
        self.assertTrue(all("row_count" not in t for t in s["tables"]))


class Busy(unittest.TestCase):
    """The measured activity overrides the role's route: a much-changed table goes to the pipeline."""

    def plan(self, history, rows=1000, **kw):
        t = {"solo": (["pk"], [("pk", "int"), ("dt", "timestamp")], rows, history)}
        return table_plan(BronzeSpark(t), "main", "s", **kw)["tables"]["solo"]

    def test_busy_dimension_to_the_pipeline(self):
        t = self.plan([SNAP, ("MERGE", {"numTargetRowsMatchedUpdated": "1900", "numTargetRowsDeleted": "200"})])
        self.assertEqual((t["role"], t["route"]), ("dimension", "pipeline"))
        self.assertIn("busy (2100 changes recorded, 2.1 per row)", t["why"])

    def test_one_bulk_update_isnt_busy(self):   # every row changed once (a relabel at setup)
        t = self.plan([SNAP, ("MERGE", {"numTargetRowsMatchedUpdated": "7500"})], rows=7500)
        self.assertEqual(t["route"], "merge")

    def test_quiet_dimension_stays(self):
        t = self.plan([SNAP, ("MERGE", {"numTargetRowsMatchedUpdated": "32"})])
        self.assertEqual(t["route"], "merge")

    def test_no_row_counts_no_override(self):
        history = [SNAP, ("MERGE", {"numTargetRowsMatchedUpdated": "7500"})]
        spark = BronzeSpark({"solo": (["pk"], [("pk", "int")], 10, history)})
        t = table_plan(spark, "main", "s", count_rows=False)["tables"]["solo"]
        self.assertEqual(t["route"], "merge")
        self.assertIn("rows not counted: busy not checked", t["why"])

    def test_through_the_connection_the_load_isnt_change(self):
        class Spark(Connection.Spark):
            def __init__(self, ins):
                super().__init__()
                self.ins = ins

            def sql(self, q):
                n = ("table_name", "live", "ins", "upd", "del")
                if "pg_relation_size" in q:   # the sizes: nation's rows now
                    r = ("table_schema", "table_name", "rows_est")
                    return R(collect=lambda: [Row(r, ("east", "nation", 1000)), Row(r, ("east", "supplier", 500))])
                if "pg_stat_user_tables" in q:
                    return R(collect=lambda: [Row(n, ("nation", 1000, self.ins, 0, 0)), Row(n, ("supplier", 500, 500, 3, 0))])
                return super().sql(q)
        kw = {"connection": "pg_conn", "database": "sales", "source_schema": "east", "connection_type": "POSTGRESQL"}
        quiet = table_plan(Spark(1000), "main", "s", **kw)["tables"]["nation"]
        self.assertEqual(quiet["route"], "merge")   # only its load
        busy = table_plan(Spark(4000), "main", "s", **kw)["tables"]["nation"]
        self.assertEqual(busy["route"], "pipeline")
        self.assertIn("busy (3000 changes recorded, 3.0 per row)", busy["why"])

    def test_threshold_and_hint(self):
        h = [SNAP, ("MERGE", {"numTargetRowsMatchedUpdated": "50"})]
        self.assertEqual(self.plan(h, rows=10, busy_changes=40)["route"], "pipeline")
        self.assertEqual(self.plan(h, rows=10, busy_changes=40, busy_per_row=10)["route"], "merge")
        busy = [SNAP, ("MERGE", {"numTargetRowsMatchedUpdated": "5000"})]
        self.assertEqual(self.plan(busy, hints={"solo": "lookup"})["route"], "merge")   # a hint's route stands


if __name__ == "__main__":
    unittest.main()


class SplitTables(unittest.TestCase):
    def test_one_rule_for_every_split(self):
        from lfc_medallion import split_tables
        roles = {"history": "log", "account": "dimension", "partsupp": "bridge", "nation": "lookup", "x": "",
                 "orders": "fact", "new_order": "queue"}
        self.assertEqual(split_tables(roles), (["history", "x", "orders", "new_order"],
                                               ["account", "partsupp", "nation"]))   # a role-less table is busy
        self.assertEqual(split_tables({"partsupp": "bridge"}, routes={"bridge": "pipeline"}), (["partsupp"], []))
