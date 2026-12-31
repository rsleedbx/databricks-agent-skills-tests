"""Offline checks of lfc_staging_connector.staging on staging folders in gateway_staging's layout: two gateways, three
tenants (schemas), two tables, one of them only two tenants have; a snapshot each, then changes with an update and a
delete. The tables by name, the tenant column in the key and the schema, the snapshot then the changes after its
position, a resumed offset giving only new changes, deletes on their own read, a change file still being written, a
table token's position, a limit, and the refusals.

    uv run --no-project --with pyarrow python -m unittest skills/lfc-staging-connector/tests/test_staging.py
"""
import json
import os
import shutil
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SKILLS = os.path.join(HERE, "..", "..")
for s in ("lfc-staging-connector", "lfc-change-source", "lfc-medallion"):
    sys.path.insert(0, os.path.join(SKILLS, s, "scripts"))
from lfc_staging_connector import staging  # noqa: E402
from lfc_staging_connector.staging import StagingError, StagingSet  # noqa: E402

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except ImportError:  # the check runs with uv run --with pyarrow
    pa = pq = None

DB = "shop"
# table -> (columns [(name, type)], keys)
TABLES = {"orders": ([("id", "INTEGER"), ("amount", "DECIMAL(12, 2)"), ("note", "STRING")], ["id"]),
          "items": ([("order_id", "INTEGER"), ("line", "INTEGER"), ("sku", "STRING")], ["order_id", "line"])}


def cur(n, i=0):
    return f"00000000/{n:08X}-{i:019x}"


def tid(tenant, table):
    return f"T_{tenant}_{table}"


def cid(tenant, table, col):
    return f"C_{tenant}_{table}_{col}"


class Fixture:
    """Staging folders: g1 stages tenants t1 and t2 (orders, items), g2 tenant t3 (orders only)."""

    def __init__(self, base):
        self.base = base
        self.roots = {"g1": os.path.join(base, "g1"), "g2": os.path.join(base, "g2")}
        self.files = {"g1": 0, "g2": 0}

    def put(self, path, text):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as fh:
            fh.write(text)

    def schema(self, g, tenant, table, n=0, extra=()):
        cols, keys = TABLES[table]
        cols = list(cols) + list(extra)
        doc = {"schemas": [{"catalog": DB, "schema": tenant, "tables": [{
            "name": table, "uoid": tid(tenant, table), "primaryKey": {"columns": keys},
            "columns": [{"name": c, "type": t, "uoid": cid(tenant, table, c)} for c, t in cols]}]}]}
        self.put(os.path.join(self.roots[g], "metadata", "table_schemas", tid(tenant, table),
                              f"target_schema.{n}.json"), json.dumps(doc))

    def token(self, g, tenant, table, ts, seq, state="FINISHED"):
        self.put(os.path.join(self.roots[g], "metadata", "snapshot", "table_tokens", tid(tenant, table) + ".json"),
                 json.dumps({"jobRequestTimestamp": int(ts), "startCursor": {"sequence": seq}, "state": state}))

    def snapshot(self, g, tenant, table, rows, seq, ts="1000", token_seq=None, state="FINISHED"):
        cols = [c for c, _ in TABLES[table][0]]
        d = os.path.join(self.roots[g], "snapshot", tid(tenant, table), ts)
        os.makedirs(d, exist_ok=True)
        data = {cid(tenant, table, c): [r.get(c) for r in rows] for c in cols}
        data["__sequence"] = [seq] * len(rows)
        data["__operation"] = ["INSERT"] * len(rows)
        pq.write_table(pa.table(data), os.path.join(d, "part_0.parquet"))
        os.makedirs(os.path.join(d, "_spark_metadata"), exist_ok=True)   # not parquet: left alone
        self.token(g, tenant, table, ts, seq if token_seq is None else token_seq, state)

    def changes(self, g, recs, seg="1700000000000", trailing=""):
        lines = []
        for tenant, table, op, seq, row in recs:
            lines.append(json.dumps({"operation": op, "table_id": {"catalog": DB, "schema": tenant, "name": table,
                                                                   "uoid": tid(tenant, table)},
                                     "cursor": {"sequence": seq},
                                     "data": {cid(tenant, table, c): v for c, v in row.items()}}))
        n = self.files[g]
        self.files[g] += 1
        self.put(os.path.join(self.roots[g], "cdc", seg, str(n)), "\n".join(lines) + "\n" + trailing)


@unittest.skipIf(pq is None, "pyarrow isn't installed (the check runs with uv run --with pyarrow)")
class Staging(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp()
        f = self.f = Fixture(self.d)
        for t in ("t1", "t2"):
            for tbl in ("orders", "items"):
                f.schema("g1", t, tbl)
        f.schema("g2", "t3", "orders")
        f.snapshot("g1", "t1", "orders", [{"id": 1, "amount": "1.50", "note": "a"}, {"id": 2, "amount": "2.00",
                                                                                       "note": "b"}], cur(5))
        f.snapshot("g1", "t2", "orders", [{"id": 1, "amount": "9.00", "note": "x"}], cur(5))
        f.snapshot("g1", "t1", "items", [{"order_id": 1, "line": 1, "sku": "k1"}], cur(5))
        f.snapshot("g1", "t2", "items", [], cur(5))
        f.snapshot("g2", "t3", "orders", [{"id": 1, "amount": "3.00", "note": "z"}], cur(7))
        f.changes("g1", [("t1", "orders", "UPDATE", cur(4), {"id": 1, "amount": "0.10", "note": "old"}),  # before
                         ("t1", "orders", "UPDATE", cur(6), {"id": 1, "amount": "1.75", "note": "a2"}),
                         ("t2", "orders", "INSERT", cur(6, 1), {"id": 2, "amount": "4.00", "note": "y"}),
                         ("t1", "items", "INSERT", cur(6, 2), {"order_id": 2, "line": 1, "sku": "k2"})])
        f.changes("g1", [("t1", "orders", "DELETE", cur(8), {"id": 2})])
        f.changes("g2", [("t3", "orders", "INSERT", cur(8), {"id": 2, "amount": "5.00", "note": "w"})])
        self.st = StagingSet(list(f.roots.values()))

    def tearDown(self):
        shutil.rmtree(self.d)

    def test_tables_by_name_and_tenants(self):
        self.assertEqual(self.st.list_tables(), ["items", "orders"])
        self.assertEqual(self.st.tenants_of("orders"), ["t1", "t2", "t3"])
        self.assertEqual(self.st.tenants_of("items"), ["t1", "t2"])     # a table one tenant lacks: still one table

    def test_tenant_column_in_key_and_schema(self):
        self.assertEqual(self.st.keys("orders"), ["tenant", "id"])
        self.assertEqual(self.st.keys("items"), ["tenant", "order_id", "line"])
        self.assertEqual(self.st.columns("orders"), [("tenant", "STRING"), ("id", "INT"), ("amount", "DECIMAL(12,2)"),
                                                     ("note", "STRING"), ("_seq", "STRING")])

    def test_widest_type_across_tenants(self):
        self.f.schema("g2", "t3", "orders", n=1, extra=[("score", "LONG")])
        self.f.schema("g1", "t1", "orders", n=1, extra=[("score", "INTEGER")])
        st = StagingSet(list(self.f.roots.values()))
        self.assertIn(("score", "BIGINT"), st.columns("orders"))

    def test_snapshot_then_changes_after_its_position(self):
        rows, off = self.st.read("orders", None)
        got = sorted((r["tenant"], r["id"], r.get("amount"), r["_seq"]) for r in rows)
        self.assertEqual(got, [("t1", 1, "1.50", cur(5) + "-1"), ("t1", 1, "1.75", cur(6) + "-1"),
                               ("t1", 2, "2.00", cur(5) + "-1"), ("t2", 1, "9.00", cur(5) + "-1"),
                               ("t2", 2, "4.00", cur(6, 1) + "-1"), ("t3", 1, "3.00", cur(7) + "-1"),
                               ("t3", 2, "5.00", cur(8) + "-1")])
        self.assertNotIn("old", [r.get("note") for r in rows])     # a change before the snapshot: in it already
        self.assertEqual(set(off["m"]), {f"{self.f.roots['g1']}|t1", f"{self.f.roots['g1']}|t2",
                                         f"{self.f.roots['g2']}|t3"})

    def test_same_offset_back_when_nothing_new(self):
        _, off = self.st.read("orders", None)
        rows, again = self.st.read("orders", off)
        self.assertEqual(rows, [])
        self.assertEqual(again, off)          # the framework's stop: the offset it gave

    def test_resume_gives_only_new_changes(self):
        _, off = self.st.read("orders", None)
        self.f.changes("g1", [("t2", "orders", "UPDATE", cur(9), {"id": 2, "amount": "4.50", "note": "y2"}),
                              ("t1", "orders", "UPDATE", cur(6), {"id": 1, "amount": "1.75", "note": "a2"})])  # replay
        rows, off2 = self.st.read("orders", json.loads(json.dumps(off)))    # through JSON, as Spark's offset log
        self.assertEqual([(r["tenant"], r["id"], r["amount"]) for r in rows], [("t2", 2, "4.50")])
        self.assertNotEqual(off2, off)

    def test_deletes_on_their_own_read(self):
        ups, _ = self.st.read("orders", None)
        self.assertFalse(any(r["_seq"].endswith("-0") for r in ups))
        gone, off = self.st.read("orders", None, deletes=True)
        self.assertEqual([(r["tenant"], r["id"], r["_seq"]) for r in gone], [("t1", 2, cur(8) + "-0")])
        self.assertEqual(self.st.read("orders", off, deletes=True)[0], [])

    def test_absent_table_and_unknown_table(self):
        rows, _ = self.st.read("items", None)
        self.assertEqual(sorted((r["tenant"], r["order_id"], r["line"]) for r in rows),
                         [("t1", 1, 1), ("t1", 2, 1)])
        with self.assertRaisesRegex(StagingError, "isn't staged by any of the gateways"):
            self.st.read("nope", None)

    def test_a_file_still_being_written(self):
        self.f.changes("g2", [("t3", "orders", "INSERT", cur(9), {"id": 3, "amount": "6.00", "note": "v"})],
                       trailing='{"operation": "INSERT", "table_id": {"uoid"')
        rows, off = self.st.read("orders", None)
        self.assertIn(("t3", 3), [(r["tenant"], r["id"]) for r in rows])
        # the rest of the line lands: the next read re-reads that file and gives only the new change
        path = os.path.join(self.f.roots["g2"], "cdc", "1700000000000", "1")
        with open(path) as fh:
            head = fh.read().rsplit("\n", 1)[0]
        rec = {"operation": "INSERT", "table_id": {"uoid": tid("t3", "orders")}, "cursor": {"sequence": cur(10)},
               "data": {cid("t3", "orders", "id"): 4}}
        with open(path, "w") as fh:
            fh.write(head + "\n" + json.dumps(rec) + "\n")
        rows, _ = self.st.read("orders", off)
        self.assertEqual([(r["tenant"], r["id"]) for r in rows], [("t3", 4)])

    def test_table_token_position_when_the_snapshot_has_none(self):
        # SQL Server change tracking: the snapshot's __sequence is empty, the token says where its changes start
        self.f.snapshot("g2", "t3", "orders", [{"id": 1, "amount": "3.00", "note": "z"}], "", ts="2000",
                        token_seq=cur(8))
        rows, _ = self.st.read("orders", None)
        t3 = sorted((r["id"], r["_seq"]) for r in rows if r["tenant"] == "t3")
        self.assertEqual(t3, [(1, cur(8) + "-1")])     # the change at cur(8) is in the snapshot: not given again

    def test_position_from_the_rows_when_the_token_has_none(self):
        self.f.token("g2", "t3", "orders", "1000", "")
        rows, _ = self.st.read("orders", None)
        self.assertEqual(sorted((r["id"], r["_seq"]) for r in rows if r["tenant"] == "t3"),
                         [(1, cur(7) + "-1"), (2, cur(8) + "-1")])

    def test_a_snapshot_still_being_written_is_not_read(self):
        # newer files with no finished token (or a token not FINISHED): wait, don't read part of a snapshot
        self.f.snapshot("g2", "t3", "orders", [{"id": 9, "amount": "1.00", "note": "partial"}], cur(9), ts="3000",
                        state="RUNNING")
        rows, off = self.st.read("orders", None)
        self.assertNotIn("t3", {r["tenant"] for r in rows})
        self.f.token("g2", "t3", "orders", "3000", cur(9))
        rows, _ = self.st.read("orders", off)
        self.assertEqual([(r["tenant"], r["id"]) for r in rows], [("t3", 9)])

    def test_a_finished_empty_snapshot(self):
        shutil.rmtree(os.path.join(self.f.roots["g2"], "snapshot"))
        self.f.token("g2", "t3", "orders", "1000", cur(7))
        rows, _ = self.st.read("orders", None)
        self.assertEqual([(r["tenant"], r["id"]) for r in rows if r["tenant"] == "t3"], [("t3", 2)])

    def test_a_tenant_staged_later(self):
        st = StagingSet(list(self.f.roots.values()))
        shutil.rmtree(os.path.join(self.f.roots["g2"], "snapshot"))
        os.remove(os.path.join(self.f.roots["g2"], "metadata", "snapshot", "table_tokens", tid("t3", "orders") + ".json"))
        rows, off = st.read("orders", None)
        self.assertNotIn("t3", {r["tenant"] for r in rows})        # nothing of it until its snapshot
        self.f.snapshot("g2", "t3", "orders", [{"id": 1, "amount": "3.00", "note": "z"}], cur(7))
        rows, _ = st.read("orders", off)
        self.assertEqual(sorted((r["tenant"], r["id"]) for r in rows), [("t3", 1), ("t3", 2)])

    def test_limit_spreads_a_read_over_calls(self):
        seen, off, calls = [], None, 0
        while True:
            rows, new = self.st.read("orders", off, limit=1)
            calls += 1
            seen += rows
            if new == off:
                break
            off = new
        self.assertGreater(calls, 3)
        all_rows, _ = self.st.read("orders", None)
        self.assertEqual(sorted(map(json.dumps, seen)), sorted(map(json.dumps, all_rows)))

    def test_filters_and_tenant_from(self):
        st = StagingSet(list(self.f.roots.values()), tenants=["t1"], tables=["orders"])
        self.assertEqual((st.list_tables(), st.tenants_of("orders")), (["orders"], ["t1"]))
        st = StagingSet(list(self.f.roots.values()), tenant_from="catalog.schema")
        self.assertEqual(st.tenants_of("items"), ["shop.t1", "shop.t2"])
        self.assertEqual(StagingSet(list(self.f.roots.values()), database="other").list_tables(), [])

    def test_refusals(self):
        with self.assertRaisesRegex(StagingError, "tenant_from"):
            StagingSet(["/x"], tenant_from="table")
        with self.assertRaisesRegex(StagingError, "no staging folders"):
            StagingSet([])
        self.f.schema("g2", "t1", "orders")          # one tenant's table in two gateways
        with self.assertRaisesRegex(StagingError, "staged by two gateways"):
            StagingSet(list(self.f.roots.values())).list_tables()
        st = StagingSet(list(self.f.roots.values())[:1], tenant_column="note")
        with self.assertRaisesRegex(StagingError, "has a column named note"):
            st.columns("orders")

    def test_a_delete_and_an_insert_at_one_cursor(self):
        # a replacement: both read, the delete in the delete flow, the insert in the upsert flow, delete first
        _, up = self.st.read("orders", None)
        _, dl = self.st.read("orders", None, deletes=True)
        self.f.changes("g2", [("t3", "orders", "DELETE", cur(9), {"id": 2}),
                              ("t3", "orders", "INSERT", cur(9), {"id": 2, "amount": "5.50", "note": "w2"})])
        ups, _ = self.st.read("orders", up)
        gone, _ = self.st.read("orders", dl, deletes=True)
        self.assertEqual([(r["id"], r["note"], r["_seq"]) for r in ups], [(2, "w2", cur(9) + "-1")])
        self.assertEqual([(r["id"], r["_seq"]) for r in gone], [(2, cur(9) + "-0")])

    def test_a_snapshot_with_no_position_refused(self):
        self.f.snapshot("g2", "t3", "orders", [{"id": 1, "amount": "3.00", "note": "z"}], "", ts="2000", token_seq="")
        with self.assertRaisesRegex(StagingError, "has no position"):
            self.st.read("orders", None)

    def test_partial_row_updates_refused(self):
        self.f.put(os.path.join(self.f.roots["g2"], "metadata", "general_metadata.json"),
                   json.dumps({"sourceType": "SQLSERVER", "partialRowUpdateEnabled": True}))
        with self.assertRaisesRegex(StagingError, "partial row updates"):
            StagingSet(list(self.f.roots.values())).list_tables()
        self.f.put(os.path.join(self.f.roots["g2"], "metadata", "general_metadata.json"),
                   json.dumps({"partialRowUpdateEnabled": False}))
        self.assertEqual(StagingSet(list(self.f.roots.values())).list_tables(), ["items", "orders"])

    def test_keyless_and_differing_keys(self):
        TABLES["logs"] = ([("msg", "STRING")], [])
        try:
            self.f.schema("g1", "t1", "logs")
            with self.assertRaisesRegex(StagingError, "no primary key"):
                StagingSet(list(self.f.roots.values())).keys("logs")
        finally:
            del TABLES["logs"]
        doc_path = os.path.join(self.f.roots["g2"], "metadata", "table_schemas", tid("t3", "orders"),
                                "target_schema.0.json")
        with open(doc_path) as fh:
            doc = json.load(fh)
        doc["schemas"][0]["tables"][0]["primaryKey"]["columns"] = ["note"]
        self.f.put(doc_path, json.dumps(doc))
        with self.assertRaisesRegex(StagingError, "primary keys differ"):
            StagingSet(list(self.f.roots.values())).keys("orders")

    def test_roots_in_a_staging_schema(self):
        sch = os.path.join(self.d, "vol")
        for g in ("g7", "g8"):
            os.makedirs(os.path.join(sch, staging.STAGING_VOLUME + g, g))
        os.makedirs(os.path.join(sch, "other_volume"))
        self.assertEqual([os.path.basename(r) for r in staging.roots_in(sch)], ["g7", "g8"])

    def test_pipeline_spec_one_object_a_table(self):
        spec = staging.pipeline_spec("conn", ["orders", "items"], "cat", "silver")
        self.assertEqual(spec["connection_name"], "conn")
        self.assertEqual([o["table"]["source_table"] for o in spec["objects"]], ["orders", "items"])
        self.assertEqual(spec["objects"][0]["table"]["destination_schema"], "silver")


if __name__ == "__main__":
    unittest.main()
