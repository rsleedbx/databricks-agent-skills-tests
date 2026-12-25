"""synth_sql.Spec.engine's gateway change lines against real gateways' (tests/samples/gateway), on a local Spark: a
round's lines of each engine (SQL Server by change tracking and by CDC, PostgreSQL, MySQL, Oracle) have the real
lines' fields and JSON types (synth_diff), their cursor.sequence orders as the position does, and a reader's
operation and key (land.GATEWAY_OPERATION, gateway_key_sql) come out as they do for a real line. Skipped without
pyspark and Java.

    python3 -m unittest skills/lfc-change-source/tests/test_synth_engines.py
"""
import json
import os
import shutil
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
from lfc_change_source import land, synth_diff, synth_sql  # noqa: E402
from lfc_change_source.cdc_log import SEQUENCES, TEXT  # noqa: E402

SAMPLES = os.path.join(HERE, "samples", "gateway")
COLS = [{"name": "pk", "type": "integer", "primary_key": True}, {"name": "dt", "type": "timestamp", "precision": 6},
        {"name": "ops", "type": "string"}]
SOURCES = ["lfcddemo.lfcddemo"]
# (engine, capture of the table): the real file, the table its lines are of
CELLS = {("SQLSERVER", "ct"): ("sqlserver_ct_t0001.jsonl", None), ("SQLSERVER", "cdc"): ("sqlserver_cdc_t1.jsonl", None),
         ("POSTGRESQL", "cdc"): ("postgresql_lfcddemo.jsonl", "intpk"),
         ("MYSQL", "cdc"): ("mysql_lfcddemo.jsonl", "intpk"), ("ORACLE", "cdc"): ("oracle_lfcddemo.jsonl", "INTPK")}


def spark():
    try:
        from pyspark.sql import SparkSession
    except ImportError:
        return None
    if not shutil.which("java") and not os.environ.get("JAVA_HOME"):
        return None
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)   # its workers on this interpreter (createDataFrame)
    return (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
            .config("spark.sql.warehouse.dir", tempfile.mkdtemp(prefix="engines-")).getOrCreate())


def real(cell) -> dict:
    """{operation: a real line} of the cell's sample (its keyed table's)."""
    name, table = CELLS[cell]
    out = {}
    with open(os.path.join(SAMPLES, name)) as f:
        for x in f.read().splitlines():
            r = json.loads(x)
            if table is None or r["table_id"]["name"] == table:
                out.setdefault(r["operation"], r)
    return out


class Engines(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.s = spark()
        if cls.s is None:
            raise unittest.SkipTest("pyspark and Java")
        cls.events = "ev_engines"
        cls.s.sql(f"DROP TABLE IF EXISTS {cls.events}")
        base = synth_sql.Spec({"intpk": COLS}, {"intpk": 30}, SOURCES, creates=6, snapshot_updates=4)
        for q in synth_sql.round_sql(base, 1, cls.events):
            cls.s.sql(q.replace(" CLUSTER BY (tbl)", " USING parquet"))

    def lines(self, engine, capture):
        from dataclasses import replace
        spec = replace(synth_sql.Spec({"intpk": COLS}, {"intpk": 30}, SOURCES, creates=6, snapshot_updates=4),
                       engine=engine, capture={"intpk": synth_sql.CT} if capture == "ct" else {})
        rows = self.s.sql(synth_sql.gateway_line_sql(spec, "intpk", self.events, 1, [0])).collect()
        return [(int(r["n"]), json.loads(r["line"])) for r in rows], spec

    def test_each_cells_lines_are_shaped_as_the_real_ones(self):
        for cell in CELLS:
            with self.subTest(cell=cell):
                got, _ = self.lines(*cell)
                ops = {}
                for _, x in got:
                    ops.setdefault(x["operation"], x)
                want = real(cell)
                self.assertEqual(set(ops), set(want), cell)   # REPLACE for SQL Server CT, INSERT elsewhere
                for op, r in want.items():
                    d = synth_diff.diff(r, ops[op])
                    self.assertEqual(d, {"missing": [], "extra": [], "types": []}, (cell, op))

    def test_the_sequence_orders_as_the_position(self):
        for cell in CELLS:
            with self.subTest(cell=cell):
                got, _ = self.lines(*cell)
                by_n = [x["cursor"]["sequence"] for _, x in sorted(got, key=lambda g: g[0])]
                self.assertEqual(by_n, sorted(by_n), cell)
                self.assertEqual(len(set(map(len, by_n))), 1, cell)   # fixed width

    def test_t_in_python_is_the_lines_sequence_so_the_split_at_t_holds(self):
        for engine, capture in CELLS:
            with self.subTest(cell=(engine, capture)):
                got, _ = self.lines(engine, capture)
                for n, x in got:
                    self.assertEqual(synth_sql.gateway_cursor(n, engine, capture), x["cursor"]["sequence"])
                ns = sorted(n for n, _ in got)
                t = synth_sql.gateway_cursor(ns[len(ns) // 2], engine, capture)   # T as vm.t_position makes it
                after = [n for n, x in got if x["cursor"]["sequence"] > t]
                self.assertEqual(sorted(after), [n for n in ns if n > ns[len(ns) // 2]])

    def test_a_delete_carries_the_keys_or_the_row_as_the_engine_does(self):
        for cell, keys_only in ((("SQLSERVER", "ct"), True), (("SQLSERVER", "cdc"), False),
                                (("POSTGRESQL", "cdc"), True), (("MYSQL", "cdc"), True), (("ORACLE", "cdc"), False)):
            with self.subTest(cell=cell):
                got, _ = self.lines(*cell)
                dels = [x for _, x in got if x["operation"] == "DELETE"]
                self.assertTrue(dels, cell)
                self.assertEqual({len(x["data"]) for x in dels}, {1 if keys_only else 3}, cell)
                r = real(cell)   # as the real one: its key alone, or every column its insert has
                self.assertEqual(len(r["DELETE"]["data"]), 1 if keys_only else len(r[min(set(r) - {"DELETE",
                                                                                                    "UPDATE"})]["data"]))

    def test_a_reader_takes_the_operation_and_key(self):
        for cell in CELLS:
            with self.subTest(cell=cell):
                got, spec = self.lines(*cell)
                e = synth_sql.gateway_entry(spec, "intpk", 0)
                keys = land.gateway_keys({(0, "intpk"): e})
                self.s.createDataFrame([(json.dumps(x),) for _, x in got], "line STRING").createOrReplaceTempView("l")
                rows = self.s.sql(f"SELECT {land.GATEWAY_OPERATION} AS op, {land.gateway_key_sql(keys)}::STRING AS k "
                                  "FROM (SELECT parse_json(line) AS event FROM l)").collect()
                self.assertTrue(all(r["op"] in ("create", "update", "delete") for r in rows), cell)
                self.assertTrue(all(r["k"] and r["k"] != "[null]" for r in rows), cell)   # the key from data
                if cell == ("SQLSERVER", "ct"):
                    self.assertNotIn("create", {r["op"] for r in rows})   # REPLACE lands as update

    def dbz(self, engine, position, before=False, cols=COLS):
        from dataclasses import replace
        spec = replace(synth_sql.Spec({"intpk": cols}, {"intpk": 30}, ["s1.lfcddemo.lfcddemo"], creates=6,
                                      snapshot_updates=4), engine=engine, position=position, before=before)
        return spec, self.s.sql(synth_sql.log_select_sql(spec, "intpk", self.events, 1, "log"))

    def test_each_connectors_events_are_shaped_as_the_real_ones(self):
        for engine, position, sample in (("POSTGRESQL", "lsn", "pg"), ("SQLSERVER", "change_lsn", "mssql"),
                                          ("MYSQL", "binlog", "mysql"), ("ORACLE", "scn_rs", "oracle")):
            with self.subTest(engine=engine):
                with open(os.path.join(HERE, "samples", "debezium", f"{sample}.jsonl")) as f:
                    want = {}
                    for x in f.read().splitlines():
                        r = json.loads(x)
                        want.setdefault(r["operation"], r)
                _, df = self.dbz(engine, position)
                got = {}
                for r in df.collect():
                    got.setdefault(r["operation"], {"key": json.loads(r["key"].toJson()) if r["key"] else None,
                                                    "value": json.loads(r["value"].toJson())})
                for op, r in want.items():
                    d = synth_diff.diff({"key": r["key"], "value": r["value"]}, got[op])
                    self.assertEqual(d, {"missing": [], "extra": [], "types": []}, (engine, op))
                    self.assertEqual(got[op]["value"]["source"]["connector"], r["value"]["source"]["connector"])

    def test_a_connectors_position_reads_back_in_order_and_replays_keep_their_idempotency_key(self):
        for engine, position in (("POSTGRESQL", "lsn"), ("SQLSERVER", "change_lsn"), ("MYSQL", "binlog"),
                                  ("ORACLE", "scn_rs")):
            with self.subTest(engine=engine):
                _, df = self.dbz(engine, position)
                df.createOrReplaceTempView("ev")
                rows = self.s.sql(f"SELECT _n, {SEQUENCES[position]} AS p, idempotency_key FROM ev ORDER BY _n").collect()
                ps = [r["p"] for r in rows]
                self.assertEqual(ps, sorted(ps), engine)   # the position kind orders as the events were made
                if position not in TEXT:
                    self.assertEqual(len(set(ps)), len(ps), engine)
                self.assertEqual(len({r["idempotency_key"] for r in rows}), len(rows), engine)   # one an event
                _, again = self.dbz(engine, position)
                self.assertEqual([r["idempotency_key"] for r in again.orderBy("_n").collect()],
                                 [r["idempotency_key"] for r in rows])   # the same event, the same key

    def test_a_postgresql_delete_before_image_is_its_key_and_defaults(self):
        _, df = self.dbz("POSTGRESQL", "lsn", before=True)
        vals = {r["operation"]: json.loads(r["value"].toJson()) for r in df.collect()}
        self.assertIsNone(vals["update"]["before"])   # REPLICA IDENTITY DEFAULT: none for an update
        b = vals["delete"]["before"]
        self.assertEqual((b["dt"], b["ops"]), (0, ""))   # the other columns' defaults, the key its own
        self.assertIsInstance(b["pk"], int)
        _, full = self.dbz("SQLSERVER", "change_lsn", before=True)
        v = {r["operation"]: json.loads(r["value"].toJson()) for r in full.collect()}
        self.assertIsNotNone(v["update"]["before"])   # the others: the row before

    def test_a_keyless_tables_events_have_no_key(self):
        keyless = [dict(c, primary_key=False) for c in COLS]
        from dataclasses import replace
        spec = replace(synth_sql.Spec({"intpk": keyless}, {"intpk": 30}, ["s1.d.s"]), engine="SQLSERVER")
        row = self.s.sql(synth_sql.log_select_sql(spec, "intpk", self.events, 1, "log")).first()
        self.assertIsNone(row["key"])

    def test_synths_own_shape_is_unchanged(self):
        got, _ = self.lines("", "cdc")
        self.assertEqual(set(got[0][1]["cursor"]), {"sequence", "formatVersion"})
        self.assertEqual({x["operation"] for _, x in got}, {"INSERT", "UPDATE", "DELETE"})


if __name__ == "__main__":
    unittest.main()
