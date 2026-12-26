"""synth_sql.Spec.engine beyond a change line's fields, against what real gateways and Debezium wrote
(tests/samples): table and column ids in each engine's grammar, Oracle's upper-case names, a keyless table's update as
a DELETE and an INSERT at one cursor (applied in order, the rows come out as the expected state), its schema file's
whole-row key, a gateway's snapshot layout and token, and Debezium's heartbeat rows. On a local Spark; skipped without
pyspark and Java.

    python3 -m unittest skills/lfc-change-source/tests/test_synth_engine_layout.py
"""
import glob
import json
import os
import re
import sys
import tempfile
import unittest
from dataclasses import replace

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, HERE)
from lfc_change_source import gateway_staging, synth_diff, synth_sql  # noqa: E402
from test_synth_engines import COLS, SAMPLES, spark  # noqa: E402

ENGINES = ("SQLSERVER", "POSTGRESQL", "MYSQL", "ORACLE")
# a real line's file and keyless table, an engine
REAL = {"SQLSERVER": "sqlserver_cdc_t1.jsonl", "POSTGRESQL": "postgresql_lfcddemo.jsonl",
        "MYSQL": "mysql_lfcddemo.jsonl", "ORACLE": "oracle_lfcddemo.jsonl"}
# each engine's id grammar as a pattern (formats.GATEWAY_ENGINE's ids): a table's, a column's
IDS = {"num": (r"T_[A-Za-z0-9]+_\d+_\d+", r"C_[A-Za-z0-9]+_\d+_\d+_\d+"),
       "md5": (r"T_[0-9a-f]{32}", r"C_[0-9a-f]{1,32}"),
       "MD5": (r"T_[0-9A-F]{32}_\d+_[0-9A-F]{32}", r"C_[0-9A-F]{32}_\d+_[0-9A-F]{32}_[0-9A-F]{32}")}
KEYLESS = [{"name": "pk", "type": "integer"}, {"name": "dt", "type": "timestamp", "precision": 6},
           {"name": "ops", "type": "string"}]
SOURCES = ["lfcddemo.lfcddemo", "lfcddemo.lfcddemo2"]


def real_lines(engine: str) -> list:
    with open(os.path.join(SAMPLES, REAL[engine])) as f:
        return [json.loads(x) for x in f.read().splitlines()]


def spec(engine: str, **kw) -> synth_sql.Spec:
    return replace(synth_sql.Spec({"intpk": COLS, "dtix": KEYLESS}, {"intpk": 30, "dtix": 30}, SOURCES, creates=6,
                                  snapshot_updates=4), engine=engine, **kw)


class Layout(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.s = spark()
        if cls.s is None:
            raise unittest.SkipTest("pyspark and Java")
        cls.events = "ev_layout"
        cls.s.sql(f"DROP TABLE IF EXISTS {cls.events}")
        for r in (1, 2):
            for q in synth_sql.round_sql(spec(""), r, cls.events):
                cls.s.sql(q.replace(" CLUSTER BY (tbl)", " USING parquet"))

    def lines(self, sp, table, rnd=1, srcs=(0, 1)):
        q = synth_sql.gateway_line_sql(sp, table, self.events, rnd, list(srcs))
        return [(int(r["n"]), int(r["o"]), json.loads(r["line"])) for r in self.s.sql(q + " ORDER BY n, o").collect()]

    def test_ids_are_in_the_engines_grammar_as_the_real_ones_are(self):
        from lfc_change_source.formats import GATEWAY_ENGINE
        for e in ENGINES:
            with self.subTest(engine=e):
                tp, cp = IDS[GATEWAY_ENGINE[e]["ids"]]
                for r in real_lines(e):   # the pattern fits the real ids
                    self.assertRegex(r["table_id"]["uoid"], f"^{tp}$")
                    for c in r["data"]:
                        self.assertRegex(c, f"^{cp}$")
                sp = spec(e)
                got = self.lines(sp, "intpk")
                for i in (0, 1):   # the lines' ids are the schema file's (gateway_entry), each source its own table id
                    entry = synth_sql.gateway_entry(sp, "intpk", i)
                    self.assertRegex(entry["id"], f"^{tp}$")
                    ids = {x["table_id"]["uoid"] for _, _, x in got if x["table_id"]["schema"] == SOURCES[i].split(".")[1]}
                    self.assertEqual(ids, {entry["id"]})
                    self.assertEqual(self.s.sql(f"SELECT {synth_sql.gateway_table_id_sql(sp, 1, str(i))}").first()[0],
                                     synth_sql.gateway_table_id(sp, 1, i))
                    cols = {c for _, _, x in got for c in x["data"]}
                    self.assertTrue(cols <= {cid for _, _, cid in entry["columns"]}, e)
                    for _, _, cid in entry["columns"]:
                        self.assertRegex(cid, f"^{cp}$")

    def test_a_keyless_update_is_a_delete_then_an_insert_at_one_cursor_as_the_real_ones(self):
        for e in ENGINES:
            with self.subTest(engine=e):
                want = [r for r in real_lines(e) if r["table_id"]["name"].lower() in ("dtix", "t1", "history")]
                got = self.lines(spec(e), "dtix")
                by = {}
                for n, o, x in got:
                    by.setdefault(n, []).append(x)
                pairs = [v for v in by.values() if len(v) == 2]
                self.assertTrue(pairs, e)
                for d, i in pairs:
                    self.assertEqual((d["operation"], i["operation"]), ("DELETE", "INSERT"))
                    self.assertEqual(d["cursor"]["sequence"], i["cursor"]["sequence"])
                    self.assertEqual(set(d["data"]), set(i["data"]))   # a keyless delete: the whole row
                    self.assertNotEqual(d["data"], i["data"])
                    if want:
                        real = {r["operation"]: r for r in want}
                        for op, x in (("DELETE", d), ("INSERT", i)):
                            if op in real:
                                self.assertEqual(synth_diff.diff(real[op], x), {"missing": [], "extra": [], "types": []})
                self.assertFalse([x for _, _, x in got if x["operation"] == "UPDATE"])

    def test_a_keyless_tables_lines_applied_in_order_give_the_expected_rows(self):
        for e in ENGINES:
            with self.subTest(engine=e):
                sp = spec(e)
                entry = synth_sql.gateway_entry(sp, "dtix", 0)
                name = {cid: c for c, _, cid in entry["columns"]}

                def row(x, name=name):
                    return tuple(sorted((name[c], None if v is None else str(v)) for c, v in x.items()))

                def state(upto, sp=sp):
                    q = synth_sql.expected_sql(sp, "dtix", self.events, upto)
                    return {tuple(sorted((k, None if v is None else str(v)) for k, v in r.asDict().items()
                                         if k != "_source")) for r in self.s.sql(q).collect()
                            if r["_source"] == SOURCES[0]}
                fmt = self.s.sql(  # a value as the line holds it (gateway text), to compare the two sides alike
                    f"SELECT {synth_sql.row_sql(sp, 'dtix', '0', 'r.id', '0')} FROM range(30) r").collect()
                have = {tuple(sorted((k, None if v is None else str(v)) for k, v in
                                     json.loads(json.dumps(r.asDict(), default=str)).items())) for r in fmt}
                # the snapshot's rows, then every line in order: a key (the whole row) removed, added
                current = set(have)
                for rnd in (1, 2):
                    for _, _, x in self.lines(sp, "dtix", rnd, (0,)):
                        r = row(x["data"])
                        if x["operation"] == "DELETE":
                            self.assertIn(_norm(r), {_norm(c) for c in current}, (e, rnd, "deleted row not there"))
                            current = {c for c in current if _norm(c) != _norm(r)}
                        else:
                            current.add(r)
                self.assertEqual({_norm(c) for c in current}, {_norm(c) for c in state(2)}, e)

    def test_a_keyless_schema_file_keys_every_column_as_the_real_one(self):
        with open(os.path.join(SAMPLES, "sqlserver_snapshot_layout.json")) as f:
            want = json.load(f)["keyless_schema"]
        for e in ENGINES:
            with self.subTest(engine=e):
                _, text = synth_sql.gateway_schema(spec(e), "dtix", 0)
                t = json.loads(text)["schemas"][0]["tables"][0]
                self.assertEqual(t["primaryKey"]["name"], "dtix_pk")
                self.assertEqual(t["primaryKey"]["columns"], [c["name"] for c in t["columns"]])
                self.assertEqual(set(t), set(want["keys"]))
                parsed = gateway_staging.parse_schema(text)
                self.assertEqual(next(iter(parsed.values()))["keys"], [c["name"] for c in t["columns"]])
        _, text = synth_sql.gateway_schema(spec(""), "dtix", 0)   # synth's own shape: no key, as before
        self.assertEqual(json.loads(text)["schemas"][0]["tables"][0]["primaryKey"], {"columns": []})

    def test_a_gateway_snapshot_is_laid_out_and_read_as_a_real_one(self):
        with open(os.path.join(SAMPLES, "sqlserver_snapshot_layout.json")) as f:
            real = json.load(f)
        want_cols = [c for c, _ in next(iter(real["parquet"].values()))["columns"]][-2:]
        for e in ENGINES:
            with self.subTest(engine=e):
                sp = spec(e)
                root = tempfile.mkdtemp(prefix=f"gw-{e}-")
                at = synth_sql.gateway_cursor(synth_sql.T0, e)
                self.s.sql(synth_sql.gateway_snapshot_sql(sp, "intpk", 1, root, 1798222435915, at))
                tid = synth_sql.gateway_table_id(sp, sorted(sp.tables).index("intpk"), 1)
                files = glob.glob(f"{root}/snapshot/{tid}/1798222435915/part-*.parquet")
                self.assertTrue(files)
                df = self.s.read.parquet(f"{root}/snapshot/{tid}/1798222435915")
                entry = synth_sql.gateway_entry(sp, "intpk", 1)
                self.assertEqual(df.columns, [cid for _, _, cid in entry["columns"]] + want_cols)
                self.assertEqual(dict(df.dtypes)["__sequence"], "string")
                rows = df.collect()
                self.assertEqual(len(rows), 30)
                self.assertEqual({r["__operation"] for r in rows}, {"INSERT"})
                self.assertEqual({r["__sequence"] for r in rows}, {"" if e == "SQLSERVER" else at})
                if e == "ORACLE":   # NUMBER as text, as a change line holds it
                    self.assertEqual(dict(df.dtypes)[entry["columns"][0][2]], "string")
                snap = self.s.sql(f"SELECT {synth_sql.row_sql(sp, 'intpk', '1', 'r.id', '0')} FROM range(30) r")
                self.assertEqual(sorted(str(r[0]) for r in rows), sorted(str(r[0]) for r in snap.collect()))
                path, text = synth_sql.gateway_token(sp, "intpk", 1, 1798222435915, at)
                self.assertEqual(path, f"metadata/snapshot/table_tokens/{tid}.json")
                tok = json.loads(text)
                self.assertEqual(set(tok), set(real["token"]))
                self.assertEqual(tok["state"], "FINISHED")
                if e == "SQLSERVER":
                    self.assertEqual(tok, real["token"])

    def test_heartbeats_are_shaped_as_the_real_ones(self):
        want = {"operation": "change", "key": {"serverName": "dbz_postgres_ftfmt_pg"}, "value": {"ts_ms": 1798223600108}}
        log = "hb_log"
        self.s.sql(f"DROP TABLE IF EXISTS {log}")
        self.s.sql(f"CREATE TABLE {log} (target_table STRING, destination STRING, partition INT, operation STRING, "
                   "idempotency_key STRING, key VARIANT, value VARIANT) USING parquet")
        for e in ENGINES:
            with self.subTest(engine=e):
                q = synth_sql.heartbeat_sql(spec(e, sources=["srv1.db.s1", "srv1.db.s2"]), 1, log)
                if e == "ORACLE":
                    self.assertEqual(q, "")
                    continue
                self.s.sql(q)
        rows = self.s.sql(f"SELECT destination, operation, idempotency_key, to_json(key) AS k, to_json(value) AS v "
                          f"FROM {log}").collect()
        self.assertEqual(len(rows), 3)   # one a server a round, an engine with heartbeats
        for r in rows:
            self.assertEqual((r["destination"], r["operation"]), ("__debezium-heartbeat.srv1", want["operation"]))
            self.assertEqual(synth_diff.diff(want["key"], json.loads(r["k"])), {"missing": [], "extra": [], "types": []})
            self.assertEqual(synth_diff.diff(want["value"], json.loads(r["v"])),
                             {"missing": [], "extra": [], "types": []})
            self.assertRegex(r["idempotency_key"], "^[0-9a-f]{64}$")

    def test_oracle_names_its_columns_in_upper_case_on_both_paths(self):
        real = [r for r in real_lines("ORACLE")]
        self.assertTrue(all(r["table_id"]["name"].isupper() for r in real))
        sp = synth_sql.engine_named(spec("ORACLE"))
        self.assertEqual([c["name"] for c in sp.tables["intpk"]], ["PK", "DT", "OPS"])
        self.assertEqual(synth_sql.engine_named(spec("POSTGRESQL")).tables, spec("POSTGRESQL").tables)
        _, text = synth_sql.gateway_schema(sp, "intpk", 0)
        self.assertEqual([c["name"] for c in json.loads(text)["schemas"][0]["tables"][0]["columns"]],
                         ["PK", "DT", "OPS"])
        log = "ora_log"
        self.s.sql(f"DROP TABLE IF EXISTS {log}")
        self.s.sql(f"CREATE TABLE {log} (target_table STRING, destination STRING, partition INT, operation STRING, "
                   "idempotency_key STRING, key VARIANT, value VARIANT) USING parquet")
        self.s.sql(synth_sql.log_sql(replace(sp, position="scn_rs"), "intpk", self.events, 1, log))
        r = self.s.sql(f"SELECT to_json(key) AS k, to_json(value) AS v FROM {log} WHERE operation = 'create'").first()
        self.assertEqual(list(json.loads(r["k"])), ["PK"])
        self.assertEqual(sorted(json.loads(r["v"])["after"]), ["DT", "OPS", "PK"])


class Before(unittest.TestCase):
    def test_a_keyless_tables_debezium_update_and_delete_carry_the_row_before_with_an_engine(self):
        s = spark()
        if s is None:
            raise unittest.SkipTest("pyspark and Java")
        ev, log = "ev_before", "before_log"
        for x in (ev, log):
            s.sql(f"DROP TABLE IF EXISTS {x}")
        base = spec("")
        for q in synth_sql.round_sql(base, 1, ev):
            s.sql(q.replace(" CLUSTER BY (tbl)", " USING parquet"))
        s.sql(f"CREATE TABLE {log} (target_table STRING, destination STRING, partition INT, operation STRING, "
              "idempotency_key STRING, key VARIANT, value VARIANT) USING parquet")
        for e in ENGINES:
            sp = replace(spec(e), position={"SQLSERVER": "change_lsn", "POSTGRESQL": "lsn", "MYSQL": "binlog",
                                            "ORACLE": "scn_rs"}[e])
            s.sql(synth_sql.log_sql(sp, "dtix", ev, 1, log))
            s.sql(synth_sql.log_sql(sp, "intpk", ev, 1, log))
        rows = s.sql(f"SELECT destination, operation, to_json(value:before) AS b FROM {log}").collect()
        dtix = [r for r in rows if r["destination"].endswith("dtix") and r["operation"] in ("update", "delete")]
        self.assertTrue(dtix)
        self.assertTrue(all(r["b"] not in (None, "null") for r in dtix))   # every keyless change: its row before
        upd = [r for r in rows if r["destination"].endswith("intpk") and r["operation"] == "update"]
        self.assertTrue(all(r["b"] in (None, "null") for r in upd))   # a keyed table's: as before (no Spec.before)
        self.assertEqual([c["name"] for c in synth_sql.engine_columns("ORACLE", COLS)], ["PK", "DT", "OPS"])
        self.assertEqual(synth_sql.engine_columns("MYSQL", COLS), COLS)


def _norm(row: tuple) -> tuple:
    """A row's values as text both sides agree on: a timestamp's 'T' and trailing zeros of its fraction dropped."""
    out = []
    for k, v in row:
        if v is not None and re.fullmatch(r"\d{4}-\d\d-\d\d[ T]\d\d:\d\d:\d\d(\.\d+)?", v):
            v = v.replace("T", " ").rstrip("0").rstrip(".")
        out.append((k.lower(), v))
    return tuple(out)


if __name__ == "__main__":
    unittest.main()
