"""Offline tests of statschema.tools: ddl() and ddl_to_schema() give the same text as the command-line wrappers
(scripts/ddl.py, scripts/ddl-to-schema.py) for TPC-B and TPC-H from tpc-schema.sh, with the schema given as a path, YAML
text or a dict; the arguments, input, sys.path and sqlglot's MySQL reader are restored after a call; the wrappers and
canon.py still import; the rows a spec fixes, written as YAML rules (FixedRows).

  uv run --no-project --with pyyaml --with sqlglot python -m unittest test_tools.py
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from statschema.tools import ddl, ddl_to_schema

TPC = os.path.join(HERE, "..", "..", "lfc-source-datagen", "scripts", "tpc", "tpc-schema.py")


def cli(script, *args, stdin=""):
    return subprocess.run([sys.executable, os.path.join(HERE, script), *args], input=stdin, capture_output=True,
                          text=True, check=True).stdout


class Tools(unittest.TestCase):
    def test_same_as_the_wrappers(self):
        for w in ("tpcb", "tpch"):
            my = subprocess.run([sys.executable, TPC, w, "1"], capture_output=True, text=True, check=True).stdout
            y = ddl_to_schema(my, "mysql")
            self.assertEqual(y, cli("ddl-to-schema.py", "--dialect", "mysql", stdin=my), w)
            with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
                f.write(y)
            try:
                for d in ("postgres", "tsql", "informix"):
                    want = cli("ddl.py", f.name, "--dialect", d)
                    self.assertIn("CREATE TABLE", want)
                    for form in (f.name, y, yaml.safe_load(y)):
                        self.assertEqual(ddl(form, d), want, f"{w} {d} {type(form).__name__}")
            finally:
                os.unlink(f.name)

    def test_state_restored(self):
        argv, stdin, path = list(sys.argv), sys.stdin, list(sys.path)
        ddl(ddl_to_schema("CREATE TABLE a (id INT PRIMARY KEY) COMMENT='lfc:rows=10';", "mysql"), "postgres")
        self.assertEqual((sys.argv, sys.stdin, sys.path), (argv, stdin, path))

    def test_sqlglot_mysql_restored(self):
        from sqlglot.dialects.mysql import MySQL
        term, factor = MySQL.Parser.TERM, MySQL.Parser.FACTOR
        y = ddl_to_schema("CREATE TABLE a (id INT PRIMARY KEY, v INT COMMENT 'lfc:v={1 + x.n * 7 % 25}') COMMENT='lfc:rows=10';", "mysql")
        ddl(y, "informix")
        self.assertIs(MySQL.Parser.TERM, term); self.assertIs(MySQL.Parser.FACTOR, factor)
        self.assertEqual(ddl_to_schema("CREATE TABLE b (id INT PRIMARY KEY, CHECK (id % 3 + 1 > 0));", "mysql"),
                         cli("ddl-to-schema.py", "--dialect", "mysql", stdin="CREATE TABLE b (id INT PRIMARY KEY, CHECK (id % 3 + 1 > 0));"))

    def test_shape_same_as_the_wrapper(self):
        from statschema.tools import model, shape
        for m in ("tpcb", "tpcc"):
            with tempfile.TemporaryDirectory() as d:
                want = cli("shape.py", model(m), "--sf", "0.01", "--expected", os.path.join(d, "e.json"))
                with open(os.path.join(d, "e.json")) as f:
                    want_e = __import__("json").load(f)
            got, got_e = shape(model(m), sf=0.01)
            self.assertEqual((got, got_e), (want, want_e), m)
            with open(model(m)) as f:
                self.assertEqual(shape(yaml.safe_load(f), sf=0.01)[0], want)
        with self.assertRaisesRegex(ValueError, "one of tpcb"):
            model("nosuch")

    def test_shape_text_stats_scale_keep_small(self):
        from statschema.tools import model, shape
        with open(model("tpcb")) as f:
            text = f.read()
        with tempfile.TemporaryDirectory() as d:
            e = os.path.join(d, "e.json")
            self.assertEqual(shape(text, sf=0.01)[0], cli("shape.py", model("tpcb"), "--sf", "0.01", "--expected", e))
            schema = {"tables": [{"name": "t", "row_count": 50, "columns": [
                {"name": "id", "type": "integer", "not_null": True, "primary_key": True},
                {"name": "v", "type": "integer"}]}, {"name": "big", "row_count": 5000, "columns": [
                {"name": "id", "type": "integer", "not_null": True, "primary_key": True}]}]}
            stats = {"tables": [{"name": "t", "row_count": 50, "columns": [
                {"name": "v", "null_fraction": 0.1, "n_distinct": 5, "most_common_values": [{"value": 3, "frequency": 0.5}]}]}]}
            sp, tp = os.path.join(d, "s.yaml"), os.path.join(d, "t.yaml")
            for path, obj in ((sp, schema), (tp, stats)):
                with open(path, "w") as f:
                    yaml.safe_dump(obj, f, sort_keys=False)
            want = cli("shape.py", sp, "--stats", tp, "--scale", "2.0", "--keep-small", "10", "--expected", e)
            with open(e) as f:
                want_e = __import__("json").load(f)
            got = shape(schema, stats=stats, scale=2, keep_small=10)
            self.assertEqual(got, (want, want_e))
            self.assertIn("lfc:rows=100", want)                           # t: 50 rows x scale 2 (above keep_small)
            self.assertNotEqual(shape(schema, stats=stats, scale=2, keep_small=10)[0], shape(schema, scale=2, keep_small=10)[0])

    def test_text_values_as_collected_and_structured_text_only_whole(self):
        from statschema.tools import shape
        schema = {"tables": [{"name": "t", "row_count": 10, "columns": [
            {"name": "id", "type": "integer", "not_null": True, "primary_key": True},
            {"name": "name", "type": "string", "length": 20}, {"name": "props", "type": "string"},
            {"name": "hidden", "type": "string"}]}]}
        stats = {"values": "all", "tables": [{"name": "t", "row_count": 10, "columns": [
            {"name": "name", "null_fraction": 0, "n_distinct": 10,
             "most_common_values": [{"value": "Ann", "frequency": 0.5}, {"value": "o'n@x.com", "frequency": 0.2}]},
            {"name": "props", "null_fraction": 0.5, "n_distinct": 10,
             "most_common_values": [{"value": 'a:1:{i:0;s:5:"en-US";}', "frequency": 0.6}, {"value": "a:0:{}", "frequency": 0.2}]},
            {"name": "hidden", "null_fraction": 0, "n_distinct": 10, "most_common_values": [{"value": None, "frequency": 0.5}]}]}]}
        text, exp = shape(schema, stats=stats, scale=100, keep_small=0)
        cols = {c["name"]: c.get("comment", "") for c in yaml.safe_load(text)["tables"][0]["columns"]}
        self.assertIn("THEN 'Ann'", cols["name"]); self.assertIn("THEN 'o''n@x.com'", cols["name"])
        self.assertTrue(cols["name"].startswith("lfc:e="))
        # the number fits in 20 characters: nothing cut
        self.assertRegex(cols["name"], r"ELSE CONCAT\(CASE .* THEN 'Ann-' ELSE 'o''n' END, .*, CASE .* THEN '' ELSE '@x.com' END\) END")
        self.assertNotIn("LEFT(", cols["name"])
        self.assertIn("""THEN CONCAT('a:1:', CONVERT(CHAR(123) USING utf8mb4), 'i:0;s:5:"en-US";', """
                      """CONVERT(CHAR(125) USING utf8mb4))""", cols["props"])   # a tag ends at }; CHAR(n) alone is binary
        self.assertNotIn("'-'", cols["props"])                         # whole values only: none numbered
        self.assertIn("THEN NULL", cols["props"])
        ex = {c["name"]: c for c in exp["tables"][0]["columns"]}
        self.assertEqual((ex["props"]["n_distinct"], ex["name"]["n_distinct"]), (2, 302))   # name: 2 + the rest's 300 rows
        self.assertEqual((ex["name"]["top_frequency"], ex["props"]["top_frequency"]), (0.5, 0.375))   # props: 0.6/0.8 of half
        self.assertTrue(cols["hidden"].startswith("lfc:v="))          # values not known: stand-ins, as before

    def test_text_edge_cases_cut_values_short_columns_and_text_that_only_looks_structured(self):
        from statschema.tools import shape
        mk = lambda name, length, mcv, nd=10: ({"name": name, "type": "string", "length": length},
                                               {"name": name, "null_fraction": 0, "n_distinct": nd, "most_common_values": mcv})
        cs = [mk("subject", 40, [{"value": "[Draft] Newsletter", "frequency": 0.5}]),          # not JSON: numbered rest
              mk("note", 40, [{"value": "kept", "frequency": 0.3}, {"value": None, "frequency": 0.3}]),   # one cut value
              mk("mail", 9, [{"value": "abcdef@x.co", "frequency": 0.5}]),                # 9 characters: cut the head only
              mk("code", 20, [{"value": "a", "frequency": 0.5}, {"value": "a-4", "frequency": 0.1}])]   # 'a-4' made again
        schema = {"tables": [{"name": "t", "row_count": 10, "columns": [
            {"name": "id", "type": "integer", "not_null": True, "primary_key": True}] + [c for c, _ in cs]}]}
        stats = {"values": "all", "tables": [{"name": "t", "row_count": 10, "columns": [s for _, s in cs]}]}
        text, exp = shape(schema, stats=stats, scale=10, keep_small=0)
        cols = {c["name"]: c.get("comment", "") for c in yaml.safe_load(text)["tables"][0]["columns"]}
        ex = {c["name"]: c["n_distinct"] for c in exp["tables"][0]["columns"] if "n_distinct" in c}
        self.assertIn("THEN '[Draft] Newsletter' ELSE CONCAT(", cols["subject"])
        self.assertIn("THEN 'kept' ELSE CONCAT('kept-'", cols["note"])                 # the cut value goes with the rest
        self.assertIn("ELSE CONCAT('ab', ", cols["mail"])     # 9 = 'ab' + up to 2 digits + '@x.co': the head cut
        self.assertNotIn("LEFT(", cols["mail"])
        self.assertEqual((ex["subject"], ex["note"]), (51, 71))                       # 1 + 50 rows; 1 + 70 rows
        self.assertEqual(ex["code"], 2 + 40 - 1)                                       # 'a-4' at j = 4 (head 'a-') counts once
        cs = [mk("e", 40, [{"value": "ab@x.co", "frequency": 0.25}, {"value": "zz@x.co", "frequency": 0.05},
                           {"value": "ab1@x.co", "frequency": 0.2}], nd=100)]
        schema["tables"][0]["columns"] = schema["tables"][0]["columns"][:1] + [c for c, _ in cs]
        stats["tables"][0]["columns"] = [s for _, s in cs]
        ex = {c["name"]: c for c in shape(schema, stats=stats, scale=10, keep_small=0)[1]["tables"][0]["columns"]}
        # 'ab' + 12 (j = 12: head 0) and 'ab1' + 2 (j = 2: head 2) are both 'ab12@x.co': counted once
        made = {("ab", "zz", "ab1")[j % 3] + str(j) + "@x.co" for j in range(50)}
        self.assertEqual(ex["e"]["n_distinct"], len(made | {"ab@x.co", "zz@x.co", "ab1@x.co"}))
        self.assertLess(ex["e"]["n_distinct"], 3 + 50)
        # all null: no rows to count, no crash; case and accents: one value, as a _ci collation counts it
        cs = [({"name": "almost", "type": "string", "length": 9},
               {"name": "almost", "null_fraction": 0.96, "n_distinct": 1, "most_common_values": [{"value": "x", "frequency": 1}]}),
              mk("ci", 20, [{"value": "Müller", "frequency": 0.5}, {"value": "muller ", "frequency": 0.5}], nd=2),
              mk("uca", 20, [{"value": "Cœur", "frequency": 0.5}, {"value": "coe\u200bur", "frequency": 0.5}], nd=2),
              mk("own", 20, [{"value": "Søren", "frequency": 0.5}, {"value": "soren", "frequency": 0.5}], nd=2),
              mk("sp", 20, [{"value": "abc", "frequency": 0.5}, {"value": "abc  ", "frequency": 0.5}], nd=2)]
        schema["tables"][0]["columns"] = schema["tables"][0]["columns"][:1] + [c for c, _ in cs]
        stats["tables"][0]["columns"] = [s for _, s in cs]
        ex = {c["name"]: c for c in shape(schema, stats=stats, scale=1, keep_small=0)[1]["tables"][0]["columns"]}
        self.assertEqual((ex["ci"]["n_distinct"], ex["ci"]["top_frequency"], ex["uca"]["n_distinct"], ex["own"]["n_distinct"]),
                         (1, 1.0, 1, 2))                               # ø is a letter of its own (MySQL 8.4)
        ex = {c["name"]: c for c in shape(schema, stats=stats, scale=1, keep_small=0, text_compare="pad")[1]["tables"][0]["columns"]}
        self.assertEqual((ex["ci"]["n_distinct"], ex["sp"]["n_distinct"]), (2, 1))   # pad: case counts, trailing spaces don't
        ex = {c["name"]: c for c in shape(schema, stats=stats, scale=1, keep_small=0, text_compare="exact")[1]["tables"][0]["columns"]}
        self.assertEqual((ex["ci"]["n_distinct"], ex["uca"]["n_distinct"], ex["sp"]["n_distinct"]), (2, 2, 2))   # exact: as written
        self.assertEqual(ex["almost"]["top_frequency"], 0)                             # 10 rows, all of them null

    def test_mysql_braces_are_text_and_other_engines_take_plain_chr(self):
        from statschema.tools import shape
        schema = {"tables": [{"name": "t", "row_count": 10, "columns": [
            {"name": "id", "type": "integer", "not_null": True, "primary_key": True}, {"name": "j", "type": "string"}]}]}
        stats = {"values": "all", "tables": [{"name": "t", "row_count": 10, "columns": [
            {"name": "j", "null_fraction": 0, "n_distinct": 1, "most_common_values": [{"value": '{"a": 1}', "frequency": 1}]}]}]}
        text = shape(schema, stats=stats, scale=1, keep_small=0)[0]
        for dialect, want in (("mysql", "CONVERT(CHAR(123) USING utf8mb4)"), ("tsql", "CHAR(123)"), ("postgres", "CHR(123)")):
            with tempfile.TemporaryDirectory() as d:
                p = os.path.join(d, "s.yaml")
                with open(p, "w") as fh: fh.write(text)
                out = ddl(p, dialect)
                self.assertIn(want, out)
                if dialect != "mysql": self.assertNotIn("USING", out); self.assertNotIn("CHARACTER SET", out)
        with tempfile.TemporaryDirectory() as d:                     # a cast to a type keeps its cast
            p = os.path.join(d, "s.yaml")
            with open(p, "w") as fh:
                yaml.safe_dump({"tables": [{"name": "t", "columns": [{"name": "c", "type": "integer",
                                "comment": "lfc:e={CAST(CHAR(65) AS SIGNED)}"}]}]}, fh)
            self.assertIn("CAST(CHAR(65) AS BIGINT)", ddl(p, "tsql"))

    def test_symbols_by_column_name_and_their_tables_for_three_engines(self):
        from statschema.tools import fkr
        self.assertEqual([fkr.symbol_of(c) for c in ("firstname", "companycity", "companyaddress1", "companyemail",
                                                      "companyname", "companyindustry", "lastname", "points",
                                                      "ip_address", "reply_to_address", "capacity", "estate", "position")],
                         ["first_name", "city", "street_address", "email", "company", None, "last_name", None,
                          None, None, None, None, "job"])
        self.assertEqual([fkr.symbol_of(c) for c in ("ship_address", "photo_address", "reply_to_address")],
                         ["street_address", "street_address", None])
        self.assertLess(fkr.longest("en_US", "city", 3), fkr.longest("en_US", "city", 1000))   # only what j < n reaches
        self.assertEqual(fkr.made_one("en_US", "street_address", 1001), "2 " + fkr._vals("en_US", "street_name")[1])
        self.assertEqual((fkr.cap("de_DE", "state"), fkr.made("de_DE", "state", 10)[0]), (16, 10))   # 16 Länder, repeated
        self.assertEqual(fkr.made("en_US", "street_address", 2500), (2500, None))
        self.assertIn("IF NOT EXISTS (SELECT * FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = 'fkr__seed') "
                      "EXEC('CREATE SCHEMA fkr__seed')", fkr.sql("de_DE", "tsql"))   # T-SQL: its own batch, by EXEC
        self.assertEqual(fkr.value("fkr__seed", "city", "j"), "(SELECT v FROM fkr__seed.fkr__city WHERE id = 1 + (j) % 1000)")
        self.assertIn("'@', (SELECT v FROM fkr__domain WHERE id = 1 + (j) % 200)", fkr.text("", "email", "j")[0])
        self.assertEqual(fkr.ascii_of("Müller-Lüdenscheidt"), "mullerludenscheidt")
        self.assertEqual(fkr.ascii_of("あすか"), "user")
        for loc in ("en_US", "de_DE"):
            rows = fkr.read(loc)
            got = {}
            for sym, i, v in rows: got.setdefault(sym, []).append(i)
            self.assertEqual({k: sorted(v) for k, v in got.items()}, {k: list(range(1, n + 1)) for k, n in fkr.SIZES.items()})
            self.assertTrue(all(v.endswith((".example.com", ".example.net", ".example.org")) for s_, _, v in rows if s_ == "domain"))
        my, ms = fkr.sql("de_DE", "mysql"), fkr.sql("de_DE", "tsql")
        self.assertTrue(my.startswith("CREATE SCHEMA IF NOT EXISTS fkr__seed;\nDROP TABLE IF EXISTS fkr__seed.fkr__locale;"))
        self.assertIn("INSERT INTO fkr__seed.fkr__locale (v) VALUES ('de_DE');", my)    # which set: --symbols-locale
        self.assertIn("v NVARCHAR(255)", ms); self.assertRegex(ms, r"VALUES \(1, N'")
        self.assertNotIn("fkr__seed.", fkr.sql("en_US", "postgres", schema=""))
        with self.assertRaises(SystemExit): fkr.sql("en_US", "oracle")
        with self.assertRaises(SystemExit): fkr.read("xx_XX")

    def test_shape_takes_the_rest_from_symbols_when_asked(self):
        from statschema.tools import shape
        schema = {"tables": [{"name": "leads", "row_count": 10, "columns": [
            {"name": "id", "type": "integer", "not_null": True, "primary_key": True},
            {"name": "city", "type": "string", "length": 50}, {"name": "email", "type": "string", "length": 191}]}]}
        stats = {"values": "all", "tables": [{"name": "leads", "row_count": 10, "columns": [
            {"name": "city", "null_fraction": 0, "n_distinct": 10, "most_common_values": [{"value": "Leeds", "frequency": 1.0}]},
            {"name": "email", "null_fraction": 0, "n_distinct": 10, "most_common_values": [{"value": "a@x.com", "frequency": 1.0}]}]}]}
        with self.assertRaises(SystemExit): shape(schema, stats=stats, scale=1000, keep_small=0, symbols="fkr__seed")
        text, exp = shape(schema, stats=stats, scale=1000, keep_small=0, symbols="fkr__seed", symbols_locale="en_US")
        cols = {c["name"]: c["comment"] for c in yaml.safe_load(text)["tables"][0]["columns"] if c.get("comment")}
        self.assertIn("THEN 'Leeds'", cols["city"]); self.assertIn("FROM fkr__seed.fkr__city WHERE id = 1 + (", cols["city"])
        self.assertIn("FROM fkr__seed.fkr__domain", cols["email"])
        nd = {c["name"]: c.get("n_distinct") for c in exp["tables"][0]["columns"]}
        self.assertEqual((nd["city"], nd["email"]), (1 + 1000, 10000))      # 1 collected + the set's 1,000; e-mail: all
        # e-mail in closed form (each carries its j) = counted value by value
        from statschema.tools import fkr
        mails = {fkr.made_one("en_US", "email", j) for j in range(9999)}
        self.assertEqual(len(mails | {"a@x.com"}), nd["email"])
        nd = {c["name"]: c.get("n_distinct") for c in
              shape(schema, stats=stats, scale=1000, keep_small=0, symbols="fkr__seed", symbols_locale="de_DE")[1]["tables"][0]["columns"]}
        self.assertEqual(nd["city"], 1 + 392)                                # de_DE has 392 cities
        self.assertNotIn("fkr__", shape(schema, stats=stats, scale=1000, keep_small=0)[0])   # not asked: none

    def test_wheel_ships_the_models_and_model_finds_them(self):
        import shutil
        import zipfile
        if not shutil.which("uv"):
            self.skipTest("uv is needed to build the wheel")
        with tempfile.TemporaryDirectory() as d:
            skill = os.path.join(d, "skill")                            # a copy: the build leaves files where it runs
            shutil.copytree(os.path.dirname(HERE), skill, ignore=shutil.ignore_patterns("__pycache__", "build", "*.egg-info"))
            subprocess.run(["uv", "build", "-q", "--wheel", "--out-dir", os.path.join(d, "dist"), skill], check=True,
                           capture_output=True)
            whl = next(os.path.join(d, "dist", f) for f in os.listdir(os.path.join(d, "dist")) if f.endswith(".whl"))
            names = zipfile.ZipFile(whl).namelist()
            models = sorted(f[:-5] for f in os.listdir(os.path.join(skill, "schemas")) if f.endswith(".yaml"))
            self.assertEqual(len(models), 6)
            self.assertIn("statschema/tools/shape.py", names)
            for m in models:
                self.assertIn(f"statschema/_schemas/{m}.yaml", names)
            site = os.path.realpath(os.path.join(d, "site"))             # the wheel unpacked: an installed package's layout
            zipfile.ZipFile(whl).extractall(site)
            code = "import sys; sys.path.insert(0, sys.argv[1]); from statschema.tools import model; print(model('tpcb'))"
            out = subprocess.run([sys.executable, "-I", "-c", code, site],
                                 capture_output=True, text=True, check=True).stdout.strip()
            self.assertEqual(os.path.realpath(out), os.path.join(site, "statschema", "_schemas", "tpcb.yaml"))

    def test_canon_wrapper(self):
        import canon
        from statschema.tools.canon import canon as real
        self.assertIs(canon.canon, real)




SCHEMAS = os.path.join(HERE, "..", "schemas")
TPC_MODELS = ("tpcb", "tpcc", "tpch", "tpcdi", "tpcds", "tpce")
# fact and dimension counts per model, from the specifications' roles (TPC-DS: 7 fact, 17 dimension tables)
KINDS = {"tpcb": (1, 3), "tpcc": (5, 4), "tpch": (3, 5), "tpcdi": (6, 13), "tpcds": (7, 17), "tpce": (16, 17)}


class Roles(unittest.TestCase):
    """Every TPC table says its role; the model keeps it on a load and a dump; describe.py groups by kind."""

    def test_every_tpc_table_has_a_role_and_the_kinds_add_up(self):
        from statschema.core.model import ROLES
        from statschema.core.schema_io import load_canonical
        for m in TPC_MODELS:
            tables = load_canonical(os.path.join(SCHEMAS, f"{m}.yaml"))
            self.assertTrue(all(t.role in ROLES for t in tables), m)
            got = (sum(t.kind == "fact" for t in tables), sum(t.kind == "dimension" for t in tables))
            self.assertEqual(got, KINDS[m], m)

    def test_role_survives_a_dump_and_an_unknown_one_is_refused(self):
        from statschema.core.model import CanonicalTableSchema
        t = CanonicalTableSchema.from_dict({"name": "lineitem", "role": "fact", "columns": []})
        self.assertEqual((t.role, t.kind, t.to_dict()["role"]), ("fact", "fact", "fact"))
        self.assertIsNone(CanonicalTableSchema.from_dict({"name": "x", "columns": []}).kind)   # a collected schema
        with self.assertRaises(ValueError):
            CanonicalTableSchema.from_dict({"name": "x", "role": "facts", "columns": []})

    def test_describe_mermaid_draws_keys_and_relationships(self):
        m = cli("describe.py", os.path.join(SCHEMAS, "tpch.yaml"), "--mermaid")
        self.assertTrue(m.startswith("erDiagram"))
        self.assertIn("integer ps_partkey PK,FK", m)                       # a key that is both
        self.assertIn('region ||--o{ nation : "n_regionkey"', m)           # parent to child, by the FK columns
        self.assertIn('string _ "lookup, 5"', m)                            # role and rows
        self.assertNotIn("r_comment", m)                                    # key columns only

    def test_describe_lists_by_kind_and_tpch_has_its_lateness(self):
        d = json.loads(cli("describe.py", os.path.join(SCHEMAS, "tpch.yaml"), "--json"))
        self.assertEqual((d["tables"], d["fact"], d["dimension"]), (8, 3, 5))
        self.assertEqual([r["table"] for r in d["by_table"] if r["kind"] == "fact"], ["partsupp", "lineitem", "orders"])
        (sig,) = d["signals"]
        self.assertEqual(sig["name"], "lineitem_lateness")
        self.assertEqual(len(sig["parameters"]), 9)   # the nine numbers of lfc-tpch-sources' <name>:<sf>:<lead times>
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:   # a schema without signals
            yaml.safe_dump({"version": "1.0", "tables": [{"name": "t", "role": "fact", "row_count": 1,
                                                          "columns": [{"name": "id", "type": "integer", "primary_key": True}]}]}, f)
        try:
            self.assertIn("signals: none", cli("describe.py", f.name))
        finally:
            os.unlink(f.name)
        tb = json.loads(cli("describe.py", os.path.join(SCHEMAS, "tpcb.yaml"), "--json"))["signals"]
        self.assertEqual([s["name"] for s in tb], ["unusual_withdrawal"])
        ds = json.loads(cli("describe.py", os.path.join(SCHEMAS, "tpcds.yaml"), "--json"))["signals"]
        self.assertEqual([s["name"] for s in ds], ["return_propensity", "web_ship_delay"])   # one retailer, both


class FixedRows(unittest.TestCase):
    """Rows a spec fixes, written as rules in the YAML (generation: expression and the table's formulas:, shape.py):
    TPC-DS date_dim's calendar, time_dim and the demographics' products, run in SQLite (stdlib) after sqlglot's
    transpile, against Python's calendar and the spec's first and last rows; a {name} not in formulas: or a loop stops
    shape(); a foreign key column with an expression keeps it."""

    @classmethod
    def setUpClass(cls):
        import re
        import sqlite3
        import sqlglot
        from sqlglot.dialects.mysql import MySQL
        from sqlglot.tokens import TokenType
        from statschema.tools import model, shape
        text, _ = shape(model("tpcds"), sf=0.01)
        cls.T = {t["name"]: t for t in yaml.safe_load(text)["tables"]}
        term, factor = MySQL.Parser.TERM, MySQL.Parser.FACTOR   # % binds with * in MySQL (ddl.py reads it so too)
        MySQL.Parser.TERM = {k: v for k, v in term.items() if k != TokenType.MOD}
        MySQL.Parser.FACTOR = {**factor, TokenType.MOD: sqlglot.exp.Mod}
        try:
            cls.sql = {(t, c["name"]): sqlglot.transpile(re.search(r"lfc:[ve]=\{(.*)\}", c["comment"]).group(1),
                                                         read="mysql", write="sqlite")[0]
                       for t in ("date_dim", "time_dim", "customer_demographics", "household_demographics", "income_band")
                       for c in cls.T[t]["columns"] if "lfc:" in (c.get("comment") or "")}
        finally:
            MySQL.Parser.TERM, MySQL.Parser.FACTOR = term, factor
        cls.db = sqlite3.connect(":memory:")

    @classmethod
    def tearDownClass(cls):
        cls.db.close()

    def row(self, table, n, *cols):
        return tuple(self.db.execute(f"SELECT {self.sql[(table, c)]} FROM (SELECT {n} AS n) x").fetchone()[0] for c in cols)

    def test_date_dim_is_the_calendar(self):
        import datetime
        d0 = datetime.date(1900, 1, 2)
        days = [1, 73049, 36524, 36583] + list(range(2, 73049, 997)) + [(datetime.date(y, 2, 29) - d0).days + 1 for y in (1904, 2000, 2096)]
        for n in days:
            d = d0 + datetime.timedelta(n - 1)
            end = ((d.replace(day=28) + datetime.timedelta(4)).replace(day=1) - datetime.timedelta(1)).day
            self.assertEqual(self.row("date_dim", n, "d_year", "d_moy", "d_dom", "d_dow", "d_qoy", "d_day_name", "d_weekend", "d_last_dom"),
                             (d.year, d.month, d.day, (d.weekday() + 1) % 7, (d.month - 1) // 3 + 1, d.strftime("%A"),
                              "Y" if d.weekday() >= 5 else "N", n - d.day + end), d)
        july4 = (datetime.date(2000, 7, 4) - d0).days + 1
        self.assertEqual(self.row("date_dim", july4, "d_holiday", "d_following_holiday", "d_quarter_name"), ("Y", "N", "2000Q3"))
        self.assertEqual(self.row("date_dim", july4 + 1, "d_holiday", "d_following_holiday"), ("N", "Y"))

    def test_products_first_and_last_rows(self):
        cd = ("cd_gender", "cd_marital_status", "cd_education_status", "cd_purchase_estimate", "cd_credit_rating",
              "cd_dep_count", "cd_dep_employed_count", "cd_dep_college_count")
        self.assertEqual(self.row("customer_demographics", 1, *cd), ("M", "M", "Primary", 500, "Good", 0, 0, 0))
        self.assertEqual(self.row("customer_demographics", 1920800, *cd), ("F", "U", "Unknown", 10000, "Unknown", 6, 6, 6))
        hd = ("hd_income_band_sk", "hd_buy_potential", "hd_dep_count", "hd_vehicle_count")
        self.assertEqual(self.row("household_demographics", 7200, *hd), (20, "Unknown", 9, 4))
        self.assertEqual(self.row("time_dim", 18 * 3600 + 1, "t_hour", "t_am_pm", "t_shift", "t_meal_time"), (18, "PM", "second", "dinner"))
        self.assertEqual(self.row("income_band", 2, "ib_lower_bound", "ib_upper_bound"), (10001, 20000))
        self.assertNotIn("builtin_generator", open(os.path.join(SCHEMAS, "tpcds.yaml")).read())
        self.assertNotIn("formulas", self.T["date_dim"])   # spent: the tags hold them
        from statschema.core.model import CanonicalTableSchema
        raw = next(x for x in yaml.safe_load(open(os.path.join(SCHEMAS, "tpcds.yaml")))["tables"] if x["name"] == "date_dim")
        back = CanonicalTableSchema.from_dict(raw).to_dict()   # a round trip through the model keeps the rules
        self.assertEqual(back["formulas"], raw["formulas"])
        self.assertEqual({c["name"]: (c.get("generation") or {}).get("expression") for c in back["columns"]},
                         {c["name"]: (c.get("generation") or {}).get("expression") for c in raw["columns"]})

    def test_bad_names_stop_and_a_foreign_key_keeps_its_expression(self):
        from statschema.tools import shape

        def schema(expr, formulas):
            return {"version": "1.0", "tables": [
                {"name": "p", "row_count": 5, "columns": [{"name": "id", "type": "integer", "primary_key": True}]},
                {"name": "c", "row_count": 10, "formulas": formulas, "columns": [
                    {"name": "id", "type": "integer", "primary_key": True},
                    {"name": "pid", "type": "integer", "generation": {"expression": expr}}],
                 "fk_constraints": [{"columns": ["pid"], "parent_table": "p", "parent_columns": ["id"]}]}]}
        with self.assertRaises(SystemExit):
            shape(schema("{nope}", {}))
        with self.assertRaises(SystemExit):
            shape(schema("{a}", {"a": "{b}", "b": "{a}"}))
        c = {t["name"]: t for t in yaml.safe_load(shape(schema("{k} + 1", {"k": "(x.n - 1) % 5"}))[0])["tables"]}["c"]
        self.assertIn("lfc:v={((x.n - 1) % 5) + 1}", next(x["comment"] for x in c["columns"] if x["name"] == "pid"))


class CompositeKeys(unittest.TestCase):
    """A composite key's columns past the first: an integer range (with a step) or list keeps its values, and the rest
    of the key is one mixed-radix number, so every column varies; each row's key is unique and lfc:n reads n back.
    Run in SQLite (stdlib) after sqlglot's transpile."""

    def test_three_columns_unique_in_range_and_read_back(self):
        import re
        import sqlite3
        import sqlglot
        from statschema.tools import shape
        sch = {"version": "1.0", "tables": [
            {"name": "item", "row_count": 6, "columns": [{"name": "i", "type": "integer", "primary_key": True}]},
            {"name": "inv", "row_count": 60, "columns": [
                {"name": "wk", "type": "integer", "primary_key": True, "generation": {"min_value": 100, "max_value": 128, "distribution_params": {"step": 7}}},
                {"name": "item", "type": "integer", "primary_key": True},
                {"name": "q", "type": "integer", "primary_key": True, "generation": {"values": [1, 2, 3, 4]}}],
             "fk_constraints": [{"columns": ["item"], "parent_table": "item", "parent_columns": ["i"]}]}]}
        t = {x["name"]: x for x in yaml.safe_load(shape(sch)[0])["tables"]}["inv"]
        f = {c["name"]: re.search(r"lfc:v=\{(.*)\}", c["comment"]).group(1) for c in t["columns"]}
        back = re.search(r"lfc:n=\{(.*)\}", t["lfc_tags"]).group(1)
        lite = lambda s: sqlglot.transpile(s, read="mysql", write="sqlite")[0]
        db = sqlite3.connect(":memory:")
        try:
            rows = [db.execute(f"SELECT {lite(f['wk'])}, {lite(f['item'])}, {lite(f['q'])} FROM (SELECT {n} AS n) x").fetchone()
                    for n in range(1, t["row_count"] + 1)]
            self.assertEqual(len(set(rows)), len(rows))                                   # unique
            self.assertEqual(sorted({r[0] for r in rows}), [100, 107, 114, 121, 128])      # every week, by the step
            self.assertTrue({r[1] for r in rows} <= set(range(1, 7)) and len({r[2] for r in rows}) > 1)   # q varies
            for n, (wk, item, q) in enumerate(rows, 1):
                got = db.execute(f"SELECT {lite(back)} FROM (SELECT {wk} AS wk, {item} AS item, {q} AS q) x").fetchone()[0]
                self.assertEqual(got, n)
        finally:
            db.close()

    def keys(self, sch, table, cols):
        import re
        import sqlite3
        import sqlglot
        from statschema.tools import shape
        t = {x["name"]: x for x in yaml.safe_load(shape(sch)[0])["tables"]}[table]
        f = {c["name"]: re.search(r"lfc:v=\{(.*)\}", c["comment"]).group(1) for c in t["columns"]}
        sel = ", ".join(sqlglot.transpile(f[c], read="mysql", write="sqlite")[0] for c in cols)
        db = sqlite3.connect(":memory:")
        try:
            return [db.execute(f"SELECT {sel} FROM (SELECT {n} AS n) x").fetchone() for n in range(1, t["row_count"] + 1)]
        finally:
            db.close()

    def test_the_fastest_column_varies_when_the_step_is_its_multiple(self):
        # 10 customers x (6 accounts x 4 dates), 3 rows each: the even step 24 // 3 = 8 shares 4 with the dates' count
        sch = {"version": "1.0", "tables": [
            {"name": "cu", "row_count": 10, "columns": [{"name": "c", "type": "integer", "primary_key": True}]},
            {"name": "ac", "row_count": 6, "columns": [{"name": "a", "type": "integer", "primary_key": True}]},
            {"name": "bal", "row_count": 30, "columns": [
                {"name": "c", "type": "integer", "primary_key": True}, {"name": "a", "type": "integer", "primary_key": True},
                {"name": "d", "type": "integer", "primary_key": True, "generation": {"min_value": 1, "max_value": 4}}],
             "fk_constraints": [{"columns": ["c"], "parent_table": "cu", "parent_columns": ["c"]},
                                {"columns": ["a"], "parent_table": "ac", "parent_columns": ["a"]}]}]}
        rows = self.keys(sch, "bal", ["c", "a", "d"])
        self.assertEqual(len(set(rows)), 30)
        self.assertGreater(len({r[2] for r in rows}), 1)

    def test_a_child_key_into_a_ranged_parent_column_takes_its_values(self):
        sch = {"version": "1.0", "tables": [
            {"name": "wk", "row_count": 10, "columns": [
                {"name": "w", "type": "integer", "primary_key": True, "generation": {"min_value": 100, "max_value": 128, "distribution_params": {"step": 7}}},
                {"name": "r", "type": "integer", "primary_key": True, "generation": {"min_value": 1, "max_value": 2}}]},
            {"name": "line", "row_count": 20, "columns": [
                {"name": "w", "type": "integer", "primary_key": True}, {"name": "k", "type": "integer", "primary_key": True}],
             "fk_constraints": [{"columns": ["w"], "parent_table": "wk", "parent_columns": ["w"]}]}]}
        self.assertTrue({r[0] for r in self.keys(sch, "line", ["w"])} <= {100, 107, 114, 121, 128})

    def test_a_pointing_second_column_rotates_by_the_first_and_reads_back(self):
        # 8 tax rates x 100 customers, 3 rows each: without the rotation every rate drew the same 3 customers
        import re
        import sqlite3
        import sqlglot
        from statschema.tools import shape
        sch = {"version": "1.0", "tables": [
            {"name": "tx", "row_count": 8, "columns": [{"name": "t", "type": "integer", "primary_key": True}]},
            {"name": "cu", "row_count": 100, "columns": [{"name": "c", "type": "integer", "primary_key": True}]},
            {"name": "ctx", "row_count": 24, "columns": [
                {"name": "t", "type": "integer", "primary_key": True}, {"name": "c", "type": "integer", "primary_key": True}],
             "fk_constraints": [{"columns": ["t"], "parent_table": "tx", "parent_columns": ["t"]},
                                {"columns": ["c"], "parent_table": "cu", "parent_columns": ["c"]}]}]}
        rows = self.keys(sch, "ctx", ["t", "c"])
        self.assertEqual(len(set(rows)), 24)
        self.assertGreater(len({r[1] for r in rows}), 3)                         # not the same 3 customers
        self.assertTrue({r[1] for r in rows} <= set(range(1, 101)))
        t = {x["name"]: x for x in yaml.safe_load(shape(sch)[0])["tables"]}["ctx"]
        back = sqlglot.transpile(re.search(r"lfc:n=\{(.*)\}", t["lfc_tags"]).group(1), read="mysql", write="sqlite")[0]
        db = sqlite3.connect(":memory:")
        try:
            for n, (tt, c) in enumerate(rows, 1):
                self.assertEqual(db.execute(f"SELECT {back} FROM (SELECT {tt} AS t, {c} AS c) x").fetchone()[0], n)
        finally:
            db.close()

    def test_the_slower_pointing_column_varies_too(self):
        # 20 companies x (20 competitors x 7 industries), 3 rows each: one rotation of the whole number moved only the
        # industry; each pointing column rotated on its own moves the competitor too
        sch = {"version": "1.0", "tables": [
            {"name": "ind", "row_count": 7, "columns": [{"name": "i", "type": "integer", "primary_key": True}]},
            {"name": "co", "row_count": 20, "columns": [{"name": "c", "type": "integer", "primary_key": True}]},
            {"name": "cc", "row_count": 60, "columns": [
                {"name": "c", "type": "integer", "primary_key": True}, {"name": "o", "type": "integer", "primary_key": True},
                {"name": "i", "type": "integer", "primary_key": True}],
             "fk_constraints": [{"columns": ["c"], "parent_table": "co", "parent_columns": ["c"]},
                                {"columns": ["o"], "parent_table": "co", "parent_columns": ["c"]},
                                {"columns": ["i"], "parent_table": "ind", "parent_columns": ["i"]}]}]}
        rows = self.keys(sch, "cc", ["c", "o", "i"])
        self.assertEqual(len(set(rows)), 60)
        sets = {}
        for c, o, _ in rows:
            sets.setdefault(c, set()).add(o)
        self.assertGreater(len({frozenset(s) for s in sets.values()}), 1)        # not every company the same partners

    def test_a_lookup_takes_the_parents_value_and_names_the_resume_column(self):
        import re
        import sqlite3
        import sqlglot
        from statschema.tools import shape
        sch = {"version": "1.0", "tables": [
            {"name": "cust", "row_count": 30, "columns": [{"name": "c", "type": "integer", "primary_key": True}]},
            {"name": "acct", "row_count": 50, "columns": [{"name": "a", "type": "integer", "primary_key": True},
                                                         {"name": "c", "type": "integer"}],
             "fk_constraints": [{"columns": ["c"], "parent_table": "cust", "parent_columns": ["c"]}]},
            {"name": "bal", "row_count": 40, "columns": [
                {"name": "c", "type": "integer", "primary_key": True, "generation": {"lookup": {"via": "a", "column": "c"}}},
                {"name": "a", "type": "integer", "primary_key": True}, {"name": "d", "type": "integer", "primary_key": True,
                                                                         "generation": {"min_value": 1, "max_value": 9}}],
             "fk_constraints": [{"columns": ["c"], "parent_table": "cust", "parent_columns": ["c"]},
                                {"columns": ["a"], "parent_table": "acct", "parent_columns": ["a"]}]}]}
        T = {x["name"]: x for x in yaml.safe_load(shape(sch)[0])["tables"]}
        f = lambda tn, col: sqlglot.transpile(re.search(r"lfc:v=\{(.*)\}", next(c["comment"] for c in T[tn]["columns"] if c["name"] == col)).group(1),
                                              read="mysql", write="sqlite")[0]
        self.assertIn("lfc:by={a}", T["bal"]["lfc_tags"])
        db = sqlite3.connect(":memory:")
        try:
            owner = {db.execute(f"SELECT {f('acct', 'a')} FROM (SELECT {n} AS n) x").fetchone()[0]:
                     db.execute(f"SELECT {f('acct', 'c')} FROM (SELECT {n} AS n) x").fetchone()[0] for n in range(1, 51)}
            for n in range(1, 41):
                c, a = db.execute(f"SELECT {f('bal', 'c')}, {f('bal', 'a')} FROM (SELECT {n} AS n) x").fetchone()
                self.assertEqual(c, owner[a], n)                                   # the balance's customer is its account's
        finally:
            db.close()
        stats = {"tables": [{"name": "bal", "row_count": 40, "columns": [{"name": "a", "n_distinct": 20}]}]}
        with tempfile.TemporaryDirectory() as d:                                  # the via column from statistics
            sp, ss = os.path.join(d, "s.yaml"), os.path.join(d, "st.yaml")
            yaml.safe_dump(sch, open(sp, "w")); yaml.safe_dump(stats, open(ss, "w"))
            bal = {x["name"]: x for x in yaml.safe_load(shape(sp, stats=ss)[0])["tables"]}["bal"]
            self.assertIn("lfc:v=", next(c["comment"] for c in bal["columns"] if c["name"] == "c"))
        sch["tables"][2]["columns"][0]["generation"]["lookup"]["via"] = "d"          # not a foreign key: refused
        with self.assertRaises(SystemExit):
            shape(sch)

    def test_a_full_key_is_tagged_fixed_for_appends(self):
        from statschema.tools import shape
        codes = lambda rows: {"name": "codes", "row_count": rows, "columns": [
            {"name": "c", "type": "varchar", "length": 4, "primary_key": True, "generation": {"values": ["A", "B", "C"]}}]}
        pair = {"name": "pair", "row_count": 6, "columns": [
            {"name": "c", "type": "varchar", "length": 4, "primary_key": True}, {"name": "t", "type": "integer", "primary_key": True,
                                                                               "generation": {"min_value": 1, "max_value": 2}}],
                "fk_constraints": [{"columns": ["c"], "parent_table": "codes", "parent_columns": ["c"]}]}
        T = {x["name"]: x for x in yaml.safe_load(shape({"version": "1.0", "tables": [codes(3), pair]})[0])["tables"]}
        self.assertIn("lfc:fixed", T["codes"]["lfc_tags"].split())                 # 3 codes, 3 rows
        self.assertIn("lfc:fixed", T["pair"]["lfc_tags"].split())                  # 3 codes x 2 = 6 rows
        roomy = {x["name"]: x for x in yaml.safe_load(shape({"version": "1.0", "tables": [codes(2)]})[0])["tables"]}
        self.assertNotIn("lfc:fixed", roomy["codes"]["lfc_tags"].split())        # one code left
        my = ddl(shape({"version": "1.0", "tables": [codes(3)]})[0].replace("lfc:fixed", "lfc:fixed " + "lfc:x=" + "y" * 2000), "mysql")
        self.assertRegex(my, r"COMMENT\s*=\s*'lfc:rows=3 lfc:fixed lfc:ref'")        # kept when MySQL's comment is cut

    def test_tpcdi_cash_balances_two_per_account(self):
        # the key's numbering, not FactCashBalances' zipf foreign-key draw, sets SK_AccountID: two rows per account
        from statschema.tools import model, shape
        T = {x["name"]: x for x in yaml.safe_load(shape(model("tpcdi"), sf=1)[0])["tables"]}
        t = T["FactCashBalances"]
        self.assertEqual((t["row_count"], T["DimAccount"]["row_count"]), (3000, 1500))
        acct = next(c["comment"] for c in t["columns"] if c["name"] == "SK_AccountID")
        self.assertIn("lfc:v={((x.n - 1) DIV 2 + 1)}", acct)

    def test_append_by_scale_factor_tags(self):
        from statschema.tools import model, shape
        T = {x["name"]: x for x in yaml.safe_load(shape(model("tpce"), sf=0.01)[0])["tables"]}
        self.assertIn("lfc:sf_rows=1000000", T["customer"]["lfc_tags"].split())      # in full, not 1e+06
        self.assertNotIn("lfc:sf_rows", T["zip_code"]["lfc_tags"])                     # fixed size: no tag
        ctx = T["customer_taxrate"]                                                    # numbered from the customer, who grows
        self.assertIn("lfc:by={cx_c_id}", ctx["lfc_tags"].split())
        self.assertIn("lfc:v={((x.n - 1) DIV 3 + 1)}", next(c["comment"] for c in ctx["columns"] if c["name"] == "cx_c_id"))
        D = {x["name"]: x for x in yaml.safe_load(shape(model("tpcds"), sf=0.02)[0])["tables"]}
        self.assertNotIn("lfc:fixed", D["inventory"]["lfc_tags"].split())          # items and warehouses can grow
        self.assertIn("lfc:fixed", T["status_type"]["lfc_tags"].split())


if __name__ == "__main__":
    unittest.main()
