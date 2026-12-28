"""lfc_log_silver.flowthrough_plan offline: a flowthrough config validated with each error's field path, tenants split
over gateways whole, the hot tier's flows grouped by source table name, the warnings, the estimate (the ft-config
app's arithmetic), and check's statements read-only (a recording session).

    python3 -m unittest skills/lfc-log-silver/tests/test_flowthrough_plan.py
"""
import copy
import json
import os
import re
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
for s in ("lfc-log-silver", "lfc-change-source", "lfc-rest"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", s, "scripts"))
from lfc_log_silver import flowthrough
from lfc_log_silver import flowthrough_plan as fp

REPO = os.path.join(HERE, "..", "..", "..")

BASE = {
    "flowthrough": 1,
    "source": {"type": "sqlserver", "connection": "janedoe-sales", "capture": "ct", "read_from": "secondary",
               "snapshot": "qbc"},
    "tenants": {"database": "sales", "schemas": ["t001", "t002", "t003"], "tables": ["orders", "items", "trade"]},
    "transport": {"route": "gateway"},
    "silver": {"catalog": "main", "schema": "silver", "history": True, "round_minutes": 10},
    "tiers": {"bulk": {"method": "merge_round"},
              "hot": {"method": "auto_cdc", "tables": ["trade"], "flows_per_pipeline": 10}},
}

# A synthetic coefficient set (round numbers, not measurements): real ones live in a UC table.
COEF = {"tables_per_gateway": 5000, "tables_per_primary": 10000, "gateways_per_landing_warehouse": 2,
        "landing_s_per_tenant": 0.2, "silver_round_fixed_s": 10, "silver_round_s_per_tenant": 0.1,
        "gateway_lag_p90_s": 60, "hot_latency_p50_s_per_flow": 1.5, "hot_latency_p50_floor_s": 10,
        "hot_latency_p90_s_per_flow": 2.5, "hot_latency_p90_floor_s": 20, "warehouse_dbu_per_hour": 10,
        "gateway_dbu_per_hour": 10, "hot_pipeline_dbu_per_hour": None}


def cfg(**over):
    c = copy.deepcopy(BASE)
    for path, v in over.items():
        d, keys = c, path.split("__")
        for k in keys[:-1]:
            d = d.setdefault(k, {})
        if v is None:
            d.pop(keys[-1], None)
        else:
            d[keys[-1]] = v
    return c


class Rec:
    """A session that records every statement and answers from canned rows; a write raises."""

    def __init__(self, answers):
        self.answers, self.seen = answers, []

    def sql(self, text, args=None):
        self.seen.append((text, args))
        for pat, rows in self.answers:
            if re.search(pat, text):
                return R(rows)
        return R([])


class R:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows


class Validate(unittest.TestCase):
    def test_errors_name_the_field(self):
        bad = cfg(source__capture="logminer", silver__round_minutes=0, tiers__hot__flows_per_pipeline=None)
        with self.assertRaises(fp.ConfigError) as e:
            fp.load(bad)
        msg = str(e.exception)
        self.assertIn("source.capture:", msg)
        self.assertIn("silver.round_minutes:", msg)
        self.assertIn("tiers.hot:", msg)

    def test_unknown_key_and_yaml_text(self):
        with self.assertRaises(fp.ConfigError) as e:
            fp.load("flowthrough: 1\nextra: 2\n")
        self.assertIn("(root):", str(e.exception))
        import yaml
        self.assertEqual(fp.load(yaml.safe_dump(BASE))["source"]["connection"], "janedoe-sales")

    def test_the_apps_yaml_validates(self):
        """The app's output (from its own test fixture shape) loads: one schema file for both."""
        self.assertTrue(os.path.isfile(fp.SCHEMA_FILE))
        link = os.path.join(REPO, "apps", "flowthrough-config", "flowthrough.schema.json")
        if os.path.exists(link):
            self.assertEqual(os.path.realpath(link), os.path.realpath(fp.SCHEMA_FILE))


class Gateways(unittest.TestCase):
    def test_whole_tenants_a_gateway(self):
        self.assertEqual(fp.split_gateways(["a", "b", "c", "d", "e"], 60, 130), [["a", "b"], ["c", "d"], ["e"]])
        self.assertEqual(fp.split_gateways(["a", "b"], 300, 250), [["a"], ["b"]])   # a tenant never split
        self.assertEqual(fp.split_gateways([], 60, 250), [])

    def test_default_is_the_documented_guidance(self):
        p = fp.plan(cfg(tenants__schemas=[f"t{i:03}" for i in range(1, 201)]), epoch=7)
        self.assertEqual(len(p.gateways), 3)        # 83 tenants x 3 tables fit 250
        self.assertEqual([len(g.tenants) for g in p.gateways], [83, 83, 34])
        self.assertEqual(p.gateways[0].name, "janedoe_sales_gw1_7")

    def test_documented_number_matches_the_limits_table(self):
        path = os.path.join(REPO, "skills", "lfc-source-sizing", "references", "limits", "databricks.yaml")
        if not os.path.isfile(path):
            self.skipTest("limits table not in this checkout")
        with open(path) as fh:
            text = fh.read()
        self.assertIn(f"Databricks recommends ingesting {fp.DOCUMENTED_TABLES_PER_GATEWAY} or fewer tables per pipeline",
                      text)

    def test_config_then_coefficients(self):
        many = [f"t{i:03}" for i in range(1, 1001)]
        self.assertEqual(len(fp.plan(cfg(tenants__schemas=many), coefficients=COEF, epoch=1).gateways), 1)
        p = fp.plan(cfg(tenants__schemas=many, transport__tables_per_gateway=300), coefficients=COEF, epoch=1)
        self.assertEqual(len(p.gateways), 10)       # 100 tenants a gateway
        self.assertTrue(any("1,000 tables a pipeline" in w for w in
                            fp.plan(cfg(tenants__schemas=many), coefficients=COEF, epoch=1).warnings))

    def test_one_gateway_takes_the_plain_name(self):
        p = fp.plan(BASE, epoch=5)
        self.assertEqual([g.name for g in p.gateways], ["janedoe_sales_gw_5"])
        self.assertEqual(p.change_log, "`main`.`janedoe_sales_5`.cdc_log")
        self.assertIn("`main`.`janedoe_sales_5_staging`", p.schemas)
        self.assertEqual([j["name"] for j in p.jobs], ["janedoe_sales_land_5", "janedoe_sales_silver_5"])

    def test_names_match_the_default_names(self):
        """Where the default-names helper is installed, the plan's names are its names."""
        try:
            from lfc_shared_lib.names import names
        except ImportError:
            self.skipTest("lfc_shared_lib not installed")
        n = names("Jane", "Doe", "janedoe-sales", epoch=5, roles=("land", "silver"))
        p = fp.plan(BASE, epoch=5)
        self.assertEqual(p.gateways[0].name, n["gateway"])
        self.assertEqual([j["name"] for j in p.jobs], [n["roles"]["land"], n["roles"]["silver"]])


class Hot(unittest.TestCase):
    def test_flows_by_source_table_name(self):
        hot = [f"h{i}" for i in range(23)]
        p = fp.plan(cfg(tenants__tables=hot, tiers__hot__tables=hot), epoch=3)
        self.assertEqual([len(x.flows) for x in p.hot], [10, 10, 3])
        self.assertEqual(p.hot[0].name, "janedoe_sales_hot1_3")
        self.assertEqual(fp.plan(BASE, epoch=3).hot[0].flows, ["trade"])   # one flow for every tenant's trade

    def test_floor_and_warning_above_ten(self):
        self.assertEqual(fp.hot_latency(2, 1.5, 10), 10)
        self.assertAlmostEqual(fp.hot_latency(30, 1.5, 10), 45)
        self.assertIsNone(fp.hot_latency(2, None, 10))
        hot = [f"h{i}" for i in range(30)]
        p = fp.plan(cfg(tenants__tables=hot, tiers__hot__tables=hot, tiers__hot__flows_per_pipeline=30),
                    coefficients=COEF, epoch=3)
        w = [x for x in p.warnings if "30 flows" in x]
        self.assertEqual(len(w), 1)
        self.assertIn("about 45 s p50", w[0])


class Warnings(unittest.TestCase):
    def test_source_choices(self):
        many = [f"t{i:03}" for i in range(1, 101)]
        w = fp.plan(cfg(source__capture="cdc", tenants__schemas=many), epoch=1).warnings
        self.assertTrue(any("plan cache" in x for x in w))
        w = fp.plan(cfg(source__type="postgresql"), epoch=1).warnings
        self.assertTrue(any("capture ct" in x for x in w))
        w = fp.plan(cfg(source__snapshot="gateway"), epoch=1).warnings
        self.assertTrue(any("ignores applicationIntent" in x for x in w))
        self.assertEqual(fp.plan(BASE, epoch=1).warnings, [])
        w = fp.plan(cfg(tiers__hot__tables=["trade", "nope"]), epoch=1).warnings
        self.assertTrue(any("not among the tenants' tables: nope" in x for x in w))

    def test_coefficient_table_name_checked(self):
        with self.assertRaises(ValueError):
            fp.coefficients_of("x; DROP TABLE y", Rec([]))
        self.assertEqual(fp.coefficients_of("`c`.s.t", Rec([(r"FROM", [("k", 1)])])), {"k": 1.0})

    def test_dbu_ceiling(self):
        c = dict(COEF, hot_pipeline_dbu_per_hour=20)
        p = fp.plan(cfg(cost={"max_dbu_per_hour": 1}), coefficients=c, epoch=1)
        self.assertTrue(any("above cost.max_dbu_per_hour" in x for x in p.warnings))
        p = fp.plan(cfg(cost={"max_dbu_per_hour": 1}), coefficients=COEF, epoch=1)   # hot DBU unknown
        self.assertTrue(any("isn't estimated" in x for x in p.warnings))


DBZ = {"flowthrough.debezium.cluster": "my-classic", "flowthrough.debezium.slot": "postgres",
       "flowthrough.debezium.zerobus.client_id": "00000000-0000-0000-0000-000000000000",
       "flowthrough.debezium.zerobus.secret_scope": "my_scope"}


class Configuration(unittest.TestCase):
    """Pipeline-wide settings in the configuration map, read through setting/route/debezium."""

    def test_debezium_settings_and_defaults(self):
        c = cfg(transport__route="debezium_zerobus", configuration=DBZ)
        d = fp.debezium(fp.load(c))
        self.assertEqual((d["cluster"], d["slot"], d["snapshot"], d["source_catalog"]),
                         ("my-classic", "postgres", "debezium", None))
        p = fp.plan(c, epoch=1)
        job = next(j for j in p.jobs if j["name"].endswith("_dbz_1"))
        self.assertIn("on cluster my-classic (slot postgres, snapshot debezium)", job["does"])
        self.assertEqual(job["files"], ["/Volumes/main/janedoe_sales_1/debezium/_sources.yaml",
                                        "/Volumes/main/janedoe_sales_1/debezium/_schema/schema.yaml"])
        self.assertTrue(any("my_scope" in x and "zb-client-secret" in x for x in p.prerequisites))
        self.assertIn("writes /Volumes/main/janedoe_sales_1/debezium/_sources.yaml", p.summary())
        self.assertFalse(any("USE CONNECTION" in g for _, g in p.grants))       # localhost on the cluster: none

    def test_missing_and_wrong_keys_named(self):
        bad = dict(DBZ, **{"flowthrough.debezium.slot": "nope", "flowthrough.debezium.snapshot": "x",
                           "flowthrough.debezium.typo": "1"})
        del bad["flowthrough.debezium.cluster"]
        with self.assertRaises(fp.ConfigError) as e:
            fp.debezium({"configuration": bad})
        for k in ("cluster: required", "slot: one of", "snapshot: one of", "typo: unknown key"):
            self.assertIn(k, str(e.exception))
        w = fp.plan(cfg(transport__route="debezium_zerobus",
                        configuration={"flowthrough.debezium.slot": "postgres"}), epoch=1).warnings
        self.assertTrue(any("cluster: required" in x and "apply refuses" in x for x in w))
        p = fp.plan(cfg(transport__route="debezium_zerobus"), epoch=1)   # none set: Debezium is yours to run
        self.assertFalse(any("apply refuses" in x for x in p.warnings))
        self.assertIn("yours to run", next(j["does"] for j in p.jobs if "_dbz_" in j["name"]))

    def test_route_from_configuration_and_stray_keys(self):
        p = fp.plan(cfg(configuration=dict(DBZ, **{"flowthrough.transport": "debezium_zerobus"})), epoch=1)
        self.assertFalse(p.gateways)
        self.assertIn("Transport: debezium_zerobus", p.summary())
        self.assertTrue(any("the configuration wins" in x for x in p.warnings))
        w = fp.plan(cfg(configuration=DBZ), epoch=1).warnings
        self.assertTrue(any("is unused" in x for x in w))
        with self.assertRaises(fp.ConfigError):
            fp.plan(cfg(configuration={"flowthrough.transport": "carrier_pigeon"}), epoch=1)

    def test_a_classic_source_is_checked_from_its_catalog_file(self):
        doc = {"format": 1, "engine": "postgres", "schema": "t001",
               "columns": [["orders", 1, "id"], ["items", 1, "id"]], "keys": [["P", "orders", "pk", "id"]]}
        conf = dict(DBZ, **{"flowthrough.debezium.source_catalog": "/Volumes/c/s/v/lfc.t001.json"})
        rec = Rec([(r"read_files", [(json.dumps(doc),)]), (r"SHOW SCHEMAS", [("silver",)])])
        p = fp.plan(cfg(transport__route="debezium_zerobus", tenants__schemas=["t001"], configuration=conf),
                    rec, check=True, epoch=1)
        self.assertFalse(any("DESCRIBE CONNECTION" in t for t, _ in rec.seen))
        self.assertEqual(rec.seen[0][1], {"path": "/Volumes/c/s/v/lfc.t001.json"})
        got = {w: s for s, w in p.checks}
        self.assertEqual(got["2 of 3 tables in the source catalog file; missing trade"], "FAIL")
        self.assertTrue(any(s == "NOTE" and "without a primary key (items)" in w for s, w in p.checks))
        self.assertTrue(any(s == "PASS" and "silver schema silver exists" in w for s, w in p.checks))
        p = fp.plan(cfg(transport__route="debezium_zerobus", configuration=conf), rec, check=True, epoch=1)
        self.assertTrue(any(s == "FAIL" and "one file, one tenant" in w for s, w in p.checks))

    def test_keys_are_flowthrough_strings(self):
        with self.assertRaises(fp.ConfigError):
            fp.load(cfg(configuration={"spark.x": "1"}))
        with self.assertRaises(fp.ConfigError):
            fp.load(cfg(configuration={"flowthrough.debezium.cluster": 3}))


class Estimate(unittest.TestCase):
    def test_arithmetic(self):
        """200 tenants x 30 tables, 2 hot tables, on the synthetic set: the ft-config app's estimate arithmetic."""
        e = fp.estimate(200, 30, 10, 2, 10, COEF)
        self.assertEqual(e["tables"][0], 6000)
        self.assertEqual(e["gateways"][0], 2)
        self.assertEqual(e["source primaries"][0], 1)
        self.assertEqual(e["landing warehouses"][0], 1)
        self.assertAlmostEqual(e["bulk round"][0], 70, places=6)           # landing 40 + silver 10 + 20
        self.assertAlmostEqual(e["bulk freshness p90"][0], 730, places=6)  # lag 60 + the 600 s interval + the round
        self.assertEqual(e["hot latency p50"][0], 10)                       # 2 flows: the floor
        self.assertIsNone(e["DBU an hour"][0])                              # the hot pipelines' rate is missing

    def test_coefficients_from_json_file(self):
        import tempfile
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
            json.dump({"tables_per_gateway": 100}, fh)
        try:
            self.assertEqual(fp.coefficients_of(fh.name), {"tables_per_gateway": 100.0})
        finally:
            os.unlink(fh.name)


class Check(unittest.TestCase):
    ROWS = [("t001", "orders", 1, 1, 0, 1), ("t001", "items", 1, 0, 0, 1), ("t001", "trade", 1, 1, 0, 0),
            ("t002", "orders", 1, 1, 0, 1), ("t002", "items", 1, 1, 0, 1), ("t002", "trade", 1, 1, 0, 1),
            ("t003", "orders", 1, 1, 0, 1), ("t003", "items", 1, 1, 0, 1)]

    def session(self, options="host -> h, port -> 1433, applicationIntent -> ReadOnly"):
        return Rec([(r"^DESCRIBE CONNECTION", [("Type", "SQLSERVER"), ("Options", options)]),
                    (r"remote_query", self.ROWS),
                    (r"^SHOW SCHEMAS", [("silver",), ("other",)]),
                    (r"estimate_coefficients", [("tables_per_gateway", 2)])])

    def test_reads_only(self):
        s = self.session()
        p = flowthrough.plan(BASE, s, check=True, coefficients="main.ft.estimate_coefficients", epoch=1)
        self.assertEqual(len(s.seen), 4)
        for text, _ in s.seen:
            self.assertRegex(text, r"^\s*(SELECT|SHOW|DESCRIBE)\b")
        self.assertEqual(p.statements, [t for t, _ in s.seen])
        rq = next(a for t, a in s.seen if "remote_query" in t)
        self.assertEqual(rq["db"], "sales")
        self.assertIn("'t001','t002','t003'", rq["q"])
        self.assertEqual(len(p.gateways), 3)        # tables_per_gateway 2 from the coefficients table: a tenant each

    def test_findings(self):
        p = fp.plan(BASE, self.session(options="host -> h"), check=True, epoch=1)
        got = {w: s for s, w in p.checks}
        self.assertEqual(got["connection janedoe-sales exists"], "PASS")
        self.assertEqual(got["connection option applicationIntent=ReadOnly (secondary snapshots)"], "FAIL")
        self.assertTrue(any(s == "FAIL" and "8 of 9 tables found" in w and "t003.trade" in w for s, w in p.checks))
        self.assertTrue(any(s == "FAIL" and "change tracking on: 7 of 8" in w for s, w in p.checks))
        self.assertTrue(any(s == "FAIL" and "7 of 8" in w and "read grant" in w for s, w in p.checks))
        self.assertTrue(any("silver schema silver exists" in w for s, w in p.checks))

    def test_new_silver_schema_is_to_create(self):
        for access, want in (([(0, 1, 1)], ("PASS", "you can create schema fresh in main (CREATE SCHEMA grant)")),
                             ([(1, 0, 0)], ("PASS", "you can create schema fresh in main (owner)")),
                             ([(0, 0, 1)], ("NOTE", "no CREATE SCHEMA on main found for you"))):
            s = Rec([(r"^DESCRIBE CONNECTION", [("Type", "SQLSERVER"), ("Options", "applicationIntent -> ReadOnly")]),
                     (r"remote_query", self.ROWS), (r"^SHOW SCHEMAS", [("silver",)]),
                     (r"information_schema\.catalog_privileges", access)])
            p = fp.plan(cfg(silver__schema="fresh"), s, check=True, epoch=1)
            self.assertIn(("PASS", "catalog main readable; silver schema fresh: to create (the app's Save or apply creates it)"), p.checks)
            self.assertFalse(any(st == "FAIL" and "schema" in w for st, w in p.checks))
            self.assertTrue(any(st == want[0] and w.startswith(want[1]) for st, w in p.checks), p.checks)
            acc = next(a for t, a in s.seen if "catalog_privileges" in t)
            self.assertEqual(acc, {"cat": "main"})
            for text, _ in s.seen:
                self.assertRegex(text, r"^\s*(SELECT|SHOW|DESCRIBE)\b")

    def test_star_tables_read_from_the_first_tenant(self):
        p = fp.plan(cfg(tenants__tables="*"), self.session(), check=True, epoch=1)
        self.assertEqual(p.tables, ["items", "orders", "trade"])
        self.assertEqual(len(p.gateways), 1)

    def test_a_write_never_reaches_the_session(self):
        s = Rec([])
        with self.assertRaises(RuntimeError):
            fp._sql(s, "CREATE SCHEMA x", [], None)
        with self.assertRaises(RuntimeError):
            fp._sql(s, "INSERT INTO x SELECT 1", [], None)
        self.assertEqual(s.seen, [])

    def test_check_needs_a_session(self):
        with self.assertRaises(ValueError):
            fp.plan(BASE, check=True)

    def test_offline_runs_nothing(self):
        p = fp.plan(BASE, epoch=1)
        self.assertEqual(p.statements, [])
        self.assertIn("dry run: nothing created", p.summary())


class Cli(unittest.TestCase):
    def test_main_offline(self):
        import contextlib
        import io
        import tempfile

        import yaml
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as fh:
            yaml.safe_dump(BASE, fh)
        bad = fh.name + ".bad.yaml"
        with open(bad, "w") as b:
            b.write("flowthrough: 2\n")
        try:
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(fp.main([fh.name, "--epoch", "9"]), 0)
            self.assertIn("janedoe_sales_gw_9", out.getvalue())
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                self.assertEqual(fp.main([bad]), 2)
            self.assertIn("not a valid flowthrough config", err.getvalue())
        finally:
            os.unlink(fh.name)
            os.unlink(bad)


if __name__ == "__main__":
    unittest.main()
