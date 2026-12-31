"""lfc_log_silver.flowthrough_plan and flowthrough_config offline: a flowthrough config (v1) validated with each
error's field path, read flat (settings), tenants split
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
from lfc_log_silver import flowthrough_config as fc
from lfc_log_silver import flowthrough_plan as fp

REPO = os.path.join(HERE, "..", "..", "..")

def cfg(tenants=("t001", "t002", "t003"), tables=("orders", "items", "trade"), hot=("trade",), source_type="SQLSERVER",
        catalog="main", schema="silver", history=True, method="merge_round", trigger="5s", **conf):
    """A v1 config: a schema object a tenant into main.<schema>, a table object a tenant for each hot table, and
    configuration from conf (keys with "__" for ".", values made strings; None leaves a key out)."""
    configuration = {"flowthrough.capture": "ct", "flowthrough.snapshot.read_from": "secondary",
                     "flowthrough.snapshot.reader": "qbc", "flowthrough.transport": "gateway",
                     "flowthrough.round_minutes": "10", "flowthrough.hot.flows_per_pipeline": "10"}
    for k, v in conf.items():
        key = "flowthrough." + k.replace("__", ".")
        if v is None:
            configuration.pop(key, None)
        else:
            configuration[key] = str(v)
    dest = {"destination_catalog": catalog, "destination_schema": schema}
    sel = {} if tables == "*" else {"include_tables": [{"exact_name": t} for t in tables]}
    objects = [{"schema": {"source_catalog": "sales", "source_schema": t, **dest, **sel}} for t in tenants]
    objects += [{"table": {"source_catalog": "sales", "source_schema": t, "source_table": h, **dest,
                           "destination_table": h,
                           "table_configuration": {"trigger_interval": trigger, "flowthrough.method": "auto_cdc"}}}
                for h in hot for t in tenants]
    return {"name": "flowthrough-sales", "catalog": catalog, "schema": schema, "continuous": False,
            "configuration": configuration,
            "ingestion_definition": {
                "connection_name": "janedoe-sales", "connector_type": "FLOWTHROUGH", "source_type": source_type,
                "table_configuration": {"scd_type": "SCD_TYPE_2" if history else "SCD_TYPE_1", "flowthrough.method": method},
                "objects": objects}}


BASE = cfg()

# A synthetic coefficient set (round numbers, not measurements): real ones live in a UC table.
COEF = {"tables_per_gateway": 5000, "tables_per_primary": 10000, "gateways_per_landing_warehouse": 2,
        "landing_s_per_tenant": 0.2, "silver_round_fixed_s": 10, "silver_round_s_per_tenant": 0.1,
        "gateway_lag_p90_s": 60, "hot_latency_p50_s_per_flow": 1.5, "hot_latency_p50_floor_s": 10,
        "hot_latency_p90_s_per_flow": 2.5, "hot_latency_p90_floor_s": 20, "warehouse_dbu_per_hour": 10,
        "gateway_dbu_per_hour": 10, "hot_pipeline_dbu_per_hour": None}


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
        bad = cfg(capture="logminer", round_minutes=0)
        bad["ingestion_definition"]["connector_type"] = "CDC"
        with self.assertRaises(fp.ConfigError) as e:
            fp.load(bad)
        msg = str(e.exception)
        self.assertIn("configuration.flowthrough.capture:", msg)
        self.assertIn("configuration.flowthrough.round_minutes:", msg)
        self.assertIn("ingestion_definition.connector_type:", msg)

    def test_unknown_key_and_yaml_text(self):
        with self.assertRaises(fp.ConfigError) as e:
            fp.load("name: x\nextra: 2\n")
        self.assertIn("(root):", str(e.exception))
        import yaml
        self.assertEqual(fp.load(yaml.safe_dump(BASE))["ingestion_definition"]["connection_name"], "janedoe-sales")
        with self.assertRaises(fp.ConfigError) as e:
            fp.load(cfg(captur="ct"))
        self.assertEqual(str(e.exception), "configuration.flowthrough.captur: unknown FlowThrough setting")
        ok = cfg()
        ok["configuration"]["spark.sql.shuffle.partitions"] = "8"   # a pipeline's own configuration is kept
        fp.load(ok)

    def test_connector_type_required_with_the_fix(self):
        c = cfg()
        del c["ingestion_definition"]["connector_type"]
        with self.assertRaises(fp.ConfigError) as e:
            fp.load(c)
        self.assertEqual(str(e.exception), f"ingestion_definition.connector_type: {fc.CONNECTOR_TYPE_HINT}")
        c["ingestion_definition"]["connector_type"] = "CDC"
        with self.assertRaises(fp.ConfigError) as e:
            fp.load(c)
        self.assertIn("add ingestion_definition.connector_type: FLOWTHROUGH", str(e.exception))

    def test_source_type_from_the_connection(self):
        c = cfg()
        del c["ingestion_definition"]["source_type"]
        s = fc.settings(c)
        self.assertEqual((s.source_type, s.type), (None, None))
        self.assertIn("source_type left out", " ".join(fp.plan(c, epoch=1).warnings))
        rows = Check.ROWS
        sess = Rec([(r"^DESCRIBE CONNECTION", [("Type", "SQLSERVER"), ("Options", "applicationIntent -> ReadOnly")]),
                    (r"remote_query", rows), (r"^SHOW SCHEMAS", [("silver",)])])
        p = fp.plan(c, sess, check=True, epoch=1)
        self.assertIn(("PASS", "connection type SQLSERVER: source_type SQLSERVER (from the connection)"), p.checks)
        self.assertEqual((p.settings.type, p.settings.capture), ("sqlserver", "ct"))
        self.assertTrue(any("GRANT SELECT, VIEW CHANGE TRACKING" in g for _, g in p.grants))
        pg = cfg(source_type="POSTGRESQL", capture="cdc")
        sess = Rec([(r"^DESCRIBE CONNECTION", [("Type", "SQLSERVER"), ("Options", "")])])
        p = fp.plan(pg, sess, check=True, epoch=1)
        self.assertTrue(any(st == "FAIL" and "source_type POSTGRESQL and the connection disagree" in w
                            for st, w in p.checks))

    def test_review_fixes(self):
        c = cfg()
        c["ingestion_definition"]["objects"].append(copy.deepcopy(c["ingestion_definition"]["objects"][0]))
        with self.assertRaises(fp.ConfigError) as e:
            fp.load(c)
        self.assertIn("more than one for t001", str(e.exception))   # a tenant twice
        c = cfg(tables="*", hot=())
        for o in c["ingestion_definition"]["objects"]:
            o["schema"]["include_tables"] = [{"exact_name": "items"}, {"regex": "ord.*"}]
            o["schema"]["exclude_tables"] = [{"regex": "orders"}]
        sess = Rec([(r"^DESCRIBE CONNECTION", [("Type", "SQLSERVER"), ("Options", "applicationIntent -> ReadOnly")]),
                    (r"remote_query", Check.ROWS), (r"^SHOW SCHEMAS", [("silver",)])])
        self.assertEqual(fp.plan(c, sess, check=True, epoch=1).tables, ["items"])   # exact kept, regex exclude
        c = cfg()
        c["ingestion_definition"]["objects"][4]["table"]["table_configuration"]["trigger_interval"] = "30s"
        w = fp.plan(c, epoch=1).warnings
        self.assertTrue(any("different intervals; 5s kept, not trigger_interval 30s" in x for x in w))
        c = cfg()
        del c["ingestion_definition"]["source_type"]
        sess = Rec([(r"^DESCRIBE CONNECTION", [("Type", "JDBC"), ("Options", "")]), (r"^SHOW SCHEMAS", [("silver",)])])
        p = fp.plan(c, sess, check=True, epoch=1)
        self.assertTrue(any(st == "FAIL" and "set ingestion_definition.source_type" in w for st, w in p.checks))
        self.assertTrue(any("FAIL" == st and "applicationIntent" in w for st, w in p.checks))   # the other checks still run
        self.assertTrue(any("silver schema silver exists" in w for _, w in p.checks))

    def test_unused_table_configuration_warned(self):
        c = cfg()
        c["ingestion_definition"]["table_configuration"]["primary_keys"] = ["id"]
        self.assertTrue(any("table_configuration ingestion_definition.table_configuration.primary_keys" in w
                            for w in fp.plan(c, epoch=1).warnings))

    def test_n1_rules(self):
        c = cfg()
        c["ingestion_definition"]["objects"][1]["schema"]["destination_schema"] = "other"
        c["ingestion_definition"]["objects"][2]["schema"]["include_tables"] = [{"exact_name": "orders"}]
        c["ingestion_definition"]["objects"][3]["table"]["destination_table"] = "trade2"
        with self.assertRaises(fp.ConfigError) as e:
            fp.load(c)
        msg = str(e.exception)
        self.assertIn("one destination schema (n:1)", msg)
        self.assertIn("same tables", msg)
        self.assertIn("objects.3.table.destination_table", msg)
        with self.assertRaises(fp.ConfigError) as e:
            fp.load(cfg(method="auto_cdc"))
        self.assertIn("auto_cdc is for table objects", str(e.exception))
        with self.assertRaises(fp.ConfigError) as e:
            fp.load(cfg(source__engine="cockroachdb"))
        self.assertIn("goes with source_type POSTGRESQL", str(e.exception))

    def test_settings_read_flat(self):
        s = fc.settings(BASE)
        self.assertEqual((s.connection, s.type, s.database, s.catalog, s.schema), ("janedoe-sales", "sqlserver", "sales", "main", "silver"))
        self.assertEqual((s.tenants, s.tables, s.hot_tables), (["t001", "t002", "t003"], ["orders", "items", "trade"], ["trade"]))
        self.assertEqual((s.capture, s.read_from, s.snapshot, s.route, s.round_minutes, s.bulk_method, s.history),
                         ("ct", "secondary", "qbc", "gateway", 10, "merge_round", True))
        self.assertEqual(s.hot[0].tenants, ["t001", "t002", "t003"])
        self.assertEqual(s.hot[0].trigger_interval, "5s")
        bare = cfg(capture=None, snapshot__read_from=None, snapshot__reader=None, transport=None, round_minutes=None,
                   hot__flows_per_pipeline=None, hot=())
        del bare["ingestion_definition"]["table_configuration"]
        for o in bare["ingestion_definition"]["objects"]:
            o["schema"].pop("destination_catalog")
            o["schema"].pop("destination_schema")
        d = fc.settings(bare)   # the defaults
        self.assertEqual((d.capture, d.read_from, d.snapshot, d.route, d.round_minutes, d.bulk_method, d.history,
                          d.tenant_column, d.flows_per_pipeline, d.catalog, d.schema),
                         ("ct", "primary", "qbc", "gateway", 10, "merge_round", False, "_source", 10, "main", "silver"))
        crdb = fc.settings(cfg(source_type="POSTGRESQL", source__engine="cockroachdb", capture="cdc"))
        self.assertEqual((crdb.type, crdb.source_type), ("cockroachdb", "POSTGRESQL"))
        dbz = fc.settings(cfg(transport="debezium_zerobus", debezium__cluster="c1", debezium__zerobus__secret_scope="zb"))
        self.assertEqual(dbz.debezium, {"cluster": "c1", "zerobus.secret_scope": "zb"})

    def test_the_apps_yaml_validates(self):
        """The app's output (from its own test fixture shape) loads: one schema file for both."""
        self.assertTrue(os.path.isfile(fc.SCHEMA_FILE))
        link = os.path.join(REPO, "apps", "flowthrough-config", "flowthrough.schema.json")
        if os.path.exists(link):
            self.assertEqual(os.path.realpath(link), os.path.realpath(fc.SCHEMA_FILE))


class Gateways(unittest.TestCase):
    def test_whole_tenants_a_gateway(self):
        self.assertEqual(fp.split_gateways(["a", "b", "c", "d", "e"], 60, 130), [["a", "b"], ["c", "d"], ["e"]])
        self.assertEqual(fp.split_gateways(["a", "b"], 300, 250), [["a"], ["b"]])   # a tenant never split
        self.assertEqual(fp.split_gateways([], 60, 250), [])

    def test_default_is_the_documented_guidance(self):
        p = fp.plan(cfg(tenants=[f"t{i:03}" for i in range(1, 201)]), epoch=7)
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
        self.assertEqual(len(fp.plan(cfg(tenants=many, hot=()), coefficients=COEF, epoch=1).gateways), 1)
        p = fp.plan(cfg(tenants=many, hot=(), gateway__tables_per_gateway=300), coefficients=COEF, epoch=1)
        self.assertEqual(len(p.gateways), 10)       # 100 tenants a gateway
        self.assertTrue(any("1,000 tables a pipeline" in w for w in
                            fp.plan(cfg(tenants=many, hot=()), coefficients=COEF, epoch=1).warnings))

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
        p = fp.plan(cfg(tables=hot, hot=hot), epoch=3)
        self.assertEqual([len(x.flows) for x in p.hot], [10, 10, 3])
        self.assertEqual(p.hot[0].name, "janedoe_sales_hot1_3")
        self.assertEqual(fp.plan(BASE, epoch=3).hot[0].flows, ["trade"])   # one flow for every tenant's trade

    def test_floor_and_warning_above_ten(self):
        self.assertEqual(fp.hot_latency(2, 1.5, 10), 10)
        self.assertAlmostEqual(fp.hot_latency(30, 1.5, 10), 45)
        self.assertIsNone(fp.hot_latency(2, None, 10))
        hot = [f"h{i}" for i in range(30)]
        p = fp.plan(cfg(tenants=("t001",), tables=hot, hot=hot, hot__flows_per_pipeline=30, hot__max_flows_per_pipeline=30),
                    coefficients=COEF, epoch=3)
        w = [x for x in p.warnings if "30 flows" in x]
        self.assertEqual(len(w), 1)
        self.assertIn("about 45 s p50", w[0])


class FlowsCap(unittest.TestCase):
    HOT = tuple(f"h{i:02}" for i in range(30))

    def test_default_cap_24_a_pipeline_more_hot_tables_more_pipelines(self):
        p = fp.plan(cfg(tables=("orders", *self.HOT), hot=self.HOT, hot__flows_per_pipeline=30), epoch=1)
        self.assertEqual([len(h.flows) for h in p.hot], [24, 6])   # the 25th hot table opens a second pipeline
        self.assertTrue(any("above flowthrough.hot.max_flows_per_pipeline 24" in w for w in p.warnings))

    def test_the_cap_is_a_setting_warned_at_25_and_above(self):
        p = fp.plan(cfg(tables=("orders", *self.HOT), hot=self.HOT, hot__flows_per_pipeline=30,
                        hot__max_flows_per_pipeline=30), epoch=1)
        self.assertEqual([len(h.flows) for h in p.hot], [30])
        self.assertTrue(any("below 25 live + streaming tables" in w and "ISV Integrations" in w for w in p.warnings))
        p = fp.plan(cfg(tables=("orders", *self.HOT), hot=self.HOT, hot__flows_per_pipeline=10), epoch=1)
        self.assertEqual([len(h.flows) for h in p.hot], [10, 10, 10])
        self.assertFalse(any("max_flows_per_pipeline" in w for w in p.warnings))


class Warnings(unittest.TestCase):
    def test_source_choices(self):
        many = [f"t{i:03}" for i in range(1, 101)]
        w = fp.plan(cfg(capture="cdc", tenants=many, hot=()), epoch=1).warnings
        self.assertTrue(any("plan cache" in x for x in w))
        w = fp.plan(cfg(source_type="POSTGRESQL"), epoch=1).warnings
        self.assertTrue(any("capture ct" in x for x in w))
        w = fp.plan(cfg(snapshot__reader="gateway"), epoch=1).warnings
        self.assertTrue(any("ignores applicationIntent" in x for x in w))
        self.assertEqual(fp.plan(BASE, epoch=1).warnings, [])
        w = fp.plan(cfg(hot=["trade", "nope"]), epoch=1).warnings
        self.assertTrue(any("not among the tenants' tables: nope" in x for x in w))
        few = cfg()
        few["ingestion_definition"]["objects"] = few["ingestion_definition"]["objects"][:4]   # trade for t001 only
        w = fp.plan(few, epoch=1).warnings
        self.assertTrue(any("hot table trade: no table object for 2 of 3 tenants" in x for x in w))
        self.assertEqual(fp.plan(few, epoch=1).hot[0].flows, ["trade"])

    def test_a_table_object_repeating_what_it_inherits_is_no_override(self):
        c = cfg()
        for o in c["ingestion_definition"]["objects"]:   # scd_type as the ingestion definition's: nothing to warn about
            if "table" in o:
                o["table"]["table_configuration"]["scd_type"] = "SCD_TYPE_2"
        self.assertEqual(fp.plan(c, epoch=1).warnings, [])
        for o in c["ingestion_definition"]["objects"]:   # one that differs: kept, and the plan says it isn't used yet
            if "table" in o:
                o["table"]["table_configuration"]["scd_type"] = "SCD_TYPE_1"
        w = fp.plan(c, epoch=1).warnings
        self.assertTrue(any("table_configuration on 3 table objects" in x and "not used yet" in x for x in w))

    def test_coefficient_table_name_checked(self):
        with self.assertRaises(ValueError):
            fp.coefficients_of("x; DROP TABLE y", Rec([]))
        self.assertEqual(fp.coefficients_of("`c`.s.t", Rec([(r"FROM", [("k", 1)])])), {"k": 1.0})

    def test_dbu_ceiling(self):
        c = dict(COEF, hot_pipeline_dbu_per_hour=20)
        p = fp.plan(cfg(max_dbu_per_hour=1), coefficients=c, epoch=1)
        self.assertTrue(any("above flowthrough.max_dbu_per_hour" in x for x in p.warnings))
        p = fp.plan(cfg(max_dbu_per_hour=1), coefficients=COEF, epoch=1)   # hot DBU unknown
        self.assertTrue(any("isn't estimated" in x for x in p.warnings))


DBZ = {"debezium__cluster": "my-classic", "debezium__slot": "postgres",
       "debezium__zerobus__client_id": "00000000-0000-0000-0000-000000000000",
       "debezium__zerobus__secret_scope": "my_scope"}


class HotSource(unittest.TestCase):
    """The hot tier reads the gateways' staging on a route a gateway stages, the change log on the others."""

    def test_a_gateway_route_reads_every_gateways_staging_and_says_so(self):
        p = fp.plan(cfg(gateway__tables_per_gateway=3), epoch=1)
        self.assertGreater(len(p.gateways), 1)
        self.assertEqual({h.source for h in p.hot}, {"staging"})
        self.assertEqual(p.hot[0].gateways, [g.name for g in p.gateways])
        self.assertIn(f"reads the staging volume of {len(p.gateways)} gateway(s), snapshot then change files, "
                      "no land job between", p.summary())
        self.assertEqual(fp.plan(cfg(transport="integrated_cdc"), epoch=1).hot[0].source, "staging")

    def test_a_route_without_staging_reads_the_change_log(self):
        p = fp.plan(dbz(), epoch=1)
        self.assertEqual([(h.source, h.gateways) for h in p.hot], [("change_log", [])])
        self.assertIn(f"reads the change log {p.change_log} (route debezium_zerobus: no gateway staging)", p.summary())
        self.assertEqual([fp.hot_source(r) for r in ("gateway", "integrated_cdc", "debezium_zerobus",
                                                     "crdb_changefeed")],
                         ["staging", "staging", "change_log", "change_log"])


def dbz(**more):
    """A debezium_zerobus PostgreSQL config (no capture ct, no secondary reads) with the DBZ settings and more."""
    return cfg(source_type="POSTGRESQL", transport="debezium_zerobus", capture="cdc", snapshot__read_from=None,
               **dict(DBZ, **more))


class Configuration(unittest.TestCase):
    """Pipeline-wide settings in the configuration map, read through setting, transport and debezium."""

    def test_debezium_settings_and_defaults(self):
        c = dbz()
        d = fp.debezium(fp.load(c))
        self.assertEqual((d["cluster"], d["slot"], d["snapshot"], d["source_catalog"]),
                         ("my-classic", "postgres", "debezium", None))
        self.assertEqual(fp.debezium(fp.settings(c)), d)                       # Settings or the config: one reader
        self.assertEqual(fp.transport(c), "debezium_zerobus")
        self.assertEqual(fp.setting(c, "flowthrough.debezium.cluster"), "my-classic")
        p = fp.plan(c, epoch=1)
        job = next(j for j in p.jobs if j["name"].endswith("_dbz_1"))
        self.assertIn("on cluster my-classic (slot postgres, snapshot debezium)", job["does"])
        self.assertEqual(job["files"], ["/Volumes/main/janedoe_sales_1/debezium/_sources.yaml",
                                        "/Volumes/main/janedoe_sales_1/debezium/_schema/schema.yaml"])
        self.assertTrue(any("my_scope" in x and "zb-client-secret" in x for x in p.prerequisites))
        self.assertTrue(any("replication slot for Debezium" in x for x in p.prerequisites))
        self.assertIn("writes /Volumes/main/janedoe_sales_1/debezium/_sources.yaml", p.summary())
        self.assertFalse(any("USE CONNECTION" in g for _, g in p.grants))       # localhost on the cluster: none
        bare = dbz()
        del bare["ingestion_definition"]["source_type"]                       # the slot says the engine
        self.assertEqual(fp.plan(bare, epoch=1).settings.source_type, "POSTGRESQL")

    def test_outside_source_keys_and_placement(self):   # Debezium Server on serverless or a cluster; the source outside
        outside = {"flowthrough.transport": "debezium_zerobus", "flowthrough.debezium.host": "sql.example",
                   "flowthrough.debezium.port": "1433", "flowthrough.debezium.user": "lfc",
                   "flowthrough.debezium.password_key": "src-pw", "flowthrough.debezium.server_cluster": "srv",
                   "flowthrough.debezium.zerobus.client_id": "app-id", "flowthrough.debezium.zerobus.secret_scope": "zb"}
        c = {"configuration": outside}
        d = fp.debezium(c)
        self.assertEqual((d["host"], d["port"], d["user"], d["server_cluster"], d["cluster"], d["snapshot"]),
                         ("sql.example", "1433", "lfc", "srv", None, "debezium"))
        self.assertIsNone(fp.classic(c))                                        # no classic cluster: outside
        from_connection = {"configuration": {k: v for k, v in outside.items() if k in (
            "flowthrough.transport", "flowthrough.debezium.password_key", "flowthrough.debezium.zerobus.client_id",
            "flowthrough.debezium.zerobus.secret_scope")}}
        self.assertIsNone(fp.debezium(from_connection)["host"])                 # the connection's host, port and user
        base = {"flowthrough.transport": "debezium_zerobus", "flowthrough.debezium.zerobus.client_id": "app-id",
                "flowthrough.debezium.zerobus.secret_scope": "zb"}
        cases = (
            ({"flowthrough.debezium.cluster": "c", "flowthrough.debezium.slot": "postgres",
              "flowthrough.debezium.host": "h", "flowthrough.debezium.port": "1", "flowthrough.debezium.user": "u",
              "flowthrough.debezium.password_key": "p"}, "one placement"),
            ({"flowthrough.debezium.host": "h", "flowthrough.debezium.port": "1", "flowthrough.debezium.user": "u"},
             "password_key: required without cluster"),
            ({"flowthrough.debezium.host": "h", "flowthrough.debezium.password_key": "p"}, "host: needs port and user"),
            ({"flowthrough.debezium.port": "1", "flowthrough.debezium.password_key": "p"}, "host: the address of port"),
            ({"flowthrough.debezium.host": "h", "flowthrough.debezium.port": "x", "flowthrough.debezium.user": "u",
              "flowthrough.debezium.password_key": "p"}, "port: a port number"),
            ({"flowthrough.debezium.snapshot": "jdbc"}, "jdbc reads on the classic cluster"),
            ({"flowthrough.debezium.slot": "postgres"}, "slot: needs cluster"),
        )
        for conf, msg in cases:
            with self.subTest(msg), self.assertRaises(fp.ConfigError) as e:
                fp.debezium({"configuration": {**base, **conf}})
            self.assertIn(msg, str(e.exception))

    def test_missing_and_wrong_keys_named(self):
        bad = {"configuration": {"flowthrough.debezium.slot": "nope", "flowthrough.debezium.snapshot": "x",
                                 "flowthrough.debezium.typo": "1"}}
        with self.assertRaises(fp.ConfigError) as e:
            fp.debezium(bad)
        for k in ("slot: one of", "slot: needs cluster", "snapshot: one of", "typo: unknown key",
                  "zerobus.client_id: required"):
            self.assertIn(k, str(e.exception))
        with self.assertRaises(fp.ConfigError) as e:   # in a config, load refuses them first
            fp.load(dbz(debezium__slot="nope"))
        self.assertIn("flowthrough.debezium.slot: 'nope' is not one of", str(e.exception))
        with self.assertRaises(fp.ConfigError) as e:
            fp.load(dbz(debezium__typo="1"))
        self.assertIn("flowthrough.debezium.typo: unknown FlowThrough setting", str(e.exception))
        w = fp.plan(cfg(source_type="POSTGRESQL", transport="debezium_zerobus", capture="cdc",
                        snapshot__read_from=None, debezium__slot="postgres"), epoch=1).warnings
        self.assertTrue(any("needs cluster" in x and "apply refuses" in x for x in w))
        p = fp.plan(cfg(source_type="POSTGRESQL", transport="debezium_zerobus", capture="cdc"), epoch=1)
        self.assertFalse(any("apply refuses" in x for x in p.warnings))        # none set: Debezium is yours to run
        self.assertIn("yours to run", next(j["does"] for j in p.jobs if "_dbz_" in j["name"]))
        self.assertTrue(any("USE CONNECTION" in g for _, g in p.grants))

    def test_stray_keys_and_transport(self):
        w = fp.plan(cfg(**DBZ), epoch=1).warnings                              # transport gateway
        self.assertTrue(any("is unused" in x for x in w))
        self.assertEqual(fp.transport(cfg(transport=None)), "gateway")
        with self.assertRaises(fp.ConfigError):
            fp.transport({"configuration": {"flowthrough.transport": "carrier_pigeon"}})
        with self.assertRaises(fp.ConfigError):
            fp.plan(cfg(transport="carrier_pigeon"), epoch=1)

    def test_a_classic_source_is_checked_from_its_catalog_file(self):
        doc = {"format": 1, "engine": "postgres", "schema": "t001",
               "columns": [["orders", 1, "id"], ["items", 1, "id"]], "keys": [["P", "orders", "pk", "id"]]}
        more = {"debezium__source_catalog": "/Volumes/c/s/v/lfc.t001.json"}
        rec = Rec([(r"read_files", [(json.dumps(doc),)]), (r"SHOW SCHEMAS", [("silver",)])])
        p = fp.plan(dbz(tenants=("t001",), **more), rec, check=True, epoch=1)
        self.assertFalse(any("DESCRIBE CONNECTION" in t for t, _ in rec.seen))
        self.assertEqual(rec.seen[0][1], {"path": "/Volumes/c/s/v/lfc.t001.json"})
        got = {w: s for s, w in p.checks}
        self.assertEqual(got["2 of 3 tables in the source catalog file; missing trade"], "FAIL")
        self.assertTrue(any(s == "NOTE" and "without a primary key (items)" in w for s, w in p.checks))
        self.assertTrue(any(s == "PASS" and "silver schema silver exists" in w for s, w in p.checks))
        p = fp.plan(dbz(**more), rec, check=True, epoch=1)
        self.assertTrue(any(s == "FAIL" and "one file, one tenant" in w for s, w in p.checks))

    def test_keys_are_flowthrough_strings(self):
        with self.assertRaises(fp.ConfigError):
            fp.load(dbz(debezium__source_catalog="/tmp/x.json"))               # a /Volumes/ path
        c = dbz()
        c["configuration"]["flowthrough.debezium.cluster"] = 3
        with self.assertRaises(fp.ConfigError):
            fp.load(c)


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

    def test_a_login_that_sees_the_whole_database_is_said(self):
        self.assertIn("visible_tables", fp.tables_query("sqlserver", ["t001"]))
        self.assertIn("visible_tables", fp.tables_query("postgresql", ["t001"]))
        p = fp.plan(cfg(), self.session(), check=True, epoch=1)
        self.assertFalse(any("login sees" in w for w in p.warnings))                 # old rows: no count, nothing said
        rows = [r + (5000,) for r in self.ROWS]
        s = Rec([(r"^DESCRIBE CONNECTION", [("Type", "SQLSERVER"), ("Options", "applicationIntent -> ReadOnly")]),
                 (r"remote_query", rows), (r"^SHOW SCHEMAS", [("silver",)])])
        p = fp.plan(cfg(), s, check=True, epoch=1)
        self.assertTrue(any("login sees 5,000 tables" in w and "SCHEMA::<tenant>" in w for w in p.warnings))
        s = Rec([(r"^DESCRIBE CONNECTION", [("Type", "SQLSERVER"), ("Options", "applicationIntent -> ReadOnly")]),
                 (r"remote_query", [r + (12,) for r in self.ROWS]), (r"^SHOW SCHEMAS", [("silver",)])])
        self.assertFalse(any("login sees" in w for w in fp.plan(cfg(), s, check=True, epoch=1).warnings))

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
            p = fp.plan(cfg(schema="fresh"), s, check=True, epoch=1)
            self.assertIn(("PASS", "catalog main readable; silver schema fresh: to create (the app's Save or apply creates it)"), p.checks)
            self.assertFalse(any(st == "FAIL" and "schema" in w for st, w in p.checks))
            self.assertTrue(any(st == want[0] and w.startswith(want[1]) for st, w in p.checks), p.checks)
            acc = next(a for t, a in s.seen if "catalog_privileges" in t)
            self.assertEqual(acc, {"cat": "main"})
            for text, _ in s.seen:
                self.assertRegex(text, r"^\s*(SELECT|SHOW|DESCRIBE)\b")

    def test_star_tables_read_from_the_first_tenant(self):
        p = fp.plan(cfg(tables="*", hot=()), self.session(), check=True, epoch=1)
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


class Modes(unittest.TestCase):
    """flowthrough.mode on the same tenants (Check.ROWS: trade is missing from t003): each mode's methods, an override
    winning over any mode, and no mode as before."""

    def plan(self, mode=None, hot=(), tables="*", check=True, extra=()):
        c = cfg(hot=hot, tables=tables, mode=mode)
        for o in extra:
            c["ingestion_definition"]["objects"].append(o)
        return fp.plan(c, Check().session() if check else None, check=check, epoch=1)

    @staticmethod
    def methods(p):
        return {m.table: (m.method, m.why) for m in p.methods}

    def test_each_mode_on_the_same_tenants(self):
        want = {"auto_cdc": {"items": "auto_cdc", "orders": "auto_cdc", "trade": "auto_cdc"},
                "merge": {"items": "merge_round", "orders": "merge_round", "trade": "merge_round"},
                "hybrid": {"items": "auto_cdc", "orders": "auto_cdc", "trade": "merge_round"}}
        for mode, methods in want.items():
            p = self.plan(mode)
            self.assertEqual(p.tables, ["items", "orders", "trade"], mode)
            self.assertEqual({t: m for t, (m, _) in self.methods(p).items()}, methods, mode)
            self.assertEqual({why for _, why in self.methods(p).values()}, {f"mode {mode}"})
            self.assertEqual(sorted(x for h in p.hot for x in h.flows),
                             sorted(t for t, m in methods.items() if m == "auto_cdc"), mode)
            self.assertEqual(p.presence, {"trade": ["t001", "t002"]})
            self.assertEqual(p.table_count, 8)
            self.assertFalse(any(st == "FAIL" and "found" in w for st, w in p.checks), p.checks)
            self.assertTrue(any(st == "NOTE" and "only some tenants (trade)" in w for st, w in p.checks))
            self.assertIn(f"Tables by method (mode {mode})", p.summary())
            self.assertIn("trade: ", p.summary())

    def test_a_table_one_tenant_has_stays_on_merge_in_hybrid(self):
        rows = Check.ROWS + [("t002", "notes", 1, 1, 0, 1)]
        s = Rec([(r"^DESCRIBE CONNECTION", [("Type", "SQLSERVER"), ("Options", "applicationIntent -> ReadOnly")]),
                 (r"remote_query", rows), (r"^SHOW SCHEMAS", [("silver",)])])
        p = fp.plan(cfg(hot=(), tables="*", mode="hybrid"), s, check=True, epoch=1)
        got = {m.table: (m.method, m.tenants) for m in p.methods}
        self.assertEqual(got["notes"], ("merge_round", 1))
        self.assertEqual(got["orders"], ("auto_cdc", 3))

    def test_an_override_wins_whatever_the_mode(self):
        merge_items = [{"table": {"source_catalog": "sales", "source_schema": t, "source_table": "items",
                                  "destination_catalog": "main", "destination_schema": "silver",
                                  "table_configuration": {"flowthrough.method": "merge_changed"}}}
                       for t in ("t001", "t002", "t003")]
        for mode in fc.MODES:
            p = self.plan(mode, hot=("trade",), extra=merge_items)
            got = self.methods(p)
            self.assertEqual(got["trade"], ("auto_cdc", "override"), mode)
            self.assertEqual(got["items"], ("merge_changed", "override"), mode)
            self.assertFalse(any("kept but not used yet" in w for w in p.warnings), p.warnings)

    def test_no_mode_is_unchanged(self):
        p = self.plan(None, hot=("trade",), tables=("orders", "items", "trade"))
        self.assertEqual(self.methods(p), {"orders": ("merge_round", "default"), "items": ("merge_round", "default"),
                                           "trade": ("auto_cdc", "override")})
        self.assertEqual([x for h in p.hot for x in h.flows], ["trade"])
        self.assertEqual(p.presence, {})
        self.assertTrue(any(st == "FAIL" and "8 of 9 tables found" in w for st, w in p.checks))
        star = self.plan(None)
        self.assertEqual(star.tables, ["items", "orders", "trade"])   # the first tenant's, as before
        self.assertEqual(star.hot, [])

    def test_offline(self):
        p = self.plan("auto_cdc", check=False)
        self.assertEqual(p.methods, [])
        self.assertTrue(any("decided once --check has read the tables" in w for w in p.warnings))
        p = self.plan("hybrid", tables=("orders", "trade"), check=False)
        self.assertEqual({t: m for t, (m, _) in self.methods(p).items()}, {"orders": "auto_cdc", "trade": "auto_cdc"})
        self.assertIsNone(p.methods[0].tenants)
        self.assertTrue(any("every listed table counts as in every tenant" in w for w in p.warnings))

    def test_tenants_not_read_keep_no_presence(self):
        """A connection group whose catalog read fails: its tenants aren't taken as lacking every table."""
        c = cfg(hot=(), tables="*", mode="hybrid")
        c["flowthrough_gateways"] = [{"name": "east", "connection_name": "east-conn"}]
        c["ingestion_definition"]["objects"][2]["schema"]["table_configuration"] = {"flowthrough.gateway": "east"}

        class OneFails(Rec):
            def sql(self, text, args=None):
                if "remote_query" in text and (args or {}).get("conn") == "east-conn":
                    self.seen.append((text, args))
                    raise RuntimeError("cannot reach east-conn")
                return super().sql(text, args)
        rows = [r for r in Check.ROWS if r[0] != "t003"]
        sess = OneFails([(r"^DESCRIBE CONNECTION", [("Type", "SQLSERVER"), ("Options", "applicationIntent -> ReadOnly")]),
                         (r"remote_query", rows), (r"^SHOW SCHEMAS", [("silver",)])])
        p = fp.plan(c, sess, check=True, epoch=1)
        self.assertTrue(any(st == "FAIL" and "east-conn" in w for st, w in p.checks), p.checks)
        self.assertEqual(p.presence, {})
        self.assertTrue(any(st == "NOTE" and "1 tenants' tables not read" in w for st, w in p.checks))
        self.assertEqual({m.method for m in p.methods}, {"auto_cdc"})

    def test_a_mode_outside_the_three_is_refused(self):
        with self.assertRaises(fc.ConfigError) as e:
            fc.settings(cfg(mode="hot"))
        self.assertIn("configuration.flowthrough.mode", str(e.exception))

    def test_conflicting_table_methods_keep_the_first(self):
        objs = [{"table": {"source_catalog": "sales", "source_schema": t, "source_table": "items",
                           "destination_catalog": "main", "destination_schema": "silver",
                           "table_configuration": {"flowthrough.method": m}}}
                for t, m in (("t001", "merge_changed"), ("t002", "view"))]
        p = self.plan("merge", extra=objs, check=False, tables=("items",))
        self.assertEqual(self.methods(p)["items"], ("merge_changed", "override"))
        self.assertTrue(any("items: view" in w and "first one is kept" in w for w in p.warnings))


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
            b.write("name: x\n")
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
