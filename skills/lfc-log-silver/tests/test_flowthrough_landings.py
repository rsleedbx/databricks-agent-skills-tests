"""Tenants on different routes: flowthrough_gateways entries with their own configuration are landings (one route, one
change log, one silver schema each); the config, the plan's names, jobs and printed landings, and the refusals a landing
adds. The one-route configs are in test_flowthrough_examples (byte-identical to main).

    python3 -m unittest skills/lfc-log-silver/tests/test_flowthrough_landings.py
"""
import copy
import os
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
from test_flowthrough_gateways import Rec, fp_rows  # noqa: E402  (also puts the skills' scripts on sys.path)
from test_flowthrough_plan import BASE, cfg  # noqa: E402

import yaml  # noqa: E402

from lfc_log_silver import flowthrough_config as fc  # noqa: E402
from lfc_log_silver import flowthrough_plan as fp  # noqa: E402

EXAMPLE = os.path.join(HERE, "..", "..", "lfc-flowthrough", "examples", "mixed-landings.yaml")
DZ = {"name": "dz", "connection_name": "dz-conn", "configuration": {
    "flowthrough.transport": "debezium_zerobus", "flowthrough.capture": "cdc",
    "flowthrough.debezium.host": "h", "flowthrough.debezium.port": "1433", "flowthrough.debezium.user": "u",
    "flowthrough.debezium.password_key": "k", "flowthrough.debezium.zerobus.client_id": "c",
    "flowthrough.debezium.zerobus.secret_scope": "s"}}


def mixed(**kw) -> dict:
    """The repo's example (placeholders), with t002 on the dz entry."""
    with open(EXAMPLE) as fh:
        c = yaml.safe_load(fh)
    for k, v in kw.items():
        c[k] = v
    return c


def on(c, tenant, entry):
    for o in c["ingestion_definition"]["objects"]:
        if "schema" in o and o["schema"]["source_schema"] == tenant:
            o["schema"].setdefault("table_configuration", {})["flowthrough.gateway"] = entry
    return c


def errors(c) -> str:
    with self_refused() as e:
        fc.load(c)
    return str(e.exception)


def self_refused():
    return unittest.TestCase().assertRaises(fc.ConfigError)


class Landings(unittest.TestCase):
    def test_the_example_has_two_landings(self):
        s = fc.settings(mixed())
        got = [(L.name, L.route, L.connection, L.capture, L.tenants, L.spec) for L in s.landings]
        self.assertEqual(got, [("gateway", "gateway", "<gateway-connection>", "ct", ["t001"], None),
                               ("dz", "debezium_zerobus", "<debezium-connection>", "cdc", ["t002"], "dz")])
        self.assertEqual(s.route, "gateway")          # Settings.route: the config's own
        self.assertEqual(s.tenants, ["t001", "t002"])
        self.assertEqual(s.databases, {"t001": "<database>", "t002": "<database>"})
        self.assertEqual(s.landings[1].debezium["host"], "<debezium-host>")
        self.assertNotIn("snapshot", s.landings[1].debezium)   # not set: the debezium default applies

    def test_an_entry_without_configuration_is_a_gateway_as_before(self):
        c = cfg(tenants=("t001", "t002"), hot=())
        c["flowthrough_gateways"] = [{"name": "sec1", "connection_name": "x-sec1", "snapshot_read_from": "secondary"}]
        on(c, "t002", "sec1")
        s = fc.settings(c)
        self.assertEqual(len(s.landings), 1)
        self.assertEqual([g.name for g in s.gateways], ["sec1"])

    def test_names_per_landing(self):
        p = fp.plan(mixed(), epoch=7)
        n = fp.names(p)
        self.assertEqual(n["landing_logs"]["gateway"], "`<catalog>`.`_gateway_connection__7`.cdc_log")
        self.assertEqual(n["landing_logs"]["dz"], "`<catalog>`.`_gateway_connection__7`.cdc_log_dz")
        self.assertEqual(n["landing_silvers"], {"gateway": "<schema>__gateway", "dz": "<schema>__dz"})
        self.assertEqual(n["landing_volumes"]["dz"], "/Volumes/<catalog>/_gateway_connection__7/debezium_dz")
        self.assertEqual(n["landing_volumes"]["gateway"], "/Volumes/<catalog>/_gateway_connection__7/debezium")

    def test_jobs_and_schemas(self):
        p = fp.plan(mixed(), epoch=7)
        names = [j["name"] for j in p.jobs]
        self.assertEqual(names, ["_gateway_connection__land_7", "_gateway_connection__dbz_dz_7",
                                 "_gateway_connection__silver_7"])
        self.assertIn("`<catalog>`.`<schema>__gateway`", p.schemas)
        self.assertIn("`<catalog>`.`<schema>__dz`", p.schemas)
        self.assertIn("`<catalog>`.`<schema>`", p.schemas)
        self.assertEqual([g.name for g in p.gateways], ["_gateway_connection__gw_7"])   # the dz landing has none
        dz = next(j for j in p.jobs if j["name"].endswith("dbz_dz_7"))
        self.assertIn("pushing t002 through Zerobus into `<catalog>`.`_gateway_connection__7`.cdc_log_dz", dz["does"])   # its tenants only
        self.assertNotIn("every tenant", dz["does"])

    def test_printed_landings(self):
        text = fp.plan(mixed(), epoch=7).summary()
        for want in ("Transport: gateway, debezium_zerobus", "Landings (2): each its own change log and silver schema",
                     "gateway (the config's own): route gateway on <gateway-connection>, capture ct",
                     "dz (flowthrough_gateways entry): route debezium_zerobus on <debezium-connection>, capture cdc, "
                     "snapshot debezium; 1 tenant(s) (t002)",
                     "change log `<catalog>`.`_gateway_connection__7`.cdc_log_dz; silver `<catalog>`.`<schema>__dz`",
                     "union views in `<catalog>`.`<schema>`",
                     "FlowThrough rounds into `<catalog>`.`<schema>__gateway`, `<catalog>`.`<schema>__dz`"):
            self.assertIn(want, text)

    def test_connections_and_grants(self):
        p = fp.plan(mixed(), epoch=1)
        groups = fp.connection_groups(p.settings)
        self.assertEqual(groups, [("<gateway-connection>", "primary", ["t001"]), ("<debezium-connection>", "primary", ["t002"])])
        uc = [g for w, g in p.grants if g.startswith("USE CONNECTION")]
        self.assertEqual(uc, ["USE CONNECTION on <gateway-connection> (1 tenants)", "USE CONNECTION on <debezium-connection> (1 tenants)"])
        self.assertTrue(any("ON SCHEMA::[t001]" in g and "VIEW CHANGE TRACKING" in g for _, g in p.grants))
        self.assertTrue(any("ON SCHEMA::[t002]" in g and "VIEW CHANGE TRACKING" not in g for _, g in p.grants))
        self.assertIn("secret scope <secret-scope> holds the Zerobus service principal's secret under zb-client-secret, and the "
                      "principal can write the change log (dz)", p.prerequisites)

    def test_each_landings_catalog_reads_its_own(self):
        c = mixed()
        c["ingestion_definition"]["objects"][1]["schema"]["source_catalog"] = "<other-database>"
        s = fc.settings(c)
        self.assertEqual(s.databases["t002"], "<other-database>")
        self.assertEqual(s.landings[1].database, "<other-database>")
        self.assertEqual(s.database, "<database>")   # the first tenant's, as before
        self.assertIn("Tenants: 2 in <database>, <other-database> x", fp.plan(c, epoch=1).summary())

    def test_check_reads_each_tenants_catalog(self):
        c = mixed()
        c["ingestion_definition"]["objects"][1]["schema"]["source_catalog"] = "<other-database>"

        class S(Rec):
            def sql(self, text, args=None):
                self.seen.append((text, args))
                if text.startswith("DESCRIBE CONNECTION"):
                    return fp_rows([("Type", "SQLSERVER"), ("Options", "")])
                if text.startswith("SHOW SCHEMAS"):
                    return fp_rows([("silver",)])
                return fp_rows([])

        s = S([])
        fp.plan(c, s, check=True, epoch=1)
        dbs = {a["conn"]: a["db"] for t, a in s.seen if "remote_query" in t}
        self.assertEqual(dbs, {"<gateway-connection>": "<database>", "<debezium-connection>": "<other-database>"})


class Refusals(unittest.TestCase):
    def test_a_key_the_landing_may_not_carry_names_the_allowed_ones(self):
        c = mixed()
        c["flowthrough_gateways"][0]["configuration"]["flowthrough.round_minutes"] = "5"
        msg = errors(c)
        self.assertIn("flowthrough_gateways.0.configuration.flowthrough.round_minutes: not a per-landing key", msg)
        self.assertIn("allowed: flowthrough.transport, flowthrough.capture, flowthrough.snapshot.reader, "
                      "flowthrough.debezium.*", msg)

    def test_the_debezium_keys_are_checked_per_landing(self):
        c = mixed()
        del c["flowthrough_gateways"][0]["configuration"]["flowthrough.debezium.password_key"]
        self.assertIn("flowthrough_gateways.0: configuration.flowthrough.debezium.password_key: required without cluster",
                      errors(c))

    def test_debezium_keys_need_the_debezium_route(self):
        c = mixed()
        c["flowthrough_gateways"][0]["configuration"]["flowthrough.transport"] = "gateway"
        self.assertIn("flowthrough_gateways.0.configuration: flowthrough.debezium.* needs transport debezium_zerobus",
                      errors(c))

    def test_a_crdb_landing_is_refused(self):
        c = mixed()
        c["flowthrough_gateways"][0]["configuration"]["flowthrough.transport"] = "crdb_changefeed"
        self.assertIn("flowthrough.transport: a landing of its own is one of gateway, integrated_cdc, debezium_zerobus",
                      errors(c))

    def test_a_landing_with_no_tenants_is_refused(self):
        c = mixed()
        on(c, "t002", None)
        c["ingestion_definition"]["objects"][1]["schema"]["table_configuration"] = {}
        self.assertIn("flowthrough_gateways.0: a landing with no tenants (dz: no schema object names it)", errors(c))

    def test_the_own_landing_with_no_tenants_is_refused(self):
        c = mixed()
        on(c, "t001", "dz")
        msg = errors(c)
        self.assertIn("the config's own landing (gateway) has no tenants", msg)

    def test_two_landings_on_one_route_and_connection_are_one(self):
        c = mixed()
        c["flowthrough_gateways"][0]["configuration"] = {"flowthrough.transport": "gateway", "flowthrough.capture": "cdc"}
        c["flowthrough_gateways"][0]["connection_name"] = "<gateway-connection>"
        self.assertIn("are both gateway on <gateway-connection>: that's one landing", errors(c))

    def test_hot_tier_with_more_than_one_landing_is_refused(self):
        c = mixed()
        for mode in ("auto_cdc", "hybrid"):
            c["configuration"]["flowthrough.mode"] = mode
            self.assertIn(f"configuration.flowthrough.mode {mode}: hot (AUTO CDC) tables and hybrid rounds with more than "
                          "one landing are refused", errors(c))
        c["configuration"]["flowthrough.mode"] = "merge"
        c["ingestion_definition"]["objects"].append({"table": {
            "source_catalog": "<database>", "source_schema": "t001", "source_table": "trade",
            "destination_catalog": "<catalog>", "destination_schema": "<schema>", "destination_table": "trade",
            "table_configuration": {"trigger_interval": "5s", "flowthrough.method": "auto_cdc"}}})
        self.assertIn("a hot (AUTO CDC) table with more than one landing is refused", errors(c))

    def test_a_route_name_is_not_a_landing_name(self):
        c = mixed()
        c["flowthrough_gateways"][0]["name"] = "gateway"
        on(c, "t002", "gateway")
        self.assertIn("flowthrough_gateways.0.name: gateway is a route's name", errors(c))

    def test_transport_and_capture_combinations_stay_refused_per_landing(self):
        c = mixed()
        c["flowthrough_gateways"][0]["configuration"]["flowthrough.capture"] = "xyz"
        self.assertIn("flowthrough_gateways.0.configuration.flowthrough.capture", errors(c))
        c = cfg(transport="crdb_changefeed")
        c["flowthrough_gateways"] = [{"name": "sec1", "connection_name": "c"}]
        on(c, "t001", "sec1")
        self.assertIn("need transport gateway or integrated_cdc (got crdb_changefeed)", errors(c))


BZ = {"name": "bz", "connection_name": "<bronze-connection>", "configuration": {
    "flowthrough.transport": "lfc_bronze", "flowthrough.bronze.catalog": "<bronze-catalog>"}}


def bronze(**keys) -> dict:
    """The mixed example with t002 on an lfc_bronze landing (bz) in place of Debezium: keys added to its configuration."""
    c = mixed()
    c["flowthrough_gateways"] = [{**BZ, "configuration": {**BZ["configuration"], **keys}}]
    return on(c, "t002", "bz")


class BronzeLanding(unittest.TestCase):
    def test_the_landing_reads_its_bronze_settings_with_defaults(self):
        s = fc.settings(bronze())
        L = s.landings[1]
        self.assertEqual((L.name, L.route, L.tenants, L.capture), ("bz", "lfc_bronze", ["t002"], None))
        self.assertEqual(L.bronze, {"catalog": "<bronze-catalog>", "schema": "{tenant}_bronze", "pipelines": "existing",
                                    "continuous": True})
        self.assertEqual(s.landings[0].bronze, {})

    def test_schema_pattern_and_continuous_false_are_read(self):
        s = fc.settings(bronze(**{"flowthrough.bronze.schema": "b_{tenant}", "flowthrough.bronze.continuous": "false"}))
        self.assertEqual((s.landings[1].bronze["schema"], s.landings[1].bronze["continuous"]), ("b_{tenant}", False))

    def test_the_catalog_is_required(self):
        c = bronze()
        del c["flowthrough_gateways"][0]["configuration"]["flowthrough.bronze.catalog"]
        self.assertIn("flowthrough_gateways.0: configuration.flowthrough.bronze.catalog: required for transport lfc_bronze",
                      errors(c))

    def test_the_schema_pattern_needs_the_tenant_placeholder(self):
        self.assertIn("flowthrough.bronze.schema: a pattern with {tenant}",
                      errors(bronze(**{"flowthrough.bronze.schema": "bronze_schema"})))

    def test_make_and_existing_are_the_pipelines_modes(self):
        self.assertEqual(bronze(**{"flowthrough.bronze.catalog": "c", "flowthrough.bronze.pipelines": "make"})["pipelines"], "make")
        self.assertIn("flowthrough.bronze.pipelines: existing or make", errors(bronze(**{"flowthrough.bronze.pipelines": "pull"})))

    def test_an_scd2_bronze_tenant_is_accepted_on_the_version_bound_like_a_gateway_landing(self):
        # history on the version bound (#379) takes a bronze landing's log as it takes a gateway's: no refusal here
        c = bronze()
        for o in c["ingestion_definition"]["objects"]:   # every tenant shares one scd_type (they share silver tables)
            if "schema" in o:
                o["schema"].setdefault("table_configuration", {})["scd_type"] = "SCD_TYPE_2"
        fc.load(c)   # no refusal
        self.assertTrue(fc.settings(c).history)

    def test_the_plan_says_a_bronze_scd2_history_keeps_one_version_per_commit(self):
        c = bronze()
        for o in c["ingestion_definition"]["objects"]:
            if "schema" in o:
                o["schema"].setdefault("table_configuration", {})["scd_type"] = "SCD_TYPE_2"
        text = fp.plan(c, epoch=1).summary()
        self.assertIn("SCD type 2 history keeps one version per key per LFC commit (changes in between within one "
                      "commit aren't kept; the gateway and Debezium routes keep every change)", text)
        self.assertNotIn("SCD type 2", fp.plan(bronze(), epoch=1).summary())

    def test_hybrid_and_auto_cdc_with_a_bronze_landing_are_refused_as_any_multi_landing(self):
        for mode in ("auto_cdc", "hybrid"):
            c = bronze()
            c["configuration"]["flowthrough.mode"] = mode
            self.assertIn(f"configuration.flowthrough.mode {mode}: hot (AUTO CDC) tables and hybrid rounds with more than one "
                          "landing are refused", errors(c))

    def test_a_bronze_key_on_the_config_or_another_route_is_refused(self):
        c = mixed()   # the config's own transport is gateway: the bronze keys need lfc_bronze
        c["configuration"]["flowthrough.bronze.catalog"] = "<bronze-catalog>"
        self.assertIn("configuration.flowthrough.bronze.catalog: needs transport lfc_bronze", errors(c))
        c = mixed()
        c["flowthrough_gateways"][0]["configuration"]["flowthrough.bronze.catalog"] = "<bronze-catalog>"
        self.assertIn("flowthrough_gateways.0.configuration: flowthrough.bronze.* needs transport lfc_bronze (got "
                      "debezium_zerobus)", errors(c))

    def test_lfc_bronze_as_the_config_own_transport_is_its_landing(self):
        # the config's own landing on lfc_bronze: its bronze keys at the top level, no capture, no cdc_log of its own name
        c = cfg(tenants=("t016", "t017"), tables=("account",), hot=(), transport="lfc_bronze",
                bronze__catalog="<bronze-catalog>")
        c["configuration"].pop("flowthrough.capture", None)
        s = fc.settings(c)
        self.assertEqual((s.route, s.capture), ("lfc_bronze", None))
        own = s.landings[0]
        self.assertEqual((own.route, own.spec, own.capture), ("lfc_bronze", None, None))
        self.assertEqual(own.bronze["catalog"], "<bronze-catalog>")
        self.assertEqual(own.tenants, ["t016", "t017"])

    def test_the_config_own_bronze_landing_has_no_capture_and_its_settings_are_checked(self):
        c = cfg(tenants=("t016",), tables=("account",), hot=(), transport="lfc_bronze")
        c["configuration"].pop("flowthrough.capture", None)
        self.assertIn("flowthrough.bronze.catalog: required for transport lfc_bronze", errors(c))
        c["configuration"]["flowthrough.capture"] = "cdc"
        self.assertIn("configuration.flowthrough.capture: lfc_bronze reads the bronze tables' change data feed", errors(c))

    def test_a_bronze_landing_takes_no_capture(self):
        self.assertIn("flowthrough_gateways.0.configuration.flowthrough.capture: lfc_bronze reads the bronze tables' change "
                      "data feed", errors(bronze(**{"flowthrough.capture": "cdc"})))

    def test_lfc_bronze_is_a_route_name_not_a_landing_name(self):
        c = bronze()
        c["flowthrough_gateways"][0]["name"] = "lfc_bronze"
        self.assertIn("flowthrough_gateways.0.name: lfc_bronze is a route's name", errors(c))

    def test_the_plan_says_what_the_bronze_landing_reads(self):
        p = fp.plan(bronze(), epoch=1)
        text = p.summary()
        self.assertIn("Transport: gateway, lfc_bronze", text)
        self.assertIn("bz (flowthrough_gateways entry): route lfc_bronze on <bronze-connection>, bronze <bronze-catalog>."
                      "{tenant}_bronze, pipelines existing, continuous; reads each tenant's bronze change data feed", text)
        self.assertIn("cdc_log_bz; silver", text)
        land = [j for j in p.jobs if "bz" in j["name"]]   # its one land job: the tenants' bronze feeds into its log
        self.assertEqual([j["name"] for j in land], ["_gateway_connection__land_bz_1"])
        self.assertIn("land each tenant's bronze change data feed", land[0]["does"])


class Settings(unittest.TestCase):
    def test_with_source_type_fills_each_landings_capture(self):
        c = mixed()
        c["ingestion_definition"].pop("source_type")
        c["configuration"].pop("flowthrough.capture")
        c["flowthrough_gateways"][0]["configuration"].pop("flowthrough.capture")
        s = fc.settings(c)
        self.assertIsNone(s.landings[0].capture)
        s.with_source_type("SQLSERVER")
        self.assertEqual([L.capture for L in s.landings], ["ct", "ct"])

    def test_the_example_loads(self):
        fc.load(mixed())
        self.assertEqual(fc.load(copy.deepcopy(BASE))["name"], BASE["name"])


if __name__ == "__main__":
    unittest.main()
