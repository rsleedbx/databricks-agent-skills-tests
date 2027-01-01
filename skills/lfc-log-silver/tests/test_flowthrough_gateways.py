"""flowthrough_gateways and flowthrough.gateway: gateways of their own, each on its connection, in the config, the
plan (split, names, checks, grants) and apply's record; flowthrough_test validated, ignored by production."""
import copy
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
from test_flowthrough_plan import BASE, Rec, cfg  # noqa: E402  (also puts the skills' scripts on sys.path)

from lfc_log_silver import flowthrough_config as fc  # noqa: E402
from lfc_log_silver import flowthrough_plan as fp  # noqa: E402

SECONDARY = {"name": "sec1", "connection_name": "janedoe-sales-sec1", "snapshot_read_from": "secondary"}


def with_gateways(tenants_on: dict, gateways=(SECONDARY,), base=None, **kw):
    """BASE (or cfg(**kw)) with flowthrough_gateways and flowthrough.gateway on the named tenants."""
    c = copy.deepcopy(base or (cfg(**kw) if kw else BASE))
    c["flowthrough_gateways"] = [dict(g) for g in gateways]
    for o in c["ingestion_definition"]["objects"]:
        if "schema" in o and o["schema"]["source_schema"] in tenants_on:
            o["schema"].setdefault("table_configuration", {})["flowthrough.gateway"] = tenants_on[o["schema"]["source_schema"]]
    return c


class Config(unittest.TestCase):
    def test_absent_changes_nothing(self):
        s = fc.settings(BASE)
        self.assertEqual(s.gateways, [])
        self.assertIsNone(s.test)
        self.assertEqual(fp.connection_groups(s), [("janedoe-sales", "secondary", ["t001", "t002", "t003"])])

    def test_tenants_on_a_named_gateway(self):
        s = fc.settings(with_gateways({"t002": "sec1", "t003": "sec1"}))
        self.assertEqual([(g.name, g.connection, g.read_from, g.tenants) for g in s.gateways],
                         [("sec1", "janedoe-sales-sec1", "secondary", ["t002", "t003"])])
        self.assertEqual(fp.connection_groups(s), [("janedoe-sales", "secondary", ["t001"]),
                                                   ("janedoe-sales-sec1", "secondary", ["t002", "t003"])])
        self.assertNotIn("flowthrough.gateway", " ".join(s.unused))

    def test_read_from_defaults_to_the_configs(self):
        g = {"name": "p2", "connection_name": "janedoe-sales-p2"}
        s = fc.settings(with_gateways({"t001": "p2"}, gateways=(g,)))
        self.assertEqual(s.gateways[0].read_from, "secondary")   # cfg's flowthrough.snapshot.read_from

    def errors(self, c):
        with self.assertRaises(fc.ConfigError) as e:
            fc.load(c)
        return str(e.exception)

    def test_unknown_gateway(self):
        self.assertIn("flowthrough.gateway: nope is not in flowthrough_gateways", self.errors(with_gateways({"t001": "nope"})))

    def test_name_once(self):
        self.assertIn("a gateway name once; more than one sec1",
                      self.errors(with_gateways({"t001": "sec1"}, gateways=(SECONDARY, SECONDARY))))

    def test_only_on_schema_objects(self):
        c = with_gateways({})
        c["ingestion_definition"]["table_configuration"]["flowthrough.gateway"] = "sec1"
        self.assertIn("set it on schema objects", self.errors(c))
        c = with_gateways({})
        t = next(o["table"] for o in c["ingestion_definition"]["objects"] if "table" in o)
        t["table_configuration"]["flowthrough.gateway"] = "sec1"
        self.assertIn("set it on the tenant's schema object", self.errors(c))

    def test_only_on_a_staged_route(self):
        c = with_gateways({"t001": "sec1"}, base=cfg(transport="crdb_changefeed"))
        self.assertIn("need transport gateway or integrated_cdc (got crdb_changefeed)", self.errors(c))

    def test_shape_is_checked(self):
        c = with_gateways({}, gateways=({"name": "x", "connection_name": "c", "snapshot_read_from": "replica"},))
        self.assertIn("flowthrough_gateways.0.snapshot_read_from", self.errors(c))


class Plan(unittest.TestCase):
    def test_split_and_names(self):
        tenants = [f"t{i:03}" for i in range(1, 9)]
        on = {t: "sec1" for t in tenants[4:]}
        g = dict(SECONDARY, tables_per_gateway=6)   # 2 tenants of 3 tables a gateway
        p = fp.plan(with_gateways(on, gateways=(g,), tenants=tenants, hot=()), epoch=7)
        got = [(x.name, x.connection, x.read_from, x.tenants) for x in p.gateways]
        self.assertEqual(got[0], ("janedoe_sales_gw_7", "janedoe-sales", "secondary", tenants[:4]))
        self.assertEqual(got[1:], [("janedoe_sales_gw_sec11_7", "janedoe-sales-sec1", "secondary", tenants[4:6]),
                                   ("janedoe_sales_gw_sec12_7", "janedoe-sales-sec1", "secondary", tenants[6:])])
        self.assertIn("gateway janedoe_sales_gw_sec11_7 on janedoe-sales-sec1", p.summary())

    def test_one_named_gateway_takes_its_plain_name(self):
        p = fp.plan(with_gateways({t: "sec1" for t in ("t001", "t002", "t003")}), epoch=5)
        self.assertEqual([(x.name, x.connection) for x in p.gateways], [("janedoe_sales_gw_sec1_5", "janedoe-sales-sec1")])

    def test_grants_a_connection(self):
        p = fp.plan(with_gateways({"t003": "sec1"}), epoch=1)
        uc = [g for w, g in p.grants if w == "Unity Catalog" and g.startswith("USE CONNECTION")]
        self.assertEqual(uc, ["USE CONNECTION on janedoe-sales (2 tenants)", "USE CONNECTION on janedoe-sales-sec1 (1 tenants)"])

    def test_secondary_prerequisite_names_each_connection(self):
        g = {"name": "p2", "connection_name": "janedoe-sales-p2", "snapshot_read_from": "primary"}
        c = with_gateways({"t003": "p2"}, gateways=(g, SECONDARY))
        c["configuration"]["flowthrough.snapshot.read_from"] = "primary"
        p = fp.plan(c, epoch=1)
        pre = [x for x in p.prerequisites if "secondary" in x]
        self.assertEqual(len(pre), 1)
        self.assertIn("on the connection (janedoe-sales-sec1)", pre[0])
        c["configuration"]["flowthrough.snapshot.reader"] = "gateway"
        self.assertTrue(any("ignores applicationIntent" in w for w in fp.plan(c, epoch=1).warnings))
        c = with_gateways({"t003": "p2"}, gateways=(g,))
        c["configuration"]["flowthrough.snapshot.read_from"] = "primary"
        self.assertFalse([x for x in fp.plan(c, epoch=1).prerequisites if "secondary" in x])

    def test_check_reads_each_connection(self):
        rows = {"janedoe-sales": [("t001", t, 1, 1, 0, 1) for t in ("orders", "items", "trade")] +
                                 [("t002", t, 1, 1, 0, 1) for t in ("orders", "items", "trade")],
                "janedoe-sales-sec1": [("t003", t, 1, 1, 0, 1) for t in ("orders", "items")]}

        class S(Rec):
            def sql(self, text, args=None):
                self.seen.append((text, args))
                if text.startswith("DESCRIBE CONNECTION"):
                    opts = "applicationIntent -> ReadOnly" if "sec1" in text or "sales`" in text else ""
                    return fp_rows([("Type", "SQLSERVER"), ("Options", opts)])
                if "remote_query" in text:
                    return fp_rows(rows[args["conn"]])
                if text.startswith("SHOW SCHEMAS"):
                    return fp_rows([("silver",)])
                return fp_rows([])

        s = S([])
        p = fp.plan(with_gateways({"t003": "sec1"}), s, check=True, epoch=1)
        conns = [a["conn"] for t, a in s.seen if "remote_query" in t]
        self.assertEqual(conns, ["janedoe-sales", "janedoe-sales-sec1"])
        q2 = next(a["q"] for t, a in s.seen if "remote_query" in t and a["conn"] == "janedoe-sales-sec1")
        self.assertIn("'t003'", q2)
        self.assertNotIn("'t001'", q2)
        got = {w: st for st, w in p.checks}
        self.assertEqual(got["connection janedoe-sales-sec1 exists"], "PASS")
        self.assertEqual(got["connection janedoe-sales-sec1 type SQLSERVER (want SQLSERVER)"], "PASS")
        self.assertTrue(any(st == "FAIL" and "8 of 9 tables found" in w and "t003.trade" in w for st, w in p.checks))
        for text, _ in s.seen:
            self.assertRegex(text, r"^\s*(SELECT|SHOW|DESCRIBE)\b")

    def test_a_missing_connection_fails_its_check(self):
        class S(Rec):
            def sql(self, text, args=None):
                self.seen.append((text, args))
                if text.startswith("DESCRIBE CONNECTION") and "sec1" in text:
                    raise RuntimeError("CONNECTION_NOT_FOUND: janedoe-sales-sec1")
                if text.startswith("DESCRIBE CONNECTION"):
                    return fp_rows([("Type", "SQLSERVER"), ("Options", "applicationIntent -> ReadOnly")])
                if "remote_query" in text:
                    return fp_rows([(t, x, 1, 1, 0, 1) for t in ("t001", "t002") for x in ("orders", "items", "trade")])
                return fp_rows([("silver",)])

        p = fp.plan(with_gateways({"t003": "sec1"}), S([]), check=True, epoch=1)
        self.assertTrue(any(st == "FAIL" and w.startswith("connection janedoe-sales-sec1: CONNECTION_NOT_FOUND")
                            for st, w in p.checks), p.checks)


def fp_rows(rows):
    from test_flowthrough_plan import R
    return R(rows)


class Apply(unittest.TestCase):
    def test_record_carries_each_connection(self):
        sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-flowthrough", "scripts"))
        try:
            from lfc_flowthrough import deploy as dp
        except ImportError as e:
            self.skipTest(f"lfc_flowthrough not importable here: {e}")
        p = fp.plan(with_gateways({"t003": "sec1"}), epoch=1)
        d = dp.record_of(p)
        self.assertEqual([(g["name"], g["connection"], g["tenants"]) for g in d["gateways"]],
                         [("janedoe_sales_gw_1", "janedoe-sales", ["t001", "t002"]),
                          ("janedoe_sales_gw_sec1_1", "janedoe-sales-sec1", ["t003"])])


TEST = {"source": "synth", "synth": {"shape": "tpce-tenant-60t-small", "master": "main.lfc_synth_masters",
                                    "tenants": 500, "gateways": 2},
        "warehouse": [{"size": "2xs"}, {"size": "xs"}, {"size": "s"}], "rounds": 4}


class TestSection(unittest.TestCase):
    def test_kept_and_ignored_by_production(self):
        c = copy.deepcopy(BASE)
        c["flowthrough_test"] = TEST
        s = fc.settings(c)
        self.assertEqual(s.test["warehouse"][1], {"size": "xs"})
        self.assertEqual(fp.plan(c, epoch=1).summary(), fp.plan(BASE, epoch=1).summary())

    def test_validated(self):
        for bad, msg in (({"source": "synth"}, "flowthrough_test.synth: required for source synth"),
                         ({"source": "connection", "synth": TEST["synth"]}, "flowthrough_test.synth: only for source synth"),
                         ({**TEST, "warehouse": {"size": "huge"}}, "flowthrough_test.warehouse"),
                         ({**TEST, "rounds": 1}, "flowthrough_test.rounds")):
            c = copy.deepcopy(BASE)
            c["flowthrough_test"] = bad
            with self.assertRaises(fc.ConfigError) as e:
                fc.load(c)
            self.assertIn(msg, str(e.exception))


if __name__ == "__main__":
    unittest.main()
