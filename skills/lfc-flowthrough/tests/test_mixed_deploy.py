"""Tenants on different routes (the mixed example: t001 through the gateway, t002 through Debezium + Zerobus): the record's
landings, apply's and remove's objects per landing, the jobs (one land job for the gateway landing, one silver job), the
silver job's one applier call over both landings, the snapshot wait and member labels per landing, the Debezium hold.
Offline: fake sessions and APIs, nothing created.

    python3 -m unittest discover -s skills/lfc-flowthrough/tests -p 'test_mixed*.py'
"""
import json
import os
import sys
import unittest
from unittest import mock

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))   # this checkout's packages, before any installed copy
from lfc_flowthrough import skill_paths as skills  # noqa: E402

skills.add()
from lfc_flowthrough import deploy as dp  # noqa: E402
from lfc_flowthrough import dbz_landing, job, rounds  # noqa: E402
from lfc_log_silver import flowthrough_plan as fp  # noqa: E402

from test_deploy import Recorder  # noqa: E402

EXAMPLE = os.path.join(HERE, "..", "examples", "mixed-landings.yaml")
EPOCH = 1000


def mixed_plan():
    with open(EXAMPLE) as fh:
        return fp.plan(fh.read(), epoch=EPOCH)


def mixed_record() -> dict:
    return dp.record_of(mixed_plan())


class Record(unittest.TestCase):
    def test_landings_list_the_config_own_first_then_each_entry(self):
        d = mixed_record()
        names = [x["name"] for x in d["landings"]]
        self.assertEqual(names, ["gateway", "dz"])
        g, z = d["landings"]
        self.assertEqual((g["route"], g["log"], g["silver"]), ("gateway", "`<catalog>`.`_gateway_connection__1000`.cdc_log",
                                                               "`<catalog>`.`<schema>__gateway`"))
        self.assertIsNone(g["debezium"])
        self.assertEqual(g["gateways"], ["_gateway_connection__gw_1000"])
        self.assertEqual((z["route"], z["log"]), ("debezium_zerobus", "`<catalog>`.`_gateway_connection__1000`.cdc_log_dz"))
        self.assertEqual(z["debezium"]["zerobus.secret_scope"], "<secret-scope>")
        self.assertEqual(z["gateways"], [])
        self.assertEqual([t["tenant"] for t in z["tenants"]], ["t002"])

    def test_the_top_level_keeps_the_own_landings_meaning(self):
        d = mixed_record()
        self.assertEqual((d["route"], d["log"]), ("gateway", "`<catalog>`.`_gateway_connection__1000`.cdc_log"))
        self.assertEqual([t["tenant"] for t in d["tenants"]], ["t001"])
        self.assertEqual(d["silver"], "<schema>")

    def test_a_tenants_member_label_is_its_landings_database(self):
        d = mixed_record()
        d["landings"][1]["database"] = "otherdb"
        d["landings"][1]["tenants"][0]["database"] = "otherdb"
        d["landings"][1]["tenants"][0]["label"] = "otherdb.t002"
        z = rounds.landing_view(d, "dz")
        self.assertEqual(rounds.member(z, "t002"), "otherdb.t002")
        self.assertEqual(rounds.member(rounds.landing_view(d, "gateway"), "t001"), "<database>.t001")
        self.assertEqual(dbz_landing.member_of(z, "<database>.t002"), "otherdb.t002")


class Views(unittest.TestCase):
    def test_a_landing_view_holds_only_its_tenants_gateways_log_and_volume(self):
        d = mixed_record()
        g, z = rounds.landing_view(d, "gateway"), rounds.landing_view(d, "dz")
        self.assertEqual([t["tenant"] for t in rounds.tenants_of(g)], ["t001"])
        self.assertEqual([t["tenant"] for t in rounds.tenants_of(z)], ["t002"])
        self.assertEqual([x["name"] for x in z["gateways"]], [])
        self.assertEqual(z["volume"], "/Volumes/<catalog>/_gateway_connection__1000/debezium_dz")
        self.assertEqual(z["route"], "debezium_zerobus")
        self.assertEqual(rounds.pairs(z, [r["tenant"] for r in rounds.tenants_of(z)]), [("t002", "trade"), ("t002", "settlement")])

    def test_one_landing_record_is_its_own_view(self):
        d = dp.record_of(fp.plan(_one_landing(), epoch=EPOCH))
        self.assertIs(rounds.landing_view(d, None), d)


def _one_landing():
    from test_deploy import v1
    return v1()


class Refusals(unittest.TestCase):
    def test_hot_tables_with_more_than_one_landing_are_refused_at_apply(self):
        p = mixed_plan()
        self.assertEqual(dp.refusals(p), [])
        p.hot = [fp.Pipeline("hp", ["trade"])]
        self.assertTrue(any("hot tables" in w and "more than one landing" in w for w in dp.refusals(p)))


class Bronze(unittest.TestCase):
    def test_an_lfc_bronze_landing_beside_another_is_refused_at_apply(self):
        with open(EXAMPLE) as fh:
            c = yaml.safe_load(fh)
        c["flowthrough_gateways"][0] = {"name": "dz", "connection_name": "<bronze-connection>", "configuration": {
            "flowthrough.transport": "lfc_bronze", "flowthrough.bronze.catalog": "<bronze-catalog>"}}
        p = fp.plan(c, epoch=EPOCH)
        self.assertEqual(dp.refusals(p), ["lfc_bronze with more than one landing: not in this cut (a bronze landing is "
                                          "the config's own)"])

    def test_the_config_own_bronze_landing_has_no_refusal_and_one_land_and_one_silver_job(self):
        with open(EXAMPLE) as fh:
            c = yaml.safe_load(fh)
        c.pop("flowthrough_gateways", None)
        for o in c["ingestion_definition"]["objects"]:   # each table's entry names a gateway of the config's own: none here
            (o.get("schema") or {}).get("table_configuration", {}).pop("flowthrough.gateway", None)
        c["configuration"] = {**c["configuration"], "flowthrough.transport": "lfc_bronze",
                              "flowthrough.bronze.catalog": "<bronze-catalog>"}
        c["configuration"].pop("flowthrough.capture", None)
        p = fp.plan(c, epoch=EPOCH)
        self.assertEqual(dp.refusals(p), [])
        self.assertEqual([what for what, _, _ in dp.job_plan(p)], ["land", "silver"])
        self.assertEqual(p.settings.landings[0].route, "lfc_bronze")
        self.assertEqual(dp.record_of(p)["bronze"]["catalog"], "<bronze-catalog>")


class BronzeMake(unittest.TestCase):
    def test_pipelines_make_stages_in_the_deployment_staging_schema_apply_makes(self):
        with open(EXAMPLE) as fh:
            c = yaml.safe_load(fh)
        c.pop("flowthrough_gateways", None)
        for o in c["ingestion_definition"]["objects"]:
            (o.get("schema") or {}).get("table_configuration", {}).pop("flowthrough.gateway", None)
        c["configuration"] = {**c["configuration"], "flowthrough.transport": "lfc_bronze",
                              "flowthrough.bronze.catalog": "<bronze-catalog>",
                              "flowthrough.bronze.pipelines": "make"}
        c["configuration"].pop("flowthrough.capture", None)
        p = fp.plan(c, epoch=EPOCH)
        staging = [x for x in p.schemas if "_staging" in x]
        self.assertEqual(len(staging), 1)
        self.assertIn(staging[0].split(".")[-1].strip("`"), dp.schemas_of(p))   # schemas_of is unquoted: apply makes it
        self.assertEqual(dp.refusals(p), [])

    def test_the_harness_plan_text_shows_the_bronze_landing_and_its_pipelines(self):
        from lfc_flowthrough import harness
        with open(EXAMPLE) as fh:
            c = yaml.safe_load(fh)
        c.pop("flowthrough_gateways", None)
        for o in c["ingestion_definition"]["objects"]:
            (o.get("schema") or {}).get("table_configuration", {}).pop("flowthrough.gateway", None)
        c["configuration"] = {**c["configuration"], "flowthrough.transport": "lfc_bronze",
                              "flowthrough.bronze.catalog": "<bronze-catalog>",
                              "flowthrough.bronze.pipelines": "make"}
        c["configuration"].pop("flowthrough.capture", None)
        p = fp.plan(c, epoch=EPOCH)
        text = harness.connection_plan_text(p.settings, {"rounds": 3}, p, "")
        self.assertIn("apply makes (run --yes):", text)
        self.assertIn("bronze <bronze-catalog>.{tenant}_bronze", text)
        self.assertIn("pipelines make", text)
        self.assertIn("apply makes, per source connection", text)

    def test_pipelines_make_with_continuous_false_is_refused_at_apply(self):
        with open(EXAMPLE) as fh:
            c = yaml.safe_load(fh)
        c.pop("flowthrough_gateways", None)
        for o in c["ingestion_definition"]["objects"]:
            (o.get("schema") or {}).get("table_configuration", {}).pop("flowthrough.gateway", None)
        c["configuration"] = {**c["configuration"], "flowthrough.transport": "lfc_bronze",
                              "flowthrough.bronze.catalog": "<bronze-catalog>",
                              "flowthrough.bronze.pipelines": "make", "flowthrough.bronze.continuous": "false"}
        c["configuration"].pop("flowthrough.capture", None)
        p = fp.plan(c, epoch=EPOCH)
        self.assertEqual(dp.refusals(p), ["lfc_bronze pipelines make with continuous false: not in this cut (a triggered "
                                          "ingestion is never scheduled here; use continuous true, or pipelines existing)"])


class Jobs(unittest.TestCase):
    def test_one_land_job_for_the_gateway_landing_and_one_silver_job(self):
        p = mixed_plan()
        got = dp.job_plan(p)
        self.assertEqual(got, [("land", "_gateway_connection__land_1000", "gateway"),
                               ("silver", "_gateway_connection__silver_1000", None)])
        s = dp.job_settings(p, "land", "/Workspace/c", False, landing="gateway")
        params = s["tasks"][0]["spark_python_task"]["parameters"]
        self.assertEqual(params[:4], ["--what", "land", "--landing", "gateway"])
        self.assertNotIn("--landing", dp.job_settings(p, "silver", "/Workspace/c", False)["tasks"][0]["spark_python_task"]["parameters"])

    def test_one_landing_job_has_no_landing_parameter(self):
        from test_deploy import v1
        p = fp.plan(v1(), epoch=1000)
        s = dp.job_settings(p, "land", "/Workspace/x", False)
        self.assertNotIn("--landing", s["tasks"][0]["spark_python_task"]["parameters"])

    def test_silver_job_makes_one_applier_call_with_both_landings(self):
        d = mixed_record()
        sess = Recorder()
        w = mock.MagicMock()
        snap = {"copied": 0}
        gw_got = {"ready": True, "members": {"trade": {"db.t001": "c1"}}, "extra": {}, "to": {"db.t001": "p1"}, "ent": {}}
        dbz_got = {"members": {"trade": {"db.t002": "c2"}}, "extra": {}, "to": {}, "edges": {}, "history": True,
                   "log": "cat.ctl.cdc_log_dz"}
        with mock.patch.object(rounds, "inputs", return_value=(snap, gw_got, [])) as inp, \
             mock.patch.object(dbz_landing, "landing", return_value=dbz_got) as dl, \
             mock.patch("lfc_flowthrough.applier.own_refusals", return_value=[]), \
             mock.patch("lfc_flowthrough.applier.landing_built", return_value=None), \
             mock.patch("lfc_flowthrough.applier.apply_landings", return_value={"landings": {}, "views": []}) as ap:
            got = job.run(w, sess, d, "silver")
        ap.assert_called_once()
        self.assertEqual(sorted(ap.call_args.args[2]), ["dz", "gateway"])
        self.assertEqual({k: ap.call_args.args[2]["dz"][k] for k in dbz_got}, dbz_got)   # plus copied and labels
        self.assertEqual(ap.call_args.args[2]["dz"]["labels"], ["<database>.t002"])
        self.assertEqual(ap.call_args.args[2]["gateway"]["to"], {"db.t001": "p1"})
        self.assertEqual(ap.call_args.args[2]["gateway"]["log"], rounds.landing_view(d, "gateway")["log"])
        self.assertEqual(ap.call_args.kwargs["waiting"], {})
        self.assertEqual(inp.call_args.args[2]["tenants"], rounds.landing_view(d, "gateway")["tenants"])
        self.assertEqual(dl.call_args.args[3]["landing"], "dz")
        self.assertIn("silver", got)

    def test_a_waiting_gateway_landing_is_skipped_and_the_debezium_landing_still_runs(self):
        d = mixed_record()
        gw_wait = {"ready": False, "members": {"trade": {"db.t001": "c1"}}, "extra": {}, "ent": {}}
        dbz_got = {"members": {"trade": {"db.t002": "c2"}}, "extra": {}, "to": {}, "edges": {}, "history": True,
                   "log": "cat.ctl.cdc_log_dz"}
        with mock.patch.object(rounds, "inputs", return_value=({"copied": 0}, gw_wait, [("t001", "trade")])), \
             mock.patch.object(dbz_landing, "landing", return_value=dbz_got) as dl, \
             mock.patch("lfc_flowthrough.applier.own_refusals", return_value=[]), \
             mock.patch("lfc_flowthrough.applier.landing_built", return_value=None), \
             mock.patch("lfc_flowthrough.applier.apply_landings", return_value={"landings": {}, "views": []}) as ap:
            got = job.run(mock.MagicMock(), Recorder(), d, "silver")
        dl.assert_called_once()                                   # the Debezium landing's round runs
        self.assertEqual(sorted(ap.call_args.args[2]), ["dz"])    # the gateway landing is not in the round
        self.assertEqual(sorted(ap.call_args.kwargs["waiting"]), ["gateway"])
        w = ap.call_args.kwargs["waiting"]["gateway"]
        self.assertEqual(w["labels"], ["<database>.t001"])        # its tenants' labels: its existing relations
        self.assertEqual(got["waiting"], ["gateway"])
        self.assertEqual(got["snapshots"]["gateway"]["first_missing"], [("t001", "trade")])

    def test_land_runs_one_landing_or_every_gateway_landing(self):
        d = mixed_record()
        with mock.patch.object(rounds, "land", return_value={"g": {"rows": 1}}) as land:
            out = job.run(mock.MagicMock(), Recorder(), d, "land")
            self.assertEqual(out, {"land": {"gateway": {"g": {"rows": 1}}}})
            job.run(mock.MagicMock(), Recorder(), d, "land", "gateway")
            self.assertEqual(land.call_count, 2)
            self.assertEqual([c.args[2]["log"] for c in land.call_args_list], [d["log"]] * 2)
        with self.assertRaises(ValueError):
            job.run(mock.MagicMock(), Recorder(), d, "land", "dz")   # the Debezium landing lands nothing here


class Snapshots(unittest.TestCase):
    def test_the_gateway_landing_waits_for_its_own_tenants_only(self):
        d = mixed_record()
        g = rounds.landing_view(d, "gateway")
        # no snapshot for t002 (Debezium's tenant) is wanted by the gateway landing: its pairs are t001's only
        self.assertEqual(rounds.pairs(g, [r["tenant"] for r in rounds.tenants_of(g)]), [("t001", "trade"), ("t001", "settlement")])
        with mock.patch.object(rounds, "_copy", return_value=({"copied": 0}, {}, {})):
            snap, got, missing = rounds.inputs(mock.MagicMock(), Recorder(), g)
        self.assertFalse(got["ready"])
        self.assertNotIn("to", got)
        self.assertEqual(missing, [("t001", "trade"), ("t001", "settlement")])
        self.assertTrue(all(k[0] == "t001" for k in missing))

    def test_newest_reads_each_landings_own_log(self):
        d = mixed_record()
        with mock.patch("lfc_change_source.cdc_log.newest_by_round", return_value=(None, [])) as nb:
            rounds.newest(Recorder(), rounds.landing_view(d, "dz"), bound=False)
        self.assertIn("cdc_log_dz", nb.call_args.args[1])


class Apply(unittest.TestCase):
    def _run(self, plan, session, **kw):
        api = mock.MagicMock(me=lambda: {"userName": "u@x"})
        api.get.return_value = {"secrets": [{"key": "zb-client-secret"}, {"key": "<password-key>"}]}
        patches = [mock.patch.object(dp._plan_mod(), "plan", return_value=plan),
                   mock.patch("lfc_rest.Rest.of", return_value=api),
                   mock.patch.object(dp, "upload_code", return_value=("/Workspace/code", 3)),
                   mock.patch.object(dp, "_path_exists", return_value=False),
                   mock.patch.object(dp, "_make_folder"),
                   mock.patch.object(dp, "grant_job_view"),
                   mock.patch("lfc_change_source.jobs.active_runs", return_value=[]),
                   mock.patch("lfc_change_source.jobs.upload_notebook", return_value="/nb"),
                   mock.patch("lfc_gateway_control.fanin_cdc.named", return_value=[]),
                   mock.patch("lfc_gateway_control.gateway_task.grant_view"),
                   mock.patch("lfc_gateway_control.producer.GatewayProducer")]
        for pt in patches:
            pt.start()
            self.addCleanup(pt.stop)
        dp.apply(plan.config, mock.MagicMock(), session, yes=True, out=lambda *_: None, package="pkg", **kw)
        return api

    def test_apply_makes_each_landings_schema_log_volume_and_debezium_server(self):
        plan = mixed_plan()
        s = Recorder()
        with mock.patch("lfc_change_source.producer.zerobus_log_sql", return_value=["ZB"]) as zl, \
             mock.patch("lfc_change_source.land.ensure_log") as el, \
             mock.patch("lfc_change_source.jobs.upsert_job", return_value=(7, True)), \
             mock.patch("zerobus_debezium.run_in_ws.main", return_value=0) as rim:
            self._run(plan, s)
        created = [x for x in s.statements if x.startswith("CREATE SCHEMA")]
        for sch in ("`<schema>`", "`<schema>__gateway`", "`<schema>__dz`", "`_gateway_connection__1000_staging`"):
            self.assertTrue(any(sch in x for x in created), sch)
        self.assertEqual(el.call_args.args[1], "`<catalog>`.`_gateway_connection__1000`.cdc_log")
        self.assertTrue(el.call_args.kwargs["cdf"])
        self.assertEqual(zl.call_args.args[0], "`<catalog>`.`_gateway_connection__1000`.cdc_log_dz")
        self.assertTrue(any("CREATE VOLUME IF NOT EXISTS `<catalog>`.`_gateway_connection__1000`.`debezium_dz`" in x
                            for x in s.statements))
        args = rim.call_args.args[0]
        self.assertEqual(args[args.index("--source-schema") + 1], "t002")     # the Debezium landing's tenants only
        self.assertEqual(args[args.index("--log-table") + 1], "cdc_log_dz")
        self.assertEqual(args[args.index("--slot-name") + 1], "ft-1000-dz")
        self.assertEqual(args[args.index("--volume") + 1], "debezium_dz")
        self.assertEqual(rim.call_count, 1)                                     # one Debezium landing, one server

    def test_the_record_and_the_jobs_and_producer_rows(self):
        plan = mixed_plan()
        s = Recorder()
        with mock.patch("lfc_change_source.jobs.upsert_job", return_value=(7, True)) as up, \
             mock.patch("lfc_change_source.land.ensure_log"), mock.patch("zerobus_debezium.run_in_ws.main", return_value=0):
            self._run(plan, s)
        names = [c.args[1]["name"] for c in up.call_args_list]
        self.assertEqual(names, ["_gateway_connection__land_1000", "_gateway_connection__silver_1000"])
        land = up.call_args_list[0].args[1]["tasks"][0]["spark_python_task"]["parameters"]
        self.assertEqual(land[:4], ["--what", "land", "--landing", "gateway"])
        deploy_row = [x for x in s.statements if "'deploy' AS kind" in x][-1]
        self.assertIn('"landings"', deploy_row)
        self.assertIn("ft-1000-dz-dbz-password", " ".join(s.statements))

    def test_a_secret_missing_in_the_debezium_landings_scope_refuses_the_apply(self):
        plan = mixed_plan()
        api = mock.MagicMock()
        api.get.return_value = {"secrets": [{"key": "zb-client-secret"}]}   # the password key is missing
        self.assertEqual(dp.secret_refusals(api, plan), [
            "secret <secret-scope>/<password-key> (landing dz): missing (put it in the scope; the plan reads its key, "
            "never its value)"])

    def test_remove_lists_every_landings_objects(self):
        plan = mixed_plan()
        d = dp.record_of(plan)
        rows = [("deploy", "_gateway_connection__1000", "_gateway_connection__1000", True,
                 json.dumps({"epoch": EPOCH, "deploy": json.loads(json.dumps(d, default=str)), "complete": True,
                             "folder": "/Workspace/u/.flowthrough/x"})),
                ("schema", "`<catalog>`.`<schema>`", "<schema>", True, None),
                ("schema", "`<catalog>`.`<schema>__gateway`", "<schema>__gateway", True, None),
                ("schema", "`<catalog>`.`<schema>__dz`", "<schema>__dz", True, None),
                ("schema", "`<catalog>`.`_gateway_connection__1000`", "_gateway_connection__1000", True, None),
                ("producer", "dbz-sqlserver-ft-1000-dz", "/Volumes/x", True,
                 json.dumps({"folder": "/Volumes/x", "secret": "ft-1000-dz-dbz-password", "scope": "<secret-scope>"})),
                ("job", "_gateway_connection__land_1000", "7", True, json.dumps({"what": "land"})),
                ("gateway", "_gateway_connection__gw_1000", "gw1", True, json.dumps({"tenants": ["t001"]}))]
        sess = Recorder([(r"SELECT kind, name", [(k, n, i, c, x) for k, n, i, c, x in rows]),
                         (r"SHOW SCHEMAS", [("<schema>",), ("<schema>__gateway",), ("<schema>__dz",)])])
        with mock.patch("lfc_rest.Rest.of", return_value=mock.MagicMock()):
            steps = dp.remove(plan.config, mock.MagicMock(), sess, delete=False, out=lambda *_: None)
        kinds = [(k, n) for k, n in steps]
        self.assertIn(("debezium", "dbz-sqlserver-ft-1000-dz"), kinds)
        self.assertIn(("secret", "<secret-scope>/ft-1000-dz-dbz-password"), kinds)
        for sch in ("`<catalog>`.`<schema>__gateway` (CASCADE)", "`<catalog>`.`<schema>__dz` (CASCADE)",
                    "`<catalog>`.`<schema>` (CASCADE)"):
            self.assertIn(("schema", sch), kinds)
        self.assertIn(("gateway", "_gateway_connection__gw_1000 gw1"), kinds)
        # the silver schema holding the record is dropped last
        schema_steps = [n for k, n in kinds if k == "schema"]
        self.assertEqual(schema_steps[-1], "`<catalog>`.`<schema>` (CASCADE)")


class Hold(unittest.TestCase):
    def _rows(self, plan):
        d = dp.record_of(plan)
        detail = {"epoch": EPOCH, "deploy": json.loads(json.dumps(d, default=str)), "complete": True,
                  "folder": "/Workspace/u/.flowthrough/x"}
        return [("deploy", "_gateway_connection__1000", "_gateway_connection__1000", True, json.dumps(detail)),
                ("producer", "dbz-sqlserver-ft-1000-dz", "/Volumes/c/s/debezium_dz/dbz-sqlserver-ft-1000-dz", True,
                 json.dumps({"folder": "/Volumes/c/s/debezium_dz/dbz-sqlserver-ft-1000-dz", "secret": "x"}))]

    def test_hold_stops_only_that_landings_debezium_server(self):
        plan = mixed_plan()
        sess = Recorder([(r"SELECT kind, name", self._rows(plan)), (r"SHOW SCHEMAS", [("<schema>",)])])
        with mock.patch("lfc_rest.Rest.of", return_value=mock.MagicMock()), \
             mock.patch.object(dp, "stop_debezium", return_value="SUCCESS") as stop:
            got = dp.hold_landing(mock.MagicMock(), sess, plan.config, "dz", hold=True, out=lambda *_: None)
        self.assertEqual(got, "SUCCESS")
        self.assertEqual(stop.call_args.args[1]["name"], "dbz-sqlserver-ft-1000-dz")

    def test_restart_starts_the_same_producer_for_that_landing(self):
        plan = mixed_plan()
        sess = Recorder([(r"SELECT kind, name", self._rows(plan)), (r"SHOW SCHEMAS", [("<schema>",)])])
        with mock.patch("lfc_rest.Rest.of", return_value=mock.MagicMock()), \
             mock.patch.object(dp, "start_debezium", return_value={"debezium": "started"}) as st:
            got = dp.hold_landing(mock.MagicMock(), sess, plan.config, "dz", hold=False, package="pkg",
                                  out=lambda *_: None)
        self.assertEqual(got, "started")
        L = st.call_args.args[-1]
        self.assertEqual(L.name, "dz")
        self.assertEqual(st.call_args.args[5], "pkg")

    def test_a_gateway_landing_has_no_debezium_to_hold(self):
        plan = mixed_plan()
        sess = Recorder([(r"SELECT kind, name", self._rows(plan)), (r"SHOW SCHEMAS", [("<schema>",)])])
        with mock.patch("lfc_rest.Rest.of", return_value=mock.MagicMock()), self.assertRaises(dp.Refused):
            dp.hold_landing(mock.MagicMock(), sess, plan.config, "gateway", hold=True)


if __name__ == "__main__":
    unittest.main()
