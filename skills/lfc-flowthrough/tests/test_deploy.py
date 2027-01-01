"""Offline checks of lfc_flowthrough.deploy and rounds: what apply refuses, that nothing is
made without a yes, the order things are made in, what remove deletes (and that its dry run deletes nothing), the
jobs' settings, and a silver round waiting for its snapshots. Every package comes from this checkout.

    python3 -m unittest discover -s skills/lfc-flowthrough/tests
"""
import json
import os
import re
import sys
import types
import unittest
from typing import ClassVar
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from lfc_flowthrough import skill_paths as skills

skills.add()
from lfc_flowthrough import deploy as dp
from lfc_flowthrough import hot as fh
from lfc_flowthrough import job
from lfc_flowthrough import rounds as fr
try:
    from lfc_log_silver import flowthrough_plan as fp
except ImportError:   # the tests repo checkout predates plan(): the checks that need it are skipped
    fp = None

def v1(hot=(), flows=10, route="gateway", method="merge_round", tenants=("t1", "t2", "t3"), database="db",
       source_type="SQLSERVER", capture="ct", extra=None) -> dict:
    """A FlowThrough config (YAML v1): tenants (default t1..t3) of database, tables a and b, into cat.silver; each hot
    table a table object a tenant; extra: more configuration keys."""
    dest = {"destination_catalog": "cat", "destination_schema": "silver"}
    objects = [{"schema": {"source_catalog": database, "source_schema": t, **dest,
                           "include_tables": [{"exact_name": "a"}, {"exact_name": "b"}]}} for t in tenants]
    objects += [{"table": {"source_catalog": database, "source_schema": t, "source_table": h, **dest, "destination_table": h,
                           "table_configuration": {"trigger_interval": "5s", "flowthrough.method": "auto_cdc"}}}
                for h in hot for t in tenants]
    return {"name": "flowthrough-test", "catalog": "cat", "schema": "silver",
            "configuration": {"flowthrough.capture": capture, "flowthrough.snapshot.read_from": "primary",
                              "flowthrough.snapshot.reader": "qbc", "flowthrough.transport": route,
                              "flowthrough.gateway.tables_per_gateway": "4", "flowthrough.round_minutes": "10",
                              "flowthrough.hot.flows_per_pipeline": str(flows), **(extra or {})},
            "ingestion_definition": {"connection_name": "src-conn", "connector_type": "FLOWTHROUGH",
                                     "source_type": source_type,
                                     "table_configuration": {"scd_type": "SCD_TYPE_2", "flowthrough.method": method},
                                     "objects": objects}}


CONFIG = v1()


class Rows:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows


class Recorder:
    """A session that records every statement; answers: [(regex, rows)], the first match's rows (else none)."""

    def __init__(self, answers=()):
        self.statements, self.answers = [], list(answers)

    def sql(self, text, args=None):
        self.statements.append(text)
        for rx, rows in self.answers:
            if re.search(rx, text, re.DOTALL):
                return Rows(rows)
        return Rows([])


def a_plan(**over):
    return fp.plan(v1(**over), epoch=1000)


@unittest.skipIf(fp is None, "the tests repo checkout has no flowthrough_plan")
class Refusals(unittest.TestCase):
    def test_clean_plan_goes_ahead(self):
        self.assertEqual(dp.refusals(a_plan()), [])

    def test_failed_check_hot_tier_and_route(self):
        p = a_plan(hot=["a"])
        p.checks.append(("FAIL", "connection src-conn: not found"))
        why = dp.refusals(p)
        self.assertTrue(any("check failed" in w for w in why))
        self.assertFalse(any("hot tables" in w for w in why))                     # the hot tier is made now
        self.assertTrue(any("hot tables not among" in w for w in dp.refusals(a_plan(hot=["zz"], method="view"))))
        self.assertEqual(dp.refusals(a_plan(route="debezium_zerobus")), [])
        q = a_plan(route="crdb_changefeed")
        self.assertTrue(any("transport crdb_changefeed" in w for w in dp.refusals(q)))
        q = a_plan(route="debezium_zerobus", method="view", hot=["a"], flows=1)
        self.assertTrue(any("no AUTO CDC pipeline" in w for w in dp.refusals(q)))

    def test_cost_ceiling(self):
        """The plan's own ceiling warning (not a copy of its words) is refused."""
        c = v1()
        c["configuration"]["flowthrough.max_dbu_per_hour"] = "1"
        coef = {"tables_per_gateway": 4, "landing_s_per_tenant": 1, "silver_round_fixed_s": 1,
                "silver_round_s_per_tenant": 1, "gateways_per_landing_warehouse": 1, "warehouse_dbu_per_hour": 10,
                "gateway_dbu_per_hour": 10}
        p = fp.plan(c, coefficients=coef, epoch=1000)
        self.assertEqual(len(dp.refusals(p)), 1, p.warnings)


@unittest.skipIf(fp is None, "the tests repo checkout has no flowthrough_plan")
class Jobs(unittest.TestCase):
    def test_serverless_python_task_schedule_only_when_scheduled(self):
        p = a_plan()
        s = dp.job_settings(p, "land", "/Workspace/x", scheduled=False)
        self.assertNotIn("schedule", s)
        self.assertEqual(s["environments"][0]["spec"], {"client": "2"})
        t = s["tasks"][0]
        self.assertEqual(t["spark_python_task"]["python_file"], "/Workspace/x/flowthrough_job.py")
        self.assertEqual(t["spark_python_task"]["parameters"][:2], ["--what", "land"])
        self.assertIn("`cat`.`silver`.`_flowthrough_deploy`", t["spark_python_task"]["parameters"])
        self.assertTrue(s["name"].startswith("src_conn_land_"))
        sch = dp.job_settings(p, "silver", "/Workspace/x", scheduled=True)["schedule"]
        self.assertEqual(sch["quartz_cron_expression"], "0 2/10 * * * ?")

    def test_record_carries_a_modes_methods_and_absent_pairs(self):
        p = a_plan(extra={"flowthrough.mode": "hybrid"})
        p.presence = {"b": ["t1"]}
        p.methods = fp.table_methods(p.settings, p.tables, p.presence, len(p.tenants), known=True)
        d = dp.record_of(p)
        self.assertEqual(d["methods"], {})                                        # b on the bulk method: not listed
        self.assertEqual(d["absent"], [["t2", "b"], ["t3", "b"]])
        self.assertEqual(dp.record_of(a_plan())["absent"], [])

    def test_record_keeps_gateway_tenants(self):
        d = dp.record_of(a_plan())
        self.assertEqual([g["tenants"] for g in d["gateways"]], [["t1", "t2"], ["t3"]])   # 4 tables a gateway
        self.assertEqual(d["log"], "`cat`.`src_conn_1000`.cdc_log")
        self.assertEqual(d["method"], "merge_round")
        self.assertEqual(d["hot"], [])
        h = dp.record_of(a_plan(method="view", hot=["a", "b"], flows=1))["hot"]
        self.assertEqual([x["flows"] for x in h], [["a"], ["b"]])                  # flows_per_pipeline each

    def test_hot_spec_triggered_until_its_list(self):
        h = {"name": "hp", "flows": ["a"], "tables_json": "/Workspace/x/hot/hp.json"}
        s = fh.spec(fp.names(a_plan()), h, "/Workspace/x")
        self.assertFalse(s["continuous"])
        self.assertTrue(s["serverless"])
        self.assertEqual(s["schema"], "silver")
        self.assertEqual(s["libraries"][0]["file"]["path"], "/x/skills/lfc-log-silver/pipelines/auto_cdc_from_log.py")
        self.assertEqual(s["configuration"]["cdc.tables"], "/Workspace/x/hot/hp.json")
        self.assertEqual(s["configuration"]["cdc.package"], "/Workspace/x/skills/lfc-change-source")
        self.assertEqual(s["configuration"]["cdc.logs"], "cat.src_conn_1000.cdc_log")


@unittest.skipIf(fp is None, "the tests repo checkout has no flowthrough_plan")
class Apply(unittest.TestCase):
    def _patches(self, plan):
        return [mock.patch.object(dp._plan_mod(), "plan", return_value=plan),
                mock.patch("lfc_rest.Rest.of", return_value=mock.MagicMock(me=lambda: {"userName": "u@x"}))]

    def test_no_yes_makes_nothing(self):
        s = Recorder()
        with self._patches(a_plan())[0], self._patches(a_plan())[1], self.assertRaises(dp.Refused):
            said = []
            dp.apply(CONFIG, mock.MagicMock(), s, ask=lambda _: "no", out=said.append)
        self.assertIn("the code folder, 2 jobs (", said[-1])   # land and silver
        made = [x for x in s.statements if not re.match(r"\s*(SELECT|SHOW|DESCRIBE)\b", x, re.IGNORECASE)]
        self.assertEqual(made, [])

    def test_hot_pipeline_made_before_the_deploy_row(self):
        s = Recorder()
        prod = mock.MagicMock()
        prod.return_value.start.return_value = {}
        prod.return_value.gateway_id = "gw-id"
        cfg = v1(method="view", hot=["a"])
        hot = fp.plan(cfg, epoch=1000)
        with self._patches(hot)[0], self._patches(hot)[1], \
             mock.patch("lfc_gateway_control.producer.GatewayProducer", prod), \
             mock.patch.object(dp, "upload", return_value=3), \
             mock.patch("lfc_change_source.jobs.upsert_job", return_value=(7, True)), \
             mock.patch.object(dp, "grant_job_view"), mock.patch("lfc_gateway_control.gateway_task.grant_view"), \
             mock.patch("lfc_change_source.land.ensure_log"), \
             mock.patch("lfc_change_source.pipeline.find", return_value=[]), \
             mock.patch("lfc_change_source.pipeline.create", return_value="hot-id") as mk:
            dp.apply(cfg, mock.MagicMock(), s, yes=True, out=lambda *_: None)
        self.assertFalse(mk.call_args.args[1]["continuous"])                       # create grants CAN_VIEW itself
        kinds = [re.search(r"SELECT '(\w+)' AS kind", x).group(1) for x in s.statements if x.startswith("MERGE INTO")]
        self.assertEqual(kinds[-5:], ["pipeline", "pipeline", "deploy", "job", "job"])
        last = [x for x in s.statements if "'deploy' AS kind" in x][-1]
        self.assertIn("hot-id", last)                                              # the jobs read the pipeline's id

    def test_another_deployment_in_the_silver_schema_refused(self):
        s = Recorder([(r"SHOW SCHEMAS", [("silver",)]),
                      (r"SELECT kind, name", [("deploy", "other_conn_5", "other_conn_5", True, '{"epoch": 5}')])])
        with self._patches(a_plan())[0], self._patches(a_plan())[1], self.assertRaises(dp.Refused) as e:
            dp.apply(CONFIG, mock.MagicMock(), s, yes=True, out=lambda *_: None)
        self.assertIn("other_conn_5", str(e.exception))
        self.assertFalse([x for x in s.statements if x.startswith(("CREATE", "MERGE"))])

    def test_debezium_route_makes_no_gateway_and_one_job(self):
        s = Recorder()
        cfg = v1(route="debezium_zerobus")
        plan = fp.plan(cfg, epoch=1000)
        prod = mock.MagicMock()
        with self._patches(plan)[0], self._patches(plan)[1], \
             mock.patch("lfc_gateway_control.producer.GatewayProducer", prod), \
             mock.patch.object(dp, "upload", return_value=3), \
             mock.patch("lfc_change_source.jobs.upsert_job", return_value=(7, True)) as up, \
             mock.patch.object(dp, "grant_job_view"), mock.patch("lfc_change_source.land.ensure_log"):
            dp.apply(cfg, mock.MagicMock(), s, yes=True, out=lambda *_: None)
        prod.assert_not_called()
        self.assertEqual([x for x in s.statements if x.startswith("CREATE SCHEMA")],
                         ["CREATE SCHEMA IF NOT EXISTS `cat`.`silver`", "CREATE SCHEMA IF NOT EXISTS `cat`.`src_conn_1000`"])
        self.assertIn("CREATE VOLUME IF NOT EXISTS `cat`.`src_conn_1000`.`debezium`", s.statements)
        self.assertEqual([c.args[1]["name"] for c in up.call_args_list], ["src_conn_silver_1000"])
        d = dp.record_of(plan)
        self.assertEqual((d["route"], d["volume"], d["gateways"]), ("debezium_zerobus", "/Volumes/cat/src_conn_1000/debezium", []))
        self.assertEqual(dp.debezium_settings(plan)["zerobus_table"], "cat.src_conn_1000.cdc_log")

    def test_a_table_a_tenant_lacks_is_not_captured(self):
        """A mode's absent (tenant, table): neither in a gateway's task nor an integrated pipeline's objects."""
        for route in ("gateway", "integrated_cdc"):
            s = Recorder()
            plan = fp.plan(v1(route=route, extra={"flowthrough.mode": "merge"}), epoch=1000)
            plan.presence = {"b": ["t1", "t3"]}                                     # t2 has no b
            prod = mock.MagicMock()
            prod.return_value.start.return_value = {}
            prod.return_value.gateway_id = "gw-id"
            with self._patches(plan)[0], self._patches(plan)[1], \
                 mock.patch("lfc_gateway_control.producer.GatewayProducer", prod), \
                 mock.patch.object(dp, "upload", return_value=3), \
                 mock.patch("lfc_change_source.jobs.upsert_job", return_value=(7, True)), \
                 mock.patch.object(dp, "grant_job_view"), mock.patch("lfc_gateway_control.gateway_task.grant_view"), \
                 mock.patch("lfc_change_source.land.ensure_log"), \
                 mock.patch("lfc_change_source.pipeline.find", return_value=[]), \
                 mock.patch("lfc_change_source.pipeline.create", side_effect=["ic-1", "ic-2"]) as mk, \
                 mock.patch("lfc_change_source.pipeline.get", return_value={"state": "IDLE"}), \
                 mock.patch("lfc_change_source.pipeline.start_update", return_value="u1"):
                dp.apply(plan.config, mock.MagicMock(), s, yes=True, out=lambda *_: None)
            if route == "gateway":
                self.assertEqual(prod.call_args_list[0].args[0].tables, ("t1.a", "t1.b", "t2.a"))
            else:
                objs = mk.call_args_list[0].args[1]["ingestion_definition"]["objects"]
                self.assertEqual([o["table"]["destination_table"] for o in objs], ["t1__a", "t1__b", "t2__a"])

    def test_integrated_route_makes_integrated_pipelines_and_no_task(self):
        s = Recorder()
        cfg = v1(route="integrated_cdc")
        plan = fp.plan(cfg, epoch=1000)
        prod = mock.MagicMock()
        with self._patches(plan)[0], self._patches(plan)[1], \
             mock.patch("lfc_gateway_control.producer.GatewayProducer", prod), \
             mock.patch.object(dp, "upload", return_value=3), \
             mock.patch("lfc_change_source.jobs.upsert_job", return_value=(7, True)) as up, \
             mock.patch.object(dp, "grant_job_view"), mock.patch("lfc_change_source.land.ensure_log"), \
             mock.patch("lfc_change_source.pipeline.find", return_value=[]), \
             mock.patch("lfc_change_source.pipeline.create", side_effect=["ic-1", "ic-2"]) as mk, \
             mock.patch("lfc_change_source.pipeline.get", return_value={"state": "IDLE"}), \
             mock.patch("lfc_change_source.pipeline.start_update", return_value="u1") as st:
            dp.apply(cfg, mock.MagicMock(), s, yes=True, out=lambda *_: None)
        prod.assert_not_called()                                                   # no task of ours
        spec = mk.call_args_list[0].args[1]
        idef = spec["ingestion_definition"]
        self.assertEqual((idef["connection_name"], idef["connector_type"], spec["schema"]),
                         ("src-conn", "CDC", "src_conn_1000_staging"))
        self.assertEqual([o["table"]["destination_table"] for o in idef["objects"]], ["t1__a", "t1__b", "t2__a", "t2__b"])
        self.assertEqual([c.kwargs for c in st.call_args_list], [{"validate_only": True}] * 2)
        self.assertEqual([c.args[1]["name"] for c in up.call_args_list], ["src_conn_land_1000", "src_conn_silver_1000"])
        self.assertIn("CREATE SCHEMA IF NOT EXISTS `cat`.`src_conn_1000_staging`", s.statements)
        last = [x for x in s.statements if "'deploy' AS kind" in x][-1]
        self.assertIn("ic-1", last)

    def test_hot_pipeline_unchanged_is_not_put_again(self):
        cfg = v1(method="view", hot=["a"])
        hot = fp.plan(cfg, epoch=1000)
        base = "/Workspace/Users/u@x/.flowthrough/src_conn_1000"
        code = dp.code_folder(mock.MagicMock(me=lambda: {"userName": "u@x"}), dp.code_files())
        h = {**dp.record_of(hot)["hot"][0], "tables_json": f"{base}/hot/src_conn_hot_1000.json"}
        same = {**fh.spec(fp.names(hot), h, code), "continuous": True, "id": "hid"}
        prod = mock.MagicMock()
        prod.return_value.start.return_value = {}
        prod.return_value.gateway_id = "gw-id"
        with self._patches(hot)[0], self._patches(hot)[1], \
             mock.patch("lfc_gateway_control.producer.GatewayProducer", prod), \
             mock.patch.object(dp, "upload", return_value=3), \
             mock.patch("lfc_change_source.jobs.upsert_job", return_value=(7, False)), \
             mock.patch.object(dp, "grant_job_view"), mock.patch("lfc_gateway_control.gateway_task.grant_view"), \
             mock.patch("lfc_change_source.land.ensure_log"), \
             mock.patch("lfc_change_source.pipeline.find", return_value=["hid"]), \
             mock.patch("lfc_change_source.pipeline.spec", return_value=same), \
             mock.patch("lfc_change_source.pipeline.edit") as ed:
            dp.apply(cfg, mock.MagicMock(), Recorder(), yes=True, out=lambda *_: None)
        ed.assert_not_called()

    def test_a_failed_gateway_start_keeps_the_others_ids(self):
        s = Recorder()
        made = []

        def producer(spec, *a, **k):
            pr = mock.MagicMock(gateway_id=f"id-{len(made)}")
            pr.start.side_effect = RuntimeError("boom") if not made else None
            pr.start.return_value = {"written": "v1"}
            made.append(pr)
            return pr
        with self._patches(a_plan())[0], self._patches(a_plan())[1], \
             mock.patch("lfc_gateway_control.producer.GatewayProducer", side_effect=producer), \
             mock.patch("lfc_gateway_control.gateway_task.grant_view"), mock.patch("lfc_change_source.land.ensure_log"), \
             self.assertRaises(RuntimeError) as e:
            dp.apply(CONFIG, mock.MagicMock(), s, yes=True, out=lambda *_: None)
        self.assertEqual(str(e.exception), "boom")
        self.assertTrue(any("'id-1' AS id" in x for x in s.statements))           # the one that started: its id kept

    def test_order_and_rerun_keeps_epoch(self):
        s = Recorder()
        prod = mock.MagicMock()
        prod.return_value.start.return_value = {"written": "v1"}
        prod.return_value.gateway_id = "gw-id"
        with self._patches(a_plan())[0], self._patches(a_plan())[1], \
             mock.patch("lfc_gateway_control.producer.GatewayProducer", prod), \
             mock.patch.object(dp, "upload", return_value=3), \
             mock.patch("lfc_change_source.jobs.upsert_job", return_value=(7, True)) as up, \
             mock.patch.object(dp, "grant_job_view"), mock.patch("lfc_gateway_control.gateway_task.grant_view"), \
             mock.patch("lfc_change_source.land.ensure_log") as log:
            dp.apply(CONFIG, mock.MagicMock(), s, yes=True, out=lambda *_: None)
        creates = [x for x in s.statements if x.startswith("CREATE SCHEMA")]
        self.assertEqual(creates, ["CREATE SCHEMA IF NOT EXISTS `cat`.`silver`",
                                   "CREATE SCHEMA IF NOT EXISTS `cat`.`src_conn_1000`",
                                   "CREATE SCHEMA IF NOT EXISTS `cat`.`src_conn_1000_staging`",
                                   "CREATE SCHEMA IF NOT EXISTS `cat`.`src_conn_1000_snap`"])
        log.assert_called_once()
        self.assertEqual(prod.call_count, 2)                                      # two gateways
        self.assertEqual(prod.call_args.kwargs["staging_schema"], "src_conn_1000_staging")
        self.assertEqual(up.call_count, 2)                                        # land and silver
        kinds = [re.findall(r"SELECT '(\w+)' AS kind", x) for x in s.statements if x.startswith("MERGE INTO")]
        self.assertEqual(kinds[0], ["schema"] * 4 + ["deploy"])                   # one MERGE: every schema, the epoch
        self.assertEqual(kinds[1], ["table"])
        self.assertEqual(kinds[2:6], [["gateway"]] * 4)                           # each before it's started, then its id
        self.assertEqual(kinds[6:9], [["code"], ["folder"], ["deploy"]])          # the shared code, its own folder, then
        self.assertEqual(kinds[9:], [["job"], ["job"]])                           # the ids filled in, before the jobs
        self.assertEqual(sum(x.startswith("SHOW SCHEMAS") for x in s.statements), 3)   # manifest once, the plan, all 4 at once
        self.assertLess(s.statements.index(next(x for x in s.statements if "'src_conn_1000_staging' AS id" in x)),
                        s.statements.index("CREATE SCHEMA IF NOT EXISTS `cat`.`src_conn_1000_staging`"))
        deploy = Recorder([(r"SHOW SCHEMAS", [("silver",)]),
                           (r"SELECT kind, name", [("deploy", "x", "x", True, '{"epoch": 555}')])])
        self.assertEqual(dp.previous_epoch(deploy, CONFIG), 555)


    def test_folder_there_before_is_not_ours(self):
        api = mock.MagicMock()
        api.get.side_effect = Exception("RESOURCE_DOES_NOT_EXIST: no such path")
        self.assertFalse(dp._path_exists(api, "/Workspace/x"))
        api.get.side_effect = None
        self.assertTrue(dp._path_exists(api, "/Workspace/x"))
        self.assertEqual(dp.others([{"kind": "deploy", "name": "src_conn_x_5"}], "src_conn"), ["src_conn_x_5"])
        self.assertEqual(dp.others([{"kind": "deploy", "name": "src_conn_5"}], "src_conn"), [])

    def test_rerun_keeps_what_was_there_before(self):
        rows = [("deploy", "src_conn_1000", "src_conn_1000", True, '{"epoch": 1000}'),
                ("schema", "`cat`.`src_conn_1000_staging`", "src_conn_1000_staging", "false", "{}"),
                ("gateway", "src_conn_gw_1000_1", "pid", "false", "{}")]
        s = Recorder([(r"SHOW SCHEMAS", [("silver",), ("src_conn_1000_staging",)]), (r"SELECT kind, name", rows)])
        self.assertFalse(dp.manifest(s, CONFIG)[1]["created"])                     # "false" from the statement API
        prod = mock.MagicMock()
        prod.return_value.start.return_value = {}
        prod.return_value.gateway_id = "pid"
        with self._patches(a_plan())[0], self._patches(a_plan())[1], \
             mock.patch("lfc_gateway_control.producer.GatewayProducer", prod), \
             mock.patch("lfc_gateway_control.fanin_cdc.named", return_value=["pid"]), \
             mock.patch.object(dp, "upload", return_value=3), \
             mock.patch("lfc_change_source.jobs.upsert_job", return_value=(7, False)), \
             mock.patch.object(dp, "grant_job_view"), mock.patch("lfc_gateway_control.gateway_task.grant_view"), \
             mock.patch("lfc_change_source.land.ensure_log"):
            dp.apply(CONFIG, mock.MagicMock(), s, yes=True, out=lambda *_: None)
        merges = [x for x in s.statements if x.startswith("MERGE INTO")]
        for name in ("'src_conn_1000_staging' AS id", "'pid' AS id"):              # there before: stays not ours
            hits = [x for x in merges if name in x]
            self.assertTrue(hits and all(" false AS created" in x for x in hits), name)
        self.assertEqual(sum("'job' AS kind" in x and " false AS created" in x for x in merges), 2)


class FakeWorkspace:
    """The Workspace API on a dict: mkdirs, import (RAW), get-status; drop: paths whose next import drops the
    connection once."""
    def __init__(self, files=None, drop=()):
        import threading
        self.files, self.dirs, self.calls, self.drop = dict(files or {}), set(), [], set(drop)
        self.lock = threading.Lock()

    def me(self):
        return {"userName": "u@x"}

    def get(self, url, /, **q):
        with self.lock:
            self.calls.append(("get", q["path"]))
        if q["path"] in self.files or q["path"] in self.dirs:
            return {"path": q["path"]}
        raise Exception("RESOURCE_DOES_NOT_EXIST: no such path")

    def post(self, url, body=None, /, **q):
        import base64
        import posixpath
        with self.lock:
            self.calls.append((url.rsplit("/", 1)[-1], body["path"]))
            if url.endswith("/mkdirs"):
                d = body["path"]
                while d not in ("", "/"):
                    self.dirs.add(d)
                    d = posixpath.dirname(d)
                return {}
            if body["path"] in self.drop:
                self.drop.discard(body["path"])
                raise ConnectionError("Connection aborted: RemoteDisconnected")
            assert posixpath.dirname(body["path"]) in self.dirs, f"no folder for {body['path']}"
            self.files[body["path"]] = base64.b64decode(body["content"])
        return {}


class CodeUpload(unittest.TestCase):
    FILES: ClassVar[dict] = {"run.py": b"print(1)", "skills/a/scripts/m.py": b"x = 1", "skills/a/scripts/p/n.py": b"y",
                             "skills/b/scripts/k.py": b"z"}

    def imports(self, ws):
        return [p for k, p in ws.calls if k == "import"]

    def test_same_files_upload_once(self):
        ws = FakeWorkspace()
        base, n = dp.upload_code(ws, self.FILES, sleep=lambda _: None)
        self.assertEqual((base, n), (f"/Workspace/Users/u@x/.flowthrough/code/{dp.code_hash(self.FILES)}", 4))
        self.assertEqual(ws.files[f"{base}/run.py"], b"print(1)")
        self.assertEqual(self.imports(ws)[-1], f"{base}/{dp.CODE_MARKER}")          # the marker last
        self.assertEqual(json.loads(ws.files[f"{base}/{dp.CODE_MARKER}"]), {"hash": dp.code_hash(self.FILES), "files": 4})
        mk = [p for k, p in ws.calls if k == "mkdirs"]
        self.assertEqual(len(mk), len(set(mk)))                                      # each folder once, not a file
        self.assertLess(len(mk), len(self.FILES))
        ws.calls.clear()
        self.assertEqual(dp.upload_code(ws, dict(self.FILES), sleep=lambda _: None), (base, 0))
        self.assertEqual(ws.calls, [("get", f"{base}/{dp.CODE_MARKER}")])          # one call: nothing uploaded

    def test_a_changed_file_is_a_new_folder(self):
        ws = FakeWorkspace()
        a, _ = dp.upload_code(ws, self.FILES, sleep=lambda _: None)
        b, n = dp.upload_code(ws, {**self.FILES, "skills/a/scripts/m.py": b"x = 2"}, sleep=lambda _: None)
        self.assertNotEqual(a, b)
        self.assertEqual(n, 4)
        self.assertEqual(ws.files[f"{a}/skills/a/scripts/m.py"], b"x = 1")          # the old version left for its users
        self.assertNotEqual(dp.code_hash({"a": b"bc"}), dp.code_hash({"ab": b"c"}))  # path and bytes kept apart

    def test_a_half_upload_is_redone(self):
        base = f"/Workspace/Users/u@x/.flowthrough/code/{dp.code_hash(self.FILES)}"
        ws = FakeWorkspace({f"{base}/run.py": b"print(1)"})                         # stopped before the marker
        ws.dirs.add(base)
        self.assertEqual(dp.upload_code(ws, self.FILES, sleep=lambda _: None), (base, 4))
        self.assertIn(f"{base}/{dp.CODE_MARKER}", ws.files)

    def test_parallel_and_a_dropped_connection_retried(self):
        files = {f"skills/s{i % 7}/scripts/f{i}.py": bytes([i]) for i in range(60)}
        base = f"/Workspace/Users/u@x/.flowthrough/code/{dp.code_hash(files)}"
        ws = FakeWorkspace(drop={f"{base}/skills/s3/scripts/f10.py"})
        waits = []
        from concurrent import futures
        seen = []
        real = futures.ThreadPoolExecutor

        def pool(max_workers):
            seen.append(max_workers)
            return real(max_workers=max_workers)
        with mock.patch("concurrent.futures.ThreadPoolExecutor", side_effect=pool):
            self.assertEqual(dp.upload_code(ws, files, workers=8, sleep=waits.append), (base, 60))
        self.assertEqual(seen[0], 8)
        self.assertEqual(waits, [2.0])                                              # one retry
        self.assertEqual(self.imports(ws).count(f"{base}/skills/s3/scripts/f10.py"), 2)
        self.assertEqual(sum(1 for p in ws.files if p.startswith(base)), 61)

    def test_an_api_error_is_not_retried(self):
        api = mock.MagicMock()
        api.post.side_effect = Exception("PERMISSION_DENIED")
        waits = []
        with self.assertRaises(Exception):
            dp.upload(api, "/Workspace/x", {"a.py": b"1"}, sleep=waits.append)
        self.assertEqual((waits, api.post.call_count), ([], 1))

    def test_jobs_and_hot_pipelines_run_from_the_code_folder(self):
        if fp is None:
            self.skipTest("the tests repo checkout has no flowthrough_plan")
        code = "/Workspace/Users/u@x/.flowthrough/code/abc123"
        t = dp.job_settings(a_plan(), "silver", code, False)["tasks"][0]["spark_python_task"]
        self.assertEqual(t["python_file"], f"{code}/{dp.JOB_FILE}")
        self.assertEqual(t["parameters"][t["parameters"].index("--src") + 1], code)
        h = {"name": "hp", "flows": ["a"], "tables_json": "/Workspace/Users/u@x/.flowthrough/src_conn_1000/hot/hp.json"}
        s = fh.spec(fp.names(a_plan()), h, code)
        self.assertTrue(s["libraries"][0]["file"]["path"].startswith("/Users/u@x/.flowthrough/code/abc123/skills/"))
        self.assertEqual(s["configuration"]["cdc.package"], f"{code}/skills/lfc-change-source")


@unittest.skipIf(fp is None, "the tests repo checkout has no flowthrough_plan")
class Remove(unittest.TestCase):
    ROWS = (("schema", "`cat`.`silver`", "silver", True, "{}"), ("schema", "`cat`.`pre`", "pre", False, "{}"),
            ("schema", "`cat`.`ctl`", "ctl", True, "{}"), ("gateway", "g1", "pid1", True, "{}"),
            ("folder", "/Workspace/f", "/Workspace/f", True, "{}"), ("job", "j1", "11", True, "{}"),
            ("job", "other", "12", False, "{}"), ("code", "/Workspace/c/abc", "/Workspace/c/abc", False, "{}"))

    def test_dry_run_deletes_nothing_and_keeps_others_schemas(self):
        s = Recorder([(r"SHOW SCHEMAS", [("silver",)]), (r"SELECT kind, name", list(self.ROWS))])
        api = mock.MagicMock()
        with mock.patch("lfc_rest.Rest.of", return_value=api), \
             mock.patch("lfc_change_source.jobs.delete_job") as dj, \
             mock.patch("lfc_change_source.jobs.delete_folder") as df:
            steps = dp.remove(CONFIG, mock.MagicMock(), s, out=lambda *_: None)
            dj.assert_not_called()
            df.assert_not_called()
        api.delete.assert_not_called()
        self.assertFalse(any(x.startswith("DROP") for x in s.statements))
        self.assertEqual([k for k, _ in steps], ["job", "folder", "gateway", "schema", "schema"])
        self.assertTrue(steps[-1][1].startswith("`cat`.`silver`"))            # its table is in it: dropped last
        self.assertFalse(any("`pre`" in n for _, n in steps))                 # there before: kept
        self.assertFalse(any(n == "other" for _, n in steps))
        self.assertFalse(any(n == "/Workspace/c/abc" for _, n in steps))       # shared code: another deployment's too

    def test_per_member_schemas_of_a_keyless_table_are_dropped_where_they_exist(self):
        # a keyless table is kept per member in <silver>_<member> (one a tenant): not in the record, so from the plan.
        # CONFIG's tenants t1..t3 of database db
        s = Recorder([(r"SHOW SCHEMAS", [("silver",), ("silver_db_t1",), ("silver_db_t3",), ("other",)]),
                      (r"SELECT kind, name", list(self.ROWS))])
        with mock.patch("lfc_rest.Rest.of", return_value=mock.MagicMock()), \
             mock.patch("lfc_change_source.jobs.delete_job"), mock.patch("lfc_change_source.jobs.delete_folder"):
            steps = dp.remove(CONFIG, mock.MagicMock(), s, out=lambda *_: None)
        names = [n for k, n in steps if k == "schema"]
        self.assertIn("`cat`.`silver_db_t1` (CASCADE)", names)
        self.assertIn("`cat`.`silver_db_t3` (CASCADE)", names)
        self.assertFalse(any("silver_db_t2" in n or "`other`" in n for n in names))   # not there, not this deployment's
        self.assertTrue(names[-1].startswith("`cat`.`silver`"))                         # the silver schema still last

    def test_a_kept_silver_schema_has_no_per_member_drops(self):
        kept = tuple((k, n, i, False if n == "`cat`.`silver`" else c, d) for k, n, i, c, d in self.ROWS)
        s = Recorder([(r"SHOW SCHEMAS", [("silver",), ("silver_db_t1",)]), (r"SELECT kind, name", list(kept))])
        with mock.patch("lfc_rest.Rest.of", return_value=mock.MagicMock()), \
             mock.patch("lfc_change_source.jobs.delete_job"), mock.patch("lfc_change_source.jobs.delete_folder"):
            steps = dp.remove(CONFIG, mock.MagicMock(), s, out=lambda *_: None)
        self.assertFalse(any("silver_db_t1" in n for _, n in steps))   # not this deployment's: left alone

    def test_delete_runs_each_step(self):
        s = Recorder([(r"SHOW SCHEMAS", [("silver",)]), (r"SELECT kind, name", list(self.ROWS))])
        api = mock.MagicMock()
        with mock.patch("lfc_rest.Rest.of", return_value=api), \
             mock.patch("lfc_change_source.jobs.delete_job") as dj, \
             mock.patch("lfc_change_source.jobs.delete_folder") as df:
            dp.remove(CONFIG, mock.MagicMock(), s, delete=True, out=lambda *_: None)
        dj.assert_called_once_with(api, 11)
        df.assert_called_once_with(api, "/Workspace/f")
        api.delete.assert_called_once_with("/api/2.0/pipelines/pid1")
        self.assertEqual([x for x in s.statements if x.startswith("DROP")],
                         ["DROP SCHEMA IF EXISTS `cat`.`ctl` CASCADE", "DROP SCHEMA IF EXISTS `cat`.`silver` CASCADE"])


    def test_gateway_without_id_found_by_name(self):
        s = Recorder([(r"SHOW SCHEMAS", [("silver",)]), (r"SELECT kind, name", [("gateway", "g2", None, True, "{}")])])
        with mock.patch("lfc_rest.Rest.of", return_value=mock.MagicMock()), \
             mock.patch("lfc_gateway_control.fanin_cdc.named", return_value=["pid2"]):
            steps = dp.remove(CONFIG, mock.MagicMock(), s, out=lambda *_: None)
        self.assertIn(("gateway", "g2 pid2"), steps)
        s = Recorder()
        dp._record(s, CONFIG, "gateway", "g2", None, True)
        self.assertIn("CAST(NULL AS STRING) AS id", s.statements[0])
        s = Recorder([(r"SHOW SCHEMAS", [("silver",)]), (r"SELECT kind, name", [("gateway", "g2", "None", True, "{}")])])
        self.assertIsNone(dp.manifest(s, CONFIG)[0]["id"])

    def test_pipeline_deleted_before_gateways(self):
        rows = [("gateway", "g1", "pid1", True, "{}"), ("pipeline", "hp", "hid", True, "{}"),
                ("pipeline", "other", "oid", False, "{}")]
        s = Recorder([(r"SHOW SCHEMAS", [("silver",)]), (r"SELECT kind, name", rows)])
        with mock.patch("lfc_rest.Rest.of", return_value=mock.MagicMock()), \
             mock.patch("lfc_change_source.pipeline.delete") as de, mock.patch.object(fh, "stop_idle") as idle:
            steps = dp.remove(CONFIG, mock.MagicMock(), s, delete=True, out=lambda *_: None)
        self.assertEqual([k for k, _ in steps][:3], ["stop pipeline", "pipeline", "gateway"])
        self.assertEqual([c.args[1] for c in de.call_args_list], ["hid", "pid1"])  # not oid: there before
        idle.assert_called_once_with(mock.ANY, "hid")                              # stopped, checked idle first

    def test_stop_and_status_go_through_the_owners(self):
        rows = [("gateway", "g1", "pid1", True, "{}"), ("pipeline", "hp", "hid", True, "{}"), ("job", "j", "7", True, "{}")]
        s = Recorder([(r"SHOW SCHEMAS", [("silver",)]), (r"SELECT kind, name", rows)])
        order = mock.MagicMock()
        with mock.patch("lfc_rest.Rest.of", return_value=mock.MagicMock()), \
             mock.patch("lfc_change_source.pipeline.stop", order.stop), \
             mock.patch("lfc_change_source.jobs.pause", order.pause), \
             mock.patch("lfc_change_source.jobs.runs", return_value=[{"run_id": 9}]), \
             mock.patch("lfc_change_source.jobs.cancel", order.cancel):
            dp.stop(CONFIG, mock.MagicMock(), s, out=lambda *_: None)
        self.assertEqual([c[0] for c in order.mock_calls][:2], ["pause", "cancel"])   # jobs before the pipelines
        self.assertEqual(order.cancel.call_args.args[1], 9)
        self.assertEqual(sorted(c.args[1] for c in order.stop.call_args_list), ["hid", "pid1"])
        dep = {"deploy": {"gateways": [], "hot": [], "tables": [], "log": "`c`.`s`.cdc_log"}}
        rows = [("deploy", "src_conn_5", "src_conn_5", True, json.dumps({**dep, "epoch": 5, "src": "/Workspace/c/abc"})), ("gateway", "g1", "pid1", True, '{"tables": 10}'),
                ("job", "j", "7", True, "{}")]
        s = Recorder([(r"SHOW SCHEMAS", [("silver",)]), (r"SELECT kind, name", rows)])
        with mock.patch("lfc_rest.Rest.of", return_value=mock.MagicMock()), \
             mock.patch("lfc_change_source.pipeline.get", return_value={"state": "IDLE"}), \
             mock.patch("lfc_change_source.jobs.runs", return_value=[{"state": {"result_state": "SUCCESS"}}]):
            got = dp.status(CONFIG, mock.MagicMock(), s)
        self.assertEqual(got["gateways"]["g1"]["state"], "IDLE")
        self.assertEqual(got["jobs"]["j"]["last"], "SUCCESS")
        self.assertEqual(got["code"], "/Workspace/c/abc")                         # the code folder it runs from

    def test_another_configs_deployment_refused(self):
        rows = [("deploy", "other_conn_5", "other_conn_5", True, "{}"), ("job", "j", "1", True, "{}")]
        for fn in (dp.remove, dp.stop):
            s = Recorder([(r"SHOW SCHEMAS", [("silver",)]), (r"SELECT kind, name", rows)])
            with mock.patch("lfc_rest.Rest.of", return_value=mock.MagicMock()), self.assertRaises(dp.Refused):
                fn(CONFIG, mock.MagicMock(), s, out=lambda *_: None)
        s = Recorder([(r"SHOW SCHEMAS", [("silver",)]), (r"SELECT kind, name", rows)])
        with self.assertRaises(dp.Refused):
            dp.run_work(CONFIG, None, s, "land")

    def test_kept_silver_schema_drops_the_record(self):
        rows = [r for r in self.ROWS if r[1] != "`cat`.`silver`"]
        s = Recorder([(r"SHOW SCHEMAS", [("silver",)]), (r"SELECT kind, name", rows)])
        with mock.patch("lfc_rest.Rest.of", return_value=mock.MagicMock()), \
             mock.patch("lfc_change_source.jobs.delete_job"), mock.patch("lfc_change_source.jobs.delete_folder"):
            steps = dp.remove(CONFIG, mock.MagicMock(), s, delete=True, out=lambda *_: None)
        self.assertEqual(steps[-1], ("table", "`cat`.`silver`.`_flowthrough_deploy`"))
        self.assertIn("DROP TABLE IF EXISTS `cat`.`silver`.`_flowthrough_deploy`", s.statements)

    def test_a_secret_already_gone_is_removed_and_the_steps_after_it_still_go(self):   # B27
        class NotFound(Exception):   # the SDK's: the producer never started, so its secret was never made
            pass
        rows = list(self.ROWS) + [("producer", "dbz-ft-1", "/Volumes/c/s/v/dbz-x", True, '{"secret": "ft-1-dbz-password"}')]
        s = Recorder([(r"SHOW SCHEMAS", [("silver",)]), (r"SELECT kind, name", rows)])
        api = mock.MagicMock()
        api.post.side_effect = NotFound("Secret ft-1-dbz-password does not exist")
        said = []
        with mock.patch("lfc_rest.Rest.of", return_value=api), \
             mock.patch.object(dp, "debezium_of", return_value={"zerobus.secret_scope": "scope"}), \
             mock.patch("lfc_change_source.jobs.active_runs", return_value=[]), \
             mock.patch("lfc_change_source.jobs.delete_job") as dj, \
             mock.patch("lfc_change_source.jobs.delete_folder") as df, \
             mock.patch("lfc_change_source.pipeline.delete") as pd:
            dp.remove(CONFIG, mock.MagicMock(), s, delete=True, out=said.append)
        api.post.assert_called_once()   # the secret's delete was tried, once
        dj.assert_called_once()
        df.assert_called_once()
        pd.assert_called_once()
        self.assertIn("DROP SCHEMA IF EXISTS `cat`.`silver` CASCADE", s.statements)   # the last step still ran
        self.assertFalse(any(x.startswith("failed") for x in said))

    def test_a_real_failure_is_said_at_the_end_and_the_rest_still_goes(self):   # B27
        s = Recorder([(r"SHOW SCHEMAS", [("silver",)]), (r"SELECT kind, name", list(self.ROWS))])
        said = []
        with mock.patch("lfc_rest.Rest.of", return_value=mock.MagicMock()), \
             mock.patch("lfc_change_source.jobs.delete_job", side_effect=RuntimeError("job is busy")), \
             mock.patch("lfc_change_source.jobs.delete_folder") as df, \
             mock.patch("lfc_change_source.pipeline.delete"):
            with self.assertRaises(dp.RemoveFailed) as cm:
                dp.remove(CONFIG, mock.MagicMock(), s, delete=True, out=said.append)
        self.assertIn("job j1", str(cm.exception))
        self.assertIn("RuntimeError: job is busy", str(cm.exception))
        self.assertIn("failed job j1: RuntimeError: job is busy", said)   # reported at the end
        df.assert_called_once()   # the folder still went
        # the record and its schema stay after a real failure: a retried remove finds the job that failed
        self.assertFalse(any(x.startswith("DROP SCHEMA IF EXISTS `cat`.`silver`") for x in s.statements))
        self.assertTrue(any(x.startswith("kept (a step failed") and "schema `cat`.`silver`" in x for x in said))

    def test_a_stop_that_failed_keeps_what_runs_from_under_it(self):   # B27: a producer still running is not deleted under
        rows = list(self.ROWS) + [("producer", "dbz-ft-1", "/Volumes/c/s/v/dbz-x", True, '{"secret": "ft-1-dbz-password"}')]
        s = Recorder([(r"SHOW SCHEMAS", [("silver",)]), (r"SELECT kind, name", rows)])
        api = mock.MagicMock()
        said = []
        with mock.patch("lfc_rest.Rest.of", return_value=api), \
             mock.patch.object(dp, "debezium_of", return_value={"zerobus.secret_scope": "scope"}), \
             mock.patch.object(dp, "stop_debezium", side_effect=RuntimeError("no stop in time")), \
             mock.patch("lfc_change_source.jobs.delete_job") as dj, \
             mock.patch("lfc_change_source.jobs.delete_folder") as df, \
             mock.patch("lfc_change_source.pipeline.delete") as pd:
            with self.assertRaises(dp.RemoveFailed) as cm:
                dp.remove(CONFIG, mock.MagicMock(), s, delete=True, out=said.append)
        self.assertIn("debezium dbz-ft-1: RuntimeError: no stop in time", str(cm.exception))
        dj.assert_not_called()   # the job, the folder and the gateways run from it: kept
        df.assert_not_called()
        pd.assert_not_called()
        api.post.assert_not_called()   # its secret too
        self.assertFalse(any(x.startswith("DROP") for x in s.statements))
        self.assertTrue(any(x.startswith("kept (a step failed, so the rest waits") and "job j1" in x for x in said))

    def test_main_exits_non_zero_when_a_step_failed(self):   # B27: the CLI's exit code
        import contextlib
        import io
        import tempfile
        from lfc_flowthrough import skill_paths as sk
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "flowthrough.yaml")
            with open(path, "w") as f:
                f.write(json.dumps(CONFIG))   # YAML's JSON subset: the file's text, as flowthrough_deploy reads it
            s = Recorder([(r"SHOW SCHEMAS", [("silver",)]), (r"SELECT kind, name", list(self.ROWS))])
            err = io.StringIO()
            sdk = mock.MagicMock()   # the SDK isn't needed for this: main's client and config are stand-ins
            with mock.patch.object(sk, "add"), \
                 mock.patch.dict(sys.modules, {"databricks": sdk, "databricks.sdk": sdk.sdk,
                                               "databricks.sdk.core": sdk.sdk.core}), \
                 mock.patch("lfc_change_source.engine.Warehouse.pick", return_value=s), \
                 mock.patch("lfc_rest.Rest.of", return_value=mock.MagicMock()), \
                 mock.patch("lfc_change_source.jobs.delete_job", side_effect=RuntimeError("job is busy")), \
                 mock.patch("lfc_change_source.jobs.delete_folder"), mock.patch("lfc_change_source.pipeline.delete"), \
                 contextlib.redirect_stderr(err):
                rc = dp.main(["remove", path, "--delete"])
        self.assertEqual(rc, 1)
        self.assertIn("remove failed: 1 of", err.getvalue())
        self.assertIn("job j1", err.getvalue())

class Round(unittest.TestCase):
    D: ClassVar[dict] = {"catalog": "cat", "control": "ctl", "silver": "silver", "log": "`cat`.`ctl`.cdc_log", "database": "db",
         "tables": ["a", "b"], "gateways": [{"name": "g", "id": "p", "connection": "c", "tenants": ["t1"]}]}

    def test_silver_waits_for_every_snapshot(self):
        with mock.patch.object(fr, "_copy", return_value=({"copied": 0}, {("t1", "a"): ("x", "1")},
                                                          {("t1", "a"): ({}, "/r", {}), ("t1", "b"): ({}, "/r", {})})):
            got = fr.silver(None, Recorder(), self.D)
        self.assertIsNone(got["silver"])
        self.assertEqual(got["first_missing"], [("t1", "b")])

    def _gw(self, tenants=("t1",)):
        d = {**self.D, "control": f"ctl_{id(self)}", "gateways": [{"name": "g", "id": "p", "connection": "c",
                                                                    "tenants": list(tenants)}]}
        ent = {(t, x): (d["gateways"][0], "/V/g", {"id": f"{t}_{x}", "keys": ["id"], "columns": [("id", "INT", "C1")]})
               for t in tenants for x in d["tables"]}
        return d, ent

    def test_snapshots_one_statement_a_copy_positions_batched(self):
        d, ent = self._gw(("t1", "t2"))
        s = Recorder([(r"binaryFile", [("t1_a", "100"), ("t1_b", "100"), ("t2_a", "100"), ("t2_b", "100")]),
                      (r"UNION ALL", [("t1_a", "s1"), ("t1_b", "s1"), ("t2_a", "s1"), ("t2_b", "s2")]),
                      (r"FROM `cat`.`ctl_\d+`.`_snapshots`", [("t2", "b", "x", "s2")])])
        with mock.patch.object(fr, "_entries", return_value=ent):
            got = fr.snapshots(None, s, d)
        self.assertEqual((got["copied"], got["failed"], got["waiting_count"]), (3, 0, 0))   # t2.b: copied before
        ctas = [q for q in s.statements if q.startswith("CREATE OR REPLACE TABLE")]
        self.assertEqual(len(ctas), 3)                                                        # one statement a copy
        self.assertTrue(all("/snapshot/t" in q and "/100/'" in q and "SELECT max(" not in q for q in ctas))
        self.assertEqual(sum("max(__sequence)" in q for q in s.statements), 1)               # every position at once
        self.assertFalse(any(q.startswith(("SELECT count(*)", "DESCRIBE DETAIL")) for q in s.statements))
        self.assertEqual(sum(q.startswith("INSERT INTO") for q in s.statements), 1)
        n = len(s.statements)
        with mock.patch.object(fr, "_entries", return_value=ent):
            fr.snapshots(None, s, d)
        self.assertFalse(any(q.startswith("CREATE SCHEMA") for q in s.statements[n:]))      # state made once a process

    def test_a_snapshot_not_staged_yet_waits_not_fails(self):
        d, ent = self._gw()
        s = Recorder([(r"binaryFile", [("t1_a", "100")]), (r"UNION ALL|max\(__sequence\)", [("t1_a", "s1")])])
        with mock.patch.object(fr, "_entries", return_value=ent):
            got = fr.snapshots(None, s, d)
        self.assertEqual((got["copied"], got["failed"], got["waiting"]), (1, 0, [("t1", "b")]))   # no data file: waits
        def gone(q, args=None):
            if q.startswith("CREATE OR REPLACE"):
                raise RuntimeError("[CF_PATH_DOES_NOT_EXIST_FOR_READ_FILES] /V/g/snapshot/t1_a/100/")
            return Recorder.sql(s, q, args)
        s.statements, s.sql = [], gone
        with mock.patch.object(fr, "_entries", return_value=ent):
            got = fr.snapshots(None, s, {**d, "control": d["control"] + "x"})
        self.assertEqual((got["copied"], got["failed"], got["waiting_count"]), (0, 0, 2))

    def test_a_dropped_connection_retried_a_real_error_reported(self):
        d, ent = self._gw()
        calls = []
        s = Recorder([(r"binaryFile", [("t1_a", "100"), ("t1_b", "100")]), (r"UNION ALL", [("t1_a", "s1"), ("t1_b", "s1")])])
        base = s.sql
        def flaky(q, args=None):
            if q.startswith("CREATE OR REPLACE"):
                calls.append(q)
                if "t1__a" in q and len([c for c in calls if "t1__a" in c]) == 1:
                    raise ConnectionError("Connection reset by peer")
                if "t1__b" in q:
                    raise RuntimeError("PERMISSION_DENIED: no SELECT")
            return base(q, args)
        s.sql = flaky
        with mock.patch.object(fr, "_entries", return_value=ent), mock.patch.object(fr.time, "sleep"):
            got = fr.snapshots(None, s, d)
        self.assertEqual((got["copied"], got["failed"]), (1, 1))
        self.assertEqual(len([c for c in calls if "t1__b" in c]), 1)                           # not retried
        self.assertIn("PERMISSION_DENIED", got["first_failures"][0][1])

    def test_copy_threads_follow_the_warehouse(self):
        self.assertEqual(fr.copy_threads(Recorder()), fr.COPY_THREADS)                         # Spark: no warehouse
        wh = types.SimpleNamespace(id="w1", api=mock.MagicMock(get=mock.MagicMock(return_value={"max_num_clusters": 2})))
        self.assertEqual(fr.copy_threads(wh), 2 * fr.WAREHOUSE_SLOTS)
        wh.api.get.return_value = {"max_num_clusters": 9}
        self.assertEqual(fr.copy_threads(wh), 2 * fr.WAREHOUSE_SLOTS)                          # read once per warehouse
        big = types.SimpleNamespace(id="w2", api=mock.MagicMock(get=mock.MagicMock(return_value={"max_num_clusters": 9})))
        self.assertEqual(fr.copy_threads(big), fr.MAX_THREADS)
        self.assertEqual(big.api.get.call_count, 1)

    def test_gateway_without_id_refused(self):
        with self.assertRaises(RuntimeError):
            fr.producer(None, None, self.D, {"name": "g", "id": None, "connection": "c", "tenants": ["t1"]})

    def test_integrated_land_starts_the_next_update_first(self):
        prod = mock.MagicMock()
        prod.return_value.land.return_value = 5
        with mock.patch.object(fr, "producer", prod), mock.patch("lfc_rest.Rest.of"), \
             mock.patch("lfc_change_source.pipeline.get", side_effect=[{"state": "IDLE"}, {"state": "RUNNING"}]), \
             mock.patch("lfc_change_source.pipeline.start_update", return_value="u9") as st:
            d = {**self.D, "route": "integrated_cdc"}
            self.assertEqual(fr.land(None, None, d)["g"]["update"], "u9")
            self.assertIsNone(fr.land(None, None, d)["g"]["update"])              # one running: left to finish
        st.assert_called_once_with(mock.ANY, "p", validate_only=True)
        with mock.patch.object(fr, "producer", prod), \
             mock.patch("lfc_change_source.pipeline.start_update") as st:
            self.assertNotIn("update", fr.land(None, None, self.D)["g"])         # gateway route: no update
        st.assert_not_called()

    def test_cursor_sequences_order_as_numbers(self):
        self.assertLess(fr.seq_key("9"), fr.seq_key("10"))
        self.assertLess(fr.seq_key("000003E4000000700017"), fr.seq_key("000003E500001E18003D"))

    def test_bulk_method_and_hot_chosen(self):
        d = {**self.D, "method": "merge_round", "hot": [{"name": "hp", "id": "h", "flows": ["b"], "tables_json": "/j"}]}
        self.assertEqual(fr.chosen(d), {"a": "merge_round", "b": "auto_cdc"})
        self.assertEqual(fr.chosen({**self.D, "method": None}), {})                # none: routing's own

    def test_a_tables_own_method_and_absent_pairs(self):
        d = {**self.D, "method": "merge_round", "methods": {"b": "merge_changed"},
             "gateways": [{"name": "g", "id": "p", "connection": "c", "tenants": ["t1", "t2"]}], "absent": [["t2", "b"]]}
        self.assertEqual(fr.chosen(d), {"a": "merge_round", "b": "merge_changed"})
        self.assertEqual(fr.pairs(d, ["t1", "t2"]), [("t1", "a"), ("t1", "b"), ("t2", "a")])
        with mock.patch.object(fr, "_copy", return_value=({"copied": 0}, {("t1", "a"): ("x", "1")},
                                                          {k: ({}, "/r", {}) for k in fr.pairs(d, ["t1", "t2"])})):
            got = fr.silver(None, Recorder(), d)
        self.assertEqual(got["missing"], 2)                                      # t2.b is absent, not waited for
        self.assertEqual(sorted(got["first_missing"]), [("t1", "b"), ("t2", "a")])

    def test_hot_sync_restarts_only_on_a_new_list(self):
        d = {**self.D, "hot": [{"name": "hp", "id": "h", "flows": ["b"], "tables_json": "/j"}]}
        entry = {"target": "b", "keys": ["_source", "id"], "logs": ["l"]}
        api = mock.MagicMock()
        with mock.patch("lfc_rest.Rest.of", return_value=api), \
             mock.patch("lfc_change_source.jobs.upload_file") as up, \
             mock.patch("lfc_change_source.pipeline.spec", return_value={"name": "hp", "continuous": False}), \
             mock.patch("lfc_change_source.pipeline.edit") as ed, \
             mock.patch("lfc_change_source.pipeline.newest_update", return_value=None), \
             mock.patch("lfc_change_source.pipeline.start_update") as st:
            s = Recorder([(r"SELECT name, max_by", [("hp", '[{"target": "b"}]')])])
            got = fh.hot_sync(None, s, d, [entry, {"target": "a"}])
            self.assertTrue(got["hp"]["started"])
            self.assertEqual(got["hp"]["refresh"], ["b"])                           # its entry changed: rebuilt
            self.assertTrue(ed.call_args.args[2]["continuous"])
            self.assertIn(b'"target": "b"', up.call_args.args[2])
            st.assert_called_once()
            s = Recorder([(r"SELECT name, max_by", [("hp", '[{"target": "b", "keys": ["_source", "id"], "logs": ["l"]}]')])])
            got = fh.hot_sync(None, s, d, [entry])
            self.assertFalse(got["hp"]["started"])                                  # the same list: left as it is
            st.assert_called_once()

    def test_debezium_round_is_the_shared_applier(self):
        from lfc_change_source.cdc_log import CdcLog
        d = {**self.D, "route": "debezium_zerobus", "source_type": "postgresql", "volume": "/Volumes/cat/ctl/debezium",
             "gateways": []}
        members = {"a": {"dbz_pg.t1": CdcLog("dbz_pg.t1", "cat.ctl.cdc_log", "a", "dbz_pg.t1.a", ["id"], {"id": "INT"})}}
        with mock.patch("lfc_flowthrough.dbz_landing.inputs", return_value=(members, {}, {}, {})) as inp, \
             mock.patch("lfc_log_silver.flowthrough.step", return_value={"routes": {"merge": 1}, "moves": []}) as step, \
             mock.patch("lfc_fanin.fanin.create") as no_fanin:
            got = job.run("w", mock.MagicMock(), d, "silver")
        no_fanin.assert_not_called()   # one applier: the fan-in's silver isn't built
        inp.assert_called_once()
        self.assertEqual(sorted(step.call_args.args[2]), ["a"])
        self.assertEqual((got["routes"], got["moves"]), ({"merge": 1}, 0))

    def test_debezium_round_takes_the_deployments_history_and_method(self):   # as the gateway route's chosen()
        d = {**self.D, "route": "debezium_zerobus", "source_type": "postgresql", "volume": "/v", "gateways": [],
             "history": False, "method": "merge_changed"}
        from lfc_change_source.cdc_log import CdcLog
        members = {"a": {"db.t1": CdcLog("dbz_pg.t1", "cat.ctl.cdc_log", "a", "dbz_pg.t1.a", ["id"], {"id": "INT"})}}
        with mock.patch("lfc_flowthrough.dbz_landing.inputs", return_value=(members, {}, {}, {})), \
             mock.patch("lfc_log_silver.flowthrough.step", return_value={}) as step:
            job.run("w", mock.MagicMock(), d, "silver")
        pol = step.call_args.args[4]
        self.assertEqual((pol.history, pol.snapshot_method), ((), "volume"))
        self.assertEqual(pol.silver_chosen, {"a": "merge_changed", "b": "merge_changed"})

    def test_debezium_land_is_not_a_round_of_its_own(self):
        d = {**self.D, "route": "debezium_zerobus", "source_type": "postgresql", "volume": "/v", "gateways": []}
        with self.assertRaises(ValueError):
            job.run("w", "s", d, "land")

    def test_names(self):
        self.assertEqual(fr.snap_schema(self.D), "`cat`.`ctl_snap`")
        self.assertEqual(fr.member(self.D, "t1"), "db.t1")
        with self.assertRaises(ValueError):
            job.run(None, None, self.D, "other")


DBZ_CONF = {"flowthrough.debezium.cluster": "my-classic", "flowthrough.debezium.slot": "postgres",
            "flowthrough.debezium.source_catalog": "/Volumes/cat/io/lfc.t1.json",
            "flowthrough.debezium.zerobus.client_id": "00000000-0000-0000-0000-000000000000",
            "flowthrough.debezium.zerobus.secret_scope": "my_scope"}
def dbz(tenants=("t1",), conf=None) -> dict:
    """The Debezium route's config: a PostgreSQL source on a classic cluster, its tenants of database lfc."""
    return v1(route="debezium_zerobus", tenants=tenants, database="lfc", source_type="POSTGRESQL", capture="cdc",
              extra=DBZ_CONF if conf is None else conf)


DBZ_CONFIG = dbz()


def schema_entry(uid: str, cols=(("id", "INT", "c1"), ("v", "STRING", "c2"))) -> dict:
    """A gateway_staging.schemas() entry: table id, keys, columns (name, SQL type, column id)."""
    return {"id": uid, "keys": ["id"], "columns": [list(c) for c in cols]}


ROOTS = [{"name": "gw1", "root": "/Volumes/cat/st/g1", "tenants": ["t1", "t2"],
          "schemas": {("db", "t1", "a"): schema_entry("u1a"), ("db", "t2", "a"): schema_entry("u2a"),
                      ("db", "t1", "b"): schema_entry("u1b")},
          "keys": {"u1a": ["c1"], "u2a": ["c1"], "u1b": ["c1"]}, "snapshots": {"u1a": "100", "u2a": "100"}},
         {"name": "gw2", "root": "/Volumes/cat/st/g2", "tenants": ["t3"],
          "schemas": {("db", "t3", "a"): schema_entry("u3a")}, "keys": {"u3a": ["c1"]}, "snapshots": {}}]


def hot_only_config(**over):
    return v1(extra={"flowthrough.mode": "auto_cdc"}, **over)


@unittest.skipIf(fp is None, "the tests repo checkout has no flowthrough_plan")
class HotOnly(unittest.TestCase):
    """T1 with real gateways: every table on AUTO CDC on the gateway route makes no job; apply starts the hot
    pipelines on the gateways' staging itself."""

    def test_no_job_only_on_the_gateway_route_with_every_table_hot(self):
        p = fp.plan(hot_only_config(), epoch=1000)
        self.assertEqual(p.jobs, [])
        self.assertEqual(dp.jobs_of(p), [])
        self.assertIn("no job: every table is on AUTO CDC", p.summary())
        self.assertEqual([h.source for h in p.hot], ["staging"])
        # integrated_cdc: its land job starts the validate-only update that stages; debezium: lists from the rounds
        self.assertEqual(dp.jobs_of(fp.plan(hot_only_config(route="integrated_cdc"), epoch=1000)), ["land", "silver"])
        dbz = fp.plan(hot_only_config(route="debezium_zerobus", source_type="POSTGRESQL", capture="cdc"), epoch=1000)
        self.assertEqual(dp.jobs_of(dbz), ["silver"])
        self.assertEqual(dp.jobs_of(a_plan(hot=["a"])), ["land", "silver"])   # b still on MERGE rounds

    def test_no_job_unless_the_tables_are_known(self):
        c = hot_only_config()
        for o in c["ingestion_definition"]["objects"]:
            o["schema"]["include_tables"] = [{"regex": ".*"}]
        self.assertEqual(dp.jobs_of(fp.plan(c, epoch=1000)), ["land", "silver"])   # a table could still be MERGE

    def test_apply_makes_no_job_and_starts_the_hot_pipelines_last(self):
        s = Recorder()
        prod = mock.MagicMock()
        prod.return_value.start.return_value = {}
        prod.return_value.gateway_id = "gw-id"
        cfg = hot_only_config()
        plan = fp.plan(cfg, epoch=1000)
        said, order = [], []
        got = {"pipelines": {"src_conn_hot_1000": {"flows": 2, "started": True}}, "not_auto_cdc": [],
               "unstaged": [["t3", "b"]], "unstaged_count": 1}

        def wait(w, session, d, wait_s, out):
            order.append("hot_wait")
            self.assertEqual([g["id"] for g in d["gateways"]], ["gw-id", "gw-id"])   # the gateways' ids filled in
            self.assertEqual(d["hot"][0]["id"], "hot-id")
            self.assertEqual(wait_s, 60)
            return got
        with self._patches(plan)[0], self._patches(plan)[1], \
             mock.patch("lfc_gateway_control.producer.GatewayProducer", prod), \
             mock.patch.object(dp, "upload", return_value=3), \
             mock.patch("lfc_change_source.jobs.upsert_job") as up, \
             mock.patch("lfc_gateway_control.gateway_task.grant_view"), \
             mock.patch("lfc_change_source.land.ensure_log"), \
             mock.patch("lfc_change_source.pipeline.find", return_value=[]), \
             mock.patch("lfc_change_source.pipeline.create", return_value="hot-id"), \
             mock.patch.object(fh, "hot_wait", side_effect=wait):
            dp.apply(cfg, mock.MagicMock(), s, yes=True, out=said.append, hot_wait_s=60)
        up.assert_not_called()
        self.assertEqual(order, ["hot_wait"])
        self.assertIn("the code folder, 1 hot pipeline, 0 jobs (", next(x for x in said if "Will make" in x))
        self.assertIn("hot pipeline src_conn_hot_1000: 2 flows, started", said)
        self.assertTrue(any("1 (tenant, table) pair(s) not staged yet (e.g. t3.b)" in x for x in said))
        kinds = [re.search(r"SELECT '(\w+)' AS kind", x).group(1) for x in s.statements if x.startswith("MERGE INTO")]
        self.assertEqual(kinds[-1], "deploy")                                      # no job row
        self.assertIn('"hot_up_s"', said[-1])

    def _patches(self, plan):
        return Apply._patches(self, plan)

    def test_run_hot_reads_the_record_and_refuses_change_log_pipelines(self):
        d = {"hot": [{"name": "hp", "source": "staging"}], "gateways": []}
        rows = [("deploy", "src_conn_1000", "src_conn_1000", True, json.dumps({"deploy": d}))]
        s = Recorder([(r"SHOW SCHEMAS", [("silver",)]), (r"SELECT kind, name", rows)])
        with mock.patch.object(fh, "hot_wait", return_value={"pipelines": {}, "not_auto_cdc": []}) as w:
            dp.run_hot(CONFIG, "W", s, wait_s=5, out=lambda *_: None)
        self.assertEqual(w.call_args.args[:3], ("W", s, d))
        rows[0] = ("deploy", "src_conn_1000", "src_conn_1000", True, json.dumps({"deploy": {"hot": [{"name": "hp", "source": "change_log"}]}}))
        with self.assertRaisesRegex(dp.Refused, "rounds job gives their lists"):
            dp.run_hot(CONFIG, "W", Recorder([(r"SHOW SCHEMAS", [("silver",)]), (r"SELECT kind, name", rows)]))

    def test_unstaged_pairs(self):
        d = {"database": "db", "absent": [["t2", "b"]], "hot": [{"name": "hp", "flows": ["a", "b"]}]}
        # t1.b has a schema entry but no snapshot; t2.b is absent; gw2's t3 has a's entry, no snapshot, no b
        self.assertEqual(fh.unstaged(d, ROOTS), [("t1", "b"), ("t3", "a"), ("t3", "b")])
        self.assertEqual(fh.unstaged(d, [{"name": "gw1", "tenants": ["t1"], "error": "no staging yet"}]),
                         [("t1", "a"), ("t1", "b")])

    def test_hot_wait_polls_until_staged_then_hot_up_once(self):
        d = {"database": "db", "absent": [], "hot": [{"name": "hp", "flows": ["a"], "source": "staging"}]}
        late = [{**ROOTS[0], "tenants": ["t1"], "snapshots": {}}]
        ready = [{**ROOTS[0], "tenants": ["t1"]}]
        now = [0.0]
        with mock.patch.object(fh, "staging_roots", side_effect=[late, late, ready]) as sr, \
             mock.patch.object(fh, "hot_up", return_value={"pipelines": {}, "not_auto_cdc": []}) as hu:
            got = fh.hot_wait(None, None, d, wait_s=100, every_s=10, out=lambda *_: None, clock=lambda: now[0],
                              sleep=lambda s: now.__setitem__(0, now[0] + s))
        self.assertEqual(sr.call_count, 3)
        self.assertIs(hu.call_args.kwargs["roots"], ready)                         # staging read once more, not again
        self.assertEqual(got["unstaged_count"], 0)
        now[0] = 0.0
        with mock.patch.object(fh, "staging_roots", return_value=late), \
             mock.patch.object(fh, "hot_up", return_value={"pipelines": {}, "not_auto_cdc": []}):
            got = fh.hot_wait(None, None, d, wait_s=25, every_s=10, out=lambda *_: None, clock=lambda: now[0],
                              sleep=lambda s: now.__setitem__(0, now[0] + s))
        self.assertEqual((got["unstaged"], now[0]), ([["t1", "a"]], 30.0))          # started on what is there

    def test_stop_idle_refuses_an_active_update(self):
        api = mock.MagicMock()
        with mock.patch("lfc_change_source.pipeline.stop") as st, \
             mock.patch("lfc_change_source.pipeline.newest_update", return_value="u1"), \
             mock.patch("lfc_change_source.pipeline.get_update", return_value={"state": "RUNNING"}):
            with self.assertRaisesRegex(RuntimeError, "update u1 still RUNNING after stop; not deleted"):
                fh.stop_idle(api, "p1")
        st.assert_called_once_with(api, "p1")
        api.poll_until.assert_called_once()


@unittest.skipIf(fp is None, "the tests repo checkout has no flowthrough_plan")
class HotStaging(unittest.TestCase):
    """T1: on a route a gateway stages, the hot pipelines read the gateways' staging, not the change log."""

    def test_the_record_and_the_spec_name_the_source(self):
        h = dp.record_of(a_plan(hot=["a"]))["hot"][0]
        self.assertEqual(h["source"], "staging")
        self.assertEqual(h["gateways"], [g.name for g in a_plan(hot=["a"]).gateways])
        s = fh.spec(fp.names(a_plan(hot=["a"])), {**h, "tables_json": "/j"}, "/Workspace/x")
        self.assertEqual(s["configuration"]["cdc.source"], "staging")
        d = dp.record_of(a_plan(hot=["a"], route="debezium_zerobus", source_type="POSTGRESQL", capture="cdc"))
        self.assertEqual(d["hot"][0]["source"], "change_log")

    def test_staging_logs_one_entry_a_gateway_its_own_keys_no_replays(self):
        e = {"target": "a", "destinations": ["db.t1.a", "db.t3.a"], "logs": ["`cat`.`ctl`.cdc_log"], "replays_s": 30}
        got = fh.staging_logs([e], ROOTS)[0]
        self.assertEqual(got["logs"], [{"gateway_root": "/Volumes/cat/st/g1", "gateway": "gw1", "keys": {"u1a": ["c1"]}},
                                       {"gateway_root": "/Volumes/cat/st/g2", "gateway": "gw2", "keys": {"u3a": ["c1"]}}])
        self.assertNotIn("replays_s", got)
        self.assertEqual(e["logs"], ["`cat`.`ctl`.cdc_log"])                     # the round's entry left as it was

    def test_staging_entries_need_no_round(self):
        d = {"database": "db", "log": "`cat`.`ctl`.cdc_log", "absent": [["t2", "a"]],
             "hot": [{"name": "hp", "flows": ["a"], "source": "staging"}]}
        got = fh.staging_entries(d, ROOTS)
        self.assertEqual([x["target"] for x in got], ["a"])
        a = got[0]
        self.assertEqual(a["destinations"], ["db.t1.a", "db.t3.a"])               # t2 lacks a
        self.assertEqual(a["keys"], ["_source", "id"])
        self.assertEqual([x["gateway"] for x in a["logs"]], ["gw1", "gw2"])
        snap = a["snapshot"]
        # the newest snapshot folder only; t3's isn't staged yet: its changes now, its snapshot in a later list
        self.assertEqual([(x["path"], x["source"]) for x in snap["staging"]],
                         [("/Volumes/cat/st/g1/snapshot/u1a/100/", "db.t1")])
        self.assertEqual(snap["staging"][0]["columns"], [["c1", "id"], ["c2", "v"]])
        self.assertEqual(snap["position_sql"], "nullif(__sequence, '')")
        self.assertIn("CAST(`id` AS INT) AS `id`", snap["exprs"])

    def test_hot_sync_moves_a_staging_pipelines_list_and_waits_without_staging(self):
        d = {"catalog": "cat", "control": "ctl", "gateways": [{"name": "gw1"}, {"name": "gw2"}],
             "hot": [{"name": "hp", "id": "h", "flows": ["a"], "tables_json": "/j", "source": "staging",
                      "gateways": ["gw1"]}]}
        entry = {"target": "a", "destinations": ["db.t1.a"], "keys": ["_source", "id"], "logs": ["`cat`.`ctl`.cdc_log"]}
        api = mock.MagicMock()
        with mock.patch("lfc_rest.Rest.of", return_value=api), \
             mock.patch("lfc_change_source.jobs.upload_file") as up, \
             mock.patch("lfc_change_source.pipeline.spec", return_value={"name": "hp", "continuous": True}), \
             mock.patch("lfc_change_source.pipeline.edit"), \
             mock.patch("lfc_change_source.pipeline.newest_update", return_value=None), \
             mock.patch("lfc_change_source.pipeline.start_update") as st:
            got = fh.hot_sync(None, Recorder(), d, [entry], roots=ROOTS)
            self.assertTrue(got["hp"]["started"])
            written = json.loads(up.call_args.args[2])
            self.assertEqual([x["gateway_root"] for x in written[0]["logs"]], ["/Volumes/cat/st/g1"])   # its gateway only
            st.reset_mock()
            got = fh.hot_sync(None, Recorder(), d, [entry], roots=[])
            self.assertEqual(got["hp"], {"flows": 1, "started": False, "waiting": "no gateway staging yet"})
            st.assert_not_called()                                               # no fallback to the change log
            got = fh.hot_sync(None, Recorder(), d, [entry], roots=[{"name": "gw1", "error": "no schema files"}])
            self.assertEqual(got["hp"]["waiting"], "staging not readable yet: gw1")   # its flows kept as they run
            st.assert_not_called()
            got = fh.hot_sync(None, Recorder(), d, [], roots=ROOTS)   # staging read, no hot table in it yet
            self.assertEqual(got["hp"], {"flows": 0, "started": False, "waiting": "no hot table staged yet"})
            st.assert_not_called()                                               # not started on an empty list

    def test_roots_of_a_rounds_entries(self):
        ent = {("t1", "a"): ({"name": "gw1", "tenants": ["t1"]}, "/r1", schema_entry("u1a")),
               ("t1", "b"): ({"name": "gw1", "tenants": ["t1"]}, "/r1", schema_entry("u1b"))}
        got = fh.roots_of({"database": "db"}, ent)
        self.assertEqual([(r["name"], r["root"], sorted(r["schemas"]), r["keys"]) for r in got],
                         [("gw1", "/r1", [("db", "t1", "a"), ("db", "t1", "b")], {"u1a": ["c1"], "u1b": ["c1"]})])

    def test_hot_up_refuses_integrated_cdc_and_change_log_pipelines(self):
        with self.assertRaisesRegex(ValueError, "validate-only update"):
            fh.hot_up(None, None, {"route": "integrated_cdc", "hot": []})
        with self.assertRaisesRegex(ValueError, "hp read the change log .route debezium_zerobus.: their lists come"):
            fh.hot_up(None, None, {"route": "debezium_zerobus", "hot": [{"name": "hp", "source": "change_log"}]})

    def test_staging_logs_only_the_gateways_that_stage_the_table(self):
        got = fh.staging_logs([{"target": "b", "destination": "db.t1.b", "logs": ["l"]}], ROOTS)[0]
        self.assertEqual([x["gateway"] for x in got["logs"]], ["gw1"])
        got = fh.staging_logs([{"target": "z", "destination": "db.t9.z", "logs": ["l"]}], ROOTS)[0]
        self.assertEqual([x["gateway"] for x in got["logs"]], ["gw1", "gw2"])   # none known yet: never no logs

    def test_a_staging_snapshot_has_every_members_columns(self):
        roots = [{**ROOTS[0], "schemas": {**ROOTS[0]["schemas"],
                                          ("db", "t2", "a"): schema_entry("u2a", (("id", "INT", "c1"), ("v", "STRING", "c2"),
                                                                                  ("w", "BIGINT", "c3")))}}]
        d = {"database": "db", "log": "l", "hot": [{"name": "hp", "flows": ["a"], "source": "staging"}]}
        snap = fh.staging_entries(d, roots)[0]["snapshot"]
        self.assertEqual(snap["columns"], ["_source", "id", "v", "w"])           # t2 added w
        self.assertEqual([x["columns"] for x in snap["staging"]],
                         [[["c1", "id"], ["c2", "v"], [None, "w"]], [["c1", "id"], ["c2", "v"], ["c3", "w"]]])
        self.assertIn("CAST(`w` AS BIGINT) AS `w`", snap["exprs"])

    def test_staging_entries_leave_out_a_table_auto_cdc_cant_keep(self):
        keyless = {**schema_entry("u1b"), "keys": []}
        roots = [{**ROOTS[0], "schemas": {("db", "t1", "b"): keyless}}]
        d = {"database": "db", "log": "l", "hot": [{"name": "hp", "flows": ["b"], "source": "staging"}]}
        skipped = []
        self.assertEqual(fh.staging_entries(d, roots, skipped), [])
        self.assertEqual(skipped, [("b", "append")])

    def test_staging_roots_reads_each_gateways_schema_files(self):
        d = {"gateways": [{"name": "gw1", "id": "g1", "tenants": ["t1"]}, {"name": "gw2", "id": None},
                          {"name": "gw3", "id": "g3"}]}

        def schemas(session, root):
            if root.endswith("g3"):
                raise ValueError("staging laid out by name")
            return {("db", "t1", "a"): schema_entry("u1a")}
        with mock.patch("lfc_rest.Rest.of"), \
             mock.patch("lfc_watch.core.staging_root", side_effect=lambda api, gid: f"/Volumes/cat/st/{gid}"), \
             mock.patch("lfc_change_source.gateway_staging.schemas", side_effect=schemas) as sc, \
             mock.patch("lfc_change_source.gateway_staging.newest_snapshots", return_value={"u1a": "100"}):
            got = fh.staging_roots(None, "session", d)
        self.assertEqual([(r["name"], r["root"], r["keys"], r["snapshots"]) for r in got if not r.get("error")],
                         [("gw1", "/Volumes/cat/st/g1", {"u1a": ["c1"]}, {"u1a": "100"})])
        self.assertEqual([(r["name"], r.get("error")) for r in got[1:]],
                         [("gw2", "not made yet"), ("gw3", "staging laid out by name")])   # said, not fatal
        self.assertEqual(sc.call_count, 2)

    def test_staging_roots_reads_a_synthetic_gateways_own_root_as_is(self):
        d = {"gateways": [{"name": "syn-gw1", "id": None, "root": "/Volumes/cat/run/gw_staging_1/syn-gw1",
                           "tenants": ["t1"]},
                          {"name": "gw2", "id": "g2", "root": "/Volumes/ignored", "tenants": []}]}
        with mock.patch("lfc_rest.Rest.of"), \
             mock.patch("lfc_watch.core.staging_root", side_effect=lambda api, gid: f"/Volumes/cat/st/{gid}") as sr, \
             mock.patch("lfc_change_source.gateway_staging.schemas",
                        return_value={("db", "t1", "a"): schema_entry("u1a")}), \
             mock.patch("lfc_change_source.gateway_staging.newest_snapshots", return_value={}):
            got = fh.staging_roots(None, "session", d)
        self.assertEqual([(r["name"], r["root"], r.get("error")) for r in got],
                         [("syn-gw1", "/Volumes/cat/run/gw_staging_1/syn-gw1", None),
                          ("gw2", "/Volumes/cat/st/g2", None)])   # a real gateway's id wins over a root
        self.assertEqual([c.args[1] for c in sr.call_args_list], ["g2"])   # no pipeline asked for the synthetic one

    def test_newest_snapshots_one_listing_a_gateway(self):
        from lfc_change_source import gateway_staging as gs
        s = Recorder([(r"binaryFile", [("u1a", "200"), ("", None)])])
        self.assertEqual(gs.newest_snapshots(s, "/Volumes/cat/st/g1"), {"u1a": "200"})
        self.assertIn("read_files('/Volumes/cat/st/g1/snapshot/', format => 'binaryFile'", s.statements[0])


@unittest.skipIf(fp is None or not hasattr(fp, "debezium"), "the tests repo checkout has no configuration reader")
class Debezium(unittest.TestCase):
    def test_record_tenants_on_every_route(self):
        """The record's tenants (rounds.tenants_of) carry each tenant's label, source database and connection, with no
        gateway: debezium_zerobus's record has none, and its tenants are still read through the config's connection."""
        plan = fp.plan(dbz(tenants=("t1", "t2")), epoch=1000)
        d = dp.record_of(plan)
        self.assertEqual(d["gateways"], [])
        self.assertEqual(d["tenants"], [{"tenant": t, "label": f"lfc.{t}", "database": "lfc",
                                         "connection": plan.settings.connection} for t in ("t1", "t2")])
        g = dp.record_of(a_plan())
        self.assertEqual({t["tenant"]: t["connection"] for t in g["tenants"]},
                         {t: gw["connection"] for gw in g["gateways"] for t in gw["tenants"]})
        self.assertEqual([t["tenant"] for t in g["tenants"]], ["t1", "t2", "t3"])

    def test_run_in_ws_arguments(self):
        p = fp.plan(DBZ_CONFIG, epoch=1000)
        args = dp.debezium_args(p, "/Users/u/nb", "https://github.com/o/r/archive/abc.zip", "prof")
        got = {a: args[i + 1] for i, a in enumerate(args[:-1]) if a.startswith("--")}
        self.assertEqual((got["--schema"], got["--volume"], got["--engine"], got["--slot-name"]),
                         ("src_conn_1000", "debezium", "postgres", "ft-1000"))
        self.assertEqual((got["--classic-cluster"], got["--debezium-cluster"], got["--classic-slot"]),
                         ("my-classic", "my-classic", "postgres"))
        self.assertEqual((got["--source-schema"], got["--tables"], got["--classic-snapshot"]), ("t1", "a,b", "debezium"))
        self.assertEqual(got["--source-catalog"], "/Volumes/cat/io/lfc.t1.json")
        for flag in ("--capture", "--keep-running", "--no-dashboard"):
            self.assertIn(flag, args)
        self.assertEqual(args[args.index("--rounds") + 1], "0")                   # the silver job runs the rounds
        self.assertEqual(args[-2:], ["--profile", "prof"])
        self.assertEqual(dp.producer_folder(p), "/Volumes/cat/src_conn_1000/debezium/dbz-postgres-ft-1000")

    def test_run_in_ws_is_the_applier_producer(self):   # D9: no silver or snapshot of its own under FlowThrough
        args = dp.debezium_args(fp.plan(DBZ_CONFIG, epoch=1000), "/Users/u/nb", "pkg", None)
        self.assertIn("--under-flowthrough", args)
        self.assertIn("--no-dashboard", args)

    def test_outside_source_arguments(self):   # B14: Debezium on serverless or a named cluster, the source outside
        conf = {"flowthrough.debezium.host": "sql.example", "flowthrough.debezium.port": "1433",
                "flowthrough.debezium.user": "lfc", "flowthrough.debezium.password_key": "src-pw",
                "flowthrough.debezium.server_cluster": "srv",
                "flowthrough.debezium.zerobus.client_id": "00000000-0000-0000-0000-000000000000",
                "flowthrough.debezium.zerobus.secret_scope": "my_scope"}
        p = fp.plan(dbz(conf=conf), epoch=1000)
        args = dp.debezium_args(p, "/Users/u/nb", "pkg", "prof")
        got = {a: args[i + 1] for i, a in enumerate(args[:-1]) if a.startswith("--")}
        self.assertEqual((got["--host"], got["--port"], got["--user"], got["--password-key"]),
                         ("sql.example", "1433", "lfc", "src-pw"))
        self.assertEqual((got["--connection"], got["--debezium-cluster"]), ("src-conn", "srv"))
        for flag in ("--classic-cluster", "--classic-slot", "--capture"):
            self.assertNotIn(flag, args)                                       # the customer's own capture, no cluster
        self.assertEqual(got["--classic-snapshot"], "debezium")
        self.assertEqual(args[-2:], ["--profile", "prof"])
        bare = {k: v for k, v in conf.items() if k not in ("flowthrough.debezium.server_cluster",
                                                            "flowthrough.debezium.host", "flowthrough.debezium.port",
                                                            "flowthrough.debezium.user")}
        args = dp.debezium_args(fp.plan(dbz(conf=bare), epoch=1000), "/Users/u/nb", "pkg", None)
        self.assertNotIn("--debezium-cluster", args)                           # serverless, the connection's login
        self.assertNotIn("--host", args)

    def test_run_in_ws_takes_every_tenant_schema(self):
        p = fp.plan(dbz(tenants=("t1", "t2", "t3")), epoch=1000)
        args = dp.debezium_args(p, "/Users/u/nb", "pkg", "prof")
        got = {a: args[i + 1] for i, a in enumerate(args[:-1]) if a.startswith("--")}
        self.assertEqual((got["--source-schema"], got["--tables"]), ("t1,t2,t3", "a,b"))
        self.assertEqual(args[args.index("--classic-snapshot") + 1], "debezium")

    def test_refusals(self):
        self.assertEqual(dp.refusals(fp.plan(DBZ_CONFIG, epoch=1000)), [])
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "examples", "mixed-landings.yaml")) as fh:
            # tenants on different routes: apply makes every landing now, so no refusal names the landings
            self.assertEqual(dp.refusals(fp.plan(fh.read(), epoch=1000)), [])
        two = dbz(tenants=("t1", "t2"))
        self.assertFalse(any("tenant" in w for w in dp.refusals(fp.plan(two, epoch=1000))))
        part = dbz(conf={"flowthrough.debezium.slot": "postgres"})
        self.assertTrue(any("slot: needs cluster" in w for w in dp.refusals(fp.plan(part, epoch=1000))))

    def test_an_outside_source_without_a_catalog_file_reads_its_contract_through_the_connection(self):   # B25
        conf = {"flowthrough.debezium.host": "sql.example", "flowthrough.debezium.port": "1433",
                "flowthrough.debezium.user": "lfc", "flowthrough.debezium.password_key": "src-pw",
                "flowthrough.debezium.zerobus.client_id": "00000000-0000-0000-0000-000000000000",
                "flowthrough.debezium.zerobus.secret_scope": "my_scope"}
        p = fp.plan(dbz(conf=conf), epoch=1000)
        self.assertFalse(any("source_catalog" in w for w in dp.refusals(p)))   # the route reads the connection's contract
        args = dp.debezium_args(p, "/Users/u/nb", "pkg.tgz")
        self.assertEqual(args[args.index("--connection") + 1], p.settings.connection)   # no --source-catalog: the connection
        self.assertNotIn("--source-catalog", args)
        conf["flowthrough.debezium.source_catalog"] = "/Volumes/cat/io/lfc.t1.json"
        args = dp.debezium_args(fp.plan(dbz(conf=conf), epoch=1000), "/Users/u/nb", "pkg.tgz")
        self.assertEqual(args[args.index("--source-catalog") + 1], "/Volumes/cat/io/lfc.t1.json")

    def test_secret_refusals_name_each_missing_key_and_list_keys_only(self):   # B22
        outside = {"flowthrough.debezium.host": "sql.example", "flowthrough.debezium.port": "1433",
                   "flowthrough.debezium.user": "lfc", "flowthrough.debezium.password_key": "src-pw",
                   "flowthrough.debezium.zerobus.client_id": "00000000-0000-0000-0000-000000000000",
                   "flowthrough.debezium.zerobus.secret_scope": "my_scope"}
        p = fp.plan(dbz(conf=outside), epoch=1000)

        def api_with(keys):   # the secrets list answers; any other read is a test failure (values are never read)
            api = mock.MagicMock()
            api.get.side_effect = lambda path, **q: ({"secrets": [{"key": k} for k in keys]}
                                                     if path == "/api/2.0/secrets/list" else _not_listed(path))
            return api

        def _not_listed(path):
            raise AssertionError(f"only the secrets list is read, not {path}")
        self.assertEqual(dp.secret_refusals(api_with(["zb-client-secret", "src-pw"]), p), [])
        missing = dp.secret_refusals(api_with(["zb-client-secret"]), p)
        self.assertEqual(len(missing), 1)
        self.assertIn("my_scope/src-pw", missing[0])   # the missing key is named
        both = dp.secret_refusals(api_with([]), p)
        self.assertEqual(sorted(x.split()[1].rstrip(":") for x in both), ["my_scope/src-pw", "my_scope/zb-client-secret"])
        api = api_with(["zb-client-secret"])
        dp.secret_refusals(api, p)
        self.assertEqual([c.args[0] for c in api.get.call_args_list], ["/api/2.0/secrets/list"])   # values never read
        self.assertEqual(api.get.call_args.kwargs, {"scope": "my_scope"})

        class NotFound(Exception):   # the SDK's: the scope isn't there
            pass
        gone = mock.MagicMock()
        gone.get.side_effect = NotFound("Scope my_scope does not exist")
        self.assertIn("no such secret scope", dp.secret_refusals(gone, p)[0])
        # a cluster's run puts its own password there: only zb-client-secret; a gateway plan has no secrets to read
        cluster = fp.plan(DBZ_CONFIG, epoch=1000)
        self.assertEqual(len(dp.secret_refusals(api_with(["zb-client-secret"]), cluster)), 0)
        self.assertEqual(dp.secret_refusals(mock.MagicMock(), a_plan()), [])

    def test_several_tenants_need_the_classic_snapshot(self):
        two = fp.plan(dbz(tenants=("t1", "t2")), epoch=1000)
        with mock.patch.object(dp, "landing_debezium", return_value={"snapshot": "qbc"}):
            self.assertTrue(any("classic snapshot" in w for w in dp.refusals(two)))
        with mock.patch.object(dp, "landing_debezium", return_value={"snapshot": "debezium"}):
            self.assertFalse(any("classic snapshot" in w for w in dp.refusals(two)))

    def test_package_url_is_a_pushed_commit(self):
        def run(cmd, **_):
            out = {"rev-parse": "abc123", "branch": "  origin/x", "remote": "https://github.com/o/r.git"}[cmd[3]]
            return mock.MagicMock(stdout=out + "\n")
        with mock.patch("subprocess.run", side_effect=run):
            self.assertEqual(dp.package_url("/repo"), "https://github.com/o/r/archive/abc123.zip")

        def unpushed(cmd, **_):
            return mock.MagicMock(stdout={"rev-parse": "abc123", "branch": ""}.get(cmd[3], "") + "\n")
        with mock.patch("subprocess.run", side_effect=unpushed), self.assertRaises(dp.Refused):
            dp.package_url("/repo")

    def test_the_log_shape_follows_the_transport_without_debezium_keys(self):   # B17
        s = Recorder()
        p = fp.plan(dbz(conf={}), epoch=1000)                                 # debezium_zerobus, no flowthrough.debezium.*
        api = mock.MagicMock(me=lambda: {"userName": "u@x"})
        api.get.return_value = {"runs": []}
        with mock.patch.object(dp._plan_mod(), "plan", return_value=p), mock.patch("lfc_rest.Rest.of", return_value=api), \
             mock.patch.object(dp, "upload", return_value=3), \
             mock.patch("lfc_change_source.jobs.upsert_job", return_value=(7, True)), \
             mock.patch.object(dp, "grant_job_view"), mock.patch("lfc_change_source.land.ensure_log") as gw_log:
            dp.apply(dbz(conf={}), mock.MagicMock(), s, yes=True, out=lambda *_: None, profile="prof",
                     package="https://github.com/o/r/archive/abc.zip")
        gw_log.assert_not_called()
        self.assertTrue(any(x.startswith("CREATE TABLE IF NOT EXISTS `cat`.`src_conn_1000`.cdc_log")
                            and "target_table" in x for x in s.statements))
        self.assertFalse(any(x.startswith("GRANT") and "cdc_log" in x for x in s.statements))   # no principal named

    def test_apply_makes_the_zerobus_log_and_starts_debezium(self):
        s = Recorder()
        p = fp.plan(DBZ_CONFIG, epoch=1000)
        api = mock.MagicMock(me=lambda: {"userName": "u@x"})
        api.get.side_effect = lambda *a, **q: ({"secrets": [{"key": "zb-client-secret"}]}
                                               if a[0] == "/api/2.0/secrets/list" else {"runs": []})
        with mock.patch.object(dp._plan_mod(), "plan", return_value=p), mock.patch("lfc_rest.Rest.of", return_value=api), \
             mock.patch.object(dp, "upload", return_value=3), \
             mock.patch("lfc_change_source.jobs.upsert_job", return_value=(7, True)), \
             mock.patch.object(dp, "grant_job_view"), mock.patch("lfc_change_source.land.ensure_log") as gw_log, \
             mock.patch("lfc_change_source.jobs.upload_notebook", return_value="/Users/u@x/nb") as nb, \
             mock.patch.dict(sys.modules, {"zerobus_debezium.run_in_ws": mock.MagicMock()}):
            rw = sys.modules["zerobus_debezium.run_in_ws"].main
            rw.return_value = 0
            said = []
            dp.apply(DBZ_CONFIG, mock.MagicMock(), s, yes=True, out=said.append, profile="prof",
                     package="https://github.com/o/r/archive/abc.zip")
        self.assertIn("the code folder, 1 job and Debezium Server (", next(x for x in said if "Will make" in x))
        gw_log.assert_not_called()                                                  # the Zerobus sink's columns
        self.assertTrue(any(x.startswith("CREATE TABLE IF NOT EXISTS `cat`.`src_conn_1000`.cdc_log")
                            and "target_table" in x for x in s.statements))
        self.assertIn("GRANT SELECT, MODIFY ON TABLE `cat`.`src_conn_1000`.cdc_log TO "
                      "`00000000-0000-0000-0000-000000000000`", s.statements)
        self.assertTrue(nb.call_args.args[1].endswith("/.flowthrough/src_conn_1000/debezium-server-zerobus"))
        args = rw.call_args.args[0]
        self.assertEqual(args[args.index("--notebook") + 1], "/Users/u@x/nb")
        kinds = [re.search(r"SELECT '(\w+)' AS kind", x).group(1) for x in s.statements if x.startswith("MERGE INTO")]
        self.assertEqual(kinds[-4:], ["folder", "deploy", "job", "producer"])                # recorded before it starts

    def test_a_running_debezium_is_left_alone_and_stop_writes_its_stop_file(self):
        p = fp.plan(DBZ_CONFIG, epoch=1000)
        api = mock.MagicMock()
        api.pages.side_effect = lambda *a, **k: iter([{"run_name": "debezium-dbz-postgres-ft-1000-17", "run_id": 5}])
        with mock.patch.dict(sys.modules, {"zerobus_debezium.run_in_ws": mock.MagicMock()}):
            rw = sys.modules["zerobus_debezium.run_in_ws"].main
            got = dp.start_debezium(api, Recorder(), DBZ_CONFIG, p, "/Workspace/f", "pkg", None, {}, lambda *_: None)
        self.assertEqual(got, {"debezium": "running"})
        rw.assert_not_called()
        row = {"name": "dbz-postgres-ft-1000", "id": dp.producer_folder(p)}
        with mock.patch("lfc_change_source.jobs.state", return_value={"life_cycle": "TERMINATED", "result": "SUCCESS"}):
            self.assertEqual(dp.stop_debezium(api, row, out=lambda *_: None), "SUCCESS")
        api.upload.assert_called_once_with(f"{dp.producer_folder(p)}/STOP", b"stop")


class OneApplier(unittest.TestCase):
    """Both landings feed applier.apply_round the same shape: N=3 tenants of one table, the same changes, and the same
    members, keys and columns reach flowthrough.step from the gateway's landing and from Debezium's."""
    D: ClassVar[dict] = {"catalog": "cat", "control": "ctl", "silver": "silver", "log": "`cat`.`ctl`.cdc_log",
                         "database": "db", "tables": ["a"], "source_type": "postgresql", "history": True,
                         "gateways": [], "hot": []}
    TENANTS = ["t001", "t002", "t003"]

    def _step(self, members, extra, to):
        from unittest import mock

        from lfc_flowthrough import applier
        calls = []
        d = dict(self.D, history=False)   # the version bound refuses history: both landings run without it

        def step(session, schema, srcs, to_, pol, extra=None, **kw):
            calls.append({"schema": schema, "srcs": srcs, "to": to_, "extra": extra})
            return {"routes": {}, "moves": []}
        with mock.patch("lfc_log_silver.flowthrough.step", step):
            applier.apply_round(mock.MagicMock(), d, members, extra, to)
        return calls

    def test_debezium_landing_gives_each_tenant_its_source_and_position(self):
        from unittest import mock

        from lfc_change_source.cdc_log import CdcLog
        from lfc_change_source.contract import Position
        from lfc_flowthrough import dbz_landing
        srcs = [{"label": f"dbz_pg.{t}", "sources": {"a": CdcLog(f"dbz_pg.{t}", "cat.ctl.cdc_log", "a", f"dbz_pg.{t}.a",
                                                                 ["id"], {"id": "INT"}, seq="lsn")},
                 "edges": {},
                 "extra": {"a": {"snapshot_table": f"`cat`.`ctl_snap`.`{t}__a`", "position": Position("lsn", "100")}}}
                for t in self.TENANTS]
        rows = [(f"dbz_pg.{t}", "250") for t in self.TENANTS]

        class Session:
            def sql(self, q):
                return types.SimpleNamespace(collect=lambda: rows)
        d = {**self.D, "volume": "/Volumes/cat/ctl/debezium", "source_type": "postgresql"}
        with mock.patch("lfc_fanin.fanin.dbz_sources", return_value=srcs):
            members, extra, to, edges = dbz_landing.inputs("w", Session(), d)
        self.assertEqual(sorted(members["a"]), [f"db.{t}" for t in self.TENANTS])   # the gateway's member label
        self.assertEqual(sorted(extra["a"]["snapshot_table"]), sorted(members["a"]))
        self.assertEqual(to["db.t002"].value, "250")
        self.assertEqual(edges, {})

    def test_a_keyless_table_is_applied_per_member_in_its_own_schema(self):
        from lfc_change_source.cdc_log import CdcLog
        from lfc_change_source.contract import Position
        cdc = CdcLog("dbz_pg.t1", "cat.ctl.cdc_log", "a", "dbz_pg.t1.a", [], {"v": "STRING"}, seq="lsn")
        calls = self._step({"a": {"dbz_pg.t1": cdc}},
                           {"a": {"snapshot_table": {"dbz_pg.t1": "`c`.`s`.`a`"}, "position": {"dbz_pg.t1": Position("lsn", "5")}}},
                           {"dbz_pg.t1": Position("lsn", "7")})
        self.assertEqual([c["schema"] for c in calls], ["`cat`.`silver_dbz_pg_t1`"])   # no grouped table: the member's own
        self.assertEqual(list(calls[0]["srcs"]), ["a"])

    def test_a_hot_table_kept_per_member_is_refused(self):
        from lfc_change_source.cdc_log import CdcLog
        from lfc_change_source.contract import Position
        from lfc_flowthrough import applier
        d = {**self.D, "hot": [{"name": "h", "flows": ["a"]}]}
        cdc = CdcLog("dbz_pg.t1", "cat.ctl.cdc_log", "a", "dbz_pg.t1.a", [], {"v": "STRING"}, seq="lsn")   # keyless
        with self.assertRaisesRegex(ValueError, "AUTO CDC pipeline doesn't write"):
            applier.apply_round(mock.MagicMock(), d, {"a": {"db.t1": cdc}}, {"a": {"snapshot_table": {}, "position": {}}},
                                {"db.t1": Position("lsn", "7")})

    def test_the_round_names_the_snapshot_engine_and_keeps_a_split_tables_own_snapshots(self):
        from lfc_change_source.cdc_log import CdcLog
        from lfc_change_source.contract import Position
        from lfc_flowthrough import applier
        d = {**self.D, "source_type": "postgresql", "hot": []}
        cdc = CdcLog("dbz_pg.t1", "cat.ctl.cdc_log", "a", "dbz_pg.t1.a", [], {"v": "STRING"}, seq="lsn")   # keyless: split
        session = mock.MagicMock()
        session.sql.return_value.collect.return_value = []
        seen = []

        def step(session_, schema, srcs, to_, pol, extra=None, **kw):
            seen.append((schema, pol.engine, extra))
            return {"routes": {}, "moves": []}
        with mock.patch("lfc_log_silver.flowthrough.step", step):
            applier.apply_round(session, d, {"a": {"db.t1": cdc}},
                                {"a": {"snapshot_table": {"db.t1": "cat.ctl_snap.t1__a"}, "position": {"db.t1": Position("lsn", "5")}}},
                                {"db.t1": Position("lsn", "7")})
        schema, engine, extra = seen[-1]
        self.assertEqual(engine, "postgres")   # the config's type as the snapshot registry names it
        self.assertEqual(extra["a"]["snapshot_table"], "cat.ctl_snap.t1__a")   # its own copy, not the __all union

    def test_a_keyless_table_grouped_by_an_earlier_round_is_refused(self):
        from lfc_change_source.cdc_log import CdcLog
        from lfc_change_source.contract import Position
        from lfc_flowthrough import applier
        cdc = CdcLog("dbz_pg.t1", "cat.ctl.cdc_log", "a", "dbz_pg.t1.a", [], {"v": "STRING"}, seq="lsn")
        session = mock.MagicMock()
        session.sql.return_value.collect.return_value = [("silver", "a", False)]   # SHOW TABLES: the grouped table is there
        with self.assertRaisesRegex(ValueError, "grouped here by an earlier round"):
            applier.apply_round(session, self.D, {"a": {"db.t1": cdc}},
                                {"a": {"snapshot_table": {}, "position": {}}}, {"db.t1": Position("lsn", "7")})

    def test_gateway_and_debezium_feed_the_same_applier(self):
        from lfc_change_source import gateway_log
        from lfc_change_source.cdc_log import CdcLog
        from lfc_change_source.contract import Position
        from lfc_flowthrough import rounds
        entry = {"columns": [("id", "INT", "c1"), ("v", "STRING", "c2")], "keys": ["id"]}
        gw_mem = {rounds.member(self.D, t): gateway_log.from_gateway(rounds.member(self.D, t), "cat.ctl.cdc_log", entry,
                                                                    f"db.{t}.a") for t in self.TENANTS}
        gw_ex = {"snapshot_table": {rounds.member(self.D, t): f"cat.ctl_snap.{t}__a" for t in self.TENANTS},
                 "position": {rounds.member(self.D, t): Position("gateway_cursor", "100") for t in self.TENANTS}}
        gw = self._step({"a": gw_mem}, {"a": gw_ex}, {m: Position("gateway_cursor", "200") for m in gw_mem})[-1]

        dbz_mem = {f"db.{t}": CdcLog(f"dbz_pg.{t}", "cat.ctl.cdc_log", "a", f"dbz_pg.{t}.a", ["id"],
                                     {"id": "INT", "v": "STRING"}, seq="ts_ns") for t in self.TENANTS}
        dbz_ex = {"snapshot_table": {f"db.{t}": f"cat.ctl_snap.{t}__a" for t in self.TENANTS},
                  "position": {f"db.{t}": Position("ts_ns", "100") for t in self.TENANTS}}
        dbz = self._step({"a": dbz_mem}, {"a": dbz_ex}, {f"db.{t}": Position("ts_ns", "200") for t in self.TENANTS})[-1]

        for got in (gw, dbz):
            self.assertEqual(sorted(got["srcs"]), ["a"])
            self.assertEqual(len(got["srcs"]["a"].members), 3)
            self.assertEqual(sorted(got["extra"]["a"]["snapshot_table"]), sorted(got["srcs"]["a"].members))
            self.assertEqual(len(got["to"]), 3)
        tenant = lambda label: label.split(".")[-1]   # noqa: E731
        self.assertEqual(sorted(map(tenant, gw["srcs"]["a"].members)), self.TENANTS)
        self.assertEqual(sorted(map(tenant, dbz["srcs"]["a"].members)), self.TENANTS)
        self.assertEqual(sorted(gw["srcs"]["a"].members), sorted(dbz["srcs"]["a"].members))   # the same _source values
        self.assertEqual(list(gw["srcs"]["a"].keys), list(dbz["srcs"]["a"].keys))   # _source, id
        self.assertEqual(list(gw["srcs"]["a"].columns), list(dbz["srcs"]["a"].columns))


class Skills(unittest.TestCase):
    def test_folder_from_env(self):
        with mock.patch.dict(os.environ, {"LFC_LFC_LOG_SILVER": "/x/y"}):
            self.assertEqual(skills.folder("lfc-log-silver"), "/x/y")
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("LFC_LFC_CHANGE_SOURCE", None)
            self.assertEqual(skills.folder("lfc-change-source"),
                             os.path.join(skills.tests_repo(), "skills", "lfc-change-source", "scripts"))



def gateway_src(dest: str, keys=("id",), log: str = "cat.ctl.cdc_log"):
    """A gateway-staged source: a round of these is on the version bound (group_log.staged_by_gateway)."""
    from lfc_change_source.gateway_log import from_gateway
    return from_gateway(dest.split(".")[0], log, {"columns": [("id", "INT", "C1_1"), ("v", "STRING", "C1_2")],
                                                   "keys": list(keys)}, dest)


class VersionBoundRefusals(unittest.TestCase):
    """The version bound (a gateway round's sources): every refused table and setting is named in one error, before any
    SQL (the round never stops partway); history on is named with the key to set."""

    def test_every_refusal_is_named_before_any_sql(self):
        from lfc_change_source.contract import Position
        from lfc_flowthrough import applier
        grouped = gateway_src("db1.t1.a")
        keyless = gateway_src("db1.t1.b", keys=())
        session = mock.MagicMock()
        d = {"catalog": "cat", "control": "ctl", "silver": "silver", "log": "cat.ctl.cdc_log", "tables": ["a", "b"],
             "history": True}
        members = {"a": {"db1.t1": grouped, "db1.t2": grouped}, "b": {"db1.t1": keyless}}
        extra = {"a": {"snapshot_table": {"db1.t1": "cat.snap.a"}, "position": {"db1.t1": Position("lsn", "3")}},
                 "b": {"snapshot_table": {}, "position": {}}}
        with self.assertRaises(ValueError) as got:
            applier.apply_round(session, d, members, extra, {"db1.t1": Position("log_version", "9")})
        msg = str(got.exception)
        for part in ("b: a keyless table",):
            self.assertIn(part, msg)
        self.assertNotIn("table group", msg)   # groups are on the bound now: read by version, member by member
        self.assertNotIn("history", msg)   # history is kept on the bound (history.py): not a refusal
        session.sql.assert_not_called()   # refused before the schema is made or any statement runs

class HistoryOnTheBound(unittest.TestCase):
    """History (SCD type 2) is kept on the version bound: a gateway round with history on is not refused, per landing too
    (landing_refusals), and its landings' rounds run with the history their own setting gives."""

    def test_history_is_not_refused_for_a_round_or_a_landing_on_the_bound(self):
        from lfc_change_source.contract import Position
        from lfc_flowthrough import applier
        d = {"catalog": "cat", "control": "ctl", "silver": "silver", "log": "cat.x.cdc_log", "tables": ["a"],
             "history": True}
        one = {"db1.t1": gateway_src("db1.t1.a", log="cat.x.cdc_log")}
        two = {"db1.t2": gateway_src("db1.t2.a", log="cat.y.cdc_log")}
        to1, to2 = {"db1.t1": Position("log_version", "9")}, {"db1.t2": Position("log_version", "9")}
        landings = {"x": {"members": {"a": one}, "extra": {}, "to": to1, "history": True},
                    "y": {"members": {"a": two}, "extra": {}, "to": to2, "history": True}}
        self.assertEqual(applier.landing_refusals(d, landings), [])
        self.assertEqual(applier.version_refusals(d, {"a": one}, None, set()), [])

    def test_a_gateway_round_with_history_runs_on_the_bound(self):
        calls = RoundSource().run_round({"a": {"db.t1": gateway_src("db.t1.a", log="cat.ctl.cdc_log")}},
                                        d={"history": True}, to={"db.t1": _pos("log_version", "9")})
        self.assertIs(calls[-1]["bound"], True)


class RoundSource(unittest.TestCase):
    """The version bound is decided by each round's sources (applier.apply_round): a gateway round is on it, refused
    up front with the setting to change when its configuration isn't supported; a Debezium round keeps the sequence
    path, whatever its tables; a round that mixes the two is refused."""

    D: ClassVar[dict] = {"catalog": "cat", "control": "ctl", "silver": "silver", "log": "cat.ctl.cdc_log",
                         "database": "db", "tables": ["a"], "source_type": "postgresql", "history": False,
                         "gateways": [], "hot": []}

    def run_round(self, members, d=None, edges=None, extra=None, to=None):
        from unittest import mock

        from lfc_change_source.contract import Position
        from lfc_flowthrough import applier
        from lfc_log_silver import round as silver_round
        calls = []

        def step(session, schema, srcs, to_, pol, **kw):
            calls.append({"schema": schema, "srcs": srcs, "to": to_, "bound": kw.get("bound"),
                          "cells": dict(getattr(pol, "silver_chosen", None) or {})})
            return {"routes": {}, "moves": [], "auto_cdc": [], "silver": {}}
        to = to if to is not None else {m: Position("log_version", "9") for x in members.values() for m in x}
        with mock.patch("lfc_log_silver.flowthrough.step", step), \
                mock.patch.object(silver_round.fk, "with_actions", lambda s, e, snaps=None, depth=4: s):
            applier.apply_round(mock.MagicMock(), dict(self.D, **(d or {})), members, extra or {}, to, edges=edges)
        return calls

    def test_a_debezium_round_keeps_the_sequence_path(self):
        from lfc_change_source.cdc_log import CdcLog
        from lfc_change_source.group_log import GroupLog
        members = {"a": {"db.t1": CdcLog("dbz.t1", "cat.ctl.cdc_log", "a", "dbz.t1.a", ["id"], {"id": "INT"}, seq="lsn")}}
        calls = self.run_round(members, d={"history": True}, to={"db.t1": _pos("lsn", "7")})   # history on: fine here
        srcs = calls[-1]["srcs"]["a"]
        self.assertIsInstance(srcs, GroupLog)
        self.assertFalse(getattr(srcs, "by_version", False))
        self.assertFalse(any(getattr(p, "by_version", False) for p in srcs.parts.values()))

    def test_a_gateway_round_is_on_the_bound(self):
        from lfc_change_source.group_log import GatewayGroupLog
        members = {"a": {f"db.t{i}": gateway_src(f"db.t{i}.a", log="cat.ctl.cdc_log") for i in (1, 2)}}
        calls = self.run_round(members, to={m: _pos("log_version", "9") for m in members["a"]})
        self.assertIsInstance(calls[-1]["srcs"]["a"], GatewayGroupLog)
        self.assertEqual(calls[-1]["to"], {m: _pos("log_version", "9") for m in members["a"]})

    def test_a_gateway_round_in_an_unsupported_configuration_is_refused_with_its_setting(self):
        from unittest import mock

        from lfc_flowthrough import applier
        gw = {"db.t1": gateway_src("db.t1.a", log="cat.ctl.cdc_log")}
        cases = [
            ({"members": {"a": gw}, "d": {"method": "view"}}, "flowthrough.method: merge_round"),
            ({"members": {"a": {"db.t1": gateway_src("db.t1.a", keys=())}}}, "a: a keyless table"),
        ]
        for case, want in cases:
            with self.subTest(want=want), self.assertRaisesRegex(ValueError, "version bound.*" + want.replace(".", r"\.")):
                self.run_round(case["members"], d=case.get("d"), to={m: _pos("log_version", "9") for m in gw})
        session = mock.MagicMock()
        with self.assertRaisesRegex(ValueError, "foreign key ON DELETE"):
            fk_members = {"a": {"db.t1": gateway_src("db.t1.a"), "db.t2": gateway_src("db.t2.a")}}
            edges = {"db.t2": {"a": [{"parent": "a", "on_delete": "CASCADE"}]}}
            applier.apply_round(session, dict(self.D, history=False), fk_members, {}, {}, edges=edges)
        session.sql.assert_not_called()   # refused before any statement

    def test_a_hybrid_gateway_round_puts_its_merge_tables_on_the_bound_and_its_hot_table_off_it(self):
        """Hybrid: the merge table 'a' is on the bound (shared, read by version); the hot table 'h' keeps its AUTO CDC cell
        and its pipeline, and no sequence position reaches either."""
        members = {"a": {"db.t1": gateway_src("db.t1.a", log="cat.ctl.cdc_log")},
                   "h": {"db.t2": gateway_src("db.t2.h", log="cat.ctl.cdc_log")}}
        calls = self.run_round(members, d={"tables": ["a", "h"], "hot": [{"name": "hp", "flows": ["h"]}]},
                               to={"db.t1": _pos("log_version", "9"), "db.t2": _pos("log_version", "9")})
        self.assertIs(calls[-1]["bound"], True)
        self.assertEqual(calls[-1]["cells"], {"a": "shared", "h": "auto_cdc"})
        self.assertEqual({m for m, p in calls[-1]["to"].items() if p.kind != "log_version"}, set())   # no sequence bound
        self.assertEqual({p.kind for p in calls[-1]["to"].values()}, {"log_version"})

    def test_a_hot_only_gateway_round_reads_no_sequence_and_keeps_every_table_on_its_pipeline(self):
        members = {"h": {"db.t1": gateway_src("db.t1.h", log="cat.ctl.cdc_log"),
                         "db.t2": gateway_src("db.t2.h", log="cat.ctl.cdc_log")}}
        calls = self.run_round(members, d={"tables": ["h"], "hot": [{"name": "hp", "flows": ["h"]}]},
                               to={m: _pos("log_version", "9") for m in members["h"]})
        self.assertIs(calls[-1]["bound"], True)
        self.assertEqual(calls[-1]["cells"], {"h": "auto_cdc"})
        self.assertEqual({p.kind for p in calls[-1]["to"].values()}, {"log_version"})

    def test_a_debezium_hybrid_round_keeps_the_sequence_path_with_its_hot_table(self):
        from lfc_change_source.cdc_log import CdcLog
        members = {"a": {"db.t1": CdcLog("dbz.t1", "cat.ctl.cdc_log", "a", "dbz.t1.a", ["id"], {"id": "INT"}, seq="lsn")},
                   "h": {"db.t2": CdcLog("dbz.t2", "cat.ctl.cdc_log", "h", "dbz.t2.h", ["id"], {"id": "INT"}, seq="lsn")}}
        calls = self.run_round(members, d={"tables": ["a", "h"], "hot": [{"name": "hp", "flows": ["h"]}]},
                               to={"db.t1": _pos("lsn", "7"), "db.t2": _pos("lsn", "7")})
        self.assertIs(calls[-1]["bound"], False)
        self.assertEqual(calls[-1]["cells"], {"h": "auto_cdc"})      # the hot cell as today, nothing shared
        self.assertEqual({p.kind for p in calls[-1]["to"].values()}, {"lsn"})

    def test_a_round_that_mixes_gateway_and_debezium_sources_is_refused(self):
        from lfc_change_source.cdc_log import CdcLog
        from lfc_flowthrough import applier
        members = {"a": {"db.t1": gateway_src("db.t1.a"),
                         "db.t2": CdcLog("dbz.t2", "cat.ctl.cdc_log", "a", "dbz.t2.a", ["id"], {"id": "INT"}, seq="lsn")}}
        with self.assertRaisesRegex(ValueError, "mixes gateway-staged and other change sources"):
            applier.apply_round(__import__("unittest.mock").mock.MagicMock(), self.D, members, {}, {})

    def test_the_gateway_e2e_setup_is_not_refused(self):
        """60 TPC-E tables with primary keys, no foreign keys, history off, merge (the bulk method's default), 1 to 3
        tenants: every table is on the bound and nothing is refused (the gateway e2e runs' configuration)."""
        from lfc_flowthrough import applier
        for tenants in (1, 2, 3):
            members = {f"t{i:03d}": {f"db.tenant{n}": gateway_src(f"db.tenant{n}.t{i:03d}")
                                     for n in range(tenants)} for i in range(60)}
            split = set()
            self.assertEqual(applier.version_refusals(dict(self.D, tables=list(members)), members, None, split),
                             [], tenants)
            self.assertEqual(len(self.run_round(members, d={"tables": list(members)})), 1)


def _pos(kind, value):
    from lfc_change_source.contract import Position
    return Position(kind, value)


class PerMemberOnTheBound(unittest.TestCase):
    """The version bound keeps a keyed table per member (one-member group); keyless and FK ON DELETE stay refused."""
    def refusals(self, members, edges=None, split=()):
        from lfc_flowthrough import applier
        return applier.version_refusals({"tables": {}}, members, edges, set(split))

    def src(self, keys=("id",)):
        return types.SimpleNamespace(fq="c.s.cdc_log", keys=list(keys))

    def test_keyed_per_member_is_allowed(self):
        members = {"a": {"m1": self.src()}}
        self.assertEqual(self.refusals(members, split={"a"}), [])

    def test_collated_whole_row_and_non_shareable_per_member_are_refused_up_front(self):
        for extra in ({"whole_row": True}, {"shareable": False}, {"collations": {"id": "UTF8"}}):
            src = types.SimpleNamespace(fq="c.s.cdc_log", keys=["id"], **extra)
            msgs = self.refusals({"a": {"m1": src}}, split={"a"})
            self.assertTrue(any("isn't on the version bound yet" in r and "collated" in r for r in msgs), (extra, msgs))

    def test_keyless_and_foreign_key_stay_refused(self):
        keyless = self.refusals({"a": {"m1": self.src(keys=())}}, split={"a"})
        self.assertTrue(any("keyless table" in r for r in keyless), keyless)
        fk = self.refusals({"a": {"m1": self.src()}}, edges={"m1": {"a": [{"parent": "b", "on_delete": "CASCADE"}]}},
                           split={"a"})
        self.assertTrue(any("ON DELETE" in r for r in fk), fk)


class OldPerMemberLayout(unittest.TestCase):
    def test_a_member_schema_built_before_the_bound_is_refused_with_the_drop(self):
        from lfc_flowthrough import applier
        from lfc_log_silver import round as silver_round
        from lfc_change_source import cdc_log
        d = {"catalog": "cat", "silver": "silver", "tables": {}, "log": "cat.cdc.log", "control": "ctl", "history": False}
        session = mock.MagicMock()

        def sql(q):
            rows = [("cat", "t1__seen")] if "SHOW TABLES IN `cat`.`silver_db_t1`" in q else []
            return mock.MagicMock(collect=mock.MagicMock(return_value=rows))
        session.sql.side_effect = sql
        members = {"t": {"db.t1": gateway_src("db.t1", log="c.s.cdc_log")}}
        with mock.patch.object(applier, "version_refusals", return_value=[]), \
                mock.patch.object(applier, "hot_tables", return_value=set()), \
                mock.patch.object(silver_round, "split_tables", return_value={"t"}), \
                mock.patch.object(silver_round, "apply_round", return_value={}), \
                mock.patch.object(silver_round, "merged", return_value={}):
            with self.assertRaisesRegex(ValueError, "DROP SCHEMA .*silver_db_t1.* CASCADE"):
                applier.apply_round(session, d, members, {}, {})


class ShowTablesOncePerRound(unittest.TestCase):
    def test_split_tables_check_one_show_tables(self):
        """The built-table set is read once per round, not once per split table (SHOW TABLES is a workspace call)."""
        from lfc_flowthrough import applier
        from lfc_log_silver import round as silver_round
        d = {"catalog": "cat", "silver": "silver", "tables": {}, "log": "cat.cdc.log", "control": "ctl", "history": False}
        session = mock.MagicMock()
        session.sql.return_value.collect.return_value = [("cat", "keep_me")]
        split = {"a", "b", "c", "d"}
        with mock.patch.object(applier, "version_refusals", return_value=[]), \
                mock.patch.object(applier, "hot_tables", return_value=set()), \
                mock.patch.object(silver_round, "split_tables", return_value=split), \
                mock.patch.object(silver_round, "apply_round", return_value={}), \
                mock.patch.object(silver_round, "merged", return_value={}):
            applier.apply_round(session, d, {x: {} for x in split}, {}, {})
        show = [c for c in session.sql.call_args_list if "SHOW TABLES" in str(c.args[0])]
        self.assertEqual(len(show), 1)


if __name__ == "__main__":
    unittest.main()
