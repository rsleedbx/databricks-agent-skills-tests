"""bronze_pipelines: the gateway and ingestion pipeline an lfc_bronze landing makes (pipelines make), and the check's wait
for them before the snapshot land. Offline: pipeline calls are fakes; the pipeline module is patched where it's used.

    python3 -m unittest skills/lfc-flowthrough/tests/test_bronze_pipelines.py
"""
from __future__ import annotations

import os
import sys
import unittest
from types import SimpleNamespace
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
for _s in ("lfc-change-source", "lfc-log-silver", "lfc-routing", "lfc-medallion", "lfc-rest", "zerobus-debezium-test"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", _s, "scripts"))

from lfc_flowthrough import bronze_check as bc  # noqa: E402
from lfc_flowthrough import bronze_pipelines as bp  # noqa: E402

P = SimpleNamespace(base="ftbase", epoch=7)


def deployment(history: bool = False, continuous: bool = True) -> dict:
    return {"catalog": "ft_cat", "staging": "ftbase_7_staging", "database": "SalesDB", "history": history,
            "tables": ["orders", "items"],
            "tenants": [{"tenant": "t001", "connection": "conn_a", "database": "SalesDB"},
                        {"tenant": "t002", "connection": "conn_a", "database": "SalesDB"}],
            "bronze": {"catalog": "bronze_cat", "schema": "{tenant}_bronze", "pipelines": "make",
                       "continuous": continuous}}


class Names(unittest.TestCase):
    def test_the_gateway_and_ingestion_names_carry_the_deployment_base_and_epoch(self):
        self.assertEqual(bp.names(P), {"gateway": "ftbase_bgw_7", "ingestion": "ftbase_bap_7"})


class Specs(unittest.TestCase):
    def test_the_gateway_reads_the_connection_and_stages_in_the_deployment_staging(self):
        g = bp.gateway_spec(deployment(), "ftbase_bgw_7")
        self.assertEqual(g["name"], "ftbase_bgw_7")
        self.assertIn("conn_a", str(g))
        self.assertIn("ftbase_7_staging", str(g))

    def test_the_ingestion_has_one_object_per_tenant_and_table_into_that_tenants_bronze_schema(self):
        ing = bp.ingestion_spec(deployment(), "ftbase_bap_7", "gw-1")
        objs = ing["ingestion_definition"]["objects"]
        got = sorted((o["table"]["source_schema"], o["table"]["source_table"], o["table"]["destination_schema"])
                     for o in objs)
        self.assertEqual(got, [("t001", "items", "t001_bronze"), ("t001", "orders", "t001_bronze"),
                               ("t002", "items", "t002_bronze"), ("t002", "orders", "t002_bronze")])
        self.assertEqual({o["table"]["destination_catalog"] for o in objs}, {"bronze_cat"})
        self.assertEqual({o["table"]["source_catalog"] for o in objs}, {"SalesDB"})
        self.assertEqual(ing["ingestion_definition"]["ingestion_gateway_id"], "gw-1")
        self.assertEqual(ing["schema"], "t001_bronze")

    def test_scd_type_1_unless_the_deployment_keeps_history(self):
        self.assertIn("SCD_TYPE_1", str(bp.ingestion_spec(deployment(), "n", "g")))
        self.assertNotIn("SCD_TYPE_1", str(bp.ingestion_spec(deployment(history=True), "n", "g")))
        self.assertIn("SCD_TYPE_2", str(bp.ingestion_spec(deployment(history=True), "n", "g")))

    def test_the_ingestion_is_continuous_as_configured(self):
        self.assertTrue(bp.ingestion_spec(deployment(continuous=True), "n", "g")["continuous"])
        self.assertFalse(bp.ingestion_spec(deployment(continuous=False), "n", "g").get("continuous", False))


class Make(unittest.TestCase):
    def run_make(self, found=None, known=None):
        rows = []
        api = object()
        with mock.patch("lfc_change_source.pipeline.find", side_effect=lambda a, name: (found or {}).get(name, [])), \
             mock.patch("lfc_change_source.pipeline.create", side_effect=["GW", "ING"]) as create:
            ids = bp.make(api, deployment(), P, known or {}, lambda *a: rows.append(a))
        return ids, rows, create

    def test_makes_the_gateway_then_the_ingestion_that_reads_it_and_records_each_before_and_after(self):
        ids, rows, create = self.run_make()
        self.assertEqual(ids, {"gateway": "GW", "ingestion": "ING"})
        self.assertEqual(create.call_count, 2)
        self.assertEqual(create.call_args_list[0].kwargs, {"view_group": "users"})
        self.assertEqual(rows, [("ftbase_bgw_7", "gateway", None, True), ("ftbase_bgw_7", "gateway", "GW", True),
                                ("ftbase_bap_7", "ingestion", None, True), ("ftbase_bap_7", "ingestion", "ING", True)])
        self.assertIn("GW", str(create.call_args_list[1].args[1]))   # the ingestion's spec names the gateway

    def test_a_pipeline_already_recorded_with_its_id_is_kept_and_its_spec_put_from_the_config(self):
        with mock.patch("lfc_change_source.pipeline.edit") as edit:
            ids, rows, create = self.run_make(known={"ftbase_bgw_7": ("GW0", True), "ftbase_bap_7": ("ING0", True)})
        self.assertEqual(ids, {"gateway": "GW0", "ingestion": "ING0"})
        create.assert_not_called()
        self.assertEqual(rows, [])
        self.assertEqual([c.args[1] for c in edit.call_args_list], ["GW0", "ING0"])
        self.assertNotIn("ING0", str(edit.call_args_list[0].args[2]))   # the gateway's spec names no ingestion
        self.assertIn("GW0", str(edit.call_args_list[1].args[2]))        # the ingestion's names its gateway

    def test_a_pipeline_named_so_already_is_reused_not_made_and_not_ours_to_remove(self):
        with mock.patch("lfc_change_source.pipeline.edit") as edit:
            ids, rows, create = self.run_make(found={"ftbase_bgw_7": ["GWX"], "ftbase_bap_7": ["INGX"]})
        self.assertEqual(ids, {"gateway": "GWX", "ingestion": "INGX"})
        create.assert_not_called()
        self.assertEqual(len(edit.call_args_list), 2)
        self.assertTrue(all(r[3] is False for r in rows))


class WaitUp(unittest.TestCase):
    def states(self, gateway, ingestion):
        """pipeline.get_update answers each pipeline's states in turn (the last repeats)."""
        seq = {"GW": list(gateway), "ING": list(ingestion)}

        def get(api, pid, upd):
            s = seq[pid]
            return {"state": s.pop(0) if len(s) > 1 else s[0]}
        return get

    def wait(self, gateway, ingestion, ingestion_done="COMPLETED", wait_s=100):
        t = [0.0]

        def clock():
            return t[0]

        def sleep(s):
            t[0] += s
        with mock.patch("lfc_change_source.pipeline.start_update", side_effect=lambda a, pid: f"u-{pid}") as start, \
             mock.patch("lfc_change_source.pipeline.newest_update", return_value=""), \
             mock.patch("lfc_change_source.pipeline.get_update", side_effect=self.states(gateway, ingestion)) as get:
            bp.wait_up(object(), {"gateway": "GW", "ingestion": "ING"}, ingestion_done=ingestion_done, wait_s=wait_s,
                       every_s=5, clock=clock, sleep=sleep)
        return get

    def test_the_gateway_runs_then_the_ingestion_completes(self):
        get = self.wait(["QUEUED", "RUNNING"], ["WAITING_FOR_RESOURCES", "RUNNING", "COMPLETED"])
        self.assertGreaterEqual(get.call_count, 4)

    def test_a_pipeline_whose_update_is_already_running_is_not_started_again(self):
        with mock.patch("lfc_change_source.pipeline.start_update") as start, \
             mock.patch("lfc_change_source.pipeline.newest_update", side_effect=["G1", "I1"]), \
             mock.patch("lfc_change_source.pipeline.get_update", return_value={"state": "RUNNING"}):
            bp.wait_up(object(), {"gateway": "GW", "ingestion": "ING"}, ingestion_done="RUNNING", every_s=1,
                       clock=lambda: 0.0, sleep=lambda s: None)
        start.assert_not_called()

    def test_a_continuous_ingestion_is_up_when_its_update_runs(self):
        self.wait(["RUNNING"], ["INITIALIZING", "RUNNING"], ingestion_done="RUNNING")

    def test_a_failed_update_is_refused_at_once(self):
        with self.assertRaisesRegex(RuntimeError, "gateway pipeline GW: update u-GW FAILED"):
            self.wait(["FAILED"], ["RUNNING"])

    def test_an_update_that_never_reaches_its_state_is_refused_after_wait_s(self):
        with self.assertRaisesRegex(RuntimeError, "still QUEUED after 100 s"):
            self.wait(["QUEUED"], ["RUNNING"], wait_s=100)


class BronzeSchemas(unittest.TestCase):
    """deploy.bronze_schemas: each tenant's bronze schema made when missing and recorded as apply's; one there before is
    recorded as not made (remove() leaves it)."""

    def test_the_missing_schema_is_made_and_recorded_as_ours_the_existing_one_as_not(self):
        from lfc_flowthrough import deploy
        session = mock.Mock()
        session.sql.return_value.collect.return_value = []
        d = deployment()
        d["bronze"]["schema"] = "{tenant}_bronze"
        rows = []
        with mock.patch.object(deploy, "_existing_schemas", return_value={"t001_bronze"}), \
             mock.patch.object(deploy, "_records", side_effect=lambda s, c, r: rows.extend(r)):
            got = deploy.bronze_schemas(session, {"state": "x"}, d, {})
        self.assertEqual(got, ["`bronze_cat`.`t001_bronze`", "`bronze_cat`.`t002_bronze`"])
        self.assertEqual([(r[0], r[2], r[3]) for r in rows],
                         [("schema", "t001_bronze", False), ("schema", "t002_bronze", True)])
        made = [str(c.args[0]) for c in session.sql.call_args_list]
        self.assertEqual(made, ["CREATE SCHEMA IF NOT EXISTS `bronze_cat`.`t001_bronze`",
                                "CREATE SCHEMA IF NOT EXISTS `bronze_cat`.`t002_bronze`"])


class SnapshotWaits(unittest.TestCase):
    """BronzeCheck.pipelines_up / snapshot_all: with make the pipelines are waited for before the snapshot land; existing
    waits for nothing here (the tenants' pipelines aren't this check's)."""

    def check(self, pipelines):
        with open(os.path.join(HERE, "..", "examples", "bronze-own-landing.yaml")) as fh:
            text = fh.read()
        c = bc.BronzeCheck(text, None, object(), None, rounds=3, out=lambda *_: None,
                           clock=lambda: 0.0, sleep=lambda s: None, every_s=1, wait_s=10)
        c.d = {"tenants": [{"tenant": "t001"}], "tables": ["orders"], "continuous": True,
               "bronze": {"catalog": "bronze_cat", "schema": "{tenant}_bronze", "pipelines": pipelines,
                          "continuous": True}}
        c.d["bronze"]["continuous"] = True
        c.d["tenants"] = [{"tenant": "t001"}]
        c.snapshot_wait_s, c.every_s = 100, 1
        c.rows = []
        c.land = mock.Mock(name="land")
        c.mark = mock.Mock(name="mark")
        c.bronze_versions = mock.Mock(return_value={("t001", "orders"): 3})
        return c

    def test_make_waits_for_the_gateway_and_ingestion_before_the_land(self):
        c = self.check("make")
        rows = [{"kind": "pipeline", "name": "ftbase_bgw_7", "id": "GW", "detail": {"role": "gateway"}},
                {"kind": "pipeline", "name": "ftbase_bap_7", "id": "ING", "detail": {"role": "ingestion"}},
                {"kind": "pipeline", "name": "hot_x", "id": "H", "detail": {"flows": ["a"]}}]
        order = []
        with mock.patch("lfc_flowthrough.deploy.mine", return_value=rows), \
             mock.patch("lfc_flowthrough.deploy.settings", return_value={}), \
             mock.patch("lfc_rest.Rest.of", return_value="API"), \
             mock.patch.object(bp, "wait_up", side_effect=lambda api, ids, **k: order.append(("up", api, ids, k))) as up:
            c.land.side_effect = lambda *a, **k: order.append(("land",)) or 0
            c.snapshot_all()
        self.assertEqual(order[0][0], "up")
        self.assertEqual(order[0][2], {"gateway": "GW", "ingestion": "ING"})
        self.assertEqual(order[0][3]["ingestion_done"], "RUNNING")   # continuous: its update runs, not completes
        self.assertEqual(order[1], ("land",))
        c.mark.assert_called_with("snapshot_landed")

    def test_existing_waits_for_no_pipeline(self):
        c = self.check("existing")
        with mock.patch.object(bp, "wait_up") as up, mock.patch("lfc_flowthrough.deploy.mine") as mine:
            c.snapshot_all()
        up.assert_not_called()
        mine.assert_not_called()
        c.land.assert_called_once()

    def test_make_refuses_a_table_with_no_first_commit_after_snapshot_wait_s(self):
        c = self.check("make")
        c.bronze_versions = mock.Mock(return_value={("t001", "orders"): None})
        rows = [{"kind": "pipeline", "name": "g", "id": "GW", "detail": {"role": "gateway"}},
                {"kind": "pipeline", "name": "i", "id": "ING", "detail": {"role": "ingestion"}}]
        clock = iter([0, 0, 200]).__next__
        c.clock = lambda: clock()
        with mock.patch("lfc_flowthrough.deploy.mine", return_value=rows), \
             mock.patch("lfc_flowthrough.deploy.settings", return_value={}), \
             mock.patch("lfc_rest.Rest.of", return_value="API"), \
             mock.patch.object(bp, "wait_up"):
            with self.assertRaisesRegex(RuntimeError, "no first commit after 100 s"):
                c.pipelines_up()


if __name__ == "__main__":
    unittest.main()
