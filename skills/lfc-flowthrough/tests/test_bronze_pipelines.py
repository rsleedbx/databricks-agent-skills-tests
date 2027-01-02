"""bronze_pipelines: the gateway and ingestion pipeline (per source connection) an lfc_bronze landing makes when its
pipelines are make, and the check's wait for them before the snapshot land. Offline: pipeline calls are fakes.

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


def deployment(history: bool = False, continuous: bool = True, two_connections: bool = False) -> dict:
    tenants = [{"tenant": "t001", "connection": "conn_a", "database": "SalesDB"},
               {"tenant": "t002", "connection": "conn_a", "database": "SalesDB"}]
    if two_connections:
        tenants[1] = {"tenant": "t002", "connection": "conn_b", "database": "SalesDB"}
    return {"catalog": "ft_cat", "staging": "ftbase_7_staging", "database": "SalesDB", "history": history,
            "tables": ["orders", "items"], "tenants": tenants,
            "bronze": {"catalog": "bronze_cat", "schema": "{tenant}_bronze", "pipelines": "make",
                       "continuous": continuous}}


class NewNames(unittest.TestCase):
    def test_a_free_base_name_is_taken_as_it_is(self):
        self.assertEqual(bp.new_name(P, "gateway", "conn_a", set()), "ftbase_bgw_7")
        self.assertEqual(bp.new_name(P, "ingestion", "conn_a", set()), "ftbase_bap_7")

    def test_a_name_already_used_gets_the_connection_in_it(self):
        self.assertEqual(bp.new_name(P, "gateway", "Conn B/prod", {"ftbase_bgw_7"}), "ftbase_bgw_conn_b_prod_7")


class Groups(unittest.TestCase):
    def test_tenants_are_grouped_by_their_connection_in_config_order(self):
        got = bp.groups(deployment(two_connections=True))
        self.assertEqual([(c, [t["tenant"] for t in ts]) for c, ts in got],
                         [("conn_a", ["t001"]), ("conn_b", ["t002"])])


class Specs(unittest.TestCase):
    def test_the_gateway_reads_the_given_connection_and_stages_in_the_deployment_staging(self):
        g = bp.gateway_spec(deployment(), "ftbase_bgw_7", "conn_b")
        self.assertEqual(g["name"], "ftbase_bgw_7")
        self.assertIn("conn_b", str(g))
        self.assertNotIn("conn_a", str(g))
        self.assertIn("ftbase_7_staging", str(g))

    def test_the_ingestion_has_one_object_per_given_tenant_and_table_into_that_tenants_bronze_schema(self):
        d = deployment()
        ing = bp.ingestion_spec(d, "ftbase_bap_7", "gw-1", d["tenants"])
        objs = ing["ingestion_definition"]["objects"]
        got = sorted((o["table"]["source_schema"], o["table"]["source_table"], o["table"]["destination_schema"])
                     for o in objs)
        self.assertEqual(got, [("t001", "items", "t001_bronze"), ("t001", "orders", "t001_bronze"),
                               ("t002", "items", "t002_bronze"), ("t002", "orders", "t002_bronze")])
        self.assertEqual({o["table"]["destination_catalog"] for o in objs}, {"bronze_cat"})
        self.assertEqual({o["table"]["source_catalog"] for o in objs}, {"SalesDB"})
        self.assertEqual(ing["ingestion_definition"]["ingestion_gateway_id"], "gw-1")
        self.assertEqual(ing["schema"], "t001_bronze")

    def test_an_ingestion_covers_only_the_tenants_it_is_given(self):
        d = deployment(two_connections=True)
        ing = bp.ingestion_spec(d, "ftbase_bap2_7", "gw-2", [d["tenants"][1]])
        srcs = {o["table"]["source_schema"] for o in ing["ingestion_definition"]["objects"]}
        self.assertEqual(srcs, {"t002"})

    def test_bronze_is_scd_type_1_even_when_the_deployment_keeps_history(self):
        # the route reads bronze as one row a key: an SCD type 2 bronze would feed the land each changed key's old and new
        # versions (seen live: path 3 with SCD_TYPE_2 never caught up after its first round of updates)
        for history in (False, True):
            spec = str(bp.ingestion_spec(deployment(history=history), "n", "g", deployment()["tenants"]))
            self.assertIn("SCD_TYPE_1", spec)
            self.assertNotIn("SCD_TYPE_2", spec)

    def test_the_ingestion_is_continuous_as_configured(self):
        t = deployment()["tenants"]
        self.assertTrue(bp.ingestion_spec(deployment(continuous=True), "n", "g", t)["continuous"])
        self.assertFalse(bp.ingestion_spec(deployment(continuous=False), "n", "g", t).get("continuous", False))


def prow(name, role, conn, id_=None, created=True):
    return {"name": name, "id": id_, "created": created, "detail": {"role": role, "connection": conn}}


class Make(unittest.TestCase):
    def run_make(self, d=None, found=None, rows=None, creates=("GW", "ING")):
        recs = []
        with mock.patch("lfc_change_source.pipeline.find", side_effect=lambda a, name: (found or {}).get(name, [])), \
             mock.patch("lfc_change_source.pipeline.edit") as edit, \
             mock.patch("lfc_change_source.pipeline.create", side_effect=list(creates)) as create:
            got = bp.make(object(), d or deployment(), P, rows or [], lambda *a: recs.append(a))
        return got, recs, create, edit

    def test_one_connection_makes_its_gateway_then_the_ingestion_that_reads_it(self):
        got, recs, create, _ = self.run_make()
        self.assertEqual(got, [{"connection": "conn_a", "gateway": "GW", "ingestion": "ING"}])
        self.assertEqual(create.call_count, 2)
        self.assertEqual(create.call_args_list[0].kwargs, {"view_group": "users"})
        self.assertEqual(recs, [("ftbase_bgw_7", "gateway", None, True, "conn_a"),
                                ("ftbase_bgw_7", "gateway", "GW", True, "conn_a"),
                                ("ftbase_bap_7", "ingestion", None, True, "conn_a"),
                                ("ftbase_bap_7", "ingestion", "ING", True, "conn_a")])
        self.assertIn("GW", str(create.call_args_list[1].args[1]))   # the ingestion's spec names the gateway

    def test_a_new_pipeline_is_created_from_its_spec_and_never_put_again(self):
        got, recs, create, edit = self.run_make()
        edit.assert_not_called()
        self.assertEqual(create.call_count, 2)

    def test_two_connections_make_a_gateway_and_ingestion_each_on_its_own_connection_and_tenants(self):
        got, recs, create, _ = self.run_make(d=deployment(two_connections=True),
                                             creates=("GW1", "ING1", "GW2", "ING2"))
        self.assertEqual(got, [{"connection": "conn_a", "gateway": "GW1", "ingestion": "ING1"},
                               {"connection": "conn_b", "gateway": "GW2", "ingestion": "ING2"}])
        specs = [c.args[1] for c in create.call_args_list]
        self.assertIn("conn_a", str(specs[0]))
        self.assertIn("conn_b", str(specs[2]))
        self.assertIn("GW1", str(specs[1]))                 # connection a's ingestion reads its own gateway
        self.assertIn("GW2", str(specs[3]))
        self.assertNotIn("t002", str(specs[1]))             # connection a's ingestion has only t001's tables
        self.assertNotIn("t001", str(specs[3]))
        self.assertEqual({r[4] for r in recs}, {"conn_a", "conn_b"})
        self.assertEqual(len({r[0] for r in recs}), 4)       # four distinct names

    def test_a_recorded_connection_keeps_its_pipelines_when_the_tenants_are_reordered(self):
        d = deployment(two_connections=True)
        d["tenants"] = list(reversed(d["tenants"]))          # conn_b first now
        rows = [prow("ftbase_bgw_7", "gateway", "conn_a", "GWA"), prow("ftbase_bap_7", "ingestion", "conn_a", "INGA"),
                prow("ftbase_bgw2_7", "gateway", "conn_b", "GWB"), prow("ftbase_bap2_7", "ingestion", "conn_b", "INGB")]
        with mock.patch("lfc_change_source.pipeline.edit") as edit, \
             mock.patch("lfc_change_source.pipeline.find", return_value=[]), \
             mock.patch("lfc_change_source.pipeline.create", side_effect=["N1", "N2"]):
            got = bp.make(object(), d, P, rows, lambda *a: None)
        self.assertEqual(got[0], {"connection": "conn_b", "gateway": "GWB", "ingestion": "INGB"})
        puts = {c.args[1]: c.args[2] for c in edit.call_args_list}
        self.assertIn("conn_b", str(puts["GWB"]))           # the pipeline recorded for conn_b gets conn_b's spec
        self.assertIn("t002", str(puts["INGB"]))
        self.assertEqual(sorted(puts), ["GWA", "GWB", "INGA", "INGB"])

    def test_a_recorded_pipeline_with_its_id_is_kept_and_its_spec_put_from_the_config(self):
        rows = [prow("ftbase_bgw_7", "gateway", "conn_a", "GW0"), prow("ftbase_bap_7", "ingestion", "conn_a", "ING0")]
        got, recs, create, edit = self.run_make(rows=rows)
        self.assertEqual(got, [{"connection": "conn_a", "gateway": "GW0", "ingestion": "ING0"}])
        create.assert_not_called()
        self.assertEqual(recs, [])
        self.assertEqual([c.args[1] for c in edit.call_args_list], ["GW0", "ING0"])
        self.assertNotIn("ING0", str(edit.call_args_list[0].args[2]))
        self.assertIn("GW0", str(edit.call_args_list[1].args[2]))

    def test_a_pipeline_named_so_already_is_reused_not_made_and_not_ours_to_remove(self):
        got, recs, create, edit = self.run_make(found={"ftbase_bgw_7": ["GWX"], "ftbase_bap_7": ["INGX"]})
        self.assertEqual(got, [{"connection": "conn_a", "gateway": "GWX", "ingestion": "INGX"}])
        create.assert_not_called()
        self.assertEqual(len(edit.call_args_list), 2)
        self.assertTrue(all(r[3] is False for r in recs))


class World:
    """Fake pipelines: each pipeline's own state and its updates (id, state), newest last. A new update starts QUEUED; each
    sleep first moves the QUEUED updates to RUNNING (unless promote is off), then runs the next scripted step, and advances
    the clock. Steps move the world on: an update canceled, a newer one started, the pipeline failed."""

    def __init__(self, pipelines, steps=()):
        self.pipe_state = {pid: "RUNNING" for pid in pipelines}
        self.updates = {pid: [] for pid in pipelines}
        self.now = 0.0
        self.steps = list(steps)
        self.started = []
        self.promote = True

    def start(self, api, pid):
        uid = f"u{len(self.started) + 1}-{pid}"
        self.started.append(uid)
        self.updates[pid].append((uid, "QUEUED"))
        return uid

    def newest(self, api, pid):
        return self.updates[pid][-1][0] if self.updates[pid] else ""

    def get_update(self, api, pid, upd):
        return {"state": dict(self.updates[pid]).get(upd)}

    def pipeline(self, api, pid):
        return {"state": self.pipe_state[pid]}

    def sleep(self, s):
        self.now += s
        if self.promote:
            for pid, ups in self.updates.items():
                self.updates[pid] = [(u, "RUNNING" if st == "QUEUED" else st) for u, st in ups]
        if self.steps:
            self.steps.pop(0)(self)

    def patches(self):
        return [mock.patch("lfc_change_source.pipeline.start_update", side_effect=lambda a, pid: self.start(a, pid)),
                mock.patch("lfc_change_source.pipeline.newest_update", side_effect=lambda a, pid: self.newest(a, pid)),
                mock.patch("lfc_change_source.pipeline.get_update", side_effect=lambda a, pid, u: self.get_update(a, pid, u)),
                mock.patch("lfc_change_source.pipeline.get", side_effect=lambda a, pid: self.pipeline(a, pid))]


def noop(w):
    return None


def cancel(pid, uid, then=None):
    """The update canceled; with then, a newer one started (RUNNING) in its place."""
    def step(w):
        w.updates[pid] = [(u, "CANCELED" if u == uid else st) for u, st in w.updates[pid]]
        if then:
            w.updates[pid].append((then, "RUNNING"))
    return step


def add(pid, uid, state):
    def step(w):
        w.updates[pid].append((uid, state))
    return step


def setstate(pid, uid, state):
    def step(w):
        w.updates[pid] = [(u, state if u == uid else st) for u, st in w.updates[pid]]
    return step


def wait_world(world, groups, ingestion_done="RUNNING", wait_s=1000, grace_s=120):
    patches = world.patches()
    for p_ in patches:
        p_.start()
    try:
        return bp.wait_up(object(), groups, ingestion_done=ingestion_done, wait_s=wait_s, every_s=15,
                          clock=lambda: world.now, sleep=world.sleep, grace_s=grace_s)
    finally:
        for p_ in patches:
            p_.stop()


class WaitUp(unittest.TestCase):
    one = [{"gateway": "GW", "ingestion": "ING"}]

    def test_a_canceled_update_followed_by_a_newer_one_is_not_a_failure_and_all_ids_are_reported(self):
        # the gateway's first update is canceled; the pipeline starts another on its own, which runs
        w = World(["GW", "ING"], steps=[cancel("GW", "u1-GW", then="u3-GW")])
        got = wait_world(w, self.one)
        self.assertEqual(got["GW"], ["u1-GW", "u3-GW"])
        self.assertEqual(got["ING"], ["u2-ING"])

    def test_a_canceled_update_with_no_newer_one_within_the_grace_period_fails_and_names_the_updates(self):
        w = World(["GW", "ING"], steps=[cancel("GW", "u1-GW")] + [noop] * 30)
        with self.assertRaisesRegex(RuntimeError, r"update u1-GW CANCELED and no newer update in 120 s "
                                                  r"\(updates seen: u1-GW\)"):
            wait_world(w, self.one)

    def test_a_newer_update_resets_the_grace_period(self):
        # u1 canceled at 15 s; nothing newer for 135 s (past the grace, so it would fail without a reset); then u3 starts
        # canceled, and u4 runs
        steps = [cancel("GW", "u1-GW")] + [noop] * 8 + [add("GW", "u3-GW", "CANCELED"), cancel("GW", "u3-GW", then="u4-GW")]
        got = wait_world(World(["GW", "ING"], steps=steps), self.one)
        self.assertEqual(got["GW"], ["u1-GW", "u3-GW", "u4-GW"])

    def test_a_failed_pipeline_is_refused_at_once(self):
        w = World(["GW", "ING"], steps=[lambda w: w.pipe_state.__setitem__("GW", "FAILED")])
        with self.assertRaisesRegex(RuntimeError, "the pipeline is FAILED"):
            wait_world(w, self.one)

    def test_a_triggered_ingestion_waits_for_completed(self):
        w = World(["GW", "ING"], steps=[noop, noop, setstate("ING", "u2-ING", "COMPLETED")])
        got = wait_world(w, self.one, ingestion_done="COMPLETED")
        self.assertEqual(got["ING"], ["u2-ING"])

    def test_every_connections_gateway_and_ingestion_are_waited_for(self):
        w = World(["GW1", "ING1", "GW2", "ING2"])
        got = wait_world(w, [{"gateway": "GW1", "ingestion": "ING1"}, {"gateway": "GW2", "ingestion": "ING2"}])
        self.assertEqual(sorted(got), ["GW1", "GW2", "ING1", "ING2"])
        self.assertEqual(len(w.started), 4)

    def test_a_pipeline_whose_update_is_already_running_is_not_started_again(self):
        w = World(["GW", "ING"])
        w.updates = {"GW": [("G1", "RUNNING")], "ING": [("I1", "RUNNING")]}
        got = wait_world(w, self.one)
        self.assertEqual(w.started, [])
        self.assertEqual(got, {"GW": ["G1"], "ING": ["I1"]})

    def test_an_update_that_never_reaches_its_state_is_refused_after_wait_s(self):
        w = World(["GW", "ING"])
        w.promote = False
        with self.assertRaisesRegex(RuntimeError, "still QUEUED after 1000 s"):
            wait_world(w, self.one, wait_s=1000)


class PlanText(unittest.TestCase):
    """The plan text (and so the harness's "apply makes" block) shows a bronze landing's pipelines: per source connection."""

    def plan(self, second_connection: bool):
        from lfc_log_silver import flowthrough_plan as fp
        b = {"catalog": "bronze_cat", "schema": "{tenant}_bronze", "pipelines": "make", "continuous": True}
        land = SimpleNamespace(name="bronze", route="lfc_bronze", connection="conn_a", read_from="primary", spec=None,
                               capture=None, tenants=["t001"] if second_connection else ["t001", "t002"],
                               database="SalesDB", bronze=b)
        gateways = [SimpleNamespace(connection="conn_b", read_from="primary", tenants=["t002"])] if second_connection else []
        settings = SimpleNamespace(landings=[land], gateways=gateways, tenants=["t001", "t002"], connection="conn_a",
                                   read_from="primary", history=False)
        return fp.Plan._bronze_lines(SimpleNamespace(settings=settings, base="ftbase", epoch=7))

    def test_one_connection_shows_the_bronze_schema_mode_and_its_gateway_and_ingestion(self):
        text = "\n".join(self.plan(second_connection=False))
        self.assertIn("bronze bronze_cat.{tenant}_bronze", text)
        self.assertIn("pipelines make", text)
        self.assertIn("apply makes, per source connection", text)
        self.assertIn("conn_a (2 tenant(s), t001..t002): gateway ftbase_bgw_7, ingestion ftbase_bap_7", text)

    def test_two_connections_show_a_gateway_and_ingestion_each(self):
        lines = self.plan(second_connection=True)
        self.assertIn("    conn_a (1 tenant(s), t001): gateway ftbase_bgw_7, ingestion ftbase_bap_7", lines)
        self.assertIn("    conn_b (1 tenant(s), t002): gateway ftbase_bgw_conn_b_7, ingestion ftbase_bap_conn_b_7", lines)

    def test_existing_shows_the_mode_and_no_pipelines_to_make(self):
        from lfc_log_silver import flowthrough_plan as fp
        land = SimpleNamespace(bronze={"catalog": "c", "schema": "{tenant}_bronze", "pipelines": "existing",
                                        "continuous": False})
        lines = fp.Plan._bronze_lines(SimpleNamespace(settings=SimpleNamespace(landings=[land], gateways=[], tenants=[],
                                                                               connection="x", read_from="p"),
                                                       base="b", epoch=1))
        self.assertEqual(len(lines), 1)
        self.assertIn("pipelines existing, triggered", lines[0])


class Naming(unittest.TestCase):
    def test_the_plan_text_and_apply_share_the_name_rule(self):
        from lfc_log_silver import flowthrough_plan as fp
        self.assertEqual(fp.bronze_pipeline_name("ftbase", "gateway", 7, "conn_a", set()), "ftbase_bgw_7")
        self.assertEqual(fp.bronze_pipeline_name("ftbase", "ingestion", 7, "conn_a", {"ftbase_bap_7"}),
                         "ftbase_bap_conn_a_7")
        self.assertEqual(bp.new_name(P, "gateway", "conn_a", set()), "ftbase_bgw_7")


class BronzeSchemas(unittest.TestCase):
    """deploy.bronze_schemas: each tenant's bronze schema made when missing and recorded as apply's; one there before is
    recorded as not made (remove() leaves it)."""

    def test_the_missing_schema_is_made_and_recorded_as_ours_the_existing_one_as_not(self):
        from lfc_flowthrough import deploy
        session = mock.Mock()
        session.sql.return_value.collect.return_value = []
        rows = []
        with mock.patch.object(deploy, "_existing_schemas", return_value={"t001_bronze"}), \
             mock.patch.object(deploy, "_records", side_effect=lambda s, c, r: rows.extend(r)):
            got = deploy.bronze_schemas(session, {"state": "x"}, deployment(), {})
        self.assertEqual(got, ["`bronze_cat`.`t001_bronze`", "`bronze_cat`.`t002_bronze`"])
        self.assertEqual([(r[0], r[2], r[3]) for r in rows],
                         [("schema", "t001_bronze", False), ("schema", "t002_bronze", True)])
        made = [str(c.args[0]) for c in session.sql.call_args_list]
        self.assertEqual(made, ["CREATE SCHEMA IF NOT EXISTS `bronze_cat`.`t001_bronze`",
                                "CREATE SCHEMA IF NOT EXISTS `bronze_cat`.`t002_bronze`"])


class SnapshotWaits(unittest.TestCase):
    """BronzeCheck.pipelines_up / snapshot_all: with make, every connection's pipelines are waited for before the snapshot
    land; existing waits for nothing here (the tenants' pipelines aren't this check's)."""

    def check(self, pipelines):
        with open(os.path.join(HERE, "..", "examples", "bronze-own-landing.yaml")) as fh:
            text = fh.read()
        c = bc.BronzeCheck(text, None, object(), None, rounds=3, out=lambda *_: None,
                           clock=lambda: 0.0, sleep=lambda s: None, every_s=1, wait_s=10)
        c.d = {"tenants": [{"tenant": "t001"}], "tables": ["orders"],
               "bronze": {"catalog": "bronze_cat", "schema": "{tenant}_bronze", "pipelines": pipelines,
                          "continuous": True}}
        c.snapshot_wait_s, c.every_s = 100, 1
        c.land = mock.Mock(name="land")
        c.mark = mock.Mock(name="mark")
        c.bronze_versions = mock.Mock(return_value={("t001", "orders"): 3})
        return c

    def rows(self, two=False):
        out = [{"kind": "pipeline", "name": "g1", "id": "GW1", "detail": {"role": "gateway", "connection": "conn_a"}},
               {"kind": "pipeline", "name": "i1", "id": "ING1", "detail": {"role": "ingestion", "connection": "conn_a"}},
               {"kind": "pipeline", "name": "hot_x", "id": "H", "detail": {"flows": ["a"]}}]
        if two:
            out += [{"kind": "pipeline", "name": "g2", "id": "GW2", "detail": {"role": "gateway", "connection": "conn_b"}},
                    {"kind": "pipeline", "name": "i2", "id": "ING2", "detail": {"role": "ingestion", "connection": "conn_b"}}]
        return out

    def patched(self):
        return (mock.patch("lfc_flowthrough.deploy.mine", return_value=self.rows(two=True)),
                mock.patch("lfc_flowthrough.deploy.settings", return_value={}),
                mock.patch("lfc_rest.Rest.of", return_value="API"))

    def test_make_waits_for_every_connections_pipelines_before_the_land(self):
        c = self.check("make")
        order = []
        a, b, d = self.patched()
        with a, b, d, mock.patch.object(bp, "wait_up",
                                        side_effect=lambda api, groups, **k: (order.append(("up", groups, k)), {"GW1": ["u1-GW1"]})[1]) as up:
            c.land.side_effect = lambda *a, **k: order.append(("land",)) or 0
            c.snapshot_all()
        self.assertEqual(order[0][0], "up")
        self.assertEqual(order[0][1], [{"gateway": "GW1", "ingestion": "ING1"}, {"gateway": "GW2", "ingestion": "ING2"}])
        self.assertEqual(order[0][2]["ingestion_done"], "RUNNING")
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
        ticks = iter([0, 0, 200])
        c.clock = lambda: next(ticks)
        a, b, d = self.patched()
        with a, b, d, mock.patch.object(bp, "wait_up"):
            with self.assertRaisesRegex(RuntimeError, "no first commit after 100 s"):
                c.pipelines_up()


if __name__ == "__main__":
    unittest.main()
