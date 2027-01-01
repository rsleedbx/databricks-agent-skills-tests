"""job.silver_landings' setup: each landing's inputs, idle check and refusal reads run in the landing's own thread; one
barrier after them all, so every refusal is known before any landing writes; the state table the gateway landings share
is written one statement at a time; the step seconds are on each landing and once per pass (the breakdown line).
Offline: rounds.inputs and dbz_landing.landing are fakes that meet at a barrier, flowthrough.step a recorder."""
import os
import sys
import threading
import time
import types
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
from test_landings import (D, DBZ_LOG, GW_LOG, Session, Steps, dbz_landing as dbz_fixture,  # noqa: E402
                           gateway_landing, gateway_ready, kept_rows)
from lfc_flowthrough import applier, conn_check, job, rounds  # noqa: E402
from lfc_flowthrough import dbz_landing  # noqa: E402


def mixed_d() -> dict:
    """Two landings of one record: t001 through a gateway, t002 through Debezium (the views' and rounds' own shape)."""
    def landing(name, route, log, tenant):
        return {"name": name, "route": route, "log": log, "database": "db", "connection": "c",
                "tenants": [{"tenant": tenant, "label": f"db.{tenant}", "database": "db", "connection": "c"}],
                "gateways": [], "silver": f"silver__{name}"}
    return {**D, "route": "gateway", "landings": [landing("gateway", "gateway", GW_LOG, "t001"),
                                                  landing("debezium_zerobus", "debezium_zerobus", DBZ_LOG, "t002")]}


def gateway_inputs(barrier=None, log=GW_LOG, keys=("id",), events=None):
    """rounds.inputs as a ready gateway landing: one fake per call, its setup met at barrier (if given)."""
    landing = gateway_landing(keys=keys, log=log)

    def fake(w, session, v, members_when_waiting=False):
        if barrier is not None:
            barrier.wait()
        if events is not None:
            events.append("gateway setup")
        got = {"ready": True, "members": landing["members"], "extra": landing["extra"], "to": landing["to"], "ent": {}}
        return {"copied": 1, "failed": 0, "waiting": []}, got, []
    return fake


def dbz_inputs(barrier=None, keys=("id",), log=DBZ_LOG, events=None):
    """dbz_landing.landing: the Debezium landing's inputs, its setup met at barrier (if given)."""
    def fake(w, session, d, v):
        if barrier is not None:
            barrier.wait()
        if events is not None:
            events.append("dbz setup")
        g = gateway_landing(keys=keys, log=log)
        return {"members": g["members"], "extra": g["extra"], "to": g["to"], "edges": {}, "history": False, "log": log}
    return fake


def run_setup(gw, dz, session=None, step=None):
    session = session or Session()
    step = step or Steps()
    with mock.patch.object(rounds, "inputs", side_effect=gw), \
            mock.patch.object(dbz_landing, "landing", side_effect=dz), \
            mock.patch("lfc_log_silver.flowthrough.step", step):
        return job.silver_landings(mock.MagicMock(), session, mixed_d()), session, step


class LandingSetups(unittest.TestCase):
    def test_the_two_landings_setups_run_at_the_same_time(self):
        barrier = threading.Barrier(2, timeout=5)   # a serial setup breaks it: the first waits alone and times out
        out, _, step = run_setup(gateway_inputs(barrier), dbz_inputs(barrier))
        self.assertEqual(sorted(out["silver"]["landings"]), ["debezium_zerobus", "gateway"])
        self.assertEqual(len(step.calls), 2)

    def test_every_landings_setup_is_done_before_the_first_write(self):
        events = []
        barrier = threading.Barrier(2, timeout=5)

        class Logged(Steps):
            def __call__(self, session, schema, *a, **kw):
                events.append("write")
                return super().__call__(session, schema, *a, **kw)
        run_setup(gateway_inputs(barrier, events=events), dbz_inputs(barrier, events=events), step=Logged())
        first_write = events.index("write")
        self.assertEqual(sorted(events[:first_write]), ["dbz setup", "gateway setup"])

    def test_a_refusal_in_one_landings_reads_stops_both_before_any_write(self):
        step, session = Steps(), Session()
        with self.assertRaisesRegex(ValueError, "debezium_zerobus: t1: a keyless table"):
            run_setup(gateway_inputs(), dbz_inputs(keys=(), log="cat.ctl3.cdc_log"), session=session, step=step)
        self.assertEqual(step.calls, [])   # the good landing's round never started: the refusal is known first

    def test_every_landings_setup_error_is_named_and_nothing_is_written(self):
        def boom(name):
            def fake(*a, **kw):
                raise RuntimeError(f"{name} boom")
            return fake
        step = Steps()
        with self.assertRaisesRegex(RuntimeError, "gateway: RuntimeError: gateway boom.*debezium_zerobus: RuntimeError: "
                                                  "debezium_zerobus boom"):
            run_setup(boom("gateway"), boom("debezium_zerobus"), step=step)
        self.assertEqual(step.calls, [])

    def test_a_config_refusal_in_the_setup_stays_a_value_error(self):
        def refuse(*a, **kw):
            raise ValueError("debezium_zerobus: an AUTO CDC table has no pipeline in this round")
        with self.assertRaises(ValueError) as ctx:
            run_setup(gateway_inputs(), refuse)
        self.assertIn("AUTO CDC", str(ctx.exception))

    def test_a_failed_refusal_read_keeps_its_type(self):
        from lfc_flowthrough import applier as ap
        with mock.patch.object(ap, "landing_built", side_effect=RuntimeError("warehouse went away")):
            with self.assertRaises(RuntimeError) as ctx:
                run_setup(gateway_inputs(), dbz_inputs())
        self.assertIn("warehouse went away", str(ctx.exception))

    def test_the_setup_steps_are_on_each_landing_and_once_per_pass(self):
        out, _, _ = run_setup(gateway_inputs(), dbz_inputs())
        for name in ("gateway", "debezium_zerobus"):
            row = out["silver"]["landings"][name]
            for key in ("started", "ended", "seconds", "inputs_s", "idle_s", "refusals_s"):
                self.assertIn(key, row, (name, key))
            self.assertGreaterEqual(row["inputs_s"], 0.0)
        self.assertEqual(set(out["silver"]["steps"]), {"barrier_s", "relations_s", "views_s"})
        self.assertEqual(set(out["silver"]["setup_steps"]), {"gateway", "debezium_zerobus"})

    def test_a_landing_that_is_waiting_has_no_round_and_no_idle_step(self):
        gw = gateway_inputs()

        def waiting(w, session, v, members_when_waiting=False):
            snap, got, missing = gw(w, session, v)
            return {"copied": 0}, {**got, "ready": False}, [("t001", "trade")]
        out, _, step = run_setup(waiting, dbz_inputs())
        self.assertEqual(out["waiting"], ["gateway"])
        self.assertEqual(out["snapshots"]["gateway"]["waiting"], 1)
        self.assertEqual([c["schema"] for c in step.calls], ["`cat`.`silver__debezium_zerobus`"])

    def test_the_table_listing_is_read_only_when_the_kept_positions_pass(self):
        session = Session(state=kept_rows(3))   # the log is at 5: the landing has changes, so it is not idle
        self.assertEqual(applier.idle_landings(session, D, {"gateway": gateway_ready(5)}), set())
        self.assertFalse([s for s in session.statements if "information_schema.tables" in s])

    def test_checked_apply_landings_reads_no_refusal_again(self):
        session, step = Session(), Steps()
        landings = {"gateway": gateway_ready(5), "debezium_zerobus": {**dbz_fixture(), "copied": 0, "labels": ["dbz.t1"]}}
        with mock.patch("lfc_log_silver.flowthrough.step", step):
            applier.apply_landings(session, D, landings, checked=True)
        self.assertFalse([s for s in session.statements if s.startswith("SHOW ")])


class StateTableWrites(unittest.TestCase):
    def test_the_gateway_landings_share_one_state_table_and_its_writes_go_one_at_a_time(self):
        class Slow(Session):
            def __init__(self):
                super().__init__()
                self.active = self.peak = 0
                self.lock = threading.Lock()

            def sql(self, text):
                with self.lock:
                    self.active += 1
                    self.peak = max(self.peak, self.active)
                time.sleep(0.05)   # a write in flight while the other landing's thread asks for its own
                with self.lock:
                    self.active -= 1
                return super().sql(text)
        session = Slow()
        threads = [threading.Thread(target=rounds.record_copies, args=(session, D, [((f"t00{i}", "t1"), ("snap", "1"))]))
                   for i in (1, 2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(5)
        self.assertEqual(session.peak, 1)
        self.assertEqual(len([s for s in session.statements if s.startswith("INSERT INTO")]), 2)


class CopyBudget(unittest.TestCase):
    def test_every_landings_copies_share_one_budget_per_warehouse(self):
        from lfc_change_source import source_cap
        wh = types.SimpleNamespace(id="budget-w", api=mock.MagicMock(get=mock.MagicMock(return_value={"max_num_clusters": 1})))
        key = rounds._copy_key(wh)
        self.assertEqual(rounds._copy_key(wh), key)   # one key for the warehouse, whichever landing asks
        self.assertEqual(source_cap.cap(key), rounds.WAREHOUSE_SLOTS)
        self.assertNotEqual(rounds._copy_key(types.SimpleNamespace(id="other", api=None)), key)


class BreakdownLine(unittest.TestCase):
    def test_a_mixed_round_prints_each_landings_steps_and_the_once_only_ones(self):
        row = {"landings": [{"name": "gateway", "inputs_s": 8.1, "idle_s": 0.0, "refusals_s": 0.2, "round_s": 22.4},
                            {"name": "debezium_zerobus", "idle": True, "round_s": None}],
               "setup": {"barrier_s": 25.1, "relations_s": 1.3, "views_s": 2.0}}
        self.assertEqual(conn_check.breakdown(3, row), "round 3 steps: gateway inputs 8.1 idle 0 refusals 0.2 round 22.4; "
                                                       "debezium_zerobus idle; once: barrier 25.1, relations 1.3, views 2")

    def test_a_round_with_no_steps_says_none(self):
        self.assertEqual(conn_check.breakdown(1, {"landings": []}), "round 1 steps: none")


if __name__ == "__main__":
    unittest.main()
