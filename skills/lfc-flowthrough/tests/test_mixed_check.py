"""Offline checks of the mixed FlowThrough check (tenants on different routes: conn_check's per-tenant reads, the
timing claims, the hold round, the union-view read per tenant, the own-landing-only read), the harness's names and plan
lines for a mixed config, the config's hold and faster keys, and stage_check's partial route. Fakes only: a fake
warehouse and source (conn_check.ConnCheck runs against them), a fake clock (sleep moves it), deploy's apply, mine, remove,
stop and hold_landing stand-ins.

    python3 -m unittest discover -s skills/lfc-flowthrough/tests
"""
import contextlib
import json
import os
import re
import sys
import threading
import unittest
from concurrent import futures
from types import SimpleNamespace
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, HERE)
from lfc_flowthrough import skill_paths  # noqa: E402

skill_paths.add()
from lfc_flowthrough import conn_check as cc  # noqa: E402
from lfc_flowthrough import deploy as dp  # noqa: E402
from lfc_flowthrough import harness as h  # noqa: E402
from lfc_flowthrough import job  # noqa: E402
from lfc_flowthrough import rounds as fr  # noqa: E402
from lfc_flowthrough import stage_check as sc  # noqa: E402
import test_conn_check as T  # noqa: E402   (its fixtures: COLS, Rows, config, RECORD)

# t1 lands through the gateway g1 (change tracking), t2 through Debezium Server (its own landing, dz): one applier
MIXED = {"catalog": "cat", "control": "ctl", "silver": "silver", "log": "cat.ctl.cdc_log", "database": "db",
         "source_type": "sqlserver", "history": False, "tables": ["a", "b"], "absent": [], "route": "gateway",
         "method": "merge_round", "hot": [],
         "tenants": [{"tenant": "t1", "label": "db.t1", "database": "db", "connection": "conn-p"}],
         "gateways": [{"name": "g1", "id": "gid1", "connection": "conn-p", "tenants": ["t1"]}],
         "landings": [
             {"name": "gateway", "route": "gateway", "connection": "conn-p", "capture": "ct",
              "tenants": [{"tenant": "t1", "label": "db.t1", "database": "db", "connection": "conn-p"}],
              "database": "db", "log": "cat.ctl.cdc_log", "silver": "cat.silver__gateway", "debezium": None,
              "gateways": ["g1"]},
             {"name": "dz", "route": "debezium_zerobus", "connection": "conn-q", "capture": "cdc",
              "tenants": [{"tenant": "t2", "label": "db.t2", "database": "db", "connection": "conn-q"}],
              "database": "db", "log": "cat.ctl.cdc_log_dz", "silver": "cat.silver__dz",
              "debezium": {"zerobus.client_id": "cid"}, "gateways": []}]}
LAND = {"t1": "gateway", "t2": "dz"}


def config(hold: str | None = None, faster: str | None = None, rounds: int = 3) -> str:
    text = T.config(mode="merge", rounds=rounds)
    if hold:
        text += f"  hold: {{landing: {hold}, rounds: 1}}\n"
    if faster:
        text += f"  faster: {faster}\n"
    return text


class Fake:
    """The warehouse and the source of a two-landing run. Each tenant's source digest is its write count; its silver
    digest is what its landing has applied: the gateway's landed count (a land job copies it, unless the gateway is held),
    Debezium's own count (no land). A landing's silver moves after `delay[landing]` silver passes; a held landing is not
    read. leak: (tenant, landing) pairs whose rows also sit in that landing's silver table."""

    def __init__(self, delay=None, leak=(), cols2=None, ignore_hold=False, db2=None, waiting=(), dur=None, serial=None):
        self.src = {"t1": 0, "t2": 0}
        self.silver = {"t1": 0, "t2": 0}
        self.landed = {"t1": 0}
        self.passes = {"t1": 0, "t2": 0}
        self.delay = {"gateway": 1, "dz": 1, **(delay or {})}
        self.held: set = set()
        self.leak = set(leak)
        self.cols2 = cols2
        self.ignore_hold = ignore_hold
        self.waiting = set(waiting)   # landings whose snapshot isn't in yet: their silver doesn't move, the round says so
        self.db2 = db2
        self.dur = {"gateway": 50.0, "dz": 90.0, **(dur or {})}   # each landing's silver round, seconds (its timings)
        self.serial = serial   # None: the landings' rounds overlap; else their order, one after another (serial=("dz", "gateway"))
        self.writes, self.statements, self.remote_calls, self.holds = [], [], [], []
        self.calls: list = []     # the jobs' runs, in order (land, silver, pending)
        self.now = None   # the run's clock (run_mixed): each read takes TICK seconds, so reads of one poll differ in time

    # the source: a batch per tenant, through the tenant's database
    def runner(self, sql, database):
        t = re.search(r"\[(t\d)\]\.", sql).group(1)
        self.writes.append((sql, database))
        self.src[t] += 1
        self.passes[t] = 0
        return f"lfc-ct-version: {self.src[t]}\n"

    def staged_version(self, g):   # the gateway stages its writes at once (a held gateway's is not asked)
        return self.src["t1"]

    def hold(self, w, session, config, landing, hold=True, profile=None, package=None, out=print):
        self.holds.append((landing, hold))
        if hold and not self.ignore_hold:
            self.held.add(landing)
            return "not running"
        self.held.discard(landing)
        return "started"

    def _cols(self, t):
        return [(t,) + r[1:] for r in (self.cols2 if (t == "t2" and self.cols2) else T.COLS)]

    def sql(self, text, args=None):
        self.statements.append(text)
        if self.now is not None:
            self.now[0] += TICK
        if args:   # remote_query: the columns, the keys, the digests, through a connection and database
            q = args["q"]
            self.remote_calls.append((args["conn"], args["db"]))
            if "FROM sys.tables" in q:
                tenants = re.findall(r"N'(t\d)'", q.split("t.name IN")[0])
                return T.Rows([r for t in tenants for r in self._cols(t)])
            if "MAX(CAST(" in q:
                return T.Rows([(t, x, 1000 if t == "t1" else 2000) for t, x in re.findall(r"N'(t\d)' AS s, N'(\w)' AS t", q)])
            return T.Rows([(f"{t}|{x}", 10, self.src[t]) for t, x in re.findall(r"'(t\d)\|(\w)'", q)])
        if "COUNT(*) AS n FROM" in text:   # the leak read: per branch (landing table, tenants' labels)
            rows = []
            for branch in text.split(" UNION ALL "):
                m = re.search(r"concat\('(\w+)\|(\w+)\|', _source\)", branch)
                members = re.findall(r"'([^']+)'", branch.split(" WHERE ")[1].split(" GROUP BY ")[0])
                for t, landing in sorted(self.leak):
                    if m and m.group(2) == landing and f"db.{t}" in members:
                        rows.append((f"{m.group(1)}|{landing}|db.{t}", 3))
            return T.Rows(rows)
        rows = []   # silver's digest: per branch (table, the tenants its where names)
        for branch in text.split(" UNION ALL "):
            m = re.search(r"concat\('(\w+)\|', _source\)", branch)
            where = branch.split(" WHERE ")[1].split(" GROUP BY ")[0] if " WHERE " in branch else ""
            members = re.findall(r"'([^']+)'", where)
            for t in ("t1", "t2"):
                if m and (not members or f"db.{t}" in members):
                    rows.append((f"{m.group(1)}|db.{t}", 10, self.silver[t]))
        return T.Rows(rows)

    # the deployment's jobs: a land copies the gateway's changes (not while held); a silver round moves each landing's
    # tenants after its delay in passes
    def job_run(self, w, session, d, what, landing=None, applied=None):
        self.calls.append(what)
        if what == "land":
            if "gateway" not in self.held:
                self.landed["t1"] = self.src["t1"]
            return {"land": {"g1": {"rows": 3}}}
        if what == "silver":
            ran = sorted(set(LAND.values()) - self.waiting - self.held)   # the landings whose rounds run this pass
            timing, T = {}, (self.now[0] if self.now is not None else 0.0)
            cursor = T
            for n in (self.serial or ran):
                if n not in ran:
                    continue
                start = cursor if self.serial else T   # serial: one after another; else all at the pass's start
                timing[n] = {"started": start, "ended": start + self.dur[n], "seconds": self.dur[n]}
                cursor = timing[n]["ended"]
            for t, landing in LAND.items():
                if landing in self.held or landing in self.waiting:
                    continue
                target = self.landed[t] if landing == "gateway" else self.src[t]
                if target == self.silver[t]:
                    continue
                self.passes[t] += 1
                if self.passes[t] >= self.delay[landing]:
                    self.silver[t], self.passes[t] = target, 0
            # job.silver_landings' shape: the waiting landings, the idle (held) ones, their snapshots, apply_landings' result
            return {"waiting": sorted(self.waiting), "idle": sorted(self.held), "snapshots": {},
                    "silver": {"silver_s": 1.0, "landings": timing},
                    "to": {"dz": {"t2": ["n", self.src["t2"]]}}}   # the Debezium landing's positions this round read
        if what == "pending":   # job.pending_landings: the Debezium landing with something past the positions it read
            new = [landing for t, landing in LAND.items() if landing == "dz" and self.has_new(t, landing)]
            return {"new": sorted(new)}
        return {}

    def has_new(self, t, landing) -> bool:
        if landing in self.held or landing in self.waiting:
            return False
        target = self.landed[t] if landing == "gateway" else self.src[t]
        return target != self.silver[t]


def patched(fake: Fake, record=MIXED) -> list:
    """The deployment stand-ins, not started: apply and remove do nothing, the plan is a mock, the record is read back,
    the jobs and the holds are the fake's."""
    plan = mock.MagicMock(jobs=[{}], hot=[], tenants=["t1", "t2"],
                          settings=mock.Mock(route="gateway", capture="ct", type="sqlserver"))
    plan_mod = mock.MagicMock()
    plan_mod.return_value.plan.return_value = plan
    done = {p: ("snap", "pos") for p in fr.pairs(record, ["t1", "t2"])}   # the snapshots copied (the state table's read)
    return [mock.patch.object(fr, "done", return_value=done), mock.patch.object(dp, "apply"), mock.patch.object(dp, "remove", return_value=[]),
            mock.patch.object(dp, "stop", return_value=[]), mock.patch.object(dp, "settings"),
            mock.patch.object(dp, "_plan_mod", plan_mod),
            mock.patch.object(dp, "mine", return_value=[{"kind": "deploy", "detail": {"deploy": record}}]),
            mock.patch.object(dp, "jobs_of", return_value=["land", "silver"]),
            mock.patch.object(dp, "hold_landing", create=True, side_effect=fake.hold),
            mock.patch.object(cc, "refusals", return_value=[]),
            mock.patch.object(job, "run", side_effect=fake.job_run),
            mock.patch.object(cc.ConnCheck, "staged_version", lambda self, g: fake.staged_version(g))]


TICK = 0.01   # seconds a read takes on the fake clock


def direct(fn, *args):
    """A spawn that runs the pass at once, in the caller's thread (the tests' deterministic run); its future is done."""
    fut = futures.Future()
    try:
        fut.set_result(fn(*args))
    except BaseException as e:  # noqa: BLE001 -- the future carries it, as a thread's would
        fut.set_exception(e)
    return fut


def run_mixed(fake: Fake, text=None, rounds=3, record=MIXED, tick: bool = True, spawn=direct, on_sleep=None):
    """ConnCheck run on the fakes: (the check, its result, or the error it raised). tick: each read takes TICK seconds
    (off: every read of the run is at one moment). spawn: runs the silver passes (direct: at once; a threaded test
    passes the gated fake's). on_sleep(now): the test's hook on each sleep of the check."""
    now = [0.0]
    fake.now = now if tick else None

    def sleep(s):
        now[0] += s
        if on_sleep:
            on_sleep(now[0])
    c = cc.ConnCheck(text or config(rounds=rounds), "W", fake, fake.runner, rounds=rounds, every_s=1, wait_s=60,
                     out=lambda *_: None, clock=lambda: now[0], sleep=sleep,
                     spawn=spawn)
    with contextlib.ExitStack() as stack:
        for p in patched(fake, record):
            stack.enter_context(p)
        try:
            return c, c.run()
        except Exception as e:  # noqa: BLE001 -- the tests read the error
            return c, e


class Claims(unittest.TestCase):
    def test_a_mixed_run_passes_every_claim(self):
        c, got = run_mixed(Fake())
        self.assertTrue(got["ok"], got)
        self.assertEqual(set(got["claims"]), {"not_held_back", "own_landing_only", "each_tenant_correct"})
        self.assertTrue(all(v["ok"] for v in got["claims"].values()), got["claims"])

    def test_rows_say_each_tenant_caught_up_and_when(self):
        c, got = run_mixed(Fake(delay={"dz": 3}))
        row = got["rounds"][1]
        self.assertEqual(set(row["tenants"]), {"t1", "t2"})
        self.assertTrue(row["tenants"]["t1"]["caught_up"] and row["tenants"]["t2"]["caught_up"])
        self.assertLess(row["tenants"]["t1"]["latency_s"], row["tenants"]["t2"]["latency_s"])   # from the writes
        self.assertEqual(row["not_held_back"][0]["faster"], "gateway")
        self.assertEqual(row["not_held_back"][0]["slower"], "dz")
        self.assertTrue(row["not_held_back"][0]["ok"])

    def test_not_held_back_fails_when_the_faster_landing_finishes_after_the_other(self):
        # the same timings, the claim named the other way round: the debezium tenant must not be the faster one
        c, got = run_mixed(Fake(delay={"dz": 3}), text=config(faster="dz"))
        self.assertTrue(got["ok"], "the rounds catch up; only the claim fails")
        nhb = got["claims"]["not_held_back"]
        self.assertFalse(nhb["ok"])
        self.assertEqual(nhb["failed"][0]["faster"], "dz")
        self.assertTrue(all(v["ok"] for k, v in got["claims"].items() if k != "not_held_back"))

    def test_a_leak_fails_own_landing_only_and_the_round(self):
        c, err = run_mixed(Fake(leak={("t1", "dz")}))
        self.assertIsInstance(err, RuntimeError)
        self.assertIn("t1.a in dz (not its landing)", str(err))
        got = c.result()
        self.assertFalse(got["ok"])
        self.assertFalse(got["claims"]["own_landing_only"]["ok"])
        self.assertEqual(got["claims"]["own_landing_only"]["leaks"][0]["tenant"], "t1")


class Overlap(unittest.TestCase):
    """not_held_back is the overlap of each silver pass's landing rounds (their started and ended times, job side): the
    faster landing started before the slower one ended and ended before it ended. Overlapping rounds pass; a tie fails; a
    serial pass with the faster second fails (it started after the slower finished); the read order alternates."""

    def test_overlapping_rounds_pass(self):
        c, got = run_mixed(Fake(delay={"dz": 3}))
        nhb = got["rounds"][1]["not_held_back"]
        self.assertTrue(nhb and all(x["ok"] for x in nhb), nhb)
        self.assertFalse(any(x["tie"] for x in nhb))
        self.assertLess(nhb[0]["faster_started_s"], nhb[0]["slower_ended_s"])   # the faster started before the slower ended
        self.assertLess(nhb[0]["faster_ended_s"], nhb[0]["slower_ended_s"])

    def test_a_tie_fails(self):
        c, got = run_mixed(Fake(dur={"dz": 50.0}), tick=False)   # both rounds end at one moment
        self.assertTrue(got["ok"], "the rounds catch up; only the claim's order isn't shown")
        nhb = got["rounds"][1]["not_held_back"][0]
        self.assertIs(nhb["ok"], False)
        self.assertTrue(nhb["tie"])
        self.assertFalse(got["claims"]["not_held_back"]["ok"])

    def test_a_serial_pass_with_the_faster_second_fails(self):
        c, got = run_mixed(Fake(serial=("dz", "gateway")))   # dz first, then the gateway (the faster) started after it ended
        self.assertTrue(got["ok"], "the rounds catch up; only the claim fails")
        self.assertIs(got["rounds"][1]["not_held_back"][0]["ok"], False)
        self.assertFalse(got["claims"]["not_held_back"]["ok"])

    def test_a_serial_pass_with_the_faster_first_passes_the_faster_never_waited(self):
        c, got = run_mixed(Fake(serial=("gateway", "dz")))
        self.assertTrue(got["claims"]["not_held_back"]["ok"])

    def test_the_read_order_alternates_each_poll(self):
        c, got = run_mixed(Fake())
        first, second = c.read_order(), c.read_order()
        self.assertEqual([L["name"] for L in first], [L["name"] for L in second][::-1])

    def test_the_leaks_are_read_once_a_round_not_at_every_poll(self):
        c, got = run_mixed(Fake(delay={"dz": 3}))
        self.assertGreater(got["rounds"][1]["wait_s"], 0)
        self.assertEqual(c.leak_checks, len(got["rounds"]))


class Waiting(unittest.TestCase):
    def test_a_waiting_landing_is_not_expected_and_the_others_still_pass(self):
        c, got = run_mixed(Fake(waiting=("dz",)))
        self.assertTrue(got["ok"], got)
        row = got["rounds"][1]
        self.assertEqual(row["waiting"], ["dz"])
        self.assertEqual(set(row["tenants"]), {"t1"})                      # dz's tenant has no row to be late in
        self.assertTrue(row["caught_up"])
        self.assertIsNone(row["not_held_back"][0]["ok"])                   # the timing claim needs both landings
        self.assertTrue(got["claims"]["each_tenant_correct"]["ok"])

    def test_a_round_with_no_waiting_landing_has_no_waiting_key(self):
        c, got = run_mixed(Fake())
        self.assertNotIn("waiting", got["rounds"][1])


class Hold(unittest.TestCase):
    def test_hold_the_debezium_landing_for_a_round(self):
        fake = Fake()
        c, got = run_mixed(fake, text=config(hold="dz"))
        self.assertTrue(got["ok"], got)
        self.assertEqual(fake.holds, [("dz", True), ("dz", False)])    # stopped before round 1, restarted after it
        r1, r2 = got["rounds"][1], got["rounds"][2]
        self.assertTrue(r1["caught_up"])                                  # the hold round: the others caught up
        self.assertTrue(r1["tenants"]["t1"]["caught_up"])
        self.assertEqual(r1["hold"]["held_tenants"], ["t2"])
        self.assertEqual(r1["hold"]["held_caught_up"], [])                # t2 did not match while stopped
        self.assertTrue(r2["tenants"]["t2"]["caught_up"])                 # and did, the round after the restart
        self.assertNotIn("not_held_back", r1)                             # the hold round is not a timing claim
        self.assertTrue(got["claims"]["hold"]["ok"])
        self.assertEqual(got["claims"]["hold"]["rounds"], [1])
        self.assertTrue(got["claims"]["each_tenant_correct"]["ok"])

    def test_a_gateway_landing_cannot_be_held(self):   # deploy.hold_landing refuses a gateway's producer
        gw = SimpleNamespace(settings=SimpleNamespace(
            landings=[SimpleNamespace(name="gateway", route="gateway"),
                      SimpleNamespace(name="dz", route="debezium_zerobus")],
            test={"hold": {"landing": "gateway"}, "rounds": 3}))
        self.assertIn("apply refuses it", " ".join(cc.hold_refusals(gw)))

    def test_a_held_landing_that_catches_up_while_stopped_fails_the_run(self):
        c, err = run_mixed(Fake(ignore_hold=True), text=config(hold="dz"))
        self.assertIsInstance(err, RuntimeError)
        self.assertIn("held dz's tenants caught up while its producer was stopped: t2", str(err))
        self.assertFalse(c.result()["ok"])

    def test_hold_refusals(self):
        one = SimpleNamespace(settings=SimpleNamespace(landings=[SimpleNamespace(name="gateway", route="gateway")],
                                                       test={"hold": {"landing": "gateway"}, "rounds": 4}))
        self.assertIn("nothing to hold back", " ".join(cc.hold_refusals(one)))
        two = SimpleNamespace(settings=SimpleNamespace(
            landings=[SimpleNamespace(name="gateway", route="gateway"), SimpleNamespace(name="dz", route="debezium_zerobus")],
            test={"hold": {"landing": "nope"}, "rounds": 3}))
        self.assertIn("not a landing of this config (gateway, dz)", " ".join(cc.hold_refusals(two)))
        last = SimpleNamespace(settings=SimpleNamespace(
            landings=[SimpleNamespace(name="gateway", route="gateway"), SimpleNamespace(name="dz", route="debezium_zerobus")],
            test={"hold": {"landing": "dz", "rounds": 3}, "rounds": 3}))
        self.assertIn("with a round after the restart", " ".join(cc.hold_refusals(last)))
        ok = SimpleNamespace(settings=SimpleNamespace(
            landings=[SimpleNamespace(name="gateway", route="gateway"), SimpleNamespace(name="dz", route="debezium_zerobus")],
            test={"hold": {"landing": "dz"}, "rounds": 3, "faster": "gateway"}))
        self.assertEqual(cc.hold_refusals(ok), [])
        bad = SimpleNamespace(settings=SimpleNamespace(
            landings=[SimpleNamespace(name="gateway", route="gateway"), SimpleNamespace(name="dz", route="debezium_zerobus")], test={"faster": "x"}))
        self.assertIn("not a landing", " ".join(cc.hold_refusals(bad)))


class PerTenant(unittest.TestCase):
    def check(self, fake, record=MIXED):
        now = [0.0]
        c = cc.ConnCheck(config(), "W", fake, fake.runner, rounds=3, every_s=1, out=lambda *_: None,
                         clock=lambda: now[0], sleep=lambda s: None)
        c.d = record
        c.mixed = True
        c.tables = {}
        return c

    def test_digests_go_through_each_tenants_connection_and_database(self):
        fake = Fake()
        dz = MIXED["landings"][1]
        t2 = {**dz["tenants"][0], "database": "db2", "label": "db2.t2"}   # the tenant's own database, as the record has it
        rec = {**MIXED, "landings": [MIXED["landings"][0], {**dz, "database": "db2", "tenants": [t2]}]}
        c = self.check(fake, rec)
        c.read_layout()
        self.assertEqual(c.by_source(), {("conn-p", "db"): ["t1"], ("conn-q", "db2"): ["t2"]})
        fake.remote_calls.clear()
        c.source_digests()
        self.assertEqual(sorted(set(fake.remote_calls)), [("conn-p", "db"), ("conn-q", "db2")])
        self.assertEqual(c.database_of("t2"), "db2")

    def test_the_source_type_is_a_lookup_and_refuses_other_engines(self):
        c = self.check(Fake())
        self.assertEqual(c.engine_of_tenant("t1"), "sqlserver")   # the record's source_type (sqlserver)
        rec = {**MIXED, "source_type": None, "landings": [MIXED["landings"][0], {**MIXED["landings"][1]}]}
        self.assertEqual(self.check(Fake(), rec).engine_of_tenant("t2"), "sqlserver")   # none given: SQL Server
        with self.assertRaisesRegex(ValueError, "SQL Server only so far"):
            self.check(Fake(), {**MIXED, "source_type": "oracle"}).engine_of_tenant("t1")

    def test_silver_reads_the_union_view_per_tenant_and_filters_by_tenant_when_specs_differ(self):
        # t2's column types differ from t1's: one read per group of tenants, each filtered to its own _source
        cols2 = [r[:4] + ("bigint",) + r[5:] if r[3] == "n" else r for r in T.COLS]
        fake = Fake(cols2=cols2)
        c = self.check(fake)
        c.read_layout()
        got, missing = c.silver_digests()
        self.assertEqual(missing, [])
        self.assertEqual(got[("t1", "a")], (10, 0))
        self.assertEqual(got[("t2", "b")], (10, 0))
        sql = [s for s in fake.statements if "_source IN" in s]
        self.assertTrue(any("_source IN ('db.t1')" in s for s in sql))
        self.assertTrue(any("_source IN ('db.t2')" in s for s in sql))
        self.assertTrue(all("`silver`.`a`" in s or "`silver`.`b`" in s for s in sql))

    def test_one_spec_is_one_statement_with_no_filter(self):
        fake = Fake()
        c = self.check(fake)
        c.read_layout()
        fake.statements.clear()
        c.silver_digests()
        self.assertEqual(len(fake.statements), 1)
        self.assertNotIn("_source IN", fake.statements[0])

    def test_the_own_landing_read_counts_the_other_landings_tenants(self):
        fake = Fake(leak={("t1", "dz")})
        c = self.check(fake)
        c.read_layout()
        leaks = c.leaks()
        self.assertEqual(leaks, [("t1", "dz", "a", 3), ("t1", "dz", "b", 3)])
        text = [s for s in fake.statements if "COUNT(*) AS n FROM" in s][0]
        self.assertIn("FROM `cat`.`silver__dz`.`a` WHERE _source IN ('db.t1')", text)   # t1's rows in dz's table
        self.assertIn("FROM `cat`.`silver__gateway`.`a` WHERE _source IN ('db.t2')", text)   # t2's rows in the gateway's

    def test_a_landing_tenant_may_be_a_bare_name_too(self):
        L = {"tenants": ["t9"], "database": "db", "connection": "conn-x"}
        self.assertEqual(fr.tenant_names(L), ["t9"])
        self.assertEqual(fr.landing_tenants(L), [{"tenant": "t9", "label": "db.t9", "database": "db", "connection": "conn-x"}])

    def test_a_record_with_landings_lists_every_landings_tenants(self):
        self.assertEqual([(r["tenant"], r["connection"]) for r in fr.tenants_of(MIXED)], [("t1", "conn-p"), ("t2", "conn-q")])
        self.assertEqual(fr.landing_of(MIXED, "t2")["name"], "dz")
        self.assertEqual(fr.landings_of(dict(T.RECORD))[0]["tenants"], ["t1", "t2"])

    def test_the_gateway_tenant_alone_is_versioned_and_the_debezium_tenant_is_not(self):
        c = self.check(Fake())
        self.assertTrue(c.versioned("t1"))
        self.assertFalse(c.versioned("t2"))
        self.assertTrue(c.any_versioned())

    def test_a_landing_whose_type_is_not_sqlserver_is_refused_by_name(self):
        c = self.check(Fake(), {**MIXED, "landings": [{**MIXED["landings"][0]}, {**MIXED["landings"][1], "source_type": "oracle"}]})
        c.read_layout()
        with self.assertRaisesRegex(ValueError, "oracle"):
            c.source_digests()


class Refusals(unittest.TestCase):
    def test_each_landing_route_and_its_debezium_settings(self):
        p = SimpleNamespace(settings=SimpleNamespace(landings=[
            SimpleNamespace(name="gateway", route="gateway", debezium={}),
            SimpleNamespace(name="ic", route="integrated_cdc", debezium={}),
            SimpleNamespace(name="dz", route="debezium_zerobus", debezium={})]))
        why = " ".join(cc.landing_refusals(p))
        self.assertIn("landing ic: transport integrated_cdc: the check runs the gateway and debezium_zerobus routes", why)
        self.assertIn("landing dz: flowthrough.debezium.* missing", why)
        self.assertNotIn("landing gateway", why)   # the config's own landing is refusals()'s


class Harness(unittest.TestCase):
    def mixed_plan(self):
        from lfc_log_silver import flowthrough_plan as fp
        with open(os.path.join(HERE, "..", "examples", "mixed-landings.yaml")) as f:
            return fp.plan(f.read(), epoch=1000)

    def test_a_mixed_run_is_named_mixed_and_a_variant_joins_it(self):
        p = self.mixed_plan()
        self.assertEqual(h.run_name(p, {}), "mixed")
        self.assertEqual(h.run_name(p, {"variant": "scoped"}), "mixed_scoped")
        self.assertEqual(h.run_name(self.one_landing(), {}), "gateway")

    def one_landing(self):
        from lfc_log_silver import flowthrough_plan as fp
        return fp.plan(T.config(mode="merge"), epoch=1000)

    def test_the_plan_lists_each_landing_and_the_hold(self):
        p = self.mixed_plan()
        test = {"gate": {"prediction": "p", "decision": "d", "why_not_known": "w"}, "rounds": 4,
                "hold": {"landing": "dz", "rounds": 1}}
        text = h.connection_plan_text(SimpleNamespace(catalog="cat"), test, p, "")
        self.assertIn("2 tenants on 2 landings (tenants on different routes): gateway (gateway): 1 tenant(s) (t001)", text)
        self.assertIn("dz (debezium_zerobus): 1 tenant(s) (t002), Debezium Server, no gateway", text)
        self.assertIn("hold: landing dz (debezium_zerobus): its producer stopped for round 1", text)
        self.assertIn("claims (results, each round): not_held_back (the faster landing gateway's round overlaps", text)
        self.assertIn("stage marks: mixed-n2.times", text)

    def test_the_one_landing_plan_text_has_no_landing_lines(self):
        p = self.one_landing()
        test = {"gate": {"prediction": "p", "decision": "d", "why_not_known": "w"}, "rounds": 4}
        text = h.connection_plan_text(SimpleNamespace(catalog="cat"), test, p, "")
        self.assertNotIn("landings", text)
        self.assertNotIn("claims (results", text)
        self.assertIn("stage marks: gateway-n2.times", text)


class StagePartial(unittest.TestCase):
    def test_a_partial_route_has_no_bands_and_is_not_gating(self):
        stages = sc.load(sc.DEFAULT_EXPECT)["stages"]
        meas = {"iteration": 1, "change_load_s": 30.0, "runs": {"mixed-n2": {
            "route": "mixed", "n": 2, "stages": {"churn": 40.0, "check_2": 5.0}, "parts": {}}}}
        exp = sc.expectations(meas, stages, [], sc.SLACK, {"mixed": "partial"}, 1)
        self.assertIsNone(exp["mixed"]["n2"]["churn"]["high"])
        rows = sc.check_rows({"churn": 40.0}, exp, "mixed", 2, stages)
        self.assertEqual([r["status"] for r in rows if r["stage"] == "churn"], ["no band"])
        self.assertEqual(sc.load(sc.DEFAULT_EXPECT)["route_status"]["mixed"], "partial")


class GatedFake(Fake):
    """The first change round's silver pass runs in a thread and is held open on the gate (settle releases it): the
    gateway's silver moves first (t1's rows are in silver), and the digest reads of the gated round wait until they have,
    so the first poll sees them while the pass still runs; then Debezium's silver moves (t2's) and the pass ends. settle
    (the check's sleep hook) waits for every spawned pass to end, so the polls' order is the test's, not the scheduler's."""

    def __init__(self, **kw):
        super().__init__(**kw)
        self.gate = threading.Event()
        self.applied = threading.Event()
        self.cv = threading.Condition()
        self.started = self.finished = 0
        self.pass_done_at = None

    def gated(self) -> bool:
        return self.src["t2"] > 0 and self.pass_done_at is None   # the first change round, not round 0 (no writes)

    def spawn(self, fn, *args):   # the check's spawn: counts the pass before its thread starts
        with self.cv:
            self.started += 1

        def run(*a):
            try:
                return fn(*a)
            finally:
                with self.cv:
                    self.finished += 1
                    self.cv.notify_all()
        return cc.spawn_thread(run, *args)

    def settle(self) -> None:
        """The check's sleep: the gated pass may finish, and every pass spawned so far ends before the polls go on."""
        self.gate.set()
        with self.cv:
            self.cv.wait_for(lambda: self.finished == self.started, timeout=5)

    def sql(self, text, args=None):
        if not args and "COUNT(*) AS n FROM" not in text and self.gated():
            self.applied.wait(5)   # a digest read of the gated round: after the gateway's rows moved
        return super().sql(text, args)

    def job_run(self, w, session, d, what, landing=None, applied=None):
        if what != "silver" or not self.gated():
            return super().job_run(w, session, d, what)
        self.calls.append(what)
        started = self.now[0]
        self.silver["t1"] = self.landed["t1"]   # the gateway's round ends first: its rows are in silver now
        self.applied.set()
        self.gate.wait(5)                        # the pass is still running here until settle
        self.silver["t2"] = self.src["t2"]
        self.pass_done_at = self.now[0]
        timing = {"gateway": {"started": started, "ended": started + 50.0, "seconds": 50.0},
                  "dz": {"started": started, "ended": started + 90.0, "seconds": 90.0}}
        return {"waiting": [], "idle": [], "snapshots": {}, "silver": {"silver_s": 1.0, "landings": timing}}


class Background(unittest.TestCase):
    """The mixed round's silver pass runs in the background while the tenants are polled (wait_mixed): a tenant is
    stamped at the read where its rows first match, during the pass or after it; extra passes run only when a landing
    has something new, EXTRA_PASSES at most; the rows say what ran (landings, passes) and each landing's silver_end
    mark is kept."""

    def test_a_tenant_is_stamped_while_the_pass_still_runs(self):
        fake = GatedFake()
        c, got = run_mixed(fake, spawn=fake.spawn, on_sleep=lambda t: fake.settle())
        self.assertTrue(got["ok"], got)
        row = got["rounds"][1]
        self.assertIsNotNone(fake.pass_done_at)
        self.assertLess(row["tenants"]["t1"]["caught_at"], fake.pass_done_at)   # t1 matched before the pass ended
        self.assertIsNotNone(row["tenants"]["t2"]["landing_latency_s"])
        self.assertTrue(all(v["caught_up"] for v in row["tenants"].values()))

    def test_no_extra_pass_when_nothing_new_landed(self):
        fake = Fake()
        c, got = run_mixed(fake)
        self.assertTrue(got["ok"], got)
        self.assertEqual([r["passes"] for r in got["rounds"]], [1, 1, 1, 1])
        self.assertEqual(fake.calls.count("silver"), 4)   # round 0's snapshot pass and one change pass a round
        self.assertEqual(got["rounds"][1]["landings"][1]["name"], "dz")

    def test_an_extra_pass_when_a_landing_landed_late(self):
        fake = Fake(delay={"dz": 2})   # Debezium's delivery lags one pass: the change pass leaves t2 behind
        c, got = run_mixed(fake)
        self.assertTrue(got["ok"], got)
        row = got["rounds"][1]
        self.assertEqual(row["passes"], 2)
        self.assertEqual(fake.calls.count("silver"), 7)   # round 0's pass, and two a change round (the lag is every round's)
        self.assertEqual([p["round"] for p in c.pumps if p["mark"] is None], [None] * 3)   # catch-up passes: no round
        self.assertTrue(row["tenants"]["t2"]["caught_up"])
        self.assertIsNotNone(row["tenants"]["t2"]["landing_latency_s"])

    def test_extra_passes_are_bounded(self):
        fake = Fake(delay={"dz": 99})   # never lands: the passes stop at EXTRA_PASSES, then the round fails
        c, err = run_mixed(fake)
        self.assertIsInstance(err, RuntimeError)
        self.assertIn("round 1: silver not caught up", str(err))
        self.assertEqual(c.rows[-1]["passes"], 1 + cc.EXTRA_PASSES)

    def test_round_rows_carry_each_landings_timing_idle_and_passes(self):
        c, got = run_mixed(Fake(), text=config(hold="dz"))
        row = got["rounds"][1]   # the hold round: dz's producer is stopped, so its landing has nothing to apply
        by = {x["name"]: x for x in row["landings"]}
        self.assertEqual(set(by["gateway"]), {"name", "started", "ended", "seconds", "round_s", "idle", "waiting"})
        self.assertTrue(by["dz"]["idle"])
        self.assertIsNone(by["dz"]["ended"])
        self.assertFalse(by["gateway"]["idle"])
        self.assertIsNotNone(by["gateway"]["ended"])
        self.assertEqual(row["passes"], 1)
        self.assertEqual(got["rounds"][2]["landings"][1]["idle"], False)   # and its next round applies it

    def test_the_landing_latency_is_the_ended_of_the_pass_that_matched(self):
        recs = [{"landings": {"gateway": {"ended": 5.0}}}, {"landings": {"dz": {"ended": 9.0}}}]
        self.assertEqual(cc.ConnCheck.landing_end(recs, 1, "gateway"), 5.0)   # the last pass that ran it, up to the index
        self.assertEqual(cc.ConnCheck.landing_end(recs, 1, "dz"), 9.0)
        self.assertIsNone(cc.ConnCheck.landing_end(recs, 0, "dz"))
        self.assertIsNone(cc.ConnCheck.landing_end([], -1, "gateway"))

    def test_the_silver_end_marks_go_in_the_times_file_and_stage_check_reads_them(self):
        c, got = run_mixed(Fake(delay={"dz": 2}))
        c.marks["failed_at"] = 1.0   # an ad-hoc mark is not a stage mark of the times file
        text = c.times_text()
        self.assertNotIn("failed_at", text)
        marks = sc.marks_of(text)
        self.assertIn("silver_end_dz_r1", marks)
        self.assertIn("silver_end_gateway_r1", marks)
        self.assertAlmostEqual(marks["silver_end_dz_r1"], c.marks["silver_end_dz_r1"], delta=0.1)   # the times file: 1 decimal
        self.assertIn("check2", marks)   # the fixed marks are still there


class BackgroundRules(unittest.TestCase):
    """The rules around the background rounds: a landing's timing survives an idle or waiting round after it, the
    pending read compares a Debezium landing's newest positions with the ones its last silver round read (no read of a
    gateway's landing: its inputs copy snapshots), and a background round that failed is the run's error."""

    def test_an_idle_round_after_a_run_keeps_that_runs_timing(self):
        recs = [{"landings": {"gateway": {"started": 1.0, "ended": 5.0, "seconds": 4.0}}},
                {"idle": ["gateway"], "landings": {}}]
        c = cc.ConnCheck(config(), "W", Fake(), lambda *a: "", rounds=3, out=lambda *_: None)
        c.d = MIXED
        c.mixed = True
        by = {x["name"]: x for x in c.round_landings(recs)}
        self.assertEqual((by["gateway"]["ended"], by["gateway"]["idle"]), (5.0, True))
        self.assertEqual(by["dz"], {"name": "dz", "started": None, "ended": None, "seconds": None, "idle": False,
                                    "waiting": False})

    def test_pending_compares_the_debezium_landings_positions_with_the_last_round_read(self):
        P = lambda v: SimpleNamespace(kind="lsn", value=v)   # noqa: E731
        with mock.patch.object(job, "dbz_inputs", return_value={"dz": {"to": {"t2": P(7)}}}):
            self.assertEqual(job.pending_landings("W", Fake(), MIXED, {"dz": {"t2": ["lsn", 5]}}), {"new": ["dz"]})
            self.assertEqual(job.pending_landings("W", Fake(), MIXED, {"dz": {"t2": ["lsn", 7]}}), {"new": []})
            self.assertEqual(job.pending_landings("W", Fake(), MIXED, {"dz": {"t2": ["lsn", 9]}}), {"new": []})   # ahead
            self.assertEqual(job.pending_landings("W", Fake(), MIXED, {"dz": {"t3": ["lsn", 1]}}), {"new": ["dz"]})
        with mock.patch.object(job, "dbz_inputs", return_value={"dz": {"to": {}}}):   # an empty log: nothing new, ever
            self.assertEqual(job.pending_landings("W", Fake(), MIXED, {}), {"new": []})

    def test_the_debezium_positions_a_round_read_reach_the_check(self):
        fake = Fake()
        c, got = run_mixed(fake)
        self.assertTrue(got["ok"], got)
        self.assertEqual(set(c.applied_to), {"dz"})   # the gateway's landing is never read for pending
        self.assertIn("t2", c.applied_to["dz"])

    def test_a_gateway_is_not_read_by_pending(self):
        gw_only = {**MIXED, "landings": MIXED["landings"][:1]}
        with mock.patch.object(job, "dbz_inputs", side_effect=AssertionError("no Debezium landing: no read")), \
                mock.patch.object(fr, "inputs", side_effect=AssertionError("a gateway's inputs copy snapshots")):
            self.assertEqual(job.pending_landings("W", Fake(), gw_only, {}), {"new": []})
        with mock.patch.object(fr, "inputs", side_effect=AssertionError("a gateway's inputs copy snapshots")), \
                mock.patch.object(job, "dbz_inputs", return_value={}) as dbz:
            job.pending_landings("W", Fake(), MIXED, {})   # the mixed record: only the Debezium landings are read
            dbz.assert_called_once()

    def test_a_background_round_that_failed_is_the_runs_error(self):
        c = cc.ConnCheck(config(), "W", Fake(), lambda *a: "", rounds=3, out=lambda *_: None)
        bad = futures.Future()
        bad.set_exception(RuntimeError("boom"))
        c.background = [bad]
        c.settle()
        self.assertEqual(c.error, "RuntimeError: boom")
        self.assertEqual(c.background, [])


class GoldenOneLanding(unittest.TestCase):
    """A one-landing run's result is main's, field for field: the whole run on test_conn_check's fakes (a record
    without landings, a tick clock, no sleep), as main's code produced it. No claims, no per-tenant rows."""
    GOLDEN = json.loads('{"build": {"bound": "upper", "caught_up": true, "differs": [], "latency_s": 2.0, "pairs": 4, "round": 0, "wait_s": 1.0}, "changes": [{"failed": [], "failed_count": 0, "pairs_changed": 4, "round": 1, "tables": 2}, {"failed": [], "failed_count": 0, "pairs_changed": 4, "round": 2, "tables": 2}, {"failed": [], "failed_count": 0, "pairs_changed": 4, "round": 3, "tables": 2}], "jobs": [], "marks": {"applied": 2.0, "check1": 8.0, "check2": 14.0, "churned": 10.0, "removed": 24.0, "rounds_end": 23.0, "start": 0.0}, "measured": {"latency_s": 3.0, "steady_rounds": 2}, "not_changed": ["t1.b", "t2.b"], "not_compared": {"t1.a": ["blob", "rv"], "t2.a": ["blob", "rv"]}, "ok": true, "pumps": [], "rounds": [{"bound": "upper", "caught_up": true, "differs": [], "latency_s": 2.0, "pairs": 4, "round": 0, "wait_s": 1.0}, {"bound": "upper", "caught_up": true, "differs": [], "latency_s": 4.0, "pairs": 4, "round": 1, "wait_s": 1.0}, {"bound": "upper", "caught_up": true, "differs": [], "latency_s": 3.0, "pairs": 4, "round": 2, "wait_s": 1.0}, {"bound": "upper", "caught_up": true, "differs": [], "latency_s": 3.0, "pairs": 4, "round": 3, "wait_s": 1.0}], "teardown": ["deleted the check\'s rows from 1 table(s) of t1 on the source", "deleted the check\'s rows from 1 table(s) of t2 on the source"], "warm": {"bound": "upper", "caught_up": true, "differs": [], "latency_s": 4.0, "pairs": 4, "round": 1, "wait_s": 1.0}}')

    def test_the_whole_run_result_is_unchanged(self):
        tick = iter(range(10 ** 6))
        src = T.Source()
        c = cc.ConnCheck(T.config(), "W", src, src.runner, rounds=3, every_s=1, out=lambda *_: None,
                         clock=lambda: float(next(tick)), sleep=lambda s: None)
        ps = [mock.patch.object(dp, "apply"), mock.patch.object(dp, "remove", return_value=[]),
              mock.patch.object(dp, "stop", return_value=[]),
              mock.patch.object(dp, "mine", return_value=[{"kind": "deploy", "detail": {"deploy": T.RECORD}}]),
              mock.patch.object(cc.ConnCheck, "staged_version", lambda self, g: self.session.version)]
        for p in ps:
            p.start()
        try:
            got = json.loads(json.dumps(c.run(), default=str))
        finally:
            for p in ps:
                p.stop()
        self.assertEqual(got, self.GOLDEN)
        self.assertNotIn("claims", got)
        self.assertNotIn("tenants", got["rounds"][1])


if __name__ == "__main__":
    unittest.main()
