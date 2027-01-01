"""applier.apply_landings: one landing is apply_round, unchanged (golden: the same statements and steps); more than one
landing runs each landing's round in turn into its own schema, gathers every refusal before any SQL, keeps a failing
landing from undoing the others, and writes the union views. Offline: flowthrough.step is replaced by a recorder that
keeps a small state per schema (its _log_silver position), so a landing's writes are visible to the proofs."""
import os
import re
import sys
import threading
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
for _s in ("lfc-flowthrough", "lfc-log-silver", "lfc-change-source", "lfc-routing"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", _s, "scripts"))
from lfc_change_source import cdc_log  # noqa: E402
from lfc_change_source.cdc_log import CdcLog  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_change_source.gateway_log import from_gateway  # noqa: E402
from lfc_flowthrough import applier  # noqa: E402

D = {"catalog": "cat", "control": "ctl", "silver": "silver", "log": "`cat`.`ctl`.cdc_log", "database": "db",
     "tables": ["t1", "t2"], "source_type": "postgresql", "history": False, "gateways": [], "hot": []}
GW_LOG = "cat.ctl.cdc_log"
DBZ_LOG = "cat.dbz.cdc_log"


def gateway(prefix, keys=("id",), log=GW_LOG):
    """A gateway-staged source (its round is on the version bound)."""
    entry = {"columns": [("id", "INT", "C1_1"), ("v", "STRING", "C1_2")], "keys": list(keys)}
    return from_gateway(prefix, log, entry, f"{prefix}.a")


def dbz(prefix, keys=("id",), log=DBZ_LOG, cols=None):
    """Debezium's change log source (the sequence path)."""
    return CdcLog(prefix, log, "a", f"{prefix}.a", list(keys), cols or {"id": "INT", "v": "STRING"}, seq="lsn")


def gateway_landing(keys=("id",), log=GW_LOG):
    """One gateway landing: table t1 grouped over two members (version bound)."""
    return {"members": {"t1": {"db.t1": gateway("gw1", keys, log), "db.t2": gateway("gw2", keys, log)}},
            "extra": {"t1": {"snapshot_table": {}, "position": {}}},
            "to": {"db.t1": Position(cdc_log.VERSION_KIND, "5"), "db.t2": Position(cdc_log.VERSION_KIND, "6")}}


def dbz_landing(log=DBZ_LOG, cols=None):
    """One Debezium landing: table t1 grouped over two members (the sequence path), its snapshots read in place."""
    return {"members": {"t1": {"dbz.t1": dbz("dbz_t1", log=log, cols=cols), "dbz.t2": dbz("dbz_t2", log=log, cols=cols)}},
            "extra": {"t1": {"snapshot_table": {"dbz.t1": "`cat`.`ctl_snap`.`t1`", "dbz.t2": "`cat`.`ctl_snap`.`t2`"},
                             "position": {"dbz.t1": Position("lsn", "100"), "dbz.t2": Position("lsn", "100")}}},
            "to": {"dbz.t1": Position("lsn", "250"), "dbz.t2": Position("lsn", "251")}}


DEFAULT_COLUMNS = [("id", "INT"), ("v", "STRING"), ("_source", "STRING")]


class Session:
    """Records every statement in order, and each step's start as a marker (the step's schema). Its information_schema
    reads answer each landing schema's t1 and t2 with DEFAULT_COLUMNS, unless columns gives {(schema, table): [(column,
    type)]} (a relation absent from it has no columns: not made yet)."""
    def __init__(self, columns=None, comments=None, state=None, built=None):
        self.statements, self.marks = [], []
        self.columns = columns
        self.comments = comments or {}   # {view table: its fingerprint comment} in the silver schema
        self.state = state or {}         # {landing schema: [(target, kind, position, snapshot_table)]} (_log_silver)
        self.built = built               # {landing schema: [tables built]}; None: the members' tables are built

    def relations(self):
        if self.columns is not None:
            return self.columns
        return {(f"silver__{n}", t): DEFAULT_COLUMNS for n in ("gateway", "debezium_zerobus", "gateway_b")
                for t in ("t1", "t2")}

    def sql(self, text):
        self.statements.append(text)
        if "information_schema.columns" in text:
            rows = [(s, t, c, typ) for (s, t), cols in self.relations().items() for c, typ in cols]
            return mock.Mock(collect=lambda: rows)
        if "information_schema.tables" in text:   # the relations of the schemas the query names: (schema, table, comment)
            rows = [(s, t, None) for (s, t) in self.relations() if f"'{s}'" in text]
            rows += [("silver", t, c) for t, c in self.comments.items() if "'silver'" in text]
            if self.built is not None:
                rows = [(s, t, c) for s, t, c in rows if s not in self.built or t in self.built[s]]
            return mock.Mock(collect=lambda: rows)
        for schema, rows in self.state.items():
            if text.startswith(f"SELECT target, kind, position, snapshot_table FROM {schema}."):
                return mock.Mock(collect=lambda rows=rows: list(rows))
        return mock.Mock(collect=lambda: [])


class Steps:
    """flowthrough.step stand-in: records its calls and writes its schema's _log_silver position into state, as a round
    does (a landing's writes stay in its own schema)."""
    def __init__(self, state=None, fail_on=None):
        self.state = {} if state is None else state
        self.fail_on = fail_on
        self.calls = []

    def __call__(self, session, schema, srcs, to, pol, extra=None, **kw):
        self.calls.append({"schema": schema, "srcs": sorted(srcs), "bound": kw.get("bound"), "to": to})
        session.marks.append(schema)
        session.sql(f"MERGE INTO {schema}.`t1` USING s")
        if schema == self.fail_on:
            raise RuntimeError("warehouse said no")
        self.state[schema] = {"_log_silver": repr(sorted(to.items(), key=str)) if isinstance(to, dict) else repr(to)}
        return {"routes": {}, "moves": [], "silver": {}}


def run_apply(landings, d=D, step=None, session=None):
    session = session or Session()
    step = step or Steps()
    with mock.patch("lfc_log_silver.flowthrough.step", step):
        out = applier.apply_landings(session, d, landings)
    return out, session, step


class OneLandingIsApplyRound(unittest.TestCase):
    """Golden: with one landing, apply_landings runs the same statements and steps as apply_round on the same inputs."""

    def golden(self, landing, d):
        a_session, b_session = Session(), Session()
        a_step, b_step = Steps(), Steps()
        with mock.patch("lfc_log_silver.flowthrough.step", a_step):
            via = applier.apply_landings(a_session, d, {"only": landing})
        with mock.patch("lfc_log_silver.flowthrough.step", b_step):
            direct = applier.apply_round(b_session, d, landing["members"], landing["extra"], landing["to"],
                                         history=landing.get("history"), edges=landing.get("edges"))
        self.assertEqual(a_session.statements, b_session.statements)
        self.assertEqual(a_step.calls, b_step.calls)
        self.assertEqual(via.keys(), direct.keys())
        return a_session.statements, a_step.calls

    def test_gateway_on_the_version_bound(self):
        stmts, calls = self.golden(gateway_landing(), D)
        self.assertEqual([c["schema"] for c in calls], ["`cat`.`silver`"])   # today's silver schema, no suffix
        self.assertIs(calls[0]["bound"], True)                                # the gateway round is on the bound
        self.assertEqual(stmts[0], "CREATE SCHEMA IF NOT EXISTS `cat`.`silver`")
        self.assertFalse(any("__gw" in s or "CREATE OR REPLACE VIEW" in s for s in stmts))   # no landing suffix, no union view

    def test_debezium_on_the_sequence_path(self):
        stmts, calls = self.golden(dbz_landing(), D)
        self.assertEqual([c["schema"] for c in calls], ["`cat`.`silver`"])
        self.assertIs(calls[0]["bound"], False)
        self.assertFalse(any("CREATE OR REPLACE VIEW" in s for s in stmts))

    def test_a_hybrid_gateway_round_with_an_auto_cdc_table(self):
        d = {**D, "tables": ["t1", "t2"], "hot": [{"name": "h", "flows": ["t2"]}]}
        landing = gateway_landing()
        landing["members"]["t2"] = {"db.t1": gateway("gw3"), "db.t2": gateway("gw4")}
        landing["extra"]["t2"] = {"snapshot_table": {"db.t1": "`cat`.`ctl_snap`.`t2__a`", "db.t2": "`cat`.`ctl_snap`.`t2__b`"},
                                  "position": {"db.t1": Position(cdc_log.VERSION_KIND, "1"), "db.t2": Position(cdc_log.VERSION_KIND, "1")}}
        stmts, calls = self.golden(landing, d)
        self.assertTrue(any("`t2__all`" in s for s in stmts))   # the hot table's one snapshot table, built once
        self.assertIs(calls[0]["bound"], True)


class LandingsRun(unittest.TestCase):
    """Two landings: each in its own schema, one after another, the union views last."""

    def setUp(self):
        self.landings = {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()}

    def test_landing_b_names_only_its_own_schema(self):
        out, session, step = run_apply(self.landings)
        self.assertEqual([c["schema"] for c in step.calls],
                         ["`cat`.`silver__gateway`", "`cat`.`silver__debezium_zerobus`"])
        # the statements after B's step start: B's schema and never A's
        marks = [i for i, s in enumerate(session.statements) if s.startswith("MERGE INTO `cat`.`silver__debezium_zerobus`")]
        self.assertTrue(marks)
        b_start = marks[0]
        view_at = next(i for i, s in enumerate(session.statements) if "information_schema" in s)   # the views' read is after
        b_stmts = session.statements[b_start:view_at]
        self.assertTrue(all("silver__debezium_zerobus" in s or s.startswith("CREATE SCHEMA") for s in b_stmts), b_stmts)
        self.assertFalse(any("silver__gateway" in s for s in b_stmts))

    def test_b_s_step_leaves_a_s_silver_state_as_it_was(self):
        state = {}
        a_before = None
        landings = {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()}
        step = Steps(state)
        orig = step.__call__

        def spy(session, schema, srcs, to, pol, extra=None, **kw):
            nonlocal a_before
            if schema.endswith("debezium_zerobus`"):
                a_before = dict(state["`cat`.`silver__gateway`"])   # A's state as B's round starts
            return orig(session, schema, srcs, to, pol, extra=extra, **kw)
        with mock.patch("lfc_log_silver.flowthrough.step", spy):
            applier.apply_landings(Session(), D, landings)
        self.assertEqual(state["`cat`.`silver__gateway`"], a_before)
        self.assertIn("`cat`.`silver__debezium_zerobus`", state)

    def test_when_b_raises_after_a_a_has_advanced_and_b_has_not(self):
        state = {}
        landings = {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()}
        session = Session()
        with mock.patch("lfc_log_silver.flowthrough.step", Steps(state, fail_on="`cat`.`silver__debezium_zerobus`")):
            with self.assertRaisesRegex(RuntimeError, "debezium_zerobus"):
                applier.apply_landings(session, D, landings)
        self.assertIn("`cat`.`silver__gateway`", state)             # A committed its round
        self.assertNotIn("`cat`.`silver__debezium_zerobus`", state)   # B did not
        self.assertFalse(any(s.startswith("CREATE OR REPLACE VIEW") for s in session.statements))   # no views on a failed round

    def test_a_failing_landing_does_not_hold_back_a_third(self):
        state = {}
        landings = {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing(),
                    "gateway_b": gateway_landing(log="cat.ctl2.cdc_log")}
        with mock.patch("lfc_log_silver.flowthrough.step", Steps(state, fail_on="`cat`.`silver__debezium_zerobus`")):
            with self.assertRaises(RuntimeError) as ctx:
                applier.apply_landings(Session(), D, landings)
        self.assertIn("`cat`.`silver__gateway_b`", state)             # the third still ran and committed
        self.assertIn("debezium_zerobus", str(ctx.exception))         # the run names the failed landing

    def test_the_union_views_name_each_landing_and_the_silver_schema(self):
        out, session, _ = run_apply(self.landings)
        views = [s for s in session.statements if s.startswith("CREATE OR REPLACE VIEW")]
        self.assertEqual(len(views), 1)   # t1 only: t2 is a member of the gateway group and dbz, both in t1's table list
        self.assertTrue(views[0].startswith("CREATE OR REPLACE VIEW `cat`.`silver`.`t1` COMMENT '"))
        self.assertIn("(SELECT `id`, `v`, `_source` FROM `cat`.`silver__gateway`.`t1`)", views[0])
        self.assertIn("(SELECT `id`, `v`, `_source` FROM `cat`.`silver__debezium_zerobus`.`t1`)", views[0])
        self.assertIn(" UNION ALL ", views[0])
        self.assertNotIn("BY NAME", views[0])
        self.assertEqual(out["views"], ["t1"])
        self.assertEqual(sorted(out["landings"]), ["debezium_zerobus", "gateway"])

    def test_refusals_of_every_landing_are_gathered_before_any_sql(self):
        landings = {"gateway": gateway_landing(keys=()), "debezium_zerobus": gateway_landing(keys=(), log="cat.ctl3.cdc_log")}
        session = mock.MagicMock()
        with self.assertRaisesRegex(ValueError, "gateway: .*keyless.*debezium_zerobus: .*keyless|"
                                                 "debezium_zerobus: .*keyless.*gateway: .*keyless") as ctx:
            applier.apply_landings(session, D, landings)
        self.assertIn("gateway:", str(ctx.exception))
        self.assertIn("debezium_zerobus:", str(ctx.exception))
        session.sql.assert_not_called()

    def test_a_refused_landing_refuses_the_round_before_a_good_landing_writes(self):
        landings = {"gateway": gateway_landing(), "debezium_zerobus": gateway_landing(keys=(), log="cat.ctl3.cdc_log")}
        session = mock.MagicMock()
        step = Steps()
        with mock.patch("lfc_log_silver.flowthrough.step", step):
            with self.assertRaisesRegex(ValueError, "debezium_zerobus: t1: a keyless table"):
                applier.apply_landings(session, D, landings)
        self.assertEqual(step.calls, [])
        session.sql.assert_not_called()

    def test_hot_tables_with_more_than_one_landing_are_refused_before_any_sql(self):
        d = {**D, "hot": [{"name": "h", "flows": ["t2"]}]}
        session = mock.MagicMock()
        with self.assertRaisesRegex(ValueError, "hot .*more than one landing: refused"):
            applier.apply_landings(session, d, {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()})
        session.sql.assert_not_called()

    def test_two_landings_on_one_change_log_are_refused(self):
        landings = {"gateway": gateway_landing(), "debezium_zerobus": gateway_landing(log=GW_LOG)}
        with self.assertRaisesRegex(ValueError, "each landing has its own change log"):
            applier.apply_landings(mock.MagicMock(), D, landings)

    def test_a_bad_landing_name_is_refused(self):
        with self.assertRaisesRegex(ValueError, "landing names"):
            applier.apply_landings(mock.MagicMock(), D, {"Gateway-1": gateway_landing()})

    def test_the_landings_are_each_run_through_their_own_settings(self):
        out, _, step = run_apply(self.landings)
        self.assertEqual([c["bound"] for c in step.calls], [True, False])   # the gateway's round on the bound, Debezium's not


class FirstRoundAndBaseCollisions(unittest.TestCase):
    """A landing's first round has no schema yet (its checks read nothing); a one-landing table named as a union view is
    refused before the first write."""

    def test_a_first_round_with_no_landing_schema_yet_runs(self):
        class NoSchema(Session):
            def sql(self, text):
                if text.startswith("SHOW TABLES IN"):
                    raise RuntimeError("SCHEMA_NOT_FOUND")
                return super().sql(text)
        session = NoSchema()
        landings = {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()}
        with mock.patch("lfc_log_silver.flowthrough.step", Steps()):
            out = applier.apply_landings(session, D, landings)
        self.assertEqual(out["views"], ["t1"])

    def test_a_one_landing_table_named_as_a_view_is_refused_before_any_write(self):
        class Built(Session):
            def sql(self, text):
                if text.startswith("SHOW TABLES IN"):
                    return mock.Mock(collect=lambda: [("cat", "t1", False)])
                if text.startswith("SHOW VIEWS IN"):
                    return mock.Mock(collect=lambda: [])
                return super().sql(text)
        session = Built()
        step = Steps()
        with mock.patch("lfc_log_silver.flowthrough.step", step):
            with self.assertRaisesRegex(ValueError, "t1 are tables, built by a one-landing round"):
                applier.apply_landings(session, D, {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()})
        self.assertEqual(step.calls, [])
        self.assertFalse(any(s.startswith(("MERGE", "CREATE OR REPLACE", "CREATE SCHEMA")) for s in session.statements))


class ExplicitColumnViews(unittest.TestCase):
    """The union views are explicit column lists: a relation lacking a column selects CAST(NULL AS type), the order is
    the first relation's then each new column in landing order, one information_schema read for every relation, and a
    column whose type differs is refused (before any view write; before any SQL when the readers disagree)."""

    def setUp(self):
        self.landings = {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()}

    def view_of(self, session, landings=None):
        with mock.patch("lfc_log_silver.flowthrough.step", Steps()):
            applier.apply_landings(session, D, landings or self.landings)
        return [s for s in session.statements if s.startswith("CREATE OR REPLACE VIEW")]

    def test_a_missing_column_is_cast_to_null_with_its_type(self):
        session = Session({("silver__gateway", "t1"): DEFAULT_COLUMNS,
                           ("silver__debezium_zerobus", "t1"): [("id", "INT")]})
        (view,) = self.view_of(session)
        self.assertIn("(SELECT `id`, CAST(NULL AS STRING) AS `v`, CAST(NULL AS STRING) AS `_source` "
                      "FROM `cat`.`silver__debezium_zerobus`.`t1`)", view)

    def test_the_column_order_is_the_first_relation_then_new_columns_in_landing_order(self):
        session = Session({("silver__gateway", "t1"): DEFAULT_COLUMNS,
                           ("silver__debezium_zerobus", "t1"): [("extra", "STRING")] + DEFAULT_COLUMNS})
        (view,) = self.view_of(session)
        self.assertIn("(SELECT `id`, `v`, `_source`, CAST(NULL AS STRING) AS `extra` FROM `cat`.`silver__gateway`.`t1`)", view)
        self.assertIn("(SELECT `id`, `v`, `_source`, `extra` FROM `cat`.`silver__debezium_zerobus`.`t1`)", view)

    def test_a_relation_not_made_yet_is_left_out_of_the_view(self):
        session = Session({("silver__gateway", "t1"): DEFAULT_COLUMNS})   # the Debezium landing's table not built
        (view,) = self.view_of(session)
        self.assertNotIn("debezium_zerobus", view)
        self.assertIn("(SELECT `id`, `v`, `_source` FROM `cat`.`silver__gateway`.`t1`)", view)

    def test_the_column_read_is_one_statement_for_every_relation(self):
        landings = {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing(),
                    "gateway_b": gateway_landing(log="cat.ctl2.cdc_log")}
        session = Session()
        self.view_of(session, landings)
        reads = [x for x in session.statements if "information_schema.columns" in x]
        self.assertEqual(len(reads), 1)
        self.assertIn("`cat`.information_schema.columns", reads[0])
        self.assertIn("'silver__gateway_b'", reads[0])

    def test_a_type_the_readers_disagree_on_is_refused_before_any_sql(self):
        landings = {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing(cols={"id": "STRING", "v": "STRING"})}
        session = Session()
        with self.assertRaisesRegex(ValueError, r"t1\.id has different types in the landings \(debezium_zerobus STRING, "
                                                r"gateway INT\)"):
            applier.apply_landings(session, D, landings)
        self.assertEqual(session.statements, [])

    def test_a_type_the_silver_tables_disagree_on_is_refused_before_any_view(self):
        session = Session({("silver__gateway", "t1"): [("id", "INT")],
                           ("silver__debezium_zerobus", "t1"): [("id", "STRING")]})
        with mock.patch("lfc_log_silver.flowthrough.step", Steps()):
            with self.assertRaisesRegex(ValueError, "t1.id: the silver tables hold INT and STRING"):
                applier.apply_landings(session, D, self.landings)
        self.assertFalse(any(s.startswith("CREATE OR REPLACE VIEW") for s in session.statements))


class ConcurrentLandings(unittest.TestCase):
    """The landings' rounds run in threads of their own (apply_landings): each one's round meets the other's at a barrier (a
    serial run would break it), neither's statements name the other's schema, and each landing's round slices are its own."""

    def meeting(self, barrier):
        class Meeting(Steps):
            def __call__(self, session, schema, srcs, to, pol, extra=None, **kw):
                barrier.wait()   # both landings' rounds are inside their step at once
                return super().__call__(session, schema, srcs, to, pol, extra=extra, **kw)
        return Meeting()

    def test_the_two_landings_rounds_are_in_their_steps_at_the_same_time(self):
        barrier = threading.Barrier(2, timeout=5)
        step = self.meeting(barrier)
        landings = {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()}
        with mock.patch("lfc_log_silver.flowthrough.step", step):
            out = applier.apply_landings(Session(), D, landings)
        self.assertEqual(sorted(out["landings"]), ["debezium_zerobus", "gateway"])
        self.assertEqual(sorted(c["schema"] for c in step.calls), ["`cat`.`silver__debezium_zerobus`", "`cat`.`silver__gateway`"])
        g, z = out["landings"]["gateway"], out["landings"]["debezium_zerobus"]
        self.assertTrue(g["started"] < z["ended"] and z["started"] < g["ended"], (g, z))   # the rounds overlapped
        self.assertEqual(g["seconds"], round(g["ended"] - g["started"], 1))

    def test_a_serial_run_has_rounds_that_do_not_overlap(self):
        class Serial:   # a pool that runs each landing's call in the caller's thread, one after another
            def __init__(self, max_workers=None):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def submit(self, fn, *a, **k):
                from concurrent.futures import Future
                f = Future()
                f.set_result(fn(*a, **k))
                return f
        with mock.patch.object(applier, "ThreadPoolExecutor", Serial), \
                mock.patch("lfc_log_silver.flowthrough.step", Steps()):
            out = applier.apply_landings(Session(), D, {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()})
        g, z = out["landings"]["gateway"], out["landings"]["debezium_zerobus"]
        self.assertTrue(g["ended"] <= z["started"] or z["ended"] <= g["started"], (g, z))   # one after the other

    def test_neither_landings_statements_name_the_others_schema(self):
        class ByThread(Session):
            def __init__(self):
                super().__init__()
                self.by_thread = []

            def sql(self, text):
                self.by_thread.append((threading.get_ident(), text))
                return super().sql(text)
        who = {}
        barrier = threading.Barrier(2, timeout=5)

        class Meeting(Steps):
            def __call__(self, session, schema, srcs, to, pol, extra=None, **kw):
                who[schema] = threading.get_ident()   # the landing's thread: its step runs in it
                barrier.wait()
                return super().__call__(session, schema, srcs, to, pol, extra=extra, **kw)
        session = ByThread()
        with mock.patch("lfc_log_silver.flowthrough.step", Meeting()):
            applier.apply_landings(session, D, {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()})
        gw, dz = who["`cat`.`silver__gateway`"], who["`cat`.`silver__debezium_zerobus`"]
        self.assertNotEqual(gw, dz)   # two threads
        mine = {gw: "silver__gateway", dz: "silver__debezium_zerobus"}
        other = {gw: "silver__debezium_zerobus", dz: "silver__gateway"}
        for ident, name in mine.items():
            texts = [t for i, t in session.by_thread if i == ident]
            self.assertTrue(any(f"`{name}`" in t for t in texts), name)   # its round ran in its thread
            self.assertFalse([t for t in texts if f"`{other[ident]}`" in t], other[ident])   # never the other's
        # the main thread's statements (the refusals, the union views) are not a landing's: not checked here

    def test_each_landings_round_slices_are_its_own(self):
        seen = {}
        barrier = threading.Barrier(2, timeout=5)
        schemas = ("`cat`.`silver__gateway`", "`cat`.`silver__debezium_zerobus`")

        class Slicing(Steps):
            def __call__(self, session, schema, srcs, to, pol, extra=None, **kw):
                cdc_log.SLICES[schema] = ("slice", "lsn", {})   # this landing's round slice
                barrier.wait()                                  # both have set theirs
                seen[schema] = sorted(s for s in schemas if s in cdc_log.SLICES)
                return super().__call__(session, schema, srcs, to, pol, extra=extra, **kw)
        cdc_log.SLICES[f"caller"] = ("caller", "lsn", {})   # the caller's own: no landing's round sees it
        try:
            with mock.patch("lfc_log_silver.flowthrough.step", Slicing()):
                applier.apply_landings(Session(), D, {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()})
            self.assertEqual(seen, {schemas[0]: [schemas[0]], schemas[1]: [schemas[1]]})
            self.assertIn("caller", cdc_log.SLICES)   # the landings' rounds never cleared the caller's
        finally:
            cdc_log.SLICES.clear()


if __name__ == "__main__":
    unittest.main()


def waiting_of(landing, labels, log):
    """A waiting landing as apply_landings takes it: its members as far as they are staged, its tenants' labels."""
    return {"members": landing["members"], "labels": labels, "log": log}


class WaitingLandings(unittest.TestCase):
    """apply_landings(waiting=): a waiting landing's round doesn't run; its refusals still run; its existing relations stay
    in the union views, never dropped. Nothing of a one-landing round changes (no waiting name, no change)."""

    def views(self, session):
        return [x for x in session.statements if x.startswith("CREATE OR REPLACE VIEW")]

    def test_a_waiting_gateway_landing_is_skipped_and_the_debezium_landing_runs(self):
        gw = gateway_landing()
        session, step = Session(), Steps()
        with mock.patch("lfc_log_silver.flowthrough.step", step):
            out = applier.apply_landings(session, D, {"debezium_zerobus": dbz_landing()},
                                         waiting={"gateway": waiting_of(gw, ["db.t1", "db.t2"], GW_LOG)})
        self.assertEqual([c["schema"] for c in step.calls], ["`cat`.`silver__debezium_zerobus`"])   # the gateway's: none
        self.assertEqual(out["waiting"], ["gateway"])
        self.assertEqual(sorted(out["landings"]), ["debezium_zerobus"])

    def test_the_waiting_landings_relations_stay_in_the_views(self):
        gw = gateway_landing()
        session, step = Session(), Steps()
        with mock.patch("lfc_log_silver.flowthrough.step", step):
            applier.apply_landings(session, D, {"debezium_zerobus": dbz_landing()},
                                   waiting={"gateway": waiting_of(gw, ["db.t1", "db.t2"], GW_LOG)})
        views = {re.search(r"`(\w+)` COMMENT", v).group(1): v for v in self.views(session)}   # table name -> its view
        self.assertIn("silver__gateway", views["t1"])          # the gateway's existing t1 stays in its view
        self.assertIn("silver__debezium_zerobus", views["t1"])
        self.assertIn("silver__gateway", views["t2"])         # the debezium landing has t1 only (dbz_landing)
        self.assertNotIn("silver__debezium_zerobus", views["t2"])

    def test_the_reverse_a_waiting_debezium_landing_and_the_gateway_runs(self):
        dz = dbz_landing()
        session, step = Session(), Steps()
        with mock.patch("lfc_log_silver.flowthrough.step", step):
            out = applier.apply_landings(session, D, {"gateway": gateway_landing()},
                                         waiting={"debezium_zerobus": waiting_of(dz, ["dbz.t1", "dbz.t2"], DBZ_LOG)})
        self.assertEqual([c["schema"] for c in step.calls], ["`cat`.`silver__gateway`"])
        self.assertEqual(out["waiting"], ["debezium_zerobus"])
        views = " ".join(self.views(session))
        self.assertIn("silver__debezium_zerobus", views)       # the waiting landing's relations stay

    def test_refusals_of_a_waiting_landing_still_refuse_the_round_before_any_sql(self):
        bad = gateway_landing(keys=())   # a keyless gateway table: refused on the bound
        session, step = Session(), Steps()
        with mock.patch("lfc_log_silver.flowthrough.step", step), self.assertRaises(ValueError):
            applier.apply_landings(session, D, {"debezium_zerobus": dbz_landing()},
                                   waiting={"gateway": waiting_of(bad, ["db.t1", "db.t2"], GW_LOG)})
        self.assertEqual(step.calls, [])
        self.assertEqual(self.views(session), [])

    def test_every_landing_waiting_runs_nothing_and_changes_no_view(self):
        session, step = Session(), Steps()
        with mock.patch("lfc_log_silver.flowthrough.step", step):
            out = applier.apply_landings(session, D, {}, waiting={"gateway": waiting_of(gateway_landing(), ["db.t1", "db.t2"], GW_LOG)})
        self.assertEqual((step.calls, self.views(session), out["views"], out["waiting"]), ([], [], [], ["gateway"]))

    def test_no_waiting_name_is_the_same_round_as_before(self):
        session_a, session_b = Session(), Session()
        a_step, b_step = Steps(), Steps()
        with mock.patch("lfc_log_silver.flowthrough.step", a_step):
            applier.apply_landings(session_a, D, {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()})
        with mock.patch("lfc_log_silver.flowthrough.step", b_step):
            applier.apply_landings(session_b, D, {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()}, waiting={})
        self.assertEqual(session_a.statements, session_b.statements)
        self.assertEqual(a_step.calls, b_step.calls)


def landed(v):
    """A landing's "to" with one version for every member (the gateway's round on the bound)."""
    return {m: Position(cdc_log.VERSION_KIND, str(v)) for m in ("db.t1", "db.t2")}


def gateway_ready(to=5, copied=0):
    """A gateway landing as job.silver_landings hands it: its inputs, the copies it made this round, its landed position."""
    return {**gateway_landing(), "to": landed(to), "copied": copied, "labels": ["db.t1", "db.t2"]}


def kept_rows(value, schema="`cat`.`silver__gateway`"):
    """The silver state a gateway landing kept at version value for both members, for one table (t1)."""
    text = "{" + ", ".join(f'"{m}": "{value}"' for m in ("db.t1", "db.t2")) + "}"
    return {f"{schema}": [("t1", cdc_log.VERSION_KIND, text, None)]}


class IdleLandings(unittest.TestCase):
    """idle_landings: a landing is idle when nothing past its kept positions landed and nothing was copied; its round then
    doesn't run (apply_landings idle=): its refusals still run, its relations stay in the union views, and a round where
    no landing ran reads nothing and writes no view."""

    def idle(self, landing, state, built=("t1", "t2")):
        session = Session(state=state, built={"silver__gateway": list(built)})
        return applier.idle_landings(session, D, {"gateway": landing})

    def test_nothing_past_the_kept_positions_is_idle(self):
        self.assertEqual(self.idle(gateway_ready(5), kept_rows(5)), {"gateway"})

    def test_a_landed_position_past_the_kept_one_is_not_idle(self):
        self.assertEqual(self.idle(gateway_ready(6), kept_rows(5)), set())

    def test_a_copied_snapshot_is_not_idle(self):
        self.assertEqual(self.idle(gateway_ready(5, copied=1), kept_rows(5)), set())

    def test_no_state_yet_is_not_idle(self):
        self.assertEqual(self.idle(gateway_ready(5), {}), set())

    def test_a_table_not_built_is_not_idle(self):
        self.assertEqual(self.idle(gateway_ready(5), kept_rows(5), built=()), set())   # t1 (the landing's table) not built

    def test_a_member_with_no_kept_position_is_not_idle(self):
        rows = {"`cat`.`silver__gateway`": [("t1", cdc_log.VERSION_KIND, '{"db.t1": "5"}', None)]}
        self.assertEqual(self.idle(gateway_ready(5), rows), set())

    def test_a_kept_position_of_another_kind_is_not_idle(self):
        rows = {"`cat`.`silver__gateway`": [("t1", "lsn", '{"db.t1": "5", "db.t2": "5"}', None)]}
        self.assertEqual(self.idle(gateway_ready(5), rows), set())

    def test_an_idle_landing_is_skipped_and_the_others_run_with_its_refusals(self):
        landings = {"gateway": gateway_ready(5), "debezium_zerobus": dbz_landing()}
        session = Session(state=kept_rows(5))
        step = Steps()
        with mock.patch("lfc_log_silver.flowthrough.step", step):
            out = applier.apply_landings(session, D, landings, idle={"gateway"})
        self.assertEqual([c["schema"] for c in step.calls], ["`cat`.`silver__debezium_zerobus`"])
        self.assertEqual(out["idle"], ["gateway"])
        self.assertEqual(sorted(out["landings"]), ["debezium_zerobus"])
        views = " ".join(s for s in session.statements if s.startswith("CREATE OR REPLACE VIEW"))
        self.assertIn("`cat`.`silver__gateway`.`t1`", views)   # the idle landing's relation stays in the view

    def test_an_idle_landings_refusals_still_refuse_the_round(self):
        landings = {"gateway": gateway_landing(keys=()), "debezium_zerobus": dbz_landing()}
        step = Steps()
        with mock.patch("lfc_log_silver.flowthrough.step", step):
            with self.assertRaisesRegex(ValueError, "gateway: t1: a keyless table"):
                applier.apply_landings(Session(), D, {**landings, "gateway": {**landings["gateway"], "labels": []}},
                                       idle={"gateway"})
        self.assertEqual(step.calls, [])

    def test_every_landing_idle_reads_nothing_but_the_refusal_checks_and_writes_no_view(self):
        session, step = Session(state=kept_rows(5)), Steps()
        landings = {"gateway": gateway_ready(5), "debezium_zerobus": {**dbz_landing(), "copied": 0, "labels": ["dbz.t1"]}}
        with mock.patch("lfc_log_silver.flowthrough.step", step):
            out = applier.apply_landings(session, D, landings, idle={"gateway", "debezium_zerobus"})
        self.assertEqual((step.calls, out["views"], out["idle"]), ([], [], ["debezium_zerobus", "gateway"]))
        # the two SHOW checks every multi-landing round makes (base_refusals); no information_schema read, no view, no MERGE
        self.assertEqual(session.statements, ["SHOW TABLES IN `cat`.`silver`", "SHOW VIEWS IN `cat`.`silver`"])


class ViewFingerprints(unittest.TestCase):
    """A union view is written only when its fingerprint (view_fingerprint of its body, the view's comment) differs from
    what it was written with: the same relations and columns again write nothing; a new column or a new landing writes it."""

    def written(self, session, landings):
        with mock.patch("lfc_log_silver.flowthrough.step", Steps()):
            return applier.apply_landings(session, D, landings)

    def fingerprint(self, view):
        return re.search(r"COMMENT '([0-9a-f]+)'", view).group(1)

    def test_the_first_round_writes_each_view_with_its_fingerprint(self):
        session = Session()
        out = self.written(session, {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()})
        (view,) = [s for s in session.statements if s.startswith("CREATE OR REPLACE VIEW")]
        self.assertEqual(out["views"], ["t1"])
        self.assertEqual(self.fingerprint(view), applier.view_fingerprint(view.split(" AS ", 1)[1]))

    def test_the_same_views_again_write_nothing(self):
        first = Session()
        self.written(first, {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()})
        (view,) = [s for s in first.statements if s.startswith("CREATE OR REPLACE VIEW")]
        again = Session(comments={"t1": self.fingerprint(view)})
        out = self.written(again, {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()})
        self.assertEqual(out["views"], [])
        self.assertFalse(any(s.startswith("CREATE OR REPLACE VIEW") for s in again.statements))

    def test_a_new_column_in_a_relation_writes_the_view(self):
        first = Session()
        self.written(first, {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()})
        (view,) = [s for s in first.statements if s.startswith("CREATE OR REPLACE VIEW")]
        changed = Session(columns={**Session().relations(),
                                   ("silver__debezium_zerobus", "t1"): DEFAULT_COLUMNS + [("extra", "STRING")]},
                          comments={"t1": self.fingerprint(view)})
        out = self.written(changed, {"gateway": gateway_landing(), "debezium_zerobus": dbz_landing()})
        self.assertEqual(out["views"], ["t1"])


if __name__ == "__main__":
    unittest.main()
