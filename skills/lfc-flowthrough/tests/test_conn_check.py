"""Offline checks of lfc_flowthrough.conn_check (flowthrough_test source connection): the source layout read from
SQL Server's catalog, each round's changes only on the check's own id range (insert, then update, then delete), the
check's rows deleted at the end, a whole run on fakes (apply, round 0, rounds, teardown even after a failure), and the
harness's plan and run for it.

    python3 -m unittest discover -s skills/lfc-flowthrough/tests
"""
import contextlib
import io
import json
import os
import shutil
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from lfc_flowthrough import skill_paths as skills

skills.add()
from lfc_flowthrough import deploy as dp  # noqa: E402
from lfc_flowthrough import conn_check as cc  # noqa: E402
from lfc_flowthrough import rounds as fr  # noqa: E402
from lfc_flowthrough import job  # noqa: E402
from lfc_flowthrough import harness as h  # noqa: E402
from lfc_flowthrough import stage_check as sc  # noqa: E402

# columns_sql's rows: schema, table, ordinal, name, type, scale, length, identity, computed, in pk, pk columns
COLS = [("t1", "a", 1, "id", "bigint", 0, 8, 1, 0, 1, 1), ("t1", "a", 2, "n", "int", 0, 4, 0, 0, 0, 1),
        ("t1", "a", 3, "note", "nvarchar", 0, 20, 0, 0, 0, 1), ("t1", "a", 4, "blob", "varbinary", 0, -1, 0, 0, 0, 1),
        ("t1", "a", 5, "rv", "timestamp", 0, 8, 0, 0, 0, 1), ("t1", "a", 6, "calc", "int", 0, 4, 0, 1, 0, 1),
        ("t1", "b", 1, "k1", "int", 0, 4, 0, 0, 1, 2), ("t1", "b", 2, "k2", "int", 0, 4, 0, 0, 1, 2),
        ("t1", "b", 3, "amt", "money", 4, 8, 0, 0, 0, 2)]


def config(tenants=("t1", "t2"), mode="auto_cdc", route="gateway", gate=True, rounds=4) -> str:
    objs = "".join(f"""
    - schema: {{source_catalog: db, source_schema: {t}, destination_catalog: cat, destination_schema: silver,
                include_tables: [{{exact_name: a}}, {{exact_name: b}}]}}""" for t in tenants)
    g = ("  gate: {prediction: silver equals the source each round, decision: T1 real gateways, why_not_known: "
         "never run}\n") if gate else ""
    return f"""name: ft
catalog: cat
schema: silver
configuration:
  flowthrough.transport: {route}
  flowthrough.mode: {mode}
  flowthrough.capture: ct
ingestion_definition:
  connection_name: conn-p
  connector_type: FLOWTHROUGH
  source_type: SQLSERVER
  objects:{objs}
flowthrough_test:
{g}  source: connection
  rounds: {rounds}
"""


# the fakes run no producer: this interpreter's packages (runs.need_python) are not what these tests check
_no_producer_check = mock.patch("zerobus_debezium.runs.need_python", return_value="")


def setUpModule():
    _no_producer_check.start()


def tearDownModule():
    _no_producer_check.stop()


class Layout(unittest.TestCase):
    def test_columns_keys_identity_and_bump(self):
        got = cc.layout(COLS)
        a, b = got[("t1", "a")], got[("t1", "b")]
        self.assertEqual([c["name"] for c in a["columns"]], ["id", "n", "note", "rv", "calc"][:2] + ["note", "calc"])
        self.assertEqual(a["skipped"], ["blob", "rv"])                        # no rendering both sides agree on
        self.assertEqual(a["all"], ["id", "n", "note", "blob"])              # computed and rowversion not inserted
        self.assertEqual((a["key"], a["identity"], a["bump"]), ("id", True, "n"))
        self.assertEqual(next(c for c in a["columns"] if c["name"] == "note")["length"], 20)
        self.assertEqual(b["key"], None)                                     # two key columns: not changed
        self.assertEqual(b["columns"][2], {"name": "amt", "type": "decimal", "scale": 4})

    def test_columns_sql_names_the_tenants_and_tables(self):
        q = cc.columns_sql(["t1", "o'x"], ["a"])
        self.assertIn("s.name IN (N't1', N'o''x')", q)
        self.assertIn("t.name IN (N'a')", q)
        for alias in ("AS sch", "AS tbl", "AS col", "AS typ", "AS max_len", "AS is_pk", "AS pk_columns"):
            self.assertIn(alias, q)   # remote_query needs every column named (B7)


class Changes(unittest.TestCase):
    X = cc.layout(COLS)[("t1", "a")]

    def test_round_1_inserts_only_round_3_all_three(self):
        r1 = cc.changes_sql("t1", "a", self.X, 1000, 1)
        self.assertIn("SET IDENTITY_INSERT [t1].[a] ON; INSERT INTO [t1].[a] ([id], [n], [note], [blob]) SELECT v.id, "
                      "s.[n], s.[note], s.[blob] FROM (SELECT TOP (1) * FROM [t1].[a] WHERE [id] <= 1000 ORDER BY [id]) "
                      "s CROSS JOIN (VALUES (1001), (1002), (1003)) v(id);", r1)
        self.assertNotIn("UPDATE", r1)
        self.assertNotIn("DELETE", r1)
        r3 = cc.changes_sql("t1", "a", self.X, 1000, 3)
        self.assertIn("VALUES (1007), (1008), (1009)", r3)
        self.assertIn("UPDATE [t1].[a] SET [n] = [n] + 1 WHERE [id] IN (1004, 1005, 1006);", r3)
        self.assertIn("DELETE FROM [t1].[a] WHERE [id] = 1001;", r3)
        self.assertTrue(r3.startswith("BEGIN TRY "))
        self.assertIn("BEGIN CATCH SET IDENTITY_INSERT [t1].[a] OFF; PRINT 'lfc-change-failed t1.a: '", r3)
        self.assertEqual(cc.changes_sql("t1", "b", cc.layout(COLS)[("t1", "b")], 0, 1), "")

    def test_cleanup_is_the_whole_range(self):
        self.assertEqual(cc.cleanup_sql("t1", "a", self.X, 1000, 4),
                         "DELETE FROM [t1].[a] WHERE [id] > 1000 AND [id] <= 1012;")

    def test_failed_lines(self):
        self.assertEqual(cc.failed("x\nMsg lfc-change-failed t1.a: Violation of UNIQUE KEY\n"),
                         [("t1.a", "Violation of UNIQUE KEY")])


class Rows:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows


class Source:
    """A fake SQL Server behind a UC connection and a source SQL command: each (tenant, table)'s digest moves when a
    round's changes are written to it; silver follows after `lag` polls."""

    def __init__(self, lag=1, stuck=False, freeze=False):
        # freeze: silver stops at each write (behind until a silver round lands it; the fake has none)
        self.version, self.silver_seen, self.lag, self.stuck, self.polls = 0, 0, lag, stuck, 0
        self.freeze = freeze
        self.writes, self.statements = [], []

    def runner(self, sql, database):
        self.writes.append((sql, database))
        if "INSERT" in sql:
            self.version += 1
        if self.freeze:
            self.stuck = "INSERT" in sql
        return f"lfc-ct-version: {self.version}\n"   # the batch's PRINT of CHANGE_TRACKING_CURRENT_VERSION()

    def sql(self, text, args=None):
        self.statements.append(text)
        if args:   # remote_query
            q = args["q"]
            if "FROM sys.tables" in q:
                return Rows([r for r in COLS] + [("t2",) + r[1:] for r in COLS])
            if "MAX(CAST(" in q:
                return Rows([("t1", "a", 1000), ("t2", "a", 2000)])
            pairs = [("t1", "a"), ("t1", "b"), ("t2", "a"), ("t2", "b")]
            return Rows([(f"{t}|{x}", 10, self.version) for t, x in pairs if f"'{t}|{x}'" in q])
        self.polls += 1
        if not self.stuck and self.polls % self.lag == 0:
            self.silver_seen = self.version
        rows = []   # a batched silver digest: label|member rows, each table's own label
        for x in ("a", "b"):
            if f"`{x}`" in text:
                rows += [(f"{x}|db.t1", 10, self.silver_seen), (f"{x}|db.t2", 10, self.silver_seen)]
        return Rows(rows)


RECORD = {"catalog": "cat", "silver": "silver", "database": "db", "absent": [], "tables": ["a", "b"],
          "hot": [{"name": "hp", "flows": ["a", "b"], "source": "staging"}],
          "gateways": [{"name": "g1", "connection": "conn-p", "tenants": ["t1", "t2"]}]}


# the debezium_zerobus route's record: no gateways, its tenants carry their own connections (rounds.tenants_of)
DBZ_RECORD = {"catalog": "cat", "silver": "silver", "database": "db", "absent": [], "tables": ["a", "b"],
              "route": "debezium_zerobus", "gateways": [],
              "tenants": [{"tenant": "t1", "label": "db.t1", "database": "db", "connection": "conn-p"},
                          {"tenant": "t2", "label": "db.t2", "database": "db", "connection": "conn-q"}]}


class TenantsOfRecord(unittest.TestCase):
    """rounds.tenants_of: the record's own tenants on every route; a record from before the field, its gateways'."""

    def test_record_with_tenants_is_its_tenants(self):
        self.assertEqual(fr.tenants_of(DBZ_RECORD), DBZ_RECORD["tenants"])
        gw = {**RECORD, "tenants": DBZ_RECORD["tenants"]}
        self.assertEqual(fr.tenants_of(gw), DBZ_RECORD["tenants"])

    def test_old_record_derives_tenants_from_gateways(self):
        self.assertNotIn("tenants", RECORD)
        self.assertEqual(fr.tenants_of(RECORD), [
            {"tenant": "t1", "label": "db.t1", "database": "db", "connection": "conn-p"},
            {"tenant": "t2", "label": "db.t2", "database": "db", "connection": "conn-p"}])

    def test_no_tenants_anywhere_is_none(self):
        self.assertEqual(fr.tenants_of({"database": "db", "gateways": []}), [])


class DebeziumRecord(unittest.TestCase):
    """conn_check reads a debezium_zerobus record's layout and connections from its tenants (it has no gateways)."""

    def check(self, record):
        src = Source()
        c = cc.ConnCheck(config(route="debezium_zerobus"), "W", src, src.runner, rounds=3)
        c.d = record
        return c

    def test_layout_and_connections_come_from_the_tenants(self):
        c = self.check(DBZ_RECORD)
        c.read_layout()
        self.assertEqual(sorted(c.tables), [("t1", "a"), ("t1", "b"), ("t2", "a"), ("t2", "b")])
        self.assertEqual(c.by_connection(), {"conn-p": ["t1"], "conn-q": ["t2"]})
        self.assertEqual(c.connection_of("t2"), "conn-q")

    def test_gateway_record_without_the_field_reads_the_same(self):
        c = self.check(RECORD)
        c.read_layout()
        self.assertEqual(sorted(c.tables), [("t1", "a"), ("t1", "b"), ("t2", "a"), ("t2", "b")])
        self.assertEqual(c.by_connection(), {"conn-p": ["t1", "t2"]})
        self.assertEqual(c.connection_of("t2"), "conn-p")


class Run(unittest.TestCase):
    def check(self, src, **kw):
        tick = iter(range(10 ** 6))
        c = cc.ConnCheck(config(), "W", src, src.runner, rounds=3, every_s=1, out=lambda *_: None,
                         clock=lambda: float(next(tick)), sleep=lambda s: None, **kw)
        return c

    def patches(self):
        return [mock.patch.object(dp, "apply"), mock.patch.object(dp, "remove", return_value=[]),
                mock.patch.object(dp, "stop", return_value=[]),
                mock.patch.object(dp, "mine", return_value=[{"kind": "deploy", "detail": {"deploy": RECORD}}]),
                mock.patch.object(cc.ConnCheck, "staged_version", lambda self, g: self.session.version)]

    def test_a_whole_run(self):
        src = Source()
        c = self.check(src)
        p = self.patches()
        with p[0] as ap, p[1] as rm, p[2] as st, p[3], p[4]:
            got = c.run()
        self.assertEqual(ap.call_args.kwargs["yes"], True)
        rm.assert_called_once()                                              # removed, not only stopped
        self.assertTrue(rm.call_args.kwargs["delete"])
        st.assert_not_called()
        self.assertTrue(got["ok"], got)
        self.assertEqual([r["round"] for r in got["rounds"]], [0, 1, 2, 3])
        self.assertEqual(got["not_changed"], ["t1.b", "t2.b"])
        self.assertEqual(got["not_compared"]["t1.a"], ["blob", "rv"])
        writes = [w for w, _ in src.writes]
        self.assertEqual(len(writes), 3 * 2 + 2)                            # a batch a tenant a round, then cleanup
        self.assertIn("WHERE [id] <= 1001000", writes[0])                    # t1's range: above its largest key
        self.assertIn("DELETE FROM [t2].[a] WHERE [id] > 1002000 AND [id] <= 1002009;", writes[-1])
        self.assertEqual(got["changes"][0]["pairs_changed"], 4)             # the fake moves every pair's digest

    def test_teardown_after_a_round_not_caught_up_and_keep_stops(self):
        src = Source(stuck=True)
        c = self.check(src, keep=True, wait_s=0)
        p = self.patches()
        with p[0], p[1] as rm, p[2] as st, p[3], p[4], \
             self.assertRaisesRegex(RuntimeError, "round 1: silver not caught up after 0 s: t1.a"):
            c.run()
        st.assert_called_once()
        rm.assert_not_called()
        self.assertEqual(len(src.writes), 2)                                # round 1's only: keep leaves the rows
        got = c.result()
        self.assertIn("kept on the source (the kept silver has them; remove with): DELETE FROM [t1].[a] WHERE "
                      "[id] > 1001000 AND [id] <= 1001009;", got["teardown"])
        self.assertFalse(got["ok"])
        self.assertEqual([r["caught_up"] for r in got["rounds"]], [True, False])
        self.assertIn("round 1: silver not caught up", got["error"])

    def test_a_failure_keeps_its_round_the_whole_reason_and_silver_checked_before_teardown(self):   # B34
        reason = "the change round broke: " + "x" * 400
        src = Source()
        c = self.check(src)
        seen = {}
        orig_teardown = cc.ConnCheck.teardown

        def teardown(this):   # what the final check left in the rows, when the teardown starts
            seen["rows"] = [(r["round"], r.get("final", False)) for r in this.rows]
            return orig_teardown(this)

        def write(this, r):
            raise ValueError(reason)
        p = self.patches()
        with p[0], p[1], p[2], p[3], p[4], mock.patch.object(cc.ConnCheck, "write", write), \
             mock.patch.object(cc.ConnCheck, "teardown", teardown), self.assertRaises(ValueError):
            c.run()
        got = c.result()
        self.assertEqual(got["failed_round"], 1)
        self.assertEqual(got["error"], f"ValueError: {reason}")          # not cut at 300 characters
        self.assertEqual(seen["rows"], [(0, False), (1, True)])          # the final check ran before the teardown
        self.assertEqual([r["round"] for r in got["rounds"]], [0, 1])

    def test_keep_a_whole_run_leaves_the_check_rows_on_the_source(self):
        # B32: keep stops the deployment; the rows stay with the kept silver (so the source and silver agree after
        # teardown), and the teardown prints the statements that would remove them
        src = Source()
        c = self.check(src, keep=True)
        p = self.patches()
        with p[0], p[1] as rm, p[2] as st, p[3], p[4]:
            got = c.run()
        st.assert_called_once()
        rm.assert_not_called()
        self.assertTrue(got["ok"], got)
        self.assertEqual(len(src.writes), 3 * 2)                             # the rounds' writes, no cleanup batch
        kept = [x for x in got["teardown"] if x.startswith("kept on the source")]
        self.assertEqual(len(kept), 2)                                       # t1.a and t2.a (the keyed tables)
        self.assertIn("DELETE FROM [t2].[a] WHERE [id] > 1002000 AND [id] <= 1002009;", kept[-1])
        self.assertFalse(any("deleted the check's rows" in x for x in got["teardown"]))

    def test_refusals(self):
        from lfc_log_silver import flowthrough_plan as fp
        self.assertEqual(cc.refusals(fp.plan(config())), [])
        self.assertIn("1 tenant(s): a hot-only deployment needs two or more (n:1)",
                      cc.refusals(fp.plan(config(tenants=("t1",)))))
        # merge (jobs) and hybrid run with one tenant or more; a route other than gateway is refused
        self.assertEqual(cc.refusals(fp.plan(config(mode="merge"))), [])
        self.assertEqual(cc.refusals(fp.plan(config(tenants=("t1",), mode="merge"))), [])
        self.assertIn("transport integrated_cdc: the check runs the gateway, debezium_zerobus and lfc_bronze routes",
                      cc.refusals(fp.plan(config(route="integrated_cdc"))))
        # debezium_zerobus: allowed with its flowthrough.debezium.* settings (apply starts Debezium with them); without
        # them the missing key is named (B14: an outside source's shape is not in apply yet)
        dbz = config(mode="merge", route="debezium_zerobus")
        self.assertIn("flowthrough.debezium.zerobus.client_id: missing", " ".join(cc.refusals(fp.plan(dbz))))
        # an outside source (no cluster: the connection's) with the zerobus keys; a classic cluster's source too
        outside = dbz.replace("  flowthrough.capture: ct", "  flowthrough.capture: ct\n"
                              "  flowthrough.debezium.password_key: pw\n"
                              "  flowthrough.debezium.zerobus.client_id: cid\n"
                              "  flowthrough.debezium.zerobus.secret_scope: sc")
        self.assertEqual(cc.refusals(fp.plan(outside)), [])
        classic = dbz.replace("  flowthrough.capture: ct", "  flowthrough.capture: ct\n"
                              "  flowthrough.debezium.cluster: c1\n  flowthrough.debezium.slot: sqlserver\n"
                              "  flowthrough.debezium.zerobus.client_id: cid\n"
                              "  flowthrough.debezium.zerobus.secret_scope: sc")
        self.assertEqual(cc.refusals(fp.plan(classic)), [])
        with self.assertRaisesRegex(ValueError, "rounds 2: 3 or more"):
            cc.ConnCheck(config(), None, None, None, rounds=2)


class PlanEpoch(unittest.TestCase):
    """B31: flowthrough_test plan prints no epoch of its own: apply assigns the run's epoch when it applies, so the
    plan's names carry <epoch> (a time printed at plan time was never the one the run used)."""

    def test_plan_prints_the_placeholder_not_a_time(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "ft.yaml")
            with open(path, "w") as f:
                f.write(config())
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = h.main(["plan", path, "--source-sql", "cat"])
        text = out.getvalue()
        self.assertEqual(rc, 0, text)
        self.assertIn("epoch <epoch>: assigned when the run applies", text)
        self.assertIn("_gw_<epoch>", text)                                   # the gateway names carry the placeholder
        self.assertNotRegex(text, r"epoch \d+")
        self.assertNotRegex(text, r"_\d{9,}")                                # no time-stamped name

    def test_a_plan_with_an_epoch_still_prints_it(self):
        from lfc_log_silver import flowthrough_plan as fp
        self.assertIn("epoch 1000", fp.plan(config(), epoch=1000).summary())


class WriteVersion(unittest.TestCase):
    """write(): the change-tracking version is read (and required) only on a CT gateway; a CDC gateway and Debezium's
    route write without it (their version is NULL, and they wait on their own)."""

    def check(self, ct: bool, dbz: bool, runner_text=None):
        src = Source()
        if runner_text is not None:
            src.runner = lambda sql, database: (src.writes.append((sql, database)) or runner_text)
        c = cc.ConnCheck(config(), "W", src, src.runner, rounds=3)
        c.d = RECORD
        c.ct, c.dbz = ct, dbz
        c.tables = {("t1", "a"): cc.layout(COLS)[("t1", "a")]}
        c.base = {("t1", "a"): 1000}
        return c, src

    def test_ct_gateway_reads_the_version_after_its_writes(self):
        c, src = self.check(ct=True, dbz=False)
        c.write(1)
        self.assertIn("CHANGE_TRACKING_CURRENT_VERSION()", src.writes[-1][0])
        self.assertEqual(c.versions, {"t1": 1})
        self.assertTrue(c.versioned())

    def test_ct_gateway_without_a_printed_version_is_refused(self):
        c, _ = self.check(ct=True, dbz=False, runner_text="")
        with self.assertRaisesRegex(RuntimeError, "no change-tracking version printed"):
            c.write(1)

    def test_cdc_gateway_writes_without_a_version(self):
        c, src = self.check(ct=False, dbz=False, runner_text="")
        c.write(1)
        self.assertNotIn("CHANGE_TRACKING_CURRENT_VERSION", src.writes[-1][0])
        self.assertEqual(c.versions, {})
        self.assertFalse(c.versioned())

    def test_debezium_writes_without_a_version(self):
        c, src = self.check(ct=True, dbz=True, runner_text="")
        c.write(1)
        self.assertNotIn("CHANGE_TRACKING_CURRENT_VERSION", src.writes[-1][0])
        self.assertEqual(c.versions, {})
        self.assertFalse(c.versioned())


class Harness(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp()

    def main(self, argv, check=None):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            rc = h.main(argv, connect=lambda p: None, check_of=check)
        return rc, out.getvalue()

    def write(self, text):
        p = os.path.join(self.d, "ft.yaml")
        with open(p, "w") as f:
            f.write(text)
        return p

    def test_plan_says_what_apply_makes_and_the_changes(self):
        rc, out = self.main(["plan", self.write(config()), "--source-sql", "ssh vm ./sq.sh p"])
        self.assertEqual(rc, 0, out)
        self.assertIn("2 tenants on 1 real gateway(s), hot-only, 4 rounds of changes", out)
        self.assertIn("no job: every table is on AUTO CDC", out)
        self.assertIn("source writes: ssh ...", out)
        self.assertNotIn("refused", out)

    def test_run_needs_a_source_command_and_yes(self):
        p = self.write(config())
        with mock.patch.dict(os.environ, {"SRC_SQL": ""}):
            rc, out = self.main(["run", p])
        self.assertEqual(rc, 2)
        self.assertIn("--source-sql, --source-contract or SRC_SQL", out)
        rc, out = self.main(["run", p, "--source-sql", "x"])
        self.assertEqual(rc, 2)
        self.assertIn("again with --yes", out)

    def test_run_writes_the_results_line(self):
        made = []

        class Fake:
            def __init__(self, text, w, session, runner, rounds, keep, profile=None, **kw):
                made.append((rounds, keep, runner.cmd, profile))

            def run(self):
                return {}

            def result(self):
                return {"ok": True, "measured": {"latency_s": 40.0, "steady_rounds": 2}}

            def times_text(self):
                return "plan_ok 00:00:06 1006.0\n"
        with mock.patch.object(h, "workspace"), mock.patch("lfc_rest.Rest.of"), \
             mock.patch.object(h.Warehouse, "pick", return_value=mock.MagicMock(id="wh")):
            rc, out = self.main(["run", self.write(config()), "--source-sql", "x", "--yes", "--out-dir", self.d,
                                 "--profile", "P"], check=Fake)
        self.assertEqual(rc, 0, out)
        self.assertEqual(made, [(4, False, "x", "P")])   # the CLI profile reaches the check (apply's Debezium start)
        with open(os.path.join(self.d, "results.jsonl")) as f:
            line = json.loads(f.read())
        self.assertEqual(line["hot"]["measured"]["latency_s"], 40.0)
        self.assertIn("caught up every round; steady latency 40.0s (2 round(s))", out)
        self.assertTrue(os.path.exists(os.path.join(self.d, "gateway_hot-n2.times")))   # <route>[_hot]-n<tenants>.times

    def run_scd2(self, check_result: dict):
        """A connection run of an SCD type 2 config with a fake check that returns check_result."""
        text = config().replace("  connector_type: FLOWTHROUGH",
                                "  connector_type: FLOWTHROUGH\n  table_configuration: {scd_type: SCD_TYPE_2}")

        class Fake:
            def __init__(self, text, w, session, runner, rounds, keep, profile=None, **kw):
                pass

            def run(self):
                return {}

            def result(self):
                return check_result

            def times_text(self):
                return ""
        with mock.patch.object(h, "workspace"), mock.patch("lfc_rest.Rest.of"), \
             mock.patch.object(h.Warehouse, "pick", return_value=mock.MagicMock(id="wh")):
            rc, out = self.main(["run", self.write(text), "--source-sql", "x", "--yes", "--out-dir", self.d],
                                check=Fake)
        with open(os.path.join(self.d, "results.jsonl")) as f:
            return rc, json.loads(f.readline()), out

    def test_an_scd2_run_records_its_history_claim_and_passes_on_it(self):
        rc, line, out = self.run_scd2({"ok": True, "measured": {"latency_s": 40.0, "steady_rounds": 2},
                                       "history": {"ok": True, "rounds": [0, 1], "keys_expected": 6, "problems": []}})
        self.assertEqual(rc, 0, out)
        self.assertEqual(line["history"]["ok"], True)

    def test_an_scd2_run_with_no_history_claim_fails_loudly(self):   # the check ran no history claim: never a silent pass
        rc, line, out = self.run_scd2({"ok": True, "measured": {"latency_s": 40.0, "steady_rounds": 2}})
        self.assertEqual(rc, 1, out)
        self.assertFalse(line["history"]["ok"])
        self.assertIn("recorded no history claim", line["history"]["error"])
        self.assertIn("history: FAILED", out)

    def test_an_scd2_run_whose_history_claim_failed_fails_the_run(self):
        rc, line, out = self.run_scd2({"ok": False, "measured": {"latency_s": 40.0, "steady_rounds": 2},
                                       "history": {"ok": False, "rounds": [0], "keys_expected": 3,
                                                   "problems": ["round 1: the history: x"]}})
        self.assertEqual(rc, 1, out)
        self.assertFalse(line["history"]["ok"])

    def test_a_failed_run_writes_the_marks_it_got_with_failed_at_and_the_error(self):   # B24
        class Fake:
            def __init__(self, text, w, session, runner, rounds, keep, profile=None, **kw):
                pass

            def run(self):
                raise RuntimeError("the source went away")

            def result(self):
                return {"ok": False, "measured": {"latency_s": None, "steady_rounds": 0},
                        "marks": {"start": 1000.0, "plan_ok": 1006.0}}

            def times_text(self):
                return "start 00:16:40 1000.0\nplan_ok 00:16:46 1006.0\n"
        with mock.patch.object(h, "workspace"), mock.patch("lfc_rest.Rest.of"), \
             mock.patch.object(h.Warehouse, "pick", return_value=mock.MagicMock(id="wh")):
            rc, out = self.main(["run", self.write(config()), "--source-sql", "x", "--yes", "--out-dir", self.d],
                                check=Fake)
        self.assertEqual(rc, 1, out)
        from lfc_flowthrough import stage_check as sc
        with open(os.path.join(self.d, "gateway_hot-n2.times")) as f:
            text = f.read()
        marks = sc.marks_of(text)
        self.assertEqual(sorted(marks), ["failed_at", "plan_ok", "start"])   # the marks it got through, and failed_at
        self.assertIn("# error: RuntimeError", text)
        with open(os.path.join(self.d, "results.jsonl")) as f:
            line = json.loads(f.readline())
        self.assertEqual(line["error"], "RuntimeError: the source went away")   # B34: the whole reason
        self.assertLess(abs(line["marks"]["failed_at"] - marks["failed_at"]), 0.1)   # the file's epoch is to 0.1 s
        self.assertIn("NOT caught up", out)

    def test_run_names_its_route_by_variant_and_hot_only(self):
        # a merge run is named by its transport; a variant label (a login granted only the tenant schemas) and a
        # hot-only deployment (no stage expectations of its own) get their own names; a label with digits is refused
        rc, out = self.main(["plan", self.write(config(mode="merge").replace("  source: connection",
                                                                           "  source: connection\n  variant: scoped")),
                             "--source-sql", "x"])
        self.assertEqual(rc, 0, out)
        self.assertIn("stage marks: gateway_scoped-n2.times", out)
        rc, out = self.main(["plan", self.write(config(mode="merge").replace("  source: connection",
                                                                           "  source: connection\n  variant: S1")),
                             "--source-sql", "x"])
        self.assertEqual(rc, 2)
        self.assertIn("'S1' does not match", out)   # the schema's pattern: lowercase letters only
        rc, out = self.main(["plan", self.write(config()), "--source-sql", "x"])
        self.assertIn("stage marks: gateway_hot-n2.times", out)

    def test_plan_refuses_what_run_refuses(self):
        # plan exits 2 (and says why) for a config run would refuse: one tenant on hot-only; and no gate
        rc, out = self.main(["plan", self.write(config(tenants=("t1",))), "--source-sql", "x"])
        self.assertEqual(rc, 2)
        self.assertIn("refused: 1 tenant(s): a hot-only deployment needs two or more", out)
        rc, out = self.main(["plan", self.write(config(gate=False)), "--source-sql", "x"])
        self.assertEqual(rc, 2)
        self.assertIn("refused: flowthrough_test.gate: missing (run refuses)", out)
        with mock.patch.dict(os.environ, {"SRC_SQL": ""}):
            rc, out = self.main(["plan", self.write(config())])
        self.assertEqual(rc, 2)
        self.assertIn("no source command", out)


MINE = [{"kind": "deploy", "detail": {"deploy": RECORD}}, {"kind": "job", "detail": {"what": "land"}},
        {"kind": "job", "detail": {"what": "silver"}}]   # apply's record of a merge deployment: its two jobs


class MergeRun(unittest.TestCase):
    """A merge deployment on fakes: the rounds (fr.run, fr.done) and apply's timings are stand-ins; the marks, the
    order of land and silver, and the times file are what is checked."""

    def record(self):
        return {**RECORD, "hot": []}

    def run_merge(self, src, fake_run, clock=lambda: 0.0, wait_s=10 ** 9, route="gateway", capture="ct"):
        from lfc_flowthrough import rounds as fr
        c = cc.ConnCheck(config(mode="merge"), "W", src, src.runner, rounds=3, every_s=1, wait_s=wait_s,
                         out=lambda *_: None, clock=clock, sleep=lambda s: None)
        pairs = fr.pairs(self.record(), ["t1", "t2"])
        plan = mock.MagicMock(jobs=[{}], hot=[], tenants=["t1", "t2"],
                              settings=mock.Mock(route=route, capture=capture, type="sqlserver"))
        with mock.patch.object(dp, "apply"), mock.patch.object(dp, "remove", return_value=[]), \
             mock.patch.object(dp, "mine", return_value=MINE), mock.patch.object(dp, "settings"), \
             mock.patch.object(dp, "_plan_mod") as pm, \
             mock.patch.object(dp, "jobs_of", return_value=["land", "silver"]), \
             mock.patch.object(cc, "refusals", return_value=[]), \
             mock.patch.object(job, "run", side_effect=fake_run), \
             mock.patch.object(cc.ConnCheck, "staged_version", lambda self, g: self.session.version), \
             mock.patch.object(fr, "done", return_value={p: ("snap", "pos") for p in pairs}):
            pm.return_value.plan.return_value = plan
            return c, c.run()

    def test_round_lands_once_after_its_writes_are_staged_and_silver_when_rows_landed(self):
        src = Source()
        calls = []

        def fake_run(w, session, d, what):
            calls.append(what)
            if what == "land":
                return {"land": {"g1": {"rows": 3}}}
            return {"missing": 0, "silver_s": 1.0} if what == "silver" else {}
        c, got = self.run_merge(src, fake_run)
        self.assertTrue(got["ok"], got)
        # round 0: land, snapshots, silver; each change round: one land, then silver (its rows landed)
        self.assertEqual(calls, ["land", "snapshots", "silver", "land", "silver", "land", "silver", "land", "silver"])

    def test_debezium_round_is_silver_alone_and_writes_no_version(self):
        src = Source()
        calls = []

        def fake_run(w, session, d, what):
            calls.append(what)
            return {"missing": 0, "silver_s": 1.0} if what == "silver" else {}
        c, got = self.run_merge(src, fake_run, route="debezium_zerobus", capture="cdc")
        self.assertTrue(got["ok"], got)
        self.assertNotIn("land", calls)                 # Debezium lands its own changes
        self.assertNotIn("snapshots", calls)            # and snapshots them: silver is the round
        self.assertTrue(all("CHANGE_TRACKING_CURRENT_VERSION" not in w for w, _ in src.writes))

    def test_cdc_gateway_round_polls_with_the_land_and_silver_passes(self):
        src = Source()
        calls = []

        def fake_run(w, session, d, what):
            calls.append(what)
            if what == "land":
                return {"land": {"g1": {"rows": 3}}}
            return {"missing": 0, "silver_s": 1.0} if what == "silver" else {}
        c, got = self.run_merge(src, fake_run, capture="cdc")
        self.assertTrue(got["ok"], got)
        self.assertTrue(all("CHANGE_TRACKING_CURRENT_VERSION" not in w for w, _ in src.writes))   # no version read
        self.assertIn("land", calls)

    def test_no_silver_when_the_land_added_no_rows(self):
        src = Source(freeze=True)
        calls = []
        tick = iter(range(10 ** 6))

        def fake_run(w, session, d, what):
            calls.append(what)
            if what == "land":
                return {"land": {"g1": {"rows": 0}}}
            return {"missing": 0, "silver_s": 1.0} if what == "silver" else {}
        with self.assertRaisesRegex(RuntimeError, "round 1: silver not caught up"):
            self.run_merge(src, fake_run, clock=lambda: float(next(tick)), wait_s=3)
        self.assertEqual(calls.count("silver"), 1)   # round 0's only: the change round's land added nothing
        self.assertEqual(calls.count("land"), 2)     # round 0's snapshot land, round 1's land

    def test_staging_not_at_the_writes_version_is_refused_after_wait_s(self):
        src = Source()
        tick = iter(range(10 ** 6))
        with mock.patch.object(cc.ConnCheck, "staged_version", lambda self, g: 0):
            c = cc.ConnCheck(config(mode="merge"), "W", src, src.runner, rounds=3, every_s=1, wait_s=2,
                             out=lambda *_: None, clock=lambda: float(next(tick)), sleep=lambda s: None)
            c.d = self.record()
            c.versions = {"t1": 5}
            with self.assertRaisesRegex(RuntimeError, "round 4: staging not at the writes' change version"):
                c.wait_staged(4)

    def test_silver_digests_are_one_statement(self):   # B10 / D8: the tables in one batch, like the source's
        src = Source()
        c = cc.ConnCheck(config(), "W", src, src.runner, rounds=3)
        c.d = RECORD
        c.tables = {("t1", "a"): cc.layout(COLS)[("t1", "a")], ("t2", "a"): cc.layout(COLS)[("t1", "a")]}
        c.tables[("t1", "b")] = cc.layout(COLS)[("t1", "b")]
        src.statements.clear()
        got, missing = c.silver_digests()
        self.assertEqual(len(src.statements), 1)
        self.assertEqual(got[("t1", "a")], (10, 0))
        self.assertEqual(missing, [])

    def test_marks_follow_the_driver_and_apply_parts(self):
        from lfc_flowthrough import rounds as fr
        now = [1000.0]   # the clock moves as the stand-ins take their time: apply's parts, then each land and silver
        src = Source()
        c = cc.ConnCheck(config(mode="merge"), "W", src, src.runner, rounds=3, every_s=1,
                         out=lambda *_: None, clock=lambda: now[0], sleep=lambda s: None, profile="P")
        calls = []

        def fake_run(w, session, d, what):
            calls.append(what)
            now[0] += {"land": 20.0, "silver": 5.0}.get(what, 0.0)
            if what == "land":
                return {"land": {"g1": {"rows": 3}}}
            return {"missing": 0, "silver_s": 5.0} if what == "silver" else {}

        seen_profile = []

        def fake_apply(config, w, session, yes, out, hot_wait_s, timings, profile=None):
            seen_profile.append(profile)
            for k, v in {"plan_check_s": 4.0, "schemas_s": 10.0, "change_log_s": 3.0, "gateways_up_s": 300.0,
                         "code_s": 18.0, "jobs_s": 7.0}.items():
                timings[k] = v
                now[0] += v
        pairs = fr.pairs(self.record(), ["t1", "t2"])
        with mock.patch.object(dp, "apply", side_effect=fake_apply), \
             mock.patch.object(dp, "remove", return_value=[]), \
             mock.patch.object(dp, "mine", return_value=MINE), \
             mock.patch.object(dp, "settings"), mock.patch.object(dp, "_plan_mod") as pm, \
             mock.patch.object(dp, "jobs_of", return_value=["land", "silver"]), \
             mock.patch.object(cc, "refusals", return_value=[]), \
             mock.patch.object(job, "run", side_effect=fake_run), \
             mock.patch.object(cc.ConnCheck, "staged_version", lambda self, g: self.session.version), \
             mock.patch.object(fr, "done", return_value={p: ("snap", "pos") for p in pairs}):
            pm.return_value.plan.return_value = mock.MagicMock(
                jobs=[{}], hot=[], tenants=["t1", "t2"], settings=mock.Mock(route="gateway", capture="ct", type="sqlserver"))
            got = c.run()
        self.assertTrue(got["ok"], got)
        self.assertEqual(seen_profile, ["P"])   # B26: deploy hands the profile to apply, which starts Debezium with it
        # round 0 lands and snapshots, then silver; each change round lands, then silver (no hot polling)
        self.assertEqual(calls, ["land", "snapshots", "silver", "land", "silver", "land", "silver", "land", "silver"])
        m = c.marks
        self.assertEqual(m["plan_ok"] - m["start"], 4.0)
        self.assertEqual(m["schema_done"] - m["plan_ok"], 13.0)              # schemas_s + change_log_s
        self.assertEqual(m["gateways_up"] - m["schema_done"], 300.0)
        self.assertEqual(m["code_up"] - m["gateways_up"], 18.0)
        self.assertEqual(m["applied"] - m["code_up"], 7.0)                   # jobs_s
        self.assertLessEqual(m["check1"], m["churned"])
        self.assertIn("removed", m)
        self.assertGreaterEqual(m["rounds_end"], m["check2"])   # remove starts after the last round, not round 1
        stages = sc.load(sc.DEFAULT_EXPECT)["stages"]
        seconds = sc.with_parts(sc.stage_seconds(sc.marks_of(c.times_text()), stages), stages, {})
        self.assertEqual(seconds["apply_gateways"], 300.0)
        self.assertEqual(seconds["apply_code"], 18.0)
        self.assertEqual(seconds["land_1"], 20.0)
        self.assertEqual(seconds["silver_2"], 5.0)                           # the silver after the change round's land
        self.assertEqual(seconds["remove"], round(m["removed"] - m["rounds_end"], 1))
        self.assertEqual(c.result()["pumps"][0]["silver_s"], 5.0)
        self.assertEqual(len(c.result()["rounds"]), 4)
        self.assertEqual([p["round"] for p in c.result()["pumps"]], [0, 1, 2, 3])


if __name__ == "__main__":
    unittest.main()


class HistoryClaimPure(unittest.TestCase):
    """The history claim's expectations and problems, as pure functions (conn_check.history_touched / history_problems):
    round r's updated keys (from round 2, with a bump column) and deleted key (from round 3), the ids changes_sql writes."""

    TABLES = {("t1", "a"): {"key": "id", "bump": "n"}, ("t2", "a"): {"key": None, "bump": None}}
    BASE = {("t1", "a"): 1000}

    def test_touched_keys_are_the_keys_the_round_changed(self):
        self.assertEqual(cc.history_touched(self.TABLES, self.BASE, 1, set()), {})
        self.assertEqual(cc.history_touched(self.TABLES, self.BASE, 2, set()),
                         {("t1", "a", 1001): 1, ("t1", "a", 1002): 1, ("t1", "a", 1003): 1})
        self.assertEqual(cc.history_touched(self.TABLES, self.BASE, 3, set()),
                         {("t1", "a", 1004): 1, ("t1", "a", 1005): 1, ("t1", "a", 1006): 1, ("t1", "a", 1001): 1})
        self.assertEqual(cc.history_touched(self.TABLES, self.BASE, 3, {"t1.a"}), {})   # a failed table: no claim

    def test_a_clean_round_has_no_problem(self):
        got = cc.history_problems({("t1", "a", 1001): 1}, {("t1", "a", 1001): (1, 0)}, {("t1", "a", 1001): (1, 1)},
                                  {("t1", "a"): (2, 9)}, {("t1", "a"): (2, 9)}, [], [])
        self.assertEqual(got, [])

    def test_each_failure_is_named(self):
        got = cc.history_problems({("t1", "a", 1001): 1}, {("t1", "a", 1001): (1, 0)}, {("t1", "a", 1001): (1, 0)},
                                  {("t1", "a"): (2, 9)}, {("t1", "a"): (2, 8)}, ["t3.a"], [("t2", "a", 2001)])
        text = "\n".join(got)
        self.assertIn("('t2', 'a', 2001): more than one open version", text)     # the two-open check first
        self.assertIn("('t1', 'a', 1001): 0 closed versions since the last check, 1 expected", text)
        self.assertIn("history open versions (2, 9), silver (2, 8)", text)
        self.assertIn("t3.a: history not made", text)


def _local_spark():
    try:
        from pyspark.sql import SparkSession
    except ImportError:
        return None
    if not shutil.which("java") and not os.environ.get("JAVA_HOME"):
        return None
    return (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
            .config("spark.sql.warehouse.dir", tempfile.mkdtemp(prefix="history-claim-")).getOrCreate())


CID = "00000000/{:08X}-{:019x}"   # a gateway cursor of the gateway's fixed width (text order is commit order)


class HistoryClaimSpark(unittest.TestCase):
    """The history claim's SQL on a local Spark (the statements conn_check runs on Databricks, against tables in the
    record's silver schema): the open versions match silver's rows (the digest), the keys' closed versions gain one per
    change, a key with two open versions is named. Skipped without pyspark and Java."""

    @classmethod
    def setUpClass(cls):
        cls.s = _local_spark()
        if cls.s is None:
            raise unittest.SkipTest("pyspark and Java")
        cls.s.sql("CREATE DATABASE IF NOT EXISTS silver_h")

    def setUp(self):
        s = self.s
        s.sql("DROP TABLE IF EXISTS silver_h.a__history")
        s.sql("CREATE TABLE silver_h.a__history AS SELECT * FROM VALUES "
              f"('db.t1', 1001, 1, '{CID.format(10, 1)}', '{CID.format(20, 2)}'), "
              f"('db.t1', 1001, 2, '{CID.format(20, 2)}', NULL), "
              f"('db.t2', 2001, 5, '{CID.format(10, 1)}', NULL) AS t(_source, id, n, __START_AT, __END_AT)")
        s.sql("DROP TABLE IF EXISTS silver_h.a")
        s.sql("CREATE TABLE silver_h.a AS SELECT * FROM VALUES ('db.t1', 1001, 2), ('db.t2', 2001, 5) "
              "AS t(_source, id, n)")
        cols = [{"name": "id", "type": "bigint"}, {"name": "n", "type": "int"}]
        d = {**RECORD, "catalog": "spark_catalog", "silver": "silver_h", "history": True, "tables": ["a"]}
        self.c = cc.ConnCheck(config(), "W", self.s, None, rounds=3, out=lambda *_: None)
        self.c.d = d
        self.c.tables = {(t, "a"): {"key": "id", "bump": "n", "identity": False, "all": ["id", "n"], "columns": cols,
                                    "skipped": [], "keys": []} for t in ("t1", "t2")}
        self.c.base = {("t1", "a"): 1000, ("t2", "a"): 2000}

    def test_open_versions_are_silvers_rows(self):
        schemas = self.c.history_schemas()
        self.assertEqual(schemas, {"t1": "silver_h", "t2": "silver_h"})
        got, missing = self.c.history_digests(schemas)
        silver, _ = self.c.silver_digests()
        self.assertEqual(missing, [])
        self.assertEqual(got, silver)
        self.assertEqual(sorted(silver), [("t1", "a"), ("t2", "a")])

    def test_counts_and_two_open_versions(self):
        counts, two, missing = self.c.history_counts(self.c.history_schemas())
        self.assertEqual(counts, {("t1", "a", 1001): (1, 1), ("t2", "a", 2001): (1, 0)})
        self.assertEqual((two, missing), ([], []))
        self.s.sql("INSERT INTO silver_h.a__history VALUES ('db.t2', 2001, 6, '" + CID.format(30, 3) + "', NULL)")
        _, two, _ = self.c.history_counts(self.c.history_schemas())
        self.assertEqual(two, [("t2", "a", 2001)])

    def test_a_round_that_closed_one_version_per_change_passes(self):
        self.c.hist_counts = {("t1", "a", 1001): (1, 0), ("t2", "a", 2001): (1, 0)}
        self.c.hist_expect = {("t1", "a", 1001): 1}
        self.c.history_round(1)
        self.assertEqual(self.c.hist_rows[-1]["problems"], [])
        self.assertEqual(self.c.hist_expect, {})

    def test_a_key_with_no_closed_version_fails_the_claim(self):
        self.c.hist_counts = {("t1", "a", 1001): (1, 1), ("t2", "a", 2001): (1, 0)}
        self.c.hist_expect = {("t2", "a", 2001): 1}   # the round claims a change the history doesn't show
        with self.assertRaisesRegex(RuntimeError, "closed versions since the last check, 1 expected"):
            self.c.history_round(2)
        self.assertEqual(self.c.hist_rows[-1]["problems_count"], 1)

    def test_history_out_of_step_with_silver_fails_the_claim(self):
        self.s.sql("INSERT INTO silver_h.a VALUES ('db.t2', 2002, 9)")   # silver has a row the history doesn't
        with self.assertRaisesRegex(RuntimeError, "history open versions"):
            self.c.history_round(1)
