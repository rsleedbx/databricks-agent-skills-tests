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
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from lfc_flowthrough import _skills as skills

skills.add()
from lfc_flowthrough import apply as fa  # noqa: E402
from lfc_flowthrough import conn_check as cc  # noqa: E402
from lfc_flowthrough import harness as h  # noqa: E402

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

    def __init__(self, lag=1, stuck=False):
        self.version, self.silver_seen, self.lag, self.stuck, self.polls = 0, 0, lag, stuck, 0
        self.writes, self.statements = [], []

    def runner(self, sql, database):
        self.writes.append((sql, database))
        if "INSERT" in sql:
            self.version += 1
        return ""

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
        x = "a" if "`a`" in text else "b"
        return Rows([("db.t1", 10, self.silver_seen), ("db.t2", 10, self.silver_seen)] if x else [])


RECORD = {"catalog": "cat", "silver": "silver", "database": "db", "absent": [],
          "hot": [{"name": "hp", "flows": ["a", "b"], "source": "staging"}],
          "gateways": [{"name": "g1", "connection": "conn-p", "tenants": ["t1", "t2"]}]}


class Run(unittest.TestCase):
    def check(self, src, **kw):
        tick = iter(range(10 ** 6))
        c = cc.ConnCheck(config(), "W", src, src.runner, rounds=3, every_s=1, out=lambda *_: None,
                         clock=lambda: float(next(tick)), sleep=lambda s: None, **kw)
        return c

    def patches(self):
        return [mock.patch.object(fa, "apply"), mock.patch.object(fa, "remove", return_value=[]),
                mock.patch.object(fa, "stop", return_value=[]),
                mock.patch.object(fa, "mine", return_value=[{"kind": "deploy", "detail": {"deploy": RECORD}}])]

    def test_a_whole_run(self):
        src = Source()
        c = self.check(src)
        p = self.patches()
        with p[0] as ap, p[1] as rm, p[2] as st, p[3]:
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
        with p[0], p[1] as rm, p[2] as st, p[3], \
             self.assertRaisesRegex(RuntimeError, "round 1: silver not caught up after 0 s: t1.a"):
            c.run()
        st.assert_called_once()
        rm.assert_not_called()
        self.assertEqual(len(src.writes), 2 + 2)                            # round 1's, then its rows deleted
        self.assertIn("DELETE FROM [t1].[a] WHERE [id] > 1001000", src.writes[-2][0])
        got = c.result()
        self.assertFalse(got["ok"])
        self.assertEqual([r["caught_up"] for r in got["rounds"]], [True, False])
        self.assertIn("round 1: silver not caught up", got["error"])

    def test_refusals(self):
        from lfc_log_silver import flowthrough_plan as fp
        self.assertEqual(cc.refusals(fp.plan(config())), [])
        self.assertIn("1 tenant(s): n:1 needs two or more", cc.refusals(fp.plan(config(tenants=("t1",)))))
        self.assertTrue(any("makes jobs" in x for x in cc.refusals(fp.plan(config(mode="merge")))))
        with self.assertRaisesRegex(ValueError, "rounds 2: 3 or more"):
            cc.ConnCheck(config(), None, None, None, rounds=2)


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
        self.assertIn("2 tenants on 1 real gateway(s), 4 rounds of changes", out)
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
            def __init__(self, text, w, session, runner, rounds, keep):
                made.append((rounds, keep, runner.cmd))

            def run(self):
                return {}

            def result(self):
                return {"ok": True, "measured": {"latency_s": 40.0, "steady_rounds": 2}}
        with mock.patch("databricks.sdk.WorkspaceClient"), mock.patch("databricks.sdk.core.Config"), \
             mock.patch("lfc_rest.Rest.of"), \
             mock.patch.object(h.Warehouse, "pick", return_value=mock.MagicMock(id="wh")):
            rc, out = self.main(["run", self.write(config()), "--source-sql", "x", "--yes", "--out-dir", self.d],
                                check=Fake)
        self.assertEqual(rc, 0, out)
        self.assertEqual(made, [(4, False, "x")])
        with open(os.path.join(self.d, "results.jsonl")) as f:
            line = json.loads(f.read())
        self.assertEqual(line["hot"]["measured"]["latency_s"], 40.0)
        self.assertIn("caught up every round; steady latency 40.0s (2 round(s))", out)


if __name__ == "__main__":
    unittest.main()
