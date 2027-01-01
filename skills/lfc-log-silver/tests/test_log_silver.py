"""Offline checks of lfc_log_silver.silver (fake session): the six cells (view, merge, auto_cdc x a snapshot in the
log or in place) each read the snapshot and the changes, MERGE's SQL, positions kept per table, only_changed, a round
by method, and the AUTO CDC lists.

    python3 -m unittest skills/lfc-log-silver/tests/test_log_silver.py
"""
import json
from dataclasses import replace
import os
import re
import sys
import types
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-change-source", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-routing", "scripts"))
from lfc_routing import routing  # noqa: E402
from lfc_change_source.contract import Position, Stats  # noqa: E402
from lfc_change_source.gateway_log import from_gateway  # noqa: E402
from lfc_log_silver import silver, silver_round  # noqa: E402

ENTRY = {"id": "T1", "keys": ["id"], "columns": [("id", "INT", "C1"), ("v", "STRING", "C2")]}
LOG = "`c`.`x`.`cdc_log`"
SNAP = "`c`.`snap`.`t`"   # the snapshot contract: a Delta table with the source's columns


def src(name="t"):
    return from_gateway("gw", LOG, dict(ENTRY, id=name), f"db.s.{name}")


def lsn(name="t"):
    """A Debezium-style source (sequence path, not gateway-staged): the off-bound machinery's tests use it."""
    from lfc_change_source.cdc_log import CdcLog
    return CdcLog(f"db.s.{name}", LOG, name, f"db.s.{name}", keys=["id"], columns={"id": "INT", "v": "STRING"}, seq="lsn")


def session(seen, kept=(), newest=()):
    def sql(q):
        seen.append(q)
        if q.startswith("SELECT target"):
            rows = list(kept)
        elif q.startswith("SELECT destination, max("):
            rows = list(newest)
        elif "information_schema" in q:
            rows = []
        elif q.startswith("SELECT count(*)"):
            rows = [(0,)]
        elif q.startswith("SELECT snapshot_table, target") or q.startswith("SELECT max(") or q.startswith("DESCRIBE"):
            rows = []   # no snapshot ids kept or in the log
        else:
            rows = [types.SimpleNamespace(asDict=lambda: {"num_affected_rows": 1})]
        return types.SimpleNamespace(collect=lambda: rows)
    return types.SimpleNamespace(sql=sql)


def group(snapshot=True):
    """A table group of two members, each with its own snapshot table and position (S2: history a table group)."""
    from lfc_change_source.cdc_log import CdcLog
    from lfc_change_source.group_log import GroupLog
    g = GroupLog.of({m: CdcLog(m, LOG, "t", f"{m}.t", ["id"], {"id": "INT", "v": "STRING"}, seq="lsn")
                     for m in ("p1.d.s1", "p2.d.s2")})
    snaps = {"p1.d.s1": "`c`.`snap1`.`t`", "p2.d.s2": "`c`.`snap2`.`t`"} if snapshot else None
    at = {"p1.d.s1": Position("lsn", "5"), "p2.d.s2": Position("lsn", "4")} if snapshot else None
    return silver.Table(g, "merge", snapshot_table=snaps, position=at, history=True)


class TableGroup(unittest.TestCase):
    """A table group's history: one statement for every member, each from its own snapshot and position."""

    def test_the_snapshot_is_every_members_with_its_source(self):
        t = group()
        self.assertEqual(t.snapshot_sql, "SELECT 'p1.d.s1' AS `_source`, `id`, `v` FROM `c`.`snap1`.`t` UNION ALL "
                                         "SELECT 'p2.d.s2' AS `_source`, `id`, `v` FROM `c`.`snap2`.`t`")
        self.assertTrue(t.snapshot_from.startswith("(SELECT 'p1.d.s1'"))
        lacks = replace(t, snapshot_columns={"p1.d.s1": ("id",), "p2.d.s2": ("id", "v")})   # v added since p1's
        self.assertIn("CAST(NULL AS STRING) AS `v` FROM `c`.`snap1`.`t`", lacks.snapshot_sql)
        self.assertEqual(silver.snapshot_text(t.snapshot_table),
                         '{"p1.d.s1": "`c`.`snap1`.`t`", "p2.d.s2": "`c`.`snap2`.`t`"}')

    def test_one_history_build_each_member_at_its_own_position(self):
        from lfc_log_silver import history
        q = history.build_sql(group(), "`c`.`s`.`t__history`", {"p1.d.s1": Position("lsn", "9"),
                                                                "p2.d.s2": Position("lsn", "8")})
        self.assertIn("named_struct('v', try_element_at(map('p1.d.s1', 5, 'p2.d.s2', 4), `_source`), 'o', 0)", q)
        self.assertIn("PARTITION BY `_source`, `id`", q)   # a key's versions are its member's

    def test_one_history_merge_a_round_from_member_positions(self):
        from lfc_log_silver import history
        kept = {"t__history": ("lsn", '{"p1.d.s1": "9", "p2.d.s2": "8"}')}
        to = {"p1.d.s1": Position("lsn", "12"), "p2.d.s2": Position("lsn", "10")}
        stmts = history.statements(None, {"t": group()}, "`c`.`s`", to, kept=kept)
        self.assertEqual(list(stmts), ["t__history"])
        q = stmts["t__history"]
        self.assertTrue(q.startswith("MERGE INTO `c`.`s`.`t__history` h"))
        self.assertIn("value:source:lsn::BIGINT > try_element_at(map('p1.d.s1.t', 9, 'p2.d.s2.t', 8), destination)", q)
        self.assertIn("value:source:lsn::BIGINT <= try_element_at(map('p1.d.s1.t', 12, 'p2.d.s2.t', 10), destination)",
                      q)
        self.assertEqual(silver._at(to), ("lsn", '{"p1.d.s1": "12", "p2.d.s2": "10"}'))   # saved: one row

    def test_a_replay_window_is_each_members_own(self):
        from lfc_change_source.group_log import shifted
        self.assertEqual(shifted({"a": Position("ts_ns", "100"), "b": None}, -10), {"a": Position("ts_ns", "90"), "b": None})

    def test_a_group_is_changed_when_one_member_has_an_event_past_its_own_position(self):   # S7
        t = replace(group(), only_changed=True)
        to = {"p1.d.s1": Position("lsn", "12"), "p2.d.s2": Position("lsn", "10")}
        kept = {"t": ("lsn", '{"p1.d.s1": "9", "p2.d.s2": "8"}')}
        self.assertEqual(silver.changed(types.SimpleNamespace(sql=lambda q: self.fail(q)), {"t": t}, "`c`.`s`", to,
                                        kept={}), ["t"])   # never built: changed, nothing read
        for newest, want in (([("p2.d.s2.t", 9)], ["t"]), ([("p1.d.s1.t", 9)], []), ([], [])):
            seen = []   # p2's 9 is past its 8; p1's 9 is its kept position
            self.assertEqual(silver.changed(session(seen, newest=newest), {"t": t}, "`c`.`s`", to, kept=kept), want)
            self.assertEqual(len(seen), 1)   # one grouped query, each member from its own position up to its own to
            self.assertIn("try_element_at(map('p1.d.s1', 9, 'p2.d.s2', 8), substring_index(destination, '.', 3))",
                          seen[0])
            self.assertIn("try_element_at(map('p1.d.s1', 12, 'p2.d.s2', 10)", seen[0])
            self.assertTrue(seen[0].endswith("GROUP BY destination"))
        one = {"t": ("lsn", '{"p1.d.s1": "9", "p2.d.s2": null}')}   # a member with no position: changed
        self.assertEqual(silver.changed(session([]), {"t": t}, "`c`.`s`", to, kept=one), ["t"])

    def test_one_query_a_log_reads_every_target_from_its_members_earliest_position(self):
        from lfc_change_source.cdc_log import CdcLog
        u = silver.Table(CdcLog("u", LOG, "u", "db.s.u", ["id"], {"id": "INT"}, seq="lsn"), "merge", only_changed=True)
        seen = []
        kept = {"a": ("lsn", '{"p1.d.s1": "9", "p2.d.s2": "8"}'), "b": ("lsn", '{"p1.d.s1": "7", "p2.d.s2": "8"}'),
                "u": ("lsn", "5")}
        got = silver.idle(session(seen, newest=[("p1.d.s1.t", 8)]), {"a": [group().src], "b": [group().src],
                                                                   "u": [u.src]}, Position("lsn", "12"), kept)
        self.assertEqual(got, {"a", "u"})   # b: p1's 8 is past its 7; a: not past its 9; u: nothing
        self.assertEqual(len(seen), 2)      # the log's table groups, then its single table
        self.assertIn("map('p1.d.s1', 7, 'p2.d.s2', 8)", seen[0])   # p1 from the earlier of 9 and 7

    def test_a_moved_table_kept_before_its_cut_is_never_idle(self):   # its old log isn't read here
        from lfc_change_source.cdc_log import CdcLog
        from lfc_change_source.moved import Moved
        old, new = (CdcLog("pg1", fq, "t", "pg1.s.t", ["id"], {"id": "INT"}, seq="lsn") for fq in ("`o`", "`n`"))
        m = Moved(old, new, Position("lsn", "40"))
        no_query = types.SimpleNamespace(sql=lambda q: self.fail(q))
        self.assertEqual(silver.idle(no_query, {"t": [m]}, Position("lsn", "50"), {"t": ("lsn", "40")}), set())
        self.assertEqual(silver.idle(session([]), {"t": [m]}, Position("lsn", "50"), {"t": ("lsn", "45")}), {"t"})
        from lfc_change_source.by_row import ByRow   # review: through a wrapper too
        kless = [CdcLog("pg1", fq, "t", "pg1.s.t", [], {"id": "INT"}, seq="lsn") for fq in ("`o`", "`n`")]
        wrapped = ByRow(Moved(*kless, Position("lsn", "40")))
        self.assertEqual(silver.idle(no_query, {"t": [wrapped]}, Position("lsn", "50"), {"t": ("lsn", "40")}), set())

    def test_a_table_with_foreign_key_actions_is_never_idle(self):   # review: its parents' deletes change it
        from lfc_change_source.cdc_log import CdcLog
        from lfc_log_silver import fk
        child = CdcLog("pg1", LOG, "c", "pg1.s.c", ["id"], {"id": "INT", "p": "INT"}, seq="lsn")
        parent = CdcLog("pg1", LOG, "p", "pg1.s.p", ["id"], {"id": "INT"}, seq="lsn")
        got = fk.with_actions({"c": child, "p": parent},
                              {"c": [{"cols": ["p"], "parent": "p", "parent_cols": ["id"], "on_delete": "CASCADE"}]})
        no_query = types.SimpleNamespace(sql=lambda q: self.fail(q))
        self.assertEqual(silver.idle(no_query, {"c__history": [got["c"]]}, Position("lsn", "50"),
                                     {"c__history": ("lsn", "45")}), set())

    def test_a_round_with_one_changed_member_merges_only_its_group(self):   # S7's check: two MERGEs, none for idle
        from lfc_change_source.cdc_log import CdcLog
        from lfc_change_source.group_log import GroupLog

        def grp(name, cell):
            g = GroupLog.of({m: CdcLog(m, LOG, name, f"{m}.{name}", ["id"], {"id": "INT", "v": "STRING"}, seq="lsn")
                             for m in ("p1.d.s1", "p2.d.s2")})
            return silver.Table(g, "shared", group=cell, history=True)
        tables = {"t": grp("t", "0"), "u": grp("u", "1")}
        at = '{"p1.d.s1": "9", "p2.d.s2": "8"}'
        kept = [(n, "lsn", at, None) for n in ("_latest_merged_0", "_latest_merged_1", "t__history", "u__history")]
        kept += [(n, "lsn", "", None) for n in ("t", "u")]
        seen = []

        def sql(q):
            seen.append(q)
            if q.startswith("SELECT target"):
                rows = kept
            elif q.startswith("SELECT destination, max("):   # only p2's t has an event past its position
                rows = [("p2.d.s2.t", 10)]
            elif "information_schema" in q:
                rows = [("_log_silver", "snapshot_table", "string", "MANAGED")]
            elif q.startswith("SELECT count(*)"):
                rows = [(0,)]
            elif q.startswith("DESCRIBE"):
                rows = [("destination",), ("k",), ("data",), ("deleted",)]
            else:
                rows = [types.SimpleNamespace(asDict=lambda: {"num_affected_rows": 1})]
            return types.SimpleNamespace(collect=lambda: rows)
        to = {"p1.d.s1": Position("lsn", "12"), "p2.d.s2": Position("lsn", "10")}
        got = silver_round.run(types.SimpleNamespace(sql=sql), tables, "`c`.`s`", to, threads=1)
        merges = sorted(q.split()[2] for q in seen if q.startswith("MERGE INTO") and "_log_silver" not in q
                        and "schema_drift" not in q)
        self.assertEqual(merges, ["`c`.`s`.`_latest_merged_0`", "`c`.`s`.`t__history`"])
        self.assertEqual(sum(q.startswith("SELECT destination, max(") for q in seen), 1)   # one check for all four
        self.assertFalse([q for q in seen if "_latest_merged_1" in q and not q.startswith("UPDATE")])   # no DESCRIBE
        # or key check for the idle cell
        save = next(q for q in seen if q.startswith("MERGE INTO `c`.`s`._log_silver"))
        self.assertNotIn("u__history", save)   # an idle one isn't written: its last write's rows and time stay
        moved = [q for q in seen if q.startswith("UPDATE `c`.`s`._log_silver")]   # its position moves to `to`
        self.assertEqual(moved, ["UPDATE `c`.`s`._log_silver SET kind = 'lsn', position = '{\"p1.d.s1\": \"12\", "
                                 "\"p2.d.s2\": \"10\"}' WHERE target IN ('_latest_merged_1', 'u__history')"])
        self.assertEqual((got["shared"]["done"], got["history"]["done"]), (1, 1))

    def test_a_checkpoint_is_the_groups_one_table_each_member_at_its_own(self):   # S6
        from lfc_change_source import land
        seen = []
        to = {"p1.d.s1": Position("lsn", "12"), "p2.d.s2": Position("lsn", "9")}
        got = silver.checkpoint(session(seen), {"t": group()}, "`c`.`s`", to, "`c`.`s`")["t"]
        self.assertIn("CREATE OR REPLACE TABLE `c`.`s`.`t__ck` DEEP CLONE `c`.`s`.`t`", seen)
        self.assertEqual(got["snapshot_table"], {"p1.d.s1": "`c`.`s`.`t__ck`", "p2.d.s2": "`c`.`s`.`t__ck`"})
        self.assertEqual((got["kind"], got["position"]), ("lsn", '{"p1.d.s1": "12", "p2.d.s2": "9"}'))
        t = replace(group(), snapshot_table=got["snapshot_table"], position=to)   # one read, each member's own rows
        self.assertEqual(t.snapshot_sql, "SELECT `_source`, `id`, `v` FROM `c`.`s`.`t__ck` WHERE `_source` IN "
                                         "('p1.d.s1', 'p2.d.s2')")

        seen.clear()
        land.trim(session(seen), LOG, {"p1.d.s1.t": "12", "p2.d.s2.t": "9"}, "lsn", None)   # one DELETE
        self.assertEqual(len(seen), 1)
        self.assertIn("try_element_at(map('p1.d.s1.t', 12, 'p2.d.s2.t', 9), destination)", seen[0])

    def test_a_shared_snapshot_is_read_once_beside_a_members_own(self):
        snap = {"p1.d.s1": "`c`.`snap`.`t`", "p2.d.s2": "`c`.`snap`.`t`", "p3.d.s3": "`c`.`s_snap3`.`t`"}
        sql = replace(group(), snapshot_table=snap).snapshot_sql
        self.assertEqual(sql.count("FROM `c`.`snap`.`t`"), 1)
        self.assertIn("WHERE `_source` IN ('p1.d.s1', 'p2.d.s2')", sql)
        self.assertIn("SELECT 'p3.d.s3' AS `_source`", sql)   # its own table: no WHERE
        self.assertNotIn("s_snap3`.`t` WHERE", sql)

    def test_one_member_on_a_shared_snapshot_still_reads_its_own_rows(self):
        t = replace(group(), snapshot_table={"p1.d.s1": "`c`.`snap`.`t`", "p2.d.s2": "`c`.`s_snap2`.`t`"},
                    snapshot_columns={"p1.d.s1": ("_source", "id", "v"), "p2.d.s2": ("id", "v")})
        self.assertIn("FROM `c`.`snap`.`t` WHERE `_source` = 'p1.d.s1'", t.snapshot_sql)   # a _source column: shared
        self.assertNotIn("s_snap2`.`t` WHERE", t.snapshot_sql)

    def _group_upkeep(self, rows, events, keys):
        """flowthrough.upkeep over group(): its numbers from since() (both members' snapshot tables, events after each
        member's own position); checkpoint() caught. (result, queries, checkpoint()'s names)."""
        from unittest import mock

        from lfc_log_silver import flowthrough
        prev = {"t": ({"silver": "merge", "snapshot_table": group().snapshot_table}, 0, 0.0)}
        extra = {"t": {"position": group().position}}
        seen, cked = [], []

        def sql(q):
            seen.append(q)
            if q.startswith("SELECT (SELECT count(*) FROM `c`.`snap1`.`t`) + (SELECT count(*) FROM `c`.`snap2`.`t`)"):
                got = [(rows,)]
            elif q.startswith("SELECT count(*), count(DISTINCT destination, to_json(key))"):
                got = [(events, keys)]
            else:
                got = []
            return types.SimpleNamespace(collect=lambda: got)

        def checkpoint(session, schema, sources, to, into, names, **kw):
            cked.extend(names)
            return {"tables": len(names), "seconds": 0.0, "trimmed": 0}
        to = {"p1.d.s1": Position("lsn", "12"), "p2.d.s2": Position("lsn", "9")}
        with mock.patch.object(flowthrough, "load", lambda s, sch: prev), \
                mock.patch.object(flowthrough, "checkpoint", checkpoint):
            got = flowthrough.upkeep(types.SimpleNamespace(sql=sql), "`c`.`s`", {"t": group().src},
                                     routing.Policy(shared_log=LOG), to, "`c`.`s`", threads=1, extra=extra)
        return got, seen, cked

    def test_a_groups_upkeep_is_due_checked_by_its_members(self):
        got, seen, cked = self._group_upkeep(1_000_000, 500_000, 1_000)   # 500 events a key: a compaction
        self.assertEqual((list(got["compact"]), got["checkpoint"], got["skipped"], cked), (["t"], {}, {}, []))
        stats = next(q for q in seen if q.startswith("SELECT count(*), count(DISTINCT"))
        self.assertIn("destination IN ('p1.d.s1.t', 'p2.d.s2.t')", stats)   # each member after its own position
        self.assertIn("map('p1.d.s1.t', 5, 'p2.d.s2.t', 4)", stats)
        compact, = [q for q in seen if q.startswith(f"MERGE INTO {LOG} t")]   # one MERGE, each member up to its own
        self.assertIn("<= try_element_at(map('p1.d.s1.t', 12, 'p2.d.s2.t', 9), destination) GROUP BY", compact)

    def test_a_group_due_a_checkpoint_is_checkpointed(self):
        got, _, cked = self._group_upkeep(1_000_000, 900_000, 800_000)      # 80% of its rows changed
        self.assertEqual((list(got["checkpoint"]), got["compact"], cked), (["t"], {}, ["t"]))
        self.assertIn("of 1,000,000 rows", got["checkpoint"]["t"])          # both members' snapshot rows


class TableGroupShared(unittest.TestCase):
    """A table group in the shared cell: one typed view a table group, one MERGE a round for every member."""

    def test_one_view_a_table_group_with_its_source(self):
        t = replace(group(), method="shared", group="0")
        q = silver.shared_view_sql(t, "`c`.`s`", "`c`.`s`.`t`")
        self.assertIn("CASE destination WHEN 'p1.d.s1.t' THEN 'p1.d.s1' WHEN 'p2.d.s2.t' THEN 'p2.d.s2' END AS `_source`",
                      q)
        self.assertIn("WHERE destination IN ('p1.d.s1.t', 'p2.d.s2.t')", q)
        self.assertEqual(q.count("NOT EXISTS"), 2)   # each member's snapshot rows its own
        self.assertNotIn("data:`_source`", q)

    def test_a_shared_snapshot_is_one_branch_whatever_the_members(self):
        shared = "`c`.`snap`.`t`"
        t = replace(group(), method="shared", group="0", snapshot_table={"p1.d.s1": shared, "p2.d.s2": shared})
        q = silver.shared_view_sql(t, "`c`.`s`", "`c`.`s`.`t`")
        self.assertEqual(q.count("NOT EXISTS"), 1)   # one anti join for every member, not one a member
        self.assertIn(f"SELECT `_source`, `id`, `v` FROM {shared} WHERE `_source` IN ('p1.d.s1', 'p2.d.s2')", q)
        self.assertIn("WHERE x.destination = concat(s.`_source`, '.t') AND ", q)
        odd = silver._member_match([("a.t", "p1"), ("b.t", "p2")], "_source")   # destinations not <_source>.t
        self.assertEqual(odd, "x.destination IN ('a.t', 'b.t') AND CASE x.destination WHEN 'a.t' THEN 'p1' "
                              "WHEN 'b.t' THEN 'p2' END = s.`_source`")

    def test_a_round_is_one_merge_and_no_view(self):
        seen = []
        t = replace(group(), method="shared", group="0")
        kept = silver.snapshot_text(t.snapshot_table)

        def sql(q):
            seen.append(q)
            if q.startswith("SELECT target"):
                rows = [("_latest_merged_0", "lsn", '{"p1.d.s1": "9", "p2.d.s2": "8"}', None), ("t", "lsn", "", kept)]
            elif q.startswith("SELECT destination, max("):   # p1's newest event, past its kept 9
                rows = [("p1.d.s1.t", 11)]
            elif q.startswith("SELECT count(*)"):
                rows = [(0,)]
            elif q.startswith("DESCRIBE"):
                rows = [("destination",), ("k",), ("data",), ("deleted",)]
            else:
                rows = [types.SimpleNamespace(asDict=lambda: {"num_affected_rows": 1})]
            return types.SimpleNamespace(collect=lambda: rows)
        to = {"p1.d.s1": Position("lsn", "12"), "p2.d.s2": Position("lsn", "10")}
        silver.apply_shared(types.SimpleNamespace(sql=sql), {"t": t}, "`c`.`s`", to, threads=1)
        merges = [q for q in seen if q.startswith("MERGE INTO `c`.`s`.`_latest_merged_0`")]
        self.assertEqual(len(merges), 1)
        m = "substring_index(destination, '.', 3)"   # the member: p1.d.s1 of p1.d.s1.t
        lo, hi = f"try_element_at(map('p1.d.s1', 9, 'p2.d.s2', 8), {m})", f"try_element_at(map('p1.d.s1', 12, 'p2.d.s2', 10), {m})"
        self.assertIn(f"WHERE {m} IN ('p1.d.s1', 'p2.d.s2') AND substring_index(destination, '.', -1) IN ('t') AND "
                      "destination BETWEEN 'p1.d.s1.t' AND 'p2.d.s2.t' AND "
                      f"({lo} IS NULL OR value:source:lsn::BIGINT > {lo}) AND "
                      f"({hi} IS NULL OR value:source:lsn::BIGINT <= {hi})", merges[0])   # the snapshots (5, 4): behind
        self.assertFalse([q for q in seen if "CREATE OR REPLACE VIEW" in q])
        save = next(q for q in seen if q.startswith("MERGE INTO `c`.`s`._log_silver"))
        self.assertIn("""'{"p1.d.s1": "12", "p2.d.s2": "10"}'""", save)


class SharedGroupRead(unittest.TestCase):
    """shared_changes_sql over table groups: SQL by member, not by destination."""
    SEQ = "value:source:lsn::BIGINT"

    def groups(self, members=("p1.d.s1", "p2.d.s2"), tables=("t", "u"), dest=lambda m, t: f"{m}.{t}"):
        from lfc_change_source.cdc_log import CdcLog
        from lfc_change_source.group_log import GroupLog
        return [GroupLog.of({m: CdcLog(m, LOG, t, dest(m, t), ["id"], {"id": "INT"}, seq="lsn") for m in members})
                for t in tables]

    def test_a_snapshot_ahead_of_its_member_keeps_its_floor(self):
        after = {"p1.d.s1": Position("lsn", "9"), "p2.d.s2": None}
        floors = {"p1.d.s1.t": Position("lsn", "5"), "p2.d.s2.u": Position("lsn", "7")}   # p1's behind, p2's ahead
        q = silver.shared_changes_sql(self.groups(), after, {"p1.d.s1": Position("lsn", "12"), "p2.d.s2": None}, floors)
        self.assertIn("greatest(try_element_at(map('p1.d.s1', 9, 'p2.d.s2', NULL), substring_index(destination, '.', 3)),"
                      " try_element_at(map('p2.d.s2.u', 7), destination))", q)
        self.assertNotIn("'p1.d.s1.t', 5", q)

    def test_a_first_round_s_floors_map_by_member_when_its_tables_agree(self):
        m = "substring_index(destination, '.', 3)"
        floors = {"p1.d.s1.t": Position("lsn", "5"), "p1.d.s1.u": Position("lsn", "5"),   # one snapshot position
                  "p2.d.s2.t": Position("lsn", "7"), "p2.d.s2.u": Position("lsn", "8")}   # its tables apart
        q = silver.shared_changes_sql(self.groups(), {"p1.d.s1": None, "p2.d.s2": None},
                                      {"p1.d.s1": Position("lsn", "12"), "p2.d.s2": Position("lsn", "12")}, floors)
        self.assertIn(f"greatest(NULL, try_element_at(map('p1.d.s1', 5), {m}), "
                      "try_element_at(map('p2.d.s2.t', 7, 'p2.d.s2.u', 8), destination))", q)

    def test_a_first_round_s_floors_grow_with_members_not_tables_times_members(self):
        def size(k):
            ms = tuple(f"p{i}.d.s" for i in range(k))
            ts = tuple(f"t{j}" for j in range(30))
            floors = {f"{x}.{t}": Position("lsn", "3") for x in ms for t in ts}
            to = {x: Position("lsn", "9") for x in ms}
            return len(silver.shared_changes_sql(self.groups(ms, ts), {x: None for x in ms}, to, floors))
        self.assertLess(size(40) - size(20), 20 * 120)

    def test_sql_grows_with_members_not_tables_times_members(self):
        def size(k):
            ms = tuple(f"p{i}.d.s" for i in range(k))
            at = {m: Position("lsn", str(i)) for i, m in enumerate(ms)}
            return len(silver.shared_changes_sql(self.groups(ms, tuple(f"t{j}" for j in range(30))), at, at))
        self.assertLess(size(40) - size(20), 20 * 120)   # about a name and two positions a member added

    def test_a_member_lacking_a_table_names_every_destination(self):
        gs = self.groups()[:1] + self.groups(("p1.d.s1",), ("u",))   # p2 has no u here
        at = {"p1.d.s1": Position("lsn", "1"), "p2.d.s2": Position("lsn", "2")}
        q = silver.shared_changes_sql(gs, at, at)
        self.assertIn("WHERE destination IN ('p1.d.s1.t', 'p2.d.s2.t', 'p1.d.s1.u')", q)   # not p2.d.s2.u
        self.assertIn("substring_index(destination, '.', 3)", q)

    def test_destinations_named_otherwise_map_by_destination(self):
        gs = self.groups(dest=lambda m, t: f"x.{m}.{t}")
        at = {"p1.d.s1": Position("lsn", "1"), "p2.d.s2": Position("lsn", "2")}
        q = silver.shared_changes_sql(gs, at, at, {"x.p2.d.s2.u": Position("lsn", "5")})
        self.assertIn("try_element_at(map('x.p1.d.s1.t', 1, 'x.p2.d.s2.t', 2, 'x.p1.d.s1.u', 1, 'x.p2.d.s2.u', 5), "
                      "destination)", q)   # each destination's later of its member's and its floor


class SixCells(unittest.TestCase):
    def test_every_cell_reads_the_snapshot_and_the_changes(self):
        at = Position("gateway_cursor", "04")
        for in_place in (False, True):
            t = silver.Table(src(), "merge", snapshot_table=SNAP if in_place else None, position=at if in_place else None)
            for method in silver.METHODS:
                t.method = method
                where = "in place" if in_place else "in log"
                if method == "auto_cdc":
                    item = silver.auto_cdc_tables({"t": t})[0][0]
                    self.assertEqual("snapshot" in item, in_place, where)          # a flow streams it
                    if in_place:
                        self.assertEqual((item["snapshot"]["table"], item["snapshot"]["columns"]), (SNAP, ["id", "v"]))
                    self.assertIn("value:data.`C2`::STRING AS `v`", item["exprs"])  # and the flow reads the log
                    continue
                q = (silver.view_sql if method == "view" else silver.build_sql)(t, "`c`.`s`.`t`")
                self.assertIn("FROM `c`.`x`.`cdc_log` WHERE destination = 'db.s.t'", q, (method, where))   # changes
                if in_place:
                    self.assertIn(f"FROM {SNAP}", q, method)                                             # snapshot
                    self.assertIn("value:cursor.sequence::STRING > '04'", q, method)                     # after it
                else:
                    self.assertNotIn(SNAP, q, method)   # the snapshot rows are the log's read events

    def test_from_route(self):
        p = routing.Policy(LOG, chosen={"a": "big_slow", "b": "small_slow"})
        routes = routing.plan({"a": (0, 0), "b": (0, 0)}, p)
        t = silver.from_route(src(), routes["a"])
        self.assertEqual((t.method, t.only_changed), ("merge", True))
        self.assertEqual((silver.from_route(src(), routes["b"]).method, silver.from_route(src(), routes["b"]).group),
                         ("shared", "0"))


class Shared(unittest.TestCase):
    def test_each_member_from_its_own_snapshot(self):   # a log's older history (gaps: deletes never landed) left out
        a, b, c = src("a"), src("b"), src("c")
        q = silver.shared_changes_sql([a, b, c], None, Position("gateway_cursor", "09"),
                                      {a.destination: Position("gateway_cursor", "03"),
                                       b.destination: Position("gateway_cursor", "05")})
        self.assertIn("(destination = 'db.s.a' AND value:cursor.sequence::STRING > '03'", q)
        self.assertIn("OR (destination = 'db.s.b' AND value:cursor.sequence::STRING > '05')", q)
        self.assertIn("OR destination IN ('db.s.c'))", q)                    # no snapshot: from the log's start
        self.assertEqual(silver.shared_changes_sql([a], None, None, {}), silver.shared_changes_sql([a], None, None))

    def test_one_scan_one_merge_a_group_and_typed_views(self):
        tables = {n: silver.Table(src(n), "shared", group="0") for n in "ab"}
        q = silver.shared_changes_sql([t.src for t in tables.values()], Position("gateway_cursor", "05"),
                                      Position("gateway_cursor", "09"))
        self.assertEqual(q.count("FROM `c`.`x`.`cdc_log`"), 1)                               # one scan
        self.assertIn("SELECT destination, key::STRING AS k, value:data AS data", q)        # nothing a table
        self.assertNotIn("CASE destination", q)
        self.assertIn("value:cursor.sequence::STRING > '05'", q)
        v = silver.shared_view_sql(tables["a"], "`c`.`s`", "`c`.`s`.`a`")
        self.assertIn("data:`C1`::INT AS `id`, data:`C2`::STRING AS `v` FROM `c`.`s`.`_latest_merged_0` "
                      "WHERE destination = 'db.s.a' AND NOT coalesce(deleted, false)", v)     # typed as the source
        self.assertNotIn("UNION ALL", v)                                                     # no snapshot table
        seen = []
        silver_round.run(session(seen), tables, "`c`.`s`", Position("gateway_cursor", "09"), threads=1, first=True)
        self.assertEqual(sum(q.startswith("CREATE OR REPLACE TABLE `c`.`s`.`_latest_merged_0`") for q in seen), 1)
        self.assertEqual(sum(q.startswith("CREATE OR REPLACE VIEW") for q in seen), 2)
        seen.clear()
        got = silver_round.run(session(seen, kept=[("_latest_merged_0", "gateway_cursor", "05")], newest=[("db.s.a", "07")]),
                         tables, "`c`.`s`", Position("gateway_cursor", "12"), threads=1)
        merges = [q for q in seen if q.startswith("MERGE INTO `c`.`s`.`_latest_merged_0`")]
        self.assertEqual((len(merges), got["shared"]["groups"], got["shared"]["done"]), (1, 1, 1))  # one MERGE
        self.assertIn("ON t.destination = c.destination AND t.k = c.k", merges[0])
        self.assertIn("t.deleted = c._op = 'delete'", merges[0])                             # a delete: its marker
        self.assertIn("> '05'", merges[0])

    def test_a_debezium_member_reads_its_after_image(self):
        from lfc_change_source.cdc_log import CdcLog
        d = CdcLog("pg1", LOG, "t", "pg1.public.t", ["id"], {"id": "BIGINT", "total": "DECIMAL(12,2)"}, seq="lsn")
        self.assertEqual(d.row_sql(), "value:after")
        self.assertEqual(d.stored_values(), {"id": "CAST(data:`id` AS BIGINT)", "total": "CAST(data:`total` AS DECIMAL(12,2))"})
        with self.assertRaises(ValueError):                                                  # one transport a group
            silver.shared_changes_sql([src("a"), d], None, None)

    def test_a_group_needs_keys_and_one_log(self):
        keyless = from_gateway("gw", LOG, dict(ENTRY, id="k", keys=[]), "db.s.k")
        with self.assertRaises(ValueError):
            silver.shared_changes_sql([src("a"), keyless], None, None)

    def test_a_member_view_reads_its_snapshot_table_for_keys_the_group_has_not_changed(self):
        t = silver.Table(src("a"), "shared", snapshot_table=SNAP, group="0")
        v = silver.shared_view_sql(t, "`c`.`s`", "`c`.`s`.`a`")
        self.assertIn(f"UNION ALL SELECT CAST(s.`id` AS INT) AS `id`, CAST(s.`v` AS STRING) AS `v` FROM {SNAP} s WHERE NOT EXISTS (SELECT 1 FROM "
                      "`c`.`s`.`_latest_merged_0` x WHERE x.destination = 'db.s.a' AND try_variant_get(parse_json(x.k), '$[0]', 'INT') <=> s.`id`)", v)
        seen = []
        silver_round.run(session(seen), {"a": t}, "`c`.`s`", Position("gateway_cursor", "09"), threads=1, first=True)
        build = next(q for q in seen if q.startswith("CREATE OR REPLACE TABLE `c`.`s`.`_latest_merged_0`"))
        self.assertIn("_op = 'delete' AS deleted", build)                                    # deletes kept as markers
        self.assertNotIn(SNAP, build)                                                        # the snapshot isn't copied


class NewerSnapshot(unittest.TestCase):
    def test_a_new_snapshot_is_a_new_table(self):
        tables = {n: silver.Table(src(n), "merge", snapshot_table=x) for n, x in
                  (("a", "`c`.`s2`.`a`"), ("b", "`c`.`s1`.`b`"), ("c", "`c`.`s1`.`c`"), ("d", "`c`.`s1`.`d`"))}
        kept = {"a": "`c`.`s1`.`a`", "b": "`c`.`s1`.`b`", "c": None}   # d: never built
        self.assertEqual(silver.renewed(tables, kept), ["a", "c"])      # a: a new table; c: built from the log alone


class SchemaChange(unittest.TestCase):
    def test_a_table_whose_columns_differ_from_its_source(self):
        rows = [(n, c, ty, "MANAGED") for n, c, ty in [("same", "id", "int"), ("same", "v", "string"), ("wider", "id", "int"),
                ("wider", "v", "string"), ("retyped", "id", "bigint"), ("retyped", "v", "string")]]
        sess = types.SimpleNamespace(sql=lambda q: types.SimpleNamespace(collect=lambda: rows))
        tables = {n: silver.Table(src(n)) for n in ("same", "retyped", "new")}
        wide = from_gateway("gw", LOG, dict(ENTRY, columns=ENTRY["columns"] + [("w", "INT", "C3")]), "db.s.wider")
        tables["wider"] = silver.Table(wide)
        self.assertEqual(sorted(silver.schema_changed(sess, tables, "`c`.`s`")), ["retyped", "wider"])   # new: not built


class FlowThrough(unittest.TestCase):
    def test_a_busy_table_leaves_its_group_for_a_merge_of_its_own(self):
        import json
        from lfc_log_silver import flowthrough
        policy = routing.Policy(LOG, fast_events_per_s=1)
        sources = {n: lsn(n) for n in "abc"}
        shared = {"class": "small_slow", "snapshot": "log", "log": LOG, "shards": 1, "silver": "shared", "group": "0", "why": ""}
        prev = [(n, json.dumps(shared), 0, 1000.0) for n in "abc"]
        seen = []

        def sql(q):
            seen.append(q)
            rows = (prev if q.startswith("SELECT name, route") else
                    [("db.s.a", 5000)] if q.startswith("SELECT destination, count(*)") else
                    [] if q.startswith(("SELECT target", "SELECT snapshot", "SELECT max(", "DESCRIBE", "SELECT table_name"))
                    or "information_schema" in q else
                    [(0,)] if q.startswith("SELECT count(*)") else
                    [types.SimpleNamespace(asDict=lambda: {"num_affected_rows": 1})])
            return types.SimpleNamespace(collect=lambda: rows)
        got = flowthrough.step(types.SimpleNamespace(sql=sql), "`c`.`s`", sources, Position("lsn", "09"),
                               policy, now=1010.0)        # a: 5,000 events in 10 s; b, c: none
        self.assertEqual(got["routes"], {"merge_round": 1, "shared": 2})
        self.assertEqual([(m["table"], m["from"], m["to"]) for m in got["moves"]], [("a", "shared", "merge_round")])
        self.assertIn("of its group's changes", got["moves"][0]["why"])
        self.assertTrue(any(q.startswith("DELETE FROM `c`.`s`.`_latest_merged_0` WHERE destination = 'db.s.a'") for q in seen))
        self.assertTrue(any("table_type = 'VIEW'" in q and "table_name IN ('a')" in q for q in seen))   # its view looked up, then dropped
        self.assertTrue(any(q.startswith("CREATE OR REPLACE TABLE `c`.`s`.`a`") for q in seen))   # built from the log
        self.assertFalse(any(q.startswith("CREATE OR REPLACE TABLE `c`.`s`.`b`") for q in seen))  # b stays shared

    def test_a_keyless_table_with_before_images_is_kept_by_its_whole_row(self):   # lfc_change_source.by_row
        import json

        from lfc_change_source.cdc_log import CdcLog
        from lfc_log_silver import flowthrough
        k = CdcLog("pg1", LOG, "h", "pg1.s.h", [], {"id": "INT", "v": "STRING"}, seq="lsn", before=True)
        appended = {"class": "small_slow", "snapshot": "log", "log": LOG, "shards": 1, "silver": "shared", "group": "0",
                    "why": "", "method": "append"}   # last round: its inserts appended
        seen = []

        def sql(q):
            seen.append(q)
            rows = ([("h", json.dumps(appended), 0, 1000.0)] if q.startswith("SELECT name, route") else
                    [] if q.startswith(("SELECT target", "SELECT snapshot", "SELECT max(", "DESCRIBE", "SELECT table_name",
                                        "SELECT destination, count(*)", "SELECT destination, max(")) or
                    "information_schema" in q else
                    [(0,)] if q.startswith("SELECT count(*)") else
                    [types.SimpleNamespace(asDict=lambda: {"num_affected_rows": 1})])
            return types.SimpleNamespace(collect=lambda: rows)
        got = flowthrough.step(types.SimpleNamespace(sql=sql), "`c`.`s`", {"h": k}, Position("lsn", "9"),
                               routing.Policy(LOG), now=1010.0)
        self.assertEqual(got["routes"], {"merge_changed": 1})   # a group can't take it: MERGE, idle rounds skipped
        self.assertEqual([(m["table"], m["from"], m["to"]) for m in got["moves"]], [("h", "shared", "merge_changed")])
        build = next(q for q in seen if q.startswith("CREATE OR REPLACE TABLE `c`.`s`.`h`"))
        self.assertIn("value:before", build)                  # an update's or a delete's row before
        self.assertIn("PARTITION BY `id`, `v`", build)        # each row's last change
        self.assertFalse(any(q.startswith("INSERT INTO `c`.`s`.`h`") for q in seen))
        self.assertFalse(any("_latest_merged_" in q for q in seen   # an appended table was never in its route's group
                             if not q.startswith("CREATE TABLE IF NOT EXISTS `c`.`s`._log_silver")))   # its comment
        self.assertFalse(got["auto_cdc_changed"])

    def test_observe_keeps_views_and_recreates_one_when_its_snapshot_is_ready(self):
        from unittest import mock

        from lfc_log_silver import flowthrough
        policy = routing.Policy(LOG, fast_events_per_s=1)
        sources = {n: lsn(n) for n in "ab"}
        state, seen = {}, []

        def sql(q):
            seen.append(q)
            rows = [("db.s.a", 50)] if q.startswith("SELECT destination, count(*)") else []
            return types.SimpleNamespace(collect=lambda: rows)
        sess = types.SimpleNamespace(sql=sql)
        with mock.patch.object(flowthrough, "load", lambda *_: dict(state)), \
                mock.patch.object(flowthrough, "save", lambda _s, _c, routes, got, at: state.update(
                    {n: (r, got.get(n, 0), at) for n, r in routes.items()})):
            got = flowthrough.observe(sess, "`c`.`s`", sources, policy, now=1000.0)
            self.assertEqual(got["views"], ["a", "b"])                                    # views over the log
            self.assertFalse(any(q.startswith("CREATE OR REPLACE TABLE") for q in seen))  # nothing stored
            seen.clear()
            got = flowthrough.observe(sess, "`c`.`s`", sources, policy, ready={"a": SNAP}, now=1010.0)
            self.assertEqual(got["views"], ["a"])                                         # a's snapshot is ready
            self.assertTrue(any(q.startswith("CREATE OR REPLACE VIEW `c`.`s`.`a`") and f"FROM {SNAP}" in q for q in seen))
            self.assertEqual((state["a"][0]["silver"], state["a"][0]["proposed"]["silver"]), ("view", "shared"))
            got = flowthrough.observe(sess, "`c`.`s`", sources, policy, ready={"a": SNAP}, now=1020.0)
            self.assertEqual(got["views"], [])                                            # nothing changed: no DDL
            state["a"] = ({**state["a"][0], "silver": "merge_round", "why": ""}, 50, 1020.0)   # step() pinned a
            got = flowthrough.observe(sess, "`c`.`s`", sources, policy, ready={"a": SNAP, "b": SNAP}, now=1030.0)
            self.assertEqual((got["views"], got["pinned"], state["a"][0]["silver"]), (["b"], 1, "merge_round"))

    def test_step_observes_its_first_rounds_then_pins_the_plan(self):
        from unittest import mock

        from lfc_log_silver import flowthrough
        policy = routing.Policy(LOG, fast_events_per_s=1)
        sources = {"a": lsn("a"), "b": lsn("b"), "k": replace(lsn("k"), keys=[])}   # k: keyless, no before images
        extra = {"a": {"snapshot_table": SNAP, "position": None}, "b": {"snapshot_table": None}}
        state, seen = {}, []

        def sql(q):
            seen.append(q)
            return types.SimpleNamespace(collect=lambda: [])
        sess = types.SimpleNamespace(sql=sql)
        with mock.patch.object(flowthrough, "load", lambda *_: dict(state)), \
                mock.patch.object(flowthrough, "save", lambda _s, _c, routes, got, at: state.update(
                    {n: (r, got.get(n, 0), at) for n, r in routes.items()})):
            for i in (1, 2):
                got = flowthrough.step(sess, "`c`.`s`", sources, None, policy, extra=extra, observe_rounds=2,
                                       now=1000.0 + i)
                self.assertEqual((got["routes"], got["left_out"], got["moves"], got["auto_cdc"]),
                                 ({"view": 2}, ["k"], [], []))
                self.assertEqual({n: r["observed"] for n, (r, _, _) in state.items()}, {"a": i, "b": i})
            self.assertTrue(any(q.startswith("CREATE OR REPLACE VIEW `c`.`s`.`a`") and f"FROM {SNAP}" in q for q in seen))
            self.assertFalse(any(q.startswith("CREATE OR REPLACE TABLE") for q in seen))   # nothing stored
            self.assertFalse(flowthrough.observing(state, sources, 2))                       # round 3: pinned
            self.assertTrue(flowthrough.observing(state, sources, 3))
            pinned = {**state, "a": ({**state["a"][0], "why": ""}, 0, 0.0)}                # step() gave a its route
            self.assertFalse(flowthrough.observing(pinned, sources, 3))                    # none observed after a pin
            self.assertFalse(flowthrough.observing({}, {"k": sources["k"]}, 2))            # nothing keyed to observe
            old = {"a": ({"why": "observing"}, 0, 0.0)}                                   # observed before the count
            self.assertEqual(flowthrough.rounds_observed(old), 1)
            self.assertEqual(flowthrough.rounds_observed({**old, "gone": ({"observed": 5}, 0, 0.0)}, sources), 1)
            with mock.patch.object(flowthrough, "measure", side_effect=LookupError("step's own round")):
                with self.assertRaises(LookupError):
                    flowthrough.step(sess, "`c`.`s`", sources, None, policy, extra=extra, observe_rounds=2)


CLONE = "CREATE OR REPLACE TABLE `c`.`ck`.`m__ck` DEEP CLONE `c`.`s`.`m`"


class Checkpoint(unittest.TestCase):
    def test_a_checkpoint_from_silver_and_the_log_trimmed(self):
        from lfc_change_source import land
        to = Position("gateway_cursor", "09")
        tables = {"m": silver.Table(src("m"), "merge", snapshot_table=SNAP), "v": silver.Table(src("v"), "view")}
        seen = []
        got = silver.checkpoint(session(seen, kept=[("m", "gateway_cursor", "07", SNAP)]), tables, "`c`.`s`", to,
                                "`c`.`ck`", threads=1, stamp="1")
        self.assertEqual(got["m"], {"snapshot_table": "`c`.`ck`.`m__ck`", "kind": "gateway_cursor", "position": "09"})
        self.assertIn(CLONE, seen)   # from silver, into one kept target
        mk = next(q for q in seen if q.startswith("CREATE TABLE `c`.`ck`.`v__ck1`"))
        self.assertIn("FROM `c`.`x`.`cdc_log`", mk)                                 # a view's rows: snapshot + log
        view = next(q for q in seen if q.startswith("CREATE OR REPLACE VIEW `c`.`s`.`v`"))
        self.assertIn("FROM `c`.`ck`.`v__ck1`", view)                               # recreated over the checkpoint
        self.assertIn("value:cursor.sequence::STRING > '09'", view)                 # and only the changes after it
        self.assertFalse(any(q.startswith("CREATE OR REPLACE TABLE `c`.`s`.`m`") for q in seen))   # m: no rebuild
        state = next(q for q in seen if q.startswith("MERGE INTO `c`.`s`._log_silver") and "m__ck" in q)
        self.assertIn("('m', 'gateway_cursor', '09', 0, 0.000, '`c`.`ck`.`m__ck`')", state)   # at `to`
        merge = next(q for q in seen if q.startswith("MERGE INTO `c`.`s`.`m`"))
        self.assertIn("> '07'", merge)                                              # brought up to `to` first
        self.assertLess(seen.index(merge), seen.index(CLONE))
        seen.clear()
        land.trim(session(seen), LOG, ["db.s.m", "db.s.v"], "gateway_cursor", "09")
        self.assertEqual(seen, ["DELETE FROM `c`.`x`.`cdc_log` WHERE destination IN ('db.s.m', 'db.s.v') AND "
                                "operation <> 'resolved' AND value:cursor.sequence::STRING <= '09'"])


    def test_compaction_keeps_each_keys_last_change(self):
        from lfc_change_source import land
        seen = []
        land.compact(session(seen), LOG, ["db.s.h"], "gateway_cursor", "09")
        q, = seen
        self.assertTrue(q.startswith("MERGE INTO `c`.`x`.`cdc_log` t USING (SELECT destination AS d, to_json(key) AS k, "
                                     "max(value:cursor.sequence::STRING) AS m FROM `c`.`x`.`cdc_log` WHERE destination IN "
                                     "('db.s.h') AND operation <> 'resolved' AND key IS NOT NULL AND "
                                     "value:cursor.sequence::STRING <= '09' GROUP BY"))
        self.assertIn("HAVING count(*) > 1", q)                                   # a key changed once: nothing to cut
        self.assertIn("t.value:cursor.sequence::STRING < s.m WHEN MATCHED THEN DELETE", q)   # ties at the last stay
        self.assertEqual(land.compact(session(seen), LOG, [], "gateway_cursor", "09"), 0)

    def test_upkeep_compacts_hot_tables_and_checkpoints_changed_ones(self):
        from lfc_log_silver import flowthrough
        pos = {"kind": "lsn", "position": "05"}
        state = {n: ({"silver": m, "snapshot_table": f"`c`.`snap`.`{n}`", "checkpoint": {
            **pos, "snapshot_table": f"`c`.`snap`.`{n}`"}}, 10, 1000.0) for n, m in
                 (("hot", "view"), ("churn", "merge_changed"), ("quiet", "view"), ("piped", "auto_cdc"),
                  ("staged", "view"), ("moved", "view"), ("held", "view"),
                  ("versions", "merge_changed"))}
        # (rows, events, distinct keys) after the snapshot: hot repeats keys, churn changed most of its rows
        numbers = {"hot": (1_000_000, 500_000, 1_000), "churn": (200_000, 150_000, 150_000),
                   "quiet": (1_000_000, 10, 10), "piped": (1_000_000, 600_000, 600_000), "staged": (1_000_000, 0, 0),
                   "moved": (1_000_000, 500_000, 1_000), "held": (0, 500_000, 500_000),
                   "versions": (200_000, 150_000, 150_000)}
        state["held"][0]["why"] = "observing"                                        # observe() still holds it
        seen = []

        def sql(q):
            seen.append(q)
            if q.startswith("SELECT name, route"):
                rows = [(n, json.dumps(r), e, a) for n, (r, e, a) in state.items()]
            elif q.startswith("SELECT count(*) FROM `c`.`snap`."):
                rows = [(numbers[q.split("`")[-2]][0],)]
            elif q.startswith("SHOW TABLES IN `c`.`s` LIKE '*__history'"):
                rows = [("s", "versions__history", False)]                       # made by another runner
            elif q.startswith("SELECT count(*), count(DISTINCT"):
                n = q.split("destination = 'db.s.")[1].split("'")[0]
                rows = [numbers[n][1:]]
            else:
                rows = []
            return types.SimpleNamespace(collect=lambda: rows)
        sources = {n: lsn(n) for n in state}
        sources["staged"] = types.SimpleNamespace(keys=["id"], fq=LOG, destination="db.s.staged",   # counts no keys
                                                  stats=lambda s, after: Stats(500_000, None, None))
        sources["moved"] = replace(lsn("moved"), fq=f"(SELECT * FROM {LOG} UNION ALL SELECT * FROM `c`.`x`.`own`)")
        got = flowthrough.upkeep(types.SimpleNamespace(sql=sql), "`c`.`s`", sources, routing.Policy(shared_log=LOG),
                                 Position("lsn", "09"), "`c`.`ck`", threads=1)
        self.assertEqual((sorted(got["compact"]), sorted(got["checkpoint"])), (["hot"], ["churn"]))   # piped: streamed
        self.assertEqual(sorted(got["skipped"]), ["moved", "staged"])               # said, not skipped silently
        self.assertIn("several logs", got["skipped"]["moved"])
        compact = [q for q in seen if q.startswith("MERGE INTO `c`.`x`.`cdc_log` t")]
        self.assertEqual(len(compact), 1)
        self.assertIn("('db.s.hot')", compact[0])
        stats = next(q for q in seen if q.startswith("SELECT count(*), count(DISTINCT") and "db.s.hot" in q)
        self.assertIn("value:source:lsn::BIGINT > 5", stats)                       # after its snapshot only (a Debezium log)
        self.assertIn("CREATE OR REPLACE TABLE `c`.`ck`.`churn__ck` DEEP CLONE `c`.`s`.`churn`", seen)
        self.assertTrue(any(q.startswith("DELETE FROM `c`.`x`.`cdc_log` WHERE destination IN ('db.s.churn')")
                            for q in seen))                                         # trimmed after its checkpoint

    def test_a_tables_snapshot_checkpoint_then_caller_then_recorded(self):
        from lfc_log_silver import flowthrough
        ck = {"snapshot_table": "`c`.`ck`.`a__ck2`", "kind": "lsn", "position": "9"}
        prev = {"a": ({"snapshot_table": "`c`.`ck`.`a__ck1`", "checkpoint": ck}, 0, 0.0),
                "b": ({"snapshot_table": "`c`.`snap`.`b`"}, 0, 0.0)}
        got = flowthrough.snapshot_of(prev, "a", {"a": {"snapshot_table": "`c`.`snap`.`a`"}})
        self.assertEqual((got["snapshot_table"], got["position"].value), ("`c`.`ck`.`a__ck2`", "9"))   # one each: no clash
        self.assertEqual(flowthrough.snapshot_of(prev, "b"), {"snapshot_table": "`c`.`snap`.`b`"})   # observe's record
        self.assertEqual(flowthrough.snapshot_of(prev, "c"), {})


class Combine(unittest.TestCase):
    def test_the_snapshot_table_and_the_logs_changes_after_it(self):
        from lfc_change_source.cdc_log import CdcLog
        from lfc_log_silver import combine
        dbz = CdcLog("pg1", "`c`.`x`.`log`", "t", "pg1.public.t", ["id"], {"id": "INT"}, seq="lsn")
        q = combine.current_sql(dbz, "SELECT * FROM `c`.`snap`.`t`", Position("lsn", "7"))
        self.assertIn("FROM (SELECT * FROM `c`.`snap`.`t`)", q)                     # the snapshot table
        self.assertIn("named_struct('v', 7, 'o', 0)", q)                             # at its position
        self.assertIn("value:source:lsn::BIGINT > 7", q)                              # and the changes after it
        self.assertEqual(combine.current_sql(dbz), dbz.snapshot_sql())                # none: the log alone

    def test_a_keyless_table_by_its_whole_row_or_appended(self):   # never a PARTITION BY over no keys
        from lfc_change_source.cdc_log import CdcLog
        from lfc_log_silver import combine
        cols = {"a": "INT", "b": "STRING"}
        with_before = CdcLog("ms1", "`c`.`x`.`log`", "h", "ms1.db.dbo.h", [], cols, seq="lsn", before=True)
        q = combine.current_sql(with_before, "SELECT * FROM `c`.`snap`.`h`", Position("lsn", "7"))
        self.assertNotIn("PARTITION BY )", q)
        self.assertRegex(q, r"PARTITION BY [^)]*`a`")                                   # keyed by its whole row
        appended = CdcLog("ms1", "`c`.`x`.`log`", "h", "ms1.db.dbo.h", [], cols, seq="lsn")
        q = combine.current_sql(appended, "SELECT * FROM `c`.`snap`.`h`", Position("lsn", "7"))
        self.assertNotIn("PARTITION BY", q)
        self.assertIn("FROM (SELECT * FROM `c`.`snap`.`h`) UNION ALL", q)             # the snapshot and its inserts
        self.assertIn("SELECT DISTINCT `a`, `b`, _seq, _event", q)


class Append(unittest.TestCase):
    def test_a_keyless_table_is_its_snapshot_and_its_inserts(self):
        from lfc_change_source.cdc_log import CdcLog
        src = CdcLog("pg1", LOG, "h", "pg1.s.h", [], {"id": "INT", "v": "STRING"}, seq="lsn")
        route = routing.log_for("pg1.s.h", 0, 0.0, routing.Policy(LOG))
        t = silver.from_route(src, route, SNAP, Position("lsn", "5"))
        self.assertEqual(t.method, "append")                                      # keyless: whatever its route
        seen = []
        silver_round.run(session(seen), {"h": t}, "`c`.`s`", Position("lsn", "9"), threads=1, first=True)
        build = next(q for q in seen if q.startswith("CREATE OR REPLACE TABLE `c`.`s`.`h`"))
        self.assertIn(f"FROM {SNAP} UNION ALL", build)                            # its snapshot's rows
        self.assertIn("operation = 'create'", build)                              # then the inserts only
        self.assertIn("value:source:lsn::BIGINT > 5 AND value:source:lsn::BIGINT <= 9", build)
        seen.clear()
        silver_round.run(session(seen, kept=[("h", "lsn", "9", SNAP)]), {"h": t}, "`c`.`s`", Position("lsn", "12"), threads=1)
        ins = next(q for q in seen if q.startswith("INSERT INTO `c`.`s`.`h`"))
        self.assertIn("value:source:lsn::BIGINT > 9 AND value:source:lsn::BIGINT <= 12", ins)   # from its kept position


class Drift(unittest.TestCase):
    def test_a_misfit_is_null_and_recorded_once_a_kind_and_column(self):
        from lfc_change_source.cdc_log import CdcLog
        src = CdcLog("pg1", LOG, "t", "pg1.s.t", ["id"], {"id": "INT", "n": "INT", "d": "STRING"}, seq="lsn",
                     cast="TRY_CAST", defaults={"d": "'x'"})
        cols = src.column_exprs()
        self.assertIn("CAST(key:id AS INT)", cols[0])                               # a key strictly
        self.assertIn("TRY_CAST(value:after:n AS INT)", cols[1])                    # the rest: a misfit is NULL
        self.assertIn("THEN CAST('x' AS STRING)", cols[2])                          # a row lacking d: its default
        d = src.drift_sql(Position("lsn", "5"), Position("lsn", "9"))
        for kind in ("'type', 'col', 'n'", "'missing', 'col', 'n'", "'new'"):
            self.assertIn(kind, d)
        self.assertNotIn("'missing', 'col', 'd'", d)                               # d has a default
        seen = []
        silver_round.run(session(seen, kept=[("t", "lsn", "5")]), {"t": silver.Table(src, "view")}, "`c`.`s`",
                   Position("lsn", "9"), threads=1)
        m = next(q for q in seen if q.startswith("MERGE INTO `c`.`s`.schema_drift"))
        self.assertIn("value:source:lsn::BIGINT > 5", m)                            # from its kept position
        self.assertIn("ON d.tbl = f.tbl AND d._source = f._source AND d.kind = f.kind AND d.col = f.col", m)
        seen = []   # an AUTO CDC table's too: its pipeline applies, this records (from the log's start: no position)
        silver_round.run(session(seen), {"t": silver.Table(src, "auto_cdc")}, "`c`.`s`", Position("lsn", "9"), threads=1)
        m = next(q for q in seen if q.startswith("MERGE INTO `c`.`s`.schema_drift"))
        self.assertNotIn("value:source:lsn::BIGINT > ", m)


class FkActions(unittest.TestCase):
    def test_a_parents_delete_reaches_its_children(self):
        from lfc_change_source.cdc_log import CdcLog
        from lfc_log_silver import fk
        mk = lambda n, k, c: CdcLog("my1", LOG, n, f"my1.s.{n}", k, c, seq="binlog")   # noqa: E731
        srcs = {"o": mk("o", ["oid"], {"oid": "INT"}), "l": mk("l", ["lid"], {"lid": "INT", "oid": "INT"}),
                "n": mk("n", ["nid"], {"nid": "INT", "lid": "INT"}), "c": mk("c", ["cid"], {"cid": "INT", "oid": "INT"})}
        edges = {"l": [{"cols": ["oid"], "parent": "o", "parent_cols": ["oid"], "on_delete": "CASCADE"}],
                 "n": [{"cols": ["lid"], "parent": "l", "parent_cols": ["lid"], "on_delete": "CASCADE"}],
                 "c": [{"cols": ["oid"], "parent": "o", "parent_cols": ["oid"], "on_delete": "SET_NULL"}]}
        got = fk.with_actions(srcs, edges, {"l": (SNAP, Position("binlog", "4"))})
        self.assertIs(got["o"], srcs["o"])                                         # a parent alone: as it was
        lq = got["l"].changes_sql(Position("binlog", "4"), Position("binlog", "9"))
        self.assertIn(f"FROM ({SNAP})", lq)                                         # l's state from its snapshot
        self.assertIn("v.`oid` = d.`oid`", lq)                                      # matched on the foreign key
        self.assertIn("'delete' AS _op", lq)                                        # CASCADE: a delete
        nq = got["n"].changes_sql(None, None)
        self.assertGreater(nq.count("v.`oid` = d.`oid`"), 0)                        # n's parent l carries o's deletes: a chain
        cq = got["c"].changes_sql(None, None)
        self.assertIn("CAST(NULL AS INT) AS `oid`", cq)                             # SET NULL: the key NULL
        self.assertEqual(got["c"].keys, ["cid"])                                    # everything else the source's


class History(unittest.TestCase):
    def test_every_version_from_the_snapshot_then_one_merge_a_round(self):
        from lfc_change_source.cdc_log import CdcLog
        from lfc_log_silver import history
        src = CdcLog("pg1", LOG, "t", "pg1.s.t", ["id"], {"id": "INT", "v": "STRING"}, seq="lsn")
        route = routing.log_for("pg1.s.t", 0, 0.0, routing.Policy(LOG, history="all"))
        t = silver.from_route(src, route, SNAP, Position("lsn", "0"))
        self.assertTrue(t.history)
        seen = []
        got = silver_round.run(session(seen), {"t": t}, "`c`.`s`", Position("lsn", "9"), threads=1, first=True)
        self.assertEqual(got["history"]["done"], 1)
        b = next(q for q in seen if q.startswith("CREATE OR REPLACE TABLE `c`.`s`.`t__history`"))
        self.assertIn("p AS __START_AT, e AS __END_AT", b)
        self.assertIn(f"named_struct('v', 0, 'o', 0) AS _seq FROM {SNAP}", b)       # the snapshot's rows at its position
        self.assertIn("LEAD(p) OVER (PARTITION BY `id` ORDER BY p, ver)", b)       # ended at the key's next point
        m = history.merge_sql(t, "`c`.`s`.`t__history`", Position("lsn", "9"), Position("lsn", "12"))
        self.assertIn("WHERE h.__END_AT IS NULL", m)                                # with the key's open version
        self.assertIn("value:source:lsn::BIGINT > 9", m)                            # and the new changes
        self.assertIn("WHEN MATCHED AND NOT (h.__END_AT <=> s.e) THEN UPDATE SET h.__END_AT = s.e", m)
        self.assertFalse(silver.from_route(CdcLog("pg1", LOG, "h", "pg1.s.h", [], {"x": "INT"}, seq="lsn"), route).history)


class Merge(unittest.TestCase):
    def test_merge_sql(self):
        m = silver.merge_sql(src(), "`c`.`silver`.`t`", Position("gateway_cursor", "05"),
                             Position("gateway_cursor", "09"))
        self.assertIn("ON t.`id` <=> c.`id`", m)
        self.assertLess(m.index("THEN DELETE"), m.index("THEN UPDATE SET t.`v` = c.`v`"))
        self.assertIn("WHEN NOT MATCHED AND c._op <> 'delete' THEN INSERT (`id`, `v`) VALUES (c.`id`, c.`v`)", m)
        self.assertIn("value:cursor.sequence::STRING > '05'", m)
        self.assertIn("value:cursor.sequence::STRING <= '09'", m)

    def test_apply_from_each_kept_position_and_only_changed(self):
        seen = []
        s = session(seen, kept=[("a", "gateway_cursor", "03"), ("b", "gateway_cursor", "05"),
                                ("c", "gateway_cursor", "05")], newest=[("db.s.b", "07")])
        tables = {"a": silver.Table(src("a")), "b": silver.Table(src("b"), only_changed=True),
                  "c": silver.Table(src("c"), only_changed=True)}
        done = silver.apply(s, tables, "`c`.`silver`", Position("gateway_cursor", "09"), threads=1)
        self.assertEqual(sorted(done), ["a", "b"])                              # c: nothing past 05
        merge_a = next(q for q in seen if q.startswith("MERGE INTO `c`.`silver`.`a`"))
        self.assertIn("> '03'", merge_a)
        self.assertIn("MERGE INTO `c`.`silver`._log_silver", seen[-1])          # the new positions, one statement


class Round(unittest.TestCase):
    def test_first_round_then_a_round(self):
        tables = {"v": silver.Table(src("v"), "view"), "m": silver.Table(src("m")),
                  "q": silver.Table(src("q"), "auto_cdc")}
        seen = []
        got = silver_round.run(session(seen), tables, "`c`.`silver`", Position("gateway_cursor", "09"), threads=1, first=True)
        self.assertEqual({m: (v["tables"], v["done"]) for m, v in got.items()},
                         {"shared": (0, 0), "view": (1, 1), "merge": (1, 1), "auto_cdc": (1, 0), "append": (0, 0), "history": (0, 0)})
        self.assertTrue(any(q.startswith("CREATE OR REPLACE VIEW `c`.`silver`.`v`") for q in seen))
        self.assertTrue(any(q.startswith("CREATE OR REPLACE TABLE `c`.`silver`.`m`") for q in seen))
        seen.clear()
        got = silver_round.run(session(seen, kept=[("m", "gateway_cursor", "05")]), tables, "`c`.`silver`",
                         Position("gateway_cursor", "12"), threads=1)
        self.assertEqual(got["view"]["done"], 0)                                 # views: no work a round
        self.assertTrue(any(q.startswith("MERGE INTO `c`.`silver`.`m`") for q in seen))
        with self.assertRaises(ValueError):
            silver_round.run(session([]), {"x": silver.Table(src(), "merge_round")}, "`c`.`s`", Position("gateway_cursor", "1"))

    def test_auto_cdc_lists(self):
        tables = {n: silver.Table(src(n), "auto_cdc") for n in "abc"}
        lists = silver.auto_cdc_tables(tables, per_pipeline=2)
        self.assertEqual([len(x) for x in lists], [2, 1])
        self.assertEqual(lists[0][0]["seq"], "value:cursor.sequence::STRING")
        self.assertEqual(lists[0][0]["seq_type"], "STRING")   # the snapshot flow's position takes this type
        self.assertEqual(lists[0][0]["logs"], [tables["a"].src.fq])
        self.assertNotIn("history", lists[0][0])

    def test_auto_cdc_history_logs_and_refresh(self):
        from dataclasses import replace
        a = silver.Table(replace(src("a"), replays_ns=600 * 10**9), "auto_cdc", history=True)
        item = silver.auto_cdc_tables({"a": a})[0][0]
        self.assertEqual((item["history"], item["replays_s"]), ("a__history", 600))
        moved = silver.Table(replace(a.src, fq="`c`.`x`.`cdc_log_a`"), "auto_cdc", history=True)
        new = silver.auto_cdc_tables({"a": moved, "b": silver.Table(src("b"), "auto_cdc")})
        self.assertEqual(new[0][0]["logs"], ["`c`.`x`.`cdc_log_a`"])
        self.assertEqual(silver.auto_cdc_refresh([[item]], new), ["a", "a__history"])   # b: new, built at once
        self.assertEqual(silver.auto_cdc_refresh(new, new), [])

    def test_auto_cdc_a_table_group_is_one_entry_keyed_by_source(self):   # n:1: one pipeline table, every member
        from dataclasses import replace
        g = group()
        shared = replace(g, method="auto_cdc", history=False,
                         snapshot_table={m: "`c`.`snaps`.`t`" for m in g.src.members},
                         snapshot_columns={m: ("_source", "id", "v") for m in g.src.members})
        item = silver.auto_cdc_tables({"t": shared})[0][0]
        self.assertEqual(item["destinations"], ["p1.d.s1.t", "p2.d.s2.t"])
        self.assertNotIn("destination", item)
        self.assertEqual(item["keys"], ["_source", "id"])
        self.assertTrue(item["exprs"][0].endswith("AS `_source`"))
        snap = item["snapshot"]
        self.assertEqual(snap["table"], "`c`.`snaps`.`t`")
        self.assertEqual(snap["where"], "`_source` IN ('p1.d.s1', 'p2.d.s2')")   # the members' rows of the shared table
        self.assertEqual(snap["position_sql"], "try_element_at(map('p1.d.s1', 5, 'p2.d.s2', 4), `_source`)")
        self.assertEqual(snap["exprs"][0], "CAST(`_source` AS STRING) AS `_source`")
        with self.assertRaises(ValueError):   # each member its own snapshot table: one flow a member, refused
            silver.auto_cdc_tables({"t": replace(g, method="auto_cdc", history=False)})

    def test_auto_cdc_moved_reads_each_log_on_its_side_of_the_cut(self):   # review: no overlap read twice
        from lfc_change_source.cdc_log import CdcLog
        from lfc_change_source.moved import Moved
        old, new = (CdcLog("pg1", fq, "t", "pg1.s.t", ["id"], {"id": "INT"}, seq="lsn") for fq in ("`o`", "`n`"))
        logs = silver.auto_cdc_tables({"t": silver.Table(Moved(old, new, Position("lsn", "40")), "auto_cdc")})[0][0]
        self.assertEqual(logs["logs"], [{"fq": "`o`", "where": "value:source:lsn::BIGINT <= 40"},
                                        {"fq": "`n`", "where": "value:source:lsn::BIGINT > 40"}])

    def test_auto_cdc_snapshot_flow_typed_a_new_column_its_default(self):
        t = silver.Table(src(), "auto_cdc", snapshot_table=SNAP, position=Position("gateway_cursor", "04"),
                         snapshot_columns=("id",))   # v added since the snapshot
        ty = t.src.columns
        got = silver.auto_cdc_tables({"t": t})[0][0]["snapshot"]["exprs"]
        self.assertEqual(got, [f"CAST(`id` AS {ty['id']}) AS `id`", f"CAST(NULL AS {ty['v']}) AS `v`"])
        self.assertEqual(t.snapshot_sql, f"SELECT `id`, CAST(NULL AS {ty['v']}) AS `v` FROM {SNAP}")

    def test_auto_cdc_snapshot_as_of_t_from_before_images(self):   # a replay read's rows at T (at_snapshot)
        from lfc_change_source.cdc_log import CdcLog

        class Session:   # the warehouse: the snapshot table has `has`; a copy's DESCRIBE fails until it is made
            def __init__(self, has=(("id", "int"), ("v", "string"))):
                self.seen, self.made, self.has = [], set(), list(has)

            def sql(self, q):
                self.seen.append(q)
                name = q.split()[2]
                if q.startswith("DESCRIBE") and name.endswith("__at`") and name not in self.made:
                    raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND")
                if q.startswith("CREATE TABLE"):
                    self.made.add(name)
                if "information_schema.columns" in q:   # aligned(): the snapshot schema's tables' columns at once
                    return types.SimpleNamespace(collect=lambda: [("snap", "t", c) for c, _ in self.has])
                return types.SimpleNamespace(collect=lambda: self.has)
        pg = CdcLog("pg1", "`c`.s.cdc_log", "t", "pg1.s.t", ["id"], {"id": "INT", "v": "STRING"}, seq="lsn",
                    before=True)
        t = silver.Table(pg, "auto_cdc", snapshot_table="`c`.`snap`.`t`", position=Position("lsn", "100"), history=True)
        ses = Session()
        got = silver.auto_cdc_tables({"t": t}, session=ses)[0][0]
        self.assertEqual(got["snapshot"]["table"], "`c`.`snap`.`t__at`")
        made = [q for q in ses.seen if q.startswith("CREATE TABLE")]
        self.assertEqual(len(made), 1)
        self.assertIn("`c`.`snap`.`t__at` AS SELECT * FROM (SELECT CASE WHEN b._was = 1", made[0])
        silver.auto_cdc_tables({"t": t}, session=ses)   # the next round: kept, the versions at T fixed
        self.assertEqual(len([q for q in ses.seen if q.startswith("CREATE TABLE")]), 1)
        plain = silver.Table(replace(pg, before=False), "auto_cdc", snapshot_table="`c`.`snap`.`t`",
                             position=Position("lsn", "100"))
        self.assertEqual(silver.at_snapshot(ses, {"t": plain})["t"].snapshot_table, "`c`.`snap`.`t`")
        late = Session(has=[("id", "int")])   # v added since the read: the copy takes its default (aligned first)
        silver.auto_cdc_tables({"t": t}, session=late)
        made = [q for q in late.seen if q.startswith("CREATE TABLE")][0]
        self.assertIn("FROM (SELECT `id`, CAST(NULL AS STRING) AS `v` FROM `c`.`snap`.`t`)", made)


class SourceSchemaDrift(unittest.TestCase):
    """A column the source dropped, from its schema (source_columns): a connector can keep sending it as null."""

    def table(self):
        src = types.SimpleNamespace(cast="TRY_CAST", name="crdb1.public", columns={"b_id": "INT", "b_filler": "STRING",
                                    "b_balance": "DECIMAL(12,2)"}, keys=["b_id"],
                                    drift_sql=lambda after, to: "SELECT 'events' AS kind")
        return {"branch": types.SimpleNamespace(src=src, method="merge")}

    def test_a_column_the_source_no_longer_has_is_missing(self):
        from lfc_log_silver import silver
        to = Position("ts_ns", "99")
        q = silver.drift_statements(None, self.table(), "`c`.`s`", to, kept={},
                                    source_columns={"branch": ["b_id", "B_BALANCE"]})["branch"]   # case folds
        self.assertIn("UNION ALL SELECT 'branch', 'crdb1.public', 'missing', 'b_filler', '99', "
                      "'not in the source schema'", q)
        self.assertIn("WHERE NOT (kind = 'missing' AND col IN ('b_filler'))", q)   # the events' own, once
        self.assertNotIn("'b_balance', '99'", q)

    def test_without_the_source_s_columns_only_the_events_say(self):
        from lfc_log_silver import silver
        q = silver.drift_statements(None, self.table(), "`c`.`s`", Position("ts_ns", "99"), kept={})["branch"]
        self.assertNotIn("UNION ALL", q)

    def test_a_group_records_a_drop_for_the_member_that_made_it(self):
        from lfc_log_silver import silver
        t = self.table()["branch"]
        t.src.members = {"crdb1.public": "crdb1.public.branch", "crdb3.public": "crdb3.public.branch"}
        to = {"crdb1.public": Position("ts_ns", "90"), "crdb3.public": Position("ts_ns", "99")}
        q = silver.drift_statements(None, {"branch": t}, "`c`.`s`", to, kept={}, source_columns={"branch": {
            "crdb1.public": ["b_id", "b_filler", "b_balance"], "crdb3.public": ["b_id", "b_balance"]}})["branch"]
        self.assertIn("UNION ALL SELECT 'branch', 'crdb3.public', 'missing', 'b_filler', '99', ", q)
        self.assertNotIn("'crdb1.public', 'missing'", q)   # it still has the column
        self.assertIn("WHERE NOT (kind = 'missing' AND (_source = 'crdb3.public' AND col IN ('b_filler')))", q)



class OneGatewayAMember(unittest.TestCase):
    """A member has one position for all its tables: tables from two gateways (CT digits, CDC ~v...) are refused."""

    @staticmethod
    def group(table, gateways):   # {member: its gateway's staging root}
        from lfc_change_source.group_log import GroupLog
        return GroupLog.of({m: from_gateway(m, LOG, dict(ENTRY, id=table, gateway=g), f"{m}.{table}")
                            for m, g in gateways.items()})

    def test_a_member_on_two_gateways_is_refused(self):
        from lfc_log_silver import flowthrough
        srcs = {"trade": self.group("trade", {"fis.t001": "/V/b", "fis.t002": "/V/b"}),
                "account": self.group("account", {"fis.t001": "/V/c", "fis.t002": "/V/b"})}
        to = {"fis.t001": Position("gateway_cursor", "~v00001-0A-1"), "fis.t002": Position("gateway_cursor", "9")}
        with self.assertRaisesRegex(ValueError, r"1 member\(s\).*fis\.t001: /V/b \(trade\), /V/c \(account\)"):
            flowthrough.one_gateway_a_member(srcs, to)
        with self.assertRaisesRegex(ValueError, "more than one gateway"):   # step refuses it before any read
            flowthrough.step(None, "c.silver", srcs, to, None)

    def test_a_member_a_gateway_passes(self):   # the fix: the tenant as two members, one a gateway
        from lfc_log_silver import flowthrough
        srcs = {"trade": self.group("trade", {"fis.t001": "/V/b"}),
                "account": self.group("account", {"fisc.t001": "/V/c"})}
        flowthrough.one_gateway_a_member(srcs, {"fis.t001": Position("gateway_cursor", "9"),
                                                "fisc.t001": Position("gateway_cursor", "~v00001-0A-1")})
        flowthrough.one_gateway_a_member(srcs)   # no `to` given: by member
        flowthrough.one_gateway_a_member({"t": from_gateway("gw", LOG, dict(ENTRY, id="t"), "db.s.t")},
                                         Position("gateway_cursor", "9"))   # no gateway known: not checked

    def test_one_position_for_every_table_is_one_member(self):
        from lfc_log_silver import flowthrough
        srcs = {"trade": self.group("trade", {"fis.t001": "/V/b"}),
                "account": self.group("account", {"fisc.t001": "/V/c"})}
        with self.assertRaisesRegex(ValueError, "every table"):
            flowthrough.one_gateway_a_member(srcs, Position("gateway_cursor", "9"))


class OneLogAGroup(unittest.TestCase):
    """A shared group scans one log: a table moved to its own log after the plan is kept by MERGE, its route says so."""

    def test_the_moved_table_leaves_its_group(self):
        from lfc_change_source.cdc_log import CdcLog
        from lfc_log_silver import flowthrough
        from lfc_routing.routing import Route
        log = lambda t, fq: CdcLog("p1.d.s1", fq, t, f"p1.d.s1.{t}", ["id"], {"id": "INT"}, seq="lsn")
        fqs = {"a": "`c`.`s`.`cdc_log`", "b": "`c`.`s`.`cdc_log`", "x": "`c`.`s`.`cdc_log_x`"}
        routes = {n: Route(n, "small", fq, 1, "shared", "0") for n, fq in fqs.items()}
        tables = {n: silver.from_route(log(n, fq), routes[n]) for n, fq in fqs.items()}
        self.assertEqual(flowthrough.one_log_a_group(tables, routes), ["x"])
        self.assertEqual((tables["x"].method, tables["x"].group, routes["x"].silver), ("merge", "", "merge_round"))
        self.assertIn("another log", routes["x"].why)
        self.assertEqual({tables[n].method for n in "ab"}, {"shared"})

    def test_the_state_keeps_a_groups_checkpoint_position_as_json(self):   # a literal reads a backslash as an escape
        from lfc_log_silver import flowthrough
        seen = []
        ck = {"kind": "lsn", "position": '{"p1.d.s1": "12"}'}
        flowthrough.save(session(seen), "`c`.`s`", {"t": {"silver": "merge", "checkpoint": ck}}, {}, 0.0)
        self.assertIn(r'"{\\"p1.d.s1\\": \\"12\\"}"', seen[0])

    def test_a_rebuild_goes_by_each_tables_route(self):   # a checkpoint's rebuild: a shared one's group, not a MERGE
        from unittest import mock

        from lfc_change_source.cdc_log import CdcLog
        from lfc_log_silver import flowthrough
        srcs = {n: CdcLog("p1.d.s1", LOG, n, f"p1.d.s1.{n}", ["id"], {"id": "INT"}, seq="lsn") for n in "abm"}
        prev = {n: ({"silver": "shared" if n in "ab" else "merge_round", "group": "0" if n in "ab" else ""}, 0, 0.0)
                for n in srcs}
        seen = []
        with mock.patch.object(flowthrough, "load", lambda s, sch: prev):
            got = flowthrough.rebuild(session(seen), "`c`.`s`", srcs, ["a", "m"], Position("lsn", "12"))
        self.assertEqual(got, ["a", "m"])
        made = [q for q in seen if q.startswith("CREATE OR REPLACE TABLE")]
        self.assertTrue(any(q.startswith("CREATE OR REPLACE TABLE `c`.`s`.`_latest_merged_0`") for q in made), made)
        self.assertTrue(any(q.startswith("CREATE OR REPLACE TABLE `c`.`s`.`m`") for q in made), made)
        self.assertFalse(any(q.startswith("CREATE OR REPLACE TABLE `c`.`s`.`a`") for q in made), made)   # its view's

    def test_a_move_to_auto_cdc_drops_its_merge_history(self):   # the pipeline's streaming table takes the name
        from lfc_log_silver import flowthrough
        objects = {"t": "MANAGED", "t__history": "MANAGED",                      # a merge_round table with history
                   "u": "MANAGED", "u__history": "VIEW",                         # the ENDS form: a view over two
                   "u__history_versions": "MANAGED", "u__history_ends": "MANAGED",
                   "keep__history": "MANAGED"}                                   # not moving: stays
        seen = []

        def sql(q):
            seen.append(q)
            rows = []
            if "information_schema.tables" in q:
                want_view = "table_type = 'VIEW'" in q
                names = re.findall(r"'([a-z_]+)'", q.split("table_name IN", 1)[1])
                rows = [(n,) for n in names if n in objects and (objects[n] == "VIEW") == want_view]
            return types.SimpleNamespace(collect=lambda: rows)
        moves = [(n, {"silver": "merge_round"}, {"silver": "auto_cdc"}) for n in ("t", "u")]
        flowthrough._move(types.SimpleNamespace(sql=sql), "`c`.`s`", {}, moves, {}, None, 1)
        dropped = [q for q in seen if q.startswith("DROP")]
        for q in ("DROP TABLE `c`.`s`.`t`", "DROP TABLE `c`.`s`.`t__history`", "DROP VIEW `c`.`s`.`u__history`",
                  "DROP TABLE `c`.`s`.`u__history_versions`", "DROP TABLE `c`.`s`.`u__history_ends`"):
            self.assertIn(q, dropped)
        self.assertFalse(any("keep__history" in q for q in dropped), dropped)
        self.assertNotIn("DROP TABLE `c`.`s`.`u__history`", dropped)   # a view: DROP TABLE would refuse it

    def test_a_table_groups_rows_leave_by_every_member(self):   # _move's DELETE out of the shared table
        from lfc_log_silver import flowthrough
        self.assertEqual(flowthrough._its_rows(group().src), "destination IN ('p1.d.s1.t', 'p2.d.s2.t')")


class TableComments(unittest.TestCase):
    """Each silver table, view and history carries a comment saying its cell (comments are the docs: Genie reads them),
    given in its CREATE, which drops any comment a REPLACE would otherwise lose."""

    def test_each_build_says_its_cell(self):
        from lfc_log_silver import history
        at = Position("gateway_cursor", "04")
        t = silver.Table(src(), "merge", snapshot_table=SNAP, position=at)
        for q, cell in ((silver.view_sql(t, "`c`.`s`.`t`"), "Cell view:"),
                        (silver.build_sql(t, "`c`.`s`.`t`", at), "Cell merge_round or merge_changed:"),
                        (silver.append_build_sql(t, "`c`.`s`.`t`", at), "Cell append:"),
                        (silver.shared_view_sql(replace(t, method="shared", group="0"), "`c`.`s`", "`c`.`s`.`t`"),
                         "Cell shared:")):
            self.assertRegex(q, r"^CREATE OR REPLACE (VIEW|TABLE) `c`.`s`.`t` COMMENT 'lfc_log_silver: ")
            self.assertIn(cell, q)
            self.assertIn("table''s", q)   # a quote in the text doubled
        h = history.build_sql(replace(t, history=True), "`c`.`s`.`t__history`", at)
        self.assertTrue(h.startswith("CREATE OR REPLACE TABLE `c`.`s`.`t__history` COMMENT 'lfc_log_silver: the SCD"))

    def test_an_open_version_reads_only_its_key_without_a_replay_window(self):
        from dataclasses import replace

        from lfc_log_silver import history
        at = Position("gateway_cursor", "04")
        t = silver.Table(src(), "merge", snapshot_table=SNAP, position=at, history=True)
        h = history.merge_sql(t, "`c`.`s`.`t__history`", at, at)
        self.assertIn("SELECT h.`id`, CAST(NULL AS STRING) AS `v`, 'upsert' AS _op", h)
        w = replace(t, src=replace(t.src, replays_ns=5))   # a replay window compares rows: every column read
        self.assertIn("SELECT h.`id`, h.`v`, 'upsert' AS _op", history.merge_sql(w, "`c`.`s`.`t__history`", at, at))

    def test_a_merge_names_its_touched_keys_on_the_target_when_few(self):
        import types

        from lfc_log_silver import history
        at = Position("gateway_cursor", "04")
        t = silver.Table(src(), "merge", snapshot_table=SNAP, position=at, history=True)
        self.assertEqual(history.key_filter_sql(t, [(3,), (1,), (3,)]),
                         "h.`id` IN (CAST('1' AS INT), CAST('3' AS INT))")
        ts = replace(t, src=replace(t.src, columns={**t.src.columns, "id": "TIMESTAMP"}))   # text may not cast back
        self.assertEqual(history.key_filter_sql(ts, [("2026-12-22 10:00:00",)]), "")
        h = history.merge_sql(t, "`c`.`s`.`t__history`", at, at, "h.`id` IN (CAST('1' AS INT))")
        self.assertIn("WHERE h.__END_AT IS NULL AND h.`id` IN (CAST('1' AS INT))", h)   # the open versions' scan
        self.assertIn("ON h.`id` <=> s.`id` AND h.`id` IN (CAST('1' AS INT)) AND h.__START_AT = s.p", h)
        self.assertNotIn(" IN (CAST", history.merge_sql(t, "`c`.`s`.`t__history`", at, at))
        rows = {"few": [(1,), (2,)], "many": [(i,) for i in range(4)], "null": [(None,)], "none": []}
        asked = []

        def sql(q):
            asked.append(q)
            n = next(k for k in rows if f"/*{k}*/" in q)
            return types.SimpleNamespace(collect=lambda: rows[n])
        tables = {}
        for n in rows:
            s2 = types.SimpleNamespace(keys=t.src.keys, columns=t.src.columns,
                                       changes_sql=lambda a, b, n=n: f"SELECT 1 /*{n}*/")
            tables[n] = types.SimpleNamespace(src=s2)
        got = history.key_filters(types.SimpleNamespace(sql=sql), tables, {n: at for n in rows}, at, 3, threads=1)
        self.assertEqual(got, {"few": "h.`id` IN (CAST('1' AS INT), CAST('2' AS INT))"})   # many: past 3; NULL; none
        self.assertTrue(all(q.endswith("LIMIT 4") for q in asked))

    def test_keys_match_null_safe_unless_set_to_equal(self):
        from lfc_log_silver import history
        at = Position("gateway_cursor", "04")
        t = silver.Table(src(), "merge", snapshot_table=SNAP, position=at, history=True)
        self.assertIn("t.`id` <=> c.`id`", silver.merge_sql(t.src, "`c`.`s`.`t`", at, at))
        self.assertIn("h.`id` <=> s.`id`", history.merge_sql(t, "`c`.`s`.`t__history`", at, at))
        silver.KEY_EQ = "="
        try:
            self.assertIn("t.`id` = c.`id`", silver.merge_sql(t.src, "`c`.`s`.`t`", at, at))
            h = history.merge_sql(t, "`c`.`s`.`t__history`", at, at)
            self.assertIn("h.`id` = s.`id`", h)
            self.assertIn("h.`id` = k.`id`", h)   # the touched keys' open versions too
            self.assertNotIn("`id` <=>", h)
        finally:
            silver.KEY_EQ = "<=>"

    def test_key_clustering_is_an_option(self):
        from lfc_log_silver import history
        at = Position("gateway_cursor", "04")
        t = silver.Table(src(), "merge", snapshot_table=SNAP, position=at, history=True)
        self.assertNotIn("CLUSTER BY", silver.build_sql(t, "`c`.`s`.`t`", at))
        silver.CLUSTER = True
        try:
            self.assertIn("`t` CLUSTER BY (`id`) COMMENT", silver.build_sql(t, "`c`.`s`.`t`", at))
            self.assertIn("`t__history` CLUSTER BY (`id`) COMMENT", history.build_sql(t, "`c`.`s`.`t__history`", at))
            self.assertEqual(silver.cluster_by(["a", "b", "c", "d", "e"]), "CLUSTER BY (`a`, `b`, `c`, `d`) ")
            self.assertEqual(silver.cluster_by([]), "")
        finally:
            silver.CLUSTER = False

    def test_a_history_can_be_versions_and_ends_under_a_view(self):   # history.ENDS: a round rewrites only ends
        from lfc_log_silver import history
        at, to = Position("lsn", "4"), Position("lsn", "9")
        t = silver.Table(src(), "merge", snapshot_table=SNAP, position=at, history=True)
        t = replace(t, src=replace(t.src, seq="lsn"))
        self.assertIsInstance(history.build_sql(t, "`c`.`s`.`t__history`", at), str)   # off: one table
        history.ENDS = True
        try:
            v, e, view = history.build_sql(t, "`c`.`s`.`t__history`", at)
            self.assertTrue(v.startswith("CREATE OR REPLACE TABLE `c`.`s`.`t__history_versions` COMMENT "))
            self.assertIn("AS SELECT p AS __START_AT, `id`, `v` FROM", v)
            self.assertTrue(e.startswith("CREATE OR REPLACE TABLE `c`.`s`.`t__history_ends` COMMENT "))
            self.assertIn("AS SELECT `id`, p AS __START_AT, e AS __END_AT FROM", e)
            self.assertIn("FROM `c`.`s`.`t__history_versions` UNION ALL", e)   # ends from the versions' keys
            self.assertEqual(view.split(" COMMENT ")[0], "CREATE OR REPLACE VIEW `c`.`s`.`t__history`")
            self.assertTrue(view.endswith("SELECT v.`id`, v.`v`, v.__START_AT, e.__END_AT FROM "
                                          "`c`.`s`.`t__history_versions` v JOIN `c`.`s`.`t__history_ends` e ON "
                                          "v.`id` <=> e.`id` AND v.__START_AT = e.__START_AT"), view)
            ins, m = history.merge_sql(t, "`c`.`s`.`t__history`", at, to)
            self.assertTrue(ins.startswith("MERGE INTO `c`.`s`.`t__history_versions` v USING "), ins)
            self.assertIn("ON v.`id` <=> s.`id` AND v.__START_AT = s.p AND v.__START_AT > 4 WHEN NOT MATCHED THEN "
                          "INSERT (__START_AT, `id`, `v`) VALUES (s.p, s.`id`, s.`v`)", ins)
            self.assertNotIn("WHEN MATCHED", ins)   # only appended to
            self.assertTrue(m.startswith("MERGE INTO `c`.`s`.`t__history_ends` h USING "), m)
            self.assertIn("FROM `c`.`s`.`t__history_ends` h LEFT SEMI JOIN", m)   # the open versions: from ends
            self.assertIn("INSERT (`id`, __START_AT, __END_AT) VALUES (s.`id`, s.p, s.e)", m)
            self.assertNotIn("__history`", m)
            grp = {"a": Position("lsn", "7"), "b": Position("lsn", "5")}   # a group's: its least member position
            self.assertEqual(history._floor(t, grp), "5")
            self.assertIsNone(history._floor(t, {"a": None, "b": Position("lsn", "5")}))
            g = group()   # a member missing from the positions (new to the group) reads from the start: no floor
            self.assertIsNone(history._floor(g, {"p1.d.s1": Position("lsn", "5")}))
            self.assertIsNotNone(history._floor(g, {"p1.d.s1": Position("lsn", "5"), "p2.d.s2": Position("lsn", "4")}))
            w = replace(t, src=replace(t.src, replays_ns=5))   # a replay check reads whole rows: one table
            self.assertIsInstance(history.merge_sql(w, "`c`.`s`.`t__history`", at, to), str)
        finally:
            history.ENDS = False

    def test_a_statement_list_runs_in_order(self):
        seen = []

        def sql(q):
            seen.append(q)
            return types.SimpleNamespace(collect=lambda: [types.SimpleNamespace(asDict=lambda: {"num_affected_rows": len(q)})])
        got = silver._each(types.SimpleNamespace(sql=sql), {"x": ["a", "bb"], "y": "ccc"}, 1)
        self.assertEqual(seen, ["a", "bb", "ccc"])
        self.assertEqual({n: r[0] for n, r in got.items()}, {"x": 2, "y": 3})

    def test_existing_tables_get_the_comment_of_their_route(self):
        routes = [("a", json.dumps({"silver": "shared", "history": False})),
                  ("b", json.dumps({"silver": "merge_changed", "history": True})), ("c", json.dumps({"silver": "?"}))]
        seen = []

        def sql(q):
            seen.append(q)
            rows = (routes if "_flowthrough" in q else
                    [("col_name", "id", ""), ("Type", "MANAGED", ""), ("Comment", "old", "")] if q.startswith("DESCRIBE")
                    else [])
            return types.SimpleNamespace(collect=lambda: rows)
        out = silver.ensure_table_comments(types.SimpleNamespace(sql=sql), "`c`.`s`")
        self.assertEqual([q.split(" IS ")[0] for q in out], ["COMMENT ON TABLE `c`.`s`.`a`", "COMMENT ON TABLE `c`.`s`.`b`",
                                                              "COMMENT ON TABLE `c`.`s`.`b__history`"])
        self.assertIn("Cell shared:", out[0])

    def test_a_schema_without_flowthrough_is_left_alone(self):
        def sql(q):
            raise RuntimeError("[TABLE_OR_VIEW_NOT_FOUND] _flowthrough")
        self.assertEqual(silver.ensure_table_comments(types.SimpleNamespace(sql=sql), "`c`.`s`"), [])


class FewStatements(unittest.TestCase):
    """A round's statements grow with what changed, not with bookkeeping a table: drift recorded by one MERGE a
    schema (DRIFT_CHUNK tables), and the snapshots' columns read by one query a snapshot schema (aligned)."""

    def test_drift_of_many_tables_is_one_merge(self):
        from lfc_change_source.cdc_log import CdcLog
        seen = []

        def sql(q):
            seen.append(q)
            if q.startswith("SELECT target"):
                rows = []
            elif "information_schema" in q:
                rows = [("_log_silver", "snapshot_table", "string", "MANAGED"), ("schema_drift", "tbl", "string",
                                                                                "MANAGED")]
            else:
                rows = [types.SimpleNamespace(asDict=lambda: {"num_affected_rows": 1})]
            return types.SimpleNamespace(collect=lambda: rows)
        tables = {f"t{i}": silver.Table(CdcLog("pg1", LOG, f"t{i}", f"pg1.s.t{i}", ["id"], {"id": "INT"}, seq="lsn",
                                               cast="TRY_CAST"), "merge") for i in range(7)}
        import contextlib
        with contextlib.suppress(Exception):   # the fake answers only what this test reads
            silver_round.run(types.SimpleNamespace(sql=sql), tables, "`c`.`s`", Position("lsn", "9"), threads=1, first=True)
        drift = [q for q in seen if q.startswith("MERGE INTO `c`.`s`.schema_drift")]
        self.assertEqual(len(drift), 1)
        self.assertEqual(drift[0].count("AS tbl"), 7)   # every table's drift in it

    def test_snapshot_columns_one_query_a_snapshot_schema(self):
        seen = []

        def sql(q):
            seen.append(q)
            rows = [("snap", "a", "id"), ("snap", "a", "v"), ("snap", "b", "id")] if "information_schema.columns" in q \
                else []
            return types.SimpleNamespace(collect=lambda: rows)
        tables = {n: silver.Table(src(n), "merge", snapshot_table=f"`c`.`snap`.`{n}`") for n in ("a", "b", "c")}
        got = silver.aligned(types.SimpleNamespace(sql=sql), tables)
        self.assertEqual(len(seen), 1)
        self.assertEqual((got["a"].snapshot_columns, got["b"].snapshot_columns), (("id", "v"), ("id",)))
        self.assertEqual(got["c"].snapshot_columns, tables["c"].snapshot_columns)   # not there: as built

    def test_a_table_groups_snapshots_one_query_for_every_member(self):   # each member its own snapshot schema
        seen = []

        def sql(q):
            seen.append(q)
            rows = [("snap1", "t", "id"), ("snap1", "t", "v"), ("snap2", "t", "id"), ("snap3", "t", "id")] \
                if "information_schema.columns" in q else []
            return types.SimpleNamespace(collect=lambda: rows)
        got = silver.aligned(types.SimpleNamespace(sql=sql), {"t": group()})
        self.assertEqual(len(seen), 1)
        self.assertIn("table_schema IN ('snap1', 'snap2')", seen[0])
        self.assertEqual(got["t"].snapshot_columns, {"p1.d.s1": ("id", "v"), "p2.d.s2": ("id",)})   # snap3: no member


class ExistingSeqType(unittest.TestCase):
    def test_a_late_group_whose_seq_type_differs_is_refused_to_rebuild(self):
        """A table built with a BIGINT _seq cannot take a text sequence's round: refused with the rebuild, not a MERGE error."""
        from lfc_log_silver import silver
        from lfc_change_source.contract import SEQ
        from unittest import mock
        session = mock.MagicMock()
        rows = [("k", "int", None), (SEQ.strip("`"), "struct<v:bigint,o:int>", None)]
        session.sql.return_value.collect.return_value = rows
        with self.assertRaisesRegex(ValueError, "rebuild the table group"):
            silver._ensure_deleted(session, "`c`.`s`.`g`", "STRING")
        rows[1] = (SEQ.strip("`"), "struct<v:string,o:int>", None)
        self.assertIn(SEQ.strip("`").lower(), silver._ensure_deleted(session, "`c`.`s`.`g`", "STRING"))


if __name__ == "__main__":
    unittest.main()


class MethodChanged(unittest.TestCase):
    def test_objects_of_another_methods_kind(self):   # the plan moved them: rebuilt, never MERGEd into a view
        class S:
            def sql(self, q):
                if "information_schema.views" in q:   # c reads its group (a shared member's view), f the log
                    rows = [("c", "SELECT ... FROM `c`.`s`.`_latest_merged_0` ..."), ("f", "SELECT ... FROM `c`.`x`.`log`")]
                else:
                    rows = [("a", "VIEW"), ("b", "MANAGED"), ("c", "VIEW"), ("d", "MANAGED"), ("f", "VIEW")]
                return type("R", (), {"collect": lambda self: rows})()
        t = {"a": silver.Table(src("a"), "merge"), "b": silver.Table(src("b"), "shared", group="0"),
             "c": silver.Table(src("c"), "shared", group="0"), "d": silver.Table(src("d"), "merge"),
             "e": silver.Table(src("e"), "merge"), "f": silver.Table(src("f"), "shared", group="0")}
        self.assertEqual(silver.method_changed(S(), t, "`c`.`s`"), {"merge": ["a"], "shared": ["b", "f"]})
        t["c"] = silver.Table(src("c"), "view")   # a shared member's view, now a plain view
        self.assertEqual(silver.method_changed(S(), t, "`c`.`s`").get("view"), ["c"])


class FewerCalls(unittest.TestCase):
    """A round after the first: one state read, one catalog query, no DDL, every MERGE at once, one save."""

    def test_a_round_reads_once_merges_at_once_saves_once(self):
        seen = []
        kept = [("a", "gateway_cursor", "05", None), ("a__history", "gateway_cursor", "05", None)]

        def sql(q):
            seen.append(q)
            if q.startswith("SELECT target"):
                rows = kept
            elif q.startswith("SELECT destination, max("):
                rows = [("db.s.a", "07")]
            elif "information_schema" in q:   # the state table is there, with its snapshot_table column
                rows = [("_log_silver", "target", "string", "MANAGED"), ("_log_silver", "snapshot_table", "string",
                                                                          "MANAGED")]
            else:
                rows = [types.SimpleNamespace(asDict=lambda: {"num_affected_rows": 1})]
            return types.SimpleNamespace(collect=lambda: rows)
        tables = {"a": silver.Table(src("a"), "merge", history=True)}
        silver_round.run(types.SimpleNamespace(sql=sql), tables, "`c`.`s`", Position("gateway_cursor", "09"), threads=1)
        self.assertEqual(sum(q.startswith("SELECT target") for q in seen), 1)
        self.assertEqual(sum("information_schema" in q for q in seen), 1)
        self.assertFalse([q for q in seen if q.startswith(("CREATE TABLE IF NOT EXISTS", "DESCRIBE"))])
        self.assertTrue(any(q.startswith("MERGE INTO `c`.`s`.`a` ") for q in seen))
        self.assertTrue(any(q.startswith("MERGE INTO `c`.`s`.`a__history` ") for q in seen))
        saves = [q for q in seen if q.startswith("MERGE INTO `c`.`s`._log_silver")]
        self.assertEqual(len(saves), 1)
        self.assertIn("'a__history'", saves[0])

    def test_a_missing_state_table_is_made_on_its_first_read(self):
        seen, made = [], []

        def sql(q):
            seen.append(q)
            if q.startswith("CREATE TABLE IF NOT EXISTS"):
                made.append(q)
            if q.startswith("SELECT target") and not made:
                raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND: [TABLE_OR_VIEW_NOT_FOUND] _log_silver")
            return types.SimpleNamespace(collect=lambda: [])
        self.assertEqual(silver.state(types.SimpleNamespace(sql=sql), "`c`.`s`"), {})
        self.assertEqual(len(made), 1)
        with self.assertRaises(RuntimeError):   # any other failure is the caller's
            silver.state(types.SimpleNamespace(sql=lambda q: (_ for _ in ()).throw(RuntimeError("PERMISSION_DENIED"))),
                         "`c`.`s`")


class OneFailureKeepsTheOthers(unittest.TestCase):
    def test_the_completed_merges_positions_are_saved_then_it_raises(self):   # review: a drift MERGE's failure
        seen = []

        def sql(q):
            seen.append(q)
            if q.startswith("SELECT target"):
                rows = [("a", "gateway_cursor", "05", None), ("a__history", "gateway_cursor", "05", None)]
            elif q.startswith("SELECT destination, max("):
                rows = [("db.s.a", "07")]
            elif "information_schema" in q:
                rows = [("_log_silver", "snapshot_table", "string", "MANAGED")]
            elif q.startswith("MERGE INTO `c`.`s`.`a__history` "):
                raise RuntimeError("DELTA_CONCURRENT_APPEND: history")
            else:
                rows = [types.SimpleNamespace(asDict=lambda: {"num_affected_rows": 1})]
            return types.SimpleNamespace(collect=lambda: rows)
        with self.assertRaises(RuntimeError):
            silver_round.run(types.SimpleNamespace(sql=sql), {"a": silver.Table(src("a"), "merge", history=True)},
                       "`c`.`s`", Position("gateway_cursor", "09"), threads=1)
        save = next(q for q in seen if q.startswith("MERGE INTO `c`.`s`._log_silver"))
        self.assertIn("('a', 'gateway_cursor', '09'", save)   # the table's merge kept at `to`
        self.assertNotIn("'a__history'", save)                 # its history's stays where it was

    def test_a_table_whose_drift_failed_keeps_its_position(self):   # review: drift reads from the table's position
        from lfc_change_source.cdc_log import CdcLog
        seen = []

        def sql(q):
            seen.append(q)
            if q.startswith("SELECT target"):
                rows = [("t", "lsn", "5", None)]
            elif "information_schema" in q:
                rows = [("_log_silver", "snapshot_table", "string", "MANAGED"), ("schema_drift", "tbl", "string",
                                                                                "MANAGED")]
            elif q.startswith("MERGE INTO `c`.`s`.schema_drift"):
                raise RuntimeError("DELTA_CONCURRENT_APPEND: drift")
            else:
                rows = [types.SimpleNamespace(asDict=lambda: {"num_affected_rows": 1})]
            return types.SimpleNamespace(collect=lambda: rows)
        src = CdcLog("pg1", LOG, "t", "pg1.s.t", ["id"], {"id": "INT", "n": "INT"}, seq="lsn", cast="TRY_CAST")
        with self.assertRaises(RuntimeError):
            silver_round.run(types.SimpleNamespace(sql=sql), {"t": silver.Table(src, "merge")}, "`c`.`s`",
                       Position("lsn", "9"), threads=1)
        # its drift first: its chunk failed, then its own MERGE: held back, its position not saved
        self.assertFalse([q for q in seen if q.startswith("MERGE INTO `c`.`s`._log_silver") and "'t'" in q])

    def test_a_shared_members_drift_reads_from_its_groups_position(self):   # its own stays at its first build's
        from lfc_change_source.cdc_log import CdcLog
        src = CdcLog("pg1", LOG, "t", "pg1.s.t", ["id"], {"id": "INT", "n": "INT"}, seq="lsn", cast="TRY_CAST")
        kept = {"t": ("lsn", "5"), "_latest_merged_0": ("lsn", "8")}
        to = Position("lsn", "9")
        shared = silver.Table(src, "shared", group="0")
        got = silver.drift_found(None, {"t": shared}, "`c`.`s`", to, kept)["t"]
        self.assertEqual(got, silver.drift_found(None, {"t": shared}, "`c`.`s`", to, {"t": ("lsn", "8")})["t"])
        self.assertNotEqual(got, silver.drift_found(None, {"t": shared}, "`c`.`s`", to, {"t": ("lsn", "5")})["t"])
        merged = silver.Table(src, "merge")   # a merged table: its own position
        self.assertEqual(silver.drift_found(None, {"t": merged}, "`c`.`s`", to, kept)["t"],
                         silver.drift_found(None, {"t": merged}, "`c`.`s`", to, {"t": ("lsn", "5")})["t"])
        new = silver.drift_found(None, {"t": shared}, "`c`.`s`", to, {"t": ("lsn", "5")})["t"]   # no group's yet
        self.assertEqual(new, silver.drift_found(None, {"t": shared}, "`c`.`s`", to, {"t": ("lsn", "5"),
                                                 "_latest_merged_0": ("lsn", None)})["t"])

    def test_one_tables_drift_failure_holds_back_only_that_table(self):   # review: a chunk's failure, then each alone
        from lfc_change_source.cdc_log import CdcLog
        seen = []

        def sql(q):
            seen.append(q)
            if q.startswith("SELECT target"):
                rows = [("t", "lsn", "5", None), ("u", "lsn", "5", None)]
            elif "information_schema" in q:
                rows = [("_log_silver", "snapshot_table", "string", "MANAGED"), ("schema_drift", "tbl", "string",
                                                                                "MANAGED")]
            elif q.startswith("MERGE INTO `c`.`s`.schema_drift") and "pg1.s.t'" in q:
                raise RuntimeError("DELTA_CONCURRENT_APPEND: drift")
            else:
                rows = [types.SimpleNamespace(asDict=lambda: {"num_affected_rows": 1})]
            return types.SimpleNamespace(collect=lambda: rows)
        tables = {n: silver.Table(CdcLog("pg1", LOG, n, f"pg1.s.{n}", ["id"], {"id": "INT"}, seq="lsn",
                                         cast="TRY_CAST"), "merge") for n in ("t", "u")}
        with self.assertRaises(RuntimeError):
            silver_round.run(types.SimpleNamespace(sql=sql), tables, "`c`.`s`", Position("lsn", "9"), threads=1)
        drift = [q for q in seen if q.startswith("MERGE INTO `c`.`s`.schema_drift")]
        self.assertEqual(len(drift), 3)   # the chunk, then each table's alone
        save = [q for q in seen if q.startswith("MERGE INTO `c`.`s`._log_silver")]
        self.assertEqual(len(save), 1)
        self.assertIn("('u', 'lsn', '9'", save[0])   # the other table advances
        self.assertNotIn("('t', ", save[0])           # the failed one stays where it was

    def test_an_appended_tables_drift_runs_before_its_position_is_saved(self):   # review: not only merged tables
        from lfc_change_source.cdc_log import CdcLog
        seen = []

        def sql(q):
            seen.append(q)
            if q.startswith("SELECT target"):
                rows = [("h", "lsn", "5", None)]
            elif "information_schema" in q:
                rows = [("_log_silver", "snapshot_table", "string", "MANAGED"), ("schema_drift", "tbl", "string",
                                                                                "MANAGED"), ("h", "id", "int", "MANAGED")]
            elif q.startswith("MERGE INTO `c`.`s`.schema_drift"):
                raise RuntimeError("DELTA_CONCURRENT_APPEND: drift")
            else:
                rows = [types.SimpleNamespace(asDict=lambda: {"num_affected_rows": 1})]
            return types.SimpleNamespace(collect=lambda: rows)
        src = CdcLog("pg1", LOG, "h", "pg1.s.h", [], {"id": "INT"}, seq="lsn", cast="TRY_CAST")
        with self.assertRaises(RuntimeError):
            silver_round.run(types.SimpleNamespace(sql=sql), {"h": silver.Table(src, "append")}, "`c`.`s`",
                       Position("lsn", "9"), threads=1)
        self.assertFalse([q for q in seen if q.startswith("INSERT INTO `c`.`s`.`h`")])   # nothing appended
        self.assertFalse([q for q in seen if q.startswith("MERGE INTO `c`.`s`._log_silver")])   # nor saved


class StateColumns(unittest.TestCase):
    """_log_silver's last write columns: named for what they hold, commented, and an older table's renamed in place."""

    @staticmethod
    def described(cols, comments=None, table_comment=None):
        rows = [(c, "string", (comments or {}).get(c)) for c in cols]
        return rows + [("", "", ""), ("# Detailed Table Information", "", ""), ("Type", "MANAGED", "")] + (
            [("Comment", table_comment, "")] if table_comment else [])

    def test_a_new_state_table_carries_its_comments(self):
        seen = []

        def sql(q):
            seen.append(q)
            rows = (self.described([c for c, _ in silver.STATE_COLUMNS], silver.STATE_COMMENTS, silver.STATE_COMMENT)
                    if q.startswith("DESCRIBE") else [])
            return types.SimpleNamespace(collect=lambda: rows)
        silver.ensure_state(types.SimpleNamespace(sql=sql), "`c`.`s`")
        create = seen[0]
        self.assertIn("`last_write_rows` BIGINT COMMENT 'Rows the warehouse reported", create)
        self.assertIn("`last_write_seconds` DOUBLE COMMENT 'How long it took to materialize", create)
        self.assertEqual(len(seen), 2)   # the CREATE and one DESCRIBE: nothing else to do

    def test_an_older_state_table_is_renamed_in_place_and_commented(self):
        seen, cols = [], ["target", "kind", "position", "rows", "seconds", "updated_at", "snapshot_table"]

        def sql(q):
            seen.append(q)
            if q.startswith("ALTER TABLE `c`.`s`._log_silver RENAME COLUMN"):
                old, new = q.split("RENAME COLUMN ")[1].replace("`", "").split(" TO ")
                cols[cols.index(old)] = new
            rows = self.described(cols) if q.startswith("DESCRIBE") else []
            return types.SimpleNamespace(collect=lambda: rows)
        silver.ensure_state(types.SimpleNamespace(sql=sql), "`c`.`s`")
        alters = [q for q in seen if q.startswith(("ALTER", "COMMENT"))]
        self.assertEqual(alters[:3], [
            "ALTER TABLE `c`.`s`._log_silver SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')",
            "ALTER TABLE `c`.`s`._log_silver RENAME COLUMN `rows` TO `last_write_rows`",
            "ALTER TABLE `c`.`s`._log_silver RENAME COLUMN `seconds` TO `last_write_seconds`"])
        self.assertTrue(alters[3].startswith("ALTER TABLE `c`.`s`._log_silver ALTER COLUMN `target` COMMENT"))
        self.assertIn("`last_write_seconds` COMMENT", alters[3])   # every column's comment in one statement
        self.assertTrue(alters[4].startswith("COMMENT ON TABLE `c`.`s`._log_silver IS"))
        self.assertFalse([q for q in seen if q.startswith(("DROP", "CREATE OR REPLACE"))])   # the positions stay

    def test_a_save_into_an_older_state_table_renames_it_then_saves(self):
        seen, cols = [], ["target", "kind", "position", "rows", "seconds", "updated_at", "snapshot_table"]

        def sql(q):
            seen.append(q)
            if q.startswith("MERGE INTO `c`.`s`._log_silver") and "rows" in cols:
                raise RuntimeError("[DELTA_MERGE_UNRESOLVED_EXPRESSION] Cannot resolve s.last_write_rows in UPDATE")
            if "RENAME COLUMN" in q:
                old, new = q.split("RENAME COLUMN ")[1].replace("`", "").split(" TO ")
                cols[cols.index(old)] = new
            rows = self.described(cols) if q.startswith("DESCRIBE") else []
            return types.SimpleNamespace(collect=lambda: rows)
        silver._save(types.SimpleNamespace(sql=sql), "`c`.`s`", [("a", "lsn", "9", 3, 1.25, None)])
        saves = [q for q in seen if q.startswith("MERGE INTO `c`.`s`._log_silver")]
        self.assertEqual(len(saves), 2)
        self.assertIn("('a', 'lsn', '9', 3, 1.250, CAST(NULL AS STRING))", saves[1])
        self.assertIn("s.last_write_seconds = n.last_write_seconds", saves[1])

    def test_the_dashboard_reads_the_new_names(self):
        from lfc_log_silver import dashboard
        with open(dashboard.FILES[0]) as f:
            ds = {d["name"]: " ".join(d["queryLines"]) for d in json.load(f)["datasets"]}
        self.assertIn("AS last_write_rows, s.last_write_seconds", ds["silver"])
        self.assertIn("AS cell", ds["silver"])   # how each is kept, and what it is: a shared table is a view
        self.assertIn("AS stores", ds["silver"])


class ChangesAndState(unittest.TestCase):
    """combine.versions_sql is the one stream of a source's rows at each change (last_sql keeps each key's last; fk's
    cascades read it); read_state_rows makes a missing state table on its first read (silver.state, flowthrough.load)."""

    def src(self):
        from lfc_change_source.cdc_log import CdcLog
        return CdcLog("p1", "`c`.`x`.`log`", "t", "p1.dbo.t", ["id"], {"id": "BIGINT", "v": "STRING"}, seq="lsn")

    def test_last_sql_keeps_each_keys_last_of_the_versions(self):   # the SQL text origin/main's last_sql gave, pinned
        from lfc_log_silver import combine
        s = self.src()
        self.assertEqual(combine.last_sql(s, "SELECT * FROM `c`.`s`.`snap`", Position("lsn", "3"), Position("lsn", "9")),
                         "SELECT * EXCEPT (`__lfc_n`) FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY `id` ORDER BY _seq DESC) "
                         "AS `__lfc_n` FROM (SELECT CAST(`id` AS BIGINT) AS `id`, CAST(`v` AS STRING) AS `v`, 'upsert' AS _op, "
                         "named_struct('v', 3, 'o', 0) AS _seq FROM (SELECT * FROM `c`.`s`.`snap`) UNION ALL SELECT `id`, `v`, _op, "
                         "_seq FROM (SELECT CAST(key:id AS BIGINT) AS `id`, CAST(value:after:v AS STRING) AS `v`, CASE operation "
                         "WHEN 'delete' THEN 'delete' ELSE 'upsert' END AS _op, named_struct('v', value:source:lsn::BIGINT, 'o', "
                         "CASE operation WHEN 'delete' THEN 0 ELSE 1 END) AS _seq FROM `c`.`x`.`log` WHERE destination = 'p1.dbo.t' "
                         "AND operation <> 'resolved' AND value:source:lsn::BIGINT > 3 AND value:source:lsn::BIGINT <= 9))) "
                         "WHERE `__lfc_n` = 1")
        self.assertEqual(combine.versions_sql(s, None, None, None),
                         f"SELECT `id`, `v`, _op, _seq FROM ({s.changes_sql(None, None)})")   # no snapshot: the changes alone

    def test_a_cascade_reads_the_same_versions(self):   # fk's _versions is combine's, with the wrapped source's snapshot
        from lfc_change_source.cdc_log import CdcLog
        from lfc_log_silver import combine, fk
        child = CdcLog("p1", "`c`.`x`.`log`", "kid", "p1.dbo.kid", ["id"], {"id": "BIGINT", "pid": "BIGINT"}, seq="lsn")
        parent = CdcLog("p1", "`c`.`x`.`log`", "par", "p1.dbo.par", ["id"], {"id": "BIGINT"}, seq="lsn")
        w = fk.with_actions({"par": parent, "kid": child},
                            {"kid": [{"cols": ["pid"], "parent": "par", "parent_cols": ["id"], "on_delete": "CASCADE"}]},
                            {"kid": ("SELECT * FROM `c`.`s`.`snap`", Position("lsn", "3"))})["kid"]
        self.assertEqual(w._versions(Position("lsn", "9")),   # the SQL text origin/main's fk._versions gave, pinned
                         "SELECT CAST(`id` AS BIGINT) AS `id`, CAST(`pid` AS BIGINT) AS `pid`, 'upsert' AS _op, "
                         "named_struct('v', 3, 'o', 0) AS _seq FROM (SELECT * FROM `c`.`s`.`snap`) UNION ALL SELECT `id`, `pid`, "
                         "_op, _seq FROM (SELECT CAST(key:id AS BIGINT) AS `id`, CAST(value:after:pid AS BIGINT) AS `pid`, CASE "
                         "operation WHEN 'delete' THEN 'delete' ELSE 'upsert' END AS _op, named_struct('v', value:source:lsn::BIGINT, "
                         "'o', CASE operation WHEN 'delete' THEN 0 ELSE 1 END) AS _seq FROM `c`.`x`.`log` WHERE destination = "
                         "'p1.dbo.kid' AND operation <> 'resolved' AND value:source:lsn::BIGINT > 3 AND value:source:lsn::BIGINT <= 9)")
        self.assertEqual(w._versions(Position("lsn", "9")),
                         combine.versions_sql(w._src, "SELECT * FROM `c`.`s`.`snap`", Position("lsn", "3"), Position("lsn", "9")))

    def test_a_missing_state_table_is_made_and_read_again_other_errors_are_the_callers(self):
        from lfc_log_silver import silver
        seen, made = [], []

        def sql(q):
            seen.append(q)
            if q.startswith("CREATE TABLE IF NOT EXISTS"):
                made.append(q)
            elif not made:
                raise RuntimeError("[TABLE_OR_VIEW_NOT_FOUND] _log_silver")
            return types.SimpleNamespace(collect=lambda: [("t", "k", "p", "snap")] if made else [])
        q = "SELECT target FROM `c`.`s`._log_silver"
        rows = silver.read_state_rows(types.SimpleNamespace(sql=sql), q,
                                      lambda: silver.ensure_state(types.SimpleNamespace(sql=sql), "`c`.`s`"))
        self.assertEqual((len(made), [x for x in seen if x == q], rows), (1, [q, q], [("t", "k", "p", "snap")]))
        boom = types.SimpleNamespace(sql=lambda q: (_ for _ in ()).throw(RuntimeError("PERMISSION_DENIED")))
        with self.assertRaises(RuntimeError):
            silver.read_state_rows(boom, q, lambda: None)
        bad = types.SimpleNamespace(sql=lambda q: (_ for _ in ()).throw(RuntimeError("[UNRESOLVED_COLUMN] snapshot_table")))
        with self.assertRaises(RuntimeError):   # a missing column is repaired only when the caller names it (silver.state does)
            silver.read_state_rows(bad, q, lambda: None)

    def test_flowthrough_load_makes_its_state_table_on_a_first_read(self):
        from lfc_log_silver import flowthrough
        seen = []

        def sql(q):
            seen.append(q)
            if q.startswith("SELECT name") and not any(x.startswith("CREATE") for x in seen[:-1]):
                raise RuntimeError("[TABLE_OR_VIEW_NOT_FOUND] `c`.`s`._flowthrough")
            return types.SimpleNamespace(collect=lambda: [])
        self.assertEqual(flowthrough.load(types.SimpleNamespace(sql=sql), "`c`.`s`"), {})
        self.assertTrue(any(x.startswith("CREATE TABLE IF NOT EXISTS `c`.`s`._flowthrough") for x in seen))
        self.assertEqual(sum(x.startswith("SELECT name") for x in seen), 1)   # read once: the table just made is empty


class VersionBound(unittest.TestCase):
    """The version bound (cdc_log.VERSION_BOUND, on for a source with by_version): a round reads a log's commit versions
    (table_changes) and guards each key by its seq, the late path with a side table that keeps every key's newest seq.
    The repro of the data loss (two commits of one round's events, interleaved seqs, a round between them) is modelled
    row by row here; the SQL's shape is asserted. The real Delta check is test_late.py (Spark)."""

    def src(self, **kw):
        from lfc_change_source.cdc_log import CdcLog
        return CdcLog("crdb1", "`c`.`s`.`cdc_log`", "t001", "crdb1.public.t001", keys=["id"],
                      columns={"id": "BIGINT", "v": "STRING"}, seq="lsn", **kw)

    def test_the_late_path_reads_one_version_back_and_never_drops_by_version(self):
        s = self.src(by_version=True)
        self.assertEqual(silver.late_of(s), 1)
        self.assertEqual(silver.late_of(self.src()), 0)            # the bound off: no change
        stmts = silver.late_merge_sql(s, "`c`.`s`.`t`", Position("log_version", "4"), Position("log_version", "9"))
        text = "\n".join(stmts)
        self.assertIn("table_changes('`c`.`s`.`cdc_log`', 4, 9)", text)   # from version 4 (3 + 1 after the lookback)
        self.assertNotIn("NOT MATCHED BY SOURCE", text)                     # the side table keeps every key's newest seq
        off = "\n".join(silver.late_merge_sql(self.src(late=20), "`c`.`s`.`t`", Position("lsn", "30"), Position("lsn", "40")))
        self.assertNotIn("table_changes", off)
        self.assertIn("NOT MATCHED BY SOURCE", off)

    def test_the_seen_guard_applies_only_a_newer_seq_per_key(self):
        s = self.src(by_version=True)
        text = "\n".join(silver.late_merge_sql(s, "`c`.`s`.`t`", Position("log_version", "1"), Position("log_version", "2")))
        self.assertIn("c._seq > s._seq", text)

    def test_b13_repro_every_event_applied_with_the_guard(self):
        """Two commits of one round: commit 1 holds key a at seq 1520960 (applied in round 1); commit 2 (landed after
        round 1 read version 1) holds a at 1520950 (older: must not overwrite) and b at 1520945 (below round 1's max,
        which the old watermark skipped: must apply), and key c, deleted at 1520970 in commit 1, gets an insert at
        1520960 in commit 2 (older than its delete: must not apply). Per round: each key's newest event in the window,
        applied only when its seq is above the key's seen seq."""
        def guard_round(events, window, state, seen):
            staged = {}
            for v, key, seq, op, val in events:
                if v in window and (key not in staged or seq > staged[key][0]):
                    staged[key] = (seq, op, val)
            for key, (seq, op, val) in staged.items():
                if key in seen and seen[key] >= seq:
                    continue                      # the seen guard: a late older event changes nothing
                seen[key] = seq
                if op == "delete":
                    state.pop(key, None)
                else:
                    state[key] = val
        events = [(1, "a", 1520960, "update", "x"), (1, "c", 1520970, "delete", None),
                  (2, "a", 1520950, "update", "y"), (2, "b", 1520945, "create", "z"),
                  (2, "c", 1520960, "create", "w")]
        state, seen = {}, {}
        guard_round(events, {1}, state, seen)                 # round 1: commit 1
        guard_round(events, {2}, state, seen)                 # round 2: commit 2 (after version 1)
        self.assertEqual(state, {"a": "x", "b": "z"})          # every event applied, none regressed
        guard_round(events, {1, 2}, state, seen)               # re-applied from the start: idempotent
        self.assertEqual(state, {"a": "x", "b": "z"})

    def test_a_version_build_seeds_the_seen_side_table_with_what_it_applied(self):   # else the first round rolls rows back
        from lfc_change_source import cdc_log
        s = self.src(by_version=True)
        built = silver.late_build_sql(silver.Table(s, "merge"), "`c`.`s`.`t`", Position("log_version", "5"))
        self.assertIn("FROM (SELECT * FROM table_changes('`c`.`s`.`cdc_log`', 0, 5)", built[1])
        self.assertNotIn("WHERE false", built[1])
        empty = silver.late_build_sql(silver.Table(self.src(), "merge"), "`c`.`s`.`t`", Position("lsn", "5"))
        self.assertIn("WHERE false", empty[1])                     # the position bound: the seen table starts empty
        self.assertTrue(cdc_log.VERSION_BOUND is False)

    def test_upkeep_is_refused_on_the_version_bound(self):
        from lfc_change_source import cdc_log
        from lfc_log_silver import flowthrough
        cdc_log.VERSION_BOUND = True
        try:
            with self.assertRaisesRegex(ValueError, "version bound"):
                flowthrough.upkeep(None, "`c`.`s`", {"t": src()}, None, Position("log_version", "5"), "`c`.`s`.`snap`")
        finally:
            cdc_log.VERSION_BOUND = False

    def test_a_checkpoint_is_refused_on_the_version_bound(self):
        from lfc_change_source import cdc_log
        from lfc_log_silver import flowthrough
        cdc_log.VERSION_BOUND = True
        try:
            with self.assertRaisesRegex(ValueError, "version bound"):
                flowthrough.checkpoint(None, "`c`.`s`", {"t": src()}, Position("log_version", "5"), "`c`.`s`.`snap`")
        finally:
            cdc_log.VERSION_BOUND = False

    def test_observe_and_a_checkpoint_kept_before_the_bound_are_refused_on_a_gateway_round(self):
        from unittest import mock

        from lfc_log_silver import flowthrough
        policy = routing.Policy(LOG, fast_events_per_s=1)
        with self.assertRaisesRegex(ValueError, "observe .*isn't on the version bound yet"):
            flowthrough.observe(None, "`c`.`s`", {"t": src()}, policy)   # refused before any statement (no session)
        sess = types.SimpleNamespace(sql=lambda q: types.SimpleNamespace(collect=lambda: []))
        with self.assertRaisesRegex(ValueError, "observe_rounds: 0"):
            flowthrough.step(sess, "`c`.`s`", {"t": src()}, Position("log_version", "9"), policy, observe_rounds=1)
        kept = {"t": ({"checkpoint": {"kind": "gateway_cursor", "position": "05", "snapshot_table": SNAP}}, 0, 1000.0)}
        with mock.patch.object(flowthrough, "load", lambda *_: dict(kept)):
            with self.assertRaisesRegex(ValueError, "DROP SCHEMA `c`.`s` CASCADE"):
                flowthrough.step(sess, "`c`.`s`", {"t": src()}, Position("log_version", "9"), policy)
        got = flowthrough.step(sess, "`c`.`s`", {"t": lsn()}, Position("lsn", "9"), policy)   # a Debezium round: not refused
        self.assertIn("routes", got)

    def test_a_silver_state_kept_before_the_bound_is_refused_with_the_rebuild(self):
        from lfc_log_silver import flowthrough
        policy = routing.Policy(LOG, fast_events_per_s=1)
        kept = [("t", "gateway_cursor", "05", None)]   # _log_silver's row: a sequence position, not a version
        sess = types.SimpleNamespace(sql=lambda q: types.SimpleNamespace(
            collect=lambda: kept if q.startswith("SELECT target, kind") else []))
        with self.assertRaisesRegex(ValueError, "t kept before the version bound.*DROP SCHEMA `c`.`s` CASCADE"):
            flowthrough.step(sess, "`c`.`s`", {"t": src()}, Position("log_version", "9"), policy)
        kept[0] = ("t", "log_version", "9", None)   # a version position: the round runs
        flowthrough.step(sess, "`c`.`s`", {"t": src()}, Position("log_version", "9"), policy)

    def group_src(self):
        """A table group (two members, one log): the bound's gateway target, as rounds.silver builds it."""
        from lfc_change_source.group_log import GroupLog
        return GroupLog.of({"t1": VersionGroup().member("t1"), "t2": VersionGroup().member("t2")})

    def test_a_plain_gateway_target_kept_on_the_bound_is_refused_with_the_rebuild(self):   # unreachable from rounds.silver
        from lfc_log_silver import flowthrough
        policy = routing.Policy(LOG, fast_events_per_s=1)
        kept = [("t", "gateway_cursor", "05", None)]
        with self.assertRaisesRegex(ValueError, "t kept before the version bound.*DROP SCHEMA `c`.`s` CASCADE"):
            flowthrough.step(self.round0_session(kept, True, []), "`c`.`s`", {"t": src()}, Position("log_version", "9"), policy)

    def round0_session(self, kept, feed: bool, seen: list):
        """Fake warehouse: _log_silver's rows as kept, the log's feed property, every statement recorded."""
        def sql(q):
            seen.append(q)
            rows = []
            if q.startswith("SELECT target, kind"):
                rows = kept
            elif q.startswith("SHOW TBLPROPERTIES"):
                rows = [("delta.enableChangeDataFeed", "true" if feed else "false")]
            return types.SimpleNamespace(collect=lambda: rows)
        return types.SimpleNamespace(sql=sql)

    def test_round0s_sequence_state_on_the_bound_is_cleared_and_the_round_runs(self):   # the B33 repro: round 0 then 1
        from lfc_log_silver import flowthrough
        policy = routing.Policy(LOG, fast_events_per_s=1)
        kept = [("t", "gateway_cursor", "05", None)]   # round 0 saved the snapshot's cursor (a sequence) for t
        seen = []
        got = flowthrough.step(self.round0_session(kept, True, seen), "`c`.`s`", {"t": self.group_src()},
                               Position("log_version", "9"), policy)
        self.assertIn("routes", got)
        updates = [q for q in seen if q.startswith("UPDATE `c`.`s`._log_silver SET position = NULL")]
        self.assertEqual(len(updates), 1)
        self.assertIn("'t'", updates[0])   # the state's sequence position is cleared: the reads start from the log

    def test_hybrid_rounds_state_is_cleared_for_its_merge_table_not_its_auto_cdc_one(self):
        from unittest import mock

        from lfc_log_silver import flowthrough
        policy = routing.Policy(LOG, fast_events_per_s=1)
        prev = {"h": ({"silver": "auto_cdc"}, 0, 1000.0), "t": ({"silver": "merge_round"}, 0, 1000.0)}
        kept = [("h", "gateway_cursor", "05", None), ("t", "gateway_cursor", "05", None)]
        seen = []
        with mock.patch.object(flowthrough, "load", lambda *_: dict(prev)):
            flowthrough.step(self.round0_session(kept, True, seen), "`c`.`s`", {"t": self.group_src()},
                             Position("log_version", "9"), policy)
        updates = [q for q in seen if q.startswith("UPDATE `c`.`s`._log_silver SET position = NULL")]
        self.assertEqual(len(updates), 1)
        self.assertIn("'t'", updates[0])
        self.assertNotIn("'h'", updates[0])   # the AUTO CDC pipeline's own state is not touched

    def test_a_log_without_the_feed_is_still_refused_merge_and_hybrid(self):   # the old deployments (made before #356)
        from unittest import mock

        from lfc_log_silver import flowthrough
        policy = routing.Policy(LOG, fast_events_per_s=1)
        kept = [("t", "gateway_cursor", "05", None)]
        with self.assertRaisesRegex(ValueError, "t kept before the version bound.*DROP SCHEMA `c`.`s` CASCADE"):
            flowthrough.step(self.round0_session(kept, False, []), "`c`.`s`", {"t": src()}, Position("log_version", "9"), policy)
        prev = {"h": ({"silver": "auto_cdc"}, 0, 1000.0), "t": ({"silver": "merge_round"}, 0, 1000.0)}
        kept2 = [("h", "gateway_cursor", "05", None), ("t", "gateway_cursor", "05", None)]
        with mock.patch.object(flowthrough, "load", lambda *_: dict(prev)):
            with self.assertRaises(ValueError) as got:
                flowthrough.step(self.round0_session(kept2, False, []), "`c`.`s`", {"t": src()},
                                 Position("log_version", "9"), policy)
        self.assertNotIn("DROP SCHEMA", str(got.exception))   # a hybrid schema: the merge tables only, table by table

    def test_a_version_table_is_kept_by_its_merge_or_its_group_not_by_a_view(self):
        route = types.SimpleNamespace(silver="merge_round", group="", history=False)
        self.assertEqual(silver.from_route(self.src(by_version=True), route).method, "merge")
        shared = types.SimpleNamespace(silver="shared", group="0", history=False)
        self.assertEqual(silver.from_route(self.src(by_version=True), shared).method, "shared")
        view = types.SimpleNamespace(silver="view", group="", history=False)
        with self.assertRaisesRegex(ValueError, "view"):
            silver.from_route(self.src(by_version=True), view)
        hist = types.SimpleNamespace(silver="merge_round", group="", history=True)   # SCD type 2 is kept on the bound too
        self.assertTrue(silver.from_route(self.src(by_version=True), hist).history)

    def test_a_table_group_is_read_by_version_member_by_member(self):
        from lfc_change_source.group_log import GroupLog
        from lfc_log_silver import flowthrough
        got = flowthrough._keyed({"t": GroupLog.of({"p1": src()})})["t"]   # gateway-staged: on the bound
        self.assertTrue(got.by_version)
        self.assertTrue(all(p.by_version for p in got.parts.values()))
        self.assertEqual(silver.late_of(got), 1)   # its rows keep a _seq (the late group guard), no side table
        off = flowthrough._keyed({"t": GroupLog.of({"p1": lsn()})})["t"]   # a sequence-path round: not read so
        self.assertFalse(getattr(off, "by_version", False))


class PerMemberView(unittest.TestCase):
    def test_a_one_member_group_view_is_the_members_table_without_source(self):
        """A per-member table on the bound: a one-member group whose view has the member's columns and no _source (the
        case column and the typed _source are both gone); the group's table and MERGE are the same as a group's."""
        from lfc_change_source.cdc_log import CdcLog
        from lfc_change_source.group_log import GroupLog
        src = CdcLog("db.s.a", "`c`.`s`.`cdc_log`", "a", "db.s.a", keys=["id"],
                     columns={"id": "BIGINT", "v": "STRING"}, seq="lsn")
        g = GroupLog.of({"db.s.a": src})
        g.own_view = True
        t = silver.Table(g, "shared", group="0")
        v = silver.shared_view_sql(t, "`c`.`s`", "`c`.`s`.`a`")
        self.assertNotIn("_source", v)                       # no case column, no typed _source
        self.assertNotIn("CASE destination", v)
        self.assertIn("CAST(data:`id` AS BIGINT) AS `id`, CAST(data:`v` AS STRING) AS `v` FROM `c`.`s`.`_latest_merged_0` "
                      "WHERE destination IN ('db.s.a') AND NOT coalesce(deleted, false)", v)
        have = {"a": {"id": "bigint", "v": "string"}}   # the view's columns: the member's, no _source
        self.assertEqual(silver.schema_changed(None, {"a": t}, "`c`.`s`", objs={n: {"columns": c} for n, c in have.items()}), [])
        self.assertEqual(silver.schema_changed(None, {"a": silver.Table(g, "shared", group="0")}, "`c`.`s`",
                                               objs={"a": {"columns": {"id": "bigint"}}}), ["a"])
        g.own_view = False
        shared = silver.shared_view_sql(silver.Table(g, "shared", group="0"), "`c`.`s`", "`c`.`s`.`a`")
        self.assertIn("_source", shared)                     # a group's own view keeps it


class VersionGroup(unittest.TestCase):
    """A table group (N=2 tenants) on the version bound: the B13 repro at group level, on fakes. Each tenant's events
    land in log commits (files), interleaved in sequence; a round reads the commits it hasn't applied, each tenant
    bounded by its own version, with its snapshot's sequence as the floor; a row keeps its seq (the group's late
    guard: an event applies only when newer than the row's), a delete as a marker. The rule is modelled row by row
    here (the SQL's shape is asserted in test_shape); the Spark run is the late group test (test_late.py)."""

    def member(self, tenant: str):
        return from_gateway(tenant, "`c`.`s`.`cdc_log`", dict(ENTRY, id="t001"), f"{tenant}.public.t001")

    def group(self):
        from lfc_change_source.group_log import GroupLog
        from lfc_log_silver import flowthrough
        return flowthrough._keyed({"t001": GroupLog.of({"t1": self.member("t1"), "t2": self.member("t2")})})["t001"]

    def test_shape(self):
        from lfc_change_source.contract import Position
        g = self.group()
        v = lambda n: Position("log_version", str(n))   # noqa: E731
        s = silver.shared_changes_sql([g], {"t1": v(1), "t2": v(1)}, {"t1": v(2), "t2": v(2)},
                                      {"t2.public.t001": Position("lsn", "100")})
        self.assertIn("table_changes('`c`.`s`.`cdc_log`', 2, 2)", s)
        self.assertIn("_commit_version > coalesce(try_element_at(map(", s)
        self.assertIn("try_element_at(map('t2.public.t001', '" + "100".zfill(40) + "'), destination)", s)   # a gateway cursor: text
        self.assertNotIn("_seq > ", s.split("FROM ", 1)[1].split("WHERE", 1)[0])   # no sequence cut on the feed's rows

    def test_a_history_round_with_no_change_landed_reads_no_change(self):
        """rounds.silver on a gateway group whose log holds only snapshot rows (or none): newest() reads the log's change
        rows, so `to` has no member. The first pass builds the history from the snapshot alone (no change read), and a
        later round with nothing landed reads none either. Through history.statements, as silver_round runs it."""
        import json
        from lfc_change_source.contract import Position
        from lfc_log_silver import history
        t = silver.Table(src=self.group(), method="merge",
                         snapshot_table={"t1": "`c`.`snap`.`t1`", "t2": "`c`.`snap`.`t2`"},
                         position={"t1": Position("gateway_cursor", "05"), "t2": Position("gateway_cursor", "05")})
        sess = types.SimpleNamespace(sql=lambda q: types.SimpleNamespace(collect=lambda: []))
        first = history.statements(sess, {"t001": t}, "`c`.`s`", {}, first=True, kept={})
        self.assertNotIn("table_changes", first["t001__history"])
        self.assertIn("`c`.`snap`.`t1`", first["t001__history"])   # the snapshot's rows are the first versions
        kept = {"t001__history": ("log_version", json.dumps({"t1": "9", "t2": "9"}, sort_keys=True))}
        later = history.statements(sess, {"t001": t}, "`c`.`s`", {}, first=False, kept=kept)
        self.assertNotIn("table_changes", later["t001__history"])

    def test_b13_two_tenants_every_event_applied_and_the_guard_holds(self):
        # (commit, tenant, key, seq, operation, value), in landing order; commit 1 = round A's files, commit 2 = round B
        commits = {1: [("t1", 1, 1520960, "update", "x"), ("t1", 2, 1520941, "create", "a"),
                       ("t2", 2, 150, "create", "q")],
                   2: [("t1", 1, 1520950, "update", "y"),       # older than t1/1's 1520960: must not overwrite
                       ("t1", 3, 1520945, "create", "b"),       # below round A's max, a new key: must apply
                       ("t2", 1, 100, "create", "p"),           # at t2's snapshot floor: in the snapshot already
                       ("t2", 7, 300, "create", "z"),           # past the floor, new: applies
                       ("t2", 2, 200, "delete", None)],         # t2/2's delete
                   3: [("t2", 2, 120, "create", "late")]}       # older than t2/2's delete: must not resurrect it
        snapshot = {("t2", 1): ("snap", None)}                   # a row at the floor (seq None: its rows are the snapshot's)
        floor = {"t2": 100}
        state = {k: v for k, v in snapshot.items()}

        def round_(lo, hi):   # one group round: each tenant's commits after lo[t] up to hi, over its floor, guarded
            staged = {}
            for c, rows in commits.items():
                for t, k, seq, op, val in rows:
                    if c <= lo[t] or c > hi[t]:
                        continue
                    if t in floor and seq <= floor[t]:
                        continue
                    if (t, k) not in staged or seq > staged[(t, k)][0]:
                        staged[(t, k)] = (seq, op, val)
            for key, (seq, op, val) in staged.items():
                have = state.get(key)
                if have is not None and have[1] is not None and have[1] >= seq:
                    continue                                       # the row's own seq: a late older event changes nothing
                state[key] = (("deleted" if op == "delete" else val), seq)

        # the repro: round A reads commit 1 (t1 to 1; t2 to 1); land; round B reads commit 2 (both to 2); round C commit 3
        round_({"t1": 0, "t2": 0}, {"t1": 1, "t2": 1})
        round_({"t1": 1, "t2": 1}, {"t1": 2, "t2": 2})
        round_({"t1": 2, "t2": 2}, {"t1": 3, "t2": 3})
        live = {k: v[0] for k, v in state.items() if v[0] != "deleted"}
        self.assertEqual(live, {("t1", 1): "x", ("t1", 2): "a", ("t1", 3): "b", ("t2", 1): "snap", ("t2", 7): "z"})
        self.assertEqual(state[("t2", 2)][0], "deleted")
        round_({"t1": 3, "t2": 3}, {"t1": 3, "t2": 3})                # re-applied: nothing moves
        self.assertEqual({k: v[0] for k, v in state.items() if v[0] != "deleted"}, live)

    def test_an_auto_cdc_table_in_a_bound_round_is_not_read_by_version(self):
        """A hybrid round: the merge table is read by version, its AUTO CDC (hot) table keeps its source as it is."""
        from lfc_change_source.group_log import GroupLog
        from lfc_log_silver import flowthrough
        srcs = flowthrough._keyed({"a": GroupLog.of({"t1": self.member("t1")}),
                                   "h": GroupLog.of({"t1": self.member("t1")})}, True, {"h"})
        self.assertTrue(srcs["a"].by_version)
        self.assertFalse(getattr(srcs["h"], "by_version", False))
        self.assertFalse(any(getattr(p, "by_version", False) for p in srcs["h"].parts.values()))

    def test_a_sequence_position_on_the_bound_is_refused_not_read_as_a_version(self):
        from lfc_change_source.contract import Position
        g = self.group()
        with self.assertRaisesRegex(ValueError, "rebuild the table group"):
            silver.shared_changes_sql([g], {"t1": Position("lsn", "5"), "t2": Position("lsn", "5")},
                                      {"t1": Position("log_version", "2"), "t2": Position("log_version", "2")})


class PerMemberModel(unittest.TestCase):
    """Pure-Python models (no Spark) of a keyed table kept per member on the version bound: a one-member group, its rows'
    _seq and delete markers (new), against the old per-member layout (a side table __seen, the sequence position)."""

    @staticmethod
    def staged(commits, lo, hi, floor=None):
        """One round: each key's newest change among the commits after lo up to hi, above the snapshot floor."""
        out = {}
        for c, rows in commits.items():
            if c <= lo or c > hi:
                continue
            for k, seq, op, val in rows:
                if floor is not None and seq <= floor:
                    continue
                if k not in out or seq > out[k][0]:
                    out[k] = (seq, op, val)
        return out

    def test_b13_per_member_nothing_skipped_when_a_land_is_between_the_files(self):
        """Member t1's two files per round with interleaved sequences; round A reads commit 1, a land writes commit 2
        (a lower sequence than commit 1's newest), round B reads commit 2. Every event must be applied: the final rows are
        the fold of all commits (each key's newest change), on the bound (each round bounded by commit version)."""
        commits = {1: [(1, 1520960, "update", "x"), (2, 1520941, "create", "a")],        # file 1 of round A
                   2: [(1, 1520950, "update", "y"), (3, 1520945, "create", "b")]}        # file 2, landed between
        state = {}
        for lo, hi in ((0, 1), (1, 2)):   # round A, then round B after the land
            for k, (seq, op, val) in self.staged(commits, lo, hi).items():
                have = state.get(k)
                if have is not None and have[1] >= seq:
                    continue   # the row's own _seq: an older change never overwrites
                state[k] = (None if op == "delete" else val, seq)
        ideal = {}
        for rows in commits.values():
            for k, seq, op, val in rows:
                if k not in ideal or seq > ideal[k][1]:
                    ideal[k] = (val, seq)
        self.assertEqual({k: v[0] for k, v in state.items()}, {k: v[0] for k, v in ideal.items()})
        self.assertEqual(state[1], ("x", 1520960))   # key 1's newest is commit 1's: the later-landed lower "y" is refused
        self.assertEqual(state[3], ("b", 1520945))                               # below commit 1's max, a new key: applied

    def test_the_snapshot_handoff_gives_the_same_rows_in_both_layouts(self):
        """The old per-member layout (a plain table, __seen holding each key's newest sequence) and the one-member group
        on the bound (a row's _seq, a delete marker, the snapshot's floor per key) end with the same live rows for the
        same snapshot and events, round by round."""
        floor = 10
        snapshot = {1: "s1", 2: "s2"}                       # every snapshot row is at or below the floor
        commits = {1: [(1, 12, "update", "a"), (1, 11, "update", "b")],   # same commit, lower sequence: not the newest
                   2: [(2, 15, "delete", None)],
                   3: [(1, 9, "update", "old"),              # below the floor: in the snapshot already
                       (2, 13, "update", "late"),            # older than key 2's delete: must not resurrect it
                       (3, 20, "create", "n")]}
        rounds = [(0, 1), (1, 2), (2, 3)]

        def old_layout():
            table, seen = dict(snapshot), {}
            for lo, hi in rounds:
                for k, (seq, op, val) in self.staged(commits, lo, hi, floor).items():
                    if seq <= seen.get(k, floor):
                        continue
                    seen[k] = seq
                    if op == "delete":
                        table.pop(k, None)
                    else:
                        table[k] = val
            return table

        def bound_group():
            rows = {k: (v, None) for k, v in snapshot.items()}   # (value, _seq); None: the snapshot's own row
            for lo, hi in rounds:
                for k, (seq, op, val) in self.staged(commits, lo, hi, floor).items():
                    have = rows.get(k)
                    if have is not None and have[1] is not None and have[1] >= seq:
                        continue   # the row's own _seq: a late older change never applies
                    rows[k] = (None, seq) if op == "delete" else (val, seq)   # a delete is a marker row
            return {k: v[0] for k, v in rows.items() if v[0] is not None}

        self.assertEqual(old_layout(), bound_group())
        self.assertEqual(bound_group(), {1: "a", 3: "n"})


class HybridRoundModel(unittest.TestCase):
    """B13 in a hybrid gateway round (merge table + AUTO CDC table), pure Python: the merge table's round on the sequence
    path (each round bounded by the max sequence it read) skips a lower-sequence event that lands between two rounds;
    on the version bound (each round bounded by the commit version) it is applied. The hot table's stream reads every
    commit, so it applies the same events with no batch bound."""

    COMMITS = {1: [(1, 1520960, "update", "x"), (2, 1520941, "create", "a")],   # file 1 of round A
               2: [(1, 1520950, "update", "y"), (3, 1520945, "create", "b")]}   # file 2, landed between A and B

    @classmethod
    def fold(cls, rounds_of_events):
        state = {}
        for events in rounds_of_events:
            for k, seq, op, val in events:
                have = state.get(k)
                if have is not None and have[1] >= seq:
                    continue   # the row's own _seq: an older change never overwrites
                state[k] = (None if op == "delete" else val, seq)
        return {k: v[0] for k, v in state.items() if v[0] is not None}

    @classmethod
    def ideal(cls):
        best = {}
        for rows in cls.COMMITS.values():
            for k, seq, op, val in rows:
                if k not in best or seq > best[k][1]:
                    best[k] = (None if op == "delete" else val, seq)
        return {k: v[0] for k, v in best.items() if v[0] is not None}

    def test_b13_merge_table_on_the_sequence_path_skips_the_late_lower_events(self):
        """The repro: round A reads commit 1 and bounds by its max sequence (1520960); commit 2 lands lower; round B
        reads only sequences above that bound, so 'y' and 'b' are skipped for good."""
        a = [e for c in (1,) for e in self.COMMITS[c]]
        bound_a = max(seq for _, seq, _, _ in a)
        b = [e for e in self.COMMITS[2] if e[1] > bound_a]
        self.assertEqual(self.fold([a, b]), {1: "x", 2: "a"})   # 'b' (new key, below round A's max) is never applied
        self.assertNotEqual(self.fold([a, b]), self.ideal())

    def test_the_merge_table_on_the_version_bound_applies_every_event(self):
        """On the bound: round A reads commit 1, round B reads commit 2 (each by commit version): nothing is skipped."""
        self.assertEqual(self.fold([self.COMMITS[1], self.COMMITS[2]]), self.ideal())
        self.assertEqual(self.ideal()[1], "x")   # the later-landed lower 'y' is refused by the row's own _seq

    def test_the_hot_stream_applies_every_commit_with_no_batch_bound(self):
        """The AUTO CDC pipeline reads the log as a stream: each commit once, in commit order, every event applied by
        sequence_by, so the same rows as the bound's fold, whatever the round boundaries."""
        stream = [e for c in sorted(self.COMMITS) for e in self.COMMITS[c]]
        self.assertEqual(self.fold([stream]), self.ideal())


class HotOnTheBound(unittest.TestCase):
    """A hybrid round's hot table: exempt from the version read only while its method is AUTO CDC (a collated key is a
    MERGE, read by version); a table leaving the hot list is held on its unversioned source."""

    def test_a_collated_hot_table_is_read_by_version_as_a_merge(self):
        from lfc_log_silver import flowthrough
        plain = dict(fq="c.s.cdc_log", keys=["id"], columns={"id": "INT"}, destination="d.t1", seq="lsn")
        collated = dict(plain, collations={"id": "UTF8_LCASE"}, columns={"id": "STRING"})
        srcs = flowthrough._keyed({"h": types.SimpleNamespace(**plain), "c": types.SimpleNamespace(**collated)}, True,
                                  {"h", "c"})
        self.assertFalse(getattr(srcs["h"], "by_version", False))    # auto_cdc: the pipeline's
        self.assertTrue(getattr(srcs["c"], "by_version", False))    # collated: a merge, by version

    def test_a_table_leaving_its_hot_list_is_held_on_its_unversioned_source(self):
        """Its cell is shared now (not in the hot list), so it is read by version; its route says AUTO CDC (held until
        its pipeline drops it): the held Table takes the unversioned source, no version read on an AUTO CDC table."""
        from lfc_change_source.contract import Position
        from lfc_change_source.group_log import GroupLog
        from lfc_log_silver import flowthrough
        from lfc_routing.routing import Policy, Route
        g = GroupLog.of({"t1": VersionGroup().member("t1")})
        prev = {"a": ({"silver": "auto_cdc", "group": "", "class": "small_fast", "log": "`c`.`s`.`cdc_log`", "shards": 1,
                       "why": "", "snapshot_by": "qbc", "history": False, "method": "auto_cdc"}, 0, 0)}
        route = Route(table="c.s.a", cls="small_fast", log="`c`.`s`.`cdc_log`", silver="shared", group="0")
        policy = Policy(shared_log="`c`.`s`.`cdc_log`", engine="sqlserver", snapshot_method="volume", snapshot_small="",
                        history=(), silver_chosen={"a": "shared"}, own_table={})
        session = types.SimpleNamespace()
        from unittest import mock
        with mock.patch.object(flowthrough, "measure", lambda *a, **k: (0.0, prev, {}, {})), \
                mock.patch.object(flowthrough, "save"), mock.patch.object(flowthrough, "record_round", lambda *a, **k: {}), \
                mock.patch.object(flowthrough, "_move"), mock.patch.object(flowthrough, "_to_append"), \
                mock.patch.object(flowthrough.silver, "state", lambda *a: {}), \
                mock.patch.object(flowthrough.silver_round, "run", return_value={}) as run:
            got = flowthrough.step(session, "c.s", {"a": g}, {"t1": Position("log_version", "9")}, policy,
                                   routes={"a": route}, bound=True)
        self.assertEqual(got["held"][0]["table"], "a")
        tables = run.call_args.args[1]
        self.assertEqual(tables["a"].method, "auto_cdc")
        self.assertFalse(getattr(tables["a"].src, "by_version", False))


    def test_a_hybrid_refusal_names_only_the_merge_tables_and_leaves_the_hot_tables_alone(self):
        """A schema with an AUTO CDC table: the refusal names the merge and shared tables, their views, group table,
        __history and state rows; never DROP SCHEMA, never a hot table (its pipeline publishes it)."""
        from unittest import mock

        from lfc_change_source.contract import Position
        from lfc_change_source.group_log import GroupLog
        from lfc_log_silver import flowthrough
        from lfc_routing.routing import Policy
        prev = {"h": ({"silver": "auto_cdc", "group": "", "history": False}, 0, 0),
                "m": ({"silver": "merge", "group": "", "history": True}, 0, 0),
                "s": ({"silver": "shared", "group": "0", "history": False}, 0, 0)}
        g = GroupLog.of({"m": VersionGroup().member("t1")})
        policy = Policy(shared_log="`c`.`s`.`cdc_log`", engine="sqlserver", snapshot_method="volume", snapshot_small="",
                        history=(), silver_chosen={}, own_table={})
        with mock.patch.object(flowthrough, "measure", lambda *a, **k: (0.0, prev, {}, {})), \
                mock.patch.object(flowthrough.silver, "state", lambda *a: {"m": ("gateway_cursor", "05", None)}):
            with self.assertRaises(ValueError) as cm:
                # a log without the change data feed (made before the bound): refused with the hybrid rebuild
                flowthrough.step(types.SimpleNamespace(sql=lambda q: types.SimpleNamespace(collect=lambda: [])),
                                 "c.s", {"m": g}, {"m": Position("log_version", "9")}, policy, bound=True)
        msg = str(cm.exception)
        self.assertNotIn("DROP SCHEMA", msg)
        self.assertNotIn("`h`", msg)                                      # the hot table stays
        self.assertIn("DROP TABLE IF EXISTS c.s.`m`", msg)
        self.assertIn("DROP TABLE IF EXISTS c.s.`m__history`", msg)
        self.assertIn("DROP VIEW IF EXISTS c.s.`s`", msg)
        self.assertIn("DROP TABLE IF EXISTS c.s.`_latest_merged_0`", msg)
        self.assertIn("DELETE FROM c.s._log_silver WHERE target IN", msg)
        self.assertIn("DELETE FROM c.s._flowthrough WHERE name IN ('m', 's')", msg)


class OrderedCursor(unittest.TestCase):
    def test_a_gateway_cursor_orders_as_its_number_on_the_bound(self):
        """'9' sorts before '10': the bound's group SQL pads the cursor's text on both sides of every compare."""
        from lfc_change_source import cdc_log
        self.assertEqual(cdc_log.ordered_value("gateway_cursor", "9"), "0" * 39 + "9")
        self.assertLess(cdc_log.ordered_value("gateway_cursor", "9"), cdc_log.ordered_value("gateway_cursor", "10"))
        self.assertEqual(cdc_log.ordered_value("lsn", "9"), "9")
        self.assertEqual(cdc_log.ordered("lsn", "x"), "x")
        q = cdc_log.ordered("gateway_cursor", cdc_log.SEQUENCES["gateway_cursor"])
        self.assertEqual(q, "lpad(value:cursor.sequence::STRING, 40, '0')")


class GroupSeqType(unittest.TestCase):
    def test_a_text_sequence_group_keeps_a_string_seq_value(self):
        from lfc_change_source.group_log import GroupLog
        from lfc_log_silver import flowthrough
        from lfc_log_silver.silver import Table, _seq_type
        m = VersionGroup().member("t1")   # a gateway's text sequence (gateway_cursor): on the bound, a string _seq
        g = flowthrough._keyed({"t": GroupLog.of({"t1": m})})["t"]
        self.assertEqual(_seq_type([Table(g, "shared", group="0")]), "STRING")
        m2 = lsn("t2")   # a numeric sequence, not gateway-staged: off the bound, its integer
        g2 = flowthrough._keyed({"t": GroupLog.of({"t2": m2})})["t"]
        self.assertIsNone(_seq_type([Table(g2, "shared", group="0")]))   # not late: no _seq off the bound
