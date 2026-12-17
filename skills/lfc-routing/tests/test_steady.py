"""lfc_routing.rounds.steady: a table moves to a new cell only after the plan proposed it steady_rounds rounds in a row,
so a burst doesn't move it out of its group and back (each move rebuilds it). The rates stay real: an idle round
proposes nothing new (crdb:TPC-C, 2026-12-16: holding the rate at the fast line made every held table look 1/8 of an
idle group's changes, and 8 of 9 left the group). Offline.

    python3 -m unittest skills/lfc-routing/tests/test_steady.py
"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
for s in ("lfc-routing", "lfc-medallion", "lfc-change-source", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", s, "scripts"))
from lfc_routing import rounds, tables  # noqa: E402
from lfc_routing.routing import Policy  # noqa: E402


class Steady(unittest.TestCase):
    def test_a_burst_keeps_a_table_in_its_group(self):   # busy for one round
        keep, why = rounds.steady({"stock": "merge_round"}, {"stock": "shared"}, {"stock": ["shared", "shared"]}, 3)
        self.assertEqual(keep, {"stock": "shared"})
        self.assertIn("proposed merge_round for 1 of the last 3 rounds: stays shared", why["stock"])

    def test_three_rounds_in_a_row_move_it(self):
        keep, why = rounds.steady({"stock": "merge_round"}, {"stock": "shared"},
                                  {"stock": ["merge_round", "merge_round"]}, 3)
        self.assertEqual((keep, why), ({}, {}))

    def test_an_idle_round_keeps_a_moved_table_where_it_is(self):   # the workload stopped: back to shared proposed once
        keep, _ = rounds.steady({"stock": "shared"}, {"stock": "merge_round"},
                                {"stock": ["merge_round", "merge_round"]}, 3)
        self.assertEqual(keep, {"stock": "merge_round"})

    def test_a_flapping_table_stays_put(self):   # proposed back and forth: never 3 in a row
        keep, _ = rounds.steady({"t": "merge_round"}, {"t": "shared"}, {"t": ["merge_round", "shared"]}, 3)
        self.assertEqual(keep, {"t": "shared"})

    def test_unchanged_new_or_off_is_left_alone(self):
        self.assertEqual(rounds.steady({"a": "shared"}, {"a": "shared"}, {}, 3), ({}, {}))   # the same cell
        self.assertEqual(rounds.steady({"b": "merge_round"}, {}, {}, 3), ({}, {}))   # no plan before: as proposed
        self.assertEqual(rounds.steady({"c": "merge_round"}, {"c": "shared"}, {}, 1), ({}, {}))   # off

    def test_the_default_is_three_rounds(self):
        self.assertEqual(Policy(shared_log="x").steady_rounds, 3)


class Flapping(unittest.TestCase):
    def test_a_proposal_changing_back_and_forth_is_flagged(self):   # a bursty table: shared, merge_round, shared, ...
        n, why = rounds.flapping({"t": "merge_round"}, {"t": ["shared", "merge_round", "shared", "merge_round",
                                                              "shared"]}, 6, 3)
        self.assertEqual(n, {"t": 5})
        self.assertIn("flapping: its proposed cell changed 5 times in the last 6 rounds (shared, merge_round", why["t"])

    def test_a_steady_or_moved_once_table_is_not(self):
        n, why = rounds.flapping({"a": "shared", "b": "merge_round", "c": "shared"},
                                 {"a": ["shared"] * 5, "b": ["shared", "shared", "merge_round", "merge_round"]}, 6, 3)
        self.assertEqual((n, why), ({"a": 0, "b": 1, "c": 0}, {}))   # c: new, no rounds before

    def test_only_the_last_rounds_count(self):   # flapped long ago, steady since
        n, why = rounds.flapping({"t": "shared"}, {"t": ["a", "b", "a", "b"] + ["shared"] * 5}, 6, 3)
        self.assertEqual((n, why), ({"t": 0}, {}))

    def test_the_defaults(self):
        p = Policy(shared_log="x")
        self.assertEqual((p.flap_rounds, p.flap_changes), (6, 3))
        self.assertIn("proposal_changes", tables.PLAN_COLUMNS)
        self.assertIn("proposal_changes", tables.PLAN_COMMENTS)
        self.assertEqual(tables.PLAN_TYPES["proposal_changes"], "INT")


class SteadyRound(unittest.TestCase):
    """rounds._steady on a plan, with routing_plan's rounds before it."""

    def run_steady(self, before_rounds, proposed):
        rows = [{"round": i + 1, "tbl": "t", "cell": cell, "proposed_cell": prop}
                for i, (cell, prop) in enumerate(before_rounds)]

        class S:
            def sql(self, q):
                out = rows if "SELECT round, tbl" in q else []
                return type("R", (), {"collect": lambda self: [dict(r) for r in out]})()
        tables_migrate, tables.migrate = tables.migrate, lambda session, schema: []
        try:
            plan = {"tables": {"t": {"route": {"silver": proposed, "group": "", "log": "l"}}}}
            rounds._steady(S(), "`c`.`s`", len(rows) + 1, plan, {})
        finally:
            tables.migrate = tables_migrate
        return plan["tables"]["t"]["route"]

    def test_a_flapping_table_is_held_and_says_so(self):
        r = self.run_steady([("shared", "shared"), ("shared", "merge_round"), ("shared", "shared"),
                             ("shared", "merge_round"), ("shared", "shared")], "merge_round")
        self.assertEqual((r["silver"], r["proposed_cell"], r["proposal_changes"]), ("shared", "merge_round", 5))
        self.assertIn("flapping: its proposed cell changed 5 times", r["why"])
        self.assertIn("stays shared until 3 in a row", r["why"])

    def test_a_steady_table_has_no_changes(self):
        r = self.run_steady([("shared", "shared")] * 3, "shared")
        self.assertEqual((r["silver"], r["proposal_changes"]), ("shared", 0))
        self.assertNotIn("why", r)


class PlanRow(unittest.TestCase):
    def test_the_row_carries_the_proposal_beside_the_cell(self):
        plan = {"tables": {"stock": {"role": "bridge", "route": {"class": "small_fast", "silver": "shared",
                                                                   "proposed_cell": "merge_round"}}}}
        row = tables.plan_rows(plan, round_=4)[0]
        self.assertEqual((row["cell"], row["proposed_cell"]), ("shared", "merge_round"))
        self.assertIn("proposed_cell", tables.PLAN_COMMENTS)


class InScope(unittest.TestCase):
    """rounds.in_scope: a round plans only the run's tables, not every table its introspection found (the run's own
    audit table, a replication table)."""

    def test_only_the_tables_in_scope_and_their_keys_to_each_other(self):
        schema = {"tables": [{"name": "Trade", "fk_constraints": [{"parent_table": "broker"}, {"parent_table": "audit"}],
                              "load_after": ["broker", "audit"]}, {"name": "broker"}, {"name": "audit"}]}
        stats = {"tables": [{"name": "Trade", "row_count": 3}, {"name": "audit", "row_count": 9}]}
        sc, st = rounds.in_scope((schema, stats), ["trade", "BROKER"])
        self.assertEqual([t["name"] for t in sc["tables"]], ["Trade", "broker"])
        self.assertEqual((sc["tables"][0]["fk_constraints"], sc["tables"][0]["load_after"]),
                         ([{"parent_table": "broker"}], ["broker"]))
        self.assertEqual([t["name"] for t in st["tables"]], ["Trade"])
        self.assertEqual(rounds.in_scope((schema, stats), None), (schema, stats))   # no scope: every table


class PlanCheck(unittest.TestCase):
    """rounds.plan_check: each routing round's plan checked before anything is built on it."""

    def plan(self, **routes):
        return {"tables": {t: {"route": r} for t, r in routes.items()}}

    def test_a_plan_that_keeps_the_runs_choices_passes_with_its_counts(self):
        p = self.plan(trade={"silver": "merge_round", "snapshot_by": "qbc"},
                      broker={"silver": "merge_round", "snapshot_by": "remote_query"})
        summary, problems = rounds.plan_check(p, ["Trade", "broker"], {"silver_chosen": {"trade": "merge_round"}})
        self.assertEqual(problems, [])
        self.assertIn("snapshot by: qbc 1, remote_query 1; cell: merge_round 2", summary)

    def test_extra_missing_and_choices_not_kept_are_problems(self):
        p = self.plan(trade={"silver": "shared", "snapshot_by": "qbc"}, audit={"silver": "shared", "snapshot_by": "qbc"},
                      x={})
        _, problems = rounds.plan_check(p, ["trade", "broker"], {"silver_chosen": {"trade": "merge_round"},
                                                                  "snapshot_small": "", "snapshot_method": "volume"})
        text = "; ".join(problems)
        for want in ("planned, not in scope: audit, x", "in scope, not planned: broker", "no route: x",
                     "silver method not the run's: trade shared (chosen merge_round)",
                     "snapshot not the run's volume: audit, trade"):
            self.assertIn(want, text)


if __name__ == "__main__":
    unittest.main()
