"""lfc_routing.rounds offline: a round from the tables on a fake session: the latest introspection of two tenants, the
log's counts against the last round's, an override, the repeating tables as one row each, routing_plan and
routing_observed written for round n.

    python3 -m unittest skills/lfc-routing/tests/test_rounds.py
"""
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
for s in ("lfc-routing", "lfc-medallion", "lfc-change-source", "lfc-source-catalog"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", s, "scripts"))
from lfc_routing import rounds  # noqa: E402

DOC = {"tables": [{"name": "orders", "columns": [{"name": "id", "type": "integer", "primary_key": True}]},
                  {"name": "hits", "columns": [{"name": "url", "type": "string"}]}]}
STATS = {"tables": [{"name": "orders", "row_count": 100, "data_size_bytes": 8192}, {"name": "hits", "row_count": 5}]}


class Session:
    def __init__(self, tenants=("t1", "t2")):
        self.seen, self.tenants = [], tenants

    def sql(self, q):
        self.seen.append(q)
        rows = []
        if "FROM `c`.`s`.routing_iteration" in q:
            rows = [{"n": 1}, {"n": 2}]
        elif "FROM `c`.`s`.introspection_runs" in q:   # every tenant's latest, one schema document sent once
            rows = [{"source": t, "run": 7, "h": "x", "schema_json": json.dumps(DOC) if i == 0 else None,
                     "stats_json": json.dumps(STATS)} for i, t in enumerate(self.tenants) if f"'{t}'" in q]
        elif "FROM `c`.`s`.routing_observed o" in q:
            rows = [{"source": "t1", "tbl": "orders", "events": 100, "at": 1000.0},
                    {"source": "t2", "tbl": "orders", "events": 100, "at": 1000.0}]
        elif "GROUP BY destination" in q:   # the whole log: other tenants' destinations too
            rows = [{"destination": f"{t}.app.orders", "n": 100 + 50_000} for t in self.tenants]
            rows.append({"destination": "other.app.orders", "n": 9})
        elif "FROM `c`.`s`.routing_decisions" in q:
            rows = [{"tbl": "hits", "override_cell": "merge_round"}]

        class R:
            def collect(self):
                return rows
        return R()


class Rounds(unittest.TestCase):
    def test_a_round_from_the_tables(self):
        s = Session()
        srcs = {"t1": {"log": "`c`.`s`.cdc_log", "prefix": "t1.app."}, "t2": {"log": "`c`.`s`.cdc_log", "prefix": "t2.app."}}
        plan = rounds.run_round(s, "`c`.`s`", srcs, now=1100.0)
        self.assertEqual(plan["round"], 2)
        self.assertEqual(plan["introspection_runs"], {"t1": 7, "t2": 7})
        self.assertEqual(sorted(plan["tables"]), ["hits", "orders"])          # 2 tenants x 2 tables: 2 rows
        self.assertEqual(plan["tables"]["orders"]["route"]["class"], "small_fast")   # 2 x 50,000 events in 100 s
        self.assertEqual(plan["tables"]["hits"]["route"]["silver"], "merge_round")   # the override
        self.assertEqual(plan["tables"]["hits"]["key"], "all_columns")
        ins = [q for q in s.seen if q.startswith("INSERT INTO `c`.`s`.routing_plan")]
        self.assertEqual(len(ins), 1)
        self.assertIn("(2, 'hits'", ins[0])
        self.assertIn('{"t1": 7, "t2": 7}', ins[0].replace("\\'", "'"))   # the introspection runs it came from
        obs = [q for q in s.seen if q.startswith("INSERT INTO `c`.`s`.routing_observed")]
        self.assertIn("(2, 't1', 'orders', '`c`.`s`.cdc_log', 50100, 1100.000)", obs[0])
        self.assertTrue(any(q.startswith("DELETE FROM `c`.`s`.routing_plan WHERE round = 2") for q in s.seen))
        # a decisions row for each planned table without one (hits has one): orders added, all NULL
        self.assertIn("INSERT INTO `c`.`s`.routing_decisions (tbl) VALUES ('orders')", s.seen)


class UpperSession(Session):
    """t2's log spells its destinations in upper case (as Oracle's do): its counts still go to the introspected names."""

    def sql(self, q):
        if "GROUP BY destination" in q:
            self.seen.append(q)
            rows = [{"destination": "t1.app.orders", "n": 100 + 50_000}, {"destination": "T2.APP.ORDERS", "n": 100 + 50_000}]

            class R:
                def collect(self):
                    return rows
            return R()
        return super().sql(q)


class CaseInsensitive(unittest.TestCase):
    def test_a_log_in_another_case_counts_for_its_table(self):
        s = UpperSession()
        srcs = {"t1": {"log": "`c`.`s`.cdc_log", "prefix": "t1.app."}, "t2": {"log": "`c`.`s`.cdc_log", "prefix": "T2.APP."}}
        plan = rounds.run_round(s, "`c`.`s`", srcs, now=1100.0)
        self.assertEqual(plan["tables"]["orders"]["route"]["class"], "small_fast")   # both tenants' events counted
        obs = [q for q in s.seen if q.startswith("INSERT INTO `c`.`s`.routing_observed")][0]
        self.assertIn("(2, 't2', 'orders', '`c`.`s`.cdc_log', 50100, 1100.000)", obs)
        self.assertNotIn("ORDERS'", obs)


class FixedQueries(unittest.TestCase):
    def test_two_sources_and_twenty_send_as_many_queries(self):
        sent = {}
        for k in (2, 20):
            s = Session(tuple(f"t{i}" for i in range(1, k + 1)))
            srcs = {t: {"log": "`c`.`s`.cdc_log", "prefix": f"{t}.app."} for t in s.tenants}
            plan = rounds.run_round(s, "`c`.`s`", srcs, now=1100.0)
            sent[k] = len(s.seen)
            self.assertEqual(plan["introspection_runs"], {t: 7 for t in s.tenants})
            obs = [q for q in s.seen if q.startswith("INSERT INTO `c`.`s`.routing_observed")]
            self.assertIn(f"(2, 't{k}', 'orders', '`c`.`s`.cdc_log', 50100, 1100.000)", obs[0])
            self.assertNotIn("'other'", obs[0])   # a destination of no source in the round: not counted
        self.assertEqual(sent[2], sent[20])

    def test_rows_go_in_statements_by_size(self):
        qs = rounds._inserts("INSERT INTO t VALUES ", [f"({i})" for i in range(1000)], limit=100)
        self.assertGreater(len(qs), 1)
        self.assertTrue(all(len(q) - len("INSERT INTO t VALUES ") <= 100 for q in qs))
        self.assertEqual(sum(q.count("(") for q in qs), 1000)
        self.assertEqual(rounds._inserts("INSERT INTO t VALUES ", []), [])

    def test_a_source_without_a_run_is_named(self):
        s = Session(("t1",))
        with self.assertRaisesRegex(ValueError, "t2: no introspection run yet"):
            rounds.run_round(s, "`c`.`s`", {t: {"log": "l", "prefix": f"{t}.app."} for t in ("t1", "t2")}, now=1.0)


if __name__ == "__main__":
    unittest.main()
