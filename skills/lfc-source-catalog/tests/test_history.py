"""lfc_source_catalog.history offline: rows from the documents, what changed between runs, which requests are
pending, run_pending's statements on a fake session (a run recorded, a failed one too).

    python3 -m unittest skills/lfc-source-catalog/tests/test_history.py
"""
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-change-source", "scripts"))
from lfc_source_catalog import history  # noqa: E402

S1 = {"tables": [{"name": "orders", "columns": [{"name": "id", "type": "integer", "native_type": "int", "primary_key": True},
                                                {"name": "amt", "type": "decimal", "native_type": "numeric(10,2)"}]},
                 {"name": "region", "columns": [{"name": "r", "type": "integer", "native_type": "int"}]}]}
T1 = {"tables": [{"name": "orders", "row_count": 1000}, {"name": "region", "row_count": 5}]}
S2 = {"tables": [{"name": "orders", "columns": [{"name": "id", "type": "integer", "native_type": "int", "primary_key": True},
                                                {"name": "amt", "type": "decimal", "native_type": "numeric(12,2)"},
                                                {"name": "note", "type": "string", "native_type": "text"}]},
                 {"name": "hits", "columns": [{"name": "url", "type": "string", "native_type": "text"}]}]}
T2 = {"tables": [{"name": "orders", "row_count": 4000}, {"name": "hits", "row_count": 9}]}


class History(unittest.TestCase):
    def test_rows(self):
        cols, stats = history.rows(S1, T1)
        self.assertEqual(cols[0], {"tbl": "orders", "ordinal": 1, "col": "id", "type": "integer", "native_type": "int",
                                   "not_null": False, "pk": True})
        self.assertEqual(len(cols), 3)
        self.assertEqual(stats[1], {"tbl": "region", "row_count": 5, "data_size_bytes": None})

    def test_changes(self):
        self.assertEqual(history.changes(None, (S1, T1)), [])
        self.assertEqual(history.changes((S1, T1), (S1, T1)), [])
        self.assertEqual(history.changes((S1, T1), (S2, T2)),
                         ["table added: hits", "table dropped: region", "orders: column added: note",
                          "orders.amt: type numeric(10,2) -> numeric(12,2)", "orders: rows 1,000 -> 4,000"])

    def test_pending(self):
        reqs = [{"n": 2, "source": "a"}, {"n": 1, "source": "a"}, {"n": 1, "source": "b"}, {"n": None, "source": "c"},
                {"n": 3, "source": None}]   # half-filled rows (from a dashboard) are skipped, not fatal
        self.assertEqual(history.pending(reqs, [{"run": 1, "source": "a"}]), [{"n": 1, "source": "b"}, {"n": 2, "source": "a"}])

    def test_run_pending_records_runs_and_failures(self):
        seen = []
        state = {"runs": []}

        class R:
            def __init__(self, rows):
                self.rows = rows

            def collect(self):
                return self.rows

        class Fake:
            def sql(self, q):
                seen.append(q)
                if "FROM `c`.`s`.introspection_request" in q:
                    return R([{"n": 1, "source": "good", "engine": "postgres", "database": "d", "src_schema": "app"},
                              {"n": 1, "source": "bad", "engine": "mysql", "database": None, "src_schema": "x"}])
                if "SELECT run, source" in q:
                    return R(state["runs"])
                return R([])

        def fake_introspect(session, src, engine, db, sch, service=None, via=None):
            if src == "bad":
                raise RuntimeError("no route to host")
            return S1, T1
        out = history.run_pending(Fake(), "`c`.`s`", introspect=fake_introspect)
        self.assertEqual([(o["source"], o["status"]) for o in out], [("good", "ok"), ("bad", "failed")])
        self.assertIn("no route to host", out[1]["error"])
        ins = [q for q in seen if q.startswith("INSERT INTO `c`.`s`.introspection_runs")]
        self.assertEqual(len(ins), 2)
        self.assertIn(json.dumps(S1), ins[0])   # the documents kept, as classify reads them
        self.assertTrue(any(q.startswith("INSERT INTO `c`.`s`.introspection_schema") for q in seen))

    def test_latest_each_in_one_query(self):
        seen = []

        class S:
            def sql(self, q):
                seen.append(q)
                # a later row carries its schema document's text, the rows sent in any order
                rows = [{"source": "b", "run": 3, "h": "x", "schema_json": None, "stats_json": json.dumps(T2)},
                        {"source": "c", "run": 4, "h": "y", "schema_json": json.dumps(S2), "stats_json": json.dumps(T2)},
                        {"source": "a", "run": 2, "h": "x", "schema_json": json.dumps(S1), "stats_json": json.dumps(T1)}]
                return type("R", (), {"collect": lambda self: rows})()
        got = history.latest_each(S(), "`c`.`s`", ["a", "b", "c", "d"])
        self.assertEqual(len(seen), 1)
        self.assertIn("source IN ('a', 'b', 'c', 'd')", seen[0])
        self.assertIn("status = 'ok'", seen[0])
        self.assertEqual({k: v[0] for k, v in got.items()}, {"a": 2, "b": 3, "c": 4})   # d: no run, left out
        self.assertEqual(got["b"][1], (S1, T2))   # a's schema document, b's own stats
        self.assertIs(got["a"][1][0], got["b"][1][0])   # parsed once
        self.assertEqual(history.latest_each(S(), "`c`.`s`", []), {})
        self.assertEqual(len(seen), 1)

    def test_ddl(self):
        d = history.ddl("`c`.`s`")
        self.assertEqual(len(d), 4)
        self.assertIn("enableChangeDataFeed", d[0])


if __name__ == "__main__":
    unittest.main()



def test_ensure_creates_only_the_missing_tables():
    ran = []

    class S:
        def sql(self, q):
            ran.append(q)
            rows = [("s", "introspection_runs", False)] if q.startswith("SHOW TABLES") else []
            return type("R", (), {"collect": lambda self: rows})()
    made = history.ensure(S(), "`c`.`s`", history.ddl("`c`.`s`"))
    assert "introspection_runs" not in made and len(made) == len(history.ddl("`c`.`s`")) - 1
    assert sum(q.startswith("CREATE") for q in ran) == len(made)
