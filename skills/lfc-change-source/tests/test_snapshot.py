"""snapshot: the registry of snapshot methods by engine, its refusals and each engine's default."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
from lfc_change_source import SNAPSHOTS, qbc, snapshot


class RegistryTest(unittest.TestCase):
    def test_every_cell_is_well_formed(self):
        for m in snapshot.METHODS.values():
            self.assertTrue(set(m.engines) <= set(snapshot.ENGINES), m.name)
            for e in snapshot.ENGINES:
                c = snapshot.cell(m.name, e)
                self.assertIn(c.status, snapshot.STATUS, (m.name, e))
                self.assertTrue(c.note, (m.name, e))   # every cell says how, or why not
                self.assertEqual(bool(c.ran), c.status == "tested", (m.name, e))
                self.assertEqual(bool(c.exact), bool(c.exact_status), (m.name, e))
                self.assertEqual(bool(c.exact_ran), c.exact_status == "tested", (m.name, e))

    def test_qbc_cells_are_its_connector_engines(self):
        self.assertEqual(set(snapshot.engines("qbc")), set(qbc.ENGINES))

    def test_modules_registered(self):
        self.assertTrue(set(SNAPSHOTS) <= set(snapshot.METHODS))

    def test_refusals_say_why(self):
        self.assertEqual(snapshot.check("volume", "informix"), "")
        self.assertIn("no query-based connector", snapshot.check("qbc", "db2"))
        self.assertIn("not built yet", snapshot.check("jdbc", "cockroachdb"))
        self.assertEqual(snapshot.check("remote_query", "mysql"), "")   # run live through zerobus_debezium.vm
        self.assertEqual(snapshot.check("remote_query", "postgres"), "")   # run live through zerobus_debezium.vm
        with self.assertRaises(ValueError):
            snapshot.check("dump", "postgres")

    def test_replay_first_exact_where_only_it_runs(self):
        self.assertEqual(snapshot.read("volume", "postgres"), "replay")
        self.assertEqual(snapshot.read("volume", "cockroachdb"), "exact")   # the runs so far: AS OF SYSTEM TIME
        self.assertEqual(snapshot.read("remote_query", "oracle"), "replay")   # read after round 1 (zerobus_debezium.vm)
        self.assertEqual(snapshot.read("remote_query", "db2"), "")   # no connection type remote_query reads

    def test_defaults(self):
        self.assertEqual(snapshot.default(""), "qbc")
        self.assertEqual({e: snapshot.default(e) for e in snapshot.ENGINES},
                         {"cockroachdb": "volume", "yugabytedb": "volume", "postgres": "qbc", "mysql": "qbc",
                          "sqlserver": "qbc", "oracle": "qbc", "db2": "jdbc", "informix": "jdbc"})

    def test_small_defaults(self):   # routing's snapshot_small "auto": no job to start where the engine takes it
        self.assertEqual(snapshot.small_default(""), "remote_query")
        self.assertEqual({e: snapshot.small_default(e) for e in snapshot.ENGINES},
                         {"cockroachdb": "remote_query", "yugabytedb": "remote_query", "postgres": "remote_query",
                          "mysql": "remote_query", "sqlserver": "remote_query", "oracle": "remote_query",
                          "db2": "jdbc", "informix": "jdbc"})

    def test_an_exact_read_that_cant_be_done_is_shown_as_not_possible(self):
        c = snapshot.cell("remote_query", "cockroachdb")
        self.assertEqual(c.exact_status, "no")   # probed: CockroachDB's AS OF SYSTEM TIME can't go through remote_query
        row = next(x for x in snapshot.design().splitlines() if x.startswith("| `remote_query` |"))
        self.assertEqual(row.split("|")[2].strip(), "replay")
        self.assertEqual(snapshot.read("remote_query", "cockroachdb"), "replay")   # zerobus_debezium.vm --snap remote_query

    def test_table_has_a_row_a_method(self):
        t = snapshot.table()
        for n in snapshot.METHODS:
            self.assertIn(f"| `{n}` |", t)


if __name__ == "__main__":
    unittest.main()


class DocsTest(unittest.TestCase):
    def test_docs_tables_are_the_registry(self):   # python -m lfc_change_source.snapshot <repo root> rewrites them
        root = os.path.join(os.path.dirname(__file__), "..", "..", "..")
        for part, (rel, _) in snapshot.DOCS.items():
            with open(os.path.join(root, rel)) as f:
                text = f.read()
            self.assertEqual(snapshot.render(text, part), text, f"{rel} is stale")
