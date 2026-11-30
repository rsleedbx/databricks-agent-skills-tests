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
                if c.status != "no":
                    self.assertIn(c.position, snapshot.POSITIONS, (m.name, e))
                self.assertEqual(bool(c.ran), c.status == "tested", (m.name, e))

    def test_qbc_cells_are_its_connector_engines(self):
        self.assertEqual(set(snapshot.engines("qbc")), set(qbc.ENGINES))

    def test_modules_registered(self):
        self.assertTrue(set(SNAPSHOTS) <= set(snapshot.METHODS))

    def test_refusals_say_why(self):
        self.assertEqual(snapshot.check("files", "informix"), "")
        self.assertIn("no query-based connector", snapshot.check("qbc", "db2"))
        self.assertIn("not built yet", snapshot.check("remote_query", "postgres"))
        with self.assertRaises(ValueError):
            snapshot.check("dump", "postgres")

    def test_defaults(self):
        self.assertEqual(snapshot.default(""), "qbc")
        self.assertEqual({e: snapshot.default(e) for e in snapshot.ENGINES},
                         {"cockroachdb": "files", "yugabytedb": "files", "postgres": "qbc", "mysql": "qbc",
                          "sqlserver": "qbc", "oracle": "qbc", "db2": "jdbc", "informix": "jdbc"})

    def test_table_has_a_row_a_method(self):
        t = snapshot.table()
        for n in snapshot.METHODS:
            self.assertIn(f"| `{n}` |", t)


if __name__ == "__main__":
    unittest.main()
