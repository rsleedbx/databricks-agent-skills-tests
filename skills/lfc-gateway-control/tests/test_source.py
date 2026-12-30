"""Offline checks of lfc_gateway_control.source: the contract file it reads, the T-SQL it writes, the counts it parses,
the shape of a scale run. The SQL client is a fake script, so no database is needed.

    python3 -m unittest discover -s skills/lfc-gateway-control/tests
"""
import json
import os
import sys
import tempfile
import types
import unittest

import _paths  # noqa: F401
from lfc_gateway_control import source


def contract(d, **over):
    """A contract 1 file on disk (SQL Server, a fake sql_cmd unless given)."""
    base = {"contract": 1, "engine": "sqlserver", "host": "127.0.0.1", "port": 1433, "user": "lfc_user",
            "sql_cmd": "x"}
    base.update(over)
    path = os.path.join(d, "source.json")
    with open(path, "w") as f:
        json.dump(base, f)
    return path


class Contract(unittest.TestCase):
    def test_sql_runs_the_contracts_command_with_the_database(self):
        with tempfile.TemporaryDirectory() as d:
            echo = os.path.join(d, "echo.py")   # echoes its stdin and the database argument
            with open(echo, "w") as f:
                f.write("import sys\nsys.stdout.write(sys.stdin.read() + 'db=' + sys.argv[1] + '\\n')\n")
            path = contract(d, sql_cmd=f"{sys.executable} -I {echo}")
            out = source.Source(path).sql("SELECT 1;\nGO\n", "gwscale")
        self.assertIn("SELECT 1;", out)
        self.assertIn("db=gwscale", out)

    def test_refuses_another_engine_and_another_contract_version(self):
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaises(ValueError):
                source.Source(contract(d, engine="postgres", port=5432))
            with self.assertRaises(ValueError):
                source.Source(contract(d, contract=2))

    def test_default_client_needs_a_password_and_the_file_has_none_on_the_command_line(self):
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaises(ValueError):   # no sql_cmd and no password: nothing to run it with
                source.Source(contract(d, sql_cmd=None))
            path = contract(d, sql_cmd=None, password="secret")
            s = source.Source(path)
        self.assertTrue(s.cmd[-1].endswith("sql_client.py"))
        self.assertNotIn("secret", " ".join(s.cmd))
        self.assertEqual(s.env["SRC_CONTRACT"], os.path.realpath(path))


class Sql(unittest.TestCase):
    def test_counts_parse_and_names(self):
        out = "t\tc\ti\tn\n-\t-\t-\t-\nt00001\t100\t5050\t0\nt00002 95 5040 10\n(2 rows affected)\n"
        self.assertEqual(source.parse_counts(out), {"t00001": (100, 5050, 0), "t00002": (95, 5040, 10)})
        self.assertEqual(source.name(7), "t00007")

    def test_one_round_is_20_events_a_table(self):
        q = source.changes_sql(1, 2, 3)
        self.assertIn("1000 * 3 + k", q)                         # 5 inserts of new ids
        self.assertIn("BETWEEN 1 AND 10", q)                     # 10 updates
        self.assertIn("BETWEEN 10 * 3 + 11 AND 10 * 3 + 15", q)  # 5 deletes, a round's own ids
        self.assertEqual(source.EVENTS_A_ROUND, 20)

    def test_shape_blocks_by_share(self):
        self.assertEqual(source.shape(500), {"small_slow": (1, 375), "small_fast": (376, 437), "big_slow": (438, 475),
                                             "big_fast": (476, 500)})
        blocks = source.shape(60_000)
        self.assertEqual(sum(b - a + 1 for a, b in blocks.values()), 60_000)
        self.assertEqual((source.name(7), source.name(99_999)), ("t00007", "t99999"))   # five digits, always
        self.assertIn("RIGHT(CONCAT('00000', @i), 5)", source.changes_list_sql([7], 1))
        with self.assertRaises(ValueError):
            source.name(100_000)

    def test_a_shaped_round(self):   # every fast table, a fraction of the slow ones, a different set each round
        seen = []
        src = types.SimpleNamespace(sql=lambda q, db: seen.append(q))
        got = source.changes_shaped(src, "db", 500, 1, slow_fraction=0.1, fast_k=3)
        self.assertEqual(got["small_fast"], 62)
        self.assertEqual(got["big_fast"], 25)
        self.assertAlmostEqual(got["small_slow"], 37, delta=1)                  # ~10% of 375
        again = source.changes_shaped(src, "db", 500, 2, slow_fraction=0.1, fast_k=3)
        self.assertEqual(again["small_fast"], 62)
        fast = next(q for q in seen if "VALUES (376)" in q or "(376)," in q)
        self.assertIn("BETWEEN 1 AND 30", fast)                                  # fast_k 3: 30 updates


if __name__ == "__main__":
    unittest.main()
