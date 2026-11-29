"""statschema's model readers, no database: roles (build order, each table's role) and signals (the signals: block,
a source's numbers, the comment a signal leaves and its parameters read back, the rate a row is marked at).

    uv run --no-project --with pyyaml --with sqlglot python -m unittest skills/lfc-source-statschema/tests/test_readers.py
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from statschema import signals  # noqa: E402
from statschema.tools import roles  # noqa: E402


class Refs(unittest.TestCase):
    def test_tables_columns_joins_and_a_repeated_alias(self):
        from statschema.query.refs import refs
        r = refs("SELECT a.id FROM all_accounts a JOIN all_txns t ON a.lob = t.lob")
        self.assertEqual(r["tables"], {"a": "all_accounts", "t": "all_txns"})
        self.assertIn(("a", "id"), r["columns"])
        self.assertEqual(r["joins"], [{"right": "t", "on": True, "eq": [(("a", "lob"), ("t", "lob"))]}])
        r = refs("WITH a AS (SELECT * FROM all_x t), b AS (SELECT * FROM all_y t) SELECT * FROM a JOIN b ON a.k = b.k")
        self.assertTrue({"all_x", "all_y"} <= set(r["names"]))              # both kept, though both are `t`
        with self.assertRaises(ValueError):
            refs("SELECT FROM WHERE (")


class Roles(unittest.TestCase):
    def test_build_order_and_roles(self):
        r = roles("tpch")
        self.assertEqual(set(r), {"region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"})
        order = list(r)
        for parent, child in (("region", "nation"), ("nation", "supplier"), ("orders", "lineitem"), ("part", "partsupp")):
            self.assertLess(order.index(parent), order.index(child), (parent, child))
        self.assertEqual(r["lineitem"], "fact")
        self.assertTrue(all(roles(m) for m in ("tpcb", "tpcc", "tpcds", "tpce", "tpcdi")))


class Signals(unittest.TestCase):
    def test_spec_comment_parameters(self):
        sigs = signals.spec("tpcc")
        self.assertTrue(sigs)
        s = sigs[0]
        nums = ",".join(["2"] * len(s["parameters"]))
        text = "lfc:rows=3 " + signals.TAG + signals.comment("tpcc", s["name"], nums)
        self.assertEqual(signals.parameters(text, s["name"]), dict.fromkeys(s["parameters"], 2))
        self.assertIsNone(signals.parameters(text, "another_signal"))
        self.assertEqual(signals.split("tpcc", nums), {s["name"]: nums})

    def test_expected_rate_renames_columns(self):
        rule = {"rule": {"per_mille": "k % 7", "causes": [{"when": "k > 3", "add": "{extra}"}],
                         "formulas": {"extra": "5"}}}
        self.assertEqual(signals.expected_rate(rule, {"k": "key_id"}),
                         "(((key_id % 7) + CASE WHEN (key_id > 3) THEN ((5)) ELSE 0 END) / 1000.0)")


if __name__ == "__main__":
    unittest.main()
