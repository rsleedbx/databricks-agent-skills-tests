"""fanin_state.check_group_layout: a silver schema built before the table group kept _source is refused, one with
it (or without the table yet) passes. Offline: a fake session answering SHOW TABLES and DESCRIBE TABLE."""
import os
import sys
import types
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
from lfc_change_source import fanin_state  # noqa: E402


class Session:
    def __init__(self, tables: dict):
        self.tables = tables   # {table: [column names]}
        self.sqls = []

    def sql(self, q):
        self.sqls.append(q)
        if q.startswith("SHOW TABLES"):
            rows = [("s", t, False) for t in self.tables]
        elif q.startswith("DESCRIBE TABLE"):
            name = q.split(".")[-1].strip("`")
            rows = [(c, "string", None) for c in self.tables[name]] + [("", "", ""), ("# Partitioning", "", "")]
        else:
            raise AssertionError(q)
        return types.SimpleNamespace(collect=lambda: rows)


class GroupLayout(unittest.TestCase):
    def test_a_table_without_the_member_label_is_refused_with_the_rebuild(self):
        s = Session({"orders": ["id", "amount"]})
        with self.assertRaises(ValueError) as e:
            fanin_state.check_group_layout(s, "`c`.`silver`", ["orders"])
        self.assertIn("built without _source", str(e.exception))
        self.assertIn("DROP TABLE IF EXISTS `c`.`silver`.`orders`", str(e.exception))
        self.assertNotIn("DROP SCHEMA", str(e.exception))

    def test_a_schema_not_made_yet_has_nothing_to_check(self):
        class Missing:
            def sql(self, q):
                raise RuntimeError("[SCHEMA_NOT_FOUND] The schema `s` cannot be found.")
        fanin_state.check_group_layout(Missing(), "`c`.`silver`", ["orders"])

    def test_the_group_layout_and_a_table_not_built_yet_pass(self):
        s = Session({"orders": ["_source", "id", "amount"]})
        fanin_state.check_group_layout(s, "`c`.`silver`", ["orders", "customers"])


class Literal(unittest.TestCase):
    """fanin_state.lit: the SQL literal every module's _lit now is. Each case is the text the copies it replaced gave
    (the bool case excepted: zerobus_debezium.control quoted True as 'True'; now true)."""

    def test_values(self):
        cases = [(None, "NULL"), (True, "true"), (False, "false"), (0, "0"), (-7, "-7"), (1.5, "1.5"),
                 ("it's", "'it\\'s'"), ("a\\b", "'a\\\\b'"), ("", "''"), ("5", "'5'")]
        for v, want in cases:
            self.assertEqual(fanin_state.lit(v), want, repr(v))

    def test_intake_options_stay_quoted_text(self):
        # intake.remote_query's options: a number is text, as it always was (str() before lit), a bool is 'true'
        self.assertEqual(fanin_state.lit(str(5)), "'5'")
        self.assertEqual(fanin_state.lit(str(True).lower()), "'true'")

    def test_quoted_is_the_one_in_intake(self):
        from lfc_change_source import intake
        self.assertIs(intake.quoted, fanin_state.quoted)


if __name__ == "__main__":
    unittest.main()
