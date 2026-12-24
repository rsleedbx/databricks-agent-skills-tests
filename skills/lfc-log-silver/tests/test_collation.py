"""Collated keys offline: a source collation's Databricks name, the key typed with it in the log's columns, the
snapshot's key cast to it, a MERGE that sets it, and shared or AUTO CDC routes kept by MERGE.

    python3 -m unittest skills/lfc-log-silver/tests/test_collation.py
"""
import os
import sys
import types
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-change-source", "scripts"))
from lfc_change_source import collation  # noqa: E402
from lfc_change_source.cdc_log import CdcLog  # noqa: E402
from lfc_log_silver import silver  # noqa: E402

LOG = "`c`.`x`.`cdc_log`"


def src(**kw):
    return CdcLog("s1", LOG, "t", "s1.dbo.t", ["k"], {"k": "STRING", "v": "STRING", "n": "INT"}, **kw)


class Of(unittest.TestCase):
    def test_source_names(self):
        cases = {("sqlserver", "SQL_Latin1_General_CP1_CI_AS"): "UTF8_LCASE_RTRIM",
                 ("sqlserver", "Latin1_General_CI_AI"): "UNICODE_CI_AI_RTRIM",
                 ("sqlserver", "Latin1_General_CS_AS"): "",
                 ("sqlserver", "Latin1_General_BIN2"): "",
                 ("mysql", "utf8mb4_0900_ai_ci"): "UNICODE_CI_AI",
                 ("mysql", "utf8mb4_0900_as_ci"): "UTF8_LCASE",
                 ("mysql", "utf8mb4_general_ci"): "UNICODE_CI_AI_RTRIM",
                 ("mysql", "utf8mb4_bin"): "",
                 ("mysql", "utf8mb4_0900_as_cs"): "",
                 ("postgres", "en_US.utf8"): "",
                 ("sqlserver", None): ""}
        for (engine, name), want in cases.items():
            self.assertEqual(collation.of(engine, name), want, (engine, name))

    def test_typed(self):
        self.assertEqual(collation.typed("STRING", "UTF8_LCASE"), "STRING COLLATE UTF8_LCASE")
        self.assertEqual(collation.typed("INT", "UTF8_LCASE"), "INT")
        self.assertEqual(collation.typed("STRING", ""), "STRING")


class Typed(unittest.TestCase):
    def test_the_key_typed_with_its_collation(self):
        s = src(collations={"k": "UTF8_LCASE"})
        self.assertEqual(s.columns, {"k": "STRING COLLATE UTF8_LCASE", "v": "STRING", "n": "INT"})
        self.assertIn("CAST(key:k AS STRING COLLATE UTF8_LCASE) AS `k`", s.column_exprs()[0])
        self.assertNotIn("COLLATE", s.column_exprs()[1])   # not a key: as it was

    def test_a_char_key_keeps_it(self):
        s = src(collations={"k": "UTF8_LCASE"}, kinds={"k": "char"})
        self.assertIn("rtrim(CAST(key:k AS STRING COLLATE UTF8_LCASE))", s.column_exprs()[0])

    def test_only_a_string_key(self):
        with self.assertRaisesRegex(ValueError, "only a STRING key"):
            src(collations={"v": "UTF8_LCASE"})   # not a key
        with self.assertRaisesRegex(ValueError, "only a STRING key"):
            CdcLog("s1", LOG, "t", "s1.dbo.t", ["n"], {"n": "INT"}, collations={"n": "UTF8_LCASE"})

    def test_none_as_before(self):
        self.assertEqual(src().columns, {"k": "STRING", "v": "STRING", "n": "INT"})


class Silver(unittest.TestCase):
    def table(self, s, method="merge", group=""):
        return silver.Table(s, method, snapshot_table="`c`.`snap`.`t`", group=group)

    def test_snapshot_key_cast(self):
        t = self.table(src(collations={"k": "UTF8_LCASE"}))
        self.assertEqual(t.snapshot_sql, "SELECT CAST(`k` AS STRING COLLATE UTF8_LCASE) AS `k`, `v`, `n` FROM `c`.`snap`.`t`")
        self.assertEqual(self.table(src()).snapshot_sql, "SELECT * FROM `c`.`snap`.`t`")   # none: as before

    def test_group_member_snapshot_key_cast(self):
        s = src(collations={"k": "UTF8_LCASE"})
        t = silver.Table(s, "merge", snapshot_table={"m1": "`c`.`snap`.`t`"})
        self.assertIn("CAST(`k` AS STRING COLLATE UTF8_LCASE) AS `k`", t.snapshot_sql)

    def test_merge_sets_the_key(self):
        sql = silver.merge_sql(src(collations={"k": "UTF8_LCASE"}), "`c`.`s`.`t`", None, None, changes="SELECT 1")
        self.assertIn("UPDATE SET t.`k` = c.`k`, t.`v` = c.`v`", sql)
        self.assertNotIn("t.`k` = c.`k`, ", silver.merge_sql(src(), "`c`.`s`.`t`", None, None, changes="SELECT 1"))

    def test_shared_and_auto_cdc_kept_by_merge(self):
        s = silver.keyed(src(collations={"k": "UTF8_LCASE"}))
        for name in ("shared", "auto_cdc"):
            route = next(r for r, (m, _) in silver.FROM_ROUTE.items() if m == name)
            self.assertEqual(silver.method_of(s, route)[0], "merge", name)
            self.assertEqual(silver.method_of(silver.keyed(src()), route)[0], name)
        r = types.SimpleNamespace(silver=next(r for r, (m, _) in silver.FROM_ROUTE.items() if m == "shared"), group="g")
        self.assertEqual(silver.from_route(src(collations={"k": "UTF8_LCASE"}), r).method, "merge")


class ForeignKeys(unittest.TestCase):
    def test_a_child_matches_a_collated_parent_key_by_its_collation(self):   # review: plain = collated is an error
        from lfc_log_silver import fk
        child = CdcLog("s1", LOG, "c", "s1.dbo.c", ["id"], {"id": "INT", "p": "STRING"}, seq="lsn")
        parent = CdcLog("s1", LOG, "p", "s1.dbo.p", ["k"], {"k": "STRING"}, seq="lsn",
                        collations={"k": "UTF8_LCASE_RTRIM"})
        got = fk.with_actions({"c": child, "p": parent},
                              {"c": [{"cols": ["p"], "parent": "p", "parent_cols": ["k"], "on_delete": "CASCADE"}]})
        sql = got["c"].changes_sql(None, None)
        self.assertIn("collate(v.`p`, 'UTF8_LCASE_RTRIM') = collate(d.`k`, 'UTF8_LCASE_RTRIM')", sql)
        self.assertIn("collate(v.`p`, 'UTF8_LCASE_RTRIM') = collate(v.`_p_k`, 'UTF8_LCASE_RTRIM')", sql)
        plain = fk.with_actions({"c": child, "p": CdcLog("s1", LOG, "p", "s1.dbo.p", ["k"], {"k": "STRING"}, seq="lsn")},
                                {"c": [{"cols": ["p"], "parent": "p", "parent_cols": ["k"], "on_delete": "CASCADE"}]})
        self.assertNotIn("collate(", plain["c"].changes_sql(None, None))


if __name__ == "__main__":
    unittest.main()
