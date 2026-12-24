"""A patch offline: keys in parts sized by bytes a row, the source's predicate and literals, the parts at once under
the source's cap, and silver's MERGE of the patch (its rule with the patch as the snapshot, a key with no row deleted).

    python3 -m unittest skills/lfc-log-silver/tests/test_patch.py
"""
import datetime as dt
import decimal
import os
import sys
import threading
import types
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-change-source", "scripts"))
from lfc_change_source import patch, source_cap  # noqa: E402
from lfc_change_source.cdc_log import CdcLog  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_log_silver import silver  # noqa: E402

LOG = "`c`.`x`.`cdc_log`"


class Parts(unittest.TestCase):
    def test_part_size_by_bytes_a_row(self):
        self.assertEqual(patch.part_size(1024, budget=10 * 1024), 10)
        self.assertEqual(patch.part_size(1, budget=10 ** 9), patch.MAX_KEYS)   # small rows: the text's cap
        self.assertEqual(patch.part_size(10 ** 9, budget=10), 1)               # huge rows: one a part
        self.assertEqual(patch.part_size(None), patch.MAX_KEYS)
        self.assertEqual([len(p) for p in patch.parts(list(range(7)), 3)], [3, 3, 1])

    def test_where(self):
        self.assertEqual(patch.where("sqlserver", ["id"], [(1,), (2,), (None,)]), "[id] IN (1, 2) OR [id] IS NULL")
        self.assertEqual(patch.where("postgres", ["a", "b"], [(1, "x"), (2, None)]),
                         "(\"a\" = 1 AND \"b\" = 'x') OR (\"a\" = 2 AND \"b\" IS NULL)")
        self.assertEqual(patch.where("mysql", ["k"], []), "1 = 0")

    def test_literals(self):
        self.assertEqual(patch.literal("sqlserver", "O'Brien"), "N'O''Brien'")
        self.assertEqual(patch.literal("postgres", decimal.Decimal("1.50")), "1.50")
        self.assertEqual(patch.literal("oracle", dt.date(2026, 1, 2)), "DATE '2026-01-02'")
        self.assertEqual(patch.literal("sqlserver", dt.datetime(2026, 1, 2, 3, 4, 5)), "'2026-01-02 03:04:05'")
        self.assertEqual(patch.literal("postgres", True), "TRUE")


class Session:
    """A warehouse that answers the reads fetch makes and records its statements, counting INSERTs at once."""
    def __init__(self):
        self.done, self.now, self.most = [], 0, 0
        self.lock = threading.Lock()

    def sql(self, q):
        import time
        with self.lock:
            self.done.append(q)
            ins = q.startswith("INSERT")
            if ins:
                self.now += 1
                self.most = max(self.most, self.now)
        if ins:
            time.sleep(0.02)
            with self.lock:
                self.now -= 1
        rows = [types.SimpleNamespace(**{"0": None})]
        if q.startswith("DESCRIBE QUERY"):
            rows = [("id",), ("v",)]
        elif q.startswith("SELECT count(*)"):
            rows = [(5,)]
        elif q.startswith("DESCRIBE DETAIL"):
            rows = [types.SimpleNamespace(asDict=lambda: {"sizeInBytes": 5000})]
        return types.SimpleNamespace(collect=lambda: rows)


class Fetch(unittest.TestCase):
    def test_parts_at_once_under_the_cap(self):
        source_cap.limit("conn-patch", 2)
        s = Session()
        cols = [{"name": "id", "type": "INT"}, {"name": "v", "type": "STRING"}]
        got = patch.fetch(s, "sqlserver", "conn-patch", "db", "[dbo].[t]", ["id"], [(i,) for i in range(10)],
                          "c.s.t_patch", cols, bytes_per_row=1000, budget=3000)
        self.assertEqual((got["keys"], got["parts"], got["rows"]), (10, 4, 5))
        self.assertEqual(s.most, 2)
        create = next(q for q in s.done if q.startswith("CREATE OR REPLACE TABLE `c`.`s`.`t_patch`"))
        self.assertIn("WHERE 1 = 0", create)
        ins = [q for q in s.done if q.startswith("INSERT INTO `c`.`s`.`t_patch`")]
        self.assertEqual(len(ins), 4)
        self.assertTrue(any("[id] IN (0, 1, 2)" in q for q in ins))

    def test_bytes_per_row(self):
        self.assertEqual(patch.bytes_per_row(Session(), "c.s.t"), 1000.0)


class PatchSql(unittest.TestCase):
    def src(self):
        return CdcLog("s1", LOG, "t", "s1.dbo.t", ["id"], {"id": "INT", "v": "STRING"}, seq="lsn")

    def test_merge_of_the_patch(self):
        t = silver.Table(self.src(), "merge")
        sql = silver.patch_sql(t, "`c`.`s`.`t`", "`c`.`s`.`t_patch`", "`c`.`s`.`t_keys`",
                               Position("lsn", "100"), Position("lsn", "200"))
        self.assertTrue(sql.startswith("MERGE INTO `c`.`s`.`t` t USING ("))
        self.assertIn("FROM `c`.`s`.`t_patch`", sql)                      # the patch as the snapshot
        self.assertIn("named_struct('v', 100, 'o', 0)", sql)              # at its position
        self.assertIn("SELECT DISTINCT CAST(`id` AS INT) AS `id` FROM `c`.`s`.`t_keys`", sql)
        self.assertIn("WHEN MATCHED AND c.__gone THEN DELETE", sql)       # a key with no row: deleted
        self.assertIn("WHEN MATCHED THEN UPDATE SET t.`v` = c.`v`", sql)
        self.assertIn("WHEN NOT MATCHED AND NOT c.__gone THEN INSERT (`id`, `v`)", sql)

    def test_a_collated_key_set_to_its_newer_text(self):
        s = CdcLog("s1", LOG, "t", "s1.dbo.t", ["id"], {"id": "STRING", "v": "STRING"}, seq="lsn",
                   collations={"id": "UTF8_LCASE_RTRIM"})
        sql = silver.patch_sql(silver.Table(s, "merge"), "`c`.`s`.`t`", "`c`.`s`.`t_patch`", "`c`.`s`.`t_keys`",
                               Position("lsn", "100"), Position("lsn", "200"))
        self.assertIn("WHEN MATCHED THEN UPDATE SET t.`id` = c.`id`, t.`v` = c.`v`", sql)
        self.assertIn("SELECT coalesce(l.`id`, k.`id`) AS `id`, l.`v`", sql)   # the source's text, not the list's
        self.assertIn("CAST(`id` AS STRING COLLATE UTF8_LCASE_RTRIM) AS `id` FROM `c`.`s`.`t_keys`", sql)

    def test_only_a_merge_table(self):
        for m in ("view", "shared", "auto_cdc"):
            with self.assertRaisesRegex(ValueError, "a patch goes into a MERGE table"):
                silver.patch_sql(silver.Table(self.src(), m), "t", "p", "k", None, None)


if __name__ == "__main__":
    unittest.main()
