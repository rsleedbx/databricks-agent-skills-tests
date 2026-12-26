"""lfc_change_source.iw_append offline: an ingestion-workbench append sink's positions, its snapshot and the INSERT
that lands its change rows into the change log.

    python3 -m unittest skills/lfc-change-source/tests/test_iw_append.py
"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
from lfc_change_source import cdc_log, iw_append  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402


def seq(run, version):   # seq_sql's text, made in Python
    return str(run).zfill(iw_append.RUN_WIDTH) + str(version).zfill(iw_append.VERSION_WIDTH)


class S:
    def __init__(self, first):
        self.first, self.seen = first, []

    def sql(self, q):
        self.seen.append(q)
        return self

    def collect(self):
        return [[self.first]]


class IwAppend(unittest.TestCase):
    def test_positions_order_by_run_then_version(self):
        # a CDC change read by run 3 can carry an LSN below the seed's (run 2's) position
        self.assertLess(seq(2, 10 ** 30), seq(3, 5))
        self.assertLess(seq(3, 5), seq(3, 40))
        self.assertLess(seq(2, 10 ** 37), iw_append.run_end(2).value)
        self.assertLess(iw_append.run_end(2).value, seq(3, 0))
        self.assertEqual(len(iw_append.run_end(2).value), iw_append.RUN_WIDTH + iw_append.VERSION_WIDTH)
        self.assertEqual(iw_append.run_end(2).kind, "iw_seq")
        sql = iw_append.seq_sql()
        self.assertIn("lpad(CAST(__run_id AS STRING), 20, '0')", sql)
        self.assertIn("CAST(__change_version AS DECIMAL(38,0))", sql)

    def test_cdc_log_reads_the_position_as_text(self):
        self.assertEqual(cdc_log.SEQUENCES["iw_seq"], "value:source:iw_seq::STRING")
        self.assertIn("iw_seq", cdc_log.TEXT)

    def test_snapshot_copies_the_newest_seed(self):
        s = S(4)
        pos = iw_append.snapshot(s, "`c`.`iw`.`t`", "`c`.`snap`.`t`", ["id", "v"])
        self.assertEqual(pos, iw_append.run_end(4))
        self.assertIn("SELECT `id`, `v` FROM `c`.`iw`.`t` WHERE __change_op = 'S' AND __run_id = 4", s.seen[1])
        with self.assertRaisesRegex(ValueError, "isn't seeded yet"):
            iw_append.snapshot(S(None), "`c`.`iw`.`t`", "`c`.`snap`.`t`", ["id"])

    def test_land_keyed(self):
        q = iw_append.land_sql("sink", "log", "src.s.t", ["id"], ["id", "v"], "iw", iw_append.run_end(4))
        self.assertTrue(q.startswith("INSERT INTO log (destination, operation, key, value, gateway, file) "))
        self.assertIn("WHEN 'I' THEN 'create' WHEN 'U' THEN 'update' ELSE 'delete'", q)
        self.assertIn("to_variant_object(named_struct('id', c.`id`))", q)
        self.assertIn("CASE WHEN c.__change_op <> 'D' THEN named_struct('id', c.`id`, 'v', c.`v`) END", q)
        self.assertNotIn("LEFT JOIN", q)   # a keyed table carries no before image
        self.assertIn("c.__change_op IN ('I', 'U', 'D')", q)   # S (the snapshot) and B never land as events
        # each run once: after the snapshot's run and the newest run already landed for this destination and name
        self.assertIn("c.__run_id > greatest(4, coalesce((SELECT max(value:source:iw_run::BIGINT) FROM log WHERE "
                      "destination = 'src.s.t' AND gateway = 'iw'), 0))", q)

    def test_land_keyless_folds_the_before_row(self):
        q = iw_append.land_sql("sink", "log", "src.s.t", [], ["x", "v"], "iw", Position("iw_seq", seq(2, 0)))
        self.assertIn("CAST(NULL AS VARIANT)", q)
        # an update's B row shares its run and operation (version // 4); a delete's row is its own before image
        self.assertIn("LEFT JOIN (SELECT * FROM sink WHERE __change_op = 'B') b ON b.__run_id = c.__run_id "
                      "AND floor(b.__change_version / 4) = floor(c.__change_version / 4)", q)
        self.assertIn("WHEN c.__change_op = 'D' THEN named_struct('x', c.`x`, 'v', c.`v`) "
                      "WHEN c.__change_op = 'U' THEN named_struct('x', b.`x`, 'v', b.`v`)", q)
        self.assertIn("greatest(2,", q)

    def test_names_are_escaped(self):
        q = iw_append.land_sql("sink", "log", "src.s.o'k", ["id"], ["id"], "i\\w", iw_append.run_end(1))
        self.assertIn("'src.s.o\\'k'", q)
        self.assertIn("'i\\\\w'", q)


if __name__ == "__main__":
    unittest.main()
