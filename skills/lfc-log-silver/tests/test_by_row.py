"""A keyless table keyed by its whole row (lfc_change_source.by_row) on a local Spark: the real CdcLog over VARIANT
events with before images, a replay snapshot read after some of them, and silver's one rule (combine.current_sql)
giving the source's rows: updates and deletes found by their row before, NULLs matched, duplicates one row. Skipped
without pyspark and Java.

    python3 -m unittest skills/lfc-log-silver/tests/test_by_row.py
"""
import os
import sys
import unittest
from types import SimpleNamespace

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-change-source", "scripts"))
sys.path.insert(0, HERE)
from lfc_change_source.by_row import ByRow, keyed  # noqa: E402
from lfc_change_source.cdc_log import CdcLog  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_change_source.moved import Moved  # noqa: E402
from lfc_log_silver import silver  # noqa: E402
from test_history_replays import spark  # noqa: E402

T = Position("ts_ns", "100")
# (position, operation, before (a, b), after (a, b)); None: no row. The snapshot is read at 125 (a replay read)
EVENTS = [(110, "create", None, (1, "x")),
          (120, "update", (1, "x"), (1, "y")),        # read after it: the snapshot has (1, y)
          (130, "create", None, (2, None)),
          (140, "update", (2, None), (2, "z")),       # a NULL matched by its before image
          (150, "delete", (3, "w"), None),            # a snapshot row deleted
          (160, "create", None, (4, "d")),
          (161, "create", None, (4, "d")),            # the same row twice: one row
          (170, "update", (5, "e"), (5, "e")),        # a no-op update (a marker): the row stays
          (180, "delete", (6, None), None),           # a row with a NULL deleted
          (190, "update", (7, "k"), (8, "k"))]        # one of two equal rows changed: the set loses the other
READ = [(1, "y"), (3, "w"), (5, "e"), (6, None), (7, "k"), (7, "k")]
NOW = {(1, "y"), (2, "z"), (4, "d"), (5, "e"), (8, "k")}


def img(r):
    if r is None:
        return "null"
    b = "null" if r[1] is None else f'"{r[1]}"'
    return f'{{"a": {r[0]}, "b": {b}}}'


def log_values(dest="d.public.k", events=EVENTS):
    return ", ".join(f"('{dest}', '{o}', CAST(NULL AS VARIANT), parse_json('{{\"before\": {img(b)}, \"after\": {img(a)},"
                     f" \"ts_ns\": {p}}}'))" for p, o, b, a in events)


def source(log="klog", before=True):
    return CdcLog("d", log, "k", "d.public.k", [], {"a": "INT", "b": "STRING"}, before=before)


class Rows(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.s = spark()
        if cls.s is None:
            raise unittest.SkipTest("pyspark and Java")
        cls.s.sql(f"CREATE OR REPLACE TEMP VIEW klog AS SELECT * FROM VALUES {log_values()} "
                  "AS t(destination, operation, key, value)")
        cls.s.sql("CREATE OR REPLACE TEMP VIEW ksnap AS SELECT * FROM VALUES " +
                  ", ".join(f"({a}, {'NULL' if b is None else repr(b)})" for a, b in READ) + " AS t(a, b)")

    def rows(self, sql):
        got = [tuple(r) for r in self.s.sql(f"SELECT a, b FROM ({sql})").collect()]
        self.assertEqual(len(got), len(set(got)))   # a set: no row twice
        return set(got)

    def table(self, route="merge_round", src=None):
        return silver.from_route(src or source(), SimpleNamespace(silver=route, group="", history=True), "ksnap", T)

    def test_the_snapshot_and_each_rows_last_change(self):
        t = self.table()
        self.assertIsInstance(t.src, ByRow)
        self.assertEqual((t.method, t.history), ("merge", False))   # no history: a row's versions are rows of their own
        self.assertEqual(self.rows(t.current_sql()), NOW)

    def test_a_build_then_a_merge_of_each_rows_last_change(self):
        from lfc_change_source.contract import last_change_sql
        t = self.table()
        built = self.rows(t.current_sql(Position("ts_ns", "145")))
        self.assertEqual(built, {(1, "y"), (2, "z"), (3, "w"), (5, "e"), (6, None), (7, "k")})
        # what merge_sql's MERGE does: matched NULL-safe on every column, a delete deleted, anything else inserted
        changes = last_change_sql(t.src.changes_sql(Position("ts_ns", "145"), Position("ts_ns", "200")), t.src.keys)
        for a, b, op in self.s.sql(f"SELECT a, b, _op FROM ({changes})").collect():
            (built.discard if op == "delete" else built.add)((a, b))
        self.assertEqual(built, NOW)
        merge = silver.merge_sql(t.src, "`c`.`s`.`k`", Position("ts_ns", "145"), Position("ts_ns", "200"))
        self.assertIn("ON t.`a` <=> c.`a` AND t.`b` <=> c.`b`", merge)
        self.assertNotIn("UPDATE SET", merge)   # every column is the key

    def test_from_the_log_alone(self):   # no snapshot: a log that starts with the table
        self.assertEqual(self.rows(keyed(source()).snapshot_sql()), {(1, "y"), (2, "z"), (4, "d"), (5, "e"), (8, "k")})

    def test_its_route_or_merge(self):
        self.assertEqual(self.table("view").method, "view")
        for route in ("shared", "auto_cdc"):   # a slow table's route: MERGE, skipping a round with no change
            t = self.table(route)
            self.assertEqual((t.method, t.only_changed), ("merge", True))
        plain = self.table(src=source(before=False))   # no before images: its inserts appended, as before
        self.assertEqual((plain.method, plain.src.keys), ("append", []))

    def test_a_moved_table_reads_both_logs(self):
        cut = 140
        self.s.sql(f"CREATE OR REPLACE TEMP VIEW klog_old AS SELECT * FROM VALUES "
                   f"{log_values(events=[e for e in EVENTS if e[0] <= cut + 10])} AS t(destination, operation, key, value)")
        self.s.sql(f"CREATE OR REPLACE TEMP VIEW klog_new AS SELECT * FROM VALUES "
                   f"{log_values(events=[e for e in EVENTS if e[0] > cut - 10])} AS t(destination, operation, key, value)")
        src = Moved(source("klog_old"), source("klog_new"), Position("ts_ns", str(cut)))   # the logs overlap at the cut
        self.assertEqual(self.rows(self.table(src=src).current_sql()), NOW)


class Refused(unittest.TestCase):
    def test_a_table_with_a_key(self):
        with self.assertRaises(ValueError):
            ByRow(CdcLog("d", "l", "t", "d.public.t", ["a"], {"a": "INT"}, before=True))

    def test_left_as_it_is(self):   # appended: a source adding changes of its own, a column no window can partition by
        from lfc_log_silver import fk
        wrapped = fk.WithFkActions(source(), [])
        self.assertIs(keyed(wrapped), wrapped)
        doc = CdcLog("d", "l", "k", "d.public.k", [], {"a": "INT", "j": "VARIANT"}, before=True)
        self.assertIs(keyed(doc), doc)
        moved = Moved(source(), wrapped, Position("ts_ns", "140"))   # a Moved whose part adds changes of its own
        self.assertIs(keyed(moved), moved)

    def test_cast_strictly(self):   # as a key: a misfit can't become NULL and match another row
        lenient = CdcLog("d", "l", "k", "d.public.k", [], {"a": "INT"}, before=True, cast="TRY_CAST")
        self.assertEqual(keyed(lenient).src.cast, "CAST")
        self.assertNotIn("TRY_CAST", keyed(lenient).changes_sql(None, None))

    def test_keyed_once(self):
        src = keyed(source())
        self.assertIs(keyed(src), src)


if __name__ == "__main__":
    unittest.main()
