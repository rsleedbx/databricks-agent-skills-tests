"""lfc_routing.snapshots offline: which tables get a provisional snapshot (small, with statistics), and step 7's keep
or take (a log holding its position, a split's overlap, a trimmed log, a changed schema, none taken).

    python3 -m unittest skills/lfc-routing/tests/test_snapshots.py
"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
for s in ("lfc-routing", "lfc-change-source"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", s, "scripts"))
from lfc_routing import snapshots  # noqa: E402


class Records(unittest.TestCase):
    def test_rows_written_by_column_name_with_bytes(self):
        s = Session()
        snapshots.record(s, "`c`.`s`", [{"source": "pg1", "tbl": "orders", "method": "volume", "status": "ok",
                                         "rows": 10, "seconds": 2.5, "bytes": 4096}])
        (q,) = s.seen
        self.assertTrue(q.startswith("INSERT INTO `c`.`s`.snapshot_runs (`source`, `tbl`, `at`, `method`"))
        self.assertIn("('pg1', 'orders', current_timestamp(), 'volume', 'ok', NULL, NULL, NULL, NULL, 10, 2.5, NULL, "
                      "4096)", q)

    def test_an_older_table_gets_its_bytes_column_once(self):
        s = Session(old=True)
        snapshots.record(s, "`c`.`s`", [{"source": "pg1", "tbl": "orders", "status": "ok"}])
        alter = [q for q in s.seen if q.startswith("ALTER")]
        self.assertEqual(len(alter), 1)
        self.assertIn("ADD COLUMNS (`bytes` BIGINT COMMENT", alter[0])
        self.assertEqual(sum(q.startswith("INSERT") for q in s.seen), 2)

    def test_many_rows_go_in_statements_by_size(self):
        rows = [{"source": f"s{i}", "tbl": "t" * 200, "status": "ok"} for i in range(30000)]
        qs = snapshots.inserts("`c`.`s`", rows)
        self.assertGreater(len(qs), 1)
        self.assertTrue(all(len(q) < 4_100_000 for q in qs))
        self.assertEqual(sum(q.count("current_timestamp()") for q in qs), 30000)


class Snapshots(unittest.TestCase):
    def test_pick_small_tables_with_statistics(self):
        picked, skipped = snapshots.pick({"tables": [{"name": "region", "row_count": 5, "data_size_bytes": 8192},
                                                     {"name": "lineitem", "data_size_bytes": 5 << 30},
                                                     {"name": "hits", "row_count": 70}]})
        self.assertEqual([t for t, _ in picked], ["region"])
        self.assertEqual({t: w.split(":")[0] for t, w in skipped},
                         {"lineitem": "5,368,709,120 bytes, over 1,073,741,824", "hits": "no statistics of its size"})

    def test_keep_or_take(self):
        run = {"status": "ok", "position": "1000"}
        self.assertTrue(snapshots.keep_or_take(run, {"c.s.cdc_log": 10})["keep"])
        # a split: the old log from 10, the new one from 990 (they overlap): kept
        self.assertTrue(snapshots.keep_or_take(run, {"c.s.cdc_log": 10, "c.s.cdc_log_t": 990})["keep"])
        # only the new log, started after the snapshot: a new one
        self.assertFalse(snapshots.keep_or_take(run, {"c.s.cdc_log_t": 1500})["keep"])
        self.assertIn("schema changed", snapshots.keep_or_take(run, {"c.s.cdc_log": 10}, {"schema"})["why"])
        self.assertFalse(snapshots.keep_or_take(None, {"c.s.cdc_log": 10})["keep"])
        self.assertFalse(snapshots.keep_or_take({"status": "failed"}, {"c.s.cdc_log": 10})["keep"])


class More(unittest.TestCase):
    def test_a_gateway_snapshot_and_text_positions(self):
        gw = {"status": "ok", "position": ""}
        self.assertTrue(snapshots.keep_or_take(gw, {"c.s.cdc_log": "00000000000000000001"})["keep"])
        self.assertFalse(snapshots.keep_or_take(gw, {"c.s.cdc_log": None})["keep"])
        cur = {"status": "ok", "position": "00000000000000000042"}
        self.assertTrue(snapshots.keep_or_take(cur, {"l": "00000000000000000007"})["keep"])
        self.assertFalse(snapshots.keep_or_take(cur, {"l": "00000000000000000099"})["keep"])

    def test_logs_of_the_plan(self):
        plan = {"tables": {"a": {"route": {"log": "shared"}}, "b": {"route": {"log": "own"}},
                           "c": {"route": {"log": "`x`.`y`.`cdc_log_c`"}}}}
        self.assertEqual(snapshots.logs_of(plan, "`x`.`y`.`cdc_log`"),
                         {"`x`.`y`.`cdc_log`": ["a"], "`x`.`y`.`cdc_log_b`": ["b"], "`x`.`y`.`cdc_log_c`": ["c"]})


class RowBuilder(unittest.TestCase):
    def test_run_row_has_every_column_and_record_writes_it(self):
        row = snapshots.run_row("src", "s.t", "qbc", "`c`.`snap`.`t`", position_kind="lsn", position="42", rows=0,
                                seconds=1.5, nbytes=10)
        self.assertEqual(set(row), {c for c, _ in snapshots.RUNS_COLUMNS} - {"at", "introspection_run"})   # those two: inserts() fills
        self.assertEqual(row["rows"], 0)   # a zero count stays 0 (not NULL)
        self.assertIsNone(row["error"])
        s = Session()
        snapshots.record(s, "`c`.`ctl`", [row])
        ins = [q for q in s.seen if q.startswith("INSERT")]
        self.assertEqual(len(ins), 1)
        self.assertIn("'src', 's.t', current_timestamp(), 'qbc', 'ok', NULL, '`c`.`snap`.`t`', 'lsn', '42', 0, 1.5, NULL, 10",
                      ins[0])

    def test_literals_in_inserts(self):
        s = Session()
        snapshots.record(s, "`c`.`ctl`", [snapshots.run_row("it's", "t", "jdbc", None, status="failed",
                                                             error="bad \\ path", rows=None, nbytes=None)])
        ins = [q for q in s.seen if q.startswith("INSERT")][0]
        self.assertIn("'it\\'s', 't', current_timestamp(), 'jdbc', 'failed', 'bad \\\\ path', NULL, NULL, NULL, NULL, NULL, NULL, NULL",
                      ins)

class Session:
    """A warehouse whose snapshot_runs lacks the bytes column until it's added; records each statement."""

    def __init__(self, old=False):
        self.seen, self.old = [], old

    def sql(self, q):
        self.seen.append(q)
        if q.startswith("INSERT") and self.old and not any(x.startswith("ALTER") for x in self.seen):
            raise RuntimeError("[INSERT_COLUMN_ARITY_MISMATCH] or bytes cannot be resolved")
        rows = []
        if q.startswith("DESCRIBE"):
            rows = [(c, t, "") for c, t in snapshots.RUNS_COLUMNS[:-1]] + [
                ("", "", ""), ("# Detailed Table Information", "", ""), ("Type", "MANAGED", "")]
        return type("R", (), {"collect": lambda _: rows})()


if __name__ == "__main__":
    unittest.main()
