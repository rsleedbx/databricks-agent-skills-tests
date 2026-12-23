"""flowthrough's _rounds offline: one row a round, its kind, its seconds from its start, its position and each
method's timing, numbered after the rows before it.

    python3 -m unittest skills/lfc-log-silver/tests/test_rounds.py
"""
import json
import os
import sys
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
for d in ("lfc-log-silver", "lfc-change-source", "lfc-routing"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", d, "scripts"))
from lfc_change_source.contract import Position  # noqa: E402
from lfc_log_silver import flowthrough  # noqa: E402


class Session:
    def __init__(self):
        self.seen = []

    def sql(self, q):
        self.seen.append(q)
        return type("R", (), {"collect": lambda self: []})()


class Rounds(unittest.TestCase):
    def test_a_round_s_row(self):
        s = Session()
        row = flowthrough.record_round(s, "`c`.`s`", "build", time.time() - 2.5, Position("hlc", "17.0000000001"), 9,
                                       93, {"shared": {"tables": 8, "done": 1, "seconds": 1.2}})
        self.assertEqual((row["kind"], row["tables"], row["events"]), ("build", 9, 93))
        self.assertGreaterEqual(row["seconds"], 2.5)
        create, insert = s.seen
        self.assertIn("CREATE TABLE IF NOT EXISTS `c`.`s`._rounds", create)
        self.assertIn("COMMENT", create)   # Genie reads what each column means
        self.assertIn("coalesce(max(round), 0) + 1, 'build'", insert)
        self.assertIn("'hlc', '17.0000000001', 9, 93", insert)
        self.assertIn(json.dumps({"shared": {"tables": 8, "done": 1, "seconds": 1.2}}).replace("'", "''"), insert)

    def test_an_observe_round_counts_no_events(self):
        s = Session()
        flowthrough.record_round(s, "`c`.`s`", "observe", time.time(), None, 3, None, {})
        self.assertIn("'observe', ", s.seen[1])
        self.assertIn("NULL, NULL, 3, NULL", s.seen[1])

    def test_a_round_records_what_was_landed_for_it_by_column_name(self):
        s = Session()
        row = flowthrough.record_round(s, "`c`.`s`", "incremental", time.time() - 1, Position("hlc", "18"), 9, 40, {},
                                       {"rows": 40, "bytes": 1200, "seconds": 3.5})
        self.assertEqual((row["landed_rows"], row["landed_bytes"], row["landed_seconds"]), (40, 1200, 3.5))
        insert = s.seen[1]
        self.assertIn("INSERT INTO `c`.`s`._rounds (round, kind, started_at, seconds, position_kind, position, tables, "
                      "events, methods, landed_rows, landed_bytes, landed_seconds) SELECT", insert)
        self.assertIn(", 40, 1200, 3.5 FROM", insert)
        self.assertIn("NULL, NULL, NULL FROM", self._observe())   # a round with no landing: NULL

    def _observe(self):
        s = Session()
        flowthrough.record_round(s, "`c`.`s`", "observe", time.time(), None, 3, None, {})
        return s.seen[1]

    def test_an_older_rounds_table_gets_the_landing_columns_once(self):
        class Old(Session):
            def sql(self, q):
                self.seen.append(q)
                if q.startswith("INSERT") and not any(x.startswith("ALTER") for x in self.seen):
                    raise RuntimeError("[UNRESOLVED_COLUMN] landed_rows cannot be resolved")
                rows = ([("round", "int", "r"), ("kind", "string", "k"), ("", "", ""),
                         ("# Detailed Table Information", "", ""), ("Type", "MANAGED", "")]
                        if q.startswith("DESCRIBE") else [])
                return type("R", (), {"collect": lambda _: rows})()
        s = Old()
        flowthrough.record_round(s, "`c`.`s`", "incremental", time.time(), Position("hlc", "1"), 1, 1, {})
        alter = [q for q in s.seen if q.startswith("ALTER")]
        self.assertEqual(len(alter), 1)
        self.assertIn("`landed_rows` BIGINT COMMENT", alter[0])
        self.assertEqual(sum(q.startswith("INSERT") for q in s.seen), 2)   # tried, columns added, written


if __name__ == "__main__":
    unittest.main()
