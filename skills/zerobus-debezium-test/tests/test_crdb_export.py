"""zerobus_debezium.crdb_export: the types CockroachDB's EXPORT INTO PARQUET writes in a form read_files refuses go out
as text (numeric, time, uuid), under their own names. Offline.

    python3 -m unittest skills/zerobus-debezium-test/tests/test_crdb_export.py
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from zerobus_debezium import crdb_export  # noqa: E402


class SelectList(unittest.TestCase):
    def test_refused_types_as_text(self):   # crdb:TPC-C's history.rowid: FIXED_LEN_BYTE_ARRAY (UUID) refused
        got = crdb_export.select_list([("rowid", "uuid"), ("h_amount", "numeric"), ("at", "time without time zone"),
                                       ("h_data", "character varying")])
        self.assertEqual(got, '"rowid"::STRING AS "rowid", "h_amount"::STRING AS "h_amount", "at"::STRING AS "at", '
                              '"h_data"')

    def test_a_statement_a_table_as_of_the_cursor(self):
        rows = "table_name\tcolumn_name\tdata_type\nhistory\trowid\tuuid\nhistory\th_data\ttext\n"
        q = crdb_export.statements(rows, "tpcc", "public", lambda t: f"nodelocal://self/x/{t}", "1797.0")["history"]
        self.assertIn('SELECT "rowid"::STRING AS "rowid", "h_data" FROM "tpcc"."public"."history" AS OF SYSTEM TIME', q)


if __name__ == "__main__":
    unittest.main()
