"""Offline checks of lfc_medallion.checksum's rendering: a time of day is microseconds since midnight on every engine,
whatever date a cast gives it (SQL Server's TIME cast to datetime2 is on 1900-01-01; Databricks keeps a time as a
timestamp on 1970-01-01, or as text).

    python3 -m unittest skills/lfc-medallion/tests/test_checksum.py
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from lfc_medallion import checksum  # noqa: E402


class TimeOfDay(unittest.TestCase):
    cols = [{"name": "SK_TimeID", "type": "bigint"}, {"name": "TimeValue", "type": "time"}]

    def test_each_engine_renders_its_time_of_day(self):
        self.assertIn("DATEDIFF_BIG(microsecond, CAST('00:00:00' AS time), CAST([TimeValue] AS time))",
                      checksum.row_text(self.cols, "sqlserver"))   # not from 1970 through datetime2's 1900
        self.assertIn("EXTRACT(EPOCH FROM (\"TimeValue\")::time)", checksum.row_text(self.cols, "postgres"))
        self.assertIn("date_trunc('DAY', CAST(`TimeValue` AS TIMESTAMP))", checksum.row_text(self.cols, "databricks"))

    def test_a_timestamp_stays_from_1970(self):
        self.assertIn("'19700101'", checksum.row_text([{"name": "t", "type": "timestamp"}], "sqlserver"))


if __name__ == "__main__":
    unittest.main()
