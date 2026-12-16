"""model-sql.py's new keys come after the state's maxima, a date or time key's too, so its rounds run again on the
same database without a duplicate key (TPC-E's trade_history: th_t_id, th_dts).

    python3 -m unittest skills/zerobus-debezium-test/tests/test_model_sql_keys.py
"""
import os
import re
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
MODEL_SQL = os.path.join(HERE, "..", "scripts", "model-sql.py")
TPCE = os.path.join(HERE, "..", "..", "lfc-source-statschema", "schemas", "tpce.yaml")


def model_sql(*args) -> str:
    return subprocess.run([sys.executable, MODEL_SQL, TPCE, *args], check=True, capture_output=True, text=True).stdout


class DatedKeys(unittest.TestCase):
    def test_the_state_reads_a_dated_keys_maximum(self):
        self.assertIn("MAX([th_dts])", model_sql("state", "--prefix", "dbo", "--dialect", "mssql"))
        self.assertIn('MAX("th_dts")::TEXT', model_sql("state", "--prefix", "s", "--dialect", "pg"))

    def test_a_rounds_new_row_comes_after_it(self):
        with tempfile.TemporaryDirectory() as d:
            state = os.path.join(d, "state.tsv")
            with open(state, "w") as f:   # what the state query reads back (only the rows round 1 needs here)
                f.write("".join(f"{t}\t{c}\t{v}\n" for t, c, v in (
                    ("trade_history", "th_dts", "2030-01-11 10:00:04.000000"),
                    ("trade_history", "first:th_t_id", "1"), ("trade_history", "first:th_dts", "2000-01-01 00:00:00"),
                    ("trade", "first:t_id", "1"), ("status_type", "first:st_id", "ACTV"))))   # its parents' first rows
            out = model_sql("round", "1", "--state", state, "--prefix", "dbo", "--dialect", "mssql", "--only",
                            "trade_history")
        dts = re.findall(r"INSERT INTO dbo\.\[trade_history\][^;]*CAST\('([^']+)' AS DATETIME2\)", out)
        self.assertTrue(dts)
        self.assertTrue(all(v > "2030-01-11 10:00:04" for v in dts), dts)


if __name__ == "__main__":
    unittest.main()
