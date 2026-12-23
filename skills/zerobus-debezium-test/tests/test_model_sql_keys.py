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


class TextKeys(unittest.TestCase):
    def test_the_state_reads_the_largest_made_key(self):   # 'zz..n': the rounds' own, by number (not by sorting)
        out = model_sql("state", "--prefix", "dbo", "--dialect", "mssql", "--only", "security")
        self.assertIn("MAX(CAST(REPLACE(RTRIM([s_symb]), 'z', '') AS BIGINT))", out)
        self.assertIn("REPLACE(RTRIM([s_symb]), 'z', '') NOT LIKE '%[^0-9]%'", out)   # z's then digits only ('z1' too)

    def test_a_rounds_new_key_counts_on_from_it(self):
        with tempfile.TemporaryDirectory() as d:
            state = os.path.join(d, "state.tsv")
            with open(state, "w") as f:
                f.write("security\ts_symb\t4\nsecurity\tfirst:s_symb\t000000000000001\n"   # and its parents' first rows
                        "company\tfirst:co_id\t1\nstatus_type\tfirst:st_id\tACTV\nexchange\tfirst:ex_id\tAMEX\n")
            out = model_sql("round", "1", "--state", state, "--prefix", "dbo", "--dialect", "mssql", "--only", "security")
        made = sorted(set(re.findall(r"'(z{2,}\d+)'", out)))
        self.assertTrue(made)
        self.assertTrue(all(int(k.lstrip("z")) > 4 for k in made), made)

    def test_a_short_key_goes_on_with_a_letter(self):   # CHAR(2) sector.sc_id: 'z9', then 'y0' (not '10', a real key)
        with tempfile.TemporaryDirectory() as d:
            state = os.path.join(d, "state.tsv")
            with open(state, "w") as f:
                f.write("sector\tsc_id\t9\nsector\tfirst:sc_id\tBK\n")
            out = model_sql("round", "1", "--state", state, "--prefix", "lfc.tpce", "--dialect", "crdb", "--only", "sector")
        made = sorted(set(re.findall(r"'([a-z][0-9])'", out)))
        self.assertTrue(made)
        self.assertTrue(all(k[0] < "z" for k in made), made)   # n >= 10: y0, y1, ...
        self.assertNotIn("'10'", out)

    def test_the_state_reads_the_letter_form_back(self):
        out = model_sql("state", "--prefix", "lfc.tpce", "--dialect", "crdb", "--only", "sector")
        self.assertIn("""(ASCII('z') - ASCII(SUBSTR(RTRIM("sc_id"), 1, 1))) * 10 + CAST(SUBSTR(RTRIM("sc_id"), 2) AS BIGINT)""", out)
        self.assertIn("""OR (RTRIM("sc_id") ~ '^[a-y][0-9]+$')""", out)



class Tenants(unittest.TestCase):
    """--tenant: each source's rounds write their own values on the same keys, so a change applied to another source
    shows in that source's digest; the events expected and the probe stay the same."""

    def test_the_values_differ_the_keys_and_events_dont(self):
        with tempfile.TemporaryDirectory() as d:
            out, man = {}, {}
            for t in ("0", "1"):
                m = os.path.join(d, f"m{t}.json")
                out[t] = model_sql("round", "3", "--prefix", "s", "--tenant", t, "--manifest", m).splitlines()
                with open(m) as f:
                    man[t] = f.read()
        self.assertEqual(man["0"], man["1"])
        self.assertEqual(len(out["0"]), len(out["1"]))
        where = lambda x: [re.sub(r"SET .* WHERE", "SET WHERE", s) for s in x if s.startswith("UPDATE")]
        self.assertEqual(where(out["0"]), where(out["1"]))   # the same rows
        same = [a for a, b in zip(out["0"], out["1"]) if a == b]   # every other statement writes other values:
        self.assertEqual([x.split()[2] for x in same], ['s."trade_history"'])   # its every column a key's
        self.assertIn("('zzzzz4', 'r77', 260,", "\n".join(out["1"]))   # exchange's new key, values moved by 216

class Touched(unittest.TestCase):
    """The manifest's "touched": per table a WHERE on its key holding every row the round changes, before and after."""

    def test_the_first_row_and_the_rounds_keys(self):
        import json
        with tempfile.TemporaryDirectory() as d:
            state, man = os.path.join(d, "state.tsv"), os.path.join(d, "m.json")
            with open(state, "w") as f:
                f.write("exchange\tfirst:ex_id\tAMEX\nstatus_type\tfirst:st_id\tACTV\n")
            model_sql("round", "1", "--state", state, "--prefix", "dbo", "--dialect", "mssql", "--only",
                      "exchange,status_type", "--manifest", man)
            with open(man) as f:
                touched = json.load(f)["touched"]
        self.assertEqual(sorted(touched), ["exchange", "status_type"])   # --only: the rest left alone
        w = touched["exchange"]
        self.assertIn("([ex_id] = 'AMEX')", w)   # round 1's update of the first row
        self.assertEqual(sum(f"'zzzzz{n}'" in w for n in (1, 2, 3)), 3)   # its inserts and the delete of key 3


if __name__ == "__main__":
    unittest.main()
