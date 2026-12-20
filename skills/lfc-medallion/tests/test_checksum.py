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


BISECT_COLS = [{"name": "id", "type": "bigint"}, {"name": "v", "type": "text"}]
BISECT_KEYS = [{"name": "id", "type": "bigint"}]


class Bisect(unittest.TestCase):
    """bisect(): a checksum that differs is narrowed by the key's MD5 prefix, one hex digit a level inside the buckets
    that differ, so a few rows out of many are found in a few queries; diff() then names them. The tables here are
    Python lists; run() answers each query the way the engine would (the depth and buckets read from its SQL)."""

    @staticmethod
    def side(rows, engine="postgres"):
        import hashlib
        import re

        def run(q):
            g = re.search(r", 1, (\d+)\) AS g", q)      # the bucket the checksum groups by
            w = re.search(r", 1, (\d+)\) IN \(([^)]*)\)", q)   # the buckets it reads, and their depth
            within = {x.strip().strip("'") for x in w.group(2).split(",")} if w else None
            def h(k):
                return hashlib.md5(str(k).encode()).hexdigest()

            def dig(r):
                return int(hashlib.md5(f"{r[0]}|{r[1]}".encode()).hexdigest()[:8], 16)
            if " AS k, " in q:   # rows_in: key and digest in the buckets
                d = int(w.group(1))
                return [(str(r[0]), dig(r)) for r in rows if h(r[0])[:d] in within]
            d = int(g.group(1))
            out = {}
            for r in rows:
                if within is not None and h(r[0])[:d - 1] not in within:
                    continue
                n, s_ = out.get(h(r[0])[:d], (0, 0))
                out[h(r[0])[:d]] = (n + 1, s_ + dig(r))
            return [(g, n, s_) for g, (n, s_) in out.items()]
        return (engine, "t", "", run)

    def test_a_few_bad_rows_in_many_found_in_a_few_queries(self):
        src = [(i, f"row {i}") for i in range(20000)]
        dst = [r for r in src if r[0] not in (77, 15001)]            # two rows missing
        dst = [(i, "changed" if i == 4242 else v) for i, v in dst]  # one changed
        dst.append((99999, "extra"))
        got = checksum.diff(BISECT_COLS, BISECT_KEYS, self.side(src), self.side(dst, "databricks"), leaf_rows=50)
        self.assertEqual((got["missing"], got["extra"], got["changed"]), (["15001", "77"], ["99999"], ["4242"]))
        self.assertLessEqual(got["queries"], 12)   # 20,000 rows: 3 levels of 2 queries, then the rows of 4 buckets
        self.assertTrue(all(max(n) <= 50 for n in got["rows"].values()))

    def test_a_capped_read_reports_only_what_is_sure(self):   # review: each side's capped read is a different part
        src = [(i, f"row {i}") for i in range(3000)]
        dst = [(i, "changed" if i == 42 else v) for i, v in src[1:]]   # every bucket differs a little
        a, b = self.side(src), self.side(dst, "databricks")
        capped = []
        for engine, rel, where, run in (a, b):
            def cut(q, run=run, keep=(0 if engine == "databricks" else 1)):
                got = run(q)
                return [r for k, r in enumerate(got) if k % 2 == keep] if " AS k, " in q else got
            capped.append((engine, rel, where, cut))
        got = checksum.diff(BISECT_COLS, BISECT_KEYS, *capped, leaf_rows=5000, limit=10)
        self.assertTrue(got["truncated"])
        self.assertEqual((got["missing"], got["extra"]), ([], []))   # not sure: the other side may hold them

    def test_equal_tables_find_nothing(self):
        rows = [(i, "x") for i in range(500)]
        got = checksum.diff(BISECT_COLS, BISECT_KEYS, self.side(rows), self.side(list(reversed(rows))))
        self.assertEqual((got["buckets"], got["missing"], got["queries"]), ([], [], 2))

    def test_the_bucket_is_the_same_text_on_every_engine(self):
        for engine, f in (("postgres", "substr(md5("), ("databricks", "substr(md5("),
                          ("sqlserver", "SUBSTRING(LOWER(CONVERT(varchar(32), HASHBYTES('MD5', ")):
            self.assertTrue(checksum.bucket(BISECT_KEYS, engine, 3).startswith(f), engine)
            self.assertTrue(checksum.bucket(BISECT_KEYS, engine, 3).endswith(", 1, 3)"), engine)


class Bounded(unittest.TestCase):
    """SQL Server casts a text column to varchar(its length), not varchar(max) (read as a LOB), while the row fits."""

    def test_lengths_known_cast_bounded(self):
        cols = checksum.from_databricks({"id": "BIGINT", "name": "STRING", "code": "STRING"}, {"name": 100, "code": 6})
        t = checksum.row_text(cols, "sqlserver")
        self.assertIn("CAST([name] AS varchar(100))", t)
        self.assertIn("CAST([code] AS varchar(6))", t)
        self.assertNotIn("max", t)

    def test_a_length_missing_casts_every_text_to_max(self):
        cols = checksum.from_databricks({"name": "STRING", "code": "STRING"}, {"name": 100})
        t = checksum.row_text(cols, "sqlserver")
        self.assertEqual(t.count("varchar(max)"), 2)

    def test_a_row_past_8000_casts_to_max(self):
        cols = checksum.from_databricks({"a": "STRING", "b": "STRING"}, {"a": 4000, "b": 4000})
        self.assertIn("varchar(max)", checksum.row_text(cols, "sqlserver"))   # 8,001 with the |
        cols = checksum.from_databricks({"a": "STRING", "b": "STRING"}, {"a": 4000, "b": 3999})
        self.assertNotIn("varchar(max)", checksum.row_text(cols, "sqlserver"))

    def test_other_engines_render_the_same_either_way(self):
        types = {"id": "BIGINT", "name": "STRING"}
        for engine in ("postgres", "databricks"):
            self.assertEqual(checksum.row_text(checksum.from_databricks(types, {"name": 10}), engine),
                             checksum.row_text(checksum.from_databricks(types), engine))

    def test_a_length_not_1_to_8000_is_none(self):
        self.assertEqual(checksum.from_databricks({"v": "STRING"}, {"v": 10.0})[0]["length"], 10)
        self.assertEqual(checksum.from_databricks({"v": "STRING"}, {"v": " 12 "})[0]["length"], 12)
        from decimal import Decimal
        self.assertEqual(checksum.from_databricks({"v": "STRING"}, {"v": Decimal("1000.00")})[0]["length"], 1000)
        for n in (-1, 0, True, "max", 8001, None, 10.5, "\u00b2", 10 ** 400, 1e300, "9" * 5000, "nan"):
            self.assertEqual(checksum.from_databricks({"v": "STRING"}, {"v": n}), [{"name": "v", "type": "text"}], n)
        self.assertIn("varchar(max)", checksum.row_text([{"name": "v", "type": "text", "length": -1}], "sqlserver"))
        self.assertEqual(checksum.row_text([{"name": "v", "type": "text", "length": "max"}], "postgres"),
                         checksum.row_text([{"name": "v", "type": "text"}], "postgres"))

    def test_a_length_on_a_number_is_ignored(self):
        self.assertEqual(checksum.from_databricks({"id": "BIGINT"}, {"id": 5}), [{"name": "id", "type": "bigint"}])


if __name__ == "__main__":
    unittest.main()
