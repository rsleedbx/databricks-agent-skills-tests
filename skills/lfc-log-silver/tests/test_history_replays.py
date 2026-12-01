"""history.unreplayed on a local Spark: a producer's restart re-sends a key's events under new positions (CockroachDB's
ts_ns, measured: create, delete, a real reinsert of the same row, then the restart's copy of all three), and the
history keeps the source's versions, built at once or merged a round at a time. Skipped without pyspark and Java.

    python3 -m unittest skills/lfc-log-silver/tests/test_history_replays.py
"""
import os
import shutil
import sys
import unittest
from dataclasses import dataclass, field

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-change-source", "scripts"))
from lfc_change_source.contract import Position  # noqa: E402
from lfc_log_silver import history  # noqa: E402

# (position, op, id, v): key 8 as measured; key 1 updated, its update replayed, then a real change after the restart;
# key 2's two updates re-sent as a block (the live run's key 7)
EVENTS = [(100, "c", 8, "A"), (101, "d", 8, None), (200, "c", 8, "A"),
          (100, "c", 1, "X"), (150, "u", 1, "Y"),
          (100, "c", 2, "X"), (110, "u", 2, "Y"), (120, "u", 2, "Z"), (304, "u", 2, "Y"), (305, "u", 2, "Z"),
          (300, "c", 8, "A"), (301, "d", 8, None), (302, "c", 8, "A"), (303, "u", 1, "Y"), (400, "u", 1, "Z")]
WANT = {(8, "A", 100, 101), (8, "A", 200, None), (1, "X", 100, 150), (1, "Y", 150, 400), (1, "Z", 400, None),
        (2, "X", 100, 110), (2, "Y", 110, 120), (2, "Z", 120, None)}   # key 2: a block of updates re-sent (live)


@dataclass
class Src:   # the change source's part history reads: its events over a plain table
    replays_ns: int = 1000
    keys: list = field(default_factory=lambda: ["id"])
    columns: dict = field(default_factory=lambda: {"id": "INT", "v": "STRING"})
    seq: str = "ts_ns"

    def changes_sql(self, after, to):
        w = [f"p > {after.value}"] if after is not None else []
        w += [f"p <= {to.value}"] if to is not None else []
        return ("SELECT id, v, CASE op WHEN 'd' THEN 'delete' ELSE 'upsert' END AS _op, "
                "named_struct('v', CAST(p AS BIGINT), 'o', CASE op WHEN 'd' THEN 0 ELSE 1 END) AS _seq "
                f"FROM log{' WHERE ' + ' AND '.join(w) if w else ''}")

    def position_sql(self, p):
        return None if p is None else str(int(p.value))


@dataclass
class T:
    src: Src
    snapshot_table: str = None
    position: object = None


def spark():
    try:
        from pyspark.sql import SparkSession
    except ImportError:
        return None
    if not shutil.which("java") and not os.environ.get("JAVA_HOME"):
        return None
    import tempfile
    return (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
            .config("spark.sql.warehouse.dir", tempfile.mkdtemp(prefix="replays-")).getOrCreate())   # no folder here


class Replays(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.s = spark()
        if cls.s is None:
            raise unittest.SkipTest("pyspark and Java")
        vals = ", ".join(f"({p}, '{o}', {i}, {'NULL' if v is None else repr(v)})" for p, o, i, v in EVENTS)
        cls.s.sql(f"CREATE OR REPLACE TEMP VIEW log AS SELECT * FROM VALUES {vals} AS t(p, op, id, v)")   # no Python worker

    def got(self, table):
        return {tuple(r) for r in self.s.sql(f"SELECT id, v, __START_AT, __END_AT FROM {table}").collect()}

    def test_built_at_once(self):
        self.s.sql(history.build_sql(T(Src()), "h_all", Position("ts_ns", "500")).replace(
            "CREATE OR REPLACE TABLE", "CREATE OR REPLACE TEMP VIEW"))
        self.assertEqual(self.got("h_all"), WANT)

    def test_merged_a_round_at_a_time(self):
        t = T(Src())
        self.s.sql("DROP TABLE IF EXISTS h_inc")
        self.s.sql(history.build_sql(t, "h_inc", Position("ts_ns", "250")).replace(
            "CREATE OR REPLACE TABLE h_inc", "CREATE TABLE h_inc USING parquet"))
        rows = self.s.sql(history.merge_sql(t, "h_inc", Position("ts_ns", "250"), Position("ts_ns", "500"))
                          .split(" USING (", 1)[1].rsplit(") s ON", 1)[0]).collect()
        have = self.got("h_inc")   # MERGE needs Delta: its source rows applied by hand, as MERGE would
        for r in rows:
            d = r.asDict()
            have = {h for h in have if not (h[0] == d["id"] and h[2] == d["p"])} | {(d["id"], d["v"], d["p"], d["e"])}
        self.assertEqual(have, WANT)

    def test_off_keeps_every_event(self):
        self.s.sql(history.build_sql(T(Src(replays_ns=0)), "h_raw", Position("ts_ns", "500")).replace(
            "CREATE OR REPLACE TABLE", "CREATE OR REPLACE TEMP VIEW"))
        self.assertEqual(len(self.got("h_raw")), 13)   # each copy a version: what the window is for


# a replay snapshot taken at T=100 and read after 150: (position, operation, id, before, after) as Debezium's
# CockroachDB events carry them with include.diff (key 1 changed before the read, key 3 created before it, key 4
# deleted before it, key 5 created after it, key 2 unchanged)
DIFF = [(150, "update", 1, "A", "B"), (200, "update", 1, "B", "C"), (120, "create", 3, None, "N"),
        (130, "delete", 4, "D", None), (160, "create", 5, None, "M")]
READ = [(1, "B"), (2, "X"), (3, "N")]   # what the read after 150 holds
AT_T = {(1, "A", 100, 150), (1, "B", 150, 200), (1, "C", 200, None), (2, "X", 100, None), (3, "N", 120, None),
        (4, "D", 100, 130), (5, "M", 160, None)}


@dataclass
class Snap:
    src: object
    position: object
    snapshot_table: str = "snap"
    snapshot_from: str = "snap"


class BeforeImages(unittest.TestCase):
    """A replay snapshot's history from before images (CdcLog.before, history.at_position): each key's version at T is
    the row before its first change after T, a key created after T has none."""

    @classmethod
    def setUpClass(cls):
        cls.s = spark()
        if cls.s is None:
            raise unittest.SkipTest("pyspark and Java")
        img = lambda i, v: "null" if v is None else f'{{"id": {i}, "v": "{v}"}}'
        vals = ", ".join(f"('d.public.t', '{o}', parse_json('{{\"id\": {i}}}'), parse_json('{{\"before\": {img(i, b)}, "
                         f"\"after\": {img(i, a)}, \"ts_ns\": {p}}}'))" for p, o, i, b, a in DIFF)
        cls.s.sql(f"CREATE OR REPLACE TEMP VIEW dlog AS SELECT * FROM VALUES {vals} AS t(destination, operation, key, value)")
        cls.s.sql("CREATE OR REPLACE TEMP VIEW snap AS SELECT * FROM VALUES " +
                  ", ".join(f"({i}, '{v}')" for i, v in READ) + " AS t(id, v)")

    def built(self, before, to="500"):
        from lfc_change_source.cdc_log import CdcLog
        src = CdcLog("d", "dlog", "t", "d.public.t", ["id"], {"id": "INT", "v": "STRING"}, before=before)
        self.s.sql(history.build_sql(Snap(src, Position("ts_ns", "100")), "h_b", Position("ts_ns", to)).replace(
            "CREATE OR REPLACE TABLE", "CREATE OR REPLACE TEMP VIEW"))
        return {tuple(r) for r in self.s.sql("SELECT id, v, __START_AT, __END_AT FROM h_b").collect()}

    def test_versions_at_t_from_before_images(self):
        self.assertEqual(self.built(True), AT_T)

    def test_a_first_change_after_the_builds_position_still_counts(self):   # the read came after `to`
        got = self.built(True, "140")
        self.assertIn((1, "A", 100, None), got)   # its change at 150 comes with the next round's merge
        self.assertNotIn((1, "B", 100, None), got)

    def test_without_them_history_starts_at_the_read(self):   # the limit before images lift
        got = self.built(False)
        self.assertIn((1, "B", 100, 150), got)   # the read's later value at T
        self.assertNotIn((4, "D", 100, 130), got)
        self.assertIn((3, "N", 100, 120), got)


class UnavailableBefore(unittest.TestCase):
    def test_an_unchanged_large_object_in_the_row_before_is_the_row_afters(self):   # SQL Server's VARCHAR(MAX)
        from lfc_change_source import debezium
        from lfc_change_source.cdc_log import CdcLog
        s = spark()
        if s is None:
            raise unittest.SkipTest("pyspark and Java")
        u = debezium.UNAVAILABLE
        s.sql("CREATE OR REPLACE TEMP VIEW ulog AS SELECT * FROM VALUES ('d.dbo.t', 'update', parse_json('{\"id\": 1}'), "
              f"parse_json('{{\"before\": {{\"id\": 1, \"v\": \"A\", \"w\": \"{u}\"}}, "
              "\"after\": {\"id\": 1, \"v\": \"B\", \"w\": \"W\"}, \"ts_ns\": 110}')) "
              "AS t(destination, operation, key, value)")
        src = CdcLog("d", "ulog", "t", "d.dbo.t", ["id"], {"id": "INT", "v": "STRING", "w": "STRING"}, before=True)
        got = s.sql(f"SELECT id, v, w FROM ({src.before_sql(Position('ts_ns', '100'), Position('ts_ns', '500'))})")
        self.assertEqual([tuple(r) for r in got.collect()], [(1, "A", "W")])   # v changed: its before; w didn't


if __name__ == "__main__":
    unittest.main()


class SnapshotLacksAColumn(unittest.TestCase):
    def test_a_column_added_since_reads_as_its_default(self):   # the live run's round 4: lfc_r4 added after T
        from lfc_change_source.cdc_log import CdcLog
        from lfc_log_silver import silver
        src = CdcLog("crdb1.public", "`c`.s.cdc_log", "t", "crdb1.public.t", ["id"],
                     {"id": "BIGINT", "tier": "STRING", "lfc_r4": "STRING"}, defaults={"lfc_r4": "'none'"})
        t = silver.Table(src, snapshot_table="`c`.`snap`.`t`", snapshot_columns=("id", "tier"))
        self.assertEqual(t.snapshot_sql, "SELECT `id`, `tier`, CAST('none' AS STRING) AS `lfc_r4` FROM `c`.`snap`.`t`")
        self.assertEqual(t.snapshot_from, f"({t.snapshot_sql})")
        whole = silver.Table(src, snapshot_table="`c`.`snap`.`t`", snapshot_columns=("id", "tier", "lfc_r4"))
        self.assertEqual(whole.snapshot_from, "`c`.`snap`.`t`")
