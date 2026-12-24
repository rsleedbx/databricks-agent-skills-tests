"""A change log whose events don't all land in source order, on a local Spark with Delta (real MERGE): the real
CdcLog (seq lsn) over VARIANT events.

- late (CdcLog.late, silver.late_merge_sql): a round reads `late` below its position again and applies only each key's
  newest event, kept in <table>__seen; an older event landing late, after a delete too, is never applied, a newer one
  landing below the position is, one landing below the lookback is not read (the bound), a replay changes nothing.
- late in a shared group (silver.apply_shared), a history (history.merge_sql) and a table group (GroupLog: its
  table and its history): the same events, the same rows as the 1:1 table; a history the same versions as one rebuilt
  from every landed event, a late version between two others and the one before it ended at it.
- producer (CdcLog.producer, cdc_log.complete_sql): with several producers landing a table's events, the watermark is
  the smallest of each one's newest, so a slower producer's events land before a round reads past them.

Skipped without delta-spark (and Java). Delta's jars come from Maven (SPARK_JARS_REPOSITORIES: another repository):

    uv run --no-project --with "pyspark==4.3.*" --with "delta-spark==4.5.*" python -m unittest \\
        skills/lfc-log-silver/tests/test_late.py
"""
import os
import shutil
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-change-source", "scripts"))
from lfc_change_source.cdc_log import CdcLog  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_change_source.group_log import GroupLog  # noqa: E402
from lfc_log_silver import history, silver  # noqa: E402

T = Position("lsn", "5")
SNAPSHOT = {1: "s", 2: "s", 3: "s", 6: "s"}   # read at T
# (lsn, operation, id, v): landed before round 1 (to 30)
ROUND_1 = [(10, "update", 1, "a"), (30, "update", 1, "c"), (11, "update", 2, "a"), (29, "delete", 2, None),
           (12, "create", 4, "a")]
# landed before round 2 (to 40): late older events, one below `after` but newer, one below the lookback, a replay
ROUND_2 = [(20, "update", 1, "b"),            # older than key 1's 30: never applied
           (21, "update", 2, "b"),            # older than key 2's delete at 29: never applied
           (25, "update", 3, "z"),            # below round 1's 30 but key 3's newest: applied
           (9, "update", 6, "old"),           # below the lookback (30 - 20 = 10): not read
           (12, "create", 4, "a"),            # a replay of an applied event
           (40, "create", 5, "a")]
LATE = 20
ROWS = {1: "c", 3: "z", 4: "a", 5: "a", 6: "s"}   # after round 2 with LATE: 6's lsn 9 below the lookback


def delta_spark():
    try:
        from delta import configure_spark_with_delta_pip
        from pyspark.sql import SparkSession
    except ImportError:
        return None
    if not shutil.which("java") and not os.environ.get("JAVA_HOME"):
        return None
    b = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.sources.default", "delta")
         .config("spark.sql.warehouse.dir", tempfile.mkdtemp(prefix="late-")))
    if os.environ.get("SPARK_JARS_REPOSITORIES"):
        b = b.config("spark.jars.repositories", os.environ["SPARK_JARS_REPOSITORIES"])
    return configure_spark_with_delta_pip(b).getOrCreate()


def value(lsn, op, i, v, producer=0, dest="d.public.t"):
    after = "null" if op == "delete" else f'{{"id": {i}, "v": "{v}"}}'
    return (f"('{dest}', {producer}, '{op}', parse_json('{{\"id\": {i}}}'), parse_json('{{\"after\": {after}, "
            f"\"source\": {{\"lsn\": {lsn}}}}}'))")


def source(late=LATE, producer=""):
    return CdcLog("d", "llog", "t", "d.public.t", ["id"], {"id": "INT", "v": "STRING"}, seq="lsn", late=late,
                  producer=producer)


class Late(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.s = delta_spark()
        if cls.s is None:
            raise unittest.SkipTest("delta-spark and Java")
        cls.s.sql("DROP TABLE IF EXISTS snap")
        cls.s.sql("CREATE TABLE snap (id INT, v STRING)")
        cls.s.sql(f"INSERT INTO snap VALUES {', '.join(f'({i}, {v!r})' for i, v in SNAPSHOT.items())}")

    def landed(self, events):
        self.s.sql("CREATE OR REPLACE TEMP VIEW llog AS SELECT * FROM VALUES "
                   f"{', '.join(value(*e) for e in events)} AS t(destination, partition, operation, key, value)")

    def rows(self, table):
        return {r[0]: r[1] for r in self.s.sql(f"SELECT id, v FROM {table}").collect()}

    def run_all(self, statements):
        for q in [statements] if isinstance(statements, str) else statements:
            self.s.sql(q)

    def two_rounds(self, late):
        src = source(late)
        t = silver.Table(src, snapshot_table="snap", position=T)
        target = f"`default`.`t{late}`"
        self.landed(ROUND_1)
        to1 = Position("lsn", "30")
        self.run_all(silver.late_build_sql(t, target, to1) if late else silver.build_sql(t, target, to1))
        self.assertEqual(self.rows(target), {1: "c", 3: "s", 4: "a", 6: "s"})
        self.landed(ROUND_1 + ROUND_2)
        to2 = src.watermark(self.s)
        self.assertEqual(to2, Position("lsn", "40"))
        self.run_all(silver.late_merge_sql(src, target, to1, to2, T) if late else
                     silver.merge_sql(src, target, to1, to2))
        return target, self.rows(target)

    def test_late_events_by_their_key_s_newest(self):
        target, got = self.two_rounds(LATE)
        self.assertEqual(got, {1: "c", 3: "z", 4: "a", 5: "a", 6: "s"})   # 6: its lsn 9 below the lookback
        seen = {r[0]: r[1] for r in self.s.sql(f"SELECT id, _seq.v FROM {silver.seen_target(target)}").collect()}
        self.assertEqual(seen, {1: 30, 2: 29, 3: 25, 4: 12, 5: 40})   # nothing at or below 40 - 20 not read this round

    def test_off_a_late_newer_event_is_not_read(self):   # late 0: merge_sql as before
        _, got = self.two_rounds(0)
        self.assertEqual(got[3], "s")
        self.assertEqual(got[1], "c")

    def test_a_round_drops_seen_keys_below_its_next_lookback(self):
        src = source()
        t = silver.Table(src, snapshot_table="snap", position=T)
        target = "`default`.`t_gc`"
        self.landed(ROUND_1)
        self.run_all(silver.late_build_sql(t, target, Position("lsn", "30")))
        self.landed(ROUND_1 + ROUND_2 + [(60, "update", 5, "b")])
        self.run_all(silver.late_merge_sql(src, target, Position("lsn", "40"), Position("lsn", "60"), T))
        seen = {r[0] for r in self.s.sql(f"SELECT id FROM {silver.seen_target(target)}").collect()}
        # 4 (lsn 12) not read this round (the window starts at 20) and at or below 40 - 20: dropped; 1, 2, 3 read again
        # this round stay until a round doesn't read them
        self.assertEqual(seen, {1, 2, 3, 5})
        self.assertEqual(self.rows(target)[5], "b")

    def test_a_round_re_reading_applied_events_changes_nothing(self):   # no rewrite, no CDF record, no affected rows
        src = source()
        t = silver.Table(src, snapshot_table="snap", position=T)
        target = "`default`.`t_again`"
        self.landed(ROUND_1)
        self.run_all(silver.late_build_sql(t, target, Position("lsn", "30")))
        at = Position("lsn", "30")
        self.run_all(silver.late_merge_sql(src, target, at, at, T))   # the first round re-applies the lookback once
        steps = silver.late_merge_sql(src, target, at, at, T)          # nothing new: nothing applied
        self.assertEqual(steps.counted, 2)
        got = [self.s.sql(q).collect() for q in steps][steps.counted]
        self.assertEqual(int(got[0].asDict()["num_affected_rows"]), 0)
        self.assertEqual(self.rows(target), {1: "c", 3: "s", 4: "a", 6: "s"})

    def test_late_turned_on_for_a_table_built_without_it(self):   # its side table made at its first late round
        src = source()
        t = silver.Table(source(0), snapshot_table="snap", position=T)
        target = "`default`.`t_on`"
        self.landed(ROUND_1)
        self.run_all(silver.build_sql(t, target, Position("lsn", "30")))   # built while late was 0: no __seen
        self.landed(ROUND_1 + ROUND_2)
        self.run_all(silver.late_merge_sql(src, target, Position("lsn", "30"), Position("lsn", "40"), T))
        self.assertEqual(self.rows(target), {1: "c", 3: "z", 4: "a", 5: "a", 6: "s"})   # as if built with late

    def test_a_late_table_is_never_quiet(self):   # quiet would move its position past an event landing below it
        self.assertIsNone(silver._read_from([source()], Position("lsn", "30"), Position("lsn", "40")))
        self.assertIsNotNone(silver._read_from([source(0)], Position("lsn", "30"), Position("lsn", "40")))

    def test_late_refused_where_it_can_t_count_back(self):
        with self.assertRaises(ValueError):
            CdcLog("d", "l", "t", "d.public.t", ["id"], {"id": "INT"}, seq="gateway_cursor", late=10)


class Routes(unittest.TestCase):
    """The events above through a shared group, a history and a table group, by their entry points."""

    @classmethod
    def setUpClass(cls):
        cls.s = delta_spark()
        if cls.s is None:
            raise unittest.SkipTest("delta-spark and Java")
        cls.drop = silver._drop_kind
        silver._drop_kind = lambda *a, **k: None   # local Spark has no information_schema; each schema is new
        for t in ("snap", "snap_m1", "snap_m2"):
            cls.s.sql(f"DROP TABLE IF EXISTS {t}")
            cls.s.sql(f"CREATE TABLE {t} (id INT, v STRING)")
            cls.s.sql(f"INSERT INTO {t} VALUES {', '.join(f'({i}, {v!r})' for i, v in SNAPSHOT.items())}")

    @classmethod
    def tearDownClass(cls):
        silver._drop_kind = cls.drop

    def landed(self, events, dests=("d.public.t",)):
        self.s.sql("CREATE OR REPLACE TEMP VIEW llog AS SELECT * FROM VALUES "
                   f"{', '.join(value(*e, dest=d) for d in dests for e in events)} "
                   "AS t(destination, partition, operation, key, value)")

    def schema(self, name):
        sch = f"`spark_catalog`.`{name}`"
        self.s.sql(f"DROP SCHEMA IF EXISTS {sch} CASCADE")
        self.s.sql(f"CREATE SCHEMA {sch}")
        silver.ensure_state(self.s, sch)
        return sch

    def rows(self, q):
        return {r[0]: r[1] for r in self.s.sql(q).collect()}

    def versions(self, q, but=6):   # (id, v, start, end); `but`: below the lookback, in a rebuild only
        return sorted((r[0], r[1], int(str(r[2])), None if r[3] is None else int(str(r[3])))
                      for r in self.s.sql(q).collect() if r[0] != but)

    def run_all(self, statements):
        for q in [statements] if isinstance(statements, str) else statements:
            self.s.sql(q)

    def shared(self, late):
        sch = self.schema(f"sh{late}")
        tabs = {"t": silver.Table(source(late), method="shared", group="0", snapshot_table="snap", position=T)}
        self.landed(ROUND_1)
        silver.build_shared(self.s, tabs, sch, Position("lsn", "30"), threads=1)
        self.landed(ROUND_1 + ROUND_2)
        silver.apply_shared(self.s, tabs, sch, Position("lsn", "40"), threads=1)
        return sch, tabs

    def test_a_shared_group_applies_a_late_newer_event(self):
        sch, tabs = self.shared(LATE)
        self.assertEqual(self.rows(f"SELECT id, v FROM {sch}.t"), ROWS)
        again = silver.apply_shared(self.s, tabs, sch, Position("lsn", "40"), threads=1)
        self.assertEqual(again["0"][0], 0)   # read again, nothing newer: no row rewritten

    def test_off_a_shared_group_misses_it(self):   # late 0: as before, and no _seq column
        sch, _ = self.shared(0)
        self.assertEqual(self.rows(f"SELECT id, v FROM {sch}.t")[3], "s")
        cols = [r[0] for r in self.s.sql(f"DESCRIBE {sch}.`_latest_merged_0`").collect()]
        self.assertNotIn("_seq", cols)

    def hist(self, late):
        sch = self.schema(f"hi{late}")
        tabs = {"t": silver.Table(source(late), snapshot_table="snap", position=T)}
        self.landed(ROUND_1)
        history.run(self.s, tabs, sch, Position("lsn", "30"), threads=1, first=True)
        self.landed(ROUND_1 + ROUND_2)
        history.run(self.s, tabs, sch, Position("lsn", "40"), threads=1)
        self.s.sql(history.build_sql(tabs["t"], f"{sch}.`rebuilt`", Position("lsn", "40")))
        q = "SELECT id, v, __START_AT, __END_AT FROM {}"
        return self.versions(q.format(f"{sch}.`t__history`")), self.versions(q.format(f"{sch}.`rebuilt`"))

    def test_a_history_takes_late_versions_between_others(self):
        got, rebuilt = self.hist(LATE)
        self.assertEqual(got, rebuilt)
        self.assertIn((1, "a", 10, 20), got)   # ended at the late version, not at 30
        self.assertIn((1, "b", 20, 30), got)

    def test_off_a_history_misses_them(self):
        got, rebuilt = self.hist(0)
        self.assertIn((1, "a", 10, 30), got)
        self.assertNotEqual(got, rebuilt)

    def test_a_table_group_reads_each_member_s_lookback(self):
        members = {m: CdcLog(m, "llog", "t", f"{m}.public.t", ["id"], {"id": "INT", "v": "STRING"}, seq="lsn",
                             late=LATE) for m in ("m1", "m2")}
        g = GroupLog.of(members)
        pos = {m: T for m in members}
        t = silver.Table(g, snapshot_table={m: f"snap_{m}" for m in members}, position=pos)
        dests = [m.destination for m in members.values()]
        to1, to2 = Position("lsn", "30"), Position("lsn", "40")
        self.landed(ROUND_1, dests)
        self.run_all(silver.late_build_sql(t, "`default`.`grp`", to1))
        self.s.sql(history.build_sql(t, "`default`.`grp_h`", to1))
        self.landed(ROUND_1 + ROUND_2, dests)
        after = {m: to1 for m in members}
        self.run_all(silver.late_merge_sql(g, "`default`.`grp`", after, to2, pos))
        self.run_all(history.merge_sql(t, "`default`.`grp_h`", after, to2))
        self.s.sql(history.build_sql(t, "`default`.`grp_hr`", to2))
        q = "SELECT id, v, __START_AT, __END_AT FROM {} WHERE _source = '{}'"
        for m in members:
            self.assertEqual(self.rows(f"SELECT id, v FROM `default`.`grp` WHERE _source = '{m}'"), ROWS)
            self.assertEqual(self.versions(q.format("`default`.`grp_h`", m)),
                             self.versions(q.format("`default`.`grp_hr`", m)))


class Producers(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.s = delta_spark()
        if cls.s is None:
            raise unittest.SkipTest("delta-spark and Java")

    def test_the_slowest_producer_holds_the_watermark(self):
        # producer 0 has landed up to 40, producer 1 only up to 25 (its 35 is still on the way)
        events = [(10, "create", 1, "a", 0), (40, "update", 1, "b", 0), (20, "create", 2, "a", 1),
                  (25, "update", 2, "b", 1)]
        self.s.sql("CREATE OR REPLACE TEMP VIEW llog AS SELECT * FROM VALUES "
                   f"{', '.join(value(*e) for e in events)} AS t(destination, partition, operation, key, value)")
        self.assertEqual(source(0).watermark(self.s), Position("lsn", "40"))
        self.assertEqual(source(0, producer="partition").watermark(self.s), Position("lsn", "25"))


if __name__ == "__main__":
    unittest.main()
