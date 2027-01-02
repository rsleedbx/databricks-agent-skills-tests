"""lfc_change_source.land.bronze offline (a fake session): each tenant's bronze change data feed landed into the landing's
change log, one INSERT per table for all its tenants, each tenant from the version its newest progress record says it
landed through, progress moved by every range (rows or none), a tenant with no record refused (bronze_start first), a
start refused over rows the log already holds, a restarted table (a full refresh, a recreated table) held and named, a
version trimmed by retention read from the oldest kept one, the row shape (the gateway log's:
destination, operation, key as a JSON array of text, value with cursor.sequence and data by name).

    python3 -m unittest discover -s skills/lfc-change-source/tests -p 'test_land_bronze.py'
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from lfc_change_source import land  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_change_source.lfc_bronze import Bronze  # noqa: E402

LOG = "`c`.`ctl`.`cdc_log_bz`"
PROG = "`c`.`ctl`.`cdc_log_bz__bronze`"
LANDING = "bz"
T1 = "`cat`.`t001_bronze`.`account`"
T2 = "`cat`.`t002_bronze`.`account`"


class Row:
    def __init__(self, values):
        self.values = list(values)

    def __getitem__(self, i):
        return self.values[i]

    def asDict(self):
        return {"num_affected_rows": self.values[0]}


class Frame:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows


class Session:
    """Answers the statements land.bronze and bronze_start make. history: {table fq: {version: commit time in us}}; progress:
    the progress table's rows (destination, version, commit_us), oldest first (the newest written counts); log_rows: the
    destinations the log already holds rows for."""

    def __init__(self, history: dict, progress=(), log_rows=()):
        self.history, self.progress, self.log_rows = history, list(progress), set(log_rows)
        self.seen, self.log_inserts, self.progress_inserts = [], [], []

    def sql(self, q):
        self.seen.append(q)
        if q.startswith("SELECT max(version) AS latest, min(version) AS oldest"):
            fq = q.split("(DESCRIBE HISTORY ", 1)[1].split(")", 1)[0]
            last = int(q.split("WHEN version = ", 1)[1].split(" ", 1)[0])
            h = self.history[fq]
            return Frame([Row([max(h), min(h), h[max(h)], h.get(last)])])
        if q.startswith("CREATE TABLE IF NOT EXISTS") or q.startswith("CREATE OR REPLACE TABLE"):
            return Frame([])
        if q.startswith(f"SELECT 1 FROM {LOG} WHERE destination = "):
            dest = q.split("destination = ", 1)[1].split(" LIMIT", 1)[0].strip("'")
            return Frame([Row([1])] if dest in self.log_rows else [])
        if q.startswith(f"SELECT destination, max_by(version, at), max_by(commit_us, at) FROM {PROG}"):
            out = {}
            for d, v, us in self.progress:   # written in order: the last one for a destination counts
                out[d] = (v, us)
            return Frame([Row([d, v, us]) for d, (v, us) in out.items()])
        if q.startswith(f"INSERT INTO {LOG} (destination, operation, key, value, gateway, file)"):
            self.log_inserts.append(q)
            return Frame([Row([1])])
        if q.startswith(f"INSERT INTO {PROG} (destination, version, commit_us, at) VALUES"):   # bronze and bronze_start
            self.progress_inserts.append(q)
            return Frame([])
        raise AssertionError(f"unexpected statement: {q[:160]}")


def src(tenant: str, table: str = "account") -> Bronze:
    fq = f"`cat`.`{tenant}_bronze`.`{table}`"
    return Bronze(tenant, fq, table, ["id"], ["id", "v"])


class Land(unittest.TestCase):
    def test_one_insert_for_a_table_with_every_tenant_of_it(self):
        s = Session({T1: {3: 3, 9: 9}, T2: {7: 7}}, progress=[("t001.account", 3, 3), ("t002.account", 7, 7)])
        added, held = land.bronze(s, LOG, LANDING, [src("t001"), src("t002")])
        self.assertEqual(len(s.log_inserts), 1)   # t002 is at its latest: only t001's rows go
        self.assertIn("'t001.account' AS destination", s.log_inserts[0])
        self.assertNotIn("t002.account", s.log_inserts[0])
        self.assertEqual((added, held), (1, []))

    def test_each_tenant_reads_from_its_own_landed_version_and_progress_moves_to_latest(self):
        s = Session({T1: {3: 3, 9: 9}, T2: {6: 6, 9: 9}}, progress=[("t001.account", 3, 3), ("t002.account", 6, 6)])
        land.bronze(s, LOG, LANDING, [src("t001"), src("t002")])
        q = s.log_inserts[0]
        self.assertIn("table_changes('cat.t001_bronze.account', 4, 9)", q)   # after 3: from 4
        self.assertIn("table_changes('cat.t002_bronze.account', 7, 9)", q)   # after 6: from 7
        self.assertEqual(q.count("UNION ALL"), 1)
        self.assertIn("('t001.account', 9, 9, current_timestamp())", s.progress_inserts[0])
        self.assertIn("('t002.account', 9, 9, current_timestamp())", s.progress_inserts[0])

    def test_progress_moves_past_a_range_with_no_rows(self):
        # OPTIMIZE-only commits: the range reads nothing, but its end is the landed version next time
        s = Session({T1: {3: 3, 9: 9}}, progress=[("t001.account", 3, 3)])
        land.bronze(s, LOG, LANDING, [src("t001")])
        self.assertIn("('t001.account', 9, 9, current_timestamp())", s.progress_inserts[0])

    def test_a_start_is_recorded_from_the_snapshot_version_and_the_land_reads_after_it(self):
        s = Session({T1: {5: 5, 9: 9}})
        land.bronze_start(s, LOG, src("t001"), 5)
        self.assertIn("('t001.account', 5, 5, current_timestamp())", s.progress_inserts[0])
        self.assertIn(f"CREATE TABLE IF NOT EXISTS {PROG}", " ".join(s.seen))   # the progress table made first
        s.progress.append(("t001.account", 5, 5))   # as the table would read it back
        land.bronze(s, LOG, LANDING, [src("t001")])
        self.assertIn("table_changes('cat.t001_bronze.account', 6, 9)", s.log_inserts[0])

    def test_a_start_of_a_version_the_table_lacks_is_refused(self):
        with self.assertRaisesRegex(ValueError, "no version 7 in its history"):
            land.bronze_start(Session({T1: {5: 5}}), LOG, src("t001"), 7)

    def test_a_start_over_rows_the_log_holds_is_refused(self):
        s = Session({T1: {5: 5, 9: 9}}, log_rows=["t001.account"])
        with self.assertRaisesRegex(ValueError, "the log holds its rows"):
            land.bronze_start(s, LOG, src("t001"), 5)
        self.assertEqual(s.progress_inserts, [])

    def test_no_recorded_start_is_refused(self):
        s = Session({T1: {9: 9}})
        with self.assertRaisesRegex(ValueError, "no start recorded"):
            land.bronze(s, LOG, LANDING, [src("t001")])
        self.assertEqual(s.log_inserts, [])

    def test_nothing_committed_since_the_landed_version_writes_nothing(self):
        s = Session({T1: {5: 5}}, progress=[("t001.account", 5, 5)])
        self.assertEqual(land.bronze(s, LOG, LANDING, [src("t001")]), (0, []))
        self.assertEqual((s.log_inserts, s.progress_inserts), ([], []))

    def test_a_recreated_table_is_held_and_named(self):
        # version 9 is the old table's (commit 90); the current table's version 9 committed at 900
        s = Session({T1: {9: 900}}, progress=[("t001.account", 9, 90)])
        added, held = land.bronze(s, LOG, LANDING, [src("t001")])
        self.assertEqual((added, held), (0, ["t001.account"]))
        self.assertEqual((s.log_inserts, s.progress_inserts), ([], []))

    def test_a_restart_stays_held_while_the_old_rows_are_in_the_log(self):
        s = Session({T1: {5: 500, 9: 900}}, progress=[("t001.account", 9, 90)], log_rows=["t001.account"])
        self.assertEqual(land.bronze(s, LOG, LANDING, [src("t001")]), (0, ["t001.account"]))
        with self.assertRaisesRegex(ValueError, "the log holds its rows"):
            land.bronze_start(s, LOG, src("t001"), 5)

    def test_a_landed_version_aged_out_of_the_history_still_lands(self):
        # log retention removed version 3 and older: the history's oldest is 4, so 4.. is read (not a restart)
        s = Session({T1: {4: 4, 9: 9}}, progress=[("t001.account", 3, 3)])
        self.assertEqual(land.bronze(s, LOG, LANDING, [src("t001")]), (1, []))
        self.assertIn("table_changes('cat.t001_bronze.account', 4, 9)", s.log_inserts[0])

    def test_a_trimmed_change_feed_past_the_landed_version_is_refused(self):
        s = Session({T1: {6: 6, 9: 9}}, progress=[("t001.account", 3, 3)])
        with self.assertRaisesRegex(ValueError, "trimmed past version 3"):
            land.bronze(s, LOG, LANDING, [src("t001")])
        self.assertEqual(s.log_inserts, [])

    def test_a_table_whose_versions_went_back_is_held(self):
        s = Session({T1: {5: 5}}, progress=[("t001.account", 9, 9)])
        self.assertEqual(land.bronze(s, LOG, LANDING, [src("t001")]), (0, ["t001.account"]))

    def test_one_history_scan_per_tenant_and_table(self):
        s = Session({T1: {3: 3, 9: 9}}, progress=[("t001.account", 3, 3)])
        land.bronze(s, LOG, LANDING, [src("t001")])
        self.assertEqual(sum(1 for q in s.seen if "DESCRIBE HISTORY" in q), 1)

    def test_the_row_shape_is_the_gateway_log_shape(self):
        q = land.bronze_rows_sql(src("t001"), LANDING, Position("delta_version", "-1"), Position("delta_version", "9"))
        self.assertIn("array(CAST(`id` AS STRING))", q)                                      # the key: text, in key order
        self.assertIn("lpad(CAST(_seq.v AS STRING), 20, '0') || CAST(_seq.o AS STRING)", q)  # cursor.sequence
        self.assertIn("named_struct('cursor', named_struct('sequence',", q)
        self.assertIn("'data', named_struct('id', `id`, 'v', `v`)", q)                      # data by column name
        self.assertIn("WHEN 'insert' THEN 'create' WHEN 'update_postimage' THEN 'update'", q)
        self.assertIn("map('timestampFormat', \"yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX\")", q)   # microseconds kept
        self.assertIn("'bz' AS gateway", q)
        self.assertIn("'t001.account' AS destination", q)

    def test_the_cursor_is_the_bronze_version_the_bronze_log_reads(self):
        from lfc_change_source.bronze_log import from_bronze
        from lfc_change_source.cdc_log import SEQUENCES
        self.assertEqual(SEQUENCES["bronze_version"], "value:cursor.sequence::STRING")
        self.assertIsNotNone(from_bronze("t001.account", LOG, "t001.account", ["id"], {"id": "BIGINT"}))
        # a delete at version 3 (o 0) sorts before an insert of version 3 (o 1): the insert wins a replacement
        self.assertLess(f"{3:020d}0", f"{3:020d}1")


class Hydrate(unittest.TestCase):
    def test_each_tenant_is_read_at_its_own_version_and_its_start_recorded_there(self):
        class Counting(Session):
            def sql(self, q):
                if q.startswith("SELECT count(*) FROM"):
                    return Frame([Row([7])])
                return super().sql(q)

        s = Counting({T1: {5: 5, 9: 9}, T2: {7: 7, 9: 9}})
        n = land.bronze_hydrate(s, "`c`.`snap`.`account`", [src("t001"), src("t002")],
                                {"t001": 5, "t002": 7}, LOG)
        ctas = [q for q in s.seen if q.startswith("CREATE OR REPLACE TABLE")][0]
        self.assertIn("FROM `cat`.`t001_bronze`.`account` VERSION AS OF 5", ctas)
        self.assertIn("FROM `cat`.`t002_bronze`.`account` VERSION AS OF 7", ctas)
        self.assertIn("'t001' AS _source", ctas)
        self.assertIn("UNION ALL", ctas)
        self.assertIn("('t001.account', 5, 5, current_timestamp())", s.progress_inserts[0])
        self.assertIn("('t002.account', 7, 7, current_timestamp())", s.progress_inserts[1])
        self.assertEqual(n, 7)

    def test_the_checks_come_before_the_snapshot_is_written(self):
        s = Session({T1: {5: 5}, T2: {7: 7}}, log_rows=["t002.account"])
        with self.assertRaisesRegex(ValueError, "the log holds its rows"):
            land.bronze_hydrate(s, "`c`.`snap`.`account`", [src("t001"), src("t002")], {"t001": 5, "t002": 7}, LOG)
        self.assertFalse(any(q.startswith("CREATE OR REPLACE") for q in s.seen))
        s = Session({T1: {5: 5}, T2: {7: 7}})
        with self.assertRaisesRegex(ValueError, "no version 9 in its history"):
            land.bronze_hydrate(s, "`c`.`snap`.`account`", [src("t001"), src("t002")], {"t001": 5, "t002": 9}, LOG)
        self.assertFalse(any(q.startswith("CREATE OR REPLACE") for q in s.seen))

    def test_the_tenants_columns_must_match(self):
        s = Session({T1: {5: 5}, T2: {7: 7}})
        other = Bronze("t002", T2, "account", ["id"], ["v", "id"])
        with self.assertRaisesRegex(ValueError, "the tenants' columns differ"):
            land.bronze_hydrate(s, "`c`.`snap`.`account`", [src("t001"), other], {"t001": 5, "t002": 7}, LOG)

    def test_one_table_and_a_version_for_every_tenant(self):
        s = Session({T1: {5: 5}})
        with self.assertRaisesRegex(ValueError, "one table's tenants"):
            land.bronze_hydrate(s, "`c`.`snap`.`a`", [src("t001"), src("t001", "order")], {"t001": 5}, LOG)
        with self.assertRaisesRegex(ValueError, "no version to hydrate from"):
            land.bronze_hydrate(s, "`c`.`snap`.`a`", [src("t001")], {}, LOG)


if __name__ == "__main__":
    unittest.main()
