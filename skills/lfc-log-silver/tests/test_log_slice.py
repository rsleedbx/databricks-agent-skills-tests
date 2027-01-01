"""Offline checks of lfc_log_silver.log_slice (fake session): which reads take a round's slice of the log (only those
it holds every event of), the floors a round's readers set, the slice's SQL (made anew, or MERGEd from the files
written since its last read), and that a round clears it.

    python3 -m unittest skills/lfc-log-silver/tests/test_log_slice.py
"""
import json
import os
import sys
import types
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-change-source", "scripts"))
from lfc_change_source import cdc_log  # noqa: E402
from lfc_change_source.cdc_log import CdcLog, read_from  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_change_source.gateway_log import from_gateway  # noqa: E402
from lfc_change_source.group_log import GroupLog  # noqa: E402
from lfc_log_silver import log_slice, silver, silver_round  # noqa: E402

LOG = "`c`.`x`.`cdc_log`"
SL = "`c`.`s`.`_log_slice_x`"
COLS = {"destination": "STRING", "operation": "STRING", "idempotency_key": "STRING", "key": "VARIANT",
        "value": "VARIANT"}


def P(v):
    return Position("lsn", str(v))


def one(db="a", table="t", keys=("id",)):
    return CdcLog(db, LOG, table, f"{db}.dbo.{table}", list(keys), {"id": "INT", "n": "INT"}, seq="lsn")


def ok(q):
    return types.SimpleNamespace(collect=lambda: [types.SimpleNamespace(asDict=lambda: {"num_affected_rows": 1})])


class Reads(unittest.TestCase):
    def tearDown(self):
        cdc_log.SLICES.clear()

    def test_read_table_is_a_tables_own_choice_for_one_source_or_a_group(self):   # _from and silver's shared reads share it
        cdc_log.SLICES[LOG] = (SL, "lsn", {"a.dbo.t": "5", "b.dbo.t": "7"})
        one_src = one("a")
        self.assertEqual(cdc_log.read_table([one_src], P(6), P(9)), one_src._from(P(6), P(9)))
        self.assertEqual(cdc_log.read_table([one_src], P(4), P(9)), LOG)   # before the floor: the log
        grp = [one("a"), one("b")]
        self.assertEqual(cdc_log.read_table(grp, P(7), P(9)), SL)          # each member at or past its floor
        self.assertEqual(cdc_log.read_table(grp, P(6), P(9)), LOG)         # b's floor is 7: from the log
        self.assertEqual(cdc_log.read_table(grp, P(7), P(9)),
                         read_from(LOG, "lsn", [("a.dbo.t", P(7)), ("b.dbo.t", P(7))], P(9)))
        self.assertEqual(cdc_log.read_table([one("a"), one("c")], P(6), P(9)), LOG)   # a member the slice lacks
        self.assertEqual(cdc_log.read_table([one("a", keys=())], P(6), P(9)), LOG)    # keyless: the log

    def test_a_read_takes_the_slice_only_when_it_holds_every_event_the_read_wants(self):
        cdc_log.SLICES[LOG] = (SL, "lsn", {"a.dbo.t": "5", "b.dbo.t": "7"})
        self.assertEqual(read_from(LOG, "lsn", [("a.dbo.t", P(5)), ("b.dbo.t", P(9))], P(20)), SL)
        for starts, to, why in (([("a.dbo.t", P(4))], P(20), "before its floor"),
                                ([("a.dbo.t", None)], P(20), "from the start"),
                                ([("c.dbo.t", P(9))], P(20), "a destination it lacks"),
                                ([("a.dbo.t", P(9))], None, "to the latest: a view's"),
                                ([("a.dbo.t", Position("ts_ns", "9"))], P(20), "another kind"),
                                ([], P(20), "no destination")):
            self.assertEqual(read_from(LOG, "lsn", starts, to), LOG, why)
        self.assertEqual(read_from("`c`.`x`.`other`", "lsn", [("a.dbo.t", P(9))], P(20)), "`c`.`x`.`other`")

    def test_a_tables_reads_take_the_slice_and_a_keyless_or_other_logs_never(self):
        cdc_log.SLICES[LOG] = (SL, "lsn", {"a.dbo.t": "5"})
        t = one()
        for q in (t.changes_sql(P(6), P(9)), t.drift_sql(P(6), P(9)), t.before_sql(P(6), P(9))):
            self.assertIn(f"FROM {SL}", q)
            self.assertNotIn(LOG, q)
        self.assertIn(f"FROM {LOG}", t.changes_sql(P(4), P(9)))
        self.assertIn(f"FROM {LOG}", t.changes_sql(None, P(9)))
        self.assertIn(f"FROM {LOG}", one(keys=()).rows_sql(P(6), P(9)))   # keyless: the log holds its duplicates
        gw = from_gateway("gw", LOG, {"id": "T1", "keys": ["id"], "columns": [("id", "INT", "C1")]}, "a.dbo.t")
        self.assertNotIn(SL, gw.changes_sql(None, None))
        g = lambda v: Position("gateway_cursor", v)   # noqa: E731
        self.assertNotIn(SL, gw.changes_sql(g("00000000000000000006"), g("00000000000000000009")))   # another kind
        cdc_log.SLICES[LOG] = (SL, "gateway_cursor", {"a.dbo.t": "00000000000000000005"})
        self.assertIn(f"FROM {SL}", gw.changes_sql(g("00000000000000000006"), g("00000000000000000009")))   # its kind
        self.assertIn(f"FROM {LOG}", gw.changes_sql(g("00000000000000000004"), g("00000000000000000009")))   # before it
        self.assertEqual(t.watermark.__name__, "watermark")   # the newest event: always the log (not changed here)

    def test_a_group_takes_the_slice_only_when_every_member_is_held(self):
        cdc_log.SLICES[LOG] = (SL, "lsn", {"a.dbo.t": "5", "b.dbo.t": "5"})
        g = GroupLog.of({"a": one("a"), "b": one("b")})
        self.assertIn(f"FROM {SL}", g.changes_sql({"a": P(6), "b": P(5)}, {"a": P(9), "b": P(9)}))
        self.assertIn(f"FROM {SL}", g.drift_sql(P(6), P(9)))
        self.assertIn(f"FROM {LOG}", g.changes_sql({"a": P(6), "b": None}, {"a": P(9), "b": P(9)}))
        self.assertIn(f"FROM {LOG}", g.changes_sql({"a": P(6), "b": P(4)}, {"a": P(9), "b": P(9)}))

    def test_a_shared_groups_merge_and_the_idle_check_take_it(self):
        cdc_log.SLICES[LOG] = (SL, "lsn", {"a.dbo.t": "5", "a.dbo.u": "5"})
        ms = [one("a", "t"), one("a", "u")]
        self.assertIn(f"FROM {SL}", silver.shared_changes_sql(ms, P(6), P(9)))
        self.assertIn(f"FROM {LOG}", silver.shared_changes_sql(ms, P(3), P(9)))
        seen = []

        def sql(q):
            seen.append(q)
            return types.SimpleNamespace(collect=list)
        silver.idle(types.SimpleNamespace(sql=sql), {"t": [ms[0]]}, P(9), {"t": ("lsn", "6")})
        self.assertIn(f"FROM {SL}", seen[0])


class Floors(unittest.TestCase):
    def test_each_destinations_floor_is_the_least_position_a_reader_is_after(self):
        tables = {"t": silver.Table(one("a", "t"), "merge", history=True),
                  "u": silver.Table(one("a", "u"), "shared", group="0"),
                  "v": silver.Table(one("a", "v"), "view"),
                  "w": silver.Table(one("a", "w", keys=()), "merge")}
        kept = {"t": ("lsn", "8"), "t__history": ("lsn", "6"), "u": ("lsn", "2"), "_latest_merged_0": ("lsn", "7"),
                "v": ("lsn", "1"), "w": ("lsn", "1")}
        got = log_slice.floors(tables, kept, P(9))
        self.assertEqual({d: p.value for d, p in got[(LOG, "lsn")].items()}, {"a.dbo.t": "6", "a.dbo.u": "7"})
        # a group not kept yet: the member's own; a reader with none kept sets no floor
        got = log_slice.floors(tables, {"u": ("lsn", "2"), "t": ("lsn", "8")}, P(9))
        self.assertEqual({d: p.value for d, p in got[(LOG, "lsn")].items()}, {"a.dbo.t": "8", "a.dbo.u": "2"})

    def test_floors_go_by_member_and_a_table_behind_its_member_by_its_own(self):
        lo = {"a.dbo.t": P(6), "a.dbo.u": P(6), "a.dbo.z": P(2), "b.dbo.t": P(9)}   # z: no change moves it
        of = {"a.dbo.t": "a", "a.dbo.u": "a", "a.dbo.z": "a", "b.dbo.t": "b"}
        f = log_slice.keyed(lo, of, "lsn")
        self.assertEqual(f["by"], "substring_index(destination, '.', 1)")
        self.assertEqual((f["m"], f["d"]), ({"a": "6", "b": "9"}, {"a.dbo.z": "2"}))
        self.assertEqual(f["held"], {"a.dbo.t": "6", "a.dbo.u": "6", "a.dbo.z": "2", "b.dbo.t": "9"})
        self.assertEqual(log_slice.bound("lsn", f), "least(try_element_at(map('a', 6, 'b', 9), substring_index("
                         "destination, '.', 1)), try_element_at(map('a.dbo.z', 2), destination))")
        self.assertEqual(log_slice.bound("lsn", f, {"b"}), "try_element_at(map('b', 9), substring_index(destination, "
                         "'.', 1))")
        self.assertNotEqual(f["sig"]["a"], log_slice.keyed({"a.dbo.t": P(6)}, of, "lsn")["sig"]["a"])
        f = log_slice.keyed(lo, dict(of, **{"a.dbo.u": "x"}), "lsn")   # not every destination its member's
        self.assertEqual((f["by"], f["d"]), ("destination", {}))
        self.assertEqual(f["m"], {"a.dbo.t": "6", "a.dbo.u": "6", "a.dbo.z": "2", "b.dbo.t": "9"})

    def test_a_member_is_held_on_only_with_its_destinations_and_no_floor_gone_back(self):
        of = {"a.dbo.t": "a", "a.dbo.z": "a", "b.dbo.t": "b", "c.dbo.t": "c"}
        f = log_slice.keyed({"a.dbo.t": P(6), "a.dbo.z": P(2), "b.dbo.t": P(9), "c.dbo.t": P(9)}, of, "lsn")
        was = {"m": {"a": ["5", f["sig"]["a"]], "b": ["9", "other"]}, "d": {"a.dbo.z": "2"}}
        self.assertEqual(log_slice.held_on("lsn", f, was), {"a"})   # b: its destinations changed; c: new
        was["d"]["a.dbo.z"] = "3"   # z's floor went back (3 -> 2): a is read from the whole log
        self.assertEqual(log_slice.held_on("lsn", f, was), set())


class Writes(unittest.TestCase):

    def tearDown(self):
        cdc_log.SLICES.clear()
        log_slice.MODE = ""

    def test_a_round_slice_is_every_event_past_its_floor(self):
        f = log_slice.keyed({"a.dbo.t": P(5)}, {}, "lsn")
        q = log_slice.round_sql(LOG, "lsn", SL, f)
        self.assertTrue(q.startswith(f"CREATE OR REPLACE TABLE {SL} CLUSTER BY (destination)"))
        self.assertIn("value:source:lsn::BIGINT > try_element_at(map('a.dbo.t', 5), destination)", q)

    def test_a_kept_slice_reads_only_new_files_for_a_member_it_holds_on(self):
        of = {f"{m}.dbo.t": m for m in "abcd"}
        f = log_slice.keyed({d: P(5) for d in of}, of, "lsn")
        old = ("2026-12-21 10:00:00", {"m": {"a": ["4", f["sig"]["a"]], "b": ["6", f["sig"]["b"]],
                                             "c": ["4", "old"]}, "d": {}})
        q = log_slice.files_sql(LOG, "lsn", SL, f, old, COLS)
        new, whole = q.split(" UNION ALL ")[:2]
        self.assertIn("_metadata.file_modification_time >= TIMESTAMP '2026-12-21 10:00:00' - INTERVAL 600 SECONDS", new)
        self.assertIn("map('a', 5), substring_index(destination, '.', 1))", new)   # held on: new files only
        # its floor gone back (b), its destinations changed (c), new (d): the whole log
        self.assertIn("map('b', 5, 'c', 5, 'd', 5), substring_index(destination", whole)
        self.assertNotIn("file_modification_time", whole)
        self.assertIn("PARTITION BY destination, operation, value:source:lsn::BIGINT, key::STRING, idempotency_key, "
                      "md5(to_json(value))", q)   # two events alike in all but their value are two
        self.assertIn("s.idempotency_key <=> n.idempotency_key AND (n.operation = 'lfc_slice' OR "
                      "md5(to_json(s.value)) = md5(to_json(n.value)))", q)   # the marker matched by its place
        self.assertIn("WHEN NOT MATCHED BY SOURCE AND NOT coalesce(s.value:source:lsn::BIGINT > "
                      "try_element_at(map('a', 5, 'b', 5, 'c', 5, 'd', 5), substring_index(s.destination, '.', 1)), false) "
                      "THEN DELETE", q)
        self.assertIn("'' AS `destination`, 'lfc_slice' AS `operation`, CAST(NULL AS STRING) AS `idempotency_key`", q)
        self.assertNotIn("file_modification_time", log_slice.files_sql(LOG, "lsn", SL, f, (None, {}), COLS))
        mark = json.loads(q.split("\"floors\":', '")[1].split("', '}'")[0])
        self.assertEqual(mark["m"]["a"], ["5", f["sig"]["a"]])
        self.assertEqual(log_slice.marker(json.dumps({"read_at": "t", "floors": mark})), ("t", mark))

    def test_a_round_sets_the_slices_its_reads_take_and_a_failed_one_leaves_the_log(self):
        tables = {"t": silver.Table(one("a", "t"), "merge")}
        seen = []

        def sql(q):
            seen.append(q)
            return ok(q)
        log_slice.MODE = "round"
        got = log_slice.update(types.SimpleNamespace(sql=sql), tables, "`c`.`s`", {"t": ("lsn", "5")}, P(9))
        target = f"`c`.`s`.`{log_slice.name(LOG)}`"
        self.assertEqual(got, {LOG: target})
        self.assertEqual(cdc_log.SLICES[LOG], (target, "lsn", {"a.dbo.t": "5"}))
        self.assertIn(f"FROM {target}", tables["t"].src.changes_sql(P(5), P(9)))

        def bad(q):
            raise RuntimeError("no")
        self.assertEqual(log_slice.update(types.SimpleNamespace(sql=bad), tables, "`c`.`s`", {"t": ("lsn", "5")},
                                          P(9)), {})
        self.assertEqual(cdc_log.SLICES, {})
        log_slice.MODE = ""
        self.assertEqual(log_slice.update(types.SimpleNamespace(sql=sql), tables, "`c`.`s`", {}, P(9)), {})

    def test_a_log_of_two_position_kinds_is_read_as_it_is(self):
        gw = from_gateway("gw", LOG, {"id": "T1", "keys": ["id"], "columns": [("id", "INT", "C1")]}, "g.dbo.t")
        tables = {"t": silver.Table(one("a", "t"), "merge"), "u": silver.Table(gw, "merge")}
        kept = {"t": ("lsn", "5"), "u": ("gateway_cursor", "00000000000000000005")}
        seen = []
        log_slice.MODE = "round"
        try:
            got = log_slice.update(types.SimpleNamespace(sql=lambda q: seen.append(q) or ok(q)), tables, "`c`.`s`",
                                   kept, P(9))
        finally:
            log_slice.MODE = ""
        self.assertEqual((got, seen, cdc_log.SLICES), ({}, [], {}))   # one slice a log: neither kind takes it
        one_kind = {"u": silver.Table(gw, "merge")}
        log_slice.MODE = "round"
        try:
            got = log_slice.update(types.SimpleNamespace(sql=ok), one_kind, "`c`.`s`", {"u": kept["u"]},
                                   Position("gateway_cursor", "00000000000000000009"))
        finally:
            log_slice.MODE = ""
        self.assertEqual(list(got), [LOG])   # a gateway's log alone: sliced
        self.assertEqual(cdc_log.SLICES[LOG][1], "gateway_cursor")
        log_slice.clear()

    def test_a_kept_slice_reads_its_marker_then_merges(self):
        tables = {"t": silver.Table(one("a", "t"), "merge")}
        seen = []
        mark = json.dumps({"read_at": "2026-12-21 10:00:00", "floors": {}})

        def sql(q):
            seen.append(q)
            rows = ([("destination", "STRING"), ("operation", "STRING"), ("", ""), ("# Clustering", "")]
                    if q.startswith("DESCRIBE") else [("s", "t", False)] if q.startswith("SHOW TABLES")
                    else [(mark,)] if "lfc_slice'" in q and q.startswith("SELECT") else [])
            return types.SimpleNamespace(collect=lambda: rows)
        log_slice.MODE = "files"
        log_slice.update(types.SimpleNamespace(sql=sql), tables, "`c`.`s`", {"t": ("lsn", "5")}, P(9))
        self.assertTrue(seen[-1].startswith(f"MERGE INTO `c`.`s`.`{log_slice.name(LOG)}` s USING"), seen[-1][:80])
        self.assertNotIn("CREATE TABLE", " ".join(seen))

    def test_a_round_clears_its_slices_even_when_it_fails(self):
        cdc_log.SLICES[LOG] = (SL, "lsn", {})
        real = silver_round._round

        def boom(*a, **k):
            raise RuntimeError("round")
        silver_round._round = boom
        try:
            with self.assertRaises(RuntimeError):
                silver_round.run(None, {}, "`c`.`s`", P(9))
        finally:
            silver_round._round = real
        self.assertEqual(cdc_log.SLICES, {})


class PerContextSlices(unittest.TestCase):
    """cdc_log.SLICES is held per context: a thread (a landing's round) starts with none, its clear() leaves another
    thread's slices as they are, and the worker threads of a round (tracing.child: a copy of its context) read its slices."""

    def tearDown(self):
        cdc_log.SLICES.clear()

    def test_a_thread_starts_with_no_slices_and_its_clear_leaves_the_callers(self):
        import threading
        cdc_log.SLICES[LOG] = (SL, "lsn", {"a.dbo.t": "5"})
        seen = {}

        def landing():
            seen["start"] = LOG in cdc_log.SLICES   # no caller's slice
            cdc_log.SLICES.reset()
            cdc_log.SLICES[LOG + "_own"] = (SL, "lsn", {})
            cdc_log.SLICES.clear()
            seen["own_cleared"] = LOG + "_own" not in cdc_log.SLICES
        t = threading.Thread(target=landing)
        t.start()
        t.join()
        self.assertEqual(seen, {"start": False, "own_cleared": True})
        self.assertIn(LOG, cdc_log.SLICES)   # the caller's slice: not cleared by the other thread

    def test_a_worker_of_a_round_reads_the_rounds_slices(self):
        import contextvars
        from concurrent.futures import ThreadPoolExecutor
        from lfc_change_source import tracing
        cdc_log.SLICES.reset()
        cdc_log.SLICES[LOG] = (SL, "lsn", {"a.dbo.t": "5"})
        with ThreadPoolExecutor(1) as pool:
            got = pool.submit(tracing.child(lambda: read_from(LOG, "lsn", [("a.dbo.t", Position("lsn", "6"))], Position("lsn", "9")))).result()
        self.assertEqual(got, SL)
        self.assertEqual(contextvars.Context().run(lambda: LOG in cdc_log.SLICES), False)   # a fresh context has none


class RoundPoolsCarryTheContext(unittest.TestCase):
    """Every thread pool of a round's modules maps its work through tracing.child: a worker then runs in a copy of the
    round's context, so the round's slices (cdc_log.SLICES) are the ones its reads see (a plain worker has none), and the
    round's trace spans and batch count in its threads. The landings' pool (applier) is checked too."""

    def test_every_pool_map_and_submit_is_wrapped(self):
        import re
        scripts = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..")
        modules = [os.path.join(scripts, "lfc-log-silver", "scripts", "lfc_log_silver", n)
                   for n in ("silver.py", "history.py", "flowthrough.py")]
        modules.append(os.path.join(scripts, "lfc-flowthrough", "scripts", "lfc_flowthrough", "applier.py"))
        for path in modules:
            with open(path) as fh:
                for n, line in enumerate(fh, 1):
                    if re.search(r"\bpool\.(map|submit)\(", line):
                        self.assertIn("tracing.child(", line, f"{os.path.basename(path)}:{n} runs work in a pool untraced")


if __name__ == "__main__":
    unittest.main()
