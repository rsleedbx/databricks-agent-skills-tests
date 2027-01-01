"""Offline checks of lfc_change_source: the contract and the Lakeflow Connect bronze adapter.

    python3 -m unittest skills/lfc-change-source/tests/test_change_source.py
"""
import json
import os
import sys
import types
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from lfc_change_source.contract import Position, Stats, last_change_sql  # noqa: E402
from lfc_change_source.lfc_bronze import Bronze  # noqa: E402

SAMPLES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "samples")
V = lambda n: Position("delta_version", str(n))  # noqa: E731


class Contract(unittest.TestCase):
    def test_position_text_round_trip(self):
        p = Position.parse("hlc:1700000000000000000.0000000001")
        self.assertEqual((p.kind, str(p)), ("hlc", "hlc:1700000000000000000.0000000001"))

    def test_last_change_per_key_by_seq(self):
        q = last_change_sql("SELECT 1", ["a", "b"])
        self.assertIn("PARTITION BY `a`, `b` ORDER BY _seq DESC", q)
        self.assertIn("WHERE `__lfc_n` = 1", q)


class LfcBronze(unittest.TestCase):
    b = Bronze("lob_001", "`c`.`s`.`account`", "account", ["a_id"], ["a_id", "a_balance"])

    def test_snapshot_pinned_and_changes_with_op_and_seq(self):
        self.assertEqual(self.b.snapshot_sql(V(8)), "SELECT `a_id`, `a_balance`, 'upsert' AS _op FROM `c`.`s`.`account` VERSION AS OF 8")
        q = self.b.changes_sql(V(3), V(8))
        self.assertIn("FROM table_changes('c.s.account', 4, 8) WHERE _change_type != 'update_preimage'", q)
        self.assertIn("CASE _change_type WHEN 'delete' THEN 'delete' ELSE 'upsert' END AS _op", q)
        self.assertIn("named_struct('v', _commit_version, 'o', CASE _change_type WHEN 'delete' THEN 0 ELSE 1 END) AS _seq", q)
        with self.assertRaises(ValueError):
            self.b.changes_sql(Position("lsn", "0/16B3748"), V(8))

    def test_commit_time_positions(self):   # read from a saved time, to the latest commit: no version lookup
        from lfc_change_source.lfc_bronze import TS, nothing_newer
        at = Position(TS, "2026-11-23T20:52:43.005Z")
        self.assertIn("TIMESTAMP AS OF TIMESTAMP'2026-11-23T20:52:43.005Z'", self.b.snapshot_sql(at))
        q = self.b.changes_sql(at, None)
        self.assertIn("table_changes('c.s.account', TIMESTAMP'2026-11-23T20:52:43.005Z' + INTERVAL 1 MICROSECOND)", q)
        self.assertIn("_commit_timestamp", q)   # what a consumer saves after reading by time
        with self.assertRaises(ValueError):
            self.b.changes_sql(at, V(9))   # one kind a range
        self.assertTrue(nothing_newer(RuntimeError("[DELTA_TIMESTAMP_GREATER_THAN_COMMIT] Timestamp ... is after")))
        self.assertFalse(nothing_newer(RuntimeError("[DELTA_CHANGE_DATA_FILE_NOT_FOUND]")))

    def test_watermark_and_stats_from_history(self):
        seen = []
        def sql(q):
            seen.append(q)
            row = (19,) if "max(version)" in q else (78, 1024, 2)
            return types.SimpleNamespace(collect=lambda: [row])
        s = types.SimpleNamespace(sql=sql)
        self.assertEqual(self.b.watermark(s), V(19))
        self.assertEqual(self.b.stats(s, V(16)), Stats(78, 1024, 2))
        self.assertIn("FROM (DESCRIBE HISTORY `c`.`s`.`account`) WHERE version > 16", seen[-1])


class CdcLog(unittest.TestCase):
    def test_changes_from_the_shared_log_by_destination_and_sequence(self):
        from lfc_change_source.cdc_log import SEQUENCES, CdcLog as Log
        src = Log("crdb1", "`m`.`zb`.`cdc_log`", "orders", "crdb1.public.orders", ["id"],
                  {"id": "BIGINT", "total": "DECIMAL(12,2)"}, seq="lsn")
        q = src.changes_sql(Position("lsn", "100"), Position("lsn", "200"))
        self.assertIn("CAST(key:id AS BIGINT) AS `id`", q)                       # a delete has only its key
        self.assertIn("CAST(value:after:total AS DECIMAL(12,2)) AS `total`", q)

        self.assertIn("destination = 'crdb1.public.orders' AND operation <> 'resolved' AND value:source:lsn::BIGINT > 100 AND "
                      "value:source:lsn::BIGINT <= 200", q)
        self.assertIn("CASE operation WHEN 'delete' THEN 0 ELSE 1 END) AS _seq", q)   # a delete before an insert
        self.assertTrue(src.shared)
        self.assertIn("ROW_NUMBER() OVER (PARTITION BY `id`", src.snapshot_sql())   # from the log alone: no snapshot here
        with self.assertRaises(ValueError):
            src.changes_sql(Position("ts_ns", "1"), None)   # another source's kind of position
        with self.assertRaises(ValueError):
            Log("x", "t", "t", "d", ["id"], {"id": "INT"}, seq="gtid")
        self.assertEqual(set(SEQUENCES), {"ts_ns", "binlog", "lsn", "scn", "scn_rs", "ifx_lsn", "db2_lsn", "change_lsn",
                                          "gateway_cursor", "hlc", "bronze_version"})
        from lfc_change_source.cdc_log import TEXT, position_of
        self.assertIn("scn_rs", TEXT)   # padded SCN + rs_id: compared as text
        self.assertIn("COALESCE(value:source:rs_id::STRING, '')", SEQUENCES["scn_rs"])   # no rs_id keeps the SCN
        self.assertEqual(position_of("scn_rs", 2345668), "00000000000002345668")
        self.assertLess(position_of("scn_rs", 2345668), "00000000000002345668" + "0x000017.00003510.0010")
        self.assertEqual(position_of("lsn", 5), "5")


    def test_debezium_dates_and_timestamps_decoded(self):   # days and epoch numbers, by the column's precision
        from lfc_change_source.cdc_log import CdcLog
        src = CdcLog("pg1", "`m`.`zb`.`cdc_log`", "t", "pg1.public.t", ["id"],
                     {"id": "BIGINT", "d": "DATE", "ts": "TIMESTAMP_NTZ", "tz": "TIMESTAMP", "b": "BINARY"},
                     seq="lsn", precision={"ts": 3}, binhex=True)
        e = dict(zip(src.columns, src.column_exprs()))
        self.assertIn("date_add(DATE'1970-01-01', CAST(value:after:d::STRING AS INT))", e["d"])
        self.assertIn("CAST(value:after:ts::STRING AS BIGINT) * 1000", e["ts"])          # milliseconds: precision 3
        self.assertIn("timestamp_micros(CAST(value:after:tz::STRING AS BIGINT))", e["tz"])   # no precision: micro
        self.assertEqual(e["b"], "unhex(value:after:b::STRING) AS `b`")
        self.assertEqual(e["id"], "CAST(key:id AS BIGINT) AS `id`")

    def test_the_log_is_changes_only(self):   # a snapshot is a table of its own: no snapshot rows to choose between
        from lfc_change_source.cdc_log import CdcLog
        from lfc_change_source.gateway_log import from_gateway
        src = from_gateway("gw", "`c`.`x`.`log`", {"id": "T", "keys": ["id"], "columns": [("id", "INT", "C1")]}, "db.s.t")
        self.assertNotIn("'read'", src.snapshot_sql())
        self.assertFalse(hasattr(CdcLog("pg1", "`c`.`x`.`log`", "t", "pg1.public.t", ["id"], {"id": "INT"}, seq="lsn"),
                                 "current_sql"))                              # combining with a snapshot is silver's

    def test_a_table_with_no_event_yet_has_no_watermark(self):   # not Position("lsn", "None")
        from types import SimpleNamespace
        from lfc_change_source.cdc_log import CdcLog as Log
        src = Log("ms1", "`c`.`x`.`log`", "t", "ms1.db.dbo.t", ["id"], {"id": "INT"}, seq="lsn")
        rows = lambda v: SimpleNamespace(sql=lambda q: SimpleNamespace(  # noqa: E731
            collect=lambda: [("ms1.db.dbo.t", v)] if v is not None else []))   # complete_sql's (destination, position) rows
        self.assertIsNone(src.watermark(rows(None)))
        self.assertEqual(src.watermark(rows(42)), Position("lsn", "42"))

    def test_watermark_is_one_query_for_the_destination_or_the_group(self):   # landed_positions: CdcLog and GroupLog alike
        from types import SimpleNamespace
        from lfc_change_source.cdc_log import CdcLog as Log, landed_positions
        from lfc_change_source.group_log import GroupLog as G
        asked = []

        def session(rows):
            def sql(q):
                asked.append(q)
                return SimpleNamespace(collect=lambda: rows)
            return SimpleNamespace(sql=sql)
        src = Log("p1", "`c`.`x`.`log`", "t", "p1.dbo.t", ["id"], {"id": "INT"}, seq="lsn")
        self.assertEqual(src.watermark(session([("p1.dbo.t", 9)])), Position("lsn", "9"))
        self.assertEqual(len(asked), 1)
        self.assertIn("destination IN ('p1.dbo.t')", asked[0])
        hlc = Log("p1", "`c`.`x`.`log`", "t", "p1.dbo.t", ["id"], {"id": "INT"}, seq="hlc")
        self.assertEqual(hlc.watermark(session([("p1.dbo.t", "3.0")])), Position("hlc", "3.0"))
        self.assertIn("operation = 'resolved'", asked[-1])   # a changefeed's newest resolved mark
        g = G.of({"p1.d.s1": Log("p1.d.s1", "`c`.`x`.`log`", "t", "p1.d.s1.t", ["id"], {"id": "INT"}, seq="lsn"),
                  "p2.d.s2": Log("p2.d.s2", "`c`.`x`.`log`", "t", "p2.d.s2.t", ["id"], {"id": "INT"}, seq="lsn")})
        got = g.watermark(session([("p1.d.s1.t", 9)]))   # p2 has no event yet: None, not a position of 0
        self.assertEqual(got, {"p1.d.s1": Position("lsn", "9"), "p2.d.s2": None})
        self.assertEqual(landed_positions(session([("a", 1), ("b", None)]), "`c`.`x`.`log`", "lsn", "", ["a", "b"]), {"a": 1})


SEQ = "value:source:lsn::BIGINT"


class GroupLog(unittest.TestCase):
    """A table group's change source: every member in one scan, each from its own position, with _source."""
    LOG = "`c`.`s`.`cdc_log`"

    def group(self, cols2=None):
        from lfc_change_source.cdc_log import CdcLog as Log
        from lfc_change_source.group_log import GroupLog as G
        return G.of({"p1.d.s1": Log("p1.d.s1", self.LOG, "t", "p1.d.s1.t", ["id"], {"id": "INT", "v": "STRING"},
                                    seq="lsn"),
                     "p2.d.s2": Log("p2.d.s2", self.LOG, "t", "p2.d.s2.t", ["id"], cols2 or {"id": "INT", "v": "STRING"},
                                    seq="lsn", defaults={"w": "0"})})

    def test_each_member_from_its_own_range_in_one_scan(self):
        g = self.group()
        self.assertEqual((list(g.columns), g.keys), (["_source", "id", "v"], ["_source", "id"]))
        q = g.changes_sql({"p1.d.s1": Position("lsn", "5"), "p2.d.s2": None},
                          {"p1.d.s1": Position("lsn", "9"), "p2.d.s2": Position("lsn", "7")})
        self.assertEqual(q.count(f"FROM {self.LOG}"), 1)
        lo, hi = ("try_element_at(map('p1.d.s1.t', 5, 'p2.d.s2.t', NULL), destination)",
                  "try_element_at(map('p1.d.s1.t', 9, 'p2.d.s2.t', 7), destination)")
        self.assertIn(f"destination IN ('p1.d.s1.t', 'p2.d.s2.t') AND ({lo} IS NULL OR {SEQ} > {lo}) AND "
                      f"({hi} IS NULL OR {SEQ} <= {hi}) AND operation <> 'resolved'", q)   # p2 from the start
        self.assertIn("substring(destination, 1, length(destination) - 2) AS `_source`", q)
        one = g.changes_sql(Position("lsn", "3"), None)   # one position: every member at it
        self.assertIn(f"destination IN ('p1.d.s1.t', 'p2.d.s2.t') AND {SEQ} > 3 AND operation", one)

    def test_drift_on_the_version_bound_reads_the_feed_by_version(self):
        """On the bound the group's drift read (and its one feed) is bounded by commit version, not by each member's seq."""
        import copy
        from lfc_change_source.contract import Position as P
        g = self.group()
        g.by_version = True
        g.parts = {k: copy.copy(m) for k, m in g.parts.items()}
        for m in g.parts.values():
            m.by_version = True
        v = lambda n: P("log_version", str(n))  # noqa: E731
        q = g.drift_sql({"p1.d.s1": v(3), "p2.d.s2": v(5)}, {"p1.d.s1": v(9), "p2.d.s2": v(9)})
        self.assertIn("table_changes('`c`.`s`.`cdc_log`', 4, 9)", q)   # lowest member's version up to the newest
        self.assertIn("_commit_version > coalesce(try_element_at(map('p1.d.s1.t', 3, 'p2.d.s2.t', 5), destination), -1)", q)
        self.assertNotIn(f"{SEQ} >", q)   # no sequence bounds on the bound (SEQ is the output column only)
        self.assertNotIn(f"{SEQ} <=", q)

    def test_its_sql_grows_by_a_name_a_member_not_a_clause(self):
        from lfc_change_source.cdc_log import CdcLog as Log
        from lfc_change_source.group_log import GroupLog as G

        def sql(k):
            g = G.of({f"p{i}.d.s": Log(f"p{i}.d.s", self.LOG, "t", f"p{i}.d.s.t", ["id"], {"id": "INT"}, seq="lsn")
                      for i in range(k)})
            at = {s: Position("lsn", str(i)) for i, s in enumerate(g.members)}
            return g.changes_sql(at, at)
        self.assertEqual(sql(200).count(SEQ), sql(2).count(SEQ))   # the position's expression: as often for 200
        self.assertNotIn(" OR ", sql(200).replace(" IS NULL OR ", ""))
        odd = G.of({"a": Log("a", self.LOG, "t", "a.t", ["id"], {"id": "INT"}, seq="lsn"),
                    "b": Log("b", self.LOG, "t", "other.b.t", ["id"], {"id": "INT"}, seq="lsn")})
        self.assertIn("CASE destination WHEN 'a.t' THEN 'a' WHEN 'other.b.t' THEN 'b' END AS `_source`",
                      odd.changes_sql(None, None))   # a destination not <_source>.<table>: named one by one

    def test_a_key_is_one_a_member(self):   # each member's last change of a key: partitioned by _source too
        from lfc_change_source.contract import last_change_sql
        g = self.group()
        self.assertIn("PARTITION BY `_source`, `id`", last_change_sql(g.changes_sql(None, None), g.keys))

    def test_member_positions_as_sql_and_kept_text(self):
        from lfc_change_source.group_log import kind_of, position_from, position_text
        g = self.group()
        at = {"p1.d.s1": Position("lsn", "5"), "p2.d.s2": None}
        self.assertEqual(g.position_sql(at), "try_element_at(map('p1.d.s1', 5, 'p2.d.s2', -1), `_source`)")
        self.assertEqual(g.position_sql({"p1.d.s1": None, "p2.d.s2": None}), "-1")   # none yet: before every change
        self.assertEqual(position_text(at), '{"p1.d.s1": "5", "p2.d.s2": null}')
        self.assertEqual(position_from("lsn", position_text(at)), at)
        self.assertEqual(position_from("lsn", "7"), Position("lsn", "7"))   # a table kept before groups
        self.assertEqual(kind_of(at), "lsn")

    def test_columns_are_every_members_with_their_defaults(self):
        g = self.group({"id": "INT", "v": "STRING", "w": "INT"})
        self.assertEqual(list(g.columns), ["_source", "id", "v", "w"])
        self.assertIn("CAST(0 AS INT)", dict(zip(g.columns, g.column_exprs()))["w"])   # a member lacking it: default

    def test_members_must_agree(self):
        from lfc_change_source.cdc_log import CdcLog as Log
        from lfc_change_source.group_log import GroupLog as G
        a = Log("a", self.LOG, "t", "a.t", ["id"], {"id": "INT"}, seq="lsn")
        for b in (Log("b", self.LOG, "t", "b.t", ["id"], {"id": "BIGINT"}, seq="lsn"),   # another type
                  Log("b", self.LOG, "t", "b.t", ["k"], {"k": "INT"}, seq="lsn"),        # another key
                  Log("b", "`x`.`y`.`log`", "t", "b.t", ["id"], {"id": "INT"}, seq="lsn")):   # another log
            with self.assertRaises(ValueError):
                G.of({"a": a, "b": b})
        with self.assertRaises(ValueError):   # keyless: appended per source
            G.of({"a": Log("a", self.LOG, "t", "a.t", [], {"v": "INT"}, seq="lsn")})

    def test_no_one_destination_to_read_by_mistake(self):
        g = self.group()
        self.assertEqual(g.destinations, ["p1.d.s1.t", "p2.d.s2.t"])
        with self.assertRaises(TypeError):
            _ = g.destination
        with self.assertRaises(TypeError):
            _ = g.name
        self.assertIn("2 members", repr(g))

    def test_watermark_is_member_positions(self):
        g = self.group()
        session = types.SimpleNamespace(sql=lambda q: types.SimpleNamespace(collect=lambda: [("p1.d.s1.t", 12)]))
        self.assertEqual(g.watermark(session), {"p1.d.s1": Position("lsn", "12"), "p2.d.s2": None})

    def test_a_changefeeds_watermark_is_each_members_resolved_mark(self):   # events can land below the newest
        from lfc_change_source.cdc_log import CdcLog as Log
        from lfc_change_source.group_log import GroupLog as G
        g = G.of({s: Log(s, self.LOG, "t", f"{s}.t", ["id"], {"id": "INT"}, seq="hlc") for s in ("a", "b")})
        seen = []
        session = types.SimpleNamespace(sql=lambda q: seen.append(q) or types.SimpleNamespace(collect=lambda: []))
        self.assertEqual(g.watermark(session), {"a": None, "b": None})
        self.assertIn("max(value:resolved::STRING)", seen[0])
        self.assertIn("operation = 'resolved'", seen[0])

    def test_members_read_a_column_alike_and_are_cdc_logs(self):
        from lfc_change_source.cdc_log import CdcLog as Log
        from lfc_change_source.gateway_log import GatewayLog
        from lfc_change_source.group_log import GroupLog as G
        a = Log("a", self.LOG, "t", "a.t", ["id"], {"id": "INT", "x": "DECIMAL(10,2)"}, seq="lsn", precision={"x": 2})
        b = Log("b", self.LOG, "t", "b.t", ["id"], {"id": "INT", "x": "DECIMAL(10,2)"}, seq="lsn", precision={"x": 3})
        with self.assertRaisesRegex(ValueError, "precision"):
            G.of({"a": a, "b": b})
        gw = GatewayLog("b", self.LOG, "t", "b.t", ["id"], {"id": "INT"}, seq="lsn")
        with self.assertRaisesRegex(ValueError, "GatewayLog"):
            G.of({"a": Log("a", self.LOG, "t", "a.t", ["id"], {"id": "INT"}, seq="lsn"), "b": gw})
        from lfc_change_source.changefeed_log import from_changefeed   # read as a CdcLog reads: a member
        g = G.of({s: from_changefeed(s, self.LOG, f"{s}.d.t", ["id"], {"id": "INT"}) for s in ("a", "b")})
        self.assertEqual((g.seq, list(g.members)), ("hlc", ["a", "b"]))

    def test_a_gateways_members_are_a_group_read_by_column_id(self):
        from lfc_change_source.cdc_log import SLICED
        from lfc_change_source.gateway_log import from_gateway
        from lfc_change_source.group_log import GatewayGroupLog
        from lfc_change_source.group_log import GroupLog as G
        entry = {"id": "T", "keys": ["id", "sym"], "columns": [("id", "BIGINT", "C1"), ("sym", "STRING", "C2"),
                                                              ("v", "DECIMAL(8,2)", "C3")]}
        g = G.of({s: from_gateway(s, self.LOG, {**entry, "id": f"T_{s}"}, f"{s}.t") for s in ("db.s1", "db.s2")})
        self.assertIsInstance(g, GatewayGroupLog)
        self.assertIn(type(g), SLICED)   # a round slice holds it, as it holds its members
        self.assertEqual(g.row_sql(), "value:data")
        self.assertEqual(g.keys, ["_source", "id", "sym"])
        self.assertEqual(g.stored_key_values(), {"id": "try_variant_get(parse_json(k), '$[0]', 'BIGINT')",
                                                 "sym": "try_variant_get(parse_json(k), '$[1]', 'STRING')"})   # no _source
        self.assertIn("value:data.`C3`::DECIMAL(8,2) AS `v`", g.column_exprs())   # by column id, shared
        other = {**entry, "columns": [("id", "BIGINT", "C1"), ("sym", "STRING", "C2"), ("v", "DECIMAL(8,2)", "C9")]}
        with self.assertRaisesRegex(ValueError, "exprs"):   # a column read two ways: no group
            G.of({"db.s1": from_gateway("db.s1", self.LOG, entry, "db.s1.t"),
                  "db.s2": from_gateway("db.s2", self.LOG, other, "db.s2.t")})

    def test_a_real_gateways_members_each_with_its_own_table_id_read_alike(self):
        # a gateway names a table T<uoid> and its columns C<uoid>_<n>: every source's table has its own uoid
        from lfc_change_source.gateway_log import from_gateway
        from lfc_change_source.group_log import GroupLog as G

        def entry(uoid):
            return {"id": f"T{uoid}", "keys": ["id"],
                    "columns": [("id", "BIGINT", f"C{uoid}_1"), ("ts", "TIMESTAMP", f"C{uoid}_3")]}
        a = from_gateway("fis.t001", self.LOG, entry("_cKAr_5_1893581784"), "fis.t001.trade")
        b = from_gateway("fis.t002", self.LOG, entry("_cKAr_7_11147085"), "fis.t002.trade")
        self.assertIn("value:data.`C_cKAr_5_1893581784_1`::BIGINT AS `id`", a.column_exprs())   # one table: direct
        g = G.of({"fis.t001": a, "fis.t002": b})
        self.assertIn("try_cast(try_element_at(map_values(map_filter(CAST(value:data AS MAP<STRING, VARIANT>), (k, v) -> "
                      "endswith(k, '_1'))), 1) AS BIGINT) AS `id`", g.column_exprs())
        self.assertIn("endswith(k, '_3'))), 1) AS TIMESTAMP) AS `ts`", " ".join(g.column_exprs()))
        self.assertEqual(g.stored_values()["id"], "try_cast(try_element_at(map_values(map_filter(CAST(data AS MAP<STRING, "
                         "VARIANT>), (k, v) -> endswith(k, '_1'))), 1) AS BIGINT)")   # a stored row (value:data as data)
        odd = {**entry("_x"), "columns": [("id", "BIGINT", "C_y_1"), ("ts", "TIMESTAMP", "C_x_3")]}
        self.assertIsNone(from_gateway("fis.t003", self.LOG, odd, "fis.t003.trade").alike)   # not the id's form
        moved = {**entry("_z"), "columns": [("id", "BIGINT", "C_z_1"), ("ts", "TIMESTAMP", "C_z_4")]}
        with self.assertRaisesRegex(ValueError, "exprs"):   # another column number: still read two ways
            G.of({"fis.t001": a, "fis.t004": from_gateway("fis.t004", self.LOG, moved, "fis.t004.trade")})

    def test_drift_checks_each_member_against_its_own_columns(self):
        g = self.group({"id": "INT", "v": "STRING", "w": "INT"})   # only p2 has w (and a default for it)
        q = g.drift_sql(None, None)
        self.assertEqual(q.count(f"FROM {self.LOG}"), 1)
        self.assertIn("IF(destination IN ('p2.d.s2.t') AND value:after:w IS NOT NULL", q)   # its type: p2's only
        self.assertNotIn("'missing', 'col', 'w'", q)   # p1 doesn't know it, p2 has a default
        self.assertIn("IF(value:after:v IS NULL, named_struct('kind', 'missing', 'col', 'v')", q)   # every member
        self.assertIn("CASE destination WHEN 'p1.d.s1.t' THEN array('id', 'v') WHEN 'p2.d.s2.t' THEN "
                      "array('id', 'v', 'w') END", q)   # a column new to p1 only is p1's drift


class GatewayStaging(unittest.TestCase):
    here = os.path.join(os.path.dirname(os.path.abspath(__file__)), "samples", "gateway")

    def test_schema_file_to_columns_and_changes_sql(self):   # from the captured schema file
        from lfc_change_source import gateway_log
        from lfc_change_source import gateway_staging as gs
        text = open(os.path.join(self.here, "target_schema.0.json")).read()
        p = "/Volumes/c/s/staging/g/metadata/table_schemas/T_HuC79qK_50284_50300/target_schema.0.json"
        session = types.SimpleNamespace(sql=lambda q: types.SimpleNamespace(
            collect=lambda: [types.SimpleNamespace(p=p, value=text)]))
        t = gs.schemas(session, "/Volumes/c/s/staging/g")[("src_db", "lob_124", "history")]
        self.assertEqual(t["id"], "T_HuC79qK_50284_50300")
        self.assertEqual(t["gateway"], "/Volumes/c/s/staging/g")   # which gateway staged it, carried to its GatewayLog
        self.assertEqual(gateway_log.from_gateway("lob_124", "`c`.`s`.`cdc_log`", t, "src_db.lob_124.history").gateway,
                         "/Volumes/c/s/staging/g")
        self.assertEqual(t["keys"], ["h_t_id", "h_b_id", "h_a_id", "h_delta", "h_time", "h_filler"])   # keyless: all
        self.assertIn(("h_delta", "DECIMAL(12,2)", "C_HuC79qK_50284_50300_4"), t["columns"])
        self.assertEqual(gs.sql_type("INTEGER"), "INT")
        src = gs.Staging("lob_124", "/Volumes/c/s/staging/g", t)
        q = src.changes_sql(Position("cursor", "00000000/8F63FB10-0000000000000000000"), None)
        self.assertIn("data.`C_HuC79qK_50284_50300_4`::DECIMAL(12,2) AS `h_delta`", q)
        self.assertIn("table_id.uoid = 'T_HuC79qK_50284_50300' AND cursor.sequence > '00000000/8F63FB10-0000000000000000000'", q)
        self.assertIn("CASE operation WHEN 'DELETE' THEN 0 ELSE 1 END) AS _seq", q)   # the sample's DELETE first
        self.assertIn("/snapshot/T_HuC79qK_50284_50300/", src.snapshot_sql())
        self.assertNotIn("format => 'parquet')", src.snapshot_sql())   # the folder also holds qbc_checkpoint/ (not parquet)
        self.assertIn("pathGlobFilter => '*.parquet'", src.snapshot_sql())
        with self.assertRaises(ValueError):
            src.changes_sql(Position("lsn", "1"), None)

    def test_version_1_layout_says_why(self):   # by name, no table ids: the gateway had no applier manifest
        from lfc_change_source import gateway_staging as gs
        row = lambda p: types.SimpleNamespace(p=p, value="{}")   # noqa: E731
        s = types.SimpleNamespace(sql=lambda q: types.SimpleNamespace(collect=lambda: [
            row("/V/g/metadata/table_schemas/all_tables.json")]))
        with self.assertRaises(ValueError) as e:
            gs.schemas(s, "/V/g")
        self.assertIn("table ids off", str(e.exception))

    def test_cursor_sorts_as_text(self):   # fixed width: text order is commit order
        from lfc_change_source.gateway_staging import _cursor
        cs = [_cursor(0x9FD60E90, 0x4c8), _cursor(0x8F63FB10, 1), _cursor(0x9FD60E90, 0x4c7), _cursor(0xA0847CE0)]
        self.assertEqual(sorted(cs), [cs[1], cs[2], cs[0], cs[3]])

    def test_checkpoint_files_are_never_snapshot_data(self):   # integrated CDC: qbc_checkpoint/ holds no __sequence
        from lfc_change_source import gateway_staging as gs
        entry = {"id": "T1", "keys": ["id"], "columns": [("id", "INT", "C1")]}
        st = gs.Staging("gw_1", "/V/g", entry)
        seen = []
        s = types.SimpleNamespace(sql=lambda q: seen.append(q) or types.SimpleNamespace(collect=lambda: [("100",)]))
        self.assertEqual(st.snapshot_position(s).value, "100")
        self.assertIn("qbc_checkpoint", seen[0])                  # no folder known: every folder but the checkpoint
        self.assertIn("NOT LIKE '%/qbc_checkpoint/%'", seen[0])
        self.assertIn("NOT LIKE '%/qbc_checkpoint/%'", st.snapshot_sql())
        self.assertIn("LIKE concat('%/', (SELECT max(", st.snapshot_sql())   # the newest folder, checkpoint excluded
        seen.clear()
        gs.Staging("gw_1", "/V/g", entry, folder="100").snapshot_position(s)
        self.assertNotIn("qbc_checkpoint", seen[0])               # a folder known: read that folder only

    def test_finished_snapshot_is_the_gateways_token_rule(self):
        from lfc_change_source import gateway_staging as gs
        self.assertEqual(gs.token_path("/V/g", "T1"), "/V/g/metadata/snapshot/table_tokens/T1.json")
        done = {"state": "FINISHED", "jobRequestTimestamp": 1000, "startCursor": {"sequence": "00000042"}}
        self.assertEqual(gs.finished_snapshot(done, "/V/g", "T1"), ("/V/g/snapshot/T1/1000", "00000042"))
        self.assertEqual(gs.finished_snapshot(dict(done, startCursor=None), "/V/g", "T1"), ("/V/g/snapshot/T1/1000", ""))
        self.assertIsNone(gs.finished_snapshot(dict(done, state="RUNNING"), "/V/g", "T1"))   # still being written
        self.assertIsNone(gs.finished_snapshot({"state": "FINISHED"}, "/V/g", "T1"))         # no folder: not read

    def test_delete_orders_before_insert_in_both_readers(self):   # the one _seq idiom (contract.order_sql)
        from lfc_change_source import gateway_staging as gs
        from lfc_change_source.contract import order_sql
        self.assertEqual(order_sql("v", "op", "'DELETE'"),
                         "named_struct('v', v, 'o', CASE op WHEN 'DELETE' THEN 0 ELSE 1 END) AS _seq")
        entry = {"id": "T1", "keys": ["id"], "columns": [("id", "INT", "C1")]}
        q = gs.Staging("gw_1", "/V/g", entry).changes_sql(None, None)
        self.assertIn("CASE operation WHEN 'DELETE' THEN 0 ELSE 1 END) AS _seq", q)
        self.assertEqual(order_sql("v", "operation", "'delete'"),
                         "named_struct('v', v, 'o', CASE operation WHEN 'delete' THEN 0 ELSE 1 END) AS _seq")   # cdc_log's

    def test_empty_snapshot_folder_is_not_staged_yet(self):   # B8: folders with no parquet: Spark has no `path` column
        from lfc_change_source import gateway_staging as gs

        def failing(msg):
            def sql(q):
                raise Exception(msg)
            return types.SimpleNamespace(sql=sql)
        unresolved = ("[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `path` "
                      "cannot be resolved.")
        self.assertEqual(gs.newest_snapshots(failing(unresolved), "/V/g"), {})
        with self.assertRaises(Exception):   # any other failure is raised, not read as "no snapshot"
            gs.newest_snapshots(failing("[PERMISSION_DENIED] no access"), "/V/g")
        with self.assertRaises(Exception):   # another column missing is not the empty folder's
            gs.newest_snapshots(failing("[UNRESOLVED_COLUMN] `other` cannot be resolved"), "/V/g")
        rows = types.SimpleNamespace(sql=lambda q: types.SimpleNamespace(collect=lambda: [("T1", "100"), (None, None)]))
        self.assertEqual(gs.newest_snapshots(rows, "/V/g"), {"T1": "100"})

    def test_change_version_is_the_newest_staged_cursor(self):   # B9: CT cursor = change version, a number
        from lfc_change_source import gateway_staging as gs
        seen = []
        s = types.SimpleNamespace(sql=lambda q: seen.append(q) or types.SimpleNamespace(collect=lambda: [(4242,)]))
        self.assertEqual(gs.change_version(s, "/V/g"), 4242)
        self.assertIn("try_cast(cursor.sequence AS BIGINT)", seen[0])
        self.assertIn("read_files('/V/g/cdc/', format => 'json')", seen[0])
        none = types.SimpleNamespace(sql=lambda q: types.SimpleNamespace(collect=lambda: [(None,)]))
        self.assertIsNone(gs.change_version(none, "/V/g"))   # change files with no change version (CDC's LSNs)
        missing = types.SimpleNamespace(sql=lambda q: (_ for _ in ()).throw(Exception("[PATH_NOT_FOUND] /V/g/cdc")))
        self.assertIsNone(gs.change_version(missing, "/V/g"))   # no cdc folder yet
        other = types.SimpleNamespace(sql=lambda q: (_ for _ in ()).throw(Exception("[PERMISSION_DENIED]")))
        with self.assertRaises(Exception):
            gs.change_version(other, "/V/g")


    def test_every_staging_read_takes_a_folder_not_written_yet_as_not_staged(self):   # B23: the live round's codes
        from lfc_change_source import fanin_state
        from lfc_change_source import gateway_staging as gs

        class ServerOperationError(Exception):   # databricks-sql-connector's server error: the message is the server's
            pass
        not_staged = (   # the codes seen live: a cdc folder with no file, a snapshot folder with no parquet yet
            "[CF_PATH_DOES_NOT_EXIST_FOR_READ_FILES] Path does not exist: /Volumes/c/s/lfc/staging/cdc/. "
            "File or folder must exist before reading.",
            "[UNABLE_TO_INFER_SCHEMA] Unable to infer schema for JSON. It must be specified manually.",
            "[PATH_NOT_FOUND] Path does not exist: /Volumes/c/s/lfc/staging/snapshot/T1/.",
            "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `path` "
            "cannot be resolved.")
        entry = {"id": "T1", "keys": ["id"], "columns": [("id", "INT", "C1")]}
        st = gs.Staging("gw_1", "/V/g", entry)
        for msg in not_staged:
            def failing(q, msg=msg):
                raise ServerOperationError(msg)
            s = types.SimpleNamespace(sql=failing)
            self.assertIsNone(gs.change_version(s, "/V/g"), msg)
            self.assertEqual(gs.newest_snapshots(s, "/V/g"), {}, msg)
            with self.assertRaises(ServerOperationError) as cm:   # the caller's wait: the shared test says so
                st.snapshot_position(s)
            self.assertTrue(fanin_state.not_yet(cm.exception), msg)
            self.assertEqual(gs.snapshot_positions(s, "/V/g", {"T1": "100"}), {}, msg)
        # a watermark whose change files are there but whose snapshot is not staged yet: the change cursor stands
        calls = []

        def cdc_then_no_snapshot(q):
            calls.append(q)
            if len(calls) == 1:
                return types.SimpleNamespace(collect=lambda: [("00000000/00000001-0000000000000000001",)])
            raise ServerOperationError(not_staged[2])
        self.assertEqual(st.watermark(types.SimpleNamespace(sql=cdc_then_no_snapshot)).value,
                         "00000000/00000001-0000000000000000001")
        for other in ("[PERMISSION_DENIED] no access", "[UNRESOLVED_COLUMN] `other` cannot be resolved"):
            s = types.SimpleNamespace(sql=lambda q, other=other: (_ for _ in ()).throw(ServerOperationError(other)))
            with self.assertRaises(ServerOperationError):   # any other error is the caller's
                gs.change_version(s, "/V/g")
            with self.assertRaises(ServerOperationError):
                gs.newest_snapshots(s, "/V/g")
            with self.assertRaises(ServerOperationError):
                st.snapshot_position(s)

    def test_an_empty_snapshot_takes_its_finished_tokens_start(self):
        from lfc_change_source import gateway_staging as gs
        from lfc_change_source.fanin_state import not_yet
        entry = {"id": "T1", "keys": ["id"], "columns": [("id", "INT", "C1")]}

        def session(token):   # a snapshot folder 100 with no rows, and T1's token
            def sql(q):
                if "table_tokens" in q:
                    return types.SimpleNamespace(collect=lambda: [("T1",) + token] if token else [])
                if "UNION ALL" in q or "AS id" in q:
                    return types.SimpleNamespace(collect=lambda: [("T1", None, 0)])
                return types.SimpleNamespace(collect=lambda: [(None, 0)])
            return types.SimpleNamespace(sql=sql)
        finished = ("FINISHED", "100", "00000000/00000009-0000000000000000001")
        self.assertEqual(gs.snapshot_positions(session(finished), "/V/g", {"T1": "100"})["T1"].value, finished[2])
        st = gs.Staging("gw_1", "/V/g", entry, folder="100")
        self.assertEqual(st.snapshot_position(session(finished)).value, finished[2])   # not the text "None"
        self.assertEqual(gs.snapshot_positions(session(("FINISHED", "100", None)), "/V/g", {"T1": "100"})["T1"].value,
                         gs.FIRST)                                                     # no start cursor: every change
        self.assertNotIn("cursor.sequence >", st.changes_sql(gs.Position(gs.KIND, gs.FIRST), None))
        for waits in (("RUNNING", "100", "x"), ("FINISHED", "99", "x"), None):        # not done, an older one, no token
            self.assertEqual(gs.snapshot_positions(session(waits), "/V/g", {"T1": "100"}), {}, waits)
            with self.assertRaises(Exception) as cm:
                st.snapshot_position(session(waits))
            self.assertTrue(not_yet(cm.exception), waits)


    def test_one_missing_token_waits_alone(self):
        from lfc_change_source import gateway_staging as gs

        def sql(q):
            if "table_tokens/T2.json" in q:
                raise RuntimeError("[PATH_NOT_FOUND] Path does not exist: /V/g/metadata/snapshot/table_tokens/T2.json")
            return types.SimpleNamespace(collect=lambda: [("T1", "FINISHED", "100", "c1")])
        got = gs.empty_positions(types.SimpleNamespace(sql=sql), "/V/g", {"T1": "100", "T2": "100"})
        self.assertEqual({k: v.value for k, v in got.items()}, {"T1": "c1"})


class Land(unittest.TestCase):
    def test_copy_into_the_shared_log_and_read_by_cursor(self):   # a gateway's files in the Debezium log's shape
        from lfc_change_source import land
        from lfc_change_source.gateway_log import from_gateway
        seen = []
        s = types.SimpleNamespace(sql=lambda q: seen.append(q) or types.SimpleNamespace(
            collect=lambda: [types.SimpleNamespace(asDict=lambda: {"num_inserted_rows": 7})]))
        self.assertEqual(land.gateway(s, "/Volumes/c/s/st/g", "`c`.`x`.`cdc_log`", "gw_1"), 7)
        self.assertIn("COPY INTO `c`.`x`.`cdc_log`", seen[0])          # each file once
        self.assertIn("PATTERN = '*/*'", seen[0])                       # cdc/<producer>/<segment>
        self.assertIn("'singleVariantColumn' = 'event'", seen[0])
        self.assertIn("WHEN 'INSERT' THEN 'create'", seen[0])           # Debezium's words
        self.assertIn("WHEN 'REPLACE' THEN 'update'", seen[0])          # change tracking's insert: never a NULL operation
        entry = {"id": "T1", "keys": ["id"], "columns": [("id", "INT", "C1"), ("v", "STRING", "C2")]}
        src = from_gateway("lob_1", "`c`.`x`.`cdc_log`", entry, "db.lob_1.t")
        q = src.changes_sql(Position("gateway_cursor", "00000000/8F63FB10-0000000000000000001"), None)
        self.assertIn("value:data.`C2`::STRING AS `v`", q)
        self.assertIn("value:cursor.sequence::STRING > '00000000/8F63FB10-0000000000000000001'", q)   # text order

    def test_a_gateway_snapshot_goes_to_a_table_with_its_position(self):
        from lfc_change_source import gateway_staging as gs
        from lfc_change_source import intake
        seen = []
        s = types.SimpleNamespace(sql=lambda q: seen.append(q) or types.SimpleNamespace(
            collect=lambda: [("00000042",)] if "max(__sequence)" in q else [(4,)]))
        entry = {"id": "T1", "keys": ["id"], "columns": [("id", "INT", "C1"), ("v", "STRING", "C2")]}
        got = intake.gateway(s, gs.Staging("gw_1", "/V/g", entry), "c.s_snap.t")
        self.assertTrue(seen[0].startswith("CREATE OR REPLACE TABLE `c`.`s_snap`.`t` COMMENT 'lfc_change_source intake"))
        self.assertIn("(gateway snapshot copied)", seen[0])   # its comment says how it arrived
        self.assertIn("' AS SELECT `id`, `v` FROM (", seen[0])
        self.assertIn("read_files('/V/g/snapshot/T1/'", seen[0])                     # the newest snapshot folder
        self.assertEqual((got["rows"], got["how"]), (4, "gateway snapshot copied"))
        self.assertIn("position", got)

    def test_known_folder_one_read_and_positions_batched(self):
        from lfc_change_source import gateway_staging as gs
        from lfc_change_source import intake
        entry = {"id": "T1", "keys": ["id"], "columns": [("id", "INT", "C1")]}
        st = gs.Staging("gw_1", "/V/g", entry, folder="100")
        self.assertIn("read_files('/V/g/snapshot/T1/100/'", st.snapshot_sql())
        self.assertNotIn("SELECT max(", st.snapshot_sql())                          # no search for the newest folder
        seen = []
        s = types.SimpleNamespace(sql=lambda q: seen.append(q) or types.SimpleNamespace(
            collect=lambda: [("T1", "s1", 4), ("T2", "s2", 1), ("T3", None, 5)]))
        got = gs.snapshot_positions(s, "/V/g", {"T1": "100", "T2": "7", "T3": "9"}, chunk=2)
        self.assertEqual(len(seen), 2)                                                # 2 tables a statement
        self.assertIn("UNION ALL", seen[0])
        self.assertIn("/V/g/snapshot/T2/7/'", seen[0])
        self.assertEqual(got["T2"].value, "s2")
        self.assertNotIn("T3", got)                                                   # rows, no __sequence: it waits
        seen.clear()
        got = intake.gateway(s, st, "c.s_snap.t", position=got["T1"], measure=False)
        self.assertEqual(len(seen), 1)                                                # the copy alone
        self.assertEqual((got["position"].value, got["rows"]), ("s1", None))


class Comments(unittest.TestCase):
    """comments: a table made before its comments gets them once, in as few statements as Databricks SQL takes."""

    ROWS = [("a", "int", None), ("b", "string", "old"), ("c", "string", "kept"), ("# Clustering Information", "", ""),
            ("# col_name", "data_type", "comment"), ("a", "int", None), ("", "", ""),
            ("# Detailed Table Information", "", ""), ("Type", "MANAGED", ""), ("Comment", "the table", "")]

    def test_described_reads_the_columns_and_the_table(self):
        from lfc_change_source import comments
        got = comments.described(self.ROWS)
        self.assertEqual(got, {"type": "MANAGED", "comment": "the table", "columns": {"a": None, "b": "old", "c": "kept"}})

    def test_one_alter_for_the_columns_a_comment_on_for_a_view(self):
        from lfc_change_source import comments
        have = comments.described(self.ROWS)
        want = {"a": "it's a", "b": "new", "c": "kept", "z": "not in this table"}
        self.assertEqual(comments.statements("`c`.`s`.`t`", have, want, "the table"),
                         ["ALTER TABLE `c`.`s`.`t` ALTER COLUMN `a` COMMENT 'it''s a', `b` COMMENT 'new'"])
        view = {**have, "type": "VIEW"}
        self.assertEqual(comments.statements("`c`.`s`.`v`", view, want, "a view"),
                         ["COMMENT ON COLUMN `c`.`s`.`v`.`a` IS 'it''s a'", "COMMENT ON COLUMN `c`.`s`.`v`.`b` IS 'new'",
                          "COMMENT ON TABLE `c`.`s`.`v` IS 'a view'"])
        self.assertEqual(comments.statements("`c`.`s`.`t`", have, {"c": "kept"}, "the table"), [])   # nothing to do

    def test_ensure_skips_a_missing_table_and_the_logs_carry_their_comments(self):
        from lfc_change_source import cdc_log, comments, land, producer

        def missing(q):
            raise RuntimeError("[TABLE_OR_VIEW_NOT_FOUND] t")
        self.assertEqual(comments.ensure(types.SimpleNamespace(sql=missing), "`c`.`s`.`t`", {"a": "x"}), [])
        seen = []
        land.ensure_log(types.SimpleNamespace(sql=seen.append), "`c`.`x`.`cdc_log`")
        for ddl in (seen[0], producer.zerobus_log_sql("`c`.`x`.`cdc_log`", "app")[0]):
            self.assertIn("`operation` STRING", ddl)
            self.assertIn("COMMENT 'What the event is: create (an insert), update, delete;", ddl)
            self.assertIn("CLUSTER BY (destination) COMMENT 'Append-only change log", ddl)
        by_table = producer.zerobus_log_sql("`c`.`x`.`cdc_log`", "app", by_table=True)[0]
        self.assertIn("`table_name` STRING GENERATED ALWAYS AS (element_at(split(destination, '[.]'), -1))", by_table)
        self.assertIn("PARTITIONED BY (table_name) COMMENT 'Append-only change log", by_table)
        self.assertNotIn("CLUSTER BY", by_table)
        self.assertLessEqual({"destination", "operation", "key", "value", "gateway", "file", "target_table",
                              "partition", "idempotency_key", "source_position", "headers"}, set(cdc_log.LOG_COMMENTS))

    def test_a_gateway_log_is_made_with_the_change_feed_and_another_keeps_its_ddl(self):
        from lfc_change_source import cdc_log, land, producer
        seen = []
        session = types.SimpleNamespace(sql=seen.append)
        off = producer.zerobus_log_sql("`c`.`x`.`cdc_log`", "app")[0]
        land.ensure_log(session, "`c`.`x`.`cdc_log`")   # Debezium's log: no feed
        self.assertEqual(cdc_log.create_props(), "")
        self.assertNotIn("delta.enableChangeDataFeed", off)
        self.assertNotIn("delta.enableChangeDataFeed", seen[0])
        land.ensure_log(session, "`c`.`x`.`cdc_log`", cdf=True)   # a gateway's log: the feed the bound reads
        self.assertIn("CLUSTER BY (destination) TBLPROPERTIES (delta.enableChangeDataFeed = true) COMMENT", seen[1])
        self.assertEqual(cdc_log.create_props(cdf=True), " TBLPROPERTIES (delta.enableChangeDataFeed = true)")

    def test_a_version_bound_source_reads_the_feed_between_versions_and_refuses_seq_bounds(self):
        from lfc_change_source.cdc_log import CdcLog
        def make(**kw):
            return CdcLog("crdb1", "`c`.`s`.`cdc_log`", "t", "crdb1.public.t", keys=["id"],
                          columns={"id": "BIGINT"}, seq="lsn", **kw)
        v = lambda n: Position("log_version", str(n))  # noqa: E731
        bounded = make(by_version=True).changes_sql(v(3), v(9))
        self.assertIn("FROM (SELECT * FROM table_changes('`c`.`s`.`cdc_log`', 4, 9) WHERE _change_type IN ('insert', 'update_postimage'))", bounded)
        self.assertNotIn("> 3", bounded)                    # the version is the bound, not the sequence
        with self.assertRaisesRegex(ValueError, "open end"):
            make(by_version=True).changes_sql(v(3), None)          # no latest commit here: the round's position
        with self.assertRaisesRegex(ValueError, "version bound"):
            make(by_version=True).changes_sql(Position("lsn", "3"), v(9))   # a snapshot's sequence: refused
        self.assertNotIn("table_changes", make().changes_sql(Position("lsn", "3"), Position("lsn", "9")))
        empty = make(by_version=True).changes_sql(v(9), v(9))   # nothing after 9 up to 9: no range read
        self.assertIn("WHERE false)", empty)   # the feed's columns, no rows: no feed read

    def test_a_round_is_on_the_bound_only_when_all_its_sources_are_gateway_staged(self):
        from lfc_change_source import group_log
        from lfc_change_source.cdc_log import CdcLog
        from lfc_change_source.gateway_log import from_gateway
        gw = from_gateway("gw", "c.s.cdc_log", {"columns": [("id", "INT", "C1_1")], "keys": ["id"]}, "db.t.a")
        dbz = CdcLog("dbz", "c.s.cdc_log", "a", "dbz.a", ["id"], {"id": "INT"}, seq="lsn")
        self.assertFalse(group_log.staged_by_gateway([]))
        self.assertFalse(group_log.staged_by_gateway([dbz]))
        self.assertTrue(group_log.staged_by_gateway([gw, gw]))
        self.assertTrue(group_log.staged_by_gateway([group_log.GroupLog.of({"db.t": gw}).parts["db.t"]]))
        with self.assertRaisesRegex(ValueError, "mixes gateway-staged"):
            group_log.staged_by_gateway([gw, dbz])

    def test_round_position_is_the_newest_commit_as_a_log_version_and_refuses_a_log_without_the_feed(self):
        from lfc_change_source import cdc_log

        def session(feed, versions):
            def sql(q):
                rows = [("delta.enableChangeDataFeed", feed)] if "SHOW TBLPROPERTIES" in q else versions
                return types.SimpleNamespace(collect=lambda: rows)
            return types.SimpleNamespace(sql=sql)
        self.assertEqual(cdc_log.round_position(session("true", [(7, "WRITE")]), "`c`.`s`.`cdc_log`"),
                         Position("log_version", "7"))
        self.assertIsNone(cdc_log.round_position(session("true", []), "`c`.`s`.`cdc_log`"))
        with self.assertRaisesRegex(ValueError, "rebuild it .*ALTER TABLE"):
            cdc_log.round_position(session("false", [(7, "WRITE")]), "`c`.`s`.`cdc_log`")

    def test_newest_by_round_reads_the_round_position_before_the_members(self):
        """On the bound the round position is read first: a member whose first commit lands between the reads is in
        the rows, so none is absent from them with a commit at or below the position. Off the bound nothing changes."""
        from lfc_change_source import cdc_log
        order = []

        def session():
            def sql(q):
                order.append(q.split()[0] + " " + q.split()[1])
                if "SHOW TBLPROPERTIES" in q:
                    rows = [("delta.enableChangeDataFeed", "true")]
                elif "DESCRIBE HISTORY" in q:
                    rows = [(9, "WRITE")]
                else:
                    rows = [("p1.d", "5")]
                return types.SimpleNamespace(collect=lambda: rows)
            return types.SimpleNamespace(sql=sql)
        at, rows = cdc_log.newest_by_round(session(), "`c`.`s`.`cdc_log`", "SELECT m FROM x", bound=True)
        self.assertEqual(at, Position("log_version", "9"))
        self.assertEqual(rows, [("p1.d", "5")])
        self.assertLess(order.index("SHOW TBLPROPERTIES"), order.index("SELECT m"))   # position first, then the rows
        self.assertLess(order.index("DESCRIBE HISTORY"), order.index("SELECT m"))
        order.clear()
        at, rows = cdc_log.newest_by_round(session(), "`c`.`s`.`cdc_log`", "SELECT m FROM x", bound=False)
        self.assertIsNone(at)                      # off the bound: no position read, the rows as before
        self.assertEqual(order, ["SELECT m"])

    def test_scenario_truth(self):
        from lfc_change_source import conformance
        self.assertEqual(conformance.expected(), {1: "a2", 2: None, 3: "c2", 4: "d", 5: None})
        self.assertLess(conformance._order({"v": "9", "o": "1"}), conformance._order({"v": "10", "o": "0"}))

    def test_every_adapter_has_the_contract_and_build(self):
        import inspect
        from lfc_change_source import ADAPTERS
        for name, mod in ADAPTERS.items():
            self.assertTrue(callable(getattr(mod, "build", None)), name)
            classes = [c for _, c in inspect.getmembers(mod, inspect.isclass) if c.__module__ == mod.__name__]
            self.assertTrue(any(all(hasattr(c, m) for m in ("snapshot_sql", "changes_sql", "watermark", "stats"))
                                for c in classes), name)


class Timeout(unittest.TestCase):
    def test_a_statement_past_its_time_is_cancelled(self):
        from lfc_change_source.engine import Warehouse
        calls = []

        class Api:
            def post(self, path, body=None):
                calls.append(path)
                return {"statement_id": "s1", "status": {"state": "RUNNING"}}

            def get(self, path, **q):
                return {"statement_id": "s1", "status": {"state": "RUNNING"}}
        w = Warehouse.__new__(Warehouse)
        w.id, w.api, w.poll_s = "wh", Api(), 0
        with self.assertRaisesRegex(RuntimeError, "still RUNNING after 0.05 s"):
            w.sql("SELECT 1", timeout_s=0.05)
        self.assertEqual(calls[-1], "/api/2.0/sql/statements/s1/cancel")

    def test_list_updates_and_newest(self):
        from lfc_change_source import pipeline
        api = types.SimpleNamespace(get=lambda p, **q: {"updates": [{"update_id": "u2"}, {"update_id": "u1"}]})
        self.assertEqual([u["update_id"] for u in pipeline.list_updates(api, "p")], ["u2", "u1"])
        self.assertEqual(pipeline.newest_update(api, "p"), "u2")


class Engine(unittest.TestCase):
    def test_phases_from_query_history_rest(self):   # the REST answer: res, each with its metrics
        from lfc_change_source._rest import Rest
        from lfc_change_source.engine import Warehouse
        q = {"query_id": "s1", "is_final": True, "query_start_time_ms": 1000,
             "metrics": {"compilation_time_ms": 2000, "execution_time_ms": 5000,
                         "query_compilation_start_timestamp": 3000, "read_bytes": 10, "read_files_count": 1}}
        seen = []
        api = Rest(lambda m, p, qs, b: seen.append((p, qs)) or {"res": [q]})
        self.assertEqual(Warehouse("x", api).phases(["s1"], wait_s=1)["s1"]["queue_s"], 2.0)
        self.assertEqual(seen[0][1]["filter_by"], {"statement_ids": ["s1"]})

    def test_sql_polls_reads_chunks_and_raises_the_error(self):
        from lfc_change_source._rest import Rest
        from lfc_change_source.engine import Warehouse
        answers = {"POST": {"statement_id": "a", "status": {"state": "PENDING"}},
                   "/api/2.0/sql/statements/a": {"statement_id": "a", "status": {"state": "SUCCEEDED"},
                                                 "manifest": {"schema": {"columns": [{"name": "n", "type_name": "INT"}]}},
                                                 "result": {"data_array": [["1"]], "next_chunk_index": 1}},
                   "/api/2.0/sql/statements/a/result/chunks/1": {"data_array": [["2"]]}}
        api = Rest(lambda m, p, q, b: answers["POST"] if m == "POST" else answers[p])
        self.assertEqual([r.n for r in Warehouse("x", api, poll_s=0).sql("SELECT 1").collect()], [1, 2])
        answers["/api/2.0/sql/statements/a"] = {"status": {"state": "FAILED", "error": {"error_code": "SCHEMA_NOT_FOUND",
                                                                                        "message": "no s"}}}
        with self.assertRaisesRegex(RuntimeError, "SCHEMA_NOT_FOUND: no s"):
            Warehouse("x", api, poll_s=0).sql("SELECT 1")

class Samples(unittest.TestCase):
    here = os.path.join(os.path.dirname(os.path.abspath(__file__)), "samples")

    def test_gateway_sample_columns_map_through_its_schema(self):
        import json
        g = os.path.join(self.here, "gateway")
        schema = json.load(open(os.path.join(g, "target_schema.0.json")))
        cols = {c["uoid"]: c["name"] for c in schema["schemas"][0]["tables"][0]["columns"]}
        lines = [json.loads(x) for x in open(os.path.join(g, "cdc_history_update.jsonl")) if x.strip()]
        self.assertEqual([x["operation"] for x in lines], ["DELETE", "INSERT"])   # an update of a keyless table
        self.assertEqual(len({x["cursor"]["sequence"] for x in lines}), 1)        # at one position
        for x in lines:
            self.assertEqual(set(x["data"]) - set(cols), set())                 # every column id has a name


class Intake(unittest.TestCase):
    """intake: each kind of snapshot arrival into a Delta table with the source's columns (the snapshot contract)."""

    def session(self, have=None, fail=None):
        seen = []

        def sql(q):
            seen.append(q)
            if q.startswith("DESCRIBE QUERY"):
                if fail:
                    raise RuntimeError(fail)
                return types.SimpleNamespace(collect=lambda: [(c,) for c in have])
            return types.SimpleNamespace(collect=lambda: [(3,)])
        return types.SimpleNamespace(sql=sql), seen

    COLS = [{"name": "id", "type": "BIGINT"}, {"name": "d", "type": "DATE", "kind": "date"},
            {"name": "b", "type": "BINARY"}, {"name": "added", "type": "INT", "default": "7"}]

    def test_files_are_typed_as_the_source(self):
        from lfc_change_source import intake
        s, seen = self.session(have=["id", "d", "b"])
        got = intake.files(s, "/Volumes/c/s/v/t/p1", "csv", "c.s_snap1.t", self.COLS, {"header": "true"}, binhex=True)
        q = next(x for x in seen if x.startswith("CREATE OR REPLACE TABLE"))
        self.assertIn("`c`.`s_snap1`.`t` COMMENT 'lfc_change_source intake", q)
        self.assertIn("' AS SELECT CAST(`id` AS BIGINT) AS `id`", q)
        self.assertIn("date_add(DATE'1970-01-01'", q)                      # a date from days or text
        self.assertIn("unhex(CAST(`b` AS STRING))", q)                       # binary from hex text
        self.assertIn("CAST(7 AS INT) AS `added`", q)                        # a column the files lack: its default
        self.assertIn("read_files('/Volumes/c/s/v/t/p1', format => 'csv', recursiveFileLookup => 'true', inferColumnTypes => 'false', header => 'true')", q)
        self.assertEqual((got["rows"], got["how"]), (3, "csv files copied"))

    def test_remote_query_is_typed_as_the_source(self):
        from lfc_change_source import intake
        s, seen = self.session(have=["id", "d", "b"])
        got = intake.remote_query(s, "crdb_conn", "shop1", '"public"."t"', "c.s_snap1.t", self.COLS)
        rq = "remote_query('crdb_conn', database => 'shop1', query => 'SELECT * FROM \"public\".\"t\"')"
        self.assertIn(f"DESCRIBE QUERY SELECT * FROM {rq}", seen)
        q = next(x for x in seen if x.startswith("CREATE OR REPLACE TABLE"))
        self.assertIn("`c`.`s_snap1`.`t` COMMENT 'lfc_change_source intake", q)
        self.assertIn("' AS SELECT CAST(`id` AS BIGINT) AS `id`", q)
        self.assertIn("date_add(DATE'1970-01-01'", q)        # a date through its text, as files() does
        self.assertIn("CAST(`b` AS BINARY) AS `b`", q)       # binary arrives as binary: no hex
        self.assertIn("CAST(7 AS INT) AS `added`", q)        # a column the source lacks: its default
        self.assertTrue(q.endswith(f"FROM {rq}"))
        self.assertEqual((got["rows"], got["how"]), (3, "remote_query through crdb_conn"))

    def test_no_files_is_an_empty_table(self):
        from lfc_change_source import intake
        s, seen = self.session(fail="[CANNOT_INFER_EMPTY_SCHEMA] no files")
        got = intake.files(s, "/V/t/p1", "parquet", "c.s.t", self.COLS)
        self.assertTrue(any(q.startswith("CREATE OR REPLACE TABLE `c`.`s`.`t` (`id` BIGINT, `d` DATE, `b` BINARY, "
                                          "`added` INT) COMMENT 'lfc_change_source intake") for q in seen))
        self.assertEqual(got["how"], "no parquet files: empty")
        with self.assertRaises(RuntimeError):
            intake.files(self.session(fail="PERMISSION_DENIED")[0], "/V/t/p1", "parquet", "c.s.t", self.COLS)

    def test_every_sources_files_into_one_table_by_source(self):
        from lfc_change_source import intake
        seen = []

        def sql(q):
            seen.append(q)
            if q.startswith("DESCRIBE QUERY"):
                return types.SimpleNamespace(collect=lambda: [(c,) for c in ("id", "d", "b")])
            rows = [("p1.d.s1", 3), ("p2.d.s2", 4)] if "GROUP BY _source" in q else []
            return types.SimpleNamespace(collect=lambda: rows)
        got = intake.shared_files(types.SimpleNamespace(sql=sql), "/Volumes/c/s/v/t", "csv", "c.s_snap.t", self.COLS,
                                  {"header": "true"}, binhex=True, sources=["p1.d.s1", "p2.d.s2"])
        q = next(x for x in seen if x.startswith("CREATE OR REPLACE TABLE"))
        self.assertIn("`c`.`s_snap`.`t` CLUSTER BY (_source) COMMENT 'lfc_change_source intake: one table", q)
        self.assertIn(r"AS SELECT regexp_extract(_metadata.file_path, '.*/t/([^/]+)/', 1) AS _source, "
                      "CAST(`id` AS BIGINT) AS `id`", q)                 # the folder after the last /t/: its source
        self.assertTrue(q.endswith("IN ('p1.d.s1', 'p2.d.s2')"))         # only the sources asked for
        self.assertIn("read_files('/Volumes/c/s/v/t/{p1.d.s1,p2.d.s2}', format => 'csv'", q)   # only theirs, at once
        self.assertEqual(intake.folders_glob("/V/t", ["a b"]), "/V/t")   # a name a glob can't take: the folder, WHERE
        self.assertEqual(intake.folders_glob("/V/t/", None), "/V/t/")
        self.assertEqual((got["rows"], got["by"], got["how"]),
                         (7, {"p1.d.s1": 3, "p2.d.s2": 4}, "csv files copied, shared"))

    def test_files_but_none_in_a_source_folder_is_refused(self):
        from lfc_change_source import intake

        def sql(q):
            loose = q.endswith("= '' LIMIT 1")   # the probe: rows in no source's folder
            if loose:   # it reads the table's own files, every folder of them
                self.assertIn("FROM read_files('/V/t', format => 'csv'", q)
            rows = [("id",)] if q.startswith("DESCRIBE QUERY") else [(1,)] if loose and outside else []
            return types.SimpleNamespace(collect=lambda: rows)
        outside = True
        with self.assertRaisesRegex(ValueError, "aren't in a source's folder"):
            intake.shared_files(types.SimpleNamespace(sql=sql), "/V/t", "csv", "c.s.t", self.COLS, sources=["p1"])
        outside = False   # only other sources' folders: an empty snapshot, as asked
        got = intake.shared_files(types.SimpleNamespace(sql=sql), "/V/t", "csv", "c.s.t", self.COLS, sources=["p1"])
        self.assertEqual((got["rows"], got["by"]), (0, {}))

    def test_one_sources_rows_replaced_the_others_kept(self):
        from lfc_change_source import intake
        seen, counts = [], iter([[(5, 9)], [(6, 9)]])   # its rows and the others', before and after

        def sql(q):
            seen.append(q)
            if q.startswith("DESCRIBE QUERY"):
                return types.SimpleNamespace(collect=lambda: [(c,) for c in ("id", "d", "b")])
            rows = next(counts) if q.startswith("SELECT count_if") else []
            return types.SimpleNamespace(collect=lambda: rows)
        got = intake.replace_source(types.SimpleNamespace(sql=sql), "/Volumes/c/s/v/reload/t", "csv", "c.s_snap.t",
                                    self.COLS, "p2.d.s2", {"header": "true"}, binhex=True)
        q = next(x for x in seen if x.startswith("INSERT INTO"))
        self.assertTrue(q.startswith("INSERT INTO `c`.`s_snap`.`t` REPLACE WHERE _source = 'p2.d.s2' "
                                     "SELECT 'p2.d.s2' AS _source, CAST(`id` AS BIGINT) AS `id`"), q)
        self.assertIn("read_files('/Volumes/c/s/v/reload/t', format => 'csv'", q)
        self.assertTrue(q.endswith(r"regexp_extract(_metadata.file_path, '.*/t/([^/]+)/', 1) = 'p2.d.s2'"), q)
        self.assertEqual((got["deleted"], got["rows"], got["others_before"], got["others"]), (5, 6, 9, 9))

    def test_no_files_for_a_reload_deletes_its_rows(self):
        from lfc_change_source import intake
        seen = []

        def sql(q):
            seen.append(q)
            if q.startswith("DESCRIBE QUERY"):
                raise RuntimeError("[CANNOT_INFER_EMPTY_SCHEMA] no files")
            return types.SimpleNamespace(collect=lambda: [(5, 9)] if q.startswith("SELECT count_if") else [])
        got = intake.replace_source(types.SimpleNamespace(sql=sql), "/V/reload/t", "csv", "c.s.t", self.COLS, "p2")
        self.assertIn("DELETE FROM `c`.`s`.`t` WHERE _source = 'p2'", seen)
        self.assertFalse(any(q.startswith("INSERT") for q in seen))
        self.assertEqual(got["how"], "no csv files: p2's rows deleted")

    def test_no_sources_to_take_is_refused(self):
        from lfc_change_source import intake
        with self.assertRaises(ValueError):
            intake.shared_files(self.session(have=["id"])[0], "/V/t", "csv", "c.s.t", self.COLS, sources=[])

    def test_no_shared_files_is_an_empty_table_with_its_source(self):
        from lfc_change_source import intake
        s, seen = self.session(fail="[CANNOT_INFER_EMPTY_SCHEMA] no files")
        got = intake.shared_files(s, "/V/t", "parquet", "c.s.t", self.COLS)
        self.assertTrue(any(q.startswith("CREATE OR REPLACE TABLE `c`.`s`.`t` (_source STRING, `id` BIGINT") for q in seen))
        self.assertEqual(got["by"], {})

    def test_a_table_and_parquet_in_place(self):
        from lfc_change_source import intake, qbc
        s, seen = self.session()
        self.assertEqual(intake.table(s, qbc.snapshot_table("c-1", "s", "t"))["table"], "`c-1`.`s`.`t`")
        intake.parquet_in_place(s, "s3://b/snap/t", "c.s.t")
        self.assertIn("CONVERT TO DELTA parquet.`s3://b/snap/t`", seen)
        self.assertTrue(any(q.startswith("CREATE TABLE IF NOT EXISTS `c`.`s`.`t` USING DELTA COMMENT ")
                        and q.endswith(" LOCATION 's3://b/snap/t'") for q in seen))


class IntakeTables(unittest.TestCase):
    """intake.tables: many snapshot tables there already, their rows counted a few queries, not one a table."""

    def test_rows_counted_together(self):
        import types

        from lfc_change_source import intake
        seen = []

        def sql(q):
            seen.append(q)
            return types.SimpleNamespace(collect=lambda: [(t, 7) for t in __import__("re").findall(r"SELECT '([^']+)' AS t", q)])
        old = intake.COUNT_CHUNK
        intake.COUNT_CHUNK = 2
        try:
            got = intake.tables(types.SimpleNamespace(sql=sql), ["c.s.a", "c.s.b", "c.s.c"])
        finally:
            intake.COUNT_CHUNK = old
        self.assertEqual(len(seen), 2)   # 3 tables, 2 a query
        self.assertEqual([(g["table"], g["rows"], g["how"]) for g in got],
                         [("`c`.`s`.`a`", 7, "table"), ("`c`.`s`.`b`", 7, "table"), ("`c`.`s`.`c`", 7, "table")])


class Pipeline(unittest.TestCase):
    def test_no_event_log_yet_is_no_reports(self):   # a pipeline just created: event_log() raises until it has one
        from lfc_change_source import pipeline

        def wh(err):
            def sql(q):
                if "event_log('p')" not in q or "timestamp >= '2026-12-22T00:00:00.000Z'" not in q:
                    raise AssertionError(q)
                raise RuntimeError(err)
            return types.SimpleNamespace(sql=sql)
        self.assertEqual(pipeline.flows_caught_up(wh("[EVENT_LOG_UNAVAILABLE] No event logs available"), "p",
                                                  "2026-12-22T00:00:00.000Z"), [])
        with self.assertRaises(RuntimeError):   # any other error is the caller's
            pipeline.flows_caught_up(wh("PERMISSION_DENIED"), "p", "2026-12-22T00:00:00.000Z")


if __name__ == "__main__":
    unittest.main()
