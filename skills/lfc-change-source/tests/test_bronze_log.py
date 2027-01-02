"""Offline checks of lfc_change_source.bronze_log: a lfc_bronze landing's rows as a change source (read by column name,
positions bronze_version), the order of those positions, and the version bound.

    python3 -m unittest discover -s skills/lfc-change-source/tests -p 'test_bronze_log.py'
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from lfc_change_source.contract import Position  # noqa: E402

LOG = "`c`.`ctl`.`cdc_log`"
COLS = {"id": "BIGINT", "v": "STRING"}


def bronze(name: str, dest: str, cols: dict = COLS):
    from lfc_change_source.bronze_log import from_bronze
    return from_bronze(name, LOG, dest, ["id"], cols)


def landed_text(version: int, delete: bool) -> str:
    """The text the landing writes as a row's position: the version zero-padded to 20, then o (0 delete, 1 otherwise)."""
    return f"{version:020d}{0 if delete else 1}"


class Read(unittest.TestCase):
    def test_columns_are_read_by_name_under_value_data(self):
        src = bronze("t001.account", "t001.account")
        self.assertEqual(src.column_exprs(), ["value:data.`id`::BIGINT AS `id`", "value:data.`v`::STRING AS `v`"])
        self.assertEqual(src.row_sql(), "value:data")
        self.assertNotIn("C1", " ".join(src.column_exprs()))   # no column ids

    def test_the_position_is_the_landed_cursor_as_text(self):
        from lfc_change_source.cdc_log import SEQUENCES, TEXT
        self.assertEqual(SEQUENCES["bronze_version"], "value:cursor.sequence::STRING")
        self.assertIn("bronze_version", TEXT)
        src = bronze("t001.account", "t001.account")
        self.assertEqual(src.seq, "bronze_version")
        q = src.changes_sql(Position("bronze_version", landed_text(3, False)), Position("bronze_version", landed_text(9, False)))
        self.assertIn("value:cursor.sequence::STRING", q)
        self.assertIn(f"> '{landed_text(3, False)}'", q)   # a text literal, not a number
        self.assertIn("value:data.`v`::STRING AS `v`", q)

    def test_the_destination_is_the_tenant_table_and_keys_as_a_gateways(self):
        src = bronze("t002.account", "t002.account")
        self.assertEqual((src.table, src.destination, src.keys), ("account", "t002.account", ["id"]))
        self.assertEqual(src.stored_key_values(), {"id": "try_variant_get(parse_json(k), '$[0]', 'BIGINT')"})

    def test_a_position_of_another_kind_is_refused(self):
        src = bronze("t001.account", "t001.account")
        with self.assertRaises(ValueError):
            src.changes_sql(Position("gateway_cursor", "5"), None)


class Order(unittest.TestCase):
    def test_text_order_is_version_then_delete_before_insert(self):
        events = [(5, False), (5, True), (4, False), (10, False), (5, False)]
        by_text = sorted(events, key=lambda e: landed_text(*e))
        self.assertEqual(by_text, [(4, False), (5, True), (5, False), (5, False), (10, False)])

    def test_text_order_matches_the_feed_order_of_bronze_seq(self):
        # Bronze.changes_sql's _seq is named_struct('v', _commit_version, 'o', 0 for a delete else 1): the order a feed
        # gives must be the order the landed text gives, for every pair
        feed = [(v, d) for v in (1, 2, 9, 10, 100) for d in (False, True)]
        by_feed = sorted(feed, key=lambda e: (e[0], 0 if e[1] else 1))
        by_text = sorted(feed, key=lambda e: landed_text(*e))
        self.assertEqual(by_feed, by_text)


class Start(unittest.TestCase):
    def test_a_start_at_a_version_is_after_all_its_changes(self):
        from lfc_change_source.cdc_log import position_of
        start = position_of("bronze_version", 5)   # a snapshot taken at version 5: its changes are in it
        self.assertEqual(start, landed_text(5, False))
        for delete in (False, True):
            self.assertLessEqual(landed_text(5, delete), start)   # not read again
        self.assertGreater(landed_text(6, True), start)           # the next version's changes are read
        self.assertLess(position_of("bronze_version", 0), landed_text(1, True))


class Bound(unittest.TestCase):
    def test_a_round_of_bronze_members_is_on_the_version_bound(self):
        from lfc_change_source import group_log
        from lfc_change_source.cdc_log import SLICED
        from lfc_change_source.cdc_log import CdcLog
        from lfc_change_source.group_log import GatewayGroupLog
        a, b = bronze("t001.account", "t001.account"), bronze("t002.account", "t002.account")
        self.assertTrue(group_log.staged_by_gateway([a]))
        self.assertTrue(group_log.staged_by_gateway([a, b]))
        g = group_log.GroupLog.of({"t001.account": a, "t002.account": b})
        self.assertIsInstance(g, GatewayGroupLog)
        self.assertIn(type(g), SLICED)
        self.assertTrue(group_log.staged_by_gateway([g]))
        self.assertEqual(g.keys, ["_source", "id"])
        dbz = CdcLog("dbz", LOG, "account", "dbz.account", ["id"], {"id": "BIGINT"}, seq="lsn")
        with self.assertRaisesRegex(ValueError, "mixes gateway-staged"):
            group_log.staged_by_gateway([a, dbz])

    def test_on_the_bound_a_member_keeps_log_version_positions(self):
        src = bronze("t001.account", "t001.account")
        src.by_version = True
        self.assertEqual(src._kind(Position("log_version", "7")), "7")
        with self.assertRaises(ValueError):
            src._kind(Position("bronze_version", landed_text(7, False)))
        q = src.changes_sql(Position("log_version", "3"), Position("log_version", "9"))
        self.assertIn("table_changes(", q)
        self.assertIn(", 4, 9)", q)   # the commit versions after 3 up to 9

    def test_members_must_read_a_column_alike(self):
        from lfc_change_source.group_log import GroupLog
        a = bronze("t001.account", "t001.account")
        b = bronze("t002.account", "t002.account", {"id": "BIGINT", "v": "DECIMAL(8,2)"})
        with self.assertRaisesRegex(ValueError, "type the members alike"):
            GroupLog.of({"t001.account": a, "t002.account": b})

    def test_a_bronze_landing_is_staged_by_gateway_so_a_round_of_it_is_on_the_version_bound(self):
        # history on the bound (#379) takes a round whose sources are all gateway-staged: a lfc_bronze landing's is one
        from lfc_change_source.group_log import GroupLog, kind_of, staged_by_gateway
        a = bronze("t001.account", "t001.account")
        self.assertTrue(staged_by_gateway([a]))
        self.assertEqual(kind_of(Position("bronze_version", landed_text(3, False))), "bronze_version")
        b = bronze("t002.account", "t002.account")
        self.assertTrue(staged_by_gateway([GroupLog.of({"t001.account": a, "t002.account": b})]))


if __name__ == "__main__":
    unittest.main()
