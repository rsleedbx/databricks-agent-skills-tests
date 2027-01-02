"""bronze_check.BronzeCheck: an lfc_bronze own landing's connection-mode check. Offline: the warehouse, the clock and the
sleep are fakes; the bronze versions are read through a fake latest_commit; conn_check's own write and land are replaced
where they would reach the source or the warehouse.

    python3 -m unittest skills/lfc-flowthrough/tests/test_bronze_check.py
"""
from __future__ import annotations

import os
import sys
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
for _s in ("lfc-change-source", "lfc-log-silver", "lfc-routing", "lfc-medallion", "zerobus-debezium-test"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", _s, "scripts"))

from lfc_change_source.contract import Position  # noqa: E402
from lfc_flowthrough import bronze_check as bc  # noqa: E402
from lfc_flowthrough import conn_check as cc  # noqa: E402

EXAMPLE = os.path.join(HERE, "..", "examples", "bronze-own-landing.yaml")


def check(clock=None, sleep=None):
    with open(EXAMPLE) as fh:
        text = fh.read()
    c = bc.BronzeCheck(text, None, object(), None, rounds=3, out=lambda *_: None,
                       clock=clock or (lambda: 0.0), sleep=sleep or (lambda s: None), every_s=1, wait_s=10)
    c.d = {"catalog": "cat", "control": "ctl", "database": "fis", "log": "`cat`.`ctl`.`cdc_log`",
           "tables": ["security_2"], "tenants": [{"tenant": "t016"}, {"tenant": "t017"}],
           "bronze": {"catalog": "bcat", "schema": "{tenant}_bronze", "tables": {}}}
    c.tables = {("t016", "security_2"): {"key": ["id"]}, ("t017", "security_2"): {"key": ["id"]}}
    c.base = {("t016", "security_2"): 0, ("t017", "security_2"): 0}
    return c


class Versions(unittest.TestCase):
    def test_a_bronze_table_not_created_yet_reads_as_no_commit(self):
        c = check()
        with mock.patch("lfc_change_source.lfc_bronze.latest_commit",
                        side_effect=Exception("[TABLE_OR_VIEW_NOT_FOUND] bcat.t016_bronze.security_2")):
            self.assertEqual(c.bronze_versions([("t016", "security_2")]), {("t016", "security_2"): None})

    def test_another_read_error_is_raised(self):
        c = check()
        with mock.patch("lfc_change_source.lfc_bronze.latest_commit", side_effect=Exception("PERMISSION_DENIED")):
            with self.assertRaisesRegex(Exception, "PERMISSION_DENIED"):
                c.bronze_versions([("t016", "security_2")])


class Write(unittest.TestCase):
    def test_the_bronze_versions_before_the_writes_are_read_for_the_tables_the_round_changes(self):
        c = check()
        read = []

        def versions(keys):
            read.append(sorted(keys))
            return {k: 4 for k in keys}
        c.bronze_versions = versions
        with mock.patch.object(cc.ConnCheck, "write", return_value={"round": 1}) as sup, \
                mock.patch.object(cc, "changes_sql", return_value="UPDATE x"):
            c.write(1)
        self.assertEqual(read, [[("t016", "security_2"), ("t017", "security_2")]])
        self.assertEqual(c.bronze_before, {("t016", "security_2"): 4, ("t017", "security_2"): 4})
        self.assertTrue(c.bronze_pending)
        sup.assert_called_once_with(1)


class Land(unittest.TestCase):
    def test_the_land_waits_for_each_changed_bronze_table_to_move_past_its_version(self):
        c = check()
        c.bronze_before = {("t016", "security_2"): 4, ("t017", "security_2"): 4}
        c.bronze_pending = True
        seen = iter([{("t016", "security_2"): 4, ("t017", "security_2"): 4},
                     {("t016", "security_2"): 5, ("t017", "security_2"): 4},
                     {("t016", "security_2"): 5, ("t017", "security_2"): 5}])
        c.bronze_versions = lambda keys: next(seen)
        with mock.patch.object(cc.ConnCheck, "land", return_value=2) as sup:
            self.assertEqual(c.land("landed_c1"), 2)
        sup.assert_called_once_with("landed_c1")
        self.assertFalse(c.bronze_pending)

    def test_a_round_whose_bronze_never_moves_is_refused_after_wait_s(self):
        now = {"t": 0.0}
        c = check(clock=lambda: now["t"], sleep=lambda s: now.__setitem__("t", now["t"] + s))
        c.bronze_before = {("t016", "security_2"): 4}
        c.bronze_pending = True
        c.bronze_versions = lambda keys: {k: 4 for k in keys}
        with mock.patch.object(cc.ConnCheck, "land", return_value=0):
            with self.assertRaisesRegex(RuntimeError, "bronze history didn't move after 10 s: t016.security_2"):
                c.land()

    def test_no_wait_when_the_round_changed_no_table(self):
        c = check()
        c.bronze_pending = False
        c.bronze_versions = lambda keys: self.fail("no bronze read when nothing is pending")
        with mock.patch.object(cc.ConnCheck, "land", return_value=0):
            c.land()


class Snapshot(unittest.TestCase):
    def test_the_snapshot_is_one_land_pass_then_its_mark(self):
        c = check()
        c.marks = {}
        with mock.patch.object(bc.BronzeCheck, "land", return_value=0) as land_, \
                mock.patch.object(cc.ConnCheck, "mark") as mark:
            c.snapshot_all()
        land_.assert_called_once_with()
        mark.assert_called_with("snapshot_landed")


class Refusals(unittest.TestCase):
    def test_the_bronze_own_landing_is_a_route_the_check_runs(self):
        import yaml
        from lfc_log_silver import flowthrough_plan as fp
        with open(EXAMPLE) as fh:
            p = fp.plan(yaml.safe_load(fh), epoch=1)
        self.assertEqual(cc.refusals(p), [])


if __name__ == "__main__":
    unittest.main()
