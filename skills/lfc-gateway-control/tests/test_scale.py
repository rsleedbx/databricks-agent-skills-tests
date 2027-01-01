"""Offline checks of lfc_gateway_control.scale: table names, the snapshot wait (matched by the requested timestamp),
and that every silver round passes the tables' snapshots.

    python3 -m unittest discover -s skills/lfc-gateway-control/tests
"""
import types
import unittest
from unittest import mock

import _paths  # noqa: F401
from lfc_gateway_control import scale
from lfc_rest import Rest


class Names(unittest.TestCase):
    def test_table_range_and_list(self):
        self.assertEqual(scale.table_names("t00001-t00003"), ["t00001", "t00002", "t00003"])
        self.assertEqual(scale.table_names("a,b"), ["a", "b"])


class SnapshotWait(unittest.TestCase):
    def test_snapshot_matched_by_its_requested_timestamp(self):   # no time comparison: the exact folder name
        names = {"/r/snapshot/T1/250": ["part-0.parquet"], "/r/snapshot/T2/250": ["_spark_metadata"],
                 "/r/snapshot/T3/100": ["part-0.parquet"]}

        def ls(path):
            if path not in names:
                raise RuntimeError(f"NOT_FOUND: {path}")
            return [{"path": f"{path}/{n}"} for n in names[path]]
        fake = types.SimpleNamespace(ls=ls)
        with mock.patch.object(Rest, "of", return_value=fake):
            got = scale.snapshot_done(None, "/r", {"a": "T1", "b": "T2", "c": "T3"}, {"a": 250, "b": 250, "c": 250})
        self.assertEqual(got, {"a": 250})   # b: no data yet; c: an older snapshot, not the one asked for


class SilverRound(unittest.TestCase):
    """A round after the first passes each table's snapshot table: lfc-log-silver rebuilds a table whose snapshot
    table changed (silver.renewed), so a round without them rebuilt every table from the log alone."""

    def test_every_round_passes_snapshots(self):
        seen = []
        fake_silver = types.SimpleNamespace(run=lambda *a, **k: {})
        fake_round = types.SimpleNamespace(run=lambda *a, **k: {})
        with mock.patch.object(scale, "silver_tables", lambda *a, **k: seen.append(k["snapshots"]) or {}), \
                mock.patch.object(scale, "run_position", lambda *a: types.SimpleNamespace(value="1")), \
                mock.patch.dict(__import__("sys").modules, {"lfc_log_silver": types.SimpleNamespace(silver=fake_silver, silver_round=fake_round),
                                                            "lfc_log_silver.silver": fake_silver, "lfc_log_silver.silver_round": fake_round}):
            session = types.SimpleNamespace(sql=lambda q: types.SimpleNamespace(collect=list))
            for first in (True, False):
                scale.silver_run(None, session, "/r", "log", "gw", "db", "s", ["t00001"], "`c`.`s`", 1, first, 1)
        self.assertEqual(seen, [True, True])


if __name__ == "__main__":
    unittest.main()
