"""Offline checks of lfc_gateway_control.fanin_cdc: connections, the fan-in's own task, and what fanin_crdb_cdf refuses.

    python3 -m unittest discover -s skills/lfc-gateway-control/tests
"""
import os
import sys
import types
import unittest
from unittest import mock

from databricks.sdk.errors import DatabricksError

HERE = os.path.dirname(os.path.abspath(__file__))
SKILLS = os.path.join(HERE, "..", "..")
for _s in ("lfc-gateway-control", "lfc-fanin", "lfc-rest", "lfc-change-source", "lfc-pipeline-watch"):
    sys.path.insert(0, os.path.join(SKILLS, _s, "scripts"))
from lfc_fanin import fanin as lfc_fanin  # noqa: E402
from lfc_gateway_control import fanin_cdc as fanin  # noqa: E402


class Connections(unittest.TestCase):
    def test_name_list_or_dict(self):
        self.assertEqual(fanin.connections("a"), {"a": "a"})
        self.assertEqual(fanin.connections("a, b"), {"a": "a", "b": "b"})
        self.assertEqual(fanin.connections({"lob1": "c1"}), {"lob1": "c1"})
        with self.assertRaises(ValueError):
            fanin.connections("")


class Task(unittest.TestCase):
    def test_own_task_never_another_appliers(self):
        other = {"applier_id": "other", "create_or_update_extraction_process": {"objects": []}, "version": {}}
        with mock.patch.object(fanin.g, "appliers", return_value=["other"]), \
             mock.patch.object(fanin.g, "read", return_value=other) as read, \
             mock.patch.object(fanin.g, "write", return_value="v") as write:
            got = fanin.task_tables(None, "/r", [("db", "dbo", "t1")])
            self.assertNotEqual(got["applier"], "other")              # a new applier, the other task untouched
            read.assert_not_called()
            self.assertEqual(write.call_args[0][2]["applier_id"], got["applier"])
            mine = {"applier_id": "mine", "create_or_update_extraction_process": {"objects": [
                {"catalog": "db", "schema": "dbo", "tables": [{"name": "t1"}]}]}, "version": {}}
        with mock.patch.object(fanin.g, "appliers", return_value=["other", "mine"]), \
             mock.patch.object(fanin.g, "read", return_value=mine), mock.patch.object(fanin.g, "write") as write:
            got = fanin.task_tables(None, "/r", [("db", "dbo", "t1")], applier="mine")
            self.assertEqual((got["applier"], got["written"]), ("mine", None))   # already there: not rewritten
            write.assert_not_called()


class ExactTask(unittest.TestCase):
    def task(self):
        return {"applier_id": "mine", "version": {}, "create_or_update_extraction_process": {"request_id": "r0", "objects": [
            {"catalog": "db", "schema": "t001", "tables": [{"name": "a", "snapshot_timestamp": 1}, {"name": "b", "snapshot_timestamp": 2}]},
            {"catalog": "db", "schema": "t002", "tables": [{"name": "a", "snapshot_timestamp": 3}]}]}}

    def test_keep_tables_drops_the_rest_and_keeps_timestamps(self):
        t = fanin.g.keep_tables(self.task(), {("db", "t001", "a")})
        objs = t["create_or_update_extraction_process"]["objects"]
        self.assertEqual(objs, [{"catalog": "db", "schema": "t001", "tables": [{"name": "a", "snapshot_timestamp": 1}]}])
        self.assertNotEqual(t["create_or_update_extraction_process"]["request_id"], "r0")
        same = fanin.g.keep_tables(self.task(), {("db", "t001", "a"), ("db", "t001", "b"), ("db", "t002", "a")})
        self.assertEqual(same["create_or_update_extraction_process"]["request_id"], "r0")   # nothing gone: same request

    def test_exact_writes_a_smaller_task(self):
        with mock.patch.object(fanin.g, "appliers", return_value=["mine"]), \
             mock.patch.object(fanin.g, "read", return_value=self.task()), \
             mock.patch.object(fanin.g, "write", return_value="v") as write:
            got = fanin.task_tables(None, "/r", [("db", "t001", "a")], applier="mine", exact=True)
        self.assertEqual(got["written"], "v")
        names = [(o["schema"], t["name"]) for o in write.call_args[0][2]["create_or_update_extraction_process"]["objects"]
                 for t in o["tables"]]
        self.assertEqual(names, [("t001", "a")])

    def test_not_exact_only_adds(self):
        with mock.patch.object(fanin.g, "appliers", return_value=["mine"]), \
             mock.patch.object(fanin.g, "read", return_value=self.task()), \
             mock.patch.object(fanin.g, "write", return_value="v") as write:
            got = fanin.task_tables(None, "/r", [("db", "t001", "a")], applier="mine")
        self.assertIsNone(got["written"])
        write.assert_not_called()


class GrantView(unittest.TestCase):
    def test_create_gateway_grants_users_can_view(self):
        api = mock.Mock()
        api.post.return_value = {"pipeline_id": "p1"}
        with mock.patch.object(fanin.g.Rest, "of", return_value=api):
            self.assertEqual(fanin.g.create_gateway(None, "gw", "conn", "c", "s"), "p1")
        api.patch.assert_called_once_with("/api/2.0/permissions/pipelines/p1", {"access_control_list": [
            {"group_name": "users", "permission_level": "CAN_VIEW"}]})

    def test_a_failed_grant_doesnt_stop_the_create(self):
        api = mock.Mock()
        api.post.return_value = {"pipeline_id": "p1"}
        api.patch.side_effect = DatabricksError("PERMISSION_DENIED")
        with mock.patch.object(fanin.g.Rest, "of", return_value=api):
            self.assertEqual(fanin.g.create_gateway(None, "gw", "conn", "c", "s"), "p1")


class NotYet(unittest.TestCase):
    def test_only_a_missing_staging_folder(self):
        self.assertTrue(fanin._not_yet(Exception("[PATH_NOT_FOUND] Path does not exist: dbfs:/Volumes/c/s/v/cdc")))
        self.assertFalse(fanin._not_yet(Exception("[TABLE_OR_VIEW_NOT_FOUND] The table `c`.`s`.`cdc_log` cannot be found")))
        self.assertFalse(fanin._not_yet(Exception("[SCHEMA_NOT_FOUND] does not exist")))


class Changefeed(unittest.TestCase):
    def test_tables_with_keys_and_their_own_folders(self):
        spark = types.SimpleNamespace(sql=lambda *a, **k: types.SimpleNamespace(collect=list))
        base = {"connector_type": "fanin_crdb_cdf", "changefeed_path": "/Volumes/c/s/v"}
        t = {"source_catalog": "shop", "source_schema": "public", "source_table": "orders"}
        for objs, why in (([{"schema": {"source_catalog": "shop", "source_schema": "public"}}], "no schema objects"),
                          ([{"table": t}], "primary_keys"),
                          ([{"table": {**t, "primary_keys": ["id"]}},
                            {"table": {**t, "source_schema": "x", "primary_keys": ["id"]}}], "share a changefeed folder")):
            with self.assertRaises(ValueError) as e:
                lfc_fanin.create(None, spark, "f", "c", "s", {**base, "objects": objs})
            self.assertIn(why, str(e.exception))


if __name__ == "__main__":
    unittest.main()
