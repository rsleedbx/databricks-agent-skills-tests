"""Offline checks of lfc_gateway_control.gateway_task: the task's bytes and .md5, the write order, adding and re-snapshotting.

    python3 -m unittest discover -s skills/lfc-gateway-control/tests
"""
import hashlib
import json
import os
import sys
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
SKILLS = os.path.join(HERE, "..", "..")
for _s in ("lfc-gateway-control", "lfc-rest", "lfc-pipeline-watch"):
    sys.path.insert(0, os.path.join(SKILLS, _s, "scripts"))
from lfc_gateway_control import gateway_task as g  # noqa: E402


class Bytes(unittest.TestCase):
    def test_compact_json_and_raw_md5(self):
        t = {"applier_id": "a", "status": "ACTIVE"}
        self.assertEqual(g.encode(t), b'{"applier_id":"a","status":"ACTIVE"}')
        self.assertEqual(g.digest(g.encode(t)), hashlib.md5(g.encode(t)).digest())
        self.assertEqual(len(g.digest(b"x")), 16)   # the raw digest, not hex


class Write(unittest.TestCase):
    def test_manifest_then_versioned_then_task_then_md5(self):
        api = mock.Mock()
        with mock.patch.object(g.Rest, "of", return_value=api):
            path = g.write(None, "/Volumes/c/s/v/p", g.new("me", {"major": 6, "gitHash": "h"}), now_ms=5)
        paths = [c.args[0] for c in api.upload.call_args_list]
        self.assertEqual(paths, ["/Volumes/c/s/v/p/versioning/supported_versions/ingestion_pipeline/ingestion_pipeline_me.json",
                                 "/Volumes/c/s/v/p/manager/taskSet/versioned_input/me/config.5.json",
                                 "/Volumes/c/s/v/p/manager/taskSet/input/me_config.json",
                                 "/Volumes/c/s/v/p/manager/taskSet/input/me_config.json.md5"])
        self.assertEqual(path, paths[1])
        data = api.upload.call_args_list[2].args[1]
        self.assertEqual(api.upload.call_args_list[3].args[1], hashlib.md5(data).digest())
        self.assertEqual(json.loads(api.upload.call_args_list[0].args[1])["publisher_entity"],
                         {"type": "INGESTION_PIPELINE", "id": "me"})

    def test_read_refuses_a_task_whose_md5_differs(self):
        api = mock.Mock()
        api.download.side_effect = [b'{"a":1}', b"0" * 16]
        with mock.patch.object(g.Rest, "of", return_value=api), self.assertRaises(ValueError):
            g.read(None, "/r", "me")


class Tables(unittest.TestCase):
    def test_add_once_and_resnapshot_with_a_new_timestamp(self):
        t = g.new("me", {"major": 6})
        g.add_table(t, "db", "dbo", "t1", now_ms=1)
        rid = t["create_or_update_extraction_process"]["request_id"]
        g.add_table(t, "db", "dbo", "t1", now_ms=2)   # already there: unchanged
        self.assertEqual(t["create_or_update_extraction_process"]["request_id"], rid)
        g.resnapshot(t, "db", "dbo", "t1", now_ms=3)
        tb = t["create_or_update_extraction_process"]["objects"][0]["tables"][0]
        self.assertEqual((tb["snapshot_timestamp"], tb["snapshot_reason"]), (3, "NEW_TABLE"))
        self.assertNotEqual(t["create_or_update_extraction_process"]["request_id"], rid)
        with self.assertRaises(ValueError):
            g.resnapshot(t, "db", "dbo", "nope")


if __name__ == "__main__":
    unittest.main()
