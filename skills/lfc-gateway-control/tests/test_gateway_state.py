"""Unit tests for gateway-state: cursor decoding, the per-table comparison (no CLI calls)."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

_HERE = os.path.dirname(os.path.abspath(__file__))
_SKILLS = os.path.join(_HERE, "..", "..")
for _s in ("lfc-gateway-control", "lfc-rest", "lfc-change-source", "lfc-pipeline-watch"):
    sys.path.insert(0, os.path.join(_SKILLS, _s, "scripts"))

from lfc_gateway_control import gateway_state as gs  # noqa: E402

SRC = {
    "change_tracking": {"tables": [
        {"schema": "s", "table": "ct1", "last_change_version": 4, "min_valid_version": 0},
        {"schema": "s", "table": "ct2", "last_change_version": 2, "min_valid_version": 0},
        {"schema": "s", "table": "ct3", "last_change_version": 9, "min_valid_version": 7}]},
    "cdc": {"capture_instances": [
        {"schema": "s", "table": "cdc1", "last_lsn": "0x0000002E000007800005", "min_lsn": "0x0000002E000007800005"},
        {"schema": "s", "table": "cdc2", "last_lsn": "0x0000002D00000E280007", "min_lsn": "0x0000002C000005C8003A"},
        {"schema": "s", "table": "cdc3", "last_lsn": None, "min_lsn": "0x0000002C000005C8003A"}]},
}


class GatewayStateTest(unittest.TestCase):
    def test_lsn_base64_to_hex(self):
        self.assertEqual(gs.lsn_hex("AAAALAAADfAAGg=="), "0x0000002C00000DF0001A")
        self.assertIsNone(gs.lsn_hex("AAAAAAAAAAAAAA=="))
        self.assertIsNone(gs.lsn_hex(None))

    def test_states(self):
        pub = {"s.ct1": {"change_version": 1, "lsn": None, "changes": 10, "extracted_ms": 1},
               "s.ct2": {"change_version": 2, "lsn": None, "changes": 5, "extracted_ms": 1},
               "s.cdc1": {"change_version": None, "lsn": "0x0000002D00000350000C", "changes": 10, "extracted_ms": 1},
               "s.cdc2": {"change_version": None, "lsn": "0x0000002D00000E280007", "changes": 5, "extracted_ms": 1},
               "s.gone": {"change_version": 3, "lsn": None, "changes": 1, "extracted_ms": 1}}
        bak = {"s.ct3": {"change_version": 5, "lsn": None}, "s.cdc3": {"change_version": None, "lsn": "0x0000002C000005C8003A"}}
        rows = {r["table"]: r for r in gs.compare(SRC, pub, bak)}
        self.assertEqual((rows["s.ct1"]["state"], rows["s.ct1"]["behind_versions"]), ("behind", 3))
        self.assertEqual(rows["s.ct2"]["state"], "current")
        self.assertEqual((rows["s.ct3"]["state"], rows["s.ct3"]["position_from"]), ("lost", "backup"))   # 5 < min valid 7
        self.assertEqual(rows["s.cdc1"]["state"], "lost")       # cleaned up past the gateway's LSN
        self.assertEqual(rows["s.cdc2"]["state"], "current")
        self.assertEqual(rows["s.cdc3"]["state"], "current")    # nothing kept at the source to read
        self.assertEqual(rows["s.gone"]["state"], "no-source")

    def test_no_gateway_position(self):
        rows = {r["table"]: r for r in gs.compare(SRC, {}, {})}
        self.assertEqual(rows["s.ct1"]["state"], "no-gateway")


class PublishedNotYetTest(unittest.TestCase):
    def test_a_cdc_folder_not_written_yet_is_nothing_published(self):   # B23: the codes the warehouse raises live
        from unittest import mock
        boom = mock.MagicMock()
        boom.sql.return_value.collect.side_effect = RuntimeError(
            "[CF_PATH_DOES_NOT_EXIST_FOR_READ_FILES] Path does not exist: /Volumes/c/s/v/g/cdc/. File or folder must exist.")
        with mock.patch.object(gs, "Warehouse", return_value=boom):
            self.assertEqual(gs.published("/Volumes/c/s/v/g", "wh", None), {})
        boom.sql.return_value.collect.side_effect = RuntimeError("[PERMISSION_DENIED] no access to the volume")
        with mock.patch.object(gs, "Warehouse", return_value=boom), self.assertRaises(gs.StateError):
            gs.published("/Volumes/c/s/v/g", "wh", None)


class FakeApi:
    """A staging volume in memory: ls, download and upload on {path: bytes}."""
    def __init__(self, files: dict[str, bytes]):
        self.files = dict(files)

    def ls(self, d: str):
        d = d.rstrip("/") + "/"
        names = {p[len(d):].split("/", 1)[0] for p in self.files if p.startswith(d)}
        if not names:
            raise OSError(f"{d}: not found")
        return [{"name": n, "path": d + n} for n in sorted(names)]

    def download(self, p: str) -> bytes:
        if p not in self.files:
            raise OSError(f"{p}: not found")
        return self.files[p]

    def upload(self, p: str, data, overwrite: bool = True):
        self.files[p] = data if isinstance(data, bytes) else data.encode()


def state_db(path: Path) -> None:
    """A CDC replicant's state backup with one CT table (t1) and one CDC table (t2)."""
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE cdc_recovery_metadata_r_r (dst_catalog_name, dst_schema_name, dst_table_name, src_extractor_id, cursor)")
    con.execute("CREATE TABLE cdc_extractor_metadata_r_r (src_extractor_id, cursor, lag, post_cursor, committed_cursor, ddl_cursor)")
    ct = json.dumps({"schemaName": "s", "tableName": "t1", "changeVersion": 9, "lsn": None})
    cdc = json.dumps({"schemaName": "s", "tableName": "t2", "lsn": "AAAD4wAAcPgAFw==", "seqNum": "x", "isDDLCursor": True})
    con.execute("INSERT INTO cdc_recovery_metadata_r_r VALUES ('c', 's', 't1', 'e1', ?), ('c', 's', 't2', 'e2', ?)", (ct, cdc))
    con.execute("INSERT INTO cdc_extractor_metadata_r_r VALUES ('e1', ?, 0, NULL, ?, NULL), ('e2', ?, 0, NULL, ?, NULL)",
                (ct, ct, cdc, cdc))
    con.commit()
    con.close()


class StateEditTest(unittest.TestCase):
    def test_lsn_round_trip(self):
        self.assertEqual(gs.lsn_b64("0x000003E3000070F80017"), "AAAD4wAAcPgAFw==")
        self.assertEqual(gs.lsn_hex(gs.lsn_b64("000003E3:000070F8:0017")), "0x000003E3000070F80017")
        with self.assertRaises(gs.StateError):
            gs.lsn_b64("0x1234")

    def test_md5_text_is_base64_of_the_digest(self):
        self.assertEqual(gs.md5_text(b""), base64.b64encode(hashlib.md5(b"").digest()))
        self.assertEqual(len(gs.md5_text(b"x")), 24)

    def test_set_cursor_ct_and_cdc(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "s.sqlite"
            state_db(db)
            self.assertEqual(gs.set_cursor(db, "s.t1", change_version=5), 2)   # recovery row + its extractor
            self.assertEqual(gs.set_cursor(db, "s.t2", lsn="0x000003E3000072380021"), 2)
            con = sqlite3.connect(db)
            rec = dict(con.execute("SELECT dst_table_name, cursor FROM cdc_recovery_metadata_r_r"))
            ext = {r[0]: (json.loads(r[1]), json.loads(r[2])) for r in
                   con.execute("SELECT src_extractor_id, cursor, committed_cursor FROM cdc_extractor_metadata_r_r")}
            con.close()
            self.assertEqual(json.loads(rec["t1"])["changeVersion"], 5)
            self.assertEqual(ext["e1"][1]["changeVersion"], 5)
            c = json.loads(rec["t2"])
            self.assertEqual((gs.lsn_hex(c["lsn"]), c["seqNum"], c["isDDLCursor"]),
                             ("0x000003E3000072380021", "AAAAAAAAAAAAAA==", False))
            self.assertEqual(gs.lsn_hex(ext["e2"][1]["lsn"]), "0x000003E3000072380021")
            with self.assertRaises(gs.StateError):
                gs.set_cursor(db, "s.t1")   # neither a change version nor an lsn

    def test_newest_backup_skips_a_bad_md5_and_put_backup_wins(self):
        r = "/V/gw"
        good, bad = b"old", b"new"
        api = FakeApi({f"{r}/backup/rid/state_storage_rid_rid_1000000000001.sqlite": good,
                       f"{r}/backup/rid/state_storage_rid_rid_1000000000001.sqlite.md5": gs.md5_text(good),
                       f"{r}/backup/rid/state_storage_rid_rid_1000000000002.sqlite": bad,
                       f"{r}/backup/rid/state_storage_rid_rid_1000000000002.sqlite.md5": b"nope",
                       f"{r}/backup/manager/manager_backup_1000000000001.sqlite": good,
                       f"{r}/backup/manager/manager_backup_1000000000001.sqlite.md5": gs.md5_text(good)})
        self.assertEqual(gs.newest_backup(r, api, "rid")[0], 1000000000001)
        self.assertEqual(gs.replicants(r, api), ["rid"])
        path = gs.put_backup(r, api, "rid", b"edited", 1000000000009)
        self.assertEqual(path, f"{r}/backup/rid/state_storage_rid_rid_1000000000009.sqlite")
        self.assertEqual(gs.newest_backup(r, api, "rid"), (1000000000009, path))

    def test_backup_takes_the_replicant_with_cursors(self):
        """QBC off: metadata/cdc names the snapshot job's replicant, and its newer backup has no cursors."""
        r = "/V/gw"
        with tempfile.TemporaryDirectory() as tmp:
            cdc, snap = Path(tmp) / "c.sqlite", Path(tmp) / "s.sqlite"
            state_db(cdc)
            sqlite3.connect(snap).execute("CREATE TABLE snapshot_recovery_metadata_s_s (x)").connection.commit()
            c, s_ = cdc.read_bytes(), snap.read_bytes()
        api = FakeApi({f"{r}/metadata/cdc/snap.yaml": b"",
                       f"{r}/backup/cdc/state_storage_cdc_cdc_1000000000001.sqlite": c,
                       f"{r}/backup/cdc/state_storage_cdc_cdc_1000000000001.sqlite.md5": gs.md5_text(c),
                       f"{r}/backup/snap/state_storage_snap_snap_1000000000005.sqlite": s_,
                       f"{r}/backup/snap/state_storage_snap_snap_1000000000005.sqlite.md5": gs.md5_text(s_),
                       f"{r}/backup/manager/manager_backup_1000000000009.sqlite": s_,
                       f"{r}/backup/manager/manager_backup_1000000000009.sqlite.md5": gs.md5_text(s_)})
        cur, ms = gs.backup(r, api)
        self.assertEqual(ms, 1000000000001)
        self.assertEqual(cur["s.t1"]["change_version"], 9)
        self.assertEqual(cur["s.t2"]["lsn"], "0x000003E3000070F80017")

    def test_predict_uoid(self):
        # what a gateway assigned lfcddemo.lfcddemo.dtix (schema_id 5, object_id 965578478)
        self.assertEqual(gs.predict_uoid("lfcddemo", 5, 965578478), "T_JTAoBehLtCH_5_965578478")

    def test_skip_snapshot_token(self):
        r = "/V/gw"
        api = FakeApi({f"{r}/metadata/general_table_schemas/all_tables.json": json.dumps(
            {"schemas": [{"schema": "s", "tables": [{"name": "t", "uoid": "T_x_5_1"}]}]}).encode(),
            f"{r}/metadata/table_schemas/all_tables.json": json.dumps({"schemas": [{"schema": "s", "tables": [
                {"name": "t", "uoid": "T_x_5_1", "jobRequestTimestamp": "1"}]}]}).encode()})
        uo = gs.uoids(r, api)["s.t"]
        self.assertIsNone(gs.table_token(r, api, uo))
        gs.skip_snapshot(r, api, uo, 1798207260328)
        tok = gs.table_token(r, api, uo)
        self.assertEqual((tok["jobRequestTimestamp"], tok["state"]), (1798207260328, "FINISHED"))
        self.assertEqual(gs.token_path(r, uo), f"{r}/metadata/snapshot/table_tokens/T_x_5_1.json")
        desired = json.loads(api.download(f"{r}/metadata/table_schemas/all_tables.json"))
        self.assertEqual(desired["schemas"][0]["tables"][0]["jobRequestTimestamp"], "1798207260328")


if __name__ == "__main__":
    unittest.main()
