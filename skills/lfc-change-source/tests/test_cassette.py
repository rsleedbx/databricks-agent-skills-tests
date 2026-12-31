"""lfc_change_source.cassette offline: a gateway's staging files recorded into a cassette (the manifest, the files in
replay order, only the newest snapshot, no task files), replayed into the same tree, appended as a round, a release
that differs warned, and a re-key to tenants that gateway_staging reads back. On an in-memory Files API.

    python3 -m unittest skills/lfc-change-source/tests/test_cassette.py
"""
import hashlib
import io
import json
import os
import sys
import unittest
from contextlib import redirect_stderr, redirect_stdout

HERE = os.path.dirname(os.path.abspath(__file__))
for s in ("lfc-change-source", "lfc-rest"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", s, "scripts"))
from lfc_change_source import cassette  # noqa: E402
from lfc_change_source.gateway_staging import parse_schema  # noqa: E402
import staging_cassette  # noqa: E402

ROOT = "/Volumes/c/s/stage/gw1"
CAS = "/Volumes/c/s/cassettes/ct1"


class Files:
    """The Files API calls cassette makes, on a dict: path -> bytes."""

    def __init__(self, files=None, pipelines=None):
        self.fs = dict(files or {})
        self.pipelines = pipelines or {}
        self.uploads = []

    def files(self, directory):
        d = directory.rstrip("/") + "/"
        for p in sorted(self.fs):
            if p.startswith(d):
                yield {"path": p, "file_size": len(self.fs[p])}

    def download(self, path):
        if path not in self.fs:
            raise RuntimeError(f"NOT_FOUND: {path}")
        return self.fs[path]

    def upload(self, path, data, overwrite=True):
        self.fs[path] = bytes(data)
        self.uploads.append(path)

    def get(self, path, /, **q):
        return self.pipelines[path.rsplit("/", 1)[-1]]

    def under(self, root):
        r = root.rstrip("/") + "/"
        return {p[len(r):]: b for p, b in self.fs.items() if p.startswith(r)}


def schema_file(tid, table, schema="t001"):
    return json.dumps({"schemas": [{"catalog": "src", "schema": schema, "tables": [{
        "name": table, "uoid": tid, "primaryKey": {"columns": ["id"]},
        "columns": [{"name": "id", "type": "INTEGER", "uoid": f"{tid}_c1"},
                    {"name": "v", "type": "STRING", "uoid": f"{tid}_c2"}]}]}]}).encode()


def change(tid, table, seq, op="INSERT", schema="t001"):
    return json.dumps({"table_id": {"uoid": tid, "catalog": "src", "schema": schema, "name": table},
                       "operation": op, "cursor": {"sequence": seq}, "data": {f"{tid}_c1": 1}})


def staging():
    f = {
        "metadata/table_schemas/TA/target_schema.0.json": schema_file("TA", "orders"),
        "metadata/table_schemas/TB/target_schema.0.json": schema_file("TB", "items"),
        "snapshot/TA/100/part_0.parquet": b"old-a",
        "snapshot/TA/200/part_0.parquet": b"new-a",
        "snapshot/TA/200/qbc_checkpoint/0": b"ck",
        "snapshot/TB/200/part_0.parquet": b"new-b",
        "cdc/5/10": ("\n".join([change("TA", "orders", "00000000/0000000A-01"),
                                change("TB", "items", "00000000/0000000B-01")]) + "\n").encode(),
        "cdc/5/9": (change("TA", "orders", "00000000/00000009-01") + "\n").encode(),
        "versioning/supported_versions/gateway/gateway.json": b'{"major": 6}',
        "versioning/supported_versions/ingestion_pipeline/ingestion_pipeline_x.json": b"{}",
        "manager/taskSet/input/x_config.json": b"{}",
    }
    return {f"{ROOT}/{k}": v for k, v in f.items()}


class Record(unittest.TestCase):
    def setUp(self):
        self.api = Files(staging(), {"p1": {"name": "gw-one", "spec": {"channel": "PREVIEW"}}})
        self.m = cassette.record(self.api, ROOT, CAS, source_type="sqlserver", capture="ct", release="r1",
                                 gateway="p1", now=lambda: 1_800_000_000)

    def test_the_files_a_reader_needs_in_replay_order(self):
        paths = [f["path"] for f in self.m["files"]]
        self.assertEqual(paths, [
            "metadata/table_schemas/TA/target_schema.0.json", "metadata/table_schemas/TB/target_schema.0.json",
            "versioning/supported_versions/gateway/gateway.json",
            "snapshot/TA/200/part_0.parquet", "snapshot/TB/200/part_0.parquet",
            "cdc/5/9", "cdc/5/10"])                   # segments by number, not as text
        self.assertNotIn("snapshot/TA/100/part_0.parquet", paths)   # only the newest snapshot
        self.assertFalse(any(p.startswith("manager/") or "ingestion_pipeline_" in p for p in paths))
        self.assertEqual({f["round"] for f in self.m["files"] if f["kind"] == "cdc"}, {1})
        self.assertEqual({f["round"] for f in self.m["files"] if f["kind"] != "cdc"}, {0})

    def test_the_manifest(self):
        m = json.loads(self.api.fs[f"{CAS}/manifest.json"])
        self.assertEqual(m, self.m)
        self.assertEqual(m["source"], {"type": "sqlserver", "capture": "ct"})
        self.assertEqual((m["gateway"]["name"], m["gateway"]["channel"], m["gateway"]["root"]), ("gw-one", "PREVIEW", ROOT))
        self.assertEqual(m["release"]["label"], "r1")
        self.assertEqual(len(m["release"]["versioning"]), 1)
        self.assertEqual([(t["schema"], t["table"], t["id"]) for t in m["tables"]],
                         [("t001", "items", "TB"), ("t001", "orders", "TA")])
        self.assertEqual((m["rounds"][0]["first"], m["rounds"][0]["to"]), ("00000000/00000009-01", "00000000/0000000B-01"))
        f = next(x for x in m["files"] if x["path"] == "cdc/5/9")
        self.assertEqual(f["sha256"], hashlib.sha256(self.api.fs[f"{ROOT}/cdc/5/9"]).hexdigest())
        self.assertIn("round 1: 2 change file(s)", cassette.show(m))

    def test_replay_rebuilds_the_staging_tree(self):
        out = cassette.replay(self.api, CAS, "/Volumes/c/run/stage/gw1", expect_release="r1")
        want = {p: b for p, b in self.api.under(ROOT).items()
                if cassette.kind(p) and p != "snapshot/TA/100/part_0.parquet"}
        self.assertEqual(self.api.under("/Volumes/c/run/stage/gw1"), want)
        self.assertEqual((out["files"], out["rounds"], out["warnings"]), (7, [0, 1], []))
        order = [p for p in self.api.uploads if p.startswith("/Volumes/c/run/")]
        self.assertEqual(order[-2:], ["/Volumes/c/run/stage/gw1/cdc/5/9", "/Volumes/c/run/stage/gw1/cdc/5/10"])

    def test_append_adds_the_new_change_files_as_a_round_and_replay_paces_them(self):
        self.api.fs[f"{ROOT}/cdc/5/11"] = (change("TA", "orders", "00000000/0000000C-01") + "\n").encode()
        self.api.fs[f"{ROOT}/snapshot/TA/300/part_0.parquet"] = b"newer"   # a snapshot after: not a round's file
        m = cassette.record(self.api, ROOT, CAS, source_type="sqlserver", capture="ct", append=True, now=lambda: 2)
        self.assertEqual([(f["path"], f["round"]) for f in m["files"] if f["round"] == 2], [("cdc/5/11", 2)])
        self.api.fs[f"{ROOT}/cdc/5/11"] += (change("TA", "orders", "00000000/0000000D-01") + "\n").encode()   # grew
        m = cassette.record(self.api, ROOT, CAS, source_type="sqlserver", capture="ct", append=True, now=lambda: 3)
        self.assertEqual([(f["path"], f["round"]) for f in m["files"] if f["path"] == "cdc/5/11"], [("cdc/5/11", 3)])
        self.assertEqual(m["rounds"][-1]["to"], "00000000/0000000D-01")
        self.assertEqual((m["rounds"][1]["after"], m["rounds"][1]["to"]), ("00000000/0000000B-01", "00000000/0000000C-01"))
        first = cassette.replay(self.api, CAS, "/Volumes/c/run/a", upto=1)
        self.assertEqual(first["rounds"], [0, 1])
        self.assertNotIn("cdc/5/11", self.api.under("/Volumes/c/run/a"))
        nxt = cassette.replay(self.api, CAS, "/Volumes/c/run/a", since=1)
        self.assertEqual((nxt["rounds"], nxt["files"]), ([3], 1))
        self.assertIn("cdc/5/11", self.api.under("/Volumes/c/run/a"))

    def test_a_release_that_differs_warns(self):
        out = cassette.replay(self.api, CAS, "/Volumes/c/run/b", expect_release="r2")
        self.assertEqual(len(out["warnings"]), 1)
        self.assertIn("recorded on release r1, expected r2", out["warnings"][0])
        self.api.fs[f"{ROOT}/versioning/supported_versions/gateway/gateway.json"] = b'{"major": 7}'
        out = cassette.replay(self.api, CAS, "/Volumes/c/run/c", expect_root=ROOT)
        self.assertIn("version files differ", out["warnings"][0])
        self.assertEqual(cassette.replay(self.api, CAS, "/Volumes/c/run/d", expect_release="r1")["warnings"], [])
        bare = dict(self.m, release={"label": "", "versioning": []})
        self.assertIn("records no release", cassette.release_differs(bare)[0])

    def test_a_changed_file_is_refused(self):
        self.api.fs[f"{CAS}/files/cdc/5/9"] = b"edited"
        with self.assertRaises(ValueError):
            cassette.replay(self.api, CAS, "/Volumes/c/run/e")

    def test_rekey_to_tenants_reads_back_through_gateway_staging(self):
        cassette.replay(self.api, CAS, "/Volumes/c/run/k", tenants=["t001", "t002", "t003"])
        tree = self.api.under("/Volumes/c/run/k")
        seen = {}
        for p, b in tree.items():
            if p.startswith("metadata/table_schemas/"):
                seen.update(parse_schema(b.decode()))
        self.assertEqual(sorted(seen), sorted((("src", f"t00{i}", t) for i in (1, 2, 3) for t in ("orders", "items"))))
        tid = seen[("src", "t002", "orders")]["id"]
        self.assertEqual(tid, "TA_t002")
        self.assertEqual(tree[f"snapshot/{tid}/200/part_0.parquet"], b"new-a")      # parquet copied unchanged
        lines = [json.loads(x) for x in tree["cdc/5/10.t002"].decode().splitlines()]
        self.assertEqual({(x["table_id"]["uoid"], x["table_id"]["schema"]) for x in lines},
                         {("TA_t002", "t002"), ("TB_t002", "t002")})
        self.assertEqual(sum(p.startswith("versioning/") for p in tree), 1)   # a version file once

    def test_rekey_needs_one_schema_or_a_name(self):
        m = dict(self.m, tables=self.m["tables"] + [{"catalog": "src", "schema": "t009", "table": "x", "id": "TX"}])
        with self.assertRaises(ValueError):
            cassette.rekey_names(m, ["t001"])
        self.assertEqual(cassette.rekey_names(m, ["t001"], "t009")[1], {"TX": {"t001": "TX_t001"}})


class Script(unittest.TestCase):
    def test_record_show_replay_through_main(self):
        api = Files(staging())
        with redirect_stdout(io.StringIO()) as out:
            self.assertEqual(staging_cassette.main(["record", "--root", ROOT, "--to", CAS, "--type", "sqlserver",
                                                    "--capture", "ct", "--release", "r1"], api=api), 0)
        self.assertIn("release: r1", out.getvalue())
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()) as err:
            rc = staging_cassette.main(["replay", CAS, "--into", "/Volumes/c/run/m", "--tenants", "2",
                                        "--expect-release", "r2", "--strict"], api=api)
        self.assertEqual(rc, 1)
        self.assertIn("WARN", err.getvalue())
        self.assertIn("metadata/table_schemas/TA_t002/target_schema.0.json", api.under("/Volumes/c/run/m"))
        self.assertEqual(staging_cassette.tenant_names(3), ["t001", "t002", "t003"])
        self.assertEqual(staging_cassette.tenant_names(1000)[-1], "t1000")


if __name__ == "__main__":
    unittest.main()
