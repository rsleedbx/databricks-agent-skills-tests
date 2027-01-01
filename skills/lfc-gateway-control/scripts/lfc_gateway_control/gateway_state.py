"""Where a Lakeflow Connect gateway stands per table, next to where the SQL Server source stands.

    lfc --workspace <ws> gateway-state <gateway pipeline id> [--source <log-state.json | ->] [--warehouse <id>] [--json]

The gateway's side, from its staging volume:
  published  the newest change cursor per table in the change files it published (cdc/), read with read_files on a
             SQL warehouse: live, but only for tables with changes since the gateway started
  backup     the committed cursor per table in the newest SQLite state backup (backup/<replicant>/), with the
             backup's time; the CDC replicant writes it at start and on a state write 5 minutes after the last one,
             so on a quiet or new gateway it is the start position
The source's side: the JSON of the public tests repo's lfc-source-log-state (sqlserver-log-state.sh), taken just
before. Per table: change tracking compares change versions (the published cursor's sequence is the change version),
CDC compares LSNs (hex). state: current, behind (and by how much), lost (the gateway's position is older than what the
source still keeps: min valid version or min LSN), or no-source / no-gateway when one side doesn't have the table.
Signs in with --profile on a laptop, as the workspace's own identity inside one (REST through lfc_rest); the warehouse is lfc_change_source's pick (a
running one, then a serverless one) unless given.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import re
import sqlite3
import sys
import tempfile
from pathlib import Path
from typing import Any

from lfc_change_source import fanin_state as _pub
from lfc_change_source.engine import Warehouse
from lfc_rest import Rest
from lfc_watch import core as watch

GW_ID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


class StateError(Exception):
    def __init__(self, msg: str, fix: str = ""):
        super().__init__(msg)
        self.fix = fix


def lsn_hex(b64: str | None) -> str | None:
    """A cursor's base64 LSN as the 20-digit hex the source script prints."""
    if not b64:
        return None
    raw = base64.b64decode(b64)
    return "0x" + raw.hex().upper() if any(raw) else None


def staging_root(gw: str, api) -> str:
    root = watch.staging_root(api, gw)
    if not root:
        raise StateError(f"{gw} is not a gateway (no gateway_definition)")
    return root


def warehouse(given: str, api) -> str:
    if given:
        return given
    try:
        return Warehouse.pick(api).id
    except RuntimeError as e:
        raise StateError(str(e), "--warehouse <id>") from None


def published(root: str, wh: str, api) -> dict[str, dict[str, Any]]:
    key = "lpad(cursor.sequence, 40, '0')"   # '9' before '10' (a decimal version), hex as itself
    q = (f"SELECT table_id.schema AS s, table_id.name AS t, COUNT(*) AS changes, MAX_BY(cursor.sequence, {key}) AS seq, "
         f"MAX_BY(cursor.lsn, {key}) AS lsn, MAX(cursor.extractionTimestamp) AS extracted_ms "
         f"FROM read_files('{root}/cdc/', format => 'json') GROUP BY 1, 2")
    try:
        rows = Warehouse(wh, api).sql(q, raw=True, timeout_s=300).collect()
    except RuntimeError as e:
        if _pub.not_yet(e):   # no change file yet (the cdc folder not written): nothing published yet
            return {}
        raise StateError("read_files on the change files: " + str(e)[:300]) from None
    out = {}
    for s, t, n, seq, lsn, ms in rows:
        lsn_h = lsn_hex(lsn)
        out[f"{s}.{t}"] = {"changes": int(n), "lsn": lsn_h, "extracted_ms": int(ms) if ms else None,
                           "change_version": None if lsn_h or not seq or "-" in seq else int(seq)}
    return out


def _ls(api, path: str) -> list[str]:
    """The names in a staging folder (an error names the folder)."""
    try:
        return [e["name"] for e in api.ls(path)]
    except OSError as e:   # the SDK's errors are OSErrors
        raise StateError(f"{path}: {e}") from None


def _cursors(data: bytes) -> dict[str, dict[str, Any]] | None:
    """The committed cursor per table in one state backup's bytes; None when it has no CDC cursor table (a snapshot
    replicant's)."""
    with tempfile.TemporaryDirectory() as tmp:
        local = Path(tmp) / "state.sqlite"
        local.write_bytes(data)
        con = sqlite3.connect(local)
        try:
            tables = [r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE name LIKE 'cdc_extractor_metadata_%'")]
            if not tables:
                return None
            out: dict[str, dict[str, Any]] = {}
            for (raw,) in con.execute(f'SELECT committed_cursor FROM "{tables[0]}"'):
                c = json.loads(raw or "{}")
                if not c.get("tableName"):
                    continue
                lsn_h = lsn_hex(c.get("lsn"))
                out[f"{c.get('schemaName')}.{c['tableName']}"] = {
                    "extractor_id": c.get("extractorId"), "lsn": lsn_h,
                    "change_version": None if lsn_h else c.get("changeVersion")}
            return out
        finally:
            con.close()


def backup(root: str, api) -> tuple[dict[str, dict[str, Any]], int | None]:
    """Committed cursors from the CDC replicant's newest state backup (.md5 matching), and that backup's time (ms).
    The CDC replicant is the one whose backup holds table cursors: metadata/cdc/<id>.yaml names it only on a QBC
    gateway; with QBC off it names the snapshot job's replicant, whose backup has none."""
    newest = sorted((b for d in replicants(root, api) if (b := newest_backup(root, api, d))), reverse=True)
    for ms, path in newest:
        cur = _cursors(api.download(path))
        if cur:
            return cur, ms
    return {}, newest[0][0] if newest else None


def lsn_b64(hex_lsn: str) -> str:
    """lsn_hex's reverse: a 20-digit hex LSN (with or without 0x and colons) as a cursor's base64 10 bytes."""
    h = hex_lsn.removeprefix("0x").replace(":", "")
    if len(h) != 20:
        raise StateError(f"not a 10-byte LSN: {hex_lsn}")
    return base64.b64encode(bytes.fromhex(h)).decode()


def md5_text(data: bytes) -> bytes:
    """A state backup's .md5 file: base64 of the MD5 digest (24 bytes), as the gateway checks it on restore."""
    return base64.b64encode(hashlib.md5(data).digest())


def newest_backup(root: str, api, folder: str) -> tuple[int, str] | None:
    """The newest .sqlite in backup/<folder> (a replicant id, or manager) whose .md5 matches: the one a start
    restores (an older one when the newest doesn't match), and its time (ms)."""
    names = _ls(api, f"{root}/backup/{folder}")
    for ms, f in sorted(((int(m.group(1)), f) for f in names if (m := re.search(r"_(\d{13})\.sqlite$", f))), reverse=True):
        path = f"{root}/backup/{folder}/{f}"
        if f + ".md5" in names and api.download(path + ".md5") == md5_text(api.download(path)):
            return ms, path
    return None


def replicants(root: str, api) -> list[str]:
    """The replicants with state backups (backup/<id>, not manager): the CDC one, and on a gateway with replicant
    snapshots (QBC off) its snapshot jobs' too. metadata/cdc/<id>.yaml names the CDC one only on a QBC gateway."""
    return sorted(f for f in _ls(api, f"{root}/backup") if f != "manager")


def set_cursor(db: str | Path, table: str, change_version: int | None = None, lsn: str | None = None) -> int:
    """Set one table's cursor in a local copy of a state backup: change tracking's changeVersion, or CDC's lsn (hex);
    in its cdc_recovery_metadata row and its extractor's cursor and committed_cursor. The rows changed."""
    if (change_version is None) == (lsn is None):
        raise StateError("set_cursor: a change_version (change tracking) or an lsn (CDC)")
    schema, _, name = table.rpartition(".")
    con = sqlite3.connect(db)
    try:
        names = [r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")]
        rec = next((n for n in names if n.startswith("cdc_recovery_metadata_")), None)
        ext = next((n for n in names if n.startswith("cdc_extractor_metadata_")), None)
        if not rec or not ext:
            raise StateError(f"{db}: not a CDC replicant's state backup (no cdc_recovery_metadata)")

        def moved(raw: str | None) -> str | None:
            if not raw or raw == "None":
                return raw
            c = json.loads(raw)
            if c.get("tableName") != name or (schema and c.get("schemaName") != schema):
                return raw
            if change_version is not None:
                c["changeVersion"] = int(change_version)
            else:
                c["lsn"], c["seqNum"], c["isDDLCursor"] = lsn_b64(lsn or ""), "AAAAAAAAAAAAAA==", False
            return json.dumps(c, separators=(",", ":"))

        n = 0
        for key, raw in con.execute(f'SELECT rowid, cursor FROM "{rec}" WHERE dst_table_name = ?', (name,)).fetchall():
            con.execute(f'UPDATE "{rec}" SET cursor = ? WHERE rowid = ?', (moved(raw), key))
            n += 1
        for key, cur, com in con.execute(f'SELECT rowid, cursor, committed_cursor FROM "{ext}"').fetchall():
            new_cur, new_com = moved(cur), moved(com)
            if (new_cur, new_com) != (cur, com):
                con.execute(f'UPDATE "{ext}" SET cursor = ?, committed_cursor = ? WHERE rowid = ?', (new_cur, new_com, key))
                n += 1
        con.commit()
        return n
    finally:
        con.close()


def put_backup(root: str, api, folder: str, data: bytes, now_ms: int) -> str:
    """Upload a state backup as backup/<folder>'s newest (its name with now_ms) with its .md5, so the next start
    restores it; the gateway must be stopped (a running one writes its own every few seconds). The path written."""
    last = newest_backup(root, api, folder)
    if not last:
        raise StateError(f"backup/{folder}: no state backup to name the new one after")
    head = last[1].rsplit("_", 1)[0]
    path = f"{head}_{now_ms}.sqlite"
    api.upload(path, data)
    api.upload(path + ".md5", md5_text(data))
    return path


def uoids(root: str, api) -> dict[str, str]:
    """{schema.table: uoid} for every table the gateway has explored (metadata/general_table_schemas/all_tables.json)."""
    data = json.loads(api.download(f"{root}/metadata/general_table_schemas/all_tables.json"))
    return {f"{s['schema']}.{t['name']}": t["uoid"] for s in data.get("schemas", []) for t in s.get("tables", [])}


BASE62 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"


def predict_uoid(database: str, schema_id: int, object_id: int) -> str:
    """The uoid a SQL Server gateway gives a table before it has seen it: T_<Base62 of the database name's bytes>_
    <schema_id>_<object_id> (sys.tables), as replicant's JDBCStorage assigns it."""
    n, enc = int.from_bytes(database.encode(), "big"), ""
    while n:
        n, r = divmod(n, 62)
        enc = BASE62[r] + enc
    return f"T_{enc}_{int(schema_id)}_{int(object_id)}"


def token_path(root: str, uoid: str) -> str:
    return f"{root}/metadata/snapshot/table_tokens/{uoid}.json"


def table_token(root: str, api, uoid: str) -> dict | None:
    """A table's snapshot token (jobRequestTimestamp, schemaVersion, start and end cursor, state), None if none."""
    try:
        return json.loads(api.download(token_path(root, uoid)))
    except OSError:
        return None


def skip_snapshot(root: str, api, uoid: str, snapshot_ms: int) -> list[str]:
    """Make the Spark (QBC) snapshot of a task asking for a table at snapshot_ms a skip: a FINISHED snapshot token at
    snapshot_ms, and the gateway's desired time for the table (metadata/table_schemas/all_tables.json) set to it
    when the table is listed there (seen without that: at its start the gateway re-checks the older time, takes a
    no-op snapshot at it and writes the token back at that time). The table then goes straight to CDC from the reinit;
    the gateway must be stopped (seen: a running gateway keeps the tokens it read). The paths written."""
    tok = {"jobRequestTimestamp": int(snapshot_ms), "schemaVersion": 0, "startCursor": {"sequence": ""},
           "endCursor": {"sequence": ""}, "state": "FINISHED"}
    path = token_path(root, uoid)
    api.upload(path, json.dumps(tok, separators=(",", ":")).encode())
    out = [path]
    desired = f"{root}/metadata/table_schemas/all_tables.json"
    try:
        data = json.loads(api.download(desired))
    except OSError:
        return out
    hit = [t for s in data.get("schemas", []) for t in s.get("tables", []) if t.get("uoid") == uoid]
    for t in hit:
        t["jobRequestTimestamp"] = str(int(snapshot_ms))
    if hit:
        api.upload(desired, json.dumps(data, separators=(",", ":")).encode())
        out.append(desired)
    return out


def compare(src: dict[str, Any] | None, pub: dict[str, dict[str, Any]], bak: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    rows: dict[str, dict[str, Any]] = {}
    ct = (src or {}).get("change_tracking") or {}
    cdc = (src or {}).get("cdc") or {}
    for t in ct.get("tables") or []:
        rows[f"{t['schema']}.{t['table']}"] = {"kind": "ct", "source_last": t.get("last_change_version"),
                                               "source_min": t.get("min_valid_version"), "source_error": t.get("error")}
    for c in cdc.get("capture_instances") or []:
        rows[f"{c['schema']}.{c['table']}"] = {"kind": "cdc", "source_last": c.get("last_lsn"),
                                               "source_last_time": c.get("last_lsn_time"), "source_min": c.get("min_lsn"),
                                               "source_error": c.get("error")}
    for k in set(pub) | set(bak):
        rows.setdefault(k, {"kind": "cdc" if (pub.get(k) or bak.get(k) or {}).get("lsn") else "ct"})
    out = []
    for k in sorted(rows):
        r = rows[k] | {"table": k}
        p, b = pub.get(k, {}), bak.get(k, {})
        key = "lsn" if r["kind"] == "cdc" else "change_version"
        pos = p.get(key) if p.get(key) is not None else b.get(key)
        r |= {"published": p.get(key), "published_changes": p.get("changes", 0), "extracted_ms": p.get("extracted_ms"),
              "backup": b.get(key), "position": pos, "position_from": "published" if p.get(key) is not None else ("backup" if b else "")}
        last, low = r.get("source_last"), r.get("source_min")
        if "source_last" not in r:
            r["state"] = "no-source"
        elif pos is None:
            r["state"] = "no-gateway"
        elif last is None:
            r["state"] = "current"   # no changes kept at the source
        elif low is not None and pos < low:
            r["state"] = "lost"
        elif pos >= last:
            r["state"] = "current"
        else:
            r["state"] = "behind"
            if r["kind"] == "ct":
                r["behind_versions"] = last - pos
        out.append(r)
    return out


def main(argv: list[str] | None = None, api=None) -> int:
    ap = argparse.ArgumentParser(prog="python3 -m lfc_gateway_control.gateway_state", description=__doc__.split("\n")[0])
    ap.add_argument("gateway")
    ap.add_argument("--source", default="", help="lfc-source-log-state JSON file, or - for stdin")
    ap.add_argument("--warehouse", default="")
    ap.add_argument("--no-backup", action="store_true")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--profile", help="the workspace's CLI profile (leave out inside a workspace)")
    a = ap.parse_args(argv)
    try:
        if not GW_ID.match(a.gateway):
            raise StateError(f"not a pipeline id: {a.gateway}")
        src = None
        if a.source:
            src = json.loads(sys.stdin.read() if a.source == "-" else Path(a.source).read_text())
        api = api or Rest.connect(a.profile)
        root = staging_root(a.gateway, api)
        pub = published(root, warehouse(a.warehouse, api), api)
        bak, bak_ms = ({}, None) if a.no_backup else backup(root, api)
        rows = compare(src, pub, bak)
    except (StateError, json.JSONDecodeError, OSError) as e:
        fix = getattr(e, "fix", "")
        if a.json:
            print(json.dumps({"ok": False, "error": str(e), "fix": fix}))
        else:
            print(f"lfc gateway-state: {e}" + (f"\n  fix: {fix}" if fix else ""), file=sys.stderr)
        return 1
    import datetime as dt

    def ts(ms: int | None) -> str:
        return dt.datetime.fromtimestamp(ms / 1000, dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ") if ms else ""

    meta = {"staging": root, "backup_time": ts(bak_ms), "source_time": ((src or {}).get("database") or {}).get("server_time_utc", "")}
    if a.json:
        print(json.dumps({"ok": True, **meta, "tables": rows}))
        return 0
    print(f"staging {root}\nsource at {meta['source_time'] or '(no --source)'}; state backup at {meta['backup_time'] or '(none)'}")
    print(f"{'table':28} {'kind':4} {'state':10} {'source last':24} {'gateway':24} {'from':9} {'published':>9}  last published")
    for r in rows:
        extra = f" (behind {r['behind_versions']} versions)" if r.get("behind_versions") else ""
        print(f"{r['table'][:28]:28} {r['kind']:4} {r['state']:10} {r.get('source_last')!s:24} {r['position']!s:24} "
              f"{r['position_from']:9} {r['published_changes']:>9}  {ts(r['extracted_ms'])}{extra}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
