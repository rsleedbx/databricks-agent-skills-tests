"""cassette: a gateway's staging files recorded once into a volume, and replayed into a run's staging location in order,
so FlowThrough reads them as from a gateway with no source database (docs/design-lfc-n1.md, T5).

A cassette is a folder:

  manifest.json         what was recorded (below)
  files/<staging path>  each recorded file, at its path under the gateway's staging folder

Recorded from a gateway's staging folder (gateway_staging's layout): the table schema files, each table's newest
snapshot (parquet only), the change files, and the gateway's version files (versioning/, without an applier's
ingestion_pipeline_*.json): what a reader needs. The task files (manager/) are not recorded: a replay drives no gateway.

The manifest: format, when, the source (type, capture), the gateway (pipeline id, name, channel, staging root), the
release (a label given at record time, and the version files' digests), the tables (catalog, schema, table, id), and
the files in replay order (path, size, sha256, kind, round). Round 0 is the schema files, the snapshots and the version
files; round 1 the change files of the first record; each record --append adds the change files not seen yet as the
next round, with that round's cursor range (a change file seen at another size, still being written then, is recorded
again in that round and replaces the earlier copy).

A cassette is tied to the gateway release that recorded it: the change files are the gateway's internal format, which
a gateway release can change. Replay warns when the expected release differs.

Re-keying (replay --tenants): one recorded tenant's tables copied to N tenants, the schema name and the table ids
rewritten in the schema files and the change lines, the snapshot parquet copied unchanged (its columns are by column
id, it names no table). The result reads correctly through gateway_staging; it is not a staging folder a real
ingestion pipeline would accept (the table ids are made up).

    python3 skills/lfc-change-source/scripts/staging_cassette.py record --root /Volumes/c/s/v/<gateway id> \\
        --to /Volumes/c/s/cassettes/ct-tpcc --type sqlserver --capture ct --release "<gateway release>" --profile P
"""
from __future__ import annotations

import hashlib
import json
import re
import time

from . import pipeline

FORMAT = 1
MANIFEST = "manifest.json"
FILES = "files"
KINDS = ("metadata", "versioning", "snapshot", "cdc")   # replay order inside round 0, then the change files

_SCHEMA = re.compile(r"^metadata/table_schemas/([^/]+)/target_schema\.(\d+)\.json$")
_SNAP = re.compile(r"^snapshot/([^/]+)/([0-9]+)/.*\.parquet$")
_CDC = re.compile(r"^cdc/([^/]+)/(.+)$")


def kind(rel: str) -> str | None:
    """A staging file's kind by its path under the staging folder (None: not recorded)."""
    if _SCHEMA.match(rel):
        return "metadata"
    if rel.startswith("versioning/") and "/ingestion_pipeline/" not in rel and not \
            rel.rsplit("/", 1)[-1].startswith("ingestion_pipeline_"):
        return "versioning"
    if _SNAP.match(rel):
        return "snapshot"
    if _CDC.match(rel):
        return "cdc"
    return None


def _num(s: str):
    """A path part as a sort key: numbers by value, the rest as text."""
    return (0, int(s), "") if s.isdigit() else (1, 0, s)


def order_key(rel: str) -> tuple:
    """Replay order: by kind, then change files by producer start and segment (numbers by value)."""
    k = kind(rel) or "cdc"
    m = _CDC.match(rel)
    tail = (_num(m.group(1)), _num(m.group(2))) if m else (rel,)
    return (KINDS.index(k), tail)


def select(entries: list, root: str, tables: set | None = None) -> list:
    """The staging listing's files to record (Files API entries under root), in replay order: [(rel, size)]. Only each
    table's newest snapshot; tables: table ids to keep (None: all)."""
    root = root.rstrip("/") + "/"
    rels = [(e["path"][len(root):], int(e.get("file_size") or 0)) for e in entries if e["path"].startswith(root)]
    newest: dict = {}
    for rel, _ in rels:
        m = _SNAP.match(rel)
        if m:
            newest[m.group(1)] = max(newest.get(m.group(1), ""), m.group(2), key=lambda x: (len(x), x))
    out = []
    for rel, size in rels:
        k = kind(rel)
        if k is None:
            continue
        m = _SNAP.match(rel) or _SCHEMA.match(rel)
        if m and tables is not None and m.group(1) not in tables:
            continue
        if k == "snapshot" and m.group(2) != newest[m.group(1)]:
            continue
        out.append((rel, size))
    return sorted(out, key=lambda x: order_key(x[0]))


def schema_tables(text: str) -> list:
    """A schema file's tables: [{catalog, schema, table, id}]."""
    return [{"catalog": s["catalog"], "schema": s["schema"], "table": t["name"], "id": t["uoid"]}
            for s in json.loads(text)["schemas"] for t in s["tables"]]


def cursors(text: str, ids: set | None = None) -> tuple:
    """A change file's (lowest, highest) cursor.sequence (None, None without a change); ids: the table ids counted."""
    lo = hi = None
    for line in text.splitlines():
        if not line.strip():
            continue
        e = json.loads(line)
        if ids is not None and (e.get("table_id") or {}).get("uoid") not in ids:
            continue
        c = (e.get("cursor") or {}).get("sequence")
        if c is None:
            continue
        lo = c if lo is None or c < lo else lo
        hi = c if hi is None or c > hi else hi
    return lo, hi


def release_of(files: dict) -> list:
    """The version files' digests: [{path, sha256}] (files: rel -> bytes, the versioning ones)."""
    return [{"path": r, "sha256": hashlib.sha256(b).hexdigest()} for r, b in sorted(files.items())]


def release_differs(manifest: dict, label: str | None = None, versioning: list | None = None) -> list:
    """Why the cassette's release isn't the expected one (empty: the same, or nothing to compare): a label, or the
    version files' digests of a live gateway."""
    rel = manifest.get("release") or {}
    why = []
    if label is not None and rel.get("label") != label:
        why.append(f"the cassette was recorded on release {rel.get('label') or '(not recorded)'}, expected {label}")
    if versioning is not None and [v["sha256"] for v in versioning] != [v["sha256"] for v in rel.get("versioning", [])]:
        why.append("the gateway's version files differ from the cassette's: the change file format may differ")
    if not rel.get("label") and not rel.get("versioning"):
        why.append("the cassette records no release: a replay can't say which gateway format it holds")
    return why


def record(api, root: str, to: str, *, source_type: str, capture: str, release: str = "", gateway: str = "",
           tables: set | None = None, append: bool = False, now=time.time) -> dict:
    """Copy a gateway's staging files into a cassette folder and write its manifest; append: add the change files not
    recorded yet as the next round. Returns the manifest."""
    root, to = root.rstrip("/"), to.rstrip("/")
    picked = select(list(api.files(root)), root, tables)
    old = json.loads(api.download(f"{to}/{MANIFEST}")) if append else None
    seen = {f["path"]: f["size"] for f in old["files"]} if old else {}
    rnd = (max(f["round"] for f in old["files"]) + 1) if old else 0
    files, versioning, tabs, ids = [], {}, {}, set()
    lo = hi = None
    for rel, size in picked:
        k = kind(rel)
        if old and (k != "cdc" or seen.get(rel) == size):
            continue   # a change file seen at another size was still being written: recorded again, this round
        data = api.download(f"{root}/{rel}")
        api.upload(f"{to}/{FILES}/{rel}", data)
        if k == "metadata":
            for t in schema_tables(data.decode()):
                tabs[t["id"]] = t
        if k == "versioning":
            versioning[rel] = data
        r = rnd if old else (0 if k != "cdc" else 1)
        if k == "cdc":
            a, b = cursors(data.decode(), tables)
            lo = a if lo is None or (a is not None and a < lo) else lo
            hi = b if hi is None or (b is not None and b > hi) else hi
        files.append({"path": rel, "size": size or len(data), "sha256": hashlib.sha256(data).hexdigest(), "kind": k,
                      "round": r})
    if old:
        m = old
        again = {f["path"] for f in files}
        m["files"] = [f for f in old["files"] if f["path"] not in again] + files
        m["rounds"].append({"round": rnd, "after": (old["rounds"][-1]["to"] if old["rounds"] else None), "to": hi,
                            "files": len(files), "recorded_at": int(now())})
    else:
        info = {}
        if gateway:
            p = pipeline.get(api, gateway)
            info = {"id": gateway, "name": p.get("name"), "channel": (p.get("spec") or {}).get("channel")}
        m = {"format": FORMAT, "recorded_at": int(now()), "source": {"type": source_type, "capture": capture},
             "gateway": {**info, "root": root}, "release": {"label": release, "versioning": release_of(versioning)},
             "tables": sorted(tabs.values(), key=lambda t: (t["catalog"], t["schema"], t["table"])),
             "rounds": [{"round": 1, "after": None, "first": lo, "to": hi,
                         "files": sum(f["kind"] == "cdc" for f in files), "recorded_at": int(now())}],
             "files": files}
    api.upload(f"{to}/{MANIFEST}", json.dumps(m, indent=1).encode())
    return m


def rekey_names(manifest: dict, tenants: list, tenant: str | None = None) -> tuple:
    """The recorded tenant (schema) and, per table id, each new tenant's table id: (tenant, {id: {tenant: new id}})."""
    schemas = sorted({t["schema"] for t in manifest["tables"]})
    if tenant is None:
        if len(schemas) != 1:
            raise ValueError(f"the cassette holds {len(schemas)} schemas ({', '.join(schemas)}): name the one to "
                             "copy (--from-tenant)")
        tenant = schemas[0]
    ids = [t["id"] for t in manifest["tables"] if t["schema"] == tenant]
    if not ids:
        raise ValueError(f"the cassette has no tables in schema {tenant}")
    return tenant, {i: {n: f"{i}_{n}" for n in tenants} for i in ids}


def rekey_schema(text: str, tenant: str, new: str, ids: dict) -> str:
    """A schema file with the recorded tenant's schema renamed and its table ids made new's."""
    d = json.loads(text)
    for s in d["schemas"]:
        if s["schema"] == tenant:
            s["schema"] = new
            for t in s["tables"]:
                t["uoid"] = ids.get(t["uoid"], {}).get(new, t["uoid"])
    return json.dumps(d)


def rekey_changes(text: str, tenant: str, new: str, ids: dict) -> str:
    """A change file's lines for the recorded tenant's tables, as new's (other tables' lines dropped)."""
    out = []
    for line in text.splitlines():
        if not line.strip():
            continue
        e = json.loads(line)
        t = e.get("table_id") or {}
        if t.get("uoid") not in ids:
            continue
        e["table_id"] = {**t, "uoid": ids[t["uoid"]][new], **({"schema": new} if "schema" in t else {})}
        out.append(json.dumps(e))
    return "\n".join(out) + ("\n" if out else "")


def replay_plan(manifest: dict, upto: int | None = None, since: int = -1) -> list:
    """The files a replay copies, in order: rounds after since, up to upto (None: all)."""
    return [f for f in manifest["files"] if f["round"] > since and (upto is None or f["round"] <= upto)]


def replay(api, cassette: str, target: str, *, upto: int | None = None, since: int = -1,
           tenants: list | None = None, tenant: str | None = None, expect_release: str | None = None,
           expect_root: str | None = None, check=True) -> dict:
    """Copy a cassette's files into a staging location (target: the folder a reader takes as a gateway's staging root),
    in order, the rounds after since up to upto; tenants: re-key the recorded tenant's tables to each. expect_release
    (a label) or expect_root (a live gateway's staging folder, its version files read): warn when the cassette's
    release differs. Returns {"files": n, "rounds": [...], "warnings": [...]}."""
    cassette, target = cassette.rstrip("/"), target.rstrip("/")
    m = json.loads(api.download(f"{cassette}/{MANIFEST}"))
    if m.get("format") != FORMAT:
        raise ValueError(f"{cassette}: cassette format {m.get('format')}, this replay reads {FORMAT}")
    live = None
    if expect_root:
        root = expect_root.rstrip("/")
        live = release_of({r: api.download(f"{root}/{r}") for r, _ in
                           select(list(api.files(f"{root}/versioning")), root) if kind(r) == "versioning"})
    warnings = release_differs(m, expect_release, live)
    plan = replay_plan(m, upto, since)
    keyed = rekey_names(m, tenants, tenant) if tenants else None
    n = 0
    for f in plan:
        data = api.download(f"{cassette}/{FILES}/{f['path']}")
        if check and hashlib.sha256(data).hexdigest() != f["sha256"]:
            raise ValueError(f"{cassette}/{FILES}/{f['path']}: its digest isn't the manifest's (changed since recorded)")
        if keyed is None:
            api.upload(f"{target}/{f['path']}", data)
            n += 1
            continue
        old_tenant, ids = keyed
        for new in tenants:
            rel, out = f["path"], data
            if f["kind"] == "metadata":
                tid = _SCHEMA.match(rel).group(1)
                if tid not in ids:
                    continue
                rel = rel.replace(f"table_schemas/{tid}/", f"table_schemas/{ids[tid][new]}/", 1)
                out = rekey_schema(data.decode(), old_tenant, new, ids).encode()
            elif f["kind"] == "snapshot":
                tid = _SNAP.match(rel).group(1)
                if tid not in ids:
                    continue
                rel = rel.replace(f"snapshot/{tid}/", f"snapshot/{ids[tid][new]}/", 1)
            elif f["kind"] == "cdc":
                out = rekey_changes(data.decode(), old_tenant, new, ids).encode()
                if not out:
                    continue
                rel = f"{rel}.{new}"
            elif new != tenants[0]:
                continue   # a version file once
            api.upload(f"{target}/{rel}", out)
            n += 1
    rounds = sorted({f["round"] for f in plan})
    return {"files": n, "rounds": rounds, "warnings": warnings}


def show(manifest: dict) -> str:
    """A cassette's manifest as text: source, release, tables, rounds and file counts."""
    s, g, r = manifest["source"], manifest.get("gateway") or {}, manifest.get("release") or {}
    by = {}
    for f in manifest["files"]:
        k = (f["round"], f["kind"])
        c, b = by.get(k, (0, 0))
        by[k] = (c + 1, b + f["size"])
    lines = [f"cassette format {manifest['format']}: {s['type']} {s['capture']}, recorded "
             f"{time.strftime('%Y-%m-%d %H:%M', time.gmtime(manifest['recorded_at']))} UTC",
             f"gateway: {g.get('name') or '-'} {g.get('id') or ''} channel {g.get('channel') or '-'} ({g.get('root')})",
             f"release: {r.get('label') or '(not recorded)'}; {len(r.get('versioning') or [])} version file(s)",
             f"tables: {len(manifest['tables'])} in {len({t['schema'] for t in manifest['tables']})} schema(s)"]
    for x in manifest.get("rounds", []):
        lines.append(f"round {x['round']}: {x['files']} change file(s), cursor {x.get('after') or x.get('first') or '-'}"
                     f" .. {x.get('to') or '-'}")
    for (rnd, k), (c, b) in sorted(by.items()):
        lines.append(f"  round {rnd} {k}: {c} file(s), {b} bytes")
    return "\n".join(lines)
