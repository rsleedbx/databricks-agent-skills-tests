"""--synth: a run whose sources are synthetic (lfc_change_source.synth_sql) instead of the VM's database, Debezium
and Zerobus. The run's names, change log, snapshot files, snapshot contract, silver and checks are vm's own; what a
source would do is written in SQL on the warehouse: the model's tables at --sf for every source (setup), each
round's change events into the change log with the manifests the changes' check reads (round_), and the expected
state, the other side of each digest check (digests). No VM: nothing runs on it, nothing is left there.

What it doesn't measure: a source's capture and Debezium's and Zerobus's delivery (changes-N says the events were
written, not how fast they'd arrive), nor a source's export (the files are written by the warehouse).
"""
from __future__ import annotations

import hashlib
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor

import yaml

from lfc_change_source import synth_sql
from lfc_change_source.producer import zerobus_log_sql
from lfc_rest import uc
from zerobus_debezium import source

AT_ONCE = 16   # snapshot files written at once (one statement a table a source)
CANONICAL = {"varchar": "string", "text": "string", "bigint": "long", "int": "integer", "smallint": "short"}


def canonical(model_tables: list) -> list:
    """A statschema model's tables as the canonical schema a source's catalog gives (schema.yaml): its columns' names,
    keys and types (varchar as string), the model's generation rules left out."""
    out = []
    for t in model_tables:
        cols = []
        for c in t["columns"]:
            x = {"name": c["name"], "type": CANONICAL.get(c["type"], c["type"])}
            x.update({k: c[k] for k in ("precision", "scale", "primary_key") if c.get(k) is not None})
            cols.append(x)
        out.append({"name": t["name"], "columns": cols})
    return out


SHAPE = ("table", "like", "rows", "row_bytes", "pad", "creates", "snapshot_updates", "recent_updates")


def read_shape(path: str) -> dict:
    """A shape file (TSV, a header line, SHAPE's columns): {table: {like, rows, row_bytes, pad, creates,
    snapshot_updates, recent_updates}}: each table a model table's columns (like), its rows a source, a filler column
    of pad characters (synth_sql.PAD), and its events a round (synth_sql.Spec.changes)."""
    with open(os.path.expanduser(path)) as f:
        lines = [x.split("\t") for x in f.read().splitlines() if x.strip()]
    if not lines or tuple(lines[0]) != SHAPE:
        raise ValueError(f"{path}: a shape's header is {' '.join(SHAPE)}")
    return {x[0]: {"like": x[1], **{k: int(x[i]) for i, k in enumerate(SHAPE) if i >= 2}} for x in lines[1:]}


def shaped(model_tables: list, shape: dict) -> list:
    """The shape's tables as model tables: each a copy of its like's (its columns, a PAD column when it has one),
    named as the shape names it, its rows a fixed count."""
    by = {t["name"]: t for t in model_tables}
    missing = sorted({x["like"] for x in shape.values()} - set(by))
    if missing:
        raise ValueError(f"shape: tables the model doesn't have: {', '.join(missing)}")
    return [{**by[x["like"]], "name": t, "row_count": x["rows"], "row_count_per_sf": None,
             "columns": list(by[x["like"]]["columns"]) + ([{"name": synth_sql.PAD, "type": "varchar"}] if x["pad"]
                                                          else [])}
            for t, x in shape.items()]


def rows_at(model_tables: list, sf: float) -> dict:
    """Each table's rows a source has at scale sf, by the model's own rule (statschema shape.py's rows_of): a scaling
    table's row_count_per_sf x sf (at least 1), a fixed one's row_count."""
    return {t["name"]: max(1, round(t["row_count_per_sf"] * sf)) if t.get("row_count_per_sf")
            else int(t.get("row_count") or 0) for t in model_tables}


def setup(v) -> None:
    """The sources, as vm's later steps read them: v.dbs at T (every source the same T), the tables, schema.yaml
    and each source's schema-<i>.yaml and counts-<i>.tsv; the schema and change log; the volume and every source's
    snapshot files in it, <table>/<prefix>/ (snapshot-in-volume)."""
    s, n = v.s, v.n
    shape = read_shape(s.synth_shape) if s.synth_shape else {}
    if shape:   # the model's tables sized, copied and padded as the shape says
        v.model_tables = shaped(v.model_tables, shape)
    tables = canonical(v.model_tables)
    rows = rows_at(v.model_tables, s.sf)
    if s.synth_rows:   # a real fill's counts (the model's rule doesn't know its parents' caps)
        with open(os.path.expanduser(s.synth_rows)) as f:
            rows.update({t: int(k) for t, k in (x.split("\t") for x in f.read().splitlines() if x.strip())})
    v.synth = synth_sql.Spec({t["name"]: t["columns"] for t in tables}, rows,
                             [v.destp[i] for i in range(1, s.nsrc + 1)], seed=s.synth_seed,
                             creates=s.synth_creates, snapshot_updates=s.synth_snapshot_updates,
                             recent_updates=s.synth_recent_updates,
                             changes={t: (x["creates"], x["snapshot_updates"], x["recent_updates"])
                                      for t, x in shape.items()},
                             pads={t: x["pad"] for t, x in shape.items() if x["pad"]})
    lsn = f"{synth_sql.T0 >> 48:08x}:{(synth_sql.T0 >> 16) & 0xFFFFFFFF:08x}:{synth_sql.T0 & 0xFFFF:04x}"
    v.dbs = [source.Db(i, *source.db_names(s, n, i), t_ns=synth_sql.T0, t_hlc=f"synthetic change_lsn {lsn}")
             for i in range(1, s.nsrc + 1)]
    v.tables, v.version = [t["name"] for t in tables], "synthetic (lfc_change_source.synth_sql)"
    doc = yaml.safe_dump({"version": "1.0", "tables": tables}, sort_keys=False)
    v.write("schema.yaml", doc)
    for db in v.dbs:
        v.write(f"schema-{db.i}.yaml", doc)
        v.write(f"counts-{db.i}.tsv", "".join(f"{t}\t{k}\n" for t, k in rows.items()))
    v.claim("model-fill", True, f"{s.model} at SF {s.sf}, {s.nsrc} synthetic source(s) (synth_sql, no database): "
                                f"{len(tables)} tables, {sum(rows.values())} rows each"
                                f"{f' (rows from {s.synth_rows})' if s.synth_rows else ''}")
    uc.create_schema(v.api, s.catalog, n.schema)
    v.link(f"schema {s.catalog}.{n.schema}", f"{v.api.host}/explore/data/{s.catalog}/{n.schema}")
    for q in zerobus_log_sql(v.log_table, v.me, s.log_partition == "table")[:1]:   # the change log's table (no producer to grant to)
        v.wh.sql(q)
    v.wh.sql(f"CREATE VOLUME IF NOT EXISTS {v.T}.{n.volume} COMMENT 'Snapshot as of T, one folder per source table, "
             "then one per source (synthetic)'")
    v.link(f"volume {s.catalog}.{n.schema}.{n.volume}", f"{v.api.host}/explore/data/volumes/{s.catalog}/{n.schema}/{n.volume}")
    t0 = time.time()
    want = [(t, v.destp[i + 1]) for t in v.tables if rows[t] for i in range(s.nsrc)]
    v.snap_root, done = (master(v, s.synth_master, rows) if s.synth_master else (v.vol, set()))
    jobs = [(t, i) for t in v.tables if rows[t] for i in range(s.nsrc) if (t, v.destp[i + 1]) not in done]
    for b in range(0, len(jobs), BATCH):   # a master records each batch it wrote: a run cut short keeps them
        part = jobs[b:b + BATCH]
        with ThreadPoolExecutor(AT_ONCE) as pool:
            list(pool.map(lambda j: v.wh.sql(synth_sql.snapshot_sql(
                v.synth, j[0], j[1], f"{v.snap_root}/{j[0]}/{v.destp[j[1] + 1]}")), part))
        if s.synth_master:
            mark_done(v, s.synth_master, v.snap_root, [(t, v.destp[i + 1]) for t, i in part])
    v.snap_s = v.up_s = int(time.time() - t0)
    if s.synth_master:   # the master's record: listing its files reads every source's (one folder a table a source)
        have = done | {(t, v.destp[i + 1]) for t, i in jobs}
        seen = "recorded whole in the master's synth_done"
    else:
        have = {(r[0], r[1]) for r in v.q(
            f"SELECT DISTINCT regexp_extract(_metadata.file_path, '/([^/]+)/[^/]+/[^/]+$', 1), regexp_extract("
            f"_metadata.file_path, '/([^/]+)/[^/]+$', 1) FROM read_files('{v.snap_root}', format => 'binaryFile', "
            "recursiveFileLookup => true, pathGlobFilter => '*.parquet')")}
        seen = "of parquet"
    got = len(set(want) & have)
    v.claim("snapshot-in-volume", got == len(want), f"the tables as of T (synth_sql: INSERT OVERWRITE DIRECTORY a "
                                                     f"table a source, {AT_ONCE} at once), {got} of {len(want)} "
                                                     f"table-source folders {seen} in {v.snap_root}, "
                                                     f"{len(jobs)} written now ({v.snap_s}s)")
    if s.synth_master:
        v.observe("synth-master", f"{len(want) - len(jobs)} of {len(want)} table-source folders from source master "
                                  f"{v.snap_root}, {len(jobs)} written into it; the snapshot loads from there")


BATCH = 512   # table-source folders a master records at once
MASTER_VOLUME, MASTER_DONE = "synth", "synth_done"


def master_key(spec, model: str, sf) -> str:
    """The master's folder for a spec: <model>-sf<sf>-<hash of every table's generating SQL> (seed, rows, columns,
    synth_sql's value rules: any change, another folder; the source's index and path aren't in it)."""
    sql = "\n".join(synth_sql.snapshot_sql(spec, t, 0, "-") for t in sorted(spec.tables) if spec.rows.get(t))
    return f"{model}-sf{sf}-{hashlib.sha256(sql.encode()).hexdigest()[:16]}"


def master(v, at: str, rows: dict) -> tuple:
    """(the master's folder for this spec, {(table, prefix)} already written there): its schema, volume and done
    table made when missing. A folder counts once its batch was recorded (synth_done), not by its files: a write cut
    short leaves files that a later run writes again (INSERT OVERWRITE DIRECTORY)."""
    cat, sch = at.split(".")
    uc.ensure_schema(v.api, cat, sch)
    v.wh.sql(f"CREATE VOLUME IF NOT EXISTS `{cat}`.`{sch}`.{MASTER_VOLUME} COMMENT 'zerobus_debezium --synth-master: "
             "synthetic sources'' snapshot files, <key>/<table>/<prefix>/ (synth_source.master_key)'")
    v.wh.sql(f"CREATE TABLE IF NOT EXISTS `{cat}`.`{sch}`.{MASTER_DONE} (key STRING COMMENT 'The folder under the "
             "volume: <model>-sf<sf>-<hash of the generating SQL>', tbl STRING COMMENT 'The table', prefix STRING "
             "COMMENT 'The source (its destination prefix, the folder under the table)', at TIMESTAMP COMMENT 'When "
             "its files were written') COMMENT 'Each table-source folder of the synth volume that was written whole'")
    key = master_key(v.synth, v.s.model, v.s.sf)
    done = {(r[0], r[1]) for r in v.q(f"SELECT tbl, prefix FROM `{cat}`.`{sch}`.{MASTER_DONE} WHERE key = '{key}'")}
    return f"/Volumes/{cat}/{sch}/{MASTER_VOLUME}/{key}", done


def mark_done(v, at: str, root: str, folders: list) -> None:
    """The folders written whole into the master, recorded (one statement)."""
    cat, sch = at.split(".")
    key = root.rsplit("/", 1)[-1]
    vals = ", ".join(f"('{key}', '{t}', '{p}', current_timestamp())" for t, p in folders)
    v.wh.sql(f"INSERT INTO `{cat}`.`{sch}`.{MASTER_DONE} VALUES {vals}")


EVENTS = "_synth_events"


def round_(v, n: int, part: str = "before") -> None:
    """Round n's change events, every table and source, into the events table and from it the change log (a
    statement a table, every source in it); then the manifests m<n><part>-<i>.json the changes' check reads: each
    table's events by operation so far."""
    ev = f"{v.T}.{EVENTS}"
    for q in synth_sql.round_sql(v.synth, n, ev):
        v.wh.sql(q)
    with ThreadPoolExecutor(AT_ONCE) as pool:
        list(pool.map(lambda t: v.wh.sql(synth_sql.log_sql(v.synth, t, ev, n, v.log_table)), v.tables))
    have: dict = {}
    for src, tbl, op, k in v.q(f"SELECT src, tbl, operation, count(*) FROM {ev} WHERE round <= {n} GROUP BY 1, 2, 3"):
        have.setdefault(int(src), {}).setdefault(tbl, {})[op] = int(k)
    for i in range(1, v.s.nsrc + 1):
        v.write(f"m{n}{part}-{i}.json", json.dumps({"expect": have.get(i - 1, {}), "probe": "TRUE"}))


def digests(v, spec_of: dict, tables: list, upto: int, checksum) -> dict:
    """{(table, prefix): (rows, digest)} of the expected state after round `upto`, every source (the digest check's
    source side), one UNION ALL for the tables."""
    ev = f"{v.T}.{EVENTS}"
    q = " UNION ALL ".join(
        f"SELECT '{t}' AS tbl, g, n_rows, digest FROM ("
        f"{checksum.query(spec_of[t], 'databricks', f'({synth_sql.expected_sql(v.synth, t, ev, upto)}) e', by='_source')})"
        for t in tables)
    return {(r[0], r[1]): (int(r[2]), int(r[3] or 0)) for r in v.q(q)}
