"""--synth: a run whose sources are synthetic (lfc_change_source.synth_source, synth_sql's SQL on the warehouse)
instead of the VM's database, Debezium and Zerobus. The run's names, change log, snapshot files, snapshot contract,
silver and checks are vm's own; this module only gives lfc_change_source.synth_source the run's: the model's tables at
--sf for every source (setup), each round's change events into the change log with the manifests the changes' check
reads (round_), and the expected state, the other side of each digest check (digests). No VM: nothing runs on it,
nothing is left there.

What it doesn't measure: a source's capture and Debezium's and Zerobus's delivery (changes-N says the events were
written, not how fast they'd arrive), nor a source's export (the files are written by the warehouse).
"""
from __future__ import annotations

import json
import os
import time

import yaml
from lfc_change_source import synth_sql
from lfc_change_source.producer import zerobus_log_sql
from lfc_change_source.synth_source import (
    AT_ONCE,
    SHAPE,
    Master,
    SynthSource,
    ZerobusLog,
    canonical,
    master_key,
    read_shape,
    rows_at,
    shaped,
    spec_of,
)
from lfc_rest import uc

from zerobus_debezium import source

__all__ = ["SHAPE", "canonical", "digests", "master_key", "read_shape", "round_", "rows_at", "setup", "shaped"]
EVENTS = "_synth_events"


def driver(v) -> SynthSource:
    """The run's synthetic sources on its warehouse: v.synth's spec, the events table in the run's schema."""
    return SynthSource(v.synth, f"{v.T}.{EVENTS}", run=lambda q: v.wh.sql(q), rows=lambda q: v.q(q))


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
    v.synth = spec_of(tables, rows, [v.destp[i] for i in range(1, s.nsrc + 1)], shape, seed=s.synth_seed,
                      creates=s.synth_creates, snapshot_updates=s.synth_snapshot_updates,
                      recent_updates=s.synth_recent_updates)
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
    src = driver(v)
    want = [(t, v.synth.sources[i]) for t, i in src.snapshot_jobs()]
    master = None
    if s.synth_master:
        uc.ensure_schema(v.api, *s.synth_master.split("."))
        master = Master(s.synth_master, src.run, src.rows)
        v.snap_root, done = master.open(v.synth, s.model, s.sf)
    else:
        v.snap_root, done = v.vol, set()
    jobs = src.snapshot_jobs(done)
    src.write_snapshots(v.snap_root, jobs, (lambda part: master.mark_done(v.snap_root, part)) if master else None)
    v.snap_s = v.up_s = int(time.time() - t0)
    if s.synth_master:   # the master's record: listing its files reads every source's (one folder a table a source)
        have = done | {(t, v.synth.sources[i]) for t, i in jobs}
        seen = "recorded whole in the master's synth_done"
    else:
        have = src.snapshot_folders(v.snap_root)
        seen = "of parquet"
    got = len(set(want) & have)
    v.claim("snapshot-in-volume", got == len(want), f"the tables as of T (synth_sql: INSERT OVERWRITE DIRECTORY a "
                                                     f"table a source, {AT_ONCE} at once), {got} of {len(want)} "
                                                     f"table-source folders {seen} in {v.snap_root}, "
                                                     f"{len(jobs)} written now ({v.snap_s}s)")
    if s.synth_master:
        v.observe("synth-master", f"{len(want) - len(jobs)} of {len(want)} table-source folders from source master "
                                  f"{v.snap_root}, {len(jobs)} written into it; the snapshot loads from there")


def round_(v, n: int, part: str = "before") -> None:
    """Round n's change events, every table and source, into the events table and from it the change log; then the
    manifests m<n><part>-<i>.json the changes' check reads: each table's events by operation so far."""
    src = driver(v)
    src.round(n, ZerobusLog(v.log_table))
    have = src.so_far(n)
    for i in range(1, v.s.nsrc + 1):
        v.write(f"m{n}{part}-{i}.json", json.dumps({"expect": have.get(i - 1, {}), "probe": "TRUE"}))


def digests(v, spec_of: dict, tables: list, upto: int, checksum) -> dict:
    """{(table, prefix): (rows, digest)} of the expected state after round `upto`, every source (the digest check's
    source side)."""
    return driver(v).digests(spec_of, tables, upto, checksum)
