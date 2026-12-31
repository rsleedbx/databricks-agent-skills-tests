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
from dataclasses import replace

import yaml
from lfc_change_source import land, synth_sql
from lfc_change_source.cdc_log import SEQUENCES
from lfc_change_source.producer import zerobus_log_sql
from lfc_change_source.synth_source import (
    AT_ONCE,
    SHAPE,
    GatewayStaging,
    Landing,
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


def gateway(v) -> bool:
    """--synth-producer gateway: the sources' events through gateways' staging."""
    return v.s.synth_producer == "gateway"


def gateways(v) -> dict:
    """{gateway: (its staging's root, [source indexes])}: gateway g's own volume gw_staging_<g> in the run's schema, its
    folder <gateway id> (as a gateway pipeline's staging volume holds <its id>/), source i on (i - 1) % SYNTH_GATEWAYS."""
    s, n = v.s, v.n
    out = {}
    for g in range(1, s.synth_gateways + 1):
        gid = f"{n.prefix}-gw{g}-{n.epoch}"
        out[gid] = (f"/Volumes/{s.catalog}/{n.schema}/gw_staging_{g}/{gid}",
                    [i for i in range(s.nsrc) if i % s.synth_gateways == g - 1])
    return out


def captures(v, spec) -> dict:
    """{table: "ct"} of the tables the gateways read by change tracking (--synth-capture): ct every keyed table, split
    the keyed tables that don't grow (no creates a round), cdc none."""
    how = v.s.synth_capture
    if how == "cdc":
        return {}
    grows = {t for t in spec.tables if spec.changes.get(t, (spec.creates,))[0] > 0}
    return {t: synth_sql.CT for t in spec.tables if spec.keys(t) and (how == "ct" or t not in grows)}


def producer(v):
    """What a round writes: the change log (ZerobusLog) or each gateway's change files (GatewayStaging)."""
    return GatewayStaging(gateways(v), put=v.upload) if gateway(v) else ZerobusLog(v.log_table, landing(v))


def landing(v) -> Landing:
    """--synth-producers, --synth-lag-rounds: how a round's events land (one producer by default)."""
    return Landing(v.s.synth_producers, v.s.synth_lag_rounds, v.s.synth_head, v.s.synth_replay, v.s.synth_late)


def lookback(v) -> int:
    """--synth-late: how far below a round's position its events can still land, one round's positions (CdcLog.late);
    0 otherwise."""
    return synth_sql.ROUND_SPAN if v.s.synth and v.s.synth_late else 0


def shaped_spec(v, spec):
    """--synth-txn, --synth-hot-keys/share, --synth-busy, --synth-position, --synth-engine, --before: the spec as these settings
    shape its events (each setting's default leaves it as it was)."""
    s = v.s
    txn = tuple(sorted(spec.tables)) if s.synth_txn == "*" else tuple(sorted(x.strip() for x in s.synth_txn.split(",")
                                                                           if x.strip()))
    if set(txn) - set(spec.tables):
        raise ValueError(f"--synth-txn: no table {', '.join(sorted(set(txn) - set(spec.tables)))}")
    changes = dict(spec.changes)
    if s.synth_busy:
        t, k = s.synth_busy.rsplit(":", 1)
        if t not in spec.tables:
            raise ValueError(f"--synth-busy: no table {t}")
        c, u, r = changes.get(t, (spec.creates, spec.snapshot_updates, spec.recent_updates))
        changes[t] = (c, u * int(k), r)
        if txn and t in txn:
            raise ValueError("--synth-busy: not a table of --synth-txn (a transaction's tables share their counts)")
    return synth_sql.engine_named(replace(spec, txn=txn, changes=changes, hot_keys=s.synth_hot_keys,
                                          hot_share=s.synth_hot_share, before=bool(s.before),
                                          position=s.synth_position, engine=s.synth_engine.upper()))


def keyless_before(v) -> bool:
    """Whether a keyless table's Debezium events carry the row before in this run without --before: --synth-engine's
    (synth_sql._before: each engine's keyless setup sends it), not through a gateway (no before images there)."""
    return bool(v.s.synth and v.s.synth_engine and not gateway(v))


def gateway_snapshot(v, job: int) -> None:
    """With --synth-engine and --synth-producer gateway: every table's snapshot of every source in its gateway's
    staging (GatewayStaging.snapshots), then each gateway's tables read back through gateway_staging (its schema
    files, then each table's newest snapshot): claim gateway-snapshot, rows read = the spec's rows."""
    from lfc_change_source import gateway_staging
    t0 = time.time()
    k = producer(v).snapshots(driver(v), job)
    want = got = 0
    for root, srcs in gateways(v).values():
        found = gateway_staging.schemas(v.wh, root)
        for i in srcs:
            cat, sch = v.synth.sources[i].split(".", 1)
            for t in v.synth.tables:
                if not v.synth.rows.get(t):
                    continue
                st = gateway_staging.Staging(f"s{i}", root, found[(cat, sch, t)])
                want += int(v.synth.rows[t])
                got += int(v.one(f"SELECT count(*) FROM ({st.snapshot_sql()})") or 0)
    v.claim("gateway-snapshot", k > 0 and got == want,
            f"{k} table-source snapshot(s) in the gateways' staging, laid out as a {v.synth.engine} gateway's "
            f"(snapshot/<table id>/{job}/, __sequence, __operation; tokens): {got} of {want} rows read back through "
            f"gateway_staging ({round(time.time() - t0)}s)")


def setup(v) -> None:
    """The sources, as vm's later steps read them: v.dbs at T (every source the same T), the tables, schema.yaml
    and each source's schema-<i>.yaml and counts-<i>.tsv; the schema and change log; the volume and every source's
    snapshot files in it, <table>/<prefix>/ (snapshot-in-volume)."""
    s, n = v.s, v.n
    shape = read_shape(s.synth_shape) if s.synth_shape else {}
    if shape:   # the model's tables sized, copied and padded as the shape says
        v.model_tables = shaped(v.model_tables, shape)
    tables = [{**t, "columns": synth_sql.engine_columns(s.synth_engine.upper(), t["columns"])}   # Oracle's: upper
              for t in canonical(v.model_tables)]
    rows = rows_at(v.model_tables, s.sf)
    if s.synth_rows:   # a real fill's counts (the model's rule doesn't know its parents' caps)
        with open(os.path.expanduser(s.synth_rows)) as f:
            rows.update({t: int(k) for t, k in (x.split("\t") for x in f.read().splitlines() if x.strip())})
    if gateway(v):   # a gateway names a table <database>.<schema>.<table>; its cursor orders its events (as text)
        v.destp = {i: ".".join(source.db_names(s, n, i)) for i in range(1, s.nsrc + 1)}
        v.e, v.seqx, v.replay = replace(v.e, seq="gateway_cursor"), SEQUENCES["gateway_cursor"], 0
        v.LOGQ = f"(SELECT *, {v.seqx} AS _seq, value:ts_ns::BIGINT AS _event_ns FROM {v.log_table})"
    v.synth = spec_of(tables, rows, [v.destp[i] for i in range(1, s.nsrc + 1)], shape, seed=s.synth_seed,
                      creates=s.synth_creates, snapshot_updates=s.synth_snapshot_updates,
                      recent_updates=s.synth_recent_updates)
    v.synth = shaped_spec(v, v.synth)
    v.synth.capture = captures(v, v.synth) if gateway(v) else {}
    if not gateway(v) and s.synth_position != v.e.seq:   # the events' position kind, read back as that kind
        v.e, v.seqx = replace(v.e, seq=s.synth_position), SEQUENCES[s.synth_position]
        v.replay = 0   # a synthetic replay keeps its position (Landing.replay), none re-sent under a new one
        v.LOGQ = f"(SELECT *, {v.seqx} AS _seq, value:ts_ns::BIGINT AS _event_ns FROM {v.log_table})"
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
    if gateway(v):   # the log the gateways' change files land in, and each gateway's staging with its schema files
        land.ensure_log(v.wh, v.log_table)
        for g, (root, srcs) in gateways(v).items():
            v.wh.sql(f"CREATE VOLUME IF NOT EXISTS {v.T}.{root.split('/')[4]} COMMENT 'Synthetic gateway {g}''s "
                     f"staging: schema files and change files of sources {', '.join(str(i + 1) for i in srcs)}'")
        k = producer(v).setup(driver(v))
        ct = len(v.synth.capture)
        v.observe("gateway-capture", f"--synth-capture {s.synth_capture}: {ct} table(s) by change tracking (each key's net "
                                     f"change a round), {len(tables) - ct} by CDC (every change)")
        v.observe("gateway-staging", f"{s.synth_gateways} gateway(s), {k} schema files in their staging: "
                                     + ", ".join(r for r, _ in gateways(v).values())[:300])
        if v.synth.engine:   # the engine's snapshot layout in each staging, read back as a gateway's reader reads it
            gateway_snapshot(v, int(time.time() * 1000))
    else:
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
    """Round n's change events, every table and source, into the events table and from it the change log (--synth-
    producer gateway: each gateway's change files, landed into it; v.written_at[n] when they're written); then the manifests m<n><part>-<i>.json the changes' check reads: each table's events by operation so far."""
    src = driver(v)
    src.round(n, producer(v))
    v.written_at = {**getattr(v, "written_at", {}), n: time.time()}   # the gateways' files written, before landing
    if gateway(v):   # each gateway's new change files into the log, as its reader lands them (COPY INTO), keyed
        staging = producer(v)
        keys = getattr(v, "gateway_keys", None) or {}
        for g, (root, _) in gateways(v).items():
            keys.setdefault(g, staging.keys(src, g))   # from the spec, once a run: no read of its schema files
            land.gateway(v.wh, root, v.log_table, g, keys=keys[g])
        v.gateway_keys = keys
    have = src.so_far(n, None if gateway(v) else landing(v), gateway=gateway(v))
    for i in range(1, v.s.nsrc + 1):
        v.write(f"m{n}{part}-{i}.json", json.dumps({"expect": have.get(i - 1, {}), "probe": "TRUE"}))


def gateway_entry(v, i: int, table: str) -> dict | None:
    """Source i's (1-based) table as its gateway's schema file gives it (synth_sql.gateway_entry), or None: no
    gateway."""
    return synth_sql.gateway_entry(v.synth, table, i - 1) if gateway(v) else None


def expected_sql(v, table: str, upto: int) -> str:
    """The query of table's expected state after round `upto`, every source's rows (_source its prefix)."""
    d = driver(v)
    return synth_sql.expected_sql(d.spec, table, d.events, upto)


def digests(v, spec_of: dict, tables: list, upto: int, checksum) -> dict:
    """{(table, prefix): (rows, digest)} of the expected state after round `upto`, every source (the digest check's
    source side)."""
    return driver(v).digests(spec_of, tables, upto, checksum)
