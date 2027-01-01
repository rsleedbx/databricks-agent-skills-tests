"""snapshot_tables: the snapshot each source table is read from: the method the plan gives it, its contract (the
snapshot tables and their positions) and the _sources.yaml a reader of the run's log needs."""

from __future__ import annotations

import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..")
SKILLS = os.path.join(SCRIPTS, "..", "..")
for dep in ("lfc-rest", "lfc-change-source"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))   # a checkout: the sibling skills' packages

from lfc_change_source import pipeline  # noqa: E402
from lfc_change_source.cdc_log import position_of  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_change_source.synth_sql import gateway_cursor  # noqa: E402
from lfc_rest import uc  # noqa: E402
from zerobus_debezium import control, destination, harness_run, routing_policy, snaps  # noqa: E402

def sources_yaml(v: harness_run.Vm) -> str:
    """_sources.yaml, what a reader of the run's log and snapshots needs (lfc_fanin.dbz_sources): each source's
    destination prefix, T, database, snapshot schema, how silver reads its log (replays_ns, before) and how its
    snapshot was taken (snapshot_method, the snapshot registry's name)."""
    from zerobus_debezium import sources_file
    s, n = v.s, v.n
    return sources_file.text(
        [{"prefix": v.destp[db.i], "t_ns": db.t_ns, "database": db.database,
          "snapshot_table": f"{s.catalog}.{n.shared_snapshot_schema() if s.shared_snapshot else n.snapshot_schema(db.i)}",
          "snapshot_shared": s.shared_snapshot, "replays_ns": v.replay, "before": s.before,
          "snapshot_method": snaps.SNAP_METHOD.get(s.snap, s.snap)} for db in v.dbs],
        s.nsrc > 1, f"zerobus_debezium.vm run {n.epoch}")


def contract(v: harness_run.Vm, rq: bool) -> None:
    """The connection, each source's schema through it (Informix: the model), then the snapshot contract: a Delta
    table a source table in <schema>_snap<i>, from the volume's files, or (rq) read once through the connection's
    remote_query."""
    from zerobus_debezium import sources_file
    v.upload(f"{v.vol}/{sources_file.SOURCES}", sources_yaml(v).encode())
    harness_run.sources_of(v).schema(v)   # schema-in-volume
    snapshot_contract(v, rq)


def snapshot_contract(v: harness_run.Vm, rq: bool) -> None:
    """A Delta table a source table in <schema>_snap<i> (snapshot-intake.py): snapshot-contract."""
    s, n = v.s, v.n
    # the snapshot contract: every source's files copied once into <schema>_snap<i>, typed by its schema (rq: each
    # table read through the connection instead)
    t0, args = time.time(), []
    planned = s.snap in routing_policy.PLANNED_SNAPS and v.conn   # the plan reads each table (--mode table): no db.schema to name
    if s.shared_snapshot:   # one table a source table for every source
        sch = n.shared_snapshot_schema()
        v.wh.sql(f"CREATE SCHEMA IF NOT EXISTS {destination.q(s.catalog, sch)} COMMENT 'Snapshot of every source, a "
                 f"table each, by _source (zerobus_debezium.vm run {n.epoch})'")
        v.snap_schemas.append(sch)
        args += ["--shared", f"{s.catalog}.{sch}"]
    for db in v.dbs:
        sch = n.snapshot_schema(db.i)
        if not s.shared_snapshot:
            v.wh.sql(f"CREATE SCHEMA IF NOT EXISTS {destination.q(s.catalog, sch)} COMMENT 'Snapshot of source "
                     f"{db.i} (zerobus_debezium.vm run {n.epoch})'")
            v.snap_schemas.append(sch)
        args += ["--source", f"{v.destp[db.i]}={s.catalog}.{sch}={v.file(f'schema-{db.i}.yaml')}"]
        if rq and s.snap == "remote_query" and not planned:   # Oracle's database: the PDB (remote_query's service_name)
            args[-1] += f"={harness_run.PDB if s.engine == 'oracle' else db.database}.{db.schema}"
    if planned:   # one decider: the plan (made now when none is yet) says each table's method
        if v.plan_now is None:
            v.plan_now = routing_policy.decide(v)
        plan_snapshots(v)
    how = (("--mode", "table") if planned else
           ("--mode", "remote_query", "--connection", v.conn,
            *(("--quote", "backtick") if s.engine == "mysql" else ()),
            *(("--db-option", "service_name") if s.engine == "oracle" else ())) if s.snap == "remote_query" else
           ("--mode", "files", "--volume", v.vol, "--format", "csv", "--csv", harness_run.CSV,
            *(("--binhex",) if s.engine in harness_run.EXPORT_PY else ())) if s.engine in harness_run.CSV_FILES and harness_run.sources_of(v).on_vm else
           ("--mode", "files", "--volume", getattr(v, "snap_root", v.vol), "--format", "parquet", "--csv", "{}"))
    p = v.py("snapshot-intake.py", "--profile", s.profile, "--warehouse", v.wh.id, *how, *args,
             "--out", v.file("_snapshot.tsv"), check=False)
    if p.returncode:
        v.claim("snapshot-contract", False, p.stderr.strip()[-300:])
        raise harness_run.Stop("snapshot-contract", 1)
    v.upload(f"{v.vol}/_snapshot.tsv", open(v.file("_snapshot.tsv"), "rb").read())
    rows = [x.split("\t") for x in v.read("_snapshot.tsv").splitlines() if x.strip()]
    hows = {}
    for x in p.stdout.splitlines():
        h = json.loads(x).get("how")
        hows[h] = hows.get(h, 0) + 1
    where = f"{len({r[4] for r in rows if len(r) > 4})} Delta tables shared in {n.shared_snapshot_schema()}, " \
        f"{len(rows)} table-source pairs" if s.shared_snapshot else f"{len(rows)} Delta tables in {n.schema}_snap<i>"
    v.claim("snapshot-contract", True, f"{where} ("
                                       f"{', '.join(f'{k} {h}' for h, k in hows.items())}), "
                                       f"{sum(int(r[3]) for r in rows)} rows, in {int(time.time() - t0)}s: silver "
                                       f"reads tables only")
    if how[1] in ("files", "remote_query"):   # the Runs page: each source's snapshot, its rows, bytes and seconds
        try:   # ("table": the planned methods' own, recorded by plan_snapshots)
            results = [json.loads(x) for x in p.stdout.splitlines() if x.strip()]
            labels = {v.destp[db.i]: harness_run.source_label(v, db.i) for db in v.dbs}
            control.snapshot_records(v.wh, v.T, control.intake_runs(
                results, {r[4]: r[0] for r in rows if len(r) > 4}, labels, "volume" if how[1] == "files" else how[1]))
        except Exception as x:  # noqa: BLE001 -- a record, never the run's end
            v.log(f"snapshot_runs: {str(x)[:200]}")


def jdbc_connection(v: harness_run.Vm) -> str:
    """--snap jdbc's TYPE JDBC connection (snaps.apart: beside the run's own, whose type is fixed), on master: each
    table named database.schema.table, so one connection reads every source. --ag: a read-only session on the
    secondary. Its name; deleted at the end."""
    from lfc_source_contract import jdbc
    s = v.s
    name = snaps.apart(v.n.connection, "jdbc", "-")
    url = jdbc.url(s.engine, s.vm_ip, s.src_port, "master" if s.engine == "sqlserver" else v.dbs[0].database)
    if s.ag:
        url += ";applicationIntent=ReadOnly"
    user = "root" if s.engine == "mysql" else harness_run.LOGIN[s.engine][0]
    uc.create_connection(v.api, jdbc.connection_body(name, s.engine, url, user, v.go(f"cat {v.rd}/src.pw").strip(),
                                                     comment=f"zerobus_debezium.vm run {v.n.epoch}: jdbc snapshot"))
    v.link(f"connection {name}", f"{v.api.host}/explore/connections/{name}")
    return name


def planned_method(v: harness_run.Vm, t: str) -> str:
    """Table t's snapshot method in the plan in force (its group's route; the plan keys groups by the lower-case
    name), else the run's --snap."""
    route = ((v.plan_now or {}).get("tables", {}).get(t.lower()) or {}).get("route") or {}
    return route.get("snapshot_by") or snaps.SNAP_METHOD.get(v.s.snap, v.s.snap)


def plan_snapshots(v: harness_run.Vm) -> None:
    """Every source's snapshot, each table by the plan's method (planned_method: small ones remote_query, big ones the
    run's qbc or jdbc), through workspace.snapshot (the routes' own): a query-based pipeline a source for its qbc
    tables (lfc_change_source.qbc), a jdbc job a source for its jdbc ones (on the TYPE JDBC connection,
    jdbc_connection), each remote_query table read on the warehouse; into <schema>_snap<i> after round 1 (a replay
    read; SNAPSHOT_AT_ONCE sources at once; their remote_query reads at most source_cap.cap(v.conn) at once, a
    jdbc job each its share of that cap), each recorded in snapshot_runs (the Runs page). A method that doesn't
    complete stops the run:
    snapshot-contract (a failed pipeline found by name first, so cleanup deletes it)."""
    from lfc_change_source import qbc

    from zerobus_debezium import workspace
    s = v.s
    by: dict = {}
    for t in v.tables:
        by.setdefault(planned_method(v, t), []).append(t)
    jconn = jdbc_connection(v) if "jdbc" in by else None   # once, before the sources at once
    from lfc_change_source import source_cap
    jobs_at_once = min(SNAPSHOT_AT_ONCE, len(v.dbs)) or 1

    def one_source(db):
        database = harness_run.PDB if s.engine == "oracle" else db.database   # Oracle's: the PDB (the connection's service_name)
        keys = qbc.keys_from_tsv(v.file(f"schema-{db.i}.tsv"))
        for how, group in sorted(by.items()):
            conn = v.conn
            src = {t: (database, db.schema, t) for t in group}
            if how == "jdbc":
                conn = jconn
                if s.engine == "sqlserver":   # the connection is on master: each table database.schema.table
                    src = {t: (database, f"{db.database}.{db.schema}", t) for t in group}
            name = v.n.snapshot_pipeline(db.i)
            try:
                got = workspace.snapshot(v.api, v.wh, s.engine, how, conn, s.catalog, v.n.snapshot_schema(db.i), name,
                                         src, {t: keys.get(t, []) for t in group},
                                         s.jdbc_notebook or f"/Users/{v.me}/jdbc_snapshot", s.change_source_package,
                                         at_once=source_cap.share(v.conn, jobs_at_once) if how == "jdbc" else 1)
            except Exception as x:  # noqa: BLE001 -- the method's create or run: the claim says which
                if how == "qbc":
                    try:   # made before its run failed: found by name, so cleanup deletes it
                        v.qbc += [p for p in pipeline.find(v.api, name) if p not in v.qbc]
                    except Exception as y:  # noqa: BLE001 -- said; the stop goes on (--cleanup <epoch> finds it)
                        v.log(f"the query-based pipeline {name}: not found after its failure: {str(y)[:200]}")
                v.claim("snapshot-contract", False, f"{db.database}.{db.schema}: {how} snapshot of {len(group)} "
                                                    f"table(s): {str(x)[:300]}")
                raise harness_run.Stop("snapshot-contract", 1) from None
            if got.get("pipeline_id") and got["pipeline_id"] not in v.qbc:
                v.qbc.append(got["pipeline_id"])
            if got.get("link"):
                v.link(f"{how} snapshot of {db.database}.{db.schema}", got["link"])
            if got.get("state") != "COMPLETED":
                v.claim("snapshot-contract", False, f"{db.database}.{db.schema}: {how} snapshot {got.get('state')} "
                                                    f"after {got.get('seconds')}s: {str(got.get('error'))[:300]}")
                raise harness_run.Stop("snapshot-contract", 1)
            try:   # the Runs page
                control.snapshot_runs(v.wh, v.T, harness_run.source_label(v, db.i), how, got, {})
            except Exception as x:  # noqa: BLE001 -- a record, never the run's end
                v.log(f"snapshot_runs: {str(x)[:200]}")
            v.log(f"{how} snapshot of {db.database}.{db.schema}: {len(group)} table(s) {got['state']} in "
                  f"{got.get('seconds')}s")
    harness_run.on_sources(v, one_source, SNAPSHOT_AT_ONCE)   # the first failure (its claim made) raised once all have ended


SNAPSHOT_AT_ONCE = 8   # the sources' snapshots at once (each its own pipeline or job, or reads on the warehouse)


def t_position(v: harness_run.Vm, i: int) -> str:
    """Source i's T as its log's position: the snapshot's, and where its log starts. SINK=kafka's YugabyteDB: 0 (the
    slot's LSN order has no T in it: T is the slot's hybrid time, the snapshot's read time; every event comes after
    the slot, so each replays over the snapshot, each key's last winning)."""
    if v.s.engine == "yugabytedb" and v.e.seq == "lsn":
        return position_of("lsn", 0)
    if v.e.seq == "gateway_cursor":   # a gateway's: its cursor's text at T, in --synth-engine's grammar
        return gateway_cursor(v.dbs[i - 1].t_ns, v.s.synth_engine.upper(), v.s.synth_capture)
    return position_of(v.e.seq, v.dbs[i - 1].t_ns)


def snapshots(v: harness_run.Vm, i: int) -> dict:
    """{table: {snapshot_table, position}}: intake's Delta table of source i's rows as of T (_snapshot.tsv: those with
    rows), at T; a table without one is built from the log alone."""
    rows = [r.split("\t") for r in v.read("_snapshot.tsv").splitlines() if r.split("\t")[1:2] == [v.destp[i]]]
    sch = destination.q(v.s.catalog, v.n.snapshot_schema(i))
    have = {r[0]: r[4] if len(r) > 4 and r[4] else f"{sch}.`{r[0]}`" for r in rows}   # its table, else the source's
    return {t["name"]: {"snapshot_table": have.get(t["name"]),
                        "position": Position(v.e.seq, t_position(v, i))}
            for t in harness_run.schema_tables(v)}
