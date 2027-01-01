"""workspace: the workspace's side of the route, whichever host runs Debezium: the snapshot through a UC connection,
FlowThrough's CDC layer over the change log, a silver round, the producer's settings for Debezium in the workspace,
and the cleanup of what one producer made. run_in_ws (Debezium in the workspace) and the test entry points call it.

    snap = workspace.snapshot(api, wh, "postgres", "qbc", "my-conn", catalog, snap_schema, "dbz-pg-x-snapshot",
                              {"orders": ("db", "public", "orders")}, {"orders": ["id"]})
    srcs = {t: workspace.cdc_source(e, log, prefix, t, dests[t], keys.get(t, []), workspace.columns_of(wh, snap["tables"][t]))
            for t in dests}
    got = workspace.silver_step(wh, silver_schema, srcs, to, "postgres", "qbc", log, extra)
"""
from __future__ import annotations

import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SKILLS = os.path.join(HERE, "..", "..", "..")
for dep in ("lfc-rest", "lfc-change-source", "lfc-source-contract", "lfc-routing", "lfc-log-silver"):   # a checkout: the sibling skills' packages, when not installed
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))

from lfc_change_source import SNAPSHOTS, debezium, intake, pipeline  # noqa: E402
from lfc_change_source.cdc_log import CdcLog  # noqa: E402
from lfc_log_silver import dashboard  # noqa: E402
from lfc_log_silver import round as silver_round  # noqa: E402
from lfc_rest import uc  # noqa: E402
from lfc_rest.dashboard import trash as trash_dashboard  # noqa: E402
from lfc_source_contract import federation, jdbc  # noqa: E402

from zerobus_debezium import destination, remote_schema, snaps  # noqa: E402


def destinations(wh, log: str, prefix: str, targets: list) -> dict:
    """{key: its destination in the log} for targets [(key, schema, table)]: a destination is prefix.schema.table,
    matched on its last two parts (case folded)."""
    rows = [r[0] for r in wh.sql(f"SELECT DISTINCT destination FROM {log} WHERE startswith(destination, '{prefix}.')")
            .collect()]
    out = {}
    one = len({sc for _, sc, _ in targets}) == 1   # one schema: its table's name, as before (a MySQL topic's schema is its database)
    for key, schema, table in targets:
        for d in rows:
            parts = d.rsplit(".", 2)
            if len(parts) == 3 and parts[2].lower() == table.lower() and (one or parts[1].lower() == schema.lower()):
                out[key] = d
    return out


def columns_of(wh, table: str) -> dict:
    """{column: Databricks type} of a snapshot table, in its order."""
    return {r[0]: r[1].upper() for r in wh.sql(f"DESCRIBE TABLE {table}").collect()
            if r[0] and not r[0].startswith("#") and not r[0].startswith("_")}


def connection(api, engine: str, how: str, name: str, host: str, port, login: str, password: str,
               database: str = "", service: str | None = None, tls: bool = True, comment: str = "") -> str:
    """The UC connection the snapshot method `how` reads through, made or replaced: qbc, the engine's own type
    (federation); jdbc, TYPE JDBC. Its name."""
    if how == "qbc":
        uc.upsert_connection(api, federation.body(name, engine, host, port, login, password, service=service,
                                                  comment=comment))
    elif how == "jdbc":
        uc.upsert_connection(api, jdbc.connection_body(name, engine, jdbc.url(engine, host, port, database, tls=tls),
                                                       login, password, comment=comment))
    else:
        raise ValueError(f"{engine}: snapshot method {how}: no UC connection for it here")
    return name


def snapshot(api, wh, engine: str, how: str, conn: str, catalog: str, snap_schema: str, pipeline_name: str,
             tables: dict, keys: dict, jdbc_notebook: str = "", change_source_package: str | None = None,
             at_once: int = 1) -> dict:
    """Each table's snapshot by the method `how` (engines.snapshot_method) through the UC connection conn, into
    catalog.snap_schema. tables: {table: (database, schema, source table)}; keys: {table: [columns]}. qbc: one
    query-based pipeline (pipeline_name) for all of them, from scratch; jdbc: one job (jdbc_notebook) reading at_once
    tables at a time; remote_query:
    each table read on the warehouse, typed by its columns through the connection (remote_schema). The method's
    result ("state", "seconds", "error", ...) with "how", "tables" ({table: snapshot table}) and "link"."""
    wh.sql(f"CREATE SCHEMA IF NOT EXISTS {destination.q(catalog, snap_schema)}")
    if how == "remote_query":
        return remote_snapshot(wh, engine, conn, catalog, snap_schema, tables)
    if how == "qbc":
        q = SNAPSHOTS["qbc"]
        names = {t: q.source_names(engine, *src) for t, src in tables.items()}
        n0 = next(iter(names.values()))
        got = q.snapshot(api, pipeline_name, conn, catalog, snap_schema, n0["catalog"], n0["schema"],
                         {names[t]["table"]: keys.get(t, []) for t in tables}, full_refresh=True)
        return {"how": how, **got, "link": f"{api.host}/pipelines/{got['pipeline_id']}",
                "tables": {t: q.snapshot_table(catalog, snap_schema, names[t]["table"]) for t in tables}}
    if how == "jdbc":
        j = SNAPSHOTS["jdbc"]
        src = {t: jdbc.table_name(engine, s[1], s[2]) for t, s in tables.items()}
        got = j.snapshot(api, conn, list(src.values()), catalog, snap_schema, jdbc_notebook, change_source_package,
                         at_once=at_once)
        return {"how": how, **got, "link": got.get("url"),
                "tables": {t: j.snapshot_table(catalog, snap_schema, s) for t, s in src.items()}}
    raise ValueError(f"{engine}: snapshot method {how}: not one the workspace takes")


def pipeline_events(wh, pipeline_id: str, since_hours: int = 6) -> dict:
    """What a Lakeflow Connect pipeline's event log says (event_log(), as the Lakeflow Connect skill's monitoring
    reads it): {"flows": {flow: its last status}, "errors": [the ERROR and WARN messages, newest first]}."""
    rows = wh.sql(f"SELECT timestamp, level, event_type, origin.flow_name, message, details:flow_progress.status "
                  f"FROM event_log('{pipeline_id}') WHERE timestamp > current_timestamp() - INTERVAL {int(since_hours)} "
                  f"HOURS AND (level IN ('ERROR', 'WARN') OR event_type = 'flow_progress') ORDER BY timestamp").collect()
    flows, errors = {}, []
    for r in rows:
        if r[1] in ("ERROR", "WARN"):
            errors.insert(0, f"{r[1]} {r[3] or ''}: {str(r[4])[:300]}")
        elif r[3] and r[5]:
            flows[r[3].rsplit(".", 1)[-1]] = r[5]
    return {"flows": flows, "errors": errors}


def source_name(engine: str, schema: str, table: str) -> str:
    """A source table as its own SQL names it, quoted (MySQL's backticks, the others' double quotes)."""
    if engine == "mysql":
        return f"`{schema}`.`{table}`"
    return '"' + schema.replace('"', '""') + '"."' + table.replace('"', '""') + '"'


def remote_snapshot(wh, engine: str, conn: str, catalog: str, snap_schema: str, tables: dict) -> dict:
    """--snap remote_query: each table's rows read once through conn on the warehouse (intake.remote_query) into
    catalog.snap_schema.`table`, typed by the source's columns (remote_schema.columns, one read a schema); the reads
    in parallel, at most source_cap.cap(conn) at once on that source across every caller. A replay read: no
    position of its own. Its result as snapshot() gives it, with "columns" ({table: columns}) and "rows" ({table:
    count})."""
    import time

    from lfc_change_source import source_cap
    t0 = time.time()
    by_src: dict = {}
    for t, (database, schema, src) in tables.items():
        by_src.setdefault((database, schema), {})[src] = t
    reads, cols = [], {}
    for (database, schema), names in by_src.items():
        got = remote_schema.columns(wh, engine, conn, database, schema, tables=set(names))
        for src, t in names.items():
            if src not in got:
                raise RuntimeError(f"{database}.{schema}.{src}: no columns through {conn}")
            cols[t] = got[src]
            reads.append((t, database, schema, src))

    def read(job):
        t, database, schema, src = job
        return intake.remote_query(wh, conn, database, source_name(engine, schema, src),
                                   destination.q(catalog, snap_schema, t), remote_schema.stored(cols[t]),
                                   option="service_name" if engine == "oracle" else "database")["rows"]
    counts = source_cap.each(conn, reads, read)
    out = {t: destination.q(catalog, snap_schema, t) for t, *_ in reads}
    rows = {t: n for (t, *_), n in zip(reads, counts)}
    return {"how": "remote_query", "state": "COMPLETED", "seconds": round(time.time() - t0, 1), "link": None,
            "tables": out, "columns": cols, "rows": rows}


def cdc_source(e, log: str, prefix: str, table: str, dest: str, keys: list, columns: dict,
               precision: dict | None = None, before: bool = False, seq: str | None = None,
               kinds: dict | None = None) -> CdcLog:
    """FlowThrough's CDC layer for one table: a CdcLog over its destination in the log, typed by columns (names as
    the events carry them); a temporal column decoded by its kind, in Debezium's unit for its digits of fraction
    (precision {column, lower case: digits}, default 6: Debezium sends milliseconds for 0-3, nanoseconds for 7-9);
    before: its events carry the row before each update and delete, so silver keys a keyless table by its whole row;
    seq: the log's order when not the engine's Debezium one (a changefeed's hlc: its events in the same shape);
    kinds: {column: its kind} (remote_schema.column_kinds) where its STRING type doesn't say it: a time of day
    (Debezium's microseconds of the day, a changefeed's text: both HH:mm:ss.SSSSSS), a CHAR (its padding dropped)."""
    given = kinds
    kinds = {c: debezium.kind_of(ty) for c, ty in columns.items() if debezium.kind_of(ty)}
    kinds.update({c: k for c, k in (given or {}).items() if c in columns})
    return CdcLog(prefix, log, table, dest, keys=keys, columns=columns, seq=seq or e.seq, kinds=kinds,
                  precision={c: (precision or {}).get(c.lower(), 6) for c in kinds}, before=before)


def fresh_schema(wh, schema: str) -> None:
    """A silver schema made again, empty: a new snapshot needs a new silver (a rerun would otherwise continue the last
    run's FlowThrough state and tables, built on the old snapshot). schema: quoted."""
    wh.sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    wh.sql(f"CREATE SCHEMA {schema}")


def own_log(wh, silver_schema: str, log: str, prefix: str) -> None:
    """A view `cdc_log` in a producer's silver schema (quoted) over its own events in the shared change log: what the
    FlowThrough dashboard reads there, so it shows this producer's data only. The log's column comments first
    (cdc_log.ensure_comments): the view takes them from the log when it is made."""
    from lfc_change_source.cdc_log import ensure_comments
    try:
        ensure_comments(wh, log)
    except Exception as x:  # noqa: BLE001  a log someone else owns: the view without them
        print(f"cdc_log comments skipped: {type(x).__name__}: {str(x)[:200]}", file=sys.stderr)
    wh.sql(f"CREATE OR REPLACE VIEW {silver_schema}.`cdc_log` COMMENT 'The change log''s events of source {prefix} "
           f"only (destination starting {prefix}.), one row per change event; its columns are the change log''s' AS "
           f"SELECT * FROM {log} WHERE startswith(destination, '{prefix}.')")


def silver_step(wh, schema: str, srcs: dict, to, engine: str, how: str, log: str, extra: dict,
                observe: int = 0, source_columns: dict | None = None, routes: dict | None = None) -> dict:
    """One FlowThrough round over srcs ({table: CdcLog}) up to `to`, with routing's policy for the engine and the
    snapshot method; extra: {table: {"snapshot_table", "position"}}; observe: --observe (snaps.OBSERVE);
    source_columns: {table: the source's columns now}, for a drop its schema shows (silver.drift_statements);
    routes: {table: routing.Route}, the routing round's (routing.from_plan), carried out instead of a plan made here."""
    return silver_round.apply_round(wh, schema, srcs, to, snaps.policy(engine, how, log), extra=extra,
                                    observe_rounds=observe, source_columns=source_columns, routes=routes)["plain"]


def producer_params(engine: str, package: str, catalog: str, schema: str, volume: str, login: dict, db_name: str,
                    scope: str, pw_key: str, zb_client_id: str, slot_name: str, publication: str,
                    max_runtime_sec: int, db_schema: str | None = None, tables: str | None = None,
                    conn_options: str | None = None, log_table: str | None = None) -> dict:
    """The widgets of notebooks/debezium-server-zerobus.py for one producer (no secret: scope/key names). login:
    {"host", "port", "user"}; db_schema, tables and conn_options (JSON: the connector's extra settings, CockroachDB's
    {"diff": true} for before images) and log_table (the change log's table in schema: the Zerobus sink writes it) only when
    given (the notebook's defaults otherwise: cdc_log)."""
    out = {"engine": engine, "package": package, "catalog": catalog, "schema": schema, "volume": volume,
           "db_host": login["host"], "db_port": str(login["port"]), "db_user": login["user"], "db_name": db_name,
           "secret_scope": scope, "secret_key": pw_key, "zb_client_id": zb_client_id,
           "zb_secret_key": "zb-client-secret", "slot_name": slot_name, "publication_name": publication,
           "idle_timeout_sec": "", "max_runtime_sec": str(max_runtime_sec)}
    out.update({k: v for k, v in (("db_schema", db_schema), ("tables", tables), ("conn_options", conn_options),
                                  ("log_table", log_table))
                if v is not None})
    return out


def cleanup(api, catalog: str, me: str, schemas: list, pipelines: list = (), folders: list = (),
            secrets: list = (), connections: list = ()) -> list:
    """Remove what one producer made, each on its own (one missing or failing, the rest still go): the dashboards
    on its schemas (unquoted names), its query-based snapshot pipelines (by name), its Volume folders, its secrets
    ((scope, key)), the UC connections it made, then the schemas. What failed, as text."""
    failed = []
    mine = set(schemas)
    try:
        boards = [d for s, d in dashboard.deployed(api, catalog, me).items() if s in mine]
    except Exception as x:  # noqa: BLE001 -- the rest is still removed
        boards, failed = [], [f"dashboards not looked up: {str(x)[:200]}"]
    steps = [*((f"dashboard {d}", lambda d=d: trash_dashboard(api, d)) for d in boards),
             *((f"pipeline {p}", lambda p=p: [pipeline.delete(api, i) for i in pipeline.find(api, p)]) for p in pipelines),
             *((f"folder {f}", lambda f=f: api.rm_tree(f)) for f in folders),
             *((f"secret {s}/{k}", lambda s=s, k=k: api.post("/api/2.0/secrets/delete", {"scope": s, "key": k}))
               for s, k in secrets),
             *((f"connection {c}", lambda c=c: uc.delete_connection(api, c)) for c in connections),
             *((f"schema {catalog}.{s}", lambda s=s: uc.delete_schema(api, f"{catalog}.{s}")) for s in schemas)]
    from lfc_rest import not_found
    for what, fn in steps:
        try:
            fn()
            print(f"cleanup: {what} removed", file=sys.stderr)
        except Exception as x:  # noqa: BLE001 -- the rest are still removed
            if not_found(x):   # gone already (a rerun, a run that stopped early)
                print(f"cleanup: {what} not there", file=sys.stderr)
            else:
                failed.append(f"{what}: {str(x)[:200]}")
    return failed
