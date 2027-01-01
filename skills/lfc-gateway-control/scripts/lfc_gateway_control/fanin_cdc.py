"""lfc_gateway_control.fanin_cdc: the fanin_cdc connector type of lfc-fanin (skill lfc-fanin: a fan-in ingestion set up like an integrated
CDC pipeline; it has fanin_dbz_zbus and fanin_crdb_cdf). fanin_cdc: Lakeflow Connect gateways we control, one a
connection (connection_name: a name, a comma list, a list or {name: connection}), each <name>-gw-<suffix>, each with
the same objects in its own task (task; schema objects listed through the connection), landed into
<catalog>.<schema>.cdc_log with keys (lfc-change-source land). Importing this module registers it:

    from lfc_fanin import fanin
    from lfc_gateway_control import fanin_cdc  # noqa: F401  (registers the fanin_cdc connector type)
    p = fanin.create(w, spark, name="orders-fanin", catalog="<catalog>", schema="orders_fanin",
                     ingestion_definition={"connection_name": "lob1_sql,lob2_sql", "connector_type": "fanin_cdc",
                                           "objects": [{"table": {"source_catalog": "orders", "source_schema": "dbo",
                                                                  "source_table": "t1"}}]})
    fanin.land(w, spark, p)
"""
from __future__ import annotations

import json
import time
import uuid

from lfc_change_source import fanin_state as _pub
from lfc_rest import Rest, not_found

from . import gateway_task as g

load, fq = _pub.load, _pub.fq

# the task's protocol version when no gateway has a task yet: what a real ingestion pipeline wrote (2026-11-24)
TASK_VERSION = {"major": 6, "gitHash": "2819f769d8bfef24daffb521ccd79bb870f66b2b"}


def connections(value) -> dict:
    """{gateway suffix: connection} from a name, a comma list, a list or a dict."""
    if isinstance(value, dict):
        return {str(k): v for k, v in value.items()}
    names = [x.strip() for x in (value.split(",") if isinstance(value, str) else value) if x.strip()]
    if not names:
        raise ValueError("connection_name: a connection, a comma list, a list or {name: connection}")
    return {n: n for n in names}


def source_tables(spark, connection: str, objects: list) -> list[tuple]:
    """[(source catalog, schema, table)]: table objects as given, schema objects listed through the connection
    (remote_query: the base tables of that schema, as the source names them)."""
    out = []
    for o in objects:
        if "table" in o:
            t = o["table"]
            out.append((t["source_catalog"], t["source_schema"], t["source_table"]))
        elif "schema" in o:
            s = o["schema"]
            q = (f"SELECT TABLE_NAME AS t FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE = 'BASE TABLE' AND "
                 f"TABLE_SCHEMA = '{s['source_schema'].replace(chr(39), chr(39) * 2)}'")
            rows = spark.sql("SELECT * FROM remote_query(:c, database => :d, query => :q)",
                             args={"c": connection, "d": s["source_catalog"], "q": q}).collect()
            out += [(s["source_catalog"], s["source_schema"], r["t"]) for r in rows]
        else:
            raise ValueError(f"an object needs table or schema: {o}")
    return sorted(set(out))


def named(api, name: str) -> list:
    """The ids of the pipelines named exactly `name`."""
    flt = "name LIKE '" + name.replace("'", "''") + "'"   # the exact name check below handles % and _
    from lfc_change_source import pipeline
    return pipeline.find(api, name)


def gateway(w, name: str, connection: str, catalog: str, schema: str, serverless: bool = True,
            timeout: int = 900, connection_parameters: dict | None = None, staging_schema: str | None = None) -> str:
    """The gateway pipeline named `name` (created if missing, staging in staging_schema, default <schema>_stg), running
    with its staging folder: its id."""
    api = Rest.of(w)
    have = named(api, name)
    if have:
        pid = have[0]
        spec = g.get_spec(w, pid)
        on = spec["gateway_definition"]["connection_name"]
        if on != connection:
            raise ValueError(f"gateway {name} ({pid}) reads {on}, not {connection}: rename the fan-in or the gateway")
        if connection_parameters and spec["gateway_definition"].get("connection_parameters") != connection_parameters:
            spec["gateway_definition"]["connection_parameters"] = dict(connection_parameters)   # e.g. Oracle's CDB service
            g.put_spec(w, pid, spec)
    else:
        stg = staging_schema or f"{schema}_stg"
        from lfc_rest import uc
        uc.ensure_schema(api, catalog, stg)
        pid = g.create_gateway(w, name, connection, catalog, stg, serverless, connection_parameters)
    t0 = time.time()
    while True:   # the staging folder exists once the gateway runs
        try:
            list(api.ls(g.staging_root(api, pid), limit=1))
            return pid
        except Exception as e:
            if not not_found(e):   # only "not there yet" is waited out; any other error is the answer
                raise
            if time.time() - t0 > timeout:
                raise TimeoutError(f"gateway {name} ({pid}): no staging folder after {timeout} s") from None
            time.sleep(15)


def task_tables(w, root: str, tables: list[tuple], applier: str | None = None,
                source_configurations: list | None = None, exact: bool = False) -> dict:
    """The fan-in's own task on this gateway (its applier id from an earlier run; else a new one: never another
    applier's task) with every table in it (add_table skips the ones it has): {applier, tables, written: the
    versioned path, or None when nothing changed}. source_configurations: the task's catalog-level settings, as an
    ingestion pipeline passes its own (PostgreSQL: the slot and publication, producer.pg_slot). exact: the
    task holds these tables only (others it lists are taken out, gateway_task.keep_tables); else tables are only added.
    A table taken out and added back later gets a new snapshot (a new snapshot_timestamp)."""
    ids = g.appliers(w, root)
    mine = applier in ids if applier else False
    task = g.read(w, root, applier) if mine else g.new(applier or str(uuid.uuid4()), TASK_VERSION)
    before = json.dumps(task, sort_keys=True)
    if exact:
        g.keep_tables(task, set(tables))
    for c, s, t in tables:
        g.add_table(task, c, s, t)
    if source_configurations:
        task["create_or_update_extraction_process"]["source_configurations"] = source_configurations
    changed = json.dumps(task, sort_keys=True) != before or not mine
    return {"applier": task["applier_id"], "tables": len(tables), "written": g.write(w, root, task) if changed else None}


def _cdc_create(w, spark, p: dict, d: dict) -> None:
    from lfc_change_source import land as lnd
    lnd.ensure_log(spark, p["log"], cdf=True)
    before = load(spark, p["catalog"], p["schema"], p["name"])
    for suffix, conn in connections(d["connection_name"]).items():
        pid = gateway(w, f"{p['name']}-gw-{suffix}", conn, p["catalog"], p["schema"], d.get("serverless", True))
        tables = source_tables(spark, conn, d.get("objects", []))
        # recorded, else derived from the fan-in and connection: a rerun after a failed one finds the same task
        mine = (before.get(suffix) or {}).get("applier") or str(uuid.uuid5(uuid.NAMESPACE_URL, f"lfc-fanin/{p['name']}/{suffix}"))
        p["parts"][suffix] = {"gateway": pid, "connection": conn, **task_tables(w, g.staging_root(w, pid), tables, mine),
                              # the snapshot tables copied so far: kept, so land() copies only new snapshots
                              "snapshots": (before.get(suffix) or {}).get("snapshots", {})}


def _cdc_land(w, spark, p: dict) -> dict:
    """Each gateway's change files into the log (with keys), and each table's new snapshot into a Delta table of its
    own, <catalog>.<schema>_snap_<gateway>.<source schema>__<table> (lfc-change-source intake.gateway), never the
    log: a snapshot already copied (the same position recorded in parts) isn't copied again; each gateway's copies are
    saved as it finishes."""
    from lfc_change_source import gateway_staging as gs
    from lfc_change_source import intake
    from lfc_change_source import land as lnd
    out = {}
    for suffix, part in p["parts"].items():
        root = g.staging_root(w, part["gateway"])
        try:
            entries = gs.schemas(spark, root)
        except Exception as e:
            if not _pub.not_yet(e):
                raise
            out[suffix] = 0
            continue
        into = f"{_pub.quoted(p['catalog'])}.{_pub.quoted(p['schema'] + '_snap_' + suffix)}"
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {into}")
        snaps, n = part.setdefault("snapshots", {}), 0
        for k, e in entries.items():   # each table's new snapshot, once; a table with none yet waits
            st, dest = gs.Staging(suffix, root, e), ".".join(k)
            try:
                pos = st.snapshot_position(spark).value
                if (snaps.get(dest) or [None, None])[1] == pos:
                    continue
                got = intake.gateway(spark, st, f"{into}.{_pub.quoted(k[1] + '__' + k[2])}")   # two schemas' t1 differ
                snaps[dest], n = [got["table"], pos], n + (got["rows"] or 0)
            except Exception as x:
                if not _pub.not_yet(x):
                    raise
        out[f"{suffix} snapshot rows"] = n
        try:
            out[suffix] = lnd.gateway(spark, root, p["log"], suffix, keys=lnd.gateway_keys(entries))
        except Exception as e:
            if not _pub.not_yet(e):
                raise
            out[suffix] = 0
        _pub.save(spark, p)   # this gateway's snapshot tables, recorded before the next one can fail
    return out


_pub.CONNECTORS["fanin_cdc"] = (_cdc_create, _cdc_land)
_not_yet = _pub.not_yet
