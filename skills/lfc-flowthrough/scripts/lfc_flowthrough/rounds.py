"""lfc_flowthrough.rounds: one FlowThrough deployment's recurring work, the same on the laptop and in its jobs. A deployment
(lfc_flowthrough.apply's record, kept in <silver>._flowthrough_deploy) is gateways of ours, each carrying whole tenants
(<database>.<tenant>, every table of a tenant on one gateway, so one cursor a tenant), landing into one change log:

  land(d)       each gateway's new change files into the change log (GatewayProducer.land)
  snapshots(d)  each (tenant, table) snapshot a gateway staged, copied once into <catalog>.<control>_snap.<tenant>__<table>
                (lfc-change-source intake.gateway), its position kept in <control>._snapshots
  silver(d)     one flowthrough.step over the tables, n:1: one silver table a source table name, every tenant a member
                (_source = <database>.<tenant>), up to each member's newest landed cursor; refused until every
                (tenant, table) has its snapshot

    from lfc_flowthrough import rounds as fr
    fr.run(w, session, deploy, "land")           # or "silver": snapshots then the round

The bulk tier's method (d["method"]: merge_round, merge_changed or view) is every table's silver cell (routing's
silver_chosen); a hot table (d["hot"]) is auto_cdc instead, kept by its AUTO CDC pipeline (continuous, serverless,
lfc-log-silver's pipelines/auto_cdc_from_log.py over the change log): one flow a table name, every tenant's rows in it
(n:1), its snapshot one table of every tenant's copy (<snap>.<table>__all). Each round writes each hot pipeline's
table list; when the list changed, the pipeline is (re)started on it, the changed entries fully refreshed
(lfc-log-silver silver.auto_cdc_refresh); a pipeline stopped with nothing changed is left stopped.

A table's own bulk method (d["methods"], from a table object's flowthrough.method) replaces d["method"] for it; a
(tenant, table) in d["absent"] (a table only some tenants have, flowthrough.mode) is neither captured, copied nor a
member.

d: {"catalog", "control", "silver", "log", "database", "source_type", "history", "tables": [...], "method",
    "methods": {table: method}, "absent": [[tenant, table], ...],
    "gateways": [{"name", "id", "connection", "tenants": [...]}],
    "hot": [{"name", "id", "flows": [...], "tables_json"}]}.
"""
from __future__ import annotations

import json
import time

SEQ_WIDTH = 40   # a cursor's sequence zero-padded to this width orders as a number (decimal) and as itself (hex)


def seq_key(v: str) -> str:
    """A cursor sequence's sort key: '9' before '10'."""
    return str(v).zfill(SEQ_WIDTH)


KIND = "gateway_cursor"   # the gateway's cursor as a position kind (lfc_change_source.contract.Position)


def _q(n: str) -> str:
    return "`" + n.replace("`", "``") + "`"


def _lit(v: str) -> str:
    return "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"


def snap_schema(d: dict) -> str:
    return f"{_q(d['catalog'])}.{_q(d['control'] + '_snap')}"


def state_table(d: dict) -> str:
    return f"{_q(d['catalog'])}.{_q(d['control'])}.`_snapshots`"


def silver_schema(d: dict) -> str:
    return f"{_q(d['catalog'])}.{_q(d['silver'])}"


def member(d: dict, tenant: str) -> str:
    return f"{d['database']}.{tenant}"


def pairs(d: dict, tenants: list) -> list:
    """(tenant, table) for the tenants and the deployment's tables, without the ones d["absent"] lists."""
    absent = {tuple(k) for k in d.get("absent") or []}
    return [(t, x) for t in tenants for x in d["tables"] if (t, x) not in absent]


def producer(w, session, d: dict, g: dict):
    """The gateway as a GatewayProducer (its id known: nothing looked up or made)."""
    from lfc_change_source.producer import Spec

    from lfc_gateway_control.producer import GatewayProducer
    p = GatewayProducer(Spec(g["name"], d["log"], tuple(f"{t}.{x}" for t, x in pairs(d, g["tenants"]))),
                        w, session, g["connection"], d["catalog"], d["control"], d["database"])
    if not g.get("id"):   # an apply that stopped before its gateways were up: nothing here makes one
        raise RuntimeError(f"gateway {g['name']} has no id in the deployment's record: run apply again")
    p.gateway_id = g["id"]
    return p


def land(w, session, d: dict) -> dict:
    """{gateway: rows added} for each gateway's change files not landed before. integrated_cdc: each integrated
    pipeline's next validate-only update started first (none while one runs), so its gateway stages the next round's
    changes while this one lands what the last update staged."""
    out = {}
    for g in d["gateways"]:
        t0, upd = time.time(), None
        if d.get("route") == "integrated_cdc":
            from lfc_rest import Rest

            from lfc_gateway_control import integrated
            upd = integrated.capture(Rest.of(w), g["id"])
        out[g["name"]] = {"rows": producer(w, session, d, g).land(), "s": round(time.time() - t0, 1),
                          **({"update": upd} if d.get("route") == "integrated_cdc" else {})}
    return out


def _entries(w, session, d: dict) -> dict:
    """{(tenant, table): (gateway, entry)}: each gateway's schema files, its own tenants' tables only."""
    from lfc_change_source import gateway_staging as gs

    from lfc_gateway_control import fanin_cdc as fanin
    from lfc_gateway_control import task as g
    out = {}
    for gw in d["gateways"]:
        root = g.staging_root(w, gw["id"])
        try:
            got = gs.schemas(session, root)
        except Exception as e:
            if not fanin._pub.not_yet(e):
                raise
            continue
        mine = set(gw["tenants"])
        for (cat, sch, tbl), e in got.items():
            if cat == d["database"] and sch in mine and tbl in d["tables"]:
                out[(sch, tbl)] = (gw, root, e)
    return out


STATE_COMMENT = ("lfc_flowthrough rounds: each (tenant, table) snapshot a gateway staged and FlowThrough "
                 "copied, one row a copy.")
STATE_COLUMNS = {"tenant": "The source schema (one a tenant).", "tbl": "The source table's name.",
                 "snap_table": "The Delta copy of its snapshot (catalog.schema.table).",
                 "position": "The gateway cursor the snapshot was taken at; its changes are the log's after it.",
                 "at": "When it was copied."}


def _ensure_state(session, d: dict) -> None:
    session.sql(f"CREATE SCHEMA IF NOT EXISTS {snap_schema(d)}").collect()
    cols = ", ".join(f"{c} {'TIMESTAMP' if c == 'at' else 'STRING'} COMMENT {_lit(t)}" for c, t in STATE_COLUMNS.items())
    session.sql(f"CREATE TABLE IF NOT EXISTS {state_table(d)} ({cols}) COMMENT {_lit(STATE_COMMENT)}").collect()


def done(session, d: dict) -> dict:
    """{(tenant, table): (snap_table, position)} copied so far (the newest copy of each)."""
    _ensure_state(session, d)
    rows = session.sql(f"SELECT tenant, tbl, max_by(snap_table, at), max_by(position, at) FROM {state_table(d)} "
                       "GROUP BY 1, 2").collect()
    return {(r[0], r[1]): (r[2], r[3]) for r in rows}


def snapshots(w, session, d: dict, threads: int = 8) -> dict:
    """Each staged snapshot not copied before (or staged again at a new position) copied once: {copied, failed,
    waiting: (tenant, table) with no snapshot staged yet, s}."""
    from concurrent.futures import ThreadPoolExecutor

    from lfc_change_source import gateway_staging as gs
    from lfc_change_source import intake
    t0 = time.time()
    have, ent = done(session, d), _entries(w, session, d)
    want = [k for gw in d["gateways"] for k in pairs(d, gw["tenants"])]

    def one(k):
        gw, root, e = ent[k]
        st = gs.Staging(gw["name"], root, e)
        try:
            pos = st.snapshot_position(session).value
            if have.get(k, (None, None))[1] == pos:
                return k, None, None
            got = intake.gateway(session, st, f"{snap_schema(d)}.{_q(k[0] + '__' + k[1])}")
            return k, (got["table"], pos), None
        except Exception as x:  # noqa: BLE001  not staged yet (no data file, no position), or a real error: reported
            return k, None, str(x)[:200]

    copied, failed = [], []
    with ThreadPoolExecutor(threads) as ex:
        for k, r, err in ex.map(one, [k for k in want if k in ent]):
            if r:
                copied.append((k, r))
            elif err:
                failed.append((k, err))
    if copied:
        vals = ", ".join(f"({_lit(k[0])}, {_lit(k[1])}, {_lit(r[0])}, {_lit(r[1])}, current_timestamp())"
                         for k, r in copied)
        session.sql(f"INSERT INTO {state_table(d)} VALUES {vals}").collect()
    return {"copied": len(copied), "failed": len(failed), "first_failures": failed[:3],
            "waiting": [k for k in want if k not in ent][:5], "waiting_count": sum(k not in ent for k in want),
            "s": round(time.time() - t0, 1)}


def hot_tables(d: dict) -> set:
    return {x for h in d.get("hot") or [] for x in h["flows"]}


def chosen(d: dict) -> dict:
    """{table: silver cell}: the table's own bulk method (d["methods"]), else the bulk method for every table (none:
    routing's own); auto_cdc for a hot one."""
    hot, m, own = hot_tables(d), d.get("method"), d.get("methods") or {}
    return {x: "auto_cdc" if x in hot else own.get(x, m) for x in d["tables"] if x in hot or own.get(x, m)}


def group_snapshot(session, d: dict, x: str, copies: dict) -> str:
    """One table of every tenant's snapshot copy of x (copies: {member: copy}), with _source: an AUTO CDC n:1
    flow streams one snapshot table a group (lfc-log-silver silver._one_snapshot). Made once."""
    from lfc_change_source.group_log import SOURCE
    name = f"{snap_schema(d)}.{_q(x + '__all')}"
    parts = " UNION ALL ".join(f"SELECT {_lit(m)} AS {_q(SOURCE)}, * FROM {c}" for m, c in sorted(copies.items()))
    about = f"lfc_flowthrough rounds: the snapshot copies of {x}, every tenant, for its AUTO CDC flow"
    session.sql(f"CREATE TABLE IF NOT EXISTS {name} COMMENT {_lit(about)} AS {parts}").collect()
    return name


HOT_TABLE = "_hot"


def _hot_state(session, d: dict) -> dict:
    t = f"{_q(d['catalog'])}.{_q(d['control'])}.{_q(HOT_TABLE)}"
    session.sql(f"CREATE TABLE IF NOT EXISTS {t} (name STRING COMMENT 'The hot pipeline.', lists STRING COMMENT "
                "'The table list its update started on (silver.auto_cdc_tables entries, JSON).', at TIMESTAMP "
                "COMMENT 'When it was written.') COMMENT 'lfc_flowthrough rounds: the table list of each hot "
                "AUTO CDC pipeline, so a round restarts it only when the list changed.'").collect()
    rows = session.sql(f"SELECT name, max_by(lists, at) FROM {t} GROUP BY 1").collect()
    return {r[0]: json.loads(r[1]) for r in rows}


def hot_sync(w, session, d: dict, lists: list) -> dict:
    """Each hot pipeline on its tables' entries (lists: auto_cdc_tables', flattened): written, then (re)started
    when they changed: {pipeline: {flows, started, refresh}}."""
    from lfc_change_source import jobs, pipeline
    from lfc_log_silver import silver as sv
    from lfc_rest import Rest
    api, old, out = Rest.of(w), _hot_state(session, d), {}
    for h in d.get("hot") or []:
        mine = [x for x in lists if x["target"] in h["flows"]]
        was = old.get(h["name"])
        if was == mine:
            out[h["name"]] = {"flows": len(mine), "started": False}
            continue
        jobs.upload_file(api, h["tables_json"], json.dumps(mine).encode())
        refresh = sv.auto_cdc_refresh([was], [mine]) if was else []
        spec = pipeline.spec(api, h["id"])
        if not spec.get("continuous"):   # made triggered by apply (no list yet): continuous from its first list on
            pipeline.edit(api, h["id"], {**spec, "continuous": True})
        u = pipeline.newest_update(api, h["id"])
        if u and pipeline.get_update(api, h["id"], u).get("state") in ACTIVE:
            pipeline.stop(api, h["id"])
            api.poll_until(lambda pid=h["id"]: pipeline.get(api, pid), lambda p: p.get("state") in ("IDLE", "FAILED"),
                           every=10, timeout=900)
        pipeline.start_update(api, h["id"], refresh=[r.lower() for r in refresh] or None)
        t = f"{_q(d['catalog'])}.{_q(d['control'])}.{_q(HOT_TABLE)}"
        session.sql(f"INSERT INTO {t} VALUES ({_lit(h['name'])}, {_lit(json.dumps(mine))}, current_timestamp())").collect()
        out[h["name"]] = {"flows": len(mine), "started": True, "refresh": refresh}
    return out


ACTIVE = ("QUEUED", "CREATED", "WAITING_FOR_RESOURCES", "INITIALIZING", "RESETTING", "SETTING_UP_TABLES", "RUNNING",
          "STOPPING")   # an update's states before it ends


def newest(session, d: dict) -> dict:
    """{member: Position}: each member's newest landed cursor (resolved marks and snapshots aside)."""
    from lfc_change_source.contract import Position
    rows = session.sql(f"SELECT concat(split_part(destination, '.', 1), '.', split_part(destination, '.', 2)) AS m, "
                       f"max_by(value:cursor.sequence::STRING, lpad(value:cursor.sequence::STRING, {SEQ_WIDTH}, '0')) "
                       f"FROM {d['log']} WHERE operation <> 'snapshot' "
                       "GROUP BY 1").collect()
    return {r[0]: Position(KIND, r[1]) for r in rows if r[1] is not None}


def silver(w, session, d: dict) -> dict:
    """One FlowThrough round (snapshots copied first): {silver_s, routes, moves, missing}."""
    from lfc_change_source import gateway_log
    from lfc_change_source.contract import Position
    from lfc_change_source.group_log import GroupLog
    from lfc_log_silver import flowthrough
    from zerobus_debezium import snaps as zsnaps
    snap = snapshots(w, session, d)
    have, ent = done(session, d), _entries(w, session, d)
    want = [k for gw in d["gateways"] for k in pairs(d, gw["tenants"])]
    missing = [k for k in want if k not in have or k not in ent]
    if missing:
        return {"snapshots": snap, "silver": None, "missing": len(missing), "first_missing": missing[:5],
                "why": "a (tenant, table) has no snapshot copied yet: the round waits for every one"}
    srcs, extra, hot = {}, {}, hot_tables(d)
    absent = {tuple(k) for k in d.get("absent") or []}
    for x in d["tables"]:
        members, ex = {}, {"snapshot_table": {}, "position": {}}
        for gw in d["gateways"]:
            for t in gw["tenants"]:
                if (t, x) in absent:
                    continue
                m = member(d, t)
                members[m] = gateway_log.from_gateway(m, d["log"], ent[(t, x)][2], f"{d['database']}.{t}.{x}")
                ex["snapshot_table"][m], ex["position"][m] = have[(t, x)][0], Position(KIND, have[(t, x)][1])
        if x in hot:   # its AUTO CDC flow streams one snapshot table, every tenant's rows
            one = group_snapshot(session, d, x, ex["snapshot_table"])
            ex["snapshot_table"] = {m: one for m in ex["snapshot_table"]}
        srcs[x], extra[x] = GroupLog.of(members), ex
    to = newest(session, d)
    for x in extra.values():   # a member with nothing landed since its snapshot: up to the snapshot's position
        for m, p in x["position"].items():
            if m not in to or seq_key(to[m].value) < seq_key(p.value):
                to[m] = p
    session.sql(f"CREATE SCHEMA IF NOT EXISTS {silver_schema(d)}").collect()
    pol = zsnaps.policy(d.get("source_type", "sqlserver"), "files", d["log"],
                        history="all" if d.get("history") else (), silver_chosen=chosen(d))
    t0 = time.time()
    ran = flowthrough.step(session, silver_schema(d), srcs, to, pol, extra=extra)
    out = {"snapshots": snap, "silver_s": round(time.time() - t0, 1), "routes": ran.get("routes"),
           "moves": len(ran.get("moves") or []), "missing": 0}
    if d.get("hot"):
        out["hot"] = hot_sync(w, session, d, [x for part in ran.get("auto_cdc") or [] for x in part])
    return out


DBZ_TYPE = {"sqlserver": "SQLSERVER", "postgresql": "POSTGRESQL", "mysql": "MYSQL", "oracle": "ORACLE", "db2": "DB2",
            "cockroachdb": "COCKROACHDB"}   # the config's source.type as lfc_fanin's source_type


def dbz_silver(w, session, d: dict) -> dict:
    """debezium_zerobus: one FlowThrough round over the log Debezium writes (lfc-fanin fanin_dbz_zbus: its sources
    from the Volume's _sources.yaml, silver by table group, n:1), the fan-in made the first time (idempotent). The
    deployment's history and bulk method are the fan-in's history and silver_method, as on the gateway route."""
    from lfc_fanin import fanin as pub
    t0 = time.time()
    spec = {"connector_type": "fanin_dbz_zbus", "source_type": DBZ_TYPE[d.get("source_type", "sqlserver")],
            "change_log": d["log"].replace("`", ""), "snapshot_volume": d["volume"],
            "history": bool(d.get("history", True))}
    if d.get("method"):
        spec["silver_method"] = d["method"]
    p = pub.create(w, session, d["control"], d["catalog"], d["silver"], spec)
    got = pub.land(w, session, p)
    return {"silver_s": round(time.time() - t0, 1), "landed": got}


def run(w, session, d: dict, what: str) -> dict:
    if d.get("route", "gateway") == "debezium_zerobus":
        if what != "silver":
            raise ValueError(f"debezium_zerobus: Debezium lands its own changes and snapshots; what is silver, not {what!r}")
        return dbz_silver(w, session, d)
    if what == "land":
        return {"land": land(w, session, d)}
    if what == "silver":
        return silver(w, session, d)
    if what == "snapshots":
        return snapshots(w, session, d)
    raise ValueError(f"what: land, snapshots or silver, not {what!r}")


def job_main(argv=None) -> int:
    """A deployment's job task (spark_python_task): --what land|silver --deploy <catalog.schema._flowthrough_deploy>
    --src <the uploaded folder>: the folder's packages put on sys.path, the deployment read, its work done, one JSON
    line printed."""
    import argparse
    import os
    import sys
    ap = argparse.ArgumentParser(prog="flowthrough_job")
    ap.add_argument("--what", required=True, choices=("land", "snapshots", "silver"))
    ap.add_argument("--deploy", required=True)
    ap.add_argument("--src", required=True)
    a = ap.parse_args(argv)
    for sub in sorted(os.listdir(os.path.join(a.src, "skills"))):
        sys.path.insert(0, os.path.join(a.src, "skills", sub))
    sys.path.insert(0, a.src)
    from databricks.sdk import WorkspaceClient
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    row = spark.sql(f"SELECT detail FROM {a.deploy} WHERE kind = 'deploy' ORDER BY at DESC LIMIT 1").collect()
    if not row:
        raise SystemExit(f"{a.deploy}: no deploy row")
    d = json.loads(row[0][0])["deploy"]
    out = run(WorkspaceClient(), spark, d, a.what)
    print(json.dumps(out, default=str), flush=True)
    return 0
