"""lfc_flowthrough.rounds: one FlowThrough deployment's recurring work, the same on the laptop and in its jobs. A deployment
(lfc_flowthrough.deploy's record, kept in <silver>._flowthrough_deploy) is gateways of ours, each carrying whole tenants
(<database>.<tenant>, every table of a tenant on one gateway, so one cursor a tenant), landing into one change log:

  land(d)       each gateway's new change files into the change log (GatewayProducer.land)
  snapshots(d)  each (tenant, table) snapshot a gateway staged, copied once into <catalog>.<control>_snap.<tenant>__<table>
                (lfc-change-source intake.gateway), its position kept in <control>._snapshots
  silver(d)     one flowthrough.step over the tables, n:1: one silver table a source table name, every tenant a member
                (_source = <database>.<tenant>), up to each member's newest landed cursor; refused until every
                (tenant, table) has its snapshot

    from lfc_flowthrough import job
    job.run(w, session, deploy, "land")           # or "silver": snapshots then the round

The bulk tier's method (d["method"]: merge_round, merge_changed or view) is every table's silver cell (routing's
silver_chosen); a hot table (d["hot"]) is auto_cdc instead, kept by its AUTO CDC pipeline (lfc_flowthrough.hot: continuous, serverless,
lfc-log-silver's pipelines/auto_cdc_from_log.py over the change log): one flow a table name, every tenant's rows in it
(n:1), its snapshot one table of every tenant's copy (<snap>.<table>__all). Each round writes each hot pipeline's
table list; when the list changed, the pipeline is (re)started on it, the changed entries fully refreshed
(lfc-log-silver silver.auto_cdc_refresh); a pipeline stopped with nothing changed is left stopped.

A table's own bulk method (d["methods"], from a table object's flowthrough.method) replaces d["method"] for it; a
(tenant, table) in d["absent"] (a table only some tenants have, flowthrough.mode) is neither captured, copied nor a
member.

d: {"catalog", "control", "silver", "log", "database", "source_type", "history", "tables": [...], "method",
    "methods": {table: method}, "absent": [[tenant, table], ...],
    "tenants": [{"tenant", "label", "database", "connection"}],
    "gateways": [{"name", "id", "connection", "tenants": [...]}],
    "hot": [{"name", "id", "flows": [...], "tables_json"}]}.
"""
from __future__ import annotations

import json
import threading
import time

from .applier import apply_round, group_snapshot, round_bound, seq_key, _q, _lit, snap_schema, silver_schema, chosen  # noqa: F401
from .applier import SEQ_WIDTH
from .hot import hot_sync, hot_tables, roots_of



KIND = "gateway_cursor"   # the gateway's cursor as a position kind (lfc_change_source.contract.Position)


def state_table(d: dict) -> str:
    return f"{_q(d['catalog'])}.{_q(d['control'])}.`_snapshots`"


def member(d: dict, tenant: str) -> str:
    return f"{d['database']}.{tenant}"


def landing_view(d: dict, name: str | None = None) -> dict:
    """d as one landing of a record with more than one sees it: its route, change log, source database, tenants, gateways
    and Debezium Volume (the rest of the record as is). name None: the config's own landing (the record's first). A record
    with one landing (no "landings" key, deploy.record_of) is d itself."""
    lands = d.get("landings") or []
    if len(lands) < 2:
        return d
    L = next(x for x in lands if x["name"] == name) if name is not None else lands[0]
    from lfc_log_silver.flowthrough_plan import DBZ_VOLUME   # the Volume its Debezium Server writes (flowthrough_plan)
    vol = f"/Volumes/{d['catalog']}/{d['control']}/{DBZ_VOLUME}" + ("" if L["name"] == lands[0]["name"] else f"_{L['name']}")
    mine = set(L["gateways"])
    return {**d, "landing": L["name"], "route": L["route"], "log": L["log"], "database": L["database"],
            "tenants": L["tenants"], "gateways": [g for g in d["gateways"] if g["name"] in mine], "volume": vol}


def landing_tenants(L: dict) -> list:
    """A landing's tenants as [{"tenant", "label", "database", "connection"}]: the record's dicts (landings[].tenants),
    or a bare name given the landing's database and connection."""
    out = []
    for t in L["tenants"]:
        if isinstance(t, dict):
            out.append({"tenant": t["tenant"], "label": t.get("label") or f"{L['database']}.{t['tenant']}",
                        "database": t.get("database") or L["database"], "connection": t.get("connection") or L["connection"]})
        else:
            out.append({"tenant": t, "label": f"{L['database']}.{t}", "database": L["database"], "connection": L["connection"]})
    return out


def tenant_names(L: dict) -> list:
    """The names of a landing's tenants (landing_tenants, name only)."""
    return [r["tenant"] for r in landing_tenants(L)]


def tenants_of(d: dict) -> list:
    """[{"tenant", "label", "database", "connection"}]: each of the deployment's tenants (a source schema) with the
    connection it's read through, in the record's order. Every route's record has "tenants" (apply's record_of, from
    the plan's connection groups); a record from before that has only its gateways, so its tenants come from them.
    A record with landings (tenants on different routes): every landing's tenants, the config's own landing first."""
    if d.get("landings") and "landing" not in d:   # a landing's view ("landing" set) has its own tenants only
        return [row for L in d["landings"] for row in landing_tenants(L)]
    if d.get("tenants") is not None:
        return d["tenants"]
    return [{"tenant": t, "label": member(d, t), "database": d["database"], "connection": g["connection"]}
            for g in d.get("gateways") or [] for t in g["tenants"]]


def is_mixed(d: dict) -> bool:
    """A deployment whose tenants land through more than one landing (the record's "landings", more than one)."""
    return len(d.get("landings") or []) > 1


def landings_of(d: dict) -> list:
    """The record's landings, the config's own first. One landing (no "landings" key): the record's own route, log,
    silver, gateways and tenants as one landing, so a one-landing deployment reads as it always has."""
    if d.get("landings"):
        return d["landings"]
    return [{"name": d.get("route", "gateway"), "route": d.get("route", "gateway"), "connection": None, "capture": None,
             "tenants": [t["tenant"] for t in tenants_of(d)], "database": d.get("database"), "log": d.get("log"),
             "silver": d.get("silver"), "debezium": None, "gateways": [g["name"] for g in d.get("gateways") or []]}]


def landing_of(d: dict, tenant: str) -> dict:
    """The landing a tenant lands through (the only one, for a one-landing record)."""
    landings = landings_of(d)
    return next((L for L in landings if tenant in tenant_names(L)), landings[0])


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

            from lfc_gateway_control import integrated_gateway
            upd = integrated_gateway.capture(Rest.of(w), g["id"])
        out[g["name"]] = {"rows": producer(w, session, d, g).land(), "s": round(time.time() - t0, 1),
                          **({"update": upd} if d.get("route") == "integrated_cdc" else {})}
    return out


def _entries(w, session, d: dict) -> dict:
    """{(tenant, table): (gateway, root, entry)}: each gateway's schema files, its own tenants' tables only (its
    staging root asked once a process: a gateway's staging doesn't move)."""
    from lfc_change_source import gateway_staging as gs

    from lfc_gateway_control import fanin_cdc as fanin
    out = {}
    for gw in d["gateways"]:
        root = _root(w, gw["id"])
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


_ROOTS: dict = {}


def _root(w, gateway_id: str) -> str:
    from lfc_gateway_control import gateway_task as g
    if gateway_id not in _ROOTS:
        _ROOTS[gateway_id] = g.staging_root(w, gateway_id)
    return _ROOTS[gateway_id]


STATE_COMMENT = ("lfc_flowthrough rounds: each (tenant, table) snapshot a gateway staged and FlowThrough "
                 "copied, one row a copy.")
STATE_COLUMNS = {"tenant": "The source schema (one a tenant).", "tbl": "The source table's name.",
                 "snap_table": "The Delta copy of its snapshot (catalog.schema.table).",
                 "position": "The gateway cursor the snapshot was taken at; its changes are the log's after it.",
                 "at": "When it was copied."}
_MADE: set = set()   # state tables made in this process: CREATE ... IF NOT EXISTS once, not every round
_STATE_LOCK = threading.Lock()   # the one state table is shared by every gateway landing (their threads write it: one at a time)


def _ensure_state(session, d: dict) -> None:
    if state_table(d) in _MADE:   # the fast path takes no lock
        return
    with _STATE_LOCK:
        if state_table(d) in _MADE:
            return
        session.sql(f"CREATE SCHEMA IF NOT EXISTS {snap_schema(d)}").collect()
        cols = ", ".join(f"{c} {'TIMESTAMP' if c == 'at' else 'STRING'} COMMENT {_lit(t)}" for c, t in STATE_COLUMNS.items())
        session.sql(f"CREATE TABLE IF NOT EXISTS {state_table(d)} ({cols}) COMMENT {_lit(STATE_COMMENT)}").collect()
        _MADE.add(state_table(d))


def record_copies(session, d: dict, copied: list) -> None:
    """One INSERT of the copies' positions: [((tenant, table), (snap_table, position))] into <control>._snapshots. Under
    _STATE_LOCK: two gateway landings' threads (silver_landings) share the table, and their writes go one at a time."""
    vals = ", ".join(f"({_lit(k[0])}, {_lit(k[1])}, {_lit(r[0])}, {_lit(r[1])}, current_timestamp())" for k, r in copied)
    with _STATE_LOCK:
        session.sql(f"INSERT INTO {state_table(d)} VALUES {vals}").collect()


def done(session, d: dict) -> dict:
    """{(tenant, table): (snap_table, position)} copied so far (the newest copy of each)."""
    _ensure_state(session, d)
    rows = session.sql(f"SELECT tenant, tbl, max_by(snap_table, at), max_by(position, at) FROM {state_table(d)} "
                       "GROUP BY 1, 2").collect()
    return {(r[0], r[1]): (r[2], r[3]) for r in rows}


COPY_THREADS = 8        # copies at once on a session that isn't a SQL warehouse (a job's Spark)
WAREHOUSE_SLOTS = 10    # statements a warehouse cluster runs at once before it queues the rest
MAX_THREADS = 32
RETRIES = 2             # a copy again after a dropped connection (CREATE OR REPLACE: the same table again)


_THREADS: dict = {}   # warehouse id -> copies at once (its size, read once a process: a round asks every gateway landing)
_CAPPED: set = set()   # the copy keys source_cap has a cap for (its limit is set once a process)


def _copy_key(session) -> str:
    """source_cap's key for one session's copies: copy_threads(session) copies at once across every gateway landing of
    the process (one warehouse, one budget), so the landings' copies don't queue in the warehouse. The cap is set once per
    process (a warehouse's size is read once; a resize during a run takes effect on the next process)."""
    from lfc_change_source import source_cap
    key = f"copies:{getattr(session, 'id', None) or id(session)}"
    if key in _CAPPED:
        return key
    n = copy_threads(session)   # a REST read, outside the lock
    with _STATE_LOCK:
        if key not in _CAPPED:
            source_cap.limit(key, n)
            _CAPPED.add(key)
    return key


def copy_threads(session) -> int:
    """Copies at once: a SQL warehouse's clusters x WAREHOUSE_SLOTS (up to MAX_THREADS), so none waits in its
    queue; COPY_THREADS on any other session or when the warehouse can't be read."""
    api, wid = getattr(session, "api", None), getattr(session, "id", None)
    if api is None or not wid:
        return COPY_THREADS
    if wid not in _THREADS:
        try:
            n = int(api.get(f"/api/2.0/sql/warehouses/{wid}").get("max_num_clusters") or 1)
        except Exception:  # noqa: BLE001  a size is a hint only
            return COPY_THREADS
        _THREADS[wid] = max(1, min(MAX_THREADS, n * WAREHOUSE_SLOTS))
    return _THREADS[wid]


def _staged(session, d: dict, ent: dict) -> tuple:
    """({(tenant, table): its newest snapshot folder}, {(tenant, table): Position}): each gateway's snapshot
    folders in one listing and their positions in one statement a POSITIONS_CHUNK tables. A table with no data
    file yet (no folder, or only its checkpoint) has neither: it waits."""
    from lfc_change_source import gateway_staging as gs

    from lfc_gateway_control import fanin_cdc as fanin
    folders, pos = {}, {}
    for gw in d["gateways"]:
        mine = {k: v for k, v in ent.items() if v[0] is gw}
        if not mine:
            continue
        root = next(iter(mine.values()))[1]
        try:
            newest = gs.newest_snapshots(session, root)
        except Exception as e:
            if not fanin._pub.not_yet(e):
                raise
            continue
        at = {v[2]["id"]: newest[v[2]["id"]] for v in mine.values() if v[2]["id"] in newest}
        got = gs.snapshot_positions(session, root, at)
        for k, v in mine.items():
            if v[2]["id"] in got:
                folders[k], pos[k] = at[v[2]["id"]], got[v[2]["id"]].value
    return folders, pos


def _copy(w, session, d: dict) -> tuple:
    """snapshots(), and what it read: (its summary, done() with this round's copies, _entries())."""
    from lfc_change_source import gateway_staging as gs
    from lfc_change_source import intake, source_cap
    from lfc_rest import retry_dropped

    from lfc_gateway_control import fanin_cdc as fanin
    t0 = time.time()
    have, ent = done(session, d), _entries(w, session, d)
    want = pairs(d, [r["tenant"] for r in tenants_of(d)])
    folders, pos = _staged(session, d, ent)
    todo = [k for k in want if k in pos and have.get(k, (None, None))[1] != pos[k]]

    def one(k):
        gw, root, e = ent[k]
        st = gs.Staging(gw["name"], root, e, folder=folders[k])
        try:   # a dropped connection (the copy may not have run) again, 2 ** n s apart; reported: not-yet waits
            got = retry_dropped(lambda: intake.gateway(session, st, f"{snap_schema(d)}.{_q(k[0] + '__' + k[1])}",
                                                       position=pos[k], measure=False),
                                [2 ** n for n in range(RETRIES)], text=True)
            return k, (got["table"], pos[k]), None
        except Exception as x:  # noqa: BLE001  reported
            return k, None, ("waiting" if fanin._pub.not_yet(x) else str(x)[:200])

    copied, failed, late = [], [], []
    for k, r, err in source_cap.each(_copy_key(session), todo, one):   # at most copy_threads copies at once, all landings
        if r:
            copied.append((k, r))
        elif err == "waiting":   # its folder went between the listing and the copy: next round
            late.append(k)
        elif err:
            failed.append((k, err))
    if copied:
        record_copies(session, d, copied)
        have.update(dict(copied))
    waiting = [k for k in want if k not in pos or k in late]
    return ({"copied": len(copied), "failed": len(failed), "first_failures": failed[:3], "waiting": waiting[:5],
             "waiting_count": len(waiting), "s": round(time.time() - t0, 1)}, have, ent)


def snapshots(w, session, d: dict) -> dict:
    """Each staged snapshot not copied before (or staged again at a new position) copied once: {copied, failed,
    waiting: (tenant, table) with no snapshot data file staged yet, s}. Statements: done() and each gateway's
    schema files, snapshot listing and positions (one a POSITIONS_CHUNK tables), then one CREATE ... AS SELECT a
    copy, at most copy_threads at once across the gateway landings (source_cap), and one INSERT of the copies' positions."""
    return _copy(w, session, d)[0]


def newest(session, d: dict, bound: bool = True) -> dict:
    """{member: Position}: each member's newest landed cursor (resolved marks and snapshots aside). bound: the round is on
    the version bound (its members gateway-staged, silver() decides): one position for every member, the log's newest
    commit; off it, each member's newest cursor."""
    from lfc_change_source.contract import Position
    from lfc_change_source import cdc_log
    at, rows = cdc_log.newest_by_round(session, d["log"],
                                       f"SELECT concat(split_part(destination, '.', 1), '.', split_part(destination, '.', 2)) AS m, "
                                       f"max_by(value:cursor.sequence::STRING, lpad(value:cursor.sequence::STRING, {SEQ_WIDTH}, '0')) "
                                       f"FROM {d['log']} WHERE operation <> 'snapshot' GROUP BY 1", bound)
    if bound:   # the round is bounded by the log's commit version: one log, so one position for all
        return {r[0]: at for r in rows} if at else {}
    return {r[0]: Position(KIND, r[1]) for r in rows if r[1] is not None}


def inputs(w, session, d: dict, members_when_waiting: bool = False) -> tuple:
    """A gateway landing's round inputs (d: its landing_view, or the record with one landing): (snapshots summary, got,
    missing). got: {"ready", "members", "extra", "ent"} and "to" (the round's positions, on the version bound) when ready.
    ready is False while a (tenant, table) of this landing's tenants has no snapshot copied yet (missing: those pairs):
    the landing waits. members_when_waiting: a waiting landing's members are still built from the staged pairs (its
    refusals and union views read them); else None. Copies the snapshots first."""
    from lfc_change_source import gateway_log
    from lfc_change_source.contract import Position
    snap, have, ent = _copy(w, session, d)   # what it read, not read again
    want = pairs(d, [r["tenant"] for r in tenants_of(d)])
    missing = [k for k in want if k not in have or k not in ent]
    if missing and not members_when_waiting:
        return snap, {"ready": False, "members": None, "extra": None, "ent": ent}, missing
    absent = {tuple(k) for k in d.get("absent") or []}
    members, extra = {}, {}
    for x in d["tables"]:
        mem, ex = {}, {"snapshot_table": {}, "position": {}}
        for t in [r["tenant"] for r in tenants_of(d)]:
            if (t, x) in absent or (t, x) not in ent:
                continue
            m = member(d, t)
            mem[m] = gateway_log.from_gateway(m, d["log"], ent[(t, x)][2], f"{d['database']}.{t}.{x}")
            if (t, x) in have:
                ex["snapshot_table"][m], ex["position"][m] = have[(t, x)][0], Position(KIND, have[(t, x)][1])
        members[x], extra[x] = mem, ex
    if missing:
        return snap, {"ready": False, "members": members, "extra": extra, "ent": ent}, missing
    bound = round_bound(members)   # a gateway round: the bound, its position the log's newest (hot tables stream it)
    return snap, {"ready": True, "members": members, "extra": extra, "to": newest(session, d, bound), "ent": ent}, []


def silver(w, session, d: dict) -> dict:
    """The gateway's landing for one round (snapshots copied first), then apply_round: {snapshots, silver_s, routes,
    moves, missing, hot?}."""
    snap, got, missing = inputs(w, session, d)
    if not got["ready"]:
        return {"snapshots": snap, "silver": None, "missing": len(missing), "first_missing": missing[:5],
                "why": "a (tenant, table) has no snapshot copied yet: the round waits for every one"}
    ran = apply_round(session, d, got["members"], got["extra"], got["to"])
    out = {"snapshots": snap, "silver_s": ran["silver_s"], "routes": ran.get("routes"),
           "moves": len(ran.get("moves") or []), "missing": 0}
    if d.get("hot"):
        out["hot"] = hot_sync(w, session, d, [x for part in ran.get("auto_cdc") or [] for x in part],
                              roots=roots_of(d, got["ent"]))   # staging read once a round: the schema files read above
    return out
