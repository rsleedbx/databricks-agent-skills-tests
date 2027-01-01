"""flowthrough: one FlowThrough round over a change log (docs/design.md): each table measured, routed, moved when its
route changed, and its silver kept, so the code follows the design's routing instead of a method chosen by hand.

  measure  each table's change rate from the log (its events since the last round over the time since), its size
           from the caller (the transport's adapter knows it: a gateway's snapshot bytes, a Volume's files); the first
           round has no rate yet, so every table starts slow and the next rounds move the busy ones
  plan     lfc-routing routing.plan on those numbers (classes, shared groups, the rules that take a small
           table out of its group), compared with the last round's plan kept in <schema>._flowthrough
  move     only the tables whose method or group changed: to a view (its table dropped), to a MERGE (built from the
           log, its view dropped), into a group (the group rebuilt), out of one (its rows deleted from the group's
           table), to AUTO CDC (its own table or view dropped, and its pipeline list marked to recreate)
  keep     lfc-log-silver silver_round.run for every table; the AUTO CDC lists returned for the caller's pipelines

Before a plan is pinned, observe() keeps every table a view while the snapshot is taken (CDC first, so its rates are
measured meanwhile), records the route the plan would give each (`proposed`, in <schema>._flowthrough, what the
dashboard shows), and recreates a table's view over its snapshot once that is ready; step() with the pinned policy
then moves each view to its route.

    from lfc_log_silver import flowthrough
    got = flowthrough.step(session, "`<catalog>`.`silver`", sources, to, policy, sizes={"orders": 5 << 40})   # a round

Every move rebuilds from the log; nothing reads the source again. A move's description is routing.transitions'.
"""
from __future__ import annotations

import json
import time
from dataclasses import replace

from . import silver, silver_round

STATE = "_flowthrough"


STATE_COLUMNS = (("name", "STRING"), ("route", "STRING"), ("events", "BIGINT"), ("at", "DOUBLE"))
STATE_COMMENT = ("lfc_log_silver flowthrough: one row per source table FlowThrough routes, rewritten each round: its "
                 "route (how silver keeps it, and while observing the route proposed) and its event count when last "
                 "measured. Empty until the first round routes a table (made empty when the dashboard is deployed, so its pages are there from the start).")
STATE_COMMENTS = {
    "name": "The silver table's name in this schema (one row per source table).",
    "route": ("The table's route as JSON, written each round from the routing round in force (routing_plan; the "
              "rules and their Policy fields are in routing_plan's column comments). silver: how silver keeps it: "
              "shared (in its group's table _latest_merged_<group>, one MERGE a round for the group; the table is a "
              "view over it and its snapshot), view (a view over its snapshot and the log, nothing stored), "
              "merge_round (its own table, MERGEd every round), merge_changed (its own table, MERGEd only in rounds "
              "that change it), auto_cdc (a continuous pipeline), append (no key: its inserts appended). method: the "
              "silver method behind it (view, shared, merge, auto_cdc, append). class: small_slow, small_fast, "
              "big_slow or big_fast (small: a snapshot up to 1 GiB; fast: at least 1 change event a second). log: the "
              "shared log, or its own (big_fast, or 10,000 events a second). shards: streams its changes are split "
              "into, with its own log only. group: its shared group (0, 1, ...; up to 1,000 tables each). history: "
              "true when every version is kept too (<name>__history). snapshot_by, snapshot_table: how its snapshot "
              "was taken and where it is. destination: its source table in the change log. capture: how its source captures "
              "changes, when its transport can do either: ct (SQL Server change tracking: each key's net change a "
              "read, so its history keeps net versions, not every change) or cdc (every change). why: the plan's reasons "
              "(routing_plan.why's phrases; 'observing': not pinned yet, a view until the plan is). proposed: while "
              "observing, the route the plan would give it from the rates so far (a guess until pinned). observed: "
              "rounds observed. checkpoint: the last checkpoint's snapshot table and position. To change a route, set "
              "routing_decisions' override_* columns; the next round applies it."),
    "events": "The table's change events in its change log when last measured (resolved marks not counted): every "
              "event the log holds for it, not those since the previous round (the rate is the difference over the "
              "time between rounds).",
    "at": "When it was last measured, as Unix epoch seconds (DOUBLE; timestamp_seconds(at) gives the time).",
}


def ensure_state(session, schema: str) -> None:
    from lfc_change_source import comments
    session.sql(f"CREATE TABLE IF NOT EXISTS {schema}.{STATE} ({comments.columns_sql(STATE_COLUMNS, STATE_COMMENTS)}) "
                f"COMMENT '{comments.sq(STATE_COMMENT)}'")


def ensure_comments(session, schema: str) -> list:
    """The state table's and the rounds table's comments given once, tables made before them (comments.ensure): the
    statements run."""
    from lfc_change_source import comments
    return (comments.ensure(session, f"{schema}.{STATE}", STATE_COMMENTS, STATE_COMMENT)
            + comments.ensure(session, f"{schema}.{ROUNDS}", ROUNDS_COMMENTS, ROUNDS_COMMENT))


def load(session, schema: str) -> dict:
    """{name: (route, events, at)} from the last round; the state table made if it is missing (no CREATE a round)."""
    q = f"SELECT name, route, events, at FROM {schema}.{STATE}"
    rows = silver.read_state_rows(session, q, lambda: ensure_state(session, schema), reread=False)
    return {r[0]: (json.loads(r[1]), int(r[2] or 0), float(r[3] or 0)) for r in rows}


def save(session, schema: str, routes: dict, counts: dict, at: float) -> None:
    if not routes:
        return
    # a backslash doubled: a SQL string literal reads one as an escape, and the JSON has them (a group checkpoint's
    # member positions are JSON text inside it)
    vals = ", ".join(f"({silver._lit(n)}, {silver._lit(json.dumps(r).replace(chr(92), chr(92) * 2))}, "
                     f"{int(counts.get(n, 0))}, {at:.3f})"
                     for n, r in routes.items())
    session.sql(f"MERGE INTO {schema}.{STATE} s USING (SELECT * FROM VALUES {vals} AS n(name, route, events, at)) n "
                "ON s.name = n.name WHEN MATCHED THEN UPDATE SET s.route = n.route, s.events = n.events, s.at = n.at "
                "WHEN NOT MATCHED THEN INSERT (name, route, events, at) VALUES (n.name, n.route, n.events, n.at)")


ROUNDS = "_rounds"
ROUNDS_COLUMNS = (("round", "INT"), ("kind", "STRING"), ("started_at", "TIMESTAMP"), ("seconds", "DOUBLE"),
                  ("position_kind", "STRING"), ("position", "STRING"), ("tables", "INT"), ("events", "BIGINT"),
                  ("methods", "STRING"), ("landed_rows", "BIGINT"), ("landed_bytes", "BIGINT"), ("landed_seconds", "DOUBLE"))
LANDED = ("landed_rows", "landed_bytes", "landed_seconds")   # added after the first columns: an older _rounds lacks them
ROUNDS_COMMENT = ("lfc_log_silver flowthrough: one row per silver round in this schema, appended when the round ends: "
                  "how long the round took to bring every silver table up to its position from what had already "
                  "landed (the change log and the snapshots). The time from the source to the log or to a snapshot is "
                  "not in it. Empty until the first silver round ends.")
ROUNDS_COMMENTS = {
    "round": "The round's number in this schema, from 1.",
    "kind": "build: the first round, each silver table made from its snapshot table and the change log's events up to "
            "position; incremental: a later round, only the events after the previous round's position applied "
            "(and any table that moved route built again); observe: a round while the plan is observed, every keyed "
            "table a view.",
    "started_at": "When the round started.",
    "seconds": "Wall-clock seconds of the whole round, from its start to its end on the caller's clock: measuring the "
               "log, any moves, every silver statement (run several at once) and saving the state; includes the "
               "warehouse's queue and start time. Not the time from the source to the log.",
    "position_kind": "The kind of position (as _log_silver.kind: lsn, binlog, scn, change_lsn, hlc, ts_ns, ...).",
    "position": "How far the round read the change log: every table is brought up to this position.",
    "tables": "How many silver tables the round kept.",
    "events": "Change events the log holds for these tables that the previous round hadn't counted (resolved marks "
              "left out): in a build round, every event up to now; NULL for an observe round.",
    "methods": "JSON {method: {tables, done, seconds}} from the round's silver statements by silver method (shared, "
               "view, merge, history, append, auto_cdc): seconds are each method's own wall-clock time.",
    "landed_rows": "Change events the producer wrote into the change log for this round (the log's history: its "
                   "commits since the round's landing started); NULL when the producer doesn't land a round at a time "
                   "(a continuous stream). events / seconds is silver's rate in rows a second; landed_rows / "
                   "landed_seconds the landing's.",
    "landed_bytes": "Bytes those events took in the change log, as Delta wrote them (compressed Parquet, from the "
                    "log's history: numOutputBytes); NULL as landed_rows. landed_bytes / landed_seconds is the "
                    "landing's rate in bytes a second; landed_bytes / seconds is silver's (the round's events are the "
                    "ones landed for it).",
    "landed_seconds": "Wall-clock seconds the producer took to write this round's changes into the change log (for a "
                      "gateway, writing its change files and copying them in), before silver's round; NULL as "
                      "landed_rows.",
}


def ensure_rounds(session, schema: str) -> None:
    from lfc_change_source import comments
    session.sql(f"CREATE TABLE IF NOT EXISTS {schema}.{ROUNDS} "
                f"({comments.columns_sql(ROUNDS_COLUMNS, ROUNDS_COMMENTS)}) COMMENT '{comments.sq(ROUNDS_COMMENT)}'")


def migrate_rounds(session, schema: str) -> list:
    """An older _rounds (made before the landing columns) given them with their comments, so the Silver rounds page
    finds them before the next round writes one (one DESCRIBE): the columns added; [] when none, or no table."""
    from lfc_change_source import comments
    have = comments.describe(session, f"{schema}.{ROUNDS}")
    if not have or not have["columns"]:
        return []
    cols = {c.lower() for c in have["columns"]}
    new = [(c, t) for c, t in ROUNDS_COLUMNS if c in LANDED and c not in cols]
    if new:
        session.sql(f"ALTER TABLE {schema}.{ROUNDS} ADD COLUMNS ("
                    + ", ".join(comments.column_sql(c, t, ROUNDS_COMMENTS[c]) for c, t in new) + ")").collect()
    return [c for c, _ in new]


def record_round(session, schema: str, kind: str, started: float, to, tables: int, events, methods: dict,
                 landing: dict | None = None) -> dict:
    """One row in _rounds for the round that started at `started` (epoch seconds) and ends now: its number, kind
    (build, incremental, observe), seconds, position, tables, new events and each method's timing. The row."""
    ensure_rounds(session, schema)
    row = {"kind": kind, "seconds": round(time.time() - started, 3), "tables": int(tables),
           "events": None if events is None else int(events), "methods": methods}
    pk, pos = silver._at(to)   # a table group's run: member positions, one JSON object
    kind_sql = silver._lit(pk) if pk is not None else "NULL"
    pos_sql = silver._lit(pos) if pos is not None else "NULL"
    ev = "NULL" if events is None else str(int(events))
    got = landing or {}
    land = [("NULL" if got.get(k) is None else str(got[k])) for k in ("rows", "bytes", "seconds")]
    row.update({c: got.get(k) for c, k in zip(LANDED, ("rows", "bytes", "seconds"))})
    q = (f"INSERT INTO {schema}.{ROUNDS} ({', '.join(c for c, _ in ROUNDS_COLUMNS)}) SELECT coalesce(max(round), 0) + 1, "
         f"{silver._lit(kind)}, timestamp_seconds({started:.3f}), {row['seconds']}, {kind_sql}, {pos_sql}, {int(tables)}, "
         f"{ev}, {silver._lit(json.dumps(methods))}, {', '.join(land)} FROM {schema}.{ROUNDS}")
    try:
        session.sql(q).collect()
    except Exception as x:  # noqa: BLE001 -- an older _rounds, made before the landing columns: they're added once
        if not any(c in str(x) for c in LANDED) or not migrate_rounds(session, schema):
            raise
        session.sql(q).collect()
    return row


def counts(session, sources: dict) -> dict:
    """{name: its change events in its log} (resolved marks left out; a table group's: every member's), one grouped
    query a log."""
    by_log: dict = {}
    for n, s in sources.items():
        for d, _ in silver._member_dests(s):
            by_log.setdefault(s.fq, {})[d] = n
    out: dict = {}
    for fq, dests in by_log.items():
        rows = session.sql(f"SELECT destination, count(*) FROM {fq} WHERE operation <> 'resolved' AND "
                           f"destination IN ({', '.join(silver._lit(d) for d in dests)}) GROUP BY destination").collect()
        for r in rows:
            out[dests[r[0]]] = out.get(dests[r[0]], 0) + int(r[1])
    return out


def _destination(src) -> dict:
    """Where a table's events are, as its route record keeps it: its destination; a table group's every member's
    (destinations) and, as destination, `*.<table>` (the dashboard's link: any member)."""
    if hasattr(src, "members"):
        return {"destination": f"*.{src.table}", "destinations": list(src.destinations)}
    return {"destination": src.destination}


def route_dict(r) -> dict:
    return {"class": r.cls, "log": r.log, "shards": r.shards, "silver": r.silver,
            "group": r.group, "why": r.why,
            "snapshot_by": r.snapshot_by, "history": bool(getattr(r, "history", False))}


def _drop(session, schema: str, names: list, kind: str) -> None:
    """The VIEWs (kind) or TABLEs of `names` dropped; an object of the other kind stays."""
    silver._drop_kind(session, schema, names, view=kind == "VIEW")


def _auto_cdc(policy) -> set:
    """The tables the round's policy keeps by AUTO CDC (their pipelines stream the log, never read by version)."""
    return {n for n, m in (getattr(policy, "silver_chosen", None) or {}).items() if m == "auto_cdc"}


def _keyed(sources: dict, bound: bool | None = None, auto_cdc: set = frozenset()) -> dict:
    """{name: silver.keyed(source)}: a keyless table whose log carries before images keyed by its whole row. On the
    version bound (bound: the round's, None: group_log.staged_by_gateway over the sources) each source reads by its
    log's commit version (by_version); a keyless table isn't on it yet, and is refused rather than read by sequence.
    A table in auto_cdc (its AUTO CDC pipeline streams the log) is not read by version: it keeps its source as it is.
    Any other round keeps the sequence path."""
    from lfc_change_source.group_log import staged_by_gateway
    out = {n: silver.keyed(s) for n, s in sources.items()}
    if bound is None:
        bound = staged_by_gateway(sources.values())
    if not bound:
        return out
    logs = {getattr(s, "fq", None) for s in out.values()}
    if len(logs) > 1:   # the round's position is one log's commit version: a source on another log can't share it
        raise ValueError(f"the version bound: one change log per round, not {len(logs)} ({', '.join(sorted(map(str, logs)))})")
    # a table the policy keeps by AUTO CDC, whose method is still AUTO CDC (a collated or whole-row key resolves to MERGE:
    # that one is read by version like any merge table)
    exempt = {n for n in auto_cdc if n in out and silver.method_of(out[n], "auto_cdc")[0] == "auto_cdc"}
    for n, s in out.items():
        if n in exempt:
            continue
        if not getattr(s, "keys", None):
            raise ValueError(f"{n}: a keyless table isn't on the version bound yet (a gateway round keeps it per member, refused there)")
        out[n] = _versioned(s)
    return out


def _versioned(s):
    """A source read by its log's commit version: a copy with by_version, every attribute kept (a gateway's alike and
    gateway are set after construction); a table group's member logs too (the group reads each member by version).
    Only a gateway-staged round's sources are read so (_keyed)."""
    import copy   # not replace(): a group's name and destination raise when read, and replace reads every field
    new = copy.copy(s)
    new.by_version = True
    if hasattr(s, "parts"):   # a table group: its members, each by version (the group's reads and positions are theirs)
        new.parts = {k: _versioned(p) for k, p in s.parts.items()}
    return new


def measure(session, schema: str, sources: dict, now: float | None = None) -> tuple:
    """(now, the last round's state, each table's events in its log, each table's events a second since the last
    round): the first round has no rate yet (0). observed() is the same as a document."""
    now = now or time.time()
    prev = load(session, schema)   # makes the state table on the first round
    got = counts(session, sources)
    from lfc_routing.rounds import observed   # routing's input, built from flowthrough's counts
    doc = observed(prev, {n: got.get(n, 0) for n in sources}, now, {n: s.fq for n, s in sources.items()})
    rates = {n: doc["tables"][n]["events_per_s"] if n in prev else 0.0 for n in sources}
    return now, prev, got, rates


def observe(session, schema: str, sources: dict, policy, ready: dict | None = None, sizes: dict | None = None,
            reads_per_day: dict | None = None, threads: int = 16, now: float | None = None,
            positions: dict | None = None, routes: dict | None = None, bound: bool | None = None) -> dict:
    """While the snapshot is taken and the plan isn't pinned: every table a view (no stored table, no MERGE), its rate
    measured, and the route the plan would give it recorded as `proposed` for the customer to check. ready: {name: its
    snapshot table} for each snapshot that is complete; a table's view is created on the first round over the log alone
    (the rows changed so far), and recreated once over its snapshot when that becomes ready (a metadata change). Then
    step() with the pinned policy moves each view to its route, from its snapshot and the log. Returns the proposal
    by method, the rates, and the views made this round. positions: {name: its snapshot's position} (step()'s extra),
    the log read after it. routes: step()'s, the proposal instead of a plan made here."""
    from lfc_routing import routing
    from lfc_change_source.group_log import staged_by_gateway
    if bound is None:
        bound = staged_by_gateway(sources.values())
    if bound:   # a view over the snapshot reads the log by sequence: not on the version bound
        raise ValueError("observe (a view over each snapshot, read by sequence) isn't on the version bound yet: a gateway "
                         "round takes observe_rounds: 0")
    ready = ready or {}
    sources = _keyed(sources, bound)
    silver.ensure_state(session, schema)   # empty until step() stores a table: the dashboard reads it from the start
    now, prev, got, rates = measure(session, schema, sources, now)
    plan = planned(routes, sources) if routes is not None else \
        routing.plan({n: ((sizes or {}).get(n, 0), rates[n]) for n in sources}, policy, reads_per_day)
    # a table already pinned (step() gave it its route) is left as it is: its objects and its saved route
    pinned = {n for n in sources if n in prev and prev[n][0].get("why") != "observing"}
    # a keyless table without before images has no route to decide (always appended) and a view can't pick its rows
    # (no key): observe leaves it out; the first step builds it from its snapshot at its position, then appends (SKILL.md, FlowThrough)
    made = {n: silver.Table(s, "view", snapshot_table=ready.get(n),
                            position=(positions or {}).get(n) if ready.get(n) else None) for n, s in sources.items()
            if s.keys and n not in pinned and (n not in prev or prev[n][0].get("snapshot_table") != ready.get(n))}
    if made:   # recorded with their snapshot table, so a later one recreates them (silver.renewed)
        made = silver.aligned(session, made)   # a snapshot lacking a column: its default, as build() reads it
        done = silver.views(session, made, schema, threads)
        silver._save(session, schema, [(n, "observe", "", 0, s, made[n].snapshot_table) for n, (_, s) in done.items()])
    routes = {n: {"class": plan[n].cls, "log": plan[n].log, "shards": plan[n].shards,
                  "silver": "view", "group": "", "why": "observing", "snapshot_table": ready.get(n),
                  "destination": sources[n].destination, "observed": rounds_observed(prev, sources) + 1,
                  "proposed": route_dict(plan[n])} for n in sources if n not in pinned and sources[n].keys}
    save(session, schema, routes, got, now)
    by_method: dict = {}
    for r in plan.values():
        by_method[r.silver] = by_method.get(r.silver, 0) + 1
    return {"proposed": by_method, "rates": {n: float(f"{r:.4g}") for n, r in rates.items() if r},
            "views": sorted(made), "snapshots_ready": len(ready), "tables": len(sources), "pinned": len(pinned),
            "left_out": sorted(n for n in sources if n not in pinned and not sources[n].keys)}


def planned(routes: dict, sources: dict) -> dict:
    """routes ({name: routing.Route}, the routing round's) for exactly these sources: one missing is refused, not
    planned here instead."""
    missing = sorted(n for n in sources if n not in routes)
    if missing:
        raise ValueError(f"no route for {', '.join(missing)} in the routing round given")
    return {n: routes[n] for n in sources}


def rounds_observed(prev: dict, names=None) -> int:
    """The observe() rounds run so far on a schema's state (load()'s), of `names` (default: every table): the most
    any of them records (one observed before the count was kept: 1)."""
    return max((r.get("observed", 1 if r.get("why") == "observing" else 0) for n, (r, _, _) in prev.items()
                if names is None or n in names), default=0)


def observing(prev: dict, sources: dict, rounds: int) -> bool:
    """step(observe_rounds=rounds)'s choice: observe() while no table is pinned, a keyed one is there to observe, and
    fewer than `rounds` observe rounds ran."""
    return rounds > 0 and rounds_observed(prev, sources) < rounds and any(s.keys for s in sources.values()) \
        and not any(prev[n][0].get("why") != "observing" for n in sources if n in prev)


def _kept_message(schema: str, kept: list, prev: dict) -> str:
    """The refusal for a position kept before the version bound. A schema with no AUTO CDC table is rebuilt whole (DROP
    SCHEMA). One that holds AUTO CDC tables (a hybrid round's) is rebuilt table by table: the merge and shared tables,
    their views, their groups' tables and __history, and the state rows that name them. The AUTO CDC tables the
    pipelines publish stay. prev: the last round's routes ({name: (route, events, at)})."""
    head = f"{schema}: {', '.join(kept)} kept before the version bound (a sequence position, the bound reads versions): "
    if not any((r or {}).get("silver") == "auto_cdc" for r, _, _ in prev.values()):
        return head + f"run DROP SCHEMA {schema} CASCADE, then land and run the round again (it is rebuilt on the bound)"
    from .silver import SUFFIX
    hot = {n for n, (r, _, _) in prev.items() if (r or {}).get("silver") == "auto_cdc"}
    routes = {n: r for n, (r, _, _) in prev.items() if r and n not in hot}
    names = sorted((set(kept) | set(routes)) - hot)
    views, tables, state = [], [], []
    for n in names:
        r = routes.get(n, {})
        if r.get("silver") == "shared":
            views.append(n)
            tables.append(silver.SHARED.format(group=r.get("group") or "0"))
        elif r.get("silver") == "view":
            views.append(n)
        else:
            tables.append(n)
        if r.get("history"):
            tables.append(n + SUFFIX)
        state.append(n)
    tables = list(dict.fromkeys(tables))
    state += [t for t in tables if t.startswith("_latest_merged_")]
    stmts = [f"DROP VIEW IF EXISTS {schema}.{silver._q(v)}" for v in views]
    stmts += [f"DROP TABLE IF EXISTS {schema}.{silver._q(t)}" for t in tables]
    in_state = ", ".join(silver._lit(x) for x in dict.fromkeys(state))
    stmts += [f"DELETE FROM {schema}.{silver.STATE} WHERE target IN ({in_state})",
              f"DELETE FROM {schema}.{STATE} WHERE name IN ({', '.join(silver._lit(n) for n in dict.fromkeys(names))})"]
    return head + ("rebuild these (the AUTO CDC tables stay with their pipelines): " + "; ".join(stmts) +
                   "; then land and run the round again (it is rebuilt on the bound)")


def step(session, schema: str, sources: dict, to, policy, sizes: dict | None = None, reads_per_day: dict | None = None,
          extra: dict | None = None, threads: int = 16, now: float | None = None, observe_rounds: int = 0,
          source_columns: dict | None = None, routes: dict | None = None, landing: dict | None = None,
          bound: bool | None = None) -> dict:
    """One round (module doc). sources: {name: an lfc_change_source source}; sizes: {name: snapshot bytes};
    extra: {name: {snapshot_table, position}} for a snapshot read in place (a Delta table). Returns the routes by
    method, the moves with what each took, silver_round.run's result and the AUTO CDC lists (changed: recreate them).
    observe_rounds: the first rounds (that many) are observe()'s: every keyed table a view over its snapshot (extra's)
    and the log, its proposed route recorded, a keyless one left out ("left_out"); the same keys, with "observing"
    (observe()'s result). The round after them pins the plan (observing()). source_columns: {table: the source's
    columns now}, for the drift a source's schema shows (silver.drift_statements). routes: {name: routing.Route} from
    the routing round in force (routing.from_plan): the round carries them out, and a source without one is refused;
    None: planned here from sizes and the measured rates (policy). landing: {rows, bytes, seconds} the producer wrote
    into the change log for this round (land.landed and its time), recorded with the round (_rounds' landed_*). bound:
    whether the round is on the version bound (the caller's decision; None: by the sources, group_log.staged_by_gateway)."""
    from lfc_change_source import cdc_log, tracing
    from lfc_change_source.group_log import GroupLog
    from lfc_change_source.group_log import staged_by_gateway
    from lfc_routing import routing
    started = time.time()
    one_gateway_a_member(sources, to)
    if bound is None:
        bound = staged_by_gateway(sources.values())
    unversioned = dict(sources)   # a held table's source (below): an AUTO CDC table never reads by version
    grouped = {n for n, s in sources.items() if isinstance(s, GroupLog)}   # before _keyed wraps them
    sources = _keyed(sources, bound, _auto_cdc(policy))
    if observe_rounds and observing(load(session, schema), sources, observe_rounds):
        ready = {n: e["snapshot_table"] for n, e in (extra or {}).items() if e.get("snapshot_table") and n in sources}
        at = {n: (extra or {})[n].get("position") for n in ready}
        got = observe(session, schema, sources, policy, ready, sizes, reads_per_day, threads, now, at, routes, bound)
        kept = len(sources) - len(got["left_out"])   # observing: none pinned
        timing = record_round(session, schema, "observe", started, to, kept, None,
                              {"view": {"tables": kept, "done": kept, "seconds": round(time.time() - started, 1)}})
        return {"routes": {"view": kept} if kept else {}, "round": timing,
                "rates": got["rates"], "moves": [], "held": [], "silver": {}, "auto_cdc": [], "auto_cdc_changed": False,
                "left_out": got["left_out"], "observing": got}
    with tracing.span("measure"):
        now, prev, got, rates = measure(session, schema, sources, now)
    if bound:   # a position kept by the sequence path: a checkpoint (refused), or a table's silver state
        ckpt = sorted(n for n, r in prev.items() if r[0].get("checkpoint"))
        if ckpt:
            raise ValueError(_kept_message(schema, ckpt, prev))
        seq = sorted(t for t, (kind, pos, _) in silver.state(session, schema).items()
                     if pos is not None and kind != cdc_log.VERSION_KIND)
        if seq:   # the state round 0 saved at the snapshot's cursor (a sequence, not a version)
            logs = {getattr(s, "fq", None) for s in sources.values()}
            if len(logs) != 1 or not all(cdc_log.has_feed(session, f) for f in logs if f):   # a log made before the bound
                raise ValueError(_kept_message(schema, seq, prev))
            # a plain (non-group) target isn't built on the bound: rounds.silver and the applier make every gateway table a
            # table group (a one-member group for a per-member table), so none comes here. Refused if one does, with the rebuild.
            plain = [t for t in seq if t in sources and t not in grouped]
            if plain:
                raise ValueError(_kept_message(schema, plain, prev))
            # a table group's state (its own target, or a shared group's _latest_merged_<group>): cleared, so the bound reads
            # the group's log from its start. The replay is bounded by the group's per-key floors (its snapshot's sequence, in
            # shared_changes_sql / _version_group_sql, applied on every read from the start: silver.py's floors), so the rows
            # before a snapshot aren't applied again. An AUTO CDC table's state is its pipeline's: left alone.
            hot = {n for n, (r, _, _) in prev.items() if (r or {}).get("silver") == "auto_cdc"}
            names = ", ".join(silver._lit(t) for t in seq if t not in hot)
            if names:
                session.sql(f"UPDATE {schema}.{silver.STATE} SET position = NULL WHERE kind <> "
                            f"{silver._lit(cdc_log.VERSION_KIND)} AND position IS NOT NULL AND target IN ({names})").collect()
    routes = planned(routes, sources) if routes is not None else \
        routing.plan({n: ((sizes or {}).get(n, 0), rates[n]) for n in sources}, policy, reads_per_day)
    tables = {n: silver.from_route(s, routes[n], **snapshot_of(prev, n, extra)) for n, s in sources.items()}
    for n, t in tables.items():   # a whole-row table: no history (silver.has_history), MERGE where its route can't
        if getattr(t.src, "whole_row", False):   # take it (method_of); its saved route says so
            routes[n] = replace(routes[n], history=False)
            if t.method == "merge" and silver.FROM_ROUTE[routes[n].silver][0] != "merge":
                routes[n] = replace(routes[n], silver="merge_changed" if t.only_changed else "merge_round", group="")
                tables[n] = replace(t, group="")
    one_log_a_group(tables, routes)
    first = not prev
    moves, held, fresh = [], [], []
    if not first:
        for n in tables:
            old = prev.get(n, (None,))[0]
            new = route_dict(routes[n])
            if tables[n].method == "append":   # keyless: appended whatever its route says, never moved after
                if (old or {}).get("method") != "append":   # its first round as append: what was there goes
                    fresh.append(n)
                continue
            if old is None or (old.get("silver"), old.get("group")) != (new["silver"], new["group"]) \
                    or old.get("method") == "append":   # keyless, keyed by its whole row now: built again
                if (old or {}).get("silver") == "auto_cdc" and old.get("method") != "append":   # its pipeline's: held
                    held.append({"table": n, "to": new["silver"], "why": "leaving AUTO CDC: remove it from its "
                                 "pipeline's list (auto_cdc lists) and let the pipeline drop it first"})
                    routes[n] = replace(routes[n], silver="auto_cdc", group="")
                    # its source as _keyed read it: unversioned where its method is AUTO CDC, versioned where it's a MERGE
                    # (a collated or whole-row key)
                    held_src = unversioned[n] if silver.method_of(silver.keyed(unversioned[n]), "auto_cdc")[0] == "auto_cdc" \
                        else sources[n]
                    tables[n] = silver.from_route(held_src, routes[n], **snapshot_of(prev, n, extra))
                    continue
                moves.append((n, old, new))
        _move(session, schema, tables, moves, prev, to, threads)
        _to_append(session, schema, {n: tables[n] for n in fresh}, prev, to, threads)
    ran = silver_round.run(session, tables, schema, to, threads, first=first, source_columns=source_columns)
    save(session, schema, {n: {**route_dict(r), "method": tables[n].method, "snapshot_table": tables[n].snapshot_table,
                               **_destination(sources[n]),
                               **({"capture": sources[n].capture} if getattr(sources[n], "capture", "") else {}),
                               **({"checkpoint": prev[n][0]["checkpoint"]} if prev.get(n, ({},))[0].get("checkpoint") else {})}
                           for n, r in routes.items()},
         got, now)   # snapshot_table, destination: where the dashboard's links go; a checkpoint stays
    by_method: dict = {}
    for r in routes.values():
        by_method[r.silver] = by_method.get(r.silver, 0) + 1
    new = sum(max(0, got.get(n, 0) - (0 if first else prev.get(n, (None, 0))[1])) for n in sources)
    timing = record_round(session, schema, "build" if first else "incremental", started, to, len(tables), new,
                          {m: v for m, v in ran.items() if v.get("tables")}, landing)
    auto = {n: t for n, t in tables.items() if t.method == "auto_cdc"}
    return {"routes": by_method, "round": timing, "rates": {n: float(f"{r:.4g}") for n, r in rates.items() if r},
            "moves": [{"table": n, "from": (o or {}).get("silver"), "to": w["silver"], "why": w.get("why") or "",
                       "takes": [x for _, x in routing.transitions(o or {}, w)]} for n, o, w in moves],
            "held": held, "silver": ran, "auto_cdc": silver.auto_cdc_tables(auto, session=session) if auto else [],
            "auto_cdc_changed": any(w["silver"] == "auto_cdc" or (o or {}).get("silver") == "auto_cdc"
                                    and (o or {}).get("method") != "append" for _, o, w in moves)}   # appended: no pipeline



def one_gateway_a_member(sources: dict, to=None) -> None:
    """Refuses a member (a table group's _source, or a source's name) whose tables come from more than one gateway
    (GatewayLog.gateway, its staging root). A round brings every table of a member up to the member's one position
    (`to`), and two gateways' cursors don't compare: change tracking's are digits, CDC's ~v<version>-<LSN>-<n>, which
    sorts above every digit string, and each gateway lands at its own pace. Such a member's tables of one gateway stop
    updating with no error. The trade-off: no position is kept per gateway; a source carried by two gateways is two
    members (a _source each, as `<gateway's prefix>.<source>`), so its n:1 rows carry two _source values. `to` one
    Position (not member positions): every table is at it, so all of them are one member here."""
    by: dict = {}
    for n, src in sources.items():
        parts = getattr(src, "parts", None) or {getattr(src, "name", n): src}
        for m, part in parts.items():
            m = m if isinstance(to, dict) or to is None else "every table (one position)"
            g = getattr(part, "gateway", "")
            if g:
                by.setdefault(m, {}).setdefault(g, n)
    bad = {m: gs for m, gs in by.items() if len(gs) > 1}
    if bad:
        shown = "; ".join(f"{m}: {', '.join(f'{g} ({t})' for g, t in gs.items())}" for m, gs in sorted(bad.items())[:5])
        raise ValueError(f"{len(bad)} member(s) with tables from more than one gateway ({shown}): a member has one "
                         "position for all its tables and two gateways' cursors don't compare; make each gateway's "
                         "tables their own member (another _source)")


def one_log_a_group(tables: dict, routes: dict) -> list:
    """A shared group scans one log: a table of the group whose events are in another (moved to its own log after
    the plan) is kept by MERGE instead, its route saying so, as a moved source is (silver.method_of); the group keeps
    the log most of its tables are in (the first by name on a tie). Changes tables and routes in place; the names."""
    by: dict = {}
    for n, t in sorted(tables.items()):
        if t.method == "shared":
            by.setdefault(t.group or "0", {}).setdefault(t.src.fq, []).append(n)
    out = []
    for logs in by.values():
        keep = max(logs, key=lambda fq: (len(logs[fq]), -sorted(logs).index(fq)))
        for fq, names in logs.items():
            if fq == keep:
                continue
            for n in names:
                why = "its events are in another log than its group's (a group scans one)"
                routes[n] = replace(routes[n], silver="merge_round", group="",
                                    why="; ".join(x for x in (routes[n].why, why) if x))
                tables[n] = replace(tables[n], method="merge", only_changed=False, group="")
                out.append(n)
    return out


def snapshot_of(prev: dict, name: str, extra: dict | None = None) -> dict:
    """A table's snapshot table and position: its checkpoint, else the caller's (extra), else the one recorded last
    round (observe's, or the last step's)."""
    rec = prev.get(name, ({},))[0].get("snapshot_table")
    return {**({"snapshot_table": rec} if rec else {}), **(extra or {}).get(name, {}), **checkpointed(prev, name)}


def checkpointed(prev: dict, name: str) -> dict:
    """A table's checkpoint from the last round's state, as from_route's snapshot_table and position ({}: none; a
    table group's: member positions)."""
    from lfc_change_source.group_log import position_from
    ck = prev.get(name, ({},))[0].get("checkpoint")
    return {"snapshot_table": ck["snapshot_table"], "position": position_from(ck["kind"], ck["position"])} if ck else {}


def checkpoint(session, schema: str, sources: dict, to, into: str, names: list | None = None, trim: bool = True,
               threads: int = 16, extra: dict | None = None) -> dict:
    """An internal resnapshot of `names` (default: every table) at `to` (silver.checkpoint), recorded in
    <schema>._flowthrough so every later round starts from it, then (trim) the log's changes up to `to` for those
    tables deleted (lfc_change_source land.trim; their silver keeps a position at or after `to`; a table group's each
    member's up to its own position, `to` member positions). No source read.
    extra: step()'s, for a table whose snapshot only the caller knows. {"tables": n, "seconds": s, "trimmed": rows}."""
    from lfc_change_source import land
    from lfc_change_source.group_log import kind_of, staged_by_gateway
    if staged_by_gateway(sources.values()):   # trim and compact cut by sequence: not on the version bound yet
        raise ValueError("a checkpoint (trim and compact cut the log by sequence) isn't on the version bound yet: "
                         "set checkpoint off (upkeep) for a gateway round")
    t0 = time.time()
    sources = _keyed(sources)
    prev = load(session, schema)
    # a keyless (append) table isn't checkpointed: its rows are its log's inserts, which the trim would delete
    # nor one still appended (keyed by its whole row only once step() has rebuilt it)
    names = [n for n in (names or sources) if n in prev and sources[n].keys and prev[n][0].get("method") != "append"]
    tables = {}
    for n in names:
        r = prev[n][0]
        method, only = silver.method_of(sources[n], r["silver"])
        tables[n] = silver.Table(sources[n], method, only, group=r.get("group") or "", **snapshot_of(prev, n, extra))
    got = silver.checkpoint(session, tables, schema, to, into, threads)
    save(session, schema, {n: {**prev[n][0], "snapshot_table": got[n]["snapshot_table"], "checkpoint": got[n]}
                           for n in got}, {n: prev[n][1] for n in got}, prev[names[0]][2] if names else time.time())
    trimmed = 0
    if trim:
        for fq, dests in _by_log(sources, got, to).items():
            trimmed += land.trim(session, fq, dests, kind_of(to), None) or 0
    if trim:   # the counts after the trim, so the next round's rate isn't read as zero
        after = counts(session, {n: sources[n] for n in got})
        save(session, schema, {n: {**prev[n][0], "snapshot_table": got[n]["snapshot_table"], "checkpoint": got[n]}
                               for n in got}, after, prev[names[0]][2] if names else time.time())
    return {"tables": len(got), "seconds": round(time.time() - t0, 1), "trimmed": trimmed}


def _by_log(sources: dict, names, to) -> dict:
    """{log: {destination: the position it is trimmed or compacted up to}} for `names` at `to`: one statement a log, a
    table group's each member up to its own (member positions; a member with none left out)."""
    from lfc_change_source.group_log import member_at
    out: dict = {}
    for n in names:
        src = sources[n]
        dests = src.members.items() if hasattr(src, "members") else [(None, src.destination)]
        for m, d in dests:
            if (p := member_at(to, m) if m is not None else to) is not None:
                out.setdefault(src.fq, {})[d] = p.value
    return out


def since(session, sources: dict, prev: dict, names: list, threads: int = 16, extra: dict | None = None) -> dict:
    """{name: (rows, events, keys)}: its snapshot table's rows (0: none, built from the log alone) and its log's change
    events and distinct changed keys after that snapshot's position (snapshot_of, extra as step()'s), from the source's
    stats (keys None: a source that doesn't count them), `threads` at once. A table group's: every member's snapshot
    rows (each table once, one query), its events after each member's own position, its keys by member."""
    from concurrent.futures import ThreadPoolExecutor

    def one(n):
        snap = snapshot_of(prev, n, extra)
        st = snap.get("snapshot_table")
        tables = sorted({t for t in (st.values() if isinstance(st, dict) else [st]) if t})
        rows = int(session.sql("SELECT " + " + ".join(f"(SELECT count(*) FROM {t})" for t in tables)).collect()[0][0]
                   if len(tables) > 1 else
                   session.sql(f"SELECT count(*) FROM {tables[0]}").collect()[0][0]) if tables else 0
        st = sources[n].stats(session, snap.get("position"))
        return n, (rows, st.change_rows or 0, st.changed_keys)
    from lfc_change_source import tracing
    with ThreadPoolExecutor(threads) as pool:
        return dict(pool.map(tracing.child(one), names))


def upkeep(session, schema: str, sources: dict, policy, to, into: str, threads: int = 16,
           extra: dict | None = None) -> dict:
    """Each pinned keyed table's upkeep at `to` (a position every table's silver has reached: run after step() with
    the same `to`), by lfc-routing routing.upkeep on since()'s numbers: the logs of the tables due a compaction
    compacted (lfc_change_source land.compact, one statement a log), then the tables due a checkpoint checkpointed
    (checkpoint(), the log trimmed). No source read (docs/design-no-full-refresh.md, what a checkpoint costs). extra:
    step()'s. {"compact": {name: why}, "checkpoint": {name: why}, "skipped": {name: why} (a source that counts no
    changed keys; a compaction due on a table read across logs, routing.history_fq), "compacted": rows deleted,
    "checkpointed": checkpoint()'s}. A table group's: by since()'s numbers over its members, compacted and trimmed
    each member up to its own position (`to` member positions)."""
    from lfc_change_source import land
    from lfc_change_source.group_log import kind_of, staged_by_gateway
    if staged_by_gateway(sources.values()):   # compact cuts the log by sequence: not on the version bound yet
        raise ValueError("upkeep (compact cuts the log by sequence) isn't on the version bound yet: no upkeep for a "
                         "gateway round")
    from lfc_routing import routing

    from .silver import SUFFIX
    sources = _keyed(sources)
    prev = load(session, schema)
    # pinned only: a table observe() still holds may have no snapshot yet, and its view is recreated without a position
    names = [n for n in sources if n in prev and sources[n].keys and prev[n][0].get("why") != "observing"
             and prev[n][0].get("method") != "append"]   # appended until step() rebuilds it by its whole row
    due: dict = {"compact": {}, "checkpoint": {}}
    skipped: dict = {}
    # a table with a history table counts as history, whichever runner made it (planned's too)
    kept = {r[1].lower() for r in session.sql(f"SHOW TABLES IN {schema} LIKE '*{SUFFIX}'").collect()}
    for n, (rows, events, keys) in since(session, sources, prev, names, threads, extra).items():
        if keys is None:
            skipped[n] = "its source counts no changed keys"
            continue
        history = silver.has_history(sources[n]) and (
            policy.history == "all" or n in policy.history or bool(prev[n][0].get("history"))
            or f"{n}{SUFFIX}".lower() in kept)   # names come back lowercased; a whole-row table keeps none
        what, why = routing.upkeep(rows, events, keys, policy, prev[n][0].get("silver") or "", history)
        if what == "compact" and getattr(sources[n], "whole_row", False):   # no key to keep a last of: its log
            due["checkpoint"][n] = f"compaction due ({why}); keyed by its whole row, so a checkpoint (the log trimmed)"
        elif what == "compact" and sources[n].fq.lstrip().startswith("("):   # several logs: no one table to compact
            skipped[n] = f"compaction due ({why}), but it reads several logs"
        elif what:
            due[what][n] = why
    compacted = 0
    for fq, dests in _by_log(sources, due["compact"], to).items():
        compacted += land.compact(session, fq, dests, kind_of(to), None) or 0
    if due["compact"]:   # the counts after the compaction, so the next round's rate isn't read as zero
        state = load(session, schema)
        save(session, schema, {n: state[n][0] for n in due["compact"]}, counts(session, {n: sources[n] for n in
                                                                                       due["compact"]}), state[names[0]][2])
    ck = checkpoint(session, schema, sources, to, into, list(due["checkpoint"]), threads=threads, extra=extra) \
        if due["checkpoint"] else {"tables": 0, "seconds": 0.0, "trimmed": 0}
    return {**due, "skipped": skipped, "compacted": compacted, "checkpointed": ck}

def rebuild(session, schema: str, sources: dict, names: list, to, threads: int = 16,
            extra: dict | None = None) -> list:
    """`names` built again by the route each keeps (the last round's state): from its snapshot (a checkpoint's, once
    there is one) and the log up to `to`; a MERGE table built, a view made again, a shared table's group rebuilt with
    every member (_move's builds). An AUTO CDC table is its pipeline's and an appended one has no snapshot to start
    from: left out. Run after step() with the same `to`. The names built."""
    sources = _keyed(sources)
    prev = load(session, schema)
    tables = {}
    for n, s in sources.items():
        r = prev.get(n, ({},))[0]
        if r.get("silver"):
            method, only = silver.method_of(s, r["silver"])
            tables[n] = silver.Table(s, method, only, group=r.get("group") or "",
                                     history=bool(r.get("history")) and silver.has_history(s),
                                     **snapshot_of(prev, n, extra))
    mine = [n for n in names if n in tables and tables[n].method not in ("auto_cdc", "append")]
    _move(session, schema, tables, [(n, None, {"silver": prev[n][0]["silver"]}) for n in mine], prev, to, threads)
    return mine


def _its_rows(src) -> str:
    """A table's rows in a shared group's table, as a WHERE: its destination, a table group's every member's."""
    dests = src.destinations if hasattr(src, "members") else [src.destination]
    return f"destination = {silver._lit(dests[0])}" if len(dests) == 1 else \
        f"destination IN ({', '.join(silver._lit(d) for d in dests)})"


def _to_append(session, schema: str, tables: dict, prev: dict, to, threads: int) -> None:
    """Keyless tables on their first round as append (after observe's view, or a route's object from before): the
    view or table of the name dropped, its rows out of a group it was in, then built from its snapshot and the log."""
    if not tables:
        return
    for n, t in tables.items():
        old = prev.get(n, ({},))[0]
        if old.get("silver") == "shared":
            g = silver._target(schema, silver.SHARED.format(group=old.get("group") or "0"))
            session.sql(f"DELETE FROM {g} WHERE {_its_rows(t.src)}").collect()
    _drop(session, schema, list(tables), "VIEW")
    silver._drop_tables(session, schema, list(tables))
    silver.appended(session, tables, schema, to, threads, first=True)


def _drop_histories(session, schema: str, names: list) -> None:
    """Each name's MERGE-built history (<name>__history: a table, or the ENDS form's view over <name>__history_versions
    and <name>__history_ends) dropped: a table moving to AUTO CDC gets its history from the pipeline, which makes its
    own streaming table under <name>__history and refuses the name while a table holds it."""
    from . import history
    hist = [n + silver.SUFFIX for n in names]
    if not hist:
        return
    _drop(session, schema, hist, "VIEW")
    silver._drop_tables(session, schema, hist + [h + s for h in hist
                                                for s in (history.VERSIONS_SUFFIX, history.ENDS_SUFFIX)])


def _move(session, schema: str, tables: dict, moves: list, prev: dict, to, threads: int) -> None:
    """Each moved table into its new method, from the log: the other methods' objects of that name dropped, rows
    leaving a group deleted from it, a group a table joins rebuilt."""
    if not moves:
        return
    by_new: dict = {}
    for n, old, new in moves:
        by_new.setdefault(new["silver"], []).append(n)
        if old and old.get("silver") == "shared" and new["silver"] != "shared" \
                and old.get("method") != "append":   # out of its group (an appended table was never in one)
            g = silver._target(schema, silver.SHARED.format(group=old.get("group") or "0"))
            session.sql(f"DELETE FROM {g} WHERE {_its_rows(tables[n].src)}").collect()
    views = by_new.get("view", [])
    merges = by_new.get("merge_round", []) + by_new.get("merge_changed", [])
    autos = by_new.get("auto_cdc", [])
    joined = {tables[n].group or "0" for n in by_new.get("shared", [])}
    silver._drop_tables(session, schema, views)   # a view takes the name: a table of it goes
    _drop(session, schema, merges, "VIEW")         # a table takes the name: a view of it goes
    for n in autos:   # the pipeline makes its own streaming table: whatever had the name goes
        _drop(session, schema, [n], "VIEW")
    silver._drop_tables(session, schema, autos)
    _drop_histories(session, schema, autos)
    if views:
        silver.views(session, {n: tables[n] for n in views}, schema, threads, to)
    if merges:
        silver.build(session, {n: tables[n] for n in merges}, schema, to, threads)
    for g in sorted(joined):   # a group a table joined: rebuilt with all its members
        members = {n: t for n, t in tables.items() if t.method == "shared" and (t.group or "0") == g}
        silver.build_shared(session, members, schema, to, threads)


def plan(config, session=None, check: bool = False, coefficients=None, epoch=None):
    """A flowthrough config's setup plan, a dry run that creates nothing (flowthrough_plan.plan)."""
    from . import flowthrough_plan
    return flowthrough_plan.plan(config, session, check=check, coefficients=coefficients, epoch=epoch)
