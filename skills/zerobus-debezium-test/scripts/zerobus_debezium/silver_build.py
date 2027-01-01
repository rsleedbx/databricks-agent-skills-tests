"""silver_build: a run's silver: the FlowThrough rounds over every source (by source or by table group), the gold
materialized view, the union views over the sources, and OPTIMIZE."""

from __future__ import annotations

import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..")
SKILLS = os.path.join(SCRIPTS, "..", "..")
for dep in ("lfc-change-source", "lfc-routing", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))   # a checkout: the sibling skills' packages

from lfc_change_source import comments, tracing  # noqa: E402
from lfc_change_source.cdc_log import TEXT  # noqa: E402
from lfc_log_silver import flowthrough, silver, round as silver_round  # noqa: E402
from lfc_log_silver.history import SUFFIX as HIST_SUFFIX  # noqa: E402
from lfc_routing import routing  # noqa: E402
from zerobus_debezium import (
    change_sources,
    destination,
    harness_run,
    routing_policy,
    run_claims,
    schema_document,
    silver_pipeline,
)  # noqa: E402

def prepare_gold(v: harness_run.Vm) -> None:
    """gold_sql from the model's gold file (the -multi one for several sources): a materialized view over the run's
    schema, whose tables are each source's silver merged (union_views)."""
    gm = v.gold_file if v.s.nsrc == 1 else v.gold_file.replace(".sql", "-multi.sql")
    if v.gold_file and os.path.exists(gm):
        head = {k: val for k, val in re.findall(r"^-- (\w+): *(.*)$", open(gm).read(), re.M)}

        def body(f):
            return "\n".join(x for x in open(f).read().splitlines() if not x.startswith("--")).strip().rstrip(";")
        v.gold, v.gold_q = head["name"], body(v.gold_file)
        cb = f" CLUSTER BY ({head['cluster_by']})" if head.get("cluster_by") else ""
        v.gold_sql = (f"CREATE OR REFRESH MATERIALIZED VIEW {v.gold}{cb}\n  COMMENT "
                      f"'{head.get('comment', '').replace(chr(39), chr(39) * 2)}'\nAS {body(gm)}")
    else:
        v.observe("gold", f"no models/{v.s.model}-gold{'-multi' if v.s.nsrc > 1 else ''}.sql: no gold for this model")


@tracing.traced()
def feed_moved(v: harness_run.Vm, tos: dict) -> None:
    """A moved table's own log gets the shared log's events for it after the source's last round position and up to
    this one's (tos) that it lacks (the same destination, position and idempotency key), looking back v.replay from
    its newest: an event that lands late, below one copied already, still comes, and a checkpoint's trim (at or before
    the last position) stays. One statement a table and source, only once a table moved."""
    lx, ox = (v.seqx.replace("value:", f"{a}.value:") for a in ("l", "o"))
    # its newest, less the replay window; a text kind (Oracle's scn_rs) has none, so only the last round's position
    # bounds it below (an event landing late, below the newest copied, still comes; the anti-join drops the rest)
    newest = ("" if v.e.seq in TEXT else
              f" AND {{lx}} > (SELECT coalesce(max({v.seqx}), 0) FROM {{fq}} WHERE destination = '{{d}}') - {v.replay}")
    for t, fq in v.moved.items():
        for db in v.dbs:
            d, to = f"{v.destp[db.i]}.{t}", tos[db.i].value
            lo = f" AND {lx} > {harness_run.lit(v, v.last_to[db.i].value)}" if db.i in v.last_to else ""
            v.wh.sql(f"INSERT INTO {fq} SELECT l.* FROM {v.log_table} l LEFT ANTI JOIN {fq} o ON o.destination = "
                     f"l.destination AND {ox} = {lx} AND o.idempotency_key <=> "
                     f"l.idempotency_key WHERE l.destination = '{d}' AND {lx} <= {harness_run.lit(v, to)}"
                     f"{newest.format(lx=lx, fq=fq, d=d)}{lo}")


@tracing.traced()
def union_views(v: harness_run.Vm) -> None:
    """The run's schema: <t> and <t><hs> as views of every source's silver, with _source (the
    checks and gold read them); made again only when the columns or their types changed (a view keeps the types it
    was made with: a column retyped wider on one source would not fit it). An --observe round has no history and no
    keyless table yet: their views wait for the round that pins the plan."""
    cols = {t["name"]: [(c["name"], harness_run.db_type(c)) for c in t["columns"]] for t in harness_run.schema_tables(v)}
    observed = getattr(v, "observed", set())   # tables a schema observed this round (any source's)
    if cols == v.view_cols and not observed:
        return
    keyed = {t["name"] for t in harness_run.schema_tables(v) if any(c.get("primary_key") for c in t["columns"])}
    if getattr(v, "hist", None) is not None:   # --plan: its scd2 tables' history only
        keyed &= v.hist
    for t, cs in cols.items():
        if t in getattr(v, "left_out", ()):
            continue
        names = ", ".join(f"`{c}`" for c, _ in cs)
        when = (", __START_AT.v AS __START_AT, __END_AT.v AS __END_AT" if harness_run.piped(v, t)   # AUTO CDC's: (v, o)
                else ", __START_AT, __END_AT")   # as MERGE's history has them: the position
        hist = [(f"{t}{v.hs}", f"{t}{HIST_SUFFIX}", when)] if t in keyed and t not in observed else []
        for name, frm, more in [(t, t, "")] + hist:
            parts = [f"SELECT {names}{more}, '{v.destp[db.i]}' AS _source FROM {harness_run.silver_of(v, db.i, t)}.`{frm}`"
                     for db in v.dbs]
            about = (f"zerobus_debezium: source table {t}" + (" history (SCD type 2: __START_AT, __END_AT)"
                     if more else "") + f" across the run's {len(v.dbs)} source database(s): each one's silver "
                     f"{frm} unioned, _source naming the database. Not stored; each silver schema's own comment says "
                     "how silver keeps it.")
            v.wh.sql(f"CREATE OR REPLACE VIEW {v.T}.`{name}` COMMENT '{comments.sq(about)}' AS "
                     f"{' UNION ALL '.join(parts)}")
    v.view_cols = None if observed else cols   # observed: made again, whole, once pinned


SILVER_AT_ONCE = 8   # SILVER=merge: the sources' FlowThrough steps at once (each its own silver schema)


def group_extra(v: harness_run.Vm) -> dict:
    """{table: {snapshot_table, position}} of a table group (SILVER_BY=group): each member's snapshot table and its
    position, by _source (v.extra's, a source's)."""
    out: dict = {}
    for db in v.dbs:
        for t, e in v.extra.get(db.i, {}).items():
            x = out.setdefault(t, {"snapshot_table": {}, "position": {}})
            x["snapshot_table"][v.destp[db.i]] = e.get("snapshot_table")
            x["position"][v.destp[db.i]] = e.get("position")
    return out


def group_round(v: harness_run.Vm, tos: dict, refresh: list | None = None, todo: dict | None = None) -> dict:
    """SILVER_BY=group: one FlowThrough step for every source (lfc_log_silver flowthrough.step over table groups, in
    the run's own schema): each table group's one silver table and history, every member from its own position up to
    its newest event (tos: {source: position}); refresh: those tables built again from their snapshots and the log.
    SILVER=pipeline: the run's one AUTO CDC pipeline on the step's lists (key (0, None): every table group's members,
    n:1), into todo. The step's result."""
    srcs, extra = change_sources.group_sources(v), group_extra(v)
    to = {v.destp[db.i]: tos[db.i] for db in v.dbs}
    routes = None if v.plan_now is None else routing.from_plan(v.plan_now.get("tables") or {},
                                                               {t: x.fq for t, x in srcs.items()})
    sch = harness_run.silver_of(v, 0)
    landing = getattr(v, "landing", {}).pop(getattr(v, "synth_round", None), None)   # the round this step applies
    ran = silver_round.apply_round(v.wh, sch, srcs, to, routing_policy.policy(v, srcs), extra=extra,
                                   source_columns=schema_document.group_columns(v), routes=routes, landing=landing)["plain"]
    work = ran.get("silver") or {}   # each kind's statements run, of its tables: the rest idle (lfc_log_silver silver.idle)
    v.observe(f"silver-work-{getattr(v, 'rname', '')}", "; ".join(
        f"{k} {x['done']} run of {x['tables']} table(s)" for k, x in work.items() if x.get("tables")) or "none")
    mine = [t for t in refresh or [] if t in srcs]
    if mine:   # each by its route: a shared one's group rebuilt, a view made again
        flowthrough.rebuild(v.wh, sch, srcs, mine, to, extra=extra)
    if todo is not None and (ran["auto_cdc"] or (0, None) in v.pipes):   # n:1 AUTO CDC: one pipeline, every member
        todo[(0, None)] = silver_pipeline.keep(v, (0, None), sch.replace("`", "").split(".", 1)[1], ran["auto_cdc"],
                                               mine)
    for db in v.dbs:
        v.last_to[db.i] = tos[db.i]
    return ran


@tracing.traced("silver")
def run_silver(v: harness_run.Vm, refresh: list | None = None, with_gold: bool = True) -> tuple[str, str]:
    """One FlowThrough round a source (lfc_log_silver flowthrough.step, MERGE on the warehouse, up to its newest
    event; SILVER=merge: SILVER_AT_ONCE sources at once); refresh: those tables built again from their snapshot (a checkpoint's, once there is one) and the log;
    then the run's views, and gold's refresh started in the background (with_gold; gold() checks it later):
    (COMPLETED or FAILED, the error). The last round's gold check is settled first: silver changes under it."""
    run_claims.settle(v)
    change_sources.settle_silver_by(v)
    t0 = time.time()
    v.observed, v.left_out = set(), set()   # --observe: the tables observed this round, the keyless ones left out
    try:
        harness_run.own_logs(v)   # a placement's own bronze, before the round's copy into it
        tos = change_sources.uptos(v)   # first: a moved log holds every event up to them
        todo = {}   # SILVER=pipeline: {(source, shard): (pipeline id, tables to fully refresh)}
        v.plan_now = routing_policy.decide(v)   # one routing round over every source: what this round carries out
        feed_moved(v, tos)
        if v.s.silver_by == "group":   # one step: every source a member of each table group
            group_round(v, tos, refresh, todo)

        def one_source(db):   # a source's FlowThrough step (its shards' at once)
            every, to, first = change_sources.with_fk_actions(v, db.i, change_sources.sources(v, db.i)), tos[db.i], db.i not in v.last_to
            cols = schema_document.source_columns(v, db)   # once a source a round: a drop its schema shows

            def part(k, names, db=db, every=every, to=to, first=first, cols=cols):   # a shard's step (one, without SPLIT)
                sch, srcs = harness_run.silver_of(v, db.i, names[0]), {t: every[t] for t in names}
                if first:
                    v.wh.sql(f"CREATE SCHEMA IF NOT EXISTS {sch} COMMENT 'Silver of source {db.i}"
                             f"{'' if len(harness_run.silver_parts(v)) == 1 else f', shard {k}'} (lfc_log_silver; "
                             f"zerobus_debezium.vm run {v.n.epoch})'")
                routes = None if v.plan_now is None else routing.from_plan(
                    v.plan_now.get("tables") or {}, {t: x.fq for t, x in srcs.items()})   # each table's group's route
                ran = silver_round.apply_round(v.wh, sch, srcs, to, routing_policy.policy(v, srcs), extra=v.extra[db.i],
                                               observe_rounds=v.s.observe, source_columns=cols, routes=routes)["plain"]
                if "observing" in ran:   # decided a schema: another (pinned, or keyless only) takes its route
                    v.observed |= set(srcs)
                    v.left_out |= set(ran["left_out"])
                mine = [] if "observing" in ran else [t for t in refresh or [] if t in srcs]   # views: none built
                if mine:   # each by its route (an AUTO CDC one: its pipeline's; keyed by its whole row: MERGE)
                    flowthrough.rebuild(v.wh, sch, srcs, mine, to, extra=v.extra[db.i])
                if ran["auto_cdc"] or harness_run.key_of(v, db.i, k) in v.pipes:   # its pipeline on the lists now, what it refreshes
                    key = harness_run.key_of(v, db.i, k)
                    todo[key] = silver_pipeline.keep(v, key, sch.replace("`", "").split(".", 1)[1], ran["auto_cdc"],
                                                     mine)
                return ran
            harness_run.shards(v, part)
            v.last_to[db.i] = to
        at_once = min(SILVER_AT_ONCE, len(v.dbs)) if v.s.silver == "merge" else 1   # AUTO CDC: its deploy once
        if v.s.silver_by != "group":
            harness_run.on_sources(v, one_source, at_once)   # the first error raised once all have ended
        if todo:
            st, err = silver_pipeline.run(v, todo, v.s.silver_wait)
            if st != "COMPLETED":
                return st, err
        if v.s.silver_by != "group":   # by group: silver's tables are the run's n:1 tables, no views over sources
            union_views(v)
    except (RuntimeError, OSError, ValueError) as x:
        return "FAILED", str(x)[:400]
    v.update_s = int(time.time() - t0)
    if v.s.dashboard and not getattr(v, "dash_state", False):   # after the first silver round: its state's views
        routing_policy.dashboard_first(v, again=True)
        v.dash_state = v.n.schema in v.dashboards
    if v.gold and with_gold and not v.left_out:   # observed: a keyless table has no silver to read yet
        def refresh_gold(rname):   # a trace of its own: it can outlast its round's
            with tracing.root("gold-refresh", session=[rname]):
                t = time.time()
                v.wh.sql(v.gold_sql, catalog=v.s.catalog, schema=v.n.schema)
                return time.time() - t
        v.pending = {"future": v.bg.submit(refresh_gold, getattr(v, "rname", "")),
                     "silver_s": v.update_s}
    return "COMPLETED", ""


def optimize(v: harness_run.Vm, n: int) -> None:
    """--silver-optimize-every k: after every k-th round, OPTIMIZE silver's round tables (each __history and shared
    group table), 16 at once; its seconds observed (optimize-<n>), not in the round's."""
    from concurrent.futures import ThreadPoolExecutor
    k = v.s.silver_optimize_every
    if not k or n % k:
        return
    names = [r[0] for r in v.q(f"SELECT table_name FROM {destination.q(v.s.catalog)}.information_schema.tables "
                               f"WHERE table_schema = '{v.n.schema}' AND table_type = 'MANAGED' AND table_name RLIKE "
                               f"'__history(_ends|_versions)?$|^{silver.SHARED.split('{')[0]}'")]
    t0 = time.time()
    with ThreadPoolExecutor(16) as pool:
        list(pool.map(lambda t: v.wh.sql(f"OPTIMIZE {v.T}.`{t}`"), names))
    v.observe(f"optimize-{n}", f"{len(names)} tables OPTIMIZEd in {int(time.time() - t0)}s"
                               f"{' (reclustered: --silver-cluster)' if v.s.silver_cluster else ''}")
