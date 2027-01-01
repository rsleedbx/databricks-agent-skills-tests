"""routing_policy: the run's routing decisions: the policy each source takes, the plan the routing round gets, and
the silver cell each table is kept by (decide, plan_policy, chosen_cells, dashboard_first)."""

from __future__ import annotations

import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..")
SKILLS = os.path.join(SCRIPTS, "..", "..")
for dep in ("lfc-routing", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))   # a checkout: the sibling skills' packages

from lfc_log_silver import dashboard  # noqa: E402
from lfc_routing import rounds  # noqa: E402
from lfc_routing.routing import Policy  # noqa: E402
from zerobus_debezium import control, harness_run, snaps, synth_source  # noqa: E402

def policy(v: harness_run.Vm, srcs: dict) -> Policy:
    """AUTO CDC where the run chose it (SILVER=pipeline, a placement's), else the plan's cell (SILVER=merge), every
    keyed table's history kept (--plan: its scd2 tables'), through routing."""
    return snaps.policy(v.s.engine, v.s.snap, v.log_table,
                           history="all" if getattr(v, "hist", None) is None else sorted(v.hist),
                           silver_chosen=chosen_cells(v, srcs))


def plan_policy(v: harness_run.Vm) -> dict:
    """The routing policy's settings the run decides, for its routing round (control.plan_sources), as the routes'
    plan_policy: its engine; its snapshot method for the big tables (--snap: qbc, jdbc), the small ones (at most
    --small-max-bytes) by the planner's size rule (remote_query), and an export (files, object_store) every table's;
    whether a keyless table's changes carry before images; the tables whose history is kept; each table's silver
    method where the run chose it (SILVER=pipeline, a placement's: auto_cdc; SILVER=merge: none, the planner's
    cell: shared, view, merge_round, merge_changed), so the plan, and the dashboard, say what the run does."""
    s = v.s
    out = {"engine": s.engine, "snapshot_method": snaps.SNAP_METHOD.get(s.snap, s.snap),
           "keyless_whole_row": bool(s.before or synth_source.keyless_before(v)),
           "history": "all" if getattr(v, "hist", None) is None else sorted(v.hist),
           "silver_chosen": {t.lower(): m for t, m in chosen_cells(v, v.tables).items()}}
    if s.small_max_bytes:
        out["snapshot_small_bytes"] = s.small_max_bytes
    if s.snap not in PLANNED_SNAPS:   # the source's export: one for every table
        out["snapshot_small"] = ""
    return out


PLANNED_SNAPS = ("qbc", "jdbc", "remote_query")   # taken table by table as the plan says (plan_snapshots)


def decide(v: harness_run.Vm) -> dict | None:
    """One decider, as the routes have it: at the first call the control tables in the run's schema (control.ddl,
    what the dashboard's Plan, Decisions, Introspection and Runs pages read), each source introspected once through
    the run's UC connection and its producer's start recorded; then every call a routing round over every source
    (control.plan_sources), whose plan the silver round carries out (routing.from_plan). None without a connection
    (an engine no UC connection reads): silver plans by its policy, as before."""
    if not v.conn:
        return None
    s, first = v.s, not getattr(v, "decided", False)
    if first:
        for q in control.ddl(v.T):
            v.wh.sql(q)
        runs = control.introspect_all(   # every source's at once (several at a time), not one after another
            v.wh, v.T, [(harness_run.source_label(v, db.i), harness_run.PDB if s.engine == "oracle" else db.database, db.schema,
                         harness_run.PDB if s.engine == "oracle" else "") for db in v.dbs], s.engine, by=v.me, connection=v.conn)
        bad = [r for r in runs if r.get("status") != "ok"]
        if bad:
            raise RuntimeError(f"introspection of {bad[0].get('source')}: {bad[0].get('error')}")
        for db in v.dbs:
            control.capture_run(v.wh, v.T, harness_run.source_label(v, db.i), v.log_table, len(v.tables), "start", "ok")
        v.decided = True
    pol = plan_policy(v)
    plan = control.plan_sources(v.wh, v.T, {harness_run.source_label(v, db.i): {"log": v.log_table, "prefix": f"{v.destp[db.i]}.",
                                                                     "tables": list(v.tables)}
                                            for db in v.dbs}, by=v.me, policy=pol)
    summary, problems = rounds.plan_check(plan, v.tables, pol)   # the plan checked before anything is built on it
    v.claim(f"plan-{plan.get('round')}", not problems, summary + "".join(f"; {p}" for p in problems))
    if first:
        for db in v.dbs:
            control.ingestion_run(v.wh, v.T, harness_run.source_label(v, db.i), int(plan.get("round") or 0), v.log_table, {})
        dashboard_first(v)
    return plan


def dashboard_first(v: harness_run.Vm, again: bool = False) -> None:
    """The run's one dashboard on its schema (lfc_log_silver.dashboard.over: its routing tables, its n:1 views, each
    source's silver state as views once they're there) as soon as its first plan is there, so the plan is seen
    before the snapshot; again: after the first silver round, for the silver state's views. Never fails the run."""
    if not v.s.dashboard:
        return
    had = v.n.schema in v.dashboards
    try:   # SILVER_BY=group: the silver state is in the run's schema itself, no views over the sources' to make
        v.dashboards[v.n.schema] = (
            dashboard.deploy(v.api, v.wh.id, v.s.catalog, v.n.schema, log=v.log_table) if v.s.silver_by == "group"
            else dashboard.over(v.api, v.wh.id, v.s.catalog, v.n.schema, harness_run.silver_schemas(v), v.log_table))
    except Exception as x:  # noqa: BLE001 -- said; the next call tries again
        v.log(f"dashboard skipped: {type(x).__name__}: {str(x)[:300]}")
        return
    if not had:
        v.link(f"dashboard {v.s.catalog}.{v.n.schema}", v.dashboards[v.n.schema])


def chosen_cells(v: harness_run.Vm, tables) -> dict:
    """{table: its silver cell} where the run chose it: SILVER=pipeline every table auto_cdc; a placement each group's
    (auto_cdc or merge_round); SILVER=merge none: the planner's cell (shared, view, merge_round, merge_changed)."""
    if v.s.silver == "composite":
        return {t: "auto_cdc" if harness_run.piped(v, t) else "merge_round" for t in tables}
    return {t: "auto_cdc" for t in tables} if v.s.silver == "pipeline" else {}
