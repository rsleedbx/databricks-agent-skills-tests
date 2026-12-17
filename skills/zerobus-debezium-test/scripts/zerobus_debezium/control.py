"""control: a route's control tables, the ones the FlowThrough dashboard's config pages read (lfc-log-silver's
routing.lvdash.json: Plan, Decisions, Plan history, Introspection, Runs), in the route's own schema. At its start the
route introspects the source through its UC connection (lfc_source_catalog.history: introspection_runs, its schema and
statistics) and runs routing round 1 (lfc_routing.rounds: routing_plan, each table's role, class, cell, snapshot
method, log and key); then it records the producer's start (cdc_runs), each snapshot (snapshot_runs) and the start
of the silver rounds (ingestion_runs). The same tables lfc-routing's bundle fills, so one dashboard reads both.

    for q in control.ddl("`c`.`s`"): wh.sql(q)
    control.introspect(wh, "`c`.`s`", "my-conn", "cockroachdb", "tpcc", "public")
    plan = control.plan(wh, "`c`.`s`", "my-conn", "`c`.`s`.`cdc_log`", "dbz_x.public.")
"""
from __future__ import annotations

import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SKILLS = os.path.join(HERE, "..", "..", "..")
for dep in ("lfc-source-catalog", "lfc-routing", "lfc-source-statschema"):   # a checkout: the sibling skills' packages
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))

from lfc_routing import ingest, provisional, rounds, snapshots, tables  # noqa: E402
from lfc_source_catalog import history  # noqa: E402


def _lit(v) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return str(v)
    return "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"


def ddl(schema: str) -> list:
    """Every control table the config pages read, made if missing, in schema (quoted catalog.schema)."""
    return [*history.ddl(schema), *tables.ddl(schema), *rounds.ddl(schema), *snapshots.ddl(schema),
            *provisional.ddl(schema), *ingest.ddl(schema)]


def _next(wh, table: str, col: str = "n") -> int:
    return int(wh.sql(f"SELECT coalesce(max({col}), 0) + 1 FROM {table}").collect()[0][0])


def introspect(wh, schema: str, source: str, engine: str, database: str, src_schema: str, service: str = "",
               by: str = "route", connection: str | None = None) -> list:
    """An introspection of the source asked for and run on the warehouse (remote_query): the runs' rows
    (introspection_runs). source: its UC connection's name, or (connection given) a name of its own, no dot in it,
    read through that connection (an n:1 run's sources, one connection reaching them all)."""
    n = _next(wh, f"{schema}.{history.REQUEST}")
    wh.sql(f"INSERT INTO {schema}.{history.REQUEST} VALUES ({n}, {_lit(source)}, {_lit(engine)}, {_lit(database)}, "
           f"{_lit(src_schema)}, {_lit(by)}, current_timestamp(), 'the route''s start', {_lit(service or None)})")
    return history.run_pending(wh, schema, via="remote_query",
                               connection_for=(lambda s: connection) if connection else None)


def introspect_all(wh, schema: str, sources: list, engine: str, by: str = "route", connection: str | None = None) -> list:
    """Every source's introspection asked for, then run together (history.run_pending: several sources at a time):
    sources [(source, database, source schema, service)], each its own name (no dot) read through `connection`. The
    runs' rows (introspection_runs)."""
    n = _next(wh, f"{schema}.{history.REQUEST}")
    vals = ", ".join(f"({n + k}, {_lit(src)}, {_lit(engine)}, {_lit(db)}, {_lit(sch)}, {_lit(by)}, current_timestamp(), "
                     f"'the run''s start', {_lit(svc or None)})" for k, (src, db, sch, svc) in enumerate(sources))
    wh.sql(f"INSERT INTO {schema}.{history.REQUEST} VALUES {vals}")
    return history.run_pending(wh, schema, via="remote_query",
                               connection_for=(lambda s: connection) if connection else None)


def plan(wh, schema: str, source: str, log: str, prefix: str, by: str = "route", policy: dict | None = None,
         tables: list | None = None) -> dict:
    """The next routing round asked for and run: the plan from the source's latest introspection and what its
    destinations (prefix: schema-qualified, "dbz_x.public.") showed in log (routing_plan, routing_decisions)."""
    return plan_sources(wh, schema, {source: {"log": log, "prefix": prefix, "tables": tables}}, by, policy)


def plan_sources(wh, schema: str, sources: dict, by: str = "route", policy: dict | None = None) -> dict:
    """The next routing round over every source of a run ({source: {"log": its change log, "prefix": its
    destinations' prefix, "tables": the tables in scope}}, each source introspected): one plan, each table a group of
    every source's copy (lfc_routing.shapes.classify_many)."""
    n = _next(wh, f"{schema}.routing_iteration")
    wh.sql(f"INSERT INTO {schema}.routing_iteration VALUES ({n}, {_lit(by)}, current_timestamp(), 'the run''s round')")
    return rounds.run_round(wh, schema, sources, n=n, policy=policy)


def capture_run(wh, schema: str, source: str, log: str, tables_n: int, action: str, status: str,
                error: str = "") -> None:
    """The producer's start (or restart), as cdc_runs records a provisional capture's."""
    run = _next(wh, f"{schema}.{provisional.RUNS}", "run")
    wh.sql(f"INSERT INTO {schema}.{provisional.RUNS} VALUES ({run}, {_lit(source)}, current_timestamp(), {_lit(action)}, "
           f"{_lit(status)}, {_lit(error or None)}, {_lit(log)}, {int(tables_n)}, NULL, NULL, NULL)")


def snapshot_runs(wh, schema: str, source: str, method: str, got: dict, positions: dict) -> None:
    """Each table's snapshot (workspace.snapshot's result) with the position the log applies after."""
    vals = []
    for t, table in got["tables"].items():
        p = positions.get(t)
        vals.append(f"({_lit(source)}, {_lit(t)}, current_timestamp(), {_lit(method)}, {_lit(got.get('state'))}, "
                    f"{_lit(got.get('error'))}, {_lit(table)}, {_lit(p.kind if p else None)}, {_lit(p.value if p else None)}, "
                    f"{_lit((got.get('rows') or {}).get(t))}, {_lit(got.get('seconds'))}, NULL)")
    if vals:
        wh.sql(f"INSERT INTO {schema}.{snapshots.RUNS} VALUES " + ", ".join(vals))


def ingestion_run(wh, schema: str, source: str, plan_round: int, log: str, snaps: dict, status: str = "ok",
                  error: str = "") -> None:
    """The silver rounds' start: the plan round they follow, the log and each table's snapshot."""
    run = _next(wh, f"{schema}.{ingest.RUNS}", "run")
    wh.sql(f"INSERT INTO {schema}.{ingest.RUNS} VALUES ({run}, {_lit(source)}, current_timestamp(), {_lit(status)}, "
           f"{_lit(error or None)}, {int(plan_round)}, {_lit(json.dumps([log]))}, {_lit(json.dumps(snaps))})")
