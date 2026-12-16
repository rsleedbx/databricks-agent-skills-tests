"""rounds: routing's step 4, a classify round from the tables (docs/design-intelligent.md, "The steps"). A person adds a
row to routing_iteration (n + 1) when the decisions are done; a job with a table update trigger on it runs run_round():
each source's latest introspection (lfc_source_catalog.history), what its change log showed since the last round
(counted by destination, kept in routing_observed), the overrides in routing_decisions, then classify with the
repeating tables grouped (shapes.classify_many), appended to routing_plan as round n with the introspection runs it
came from. Nothing is overwritten.

    from lfc_routing import rounds
    rounds.run_round(session, "`c`.`s`", {"pg1": {"log": "`c`.`s`.cdc_log", "prefix": "pg1.tpch1."}})
"""
from __future__ import annotations

import json
import time

from . import shapes, tables

OBSERVED = "routing_observed"


def observed(prev: dict, got: dict, now: float, logs: dict | None = None, round_: int | None = None) -> dict:
    """What the change logs showed this round, as routing's classify reads it (lfc_routing.classify, `observed`):
    {round, at, seconds, tables: {name: {log, events, events_per_s}}}. prev: load()'s last round, got: counts() now;
    a table first seen has no rate yet (0). Plain data: written as a file, a round replays from it."""
    seconds = [now - prev[n][2] for n in got if n in prev]
    tables = {}
    for n in sorted(set(got) | set(logs or {})):
        e = got.get(n, 0)
        rate = max(0, e - prev[n][1]) / max(now - prev[n][2], 1e-9) if n in prev else 0.0
        tables[n] = {"log": (logs or {}).get(n), "events": e, "events_per_s": rate}
    return {"round": round_, "at": round(now, 3), "seconds": round(max(seconds), 3) if seconds else None,
            "tables": tables}
def steady(rates: dict, history: dict, before: dict, fast: float, rounds: int) -> tuple:
    """The rates a round classifies by, so a table's speed changes in the plan only after `rounds` rounds in a row at
    its new speed (a move rebuilds its silver table; a burst shouldn't move it out and back). rates: {table: this
    round's events a second}; history: {table: the rounds before's, oldest first}; before: {table: "slow" or "fast",
    its speed in the plan in force}; fast: Policy.fast_events_per_s. A table held gets a rate on its old side of
    `fast`. (rates, {table: why it was held})."""
    out, why = dict(rates), {}
    if rounds <= 1:
        return out, why
    for t, r in rates.items():
        was = before.get(t)
        now = "fast" if r >= fast else "slow"
        if was not in ("slow", "fast") or now == was:
            continue
        recent = list(history.get(t) or [])[-(rounds - 1):] + [r]
        at_new = sum(1 for x in recent if (x >= fast) == (now == "fast"))
        if at_new < rounds:
            out[t] = min(r, fast * 0.99) if was == "slow" else max(r, fast)
            why[t] = (f"{now} for {at_new} of the last {rounds} rounds ({r:,.2f} changes/s): stays {was} until "
                      f"{rounds} in a row")
    return out, why


def _history(rows: list) -> dict:
    """{source.tbl: [events a second between each two rounds, oldest first]} from routing_observed rows (round, source,
    tbl, events, at)."""
    by: dict = {}
    for r in sorted(rows, key=lambda r: int(r["round"])):
        by.setdefault(f"{r['source']}.{r['tbl']}", []).append((int(r["events"]), float(r["at"])))
    return {k: [max(0, b[0] - a[0]) / max(b[1] - a[1], 1e-9) for a, b in zip(v, v[1:])] for k, v in by.items()}


def ddl(schema: str) -> list:
    return [f"CREATE TABLE IF NOT EXISTS {schema}.{OBSERVED} (round INT, source STRING, tbl STRING, log STRING, "
            "events BIGINT, at DOUBLE) COMMENT 'lfc_routing: each round''s event count a table in its log'"]


def _lit(v) -> str:
    return "NULL" if v is None else "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"


def _dicts(rs) -> list:
    return [r.asDict() if hasattr(r, "asDict") else dict(r) for r in rs]


def run_round(session, schema: str, sources: dict, n: int | None = None, now: float | None = None,
              policy: dict | None = None) -> dict:
    """Round n (routing_iteration's latest when None) for {source: {"log": quoted log, "prefix": its destinations'
    prefix (pg1.tpch1.)}}: returns the plan (with "groups" and "introspection_runs"). policy: routing.Policy fields
    for this round (snapshot_small_bytes, ...), under the decisions'."""
    from lfc_source_catalog import history
    now = now or time.time()
    if n is None:
        n = tables.latest_round(_dicts(session.sql(f"SELECT n FROM {schema}.routing_iteration").collect()))
    docs, runs = {}, {}
    for src in sources:
        got = _dicts(session.sql(f"SELECT run FROM {schema}.{history.RUNS} WHERE source = {_lit(src)} AND status = 'ok' "
                                 "ORDER BY run DESC LIMIT 1").collect())
        if not got:
            raise ValueError(f"{src}: no introspection run yet")
        runs[src] = int(got[0]["run"])
        docs[src] = history.latest(session, schema, src, runs[src])
    # what each log showed: events a table now, against the last round's counts
    prev_rows = _dicts(session.sql(f"SELECT o.source, o.tbl, o.events, o.at FROM {schema}.{OBSERVED} o WHERE o.round = "
                                   f"(SELECT max(round) FROM {schema}.{OBSERVED} WHERE round < {int(n)})").collect())
    prev = {f"{r['source']}.{r['tbl']}": ({}, int(r["events"]), float(r["at"])) for r in prev_rows}
    got, logs = {}, {}
    for src, s in sources.items():
        # case-insensitive: a log's destinations can spell a table another way than the source's catalog (Oracle's
        # are upper case); each count goes under the introspected name, which the groups key on
        rows = _dicts(session.sql(f"SELECT destination, count(*) AS n FROM {s['log']} WHERE lower(destination) LIKE "
                                  f"{_lit(s['prefix'].lower() + '%')} GROUP BY destination").collect())
        names = {}
        for t in docs[src][0].get("tables") or []:
            got[f"{src}.{t['name']}"], logs[f"{src}.{t['name']}"] = 0, s["log"]
            names[t["name"].lower()] = t["name"]
        for r in rows:
            tbl = r["destination"][len(s["prefix"]):]
            k = f"{src}.{names.get(tbl.lower(), tbl)}"
            got[k] = got.get(k, 0) + int(r["n"])
    obs = observed(prev, got, now, logs, round_=n)
    decisions = tables.decisions(_dicts(session.sql(f"SELECT * FROM {schema}.routing_decisions").collect()))
    if policy:
        decisions["policy"] = {**policy, **(decisions.get("policy") or {})}
    held = _steady(session, schema, n, obs, decisions)   # a speed change only after steady_rounds rounds in a row
    plan = shapes.classify_many(docs, observed=obs, decisions=decisions)
    for k, w in held.items():   # the plan says why a table kept its speed
        r = (plan["tables"].get(k.split(".", 1)[1]) or {}).get("route")
        if r is not None:
            r["why"] = "; ".join(x for x in (r.get("why"), w) if x)
    plan["introspection_runs"] = runs
    session.sql(f"DELETE FROM {schema}.{OBSERVED} WHERE round = {int(n)}").collect()   # a round run again counts again
    vals = [f"({int(n)}, {_lit(k.split('.', 1)[0])}, {_lit(k.split('.', 1)[1])}, {_lit(logs.get(k))}, {e}, {now:.3f})"
            for k, e in got.items()]
    for i in range(0, len(vals), 500):
        session.sql(f"INSERT INTO {schema}.{OBSERVED} VALUES " + ", ".join(vals[i:i + 500])).collect()
    # every planned table a row in routing_decisions (all NULL: the plan's), so a person or Genie updates its row
    have = {r["tbl"] for r in _dicts(session.sql(f"SELECT tbl FROM {schema}.routing_decisions").collect())}
    new = [t for t in sorted(plan["tables"]) if t not in have]
    if new:
        session.sql(f"INSERT INTO {schema}.routing_decisions (tbl) VALUES " + ", ".join(f"({_lit(t)})" for t in new)).collect()
    rows = tables.plan_rows(plan, round_=n)
    tables.migrate(session, schema)   # a routing_plan from before a column was added
    session.sql(f"DELETE FROM {schema}.routing_plan WHERE round = {int(n)}").collect()
    cols = tables.PLAN_COLUMNS
    for i in range(0, len(rows), 200):
        session.sql(f"INSERT INTO {schema}.routing_plan ({', '.join('`' + c + '`' for c in cols)}) VALUES " + ", ".join(
            "(" + ", ".join(_sql(r[c]) for c in cols) + ")" for r in rows[i:i + 200])).collect()
    return plan


def _steady(session, schema: str, n: int, obs: dict, decisions: dict) -> dict:
    """steady() on this round's observed rates (obs, changed in place): the rounds before's rates from routing_observed
    and each table's speed in the plan in force (routing_plan's latest round before n). {source.tbl: why held}."""
    from .classify import policy as policy_of
    pol = policy_of(decisions)
    if pol.steady_rounds <= 1:
        return {}
    before = {r["tbl"].lower(): str(r["class"] or "").rsplit("_", 1)[-1] for r in _dicts(session.sql(
        f"SELECT tbl, class FROM {schema}.routing_plan WHERE round = (SELECT max(round) FROM {schema}.routing_plan "
        f"WHERE round < {int(n)})").collect())}
    if not before:
        return {}
    rows = _dicts(session.sql(f"SELECT round, source, tbl, events, at FROM {schema}.{OBSERVED} WHERE round IN (SELECT "
                              f"DISTINCT round FROM {schema}.{OBSERVED} WHERE round < {int(n)} ORDER BY round DESC "
                              f"LIMIT {int(pol.steady_rounds)})").collect())
    t = obs.get("tables") or {}
    rates = {k: float(v["events_per_s"] or 0) for k, v in t.items()}
    got, why = steady(rates, _history(rows), {k: before.get(k.split(".", 1)[1].lower()) for k in rates},
                      pol.fast_events_per_s, pol.steady_rounds)
    for k in why:
        t[k]["events_per_s"] = got[k]
    return why


def _sql(v) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return str(v)
    if isinstance(v, (list, tuple)):
        return "array(" + ", ".join(_lit(x) for x in v) + ")"
    if isinstance(v, dict):
        return _lit(json.dumps(v))
    return _lit(v)
