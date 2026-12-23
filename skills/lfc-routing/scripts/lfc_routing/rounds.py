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
from itertools import pairwise

from . import shapes, tables

OBSERVED = "routing_observed"
OBSERVED_COLUMNS = (("round", "INT"), ("source", "STRING"), ("tbl", "STRING"), ("log", "STRING"), ("events", "BIGINT"),
                    ("at", "DOUBLE"))
OBSERVED_COMMENT = ("lfc_routing: what each routing round counted in the change logs, a row a source table a round "
                    "(appended; a round run again replaces its rows): the table's events in its log when counted. A "
                    "table's changes in a round are its events less the previous round's; the Plan page shows them as "
                    "changes last round and changes a second. Empty until the first routing round.")
OBSERVED_COMMENTS = {
    "round": "The routing round that counted (routing_plan.round, routing_iteration.n).",
    "source": "The source: its Unity Catalog connection's name, or an n:1 run's source name (as "
              "introspection_runs.source).",
    "tbl": "The source table, as the source's introspection names it (routing_plan.tbl names its table group).",
    "log": "The change log its events were counted in (catalog.schema.table); NULL when no log was found for it.",
    "events": "Every change event the log held for the table when counted, in total (not since the previous round).",
    "at": "When it was counted, as Unix epoch seconds (DOUBLE; timestamp_seconds(at) gives the time).",
}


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
def steady(proposed: dict, before: dict, history: dict, rounds: int) -> tuple:
    """The cell each table keeps this round, so a table moves to a new cell only after the plan proposed it `rounds`
    rounds in a row (a move rebuilds its silver table; a burst shouldn't move it out of its group and back).
    proposed: {table: the cell this round's numbers give}; before: {table: its cell in the plan in force}; history:
    {table: the cells proposed in the rounds before, oldest first}. ({table: the cell to keep}, {table: why held}):
    only tables held."""
    keep, why = {}, {}
    if rounds <= 1:
        return keep, why
    for t, new in proposed.items():
        old = before.get(t)
        if old is None or new == old:
            continue
        recent = list(history.get(t) or [])[-(rounds - 1):] + [new]
        n = sum(1 for c in recent if c == new)
        if n < rounds:
            keep[t] = old
            why[t] = f"proposed {new} for {n} of the last {rounds} rounds: stays {old} until {rounds} in a row"
    return keep, why


def flapping(proposed: dict, history: dict, rounds: int, changes: int) -> tuple:
    """How often each table's proposed cell changed over the last `rounds` rounds, this one included (a table whose
    numbers keep crossing a threshold and back: each move would rebuild it, and steady() holds it meanwhile).
    proposed: {table: this round's proposed cell}; history: {table: the proposed cells before, oldest first}.
    ({table: changes}, {table: why}): why only for a table with `changes` or more."""
    count, why = {}, {}
    for t, new in proposed.items():
        recent = list(history.get(t) or [])[-(rounds - 1):] + [new] if rounds > 1 else [new]
        k = sum(1 for a, b in pairwise(recent) if a != b)
        count[t] = k
        if changes > 0 and k >= changes:
            why[t] = f"flapping: its proposed cell changed {k} times in the last {len(recent)} rounds ({', '.join(recent)})"
    return count, why


def ddl(schema: str) -> list:
    cols = ", ".join(f"`{c}` {t} COMMENT '" + OBSERVED_COMMENTS[c].replace("'", "''") + "'" for c, t in OBSERVED_COLUMNS)
    return [f"CREATE TABLE IF NOT EXISTS {schema}.{OBSERVED} ({cols}) COMMENT '"
            + OBSERVED_COMMENT.replace("'", "''") + "'"]


def _lit(v) -> str:
    return "NULL" if v is None else "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"


def _dicts(rs) -> list:
    return [r.asDict() if hasattr(r, "asDict") else dict(r) for r in rs]


STATEMENT_BYTES = 4_000_000   # a statement's VALUES at most this long: well under a SQL warehouse's 16 MiB


def _inserts(head: str, vals: list, limit: int = STATEMENT_BYTES) -> list:
    """`head` VALUES vals as few statements as fit `limit` bytes each (their rows grow with tables x sources)."""
    out, part, size = [], [], 0
    for v in vals:
        if part and size + len(v) + 2 > limit:
            out.append(head + ", ".join(part))
            part, size = [], 0
        part.append(v)
        size += len(v) + 2
    return out + ([head + ", ".join(part)] if part else [])


def counts(session, sources: dict, docs: dict) -> tuple:
    """({source.table: change events}, {source.table: its log}): one GROUP BY destination query a change log, whatever
    the number of sources on it, each destination counted for the source whose prefix it starts with (any case: a
    log can spell a table another way than the source's catalog, Oracle's upper case) under the introspected name,
    which the groups key on. Every table in scope is there, 0 when its log has no event for it."""
    got, logs, names, by_len = {}, {}, {}, {}
    for src, s in sources.items():
        for t in docs[src][0].get("tables") or []:
            got[f"{src}.{t['name']}"], logs[f"{src}.{t['name']}"] = 0, s["log"]
            names.setdefault(src, {})[t["name"].lower()] = t["name"]
        by_len.setdefault(s["log"], {}).setdefault(len(s["prefix"]), {}).setdefault(s["prefix"].lower(), []).append(src)
    for log, lens in by_len.items():
        for r in _dicts(session.sql(f"SELECT destination, count(*) AS n FROM {log} GROUP BY destination").collect()):
            d = r["destination"]
            for n, pre in lens.items():
                for src in pre.get(d[:n].lower(), ()):
                    tbl = d[n:]
                    k = f"{src}.{names.get(src, {}).get(tbl.lower(), tbl)}"
                    got[k] = got.get(k, 0) + int(r["n"])
    return got, logs


def plan_check(plan: dict, tables, policy: dict | None = None) -> tuple:
    """A routing round's plan checked before anything is built on it: (its summary: how many tables planned for how
    many in scope, by snapshot method and by cell; the problems, [] when none). A problem: a table planned that isn't
    in scope (a variant, <name>~<hash>, counts as its name's), one in scope not planned, one with no route, a silver
    method the run chose (policy's silver_chosen) not kept, or the run's one snapshot method (policy's snapshot_method
    with snapshot_small off: an export) not every table's."""
    pol = policy or {}
    planned = {str(k).lower(): v for k, v in (plan.get("tables") or {}).items()}
    scope = {str(t).lower() for t in tables or ()}
    base = {k: k.split("~", 1)[0] for k in planned}
    out = []
    extra = sorted(k for k, b in base.items() if scope and b not in scope)
    missing = sorted(scope - set(base.values()))
    if extra:
        out.append(f"planned, not in scope: {', '.join(extra[:10])}")
    if missing:
        out.append(f"in scope, not planned: {', '.join(missing[:10])}")
    routes = {k: v.get("route") or {} for k, v in planned.items()}
    none = sorted(k for k, r in routes.items() if not r)
    if none:
        out.append(f"no route: {', '.join(none[:10])}")
    chosen = {str(t).lower(): m for t, m in (pol.get("silver_chosen") or {}).items()}
    lost = sorted(f"{k} {routes[k].get('silver')} (chosen {chosen[base[k]]})" for k in routes
                  if routes[k] and base[k] in chosen and routes[k].get("silver") != chosen[base[k]])
    if lost:
        out.append(f"silver method not the run's: {', '.join(lost[:10])}")
    if pol.get("snapshot_small") == "" and pol.get("snapshot_method"):
        off = sorted(k for k, r in routes.items() if r and r.get("snapshot_by") != pol["snapshot_method"])
        if off:
            out.append(f"snapshot not the run's {pol['snapshot_method']}: {', '.join(off[:10])}")

    def by(field):
        c: dict = {}
        for r in routes.values():
            c[str(r.get(field))] = c.get(str(r.get(field)), 0) + 1
        return ", ".join(f"{k} {n}" for k, n in sorted(c.items()))
    summary = (f"{len(planned)} table(s) planned for {len(scope) or len(planned)} in scope; snapshot by: "
               f"{by('snapshot_by')}; cell: {by('silver')}")
    return summary, out


def in_scope(docs: tuple, tables) -> tuple:
    """(schema, stats), statschema's documents as an introspection stored them, with only the tables in scope (names
    matched case-insensitively); tables None: all of them. A foreign key (fk_constraints) or load order (load_after)
    to a table out of scope is left out with it."""
    if not tables:
        return docs
    keep = {str(t).lower() for t in tables}
    schema, stats = docs

    def kept(t: dict) -> dict:
        t = dict(t)
        if "fk_constraints" in t:
            t["fk_constraints"] = [f for f in t["fk_constraints"] or [] if str(f.get("parent_table")).lower() in keep]
        if "load_after" in t:
            t["load_after"] = [x for x in t["load_after"] or [] if str(x).lower() in keep]
        return t
    ts = [kept(t) for t in schema.get("tables") or [] if t["name"].lower() in keep]
    st = [t for t in (stats or {}).get("tables") or [] if str(t.get("name", "")).lower() in keep]
    return {**schema, "tables": ts}, {**(stats or {}), "tables": st}


def run_round(session, schema: str, sources: dict, n: int | None = None, now: float | None = None,
              policy: dict | None = None) -> dict:
    """Round n (routing_iteration's latest when None) for {source: {"log": quoted log, "prefix": its destinations'
    prefix (pg1.tpch1.), "tables": the tables in scope (optional; default every table its introspection found)}}:
    returns the plan (with "groups" and "introspection_runs"). policy: routing.Policy fields for this round
    (snapshot_small_bytes, ...), under the decisions'. Its reads are the same few queries at any number of sources
    (history.latest_each, counts); its rows go in statements by size (docs/design-n1-silver.md S8)."""
    from lfc_source_catalog import history
    now = now or time.time()
    if n is None:
        n = tables.latest_round(_dicts(session.sql(f"SELECT n FROM {schema}.routing_iteration").collect()))
    latest = history.latest_each(session, schema, sources)   # one query for every source
    missing = [s for s in sources if s not in latest]
    if missing:
        raise ValueError(f"{', '.join(missing[:5])}: no introspection run yet")
    runs = {src: latest[src][0] for src in sources}
    docs = {src: in_scope(latest[src][1], spec.get("tables")) for src, spec in sources.items()}
    # what each log showed: events a table now, against the last round's counts
    prev_rows = _dicts(session.sql(f"SELECT o.source, o.tbl, o.events, o.at FROM {schema}.{OBSERVED} o WHERE o.round = "
                                   f"(SELECT max(round) FROM {schema}.{OBSERVED} WHERE round < {int(n)})").collect())
    prev = {f"{r['source']}.{r['tbl']}": ({}, int(r["events"]), float(r["at"])) for r in prev_rows}
    got, logs = counts(session, sources, docs)   # one query a change log
    obs = observed(prev, got, now, logs, round_=n)
    decisions = tables.decisions(_dicts(session.sql(f"SELECT * FROM {schema}.routing_decisions").collect()))
    if policy:
        decisions["policy"] = {**policy, **(decisions.get("policy") or {})}
    plan = shapes.classify_many(docs, observed=obs, decisions=decisions)
    _steady(session, schema, n, plan, decisions)   # a new cell only after steady_rounds rounds in a row
    plan["introspection_runs"] = runs
    session.sql(f"DELETE FROM {schema}.{OBSERVED} WHERE round = {int(n)}").collect()   # a round run again counts again
    vals = [f"({int(n)}, {_lit(k.split('.', 1)[0])}, {_lit(k.split('.', 1)[1])}, {_lit(logs.get(k))}, {e}, {now:.3f})"
            for k, e in got.items()]
    for q in _inserts(f"INSERT INTO {schema}.{OBSERVED} VALUES ", vals):
        session.sql(q).collect()
    # every planned table a row in routing_decisions (all NULL: the plan's), so a person or Genie updates its row
    have = {r["tbl"] for r in _dicts(session.sql(f"SELECT tbl FROM {schema}.routing_decisions").collect())}
    new = [t for t in sorted(plan["tables"]) if t not in have]
    for q in _inserts(f"INSERT INTO {schema}.routing_decisions (tbl) VALUES ", [f"({_lit(t)})" for t in new]):
        session.sql(q).collect()
    rows = tables.plan_rows(plan, round_=n)
    tables.migrate(session, schema)   # a routing_plan from before a column was added
    session.sql(f"DELETE FROM {schema}.routing_plan WHERE round = {int(n)}").collect()
    cols = tables.PLAN_COLUMNS
    for q in _inserts(f"INSERT INTO {schema}.routing_plan ({', '.join('`' + c + '`' for c in cols)}) VALUES ",
                      ["(" + ", ".join(_sql(r[c]) for c in cols) + ")" for r in rows]):
        session.sql(q).collect()
    return plan


def _steady(session, schema: str, n: int, plan: dict, decisions: dict) -> None:
    """steady() on classify's plan, changed in place: each route's proposed_cell is what its numbers gave, and its cell
    stays the one in force (routing_plan's latest round before n) until steady_rounds rounds proposed the new one. A
    table held in the shared group joins its log's group; the why says it was held. Each route's proposal_changes is
    flapping()'s count over Policy.flap_rounds, and a table flapping says so in its why."""
    from .classify import policy as policy_of
    pol = policy_of(decisions)
    tables.migrate(session, schema)   # an older routing_plan: proposed_cell added before it is read
    routes = {t: p["route"] for t, p in plan["tables"].items() if p.get("route")}
    for r in routes.values():
        r["proposed_cell"] = r.get("silver")
    back = max(int(pol.steady_rounds), int(pol.flap_rounds)) - 1   # the rounds before this one either reads
    rows = [] if back < 1 else _dicts(session.sql(
        f"SELECT round, tbl, cell, proposed_cell FROM {schema}.routing_plan WHERE round IN (SELECT DISTINCT round FROM "
        f"{schema}.routing_plan WHERE round < {int(n)} ORDER BY round DESC LIMIT {back})").collect())
    history: dict = {}
    for r in sorted(rows, key=lambda r: int(r["round"])):
        history.setdefault(r["tbl"].lower(), []).append(r.get("proposed_cell") or r["cell"])
    proposed = {t.lower(): r["silver"] for t, r in routes.items()}
    changes, flaps = flapping(proposed, history, pol.flap_rounds, pol.flap_changes)
    for t, r in routes.items():
        r["proposal_changes"] = changes.get(t.lower(), 0)
        if t.lower() in flaps:
            r["why"] = "; ".join(x for x in (r.get("why"), flaps[t.lower()]) if x)
    if pol.steady_rounds <= 1 or not rows:
        return
    last = max(int(r["round"]) for r in rows)
    before = {r["tbl"].lower(): r["cell"] for r in rows if int(r["round"]) == last}
    keep, why = steady(proposed, before, history, pol.steady_rounds)
    for t, r in routes.items():
        k = t.lower()
        if k not in keep:
            continue
        group = next((o.get("group") for o in routes.values() if o.get("silver") == "shared" and o.get("group")
                      and o.get("log") == r.get("log")), "0") if keep[k] == "shared" else ""
        r.update(silver=keep[k], group=group)
        r["why"] = "; ".join(x for x in (r.get("why"), why[k]) if x)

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
