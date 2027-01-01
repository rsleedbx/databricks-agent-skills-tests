"""applier: the one FlowThrough silver round, whichever landing fed it. Each route's landing (rounds.silver for the
gateway, dbz_landing for debezium_zerobus) hands apply_round its members, snapshot tables and positions; this is the
only module that calls flowthrough.step. It reaches no route's module."""
from __future__ import annotations

import hashlib
import re
import time
from concurrent.futures import ThreadPoolExecutor

from .hot import hot_tables

SEQ_WIDTH = 40   # a cursor's sequence zero-padded to this width orders as a number (decimal) and as itself (hex)


def seq_key(v: str) -> str:
    """A cursor sequence's sort key: '9' before '10'."""
    return str(v).zfill(SEQ_WIDTH)




def _q(n: str) -> str:
    return "`" + n.replace("`", "``") + "`"


def _lit(v: str) -> str:
    return "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"


def snap_schema(d: dict) -> str:
    return f"{_q(d['catalog'])}.{_q(d['control'] + '_snap')}"


def silver_schema(d: dict) -> str:
    return f"{_q(d['catalog'])}.{_q(d['silver'])}"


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


def round_bound(members: dict) -> bool:
    """Whether this round is on the version bound: its change sources all gateway-staged (group_log.staged_by_gateway;
    a mix is refused there). An AUTO CDC (hot) table doesn't take the round off the bound: its pipeline streams the
    change log (no batch watermark, so nothing is skipped), and the round's merge tables read by version. Its
    sources are not read by version (apply_round's chosen cells; flowthrough._keyed)."""
    from lfc_change_source.group_log import staged_by_gateway
    return staged_by_gateway([r for mem in members.values() for r in mem.values()])


def version_refusals(d: dict, members: dict, edges: dict | None, keep, split: set) -> list:
    """Why this gateway round can't run on the version bound, one line per refused table or setting: every reason at
    once, before any SQL, so a round never stops partway. Called for a round round_bound() puts on the bound; [] when
    nothing is refused. Each line names the setting to change."""
    out = []
    fk_tables = {c for m_edges in (edges or {}).values() for c, fks in m_edges.items() if fks}
    hot = hot_tables(d)
    if keep and any(x not in hot for x in members):   # an AUTO CDC table keeps its own history (its pipeline)
        out.append("history is on: set history: false in the FlowThrough config (history is a choice; the version bound "
                   "doesn't keep it yet)")
    logs = {getattr(r, "fq", None) for mem in members.values() for r in mem.values()}
    if len(logs) > 1:
        out.append(f"{len(logs)} change logs in one round ({', '.join(sorted(map(str, logs)))}): one log per round")
    for x, cell in sorted(chosen(d).items()):
        if cell == "view" and x in members:
            out.append(f"{x}: a view (flowthrough.method: view) isn't on the version bound yet: set flowthrough.method: "
                       "merge_round for it")
    for x, mem in members.items():
        if x in fk_tables:
            out.append(f"{x}: foreign key ON DELETE actions aren't on the version bound yet")
        if any(not getattr(r, "keys", None) for r in mem.values()):
            out.append(f"{x}: a keyless table isn't on the version bound yet")
        if x in split and x not in fk_tables and any(
                set(getattr(r, "collations", None) or {}) or getattr(r, "whole_row", False)
                or not getattr(r, "shareable", True) for r in mem.values()):
            out.append(f"{x}: a per-member table with collated keys, a whole-row or a non-shareable source isn't on the "
                       "version bound yet")
    return out


def built_refusals(session, d: dict, members: dict, split: set, bound: bool) -> None:
    """Refuses a round whose silver was built before its layout (a member schema with a __seen side table, a per-member
    table grouped by an earlier round). Warehouse reads: apply_landings runs them for every landing before its first
    write. Raises ValueError naming what to drop."""
    from lfc_log_silver.flowthrough_plan import base_name
    names = {m for x in members.values() if isinstance(x, dict) for m in x}
    own = {m: f"{_q(d['catalog'])}.{_q(d['silver'] + '_' + base_name(m))}" for m in names}
    if bound and split:   # a member's schema built before the bound (a __seen side table): not read by version
        for m in sorted(names):
            try:
                shown = {str(r[1]) for r in session.sql(f"SHOW TABLES IN {own[m]}").collect()}
            except Exception:  # noqa: BLE001  the member's schema isn't made yet: nothing built before the bound
                shown = set()
            if any(t.endswith("__seen") for t in shown):
                raise ValueError(f"{own[m]}: built without the version bound (a __seen side table): run DROP SCHEMA {own[m]} "
                                 "CASCADE, then land and run the round again (it is rebuilt on the bound)")
    if split:   # a table the round now keeps per member, grouped in the silver schema by an earlier round: refused
        try:
            shown = {str(r[1]) for r in session.sql(f"SHOW TABLES IN {silver_schema(d)}").collect()}   # once per round
        except Exception:  # noqa: BLE001  the silver schema isn't made yet (a landing's first round): nothing built
            shown = set()
        built = sorted(t for t in split if t in shown)
        if built:
            raise ValueError(f"{silver_schema(d)}: {', '.join(built)} grouped here by an earlier round; a keyless or "
                             "foreign-key table is kept per member now. Drop those tables (and their __history) and land again.")


def apply_round(session, d: dict, members: dict, extra: dict, to: dict, history: bool | None = None,
                edges: dict | None = None, checked: bool = False) -> dict:
    """The one FlowThrough silver round, whichever route landed the changes. members: {table: {member: its change log
    reader}} (lfc_change_source's CdcLog or GatewayLog); extra: {table: {"snapshot_table": {member: table}, "position":
    {member: Position}}}, a member with no snapshot table built from the log alone; to: {member: Position}, each
    member's newest landed; edges: {member: {child: foreign keys with ON DELETE actions}}. lfc_log_silver's round
    decides each table's layout (grouped, or per member for a keyless table or one with edges). Returns the round's
    results with silver_s. checked: the caller ran built_refusals already (apply_landings), so it isn't run again."""
    from lfc_log_silver import round as silver_round
    from lfc_log_silver.flowthrough_plan import SNAPSHOT_ENGINE, base_name
    from lfc_routing.routing import Policy
    hot, ex_all, members = hot_tables(d), {}, dict(members)
    bound = round_bound(members)   # a gateway round: the bound (its hot tables stream the log, their cells below)
    split = silver_round.split_tables(members, edges)
    if bound:
        refused = version_refusals(d, members, edges, d.get("history") if history is None else history, split)
        if refused:   # every reason, before any SQL
            raise ValueError("FlowThrough can't run this gateway round on the version bound: " + "; ".join(refused))
    if split & hot:   # a hot pipeline publishes into the one silver schema; a per-member table has no such pipeline
        raise ValueError(f"hot table(s) {', '.join(sorted(split & hot))} are keyless or have foreign keys: they are kept per "
                         "member, which an AUTO CDC pipeline doesn't write. Take them off auto_cdc (flowthrough.method).")
    for x, mem in members.items():
        ex = extra.get(x) or {"snapshot_table": {}, "position": {}}
        if x in hot and ex["snapshot_table"] and x not in split:   # its AUTO CDC flow streams one snapshot table, every member's rows
            one = group_snapshot(session, d, x, ex["snapshot_table"])
            ex = {"snapshot_table": {m: one for m in ex["snapshot_table"]}, "position": ex["position"]}
        ex_all[x] = ex
    to = dict(to)
    from lfc_change_source import cdc_log
    for ex in ex_all.values():   # a member with nothing landed since its snapshot: up to the snapshot's position
        # on the bound, `to` is the round's position for every member with a commit at or below it (rounds.newest reads
        # that position first, so a member whose first commit lands after is still listed): a member absent from `to`
        # has nothing at or below the round's position, and the newest one is its position
        landed = [v for v in to.values() if v is not None]
        newest = max(landed, key=lambda v: int(v.value)) if bound and landed else None
        for m, p in ex["position"].items():   # same kind only: a snapshot's sequence and a log version don't compare
            if m not in to:   # a member with a snapshot and no landing: its snapshot's position (off the bound, as before).
                # On the bound a snapshot's position is a sequence: nothing has landed for the member since its snapshot, so
                # it is at the round's newest version (its snapshot's floors per key still hold)
                if not bound:
                    to[m] = p
                elif newest is not None:
                    to[m] = p if p is not None and p.kind == cdc_log.VERSION_KIND else newest
            elif to[m] is not None and to[m].kind == p.kind and seq_key(to[m].value) < seq_key(p.value):
                to[m] = p
    session.sql(f"CREATE SCHEMA IF NOT EXISTS {silver_schema(d)}").collect()
    keep = d.get("history") if history is None else history
    chosen_cells = chosen(d)
    if bound:   # the version bound: a merge table is kept by its group (shared); a hot table stays on its AUTO CDC pipeline
        chosen_cells = {x: ("auto_cdc" if x in hot else "shared") for x in d["tables"]}

    def policy_for(tables, own):
        return Policy(shared_log=d["log"], engine=SNAPSHOT_ENGINE.get(d.get("source_type"), "sqlserver"), snapshot_method="volume",
                      snapshot_small="", history="all" if keep else (), silver_chosen=chosen_cells, own_table=own)
    t0 = time.time()
    base = f"{_q(d['catalog'])}.{_q(d['silver'])}"
    names = {m for x in members.values() if isinstance(x, dict) for m in x}
    own = {m: f"{_q(d['catalog'])}.{_q(d['silver'] + '_' + base_name(m))}" for m in names}
    if not checked:
        built_refusals(session, d, members, split, bound)
    ran = silver_round.apply_round(session, base, members, to, policy_for([], {}), extra=ex_all, edges=edges,
                                   schema_of=own, policy_for=policy_for, bound=bound)
    return {**ran, **silver_round.merged(ran), "silver_s": round(time.time() - t0, 1)}


LANDING_SEP = "__"   # a landing's silver schema: <silver>__<landing>
LANDING_NAME = re.compile(r"[a-z][a-z0-9_]*")


def check_landing_names(names: list) -> None:
    """Raises when a landing's name can't name its silver schema (lower-case letters, digits and _)."""
    bad = [n for n in names if not LANDING_NAME.fullmatch(n)]
    if bad:
        raise ValueError(f"landing names {bad}: lower-case letters, digits and _ (the landing's silver schema is "
                         f"<silver>{LANDING_SEP}<landing>)")


def landing_d(d: dict, name: str, landing: dict) -> dict:
    """The deployment's settings for one landing of a round with more than one: its own silver schema
    <silver>__<landing> and its own change log (landing["log"], else the deployment's)."""
    return {**d, "silver": f"{d['silver']}{LANDING_SEP}{name}", "log": landing.get("log", d["log"])}


def own_refusals(d: dict, name: str, landing: dict) -> list:
    """One landing's version-bound refusals (version_refusals on its own members), pure, each line named for the landing.
    [] when its round is not on the bound."""
    from lfc_log_silver import round as silver_round
    members, edges = landing["members"], landing.get("edges")
    if not round_bound(members):
        return []
    keep = d.get("history") if landing.get("history") is None else landing["history"]
    split = silver_round.split_tables(members, edges)
    return [f"{name}: {line}" for line in version_refusals(landing_d(d, name, landing), members, edges, keep, split)]


def owner_refusals(landings: dict) -> list:
    """A change log two landings share: one line each (pure)."""
    out, owner = [], {}
    for name, landing in landings.items():
        for fq in sorted({str(r.fq) for mem in landing["members"].values() for r in mem.values() if getattr(r, "fq", None)}):
            if owner.setdefault(fq, name) != name:
                out.append(f"{name}: change log {fq} is also {owner[fq]}'s: each landing has its own change log")
    return out


def gathered_refusals(d: dict, landings: dict, own: dict) -> list:
    """Every refusal of a round that needs no warehouse read, one line each: the hot tables (more than one landing), the
    shared change logs, each landing's own lines (own: {landing: its lines}, own_refusals, or with the warehouse reads
    landing_built), and a column's type that differs between landings. [] when none."""
    out = []
    if hot_tables(d):
        out.append("hot (AUTO CDC) tables with more than one landing: refused in this first cut (one landing, or no "
                   "auto_cdc tables)")
    out += owner_refusals(landings)
    for name in landings:
        out += own.get(name, [])
    return out + type_refusals(landings)


def landing_refusals(d: dict, landings: dict) -> list:
    """Every landing's refusals, gathered before any SQL: one line each, naming its landing. Hot (AUTO CDC) tables with
    more than one landing are refused here; a change log two landings share is refused; each landing's version-bound
    refusals (own_refusals) are listed with it; a column's type that differs between landings. [] when none."""
    return gathered_refusals(d, landings, {n: own_refusals(d, n, L) for n, L in landings.items()})


def landing_built(session, d: dict, name: str, landing: dict) -> str | None:
    """One landing's silver layout refusal (built_refusals on its own members, warehouse reads): its line, or None."""
    from lfc_log_silver import round as silver_round
    try:
        built_refusals(session, landing_d(d, name, landing), landing["members"],
                       silver_round.split_tables(landing["members"], landing.get("edges")), round_bound(landing["members"]))
    except ValueError as e:
        return f"{name}: {e}"
    return None


def built_problems(session, d: dict, landings: dict, tables: set) -> list:
    """The warehouse's refusals of a round, read before its first write (apply_landings' own path): the base schema's
    (base_clash) and each landing's silver layout (landing_built). [] when none."""
    out = [p for p in [base_clash(base_names(session, d), d, tables)] if p]
    return out + [p for n, L in landings.items() for p in [landing_built(session, d, n, L)] if p]


def round_tables(d: dict, landings: dict, any_waiting: bool) -> set:
    """The tables a round names in the base schema: every landing's members' tables (and the deployment's own when a
    landing waits: its relations stay in the views)."""
    return {t for landing in landings.values() for t in landing["members"]} | (set(d["tables"]) if any_waiting else set())


def round_refusals(d: dict, landings: dict, own: dict, base: tuple, any_waiting: bool) -> list:
    """Every refusal of one round, gathered after the landings' setup (job.silver_landings) and before any write: the
    pure and per-landing ones (gathered_refusals, own: each landing's own_refusals and landing_built lines) and the base schema's
    (base_clash on the base names read in the setup). [] when none."""
    out = gathered_refusals(d, landings, own)
    line = base_clash(base, d, round_tables(d, landings, any_waiting))
    return out + ([line] if line else [])


def landing_relation_keys(ld: dict, landing: dict, table: str) -> list:
    """The relations one landing holds for a table, as (schema, table) names: the landing's own schema's table, or for a
    table the landing keeps per member (keyless or foreign keys), each member's table in the member's schema. ld:
    landing_d of the deployment."""
    from lfc_log_silver import round as silver_round
    from lfc_log_silver.flowthrough_plan import base_name
    members = landing["members"]
    if table not in silver_round.split_tables(members, landing.get("edges")):
        return [(ld["silver"], table)]
    return [(ld["silver"] + "_" + base_name(m), table) for m in sorted(members[table])]


def type_refusals(landings: dict) -> list:
    """The same column of a table with a different type in two landings, one line each, from the change-log readers'
    column types (before any SQL). FlowThrough doesn't reconcile a column's type across landings yet (a later step, for
    the types across database products): each landing that has the column must give it the same type."""
    out = []
    for table in sorted({t for landing in landings.values() for t in landing["members"]}):
        per: dict = {}   # column -> {landing: its types}
        for name, landing in landings.items():
            if table not in landing["members"]:
                continue
            for mem in landing["members"][table].values():
                for c, t in (getattr(mem, "columns", None) or {}).items():
                    per.setdefault(c, {}).setdefault(name, set()).add(str(t).upper())
        for c, by_landing in sorted(per.items()):
            if len(by_landing) > 1 and len({tuple(sorted(v)) for v in by_landing.values()}) > 1:
                detail = ", ".join(f"{n} {'/'.join(sorted(v))}" for n, v in sorted(by_landing.items()))
                out.append(f"{table}.{c} has different types in the landings ({detail}): FlowThrough doesn't reconcile a "
                           "column's type across landings yet (a later step); make the type the same in each landing")
    return out


def relation_columns(session, d: dict, keys: list) -> dict:
    """{(schema, table): [(column, full type)]} of the relations in keys, each in its column order: one information_schema
    read for all of them. A relation not made yet has no columns."""
    if not keys:
        return {}
    schemas = sorted({s for s, _ in keys})
    tables = sorted({t for _, t in keys})
    rows = session.sql(
        f"SELECT table_schema, table_name, column_name, full_data_type FROM {_q(d['catalog'])}.information_schema.columns "
        f"WHERE table_schema IN ({', '.join(_lit(s) for s in schemas)}) "
        f"AND table_name IN ({', '.join(_lit(t) for t in tables)}) ORDER BY table_schema, table_name, ordinal_position").collect()
    want, out = set(keys), {}
    for schema, table, column, typ in rows:
        if (schema, table) in want:
            out.setdefault((schema, table), []).append((column, str(typ)))
    return out


def landing_labels(landing: dict) -> list:
    """A landing's member names (its tenants' <database>.<tenant>), from its members (waiting landings: their labels)."""
    return sorted({m for mem in landing["members"].values() for m in mem})


def _tables_in(session, d: dict, schemas: list) -> list:
    """[(schema, table, comment)] of the tables and views in these schemas: one information_schema read (the comment is a
    union view's fingerprint, see union_views). [] for no schema."""
    if not schemas:
        return []
    rows = session.sql(
        f"SELECT table_schema, table_name, comment FROM {_q(d['catalog'])}.information_schema.tables "
        f"WHERE table_schema IN ({', '.join(_lit(s) for s in sorted(schemas))})").collect()
    return [(str(r[0]), str(r[1]), r[2]) for r in rows]


def idle_landings(session, d: dict, landings: dict) -> set:
    """The landings whose round has nothing to apply this time (a multi-landing record only: job.silver_landings says so).
    A landing is idle when no snapshot was copied for it this round (landing["copied"] == 0), every member's newest
    landed position (landing["to"], the log's: read by its inputs already) is at or before the position its silver
    schema keeps for that member, every member has a kept position, and every table of the landing is built in its
    silver schema. One state read and one information_schema read a landing. Anything else (no state yet, a position
    kept in another form, a table not built) is not idle: its round runs."""
    from lfc_change_source import cdc_log
    from lfc_change_source.group_log import position_from
    from lfc_log_silver import silver
    out = set()
    for name, landing in landings.items():
        to = landing.get("to") or {}
        if landing.get("copied") != 0 or not to:
            continue
        schema = silver_schema(landing_d(d, name, landing))
        try:   # the kept positions first: a landing with changes to apply is not idle, and its tables aren't listed
            kept = silver.state(session, schema)
        except Exception:  # noqa: BLE001  no schema or state yet: the round runs (and makes them)
            continue
        if not kept or not _caught_up(kept, to):
            continue
        try:
            built = {t for _, t, _ in _tables_in(session, d, [landing_d(d, name, landing)["silver"]])}
        except Exception:  # noqa: BLE001  no schema yet: the round runs (and makes it)
            continue
        if set(landing["members"]) <= built:
            out.add(name)
    return out


def _caught_up(kept: dict, to: dict) -> bool:
    """Whether every kept position (silver.state's rows) is at or past the landing's newest landed position for each
    member, every member of `to` has one kept, and each kept position is of the landed position's kind (pure)."""
    from lfc_change_source import cdc_log
    from lfc_change_source.group_log import position_from
    seen = set()
    for kind, text, _ in kept.values():
        kp = position_from(kind, text)
        if not isinstance(kp, dict):
            return False
        for m, p in kp.items():
            if m not in to or to[m] is None:
                continue
            seen.add(m)
            if p is None or p.kind != to[m].kind or not cdc_log._at_or_past(kind, p.value, to[m].value):
                return False
    return set(to) <= seen


def view_fingerprint(body: str) -> str:
    """A union view's fingerprint: the hash of its SQL body (every relation it unions and its explicit column list), kept
    as the view's comment. A view is written only when its body's fingerprint differs from its comment."""
    return hashlib.sha1(body.encode()).hexdigest()[:16]


def union_views(session, d: dict, landings: dict, waiting: dict | None = None, timing: dict | None = None) -> list:
    """The silver schema's union views: one view a table, named as the table, over every landing's relations of it. landings:
    the landings that ran this round. waiting: {landing name: its labels} for the landings that did not run (waiting, or
    idle): their relations that exist stay in the views. Each view is an explicit column list: the union of the columns in
    the first relation's order, then each new column in landing order; a relation lacking a column selects CAST(NULL AS
    <its type>). One information_schema read gives the tables that exist in the schemas (the waiting landings' relations,
    and each view's fingerprint, its comment); one more reads the columns of the relations. Every view's SQL is built
    before the first is written (a column whose type differs is refused then). A view is written only when its
    fingerprint (view_fingerprint of its body) differs from its comment: a view whose relations and columns didn't change
    keeps its definition. Returns the tables whose view was written. The caller skips this when no landing ran.
    timing: a dict the call fills with relations_s (the information_schema reads) and views_s (the writes)."""
    from lfc_log_silver.flowthrough_plan import base_name
    session.sql(f"CREATE SCHEMA IF NOT EXISTS {silver_schema(d)}").collect()
    t0 = time.time()
    waiting = waiting or {}
    names_of = {}   # schema -> landing name (the kept landings' schemas, member schemas)
    for name, labels in waiting.items():
        ld = landing_d(d, name, {})
        names_of[ld["silver"]] = name
        for m in labels:
            names_of[ld["silver"] + "_" + base_name(m)] = name
    rows = _tables_in(session, d, [d["silver"], *names_of])
    tables = set(d["tables"])
    comments = {t: c for s, t, c in rows if s == d["silver"] and t in tables}
    kept: dict = {name: [] for name in waiting}
    for s, t, _ in rows:
        if s in names_of and t in tables:
            kept[names_of[s]].append((s, t))
    plan, keys = [], []
    all_tables = {t for landing in landings.values() for t in landing["members"]} | {t for ks in kept.values() for _, t in ks}
    for table in sorted(all_tables):
        rels = [k for name, landing in landings.items() if table in landing["members"]
                for k in landing_relation_keys(landing_d(d, name, landing), landing, table)]
        rels += [k for ks in kept.values() for k in ks if k[1] == table]
        plan.append((table, rels))
        keys += rels
    have = relation_columns(session, d, keys)
    t1 = time.time()
    bodies = []
    for table, rels in plan:
        made = [(k, have[k]) for k in rels if have.get(k)]
        if not made:
            continue
        order, types = [], {}
        for _, cols in made:
            for c, typ in cols:
                if c not in types:
                    types[c] = typ
                    order.append(c)
                elif types[c] != typ:
                    raise ValueError(f"{table}.{c}: the silver tables hold {types[c]} and {typ}: FlowThrough doesn't "
                                     "reconcile a column's type across landings yet (a later step)")
        selects = []
        for (schema, name), cols in made:
            present = dict(cols)
            listed = ", ".join(_q(c) if c in present else f"CAST(NULL AS {types[c]}) AS {_q(c)}" for c in order)
            selects.append(f"(SELECT {listed} FROM {_q(d['catalog'])}.{_q(schema)}.{_q(name)})")
        bodies.append((table, " UNION ALL ".join(selects)))
    written = []
    for table, body in bodies:
        fp = view_fingerprint(body)
        if comments.get(table) == fp:   # the same relations and columns as when it was written: left as it is
            continue
        session.sql(f"CREATE OR REPLACE VIEW {silver_schema(d)}.{_q(table)} COMMENT {_lit(fp)} AS {body}").collect()
        written.append(table)
    if timing is not None:
        timing.update(relations_s=round(t1 - t0, 1), views_s=round(time.time() - t1, 1))
    return written


def base_names(session, d: dict) -> tuple:
    """({table}, {view}) of the silver schema (SHOW TABLES and SHOW VIEWS): the warehouse reads base_clash needs. A missing
    schema is nothing built (empty). job.silver_landings reads them in its own thread, before the round's barrier."""
    def names(statement):
        try:
            return {str(r[1]) for r in session.sql(statement).collect()}
        except Exception:  # noqa: BLE001  the silver schema isn't made yet: nothing built there
            return set()
    return names(f"SHOW TABLES IN {silver_schema(d)}"), names(f"SHOW VIEWS IN {silver_schema(d)}")


def base_clash(base: tuple, d: dict, tables: set) -> str | None:
    """The line refusing a round with more than one landing over a silver schema a one-landing round built: its tables
    named as a union view are tables there, and CREATE OR REPLACE VIEW can't replace them. None when none clash."""
    tabs, views = base
    clash = sorted(t for t in tables if t in tabs and t not in views)
    if clash:
        return (f"{silver_schema(d)}: {', '.join(clash)} are tables, built by a one-landing round: DROP them (and their "
                "__history) and run the round again, or keep one landing")
    return None


def base_refusals(session, d: dict, tables: set) -> None:
    """Refuses a round with more than one landing over a silver schema a one-landing round built (base_names, base_clash).
    Raises ValueError naming the tables to drop."""
    line = base_clash(base_names(session, d), d, tables)
    if line:
        raise ValueError(line)


def raise_refusals(lines: list) -> None:
    """Raises the one refusal of a round (every reason joined) when there are any."""
    if lines:
        raise ValueError("FlowThrough can't run this round: " + "; ".join(lines))


def _landing_round(session, d: dict, landing: dict, name: str) -> dict:
    """One landing's round (apply_round, checked), run in its own thread: its round slices (cdc_log.SLICES) are its own,
    set up here, and its statements are its landing's alone. Its result names when it started and ended (job side
    time.time) and its seconds, so a check can see whether the landings overlapped."""
    from lfc_change_source import cdc_log
    cdc_log.SLICES.reset()
    t0 = time.time()
    out = apply_round(session, landing_d(d, name, landing), landing["members"], landing["extra"], landing["to"],
                      history=landing.get("history"), edges=landing.get("edges"), checked=True)
    t1 = time.time()
    return {**out, "started": t0, "ended": t1, "seconds": round(t1 - t0, 1)}   # full precision: the claims compare them


def apply_landings(session, d: dict, landings: dict, waiting: dict | None = None, idle: set | None = None,
                   checked: bool = False) -> dict:
    """The one FlowThrough silver round over one or more landing groups (module doc). landings: {landing name: {"members",
    "extra", "to", and optional "edges", "history", "log", "copied"}}, each as apply_round takes them. One landing: apply_round,
    unchanged (the same statements, the deployment's silver schema). More than one: every landing's refusals gathered
    first (landing_refusals, then built_problems, warehouse reads, before the first write), then each landing's round in
    its own thread (concurrently: a landing's latency is its own, not the others' rounds'), into its own schema
    <silver>__<landing> with its own position, history and cells; a landing that raises doesn't undo the others' commits,
    the rest still run, and the run fails naming it. Then union_views (skipped when no landing ran). Returns apply_round's
    result for one landing, else {"landings": {name: result}, "views": [tables written], "waiting": [names], "idle": [names],
    "steps": {"relations_s", "views_s"}}.
    waiting: {landing name: {"members" (as far as they are staged), "labels" (the landing's tenants' member names),
    "log"}}: landings whose round doesn't run this time (a snapshot not copied yet). idle: the names (of landings) with
    nothing to apply (idle_landings): their round doesn't run either. A waiting or idle landing's refusals still run, and
    its relations that exist stay in the union views. One landing and nothing waiting or idle is apply_round, as before.
    checked: the caller gathered every refusal already (job.silver_landings: own_refusals and landing_built per landing, round_refusals
    after its barrier), so none is read or raised here again."""
    from lfc_log_silver import round as silver_round
    waiting, idle = dict(waiting or {}), set(idle or ())
    if not landings and not waiting:
        raise ValueError("apply_landings: no landing")
    check_landing_names([*landings, *waiting])
    if len(landings) == 1 and not waiting and not idle:
        (landing,) = landings.values()
        return apply_round(session, d, landing["members"], landing["extra"], landing["to"], history=landing.get("history"),
                           edges=landing.get("edges"))   # the base schema: its own checks, not the landing's (checked)
    both = {**landings, **waiting}
    if not checked:
        raise_refusals(landing_refusals(d, both))   # every landing's reasons, before any SQL (a waiting or idle landing's too)
        raise_refusals(built_problems(session, d, both, round_tables(d, both, bool(waiting))))   # the warehouse's, before the first write
    labels = {**{n: w["labels"] for n, w in waiting.items()},
              **{n: landing_labels(landings[n]) for n in idle if n in landings}}   # the names of the landings that didn't run
    ran_names = [n for n in landings if n not in idle]
    out_idle = sorted(n for n in landings if n in idle)
    if not ran_names:   # every landing waits or is idle: nothing runs and no view changes
        return {"landings": {}, "views": [], "waiting": sorted(waiting), "idle": out_idle}
    ran, failed = {}, {}
    from lfc_change_source import tracing   # each landing's thread runs under this round's span and batch
    futures = {}
    with ThreadPoolExecutor(max_workers=len(ran_names)) as pool:   # each landing's round in its own thread: its own latency
        for name in ran_names:
            futures[name] = pool.submit(tracing.child(_landing_round), session, d, landings[name], name)
    for name, fut in futures.items():
        try:
            ran[name] = fut.result()
        except Exception as e:  # noqa: BLE001 -- the other landings still ran (and committed); the run fails below, naming this one
            failed[name] = e
    if failed:
        raise RuntimeError("FlowThrough landing(s) failed; the other landings' rounds committed: "
                           + "; ".join(f"{n}: {e}" for n, e in failed.items())) from next(iter(failed.values()))
    steps: dict = {}
    views = union_views(session, d, {n: landings[n] for n in ran_names}, labels, timing=steps)
    return {"landings": ran, "views": views, "waiting": sorted(waiting), "idle": out_idle, "steps": steps}
