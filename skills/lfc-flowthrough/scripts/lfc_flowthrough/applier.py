"""applier: the one FlowThrough silver round, whichever landing fed it. Each route's landing (rounds.silver for the
gateway, dbz_landing for debezium_zerobus) hands apply_round its members, snapshot tables and positions; this is the
only module that calls flowthrough.step. It reaches no route's module."""
from __future__ import annotations

import time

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


def apply_round(session, d: dict, members: dict, extra: dict, to: dict, history: bool | None = None,
                edges: dict | None = None) -> dict:
    """The one FlowThrough silver round, whichever route landed the changes. members: {table: {member: its change log
    reader}} (lfc_change_source's CdcLog or GatewayLog); extra: {table: {"snapshot_table": {member: table}, "position":
    {member: Position}}}, a member with no snapshot table built from the log alone; to: {member: Position}, each
    member's newest landed; edges: {member: {child: foreign keys with ON DELETE actions}}. lfc_log_silver's round
    decides each table's layout (grouped, or per member for a keyless table or one with edges). Returns the round's
    results with silver_s."""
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
        shown = {str(r[1]) for r in session.sql(f"SHOW TABLES IN {silver_schema(d)}").collect()}   # once per round
        built = sorted(t for t in split if t in shown)
        if built:
            raise ValueError(f"{silver_schema(d)}: {', '.join(built)} grouped here by an earlier round; a keyless or "
                             "foreign-key table is kept per member now. Drop those tables (and their __history) and land again.")
    ran = silver_round.apply_round(session, base, members, to, policy_for([], {}), extra=ex_all, edges=edges,
                                   schema_of=own, policy_for=policy_for, bound=bound)
    return {**ran, **silver_round.merged(ran), "silver_s": round(time.time() - t0, 1)}
