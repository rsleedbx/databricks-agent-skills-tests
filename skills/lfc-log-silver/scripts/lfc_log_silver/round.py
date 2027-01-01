"""round: the one silver round over any route's landed changes, the sanctioned entry a route calls (apply_round);
flowthrough.step stays the engine under it. A route passes its tables as one of two shapes:

  plain    {table: a change source}: one source, its silver in the schema (a route's landing already grouped, or
           one source). Foreign key ON DELETE edges (edges: {child: [fk]}) are applied with fk.with_actions.
  members  {table: {member: a change source}}: a table group. Keyed and without edges: one GroupLog (_source = the
           member), in the schema. A keyless table, or one with edges, is per member instead: each member's tables
           in their own schema (schema_of: {member: its schema}, required then), with its own foreign key actions. The second
           layout is the one a keyless or FK table needs; it is documented in docs/flowthrough-parts.md.

to: a Position for plain tables, else {member: Position}. extra: {table: {"snapshot_table", "position"}}, with the
member shape ({member: ...}) for a members table. policy: the routing Policy for plain and grouped tables;
policy_for(tables, own) builds one per split member (own: {table: 'foreign key actions'}). Keyword arguments
(observe_rounds, source_columns, routes, landing, sizes, reads_per_day, threads, now) go to step.
Returns {"plain", "grouped", "members"}: each a step result or None (members: {member: step result})."""
from __future__ import annotations

from lfc_change_source.group_log import GroupLog, staged_by_gateway

from . import fk, flowthrough
from .flowthrough_plan import base_name


def _snapshots(extra: dict) -> dict:
    return {t: (f"SELECT * FROM {e['snapshot_table']}", e["position"]) for t, e in extra.items() if e.get("snapshot_table")}


def split_tables(tables: dict, edges: dict | None = None) -> set:
    """The table group's tables that take the per-member layout: every group table of a round where a member has a
    keyless table (the table's own) or foreign key ON DELETE edges (all of the round's group tables, so each parent
    of a child is in its member's step)."""
    edges = edges or {}
    fk_round = any(any(e.values()) for e in edges.values())
    return {t for t, s in tables.items() if isinstance(s, dict)
            and (fk_round or any(not r.keys for r in s.values()))}


def apply_round(session, schema: str, tables: dict, to, policy, *, extra: dict | None = None,
                edges: dict | None = None, schema_of: dict | None = None, policy_for=None, bound: bool | None = None,
                **kw) -> dict:
    """bound: whether the round is on the version bound (the caller's decision, applier.round_bound); None: by the
    members (all gateway-staged). Passed to each step."""
    extra, edges = extra or {}, edges or {}
    if bound is None:
        bound = staged_by_gateway([r for s in tables.values() for r in (s.values() if isinstance(s, dict) else [s])])
    plain = {t: s for t, s in tables.items() if not isinstance(s, dict)}
    out = {"plain": None, "grouped": None, "members": {}}
    if plain or not any(isinstance(x, dict) for x in tables.values()):   # plain tables (none: a step still runs)
        srcs = plain
        if edges.get(None):
            srcs = fk.with_actions(plain, edges[None], _snapshots({t: extra[t] for t in plain if t in extra}))
        out["plain"] = flowthrough.step(session, schema, srcs, to, policy,
                                        extra={t: extra[t] for t in plain if t in extra}, bound=bound, **kw)
    split = split_tables(tables, edges)
    grouped = {t: s for t, s in tables.items() if isinstance(s, dict) and t not in split}
    if grouped:
        out["grouped"] = flowthrough.step(
            session, schema, {t: GroupLog.of(s) for t, s in grouped.items()}, to, policy,
            extra={t: extra[t] for t in grouped if t in extra}, bound=bound, **kw)
    for m in dict.fromkeys(m for t in split for m in tables[t]):
        if isinstance(to, dict) and m not in to:   # no event and no snapshot position: nothing to apply for it
            continue
        mine = {t: tables[t][m] for t in split if m in tables[t]}
        ex = {t: {"snapshot_table": extra[t]["snapshot_table"].get(m), "position": extra[t]["position"].get(m)}
              for t in mine if t in extra and m in extra[t]["position"]}
        if not (schema_of or {}).get(m):
            raise ValueError(f"apply_round: {m} has tables in its own schema (keyless or foreign keys): schema_of names it")
        own_edges = {c: [f for f in fks if f["parent"] in mine] for c, fks in edges.get(m, {}).items() if c in mine}
        srcs, step_to = dict(mine), to[m] if isinstance(to, dict) else to
        if bound and not own_edges:
            # the version bound (a gateway's round): a keyed table kept per member is a one-member group in the member's
            # schema (its rows' _seq and delete markers in the group's table, its view the member's table): the groups'
            # reads and guard
            srcs = {t: _own_group(m, s) for t, s in mine.items()}
            ex = {t: {"snapshot_table": {m: e["snapshot_table"]} if e["snapshot_table"] else {},
                      "position": {m: e["position"]}} for t, e in ex.items()}
            step_to = {m: step_to} if step_to is not None else {}   # a group's position is keyed by its member, as a group's
        if own_edges:
            srcs = fk.with_actions(srcs, own_edges, _snapshots(ex))
        own = {t: "foreign key actions" for t in mine if own_edges.get(t)}
        pol = policy_for(list(mine), own) if policy_for else policy
        session.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_of[m]}")   # the member's own schema (a round makes it)
        out["members"][m] = flowthrough.step(session, schema_of[m], srcs, step_to, pol, extra=ex, bound=bound, **kw)
    return out


def _own_group(member: str, src):
    """A keyed table's source for its member's own schema on the version bound: a one-member group whose view is the
    member's table (GroupLog.own_view)."""
    from lfc_change_source.group_log import GroupLog
    if not src.keys:
        raise ValueError(f"{member}: a keyless table isn't on the version bound yet")
    if set(getattr(src, "collations", None) or {}) or getattr(src, "whole_row", False) or not getattr(src, "shareable", True):
        # method_of would make these a MERGE table, built from the group's columns (_source included): not on the bound yet
        raise ValueError(f"{member}: a per-member table with collated keys, a whole-row or a non-shareable source isn't on "
                         "the version bound yet")
    g = GroupLog.of({member: src})
    g.own_view = True
    return g


def results(ran: dict) -> list:
    """Every step result a round made, its plain, grouped and per-member ones."""
    return [x for x in [ran.get("plain"), ran.get("grouped"), *(ran.get("members") or {}).values()] if x]


def merged(ran: dict) -> dict:
    """The round's results as one: routes, moves, silver and auto_cdc (each step's, in order)."""
    out = {"routes": {}, "moves": [], "silver": {}, "auto_cdc": []}
    for got in results(ran):
        out["routes"].update(got.get("routes") or {})
        out["moves"] += list(got.get("moves") or [])
        out["silver"].update(got.get("silver") or {})
        out["auto_cdc"] += list(got.get("auto_cdc") or [])
    return out
