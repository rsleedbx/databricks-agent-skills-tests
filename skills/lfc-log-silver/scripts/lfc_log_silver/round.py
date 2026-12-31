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

from lfc_change_source.group_log import GroupLog

from . import fk, flowthrough
from .flowthrough_plan import base_name


def _snapshots(extra: dict) -> dict:
    return {t: (f"SELECT * FROM {e['snapshot_table']}", e["position"]) for t, e in extra.items() if e.get("snapshot_table")}


def apply_round(session, schema: str, tables: dict, to, policy, *, extra: dict | None = None,
                edges: dict | None = None, schema_of: dict | None = None, policy_for=None, **kw) -> dict:
    extra, edges = extra or {}, edges or {}
    plain = {t: s for t, s in tables.items() if not isinstance(s, dict)}
    out = {"plain": None, "grouped": None, "members": {}}
    if plain or not any(isinstance(x, dict) for x in tables.values()):   # plain tables (none: a step still runs)
        srcs = plain
        if edges.get(None):
            srcs = fk.with_actions(plain, edges[None], _snapshots({t: extra[t] for t in plain if t in extra}))
        out["plain"] = flowthrough.step(session, schema, srcs, to, policy,
                                        extra={t: extra[t] for t in plain if t in extra}, **kw)
    split = {t: s for t, s in tables.items() if isinstance(s, dict)
             and (not next(iter(s.values())).keys or any(edges.get(m, {}).get(t) for m in s))}
    grouped = {t: s for t, s in tables.items() if isinstance(s, dict) and t not in split}
    if grouped:
        out["grouped"] = flowthrough.step(
            session, schema, {t: GroupLog.of(s) for t, s in grouped.items()}, to, policy,
            extra={t: extra[t] for t in grouped if t in extra}, **kw)
    for m in dict.fromkeys(m for s in split.values() for m in s):
        mine = {t: s[m] for t, s in split.items() if m in s}
        ex = {t: {"snapshot_table": extra[t]["snapshot_table"].get(m), "position": extra[t]["position"][m]}
              for t in mine if t in extra}
        if not (schema_of or {}).get(m):
            raise ValueError(f"apply_round: {m} has tables in its own schema (keyless or foreign keys): schema_of names it")
        srcs = dict(mine)
        own_edges = edges.get(m, {})
        if own_edges:
            srcs = fk.with_actions(srcs, own_edges, _snapshots(ex))
        own = {t: "foreign key actions" for t in mine if own_edges.get(t)}
        pol = policy_for(list(mine), own) if policy_for else policy
        sch = schema_of[m]   # the caller names it (a member's tag: flowthrough_plan.base_name)
        out["members"][m] = flowthrough.step(session, sch, srcs, to[m] if isinstance(to, dict) else to, pol,
                                             extra=ex, **kw)
    return out
