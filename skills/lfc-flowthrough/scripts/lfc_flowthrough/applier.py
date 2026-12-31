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


def _one_source(x: str, mem: dict):
    """A table's members as one log source: the group (GroupLog.of, a column _source), or a keyless table of one
    member read as its own (what fan-in built); a keyless table of several members can't be grouped."""
    from lfc_change_source.group_log import GroupLog
    only = next(iter(mem.values())) if len(mem) == 1 else None
    if only is not None and not only.keys:
        return only
    return GroupLog.of(mem)


def apply_round(session, d: dict, members: dict, extra: dict, to: dict, history: bool | None = None) -> dict:
    """The one FlowThrough silver round, whichever route landed the changes. members: {table: {member: its change log
    reader}} (lfc_change_source's CdcLog or GatewayLog); extra: {table: {"snapshot_table": {member: table}, "position":
    {member: Position}}}, a member with no snapshot table built from the log alone; to: {member: Position}, each
    member's newest landed. Returns flowthrough.step's result with silver_s."""
    from lfc_log_silver import flowthrough
    from zerobus_debezium import snaps as zsnaps
    hot, srcs, ex_all = hot_tables(d), {}, {}
    for x, mem in members.items():
        ex = extra.get(x) or {"snapshot_table": {}, "position": {}}
        if x in hot and ex["snapshot_table"]:   # its AUTO CDC flow streams one snapshot table, every member's rows
            one = group_snapshot(session, d, x, ex["snapshot_table"])
            ex = {"snapshot_table": {m: one for m in ex["snapshot_table"]}, "position": ex["position"]}
        srcs[x], ex_all[x] = _one_source(x, mem), ex
    to = dict(to)
    for ex in ex_all.values():   # a member with nothing landed since its snapshot: up to the snapshot's position
        for m, p in ex["position"].items():
            if m not in to or seq_key(to[m].value) < seq_key(p.value):
                to[m] = p
    session.sql(f"CREATE SCHEMA IF NOT EXISTS {silver_schema(d)}").collect()
    keep = d.get("history") if history is None else history
    pol = zsnaps.policy(d.get("source_type", "sqlserver"), "files", d["log"],
                        history="all" if keep else (), silver_chosen=chosen(d))
    t0 = time.time()
    for x, src in srcs.items():   # a keyless table of one member: its own source, with that member's snapshot and position
        if not hasattr(src, "members"):
            m = next(iter(members[x]))
            ex = ex_all[x]
            ex_all[x] = {k: v for k, v in (("snapshot_table", ex["snapshot_table"].get(m)),
                                            ("position", ex["position"].get(m))) if v is not None}
    ran = flowthrough.step(session, silver_schema(d), srcs, to, pol, extra=ex_all)
    return {**ran, "silver_s": round(time.time() - t0, 1)}
