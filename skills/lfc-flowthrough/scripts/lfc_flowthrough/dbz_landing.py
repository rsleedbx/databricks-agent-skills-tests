"""dbz_landing: debezium_zerobus's landing for one FlowThrough round. Debezium Server writes the change log (each
source's tables, a source's destination prefix <prefix>.<schema>.<table>), and the Volume's _sources.yaml and _schema/
say each source's snapshot and columns. This reads them into the shape applier.apply_round takes, the gateway's
landing's shape: members {table: {member: CdcLog}}, extra {table: {"snapshot_table", "position"}}, to {member:
Position}, edges {member: foreign keys with ON DELETE actions}. A member is <database>.<tenant> (the gateway's
member(d, tenant)), the tenant being the source's schema: so both routes' silver rows carry the same _source. Readers
only (lfc_fanin's source reader and lfc_change_source's log readers); the round is the applier's."""
from __future__ import annotations

DBZ_TYPE = {"sqlserver": "SQLSERVER", "postgresql": "POSTGRESQL", "mysql": "MYSQL", "oracle": "ORACLE", "db2": "DB2",
            "cockroachdb": "COCKROACHDB"}   # the config's source.type as lfc_fanin's source_type


def tenant_of(prefix: str) -> str:
    """The tenant of a source: the schema its destination prefix ends with (<prefix>.<schema>, one per tenant)."""
    return prefix.rsplit(".", 1)[-1]


def member_of(d: dict, prefix: str) -> str:
    """The silver member label for a source: the gateway's member(d, tenant), <database>.<tenant>."""
    return f"{d['database']}.{tenant_of(prefix)}"


def inputs(w, session, d: dict) -> tuple:
    """({table: {member: CdcLog}}, {table: {"snapshot_table", "position"}}, {member: Position} (each member's newest
    event), {member: {child: foreign keys with ON DELETE actions}})."""
    from lfc_fanin import fanin
    from lfc_fanin.fanin import quoted
    st = DBZ_TYPE[d.get("source_type", "sqlserver")]
    srcs = fanin.dbz_sources(w, {"parts": {"volume": d["volume"], "source_type": st},
                                 "log": quoted(d["log"].replace("`", ""))})
    members, extra, edges = {}, {}, {}
    for s in srcs:
        m = member_of(d, s["label"])
        for t, cdc in s["sources"].items():
            if t in d["tables"]:
                members.setdefault(t, {})[m] = cdc
        for t, e in s["extra"].items():   # the position always; the snapshot table when the Volume has one
            if t not in d["tables"]:
                continue
            ex = extra.setdefault(t, {"snapshot_table": {}, "position": {}})
            ex["position"][m] = e["position"]
            if e["snapshot_table"]:
                ex["snapshot_table"][m] = e["snapshot_table"]
        if s["edges"]:
            edges[m] = s["edges"]
    labels = {member_of(d, s["label"]) for s in srcs}
    newest_at = newest(session, d["log"], fanin.DBZ_SEQ[st])
    to = {}
    for prefix_member, p in newest_at.items():
        m = member_of(d, prefix_member)
        if m in labels:
            to[m] = p
    return members, extra, to, edges


def newest(session, log: str, seq: str) -> dict:
    """{source prefix: Position}: each source's newest event in the change log (a destination less its table)."""
    from lfc_change_source import cdc_log
    from lfc_change_source.contract import Position
    _, rows = cdc_log.newest_by_round(   # Debezium's round is never on the version bound: its sequence path
        session, log,
        "SELECT substring(destination, 1, length(destination) - length(substring_index(destination, '.', -1)) - 1) AS m, "
        f"max({cdc_log.SEQUENCES[seq]}) FROM {log} WHERE operation <> 'resolved' GROUP BY 1")
    return {r[0]: Position(seq, str(r[1])) for r in rows if r[1] is not None}


def _refuse_auto_cdc(d: dict) -> None:
    from .applier import chosen
    if "auto_cdc" in chosen(d).values():
        raise ValueError("debezium_zerobus: an AUTO CDC table (flowthrough.method auto_cdc) has no pipeline in this round")


def landing(w, session, d: dict, v: dict) -> dict:
    """One debezium_zerobus landing's inputs for applier.apply_landings (a record with more than one landing): {members,
    extra, to, edges, history, log}, the landing's silver layout checked (fanin_state.check_group_layout) under its own
    silver schema <silver>__<landing>. d: the record; v: the landing's view (rounds.landing_view, its "landing" name)."""
    from lfc_change_source.fanin_state import check_group_layout

    from .applier import landing_d, silver_schema
    _refuse_auto_cdc(v)
    members, extra, to, edges = inputs(w, session, v)
    check_group_layout(session, silver_schema(landing_d(d, v["landing"], {"log": v["log"]})), sorted(v["tables"]))
    return {"members": members, "extra": extra, "to": to, "edges": edges, "history": d.get("history", True),
            "log": v["log"]}


def silver(w, session, d: dict) -> dict:
    """One round over debezium_zerobus's landing: inputs, then the applier's round. An AUTO CDC cell isn't run here
    (no continuous pipeline), so a table on one is refused. A silver schema built in the earlier layout is refused
    (fanin_state.check_group_layout)."""
    from lfc_change_source.fanin_state import check_group_layout

    from .applier import apply_round, silver_schema
    _refuse_auto_cdc(d)
    members, extra, to, edges = inputs(w, session, d)
    check_group_layout(session, silver_schema(d), sorted(d["tables"]))
    ran = apply_round(session, d, members, extra, to, history=d.get("history", True), edges=edges)
    return {"silver_s": ran["silver_s"], "routes": ran["routes"], "moves": len(ran["moves"]),
            "members": sorted(ran.get("members") or {})}
