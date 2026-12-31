"""dbz_landing: debezium_zerobus's landing for one FlowThrough round. Debezium Server writes the change log (each
source's tables, a member a source: its destination prefix and schema), and the Volume's _sources.yaml and _schema/
say each source's snapshot and columns. This reads them into the shape rounds.apply_round takes, the gateway's
landing's shape: members {table: {member: CdcLog}}, extra {table: {"snapshot_table", "position"}}, to {member:
Position}. Readers only (lfc_fanin's source reader and lfc_change_source's log readers); the round is apply_round's."""
from __future__ import annotations

DBZ_TYPE = {"sqlserver": "SQLSERVER", "postgresql": "POSTGRESQL", "mysql": "MYSQL", "oracle": "ORACLE", "db2": "DB2",
            "cockroachdb": "COCKROACHDB"}   # the config's source.type as lfc_fanin's source_type


def inputs(w, session, d: dict) -> tuple:
    """({table: {member: CdcLog}}, {table: {"snapshot_table", "position"}} for a table a source has a snapshot of,
    {member: Position}: each member's newest event)."""
    from lfc_fanin import fanin
    from lfc_fanin.fanin import quoted
    st = DBZ_TYPE[d.get("source_type", "sqlserver")]
    srcs = fanin.dbz_sources(w, {"parts": {"volume": d["volume"], "source_type": st},
                                 "log": quoted(d["log"].replace("`", ""))})
    if any(s["edges"] for s in srcs):   # fan-in applies these; this round doesn't yet
        raise ValueError("debezium_zerobus: a source with foreign keys that have ON DELETE actions (MySQL) isn't applied "
                         "by FlowThrough's round yet")
    members, extra = {}, {}
    for s in srcs:
        for t, cdc in s["sources"].items():
            if t in d["tables"]:
                members.setdefault(t, {})[s["label"]] = cdc
        for t, e in s["extra"].items():   # the position always; the snapshot table when the Volume has one
            if t not in d["tables"]:
                continue
            ex = extra.setdefault(t, {"snapshot_table": {}, "position": {}})
            ex["position"][s["label"]] = e["position"]
            if e["snapshot_table"]:
                ex["snapshot_table"][s["label"]] = e["snapshot_table"]
    labels = {s["label"] for s in srcs}
    return members, extra, {m: p for m, p in newest(session, d["log"], fanin.DBZ_SEQ[st]).items() if m in labels}


def newest(session, log: str, seq: str) -> dict:
    """{member: Position}: each member's newest event in the change log, a member being a destination less its table
    (prefix.schema)."""
    from lfc_change_source.cdc_log import SEQUENCES
    from lfc_change_source.contract import Position
    rows = session.sql(
        "SELECT substring(destination, 1, length(destination) - length(substring_index(destination, '.', -1)) - 1) AS m, "
        f"max({SEQUENCES[seq]}) FROM {log} WHERE operation <> 'resolved' GROUP BY 1").collect()
    return {r[0]: Position(seq, str(r[1])) for r in rows if r[1] is not None}


def silver(w, session, d: dict) -> dict:
    """One round over debezium_zerobus's landing: inputs, then the applier's round. An AUTO CDC cell isn't run here
    (no continuous pipeline), so a table on one is refused."""
    from .applier import apply_round, chosen
    if "auto_cdc" in chosen(d).values():
        raise ValueError("debezium_zerobus: an AUTO CDC table (flowthrough.method auto_cdc) has no pipeline in this round")
    from lfc_change_source.fanin_state import check_group_layout

    from .applier import silver_schema
    members, extra, to = inputs(w, session, d)
    check_group_layout(session, silver_schema(d), sorted(d["tables"]))
    ran = apply_round(session, d, members, extra, {**to}, history=d.get("history", True))   # a record without the key keeps it
    return {"silver_s": ran["silver_s"], "routes": ran.get("routes"), "moves": len(ran.get("moves") or [])}
