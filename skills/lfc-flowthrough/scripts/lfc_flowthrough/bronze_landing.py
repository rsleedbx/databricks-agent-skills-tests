"""bronze_landing: FlowThrough's lfc_bronze landing, the tenants' bronze tables read for their change data feed (the
landing adapter is lfc_change_source.land.bronze). This module reads what the record needs before any object is made:
each table's primary key and columns, through the landing's own connection (read_tables). The land step and the
silver inputs are in the rest of this module's callers (job.py, applier.py)."""
from __future__ import annotations

SOURCE_TYPES = ("sqlserver",)   # the only source a bronze landing is read for in this first cut


def read_tables(session, p, L) -> dict:
    """{table: {"keys": [its primary key's columns], "columns": {name: Databricks type}}} of a bronze landing's tables,
    read through its connection (zerobus_debezium.remote_schema.columns, one read per tenant schema). The tenants'
    columns of a table must match (the hydrate writes one table); a table with no primary key is refused (its changes
    are keyed by it). Refused for another source type, and for a tenant or table the connection doesn't show."""
    from zerobus_debezium import remote_schema
    if p.settings.type not in SOURCE_TYPES:
        raise ValueError(f"transport lfc_bronze: its source must be one of {', '.join(SOURCE_TYPES)}, not {p.settings.type!r}")
    per = {t: remote_schema.columns(session, "sqlserver", L.connection, L.database, t, tables=list(p.tables))
           for t in L.tenants}
    out = {}
    for table in p.tables:
        shapes = {t: [(c["name"], c["type"]) for c in per[t].get(table, [])] for t in L.tenants}
        absent = [t for t, s in shapes.items() if not s]
        if absent:
            raise ValueError(f"{table}: not in {', '.join(absent)} through {L.connection}")
        first = shapes[L.tenants[0]]
        if any(s != first for s in shapes.values()):
            raise ValueError(f"{table}: the tenants' columns differ (the hydrate writes one table)")
        keys = [c["name"] for c in per[L.tenants[0]][table] if c["pk"]]
        if not keys:
            raise ValueError(f"{table}: no primary key (a bronze table's changes are keyed by it)")
        out[table] = {"keys": keys, "columns": dict(first)}
    return out
