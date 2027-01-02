"""bronze_schema: an lfc_bronze landing's tables read for the record, through its connection (apply reads them before
any object is made; the route module bronze_landing never imports this: it reaches the debezium skill's reader)."""
from __future__ import annotations

SOURCE_TYPES = ("sqlserver",)   # the only source a bronze landing is read for in this first cut


def read_tables(session, p, L, tenants: list | None = None) -> dict:
    """{table: {"keys": [its primary key's columns], "columns": {name: Databricks type}}} of a bronze landing's tables,
    read through each tenant's own connection (tenants: the record's entries, {tenant, connection, database}; default the
    landing's connection for every tenant), one read per tenant schema (zerobus_debezium.remote_schema.columns). The
    tenants' columns of a table must match (the hydrate writes one table); a table with no primary key is refused (its
    changes are keyed by it). Refused for another source type, and for a tenant or table the connection doesn't show."""
    from zerobus_debezium import remote_schema
    if p.settings.type not in SOURCE_TYPES:
        raise ValueError(f"transport lfc_bronze: its source must be one of {', '.join(SOURCE_TYPES)}, not {p.settings.type!r}")
    conn = {t["tenant"]: t["connection"] for t in tenants} if tenants else {t: L.connection for t in L.tenants}
    per = {t: remote_schema.columns(session, "sqlserver", conn[t], L.database, t, tables=list(p.tables))
           for t in L.tenants}
    out = {}
    for table in p.tables:
        shapes = {t: [(c["name"], c["type"]) for c in per[t].get(table, [])] for t in L.tenants}
        absent = [t for t, s in shapes.items() if not s]
        if absent:
            raise ValueError(f"{table}: not in {', '.join(f'{t} through {conn[t]}' for t in absent)}")
        first = shapes[L.tenants[0]]
        if any(s != first for s in shapes.values()):
            raise ValueError(f"{table}: the tenants' columns differ (the hydrate writes one table)")
        keys = [c["name"] for c in per[L.tenants[0]][table] if c["pk"]]
        if not keys:
            raise ValueError(f"{table}: no primary key (a bronze table's changes are keyed by it)")
        out[table] = {"keys": keys, "columns": dict(first)}
    return out
