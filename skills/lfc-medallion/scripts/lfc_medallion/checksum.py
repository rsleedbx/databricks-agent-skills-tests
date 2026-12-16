"""checksum: a table's rows as one count and digest, the same on any engine: computed where the rows are, so a source
table and its copy in Databricks compare by two numbers each (lfc-lakehouse-builder's three layers, FlowThrough's
silver against the source, lfc-fanin's two silvers).

A row's digest is the first 8 hex digits of MD5 over its columns as canonical text, as a whole number (0 .. 2^32-1);
a table's checksum is COUNT(*) and the SUM of its rows' digests: the same in any order and on any engine that has MD5
(PostgreSQL md5, and CockroachDB and YugabyteDB with it; SQL Server HASHBYTES('MD5'); Databricks md5; an XOR aggregate isn't on all of them). The sum
stays inside 64 bits up to 2^31 rows. The canonical text of a column comes from its type (RENDER: one expression per
type and engine), so every engine writes the same characters:

    integer types   the number                    decimal(p, s)   the number at scale s
    real types      the number at scale 6         char(n)         without trailing spaces
    date            days since 1970-01-01         timestamp       microseconds since 1970-01-01 (UTC)
    time            microseconds since midnight   boolean         1 or 0
    NULL            chr(1) (the same character on both)
A time of day is type "time" (the source's: Databricks keeps one as a timestamp or text, so the copy's type alone
doesn't say), its time of day on each side whatever date a cast gives it (SQL Server's TIME as datetime2: 1900-01-01).
Columns are joined with | in the given order. A Databricks session reads a TIMESTAMP_NTZ cast to TIMESTAMP in its own
time zone: run in UTC (PostgreSQL's EXTRACT(EPOCH) takes a timestamp without time zone as UTC).

    from lfc_medallion import checksum
    cols = checksum.from_databricks({"id": "BIGINT", "amount": "DECIMAL(12,2)"})
    checksum.query(cols, "postgres", '"public"."orders"')     # through remote_query on the source
    checksum.query(cols, "databricks", "`c`.`s`.`orders`")    # on the copy
"""
from __future__ import annotations

import re


def _kind(c: dict) -> tuple[str, int]:
    t = str(c.get("type", "")).lower()
    if t in ("integer", "int", "bigint", "smallint", "tinyint"):
        return "int", 0
    if t in ("decimal", "numeric"):
        return "dec", int(c.get("scale") or 0)
    if t in ("double", "float", "real"):
        return "dec", 6
    if t in ("char", "nchar"):
        return "char", 0
    if t == "date":
        return "date", 0
    if t in ("timestamptz", "timestamp with time zone", "datetimeoffset"):
        return "tstz", 0   # an instant: its own epoch, not through the session's time zone
    if t in ("timestamp", "datetime", "timestamp without time zone"):
        return "ts", 0
    if t in ("time", "time without time zone"):
        return "time", 0
    if t in ("boolean", "bool", "bit"):
        return "bool", 0
    return "text", 0


# per engine: one column's canonical text ({c}: the quoted column, {s}: a scale), the row's digest of a text ({t})
RENDER = {
    "postgres": {
        "int": "({c})::text", "dec": "CAST({c} AS numeric(38,{s}))::text", "char": "rtrim(({c})::text)",
        "date": "(({c}) - DATE '1970-01-01')::text",
        "ts": "(EXTRACT(EPOCH FROM ({c})::timestamp) * 1000000)::bigint::text",   # a wall time, taken as UTC
        "tstz": "(EXTRACT(EPOCH FROM ({c})::timestamptz) * 1000000)::bigint::text",   # an instant
        "time": "(EXTRACT(EPOCH FROM ({c})::time) * 1000000)::bigint::text",
        "bool": "CASE WHEN {c} THEN '1' ELSE '0' END", "text": "({c})::text",
        "null": "COALESCE({x}, chr(1))", "join": " || '|' || ",
        "digest": "('x' || substr(md5({t}), 1, 8))::bit(32)::bigint", "q": '"{n}"',
        "sum": "COALESCE(SUM({d}), 0)::bigint"},   # SUM of bigint is numeric in PostgreSQL
    "databricks": {
        "int": "CAST({c} AS STRING)", "dec": "CAST(CAST({c} AS DECIMAL(38,{s})) AS STRING)",
        "char": "rtrim(CAST({c} AS STRING))", "date": "CAST(unix_date(CAST({c} AS DATE)) AS STRING)",
        "ts": "CAST(unix_micros(CAST({c} AS TIMESTAMP)) AS STRING)",
        "tstz": "CAST(unix_micros(CAST({c} AS TIMESTAMP)) AS STRING)",
        # a time of day kept as a timestamp or as text: its own day's midnight off (text casts to today's)
        "time": "CAST(unix_micros(CAST({c} AS TIMESTAMP)) - unix_micros(date_trunc('DAY', CAST({c} AS TIMESTAMP))) AS STRING)",
        "bool": "CASE WHEN {c} THEN '1' ELSE '0' END", "text": "CAST({c} AS STRING)",
        "null": "COALESCE({x}, chr(1))", "join": " || '|' || ",
        "digest": "CAST(conv(substr(md5({t}), 1, 8), 16, 10) AS BIGINT)", "q": "`{n}`",
        "sum": "COALESCE(SUM({d}), 0)"},
    # SQL Server (through remote_query on a SQLSERVER connection): MD5's first 4 bytes as an unsigned number, as
    # Databricks' conv(substr(md5), 16, 10); text as varchar (ASCII the same bytes as UTF-8; an nvarchar would hash
    # UTF-16); GROUP BY a column, as it has no GROUP BY 1
    "sqlserver": {
        "int": "CAST({c} AS varchar(40))", "dec": "CAST(CAST({c} AS decimal(38,{s})) AS varchar(60))",
        "char": "RTRIM(CAST({c} AS varchar(max)))", "date": "CAST(DATEDIFF(day, '19700101', {c}) AS varchar(20))",
        "ts": "CAST(DATEDIFF_BIG(microsecond, '19700101', CAST({c} AS datetime2)) AS varchar(30))",
        "tstz": "CAST(DATEDIFF_BIG(microsecond, '19700101', CAST(SWITCHOFFSET({c}, '+00:00') AS datetime2)) AS varchar(30))",
        "time": "CAST(DATEDIFF_BIG(microsecond, CAST('00:00:00' AS time), CAST({c} AS time)) AS varchar(30))",
        "bool": "CASE WHEN {c} = 1 THEN '1' ELSE '0' END", "text": "CAST({c} AS varchar(max))",
        "null": "COALESCE({x}, CHAR(1))", "join": " + '|' + ",
        "digest": "CAST(CAST(SUBSTRING(HASHBYTES('MD5', {t}), 1, 4) AS binary(4)) AS bigint)", "q": "[{n}]",
        "sum": "COALESCE(SUM({d}), 0)", "group": "GROUP BY {by}"},
}


def row_text(columns: list[dict], engine: str) -> str:
    r = RENDER[engine]
    parts = []
    for c in columns:
        k, s = _kind(c)
        x = r[k].format(c=r["q"].format(n=c["name"]), s=s)
        parts.append(r["null"].format(x=x))
    return r["join"].join(parts)


def query(columns: list[dict], engine: str, relation: str, where: str = "", label: str | None = None,
          by: str | None = None) -> str:
    """SELECT rows, digest FROM relation [WHERE ...]: the table's count and digest sum on that engine. label: a
    constant first column `g` (one part of a UNION ALL over many tables); by: a column to group by, as `g` (every
    source of an n:1 table in one query)."""
    r = RENDER[engine]
    d = r["digest"].format(t=f"({row_text(columns, engine)})")
    g = f"'{label}' AS g, " if label is not None else f"{by} AS g, " if by else ""
    return (f"SELECT {g}COUNT(*) AS n_rows, {r['sum'].format(d=d)} AS digest FROM {relation}"
            + (f" WHERE {where}" if where else "") + (" " + r.get("group", "GROUP BY 1").format(by=by) if by else ""))


def from_databricks(types: dict) -> list[dict]:
    """[{name, type, scale}] for checksum from {column: Databricks SQL type} (DESCRIBE's), in its order: a DECIMAL's
    scale, a TIMESTAMP_NTZ as a wall time and a TIMESTAMP as an instant."""
    out = []
    for name, t in types.items():
        u = t.strip().upper()
        m = re.match(r"(DECIMAL|NUMERIC)\s*\(\s*\d+\s*,\s*(\d+)\s*\)", u)
        if m:
            out.append({"name": name, "type": "decimal", "scale": int(m.group(2))})
            continue
        kind = {"TINYINT": "tinyint", "SMALLINT": "smallint", "INT": "int", "INTEGER": "int", "BIGINT": "bigint",
                "LONG": "bigint", "FLOAT": "float", "REAL": "real", "DOUBLE": "double", "DATE": "date",
                "TIMESTAMP_NTZ": "timestamp", "TIMESTAMP": "timestamptz", "BOOLEAN": "boolean"}.get(u, "text")
        out.append({"name": name, "type": kind})
    return out


def describe(sql, relation: str) -> list[dict]:
    """A Databricks table's columns for query(), from DESCRIBE (sql: Warehouse.sql or spark.sql)."""
    rows = [r for r in sql(f"DESCRIBE {relation}").collect() if r[0] and not str(r[0]).startswith("#")]
    seen = {}
    for r in rows:
        seen.setdefault(r[0], r[1])   # DESCRIBE lists a partition column twice
    return from_databricks(seen)


def databricks(sql, relation: str, columns: list[dict]) -> tuple[int, int]:
    """(rows, digest) of a Databricks table over these columns."""
    r = sql(query(columns, "databricks", relation)).collect()[0]
    return int(r[0]), int(r[1])
