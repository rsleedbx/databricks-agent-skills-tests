"""crdb_export: a CockroachDB snapshot as of a time, its own EXPORT INTO PARQUET ... AS OF SYSTEM TIME, one folder a
table (the harness's --snap files, run_cdf's default). Numeric and time go out as text: v25.4.13 writes a DECIMAL as a
BYTE_ARRAY filled with the number's text (docs/findings.md, crdb-export-parquet-decimal), a TIME as Parquet's
INT64 TIME(MICROS) and a UUID as FIXED_LEN_BYTE_ARRAY (UUID), both of which read_files refuses
(PARQUET_TYPE_ILLEGAL); the snapshot's reader casts them back by the source's types (a uuid is a STRING there).

    rows = src(crdb_export.columns_sql("lfc", "tpcc"))                  # tsv with its header, on the source
    for t, q in crdb_export.statements(rows, "lfc", "tpcc", lambda t: f"nodelocal://self/x/{t}", "1797...0").items():
        src(q)
"""
from __future__ import annotations

AS_TEXT = ("numeric", "time without time zone", "time with time zone", "uuid")


def ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def lit(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def columns_sql(database: str, schema: str, leave_out: tuple = ()) -> str:
    """Each visible column of the schema's tables, in order: table, column, data type (tsv, a header first)."""
    out = "".join(f" AND table_name <> {lit(t)}" for t in leave_out)
    return (f"SELECT table_name, column_name, data_type FROM {ident(database)}.information_schema.columns WHERE "
            f"table_schema = {lit(schema)} AND is_hidden = 'NO'{out} ORDER BY table_name, ordinal_position;\n")


def select_list(cols: list) -> str:
    """[(column, data type)] as EXPORT's select list: numeric and time as text, under their own names."""
    return ", ".join(f"{ident(c)}::STRING AS {ident(c)}" if t in AS_TEXT else ident(c) for c, t in cols)


def statements(rows: str, database: str, schema: str, uri_of, as_of: str) -> dict:
    """{table: its EXPORT INTO PARQUET into uri_of(table), as of as_of (an HLC or a time CockroachDB takes)}, from
    columns_sql's output."""
    cols: dict = {}
    for ln in rows.splitlines()[1:]:
        p = ln.split("\t")
        if len(p) >= 3:
            cols.setdefault(p[0], []).append((p[1], p[2]))
    return {t: f"EXPORT INTO PARQUET {lit(uri_of(t))} FROM SELECT {select_list(cs)} FROM "
               f"{ident(database)}.{ident(schema)}.{ident(t)} AS OF SYSTEM TIME {lit(as_of)};\n"
            for t, cs in cols.items()}
