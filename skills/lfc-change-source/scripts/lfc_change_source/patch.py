"""A patch: some keys' rows read again from the source, in parts a source takes, into one Delta table.

    from lfc_change_source import patch
    keys = patch.keys_from(wh, "`c`.`s`.`suspect_orders`", ["id"])     # read once, from a Delta table
    got = patch.fetch(wh, "sqlserver", "conn", "db", "[dbo].[orders]", ["id"], keys, "`c`.`s`.`orders_patch`",
                      columns, bytes_per_row=patch.bytes_per_row(wh, "`c`.`s_snap`.`orders`"))

A suspect table needs only its suspect keys again, not a whole snapshot. The keys are read once from a Delta table
(a check's or a person's), then fetched through the connection's remote_query in parts: as many keys a part as fit
BUDGET bytes at the table's bytes a row (its snapshot's DESCRIBE DETAIL), at most MAX_KEYS, the parts at once under
the source's cap (source_cap). A replay read like any snapshot: the caller takes the log's position just before it,
and silver (lfc_log_silver silver.patch) applies these rows at it with each key's changes after it.
"""
import datetime as dt
import decimal
import time

from . import intake, source_cap

BUDGET = 64 * 1024 * 1024   # bytes a part reads from the source, at the table's bytes a row
MAX_KEYS = 1000             # keys a part names, however small its rows (the query's text)


def keys_from(session, keys_table: str, key_cols: list) -> list:
    """The distinct keys in a Delta table, as tuples in key_cols' order."""
    cols = ", ".join(intake._q(k) for k in key_cols)
    return [tuple(r[i] for i in range(len(key_cols)))
            for r in session.sql(f"SELECT DISTINCT {cols} FROM {intake.quoted(keys_table)}").collect()]


def bytes_per_row(session, table: str) -> float | None:
    """A Delta table's stored bytes a row (DESCRIBE DETAIL's sizeInBytes over its count; compressed, so a part
    reads more from the source than it stores); None for an empty table or one without a size."""
    t = intake.quoted(table)
    size, rows = intake._bytes(session, t), intake._rows(session, t)
    return size / rows if size and rows else None


def part_size(row_bytes: float | None, budget: int = BUDGET, max_keys: int = MAX_KEYS) -> int:
    """Keys a part names: budget over the bytes a row, 1 to max_keys (no size known: max_keys)."""
    if not row_bytes:
        return max_keys
    return max(1, min(max_keys, int(budget // row_bytes)))


def parts(keys: list, size: int) -> list:
    """keys in parts of size."""
    return [keys[i:i + size] for i in range(0, len(keys), size)]


def ident(engine: str, name: str) -> str:
    """A column as the source's SQL names it, quoted."""
    if engine == "sqlserver":
        return "[" + name.replace("]", "]]") + "]"
    if engine in ("mysql", "mariadb"):
        return "`" + name.replace("`", "``") + "`"
    return '"' + name.replace('"', '""') + '"'


def literal(engine: str, v) -> str:
    """A key's value as a literal of the source's SQL (a string the source compares by its own collation)."""
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return ("1" if v else "0") if engine in ("sqlserver", "oracle") else ("TRUE" if v else "FALSE")
    if isinstance(v, (int, float, decimal.Decimal)):
        return str(v)
    if isinstance(v, dt.datetime):
        s = v.isoformat(sep=" ")
        return f"TIMESTAMP '{s}'" if engine == "oracle" else f"'{s}'"
    if isinstance(v, dt.date):
        return f"DATE '{v.isoformat()}'" if engine == "oracle" else f"'{v.isoformat()}'"
    s = str(v).replace("'", "''")
    return f"N'{s}'" if engine == "sqlserver" else f"'{s}'"


def where(engine: str, key_cols: list, part: list) -> str:
    """The source's predicate for a part's keys: one key column IN (...), several an OR of ANDs; a NULL key IS NULL."""
    names = [ident(engine, k) for k in key_cols]
    if len(key_cols) == 1:
        vals = [k[0] for k in part]
        have = [literal(engine, v) for v in vals if v is not None]
        terms = ([f"{names[0]} IN ({', '.join(have)})"] if have else []) + \
                ([f"{names[0]} IS NULL"] if any(v is None for v in vals) else [])
        return " OR ".join(terms) or "1 = 0"
    return " OR ".join("(" + " AND ".join(f"{n} IS NULL" if v is None else f"{n} = {literal(engine, v)}"
                                          for n, v in zip(names, k)) + ")" for k in part) or "1 = 0"


def fetch(session, engine: str, connection: str, database: str, source_table: str, key_cols: list, keys: list,
          target: str, columns: list, bytes_per_row: float | None = None, option: str = "database",
          budget: int = BUDGET, max_keys: int = MAX_KEYS) -> dict:
    """keys' rows of source_table (as the source names it, quoted) read through connection's remote_query into
    target, typed as the source's (columns: intake's [{name, type}]), in parts (part_size) at once under the source's
    cap: {"table", "rows", "keys", "parts", "seconds"}. A key the source no longer holds has no row: silver deletes it."""
    t0, target = time.time(), intake.quoted(target)

    def reader(pred: str) -> str:
        q = f"SELECT * FROM {source_table} WHERE {pred}"
        return f"remote_query({intake._lit(connection)}, {option} => {intake._lit(database)}, query => {intake._lit(q)})"
    empty = reader("1 = 0")
    have = intake._columns_of(session, empty)
    intake._copy(session, empty, have, target, columns, how=f"patch of {len(keys)} key(s) through {connection}")
    sel = ", ".join(f"{intake.value_sql(c, have)} AS {intake._q(c['name'])}" for c in columns)
    ps = parts(list(keys), part_size(bytes_per_row, budget, max_keys))
    source_cap.each(connection, ps, lambda p: session.sql(
        f"INSERT INTO {target} SELECT {sel} FROM {reader(where(engine, key_cols, p))}").collect())
    return {"table": target, "rows": intake._rows(session, target), "keys": len(keys), "parts": len(ps),
            "seconds": round(time.time() - t0, 1)}
