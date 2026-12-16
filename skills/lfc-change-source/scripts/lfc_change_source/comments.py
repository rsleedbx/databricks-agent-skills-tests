"""comments: the COMMENTs on a table's columns and on the table, what a person or Genie reads to know what a column
holds (its unit, how it is measured, the values it takes, what NULL means). A CREATE TABLE IF NOT EXISTS carries them
inline (column_sql); a table made before them gets them with ensure(): one DESCRIBE TABLE EXTENDED, then, only when a
comment differs, one ALTER TABLE ... ALTER COLUMN a COMMENT '..', b COMMENT '..' for all its columns (Databricks SQL
takes several columns in one; a view: a COMMENT ON COLUMN each) and a COMMENT ON TABLE. A column the table doesn't
have is skipped, so one set of comments serves tables of several shapes (a change log's).

    from lfc_change_source import comments
    cols = comments.columns_sql([("run", "INT"), ("at", "TIMESTAMP")], {"run": "The run's number", "at": "When"})
    comments.ensure(session, "`c`.`s`.`runs`", {"run": "The run's number"}, "Each run")   # the statements run
"""
from __future__ import annotations


def sq(text: str) -> str:
    """Text inside a SQL string literal: a quote doubled."""
    return str(text).replace("'", "''")


def column_sql(name: str, sql_type: str, comment: str | None) -> str:
    """One column of a CREATE TABLE's list, with its comment: `name` TYPE COMMENT '...'."""
    return f"`{name}` {sql_type}" + (f" COMMENT '{sq(comment)}'" if comment else "")


def columns_sql(columns, comments: dict) -> str:
    """A CREATE TABLE's column list from [(name, type)], each with its comment from {name: comment}."""
    return ", ".join(column_sql(n, t, comments.get(n)) for n, t in columns)


def described(rows) -> dict:
    """{"type": MANAGED, VIEW, ..., "comment": the table's or None, "columns": {name: comment or None}} from DESCRIBE
    TABLE EXTENDED's rows (col_name, data_type, comment): the columns up to the first blank or "# ..." row."""
    cols, info, part = {}, {}, "columns"
    for r in rows:
        name = str(r[0] or "")
        if name.startswith("# Detailed"):
            part = "detail"
        elif part == "detail":
            info[name] = r[1]
        elif not name or name.startswith("#"):
            part = "other"   # past the columns: partition or clustering information
        elif part == "columns":
            cols[name] = r[2] or None
    return {"type": info.get("Type"), "comment": info.get("Comment") or None, "columns": cols}


def statements(table: str, have: dict, columns: dict, table_comment: str | None = None) -> list:
    """The statements that give `table` (quoted) the comments it lacks: its columns' ({name: comment}, the columns
    it has only) and its own; have: described()'s. [] when every comment is there already."""
    got = {k.lower(): v for k, v in have["columns"].items()}
    todo = [(n, c) for n, c in columns.items() if n.lower() in got and (got[n.lower()] or "") != c]
    out = []
    if todo and have.get("type") == "VIEW":
        out += [f"COMMENT ON COLUMN {table}.`{n}` IS '{sq(c)}'" for n, c in todo]
    elif todo:
        out.append(f"ALTER TABLE {table} ALTER COLUMN " + ", ".join(f"`{n}` COMMENT '{sq(c)}'" for n, c in todo))
    if table_comment and (have.get("comment") or "") != table_comment:
        out.append(f"COMMENT ON TABLE {table} IS '{sq(table_comment)}'")
    return out


def describe(session, table: str) -> dict | None:
    """described() of `table` (quoted), from one DESCRIBE TABLE EXTENDED; None when it isn't there."""
    try:
        return described(session.sql(f"DESCRIBE TABLE EXTENDED {table}").collect())
    except Exception as e:  # noqa: BLE001  Spark's AnalysisException or the warehouse's RuntimeError
        if "TABLE_OR_VIEW_NOT_FOUND" in str(e):
            return None
        raise


def ensure(session, table: str, columns: dict, table_comment: str | None = None, have: dict | None = None) -> list:
    """`table` (quoted) given the comments it lacks (statements()): one DESCRIBE TABLE EXTENDED (none when `have`,
    described()'s, is given), then a statement only for what differs. A table that isn't there: nothing. The
    statements run."""
    have = have if have is not None else describe(session, table)
    out = statements(table, have, columns, table_comment) if have else []
    for s in out:
        session.sql(s).collect()
    return out
