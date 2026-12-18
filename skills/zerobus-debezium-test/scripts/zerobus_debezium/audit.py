"""audit: the history check's truth in a source, as SQL: an audit table and triggers on each table writing every row
change, in commit order, as JSON, to a table no producer captures. The history check reads it back as the source's
own history (CockroachDB needs none: its changefeed reads AS OF SYSTEM TIME).

    sql = audit.triggers("mysql", tables)              # tables: the model's (schema.yaml's "tables")
    sql = audit.triggers("postgres", schema="tpch1")   # PostgreSQL, YugabyteDB, SQL Server, Oracle loop over the
                                                       # catalog themselves: no tables needed

    python -m zerobus_debezium.audit --engine mysql schema.yaml [--only TABLE --replace]

Per engine:
  postgres, yugabytedb  <schema>.audit, one trigger function (to_jsonb(NEW)), op the trigger's TG_OP
  sqlserver  dbo.audit, a trigger per dbo table (FOR JSON PATH of inserted), op W or D
  oracle     LFC_AUDIT (AUDIT is a reserved word), a trigger per table (JSON_OBJECT of :NEW), op W or D
  mysql      audit, three triggers per table from the model (a trigger can't loop over columns); a boolean
             (TINYINT(1)) as JSON true/false, as the other sources write it. One statement a line, none with
             BEGIN ... END, so no DELIMITER is needed. The binlog has the audit table too; no producer's list names it.
  db2        LFC_AUDIT (no LFC_ table is put into capture mode), names in upper case as Db2 keeps unquoted ones;
             decimals as text, timestamps and times as ISO (JSON_OBJECT's own forms aren't JSON numbers or ISO); each
             trigger ends with a line "@" (the client's terminator for a statement it can't end at ";").
  informix   lfc_audit; no JSON_OBJECT, so each row's JSON is built as text: numbers as they cast to LVARCHAR,
             strings quoted (a quote and a backslash escaped), dates and datetimes as text, booleans true/false, NULL
             as null; each value trimmed (Informix pads the CASE that picks it). Each trigger ends with "@", as Db2's.
only + replace (MySQL): that table's triggers only, dropped first and made again from the schema as it is now: a
trigger that names a column a schema change dropped fails every change to its table.
"""
# ruff: noqa: E501  (the SQL is kept as the sources ran it, line for line)
from __future__ import annotations

import argparse
import sys

TABLE = {"postgres": "audit", "yugabytedb": "audit", "sqlserver": "audit", "mysql": "audit", "oracle": "lfc_audit",
         "db2": "LFC_AUDIT", "informix": "lfc_audit"}


def _lit(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def _postgres(schema: str) -> str:
    return f"""CREATE TABLE {schema}.audit (seq BIGSERIAL PRIMARY KEY, tbl TEXT NOT NULL, op TEXT NOT NULL, row_data JSONB);
CREATE FUNCTION {schema}.audit_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
  INSERT INTO {schema}.audit (tbl, op, row_data) VALUES (TG_TABLE_NAME, TG_OP, CASE WHEN TG_OP = 'DELETE' THEN NULL ELSE to_jsonb(NEW) END);
  RETURN NULL; END $$;
DO $$ DECLARE t text; BEGIN
  FOR t IN SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = '{schema}' AND c.relkind IN ('r', 'p') AND c.relname <> 'audit' LOOP
    EXECUTE format('CREATE TRIGGER %I AFTER INSERT OR UPDATE OR DELETE ON {schema}.%I FOR EACH ROW EXECUTE FUNCTION {schema}.audit_fn()', t || '_audit', t); END LOOP; END $$;
"""


SQLSERVER = """CREATE TABLE dbo.audit (seq BIGINT IDENTITY(1, 1) PRIMARY KEY, tbl NVARCHAR(128) NOT NULL, op CHAR(1) NOT NULL, row_data NVARCHAR(MAX));
GO
DECLARE @t sysname, @n nvarchar(300), @q nvarchar(max);
DECLARE c CURSOR LOCAL FAST_FORWARD FOR SELECT t.name FROM sys.tables t
  WHERE t.schema_id = SCHEMA_ID('dbo') AND t.is_ms_shipped = 0 AND t.name NOT IN ('audit', 'systranschemas');
OPEN c; FETCH NEXT FROM c INTO @t;
WHILE @@FETCH_STATUS = 0 BEGIN
  SET @n = N'N''' + REPLACE(@t, '''', '''''') + N'''';
  SET @q = N'CREATE TRIGGER dbo.' + QUOTENAME(@t + N'_audit') + N' ON dbo.' + QUOTENAME(@t) + N' AFTER INSERT, UPDATE, DELETE AS BEGIN
    SET NOCOUNT ON;
    INSERT INTO dbo.audit (tbl, op, row_data) SELECT ' + @n + N', ''W'', (SELECT i.* FOR JSON PATH, WITHOUT_ARRAY_WRAPPER, INCLUDE_NULL_VALUES) FROM inserted i;
    INSERT INTO dbo.audit (tbl, op, row_data) SELECT ' + @n + N', ''D'', NULL FROM deleted WHERE NOT EXISTS (SELECT 1 FROM inserted);
  END';
  EXEC sp_executesql @q;
  FETCH NEXT FROM c INTO @t;
END
CLOSE c; DEALLOCATE c;
GO
"""

ORACLE = """CREATE TABLE lfc_audit (seq NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY, tbl VARCHAR2(128) NOT NULL, op VARCHAR2(1) NOT NULL, row_data CLOB);
DECLARE
  cols CLOB;
BEGIN
  FOR t IN (SELECT table_name FROM user_tables WHERE table_name NOT LIKE 'LFC\\_%' ESCAPE '\\' ORDER BY 1) LOOP
    cols := NULL;
    FOR c IN (SELECT column_name FROM user_tab_columns WHERE table_name = t.table_name ORDER BY column_id) LOOP
      cols := cols || CASE WHEN cols IS NOT NULL THEN ', ' END || '''' || c.column_name || ''' VALUE :NEW."' || c.column_name || '"';
    END LOOP;
    EXECUTE IMMEDIATE 'CREATE OR REPLACE TRIGGER "' || SUBSTR(t.table_name, 1, 120) || '_AUD" AFTER INSERT OR UPDATE OR DELETE ON "'
      || t.table_name || '" FOR EACH ROW BEGIN IF DELETING THEN INSERT INTO lfc_audit (tbl, op, row_data) VALUES (''' || t.table_name
      || ''', ''D'', NULL); ELSE INSERT INTO lfc_audit (tbl, op, row_data) VALUES (''' || t.table_name || ''', ''W'', JSON_OBJECT('
      || cols || ' NULL ON NULL RETURNING CLOB)); END IF; END;';
  END LOOP;
END;
/
"""

WHEN = (("INSERT", "W"), ("UPDATE", "W"), ("DELETE", "D"))


def _mysql(tables: list, replace: bool) -> list[str]:
    def q(n):
        return "`" + n.replace("`", "``") + "`"

    def val(c):
        x = f"NEW.{q(c['name'])}"
        if c.get("type") in ("boolean", "bool"):
            return f"IF({x} IS NULL, NULL, IF({x}, CAST('true' AS JSON), CAST('false' AS JSON)))"
        return x
    out = [] if replace else ["CREATE TABLE audit (seq BIGINT AUTO_INCREMENT PRIMARY KEY, tbl VARCHAR(128) NOT NULL, "
                              "op CHAR(1) NOT NULL, row_data JSON);"]
    for t in tables:
        n = t["name"]
        obj = "JSON_OBJECT(" + ", ".join(f"{_lit(c['name'])}, {val(c)}" for c in t["columns"]) + ")"
        for when, op in WHEN:
            name = q(n[:58] + "_a" + when[0].lower())
            if replace:
                out.append(f"DROP TRIGGER IF EXISTS {name};")
            out.append(f"CREATE TRIGGER {name} AFTER {when} ON {q(n)} FOR EACH ROW "
                       f"INSERT INTO audit (tbl, op, row_data) VALUES ({_lit(n)}, '{op}', {obj if op == 'W' else 'NULL'});")
    return out


def _informix(tables: list) -> list[str]:
    def jv(c):   # a column of the new row as JSON text
        x, ty = f"n.{c['name'].lower()}", c.get("type")
        if ty in ("integer", "long", "int", "bigint", "smallint", "decimal", "numeric", "float", "double", "real"):
            v = f"{x}::LVARCHAR"
        elif ty in ("boolean", "bool"):
            v = f"CASE WHEN {x} = 't' THEN 'true' ELSE 'false' END"
        elif ty == "date":
            v = f"'\"' || TO_CHAR({x}, '%Y-%m-%d') || '\"'"
        elif ty in ("timestamp", "timestamptz", "time"):
            v = f"'\"' || {x}::LVARCHAR || '\"'"
        else:
            v = f"'\"' || REPLACE(REPLACE({x}, '\\', '\\\\'), '\"', '\\\"') || '\"'"
        # trimmed: a CASE of the literal 'null' and an LVARCHAR cast comes back blank-padded to 2048 characters, and
        # TPC-DS's date_dim (16 integers) then passed the audit column's 32000
        return f"TRIM(CASE WHEN {x} IS NULL THEN 'null' ELSE {v} END)"
    out = ["CREATE TABLE lfc_audit (seq SERIAL8 PRIMARY KEY, tbl VARCHAR(128) NOT NULL, op CHAR(1) NOT NULL, "
           "row_data LVARCHAR(32000));"]
    for t in tables:
        n = t["name"].lower()
        # keys in lower case, as Informix folds the names (TPC-DI's SK_TimeID is sk_timeid there)
        obj = "'{' || " + " || ',' || ".join(f"'\"{c['name'].lower()}\":' || {jv(c)}" for c in t["columns"]) + " || '}'"
        for when, op in WHEN:
            ref = "REFERENCING NEW AS n " if when != "DELETE" else ""
            out.append(f"CREATE TRIGGER {n[:100]}_a{when[0].lower()} {when} ON {n} {ref}FOR EACH ROW "
                       f"(INSERT INTO lfc_audit (tbl, op, row_data) VALUES ({_lit(n)}, '{op}', "
                       f"{obj if op == 'W' else 'NULL'}))\n@")
    return out


def _db2(tables: list) -> list[str]:
    def q(n):
        return '"' + n.upper().replace('"', '""') + '"'

    def dv(c):   # a column as JSON_OBJECT should write it
        x, ty = f"N.{q(c['name'])}", c.get("type")
        if ty in ("decimal", "numeric"):   # as text: JSON_OBJECT writes -999.99 as -0000000000999.99, which isn't JSON
            return f"CAST({x} AS VARCHAR(64))"
        if ty in ("timestamp", "timestamptz"):   # ISO: JSON_OBJECT writes Db2's own 1970-01-01-00.00.01.000000
            return f"VARCHAR_FORMAT({x}, 'YYYY-MM-DD HH24:MI:SS.FF6')"
        if ty in ("time", "timetz"):   # and 00.00.01 for a time
            return f"VARCHAR_FORMAT(TIMESTAMP(DATE('2000-01-01'), {x}), 'HH24:MI:SS.FF6')"
        return x
    out = ["CREATE TABLE LFC_AUDIT (SEQ BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, TBL VARCHAR(128) NOT NULL, "
           "OP CHAR(1) NOT NULL, ROW_DATA CLOB(1M));"]
    for t in tables:
        n = t["name"].upper()
        obj = ("JSON_OBJECT(" + ", ".join(f"KEY {_lit(c['name'].upper())} VALUE {dv(c)}" for c in t["columns"])
               + " NULL ON NULL RETURNING CLOB(1M))")
        for when, op in WHEN:
            ref = "REFERENCING NEW AS N " if when != "DELETE" else ""
            out.append(f"CREATE TRIGGER {q(n[:100] + '_A' + when[0])} AFTER {when} ON {q(n)} {ref}FOR EACH ROW "
                       f"INSERT INTO LFC_AUDIT (TBL, OP, ROW_DATA) VALUES ({_lit(n)}, '{op}', {obj if op == 'W' else 'NULL'})\n@")
    return out


def triggers(engine: str, tables: list | None = None, schema: str = "", only: str | None = None,
             replace: bool = False) -> str:
    """The SQL that makes the audit table and its triggers in the source (run as the tables' owner, in its schema).
    tables: the model's (needed by mysql, db2, informix); schema: PostgreSQL's and YugabyteDB's; only + replace:
    one table's triggers made again (mysql)."""
    if engine in ("postgres", "yugabytedb"):
        if not schema:
            raise ValueError(f"audit {engine}: the schema")
        return _postgres(schema)
    if engine == "sqlserver":   # dbo unless a schema of its own (one database, a schema a source)
        return SQLSERVER if schema in ("", "dbo") else SQLSERVER.replace("dbo.", f"{schema}.").replace(
            "'dbo'", f"'{schema}'")
    if engine == "oracle":
        return ORACLE
    if engine not in ("mysql", "db2", "informix"):
        raise ValueError(f"audit: no triggers for {engine} (its changefeed reads the history)")
    if tables is None:
        raise ValueError(f"audit {engine}: the model's tables")
    if replace and engine != "mysql":
        raise ValueError("audit: replace is for mysql")
    tables = [t for t in tables if not only or t["name"] == only]
    lines = _mysql(tables, replace) if engine == "mysql" else _informix(tables) if engine == "informix" else _db2(tables)
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    import yaml
    ap = argparse.ArgumentParser(prog="python -m zerobus_debezium.audit", description=__doc__.split("\n\n")[0])
    ap.add_argument("schema_yaml", nargs="?", help="the model's schema.yaml (mysql, db2, informix)")
    ap.add_argument("--engine", required=True, choices=sorted(TABLE))
    ap.add_argument("--schema", default="", help="PostgreSQL's and YugabyteDB's schema")
    ap.add_argument("--only")
    ap.add_argument("--replace", action="store_true")
    a = ap.parse_args(argv)
    tables = None
    if a.schema_yaml:
        with open(a.schema_yaml) as f:
            tables = yaml.safe_load(f)["tables"]
    sys.stdout.write(triggers(a.engine, tables, a.schema, a.only, a.replace))
    return 0


if __name__ == "__main__":
    sys.exit(main())
