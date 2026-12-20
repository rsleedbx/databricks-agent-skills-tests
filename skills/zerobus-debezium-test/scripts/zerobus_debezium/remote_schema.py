"""remote_schema: a source's columns through a Unity Catalog connection (remote_query on the SQL warehouse): each
table's columns in order, their Databricks types, the primary key and literal defaults. The route reads them to type
a snapshot and to find each table's key; the test harness (vm) writes them as statschema's schema.yaml.

    cols = remote_schema.columns(wh, "cockroachdb", "my-conn", "tpcc", "public")
    # {"orders": [{"name": "o_id", "type": "INT", "pk": True, "default": ""}, ...], ...}
"""
from __future__ import annotations

CONN_TYPE = {"mysql": "MYSQL", "sqlserver": "SQLSERVER", "oracle": "ORACLE"}   # the UC connection's type, else POSTGRESQL
# the schema query's filter and data_type per engine: CockroachDB's hidden rowid; SQL Server's CDC table in dbo, and
# its type names as PostgreSQL's (FETCH's CASE)
HIDDEN = {"cockroachdb": " AND c.is_hidden = 'NO'", "sqlserver": " AND c.table_name <> 'systranschemas'"}
DTYPE = {"sqlserver": "CASE c.data_type WHEN 'int' THEN 'integer' WHEN 'decimal' THEN 'numeric' WHEN 'bit' THEN "
                      "'boolean' WHEN 'float' THEN 'double precision' WHEN 'datetime2' THEN "
                      "'timestamp without time zone' WHEN 'datetime' THEN 'timestamp without time zone' WHEN "
                      "'datetimeoffset' THEN 'timestamp with time zone' WHEN 'time' THEN 'time without time zone' WHEN "
                      "'char' THEN 'character' WHEN 'nchar' THEN 'character' ELSE c.data_type END"}
# a PostgreSQL-dialect data_type's Databricks type (numeric: DECIMAL(precision,scale); anything else STRING), as the
# schema query's CASE and host_reads.schema_rows (SCHEMA_VIA=volume) both map it
PG_TYPES = {"bigint": "BIGINT", "integer": "INT", "smallint": "SMALLINT", "boolean": "BOOLEAN", "double precision": "DOUBLE",
            "real": "FLOAT", "date": "DATE", "timestamp without time zone": "TIMESTAMP_NTZ",
            "timestamp with time zone": "TIMESTAMP", "time without time zone": "TIME", "time with time zone": "TIMETZ",
            "character": "CHAR"}
# a column default kept only when it's a literal (quoted, or a number), its cast cut off
LITERAL_DEFAULT = (r"^-?[0-9.]+(:::?[A-Za-z ]+)?$", r":::?[A-Za-z ]+$")
# a source's columns from its information_schema: table, ordinal, column, data_type, precision, scale, 1 in the key,
# default (run through the UC connection, or on the host with SCHEMA_VIA=volume)
FETCH_INNER = """SELECT c.table_name, c.ordinal_position, c.column_name, {dtype} AS data_type, c.numeric_precision,
              c.numeric_scale, CASE WHEN k.column_name IS NULL THEN 0 ELSE 1 END AS in_pk, c.column_default
       FROM information_schema.columns c
       LEFT JOIN information_schema.table_constraints tc
         ON tc.table_schema = c.table_schema AND tc.table_name = c.table_name AND tc.constraint_type = 'PRIMARY KEY'
       LEFT JOIN information_schema.key_column_usage k
         ON k.constraint_schema = tc.constraint_schema AND k.constraint_name = tc.constraint_name
        AND k.column_name = c.column_name
       WHERE c.table_schema = '{schema}' AND c.table_name <> 'audit'{hidden}"""
# a source's schema through the UC connection: table, ordinal, column, Databricks type, 1 in the key, a literal default
FETCH = ("SELECT table_name, ordinal_position, column_name,\n       CASE data_type "
         + " ".join(f"WHEN '{k}' THEN '{t}'" for k, t in PG_TYPES.items())
         + " WHEN 'numeric' THEN CONCAT('DECIMAL(', numeric_precision, ',', numeric_scale, ')') ELSE 'STRING' END, in_pk,"
         + f"\n       COALESCE(CASE WHEN LEFT(column_default, 1) = CHR(39) OR column_default RLIKE '{LITERAL_DEFAULT[0]}'"
         + f"\n                     THEN REGEXP_REPLACE(column_default, '{LITERAL_DEFAULT[1]}', '') END, '')"
         + "\n     FROM remote_query('{conn}', database => '{db}', query => \"\n       " + FETCH_INNER
         + "\")\n     ORDER BY 1, 2")
# several schemas of one database in one query (the sources of --one-database): FETCH's rows, each with its schema
# first. One query a database, not a source: information_schema's joins read the whole database's catalog, so a
# query a source grew with every schema added (N=40: 784 ms a source against 180 ms at N=20)
FETCH_MANY = (FETCH.replace("SELECT table_name, ordinal_position,", "SELECT table_schema, table_name, ordinal_position,", 1)
              .replace(FETCH_INNER, FETCH_INNER.replace("SELECT c.table_name,", "SELECT c.table_schema AS table_schema, "
                                                        "c.table_name,", 1)
                       .replace("c.table_schema = '{schema}'", "c.table_schema IN ({schemas})"))
              .replace("ORDER BY 1, 2", "ORDER BY 1, 2, 3"))
# SQL Server's DATETIME, DATETIME2 and TIME digits of fraction (information_schema has them, the type names don't):
# Debezium sends 0 to 3 as milliseconds, 4 to 6 as microseconds, 7 as nanoseconds
FETCH_MSSQL_PRECISION = """SELECT table_name, column_name, datetime_precision FROM remote_query('{conn}', database => '{db}',
       query => "SELECT table_name AS table_name, column_name AS column_name, datetime_precision AS datetime_precision
       FROM information_schema.columns WHERE table_schema = '{schema}' AND data_type IN ('datetime', 'datetime2', 'time')")"""
FETCH_MSSQL_PRECISION_MANY = (FETCH_MSSQL_PRECISION
                              .replace("SELECT table_name, column_name,", "SELECT table_schema, table_name, column_name,", 1)
                              .replace('query => "SELECT table_name AS', 'query => "SELECT table_schema AS table_schema, '
                                                                        'table_name AS', 1)
                              .replace("table_schema = '{schema}'", "table_schema IN ({schemas})"))
# every column name of several schemas of one database: a table group's members there, in one query however many
FETCH_NAMES = """SELECT table_schema, table_name, column_name FROM remote_query('{conn}', database => '{db}',
       query => "SELECT c.table_schema AS table_schema, c.table_name AS table_name, c.column_name AS column_name
       FROM information_schema.columns c WHERE c.table_schema IN ({schemas}){hidden}")"""
FETCH_MYSQL = """SELECT table_name, ordinal_position, column_name,
       CASE data_type WHEN 'bigint' THEN 'BIGINT' WHEN 'int' THEN 'INT' WHEN 'mediumint' THEN 'INT'
         WHEN 'smallint' THEN 'SMALLINT' WHEN 'tinyint' THEN IF(column_type = 'tinyint(1)', 'BOOLEAN', 'SMALLINT')
         WHEN 'decimal' THEN CONCAT('DECIMAL(', numeric_precision, ',', numeric_scale, ')')
         WHEN 'double' THEN 'DOUBLE' WHEN 'float' THEN 'FLOAT' WHEN 'date' THEN 'DATE'
         WHEN 'datetime' THEN 'TIMESTAMP_NTZ' WHEN 'timestamp' THEN 'TIMESTAMP' WHEN 'time' THEN 'TIME'
         WHEN 'char' THEN 'CHAR' WHEN 'binary' THEN 'BINARY' WHEN 'varbinary' THEN 'BINARY' WHEN 'blob' THEN 'BINARY'
         ELSE 'STRING' END, in_pk, COALESCE(dflt, ''), IF(data_type = 'datetime', datetime_precision, NULL)
     FROM remote_query('{conn}', database => '{db}', query => "
       SELECT table_name AS table_name, ordinal_position AS ordinal_position, column_name AS column_name,
              data_type AS data_type, column_type AS column_type, numeric_precision AS numeric_precision,
              numeric_scale AS numeric_scale, datetime_precision AS datetime_precision,
              IF(column_key = 'PRI', 1, 0) AS in_pk,
              CASE WHEN column_default IS NULL OR extra LIKE '%DEFAULT_GENERATED%' THEN NULL
                   WHEN data_type IN ('bigint', 'int', 'mediumint', 'smallint', 'tinyint', 'decimal', 'double', 'float')
                   THEN column_default ELSE CONCAT(CHAR(39), REPLACE(column_default, CHAR(39), CONCAT(CHAR(39),
                   CHAR(39))), CHAR(39)) END AS dflt
       FROM information_schema.columns WHERE table_schema = '{schema}' AND table_name <> 'audit'")
     ORDER BY 1, 2"""
# Oracle's, through an ORACLE connection on the PDB: the same columns from all_tab_columns (an INT is NUMBER with no
# precision; DATE, TIMESTAMP(0) and TIME aren't told apart from a timestamp here). Its numbers arrive as
# DECIMAL(38,10), so each is cast to INT before it becomes text. Last, a DATE's or TIMESTAMP's digits of fraction as
# Debezium sends it: a DATE as epoch milliseconds (3), a TIMESTAMP(p) by p (data_scale)
ORACLE_FETCH = """SELECT table_name, CAST(ordinal_position AS INT), column_name,
       CASE WHEN data_type = 'NUMBER' AND data_precision IS NULL AND data_scale = 0 THEN 'BIGINT'
         WHEN data_type = 'NUMBER' AND data_precision IS NULL THEN 'DECIMAL(38,10)'
         WHEN data_type = 'NUMBER' AND data_scale = 0 AND data_precision <= 9 THEN 'INT'
         WHEN data_type = 'NUMBER' AND data_scale = 0 AND data_precision <= 18 THEN 'BIGINT'
         WHEN data_type = 'NUMBER'
           THEN CONCAT('DECIMAL(', CAST(data_precision AS INT), ',', CAST(data_scale AS INT), ')')
         WHEN data_type IN ('FLOAT', 'BINARY_DOUBLE') THEN 'DOUBLE' WHEN data_type = 'BINARY_FLOAT' THEN 'FLOAT'
         WHEN data_type LIKE 'TIMESTAMP%WITH%' THEN 'TIMESTAMP'
         WHEN data_type = 'DATE' OR data_type LIKE 'TIMESTAMP%' THEN 'TIMESTAMP_NTZ'
         WHEN data_type IN ('RAW', 'BLOB') THEN 'BINARY' ELSE 'STRING' END, CAST(in_pk AS INT), '',
       CASE WHEN data_type = 'DATE' THEN 3 WHEN data_type LIKE 'TIMESTAMP%' THEN CAST(data_scale AS INT) END
     FROM remote_query('{conn}', service_name => '{pdb}', query => "
       SELECT c.table_name, c.column_id AS ordinal_position, c.column_name, c.data_type, c.data_precision,
              c.data_scale, CASE WHEN k.column_name IS NULL THEN 0 ELSE 1 END AS in_pk
       FROM all_tab_columns c
       LEFT JOIN (SELECT cc.table_name, cc.column_name FROM all_constraints p JOIN all_cons_columns cc
                    ON cc.owner = p.owner AND cc.constraint_name = p.constraint_name
                  WHERE p.owner = '{schema}' AND p.constraint_type = 'P') k
         ON k.table_name = c.table_name AND k.column_name = c.column_name
       WHERE c.owner = '{schema}' AND SUBSTR(c.table_name, 1, 4) <> 'LFC_'
         AND c.table_name IN (SELECT table_name FROM all_tables WHERE owner = '{schema}')")
     ORDER BY 1, 2"""

# a schema type the warehouse stores as another: CHAR as STRING (compared without its padding), a time of day as its
# HH:mm:ss.SSSSSS text (the SQL warehouse has no TIME type)
STORED = {"CHAR": "STRING", "TIME": "STRING", "TIMETZ": "STRING"}
# a column whose stored type doesn't say how to read it: a time of day (kept as STRING) and a CHAR (kept as STRING,
# without its padding: Debezium's events pad it, a snapshot through remote_query doesn't); its kind for
# lfc_change_source.debezium.typed and intake.value_sql
KINDS = {"TIME": "time", "TIMETZ": "timetz", "CHAR": "char"}


def stored(cols: list) -> list:
    """A table's columns (columns()) as the warehouse stores them, for a snapshot's reader (intake): each with its
    stored type, and its kind where the type doesn't say (column_kinds): a time of day becomes HH:mm:ss.SSSSSS (a
    timestamp on 1970-01-01 through remote_query, text in an export), a CHAR loses its padding, as its changes do."""
    return [{"name": c["name"], "type": STORED.get(c["type"], c["type"]),
             **({"kind": KINDS[c["type"]]} if c["type"] in KINDS else {})} for c in cols]


def column_kinds(cols: list) -> dict:
    """{column: its kind} of a table's columns (columns()) whose stored STRING type doesn't say how to read them: a
    time of day (Debezium sends microseconds of the day) and a CHAR (Debezium's events pad it)."""
    return {c["name"]: KINDS[c["type"]] for c in cols if c["type"] in KINDS}


def rows(wh, engine: str, conn: str, database: str, schema: str, pdb: str = "") -> list:
    """The schema query's rows for the engine (table, ordinal, column, Databricks type, 1 in the key, a literal
    default[, a timestamp's digits of fraction]) through the UC connection conn."""
    if engine == "oracle":
        q = ORACLE_FETCH.format(conn=conn, pdb=pdb or database, schema=schema)
    elif engine == "mysql":
        q = FETCH_MYSQL.format(conn=conn, db=database, schema=schema)
    else:
        q = FETCH.format(conn=conn, db=database, schema=schema, hidden=HIDDEN.get(engine, ""),
                         dtype=DTYPE.get(engine, "c.data_type"))
    return [tuple(r) for r in wh.sql(q).collect()]


def columns(wh, engine: str, conn: str, database: str, schema: str, tables=None, pdb: str = "") -> dict:
    """{table: [{"name", "type", "pk", "default"}, in order]}: the tables named (default: every table)."""
    out: dict = {}
    for r in rows(wh, engine, conn, database, schema, pdb):
        if tables is None or r[0] in tables:
            out.setdefault(r[0], []).append({"name": r[2], "type": r[3], "pk": bool(int(r[4] or 0)), "default": r[5] or ""})
    return out


def names(wh, engine: str, conn: str, database: str, schemas: list, pdb: str = "") -> dict:
    """{schema: {table: [column names]}} of several schemas of one database, in one query (Oracle: columns() a schema)."""
    if engine == "oracle":
        return {s: {t: [c["name"] for c in cs] for t, cs in columns(wh, engine, conn, database, s, pdb=pdb).items()}
                for s in schemas}
    out: dict = {}
    for s, t, c in wh.sql(FETCH_NAMES.format(conn=conn, db=database, schemas=", ".join(f"'{x}'" for x in schemas),
                                             hidden=HIDDEN.get(engine, ""))).collect():
        out.setdefault(s, {}).setdefault(t, []).append(c)
    return out


def precision(wh, engine: str, conn: str, database: str, schema: str, pdb: str = "", got: list | None = None) -> dict:
    """{(table, column): digits of fraction} of the temporal columns whose events' unit depends on them (Debezium:
    milliseconds for 0 to 3, nanoseconds for 7): MySQL's and Oracle's from the schema query (got: its rows already
    read), SQL Server's from information_schema; other engines' {} (microseconds)."""
    if engine in ("mysql", "oracle"):
        return {(r[0], r[2]): int(r[6]) for r in (got if got is not None else rows(wh, engine, conn, database, schema,
                                                                                    pdb)) if len(r) > 6 and r[6] is not None}
    if engine == "sqlserver":
        return {(r[0], r[1]): int(r[2]) for r in wh.sql(FETCH_MSSQL_PRECISION.format(conn=conn, db=database,
                                                                                       schema=schema)).collect()
                if r[2] is not None}
    return {}


def by_schema(rows, schemas: list[str]) -> dict:
    """{schema: [its rows, without the schema]} of a FETCH_MANY-shaped result (each row's schema first); every schema
    named, those without rows too."""
    out = {s: [] for s in schemas}
    for r in rows:
        out.setdefault(r[0], []).append(tuple(r[1:]))
    return out


def precision_many(wh, conn: str, database: str, schemas: list[str]) -> dict:
    """{schema: {(table, column): digits of fraction}} of SQL Server's temporal columns, every schema in one query."""
    q = FETCH_MSSQL_PRECISION_MANY.format(conn=conn, db=database, schemas=", ".join(f"'{s}'" for s in schemas))
    return {s: {(r[0], r[1]): int(r[2]) for r in rs if r[2] is not None}
            for s, rs in by_schema(wh.sql(q).collect(), schemas).items()}


def keys(cols: dict) -> dict:
    """{table: [its primary key's columns]}; a keyless table's list is empty."""
    return {t: [c["name"] for c in cs if c["pk"]] for t, cs in cols.items()}
