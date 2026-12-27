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
# a PostgreSQL-dialect data_type's Databricks type (numeric: DECIMAL(precision,scale), STRING when unconstrained;
# anything else STRING), as the schema query's CASE and host_reads.schema_rows (SCHEMA_VIA=volume) both map it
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
# FETCH's Databricks type of a PostgreSQL-dialect data_type, and its literal default (FETCH_CATALOG's too)
TYPE_CASE = ("CASE data_type " + " ".join(f"WHEN '{k}' THEN '{t}'" for k, t in PG_TYPES.items())
             + " WHEN 'numeric' THEN COALESCE(CONCAT('DECIMAL(', numeric_precision, ',', COALESCE(numeric_scale, 0), ')'),"
             " 'STRING') ELSE 'STRING' END")
DEFAULT_LITERAL = (f"COALESCE(CASE WHEN LEFT(column_default, 1) = CHR(39) OR column_default RLIKE '{LITERAL_DEFAULT[0]}'"
                   f"\n                     THEN REGEXP_REPLACE(column_default, '{LITERAL_DEFAULT[1]}', '') END, '')")
FETCH = ("SELECT table_name, ordinal_position, column_name,\n       " + TYPE_CASE + ", in_pk,\n       " + DEFAULT_LITERAL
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
# SQL Server's catalog: every table's columns in one database, from its sys catalog views (indexed: linear in the
# tables; information_schema's joins grew faster, 16 -> 219 -> 565 ms for 66, 660 and 1,320 tables). Three-part
# names, so one statement reads every database (mssql_catalog). Its columns as information_schema.columns names them;
# datetime_precision only where Debezium's unit depends on it (DATETIME, DATETIME2, TIME)
_MSSQL_NUMERIC = "'tinyint', 'smallint', 'int', 'bigint', 'decimal', 'numeric', 'money', 'smallmoney'"
MSSQL_CATALOG_DB = (
    "SELECT N'{db}' AS table_catalog, s.name AS table_schema, t.name AS table_name, c.column_id AS ordinal_position, "
    "c.name AS column_name, TYPE_NAME(c.system_type_id) AS data_type, "
    f"CASE WHEN TYPE_NAME(c.system_type_id) IN ({_MSSQL_NUMERIC}, 'float', 'real') THEN c.precision END "
    "AS numeric_precision, "
    f"CASE WHEN TYPE_NAME(c.system_type_id) IN ({_MSSQL_NUMERIC}) THEN c.scale END AS numeric_scale, "
    "CASE WHEN ic.column_id IS NULL THEN 0 ELSE 1 END AS in_pk, dc.definition AS column_default, "
    "CASE WHEN TYPE_NAME(c.system_type_id) IN ('datetime', 'datetime2', 'time') THEN c.scale END AS datetime_precision "
    "FROM [{db}].sys.tables t JOIN [{db}].sys.schemas s ON s.schema_id = t.schema_id "
    "JOIN [{db}].sys.columns c ON c.object_id = t.object_id "
    "LEFT JOIN [{db}].sys.indexes i ON i.object_id = t.object_id AND i.is_primary_key = 1 "
    "LEFT JOIN [{db}].sys.index_columns ic ON ic.object_id = t.object_id AND ic.index_id = i.index_id "
    "AND ic.column_id = c.column_id "
    "LEFT JOIN [{db}].sys.default_constraints dc ON dc.object_id = c.default_object_id "
    "WHERE t.is_ms_shipped = 0 AND s.name IN ({schemas}) AND t.name NOT IN ('audit', 'systranschemas')")
CATALOG_COLUMNS = ("table_catalog", "table_schema", "table_name", "ordinal_position", "column_name", "data_type",
                   "numeric_precision", "numeric_scale", "in_pk", "column_default", "datetime_precision")


# a server can hold thousands of databases and schemas: the catalog is read in three hops, each limited to what the
# one before selected (the databases, then their schemas, then those schemas' tables and columns), each hop a few
# statements of at most CATALOG_BATCH databases however many there are
CATALOG_BATCH = 100
MSSQL_DATABASES = "SELECT name FROM sys.databases WHERE state_desc = 'ONLINE' AND name IN ({databases}) ORDER BY 1"
MSSQL_SCHEMAS_DB = ("SELECT N'{db}' AS table_catalog, s.name AS table_schema, COUNT(*) AS tables "
                    "FROM [{db}].sys.schemas s JOIN [{db}].sys.tables t ON t.schema_id = s.schema_id "
                    "WHERE t.is_ms_shipped = 0 AND s.name IN ({schemas}) GROUP BY s.name")


def _names(xs) -> str:
    return ", ".join("N'" + x.replace("'", "''") + "'" for x in xs)


def batches(scope: dict, per: int = CATALOG_BATCH) -> list[dict]:
    """scope ({database: [schemas]}) in pieces of at most per databases."""
    items = list(scope.items())
    return [dict(items[i:i + per]) for i in range(0, len(items), per)]


def mssql_databases(scope: dict) -> str:
    """Hop 1: which of scope's databases the server has, online."""
    return MSSQL_DATABASES.format(databases=_names(scope))


def mssql_schemas(scope: dict) -> str:
    """Hop 2: the scope's schemas that have tables, with how many, in one statement for its databases."""
    return "\nUNION ALL\n".join(MSSQL_SCHEMAS_DB.format(db=d, schemas=_names(ss)) for d, ss in scope.items())


def mssql_catalog(scope: dict) -> str:
    """Hop 3: every table's columns (CATALOG_COLUMNS) of the scope's schemas ({database: [schemas]}), in one T-SQL
    statement for its databases: the host's and the connection's read of a SQL Server source's catalog."""
    return "\nUNION ALL\n".join(MSSQL_CATALOG_DB.format(db=d, schemas=_names(ss)) for d, ss in scope.items())


# PostgreSQL's and YugabyteDB's catalog, in one database (a query can't reach another): pg_catalog, its columns as
# information_schema.columns gives them (its data_type and numeric precision from the same expressions and functions)
PG_DATABASES = "SELECT datname FROM pg_database WHERE datallowconn AND datname IN ({databases}) ORDER BY 1"
PG_SCHEMAS = ("SELECT current_database() AS table_catalog, n.nspname AS table_schema, count(*) AS tables "
              "FROM pg_namespace n JOIN pg_class c ON c.relnamespace = n.oid AND c.relkind IN ('r', 'p') "
              "WHERE n.nspname IN ({schemas}) GROUP BY n.nspname")
PG_CATALOG = (
    "SELECT current_database()::text AS table_catalog, n.nspname::text AS table_schema, c.relname::text AS table_name, "
    "a.attnum::int AS ordinal_position, a.attname::text AS column_name, "
    "(CASE WHEN t.typtype = 'd' THEN CASE WHEN bt.typelem <> 0 AND bt.typlen = -1 THEN 'ARRAY' "
    "WHEN nbt.nspname = 'pg_catalog' THEN format_type(t.typbasetype, NULL) ELSE 'USER-DEFINED' END "
    "ELSE CASE WHEN t.typelem <> 0 AND t.typlen = -1 THEN 'ARRAY' WHEN nt.nspname = 'pg_catalog' "
    "THEN format_type(a.atttypid, NULL) ELSE 'USER-DEFINED' END END)::text AS data_type, "
    "information_schema._pg_numeric_precision(information_schema._pg_truetypid(a.*, t.*), "
    "information_schema._pg_truetypmod(a.*, t.*))::int AS numeric_precision, "
    "information_schema._pg_numeric_scale(information_schema._pg_truetypid(a.*, t.*), "
    "information_schema._pg_truetypmod(a.*, t.*))::int AS numeric_scale, "
    "CASE WHEN EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary "
    "AND a.attnum = ANY (i.indkey)) THEN 1 ELSE 0 END AS in_pk, "
    "(CASE WHEN a.attgenerated = '' THEN pg_get_expr(ad.adbin, ad.adrelid) END)::text AS column_default, "
    "NULL::int AS datetime_precision "
    "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
    "JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped "
    "JOIN pg_type t ON t.oid = a.atttypid JOIN pg_namespace nt ON nt.oid = t.typnamespace "
    "LEFT JOIN pg_type bt ON t.typtype = 'd' AND bt.oid = t.typbasetype "
    "LEFT JOIN pg_namespace nbt ON nbt.oid = bt.typnamespace "
    "LEFT JOIN pg_attrdef ad ON ad.adrelid = c.oid AND ad.adnum = a.attnum "
    "WHERE c.relkind IN ('r', 'v', 'f', 'p') AND n.nspname IN ({schemas}) AND c.relname <> 'audit'")
# CockroachDB's, every database in one statement (a query reaches the others by name): its information_schema
# (CockroachDB builds it from its descriptors), its hidden rowid left out
CRDB_SCHEMAS_DB = ("SELECT '{db}' AS table_catalog, table_schema, count(*) AS tables FROM {db}.information_schema.tables "
                   "WHERE table_type = 'BASE TABLE' AND table_schema IN ({schemas}) GROUP BY table_schema")
CRDB_CATALOG_DB = (
    "SELECT '{db}' AS table_catalog, c.table_schema, c.table_name, c.ordinal_position, c.column_name, c.data_type, "
    "c.numeric_precision, c.numeric_scale, CASE WHEN k.column_name IS NULL THEN 0 ELSE 1 END AS in_pk, "
    "c.column_default, NULL::INT AS datetime_precision "
    "FROM {db}.information_schema.columns c "
    "LEFT JOIN {db}.information_schema.table_constraints tc ON tc.table_schema = c.table_schema "
    "AND tc.table_name = c.table_name AND tc.constraint_type = 'PRIMARY KEY' "
    "LEFT JOIN {db}.information_schema.key_column_usage k ON k.constraint_schema = tc.constraint_schema "
    "AND k.table_name = tc.table_name AND k.constraint_name = tc.constraint_name AND k.column_name = c.column_name "
    "WHERE c.table_schema IN ({schemas}) AND c.table_name <> 'audit' AND c.is_hidden = 'NO'")
CATALOG_ENGINES = ("sqlserver", "cockroachdb", "postgres", "yugabytedb")
PER_DATABASE = ("postgres", "yugabytedb")   # a query reaches only its own database: hops 2 and 3 a database


def _lits(xs) -> str:
    return ", ".join("'" + x.replace("'", "''") + "'" for x in xs)


def hops(engine: str, scope: dict) -> list[list[tuple[str, str]]]:
    """The catalog's three hops for scope ({database: [schemas]}): each a list of (database to run in, statement),
    a statement a CATALOG_BATCH of databases (SQL Server, CockroachDB: three-part names) or a database (PostgreSQL,
    YugabyteDB: a query reaches only its own), each limited to its scope: the databases, their schemas with tables,
    those schemas' columns (CATALOG_COLUMNS)."""
    if engine not in CATALOG_ENGINES:
        raise ValueError(f"no catalog hops for {engine}")
    if engine == "sqlserver":
        return [[(next(iter(b)), f(b)) for b in batches(scope)] for f in (mssql_databases, mssql_schemas, mssql_catalog)]
    first = [(next(iter(b)), PG_DATABASES.format(databases=_lits(b))) for b in batches(scope)]
    if engine in PER_DATABASE:   # one statement for every database (every schema of the scope: a database holds only
        # its own), so one shell loop runs it in each; the rows are kept to the scope's (database, schema) after
        every = _lits(sorted({x for ss in scope.values() for x in ss}))
        return [first, [(d, PG_SCHEMAS.format(schemas=every)) for d in scope],
                [(d, PG_CATALOG.format(schemas=every)) for d in scope]]
    return [first] + [[(next(iter(b)), "\nUNION ALL\n".join(f.format(db=d, schemas=_lits(ss)) for d, ss in b.items()))
                       for b in batches(scope)] for f in (CRDB_SCHEMAS_DB, CRDB_CATALOG_DB)]


# the catalog through the UC connection, in one remote_query: each column's database, schema, table, ordinal, name,
# Databricks type, 1 in the key, a literal default and its digits of fraction
FETCH_CATALOG = ("SELECT table_catalog, table_schema, table_name, ordinal_position, column_name,\n       " + TYPE_CASE
                 + ", in_pk,\n       " + DEFAULT_LITERAL + ", datetime_precision"
                 + "\n     FROM remote_query('{conn}', database => '{db}', query => \"SELECT c.table_catalog, "
                 "c.table_schema, c.table_name, c.ordinal_position, c.column_name, {dtype} AS data_type, "
                 "c.numeric_precision, c.numeric_scale, c.in_pk, c.column_default, c.datetime_precision FROM ({catalog}) c"
                 "\")\n     ORDER BY 1, 2, 3, 4")


def by_source(rows) -> dict:
    """{(database, schema): ([(table, ordinal, column, type, in_pk, default)], {(table, column): digits})} of
    FETCH_CATALOG's rows: each source's schema rows and its temporal columns' digits of fraction."""
    out: dict = {}
    for r in rows:
        cols, prec = out.setdefault((r[0], r[1]), ([], {}))
        cols.append(tuple(r[2:8]))
        if r[8] is not None:
            prec[(r[2], r[4])] = int(r[8])
    return out


def catalog_tables(text: str) -> dict:
    """{(database, schema): [its tables, sorted]} of mssql_catalog's rows as the client prints them (tab-separated, a
    header first): the host's one read of every source's tables."""
    out: dict = {}
    for line in text.splitlines()[1:]:
        f = line.split("\t")
        if len(f) >= 3 and f[0].strip():
            out.setdefault((f[0].strip(), f[1].strip()), set()).add(f[2].strip())
    return {k: sorted(v) for k, v in out.items()}


# SQL Server's DATETIME, DATETIME2 and TIME digits of fraction (information_schema has them, the type names don't):
# Debezium sends 0 to 3 as milliseconds, 4 to 6 as microseconds, 7 as nanoseconds
FETCH_MSSQL_PRECISION = """SELECT table_name, column_name, datetime_precision FROM remote_query('{conn}', database => '{db}',
       query => "SELECT table_name AS table_name, column_name AS column_name, datetime_precision AS datetime_precision
       FROM information_schema.columns WHERE table_schema = '{schema}' AND data_type IN ('datetime', 'datetime2', 'time')")"""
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


def pg_type(data_type: str, precision, scale) -> str:
    """A PostgreSQL-dialect data_type's Databricks type, as FETCH's CASE gives it (TYPE_CASE)."""
    if data_type == "numeric":   # unconstrained (no precision): STRING, as no DECIMAL holds every value
        return f"DECIMAL({precision},{scale or 0})" if precision is not None else "STRING"
    return PG_TYPES.get(data_type, "STRING")


def literal(default) -> str:
    """A column default kept only when it's a literal (quoted, or a number), its cast cut off; else '' (FETCH's
    DEFAULT_LITERAL)."""
    import re
    num, cast = LITERAL_DEFAULT
    default = "" if default is None else str(default)
    if default and (default.startswith("'") or re.search(num, default)):
        return re.sub(cast, "", default)
    return ""


# SQL Server's information_schema type names as PostgreSQL's (DTYPE's CASE, for a catalog file's rows)
MSSQL_AS_PG = {"int": "integer", "decimal": "numeric", "bit": "boolean", "float": "double precision",
               "datetime2": "timestamp without time zone", "datetime": "timestamp without time zone",
               "datetimeoffset": "timestamp with time zone", "time": "time without time zone", "char": "character",
               "nchar": "character"}
# MySQL's declared type's first word, as FETCH_MYSQL's CASE maps it (tinyint and decimal: mysql_type)
MYSQL_TYPES = {"bigint": "BIGINT", "int": "INT", "mediumint": "INT", "smallint": "SMALLINT", "double": "DOUBLE",
               "float": "FLOAT", "date": "DATE", "datetime": "TIMESTAMP_NTZ", "timestamp": "TIMESTAMP", "time": "TIME",
               "char": "CHAR", "binary": "BINARY", "varbinary": "BINARY", "blob": "BINARY"}


def mysql_type(column_type: str) -> str:
    """A MySQL column_type's (its whole declared type: decimal(12,2), tinyint(1), int unsigned) Databricks type, as
    FETCH_MYSQL's CASE gives it through a connection."""
    import re
    t = (column_type or "").lower()
    base = re.match(r"[a-z]*", t).group(0)
    if base == "tinyint":
        return "BOOLEAN" if t.startswith("tinyint(1)") else "SMALLINT"
    if base == "decimal":
        m = re.search(r"\((\d+)(?:,(\d+))?\)", t)
        return f"DECIMAL({m.group(1)},{m.group(2) or 0})" if m else "DECIMAL(10,0)"
    return MYSQL_TYPES.get(base, "STRING")


FILE_ENGINES = ("postgres", "yugabytedb", "cockroachdb", "sqlserver", "mysql")   # a catalog file's rows mapped here


def file_type(engine: str, data_type: str, precision, scale) -> str:
    """A catalog file column's Databricks type: MySQL's by its declared type, SQL Server's by its PostgreSQL name,
    the PostgreSQL dialect's as is (pg_type)."""
    if engine == "mysql":
        return mysql_type(data_type)
    if engine == "sqlserver":
        data_type = MSSQL_AS_PG.get(data_type, data_type)
    return pg_type(data_type, None if precision in (None, "") else int(precision), None if scale in (None, "") else int(scale))


def file_rows(doc: dict, schema: str | None = None) -> list:
    """The schema query's rows (rows()'s: table, ordinal, column, Databricks type, 1 in the key, a literal default)
    from a source catalog file (lfc_source_catalog.source_file: introspect's columns and keys rows, read where the
    database runs), mapped as FETCH maps them through a connection. schema: the file's, checked."""
    if doc["engine"] not in FILE_ENGINES:
        raise ValueError(f"a catalog file's {doc['engine']} rows have no type mapping here yet: "
                         f"{', '.join(FILE_ENGINES)}")
    if schema is not None and str(doc["schema"]) != schema:
        raise ValueError(f"the catalog file is schema {doc['schema']}'s, not {schema}'s")
    pk = {(r[1], r[3]) for r in doc["keys"] if r[0] == "P"}
    out = [(r[0], int(r[1]), r[2], file_type(doc["engine"], r[3], r[5], r[6]), int((r[0], r[2]) in pk),
            literal(r[9])) for r in doc["columns"] if not (doc["engine"] == "sqlserver" and r[0] == "systranschemas")]
    return sorted(out, key=lambda r: (r[0], r[1]))


def columns_of(got: list, tables=None) -> dict:
    """columns() of schema rows already read (rows(), file_rows())."""
    out: dict = {}
    for r in got:
        if tables is None or r[0] in tables:
            out.setdefault(r[0], []).append({"name": r[2], "type": r[3], "pk": bool(int(r[4] or 0)), "default": r[5] or ""})
    return out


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
    return columns_of(rows(wh, engine, conn, database, schema, pdb), tables)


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


def keys(cols: dict) -> dict:
    """{table: [its primary key's columns]}; a keyless table's list is empty."""
    return {t: [c["name"] for c in cs if c["pk"]] for t, cs in cols.items()}
