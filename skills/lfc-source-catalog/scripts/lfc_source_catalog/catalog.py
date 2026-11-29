"""catalog: one statement that runs a catalog query through a Unity Catalog connection (remote_query), and the
per-engine size queries (sql/size/<engine>.sql: each table's rows and bytes, catalog only). lfc-source-sizing's
size_query.py and size.sh, and introspect, all build their statements here.
"""
import os
import re

HERE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sql", "size")   # <engine>.sql
SQL_FILE = {"mariadb": "mysql"}                          # MariaDB: a MYSQL connection and the MySQL query
NEEDS_DATABASE = ("postgres", "sqlserver", "cockroachdb", "yugabytedb")
ENGINES = ("postgres", "mysql", "mariadb", "sqlserver", "oracle", "cockroachdb", "yugabytedb")


class SizeQueryError(ValueError):
    """A missing engine, file, --database or --service."""


def query_text(engine, database=None, file=None, folder=None, fill=None, jdbc=False):
    """A catalog query's text on one line: the engine's size query, or `file` in `folder`; comments off, __DB__ and
    fill's placeholders filled in (__SCHEMA__ not given: empty, so a size query's schema filter is off). jdbc: for Spark's jdbc source (Db2 and Informix too: a JDBC connection has them)."""
    if engine not in ENGINES and not (jdbc and engine in ("db2", "informix")):
        raise SizeQueryError(f"engine: {', '.join(ENGINES)} (db2 and informix: run lfc-source-catalog scripts/lfc_source_catalog/sql/size/db2.sql or informix.sql "
                             "by hand, or through a JDBC connection)")
    path = os.path.join(folder or HERE, (file or SQL_FILE.get(engine, engine)) + ".sql")
    if not os.path.isfile(path):
        raise SizeQueryError(f"no query {path}")
    with open(path) as f:                                 # comments off, __DB__ filled in, one line
        inner = " ".join(re.sub(r"--.*$", "", line.rstrip("\n")).replace("__DB__", database or "") for line in f)
    for k, v in (fill or {}).items():
        inner = inner.replace(k, str(v).replace("'", "''"))
    inner = inner.replace("__SCHEMA__", "")   # not given: a size query covers every schema (whole-database sizing)
    return re.sub(" +", " ", inner + " ").strip().rstrip(";")


def remote_query(connection, engine, database=None, service=None, file=None, folder=None, fill=None):
    """SELECT * FROM remote_query(...) for the engine; file names another query beside this one (mysql-process), or
    in `folder` (another skill's catalog queries); fill: {placeholder: value} replaced in the query, like __DB__."""
    if engine not in ENGINES:
        raise SizeQueryError(f"engine: {', '.join(ENGINES)} (db2 and informix: run lfc-source-catalog scripts/lfc_source_catalog/sql/size/db2.sql or informix.sql "
                             "by hand)")
    path = os.path.join(folder or HERE, (file or SQL_FILE.get(engine, engine)) + ".sql")
    if not os.path.isfile(path):
        raise SizeQueryError(f"no query {path}")
    if engine in NEEDS_DATABASE:
        if not database:
            raise SizeQueryError(f"--database is needed for {engine}")
        arg = f", database => '{database}'"
    elif engine == "oracle":
        if not service:
            raise SizeQueryError("--service (the PDB) is needed for oracle")
        arg = f", service_name => '{service}'"
    else:
        arg = ""
    inner = query_text(engine, database, file, folder, fill) + " "
    return f"SELECT * FROM remote_query('{connection}'{arg}, query => \"{inner}\")"


REFUSED = ("permission denied", "permission_denied", "permission was denied", "does not have", "only users with",
           "process privilege", "ORA-00942", "ORA-01031", "access denied", "insufficient privilege", "command denied")


_REFUSED_SIZE: set = set()   # (connection, engine) whose full size query was refused: the catalog one first next time


def refused(e: Exception) -> bool:
    """The error is a login's refusal to read a view (each engine's wording)."""
    return any(x.lower() in str(e).lower() for x in REFUSED)


def sizes(read, engine: str, connection: str = "", first: str | None = None, tried: list | None = None) -> list:
    """The size query's rows, read(file) running sql/size/<file>.sql (None: the engine's own). The queries in order:
    `first` when given (MySQL's mysql-process: current file sizes, needs PROCESS), the engine's own, then
    size/<engine>-catalog.sql, the same columns from views a lesser login can read (a UC JDBC connection's
    read/write user, or a standard one without VIEW DATABASE STATE: SQL Server's dm_db_partition_stats, Oracle's DBA_
    views, MySQL's innodb_table_stats, CockroachDB's SHOW RANGES); each next one only after a refusal. A connection
    refused its engine's own query once goes straight to the catalog one after (no wasted round trip). tried, when
    given, gets (file, None) for the one that answered and (file, error's first line) for each refused."""
    alt = f"{engine}-catalog"
    has_alt = os.path.isfile(os.path.join(HERE, alt + ".sql"))
    chain = ([first] if first else []) + [None] + ([alt] if has_alt else [])
    if has_alt and (connection, engine) in _REFUSED_SIZE:
        chain = [alt]
    for i, f in enumerate(chain):
        try:
            rows = read(f)
        except Exception as e:  # noqa: BLE001  only a refused view falls back
            if i == len(chain) - 1 or not refused(e):
                raise
            if f is None:
                _REFUSED_SIZE.add((connection, engine))
            if tried is not None:
                tried.append((f or engine, (str(e).strip().splitlines() or [""])[0][:200]))
            continue
        if tried is not None:
            tried.append((f or engine, None))
        return rows
    raise AssertionError("unreachable")
