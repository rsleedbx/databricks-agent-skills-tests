"""dbapi: one DB-API connection to a source database, per engine, from its pip-installable driver, in autocommit
(each statement commits by itself). The one place a driver's connect() is called. Standard library only, with each
driver imported when its engine is asked for, so the file also travels alone (lfc-source-datagen's bundle copies it).

    from lfc_source_contract import dbapi
    c = dbapi.connect("postgres", "203.0.113.10", 5432, "lfc_user", password, "tpch")
    c = dbapi.connect("postgres", host, 5432, user, token, "databricks_postgres", sslmode="require")   # Lakebase

engine: postgres (and cockroachdb, yugabytedb: PostgreSQL to a driver), mysql (mariadb), sqlserver, oracle, db2,
informix. Drivers: psycopg 3 (psycopg[binary], a dependency), and the extras [mysql] pymysql, [sqlserver] mssql-python,
[oracle] oracledb (thin mode), [db2] ibm-db, [informix] informix-driver.
retry: how many times a server still starting (a refused handshake, "starting up") is tried again, 3 s apart.
"""
from __future__ import annotations

import time

POSTGRES = ("postgres", "postgresql", "cockroachdb", "yugabytedb")
STARTING = ("handshake", "starting up", "connection refused", "timed out", "sql30081n")


def connect(engine: str, host: str, port: int | None, user: str, password: str, database: str | None = None,
            retry: int = 0, server: str | None = None, trust_server_certificate: bool = False, **options):
    """The connection (options: more of the driver's own keywords, e.g. sslmode for psycopg)."""
    for i in range(retry + 1):
        try:
            return _connect(engine, host, port, user, password, database, server, trust_server_certificate, options)
        except Exception as x:
            if i == retry or not any(s in str(x).lower() for s in STARTING):
                raise
            time.sleep(3)
    raise AssertionError("unreachable")


def _missing(module: str, extra: str) -> ImportError:
    return ImportError(f"{module} isn't installed: pip install 'lfc-source-contract[{extra}]' (its driver)")


def _connect(engine, host, port, user, pw, database, server, trust, options):
    engine = engine.lower()
    if engine in POSTGRES:
        import psycopg   # psycopg 3, not psycopg2: psycopg2-binary has SSL and certificate trouble on serverless
        return psycopg.connect(host=host, port=port or 5432, user=user, password=pw, dbname=database or "postgres",
                               autocommit=True, **options)   # no parameters in most SQL here: its % is sent as is
    if engine in ("mysql", "mariadb"):
        try:
            import pymysql
        except ImportError as e:
            raise _missing("pymysql", "mysql") from e
        return pymysql.connect(host=host, port=port or 3306, user=user, password=pw, database=database,
                               charset="utf8mb4", autocommit=True, **options)
    if engine in ("sqlserver", "mssql"):
        try:
            import mssql_python
        except ImportError as e:
            raise _missing("mssql_python", "sqlserver") from e
        tls = "Encrypt=yes;TrustServerCertificate=yes" if trust else "Encrypt=yes"
        pwd = "{" + pw.replace("}", "}}") + "}"
        return mssql_python.connect(f"Server={host},{port or 1433};Database={database or 'master'};UID={user};"
                                    f"PWD={pwd};{tls}", autocommit=True)
    if engine == "oracle":
        try:
            import oracledb   # thin mode: no Oracle client
        except ImportError as e:
            raise _missing("oracledb", "oracle") from e
        c = oracledb.connect(user=user, password=pw, dsn=f"{host}:{port or 1521}/{database}")
        c.autocommit = True
        return c
    if engine == "db2":
        try:
            import ibm_db_dbi
        except ImportError as e:
            raise _missing("ibm_db_dbi", "db2") from e
        c = ibm_db_dbi.connect(f"DATABASE={database};HOSTNAME={host};PORT={port or 50000};PROTOCOL=TCPIP;UID={user};"
                               f"PWD={pw};", "", "")
        c.set_autocommit(True)
        return c
    if engine == "informix":
        try:
            import informix_db   # pure Python; autocommit at connect (set later, a transaction is already open: -377)
        except ImportError as e:
            raise _missing("informix_db", "informix") from e
        c = informix_db.connect(host=host, port=port or 9088, user=user, password=pw, database=database,
                                server=server or "informix", autocommit=True)
        if database:   # wait for a lock rather than fail at once (-425, ISAM -107: the planner's and a filling session)
            k = c.cursor()
            k.execute("SET LOCK MODE TO WAIT 30")
            k.close()
        return c
    raise ValueError(f"unknown engine {engine}")
