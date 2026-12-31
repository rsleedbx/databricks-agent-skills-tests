"""engines: what each source engine needs for Debezium Server, as plain data. No I/O: the steps are SQL (run as the
engine's admin) or shell (run in the database's container), and the callers decide where they run.

    from zerobus_debezium import engines
    e = engines.get("sqlserver")
    e.setup(conn)            # [("sql", "..."), ...]: the database, the user's rights, CDC, the test table
    e.capture(conn, "lfcddemo", ["intpk", "dtix"])   # capture on tables that exist already (no restart by default)
    e.source_properties(conn, folder="/Volumes/c/s/v/dbz-ms")   # debezium.source.* for application.properties
    e.changes(1, base=100)   # round 1's statements on the test table

conn: {"host", "port", "user", "password"} for the Debezium login, plus "database"/"service" where the engine has them.
The test table is `customers (id, name, balance DECIMAL(12,2))` in the engine's test schema; ids from `base`.
"""
from __future__ import annotations

import dataclasses
from dataclasses import dataclass, field
from typing import Callable

TABLE = "customers"
# the Debezium settings every engine shares: no snapshot (the change log starts at the producer's first start), no
# tombstones, decimals as text, no DDL events
COMMON = {
    "snapshot.mode": "no_data",
    "tombstones.on.delete": "false",
    "decimal.handling.mode": "string",
    "include.schema.changes": "false",
}


@dataclass(frozen=True)
class Engine:
    name: str
    connector: str
    schema: str                  # the test table's schema, as the connector names it
    table: str                   # the test table, as the connector names it in table.include.list
    key: str                     # the key column's name in the events (Oracle and Db2 fold to upper case)
    seq: str                     # the log's order for this engine: a kind of lfc_change_source.cdc_log.SEQUENCES
    props: Callable              # (conn, folder) -> engine-specific debezium.source.* (without the prefix)
    setup_steps: Callable        # (conn) -> [(kind, text)]: the test's schema and table, then capture() of it
    capture_steps: Callable      # (conn, schema, tables, restart) -> [(kind, text)]: change capture on existing tables
    dialect_dml: Callable        # (statements) -> one script for the admin client
    history: bool = True         # needs schema.history.internal (every connector but PostgreSQL's)
    lag_s: int = 30              # how long a committed change can take to reach the log (Db2: ASN capture's commit)
    notes: list = field(default_factory=list)
    # where the test's table is and who reads it for the snapshot: (conn) -> {"database" (Oracle: the PDB), "schema",
    # "table", "login", "service" (Oracle: the CDB's, for the connection), "tls" (False: the server has no TLS)}
    source: Callable | None = None
    jars: tuple = ()             # Maven coordinates Debezium Server's lib/ needs added (Informix's driver and client)
    include_db: bool = False     # table.include.list names the database too (Informix: database.owner.table)
    # T, the source's position before the producer starts: position_sql(conn) reads it (one value, as the admin, in
    # conn's database), position_of(value) -> (silver's sequence for it, as an int; how it reads). No SQL: T is the
    # producer's start (Informix). position_moves: read it until it moves once (Db2: the register after a reinit)
    position_sql: Callable | None = None
    position_of: Callable | None = None
    position_moves: bool = False

    def setup(self, conn: dict) -> list:
        return self.setup_steps(conn)

    def capture(self, conn: dict, schema: str, tables: list, restart: bool = False) -> list:
        """Change capture on tables that exist (schema and tables as the source names them). restart: allowed to
        restart the database where the engine's capture needs it (Oracle's ARCHIVELOG, Db2's archive logging);
        without it a step that would restart refuses instead."""
        return self.capture_steps(conn, schema, list(tables), restart)

    def include(self, schema: str, tables: list, database: str | None = None) -> str:
        """table.include.list for tables of schema: schema.table, as the connector names them (Informix:
        database.owner.table)."""
        pre = f"{database}." if self.include_db and database else ""
        return ",".join(f"{pre}{schema}.{t}" for t in tables)

    def include_schemas(self, schemas: list, tables: list, database: str | None = None) -> str:
        """table.include.list for tables of each schema in schemas, the schemas' lists joined."""
        return ",".join(self.include(s, tables, database) for s in schemas)

    def source_properties(self, conn: dict, folder: str, name: str, heartbeat_ms: int | None = 10000,
                          history_folder: str | None = None, tables: str | None = None,
                          topic_prefix: str | None = None) -> dict:
        """debezium.source.* for application.properties; folder: where the offsets live; history_folder: the schema
        history's (default folder). On a UC Volume the history can't be appended to (Debezium reopens it: "Illegal
        seek"), so the workspace notebook keeps it on local disk and copies it to the Volume. tables: the
        table.include.list (default the test table). topic_prefix: the events' destination prefix (default the name's,
        dashes as underscores); heartbeat_ms None: no heartbeat. conn's snapshot_mode, given: Debezium's snapshot.mode
        instead of no_data (initial: its own snapshot of each table, as read events, before the changes)."""
        p = {"connector.class": conn.get("connector") or self.connector, "name": name,
             "topic.prefix": topic_prefix or name.replace("-", "_"),
             "database.hostname": conn["host"], "database.port": str(conn["port"]),
             "database.user": conn["user"], "database.password": conn["password"],
             "table.include.list": tables or self.table, **COMMON, **self.props(conn),
             **({"snapshot.mode": conn["snapshot_mode"]} if conn.get("snapshot_mode") else {}),
             **({"heartbeat.interval.ms": str(heartbeat_ms)} if heartbeat_ms is not None else {}),
             "offset.storage": "org.apache.kafka.connect.storage.FileOffsetBackingStore",
             "offset.storage.file.filename": f"{folder}/offsets.dat", "offset.flush.interval.ms": "1000"}
        if self.history:
            p["schema.history.internal"] = "io.debezium.storage.file.history.FileSchemaHistory"
            p["schema.history.internal.file.filename"] = f"{history_folder or folder}/schema-history.dat"
        return {f"debezium.source.{k}": v for k, v in p.items()}

    def changes(self, rnd: int, base: int) -> str:
        """The test's statements: 0 the row that's there before the first start; 1 two inserts, an update, a delete
        (of the round-0 row); 2 an insert and an update (while stopped); 3 a delete (after the restart)."""
        t = f"{self.schema}.{TABLE}"
        by_round = {
            0: [f"INSERT INTO {t} (id, name, balance) VALUES ({base}, 'pre-start row', 10.00)"],
            1: [f"INSERT INTO {t} (id, name, balance) VALUES ({base + 1}, 'insert a', 20.00)",
                f"INSERT INTO {t} (id, name, balance) VALUES ({base + 2}, 'insert b', 30.00)",
                f"UPDATE {t} SET name = 'updated a', balance = 21.50 WHERE id = {base + 1}",
                f"DELETE FROM {t} WHERE id = {base}"],
            2: [f"INSERT INTO {t} (id, name, balance) VALUES ({base + 9}, 'while stopped', 10.00)",
                f"UPDATE {t} SET balance = balance + 1 WHERE id = {base + 2}"],
            3: [f"DELETE FROM {t} WHERE id = {base + 9}"],
        }
        return self.dialect_dml(by_round[rnd])

    def state_after(self, rnd: int, base: int) -> dict:
        """{id: (name, balance)}: the test's rows as the source holds them after round rnd."""
        rows = {}
        for r in range(rnd + 1):
            if r == 0:
                rows[base] = ("pre-start row", "10.00")
            elif r == 1:
                rows.update({base + 1: ("updated a", "21.50"), base + 2: ("insert b", "30.00")})
                rows.pop(base, None)
            elif r == 2:
                rows.update({base + 9: ("while stopped", "10.00"), base + 2: ("insert b", "31.00")})
            elif r == 3:
                rows.pop(base + 9, None)
        return rows

    def expected(self, rnd: int, base: int) -> list:
        """(operation, id) the change log must hold after round rnd's changes, in source order."""
        return {0: [], 1: [("create", base + 1), ("create", base + 2), ("update", base + 1), ("delete", base)],
                2: [("create", base + 9), ("update", base + 2)], 3: [("delete", base + 9)]}[rnd]


def _ddl(schema: str, dec: str = "DECIMAL(12,2)", text: str = "VARCHAR(100)") -> str:
    return f"CREATE TABLE {schema}.{TABLE} (id INT NOT NULL PRIMARY KEY, name {text}, balance {dec})"


# --- SQL Server: CDC on a database of its own; the Debezium login is lfc_user, db_owner there -------------------------
def _mssql_setup(conn):
    db, u = conn.get("database", "dbz"), conn["user"]
    return [("sql", f"IF DB_ID('{db}') IS NULL CREATE DATABASE [{db}];\nGO\nUSE [{db}];\nGO\n"
                    f"IF USER_ID('{u}') IS NULL CREATE USER [{u}] FOR LOGIN [{u}];\nGO\n"
                    f"ALTER ROLE db_owner ADD MEMBER [{u}];\nGO\n"
                    f"IF OBJECT_ID('dbo.{TABLE}') IS NULL {_ddl('dbo')};\nGO\n")] + _mssql_capture(conn, "dbo", [TABLE], False)


# an Always On readable secondary (conn's "replica", reached at its own address: ALLOW_CONNECTIONS = ALL takes any
# session): read committed, which the replica runs under row versioning on its own. No applicationIntent=ReadOnly:
# with it Debezium switches snapshot.isolation.mode to snapshot (its log says so; 3.x, tested 2026-12-16), which needs
# ALLOW_SNAPSHOT_ISOLATION set on the primary. snapshot.mode no_data reads only the schema
REPLICA = {"snapshot.isolation.mode": "read_committed"}
CAPTURE_LOCK = "lfc_capture"   # the lock a capture setup holds in its database: two setups at once take turns


def _mssql_capture(conn, schema, tables, restart):
    """CDC on the database and each table not in it yet (a table with change tracking keeps it: they're independent).
    SQL Server Agent runs the capture jobs; no restart. The checks and enables run under the database's application
    lock (sp_getapplock, the session's: sqlcmd runs the batches on one connection, and a failed one drops it and the
    lock), so another setup on the database at the same time waits instead of racing past the check (error 22926)."""
    from lfc_source_contract import sqlserver   # the CDC enable statements: one owner (lfc_source_contract)
    db = conn.get("database", "dbz")
    return [("sql", f"USE [{db}];\nGO\n"
                    f"DECLARE @r int; EXEC @r = sp_getapplock @Resource = N'{CAPTURE_LOCK}', @LockMode = N'Exclusive', "
                    "@LockOwner = N'Session', @LockTimeout = 600000;\n"
                    f"IF @r < 0 THROW 50001, N'{CAPTURE_LOCK}: lock not granted', 1;\nGO\n"
                    f"{sqlserver.cdc_enable_db_sql(guard=True)}\nGO\n"
                    + "".join(f"{sqlserver.cdc_enable_table_sql(schema, t, guard=True)}\nGO\n" for t in tables)
                    + f"EXEC sp_releaseapplock @Resource = N'{CAPTURE_LOCK}', @LockOwner = N'Session';\nGO\n")]


def mssql_new_capture(schema: str, table: str, name: str) -> str:
    """A table's next CDC capture instance, `name`, after an ALTER: an instance keeps the columns the table had when it
    was made, and Debezium moves to the newer one once it reads past its start LSN (Debezium's online schema update).
    SQL Server keeps two a table: a third is refused."""
    from lfc_source_contract import sqlserver
    return sqlserver.cdc_enable_table_sql(schema, table, capture_instance=name) + "\n"


# SQL Server's capture job, a database: its settings in msdb, and whether Agent runs it (its activity in Agent's
# latest session: started and not stopped; sp_help_job's current_execution_status, without its result sets)
_RUNNING = ("EXISTS (SELECT 1 FROM msdb.dbo.sysjobactivity a JOIN msdb.dbo.cdc_jobs c ON c.job_id = a.job_id "
            "WHERE c.database_id = DB_ID() AND c.job_type = N'capture' AND a.session_id = "
            "(SELECT MAX(session_id) FROM msdb.dbo.syssessions) AND a.start_execution_date IS NOT NULL "
            "AND a.stop_execution_date IS NULL)")
STOP_WAIT = 900   # seconds a capture job's stop is waited for (on pollinginterval 0 one has taken over 3 minutes)
CAPTURE_JOB_READ = ("SELECT maxtrans, maxscans, continuous, pollinginterval, CASE WHEN " + _RUNNING +
                    " THEN 1 ELSE 0 END AS running FROM msdb.dbo.cdc_jobs WHERE job_type = N'capture' "
                    "AND database_id = DB_ID();\n")


def mssql_capture_job(database: str, setting: str = "") -> str:
    """T-SQL: database's capture job ("": the session's database) read back (CAPTURE_JOB_READ's row). A setting
    "maxtrans,maxscans,pollinginterval" first changes it and restarts the job on it: stopped (a stop refused when it
    isn't running is fine), started only once Agent says it stopped (a start while it still runs is refused, and the
    job then stays stopped; a stop on pollinginterval 0 has taken over 3 minutes), then until Agent says it runs. A
    setting only takes effect when the job starts."""
    sql = f"USE [{database.replace(']', ']]')}];\n" if database else ""
    if setting:
        mt, ms, poll = setting.split(",")
        sql += (f"EXEC sys.sp_cdc_change_job @job_type = N'capture', @maxtrans = {mt}, @maxscans = {ms}, "
                f"@pollinginterval = {poll};\n"
                "BEGIN TRY EXEC sys.sp_cdc_stop_job @job_type = N'capture'; END TRY BEGIN CATCH END CATCH;\n"
                f"DECLARE @k int = 0;\nWHILE @k < {STOP_WAIT} AND {_RUNNING}\n"
                "  BEGIN WAITFOR DELAY '00:00:01'; SET @k += 1; END;\n"
                "EXEC sys.sp_cdc_start_job @job_type = N'capture';\n"
                f"SET @k = 0;\nWHILE @k < 60 AND NOT {_RUNNING} BEGIN WAITFOR DELAY '00:00:01'; SET @k += 1; END;\n")
    return sql + CAPTURE_JOB_READ


def mssql_capture_stop(databases: list[str], must_stop: bool = False) -> str:
    """T-SQL: every running capture job asked to stop, each by its three-part name in its own TRY (a database offline
    or gone doesn't keep the others from stopping), then one wait,
    STOP_WAIT at most for them all, until Agent says none of them runs. Each one's state: mssql_capture_job(database).
    must_stop: one still running after the wait is an error that says so (a SHUTDOWN after it would wait on its scan)."""
    q = lambda d: d.replace("]", "]]")
    db_id = lambda d: f"DB_ID(N'{d.replace(chr(39), chr(39) * 2)}')"
    running = _RUNNING.replace("c.database_id = DB_ID()", f"c.database_id IN ({', '.join(map(db_id, databases))})")
    named = (", ".join(databases[:10]) + (f" and {len(databases) - 10} more" if len(databases) > 10 else "")
             ).replace("'", "''")   # a THROW message holds 2,048 characters
    # only a running job is asked: Agent's refusal of one that isn't reaches sqlcmd past the CATCH, and -b fails on it
    return ("".join(f"BEGIN TRY IF {_RUNNING.replace('c.database_id = DB_ID()', 'c.database_id = ' + db_id(d))} "
                    f"EXEC [{q(d)}].sys.sp_cdc_stop_job @job_type = N'capture'; END TRY BEGIN CATCH END CATCH;\n"
                    for d in databases)
            + f"DECLARE @k int = 0;\nWHILE @k < {STOP_WAIT} AND {running} BEGIN WAITFOR DELAY '00:00:01'; SET @k += 1; END;\n"
            + (f"IF {running} THROW 50000, N'a capture job still runs after the stop and its wait (STOP_WAIT "
               f"{STOP_WAIT} s) in one of: {named}; each one: "
               "mssql_capture_job', 1;\n" if must_stop else ""))


def _mssql_lsn(v: str) -> int:
    """A log LSN, file:offset:slot in hex, as source.change_lsn's number (SEQUENCES' change_lsn)."""
    a, b, c = (int(x, 16) for x in v.strip().split(":"))
    return a * 281474976710656 + b * 65536 + c


def _mssql_dml(stmts):
    return "USE [dbz];\nGO\n" + "".join(f"{s};\n" for s in stmts) + "GO\n"


SQLSERVER = Engine(
    "sqlserver", "io.debezium.connector.sqlserver.SqlServerConnector", "dbo", f"dbo.{TABLE}", "id",
    "change_lsn",
    lambda c: {"database.names": c.get("database", "dbz"), "database.encrypt": "true",
               "database.trustServerCertificate": "true", **(REPLICA if c.get("replica") else {})},
    _mssql_setup, _mssql_capture, _mssql_dml,
    source=lambda c: {"database": c.get("database", "dbz"), "schema": "dbo", "table": TABLE, "login": c["user"]},
    # the log's end, from its statistics: fn_dblog's MAX([Current LSN]) scans the whole active log, which in an
    # availability group (FULL recovery, no log backups) never shrinks: 16 s at N=20, once a schema (2026-12-18)
    position_sql=lambda c: (f"USE [{c.get('database', 'dbz')}];\n"
                            "SELECT log_end_lsn AS lsn FROM sys.dm_db_log_stats(DB_ID());\n"),
    position_of=lambda v: (_mssql_lsn(v), f"log LSN {v}"))


# --- MySQL: the binlog in ROW format with full images (the slot's container has it); a database of its own ------------
def _mysql_setup(conn):
    db, u = conn.get("database", "dbz"), conn["user"]
    return [("sql", f"CREATE DATABASE IF NOT EXISTS {db};\nGRANT ALL ON {db}.* TO '{u}'@'%';\n"
                    f"CREATE TABLE IF NOT EXISTS {_ddl(db)[len('CREATE TABLE '):]};\n")] + _mysql_capture(conn, db, [TABLE], False)


def _mysql_capture(conn, schema, tables, restart):
    """Nothing to turn on per table: the binary log, ROW format with full images, is the server's (checked)."""
    return [("sql", "SELECT @@log_bin, @@binlog_format, @@binlog_row_image;\n")]


def _mysql_binlog(v: str) -> tuple[int, str]:
    """SHOW BINARY LOG STATUS's row (file, position, ...) as T in SEQUENCES' binlog: before every event at or after the
    position (file << 44 + pos << 12 + row), after every one before it."""
    f, pos = v.split("\t")[:2]
    return int(f.rsplit(".", 1)[1]) * 17592186044416 + int(pos) * 4096 - 1, f"binlog {f}:{pos}"


MYSQL = Engine(
    "mysql", "io.debezium.connector.mysql.MySqlConnector", "dbz", f"dbz.{TABLE}", "id",
    "binlog",
    lambda c: {"database.server.id": str(c.get("server_id", 5401)), "database.include.list": c.get("database", "dbz"),
               "binary.handling.mode": "hex"},
    _mysql_setup, _mysql_capture, lambda stmts: "".join(f"{s};\n" for s in stmts),
    source=lambda c: {"database": c.get("database", "dbz"), "schema": c.get("database", "dbz"), "table": TABLE,
                      "login": c["user"]},
    # read once the producer streams, nothing written since its start (zerobus_debezium.vm); the shell's T is its
    # snapshot session's instead (source.start reads none)
    position_sql=lambda c: "SHOW BINARY LOG STATUS;\n",
    position_of=_mysql_binlog)


# --- Oracle: LogMiner. ARCHIVELOG and supplemental logging (restarts the instance once), a common user for Debezium
#     (c##dbzuser, its password conn["password"]), the table in the PDB's LFC_USER schema with all columns logged ----
ORACLE_GRANTS = ("CREATE SESSION, SET CONTAINER, SELECT ANY TABLE, FLASHBACK ANY TABLE, SELECT_CATALOG_ROLE, "
                 "EXECUTE_CATALOG_ROLE, SELECT ANY TRANSACTION, LOGMINING, CREATE TABLE, LOCK ANY TABLE, CREATE SEQUENCE")
ORACLE_VIEWS = ("V_$DATABASE", "V_$LOG", "V_$LOG_HISTORY", "V_$LOGMNR_LOGS", "V_$LOGMNR_CONTENTS", "V_$LOGMNR_PARAMETERS",
                "V_$LOGFILE", "V_$ARCHIVED_LOG", "V_$ARCHIVE_DEST_STATUS", "V_$TRANSACTION", "V_$MYSTAT", "V_$STATNAME")


def _oracle_setup(conn):
    owner = conn.get("owner", "LFC_USER")
    pdb = conn.get("service", "FREEPDB1")
    table = ("WHENEVER SQLERROR CONTINUE\n"
             f"ALTER SESSION SET CONTAINER = {pdb};\n"
             f"{_ddl(owner, dec='NUMBER(12,2)', text='VARCHAR2(100)').replace('INT NOT', 'NUMBER(10) NOT')};\n")
    return _oracle_capture(conn, owner, [TABLE.upper()], True)[:2] + [("sql", table)] + \
        _oracle_capture(conn, owner, [TABLE.upper()], False)[-1:]


def _oracle_capture(conn, schema, tables, restart):
    """LogMiner: ARCHIVELOG (restart: turned on, which restarts the instance; else a database without it is refused),
    minimal supplemental logging, LogMiner's common user c##dbzuser (its password conn["password"]), and every
    column of each table logged (an update's event then carries the whole row). Each step is safe to repeat."""
    pdb, pw = conn.get("service", "FREEPDB1"), conn["password"]
    archive = ("SHUTDOWN IMMEDIATE\nSTARTUP MOUNT\nALTER DATABASE ARCHIVELOG;\nALTER DATABASE OPEN;\n"
               "ALTER PLUGGABLE DATABASE ALL OPEN;\nALTER PLUGGABLE DATABASE ALL SAVE STATE;\n") if restart else (
        "WHENEVER SQLERROR EXIT FAILURE\n"
        "BEGIN FOR r IN (SELECT log_mode FROM v$database WHERE log_mode <> 'ARCHIVELOG') LOOP\n"
        "  RAISE_APPLICATION_ERROR(-20001, 'NOARCHIVELOG: turning it on restarts the instance (capture restart=True)');\n"
        "END LOOP; END;\n/\n")
    user = ("WHENEVER SQLERROR CONTINUE\n"   # an error from here on: done already (a tablespace, the user)
            "ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;\n"
            "CREATE TABLESPACE logminer_tbs DATAFILE '/opt/oracle/oradata/FREE/logminer_tbs.dbf' SIZE 25M REUSE "
            "AUTOEXTEND ON MAXSIZE UNLIMITED;\n"
            f"ALTER SESSION SET CONTAINER = {pdb};\n"
            f"CREATE TABLESPACE logminer_tbs DATAFILE '/opt/oracle/oradata/FREE/{pdb}/logminer_tbs.dbf' SIZE 25M "
            "REUSE AUTOEXTEND ON MAXSIZE UNLIMITED;\n"
            "ALTER SESSION SET CONTAINER = CDB$ROOT;\n"
            f'CREATE USER c##dbzuser IDENTIFIED BY "{pw}" DEFAULT TABLESPACE logminer_tbs QUOTA UNLIMITED ON '
            "logminer_tbs CONTAINER = ALL;\n"
            f'ALTER USER c##dbzuser IDENTIFIED BY "{pw}" CONTAINER = ALL;\n'
            f"GRANT {ORACLE_GRANTS} TO c##dbzuser CONTAINER = ALL;\n"
            + "".join(f"GRANT SELECT ON {v} TO c##dbzuser CONTAINER = ALL;\n" for v in ORACLE_VIEWS)
            + "GRANT EXECUTE ON DBMS_LOGMNR TO c##dbzuser CONTAINER = ALL;\n"
            "GRANT EXECUTE ON DBMS_LOGMNR_D TO c##dbzuser CONTAINER = ALL;\n")
    cols = (f"WHENEVER SQLERROR CONTINUE\nALTER SESSION SET CONTAINER = {pdb};\n"
            + "".join(f"ALTER TABLE {schema}.{t} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;\n" for t in tables)
            + "WHENEVER SQLERROR EXIT FAILURE\nSELECT log_mode, supplemental_log_data_min FROM v$database;\n"
            # an ALTER above that failed (CONTINUE, for a log group made already) would leave updates without the
            # whole row: each table must have its ALL-columns log group now
            + "".join("BEGIN FOR r IN (SELECT 1 FROM dual WHERE NOT EXISTS (SELECT 1 FROM dba_log_groups WHERE "
                      f"owner = '{schema.upper()}' AND table_name = '{t.upper()}' AND log_group_type = "
                      "'ALL COLUMN LOGGING')) LOOP RAISE_APPLICATION_ERROR(-20002, 'no ALL-columns supplemental log "
                      f"group on {schema}.{t}'); END LOOP; END;\n/\n" for t in tables))
    return [("sql", archive), ("sql", user), ("sql", cols)]


def _oracle_dml(stmts, pdb="FREEPDB1"):
    return f"ALTER SESSION SET CONTAINER = {pdb};\n" + "".join(f"{s};\n" for s in stmts) + "COMMIT;\n"


ORACLE = Engine(
    "oracle", "io.debezium.connector.oracle.OracleConnector", "LFC_USER", f"LFC_USER.{TABLE.upper()}", "ID",
    "scn_rs",   # SCN, then the redo record: a transaction's changes share an SCN
    lambda c: {"database.dbname": "FREE", "database.pdb.name": c.get("service", "FREEPDB1"),
               "schema.include.list": c.get("owner", "LFC_USER"), "log.mining.strategy": "online_catalog"},
    _oracle_setup, _oracle_capture, _oracle_dml,
    # LogMiner's common user reads for the snapshot too (SELECT ANY TABLE): the CDB's service, the PDB as catalog
    source=lambda c: {"database": c.get("service", "FREEPDB1"), "schema": c.get("owner", "LFC_USER"), "table": TABLE,
                      "login": "C##DBZUSER", "service": "FREE"},
    position_sql=lambda c: "SELECT current_scn FROM v$database;\n",   # as SYSDBA
    position_of=lambda v: (int(v), f"SCN {v.strip()}"))


# --- Db2: ASN capture (Debezium's management scripts, compiled in the container), archive logging, the capture agent
#     started before ADDTABLE, then a reinit (Debezium's documented order). Shell steps run in the container as root
DB2_INIT = ("https://raw.githubusercontent.com/debezium/debezium-examples/8d0f2f0175483853f430cb1574631c2dc3332dcf/"
            "tutorial/debezium-db2-init/db2server")
DB2_FILES = ("asncdc.c", "asncdc_UDF.sql", "asncdcaddremove.sql", "asncdctables.sql", "dbsetup.sh")
DB2_ASN = "capture_schema=asncdc capture_server=LFCDB"


def _db2_as(cmd: str) -> str:
    return f"su - db2inst1 -c {_sq(cmd)}"


def _sq(s: str) -> str:
    return "'" + s.replace("'", "'\"'\"'") + "'"


def _db2_setup(conn):
    u, schema = conn["user"].upper(), "DBZ"
    steps = _db2_capture(conn, schema, [TABLE.upper()], True)
    i = next(k for k, (kind, _) in enumerate(steps) if kind == "shell_detached")   # the table before the agent
    return steps[:i] + [("sql", f"GRANT DBADM ON DATABASE TO USER {u};\nCREATE SCHEMA {schema};\n{_ddl(schema)};\n")] \
        + steps[i:]


def _db2_capture(conn, schema, tables, restart):
    """ASN capture: Debezium's management scripts fetched and compiled in the container (dbsetup.sh: archive logging, a
    backup and a restart of the database; restart must allow it, and it's skipped when ASNCDC is there already), the
    Debezium login DBADM, the capture agent started before ADDTABLE, each table added, then a reinit (Debezium's
    documented order). The agent runs in the container: a container restart stops it."""
    u = conn["user"].upper()
    if conn.get("database", "LFCDB").upper() != "LFCDB":   # the ASN tools below are set up for the slot's one database
        raise ValueError(f"db2 capture: database {conn['database']}: only LFCDB (the slot's Db2 database)")
    fetch = "mkdir -p /asncdctools/src && cd /asncdctools/src && " + " && ".join(
        f"curl -sfL -o {f} {DB2_INIT}/{f}" for f in DB2_FILES) + " && chmod -R 755 /asncdctools && chown -R db2inst1 /asncdctools"
    have = "db2 connect to LFCDB >/dev/null && db2 -x \"SELECT COUNT(*) FROM SYSCAT.TABLES WHERE TABSCHEMA = 'ASNCDC'\""
    # the offline backup archive logging needs (until then the database is backup pending, and dbsetup.sh waits for a
    # connection forever): this shell's own connection (the check above) closed and any other forced off first, and
    # a backup that still fails stops here; dbsetup.sh bounded too
    backup = ("db2 connect reset >/dev/null; db2 terminate >/dev/null; ok=; for k in 1 2 3 4 5 6; do "
              "db2 force applications all >/dev/null; sleep 5; "
              "if db2 backup db LFCDB to /dev/null >/tmp/lfc-backup.out; then ok=1; break; fi; done; "
              "[ -n \"$ok\" ] || { echo \"LFCDB backup failed: $(tail -2 /tmp/lfc-backup.out)\" >&2; exit 1; }")
    install = ("mkdir -p ~/archive && db2 update db cfg for LFCDB using LOGARCHMETH1 DISK:$HOME/archive "
               f">/dev/null && {backup}; "
               "db2 update db cfg for LFCDB using PCKCACHESZ 16384 LOGSECOND 200 >/dev/null; "
               "timeout 900 bash /asncdctools/src/dbsetup.sh LFCDB")
    guard = (f"n=$({have} | tr -d ' '); if [ \"${{n:-0}}\" -gt 0 ]; then echo 'ASN capture is installed'; "
             + (f"else {install}; fi" if restart else
                "else echo 'ASN capture needs dbsetup.sh, which restarts the database: capture restart=True' >&2; exit 1; fi"))
    return [
        ("shell", "command -v curl >/dev/null || (yum install -y -q curl >/dev/null 2>&1 || microdnf install -y curl)"),
        ("shell", fetch),
        ("shell", _db2_as(guard)),
        *([("sql", f"GRANT DBADM ON DATABASE TO USER {u};\n")] if u != "DB2INST1" else []),   # the owner: SQL0554N
        ("shell_detached", _db2_as(f"pgrep -x asncap >/dev/null || sqllib/bin/asncap {DB2_ASN}")),   # by name: -f matched this shell
        ("sleep", "30"),
        ("sql", "".join(f"CALL ASNCDC.ADDTABLE('{schema}', '{t}');\n" for t in tables)),
        ("sleep", "10"),
        ("shell", _db2_as(f"sqllib/bin/asnccmd {DB2_ASN} reinit")),
    ]


DB2 = Engine(
    "db2", "io.debezium.connector.db2.Db2Connector", "DBZ", f"DBZ.{TABLE.upper()}", "ID",
    "db2_lsn",
    lambda c: {"database.dbname": c.get("database", "LFCDB")},
    _db2_setup, _db2_capture, lambda stmts: "".join(f"{s};\n" for s in stmts), lag_s=90,
    source=lambda c: {"database": c.get("database", "LFCDB"), "schema": "DBZ", "table": TABLE, "login": c["user"],
                      "tls": False},
    notes=["the capture agent asncap must run in the container; a container restart stops it"],
    # the register's synch point once it moved past the reinit: the low 8 bytes of a 16-byte LSN, as
    # source.change_lsn's third part (SEQUENCES' db2_lsn)
    position_sql=lambda c: "SELECT HEX(SYNCHPOINT) AS sp FROM ASNCDC.IBMSNAP_REGISTER WHERE GLOBAL_RECORD = 'Y';\n",
    position_of=lambda v: (int(v.strip()[-15:], 16), f"ASN synch point {v.strip()}"), position_moves=True)


# --- PostgreSQL: pgoutput on a slot of the producer's own (slot.name), a publication for the test table ---------------
def _pg_setup(conn):
    u = conn["user"]
    return [("sql", f"CREATE SCHEMA IF NOT EXISTS dbz;\nCREATE TABLE IF NOT EXISTS {_ddl('dbz')[len('CREATE TABLE '):]};\n"
                    f"ALTER TABLE dbz.{TABLE} REPLICA IDENTITY FULL;\nGRANT USAGE ON SCHEMA dbz TO {u};\n"
                    f"GRANT SELECT ON dbz.{TABLE} TO {u};\n"
                    )] + _pg_capture(conn, "dbz", [TABLE], False)


def _pg_capture(conn, schema, tables, restart):
    """The publication with the tables (made if missing, a table added if it isn't in it); Debezium makes its own slot
    (slot.name) at its first start. wal_level must be logical already (a restart to change it isn't done here). A
    keyless table with the default replica identity gets REPLICA IDENTITY FULL first: in a publication that publishes
    updates and deletes, PostgreSQL refuses them on a table with no replica identity (the application's own too).
    conn full: every table REPLICA IDENTITY FULL, so each update and delete carries its whole row before. Under an
    advisory lock per publication: two setups at once can't both create it or add one table twice."""
    pub = conn.get("publication", "dbz_publication")
    def q(t):
        return '"' + t.replace('"', '""') + '"'
    full = "".join(f"ALTER TABLE {schema}.{q(t)} REPLICA IDENTITY FULL; " for t in tables)
    ident = full if conn.get("full") else "".join(
        f"IF NOT EXISTS (SELECT FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid JOIN pg_namespace n ON n.oid = "
        f"c.relnamespace WHERE i.indisprimary AND n.nspname = '{schema}' AND c.relname = '{t}') AND (SELECT c.relreplident "
        f"FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = '{schema}' AND c.relname = '{t}') "
        f"= 'd' THEN ALTER TABLE {schema}.{q(t)} REPLICA IDENTITY FULL; END IF; " for t in tables)
    adds = "".join(f"IF NOT EXISTS (SELECT FROM pg_publication_tables WHERE pubname = '{pub}' AND schemaname = '{schema}' "
                   f"AND tablename = '{t}') THEN ALTER PUBLICATION {pub} ADD TABLE {schema}.{q(t)}; END IF; "
                   for t in tables)
    db = conn.get("database")   # the tables' database: a publication is per database
    # make_slot: the slot made now, after the publication, so T (its consistent point) is read before Debezium starts
    slot = (f"SELECT 1 FROM pg_create_logical_replication_slot('{conn.get('slot', 'dbz_slot')}', 'pgoutput');\n"
            if conn.get("make_slot") else "")
    # the advisory lock (the DO's transaction's): another setup of this publication at the same time waits for it
    return [("sql", f"DO $$BEGIN PERFORM pg_advisory_xact_lock(hashtext('{CAPTURE_LOCK}:{pub}')); "
                    f"{ident}IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname = '{pub}') THEN "
                    f"CREATE PUBLICATION {pub} FOR TABLE {', '.join(f'{schema}.{q(t)}' for t in tables)}; END IF; "
                    f"{adds}END$$;\nSHOW wal_level;\n{slot}", db)]


def _pg_lsn(v: str) -> tuple[int, str]:
    """'<lsn text> <lsn number>' -> (the number, how it reads)."""
    text, n = v.split()
    return int(n), f"LSN {text}"


POSTGRES = Engine(
    "postgres", "io.debezium.connector.postgresql.PostgresConnector", "dbz", f"dbz.{TABLE}", "id",
    "lsn",
    lambda c: {"database.dbname": c.get("database", "postgres"), "plugin.name": "pgoutput",
               "slot.name": c.get("slot", "dbz_slot"), "publication.name": c.get("publication", "dbz_publication"),
               "publication.autocreate.mode": "disabled",
               **({"database.sslmode": c["sslmode"]} if c.get("sslmode") else {})},
    _pg_setup, _pg_capture, lambda stmts: "".join(f"{s};\n" for s in stmts), history=False,
    # tls False: the slot's server has no TLS listener (live: "The server does not support SSL")
    source=lambda c: {"database": c.get("database", "postgres"), "schema": "dbz", "table": TABLE, "login": c["user"],
                      "tls": False},
    position_sql=lambda c: ("SELECT confirmed_flush_lsn::TEXT || ' ' || (confirmed_flush_lsn - '0/0'::pg_lsn)::BIGINT "
                            f"FROM pg_replication_slots WHERE slot_name = '{c.get('slot', 'dbz_slot')}';\n"),
    position_of=_pg_lsn)

# --- YugabyteDB: PostgreSQL's connector and capture on YSQL (port 5433); T the slot's consistent snapshot, a hybrid
#     time (microseconds << 12), which the snapshot reads as of (yb_read_time); events ordered by ts_ns.
#     Every table REPLICA IDENTITY FULL, with before images or not (--no-before only drops them from the events):
#     pgoutput refuses YugabyteDB's default, CHANGE, and a slot keeps the identity it was made with. YSQL has no
#     pg_current_wal_lsn() (yugabyte-db#30243), which the connector reads at its start: YB_SHIM holds one in the
#     database (its slot's confirmed LSN; 0/0 before the slot exists: the slot's own position wins anyway), and the
#     connector's connections put it before pg_catalog on their search_path (driver.options), so it's the one
#     called. One slot a database: the function names the last capture's
YB_SHIM = "lfc_yb"


def _yb_capture(conn, schema, tables, restart):
    shim = (f"CREATE SCHEMA IF NOT EXISTS {YB_SHIM};\nCREATE OR REPLACE FUNCTION {YB_SHIM}.pg_current_wal_lsn() "
            "RETURNS pg_lsn LANGUAGE sql STABLE AS $$ SELECT coalesce(max(confirmed_flush_lsn), '0/0') FROM "
            f"pg_catalog.pg_replication_slots WHERE slot_name = '{conn.get('slot', 'dbz_slot')}' $$;\n"
            f"GRANT USAGE ON SCHEMA {YB_SHIM} TO PUBLIC;\n")   # any login: a schema it can't use is off its path
    return [("sql", shim, conn.get("database"))] + _pg_capture({**conn, "full": True}, schema, tables, restart)


YUGABYTE = dataclasses.replace(
    POSTGRES, name="yugabytedb", seq="ts_ns", capture_steps=_yb_capture,
    setup_steps=lambda c: _pg_setup(c)[:1] + _yb_capture(c, "dbz", [TABLE], False),
    props=lambda c: {**POSTGRES.props(c), "driver.options": f"-c search_path={YB_SHIM},pg_catalog,public"},
    position_sql=lambda c: ("SELECT yb_restart_commit_ht FROM pg_replication_slots "
                            f"WHERE slot_name = '{c.get('slot', 'dbz_slot')}';\n"),
    position_of=lambda v: ((int(v) >> 12) * 1000, f"hybrid time {v.strip()} ({int(v) >> 12} us)"))


# YugabyteDB through Kafka Connect (SINK=kafka): Yugabyte's own connector (its fork of Debezium's, which runs only on
# Kafka Connect) on the run's slot, with no snapshot of its own (snapshot.mode=never: its fork predates no_data) and no
# shim (it reads YSQL's position itself); its events are ordered by the slot's LSN, which follows commit order (the
# fork's events carry no ts_ns)
YUGABYTE_KAFKA = dataclasses.replace(
    YUGABYTE, connector="io.debezium.connector.postgresql.YugabyteDBConnector", seq="lsn",
    props=lambda c: {**POSTGRES.props(c), "snapshot.mode": "never"})


# --- CockroachDB: its connector reads a sinkless changefeed from a cursor (T, the cluster time, an HLC), with no
#     snapshot of its own; rangefeeds on. The insecure node takes any password; events ordered by ts_ns ----------------
def _crdb_capture(conn, schema, tables, restart):
    """Rangefeeds on, and the login reads the tables and runs a changefeed on them (a model in a schema of its own,
    as a TPC master keeps it, isn't in lfc_user's public grants: CockroachDB refuses the changefeed). One statement a
    step: CockroachDB runs a batch as one transaction, and a cluster setting can't be in one."""
    steps = [("sql", "SET CLUSTER SETTING kv.rangefeed.enabled = true;\n")]
    user = conn.get("user")
    if user and user != "root" and tables:
        q = lambda x: '"' + x.replace('"', '""') + '"'   # noqa: E731
        db = f"{q(conn['database'])}." if conn.get("database") else ""
        steps.append(("sql", f"GRANT SELECT, CHANGEFEED ON TABLE {', '.join(f'{db}{q(schema)}.{q(t)}' for t in tables)} "
                             f"TO {q(user)};\n"))
    return steps


def _crdb_setup(conn):
    return [("sql", f"CREATE TABLE IF NOT EXISTS public.{TABLE} (id INT NOT NULL PRIMARY KEY, name VARCHAR(100), "
                    "balance DECIMAL(12,2));\n")] + _crdb_capture(conn, "public", [TABLE], False)


COCKROACH = Engine(
    "cockroachdb", "io.debezium.connector.cockroachdb.CockroachDBConnector", "public", f"public.{TABLE}", "id",
    "ts_ns",
    lambda c: {"database.dbname": c.get("database", "defaultdb"), "database.sslmode": "disable",
               **({"database.server.name": c["server_name"]} if c.get("server_name") else {}),
               **({"cockroachdb.changefeed.cursor": c["cursor"]} if c.get("cursor") else {}),   # T (else: now)
               "cockroachdb.changefeed.sink.type": "sinkless",
               "cockroachdb.changefeed.resolved.interval": "5s", "cockroachdb.changefeed.include.diff": "true" if c.get("diff") else "false",
               "cockroachdb.changefeed.include.updated": "true",
               **({"cockroachdb.changefeed.enriched.properties": c["enriched"]} if c.get("enriched") else {})},
    _crdb_setup, _crdb_capture, lambda stmts: "".join(f"{s};\n" for s in stmts), history=False,
    source=lambda c: {"database": c.get("database", "defaultdb"), "schema": "public", "table": TABLE,
                      "login": c["user"], "tls": False},
    position_sql=lambda c: "SELECT cluster_logical_timestamp();\n",
    position_of=lambda v: (int(v.strip().split(".")[0]), f"cluster time {v.strip()}"))


# --- Informix: its CDC API, through the database syscdcv1 (made by the server's own script; no restart), a logged
#     database, and the informix login; Debezium Server's lib/ gets the Informix JDBC driver and change-stream client
IFX_JARS = ("com.ibm.informix:jdbc:15.0.1.4", "com.ibm.informix:ifx-changestream-client:1.1.3",
            "org.mongodb:bson:3.8.0")


def _ifx_capture(conn, schema, tables, restart):
    db = conn.get("database", "lfcddemo")
    return [("shell_default", "echo \"SELECT name FROM sysmaster:sysdatabases WHERE name = 'syscdcv1';\" "
                              "| dbaccess sysmaster - 2>/dev/null | grep -q syscdcv1 && echo 'syscdcv1 is there' "
                              "|| dbaccess - $INFORMIXDIR/etc/syscdcv1.sql"),
            ("sql", f"SELECT name, is_logging FROM sysmaster:sysdatabases WHERE name = '{db}';\n")]


def _ifx_setup(conn):
    return _ifx_capture(conn, "informix", [TABLE], False)


INFORMIX = Engine(
    "informix", "io.debezium.connector.informix.InformixConnector", "informix", f"informix.{TABLE}", "id",
    "ifx_lsn",
    lambda c: {"database.dbname": c.get("database", "lfcddemo")},
    _ifx_setup, _ifx_capture, lambda stmts: "".join(f"{s};\n" for s in stmts),
    source=lambda c: {"database": c.get("database", "lfcddemo"), "schema": "informix", "table": TABLE,
                      "login": c["user"], "tls": False},
    jars=IFX_JARS, include_db=True,
    # T: Debezium's start, after the snapshot (nothing writes between them, so every event comes after it)
    position_of=lambda v: (0, "Debezium's start, after the snapshot"))


ENGINES = {e.name: e for e in (SQLSERVER, MYSQL, ORACLE, DB2, POSTGRES, INFORMIX, YUGABYTE, COCKROACH)}
# Debezium Server's log lines: streaming has started; the engine stopped on an error (lfc_change_source's
# DebeziumServer waits for the same two)
READY, FAILED = "Starting streaming", "Engine has failed"


def of(name: str, sink: str = "zerobus") -> Engine:
    """Engine name as its producer runs it: SINK=kafka's YugabyteDB is Yugabyte's own connector (YUGABYTE_KAFKA)."""
    return YUGABYTE_KAFKA if (name, sink) == ("yugabytedb", "kafka") else get(name)


def get(name: str) -> Engine:
    try:
        return ENGINES[name]
    except KeyError:
        raise ValueError(f"engine is one of {sorted(ENGINES)}: {name}") from None


def free_port() -> int:
    """A TCP port nothing listens on now: Debezium Server's HTTP (quarkus.http.port), as a classic driver can have
    8080 taken (CockroachDB's HTTP, the runtime's own)."""
    import socket
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def sink_properties(endpoint: str, workspace_url: str, client_id: str, client_secret: str, table: str,
                    max_record_bytes: int | None = None) -> dict:
    """Debezium Server's Zerobus sink: envelope into one change-log table (unquoted catalog.schema.table), VARIANT
    fields sent as JSON text, no tombstones, the source's position as the idempotency key. max_record_bytes: the
    largest event it sends (default the sink's own)."""
    return {**({"debezium.sink.zerobus.max.record.bytes": str(max_record_bytes)} if max_record_bytes else {}),
            "debezium.sink.type": "zerobus",
            "debezium.sink.zerobus.endpoint": endpoint,
            "debezium.sink.zerobus.workspace.url": workspace_url,
            "debezium.sink.zerobus.client.id": client_id,
            "debezium.sink.zerobus.client.secret": client_secret,
            "debezium.sink.zerobus.payload.mode": "envelope",
            "debezium.sink.zerobus.table": table.replace("`", ""),
            "debezium.sink.zerobus.record.format": "json",
            "debezium.sink.zerobus.idempotency.mode": "source",
            "debezium.sink.zerobus.tombstone.handling.mode": "drop",
            "debezium.sink.zerobus.json.flexible.fields.encoding": "string",
            "debezium.format.key": "json", "debezium.format.value": "json",
            "debezium.format.key.schemas.enable": "false", "debezium.format.value.schemas.enable": "false",
            "quarkus.log.console.json": "false"}


def render(props: dict) -> str:
    """application.properties text: one key=value a line, backslashes escaped (the format's only escape a value
    from a secret needs here)."""
    return "".join(f"{k}={str(v).replace(chr(92), chr(92) * 2)}\n" for k, v in props.items())


def snapshot_method(name: str, change_source_package: str | None = None, snap: str | None = None) -> str:
    """The workspace rounds' (run, stream) snapshot method for engine `name`: --snap, else the registry's default for
    it (snaps.default_snap), checked before anything starts against what they wired (snaps.WIRED): ValueError
    with the reason, or for jdbc without the package its notebook installs."""
    from zerobus_debezium import snaps
    how = snap or snaps.default_snap("workspace", name)
    why = snaps.refused("workspace", how, name)
    if why:
        raise ValueError(f"{name}: {why}")
    if how == "jdbc" and not change_source_package:
        raise ValueError(f"{name}: its snapshot is the jdbc route, which needs --change-source-package")
    return how
