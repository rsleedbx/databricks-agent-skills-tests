"""vm: the end-to-end run on a VM: a source on a VM, Debezium Server streaming it into one bronze change
log through Zerobus, silver by lfc_log_silver's FlowThrough rounds on the SQL warehouse, gold a materialized view, and
its claims, round by round. CockroachDB, PostgreSQL, MySQL, SQL Server, Oracle and YugabyteDB (--snap
remote_query) and Informix and Db2 (--snap files, ROUNDS=3) with SILVER=merge or pipeline; --rounds
0, --phase 1 and 2, --mix and --round-hook (zerobus_debezium.modes); --app mautic (MySQL) and --plan
(zerobus_debezium.app); MySQL's foreign key actions, where its binlog lacks them (fk_mode: by version,
--fk-actions apply|logged), derived in silver (with_fk_actions).
CockroachDB with --dbz-shards K: K Debezium Servers a source, server k the tables of crc32(name) % K == k, each its own
changefeed from T, started one at a time (each polls before the next starts). --pipes K --split: silver over K schemas
a source, <silver schema>_s<k> the tables of crc32(name) % K == k, each shard its own FlowThrough step, the K at once;
the checkpoint too (zerobus_debezium.layout). --silver pipeline (the default), every engine: every table
routed to AUTO CDC, kept by a serverless triggered pipeline a silver schema (lfc-log-silver's auto_cdc_from_log.py: SCD
type 1 and 2, sequenced by the engine's position, a restart's replays out of the history where a replay comes
under a new one; a replay read with before images streamed as of T: lfc_log_silver silver.at_snapshot; drift recorded
on the warehouse), one update of each a round, a table whose entry changed fully refreshed; no checkpoint (AUTO CDC
keeps its own state) (zerobus_debezium.silver_pipeline). --placement <yaml> (composite: COMPOSITE_ENGINES, with
Debezium Server, ROUNDS=5, no move): each group's servers, bronze (own: cdc_log_<table>, made at the first round and fed each round as a moved
table's) and silver (pipeline: AUTO CDC, merge: MERGE) by placement.py's rule (layout.placed); the checkpoint takes
the MERGEd tables only.

Hosts and identities: --vm-ip (a VM over ssh) or --lima <instance> (Podman in a local Lima VM: no UC connection
reaches it, so --snap files and --schema-via volume only; a caller's PIP_INDEX_URL goes to its datagen container, not a --vm-ip VM's,
for a laptop that reaches packages through a mirror). --schema-via volume on CockroachDB: each source's
information_schema read on the host (host_reads), mapped as the connection's query maps it, its schema.yaml put in
the volume's _schema/. --sp-client-id with --sp-secret-file: someone else's service principal (its secret from the
file to the host, as the run's own; the principal kept at the end).

    python -m zerobus_debezium.vm --profile <p> [--catalog <c>] --vm-ip <vm> --engine cockroachdb|postgres|mysql|sqlserver \\
        --silver merge|pipeline \\
        [--rounds 0|3|5] [--phase 1|2|3] [--nsrc 1] [--model shop | --mix N] [--keep] [--trace] [--out result.md] \\
        [--dbz-shards K] [--pipes K --split] [--placement placements/<file>.yaml] \\
        [--round-hook module:function | --round-hook '<command>'] \\
        [--snap object_store --snap-store-file /<file on the VM> --snap-location abfss://<container>@<acct>.../<dir>]
        [--snap remote_query [--no-before]]
    python -m zerobus_debezium.vm <the same> --cleanup <epoch>   # what a run stopped without its cleanup left

Steps, in order: the source (zerobus_debezium.source: container, databases, fill, T); the snapshot as
of T (EXPORT INTO PARQUET ... AS OF SYSTEM TIME; --snap files: on the node, copied off the VM into a Volume; --snap
object_store: to cloud storage through a CockroachDB external connection made from a file on the VM, read through an
external volume on the same folder; --snap remote_query: none here, each table read later through the UC
connection, after round 1, the log replaying over it, its update and delete events carrying the row before (--before,
its default: history's versions at T); bronze (cdc_log), a service principal and its grants
(zerobus_debezium.destination); a Debezium Server per source from T (lfc_change_source.producer.DebeziumServer, the
OAuth secret written on the VM from a 0600 file there); round 1; the snapshot in a Volume, the schema through a UC
connection, the snapshot contract (snapshot-intake.py); silver a schema a source (flowthrough.step: MERGE and
history, drift recorded; views with _source in the run's schema), gold by SQL; rounds 2 and 3 (a producer killed and
started again: its replays left out of the history), the history check (scd2-history-check.py against the source's
changefeed); a table moved to its own bronze (one statement, then its new events each round); rounds 4 and 5 (schema
drift on one source, then evolved); round 5 ends with a checkpoint of every table and a trim of the log, one more
change, and every table built again from its checkpoint. The rounds' SQL and the checks' queries are model-sql.py's,
so nothing here names a table. Every claim is printed as it is made ("PASS <claim>: ..."), the table of them at the
end; exit 0 when all passed, 1 when one failed, 2 when a prerequisite is missing. Everything the run made is removed
at the end unless --keep, also on SIGINT, SIGTERM or SIGHUP.

PostgreSQL (--snap remote_query, or files: COPY ... CSV of every table in one psql session after the slot, before
the producers and round 1, so nothing has written since T; host_reads.pg_export): its slot made at T, the events ordered by source.lsn, every table REPLICA
IDENTITY FULL with --before (on by default), its rows at T read before round 1, and its audit table (the
triggers zerobus_debezium.source makes) the history check's truth instead of a changefeed. source.lsn is the
change's, not its commit's: interleaved transactions can land below a round's position (references/trade-offs.md).

Informix (--snap files, ROUNDS=3): no UC connection type reads it, so its schema is the model in its
names (lower case) and its snapshot export.py's CSV files (lfc-source-datagen, through informix-driver), read once
Debezium streams; T is 0, so every change Debezium sends replays over the snapshot (each key's last wins). Its events
are ordered by source.change_lsn; Debezium Server gets the Informix JDBC driver and change-stream client (an image
built once per host); lfc_audit (zerobus_debezium.audit's triggers) is the history check's truth.

Db2 (--snap files, ROUNDS=3: its ASN capture needs a reinit to follow a schema change), as Informix: one database,
LFCDB, a schema a source; T the ASN capture's synch point once it moved, the events ordered by source.change_lsn's
low 8 bytes (db2_lsn); the schema the model in its names (upper case); the snapshot export.py's CSV files through
ibm-db, read once Debezium streams, still at T (nothing writes before round 1); LFC_AUDIT the history check's truth.

MySQL (--snap remote_query, or files: export.py's CSV, below): the binlog in row format with full row images (before images on by default), the
events ordered by binlog file, position and row, T the binlog position read once each producer streams (nothing
written since its start: snapshot.mode=no_data starts it at the position then), its rows at T read before round 1,
the schema and the read through a MYSQL connection, its audit table the history check's truth, its triggers made
again after each schema change.

SQL Server (--snap remote_query or files, ROUNDS=3: a schema change needs a new CDC capture instance): CDC on every table,
T the log's last LSN (fn_dblog) before the producer starts, the events ordered by source.change_lsn (the same limit:
the change's LSN, not its commit's), its update and delete rows the before images, its rows at T read before round 1,
the schema and the snapshot through a SQLSERVER connection (as sa), and its audit table the history check's truth.

Oracle (--snap remote_query or files, ROUNDS=3: LogMiner's online catalog doesn't follow a schema change): a user (schema) a
source in FREEPDB1, names in upper case, LogMiner with every column logged (its events carry the row before), ordered
by SCN and redo record (scn_rs, compared as text); the schema and each table's rows through an ORACLE connection on
the PDB as LogMiner's common user, C##DBZUSER; its LFC_AUDIT table the history check's truth.

YugabyteDB (--snap remote_query or files --sink zerobus): PostgreSQL's route on YSQL (port 5433, --secure), with Debezium
Server's PostgreSQL connector, not Yugabyte's on Kafka Connect (--sink kafka): every table REPLICA IDENTITY
FULL (pgoutput refuses YugabyteDB's default, CHANGE), and pg_current_wal_lsn(), which YSQL lacks and the connector
reads at its start, from a function of the run's own (engines.YB_SHIM) ahead of pg_catalog on the connector's
search_path. T is the slot's hybrid time, the events ordered by ts_ns, as CockroachDB's; --snap files is COPY under
yb_read_time T before the producers (host_reads.pg_export), at T.

--snap files on MySQL, SQL Server and Oracle (the default SNAP), as on Informix and Db2: export.py's CSV
files (lfc-source-datagen, through fill's driver and login) once the producers stream and before round 1, so nothing
has written since T (MySQL's T, the binlog position, is read then too); binary as hex (intake's --binhex).

--sink kafka (CockroachDB; YugabyteDB, its default): one Kafka Connect worker into Zerobus's Kafka
endpoint (kafka_connect) with every source's connector, on Debezium Server's settings; its Envelope transform gives
each record cdc_log's row, so every step below reads it unchanged. YugabyteDB's is Yugabyte's own connector (it runs
only on Kafka Connect), with --snap files: COPY under yb_read_time T before the producers, the events ordered by the
slot's LSN (its fork sends no ts_ns), the snapshot at LSN 0 (t_position: every event replays over it).

Gold's refresh runs in the background and is checked before the next round changes silver; each round records
timing-<round> (silver's seconds, the refresh's, the wait). --trace (needs mlflow-tracing): a trace a round in the
workspace's MLflow experiment /Users/<me>/zerobus-debezium-vm, session [engine, run-<epoch>, round], each step a span,
each batch of statements one span, a statement of 1 s or more its own; kept after the cleanup.
"""
from __future__ import annotations

import decimal
import io
import json
import os
import re
import shlex
import signal
import subprocess
import sys
import tarfile
import tempfile
import time

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..")
SKILLS = os.path.join(SCRIPTS, "..", "..")
for dep in ("lfc-rest", "lfc-change-source", "lfc-source-contract", "lfc-source-cloud-vm", "lfc-source-statschema",
            "lfc-routing", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))   # a checkout: the sibling skills' packages

from lfc_change_source import debezium, pipeline, tracing  # noqa: E402
from lfc_change_source.cdc_log import SEQUENCES, TEXT, CdcLog, position_of  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_change_source.engine import Warehouse  # noqa: E402
from lfc_change_source.producer import DebeziumServer, Spec  # noqa: E402
from lfc_log_silver import dashboard, fk, flowthrough, silver  # noqa: E402
from lfc_rest import Rest, target_catalog, uc  # noqa: E402
from lfc_rest.dashboard import trash as trash_dashboard  # noqa: E402
from lfc_routing.routing import Policy  # noqa: E402 (the type snaps.policy builds)
from lfc_source_contract import federation  # noqa: E402

from zerobus_debezium import (  # noqa: E402
    app, audit, destination, engines, host_reads, kafka_connect, layout, modes, names, outputs, settings, silver_pipeline,
    snaps, source)

MODELS = os.path.join(SCRIPTS, "..", "models")
SCHEMAS = os.path.join(SKILLS, "lfc-source-statschema", "schemas")
SQLD = {"cockroachdb": "crdb", "postgres": "pg", "informix": "informix", "mysql": "mysql",
        "sqlserver": "mssql", "oracle": "oracle", "db2": "db2",
        "yugabytedb": "pg"}   # model-sql.py's dialect
LABEL = {"cockroachdb": "CockroachDB", "postgres": "PostgreSQL", "informix": "Informix", "mysql": "MySQL",
         "sqlserver": "SQL Server", "oracle": "Oracle", "db2": "Db2",
         "yugabytedb": "YugabyteDB"}
# how a table's name is quoted in the source's SQL (Informix: "x" is a string without DELIMIDENT; Oracle:
# ddl.py's names unquoted, kept in upper case)
QUOTE = {"informix": "", "mysql": "`", "oracle": "", "db2": ""}
SCHEMA_MODEL = ("informix", "db2")   # no UC connection type reads it: its schema is the model, in its names
UPPER = ("oracle", "db2")   # the engines that keep a model's unquoted names in upper case (Informix: lower)
# Debezium Server's login per engine (CockroachDB's is set in start_producers): user, port; the password from src.pw;
# the UC connection's user too (MySQL's root)
LOGIN = {"postgres": ("postgres", 5432), "informix": ("informix", 9088), "sqlserver": ("sa", 1433),
         "oracle": ("c##dbzuser", 1521),   # Oracle's: LogMiner's common user, which reads every source
         "db2": ("db2inst1", 50000), "yugabytedb": ("yugabyte", 5433)}
CONN_TYPE = {"mysql": "MYSQL", "sqlserver": "SQLSERVER", "oracle": "ORACLE"}   # the UC connection's type, else POSTGRESQL
# the schema query's filter and data_type per engine: CockroachDB's hidden rowid; SQL Server's CDC table in dbo, and
# its type names as PostgreSQL's (FETCH's CASE)
HIDDEN = {"cockroachdb": " AND c.is_hidden = 'NO'", "sqlserver": " AND c.table_name <> 'systranschemas'"}
DTYPE = {"sqlserver": "CASE c.data_type WHEN 'int' THEN 'integer' WHEN 'decimal' THEN 'numeric' WHEN 'bit' THEN "
                      "'boolean' WHEN 'float' THEN 'double precision' WHEN 'datetime2' THEN "
                      "'timestamp without time zone' WHEN 'datetime' THEN 'timestamp without time zone' WHEN "
                      "'datetimeoffset' THEN 'timestamp with time zone' WHEN 'time' THEN 'time without time zone' WHEN "
                      "'char' THEN 'character' WHEN 'nchar' THEN 'character' ELSE c.data_type END"}
# the engines whose snapshot is export.py's CSV files only (no UC connection reads them: no remote_query)
EXPORT_CSV = ("informix", "db2")
# --snap files by export.py's CSV once Debezium streams, before round 1 (Informix's T 0: every change replays over it)
EXPORT_PY = EXPORT_CSV + ("mysql", "sqlserver", "oracle")
CSV_FILES = EXPORT_PY + ("postgres", "yugabytedb")   # --snap files as CSV (COPY, before the producers), not Parquet
KAFKA_ENGINES = ("cockroachdb", "yugabytedb")   # SINK=kafka (Kafka Connect, kafka_connect), so far
# --placement (ROUNDS=5): engines whose source takes several Debezium Servers each from T (a changefeed each, a binlog
# client each with its own server id); PostgreSQL and YugabyteDB would need a slot each; SQL Server, Oracle, Db2 and
# Informix run 3 rounds (no schema change round), which a placement doesn't take yet
COMPOSITE_ENGINES = ("cockroachdb", "mysql")
CSV = r'{"nullValue": "\\N", "escape": "\"", "multiLine": "true"}'   # export.py's CSV, as snapshot-intake reads it
PDB = "FREEPDB1"   # Oracle's: every source's user (schema) is there; the UC connection's service_name
TYPES = {"integer": "INT", "long": "BIGINT", "float": "FLOAT", "double": "DOUBLE", "boolean": "BOOLEAN", "date": "DATE",
         "timestamp": "TIMESTAMP_NTZ", "timestamptz": "TIMESTAMP", "binary": "BINARY", "char": "STRING",
         "time": "STRING", "timetz": "STRING"}   # a time: HH:mm:ss.SSSSSS text (the SQL warehouse has no TIME type)
TIMES = ("time", "timetz")   # decoded from Debezium's microseconds of the day (debezium.decode), kept as text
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
# SQL Server's DATETIME, DATETIME2 and TIME digits of fraction (information_schema has them, the type names don't):
# Debezium sends 0 to 3 as milliseconds, 4 to 6 as microseconds, 7 as nanoseconds
FETCH_MSSQL_PRECISION = """SELECT table_name, column_name, datetime_precision FROM remote_query('{conn}', database => '{db}',
       query => "SELECT table_name AS table_name, column_name AS column_name, datetime_precision AS datetime_precision
       FROM information_schema.columns WHERE table_schema = '{schema}' AND data_type IN ('datetime', 'datetime2', 'time')")"""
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
REFRESH_SQL = """SELECT CONCAT(details:planning_information:incrementalization_status::STRING, ' ', CONCAT_WS(',',
    TRANSFORM(FILTER(FROM_JSON(details:planning_information:technique_information::STRING,
    'ARRAY<STRUCT<maintenance_type STRING, is_chosen BOOLEAN>>'), x -> x.is_chosen), x -> x.maintenance_type)))
  FROM event_log(TABLE({gold})) WHERE event_type = 'planning_information' ORDER BY timestamp DESC LIMIT 1"""


class Stop(Exception):
    """The run's end before its last step: exit rc (2: a prerequisite or a setup step; 1: a claim that ends it)."""

    def __init__(self, msg: str, rc: int = 2):
        super().__init__(msg)
        self.rc = rc


def refuse(s: settings.Settings) -> str:
    """Why this route doesn't run s (not supported yet), or ""."""
    why = settings.check(s)
    if why:
        return why
    if s.engine not in settings.VM_RUNS:
        return f"vm: --engine {' or '.join(settings.VM_RUNS)} only ({s.engine}: not supported yet)"
    if s.lima and not (s.schema_via == "volume" and s.snap == "files"):   # serverless can't reach the laptop
        return "vm: --lima with --schema-via volume and --snap files only (no UC connection reaches a Lima VM)"
    if s.schema_via == "volume" and s.snap in settings.REPLAY_SNAPS:
        return f"vm: --snap {s.snap} reads through the UC connection: --schema-via connection"
    if s.placement and s.engine not in COMPOSITE_ENGINES:
        return f"vm: --placement on {', '.join(COMPOSITE_ENGINES)} only so far ({s.engine}: one capture a source)"
    if s.placement and s.sink != "zerobus":
        return "vm: --placement with --sink zerobus only so far (its servers are Debezium Servers)"
    for ok, what in ((s.silver in ("merge", "pipeline", "composite"), "--silver merge, pipeline or a --placement"), (s.sink == "zerobus" or s.engine in KAFKA_ENGINES, "--sink zerobus (kafka: CockroachDB, YugabyteDB)"),
                     (s.schema_via == "volume" if s.engine in SCHEMA_MODEL else
                      s.schema_via == "connection" or s.engine == "cockroachdb",
                      "--schema-via volume (the model)" if s.engine in SCHEMA_MODEL else
                      "--schema-via connection (volume: CockroachDB's, read on the host)"),
                     (s.rounds in ("0", "3", "5") or s.rounds == "app" and s.app, "--rounds 0|3|5 (app: with --app)"),
                     (s.pipes == 1 or s.split, "PIPES=K with SPLIT=1 (FlowThrough keeps a schema's state in one table)"),
                     (s.plan == "none" or s.silver == "merge", "--plan with --silver merge"),
                     (not s.app or s.silver == "merge" and s.snap == "remote_query",
                      "--app with --silver merge and --snap remote_query (the read after the app made its tables)")):
        if not ok:
            return f"vm: {what} only; the rest is not supported yet"
    return ""


def tsv(rows) -> str:
    """Rows as tab-separated text, NULL as empty (the checks' schema.tsv and the like)."""
    return "".join("\t".join("" if v is None else str(v) for v in r) + "\n" for r in rows)


def sorted_lines(text: str) -> list[str]:
    return sorted((x for x in text.splitlines() if x.strip()), key=lambda x: x.encode())   # LC_ALL=C sort


NUMBER = re.compile(r"-?(\d+\.?\d*|\.\d+)")


def by_value(text: str) -> str:
    """Each tab-separated field that is a number written as its value (Decimal, normalized), the rest as it is: a
    client prints a number its own way (SQL Server's sqlcmd and Oracle's SQL*Plus 0.05 as .05, SQL*Plus 0.00 as 0),
    Databricks at the column's scale."""
    def one(f: str) -> str:
        return format(decimal.Decimal(f).normalize(), "f") if NUMBER.fullmatch(f) else f
    return "\n".join("\t".join(one(f) for f in x.split("\t")) for x in text.splitlines())


def tsv_of(schema_yaml: str) -> str:
    """table, ordinal, column, Databricks type, 1 for a key: the checks' schema.tsv from a canonical schema.yaml."""
    with open(schema_yaml) as f:
        tables = yaml.safe_load(f)["tables"]
    return "".join(f"{t['name']}\t{k}\t{c['name']}\t{db_type(c)}\t{1 if c.get('primary_key') else 0}\n"
                   for t in tables for k, c in enumerate(t["columns"], 1))


def db_type(c: dict) -> str:
    """A canonical column's Databricks type (as silver and the checks type it): a char as STRING (its padded text, as
    Debezium sends it; a bare CHAR is refused, DATATYPE_MISSING_SIZE, and the checks RTRIM a char either way)."""
    ty = c.get("type")
    return TYPES.get(ty) or (f"DECIMAL({c.get('precision') or 38},{c.get('scale') or 0})" if ty == "decimal"
                             else "STRING")


def ordering(engine: str, sink: str = "zerobus") -> tuple:
    """(its engines.Engine, its events' order as SQL on the log: CockroachDB's ts_ns, PostgreSQL's source.lsn, how
    far back a moved table's copy looks: CockroachDB's replays come under new ts_ns, a replayed LSN is its own).
    SINK=kafka's YugabyteDB: Yugabyte's connector, ordered by the slot's LSN."""
    e = engines.of(engine, sink)
    return e, SEQUENCES[e.seq], REPLAY_NS if e.seq == "ts_ns" else 0


def bounded(model_yaml: str, out: str) -> str:
    """Oracle's copy of the model (out): each string without a length VARCHAR2(4000), not ddl.py's CLOB. LogMiner sends
    no CLOB value (lob.enabled off), and with it on an update that leaves a CLOB as it was sends a placeholder
    (__debezium_unavailable_value) for it, so silver would lose the value. The workaround a customer schema needs too."""
    with open(model_yaml) as f:
        m = yaml.safe_load(f)
    for t in m["tables"]:
        for c in t["columns"]:
            if str(c.get("type", "string")).lower() in ("string", "varchar", "text") and not c.get("length"):
                c["length"] = 4000
    with open(out, "w") as f:
        yaml.safe_dump(m, f, sort_keys=False)
    return out


class Vm:
    """One run: its settings and names, the VM (go), the workspace (api, wh), a work folder, and its claims."""

    def __init__(self, s: settings.Settings, n: names.Names, go, api, wh, work: str, me: str, log=print):
        self.s, self.n, self.api, self.wh, self.w, self.me, self.log = s, n, api, wh, work, me, log

        def traced_go(cmd: str, input: str | None = None) -> str:   # each VM command a span: its time on the VM
            with tracing.span("vm", "TOOL", cmd=cmd[:2000]):
                return go(cmd, input)
        self.go = traced_go
        self.r = source.Run(self.go, s, n, log=lambda m: None)
        self.t0, self.results, self.links, self.failed = time.time(), [], [], False
        self.dashboards: dict = {}   # --dashboard: {silver schema: its URL}, trashed at cleanup
        self.P, self.rd = s.podman, n.host_dir
        self.T = f"{destination.q(s.catalog)}.{n.schema}"   # the run's schema, quoted
        self.log_table = f"{self.T}.cdc_log"
        self.e, self.seqx, self.replay = ordering(s.engine, s.sink)
        self.LOGQ = f"(SELECT *, {self.seqx} AS _seq, value:ts_ns::BIGINT AS _event_ns FROM {self.log_table})"
        self.vol = f"/Volumes/{s.catalog}/{n.schema}/{n.volume}"
        self.model_yaml = (modes.mix_model(s.mix, work) if s.mix else app.placeholder(work) if s.app else
                           self._model())   # --app: the app makes it (app.make_source)
        if s.engine in modes.NO_BOOLEAN:
            self.model_yaml, nb = modes.no_boolean(self.model_yaml, os.path.join(work, "model-nobool.yaml"))
            if nb:
                log(f"model {s.model}: {nb} boolean column(s) as SMALLINT 0/1 ({s.engine}: Debezium can't capture "
                    f"BOOLEAN)")
        if s.engine == "oracle":
            self.model_yaml = bounded(self.model_yaml, os.path.join(work, "model.yaml"))
        gf = os.path.join(MODELS, f"{s.model}-gold.sql")
        self.gold_file = gf if os.path.exists(gf) else ""
        with open(self.model_yaml) as f:
            self.model_tables = yaml.safe_load(f)["tables"]
        self.nodedup = next((t["name"] for t in self.model_tables
                             if any(c.get("primary_key") for c in t["columns"])), "")
        self.dbs, self.tables, self.version, self.i = [], [], "", 1
        self.destp = {i: f"{names.SHORT[s.engine]}{i}.{n.database(i) + '.' if s.engine == 'sqlserver' else ''}"
                         f"{source._schema(s.engine, n.database(i))}"
                      for i in range(1, s.nsrc + 1)}   # Debezium's topic: <prefix>.<schema> (SQL Server's .<db>.<schema>)
        self.sp_id = self.conn = self.view_cols = None
        self.precision = {}   # {source: {(table, column): digits of fraction}} where the schema says (MySQL's DATETIME)
        self.exported = False   # an EXPORT to the store was sent: cleanup removes its files (store_files)
        self.producers, self.snap_schemas, self.gold, self.gold_q, self.qbc = [], [], "", "", []
        self.kafka = None   # SINK=kafka: the Kafka Connect worker (start_kafka)
        self.apps, self.app_ports = [], {}   # --app: each source's web container, its port (app.installer)
        self.plan, self.hist, self.appended = None, None, set()   # --plan: it, its history tables, its append ones
        self.moved, self.extra, self.last_to = {}, {}, {}   # {table: its own log}; per source
        self.pipes, self.pipe_lists = {}, {}   # SILVER=pipeline: {(source, shard): its id, its lists}
        from concurrent.futures import ThreadPoolExecutor
        self.bg, self.bg2, self.pending = ThreadPoolExecutor(1), ThreadPoolExecutor(1), None   # gold; the feeds

    # --- the record ----------------------------------------------------------------------------------------------
    def _stamp(self) -> str:
        return f"[+{int(time.time() - self.t0)}s]"

    def claim(self, name: str, ok: bool, text: str) -> bool:
        r = "PASS" if ok else "FAIL"
        self.results.append(f"| `{name}` | {r} | {text} |")
        self.failed |= not ok
        self.log(f"{r} {name}: {text} {self._stamp()}")
        tracing.note(**{f"claim.{name}": r})   # on the step's span: where in the trace each claim was made
        return ok

    def observe(self, name: str, text: str) -> None:
        self.results.append(f"| `{name}` | OBSERVED | {text} |")
        self.log(f"OBSERVED {name}: {text} {self._stamp()}")

    def link(self, what: str, url: str) -> None:
        self.links.append(f"- {what}: <{url}>")
        self.log(f"LINK {what}: {url} {self._stamp()}")

    # --- the model, the source and the workspace --------------------------------------------------------------------
    def _model(self) -> str:
        for f in (os.path.join(MODELS, f"{self.s.model}.yaml"), os.path.join(SCHEMAS, f"{self.s.model}.yaml")):
            if os.path.exists(f):
                return f
        raise Stop(f"MODEL {self.s.model}: no models/{self.s.model}.yaml, nor lfc-source-statschema schemas/")

    def use(self, i: int) -> Vm:
        self.i = i
        return self

    @property
    def db(self):
        return self.dbs[self.i - 1]

    def src(self, text: str, srcq: bool = False) -> str:
        """SQL on the current source, its TSV with a header row (srcq: unqualified names in its database)."""
        return self.r.sql(text, self.db.database, self.db.schema, "srcq" if srcq else "src")

    def py(self, script: str, *args: str, input: str | None = None, check: bool = True) -> subprocess.CompletedProcess:
        p = subprocess.run([sys.executable, "-I", os.path.join(SCRIPTS, script), *args], input=input, text=True,
                           capture_output=True)
        if check and p.returncode:
            raise RuntimeError(f"{script}: {(p.stderr or p.stdout).strip()[-400:]}")
        return p

    def msql(self, *args: str, schema: str | None = None) -> str:
        """model-sql.py on the model (the rounds' changes) or a source's schema (schema: its file)."""
        pre = () if "--prefix" in args else ("--prefix", self.db.schema if self.s.engine in ("sqlserver", "db2")
                                             else self.db.database)   # SQL Server's client is in the database; Db2's
        # sources are schemas of LFCDB
        return self.py("model-sql.py", schema or self.model_yaml, *args, *pre, "--dialect", SQLD[self.s.engine]).stdout

    def q(self, sql: str, **kw) -> list:
        return self.wh.sql(sql, raw=True, **kw).collect()

    def one(self, sql: str):
        rows = self.q(sql)
        return rows[0][0] if rows and len(rows[0]) else None

    def qtsv(self, sql: str) -> str:
        return tsv(self.q(sql))

    def file(self, name: str) -> str:
        return os.path.join(self.w, name)

    def write(self, name: str, text: str) -> str:
        with open(self.file(name), "w") as f:
            f.write(text)
        return self.file(name)

    def read(self, name: str) -> str:
        with open(self.file(name)) as f:
            return f.read()

    def upload(self, path: str, data: bytes) -> None:
        self.api.mkdir(os.path.dirname(path))
        self.api.upload(path, data)


# --- source: made, filled, T ------------------------------------------------------------------------------------------
def counts(v: Vm) -> list[tuple[str, int]]:
    qt, named = QUOTE.get(v.s.engine, '"'), {x.upper(): x for x in v.tables}   # as the source names it
    sql = "".join(f"SELECT '{named.get(t['name'].upper(), t['name'])}' AS tbl, COUNT(*) AS n FROM {qt}{t['name']}{qt};\n"
                  for t in v.model_tables)
    out = []
    for x in v.src(sql, srcq=True).splitlines():
        p = x.split("\t")
        if len(p) == 2 and p[1].isdigit() and p[0] != "tbl":
            out.append((p[0], int(p[1])))
    return out


@tracing.traced()
def make_source(v: Vm) -> None:
    s, n = v.s, v.n
    if s.app:   # the app makes the tables and rows
        return app.make_source(v)
    shaped, expected, ddl_text, ddl_run = source.model_ddl(v.model_yaml, s.sf, s.engine, s.empty)
    v.write("shaped.yaml", shaped)
    try:
        src = source.start(v.go, s, n, ddl_run, v.model_yaml, log=v.log)
    except source.Failed as x:
        raise Stop(str(x)) from None
    v.dbs, v.tables, v.version = src.dbs, src.tables, src.version
    filled, nt = [], len(v.model_tables)
    for db in v.dbs:
        v.use(db.i)
        c = counts(v)
        v.write(f"counts-{db.i}.tsv", "".join(f"{t}\t{k}\n" for t, k in c))
        if len(c) != nt:
            v.claim("model-fill", False, f"{db.database}: rows counted in {len(c)} of {nt} tables")
            raise Stop("model-fill", 1)
        if s.empty and any(k for _, k in c) or not s.empty and not all(k for _, k in c):
            v.claim("model-fill", False, f"{db.database}: " + " ".join(f"{t}={k}" for t, k in c))
            raise Stop("model-fill", 1)
        v.write(f"state-{db.i}.tsv", v.src(v.msql("state")))   # the key maxima: new keys come after them
        if s.engine != "cockroachdb":   # its rows at T for the history check, now: it can't read as of T later
            model = {x["name"].upper(): x["name"] for x in v.model_tables}   # Oracle's: the model's, folded
            for t in v.tables:
                v.write(f"snapT-{db.i}-{t}.tsv", v.src(v.msql("select", model.get(t.upper(), t), "--side", "source")))
        filled.append(f"{db.database}: " + (" ".join(f"{t}={k}" for t, k in c) if nt <= 20 else
                                             f"{nt} tables, {sum(k for _, k in c)} rows"))
    v.use(1)
    v.claim("model-fill", True, f"{s.model} at SF {s.sf} (shape.py, ddl.py, {'no rows' if s.empty else 'fill.py'}), "
                                f"{s.nsrc} database(s): {'; '.join(filled)}")
    v.nodedup = next((t for t in v.tables if t.upper() == v.nodedup.upper()), v.nodedup)   # as the source names it
    v.hs = "__history" if any(f"{t.lower()}_history" in {x.lower() for x in v.tables} for t in v.tables) else "_history"


# --- the snapshot as of T: EXPORT INTO PARQUET, AS OF SYSTEM TIME, copied off the VM ----------------------------------
@tracing.traced()
def export_snapshot(v: Vm) -> None:
    """Every table of every source as of its T in silver's layout, <table>/<destination prefix>/: --snap files into
    <work>/snap/ (nodelocal on the node, copied off the VM), --snap object_store straight to <snap-store>/<run
    schema>/ (the external connection's bucket; the Volume over it comes later). DECIMAL goes out as STRING: v25.4.13
    writes DECIMAL as BYTE_ARRAY filled with the number's text."""
    t0, store = time.time(), object_store(v)
    if v.s.snap in settings.REPLAY_SNAPS:   # read later through the connection, after the change capture (replay)
        v.snap_s = 0
        return
    if v.s.engine in EXPORT_PY:   # once Debezium streams (export_csv)
        return
    if v.s.engine in ("postgres", "yugabytedb"):   # COPY ... CSV now (YugabyteDB's as of T): nothing writes yet
        try:
            host_reads.pg_export(v)
        except (RuntimeError, OSError) as x:
            raise Stop(f"COPY in {v.db.database} failed: {str(x)[:200]}") from None
        v.use(1)
        v.snap_s = int(time.time() - t0)
        return
    if store:
        make_store(v)
    for db in v.dbs:
        v.use(db.i)
        cols = v.src(f"""SELECT table_name, string_agg(CASE WHEN data_type = 'numeric' THEN quote_ident(column_name)
            || '::STRING AS ' || quote_ident(column_name) ELSE quote_ident(column_name) END, ', '
            ORDER BY ordinal_position) FROM {db.database}.information_schema.columns
            WHERE table_schema = 'public' AND table_name <> 'audit' AND is_hidden = 'NO' GROUP BY table_name;""")
        stmts = []
        for x in cols.splitlines()[1:]:
            t, c = (unq(p) for p in x.split("\t", 1))
            to = f"{store}/{t}/{v.destp[db.i]}" if store else f"nodelocal://self/snap/{db.i}/{t}"
            stmts.append(f"EXPORT INTO PARQUET '{to}' FROM SELECT {c} FROM "
                         f"{db.database}.\"{t}\" AS OF SYSTEM TIME '{db.t_hlc}';\n")
        if len(stmts) != len(v.tables):
            raise Stop(f"column lists for EXPORT in {db.database}: {len(stmts)} of {len(v.tables)}")
        v.exported |= bool(store)   # from here, the bucket may hold this run's files
        try:
            v.src("".join(stmts))
        except (RuntimeError, OSError) as x:
            raise Stop(f"EXPORT in {db.database} failed: {str(x)[:200]}") from None
    v.use(1)
    if store:
        v.snap_s = int(time.time() - t0)
        return
    raw = v.go(f"{v.P} exec {v.n.source} sh -c 'mkdir -p /cockroach/cockroach-data/extern/snap && "
               f"tar -C /cockroach/cockroach-data/extern/snap -cf - . | base64 -w0'")
    snap = v.file("snap")
    with tarfile.open(fileobj=io.BytesIO(__import__("base64").b64decode(raw))) as tf:
        for m in tf.getmembers():
            p = m.name.lstrip("./").split("/")
            if not m.isfile() or len(p) != 3:
                continue
            i, t, f = int(p[0]), p[1], p[2]
            d = os.path.join(snap, t, v.destp[i])
            os.makedirs(d, exist_ok=True)
            with open(os.path.join(d, f), "wb") as out:
                out.write(tf.extractfile(m).read())
    v.snap_s = int(time.time() - t0)


@tracing.traced()
def export_csv(v: Vm) -> None:
    """EXPORT_PY's --snap files: every table of every source by export.py (lfc-source-datagen, through fill's driver
    and login: source.Run.export_command), one CSV a table in <work>/snap/<table>/<destination prefix>/, once Debezium
    streams and before round 1 (Informix's T is 0: a change made while it reads replays over it; the others' T, Db2's
    synch point, SQL Server's LSN, Oracle's SCN, MySQL's binlog position, comes before it and nothing has written
    since); the rows at T for the history check are make_source's, read before (nothing wrote since)."""
    t0 = time.time()
    for db in v.dbs:
        out = f"{v.rd}/snap/{db.i}"
        try:
            v.go(v.r.export_command(db, v.tables, out))
        except (RuntimeError, OSError) as x:
            raise Stop(f"export in {db.database} failed: {str(x)[-300:]}") from None
        raw = v.go(f"tar -C {out} -cf - . | base64 -w0")
        with tarfile.open(fileobj=io.BytesIO(__import__("base64").b64decode(raw))) as tf:
            for m in tf.getmembers():
                f = os.path.basename(m.name)
                if not m.isfile() or not f.endswith(".csv"):
                    continue
                d = os.path.join(v.file("snap"), f[:-4], v.destp[db.i])
                os.makedirs(d, exist_ok=True)
                with open(os.path.join(d, f), "wb") as fh:
                    fh.write(tf.extractfile(m).read())
    v.snap_s = int(time.time() - t0)


STORE = "lfc_snap"   # the source's external connection to --snap object_store's bucket


def object_store(v: Vm) -> str:
    """--snap object_store: the run's folder as CockroachDB writes it (external://<STORE>/<run schema>), else ""."""
    return f"external://{STORE}/{v.n.schema}" if v.s.snap == "object_store" else ""


def make_store(v: Vm) -> None:
    """The source's external connection STORE from --snap-store-file, read on the VM: the URI and its credential go
    from the file into the database on stdin, never on a command line or here. What the database says goes to stderr
    (a failure's reason), any URI in it cut at its '?'."""
    f = shlex.quote(v.s.snap_store_file)
    try:
        v.go(f"set -o pipefail; test -r {f} || {{ echo 'no readable {v.s.snap_store_file} on the VM' >&2; exit 3; }}; "
             f"[ \"$(tr -d '\\r' < {f} | grep -c .)\" = 1 ] && head -n1 {f} | tr -d '\\r' | "
             f"grep -qE \"^(azure-blob|s3|gs)://[^' ]+$\" "
             f"|| {{ echo 'not one line holding an azure-blob://, s3:// or gs:// URI (no quotes or spaces)' >&2; "
             f"exit 3; }}; {{ printf \"CREATE EXTERNAL CONNECTION {STORE} AS '\"; head -n1 {f} | tr -d '\\r\\n'; "
             f"printf \"';\\n\"; }} | {v.r.client()} 2>&1 | sed -E 's/[?][^ ]*/?.../g' >&2")
    except (RuntimeError, OSError) as x:
        raise Stop(f"--snap-store-file: {str(x)[:300]}") from None


def has_volume(v: Vm) -> bool:
    """The run's snapshot volume is there (UC)."""
    from lfc_rest import not_found
    try:
        v.api.get(f"/api/2.1/unity-catalog/volumes/{v.s.catalog}.{v.n.schema}.{v.n.volume}")
        return True
    except Exception as x:   # any error but a missing volume is raised
        if not_found(x):
            return False
        raise


def snap_location(v: Vm) -> str:
    """The same folder as Databricks reads it (<snap-location>/<run schema>)."""
    return f"{v.s.snap_location.rstrip('/')}/{v.n.schema}"


def unq(x: str) -> str:
    """A TSV field cockroach quoted (one with a quote in it)."""
    return x[1:-1].replace('""', '"') if len(x) > 1 and x[0] == x[-1] == '"' else x


# --- destination and producers ---------------------------------------------------------------------------------------
@tracing.traced()
def make_destination(v: Vm) -> str:
    """The schema, cdc_log, a service principal (its secret to a 0600 file on the VM, never here after) and grants."""
    s, n = v.s, v.n
    uc.create_schema(v.api, s.catalog, n.schema)
    v.link(f"schema {s.catalog}.{n.schema}", f"{v.api.host}/explore/data/{s.catalog}/{n.schema}")
    if s.sp_client_id:   # someone else's principal: its application ID, and its secret from SP_SECRET_FILE (kept)
        app = s.sp_client_id
        with open(os.path.expanduser(s.sp_secret_file)) as f:
            secret = f.read().strip()
        v.log(f"service principal: the existing {app} (not removed at the end)")
    else:
        sp, secret = destination.new_principal(v.api, n.principal)
        v.sp_id, app = sp["id"], sp["application_id"]
        v.link(f"service principal {n.principal}",
               f"{v.api.host}/settings/workspace/identity-and-access/service-principals/{sp['id']}")
    v.go(f"umask 077; mkdir -p {v.rd} && cat > {v.rd}/zb.secret", secret)   # on stdin: no command line holds it
    del secret
    destination.change_log(v.wh, s.catalog, n.schema, app)
    v.link(f"change log (bronze) {s.catalog}.{n.schema}.cdc_log",
           f"{v.api.host}/explore/data/{s.catalog}/{n.schema}/cdc_log")
    return app


def source_props(v: Vm, db, part: list | None = None, pk: str = "") -> tuple[str, dict]:
    """Source db's connector settings, as Debezium Server's debezium.source.* (and the slim transform): (its
    table.include.list, the properties). Both producers run the same: Debezium Server, or Kafka Connect (SINK=kafka).
    part, pk: DBZ_SHARDS' server's tables (default every table) and its name's suffix."""
    s, e = v.s, v.e
    pre = names.SHORT[s.engine]
    if s.engine == "cockroachdb":
        conn = {"host": "cockroachdb", "port": 26257, "user": "root", "password": "", "database": db.database,
                "server_name": f"crdb{db.i}", "cursor": db.t_hlc, "enriched": s.enriched_properties,
                "diff": s.before}
    elif s.engine == "mysql":   # a server id of its own a source (a binlog client each)
        conn = {**v.r.conn(db), "host": v.r.box.alias, "port": 3306, "user": "root", "password": "@SRC_PW@",
                "server_id": 5400 + db.i + 100 * int(pk[2:] or 0)}   # a placement's server k: its own
    elif s.engine == "oracle":   # LogMiner's common user (its password the source's), the source's schema in the PDB
        user, port = LOGIN[s.engine]
        conn = {"host": v.r.box.alias, "port": port, "user": user, "password": "@SRC_PW@", "service": PDB,
                "owner": db.schema}
    else:
        user, port = LOGIN[s.engine]
        conn = {**v.r.conn(db), "host": v.r.box.alias, "port": port, "user": user, "password": "@SRC_PW@",
                **({"sslmode": "require"} if s.engine == "yugabytedb" else {})}   # YugabyteDB runs --secure
    tables = e.include(db.schema, v.tables if part is None else part, db.database)   # Informix: database.owner.table
    folder = "/data" if s.sink == "kafka" else "/debezium/data"
    props = e.source_properties(conn, folder, f"{pre}{db.i}-zerobus{pk}", heartbeat_ms=None, tables=tables,
                                topic_prefix=f"{pre}{db.i}")
    if s.sink == "kafka" and e.seq == "lsn" and s.engine == "yugabytedb":   # its own connector: the shim isn't read
        props.pop("debezium.source.driver.options", None)
    props.update({"debezium.source.task.management.timeout.ms": str(s.dbz_start_timeout_ms),
                  "debezium.source.extended.headers.enabled": "false"})
    if s.drop_fields:
        props.update({"debezium.transforms": "slim",
                      "debezium.transforms.slim.type": "org.apache.kafka.connect.transforms.ReplaceField$Value",
                      "debezium.transforms.slim.exclude": s.drop_fields})
    return tables, props


def secrets_of(v: Vm) -> dict:
    """The placeholders the producers' files hold, each its file on the host."""
    return {"@ZB_SECRET@": f"{v.rd}/zb.secret",
            **({"@SRC_PW@": f"{v.rd}/src.pw"} if v.s.engine != "cockroachdb" else {})}


@tracing.traced()
def start_producers(v: Vm, client_id: str) -> None:
    """A Debezium Server per source from its T: CockroachDB's connector a sinkless changefeed from the cursor,
    streaming once its engine polls (that connector logs no "Starting streaming"); PostgreSQL's the source's slot
    (made at T, so it streams from there), its password put in on the VM from the source's file. SINK=kafka: one
    Kafka Connect worker with every source's connector (start_kafka)."""
    s, n, e = v.s, v.n, v.e
    if s.sink == "kafka":
        return start_kafka(v, client_id)
    if s.engine == "informix":
        informix_image(v)
    parts = layout.servers(s, v.tables)   # DBZ_SHARDS' shards or a placement's servers (layout)
    one = s.dbz_shards == 1 and not s.placement
    for db, k, part in ((db, k, part) for db in v.dbs for k, part in parts.items()):
        pk = "" if one else f"-s{k}"   # server k, its tables
        name = n.producer(db.i, None if one else k)
        tables, props = source_props(v, db, part, pk)
        props.update(engines.sink_properties(destination.endpoint(v.api), v.api.host, client_id, "@ZB_SECRET@",
                                             f"{s.catalog}.{n.schema}.cdc_log", max_record_bytes=10000000))
        text = engines.render(props) + "".join(x + "\n" for x in s.dbz_extra.splitlines() if x.strip())
        tpl = f"{v.rd}/src{db.i}{pk}.template.properties"
        v.go(f"umask 077; cat > {tpl}", text)
        spec = Spec(name, f"{s.catalog}.{n.schema}.cdc_log", tuple(tables.split(",")))
        d = DebeziumServer(spec,
                           v.go, v.rd, tpl, s.dbz_image, n.network, podman=v.P, wait_s=s.dbz_start_wait,
                           folder=f"{v.rd}/src{db.i}{pk}", seq=e.seq,
                           ready="POLLING_TASKS" if s.engine == "cockroachdb" else None, secrets=secrets_of(v))
        v.producers.append(name)   # before its start: a start that fails leaves a container for cleanup
        try:
            d.start()
        except (RuntimeError, TimeoutError) as x:
            raise Stop(f"Debezium start for {db.database}{pk} failed: {x}") from None
    if s.engine == "mysql":   # T: the binlog position now, at or after where each began; nothing written since
        for db in v.dbs:
            try:
                v.r.position(db)
            except source.Failed as x:
                raise Stop(str(x)) from None


def start_kafka(v: Vm, client_id: str) -> None:
    """SINK=kafka: one Kafka Connect worker (kafka_connect) with every source's connector, Debezium Server's settings
    (source_props, extra lines too), each record the change log's row by the Envelope transform, all into cdc_log."""
    s, n = v.s, v.n
    log = f"{s.catalog}.{n.schema}.cdc_log"
    conns = {}
    for db in v.dbs:
        _, props = source_props(v, db)
        props.update(x.strip().split("=", 1) for x in s.dbz_extra.splitlines() if "=" in x)   # debezium.source.* too
        conns[db.i] = kafka_connect.connector_properties(props, ".*", log)
    worker = kafka_connect.worker_properties(destination.endpoint(v.api), client_id, v.api.host, [log], s.engine)
    k = kafka_connect.KafkaConnect(v.go, f"{v.rd}/connect", n.producer(1), n.network, v.P, s.engine, conns, worker,
                                   secrets_of(v), os.path.join(SCRIPTS, "kafka-connect"), s.dbz_image,
                                   wait_s=s.producer_wait)   # its connectors RUNNING (--producer-wait)
    v.producers.append(n.producer(1))
    v.kafka = k   # --rounds 0 asks it whether each connector streams (modes.producers)
    try:
        k.start()
    except (RuntimeError, TimeoutError, OSError) as x:
        raise Stop(f"Kafka Connect start failed: {str(x)[:400]}") from None


def informix_image(v: Vm) -> None:
    """Debezium Server with the Informix JDBC driver and change-stream client in lib/ (Maven Central, from the VM),
    built once per host as --dbz-image."""
    m, (jdbc, cs) = "https://repo1.maven.org/maven2/com/ibm/informix", (settings.IFX_JDBC, settings.IFX_CS)
    try:
        v.go(f"{v.P} image exists {v.s.dbz_image} || {{ d=$(mktemp -d) && cd $d && curl -sfLO {m}/jdbc/{jdbc}/"
             f"jdbc-{jdbc}.jar && curl -sfLO {m}/ifx-changestream-client/{cs}/ifx-changestream-client-{cs}.jar && "
             f"printf 'FROM {settings.DBZ_IMAGE}\\nCOPY --chmod=644 *.jar /debezium/lib/\\n' > Containerfile && "
             f"{v.P} build -q -t {v.s.dbz_image} . >/dev/null; r=$?; cd / && rm -rf \"${{d:?}}\"; exit $r; }}")
    except (RuntimeError, OSError) as x:
        raise Stop(f"the Debezium image with the Informix jars failed: {str(x)[:200]}") from None


# --- bronze checks ---------------------------------------------------------------------------------------------------
def have(v: Vm) -> dict:
    return {(d, o): int(c) for d, o, c in v.q(f"SELECT destination, operation, COUNT(*) FROM {v.LOGQ} GROUP BY 1, 2")}


def manifest(v: Vm, name: str, i: int) -> dict:
    with open(v.file(f"m{name}-{i}.json")) as f:
        return json.load(f)


def short(v: Vm, part: str) -> str:
    """The destinations and operations with fewer events than every source's manifest expects ("" when none)."""
    h, want = have(v), []
    for i in range(1, v.s.nsrc + 1):
        for t, ops in manifest(v, part, i)["expect"].items():
            want += [(f"{v.destp[i]}.{t}", op, k) for op, k in ops.items() if k > 0]
    if not want:
        return f"no expected events read from the manifests m{part}-*.json; "
    return "".join(f"{d} {o} {h.get((d, o), 0)} of {k}; " for d, o, k in want if h.get((d, o), 0) < k)


def expect(v: Vm, part: str) -> str:
    """"ok <seconds>" once every expected event is in the log, or the shortfalls after WAIT."""
    t0 = time.time()
    while True:
        r = short(v, part)
        if not r:
            return f"ok {int(time.time() - t0)}"
        if time.time() - t0 >= v.s.wait:
            return r
        time.sleep(5)


def probe(v: Vm, cond: str) -> bool:
    t0 = time.time()
    while time.time() - t0 < v.s.wait:
        try:
            if int(v.one(f"SELECT COUNT(*) FROM {v.LOGQ} WHERE {cond}") or 0) >= 1:
                return True
        except (RuntimeError, OSError):
            pass
        time.sleep(5)
    return False


def expected(v: Vm, part: str) -> str:
    return f"{json.dumps(manifest(v, part, 1)['expect'], separators=(',', ':')).replace(chr(34), '')[:400]} " \
           f"in each of {v.s.nsrc} source(s)"


@tracing.traced(lambda v, n, part="before": f"changes-{n}-{part}")
def round_(v: Vm, n: int, part: str = "before") -> None:
    """model-sql.py's changes for round n on every source; manifests m<n><part>-<i>.json."""
    for db in v.dbs:
        v.use(db.i)
        sql = v.msql("round", str(n), "--part", part, "--state", v.file(f"state-{db.i}.tsv"),
                     "--manifest", v.file(f"m{n}{part}-{db.i}.json"),
                     *(["--keyless-changes"] if v.s.before else []))   # silver finds a keyless row by its row before
        try:
            v.src(sql)
        except (RuntimeError, OSError) as x:
            v.claim(f"workload-{n}{'' if part == 'before' else '-' + part}", False,
                    f"the round's changes failed on {LABEL[v.s.engine]}, {db.database}: {str(x)[:200]}")
    v.use(1)


@tracing.traced()
def probes(v: Vm, part: str) -> bool:
    ok = True
    for i in range(1, v.s.nsrc + 1):
        ok &= probe(v, f"({manifest(v, part, i)['probe']}) AND destination LIKE '{v.destp[i]}.%'")
    return ok


def changes_claim(v: Vm, n: int, r: str, part: str, what: str) -> None:
    if r.startswith("ok"):
        v.claim(f"changes-{n}", True, what.format(s=r[3:], e=expected(v, part)))
    else:
        v.claim(f"changes-{n}", False, f"fewer events than expected: {r}")


@tracing.traced()
def round1(v: Vm) -> None:
    """Round 1 at once (the feed starts at T: a change made before it polls still comes), then no read events."""
    round_(v, 1)
    changes_claim(v, 1, expect(v, "1before"), "1before",
                  "every table's changes arrive as create/update/delete events (within {s}s): {e}")
    reads = v.one(f"SELECT COUNT(*) FROM {v.LOGQ} WHERE operation = 'read'")
    v.claim("no-snapshot-events", str(reads) == "0",
            f"no read events: the snapshot stays out of the log (feed starts at T={v.dbs[0].t_hlc})"
            if str(reads) == "0" else f"read events in the log: {reads}")
    nd = v.nodedup
    v.observe("delete-event", f"{nd} delete (key, after is null, ts_ns): " + " ".join(
        " ".join(map(str, r)) for r in v.q(
        f"SELECT TO_JSON(key), value:after IS NULL OR value:after::STRING = 'null', value:ts_ns::STRING FROM {v.LOGQ} "
        f"WHERE destination LIKE '%.{nd}' AND operation = 'delete' LIMIT 3")))
    v.observe("update-event", f"{nd} update (after, before is null without --before): " + " ".join(
        " ".join(map(str, r)) for r in v.q(f"SELECT TO_JSON(value:after), value:before IS NULL FROM {v.LOGQ} WHERE "
                                           f"destination LIKE '%.{nd}' AND operation = 'update' LIMIT 1"))[:300])
    v.observe("change-log", "rows by table and operation: " +
              " ".join(f"{d} {o}={k}" for (d, o), k in sorted(have(v).items()))[:400])


# --- phase 2: the snapshot in a Volume, the schema through a UC connection, the snapshot contract ---------------------
@tracing.traced()
def fetch_schemas(v: Vm, evolve: bool = False) -> None:
    """Every source's canonical schema through the connection (schema-<i>.yaml and .tsv), then their union
    (schema.yaml, .tsv); evolve: the tables whose union changed into changed/<table>.yaml, their names changed.txt."""
    for db in v.dbs:
        v.use(db.i)
        if v.s.engine in SCHEMA_MODEL:
            model_schema(v, db.i)
            continue
        rows = host_reads.schema_rows(v, db) if v.s.schema_via == "volume" else v.q(ORACLE_FETCH.format(conn=v.conn, pdb=PDB, schema=db.schema) if v.s.engine == "oracle" else
                   FETCH_MYSQL.format(conn=v.conn, db=db.database, schema=db.schema) if v.s.engine == "mysql" else
                   FETCH.format(conn=v.conn, db=db.database, schema=db.schema, hidden=HIDDEN.get(v.s.engine, ""),
                                dtype=DTYPE.get(v.s.engine, "c.data_type")))
        if not rows:
            raise RuntimeError(f"no columns of {db.database} through {v.conn}")
        if v.s.engine in ("mysql", "oracle"):   # a DATETIME's, DATE's, TIMESTAMP's digits of fraction: 0 to 3 come
            # as milliseconds; also the schema's (schema-tsv-to-canonical.py), which the fan-in decodes by
            v.precision[db.i] = {(r[0], r[2]): int(r[6]) for r in rows if r[6] is not None}
        elif v.s.engine == "sqlserver" and v.s.schema_via == "connection":   # DATETIME, DATETIME2 and TIME: their
            # digits of fraction from information_schema (7 by default); the schema's too, as MySQL's and Oracle's
            v.precision[db.i] = {(r[0], r[1]): int(r[2]) for r in v.q(FETCH_MSSQL_PRECISION.format(
                conn=v.conn, db=db.database, schema=db.schema)) if r[2] is not None}
            rows = [(*r[:6], v.precision[db.i].get((r[0], r[2]))) for r in rows]
        v.write(f"schema-{db.i}.tsv", tsv(rows))
        via = "read on the host" if v.s.schema_via == "volume" else f"through the UC connection {v.conn}"
        y = v.py("schema-tsv-to-canonical.py", v.file(f"schema-{db.i}.tsv"),
                 f"{LABEL[v.s.engine]} {v.version}, {db.database}'s information_schema {via}").stdout
        v.write(f"schema-{db.i}.yaml", y)
    v.use(1)
    changed = v.file("changed")
    if os.path.isdir(changed):
        for f in os.listdir(changed):
            os.remove(os.path.join(changed, f))
    cur = []
    if evolve:
        v.write("schema-before.yaml", v.read("schema.yaml"))
        cur = ["--current", v.file("schema-before.yaml"), "--changed-dir", changed]
    p = v.py("schema-union.py", *[v.file(f"schema-{db.i}.yaml") for db in v.dbs], *cur, check=False)
    if p.returncode:
        raise RuntimeError(p.stderr.strip()[-300:])
    v.write("schema.yaml", p.stdout)
    v.write("changed.txt", p.stderr)
    v.write("schema.tsv", tsv_of(v.file("schema.yaml")))
    v.keyed = {x.split("\t")[0] for x in v.read("schema.tsv").splitlines() if x.split("\t")[4] == "1"}


def model_schema(v: Vm, i: int) -> None:
    """Source i's schema from the model it was made from (shaped.yaml, ddl.py's), in the engine's names: unquoted
    names fold to lower case on Informix, upper on Db2 (its foreign keys' too); a time's precision 0 (Debezium sends
    Informix's DATETIME HOUR TO SECOND and Db2's TIME as milliseconds)."""
    with open(v.file("shaped.yaml")) as f:
        m = yaml.safe_load(f)
    fold = str.upper if v.s.engine in UPPER else str.lower
    for t in m["tables"]:
        t["name"] = fold(t["name"])
        for c in t["columns"]:
            c["name"] = fold(c["name"])
            if c.get("type") == "time":
                c["precision"] = 0
        for fk in t.get("fk_constraints") or []:
            fk.update(parent_table=fold(fk["parent_table"]), columns=[fold(x) for x in fk["columns"]],
                      parent_columns=[fold(x) for x in fk["parent_columns"]])
    v.write(f"schema-{i}.yaml", yaml.safe_dump(m, sort_keys=False))
    v.write(f"schema-{i}.tsv", tsv_of(v.file(f"schema-{i}.yaml")))


def brief(v: Vm) -> str:
    cols = {}
    for x in v.read("schema.tsv").splitlines():
        t, _, c, ty, k = x.split("\t")
        cols.setdefault(t, []).append(f"{c} {ty}{' key' if k == '1' else ''}")
    if len(v.model_tables) <= 20:
        return "; ".join(f"{t} ({', '.join(c)})" for t, c in cols.items()) + "; "
    return f"{len(cols)} tables, {sum(map(len, cols.values()))} columns, {len(v.keyed)} with a primary key"


@tracing.traced()
def snapshot_phase(v: Vm) -> None:
    s, n = v.s, v.n
    store, rq = object_store(v), s.snap in settings.REPLAY_SNAPS
    v.wh.sql(f"CREATE {'EXTERNAL ' if store else ''}VOLUME {v.T}.{n.volume}"
             + (f" LOCATION '{snap_location(v)}'" if store else "")
             + (" COMMENT 'Snapshot lists of the run (_sources.yaml, _snapshot.tsv)'" if rq else
                " COMMENT 'Snapshot as of T, one folder per source table, then one per source'"))
    v.link(f"volume {s.catalog}.{n.schema}.{n.volume}" + (f" (external: {snap_location(v)})" if store else ""),
           f"{v.api.host}/explore/data/volumes/{s.catalog}/{n.schema}/{n.volume}")
    if not rq:
        snapshot_files(v, store, "csv" if s.engine in CSV_FILES else "parquet")
    contract(v, rq)


def snapshot_files(v: Vm, store: str, fmt: str = "parquet") -> None:
    """The export's files (Parquet; Informix's CSV) in the run's volume (copied there, or listed where the source wrote
    them), counted against the tables with rows: snapshot-in-volume."""
    s = v.s
    t0, local = time.time(), {}
    if store:   # CockroachDB wrote them there: listed through the Files API, then read_files counts them below
        for e in v.api.files(v.vol):
            if e["path"].endswith(".parquet"):
                k = "/".join(e["path"].split("/")[5:7])   # /Volumes/<c>/<s>/<v>/<table>/<prefix>/<file>
                local[k] = local.get(k, 0) + 1
    snap = v.file("snap")
    for root, _, files in os.walk(snap):
        for f in files:
            if f.endswith(f".{fmt}"):
                rel = os.path.relpath(os.path.join(root, f), snap)
                with open(os.path.join(root, f), "rb") as fh:
                    v.upload(f"{v.vol}/{rel}", fh.read())
                k = "/".join(rel.split("/")[:2])
                local[k] = local.get(k, 0) + 1
    v.up_s = int(time.time() - t0)
    nlocal = sum(local.values())
    nofiles = [f"{t}/{v.destp[i]}" for i in range(1, s.nsrc + 1) for t, k in
               (x.split("\t") for x in v.read(f"counts-{i}.tsv").splitlines())
               if int(k) > 0 and f"{t}/{v.destp[i]}" not in local]
    nvol = int(v.one(f"SELECT COUNT(*) FROM read_files('{v.vol}', format => 'binaryFile', recursiveFileLookup => true, "
                     f"pathGlobFilter => '*.{fmt}')") or 0) if nlocal else 0
    if store:
        how = f"EXPORT INTO PARQUET '{store}/...' ... AS OF SYSTEM TIME, read through an external volume on {snap_location(v)}"
    elif s.engine == "informix":
        how = "export.py through informix-driver once Debezium streams: every change it sends replays over the snapshot"
    elif s.engine in EXPORT_PY:
        how = f"export.py through {v.r.box.pip} at T ({v.dbs[0].t_hlc}) once Debezium streams, nothing written since"
    elif fmt == "csv":
        how = ("COPY ... CSV in one session after the slot (T), before the producers: nothing written since"
               + (" (under yb_read_time T)" if s.engine == "yugabytedb" else ""))
    else:
        how = "EXPORT INTO PARQUET ... AS OF SYSTEM TIME"
    v.claim("snapshot-in-volume", not nofiles and nvol == nlocal,
            f"the tables as of T ({how}), {nlocal} {fmt} files in {v.vol} "
            f"(snapshot {v.snap_s}s, {'listing' if store else 'upload'} {v.up_s}s)"
            if not nofiles and nvol == nlocal else
            f"tables with rows but no {fmt} file: {' '.join(nofiles[:5]) or 'none'}; files here {nlocal}, "
            f"in the volume {nvol}" + (f" (--snap-store and --snap-location the same folder? {store} read as "
                                      f"{snap_location(v)})" if store else ""))


def sources_yaml(v: Vm) -> str:
    """_sources.yaml, what a reader of the run's log and snapshots needs (lfc_fanin.dbz_sources): each source's
    destination prefix, T, database, snapshot schema, how silver reads its log (replays_ns, before) and how its
    snapshot was taken (snapshot_method, the snapshot registry's name)."""
    s, n = v.s, v.n
    srcs = "".join(f'  - {{prefix: "{v.destp[db.i]}", t_ns: {db.t_ns}, database: "{db.database}", '
                   f'snapshot_table: "{s.catalog}.{n.snapshot_schema(db.i)}", replays_ns: {v.replay}, '
                   f'before: {"true" if s.before else "false"}, '
                   f'snapshot_method: {snaps.SNAP_METHOD.get(s.snap, s.snap)}}}\n' for db in v.dbs)
    return (f"# the sources feeding this silver (zerobus_debezium.vm run {n.epoch}): destination = <prefix>.<table>\n"
            f"source_key: {'true' if s.nsrc > 1 else 'false'}\nsources:\n{srcs}")


def contract(v: Vm, rq: bool) -> None:
    """The connection, each source's schema through it (Informix: the model), then the snapshot contract: a Delta
    table a source table in <schema>_snap<i>, from the volume's files, or (rq) read once through the connection's
    remote_query."""
    s = v.s
    v.upload(f"{v.vol}/_sources.yaml", sources_yaml(v).encode())
    if s.engine in SCHEMA_MODEL or s.schema_via == "volume":   # the model in its names, or read on the host
        try:
            fetch_schemas(v)
        except (RuntimeError, OSError) as x:
            v.claim("schema-in-volume", False, str(x)[:300])
            raise Stop("schema-in-volume", 1) from None
        what = (f"the model in {LABEL[s.engine]}'s names" if s.engine in SCHEMA_MODEL else
                f"{LABEL[s.engine]}'s information_schema read on the host")
        v.upload(f"{v.vol}/_schema/schema.yaml", v.read("schema.yaml").encode())
        v.claim("schema-in-volume", True, f"statschema schema.yaml ({what}, each source, then schema-union.py) in "
                                          f"{v.vol}/_schema: {brief(v)}")
    else:
        connection_schemas(v)
    snapshot_contract(v, rq)


def connection_schemas(v: Vm) -> None:
    """The run's UC connection, then each source's schema through it: schema-from-connection."""
    s, n = v.s, v.n
    # the schema: each source's information_schema through a POSTGRESQL connection (CockroachDB runs --insecure;
    # PostgreSQL's password read from the source's file on the VM, and kept in the connection only)
    v.conn = n.connection
    ctype = CONN_TYPE.get(s.engine, "POSTGRESQL")
    user, pw = (("root", "unused-insecure-node") if s.engine == "cockroachdb" else
                ("root" if s.engine == "mysql" else LOGIN[s.engine][0], v.go(f"cat {v.rd}/src.pw").strip()))
    if s.engine == "oracle":   # an ORACLE connection on the PDB, as LogMiner's common user (it reads every source)
        uc.create_connection(v.api, federation.body(v.conn, "oracle", s.vm_ip, s.src_port, user, pw, service=PDB))
    else:
        uc.create_connection(v.api, {"name": v.conn, "connection_type": ctype, "options": {
            "host": s.vm_ip, "port": str(s.src_port), "user": user, "password": pw, "trustServerCertificate": "true"}})
    v.link(f"connection {v.conn}", f"{v.api.host}/explore/connections/{v.conn}")
    try:
        fetch_schemas(v)
    except (RuntimeError, OSError) as x:
        v.claim("schema-from-connection", False, str(x)[:300])
        raise Stop("schema-from-connection", 1) from None
    v.claim("schema-from-connection", True, f"remote_query on {'an' if ctype == 'ORACLE' else 'a'} {ctype} connection, "
                                            f"each source, then "
                                            f"schema-union.py: {brief(v)}")


def snapshot_contract(v: Vm, rq: bool) -> None:
    """A Delta table a source table in <schema>_snap<i> (snapshot-intake.py): snapshot-contract."""
    s, n = v.s, v.n
    # the snapshot contract: every source's files copied once into <schema>_snap<i>, typed by its schema (rq: each
    # table read through the connection instead)
    t0, args = time.time(), []
    for db in v.dbs:
        sch = n.snapshot_schema(db.i)
        v.wh.sql(f"CREATE SCHEMA IF NOT EXISTS {destination.q(s.catalog, sch)} COMMENT 'Snapshot of source {db.i} "
                 f"(zerobus_debezium.vm run {n.epoch})'")
        v.snap_schemas.append(sch)
        args += ["--source", f"{v.destp[db.i]}={s.catalog}.{sch}={v.file(f'schema-{db.i}.yaml')}"]
        if rq and s.snap == "remote_query":   # Oracle's database: the PDB (remote_query's service_name)
            args[-1] += f"={PDB if s.engine == 'oracle' else db.database}.{db.schema}"
    if s.snap == "qbc":
        qbc_pipelines(v)
    how = (("--mode", "table") if s.snap == "qbc" else
           ("--mode", "remote_query", "--connection", v.conn,
            *(("--quote", "backtick") if s.engine == "mysql" else ()),
            *(("--db-option", "service_name") if s.engine == "oracle" else ())) if s.snap == "remote_query" else
           ("--mode", "files", "--volume", v.vol, "--format", "csv", "--csv", CSV,
            *(("--binhex",) if s.engine in EXPORT_PY else ())) if s.engine in CSV_FILES else
           ("--mode", "files", "--volume", v.vol, "--format", "parquet", "--csv", "{}"))
    p = v.py("snapshot-intake.py", "--profile", s.profile, "--warehouse", v.wh.id, *how, *args,
             "--out", v.file("_snapshot.tsv"), check=False)
    if p.returncode:
        v.claim("snapshot-contract", False, p.stderr.strip()[-300:])
        raise Stop("snapshot-contract", 1)
    v.upload(f"{v.vol}/_snapshot.tsv", open(v.file("_snapshot.tsv"), "rb").read())
    rows = [x.split("\t") for x in v.read("_snapshot.tsv").splitlines() if x.strip()]
    hows = {}
    for x in p.stdout.splitlines():
        h = json.loads(x).get("how")
        hows[h] = hows.get(h, 0) + 1
    v.claim("snapshot-contract", True, f"{len(rows)} Delta tables in {n.schema}_snap<i> ("
                                       f"{', '.join(f'{k} {h}' for h, k in hows.items())}), "
                                       f"{sum(int(r[3]) for r in rows)} rows, in {int(time.time() - t0)}s: silver "
                                       f"reads tables only")


def qbc_pipelines(v: Vm) -> None:
    """--snap qbc: a Lakeflow Connect query-based pipeline a source (lfc_change_source.qbc) through the run's UC
    connection, each table SCD type 1 on its key, run once into <schema>_snap<i> (after round 1: a replay read, as
    remote_query); each its link, deleted at the end. A run that doesn't complete stops the run: snapshot-contract."""
    from lfc_change_source import qbc
    for db in v.dbs:
        name = v.n.snapshot_pipeline(db.i)
        database = PDB if v.s.engine == "oracle" else db.database   # Oracle's: the PDB (the connection's service_name)
        nm = qbc.source_names(v.s.engine, database, db.schema, "")
        keys = {qbc.source_names(v.s.engine, database, db.schema, t)["table"]: k
                for t, k in qbc.keys_from_tsv(v.file(f"schema-{db.i}.tsv")).items()}   # as the source names them
        try:
            got = qbc.snapshot(v.api, name, v.conn, v.s.catalog, v.n.snapshot_schema(db.i), nm["catalog"],
                               nm["schema"], keys)
        except Exception as x:  # noqa: BLE001 -- the pipeline's create or run: the claim says which
            try:   # made before its run failed: found by name, so cleanup deletes it
                v.qbc += [p for p in pipeline.find(v.api, name) if p not in v.qbc]
            except Exception as y:  # noqa: BLE001 -- said; the stop goes on (--cleanup <epoch> finds it later)
                v.log(f"the query-based pipeline {name}: not found after its failure: {str(y)[:200]}")
            v.claim("snapshot-contract", False, f"the query-based pipeline {name}: {str(x)[:300]}")
            raise Stop("snapshot-contract", 1) from None
        v.qbc.append(got["pipeline_id"])
        v.link(f"query-based snapshot pipeline {name}", f"{v.api.host}/pipelines/{got['pipeline_id']}")
        if got["state"] != "COMPLETED":
            v.claim("snapshot-contract", False, f"the query-based pipeline {name}: {got['state']} after "
                                                f"{got['seconds']}s")
            raise Stop("snapshot-contract", 1)
        v.log(f"query-based snapshot of {db.database}: {got['state']} in {got['seconds']}s")


# --- silver by lfc_log_silver on the warehouse, gold by SQL ---------------------------------------------------------
# the replay window: a producer's restart re-sends events within minutes, under new ts_ns
REPLAY_NS = 10 * 60 * 10**9
CODE = [os.path.join(SKILLS, "lfc-log-silver", "scripts", "lfc_log_silver", f) for f in
        ("flowthrough.py", "silver.py", "history.py", "combine.py")] + \
       [os.path.join(SKILLS, "lfc-change-source", "scripts", "lfc_change_source", "cdc_log.py")]


def prepare_gold(v: Vm) -> None:
    """gold_sql from the model's gold file (the -multi one for several sources): a materialized view over the run's
    schema, whose tables are each source's silver merged (union_views)."""
    gm = v.gold_file if v.s.nsrc == 1 else v.gold_file.replace(".sql", "-multi.sql")
    if v.gold_file and os.path.exists(gm):
        head = {k: val for k, val in re.findall(r"^-- (\w+): *(.*)$", open(gm).read(), re.M)}

        def body(f):
            return "\n".join(x for x in open(f).read().splitlines() if not x.startswith("--")).strip().rstrip(";")
        v.gold, v.gold_q = head["name"], body(v.gold_file)
        cb = f" CLUSTER BY ({head['cluster_by']})" if head.get("cluster_by") else ""
        v.gold_sql = (f"CREATE OR REFRESH MATERIALIZED VIEW {v.gold}{cb}\n  COMMENT "
                      f"'{head.get('comment', '').replace(chr(39), chr(39) * 2)}'\nAS {body(gm)}")
    else:
        v.observe("gold", f"no models/{v.s.model}-gold{'-multi' if v.s.nsrc > 1 else ''}.sql: no gold for this model")


@tracing.traced(lambda v, step: f"volume-trace-{step}")
def trace(v: Vm, step: str) -> None:
    """The volume keeps, beside the snapshot, the canonical schema silver was built from (statschema's model loads
    it), each source's, the evolved tables' and silver's code: _schema/..., _pipeline/<step>/."""
    from statschema.core.schema_io import load_canonical
    ok, what = True, ""
    try:
        t = load_canonical(v.file("schema.yaml"))
        what = f"{len(t)} tables, {sum(len(x.columns) for x in t)} columns, " \
               f"{sum(len(x.fk_constraints or []) for x in t)} foreign keys"
        for db in v.dbs:
            load_canonical(v.file(f"schema-{db.i}.yaml"))
        put = [("_schema/schema.yaml", "schema.yaml"), (f"_schema/history/{step}-schema.yaml", "schema.yaml")]
        if step == "1-at-T":
            put.append(("_schema/schema-at-T.yaml", "schema.yaml"))
        ch = v.file("changed")
        put += [(f"_schema/tables/{f}", os.path.join("changed", f)) for f in sorted(os.listdir(ch))] \
            if os.path.isdir(ch) else []
        put += [(f"_schema/sources/{v.destp[db.i]}/schema.yaml", f"schema-{db.i}.yaml") for db in v.dbs]
        for to, frm in put:
            v.upload(f"{v.vol}/{to}", open(v.file(frm), "rb").read())
        if getattr(v, "fk_mode", None) == "apply":   # the foreign keys silver derives actions by (with_fk_actions):
            # the model's, which the schema read through the connection lacks; a fan-in reads them here (lfc_fanin
            # dbz_sources). Not when the binlog logs them (fk_mode "logged"): a reader would apply them twice
            fks = [{"name": x["name"], "fk_constraints": x["fk_constraints"]} for x in v.model_tables
                   if x.get("fk_constraints")]
            v.upload(f"{v.vol}/_schema/foreign_keys.yaml", yaml.safe_dump({"tables": fks}, sort_keys=False).encode())
        v.api.mkdir(f"{v.vol}/_schema/tables")   # there before a table evolves (a reader lists it)
        for f in CODE:
            v.upload(f"{v.vol}/_pipeline/{step}/{os.path.basename(os.path.dirname(f))}/{os.path.basename(f)}",
                     open(f, "rb").read())
        nch = len(os.listdir(ch)) if os.path.isdir(ch) else 0
    except Exception as x:  # noqa: BLE001 -- the claim says what failed
        ok, what, nch = False, str(x)[:200], 0
    v.claim(f"trace-{step}", ok,
            f"in {v.vol}: the canonical schema ({what}, statschema's model), each source's, {nch} evolved table(s), "
            f"and silver's code ({' '.join(os.path.basename(f) for f in CODE)}) at step {step}" if ok else
            f"schema or pipeline files not written to the volume: {what}")


def hist_tables(v: Vm) -> set:
    """The tables whose history silver keeps: every keyed one, or those the plan gives scd2 (app.use_plan)."""
    h = getattr(v, "hist", None)
    return v.keyed if h is None else h


def schema_tables(v: Vm) -> list:
    with open(v.file("schema.yaml")) as f:
        return yaml.safe_load(f)["tables"]


def silver_of(v: Vm, i: int, t: str | None = None) -> str:
    """Source i's silver schema, quoted; with PIPES=K and SPLIT=1, table t's shard's (layout)."""
    k = layout.silver_shards(v.s)
    return destination.q(v.s.catalog, v.n.silver_schema(i, None if k == 1 else layout.shard_of(t, k)))


def key_of(v: Vm, i: int, k: int) -> tuple:
    """A silver pipeline's key: (source, shard; None without SPLIT)."""
    return i, None if len(silver_parts(v)) == 1 else k


def silver_parts(v: Vm) -> dict:
    """{shard: its tables} of silver (one shard but with PIPES=K and SPLIT=1), by the schema's names."""
    return layout.split([t["name"] for t in schema_tables(v)], layout.silver_shards(v.s))


def silver_schemas(v: Vm) -> list:
    """Every silver schema the run makes (unquoted): a source's, or each of its shards' (--cleanup: every shard
    PIPES allows, as the tables aren't known)."""
    k = layout.silver_shards(v.s)
    if k == 1:
        return [v.n.silver_schema(i) for i in range(1, v.s.nsrc + 1)]
    try:
        parts = list(silver_parts(v)) if v.tables else range(k)
    except OSError:   # stopped before the schema came: every shard (cleanup drops what isn't there quietly)
        parts = range(k)
    return [v.n.silver_schema(i, p) for i in range(1, v.s.nsrc + 1) for p in parts]


def shards(v: Vm, fn, together: bool = True) -> list:
    """fn(shard, its tables) for each silver shard, the shards at once (each a FlowThrough step of its own schema;
    together=False: one after another): their results in shard order; the first error raised once all have ended."""
    parts = silver_parts(v)
    if len(parts) == 1 or not together:
        return [fn(k, ts) for k, ts in parts.items()]
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(len(parts)) as ex:
        futs = [ex.submit(tracing.child(fn), k, ts) for k, ts in parts.items()]
    return [f.result() for f in futs]


def sources(v: Vm, i: int) -> dict:
    """{table: its change source} for source i: a CdcLog over the shared log (or the table's own after a move), typed
    by the union schema (a column source i lacks gets its default), drift recorded (TRY_CAST) unless ON_DRIFT=fail,
    and CockroachDB's replays (ts_ns is when Debezium sent the event) left out of the history (PostgreSQL's: a
    replay has its event's LSN)."""
    out = {}
    for t in schema_tables(v):
        cols = {c["name"]: db_type(c) for c in t["columns"]}
        ins = t["name"] in getattr(v, "appended", ())   # --plan's append: its inserts kept (no key, no before images: appended)
        out[t["name"]] = CdcLog(
            v.destp[i], v.moved.get(t["name"], v.log_table), t["name"], f"{v.destp[i]}.{t['name']}",
            keys=[] if ins else [c["name"] for c in t["columns"] if c.get("primary_key")], columns=cols, seq=v.e.seq,
            kinds={c["name"]: k for c in t["columns"] if (k := debezium.kind_of(cols[c["name"]]) or
                   (c.get("type") if c.get("type") in TIMES else None))},
            precision={c: p for (tb, c), p in getattr(v, "precision", {}).get(i, {}).items() if tb == t["name"]},
            cast="TRY_CAST" if v.s.on_drift == "record" else "CAST",
            defaults={c["name"]: str(c["default"]) for c in t["columns"] if c.get("default") not in (None, "")},
            replays_ns=v.replay, before=v.s.before and not ins, binhex=v.s.engine == "mysql")
    return out


def fk_mode(version: str, native=None, given: str | None = None) -> str:
    """MySQL's foreign key actions: "apply" (silver derives them: InnoDB applies ON DELETE CASCADE / SET NULL below the
    binlog, MariaDB's and MySQL's through 9.5) or "logged" (9.6 on handles them in the server, which logs them, unless
    innodb_native_foreign_keys=ON). given (--fk-actions) wins; native() reads innodb_native_foreign_keys ("1" on)."""
    if given:
        return given
    m = re.match(r"(\d+)\.(\d+)", version or "")
    if "mariadb" in (version or "").lower() or not m or int(m[1]) * 100 + int(m[2]) < 906:
        return "apply"
    return "apply" if native is not None and str(native()).strip() == "1" else "logged"


def detect_fk_mode(v: Vm) -> None:
    """v.fk_mode for MySQL (fk_mode on the source's version), else None: the other engines log their actions."""
    v.fk_mode = None
    if v.s.engine != "mysql":
        return
    v.use(1)
    v.fk_mode = fk_mode(v.version, lambda: (v.src("SELECT @@innodb_native_foreign_keys;").splitlines() or [""])[-1],
                        v.s.fk_actions)
    v.observe("fk-actions", f"MySQL {v.version}: foreign key actions "
              + ("applied to silver (the binlog lacks them)" if v.fk_mode == "apply" else "in the binlog")
              + (" (--fk-actions)" if v.s.fk_actions else ""))


def with_fk_actions(v: Vm, i: int, srcs: dict) -> dict:
    """MySQL: what a parent's delete does through its foreign keys (ON DELETE CASCADE, SET NULL) isn't in the binlog
    (InnoDB applies it below it, through 9.5), so silver derives it (lfc_log_silver fk): each child's source wrapped,
    its state before its changes its snapshot. The model's keys (an app's: collected); an appended child keeps its
    inserts; its state before its changes is the snapshot silver reads (a checkpoint once there is one). Only when
    v.fk_mode is "apply" (detect_fk_mode); other engines log them."""
    if getattr(v, "fk_mode", None) != "apply":   # logged, or not MySQL
        return srcs
    app = getattr(v, "appended", set())
    es = {c: e for c, e in fk.edges(v.model_tables, [t for t in srcs if t not in app]).items()}
    if not es:
        return srcs
    prev = {}   # after the first round: each child's state, so a checkpoint is its start as it is silver's
    if i in getattr(v, "last_to", {}):
        for sch in {silver_of(v, i, t) for t in es}:
            prev.update(flowthrough.load(v.wh, sch))
    snaps = {}
    for t in es:   # its snapshot as silver reads it (flowthrough.snapshot_of: a checkpoint's, else T's)
        x = flowthrough.snapshot_of(prev, t, v.extra.get(i, {}))
        if x.get("snapshot_table") and x.get("position") is not None:
            snaps[t] = (f"SELECT * FROM {x['snapshot_table']}", x["position"])
    return fk.with_actions(srcs, es, snaps)


def t_position(v: Vm, i: int) -> str:
    """Source i's T as its log's position: the snapshot's, and where its log starts. SINK=kafka's YugabyteDB: 0 (the
    slot's LSN order has no T in it: T is the slot's hybrid time, the snapshot's read time; every event comes after
    the slot, so each replays over the snapshot, each key's last winning)."""
    if v.s.engine == "yugabytedb" and v.e.seq == "lsn":
        return position_of("lsn", 0)
    return position_of(v.e.seq, v.dbs[i - 1].t_ns)


def snapshots(v: Vm, i: int) -> dict:
    """{table: {snapshot_table, position}}: intake's Delta table of source i's rows as of T (_snapshot.tsv: those with
    rows), at T; a table without one is built from the log alone."""
    have = {r.split("\t")[0] for r in v.read("_snapshot.tsv").splitlines() if r.split("\t")[1:2] == [v.destp[i]]}
    sch = destination.q(v.s.catalog, v.n.snapshot_schema(i))
    return {t["name"]: {"snapshot_table": f"{sch}.`{t['name']}`" if t["name"] in have else None,
                        "position": Position(v.e.seq, t_position(v, i))}
            for t in schema_tables(v)}


def policy(v: Vm, srcs: dict) -> Policy:
    """Every table by MERGE (SILVER=merge) or AUTO CDC (pipeline), every keyed one's history kept (--plan: its
    scd2 tables'), through routing."""
    return snaps.policy(v.s.engine, v.s.snap, v.log_table,
                           history="all" if getattr(v, "hist", None) is None else sorted(v.hist),
                           silver_chosen={t: "auto_cdc" if piped(v, t) else "merge_round" for t in srcs})


def piped(v: Vm, t: str) -> bool:
    """t kept by AUTO CDC in a pipeline: every table with SILVER=pipeline, its group's choice with a placement."""
    if v.s.silver == "composite":
        return layout.placed(v.s.placement, v.tables).get(t, {}).get("silver") == "pipeline"
    return v.s.silver == "pipeline"


def own_logs(v: Vm) -> None:
    """A placement's own bronze: each such table's events in cdc_log_<table>, from the log's beginning, made at its
    first round (one statement), which its change source reads from then on (feed_moved copies the next ones)."""
    if v.s.silver != "composite":
        return
    for t, r in layout.placed(v.s.placement, v.tables).items():
        if r["bronze"] == "own" and t not in v.moved:
            v.moved[t] = own_log(v, t)


def own_log(v: Vm, t: str) -> str:
    """cdc_log_<t>: the log's events of t so far (a move's, or a placement's own bronze); its name."""
    fq = f"{v.T}.cdc_log_{t}"
    v.wh.sql(f"CREATE TABLE {fq} AS SELECT * FROM {v.log_table} WHERE substring_index(destination, '.', -1) = '{t}'")
    return fq


def upto(v: Vm, i: int) -> Position:
    """The round's position for source i: its newest event (Debezium sends each key's changes in order), or T before
    any. With --dbz-shards a source has K producers, each its own order; a round runs silver only once every
    source's expected changes are in the log (changes_claim, probes), so no shard still has one of them to send."""
    got = v.one(f"SELECT max({v.seqx}) FROM {v.log_table} WHERE startswith(destination, '{v.destp[i]}.')")
    return Position(v.e.seq, str(got) if got is not None else t_position(v, i))


def lit(v: Vm, value) -> str:
    """A position as SQL to compare with seqx: quoted where its kind compares as text (Oracle's scn_rs)."""
    return f"'{value}'" if v.e.seq in TEXT else str(value)


@tracing.traced()
def feed_moved(v: Vm, tos: dict) -> None:
    """A moved table's own log gets the shared log's events for it after the source's last round position and up to
    this one's (tos) that it lacks (the same destination, position and idempotency key), looking back v.replay from
    its newest: an event that lands late, below one copied already, still comes, and a checkpoint's trim (at or before
    the last position) stays. One statement a table and source, only once a table moved."""
    lx, ox = (v.seqx.replace("value:", f"{a}.value:") for a in ("l", "o"))
    # its newest, less the replay window; a text kind (Oracle's scn_rs) has none, so only the last round's position
    # bounds it below (an event landing late, below the newest copied, still comes; the anti-join drops the rest)
    newest = ("" if v.e.seq in TEXT else
              f" AND {{lx}} > (SELECT coalesce(max({v.seqx}), 0) FROM {{fq}} WHERE destination = '{{d}}') - {v.replay}")
    for t, fq in v.moved.items():
        for db in v.dbs:
            d, to = f"{v.destp[db.i]}.{t}", tos[db.i].value
            lo = f" AND {lx} > {lit(v, v.last_to[db.i].value)}" if db.i in v.last_to else ""
            v.wh.sql(f"INSERT INTO {fq} SELECT l.* FROM {v.log_table} l LEFT ANTI JOIN {fq} o ON o.destination = "
                     f"l.destination AND {ox} = {lx} AND o.idempotency_key <=> "
                     f"l.idempotency_key WHERE l.destination = '{d}' AND {lx} <= {lit(v, to)}"
                     f"{newest.format(lx=lx, fq=fq, d=d)}{lo}")


@tracing.traced()
def union_views(v: Vm) -> None:
    """The run's schema: <t> and <t><hs> as views of every source's silver, with _source (the
    checks and gold read them); made again only when the columns or their types changed (a view keeps the types it
    was made with: a column retyped wider on one source would not fit it). An --observe round has no history and no
    keyless table yet: their views wait for the round that pins the plan."""
    cols = {t["name"]: [(c["name"], db_type(c)) for c in t["columns"]] for t in schema_tables(v)}
    observed = getattr(v, "observed", set())   # tables a schema observed this round (any source's)
    if cols == v.view_cols and not observed:
        return
    keyed = {t["name"] for t in schema_tables(v) if any(c.get("primary_key") for c in t["columns"])}
    if getattr(v, "hist", None) is not None:   # --plan: its scd2 tables' history only
        keyed &= v.hist
    for t, cs in cols.items():
        if t in getattr(v, "left_out", ()):
            continue
        names = ", ".join(f"`{c}`" for c, _ in cs)
        when = (", __START_AT.v AS __START_AT, __END_AT.v AS __END_AT" if piped(v, t)   # AUTO CDC's: (v, o)
                else ", __START_AT, __END_AT")   # as MERGE's history has them: the position
        hist = [(f"{t}{v.hs}", f"{t}_history", when)] if t in keyed and t not in observed else []
        for name, frm, more in [(t, t, "")] + hist:
            parts = [f"SELECT {names}{more}, '{v.destp[db.i]}' AS _source FROM {silver_of(v, db.i, t)}.`{frm}`"
                     for db in v.dbs]
            v.wh.sql(f"CREATE OR REPLACE VIEW {v.T}.`{name}` AS {' UNION ALL '.join(parts)}")
    v.view_cols = None if observed else cols   # observed: made again, whole, once pinned


@tracing.traced("silver")
def run_silver(v: Vm, refresh: list | None = None, with_gold: bool = True) -> tuple[str, str]:
    """One FlowThrough round a source (lfc_log_silver flowthrough.step, MERGE on the warehouse, up to its newest
    event); refresh: those tables built again from their snapshot (a checkpoint's, once there is one) and the log;
    then the run's views, and gold's refresh started in the background (with_gold; gold() checks it later):
    (COMPLETED or FAILED, the error). The last round's gold check is settled first: silver changes under it."""
    settle(v)
    t0 = time.time()
    v.observed, v.left_out = set(), set()   # --observe: the tables observed this round, the keyless ones left out
    try:
        own_logs(v)   # a placement's own bronze, before the round's copy into it
        tos = {db.i: upto(v, db.i) for db in v.dbs}   # first: a moved log holds every event up to them
        todo = {}   # SILVER=pipeline: {(source, shard): (pipeline id, tables to fully refresh)}
        feed_moved(v, tos)
        for db in v.dbs:
            every, to, first = with_fk_actions(v, db.i, sources(v, db.i)), tos[db.i], db.i not in v.last_to

            def part(k, names, db=db, every=every, to=to, first=first):   # a shard's step (one, without SPLIT)
                sch, srcs = silver_of(v, db.i, names[0]), {t: every[t] for t in names}
                if first:
                    v.wh.sql(f"CREATE SCHEMA IF NOT EXISTS {sch} COMMENT 'Silver of source {db.i}"
                             f"{'' if len(silver_parts(v)) == 1 else f', shard {k}'} (lfc_log_silver; "
                             f"zerobus_debezium.vm run {v.n.epoch})'")
                ran = flowthrough.step(v.wh, sch, srcs, to, policy(v, srcs), extra=v.extra[db.i],
                                       observe_rounds=v.s.observe)
                if "observing" in ran:   # decided a schema: another (pinned, or keyless only) takes its route
                    v.observed |= set(srcs)
                    v.left_out |= set(ran["left_out"])
                mine = [] if "observing" in ran else [t for t in refresh or [] if t in srcs]   # views: none built
                if mine:
                    prev = flowthrough.load(v.wh, sch)
                    keyed = {t: silver.keyed(srcs[t]) for t in mine}   # a keyless one by its whole row (--before)
                    silver.build(v.wh, {t: silver.Table(x, "merge", **flowthrough.snapshot_of(prev, t, v.extra[db.i]))
                                        for t, x in keyed.items() if x.keys and   # an AUTO CDC one: its pipeline's
                                        (not piped(v, t) or getattr(x, "whole_row", False))}, sch, to)
                if ran["auto_cdc"] or key_of(v, db.i, k) in v.pipes:   # its pipeline on the lists now, what it refreshes
                    key = key_of(v, db.i, k)
                    todo[key] = silver_pipeline.keep(v, key, sch.replace("`", "").split(".", 1)[1], ran["auto_cdc"],
                                                     mine)
                return ran
            v.ran = shards(v, part)
            v.last_to[db.i] = to
        if todo:
            st, err = silver_pipeline.run(v, todo, v.s.silver_wait)
            if st != "COMPLETED":
                return st, err
        union_views(v)
    except (RuntimeError, OSError, ValueError) as x:
        return "FAILED", str(x)[:400]
    v.update_s = int(time.time() - t0)
    if v.s.dashboard:   # after the round's timing; a schema whose deploy failed is tried again next round
        had = v.dashboards
        try:   # never fails the round
            v.dashboards = dashboard.each(v.api, v.wh.id, v.s.catalog, silver_schemas(v), v.log_table, have=had)
        except Exception as x:  # noqa: BLE001
            v.log(f"dashboard skipped: {type(x).__name__}: {str(x)[:300]}")
        for sch in set(v.dashboards) - set(had):
            v.link(f"dashboard {v.s.catalog}.{sch}", v.dashboards[sch])
    if v.gold and with_gold and not v.left_out:   # observed: a keyless table has no silver to read yet
        def refresh_gold(rname):   # a trace of its own: it can outlast its round's
            with tracing.root("gold-refresh", session=[rname]):
                t = time.time()
                v.wh.sql(v.gold_sql, catalog=v.s.catalog, schema=v.n.schema)
                return time.time() - t
        v.pending = {"future": v.bg.submit(refresh_gold, getattr(v, "rname", "")),
                     "silver_s": v.update_s}
    return "COMPLETED", ""


# --- the checks ------------------------------------------------------------------------------------------------------
def rows_src(v: Vm, t: str) -> list[str]:
    return sorted_lines("\n".join(v.src(v.msql("select", t, "--side", "source", schema=v.file(f"schema-{v.i}.yaml")))
                                  .splitlines()[1:]))


def rows_dbx(v: Vm, t: str, frm: str | None = None, where: str = "") -> list[str]:
    w = f"_source = '{v.destp[v.i]}'" + (f" AND {where}" if where else "")
    return sorted_lines(v.qtsv(v.msql("select", t, "--side", "databricks", "--prefix", v.T, "--from", frm or t,
                                      "--where", w, schema=v.file(f"schema-{v.i}.yaml"))))


def differ(a: list, b: list) -> str:
    sa, sb = set(a), set(b)
    return (", ".join(f"< {x}" for x in a if x not in sb) + ", " + ", ".join(f"> {x}" for x in b if x not in sa))\
        .replace("\t", ",")[:300]


@tracing.traced(lambda v, name, *a: f"check {name}")
def each(v: Vm, name: str, what: str, fn, *args) -> None:
    """The comparison on every source; one claim: PASS when every source's rows equal (a query that fails: FAIL)."""
    got = []
    for db in v.dbs:
        v.use(db.i)
        try:
            ok, r = fn(v, *args)
        except (RuntimeError, OSError) as x:
            ok, r = False, f"the check's query failed: {str(x)[:300]}"
        if not ok:
            v.use(1)
            v.claim(name, False, f"{db.database}: {r}")
            return
        got.append(f"{db.database} {r}")
    v.use(1)
    v.claim(name, True, f"{what}: {', '.join(got)}")


def cmp_rows(v: Vm, t: str, frm: str | None = None, where: str = "") -> tuple[bool, str]:
    a, b = rows_src(v, t), rows_dbx(v, t, frm, where)
    return (True, f"{len(a)} rows") if a == b else (False, differ(a, b))


def same(v: Vm, t: str, rnd) -> None:
    if t in getattr(v, "left_out", ()):   # --observe: keyless, built when the plan is pinned
        v.observe(f"silver-{t}-{rnd}", "observing: a keyless table has no silver until the plan is pinned")
        return
    if t in getattr(v, "appended", ()):   # --plan's append: the rows as inserted, which an update or delete since leaves behind
        for db in v.dbs:
            v.use(db.i)
            ok, r = cmp_rows(v, t)
            v.observe(f"silver-{t}-{rnd}", f"{db.database}: appended ({'equals the source' if ok else 'differs'}): "
                                           f"{r}")
        v.use(1)
        return
    each(v, f"silver-{t}-{rnd}", f"silver {t} equals the source", cmp_rows, t)


def same_hist(v: Vm, t: str, rnd) -> None:
    if t in hist_tables(v):
        each(v, f"history-current-{t}-{rnd}", f"the current versions in {t}{v.hs} equal the source", cmp_rows, t,
             f"{t}{v.hs}", "__END_AT IS NULL")


@tracing.traced(lambda v, rnd, **k: f"gold-source-{rnd}")
def gold(v: Vm, rnd, observe: bool = False) -> None:
    """Gold's check for round rnd: the gold query on each source now; the MV is compared once its refresh (started by
    run_silver) ends, at the next settle(), so the refresh runs while the checks and the next round's changes do.
    observe: its refresh's incrementalization recorded too."""
    if not v.gold:
        return
    if getattr(v, "left_out", None):   # --observe: no refresh this round (run_silver)
        v.observe(f"gold-{rnd}", f"observing: {', '.join(sorted(v.left_out))} (keyless) have no silver until the "
                                 "plan is pinned, so gold waits for it")
        return
    a = []
    for db in v.dbs:
        v.use(db.i)
        lines = v.src(v.gold_q + ";", srcq=True).splitlines()[1:]
        a += [x if v.s.nsrc == 1 else f"{v.destp[db.i]}\t{x}" for x in lines]
    v.use(1)
    v.pending = {**(v.pending or {}), "rnd": rnd, "want": sorted_lines(by_value("\n".join(a))), "observe": observe}
    if "future" not in v.pending:   # no refresh running (silver failed): the MV as it is
        settle(v)


@tracing.traced("gold-check")
def settle(v: Vm) -> None:
    """The pending gold check: its refresh waited for, then the MV against the source's rows read by gold(); the
    round's times recorded (timing-<rnd>: silver, the refresh, and how long the run waited for it)."""
    p, v.pending = v.pending, None
    if not p:
        return
    t0, refresh_s, err = time.time(), None, ""
    if "future" in p:
        try:
            refresh_s = p["future"].result()
        except Exception as x:  # noqa: BLE001 -- the gold claim says what failed
            err = str(x)[:300]
    waited = time.time() - t0
    if "rnd" not in p:   # a refresh no check reads (a round cut short): waited for, so silver isn't changed under it
        return
    rnd = p["rnd"]
    if err:
        v.claim(f"gold-{rnd}", False, f"{v.gold} refresh failed: {err}")
        return
    try:
        b = sorted_lines(by_value(v.qtsv(f"SELECT * FROM {v.T}.{v.gold}")))
    except (RuntimeError, OSError) as x:
        v.claim(f"gold-{rnd}", False, f"{v.gold} not read: {str(x)[:300]}")
        return
    a = p["want"]
    v.claim(f"gold-{rnd}", a == b, f"{v.gold} equals the query on the source(s): {len(a)} rows" if a == b else
            f"source vs gold: {differ(a, b)}")
    if p.get("observe"):
        try:
            r = " ".join(map(str, v.q(REFRESH_SQL.format(gold=f"{v.T}.{v.gold}"))[0]))
        except (RuntimeError, OSError, IndexError) as x:
            r = str(x)[:200]
        v.observe(f"gold-refresh-{rnd}", f"update {rnd}: {r}")
    if refresh_s is not None:
        v.observe(f"timing-{rnd}", f"silver {p.get('silver_s', '?')}s, gold refresh {refresh_s:.0f}s in the "
                                   f"background, waited {waited:.0f}s for it")


@tracing.traced()
def feeds(v: Vm) -> None:
    """Each source's own history: CockroachDB's changefeed from T with each row's commit time (`updated`), for
    FEED_SECONDS; PostgreSQL's audit table (zerobus_debezium.audit's triggers) in the changefeed's form, as the shell
    reads it: table, key, \\x hex of {"after": row, "updated": its order}; SQL Server's the same as JSON text."""
    for db in v.dbs:
        if v.s.engine == "sqlserver":   # as JSON text, NVARCHAR(4000): sqlcmd shows 256 characters of a MAX value
            v.write(f"feed-{db.i}.tsv", v.r.sql(
                "SELECT tbl, '', CAST(CONCAT('{\"after\":', COALESCE(row_data, 'null'), ',\"updated\":\"', seq, "
                "'\"}') AS NVARCHAR(4000)) FROM dbo.audit ORDER BY seq;\n", db.database, db.schema))
            continue
        if v.s.engine in ("informix", "oracle", "db2"):   # lfc_audit, as JSON text, on its thread too
            v.write(f"feed-{db.i}.tsv", v.r.sql(   # (Oracle: SQL*Plus takes a statement a line, so it ends one)
                "SELECT tbl, '', '{\"after\":' || NVL(row_data, 'null') || ',\"updated\":\"' || seq || '\"}' FROM "
                "lfc_audit ORDER BY seq;" + ("\n" if v.s.engine == "oracle" else ""), db.database, db.schema))
            continue
        if v.s.engine == "mysql":   # the audit table as JSON text, raw: -B would double a backslash
            v.write(f"feed-{db.i}.tsv", v.r.vm(   # (JSON's \\"); JSON text holds no tab or newline. v.r: a thread
                "set -o pipefail; " + v.r.client(db.database).replace(" -B ", " -B -r ", 1),
                "SELECT tbl, '', CONCAT('{\"after\":', COALESCE(row_data, 'null'), ',\"updated\":\"', seq, '\"}') "
                "FROM audit ORDER BY seq;"))
            continue
        if v.s.engine != "cockroachdb":   # on a thread of its own: v.r.sql, the current source (v.use) left alone
            v.write(f"feed-{db.i}.tsv", v.r.sql(
                "SELECT tbl, '', '\\x' || encode(convert_to(jsonb_build_object('after', row_data, 'updated', "
                f"seq::TEXT)::TEXT, 'UTF8'), 'hex') FROM {db.schema}.audit ORDER BY seq;", db.database, db.schema))
            continue
        tables = ", ".join(f'{db.database}."{t}"' for t in v.tables)
        out = v.go(f"timeout {v.s.feed_seconds} {v.P} exec -i {v.n.source} cockroach sql --insecure --format=tsv "
                   f"2>/dev/null; true", f"EXPERIMENTAL CHANGEFEED FOR {tables} WITH updated, cursor = '{db.t_hlc}';\n")
        v.write(f"feed-{db.i}.tsv", out)


def cmp_hist(v: Vm, t: str, ht: str) -> tuple[bool, str]:
    if v.s.engine == "cockroachdb":
        sel = v.msql("select", t, "--side", "source", schema=v.file(f"schema-{v.i}.yaml"))
        v.write(f"snap-{v.i}-{t}.tsv", v.src(sel.replace(" ORDER BY ", f" AS OF SYSTEM TIME '{v.db.t_hlc}' ORDER BY ", 1)))
    else:   # read at T (make_source)
        v.write(f"snap-{v.i}-{t}.tsv", v.read(f"snapT-{v.i}-{t}.tsv"))
    v.write(f"hist-{v.i}-{ht}.tsv", v.qtsv(v.msql("select", t, "--side", "databricks", "--prefix", v.T, "--from", ht,
                                                  "--where", f"_source = '{v.destp[v.i]}'", "--order", "__START_AT",
                                                  schema=v.file(f"schema-{v.i}.yaml"))))
    p = v.py(os.path.basename(v.check), v.file(f"schema-{v.i}.tsv"), t, v.file(f"snap-{v.i}-{t}.tsv"),
             v.file(f"feed-{v.i}.tsv"), v.file(f"hist-{v.i}-{ht}.tsv"), check=False)
    return p.returncode == 0, (p.stdout + p.stderr).strip()


# a replay snapshot (read after T) holds a key changed since T at its later value; without before images (--no-before)
# that key's version at T is in neither the read nor the log, so its history starts later
REPLAY_HISTORY = ("a replay snapshot without before images: a key changed between T and the read has no version at T "
                  "in history (the read holds its later value), a known limit")


def history(v: Vm, t: str) -> None:
    if t not in hist_tables(v):
        return
    name, what = f"history-{t}{v.hs}", "every version equals the source's changefeed (expected, in silver, keys that differ)"
    if v.s.snap not in settings.REPLAY_SNAPS or v.s.before:   # with before images each key's version at T is the row
        # before its first change (MERGE's history; AUTO CDC's from the read as of T, lfc_log_silver silver.at_snapshot)
        each(v, name, what, cmp_hist, t, f"{t}{v.hs}")   # its first change after T (lfc_log_silver history)
        return
    for db in v.dbs:   # observed, not claimed: the versions at T can differ by the limit; history-current-* is claimed
        v.use(db.i)
        try:
            ok, r = cmp_hist(v, t, f"{t}{v.hs}")
        except (RuntimeError, OSError) as x:
            ok, r = False, f"the check's query failed: {str(x)[:300]}"
        v.observe(name, f"{db.database}: {'equal' if ok else 'differs'} ({REPLAY_HISTORY}): {r}")
    v.use(1)


def drift_rows(v: Vm, t: str, i: int) -> list[str]:
    try:
        return [r[0] for r in v.q(f"SELECT CONCAT(kind, ':', col) FROM {silver_of(v, i, t)}.schema_drift WHERE tbl = '{t}' "
                                  f"AND _source = '{v.destp[i]}' ORDER BY 1")]
    except (RuntimeError, OSError):
        return []


@tracing.traced(lambda v, n, *a: f"evolve-{n}")
def evolve(v: Vm, n: int, tbl: str, i: int, kinds: list) -> None:
    """Schema evolution: silver flows on with the old schema and records the drift; every source's schema again and
    their union (the changed tables get _schema/tables/<table>.yaml); the next round rebuilds only the tables whose
    columns changed (lfc_log_silver's schema change: from the snapshot and the log, their history too)."""
    st, err = run_silver(v, with_gold=False)   # rebuilt below: gold is refreshed and checked after that
    v.claim(f"drift-flows-on-{n}", st == "COMPLETED", f"silver keeps flowing on the old schema after the source's "
                                                      f"change: round {st}" if st == "COMPLETED" else
            f"round with the old schema: {st} {err[:200]}")
    d = drift_rows(v, tbl, i)
    miss = [k for k in kinds if k not in d]
    v.claim(f"drift-recorded-{n}", not miss, f"schema_drift has, for {tbl} from {v.destp[i]}: {' '.join(d)}"
            if not miss else f"missing from schema_drift for {tbl} from {v.destp[i]}: {' '.join(miss)} (has: "
                             f"{' '.join(d) or 'nothing'})")
    try:
        fetch_schemas(v, evolve=True)
    except (RuntimeError, OSError) as x:
        v.claim(f"evolve-{n}", False, f"the schemas didn't come through again: {str(x)[:300]}")
        return
    changed = v.read("changed.txt").split()
    now = ", ".join(f"{c} {ty}" for t, _, c, ty, _ in (x.split("\t") for x in v.read("schema.tsv").splitlines())
                    if t == tbl)
    v.claim(f"evolve-{n}", tbl in changed, f"schema-union.py over the {v.s.nsrc} source(s): only {' '.join(changed)} "
                                           f"changed, written to _schema/tables/; {tbl} now: {now}" if tbl in changed
            else f"the union didn't change {tbl} (changed: {' '.join(changed) or 'none'})")
    trace(v, f"{n - 2}-round-{n}")
    st, err = run_silver(v)
    if st != "COMPLETED":
        v.claim(f"silver-full-refresh-{n}", False, f"rebuild of {' '.join(changed)} on the new schema: {st} "
                                                   f"{err[:300]}")


def silver_rounds(v: Vm) -> None:
    """Silver's first run, then rounds 2 to 5 with their checks, a trace each (--trace)."""
    steps = [("round-1", silver_round1), ("round-2", silver_round2)]
    if v.s.phase >= 3:   # --phase 2: silver and round 2, no gold
        steps += [("round-3", silver_round3)] + ([("move", move)] if v.s.move else [])
        steps += [("round-4", round4), ("round-5", round5),
                  ("checkpoint-6", lambda v: getattr(v, "round5_done", False) and checkpoint(v))] \
            if v.s.rounds == "5" else []
    for name, fn in steps:
        with round_trace(v, name):
            fn(v)
            if name in HOOKED:
                hook(v, int(name[-1]))
    with round_trace(v, "end"):
        settle(v)   # the last gold check


HOOKED = ("round-1", "round-2", "round-3")   # the rounds a --round-hook follows


def hook(v: Vm, n: int) -> None:
    """main's round_hook after round n's checks, while the source and Debezium still run: another reader of the same
    log and Volume (lfc-fanin's fanin_test.py runs its bundle there), called with (round, catalog, run schema). What
    it returns, or raises, is recorded (round-hook-<n>), not a claim of this test."""
    fn = getattr(v, "round_hook", None)
    if not fn:
        return
    try:
        got = f"returned {fn(n, v.s.catalog, v.n.schema)!r}"
    except Exception as x:  # noqa: BLE001 -- the hook's failure is its own; the run goes on
        got = f"raised {type(x).__name__}: {x}"
    v.observe(f"round-hook-{n}", f"{getattr(fn, '__name__', 'round_hook')} {got[:300]}")


def round_trace(v: Vm, name: str):
    """A trace of its own for one round (--trace): session [engine, run-<epoch>, name]."""
    v.rname = name
    return tracing.root(name, session=[name], engine=v.s.engine, run=v.n.epoch)


def silver_round1(v: Vm) -> None:
    t0 = time.time()
    st, err = run_silver(v)
    v.u1_s = int(time.time() - t0)
    if st != "COMPLETED":
        v.claim("silver-update-1", False, f"merge job: {st} {err[:300]}")
    for t in v.tables:
        same(v, t, 1)
    gold(v, 1, observe=True)


def silver_round2(v: Vm) -> None:
    """Two updates of one key, a delete and reinsert of one key, a reinsert of a key deleted in round 1."""
    round_(v, 2)
    changes_claim(v, 2, expect(v, "2before"), "2before", "round 2's changes in the log (within {s}s): {e}")
    t0 = time.time()
    st, _ = run_silver(v)
    v.u2_s = int(time.time() - t0)
    if st != "COMPLETED":
        v.claim("silver-update-2", False, f"merge job: {st}")
    for t in v.tables:
        same(v, t, 2)
    gold(v, 2, observe=True)


def silver_round3(v: Vm) -> None:
    """Retries: changes, every producer killed (SIGKILL, no offset flush) and started again, one more change."""
    s = v.s
    n0 = int(v.one(f"SELECT COUNT(*) FROM {v.LOGQ}") or 0)
    round_(v, 3)
    r = expect(v, "3before")
    if not r.startswith("ok"):
        v.claim("changes-3", False, f"fewer events than expected before the restart: {r}")
    prod = " ".join(v.producers)
    try:
        v.go(f"{v.P} kill {prod} >/dev/null && {v.P} start {prod} >/dev/null")
    except (RuntimeError, OSError) as x:
        v.claim("retry-restart", False, f"producer restart failed: {str(x)[:200]}")
    round_(v, 3, "after")   # at once: the feed resumes from its offset, so the change comes once it polls
    n3 = sum(manifest(v, p, i)["events"] for i in range(1, s.nsrc + 1) for p in ("3before", "3after"))
    ok = probes(v, "3after")   # the replay comes before it, in order
    rb = v.q(f"SELECT COUNT(*) - {n0}, COUNT(*) - COUNT(DISTINCT idempotency_key), (SELECT COUNT(*) FROM "
             f"(SELECT 1 FROM "
             f"{v.LOGQ} GROUP BY destination, TO_JSON(key), TO_JSON(value:after), operation HAVING COUNT(*) > 1)) "
             f"FROM {v.LOGQ}")
    v.observe("retry-bronze", f"after the kill and restart, rows added since round 3 began ({n3} changes), rows "
                              f"sharing an idempotency key, change contents seen more than once: "
                              f"{' '.join(map(str, rb[0]))}")
    v.claim("retry-stream-resumes", ok, "a change after the restart reached bronze from every source" if ok else
            "no event for the change after the restart from some source")
    changes_claim(v, 3, expect(v, "3after"), "3after",
                  "round 3's changes, before and after the restart, in the log: {e}")
    fed = v.bg2.submit(tracing.child(feeds), v)   # the sources' changefeeds (FEED_SECONDS on the VM) while silver runs
    st, _ = run_silver(v)
    if st != "COMPLETED":
        v.claim("silver-update-3", False, f"merge job: {st}")
    for t in v.tables:
        same(v, t, 3)
    gold(v, 3)
    fed.result()
    for t in v.tables:
        history(v, t)
        same_hist(v, t, 3)


@tracing.traced()
def move(v: Vm) -> None:
    """A table moved out of the shared log while the others stay: its events, from the log's beginning, into
    cdc_log_<table> (one statement), which its change source reads from then on (the next events copied there each
    round, feed_moved); its silver rebuilt from it, that table only."""
    mv = v.s.move_table or v.nodedup
    fq = f"{v.T}.cdc_log_{mv}"
    try:
        v.moved[mv] = own_log(v, mv)
    except (RuntimeError, OSError) as x:
        v.claim(f"move-{mv}", False, f"the table's own log not made: {str(x)[:200]}")
        return
    st, err = run_silver(v, [mv])
    a = v.one(f"SELECT COUNT(*) FROM {v.LOGQ} WHERE substring_index(destination, '.', -1) = '{mv}'")
    try:
        b = v.one(f"SELECT COUNT(*) FROM {fq}")
    except (RuntimeError, OSError) as x:
        b = str(x)[:100]
    v.claim(f"move-{mv}", st == "COMPLETED" and a == b,
            f"{mv} moved to its own bronze, cdc_log_{mv} (from the log's beginning: {b} of {a} events), and silver "
            f"rebuilt from it, that table only" if st == "COMPLETED" and a == b
            else f"round {st}; events in cdc_log {a}, in cdc_log_{mv} {b}; {err[:200]}")
    v.link(f"moved table's bronze cdc_log_{mv}", f"{v.api.host}/explore/data/{v.s.catalog}/{v.n.schema}/cdc_log_{mv}")
    for t in v.tables:
        same(v, t, "move")
    same_hist(v, mv, "move")
    gold(v, "move")


@tracing.traced()
def checkpoint(v: Vm) -> None:
    """Round 5's end: every keyed table (a keyless one too with --before: keyed by its whole row) checkpointed at its last round's position (lfc_log_silver flowthrough.checkpoint:
    a DEEP CLONE of each silver table, from silver, never the source) and the log trimmed up to it; one more change
    (round 6); the checks; then every table built again from its checkpoint and the log after it."""
    if v.s.silver == "pipeline":
        v.observe("checkpoint-5", "not taken: AUTO CDC tables keep their own state in their pipeline "
                                  "(lfc_log_silver checkpoints the tables it MERGEs)")
        return
    settle(v)   # round 5's gold first: a view or shared table reads the log, which the trim cuts
    srcs1 = sources(v, 1)   # the tables flowthrough.checkpoint takes: a key, or keyed by the whole row; MERGEd
    keyed = [t for t in v.tables if (t in v.keyed or silver.keyed(srcs1[t]).keys) and not piped(v, t)]
    if len(keyed) < len([t for t in v.tables if t in v.keyed]):
        v.observe("checkpoint-auto-cdc", "not taken of the AUTO CDC tables (their pipeline keeps their state): "
                                         + " ".join(t for t in v.tables if piped(v, t)))
    left, made, trimmed = 0, 0, 0
    try:
        for db in v.dbs:
            srcs, to = sources(v, db.i), v.last_to[db.i]

            def part(k, names, db=db, srcs=srcs, to=to):   # a shard's tables, from its own schema
                sch, mine = silver_of(v, db.i, names[0]), [t for t in keyed if t in names]
                return flowthrough.checkpoint(v.wh, sch, {t: srcs[t] for t in names}, to, sch, mine, trim=True,
                                              extra=v.extra[db.i]) if mine else {"tables": 0, "trimmed": 0}
            for got in shards(v, part, together=False):   # each trims the one cdc_log: no two DELETEs at once
                made, trimmed = made + got["tables"], trimmed + got["trimmed"]
            for t in keyed:
                left += int(v.one(f"SELECT COUNT(*) FROM {srcs[t].fq} WHERE destination = '{srcs[t].destination}' AND "
                                  f"operation <> 'resolved' AND {v.seqx} <= {lit(v, to.value)}") or 0)
    except (RuntimeError, OSError, ValueError) as x:
        v.claim("checkpoint-5", False, f"the checkpoint failed: {str(x)[:300]}")
        return
    want = len(keyed) * v.s.nsrc
    v.claim("checkpoint-5", made == want and left == 0 and trimmed > 0,
            f"{made} table(s) checkpointed from silver (DEEP CLONE into <table>__ck, no source read), the log trimmed "
            f"up to each checkpoint: {trimmed} events deleted, {left} left at or before it")
    round_(v, 6)
    ok = probes(v, "6before")
    v.claim("changes-6", ok, "the change after the checkpoint reached bronze from every source" if ok else
            "no event for the change after the checkpoint from some source")
    st, err = run_silver(v)
    if st != "COMPLETED":
        v.claim("silver-update-6", False, f"round after the checkpoint: {st} {err[:300]}")
    for t in v.tables:
        same(v, t, 6)
        same_hist(v, t, 6)
    gold(v, 6)
    st, err = run_silver(v, keyed)
    v.claim("silver-full-refresh-checkpoint", st == "COMPLETED",
            f"{' '.join(keyed)} built again from the checkpoint and the log after it (the log before it is gone)"
            if st == "COMPLETED" else f"{st} {err[:300]}")
    for t in v.tables:
        same(v, t, "refresh")
    gold(v, "refresh")


def audit_redo(v: Vm, t: str) -> None:
    """MySQL's audit triggers name each column: after a schema change, t's are made again from its columns now (a
    trigger naming a dropped column fails every change to the table)."""
    if v.s.engine != "mysql":
        return
    try:
        out = v.src(f"SELECT column_name, IF(column_type = 'tinyint(1)', 'boolean', data_type) FROM "
                    f"information_schema.columns WHERE table_schema = '{v.db.schema}' AND table_name = '{t}' "
                    "ORDER BY ordinal_position;")
        cols = [{"name": c, "type": ty} for c, ty in (x.split("\t") for x in out.splitlines()[1:] if x.strip())]
        v.src(audit.triggers("mysql", [{"name": t, "columns": cols}], only=t, replace=True))
    except (RuntimeError, OSError, ValueError) as x:
        v.observe(f"audit-triggers-{t}", f"the audit triggers of {t} couldn't be made again: {str(x)[:200]}")


def alter(v: Vm, n: int, part: str, man: str | None = None) -> str:
    args = ["alter", str(n), "--part", part, "--state", v.file(f"state-{v.i}.tsv")]
    args += ["--manifest", v.file(man)] if man else []
    args += ["--gold", v.gold_file] if n == 5 and v.gold_file else []
    return v.msql(*args)


@tracing.traced()
def round4(v: Vm) -> None:
    """Schema drift on one host: a column added on source 1 only, with a default, then a change that sets it."""
    v.use(1)
    try:
        v.src(alter(v, 4, "ddl", "a4.json"))
    except (RuntimeError, OSError) as x:
        v.observe("schema-add-ddl", f"the ALTER failed on CockroachDB: {str(x)[:200]}")
    with open(v.file("a4.json")) as f:
        a4 = json.load(f)
    t, c, d = a4["table"], a4["column"], a4["default"]
    pre = v.destp[1]
    audit_redo(v, t)
    try:
        v.src(alter(v, 4, "after"))
    except (RuntimeError, OSError) as x:
        v.claim("schema-new-column-bronze", False, f"the change after the ALTER failed: {str(x)[:300]}")
        return
    ok = probe(v, f"({a4['probe']}) AND destination LIKE '{pre}.%'")
    r = " ".join(map(str, v.q(f"SELECT COUNT(*), COUNT_IF(value:after:{c}::STRING = '{d}') FROM {v.LOGQ} WHERE "
                              f"destination = '{pre}.{t}' AND value:after:{c} IS NOT NULL")[0]))
    v.claim("schema-new-column-bronze", ok, f"the added column reaches bronze with no Databricks DDL ({pre}.{t} events "
                                            f"with {c}, with {c} = {d} from a backfill): {r}" if ok else
            f"no event with {c} = {a4['value']}: {r}")
    v.observe("schema-backfill-events", f"{t} events by operation since the ALTER: " + " ".join(
        f"{o}={k}" for o, k in v.q(f"SELECT operation, COUNT(*) FROM {v.LOGQ} WHERE destination = '{pre}.{t}' AND "
                                   f"value:after:{c} IS NOT NULL GROUP BY 1")))
    evolve(v, 4, t, 1, [f"new:{c}"])
    if v.s.nsrc > 1:
        v.observe(f"silver-{t}-4-other-source", f"{v.destp[2]}, without the column: {c} in silver is its default for "
                                                f"those rows: " + str(v.one(
                                                    f"SELECT CONCAT_WS(',', COLLECT_SET(CAST({c} AS STRING))) FROM "
                                                    f"{v.T}.{t} WHERE _source = '{v.destp[2]}'")))
    for x in v.tables:
        same(v, x, 4)
        same_hist(v, x, 4)
    gold(v, 4)


@tracing.traced()
def round5(v: Vm) -> None:
    """Schema drift on another host: a dropped column and a retyped one on the last source, then a value only the new
    type holds."""
    i = v.s.nsrc
    v.use(i)
    try:
        v.src(alter(v, 5, "ddl", "a5.json"))
    except (RuntimeError, OSError) as x:
        v.observe("schema-change-ddl", f"the ALTERs failed on CockroachDB: {str(x)[:200]}")
    with open(v.file("a5.json")) as f:
        a5 = json.load(f)
    t, x5, p5 = a5["table"], a5.get("drop") or "", a5["probe"]
    audit_redo(v, t)
    c5 = (a5.get("retype") or {}).get("column") or ""
    try:
        v.src(alter(v, 5, "after"))
    except (RuntimeError, OSError) as x:
        v.claim("drift-recorded-5", False, f"the change after the ALTERs failed: {str(x)[:300]}")
        v.use(1)
        return
    if p5 is not True and p5 != "true":
        probe(v, f"({p5}) AND destination LIKE '{v.destp[i]}.%'")
    if x5:
        v.observe("schema-change-bronze", f"round 5 on {v.destp[i]}.{t}: dropped {x5}, retyped {c5} "
                                          f"{(a5.get('retype') or {}).get('to', '')}; its events by operation and "
                                          f"whether they have {x5}: " + " ".join(f"{o}={k}" for o, k in v.q(
                                              f"SELECT CONCAT(operation, ' {x5}=', value:after:{x5} IS NOT NULL), "
                                              f"COUNT(*) FROM {v.LOGQ} WHERE destination = '{v.destp[i]}.{t}' "
                                              f"GROUP BY 1")))
    # the drift silver should record: the new value doesn't fit the old type; a dropped column without a default
    with open(v.file("schema.yaml")) as f:
        cols = {c["name"]: c for tb in yaml.safe_load(f)["tables"] if tb["name"] == t for c in tb["columns"]}
    kinds = ([f"type:{c5}"] if c5 else []) + ([f"missing:{x5}"] if x5 and cols.get(x5, {}).get("default") in
                                              (None, "") else [])
    evolve(v, 5, t, i, kinds)
    v.use(1)
    for x in v.tables:
        same(v, x, 5)
        same_hist(v, x, 5)
    gold(v, 5)
    v.round5_done = True   # the checkpoint follows only a whole round 5


# --- the run ---------------------------------------------------------------------------------------------------------
def free_port(v: Vm) -> None:
    """The published port: src_port, or the next free one up to 30063 (the shared firewall group's range)."""
    p = v.s.src_port
    while p <= 30063 and v.go(f"ss -ltnH 'sport = :{p}' | grep -c . || true").strip() not in ("", "0"):
        p += 1
    if p > 30063:
        raise Stop(f"no free port from {v.s.src_port} to 30063 on the VM")
    if p != v.s.src_port:
        v.log(f"port {v.s.src_port} is in use (a kept run?): using {p}")
        import dataclasses
        v.s = dataclasses.replace(v.s, src_port=p)
        v.r.s = v.s


@tracing.traced()
def cleanup(v: Vm) -> None:
    if v.s.keep:
        v.log(f"--keep: left {v.s.catalog}.{v.n.schema}, the principal, the VM containers and {v.rd}, to inspect:")
        for x in v.links:
            v.log(x)
        return
    n, P, rd = v.n, v.P, shlex.quote(v.rd)
    left = "?"
    try:
        v.go(f"{P} rm -f --ignore {' '.join(v.producers + getattr(v, 'apps', []))} {n.source} {n.client} >/dev/null 2>&1; "
             f"{P} network rm {n.network} >/dev/null 2>&1; rm -rf -- {rd} 2>/dev/null || sudo -n rm -rf -- {rd}; "
             f"true")   # a producer's data/ is its container user's: sudo where azureuser can't
        mine = "|".join([n.source, n.client, *v.producers, *getattr(v, "apps", [])])   # the client: Db2's and Informix's sq.py
        left = v.go(f"{P} ps -a --format '{{{{.Names}}}}' | grep -c -E '^({mine})$' "
                    f"|| true").strip()
    except (RuntimeError, OSError) as x:
        v.log(f"cleanup on the VM: {x}")
    for what, fn in (("pipelines", lambda: v.s.silver in ("pipeline", "composite") and silver_pipeline.cleanup(v)),
                     ("principal", lambda: v.sp_id and destination.delete_principal(v.api, v.sp_id)),
                     ("query-based pipelines", lambda: [pipeline.delete(v.api, p) for p in v.qbc]),
                     ("snapshot files", lambda: v.exported and store_files(v)),
                     ("connection", lambda: v.conn and uc.delete_connection(v.api, v.conn)),
                     *((f"dashboard {u}", lambda u=u: trash_dashboard(v.api, u)) for u in getattr(v, "dashboards", {}).values()),
                     *((f"schema {x}", lambda x=x: uc.delete_schema(v.api, f"{v.s.catalog}.{x}")) for x in
                       [n.schema, *v.snap_schemas, *silver_schemas(v)])):   # each its own: one missing, the rest go
        try:
            fn()
        except Exception as x:  # noqa: BLE001 -- the rest are still removed
            v.log(f"cleanup {what}: {str(x)[:200]}")
    v.log(f"cleanup: containers left {left}; principal deleted; connection and schema(s) dropped")


def store_files(v: Vm) -> None:
    """--snap object_store's files removed through the external volume, before its schema goes; with no volume over
    them (the run stopped before it), said to be left. A lookup or delete error: the caller logs it, the rest goes on."""
    if has_volume(v):
        v.log(f"cleanup: {v.api.rm_tree(v.vol, keep=True)} snapshot file(s) removed from {snap_location(v)}")
    else:
        v.log(f"cleanup: no volume over {snap_location(v)}: what EXPORT wrote there, if anything, is left")


def report(v: Vm) -> str:
    s = v.s
    lab = LABEL[s.engine]
    feed = ("CockroachDB connector, sinkless changefeed" if s.engine == "cockroachdb" else
            "Informix connector, the CDC API (with the Informix JDBC and change-stream jars)" if s.engine == "informix"
            else "MySQL connector, the binlog (row format, full row images, GTIDs)" if s.engine == "mysql"
            else "SQL Server connector, CDC change tables (SQL Server Agent's capture job)" if s.engine == "sqlserver"
            else "Oracle connector, LogMiner (online catalog), every column logged" if s.engine == "oracle"
            else "Db2 connector, ASN capture (SQL Replication), a schema a source in LFCDB" if s.engine == "db2"
            else "PostgreSQL connector, pgoutput, a YugabyteDB slot a source, every table REPLICA IDENTITY FULL, "
                 f"pg_current_wal_lsn() from schema {engines.YB_SHIM}" if s.engine == "yugabytedb"
            else f"PostgreSQL connector, pgoutput, a slot a source"
                 f"{', every table REPLICA IDENTITY FULL' if s.before else ''}")
    lines = [f"# zerobus_debezium.vm run {v.n.epoch} ({lab})", "",
             f"- Date (UTC): {time.strftime('%Y-%m-%d', time.gmtime())}",
             f"- Source: {lab} {v.version}, image {s.src_image}",
             f"- Sources: {s.nsrc} database(s) on the one host, merged by silver; bronze shared; schema drift: "
             f"{s.on_drift}",
             (f"- Model: {s.app}, installed by itself (mautic-source's setup.py), {len(v.model_tables)} tables, "
              f"{s.app_rounds} rounds of its traffic; plan: {s.plan}" if s.app else
              f"- Model: {s.model} at SF {s.sf}, filled by lfc-source-datagen's fill.py; gold: {v.gold or 'none'}"),
             f"- Debezium: {s.dbz_image}, {feed}"
             + (f"; {s.dbz_shards} servers a source (the tables of crc32(name) % {s.dbz_shards})"
                if s.dbz_shards > 1 else ""),
             "- Silver: lfc_log_silver FlowThrough rounds, "
             + ("AUTO CDC in a serverless pipeline a schema (SCD type 1 and 2), drift recorded on the SQL warehouse"
                if s.silver == "pipeline" else
                f"by placement {os.path.basename(s.placement or '')}: AUTO CDC in a pipeline a schema for its pipeline "
                f"groups ({' '.join(t for t in v.tables if piped(v, t)) or 'none'}), MERGE on the SQL warehouse for "
                "the rest, own bronze cdc_log_<table> for its own groups" if s.silver == "composite" else
                "MERGE on the SQL warehouse") + " (a schema a source"
             + (f", split over {s.pipes} by crc32(name) % {s.pipes}, each its own step at once" if s.split else "")
             + ", views with _source in the run's schema)" + (
                 "; none (--phase 1: bronze only)" if s.phase == 1 else
                 "; no changes (--rounds 0): every table at T, then a round with nothing new" if s.rounds == "0" else
                 "; rounds 1 and 2 (--phase 2: no gold)" if s.phase == 2 else
                 "; round 5 ends with a checkpoint and a trim of the log" if s.rounds == "5" and
                 s.silver != "pipeline" else
                 f"; {s.rounds} rounds"),
             "", f"Created in Databricks ({'kept, --keep' if s.keep else 'removed at the end of the run'}):",
             *v.links, "", "| Claim | Result | Observation |", "|---|---|---|", *v.results]
    return "\n".join(lines) + "\n"


def run(v: Vm) -> None:
    """The run's parts its settings take (modes.steps: --rounds 0, --phase 1 and 2 leave some out)."""
    do = modes.steps(v.s)
    with round_trace(v, "setup"):
        v.go(f"{v.P} info >/dev/null 2>&1 || command -v podman >/dev/null")
        free_port(v)
        make_source(v)
        detect_fk_mode(v)
        if do["snapshot"]:
            export_snapshot(v)
        client = make_destination(v)
        start_producers(v, client)
        outputs.diagram(v)   # what the run made: the source, its capture, the producer, Zerobus and bronze
        if do["snapshot"] and exports_later(v):
            export_csv(v)
        if do["round1"]:
            round1(v)
        if do["snapshot"]:
            snapshot_phase(v)
            v.extra = {db.i: snapshots(v, db.i) for db in v.dbs}
            app.make_plan(v)   # --plan: what each table gets in silver
            if do["gold"]:
                prepare_gold(v)
            trace(v, "1-at-T")
    if do["rounds"]:
        silver_rounds(v)
    if do["app"]:
        with round_trace(v, "app"):
            app.rounds(v, run_silver, hook)
    if do["scale"]:
        with round_trace(v, "scale"):
            modes.scale(v, run_silver, schema_tables(v))
    if do["producers"]:
        with round_trace(v, "producers"):
            if not do["scale"]:
                time.sleep(60)   # --rounds 0 --phase 1: the producers only, a minute after they start
            modes.producers(v)


def exports_later(v: Vm) -> bool:
    """The snapshot comes once Debezium streams (export.py's), not before the producers."""
    return v.s.engine in EXPORT_PY and v.s.snap == "files"


def stopped(signum, frame):
    """SIGTERM or SIGHUP as Ctrl-C: the run's report and cleanup still run (main's finally)."""
    raise KeyboardInterrupt(signal.Signals(signum).name)


def leftovers(v: Vm) -> None:
    """A run's names by its epoch (--cleanup), for cleanup: its producers on the VM, its principal, its connection,
    its query-based snapshot pipelines, its schemas and their dashboards, and --snap object_store's files (cleanup drops what isn't there quietly)."""
    n = v.n
    got = v.go(f"{v.P} ps -a --format '{{{{.Names}}}}' | grep -E '^{n.prefix}-debezium[0-9]*-{n.epoch}(-s[0-9]+)?$' "
               f"|| true")
    v.producers = got.split()
    v.sp_id = destination.find_principal(v.api, n.principal)
    v.conn = n.connection
    v.snap_schemas = [n.snapshot_schema(i) for i in range(1, v.s.nsrc + 1)]
    v.exported = bool(object_store(v))   # it may have (--cleanup takes the run's own --snap flags)
    v.qbc = [p for i in range(1, v.s.nsrc + 1) for p in pipeline.find(v.api, n.snapshot_pipeline(i))] \
        if v.s.snap == "qbc" else []
    try:   # --dashboard's on its silver schemas, with the flag given again or not
        mine = set(silver_schemas(v))
        v.dashboards = {s: d for s, d in dashboard.deployed(v.api, v.s.catalog, v.me).items() if s in mine}
    except Exception as x:  # noqa: BLE001 -- the rest is still cleaned up
        print(f"cleanup: the run's dashboards weren't looked up: {str(x)[:200]}", file=sys.stderr)


def main(argv: list[str] | None = None, round_hook=None) -> int:
    """round_hook: a function (round, catalog, run schema) called after rounds 1 to 3 (hook)."""
    argv = list(sys.argv[1:] if argv is None else argv)
    epoch = None
    if "--cleanup" in argv:   # --cleanup <epoch>: remove what that run left (a run stopped without its cleanup)
        k = argv.index("--cleanup")
        epoch = int(argv[k + 1])
        del argv[k:k + 2]
    s = settings.parse(argv)
    why = refuse(s)
    if why:
        print(why, file=sys.stderr)
        return 2
    if not s.profile:
        print("vm: --profile (the workspace's Databricks CLI profile)", file=sys.stderr)
        return 2
    api = Rest.connect(s.profile)
    try:
        catalog = target_catalog(api, s.catalog or None)
    except ValueError as x:
        print(f"vm: {x}", file=sys.stderr)
        return 2
    me = api.me()["userName"]
    import dataclasses
    s = dataclasses.replace(s, catalog=catalog, prefix=s.prefix or names.prefix_of(me), keep=s.keep and epoch is None)
    wh = Warehouse(s.warehouse, api) if s.warehouse else Warehouse.pick(api)
    n = names.of(s.prefix, s.engine, s.model, epoch or int(time.time()))
    work = tempfile.mkdtemp(prefix="dbz-vm-")
    os.chmod(work, 0o700)
    v = Vm(s, n, source.vm_run(s), api, wh, work, me)
    try:
        v.round_hook = round_hook or modes.hook_of(s.round_hook)
    except (ImportError, ValueError) as x:
        print(f"--round-hook {s.round_hook}: {x}", file=sys.stderr)
        return 2
    if epoch:
        leftovers(v)
        cleanup(v)
        return 0
    v.check = os.path.join(SCRIPTS, "scd2-history-check.py")
    v.log(f"run {n.epoch}: schema {s.catalog}.{n.schema}, VM containers {n.source} and {n.producer(1)}; "
          f"{s.nsrc} source database(s), bronze shared, silver lfc_log_silver, drift {s.on_drift} "
          f"(stopped early: --cleanup {n.epoch} removes what it left)")
    for sig in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, stopped)
    if s.trace:   # every step and statement a span, kept in the experiment after the cleanup
        exp = tracing.start(s.profile, f"/Users/{me}/zerobus-debezium-vm", [s.engine, f"run-{n.epoch}"],
                            ["engine", "run", "round"])
        v.link("trace (kept: MLflow experiment)", tracing.trace_url(api.host, exp))
    rc = 0
    try:
        run(v)   # a trace a round (--trace)
    except Stop as x:
        print(f"stopped: {x}", file=sys.stderr)
        rc = x.rc
    except KeyboardInterrupt as x:
        v.claim("run", False, f"stopped by {x or 'SIGINT'}")
        rc = 130
    except Exception as x:  # noqa: BLE001 -- an unexpected end: said, the report and cleanup still run
        import traceback
        traceback.print_exc()
        v.claim("run", False, f"stopped by {type(x).__name__}: {str(x)[:300]}")
        rc = 1
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):   # cleanup isn't cut short
            signal.signal(sig, signal.SIG_IGN)
        out = report(v)
        print(out)
        if s.out:
            with open(s.out, "w") as f:
                f.write(out)
        outputs.perf_record(v)   # --perf-dir / LFC_PERF_DIR: the configuration and numbers, kept outside this repo
        cleanup(v)
        import shutil
        shutil.rmtree(work, ignore_errors=True)
    return rc or (1 if v.failed else 0)


if __name__ == "__main__":
    sys.exit(main())
