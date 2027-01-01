"""vm: the end-to-end run on a VM: a source on a VM, Debezium Server streaming it into one bronze change
log through Zerobus, silver by lfc_log_silver's FlowThrough rounds on the SQL warehouse, gold a materialized view, and
its claims, round by round. CockroachDB, PostgreSQL, MySQL, SQL Server, Oracle and YugabyteDB (--snap
remote_query) and Informix and Db2 (--snap files, ROUNDS=3) with SILVER=merge or pipeline; --rounds
0, --phase 1 and 2, --mix and --round-hook (zerobus_debezium.modes); --app mautic (MySQL) and --plan
(zerobus_debezium.vm_app); MySQL's foreign key actions, where its binlog lacks them (fk_mode: by version,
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
        [--rounds 0|3|5] [--phase 0|1|2|3] [--nsrc 1] [--model shop | --mix N] [--keep] [--trace] [--out result.md] \\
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
T the log's end LSN (sys.dm_db_log_stats) before the producer starts, the events ordered by source.change_lsn (the same limit:
the change's LSN, not its commit's), its update and delete rows the before images, its rows at T read before round 1,
the schema and the snapshot through a SQLSERVER connection (as sa), and its audit table the history check's truth.
--ag: the source an Always On availability group of two containers (CLUSTER_TYPE NONE, synchronous commit), each
database joined after its fill and CDC; the changes made on the primary, Debezium (read committed, no
applicationIntent: with it Debezium switches to snapshot isolation) and the UC connections on the readable secondary.
--one-database: every source a schema of one database (the model's name), one Debezium Server reading them all.
--silver-by group: one silver table and one history a table group in the run's own schema, every source a
    member read from its own position (SILVER=merge); source: a silver schema a source, n:1 views. Default group
    where it's tested to cover the whole run (settings.by_group: several sources, SILVER=merge, ROUNDS 0, 3 or 5; and
    every table a group: keyed, its members alike, no derived foreign key actions), else source.
--snap jdbc: Spark's jdbc read of each table through a TYPE JDBC connection, one job a source.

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

import base64
import contextlib
import decimal
import hashlib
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
            "lfc-routing", "lfc-log-silver", "lfc-medallion"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))   # a checkout: the sibling skills' packages

from lfc_change_source import comments, debezium, land, pipeline, tracing  # noqa: E402
from lfc_change_source.cdc_log import SEQUENCES, TEXT, CdcLog, complete_sql, position_of  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_change_source.engine import Warehouse  # noqa: E402
from lfc_change_source.group_log import GroupLog  # noqa: E402
from lfc_change_source import gateway_log  # noqa: E402
from lfc_change_source.synth_sql import gateway_cursor  # noqa: E402
from lfc_log_silver import dashboard, fk, flowthrough, silver  # noqa: E402
from lfc_log_silver import round as silver_round  # noqa: E402
from lfc_log_silver import history as silver_history  # noqa: E402  (vm.history is the history check)
from lfc_log_silver import log_slice  # noqa: E402
from lfc_log_silver.history import SUFFIX as HIST_SUFFIX  # noqa: E402
from lfc_rest import Rest, target_catalog, uc  # noqa: E402
from lfc_rest.dashboard import trash as trash_dashboard  # noqa: E402
from lfc_routing import rounds, routing  # noqa: E402 (plan_check; from_plan: a round carries out the plan)
from lfc_routing.routing import Policy  # noqa: E402 (the type snaps.policy builds)
from lfc_source_contract import federation  # noqa: E402

from zerobus_debezium.remote_schema import (  # noqa: E402  (the schema through a UC connection: the route's)
    CONN_TYPE, HIDDEN, DTYPE, PG_TYPES, LITERAL_DEFAULT, FETCH_INNER, FETCH, FETCH_MANY, FETCH_MYSQL, ORACLE_FETCH)
from zerobus_debezium import (  # noqa: E402
    vm_app, audit, control, crdb_export, destination, engines, host_reads, kafka_connect, layout, modes, names, outputs, settings,
    silver_pipeline,
    remote_schema, run_in_vm, snaps, source, source_master, synth_source)

MODELS = os.path.join(SCRIPTS, "..", "models")
SCHEMAS = os.path.join(SKILLS, "lfc-source-statschema", "schemas")
from zerobus_debezium.model_sql import SQLD  # noqa: E402,F401  (model-sql.py's dialect; vm.SQLD for its callers)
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
    why = settings.check(s) or source_master.refused(s)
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
        self.model_yaml = (modes.mix_model(s.mix, work) if s.mix else vm_app.placeholder(work) if s.app else
                           self._model())   # --app: the app makes it (vm_app.make_source)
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
        self.hs = HIST_SUFFIX   # silver's SCD type 2 tables and the run's views over them (every route: --synth too)
        self.destp = {i: f"{names.SHORT[s.engine]}{1 if s.one_database else i}."
                         f"{source.db_names(s, n, i)[0] + '.' if s.engine == 'sqlserver' else ''}"
                         f"{source.db_names(s, n, i)[1]}"
                      for i in range(1, s.nsrc + 1)}   # Debezium's topic: <prefix>.<schema> (SQL Server's .<db>.<schema>;
        # one_database: the one server's prefix, every source's schema)
        self.sp_id = self.conn = self.view_cols = None
        self.plan_now, self.decided = None, False   # decide: the routing round in force; control tables made
        self.precision = {}   # {source: {(table, column): digits of fraction}} where the schema says (MySQL's DATETIME)
        self.exported = False   # an EXPORT to the store was sent: cleanup removes its files (store_files)
        self.producers, self.snap_schemas, self.gold, self.gold_q, self.qbc = [], [], "", "", []
        self.kafka = None   # SINK=kafka: the Kafka Connect worker (start_kafka)
        self.src_base: dict = {}   # {(table, destination prefix): (rendering, (rows, digest))}: each source table's
        # digest now, kept up to date by the rounds (source_digests, round_)
        self.src_kept = False   # a round moved a baseline by its changed rows: source_check reads them all at the end
        self.src_wrong: dict = {}   # {pair: what}: kept digests a check found wrong reading the source again (recheck)
        self.src_used: set = set()   # the pairs the last source_digests took from the baseline
        self.apps, self.app_ports = [], {}   # --app: each source's web container, its port (vm_app.installer)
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
        return self.src_on(self.db, text, srcq)

    def src_on(self, db, text: str, srcq: bool = False) -> str:
        """src() on source db, not the current one: what a step running its sources at once (on_sources) calls."""
        return self.r.sql(text, db.database, db.schema, "srcq" if srcq else "src")

    def py(self, script: str, *args: str, input: str | None = None, check: bool = True) -> subprocess.CompletedProcess:
        p = subprocess.run([sys.executable, "-I", os.path.join(SCRIPTS, script), *args], input=input, text=True,
                           capture_output=True)
        if check and p.returncode:
            raise RuntimeError(f"{script}: {(p.stderr or p.stdout).strip()[-400:]}")
        return p

    def msql(self, *args: str, schema: str | None = None, db=None) -> str:
        """model-sql.py on the model (the rounds' changes) or a source's schema (schema: its file), for source db (the
        current one when not given)."""
        db = db or self.db
        pre = () if "--prefix" in args else ("--prefix", db.schema if self.s.engine in ("sqlserver", "db2")
                                             else db.database)   # SQL Server's client is in the database; Db2's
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
def counts(v: Vm, db=None) -> list[tuple[str, int]]:
    """Each model table's rows on source db (the current one when not given)."""
    qt, named = QUOTE.get(v.s.engine, '"'), {x.upper(): x for x in v.tables}   # as the source names it
    sql = "".join(f"SELECT '{named.get(t['name'].upper(), t['name'])}' AS tbl, COUNT(*) AS n FROM {qt}{t['name']}{qt};\n"
                  for t in v.model_tables)
    out = []
    for x in v.src_on(db or v.db, sql, srcq=True).splitlines():
        p = x.split("\t")
        if len(p) == 2 and p[1].isdigit() and p[0] != "tbl":
            out.append((p[0], int(p[1])))
    return out


SOURCE_AT_ONCE = 8   # a step's calls on its sources at once, on an engine that takes them (source.FILL_TOGETHER)


def on_sources(v: Vm, fn, at_once: int | None = None) -> list:
    """fn(db) for every source, at_once at a time (not given: calls on the sources themselves, SOURCE_AT_ONCE on an
    engine that takes them together, else one), each call in the trace under the step; the results in v.dbs' order,
    every call ended before the first failure is raised. fn names its source (src_on, msql(db=)), never v.use: the
    current source is the run's one."""
    if at_once is None:
        at_once = SOURCE_AT_ONCE if v.s.engine in source.FILL_TOGETHER else 1
    k = min(at_once, len(v.dbs))
    if k <= 1:
        return [fn(db) for db in v.dbs]
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(k) as ex:
        futs = [ex.submit(tracing.child(fn), db) for db in v.dbs]
    return [f.result() for f in futs]


@tracing.traced()
def make_source(v: Vm) -> None:
    s, n = v.s, v.n
    if s.app:   # the app makes the tables and rows
        return vm_app.make_source(v)
    shaped, expected, ddl_text, ddl_run = source.model_ddl(v.model_yaml, s.sf, s.engine, s.empty)
    v.write("shaped.yaml", shaped)
    try:
        src = source.start(v.go, s, n, ddl_run, v.model_yaml, log=v.log)
    except source.Failed as x:
        raise Stop(str(x)) from None
    v.dbs, v.tables, v.version = src.dbs, src.tables, src.version
    for d, job in src.capture_job.items():   # what the rounds' capture runs on, read on the primary before round 1
        v.observe("capture-job", f"{d}: {job}" + (f" (--capture-job {s.capture_job})" if s.capture_job else ""))
    if src.cloned:   # the master's read-backs: its data is the same as when they were read
        master_files(v, src)
    filled, nt = [], len(v.model_tables)

    def label(db, c) -> str:
        return f"{db.database}.{db.schema if s.one_database else ''}".rstrip(".") + ": " + (
            " ".join(f"{t}={k}" for t, k in c) if nt <= 20 else f"{nt} tables, {sum(k for _, k in c)} rows")

    def read_back(db) -> tuple[list, str]:
        """A build's source db: its rows counted, then its key maxima (new keys come after them) and its rows at T
        (the history check's); (counts, what's wrong with them, "" when nothing)."""
        c = counts(v, db)
        v.write(f"counts-{db.i}.tsv", "".join(f"{t}\t{k}\n" for t, k in c))
        if len(c) != nt:
            return c, f"{db.database}: rows counted in {len(c)} of {nt} tables"
        if s.empty and any(k for _, k in c) or not s.empty and not all(k for _, k in c):
            return c, f"{db.database}: " + " ".join(f"{t}={k}" for t, k in c)
        v.write(f"state-{db.i}.tsv", v.src_on(db, v.msql("state", db=db)))
        if s.engine != "cockroachdb":   # its rows at T for the history check, now: it can't read as of T later
            model = {x["name"].upper(): x["name"] for x in v.model_tables}   # Oracle's: the model's, folded
            for t in v.tables:
                v.write(f"snapT-{db.i}-{t}.tsv", v.src_on(db, v.msql("select", model.get(t.upper(), t), "--side",
                                                                     "source", db=db)))
        return c, ""
    built = [] if src.cloned else on_sources(v, read_back)   # every source's at once, SOURCE_AT_ONCE at a time
    for k, db in enumerate(v.dbs):
        if src.cloned:
            c = [(x.split("\t")[0], int(x.split("\t")[1])) for x in v.read(f"counts-{db.i}.tsv").splitlines() if x]
        else:
            c, bad = built[k]
            if bad:
                v.claim("model-fill", False, bad)
                raise Stop("model-fill", 1)
        filled.append(label(db, c))
    v.use(1)
    digests_at_t(v, src.cloned)
    if src.master and not src.cloned:   # a build: the read-backs into the master, then master.json (it's done)
        master_save(v, src)
    how = (f"cloned from source master {s.source_master}" if src.cloned else
           f"shape.py, ddl.py, {'no rows' if s.empty else 'fill.py'}")
    v.claim("model-fill", True, f"{s.model} at SF {s.sf} ({how}), "
                                f"{s.nsrc} {'schemas of one database' if s.one_database else 'database(s)'}: "
                                f"{'; '.join(filled)}")
    v.nodedup = next((t for t in v.tables if t.upper() == v.nodedup.upper()), v.nodedup)   # as the source names it
    v.hs = HIST_SUFFIX   # silver's SCD type 2 tables and the run's views over them


def digests_at_t(v: Vm, cloned: bool) -> None:
    """INCREMENTAL engines: each source table's digest at T (digest-<i>.tsv: table, rendering, rows, digest), the
    baseline the rounds keep up to date (v.src_base): a clone's from its master's read-backs when it has them, else read
    now, before round 1 and outside the rounds (a build's goes into the master). Over the model's columns: a table
    whose fetched schema renders otherwise is read in full at its first check."""
    if v.s.engine not in INCREMENTAL:
        return
    t0, files = time.time(), [f"digest-{db.i}.tsv" for db in v.dbs]
    if cloned and all(os.path.exists(v.file(f)) for f in files):
        for db, f in zip(v.dbs, files):
            for x in (line.split("\t") for line in v.read(f).splitlines() if line):
                v.src_base[(x[0], v.destp[db.i])] = (x[1], (int(x[2]), int(x[3])))
        v.log(f"source digests at T: from the master ({len(v.src_base)} table-source pairs)")
        return
    specs = {t["name"]: digest_spec(v, t["name"], t["columns"]) for t in v.model_tables
             if t["name"] in v.tables and not any(c.get("type") in TIMES for c in t["columns"])}
    try:
        source_digests(v, specs, known=False)
    except Exception as x:  # noqa: BLE001 -- the baseline is a shortcut: without it the checks read in full
        v.src_base.clear()
        v.log(f"source digests at T failed, the checks read every source in full: {str(x)[:300]}")
        return
    for db, f in zip(v.dbs, files):
        p = v.destp[db.i]
        v.write(f, "".join(f"{t}\t{b[0]}\t{b[1][0]}\t{b[1][1]}\n" for (t, q), b in sorted(v.src_base.items())
                           if q == p))
    v.log(f"source digests at T: {len(specs)} table(s) x {len(v.dbs)} source(s) read in {int(time.time() - t0)}s")


def master_files(v: Vm, src) -> None:
    """--source-master, cloned: the master's read-backs (counts-, state-, snapT-, digest-<i>) into the run's work
    folder."""
    raw = v.go(source_master.read_files(src.master))
    with tarfile.open(fileobj=io.BytesIO(base64.b64decode(raw)), mode="r") as tar:
        for m in tar.getmembers():
            name = os.path.basename(m.name)
            if m.isfile() and source_master.FILES.match(name):
                v.write(name, tar.extractfile(m).read().decode())


def master_save(v: Vm, src) -> None:
    """--source-master, built: the read-backs into the master's files/, then master.json, which marks it done."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for name in sorted(os.listdir(v.w)):
            if source_master.FILES.match(name):
                tar.add(v.file(name), arcname=name)
    v.go(source_master.save_files(src.master), base64.b64encode(buf.getvalue()).decode())
    cmd, text = source_master.save_meta(src.master, src.meta)
    v.go(cmd, text)
    v.observe("source-master", f"built {v.s.source_master} ({src.master['master']}): each node's data, the passwords, "
                               "the read-backs; a run with --source-master " + v.s.source_master + " clones it")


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
        # numeric and time as text (crdb_export: the DECIMAL bug, TIME(MICROS)); the snapshot reader casts them back
        cols = v.src(crdb_export.columns_sql(db.database, "public", leave_out=("audit",)))
        stmts = list(crdb_export.statements(
            cols, db.database, "public", lambda t, i=db.i: f"{store}/{t}/{v.destp[i]}" if store else
            f"nodelocal://self/snap/{i}/{t}", db.t_hlc).values())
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
def export_csv(v: Vm, dbs: list | None = None, into: str = "snap") -> None:
    """EXPORT_PY's --snap files: every table of every source by export.py (lfc-source-datagen, through fill's driver
    and login: source.Run.export_command), one CSV a table in <work>/snap/<table>/<destination prefix>/, once Debezium
    streams and before round 1 (Informix's T is 0: a change made while it reads replays over it; the others' T, Db2's
    synch point, SQL Server's LSN, Oracle's SCN, MySQL's binlog position, comes before it and nothing has written
    since); the rows at T for the history check are make_source's, read before (nothing wrote since). dbs, into:
    those sources only, into <work>/<into>/ (a reload's files)."""
    t0 = time.time()
    for db in v.dbs if dbs is None else dbs:
        out = f"{v.rd}/{into}/{db.i}"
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
                d = os.path.join(v.file(into), f[:-4], v.destp[db.i])
                os.makedirs(d, exist_ok=True)
                with open(os.path.join(d, f), "wb") as fh:
                    fh.write(tf.extractfile(m).read())
    if into == "snap":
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
    """The run's snapshot volume is there (UC); any error but a missing volume is raised."""
    return uc.volume_exists(v.api, f"{v.s.catalog}.{v.n.schema}.{v.n.volume}")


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
    destination.change_log(v.wh, s.catalog, n.schema, app, by_table=s.log_partition == "table")
    v.link(f"change log (bronze) {s.catalog}.{n.schema}.cdc_log",
           f"{v.api.host}/explore/data/{s.catalog}/{n.schema}/cdc_log")
    return app


def source_props(v: Vm, db, part: list | None = None, pk: str = "", include: str | None = None) -> tuple[str, dict]:
    """Source db's connector settings, as Debezium Server's debezium.source.* (and the slim transform): (its
    table.include.list, the properties). Both producers run the same: Debezium Server, or Kafka Connect (SINK=kafka).
    part, pk: DBZ_SHARDS' server's tables (default every table) and its name's suffix; include: the table.include.list
    itself (one_database: every source's schema's tables)."""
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
        conn = {**v.r.conn(db), "host": v.r.SECONDARY if s.ag else v.r.box.alias, "port": port, "user": user,
                "password": "@SRC_PW@",   # --ag: Debezium on the readable secondary
                **({"sslmode": "require"} if s.engine == "yugabytedb" else {})}   # YugabyteDB runs --secure
    tables = include or e.include(db.schema, v.tables if part is None else part, db.database)   # Informix:
    # database.owner.table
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
    every = ",".join(e.include(db.schema, v.tables) for db in v.dbs) if s.one_database else None
    for db, k, part in ((db, k, part) for db in (v.dbs[:1] if every else v.dbs) for k, part in parts.items()):
        pk = "" if one else f"-s{k}"   # server k, its tables (one_database: one server, every source)
        name = n.producer(db.i, None if one else k)
        tables, props = source_props(v, db, part, pk, include=every)
        props.update(run_in_vm.zerobus_sink(v.api, client_id, f"{s.catalog}.{n.schema}.cdc_log"))
        text = engines.render(props) + "".join(x + "\n" for x in s.dbz_extra.splitlines() if x.strip())
        d = run_in_vm.host_producer(v.go, v.rd, f"{v.rd}/src{db.i}{pk}.template.properties", text, name,
                                    f"{s.catalog}.{n.schema}.cdc_log", tables.split(","), s.dbz_image, n.network, v.P,
                                    f"{v.rd}/src{db.i}{pk}", e.seq, run_in_vm.READY.get(s.engine), secrets_of(v),
                                    wait_s=s.dbz_start_wait)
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
    """"ok <seconds>" once every expected event is in the log, or the shortfalls after the changes' wait
    (settings.changes_wait)."""
    t0, wait = time.time(), settings.changes_wait(v.s)
    while True:
        r = short(v, part)
        if not r:
            return f"ok {int(time.time() - t0)}"
        if time.time() - t0 >= wait:
            return f"after {wait}s: {r}"
        time.sleep(5)


def probe(v: Vm, cond: str) -> bool:
    t0, wait = time.time(), settings.changes_wait(v.s)
    while time.time() - t0 < wait:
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
    """model-sql.py's changes for round n on every source; manifests m<n><part>-<i>.json. Each source's values
    are its own (--tenant), so a change applied to another source shows in that source's digest. --round-tables: only
    those tables (and their foreign key parents) change. The sources at once (on_sources): each one's changes are its
    own, in its own transaction. --synth: synth_source's events, every source's in one statement a table. When it's
    done is kept (v.written_at[n]: a round hook's latency counts from it), unless the source stamped it first."""
    before = getattr(v, "written_at", {}).get(n)
    sources_of(v).round_(v, n, part)
    if getattr(v, "written_at", {}).get(n) == before:   # the source didn't stamp it (synth's: before landing)
        v.written_at = {**getattr(v, "written_at", {}), n: time.time()}


def vm_round(v: Vm, n: int, part: str) -> None:
    """round_ on the VM's sources: model-sql.py's round on each, at once (on_sources). Each source table's
    baseline digest (v.src_base) moves by the rows the manifest's "touched" holds: their digest after the changes
    less before; a table it can't bound, or a source whose read or changes fail, loses its baseline (read in full
    at its next check)."""
    specs = {}
    if v.s.engine in INCREMENTAL and getattr(v, "src_base", None):
        cols = {t["name"]: t["columns"] for t in schema_tables(v)} if os.path.exists(v.file("schema.yaml")) else \
            {t["name"]: t["columns"] for t in v.model_tables}   # round 1 can come before the fetched schema
        specs = {t: digest_spec(v, t, c) for t, c in cols.items()}
    sig = {t: rendering(v, x) for t, x in specs.items()}

    def changes(db, sql) -> str:   # what failed, "" when nothing
        try:
            v.src_on(db, sql)
            return ""
        except (RuntimeError, OSError) as x:
            return f"the round's changes failed on {LABEL[v.s.engine]}, {db.database}: {str(x)[:200]}"

    def one(db) -> tuple:
        """(what failed or "", {table: its baseline moved by the changed rows; None: to read again}). A thread
        reads v.src_base and round_ changes it once every source is done."""
        sql = v.msql("round", str(n), "--part", part, "--state", v.file(f"state-{db.i}.tsv"),
                     "--manifest", v.file(f"m{n}{part}-{db.i}.json"), "--tenant", str(db.i - 1),
                     *(["--keyless-changes"] if v.s.before else []),   # silver finds a keyless row by its row before
                     *(["--only", v.s.round_tables] if v.s.round_tables else []), db=db)
        if not specs:   # no baseline to keep
            return changes(db, sql), {}
        p, got = v.destp[db.i], {}
        try:
            with open(v.file(f"m{n}{part}-{db.i}.json")) as f:
                touched = json.load(f).get("touched")   # None: a model-sql.py without it
        except (OSError, ValueError):   # its changes still run; its baselines are read again
            touched = None
        # the tables whose baseline holds and whose changed rows the part bounds; a table not in touched, or "",
        # the part leaves alone (--only); every other one is read again
        held = {t: touched[t] for t in specs if touched and touched.get(t)
                and (v.src_base.get((t, p)) or ("",))[0] == sig[t]}
        moved = {t: None for t in specs if t not in held and (touched is None or touched.get(t, "") != "")}
        for when in ("before", "after"):
            if when == "after":
                bad = changes(db, sql)
                if bad:
                    return bad, {t: None for t in specs}
            try:
                got[when] = touched_digests(v, db, specs, held)
            except (RuntimeError, OSError, ValueError) as x:
                v.log(f"{db.database}.{db.schema}: the changed rows' digest {when} round {n} failed, the baseline is "
                      f"read again: {str(x)[:200]}")
                moved.update({t: None for t in held})
                held = {}
        for t in held:
            b, a, (r0, d0) = got["before"].get(t), got["after"].get(t), v.src_base[(t, p)][1]
            moved[t] = (sig[t], (r0 - b[0] + a[0], d0 - b[1] + a[1])) if b and a else None
        return "", moved
    for db, (bad, moved) in zip(v.dbs, on_sources(v, one)):
        if bad:
            v.claim(f"workload-{n}{'' if part == 'before' else '-' + part}", False, bad)
        for t, b in moved.items():
            if b is None:
                v.src_base.pop((t, v.destp[db.i]), None)
            else:
                v.src_base[(t, v.destp[db.i])] = b
                v.src_kept = True


def synth_round_(v: Vm, n: int, part: str) -> None:
    """round_ on synthetic sources: synth_source's events, every source's in one statement a table; what the round
    landed in the change log (the log's history: rows, bytes) and how long it took kept in v.landing[n], for _rounds'
    landed_* (a gateway's: its change files written and copied in)."""
    try:   # what the round lands in the change log (the log's history), for _rounds' landed_*
        before = land.log_version(v.wh, v.log_table)
    except Exception as x:  # noqa: BLE001 -- a record only; the round goes on
        v.log(f"landing count skipped: {str(x)[:200]}")
        before = False
    t0 = time.time()
    synth_source.round_(v, n, part)
    took = round(time.time() - t0, 1)
    v.synth_round = n
    if before is not False:
        try:
            got = land.landed(v.wh, v.log_table, before)
            v.landing = {**getattr(v, "landing", {}), n: {"rows": got["rows"], "bytes": got["bytes"], "seconds": took}}
        except Exception as x:  # noqa: BLE001 -- a record only
            v.log(f"landing count skipped: {str(x)[:200]}")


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
    (schema.yaml, .tsv); evolve: the tables whose union changed into changed/<table>.yaml, their names changed.txt.
    Through the connection, never a query a source: the catalog's third hop (FETCH_CATALOG: columns and digits of
    fraction; the host took the first two), a query a CATALOG_BATCH of databases (SQL Server, CockroachDB) or a
    database (PostgreSQL, YugabyteDB); the other engines on FETCH one query a database (FETCH_MANY)."""
    many = (v.s.schema_via != "volume" and v.s.engine not in SCHEMA_MODEL
            and v.s.engine not in ("oracle", "mysql"))
    got, prec = {}, {}
    if many and v.s.engine in remote_schema.CATALOG_ENGINES:   # the catalog's third hop (the host took all
        # three): every source's columns and digits of fraction, a remote_query a CATALOG_BATCH of databases
        # (PostgreSQL, YugabyteDB: a database, the connection's)
        scope: dict[str, list[str]] = {}
        for db in v.dbs:
            scope.setdefault(db.database, []).append(db.schema)
        pairs = {(d, x) for d, ss in scope.items() for x in ss}
        for d, q in remote_schema.hops(v.s.engine, scope)[2]:
            for (cd, x), (cols, digits) in remote_schema.by_source(v.q(remote_schema.FETCH_CATALOG.format(
                    conn=v.conn, db=d, catalog=q, dtype=DTYPE.get(v.s.engine, "c.data_type")))).items():
                if (cd, x) in pairs:
                    got.setdefault(cd, {})[x] = cols
                    prec.setdefault(cd, {})[x] = digits
        for d, ss in scope.items():
            for x in ss:
                got.setdefault(d, {}).setdefault(x, [])
                prec.setdefault(d, {}).setdefault(x, {})
    elif many:
        groups: dict[str, list[str]] = {}
        for db in v.dbs:
            groups.setdefault(db.database, []).append(db.schema)
        for database, schemas in groups.items():
            listed = ", ".join(f"'{x}'" for x in schemas)
            got[database] = remote_schema.by_schema(v.q(FETCH_MANY.format(
                conn=v.conn, db=database, schemas=listed, hidden=HIDDEN.get(v.s.engine, ""),
                dtype=DTYPE.get(v.s.engine, "c.data_type"))), schemas)
    for db in v.dbs:
        v.use(db.i)
        if v.s.engine in SCHEMA_MODEL:
            model_schema(v, db.i)
            continue
        rows = (got[db.database][db.schema] if many else
                host_reads.schema_rows(v, db) if v.s.schema_via == "volume" else
                v.q(ORACLE_FETCH.format(conn=v.conn, pdb=PDB, schema=db.schema) if v.s.engine == "oracle" else
                    FETCH_MYSQL.format(conn=v.conn, db=db.database, schema=db.schema)))
        if not rows:
            raise RuntimeError(f"no columns of {db.database} through {v.conn}")
        if v.s.engine in ("mysql", "oracle"):   # a DATETIME's, DATE's, TIMESTAMP's digits of fraction: 0 to 3 come
            # as milliseconds; also the schema's (schema-tsv-to-canonical.py), which the fan-in decodes by
            v.precision[db.i] = remote_schema.precision(v.wh, v.s.engine, v.conn, db.database, db.schema, got=rows)
        elif v.s.engine == "sqlserver" and many:   # the schema's digits of fraction too, as MySQL's and Oracle's
            v.precision[db.i] = prec[db.database][db.schema]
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


def upload_files(v: Vm, into: str, vol: str, fmt: str) -> dict:
    """The run's <work>/<into>/<table>/<prefix>/*.<fmt> files uploaded to vol/<table>/<prefix>/: {table/prefix: files}."""
    local, snap = {}, v.file(into)
    for root, _, files in os.walk(snap):
        for f in files:
            if f.endswith(f".{fmt}"):
                rel = os.path.relpath(os.path.join(root, f), snap)
                with open(os.path.join(root, f), "rb") as fh:
                    v.upload(f"{vol}/{rel}", fh.read())
                k = "/".join(rel.split("/")[:2])
                local[k] = local.get(k, 0) + 1
    return local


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
    for k, c in upload_files(v, "snap", v.vol, fmt).items():
        local[k] = local.get(k, 0) + c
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
    from zerobus_debezium import sources_file
    s, n = v.s, v.n
    return sources_file.text(
        [{"prefix": v.destp[db.i], "t_ns": db.t_ns, "database": db.database,
          "snapshot_table": f"{s.catalog}.{n.shared_snapshot_schema() if s.shared_snapshot else n.snapshot_schema(db.i)}",
          "snapshot_shared": s.shared_snapshot, "replays_ns": v.replay, "before": s.before,
          "snapshot_method": snaps.SNAP_METHOD.get(s.snap, s.snap)} for db in v.dbs],
        s.nsrc > 1, f"zerobus_debezium.vm run {n.epoch}")


def contract(v: Vm, rq: bool) -> None:
    """The connection, each source's schema through it (Informix: the model), then the snapshot contract: a Delta
    table a source table in <schema>_snap<i>, from the volume's files, or (rq) read once through the connection's
    remote_query."""
    from zerobus_debezium import sources_file
    v.upload(f"{v.vol}/{sources_file.SOURCES}", sources_yaml(v).encode())
    sources_of(v).schema(v)   # schema-in-volume
    snapshot_contract(v, rq)


def synth_schema(v: Vm) -> None:
    """contract's schema of synthetic sources: the model's, as synth_source.setup wrote it (no source to read it
    from), into the volume."""
    v.upload(f"{v.vol}/_schema/schema.yaml", v.read("schema.yaml").encode())
    v.claim("schema-in-volume", True, f"statschema schema.yaml (the model {v.s.model}, synthetic sources) in "
                                      f"{v.vol}/_schema: {brief(v)}")


def vm_schema(v: Vm) -> None:
    """contract's schema of the VM's sources: the model in the engine's names, read on the host, or each source's
    through the run's connection (connection_schemas)."""
    s = v.s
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
                                            f"one query a database, then "
                                            f"schema-union.py: {brief(v)}")


def snapshot_contract(v: Vm, rq: bool) -> None:
    """A Delta table a source table in <schema>_snap<i> (snapshot-intake.py): snapshot-contract."""
    s, n = v.s, v.n
    # the snapshot contract: every source's files copied once into <schema>_snap<i>, typed by its schema (rq: each
    # table read through the connection instead)
    t0, args = time.time(), []
    planned = s.snap in PLANNED_SNAPS and v.conn   # the plan reads each table (--mode table): no db.schema to name
    if s.shared_snapshot:   # one table a source table for every source
        sch = n.shared_snapshot_schema()
        v.wh.sql(f"CREATE SCHEMA IF NOT EXISTS {destination.q(s.catalog, sch)} COMMENT 'Snapshot of every source, a "
                 f"table each, by _source (zerobus_debezium.vm run {n.epoch})'")
        v.snap_schemas.append(sch)
        args += ["--shared", f"{s.catalog}.{sch}"]
    for db in v.dbs:
        sch = n.snapshot_schema(db.i)
        if not s.shared_snapshot:
            v.wh.sql(f"CREATE SCHEMA IF NOT EXISTS {destination.q(s.catalog, sch)} COMMENT 'Snapshot of source "
                     f"{db.i} (zerobus_debezium.vm run {n.epoch})'")
            v.snap_schemas.append(sch)
        args += ["--source", f"{v.destp[db.i]}={s.catalog}.{sch}={v.file(f'schema-{db.i}.yaml')}"]
        if rq and s.snap == "remote_query" and not planned:   # Oracle's database: the PDB (remote_query's service_name)
            args[-1] += f"={PDB if s.engine == 'oracle' else db.database}.{db.schema}"
    if planned:   # one decider: the plan (made now when none is yet) says each table's method
        if v.plan_now is None:
            v.plan_now = decide(v)
        plan_snapshots(v)
    how = (("--mode", "table") if planned else
           ("--mode", "remote_query", "--connection", v.conn,
            *(("--quote", "backtick") if s.engine == "mysql" else ()),
            *(("--db-option", "service_name") if s.engine == "oracle" else ())) if s.snap == "remote_query" else
           ("--mode", "files", "--volume", v.vol, "--format", "csv", "--csv", CSV,
            *(("--binhex",) if s.engine in EXPORT_PY else ())) if s.engine in CSV_FILES and sources_of(v).on_vm else
           ("--mode", "files", "--volume", getattr(v, "snap_root", v.vol), "--format", "parquet", "--csv", "{}"))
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
    where = f"{len({r[4] for r in rows if len(r) > 4})} Delta tables shared in {n.shared_snapshot_schema()}, " \
        f"{len(rows)} table-source pairs" if s.shared_snapshot else f"{len(rows)} Delta tables in {n.schema}_snap<i>"
    v.claim("snapshot-contract", True, f"{where} ("
                                       f"{', '.join(f'{k} {h}' for h, k in hows.items())}), "
                                       f"{sum(int(r[3]) for r in rows)} rows, in {int(time.time() - t0)}s: silver "
                                       f"reads tables only")
    if how[1] in ("files", "remote_query"):   # the Runs page: each source's snapshot, its rows, bytes and seconds
        try:   # ("table": the planned methods' own, recorded by plan_snapshots)
            results = [json.loads(x) for x in p.stdout.splitlines() if x.strip()]
            labels = {v.destp[db.i]: source_label(v, db.i) for db in v.dbs}
            control.snapshot_records(v.wh, v.T, control.intake_runs(
                results, {r[4]: r[0] for r in rows if len(r) > 4}, labels, "volume" if how[1] == "files" else how[1]))
        except Exception as x:  # noqa: BLE001 -- a record, never the run's end
            v.log(f"snapshot_runs: {str(x)[:200]}")


def jdbc_connection(v: Vm) -> str:
    """--snap jdbc's TYPE JDBC connection (snaps.apart: beside the run's own, whose type is fixed), on master: each
    table named database.schema.table, so one connection reads every source. --ag: a read-only session on the
    secondary. Its name; deleted at the end."""
    from lfc_source_contract import jdbc
    s = v.s
    name = snaps.apart(v.n.connection, "jdbc", "-")
    url = jdbc.url(s.engine, s.vm_ip, s.src_port, "master" if s.engine == "sqlserver" else v.dbs[0].database)
    if s.ag:
        url += ";applicationIntent=ReadOnly"
    user = "root" if s.engine == "mysql" else LOGIN[s.engine][0]
    uc.create_connection(v.api, jdbc.connection_body(name, s.engine, url, user, v.go(f"cat {v.rd}/src.pw").strip(),
                                                     comment=f"zerobus_debezium.vm run {v.n.epoch}: jdbc snapshot"))
    v.link(f"connection {name}", f"{v.api.host}/explore/connections/{name}")
    return name


def planned_method(v: Vm, t: str) -> str:
    """Table t's snapshot method in the plan in force (its group's route; the plan keys groups by the lower-case
    name), else the run's --snap."""
    route = ((v.plan_now or {}).get("tables", {}).get(t.lower()) or {}).get("route") or {}
    return route.get("snapshot_by") or snaps.SNAP_METHOD.get(v.s.snap, v.s.snap)


def plan_snapshots(v: Vm) -> None:
    """Every source's snapshot, each table by the plan's method (planned_method: small ones remote_query, big ones the
    run's qbc or jdbc), through workspace.snapshot (the routes' own): a query-based pipeline a source for its qbc
    tables (lfc_change_source.qbc), a jdbc job a source for its jdbc ones (on the TYPE JDBC connection,
    jdbc_connection), each remote_query table read on the warehouse; into <schema>_snap<i> after round 1 (a replay
    read; SNAPSHOT_AT_ONCE sources at once; their remote_query reads at most source_cap.cap(v.conn) at once, a
    jdbc job each its share of that cap), each recorded in snapshot_runs (the Runs page). A method that doesn't
    complete stops the run:
    snapshot-contract (a failed pipeline found by name first, so cleanup deletes it)."""
    from lfc_change_source import qbc

    from zerobus_debezium import workspace
    s = v.s
    by: dict = {}
    for t in v.tables:
        by.setdefault(planned_method(v, t), []).append(t)
    jconn = jdbc_connection(v) if "jdbc" in by else None   # once, before the sources at once
    from lfc_change_source import source_cap
    jobs_at_once = min(SNAPSHOT_AT_ONCE, len(v.dbs)) or 1

    def one_source(db):
        database = PDB if s.engine == "oracle" else db.database   # Oracle's: the PDB (the connection's service_name)
        keys = qbc.keys_from_tsv(v.file(f"schema-{db.i}.tsv"))
        for how, group in sorted(by.items()):
            conn = v.conn
            src = {t: (database, db.schema, t) for t in group}
            if how == "jdbc":
                conn = jconn
                if s.engine == "sqlserver":   # the connection is on master: each table database.schema.table
                    src = {t: (database, f"{db.database}.{db.schema}", t) for t in group}
            name = v.n.snapshot_pipeline(db.i)
            try:
                got = workspace.snapshot(v.api, v.wh, s.engine, how, conn, s.catalog, v.n.snapshot_schema(db.i), name,
                                         src, {t: keys.get(t, []) for t in group},
                                         s.jdbc_notebook or f"/Users/{v.me}/jdbc_snapshot", s.change_source_package,
                                         at_once=source_cap.share(v.conn, jobs_at_once) if how == "jdbc" else 1)
            except Exception as x:  # noqa: BLE001 -- the method's create or run: the claim says which
                if how == "qbc":
                    try:   # made before its run failed: found by name, so cleanup deletes it
                        v.qbc += [p for p in pipeline.find(v.api, name) if p not in v.qbc]
                    except Exception as y:  # noqa: BLE001 -- said; the stop goes on (--cleanup <epoch> finds it)
                        v.log(f"the query-based pipeline {name}: not found after its failure: {str(y)[:200]}")
                v.claim("snapshot-contract", False, f"{db.database}.{db.schema}: {how} snapshot of {len(group)} "
                                                    f"table(s): {str(x)[:300]}")
                raise Stop("snapshot-contract", 1) from None
            if got.get("pipeline_id") and got["pipeline_id"] not in v.qbc:
                v.qbc.append(got["pipeline_id"])
            if got.get("link"):
                v.link(f"{how} snapshot of {db.database}.{db.schema}", got["link"])
            if got.get("state") != "COMPLETED":
                v.claim("snapshot-contract", False, f"{db.database}.{db.schema}: {how} snapshot {got.get('state')} "
                                                    f"after {got.get('seconds')}s: {str(got.get('error'))[:300]}")
                raise Stop("snapshot-contract", 1)
            try:   # the Runs page
                control.snapshot_runs(v.wh, v.T, source_label(v, db.i), how, got, {})
            except Exception as x:  # noqa: BLE001 -- a record, never the run's end
                v.log(f"snapshot_runs: {str(x)[:200]}")
            v.log(f"{how} snapshot of {db.database}.{db.schema}: {len(group)} table(s) {got['state']} in "
                  f"{got.get('seconds')}s")
    on_sources(v, one_source, SNAPSHOT_AT_ONCE)   # the first failure (its claim made) raised once all have ended


SNAPSHOT_AT_ONCE = 8   # the sources' snapshots at once (each its own pipeline or job, or reads on the warehouse)


# --- silver by lfc_log_silver on the warehouse, gold by SQL ---------------------------------------------------------
# the replay window: a producer's restart re-sends events within minutes, under new ts_ns
REPLAY_NS = 10 * 60 * 10**9
CODE = [os.path.join(SKILLS, "lfc-log-silver", "scripts", "lfc_log_silver", f) for f in
        ("flowthrough.py", "silver.py", "history.py", "combine.py", "log_slice.py")] + \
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
    """The tables whose history silver keeps: every keyed one, or those the plan gives scd2 (vm_app.use_plan)."""
    h = getattr(v, "hist", None)
    return v.keyed if h is None else h


def schema_tables(v: Vm) -> list:
    with open(v.file("schema.yaml")) as f:
        return yaml.safe_load(f)["tables"]


def silver_of(v: Vm, i: int, t: str | None = None) -> str:
    """Source i's silver schema, quoted; with PIPES=K and SPLIT=1, table t's shard's (layout); SILVER_BY=group: the
    run's own schema, every source's (a table group's one silver table)."""
    if v.s.silver_by == "group":
        return destination.q(v.s.catalog, v.n.schema)   # both quoted, as silver splits it (v.T quotes the catalog)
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
    PIPES allows, as the tables aren't known). SILVER_BY=group: none, silver is in the run's own schema."""
    if v.s.silver_by == "group":
        return []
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
        entry = sources_of(v).gateway_entry(v, i, t["name"])
        if entry:   # a gateway's events: its columns by id, its cursor
            out[t["name"]] = gateway_log.from_gateway(v.destp[i], v.moved.get(t["name"], v.log_table), entry,
                                                      f"{v.destp[i]}.{t['name']}")
            continue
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
            replays_ns=v.replay, binhex=v.s.engine == "mysql",
            before=(v.s.before or (synth_source.keyless_before(v) and not any(c.get("primary_key") for c in t["columns"])))
            and not ins,
            producer=log_producer(v), late=synth_source.lookback(v))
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
    if v.e.seq == "gateway_cursor":   # a gateway's: its cursor's text at T, in --synth-engine's grammar
        return gateway_cursor(v.dbs[i - 1].t_ns, v.s.synth_engine.upper(), v.s.synth_capture)
    return position_of(v.e.seq, v.dbs[i - 1].t_ns)


def snapshots(v: Vm, i: int) -> dict:
    """{table: {snapshot_table, position}}: intake's Delta table of source i's rows as of T (_snapshot.tsv: those with
    rows), at T; a table without one is built from the log alone."""
    rows = [r.split("\t") for r in v.read("_snapshot.tsv").splitlines() if r.split("\t")[1:2] == [v.destp[i]]]
    sch = destination.q(v.s.catalog, v.n.snapshot_schema(i))
    have = {r[0]: r[4] if len(r) > 4 and r[4] else f"{sch}.`{r[0]}`" for r in rows}   # its table, else the source's
    return {t["name"]: {"snapshot_table": have.get(t["name"]),
                        "position": Position(v.e.seq, t_position(v, i))}
            for t in schema_tables(v)}


def policy(v: Vm, srcs: dict) -> Policy:
    """AUTO CDC where the run chose it (SILVER=pipeline, a placement's), else the plan's cell (SILVER=merge), every
    keyed table's history kept (--plan: its scd2 tables'), through routing."""
    return snaps.policy(v.s.engine, v.s.snap, v.log_table,
                           history="all" if getattr(v, "hist", None) is None else sorted(v.hist),
                           silver_chosen=chosen_cells(v, srcs))


def plan_policy(v: Vm) -> dict:
    """The routing policy's settings the run decides, for its routing round (control.plan_sources), as the routes'
    plan_policy: its engine; its snapshot method for the big tables (--snap: qbc, jdbc), the small ones (at most
    --small-max-bytes) by the planner's size rule (remote_query), and an export (files, object_store) every table's;
    whether a keyless table's changes carry before images; the tables whose history is kept; each table's silver
    method where the run chose it (SILVER=pipeline, a placement's: auto_cdc; SILVER=merge: none, the planner's
    cell: shared, view, merge_round, merge_changed), so the plan, and the dashboard, say what the run does."""
    s = v.s
    out = {"engine": s.engine, "snapshot_method": snaps.SNAP_METHOD.get(s.snap, s.snap),
           "keyless_whole_row": bool(s.before or synth_source.keyless_before(v)),
           "history": "all" if getattr(v, "hist", None) is None else sorted(v.hist),
           "silver_chosen": {t.lower(): m for t, m in chosen_cells(v, v.tables).items()}}
    if s.small_max_bytes:
        out["snapshot_small_bytes"] = s.small_max_bytes
    if s.snap not in PLANNED_SNAPS:   # the source's export: one for every table
        out["snapshot_small"] = ""
    return out


PLANNED_SNAPS = ("qbc", "jdbc", "remote_query")   # taken table by table as the plan says (plan_snapshots)


def source_label(v: Vm, i: int) -> str:
    """Source i's name in the control tables: its database's (one_database: its schema's), no dot in it (the plan keys
    a table <source>.<table>)."""
    return v.n.database(i)


def decide(v: Vm) -> dict | None:
    """One decider, as the routes have it: at the first call the control tables in the run's schema (control.ddl,
    what the dashboard's Plan, Decisions, Introspection and Runs pages read), each source introspected once through
    the run's UC connection and its producer's start recorded; then every call a routing round over every source
    (control.plan_sources), whose plan the silver round carries out (routing.from_plan). None without a connection
    (an engine no UC connection reads): silver plans by its policy, as before."""
    if not v.conn:
        return None
    s, first = v.s, not getattr(v, "decided", False)
    if first:
        for q in control.ddl(v.T):
            v.wh.sql(q)
        runs = control.introspect_all(   # every source's at once (several at a time), not one after another
            v.wh, v.T, [(source_label(v, db.i), PDB if s.engine == "oracle" else db.database, db.schema,
                         PDB if s.engine == "oracle" else "") for db in v.dbs], s.engine, by=v.me, connection=v.conn)
        bad = [r for r in runs if r.get("status") != "ok"]
        if bad:
            raise RuntimeError(f"introspection of {bad[0].get('source')}: {bad[0].get('error')}")
        for db in v.dbs:
            control.capture_run(v.wh, v.T, source_label(v, db.i), v.log_table, len(v.tables), "start", "ok")
        v.decided = True
    pol = plan_policy(v)
    plan = control.plan_sources(v.wh, v.T, {source_label(v, db.i): {"log": v.log_table, "prefix": f"{v.destp[db.i]}.",
                                                                     "tables": list(v.tables)}
                                            for db in v.dbs}, by=v.me, policy=pol)
    summary, problems = rounds.plan_check(plan, v.tables, pol)   # the plan checked before anything is built on it
    v.claim(f"plan-{plan.get('round')}", not problems, summary + "".join(f"; {p}" for p in problems))
    if first:
        for db in v.dbs:
            control.ingestion_run(v.wh, v.T, source_label(v, db.i), int(plan.get("round") or 0), v.log_table, {})
        dashboard_first(v)
    return plan


def dashboard_first(v: Vm, again: bool = False) -> None:
    """The run's one dashboard on its schema (lfc_log_silver.dashboard.over: its routing tables, its n:1 views, each
    source's silver state as views once they're there) as soon as its first plan is there, so the plan is seen
    before the snapshot; again: after the first silver round, for the silver state's views. Never fails the run."""
    if not v.s.dashboard:
        return
    had = v.n.schema in v.dashboards
    try:   # SILVER_BY=group: the silver state is in the run's schema itself, no views over the sources' to make
        v.dashboards[v.n.schema] = (
            dashboard.deploy(v.api, v.wh.id, v.s.catalog, v.n.schema, log=v.log_table) if v.s.silver_by == "group"
            else dashboard.over(v.api, v.wh.id, v.s.catalog, v.n.schema, silver_schemas(v), v.log_table))
    except Exception as x:  # noqa: BLE001 -- said; the next call tries again
        v.log(f"dashboard skipped: {type(x).__name__}: {str(x)[:300]}")
        return
    if not had:
        v.link(f"dashboard {v.s.catalog}.{v.n.schema}", v.dashboards[v.n.schema])


def chosen_cells(v: Vm, tables) -> dict:
    """{table: its silver cell} where the run chose it: SILVER=pipeline every table auto_cdc; a placement each group's
    (auto_cdc or merge_round); SILVER=merge none: the planner's cell (shared, view, merge_round, merge_changed)."""
    if v.s.silver == "composite":
        return {t: "auto_cdc" if piped(v, t) else "merge_round" for t in tables}
    return {t: "auto_cdc" for t in tables} if v.s.silver == "pipeline" else {}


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


def log_producer(v: Vm) -> str:
    """The change log's producer column when several producers land a table's events (--synth-producers): the
    watermark is the smallest of each one's newest (cdc_log.complete_sql); "" for one."""
    return "partition" if v.s.synth and v.s.synth_producers > 1 else ""


def uptos(v: Vm) -> dict:
    """{source: the round's position}: each source's newest event (Debezium sends each key's changes in order), or T
    before any; one statement for every source (the log grouped by its destination's prefix, <prefix>.<table>). With
    --dbz-shards a source has K producers, each its own order; a round runs silver only once every source's expected
    changes are in the log (changes_claim, probes), so no shard still has one of them to send."""
    k = v.destp[v.dbs[0].i].count(".") + 1   # every source's prefix has as many parts
    got = {r[0]: r[1] for r in v.q(complete_sql(v.log_table, v.seqx, f"substring_index(destination, '.', {k})",
                                                log_producer(v)))
           } if v.dbs else {}
    return {db.i: Position(v.e.seq, str(got[v.destp[db.i]]) if got.get(v.destp[db.i]) is not None
                           else t_position(v, db.i)) for db in v.dbs}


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
        hist = [(f"{t}{v.hs}", f"{t}{HIST_SUFFIX}", when)] if t in keyed and t not in observed else []
        for name, frm, more in [(t, t, "")] + hist:
            parts = [f"SELECT {names}{more}, '{v.destp[db.i]}' AS _source FROM {silver_of(v, db.i, t)}.`{frm}`"
                     for db in v.dbs]
            about = (f"zerobus_debezium: source table {t}" + (" history (SCD type 2: __START_AT, __END_AT)"
                     if more else "") + f" across the run's {len(v.dbs)} source database(s): each one's silver "
                     f"{frm} unioned, _source naming the database. Not stored; each silver schema's own comment says "
                     "how silver keeps it.")
            v.wh.sql(f"CREATE OR REPLACE VIEW {v.T}.`{name}` COMMENT '{comments.sq(about)}' AS "
                     f"{' UNION ALL '.join(parts)}")
    v.view_cols = None if observed else cols   # observed: made again, whole, once pinned


def source_columns(v: Vm, db) -> dict | None:
    """{table: source db's columns now}, through the run's UC connection (remote_schema), for the drift its schema
    shows (a dropped column the connector still sends as null); None without a connection (--schema-via volume) or
    when it can't be read (observed)."""
    if not getattr(v, "conn", None):
        return None
    try:
        got = remote_schema.columns(v.wh, v.s.engine, v.conn, PDB if v.s.engine == "oracle" else db.database,
                                    db.schema, pdb=PDB if v.s.engine == "oracle" else "")
        return {t: [c["name"] for c in cs] for t, cs in got.items()}
    except (RuntimeError, OSError) as x:
        v.observe("source-columns", f"source {db.i}'s columns not read through {v.conn}: {str(x)[:200]}")
        return None


def group_columns(v: Vm) -> dict | None:
    """SILVER_BY=group: {table: {member: its source's columns now}}, for the drift each member's schema shows (a
    drop is recorded for the member that made it), one query a source database (remote_schema.names: the members
    sharing one, ONE_DATABASE, in one); None without a connection. A database not read is observed, its members left
    to their events."""
    if not getattr(v, "conn", None):
        return None
    by_db: dict = {}
    for db in v.dbs:
        by_db.setdefault(PDB if v.s.engine == "oracle" else db.database, []).append(db)
    out: dict = {}
    for d, dbs in by_db.items():
        try:
            got = remote_schema.names(v.wh, v.s.engine, v.conn, d, [db.schema for db in dbs],
                                      pdb=PDB if v.s.engine == "oracle" else "")
        except (RuntimeError, OSError) as x:
            v.observe("source-columns", f"{d}'s columns not read through {v.conn}: {str(x)[:200]}")
            continue
        for db in dbs:
            for t, cs in got.get(db.schema, {}).items():
                out.setdefault(t, {})[v.destp[db.i]] = cs
    return out or None


SILVER_AT_ONCE = 8   # SILVER=merge: the sources' FlowThrough steps at once (each its own silver schema)


def group_sources(v: Vm) -> dict:
    """{table: its table group's change source} (SILVER_BY=group): every source's CdcLog of it (sources()), a member
    each under its destination prefix (_source). MySQL's derived foreign key actions are refused: a group's changes
    are the log's own."""
    if getattr(v, "fk_mode", None) == "apply":
        raise ValueError("SILVER_BY=group: MySQL's derived foreign key actions (fk_mode apply) need silver by source")
    per = {db.i: sources(v, db.i) for db in v.dbs}
    return {t: GroupLog.of({v.destp[db.i]: per[db.i][t] for db in v.dbs if t in per[db.i]}) for t in per[v.dbs[0].i]}


def settle_silver_by(v: Vm) -> None:
    """--silver-by not given: group where settings.by_group holds and every table makes a group (group_sources: a
    keyless table, members unalike or MySQL's derived foreign key actions don't), else source; said once."""
    if v.s.silver_by:
        return
    why = "" if settings.by_group(v.s) else "the run's settings (settings.by_group)"
    if not why:
        try:
            group_sources(v)
        except ValueError as x:
            why = str(x)[:200]
    import dataclasses
    if why and v.s.shared_snapshot:   # a source's own silver would read every source's rows
        v.claim("silver-by", False, f"--shared-snapshot needs silver a group, and it can't be: {why}")
        raise Stop("silver-by", 1)
    v.s = dataclasses.replace(v.s, silver_by="source" if why else "group")
    v.r.s = v.s
    v.observe("silver-by", f"{v.s.silver_by}" + (f": by source for {why}" if why else ": every table a table group"))


def group_extra(v: Vm) -> dict:
    """{table: {snapshot_table, position}} of a table group (SILVER_BY=group): each member's snapshot table and its
    position, by _source (v.extra's, a source's)."""
    out: dict = {}
    for db in v.dbs:
        for t, e in v.extra.get(db.i, {}).items():
            x = out.setdefault(t, {"snapshot_table": {}, "position": {}})
            x["snapshot_table"][v.destp[db.i]] = e.get("snapshot_table")
            x["position"][v.destp[db.i]] = e.get("position")
    return out


def group_round(v: Vm, tos: dict, refresh: list | None = None, todo: dict | None = None) -> dict:
    """SILVER_BY=group: one FlowThrough step for every source (lfc_log_silver flowthrough.step over table groups, in
    the run's own schema): each table group's one silver table and history, every member from its own position up to
    its newest event (tos: {source: position}); refresh: those tables built again from their snapshots and the log.
    SILVER=pipeline: the run's one AUTO CDC pipeline on the step's lists (key (0, None): every table group's members,
    n:1), into todo. The step's result."""
    srcs, extra = group_sources(v), group_extra(v)
    to = {v.destp[db.i]: tos[db.i] for db in v.dbs}
    routes = None if v.plan_now is None else routing.from_plan(v.plan_now.get("tables") or {},
                                                               {t: x.fq for t, x in srcs.items()})
    sch = silver_of(v, 0)
    landing = getattr(v, "landing", {}).pop(getattr(v, "synth_round", None), None)   # the round this step applies
    ran = silver_round.apply_round(v.wh, sch, srcs, to, policy(v, srcs), extra=extra,
                                   source_columns=group_columns(v), routes=routes, landing=landing)["plain"]
    work = ran.get("silver") or {}   # each kind's statements run, of its tables: the rest idle (lfc_log_silver silver.idle)
    v.observe(f"silver-work-{getattr(v, 'rname', '')}", "; ".join(
        f"{k} {x['done']} run of {x['tables']} table(s)" for k, x in work.items() if x.get("tables")) or "none")
    mine = [t for t in refresh or [] if t in srcs]
    if mine:   # each by its route: a shared one's group rebuilt, a view made again
        flowthrough.rebuild(v.wh, sch, srcs, mine, to, extra=extra)
    if todo is not None and (ran["auto_cdc"] or (0, None) in v.pipes):   # n:1 AUTO CDC: one pipeline, every member
        todo[(0, None)] = silver_pipeline.keep(v, (0, None), sch.replace("`", "").split(".", 1)[1], ran["auto_cdc"],
                                               mine)
    for db in v.dbs:
        v.last_to[db.i] = tos[db.i]
    return ran


@tracing.traced("silver")
def run_silver(v: Vm, refresh: list | None = None, with_gold: bool = True) -> tuple[str, str]:
    """One FlowThrough round a source (lfc_log_silver flowthrough.step, MERGE on the warehouse, up to its newest
    event; SILVER=merge: SILVER_AT_ONCE sources at once); refresh: those tables built again from their snapshot (a checkpoint's, once there is one) and the log;
    then the run's views, and gold's refresh started in the background (with_gold; gold() checks it later):
    (COMPLETED or FAILED, the error). The last round's gold check is settled first: silver changes under it."""
    settle(v)
    settle_silver_by(v)
    t0 = time.time()
    v.observed, v.left_out = set(), set()   # --observe: the tables observed this round, the keyless ones left out
    try:
        own_logs(v)   # a placement's own bronze, before the round's copy into it
        tos = uptos(v)   # first: a moved log holds every event up to them
        todo = {}   # SILVER=pipeline: {(source, shard): (pipeline id, tables to fully refresh)}
        v.plan_now = decide(v)   # one routing round over every source: what this round carries out
        feed_moved(v, tos)
        if v.s.silver_by == "group":   # one step: every source a member of each table group
            group_round(v, tos, refresh, todo)

        def one_source(db):   # a source's FlowThrough step (its shards' at once)
            every, to, first = with_fk_actions(v, db.i, sources(v, db.i)), tos[db.i], db.i not in v.last_to
            cols = source_columns(v, db)   # once a source a round: a drop its schema shows

            def part(k, names, db=db, every=every, to=to, first=first, cols=cols):   # a shard's step (one, without SPLIT)
                sch, srcs = silver_of(v, db.i, names[0]), {t: every[t] for t in names}
                if first:
                    v.wh.sql(f"CREATE SCHEMA IF NOT EXISTS {sch} COMMENT 'Silver of source {db.i}"
                             f"{'' if len(silver_parts(v)) == 1 else f', shard {k}'} (lfc_log_silver; "
                             f"zerobus_debezium.vm run {v.n.epoch})'")
                routes = None if v.plan_now is None else routing.from_plan(
                    v.plan_now.get("tables") or {}, {t: x.fq for t, x in srcs.items()})   # each table's group's route
                ran = silver_round.apply_round(v.wh, sch, srcs, to, policy(v, srcs), extra=v.extra[db.i],
                                               observe_rounds=v.s.observe, source_columns=cols, routes=routes)["plain"]
                if "observing" in ran:   # decided a schema: another (pinned, or keyless only) takes its route
                    v.observed |= set(srcs)
                    v.left_out |= set(ran["left_out"])
                mine = [] if "observing" in ran else [t for t in refresh or [] if t in srcs]   # views: none built
                if mine:   # each by its route (an AUTO CDC one: its pipeline's; keyed by its whole row: MERGE)
                    flowthrough.rebuild(v.wh, sch, srcs, mine, to, extra=v.extra[db.i])
                if ran["auto_cdc"] or key_of(v, db.i, k) in v.pipes:   # its pipeline on the lists now, what it refreshes
                    key = key_of(v, db.i, k)
                    todo[key] = silver_pipeline.keep(v, key, sch.replace("`", "").split(".", 1)[1], ran["auto_cdc"],
                                                     mine)
                return ran
            shards(v, part)
            v.last_to[db.i] = to
        at_once = min(SILVER_AT_ONCE, len(v.dbs)) if v.s.silver == "merge" else 1   # AUTO CDC: its deploy once
        if v.s.silver_by != "group":
            on_sources(v, one_source, at_once)   # the first error raised once all have ended
        if todo:
            st, err = silver_pipeline.run(v, todo, v.s.silver_wait)
            if st != "COMPLETED":
                return st, err
        if v.s.silver_by != "group":   # by group: silver's tables are the run's n:1 tables, no views over sources
            union_views(v)
    except (RuntimeError, OSError, ValueError) as x:
        return "FAILED", str(x)[:400]
    v.update_s = int(time.time() - t0)
    if v.s.dashboard and not getattr(v, "dash_state", False):   # after the first silver round: its state's views
        dashboard_first(v, again=True)
        v.dash_state = v.n.schema in v.dashboards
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


# lfc_medallion.checksum's form a source's rows are digested in (its RENDER), by engine; an engine not here, or a table
# with a time of day (silver keeps it as text), is compared row by row (cmp_rows)
DIGEST = {"sqlserver": "sqlserver", "postgres": "postgres", "cockroachdb": "postgres", "yugabytedb": "postgres"}
DIGEST_CHUNK = 50   # tables a UNION ALL query
DIGEST_WAITS = (30, 120)   # seconds before digests() is tried again: a warehouse's Unity Catalog call has failed for a
# minute (504, DEADLINE_EXCEEDED)
ROW_BY_ROW_MOST = 200   # (table, source) pairs a failed digests() is checked row by row for; past it, each table's
# claim fails, saying why (row by row over 200 sources x 33 tables ran over six hours without one table done)


INCREMENTAL = ("sqlserver",)   # engines whose source digests the rounds keep up to date from the rows they change
# (round_); on the others a trigger writes another table (PostgreSQL's, CockroachDB's and MySQL's audit tables)


def digest_spec(v: Vm, t: str, cols: list) -> list:
    """Table t's columns (canonical) as lfc_medallion.checksum takes them, each text column with its declared length
    (the model's, which made the table, else its own): SQL Server casts it to varchar(length), not varchar(max). The
    model's first, so a table renders the same from the model's columns (the baseline at T) and the fetched ones."""
    from lfc_medallion import checksum
    lengths = {c["name"]: c["length"] for c in cols if c.get("length")}
    lengths.update({c["name"]: c["length"] for x in v.model_tables if x["name"] == t for c in x["columns"]
                    if c.get("length")})
    return checksum.from_databricks({c["name"]: db_type(c) for c in cols}, lengths)


def rendering(v: Vm, spec: list) -> str:
    """A short name for a table's row text on the source: a baseline holds only for the rendering it was read with."""
    from lfc_medallion import checksum
    return hashlib.md5(checksum.row_text(spec, DIGEST[v.s.engine]).encode()).hexdigest()[:12]


def src_digest_sql(v: Vm, specs: dict, where: dict | None = None) -> str:
    """One UNION ALL on a source: each table's rows and digest, where[t] its WHERE (all its rows without one)."""
    from lfc_medallion import checksum
    q = QUOTE.get(v.s.engine, '"')
    open_, close = ("[", "]") if v.s.engine == "sqlserver" else (q, q)
    return " UNION ALL ".join(checksum.query(s, DIGEST[v.s.engine], f"{open_}{t}{close}", where=(where or {}).get(t, ""),
                                             label=t) for t, s in specs.items()) + ";\n"


def src_digest_rows(text: str) -> dict:
    """{table: (rows, digest)} from src_digest_sql's output through a source's client."""
    out = {}
    for line in text.splitlines()[1:]:
        x = line.split("\t")
        if len(x) == 3 and x[1].strip().isdigit():
            out[x[0]] = (int(x[1]), int(x[2] or 0))
    return out


def touched_digests(v: Vm, db, specs: dict, where: dict) -> dict:
    """{table: (rows, digest)} of the rows each table's WHERE holds on source db, DIGEST_CHUNK tables a query."""
    out, names = {}, list(where)
    for k in range(0, len(names), DIGEST_CHUNK):
        part = {t: specs[t] for t in names[k:k + DIGEST_CHUNK]}
        out.update(src_digest_rows(v.src_on(db, src_digest_sql(v, part, where), srcq=True)))
    return out


def source_digests(v: Vm, specs: dict, known: bool = True) -> dict:
    """{(table, destination prefix): (rows, digest)} of every table in specs on every source now: from the baseline
    the rounds kept (v.src_base) where it holds for the table's rendering on every source (known), else read, one
    UNION ALL a DIGEST_CHUNK of tables on each source, the sources at once; what's read becomes the baseline
    (INCREMENTAL engines)."""
    sig = {t: rendering(v, s) for t, s in specs.items()}
    out, read, other = {}, [], 0
    v.src_used = getattr(v, "src_used", set())   # digests resets it once a check
    for t in specs:
        got = [v.src_base.get((t, v.destp[db.i])) for db in v.dbs]
        if known and v.s.engine in INCREMENTAL and all(g and g[0] == sig[t] for g in got):
            out.update({(t, v.destp[db.i]): g[1] for db, g in zip(v.dbs, got)})
            v.src_used |= {(t, v.destp[db.i]) for db in v.dbs}
            continue
        read.append(t)
        other += known and any(g and g[0] != sig[t] for g in got)
    for k in range(0, len(read), DIGEST_CHUNK):
        part = {t: specs[t] for t in read[k:k + DIGEST_CHUNK]}
        sql = src_digest_sql(v, part)
        for db, text in zip(v.dbs, on_sources(v, lambda db, q=sql: v.src_on(db, q, srcq=True))):   # the sources at once
            for t, d in src_digest_rows(text).items():
                if t in part:
                    out[(t, v.destp[db.i])] = d
                    if v.s.engine in INCREMENTAL:
                        v.src_base[(t, v.destp[db.i])] = (sig[t], d)
    if known and v.s.engine in INCREMENTAL:
        v.log(f"source digests: {len(specs) - len(read)} of {len(specs)} table(s) from the baseline the rounds kept, "
              f"{len(read)} read" + (f" ({other} with a baseline of another rendering)" if other else ""))
    return out


def digests(v: Vm, tables: list) -> dict:
    """{(table, destination prefix): ((rows, digest) at the source, (rows, digest) in silver)} for every table of every
    source, by lfc_medallion.checksum (COUNT(*) and the sum of each row's MD5 digest, the same on both engines): on
    Databricks a UNION ALL over the run's n:1 views, each grouped by _source; at the sources source_digests (the
    baseline the rounds kept where it holds, else read). Only tables DIGEST can render (no time of day column)."""
    from lfc_medallion import checksum
    cols = {t["name"]: t["columns"] for t in schema_tables(v)}
    spec = {t: digest_spec(v, t, cols[t]) for t in tables}
    v.src_used = set()   # the pairs this check took from the baseline (recheck's), over every chunk
    out: dict = {}
    for k in range(0, len(tables), DIGEST_CHUNK):
        part = tables[k:k + DIGEST_CHUNK]
        dbx = " UNION ALL ".join(f"SELECT '{t}' AS tbl, g, n_rows, digest FROM ("
                                 f"{checksum.query(spec[t], 'databricks', f'{v.T}.`{t}`', by='_source')})" for t in part)
        for r in v.q(dbx):
            out.setdefault((r[0], r[1]), [None, (int(r[2]), int(r[3] or 0))])
        for k, got in sources_of(v).digests(v, spec, part, checksum).items():
            out.setdefault(k, [None, (0, 0)])[0] = got
    return {k: (a, b) for k, (a, b) in out.items()}


def vm_digests(v: Vm, spec: dict, tables: list, checksum) -> dict:
    """digests' source side on the VM's sources: {(table, prefix): (rows, digest)} of tables, by source_digests (the
    baseline the rounds kept where it holds, else read on each source, the sources at once)."""
    return source_digests(v, {t: spec[t] for t in tables})


def source_check(v: Vm) -> None:
    """Once at the end, outside the rounds: the baseline the rounds kept by their changed rows (v.src_base) against
    every source table read in full (claim source-digest); a change to a source the rounds didn't make shows here,
    not in a round's check."""
    wrong = getattr(v, "src_wrong", {})   # {pair: what}: kept digests a round's check found wrong (recheck)
    if not getattr(v, "src_kept", False) and not wrong:
        return
    cols = {t["name"]: t["columns"] for t in schema_tables(v)}
    kept = dict(v.src_base)
    specs = {t: digest_spec(v, t, cols[t]) for t in sorted({t for t, _ in kept}) if t in cols}
    try:
        now = source_digests(v, specs, known=False)
    except (RuntimeError, OSError, ValueError) as x:
        v.claim("source-digest", False, f"the full read of the sources failed: {(str(x) or type(x).__name__)[:300]}")
        return
    sig = {t: rendering(v, s) for t, s in specs.items()}
    checked = [(k, b[1]) for k, b in kept.items() if k[0] in sig and b[0] == sig[k[0]] and k not in wrong]
    bad = [*wrong.values()] + [f"{t} {p}: kept {d}, read {now.get((t, p))}" for (t, p), d in checked
                               if now.get((t, p)) != d]
    v.claim("source-digest", not bad, f"the source digests the rounds kept by their changed rows equal every source "
                                      f"read in full: {len(checked)} table-source pairs" if not bad else
            f"{len(bad)} of {len(checked) + len(wrong)} table-source pairs differ: " + "; ".join(bad[:5]))


def same_all(v: Vm, rnd, tables: list | None = None) -> None:
    """Every table's silver against the source (same()'s claims, silver-<table>-<round>): by digests() where it can,
    a table whose rows and digest match on every source passing at once, one that doesn't by bisection (offending),
    a table digests can't take row by row (same). digests failing is tried again (DIGEST_WAITS); still failing, its
    tables go row by row while that's ROW_BY_ROW_MOST (table, source) pairs at most, else each one's claim fails."""
    tables = list(v.tables if tables is None else tables)
    times = {t["name"] for t in schema_tables(v) if any(c.get("type") in TIMES for c in t["columns"])}
    fast = [t for t in tables if v.s.engine in DIGEST and t not in times and t not in getattr(v, "left_out", ())
            and t not in getattr(v, "appended", ())]
    got: dict = {}
    if fast:
        why, tries = None, 1 + len(DIGEST_WAITS)   # why: None once digests() answered
        for k, wait in enumerate((0, *DIGEST_WAITS)):
            time.sleep(wait)
            try:
                got, why = digests(v, fast), None
                break
            except (RuntimeError, OSError, ValueError) as x:
                why = (str(x) or type(x).__name__)[:300]
                v.log(f"digests, try {k + 1} of {tries}: {why}")
        if why is not None and len(fast) * len(v.dbs) <= ROW_BY_ROW_MOST:
            v.log("digests: row by row instead")
            got, fast = {}, []
        elif why is not None:
            for t in fast:
                v.claim(f"silver-{t}-{rnd}", False, f"not checked: digests failed {tries} times ({why}); row by row "
                                                   f"over {len(v.dbs)} source(s) is past ROW_BY_ROW_MOST")
            tables, got, fast = [t for t in tables if t not in fast], {}, []
    recheck(v, got, fast)
    for t in tables:
        pairs = [got.get((t, v.destp[db.i])) for db in v.dbs]
        if t not in fast:
            same(v, t, rnd)
        elif all(p and p[0] == p[1] for p in pairs):
            v.claim(f"silver-{t}-{rnd}", True, f"silver {t} equals the source (rows and MD5 digest sum): "
                                               + ", ".join(f"{db.database} {p[0][0]} rows" for db, p in zip(v.dbs, pairs)))
        else:   # the first source that differs: its offending rows by bisection
            db = next(db for db, p in zip(v.dbs, pairs) if not (p and p[0] == p[1]))
            v.claim(f"silver-{t}-{rnd}", False, f"{db.database}.{db.schema}: {offending(v, db, t)}")


def recheck(v: Vm, got: dict, fast: list) -> None:
    """The tables whose silver differs from a source digest taken from the baseline (source_digests' v.src_used): the
    table read again in full on every source (got updated), so a mismatch is the data's, not the baseline's; each
    kept digest the read disagrees with goes in v.src_wrong (source_check fails on it). A failed read leaves the
    baseline as it was."""
    used = getattr(v, "src_used", set())
    tables = sorted({k[0] for k in got if k[0] in fast and got[k][0] != got[k][1] and k in used})
    if not tables or v.s.engine not in INCREMENTAL:
        return
    try:
        cols = {t["name"]: t["columns"] for t in schema_tables(v)}
        specs = {t: digest_spec(v, t, cols[t]) for t in tables if t in cols}
    except Exception as x:  # noqa: BLE001 -- the baseline as it is; the bisection after meets the same schema
        v.log(f"the sources of {len(tables)} differing table(s) not read again: {str(x)[:200]}")
        return
    kept = {k: v.src_base.pop(k) for k in [k for k in v.src_base if k[0] in specs]}
    try:
        now = source_digests(v, specs)
    except Exception as x:  # noqa: BLE001 -- the baseline goes back as it was; the check goes on with it
        v.src_base.update(kept)
        v.log(f"the sources of {len(specs)} differing table(s) not read again: {str(x)[:200]}")
        return
    v.src_base.update({k: b for k, b in kept.items() if k not in now})   # a pair the read had no row for: as it was
    wrong = getattr(v, "src_wrong", {})
    for k, (_, d) in kept.items():
        if k in now and now[k] != d:
            wrong[k] = f"{k[0]} {k[1]}: kept {d}, read {now[k]}"
    v.src_wrong = wrong
    for k in got:
        if k[0] in tables and k in now:
            got[k] = (now[k], got[k][1])
    v.log(f"{len(tables)} table(s) differed on a kept source digest, read again on every source: "
          f"{sum(1 for k in got if k[0] in tables and got[k][0] == got[k][1])} pair(s) equal now")


def offending(v: Vm, db, t: str) -> str:
    """Which rows of table t differ between source db and its silver (lfc_medallion.checksum.diff: bisection by the
    key's MD5 prefix, then the few buckets' rows), said in a line: keys missing from silver, extra, changed."""
    from lfc_medallion import checksum
    cols = {x["name"]: x["columns"] for x in schema_tables(v)}[t]
    spec = digest_spec(v, t, cols)
    keyed = [c["name"] for c in cols if c.get("primary_key")]
    keys = [c for c in spec if c["name"] in keyed] or spec   # keyless: the whole row is its key
    where = sources_of(v)
    try:
        with where.reading(v, db):
            d = checksum.diff(spec, keys, where.diff_side(v, db, t),
                              ("databricks", f"{v.T}.`{t}`", f"_source = '{v.destp[db.i]}'", v.q))
    except (RuntimeError, OSError, ValueError) as x:
        return f"the digests differ; the bisection's query failed: {str(x)[:300]}"
    c = d.get("counts") or {}
    return (f"rows and digest differ: {c.get('missing', 0)} missing from silver {d['missing'][:5]}, "
            f"{c.get('extra', 0)} extra {d['extra'][:5]}, {c.get('changed', 0)} changed {d['changed'][:5]} "
            f"(bisection: {len(d['buckets'])} bucket(s) at depth {d['depth']}, {d['queries']} queries"
            f"{'; more rows differ than one read holds: only changed keys are sure' if d.get('truncated') else ''})")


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
    for db, text in zip(v.dbs, on_sources(v, lambda db: v.src_on(db, v.gold_q + ";", srcq=True))):
        a += [x if v.s.nsrc == 1 else f"{v.destp[db.i]}\t{x}" for x in text.splitlines()[1:]]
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
                f"'\"}}') AS NVARCHAR(4000)) FROM {db.schema}.audit ORDER BY seq;\n", db.database, db.schema))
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
    steps = [("round-1", silver_round1)] + ([("reload-take", reload_take)] if v.s.reload_source else []) + \
        [("round-2", silver_round2)] + ([("reload", reload)] if v.s.reload_source else [])
    steps += sources_of(v).later_rounds(v)
    if v.s.phase >= 3:   # --phase 2: silver and round 2, no gold
        steps += [("round-3", silver_round3)] + ([("move", move)] if v.s.move else [])
        steps += [("round-4", round4), ("round-5", round5),
                  ("checkpoint-6", lambda v: getattr(v, "round5_done", False) and checkpoint(v))] \
            if v.s.rounds == "5" else []
    for name, fn in steps:
        with round_trace(v, name):
            fn(v)
            if name in HOOKED or (name.startswith("round-") and getattr(getattr(v, "round_hook", None), "wants_vm",
                                                                           False)):
                hook(v, int(name.split("-")[1]))
    with round_trace(v, "end"):
        source_check(v)   # the rounds' kept source digests against the sources read in full
        settle(v)   # the last gold check


HOOKED = ("round-1", "round-2", "round-3")   # the rounds a --round-hook follows (one with wants_vm: every round)


def hook(v: Vm, n: int) -> None:
    """main's round_hook after round n's checks, while the source and Debezium still run: another reader of the same
    log and Volume (lfc-fanin's fanin_test.py runs its bundle there), called with (round, catalog, run schema). What
    it returns, or raises, is recorded (round-hook-<n>), not a claim of this test. A function with wants_vm = True
    follows every round (--synth-rounds' too) and gets the run itself (v=): lfc-flowthrough's hot check reads its
    gateways, warehouse and digests."""
    fn = getattr(v, "round_hook", None)
    if not fn:
        return
    if getattr(fn, "wants_vm", False):   # once a round (a synth run's later rounds can name round-3 again)
        if getattr(v, "hooked", None) is None:
            v.hooked = set()
        if n in v.hooked:
            return
        v.hooked.add(n)
    try:
        kw = {"v": v} if getattr(fn, "wants_vm", False) else {}
        got = f"returned {fn(n, v.s.catalog, v.n.schema, **kw)!r}"
    except Exception as x:  # noqa: BLE001 -- the hook's failure is its own; the run goes on
        got = f"raised {type(x).__name__}: {x}"
    v.observe(f"round-hook-{n}", f"{getattr(fn, '__name__', 'round_hook')} {got[:300]}")


def close_hook(v: Vm) -> None:
    """A wants_vm round hook's close(v), when it has one, before the run's cleanup (what it made reads the run's schema): what
    it returns, or raises, said."""
    h = getattr(v, "round_hook", None)
    fn = getattr(h, "close", None) if getattr(h, "wants_vm", False) else None   # a wants_vm hook's own close only
    if not fn:
        return
    try:
        got = fn(v)
    except Exception as x:  # noqa: BLE001 -- the hook's failure is its own; the cleanup still runs
        got = f"raised {type(x).__name__}: {x}"
    v.log(f"round hook closed: {str(got)[:500]}")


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
    same_all(v, 1)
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
    optimize(v, 2)
    same_all(v, 2)
    gold(v, 2, observe=True)


def synth_round(v: Vm, n: int) -> None:
    """--synth-rounds: round n (3 on) as round 2: its changes, silver, every table against the expected state; no
    gold (the sources are synthetic: no gold query to run on them)."""
    round_(v, n)
    changes_claim(v, n, expect(v, f"{n}before"), f"{n}before", f"round {n}'s changes in the log (within {{s}}s): {{e}}")
    st, _ = run_silver(v, with_gold=False)
    if st != "COMPLETED":
        v.claim(f"silver-update-{n}", False, f"merge job: {st}")
    optimize(v, n)
    same_all(v, n)


def optimize(v: Vm, n: int) -> None:
    """--silver-optimize-every k: after every k-th round, OPTIMIZE silver's round tables (each __history and shared
    group table), 16 at once; its seconds observed (optimize-<n>), not in the round's."""
    from concurrent.futures import ThreadPoolExecutor
    k = v.s.silver_optimize_every
    if not k or n % k:
        return
    names = [r[0] for r in v.q(f"SELECT table_name FROM {destination.q(v.s.catalog)}.information_schema.tables "
                               f"WHERE table_schema = '{v.n.schema}' AND table_type = 'MANAGED' AND table_name RLIKE "
                               f"'__history(_ends|_versions)?$|^{silver.SHARED.split('{')[0]}'")]
    t0 = time.time()
    with ThreadPoolExecutor(16) as pool:
        list(pool.map(lambda t: v.wh.sql(f"OPTIMIZE {v.T}.`{t}`"), names))
    v.observe(f"optimize-{n}", f"{len(names)} tables OPTIMIZEd in {int(time.time() - t0)}s"
                               f"{' (reclustered: --silver-cluster)' if v.s.silver_cluster else ''}")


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
    same_all(v, 3)
    gold(v, 3)
    fed.result()
    for t in v.tables:
        history(v, t)
        same_hist(v, t, 3)


@tracing.traced()
def reload_take(v: Vm) -> None:
    """--reload-source i, after round 1's checks (nothing writes between rounds): source i's position now, T', and its
    tables exported as of T' (export_csv) into <volume>/reload/<table>/<prefix>/, to put in after round 2."""
    import dataclasses
    i, t0 = v.s.reload_source, time.time()
    db = dataclasses.replace(v.dbs[i - 1])
    try:
        v.r.position(db)
    except source.Failed as x:
        v.claim("reload-take", False, f"source {i}'s position: {x}")
        raise Stop("reload-take", 1) from None
    export_csv(v, [db], "reload")
    files = upload_files(v, "reload", f"{v.vol}/reload", "csv")
    v.reload_db = db
    v.claim("reload-take", bool(files), f"source {i} ({v.destp[i]}) as of T' {db.t_hlc} (T {v.dbs[i - 1].t_hlc}): "
                                        f"{sum(files.values())} csv files in {v.vol}/reload, {int(time.time() - t0)}s")


def reload(v: Vm) -> None:
    """--reload-source i, after round 2's checks: source i loaded again from reload_take's files, the others left as
    they are (docs/design-n1-silver.md S11): 1. its rows in each shared snapshot table swapped for them
    (snapshot-intake.py --replace); 2. its rows deleted from each group's table (_latest_merged_<group>); 3. its
    member position in _log_silver moved back to T' and its snapshot's position (the floor) set to T'. Round 3's checks
    then need round 2's changes to it read again from the log."""
    s, n, i, db = v.s, v.n, v.s.reload_source, v.reload_db
    p, t0 = v.destp[i], time.time()
    shared = f"{s.catalog}.{n.shared_snapshot_schema()}"
    pr = v.py("snapshot-intake.py", "--profile", s.profile, "--warehouse", v.wh.id, "--mode", "files", "--volume",
              f"{v.vol}/reload", "--format", "csv", "--csv", CSV, "--binhex", "--shared", shared, "--replace",
              "--source", f"{p}={shared}={v.file(f'schema-{i}.yaml')}", "--out", v.file("_reload.tsv"), check=False)
    if pr.returncode:
        v.claim(f"reload-{i}", False, f"swap: {pr.stderr.strip()[-300:]}")
        raise Stop(f"reload-{i}", 1)
    got = [json.loads(x) for x in pr.stdout.splitlines() if x.startswith("{")]
    moved_others = [g["table"] for g in got if g["others"] != g["others_before"]]
    swap_s = int(time.time() - t0)
    merged = 0
    for r in v.wh.sql(f"SHOW TABLES IN {v.T} LIKE '{silver.SHARED.format(group='*')}'").collect():
        x = v.wh.sql(f"DELETE FROM {v.T}.`{r[1]}` WHERE destination LIKE '{p}.%'").collect()
        merged += int(x[0][0]) if x and x[0] and x[0][0] is not None else 0
    at = position_of(v.e.seq, db.t_ns)
    kept, missing = {}, []
    for target, pos in v.wh.sql(f"SELECT target, position FROM {v.T}.{silver.STATE} "
                                f"WHERE position LIKE '{{%'").collect():
        m = json.loads(pos)
        if p not in m:
            missing.append(target)
            continue
        m[p] = at
        kept[target] = json.dumps(m, sort_keys=True)
    if kept:
        case = " ".join(f"WHEN {silver._lit(t)} THEN {silver._lit(x)}" for t, x in kept.items())
        v.wh.sql(f"UPDATE {v.T}.{silver.STATE} SET position = CASE target {case} END "
                 f"WHERE target IN ({', '.join(silver._lit(t) for t in kept)})")
    v.dbs[i - 1].t_ns, v.dbs[i - 1].t_hlc = db.t_ns, db.t_hlc
    v.extra[i] = snapshots(v, i)
    ok = len(got) == len(v.tables) and not moved_others and not missing and bool(kept)
    v.claim(f"reload-{i}", ok,
            f"source {i} ({p}) loaded again as of T' {db.t_hlc}: {len(got)} shared snapshot tables swapped "
            f"({sum(g['deleted'] for g in got)} of its rows out, {sum(g['rows'] for g in got)} in, the other sources' "
            f"{sum(g['others'] for g in got)} unchanged, {swap_s}s), {merged} merged rows deleted, its position moved "
            f"back to T' in {len(kept)} silver table(s), {int(time.time() - t0)}s"
            if ok else f"swapped {len(got)} of {len(v.tables)}; other sources' rows changed in {moved_others[:3]}; "
                       f"no member {p} in {missing[:3]}; positions moved in {len(kept)}")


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
    same_all(v, "move")
    same_hist(v, mv, "move")
    gold(v, "move")


@tracing.traced()
def checkpoint(v: Vm) -> None:
    """Round 5's end: every keyed table (a keyless one too with --before: keyed by its whole row) checkpointed at its last round's position (lfc_log_silver flowthrough.checkpoint:
    a DEEP CLONE of each silver table, from silver, never the source) and the log trimmed up to it; one more change
    (round 6); the checks; then every table built again from its checkpoint and the log after it. SILVER_BY=group:
    each table group's one table, every member's rows, at the member positions, the log trimmed each member up to its
    own."""
    if v.s.silver == "pipeline":
        v.observe("checkpoint-5", "not taken: AUTO CDC tables keep their own state in their pipeline "
                                  "(lfc_log_silver checkpoints the tables it MERGEs)")
        return
    settle(v)   # round 5's gold first: a view or shared table reads the log, which the trim cuts
    srcs1 = group_sources(v) if v.s.silver_by == "group" else sources(v, 1)   # the tables flowthrough.checkpoint
    keyed = [t for t in v.tables if (t in v.keyed or silver.keyed(srcs1[t]).keys) and not piped(v, t)]  # takes
    if len(keyed) < len([t for t in v.tables if t in v.keyed]):
        v.observe("checkpoint-auto-cdc", "not taken of the AUTO CDC tables (their pipeline keeps their state): "
                                         + " ".join(t for t in v.tables if piped(v, t)))
    left, made, trimmed = 0, 0, 0
    try:
        if v.s.silver_by == "group":   # one step: every table group, each member at its own position
            to = {v.destp[db.i]: v.last_to[db.i] for db in v.dbs}
            got = flowthrough.checkpoint(v.wh, silver_of(v, 0), srcs1, to, silver_of(v, 0), keyed, trim=True,
                                         extra=group_extra(v))
            made, trimmed = got["tables"], got["trimmed"]
            for t in keyed:
                left += int(v.one(f"SELECT COUNT(*) FROM {srcs1[t].fq} WHERE operation <> 'resolved' AND (" + " OR ".join(
                    f"destination = '{d}' AND {v.seqx} <= {lit(v, to[m].value)}" for m, d in srcs1[t].members.items())
                    + ")") or 0)
        for db in ([] if v.s.silver_by == "group" else v.dbs):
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
    want = len(keyed) * (1 if v.s.silver_by == "group" else v.s.nsrc)   # a table group's: one, every member's rows
    v.claim("checkpoint-5", made == want and left == 0 and trimmed > 0,
            f"{made} table(s) checkpointed from silver (DEEP CLONE into <table>__ck, no source read), the log trimmed "
            f"up to each checkpoint{' (each member up to its own position)' if v.s.silver_by == 'group' else ''}: "
            f"{trimmed} events deleted, {left} left at or before it")
    round_(v, 6)
    ok = probes(v, "6before")
    v.claim("changes-6", ok, "the change after the checkpoint reached bronze from every source" if ok else
            "no event for the change after the checkpoint from some source")
    st, err = run_silver(v)
    if st != "COMPLETED":
        v.claim("silver-update-6", False, f"round after the checkpoint: {st} {err[:300]}")
    same_all(v, 6)
    for t in v.tables:
        same_hist(v, t, 6)
    gold(v, 6)
    st, err = run_silver(v, keyed)
    v.claim("silver-full-refresh-checkpoint", st == "COMPLETED",
            f"{' '.join(keyed)} built again from the checkpoint and the log after it (the log before it is gone)"
            if st == "COMPLETED" else f"{st} {err[:300]}")
    same_all(v, "refresh")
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


def schema_jobs_done(v: Vm, n: int, timeout_s: int = 900) -> None:
    """CockroachDB runs an ALTER as a schema-change job in the background: until it ends, the changefeed still sends a
    dropped column (2026-12-15: TPC-B, TPC-DS and TPC-E's round 5, the drop not in schema_drift yet) and backfills the
    rows late. Round n's DDL waits for its jobs before the round's changes and checks (observed: how long)."""
    if v.s.engine != "cockroachdb":
        return
    t0 = time.time()
    left = "?"
    while time.time() - t0 < timeout_s:
        out = v.src("SELECT count(*) FROM [SHOW JOBS] WHERE job_type IN ('SCHEMA CHANGE', 'NEW SCHEMA CHANGE') "
                    "AND status NOT IN ('succeeded', 'failed', 'canceled', 'revert-failed');")
        left = (out.strip().splitlines() or ["", "?"])[-1].strip()
        if left == "0":
            break
        time.sleep(5)
    v.observe(f"schema-change-jobs-{n}", f"CockroachDB's schema-change jobs for round {n}'s ALTERs: "
                                       f"{'done' if left == '0' else f'{left} still running'} after {int(time.time() - t0)} s")


def new_capture(v: Vm, n: int, man: str) -> None:
    """SQL Server, after round n's ALTERs: a new capture instance of the table they changed (its manifest's), so its
    changes carry the new columns (engines.mssql_new_capture). The other engines' capture follows an ALTER."""
    if v.s.engine != "sqlserver":
        return
    with open(v.file(man)) as f:
        t = json.load(f)["table"]
    v.src(engines.mssql_new_capture(v.db.schema, t, f"{v.db.schema}_{t}_r{n}"))
    v.observe(f"capture-instance-{n}", f"{v.db.database}.{v.db.schema}.{t}: capture instance {v.db.schema}_{t}_r{n} "
                                       "made after the ALTER (Debezium reads it from its start LSN)")


def alter(v: Vm, n: int, part: str, man: str | None = None) -> str:
    """Round 4's or 5's SQL; a change the rounds' baselines can't follow, so they're all read again (v.src_base)."""
    v.src_base.clear()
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
        schema_jobs_done(v, 4)
        new_capture(v, 4, "a4.json")
    except (RuntimeError, OSError) as x:
        v.observe("schema-add-ddl", f"the ALTER failed on {LABEL[v.s.engine]}: {str(x)[:200]}")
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
    same_all(v, 4)
    for x in v.tables:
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
        new_capture(v, 5, "a5.json")
    except (RuntimeError, OSError) as x:
        v.observe("schema-change-ddl", f"the ALTERs failed on {LABEL[v.s.engine]}: {str(x)[:200]}")
    schema_jobs_done(v, 5)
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
    same_all(v, 5)
    for x in v.tables:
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


def park(v: Vm) -> list[str]:
    """--keep: what's left stays, idle on the VM: the producers stopped (podman start resumes them from their offsets)
    and, on SQL Server, each database's capture job stopped (on pollinginterval 0 it scans without end, so a kept run
    holds the disk and CPU the next run on the VM needs). What was parked, said; a step that fails is said, the rest
    goes on."""
    said = []
    if v.producers:
        prod = " ".join(v.producers)
        try:
            v.go(f"{v.P} stop --ignore {prod} >/dev/null")
            said.append(f"producers stopped ({v.P} start {prod} resumes them)")
        except (RuntimeError, OSError) as x:
            said.append(f"producers not stopped: {str(x)[:160]}")
    dbs = list(dict.fromkeys(db.database for db in v.dbs)) if v.s.engine == "sqlserver" else []
    asked = ""
    if dbs:   # every database's stop and one wait for them all, from master (three-part names), then each read back:
        try:  # a batch that fails still leaves each database's own state to read
            v.r.sql(engines.mssql_capture_stop(dbs), "master")
        except (RuntimeError, OSError) as x:
            asked = f" (the stop batch: {str(x)[:120]})"
    for d in dbs:
        row, why = None, "no capture job read back"
        try:   # stopped only when Agent says so: the read-back's running column
            row = source._job_row(v.r.sql(engines.mssql_capture_job(d), d))
        except (RuntimeError, OSError) as x:
            why = str(x)[:160]
        if row and row[4] == "0":
            said.append(f"{d}: capture job stopped (EXEC sys.sp_cdc_start_job @job_type = N'capture', or a restart "
                        "of the source container, starts it)")
        else:
            said.append(f"{d}: capture job not stopped: " + (f"it reads back {','.join(row)}" if row else why) + asked)
    return said


@tracing.traced()
def cleanup(v: Vm) -> None:
    on_vm = sources_of(v).on_vm
    if not on_vm:   # nothing on the VM: the Databricks side only
        v.producers = []
    if v.s.silver_continuous:   # a continuous pipeline runs on until stopped: kept, not running
        silver_pipeline.stop_all(v)
    if v.s.keep:
        v.log(f"--keep: left {v.s.catalog}.{v.n.schema}, the principal, the VM containers and {v.rd}, to inspect:")
        for x in v.links:
            v.log(x)
        for x in park(v) if on_vm else []:
            v.log(f"--keep: {x}")
        return
    n, P, rd = v.n, v.P, shlex.quote(v.rd)
    left = "?" if on_vm else "-"
    try:
        if not on_vm:   # nothing was made there
            raise OSError("none (--synth)")
        v.go(f"{P} rm -f --ignore {' '.join(v.producers + getattr(v, 'apps', []))} {n.source} {n.secondary} {n.client} >/dev/null 2>&1; "
             f"{P} network rm {n.network} >/dev/null 2>&1; rm -rf -- {rd} 2>/dev/null || sudo -n rm -rf -- {rd}; "
             + source_master.remove_run(source_master.paths("", n.source)) + "; "   # its clones (masters stay)
             "true")   # a producer's data/ is its container user's: sudo where azureuser can't
        mine = "|".join([n.source, n.secondary, n.client, *v.producers, *getattr(v, "apps", [])])   # the client: Db2's and Informix's sq.py
        left = v.go(f"{P} ps -a --format '{{{{.Names}}}}' | grep -c -E '^({mine})$' "
                    f"|| true").strip()
    except (RuntimeError, OSError) as x:
        v.log(f"cleanup on the VM: {x}")
    for what, fn in (("pipelines", lambda: v.s.silver in ("pipeline", "composite") and silver_pipeline.cleanup(v)),
                     ("principal", lambda: v.sp_id and destination.delete_principal(v.api, v.sp_id)),
                     ("query-based pipelines", lambda: [pipeline.delete(v.api, p) for p in v.qbc]),
                     ("snapshot files", lambda: v.exported and store_files(v)),
                     ("connection", lambda: v.conn and uc.delete_connection(v.api, v.conn)),
                     ("jdbc connection", lambda: v.s.snap == "jdbc" and uc.delete_connection(
                         v.api, snaps.apart(n.connection, "jdbc", "-"))),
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
                "MERGE on the SQL warehouse")
             + (" (--silver-by group: one table and history a table group, keyed by _source, in the run's schema)"
                if s.silver_by == "group" else " (a schema a source"
                + (f", split over {s.pipes} by crc32(name) % {s.pipes}, each its own step at once" if s.split else "")
                + ", views with _source in the run's schema)") + (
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
    return sources_of(v).run(v, modes.steps(v.s))


def vm_run(v: Vm, do: dict) -> None:
    """run on the VM's sources: the source, its export and producers, round 1, the snapshot, silver's rounds and
    the parts after them."""
    with round_trace(v, "setup"):
        v.go(f"{v.P} info >/dev/null 2>&1 || command -v podman >/dev/null")
        free_port(v)
        make_source(v)
        if do["source_only"]:   # --phase 0: the master built or found; the run's containers go with its cleanup
            return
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
            vm_app.make_plan(v)   # --plan: what each table gets in silver
            if do["gold"]:
                prepare_gold(v)
            trace(v, "1-at-T")
    if do["rounds"]:
        silver_rounds(v)
    if do["app"]:
        with round_trace(v, "app"):
            vm_app.rounds(v, run_silver, hook)
    if do["scale"]:
        with round_trace(v, "scale"):
            modes.scale(v, run_silver, schema_tables(v))
    if do["producers"]:
        with round_trace(v, "producers"):
            if not do["scale"]:
                time.sleep(60)   # --rounds 0 --phase 1: the producers only, a minute after they start
            modes.producers(v)


def synth_run(v: Vm, do: dict) -> None:
    """--synth: run()'s steps with synthetic sources: their files, schema and change log (synth_source.setup) in
    place of the source, its producers and export; then round 1, the snapshot contract and silver's rounds as run()
    has them."""
    with round_trace(v, "setup"):
        synth_source.setup(v)
        v.write("schema.tsv", tsv_of(v.file("schema.yaml")))
        v.keyed = {x.split("\t")[0] for x in v.read("schema.tsv").splitlines() if x.split("\t")[4] == "1"}
        if do["round1"]:
            round1(v)
        if do["snapshot"]:
            contract(v, False)
            v.extra = {db.i: snapshots(v, db.i) for db in v.dbs}
            trace(v, "1-at-T")
    if do["rounds"]:
        silver_rounds(v)


class VmSources:
    """A run's sources on the VM: its databases, their capture and producers. Each method calls the module's
    function by name when it runs (a test's patch of vm takes)."""
    on_vm = True   # containers, a run folder and producers on the VM (cleanup, leftovers, --keep's park)

    def run(self, v: Vm, do: dict) -> None:
        return vm_run(v, do)

    def round_(self, v: Vm, n: int, part: str) -> None:
        return vm_round(v, n, part)

    def schema(self, v: Vm) -> None:
        return vm_schema(v)

    def digests(self, v: Vm, spec: dict, tables: list, checksum) -> dict:
        return vm_digests(v, spec, tables, checksum)

    def later_rounds(self, v: Vm) -> list:
        return []

    @contextlib.contextmanager
    def reading(self, v: Vm, db):
        """Source db's database the one v.src reads while in it (then the first again)."""
        v.use(db.i)
        try:
            yield
        finally:
            v.use(1)

    def diff_side(self, v: Vm, db, t: str) -> tuple:
        """offending's source side of table t: (engine, relation, where, run) for checksum.diff, read in the VM."""
        qt = ("[", "]") if v.s.engine == "sqlserver" else (QUOTE.get(v.s.engine, '"'),) * 2

        def src(q: str) -> list:
            return [x.split("\t") for x in v.src(q + ";\n", srcq=True).splitlines()[1:] if x.strip()]
        return DIGEST[v.s.engine], f"{qt[0]}{t}{qt[1]}", "", src

    def gateway_entry(self, v: Vm, i: int, table: str) -> dict | None:
        return None


def synth_upto(v: Vm):
    """--synth: what a reader up to the complete position holds: the events every producer has landed (a slow one
    --synth-lag-rounds behind, a round's --synth-head share), as a predicate on the events (Landing.complete_sql);
    a gateway's: the last round written."""
    n = getattr(v, "synth_round", 0)
    return n if synth_source.gateway(v) else synth_source.landing(v).complete_sql(n, f"{v.T}.{synth_source.EVENTS}")


class SynthSources:
    """--synth: synthetic sources (synth_source), nothing on the VM: every method VmSources has, its own (not
    inherited, so a step added there can't run the VM's here)."""
    on_vm = False

    def run(self, v: Vm, do: dict) -> None:
        return synth_run(v, do)

    def round_(self, v: Vm, n: int, part: str) -> None:
        return synth_round_(v, n, part)

    def schema(self, v: Vm) -> None:
        return synth_schema(v)

    def digests(self, v: Vm, spec: dict, tables: list, checksum) -> dict:
        """The expected state after the last round written."""
        return synth_source.digests(v, spec, tables, synth_upto(v), checksum)

    @contextlib.contextmanager
    def reading(self, v: Vm, db):
        """Nothing to switch: every source's expected state is one query on the warehouse."""
        yield

    def diff_side(self, v: Vm, db, t: str) -> tuple:
        """offending's source side of table t: source db's rows of the expected state after the last round written
        (digests' upto), a query on the warehouse."""
        return "databricks", f"({synth_source.expected_sql(v, t, synth_upto(v))}) e", \
            f"_source = '{v.destp[db.i]}'", v.q

    def later_rounds(self, v: Vm) -> list:
        """--synth-rounds: rounds 3.. as round 2."""
        return [(f"round-{k}", lambda v, k=k: synth_round(v, k)) for k in range(3, v.s.synth_rounds + 1)]

    def gateway_entry(self, v: Vm, i: int, table: str) -> dict | None:
        """--synth-producer gateway: source i's table as its gateway's schema file gives it, else None."""
        return synth_source.gateway_entry(v, i, table)


VM_SOURCES, SYNTH_SOURCES = VmSources(), SynthSources()


def sources_of(v) -> VmSources | SynthSources:
    """The run's sources, as its settings say (--synth: synthetic)."""
    return SYNTH_SOURCES if v.s.synth else VM_SOURCES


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
    got = "" if not sources_of(v).on_vm else v.go(f"{v.P} ps -a --format '{{{{.Names}}}}' | grep -E "
                                    f"'^{n.prefix}-debezium[0-9]*-{n.epoch}(-s[0-9]+)?$' || true")
    v.producers = got.split()
    v.sp_id = destination.find_principal(v.api, n.principal)
    v.conn = n.connection
    v.snap_schemas = [n.snapshot_schema(i) for i in range(1, v.s.nsrc + 1)] + \
        ([n.shared_snapshot_schema()] if v.s.shared_snapshot else [])   # --cleanup takes the run's own flags
    v.exported = bool(object_store(v))   # it may have (--cleanup takes the run's own --snap flags)
    v.qbc = [p for i in range(1, v.s.nsrc + 1) for p in pipeline.find(v.api, n.snapshot_pipeline(i))] \
        if v.s.snap == "qbc" else []
    try:   # --dashboard's on its silver schemas, with the flag given again or not
        mine = {*silver_schemas(v), n.schema}   # an n:1 run's one is on its own schema
        v.dashboards = {s: d for s, d in dashboard.deployed(v.api, v.s.catalog, v.me).items() if s in mine}
    except Exception as x:  # noqa: BLE001 -- the rest is still cleaned up
        print(f"cleanup: the run's dashboards weren't looked up: {str(x)[:200]}", file=sys.stderr)


def main(argv: list[str] | None = None, round_hook=None) -> int:
    """round_hook: a function (round, catalog, run schema) called after rounds 1 to 3 (hook); with wants_vm, after
    every round and given v= too; its close(v), if it has one, before the cleanup (close_hook)."""
    sys.stdout.reconfigure(line_buffering=True)   # each claim as it's made, piped or redirected too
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
    silver.CLUSTER = s.silver_cluster
    silver.KEY_EQ = "=" if s.silver_key_equal else "<=>"
    silver.KEY_FILTER = s.silver_key_filter
    silver_history.ENDS = s.silver_history_ends
    if s.silver_log_slice not in log_slice.MODES:
        raise SystemExit(f"--silver-log-slice {s.silver_log_slice!r}: one of {', '.join(m or '(off)' for m in log_slice.MODES)}")
    log_slice.MODE, log_slice.MARGIN = s.silver_log_slice, s.silver_log_slice_margin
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
        close_hook(v)   # first: what the hook made reads the run's schema, and its lines go in the report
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
