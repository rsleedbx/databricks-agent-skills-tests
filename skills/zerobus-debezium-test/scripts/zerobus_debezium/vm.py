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

import contextlib
import os
import signal
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..")
SKILLS = os.path.join(SCRIPTS, "..", "..")
for dep in ("lfc-rest", "lfc-change-source", "lfc-source-contract", "lfc-source-cloud-vm", "lfc-source-statschema", "lfc-routing", "lfc-log-silver", "lfc-medallion"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))   # a checkout: the sibling skills' packages

from lfc_change_source import tracing  # noqa: E402
from lfc_change_source.engine import Warehouse  # noqa: E402
from lfc_log_silver import silver, history as silver_history, log_slice  # noqa: E402
from lfc_rest import Rest, target_catalog  # noqa: E402
from zerobus_debezium import (
    change_sources,
    harness_run,
    modes,
    names,
    outputs,
    producers,
    round_steps,
    run_claims,
    run_cleanup,
    schema_document,
    settings,
    silver_build,
    snapshot_export,
    snapshot_tables,
    source,
    source_changes,
    source_master,
    synth_source,
    vm_app,
)  # noqa: E402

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
    if s.placement and s.engine not in harness_run.COMPOSITE_ENGINES:
        return f"vm: --placement on {', '.join(harness_run.COMPOSITE_ENGINES)} only so far ({s.engine}: one capture a source)"
    if s.placement and s.sink != "zerobus":
        return "vm: --placement with --sink zerobus only so far (its servers are Debezium Servers)"
    for ok, what in ((s.silver in ("merge", "pipeline", "composite"), "--silver merge, pipeline or a --placement"), (s.sink == "zerobus" or s.engine in harness_run.KAFKA_ENGINES, "--sink zerobus (kafka: CockroachDB, YugabyteDB)"),
                     (s.schema_via == "volume" if s.engine in harness_run.SCHEMA_MODEL else
                      s.schema_via == "connection" or s.engine == "cockroachdb",
                      "--schema-via volume (the model)" if s.engine in harness_run.SCHEMA_MODEL else
                      "--schema-via connection (volume: CockroachDB's, read on the host)"),
                     (s.rounds in ("0", "3", "5") or s.rounds == "app" and s.app, "--rounds 0|3|5 (app: with --app)"),
                     (s.pipes == 1 or s.split, "PIPES=K with SPLIT=1 (FlowThrough keeps a schema's state in one table)"),
                     (s.plan == "none" or s.silver == "merge", "--plan with --silver merge"),
                     (not s.app or s.silver == "merge" and s.snap == "remote_query",
                      "--app with --silver merge and --snap remote_query (the read after the app made its tables)")):
        if not ok:
            return f"vm: {what} only; the rest is not supported yet"
    return ""


def run(v: harness_run.Vm) -> None:
    """The run's parts its settings take (modes.steps: --rounds 0, --phase 1 and 2 leave some out)."""
    return harness_run.sources_of(v).run(v, modes.steps(v.s))


def vm_run(v: harness_run.Vm, do: dict) -> None:
    """run on the VM's sources: the source, its export and producers, round 1, the snapshot, silver's rounds and
    the parts after them."""
    with round_steps.round_trace(v, "setup"):
        v.go(f"{v.P} info >/dev/null 2>&1 || command -v podman >/dev/null")
        producers.free_port(v)
        source_changes.make_source(v)
        if do["source_only"]:   # --phase 0: the master built or found; the run's containers go with its cleanup
            return
        change_sources.detect_fk_mode(v)
        if do["snapshot"]:
            snapshot_export.export_snapshot(v)
        client = producers.make_destination(v)
        producers.start_producers(v, client)
        outputs.diagram(v)   # what the run made: the source, its capture, the producer, Zerobus and bronze
        if do["snapshot"] and harness_run.exports_later(v):
            snapshot_export.export_csv(v)
        if do["round1"]:
            round_steps.round1(v)
        if do["snapshot"]:
            snapshot_export.snapshot_phase(v)
            v.extra = {db.i: snapshot_tables.snapshots(v, db.i) for db in v.dbs}
            vm_app.make_plan(v)   # --plan: what each table gets in silver
            if do["gold"]:
                silver_build.prepare_gold(v)
            schema_document.trace(v, "1-at-T")
    if do["rounds"]:
        round_steps.silver_rounds(v)
    if do["app"]:
        with round_steps.round_trace(v, "app"):
            vm_app.rounds(v, silver_build.run_silver, round_steps.hook)
    if do["scale"]:
        with round_steps.round_trace(v, "scale"):
            modes.scale(v, silver_build.run_silver, harness_run.schema_tables(v))
    if do["producers"]:
        with round_steps.round_trace(v, "producers"):
            if not do["scale"]:
                time.sleep(60)   # --rounds 0 --phase 1: the producers only, a minute after they start
            modes.producers(v)


def synth_run(v: harness_run.Vm, do: dict) -> None:
    """--synth: run()'s steps with synthetic sources: their files, schema and change log (synth_source.setup) in
    place of the source, its producers and export; then round 1, the snapshot contract and silver's rounds as run()
    has them."""
    with round_steps.round_trace(v, "setup"):
        synth_source.setup(v)
        v.write("schema.tsv", harness_run.tsv_of(v.file("schema.yaml")))
        v.keyed = {x.split("\t")[0] for x in v.read("schema.tsv").splitlines() if x.split("\t")[4] == "1"}
        if do["round1"]:
            round_steps.round1(v)
        if do["snapshot"]:
            snapshot_tables.contract(v, False)
            v.extra = {db.i: snapshot_tables.snapshots(v, db.i) for db in v.dbs}
            schema_document.trace(v, "1-at-T")
    if do["rounds"]:
        round_steps.silver_rounds(v)


class VmSources:
    """A run's sources on the VM: its databases, their capture and producers. Each method calls the module's
    function by name when it runs (a test's patch of vm takes)."""
    on_vm = True   # containers, a run folder and producers on the VM (cleanup, leftovers, --keep's park)

    def run(self, v: harness_run.Vm, do: dict) -> None:
        return vm_run(v, do)

    def round_(self, v: harness_run.Vm, n: int, part: str) -> None:
        return source_changes.vm_round(v, n, part)

    def schema(self, v: harness_run.Vm) -> None:
        return schema_document.vm_schema(v)

    def digests(self, v: harness_run.Vm, spec: dict, tables: list, checksum) -> dict:
        return run_claims.vm_digests(v, spec, tables, checksum)

    def later_rounds(self, v: harness_run.Vm) -> list:
        return []

    @contextlib.contextmanager
    def reading(self, v: harness_run.Vm, db):
        """Source db's database the one v.src reads while in it (then the first again)."""
        v.use(db.i)
        try:
            yield
        finally:
            v.use(1)

    def diff_side(self, v: harness_run.Vm, db, t: str) -> tuple:
        """offending's source side of table t: (engine, relation, where, run) for checksum.diff, read in the VM."""
        qt = ("[", "]") if v.s.engine == "sqlserver" else (harness_run.QUOTE.get(v.s.engine, '"'),) * 2

        def src(q: str) -> list:
            return [x.split("\t") for x in v.src(q + ";\n", srcq=True).splitlines()[1:] if x.strip()]
        return run_claims.DIGEST[v.s.engine], f"{qt[0]}{t}{qt[1]}", "", src

    def gateway_entry(self, v: harness_run.Vm, i: int, table: str) -> dict | None:
        return None


def synth_upto(v: harness_run.Vm):
    """--synth: what a reader up to the complete position holds: the events every producer has landed (a slow one
    --synth-lag-rounds behind, a round's --synth-head share), as a predicate on the events (Landing.complete_sql);
    a gateway's: the last round written."""
    n = getattr(v, "synth_round", 0)
    return n if synth_source.gateway(v) else synth_source.landing(v).complete_sql(n, f"{v.T}.{synth_source.EVENTS}")


class SynthSources:
    """--synth: synthetic sources (synth_source), nothing on the VM: every method VmSources has, its own (not
    inherited, so a step added there can't run the VM's here)."""
    on_vm = False

    def run(self, v: harness_run.Vm, do: dict) -> None:
        return synth_run(v, do)

    def round_(self, v: harness_run.Vm, n: int, part: str) -> None:
        return source_changes.synth_round_(v, n, part)

    def schema(self, v: harness_run.Vm) -> None:
        return schema_document.synth_schema(v)

    def digests(self, v: harness_run.Vm, spec: dict, tables: list, checksum) -> dict:
        """The expected state after the last round written."""
        return synth_source.digests(v, spec, tables, synth_upto(v), checksum)

    @contextlib.contextmanager
    def reading(self, v: harness_run.Vm, db):
        """Nothing to switch: every source's expected state is one query on the warehouse."""
        yield

    def diff_side(self, v: harness_run.Vm, db, t: str) -> tuple:
        """offending's source side of table t: source db's rows of the expected state after the last round written
        (digests' upto), a query on the warehouse."""
        return "databricks", f"({synth_source.expected_sql(v, t, synth_upto(v))}) e", \
            f"_source = '{v.destp[db.i]}'", v.q

    def later_rounds(self, v: harness_run.Vm) -> list:
        """--synth-rounds: rounds 3.. as round 2."""
        return [(f"round-{k}", lambda v, k=k: round_steps.synth_round(v, k)) for k in range(3, v.s.synth_rounds + 1)]

    def gateway_entry(self, v: harness_run.Vm, i: int, table: str) -> dict | None:
        """--synth-producer gateway: source i's table as its gateway's schema file gives it, else None."""
        return synth_source.gateway_entry(v, i, table)


VM_SOURCES, SYNTH_SOURCES = VmSources(), SynthSources()

VM_SOURCES, SYNTH_SOURCES = VmSources(), SynthSources()


def stopped(signum, frame):
    """SIGTERM or SIGHUP as Ctrl-C: the run's report and cleanup still run (main's finally)."""
    raise KeyboardInterrupt(signal.Signals(signum).name)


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
    v = harness_run.Vm(s, n, source.vm_run(s), api, wh, work, me)
    v.sources = SYNTH_SOURCES if s.synth else VM_SOURCES
    try:
        v.round_hook = round_hook or modes.hook_of(s.round_hook)
    except (ImportError, ValueError) as x:
        print(f"--round-hook {s.round_hook}: {x}", file=sys.stderr)
        return 2
    if epoch:
        run_cleanup.leftovers(v)
        run_cleanup.cleanup(v)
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
    except harness_run.Stop as x:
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
        round_steps.close_hook(v)   # first: what the hook made reads the run's schema, and its lines go in the report
        out = run_claims.report(v)
        print(out)
        if s.out:
            with open(s.out, "w") as f:
                f.write(out)
        outputs.perf_record(v)   # --perf-dir / LFC_PERF_DIR: the configuration and numbers, kept outside this repo
        run_cleanup.cleanup(v)
        import shutil
        shutil.rmtree(work, ignore_errors=True)
    return rc or (1 if v.failed else 0)


if __name__ == "__main__":
    sys.exit(main())
