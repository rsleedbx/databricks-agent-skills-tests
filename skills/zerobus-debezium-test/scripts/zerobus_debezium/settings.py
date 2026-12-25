"""settings: one end-to-end run's settings (source on a VM -> Debezium -> Zerobus -> bronze, silver, gold, rounds), as
command-line flags, and the combinations a run refuses before it creates anything.

    s = settings.parse(["--profile", "p", "--vm-ip", "10.0.0.4", "--engine", "postgres"])
    why = settings.check(s)   # "" or the reason (the caller prints it and exits 2)

Every mode here has a recorded run. The modes without one are refused by name: BRONZE=per-table, BRONZE=fanout
outside a placement, ON_DRIFT=fail, FKS=0.
"""
from __future__ import annotations

import argparse
import dataclasses
import os
import re
import sys
from dataclasses import dataclass

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "lfc-source-cloud-vm", "scripts"))   # a checkout
from lfc_vm import engines as vm_engines  # noqa: E402

from zerobus_debezium import snaps  # noqa: E402

ENGINES = ("cockroachdb", "yugabytedb", "postgres", "mysql", "sqlserver", "oracle", "db2", "informix")
# rounds 4 and 5 change the schema; these engines' capture needs more than an ALTER to follow one
NO_SCHEMA_CHANGE = ("oracle", "db2", "informix")
# ROUNDS=3 unless given: SQL Server's capture follows an ALTER through a new capture instance (vm.new_capture),
# not yet in a run of rounds 4 and 5
ROUNDS_3 = NO_SCHEMA_CHANGE + ("sqlserver",)
# where the schema comes from by default: the model (statschema's schema.yaml in the Volume) where no UC connection
# type reads the engine (vm.SCHEMA_MODEL); the others' through the run's UC connection
SCHEMA_VOLUME = ("db2", "informix")
DROP_FIELDS = "before,transaction,ts_ms,ts_us"   # keep ts_ns (silver's sequence) and source (the position)
DBZ_IMAGE = "quay.io/debezium/server:3.7.0.Final"
IFX_JDBC, IFX_CS = "15.0.1.4", "1.1.3"
SNAPS = tuple(snaps.WIRED["vm"])   # --snap's names (zerobus_debezium.snaps)
# the snapshots read after the change capture starts (a replay read: each key's last change wins over it), so before
# images are on by default and the schema comes through the connection they read through
REPLAY_SNAPS = ("remote_query", "qbc", "jdbc")
# the engines with SNAP=remote_query and before images (BEFORE): the registry's remote_query engines
VM_ENGINES = snaps.registry.engines("remote_query")
# the engines python -m zerobus_debezium.vm runs (Informix and Db2: SNAP=files, the schema from the model)
VM_RUNS = VM_ENGINES + ("informix", "db2")
DROPPED = {"bronze": ("per-table", "fanout"), "on_drift": ("fail",), "fks": ("0",)}


@dataclass(frozen=True)
class Settings:
    catalog: str = ""   # "": the workspace's default (vm.main resolves it: lfc_rest.target_catalog)
    profile: str | None = None
    engine: str = "cockroachdb"
    model: str = "shop"
    mix: int | None = None
    sf: float = 0.001
    empty: bool = False
    nsrc: int = 1
    rounds: str = "5"
    # the tables the change rounds touch (model-sql.py round --only, with their foreign key parents), comma-separated;
    # "": every table. The rest stay idle: a round with most tables unchanged (lfc-log-silver silver.idle)
    round_tables: str = ""
    app: str | None = None
    app_rounds: int = 2
    plan: str = "none"
    plan_change: bool = True
    pipes: int = 1
    silver: str = "pipeline"
    split: bool = False
    placement: str | None = None
    dbz_shards: int = 1
    move: bool = True
    move_table: str | None = None
    schema_via: str = "connection"
    sink: str = "zerobus"
    phase: int = 3
    keep: bool = False
    trace: bool = False
    round_hook: str | None = None
    wait: int = 180
    # the changes' wait grows with the sources: max(wait, wait_per_source x nsrc) (changes_wait). A round's changes
    # reach the log one source after another, behind each source's capture (SQL Server's capture job: one a
    # database, about 4 s a source a round at --one-database N=100); a check stops as soon as they're all there
    wait_per_source: int = 6
    silver_wait: int = 3600
    producer_wait: int = 900   # Kafka Connect: how long its connectors may take to be RUNNING
    feed_seconds: int = 30
    src_image: str = ""
    src_port: int = 30026
    dbz_image: str = DBZ_IMAGE
    drop_fields: str = DROP_FIELDS
    # the events carry the row before each update and delete (CockroachDB's include.diff, PostgreSQL's REPLICA
    # IDENTITY FULL on every table, MySQL's full row images; `before` not dropped), so history has each key's version
    # at T from a replay snapshot; on by default for one (REPLAY_SNAPS)
    before: bool = False
    enriched_properties: str | None = None
    dbz_extra: str = ""
    dbz_start_timeout_ms: int = 1800000
    dbz_start_wait: int = 300
    # MySQL's foreign key actions: apply (silver derives them) or logged (in the binlog); default by its version
    fk_actions: str | None = None
    diagram: bool = True
    dashboard: bool = True   # the FlowThrough dashboard on each silver schema, after the first silver round (every
    # engine; --no-dashboard: none)
    # the first silver rounds (that many: 1 or 2, ROUNDS=3 or 5; round 3's checks and the move need the pinned plan) by
    # flowthrough.observe: each keyed table a view, its proposed route recorded; round <observe>+1 pins the plan
    observe: int = 0
    # a perf/runs folder with record.sh one level up (else LFC_PERF_DIR): the run's configuration and numbers there
    perf_dir: str | None = None
    prefix: str | None = None
    warehouse: str | None = None
    sp_client_id: str | None = None
    sp_secret_file: str | None = None
    vm_ip: str | None = None
    lima: str | None = None
    vm_user: str = "azureuser"
    ssh_key: str = "~/.ssh/lfc_test_rsa"
    vm_retry_min: int = 120   # how long ssh is tried again while it can't connect (source.retry_waits)
    podman: str = "podman --remote --url unix:///run/podman/podman.sock"
    out: str | None = None
    bronze: str = "shared"
    snap: str = "files"
    snap_store_file: str | None = None
    snap_location: str | None = None
    on_drift: str = "record"
    fks: str = "1"
    # SQL Server: the source an Always On availability group of two nodes (CLUSTER_TYPE NONE, synchronous commit); the
    # changes made on the primary, Debezium and the UC connection (schema, snapshot) on the readable secondary
    ag: bool = False
    # SQL Server: every source a schema of one database (the model's name; source i's schema <model><i>), one Debezium
    # Server reading them all, CDC's one capture job; else a database a source, a Debezium Server each
    one_database: bool = False
    # --snap jdbc: the notebook the snapshot job runs (default /Users/<me>/jdbc_snapshot) and the lfc_change_source
    # wheel or archive it installs
    jdbc_notebook: str | None = None
    # the routing plan's small tables' size (Policy.snapshot_small_bytes): this size or less, remote_query; bigger, the
    # run's --snap (qbc, jdbc); default routing's (1 GiB)
    small_max_bytes: int | None = None
    change_source_package: str | None = None
    # silver by source (each source its own silver schema, the n:1 views over them) or by group (one silver table and
    # one history a table group in the run's own schema, every source a member, each from its own position); not
    # given: settled at the first silver round (vm.settle_silver_by: by_group, and every table makes a group)
    silver_by: str = ""
    # silver's merge, history and shared tables clustered by their key (lfc_log_silver silver.CLUSTER); off: as built
    silver_cluster: bool = False
    # silver's MERGEs match keys with = instead of <=> (lfc_log_silver silver.KEY_EQ): key columns never NULL
    silver_key_equal: bool = False
    # a history MERGE names up to this many touched keys as literals on the target (lfc_log_silver silver.KEY_FILTER;
    # 0: off): the warehouse skips the files whose key ranges miss them
    silver_key_filter: int = 0
    # each history kept as an append-only versions table and a narrow ends table the round MERGEs, <t>__history a view
    # joining them (lfc_log_silver history.ENDS): a round rewrites only the ends' files
    silver_history_ends: bool = False
    # the change log read once a round into a slice the round's reads take (lfc_log_silver log_slice.MODE): "" off,
    # "round" the slice made anew from the whole log, "files" kept and MERGEd from the log files written since its
    # last read, less --silver-log-slice-margin seconds (a file written before a read began can commit after it)
    silver_log_slice: str = ""
    silver_log_slice_margin: int = 600
    # SILVER=pipeline: each pipeline continuous (it runs on; a round waits until its change flows have caught up with
    # the log) rather than triggered (a round starts an update and waits for it to end)
    silver_continuous: bool = False
    # the change log partitioned by table ("table": lfc_change_source producer.zerobus_log_sql by_table) instead of
    # clustered by destination: an AUTO CDC change flow (SILVER=pipeline) reads only its table's files
    log_partition: str = ""
    # SQL Server: a source master on the VM's JuiceFS (/mnt/jfs/masters/vm/<name>): the source set up once (each
    # node's data filled, triggers and change capture on, in the group; the checks' read-backs), cloned for each run
    # that names it (zerobus_debezium.source_master); a run whose master isn't there builds it. "": set up every run
    source_master: str = ""
    # SQL Server: each database's capture job on "maxtrans,maxscans,pollinginterval" (sys.sp_cdc_change_job; the job
    # restarted on them) once set up, before round 1; "": as the source has it (defaults 500, 10, 5). Read back
    # either way (capture-job)
    capture_job: str = ""
    # SNAP=files: every source's snapshot of a table in one table of <schema>_snap, by _source (a table group's shared
    # snapshot), not one a source in <schema>_snap<i>
    shared_snapshot: bool = False
    # --shared-snapshot: source i loaded again, the others left as they are: its T' and files taken after round 1, put
    # in after round 2 (its rows swapped in the shared snapshot, its merged rows deleted, its position and floor moved
    # back to T'), so round 3's checks need round 2's changes to it read again from the log. 0: none
    reload_source: int = 0
    # synthetic sources (zerobus_debezium.synth_source, lfc_change_source.synth_sql) instead of the VM's database,
    # Debezium and Zerobus: the model at SF for every source, written in SQL on the warehouse; no VM used
    synth: bool = False
    synth_seed: int = 0   # --synth: the values' seed (the same seed, the same rows)
    # --synth: a round's events a table a source (lfc_change_source synth_sql.Spec): new keys (rising, past the
    # snapshot's), snapshot keys updated (spread by hash), keys the round before created updated (from round 2)
    synth_creates: int = 3
    synth_snapshot_updates: int = 1
    synth_recent_updates: int = 0
    # --synth --phase 2: rounds after silver's first (2: round 2 only; more: rounds 3.. like round 2, no gold)
    synth_rounds: int = 2
    # silver's round tables OPTIMIZEd after every k-th round (0: never); with --silver-cluster it reclusters them
    silver_optimize_every: int = 0
    # --synth: a file of table<TAB>rows, each source's rows a table (a real fill's counts-<i>.tsv); "": the model's rule
    synth_rows: str = ""
    # --synth: a shape file (synth_source.read_shape): the tables (a model table's columns each, copies to make up a
    # count), rows, row widths and events a round a tenant are its, not the model's at --sf
    synth_shape: str = ""
    # --synth: <catalog>.<schema> of a source master, every run's snapshot files kept (synth_source: a source's files
    # are the same in every run of the same generating SQL, whatever N): a run writes only the sources it lacks, and
    # its snapshot is loaded from there. "": each run writes all of them into its own volume
    synth_master: str = ""
    # --synth: what the sources' producer writes: zerobus (the change log, directly, as Debezium's Zerobus sink) or
    # gateway (each gateway's staging, its own volume: schema files and a round's change files, landed into the log
    # each round by land.gateway_keyed, as a Lakeflow Connect gateway's)
    synth_producer: str = "zerobus"
    synth_gateways: int = 1   # --synth-producer gateway: how many, source i on gateway (i - 1) % SYNTH_GATEWAYS
    # --synth-producer zerobus: a table's round through this many producers (a key's events in one), each its own
    # commits, partition number and completeness marks; the log read up to the smallest of their newest
    # (lfc_change_source synth_source.Landing, CdcLog.producer). 1: one producer, as before
    synth_producers: int = 1
    # --synth-producers > 1: the last producer lands each round this many rounds after the others (0: balanced; more:
    # skewed, a slow partition); silver is checked against the state every producer has landed (Landing.complete)
    synth_lag_rounds: int = 0
    # --synth-producer zerobus, one producer: the percent of a round's positions landed when it's written, the rest
    # with the next round (100: all; less: a round's read falls inside its burst, synth_source.Landing.head)
    synth_head: int = 100
    # --synth-producer zerobus: the percent of each batch landed with the round before landed again with this one, at
    # its positions (at-least-once after a producer's restart; 0: none)
    synth_replay: int = 0
    # --synth-producer zerobus, one producer: the percent of keys whose round's events land with the next round,
    # below positions already landed (synth_source.Landing.late); silver's tables, table groups, shared groups and
    # histories read with a lookback of a round (CdcLog.late), checked against every landed event
    synth_late: int = 0
    # --synth: tables one transaction writes, comma-separated ("*": every table): their events of a source and order
    # in the round share one position and land in one statement (synth_sql.Spec.txn); "": none
    synth_txn: str = ""
    # --synth: hot keys, SYNTH_HOT_SHARE percent of a round's snapshot updates on a table's first SYNTH_HOT_KEYS keys
    synth_hot_keys: int = 0
    synth_hot_share: int = 0
    # --synth: a busy table, <table>:<factor>, its snapshot updates a round that many times the others' ("": even)
    synth_busy: str = ""
    # --synth-producer zerobus: the position kind the events carry (synth_sql.POSITIONS), read back as that kind
    # (cdc_log.SEQUENCES); change_lsn: SQL Server's
    synth_position: str = "change_lsn"
    # --synth-producer gateway: how the gateways capture each table: cdc (every change), ct (change tracking: each
    # key's net change a read) or split (ct for the tables that don't grow, the dimensions; cdc for those that do,
    # the busy facts). A table without a primary key is cdc either way (change tracking needs one)
    synth_capture: str = "cdc"
    # --synth: the source engine whose events the sources' look like (synth_sql.Spec.engine: SQLSERVER, POSTGRESQL,
    # MYSQL, ORACLE): a gateway's cursor grammar, operations and delete columns, Debezium's source block and
    # idempotency_key; pair it with that engine's --synth-position (lsn, change_lsn, binlog, scn_rs). "": synth's own
    synth_engine: str = ""


def changes_wait(s: Settings) -> int:
    """Seconds a check waits for a round's changes in the log: --wait, or --wait-per-source a source when more."""
    return max(s.wait, s.wait_per_source * s.nsrc)


def _flag(f: dataclasses.Field) -> str:
    return "--" + f.name.replace("_", "-")


def _parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="zerobus-debezium-vm", description=__doc__.split("\n\n")[0], allow_abbrev=False)
    for f in dataclasses.fields(Settings):
        if f.type == "bool":
            ap.add_argument(_flag(f), action=argparse.BooleanOptionalAction, default=None)
        elif f.name == "engine":
            ap.add_argument(_flag(f), choices=ENGINES, default=None)
        else:
            kind = {"int": int, "float": float, "int | None": int}.get(f.type, str)
            ap.add_argument(_flag(f), type=kind, default=None)
    return ap


def parse(argv: list[str]) -> Settings:
    """The settings of argv; what isn't given is the engine's default."""
    given = {k: v for k, v in vars(_parser().parse_args(argv)).items() if v is not None}
    e = given.get("engine", Settings.engine)
    d: dict = {"src_image": vm_engines.get(e).image,
               "rounds": "3" if e in ROUNDS_3 else "5",
               "sink": "kafka" if e == "yugabytedb" else "zerobus",
               # remote_query reads through the connection, so the schema comes through it too
               "schema_via": "volume" if e in SCHEMA_VOLUME and given.get("snap") not in REPLAY_SNAPS or given.get("lima")
               else "connection"}
    if e == "cockroachdb":
        d["drop_fields"] = DROP_FIELDS + ",source"   # CockroachDB's events: silver sequences them by ts_ns
    if e in VM_ENGINES:
        d["before"] = given.get("snap", Settings.snap) in REPLAY_SNAPS
    if e == "informix":   # Debezium Server has the Informix connector, not its driver and client: an image with them
        d["dbz_image"] = f"localhost/debezium-server-ifx:3.7.0-{IFX_JDBC}-{IFX_CS}"
    if given.get("app"):
        d.update(rounds="app", model=given["app"], plan="auto")
    if given.get("mix"):
        d["model"] = f"mix{given['mix']}"
    s = Settings(**{**d, **given})
    if s.before:   # the before images are kept
        s = dataclasses.replace(s, drop_fields=",".join(f for f in s.drop_fields.split(",") if f != "before"))
    if s.rounds == "0" and s.phase > 2:
        s = dataclasses.replace(s, phase=2)   # no rounds: nothing for gold to follow
    if s.placement:
        s = dataclasses.replace(s, silver="composite", move=False)   # the placement says each group's silver
    return s


def by_group(s: Settings) -> bool:
    """Silver by table group by default where a run tested it covers all the run's settings do: several sources,
    SILVER=merge, no SPLIT, PLACEMENT or OBSERVE; ROUNDS 0, 3 or 5 (the schema changes and the checkpoint too:
    docs/design-n1-silver.md S6). The tables decide the rest
    (vm.settle_silver_by); lfc-fanin's by_group is the same rule."""
    return (s.nsrc > 1 and s.silver == "merge" and not (s.split or s.placement or s.observe)
            and s.rounds in ("0", "3", "5"))


def check(s: Settings) -> str:
    """The reason these settings can't run, or ''."""
    for k, values in DROPPED.items():
        v = str(getattr(s, k))
        if v in values:   # (a placement's own bronze is its fan-out, with BRONZE=shared)
            return f"{k.upper()}={v}: dropped (no recorded run)"
    if not (s.vm_ip or s.lima):
        return "set --vm-ip (a cloud VM) or --lima (a local Lima instance with Podman)"
    if not re.fullmatch(r"[a-z0-9]+", s.model):
        return "MODEL: lowercase letters and digits"
    if s.nsrc < 1:
        return "NSRC: 1 or more"
    if s.fk_actions and (s.fk_actions not in ("apply", "logged") or s.engine != "mysql"):
        return "FK_ACTIONS: apply or logged, with --engine mysql"
    if s.app and (s.app != "mautic" or s.engine != "mysql"):
        return "APP: mautic on mysql only so far"
    if s.phase not in (0, 1, 2, 3):
        return "PHASE: 0 (the source only), 1 (bronze), 2 (silver) or 3 (gold and every round)"
    if s.phase == 0 and not s.source_master:
        return "PHASE=0: with --source-master (the source set up, or its master checked, for later runs)"
    if s.rounds not in ("0", "3", "5", "app"):
        return "ROUNDS: 0 (no changes), 3 (no schema changes) or 5"
    if s.observe and (not 0 < s.observe <= 2 or s.rounds not in ("3", "5") or s.observe >= s.phase
                      or s.plan != "none"):
        return "OBSERVE: 1 or 2, with ROUNDS=3 or 5, no PLAN, and a later round that pins the plan (PHASE=2: 1; " \
               "round 3's history checks, the move, a plan's and the app's checks need the pinned plan)"
    if s.pipes > 1 and s.rounds != "0" and not (s.silver in ("merge", "pipeline") and s.split):
        return "PIPES>1: with ROUNDS=0 or SPLIT=1 only; the rest is not supported yet"
    if s.silver not in ("pipeline", "merge", "composite"):
        return "SILVER: pipeline or merge"
    if s.split and not (s.pipes > 1 and (s.silver == "merge" or s.silver == "pipeline" and s.rounds != "0")):
        return "SPLIT: PIPES>1 with SILVER=merge or pipeline only; the rest is not supported yet"
    if s.placement:
        if not os.path.isfile(s.placement):
            return f"PLACEMENT: no file {s.placement}"
        if s.pipes != 1 or s.split or s.rounds != "5" or s.dbz_shards > 1:
            return "PLACEMENT: with PIPES=1, SPLIT=0, ROUNDS=5 and no DBZ_SHARDS (the placement says the rest)"
    if s.engine in NO_SCHEMA_CHANGE and s.rounds == "5":
        return f"{s.engine}: ROUNDS=3 so far (its capture needs more than an ALTER to follow a schema change)"
    if s.dbz_shards > 1 and not (s.engine == "cockroachdb" and s.sink == "zerobus"):
        return "DBZ_SHARDS: CockroachDB with Debezium Server only (YugabyteDB would need a slot per shard)"
    if s.sink not in ("zerobus", "kafka"):
        return "SINK: zerobus or kafka"
    if s.schema_via == "volume" and s.engine in ("postgres", "yugabytedb"):   # (Lima's default: Databricks can't
        return (f"SCHEMA_VIA=volume: {s.engine}'s schema comes through the connection so far"    # reach it)
                + (", which a Lima VM can't serve: use a cloud VM" if s.lima else ""))
    if s.engine == "yugabytedb" and s.sink == "kafka" and (s.before or s.snap == "remote_query"):
        return ("yugabytedb: BEFORE and SNAP=remote_query with --sink zerobus only (the Kafka Connect route has "
                "neither): not supported yet")
    if s.before and s.engine not in VM_ENGINES:
        return ("BEFORE: CockroachDB (include.diff), PostgreSQL and YugabyteDB (REPLICA IDENTITY FULL), MySQL "
                "(binlog_row_image=FULL), SQL Server (CDC's update and delete rows) and Oracle (every column "
                "logged) only so far")
    why = snaps.refused("vm", s.snap, s.engine)
    if why:
        return why
    if s.snap == "object_store":
        if not re.fullmatch(r"/[\w./-]+", s.snap_store_file or "", re.ASCII):
            return ("SNAP=object_store: --snap-store-file /<path on the VM>, a 0600 file with the bucket's URI and "
                    "its credential (azure-blob://, s3:// or gs://), made into the source's external connection there")
        if not re.fullmatch(r"(abfss|s3|gs)://[\w.@-]+(/[\w.@/-]*)?", s.snap_location or "", re.ASCII):
            return ("SNAP=object_store: --snap-location abfss:// | s3:// | gs://, the same folder as Databricks "
                    "reads it, under a UC external location the run's user can make an external volume on")
    elif s.snap_store_file or s.snap_location:
        return "--snap-store-file, --snap-location: with SNAP=object_store"
    if s.snap == "jdbc" and not s.change_source_package:
        return "SNAP=jdbc: --change-source-package <the lfc_change_source wheel or archive the snapshot job installs>"
    if s.one_database and (s.engine != "sqlserver" or s.sink != "zerobus" or s.dbz_shards > 1 or s.placement):
        return ("ONE_DATABASE: SQL Server with Debezium Server, one server (no DBZ_SHARDS or PLACEMENT) only so far")
    if s.shared_snapshot and (s.snap != "files" or s.silver_by == "source" or not (by_group(s) or s.silver_by == "group")):
        return ("SHARED_SNAPSHOT: SNAP=files with silver a group (by_group's settings, not SILVER_BY=source) only so "
                "far: a source's own silver reads its snapshot table whole")
    if s.reload_source and (not s.shared_snapshot or s.phase < 3 or not 0 < s.reload_source <= s.nsrc
                            or s.engine not in ("mysql", "sqlserver", "oracle", "informix", "db2")):
        return ("RELOAD_SOURCE: a source 1..NSRC with --shared-snapshot and PHASE=3 (round 3 after the reload), on an "
                "engine whose files export.py writes (export_csv) only so far")
    if s.synth and (s.engine != "sqlserver" or not s.one_database or s.snap != "files" or s.phase not in (1, 2)
                    or s.reload_source or s.app or s.mix or s.rounds != "3"):
        return ("SYNTH: SQL Server's shape (--engine sqlserver --one-database --snap files), --phase 1 or 2, a model "
                "(not --app or --mix), no --reload-source only so far: rounds 1 and 2 are written, round 3 restarts "
                "producers it doesn't have")
    if (s.synth_rounds != 2 or s.synth_creates != 3 or s.synth_snapshot_updates != 1 or s.synth_recent_updates) \
            and (not s.synth or s.phase != 2 or s.synth_rounds < 2 or not 0 <= s.synth_creates < 1000
                 or s.synth_snapshot_updates < 0 or s.synth_recent_updates < 0):
        return ("SYNTH_ROUNDS, SYNTH_CREATES, SYNTH_SNAPSHOT_UPDATES, SYNTH_RECENT_UPDATES: with --synth --phase 2; "
                "rounds 2 or more, creates 0 to 999, updates 0 or more")
    if s.synth_shape and (not s.synth or s.synth_rows):
        return "SYNTH_SHAPE: with --synth, not with --synth-rows (the shape gives the rows)"
    if s.synth_producer not in ("zerobus", "gateway") or (s.synth_producer == "gateway" and (
            not s.synth or s.log_partition or not 1 <= s.synth_gateways <= s.nsrc)) or (
            s.synth_producer == "zerobus" and s.synth_gateways != 1):
        return ("SYNTH_PRODUCER: zerobus or gateway (with --synth, no LOG_PARTITION: the landed log is clustered by "
                "destination); SYNTH_GATEWAYS: 1 to NSRC, with gateway")
    if s.synth_producers < 1 or s.synth_lag_rounds < 0 or ((s.synth_producers > 1 or s.synth_lag_rounds) and (
            not s.synth or s.synth_producer != "zerobus" or (s.synth_lag_rounds and s.synth_producers < 2)
            or s.synth_lag_rounds >= s.synth_rounds)):
        return ("SYNTH_PRODUCERS, SYNTH_LAG_ROUNDS: with --synth and --synth-producer zerobus; producers 1 or more, a "
                "lag needs 2 producers or more and fewer rounds of lag than --synth-rounds")
    from lfc_change_source.synth_sql import POSITIONS
    ENGINES = ("SQLSERVER", "POSTGRESQL", "MYSQL", "ORACLE")
    zb = s.synth and s.synth_producer == "zerobus"
    if (s.synth_head != 100 or s.synth_replay or s.synth_late or s.synth_position != "change_lsn") and not zb:
        return "SYNTH_HEAD, SYNTH_REPLAY, SYNTH_LATE, SYNTH_POSITION: with --synth and --synth-producer zerobus"
    if s.synth_late and (not 0 < s.synth_late < 100 or s.synth_head < 100 or s.synth_producers > 1
                         or s.silver != "merge" or s.synth_position in ("hlc", "scn_rs")):
        return ("SYNTH_LATE: 1 to 99 percent, with one producer landing whole rounds, --silver merge (its lookback, "
                "CdcLog.late) and a number position kind")
    if not 1 <= s.synth_head <= 100 or (s.synth_head < 100 and s.synth_producers > 1) or not 0 <= s.synth_replay <= 100:
        return "SYNTH_HEAD: 1 to 100 (below 100 with one producer); SYNTH_REPLAY: 0 to 100"
    if s.synth_position not in POSITIONS:
        return f"SYNTH_POSITION: one of {', '.join(POSITIONS)}"
    if (s.synth_txn or s.synth_hot_keys or s.synth_hot_share or s.synth_busy) and not s.synth:
        return "SYNTH_TXN, SYNTH_HOT_KEYS, SYNTH_HOT_SHARE, SYNTH_BUSY: with --synth"
    if s.synth_hot_keys < 0 or not 0 <= s.synth_hot_share <= 100 or bool(s.synth_hot_keys) != bool(s.synth_hot_share):
        return "SYNTH_HOT_KEYS, SYNTH_HOT_SHARE: both or neither; keys 1 or more, a share 1 to 100 percent"
    if s.synth_busy and not re.fullmatch(r"[^:,]+:[1-9][0-9]*", s.synth_busy):
        return "SYNTH_BUSY: <table>:<factor>, the factor a whole number 1 or more"
    if s.synth_engine and (not s.synth or s.synth_engine.upper() not in ENGINES):
        return f"SYNTH_ENGINE: with --synth, one of {', '.join(ENGINES)}"
    if s.synth_engine and s.synth_capture == "split":   # CT's digits and CDC's ~v cursors in one member's position
        return "SYNTH_ENGINE: with --synth-capture cdc or ct (split mixes two cursor grammars under one position)"
    if s.synth_capture not in ("cdc", "ct", "split") or (s.synth_capture != "cdc" and s.synth_producer != "gateway"):
        return ("SYNTH_CAPTURE: cdc, ct or split; ct and split with --synth-producer gateway only (Debezium's SQL Server "
                "connector reads CDC only)")
    if s.silver_optimize_every < 0:
        return "SILVER_OPTIMIZE_EVERY: 0 (never) or a round count"
    if s.synth_master and (not s.synth or not re.fullmatch(r"[A-Za-z0-9_]+\.[A-Za-z0-9_]+", s.synth_master)):
        return "SYNTH_MASTER: with --synth, a <catalog>.<schema> (letters, digits, _)"
    if s.capture_job and (s.engine != "sqlserver" or not re.fullmatch(r"\d+,\d+,\d+", s.capture_job)):
        return "CAPTURE_JOB: SQL Server only, maxtrans,maxscans,pollinginterval (for example 500,10,5)"
    if s.silver_by not in ("", "source", "group"):
        return "SILVER_BY: source or group"
    if s.silver_by == "group" and (s.silver not in ("merge", "pipeline") or s.split or s.placement or s.observe):
        return ("SILVER_BY=group: SILVER=merge (a table group's one silver table kept by the plan's cells) or pipeline "
                "(one AUTO CDC pipeline, n:1), without SPLIT, PLACEMENT or OBSERVE only so far")
    if s.log_partition not in ("", "table"):
        return "LOG_PARTITION: table (or none)"
    if s.silver_continuous and s.silver != "pipeline":
        return "SILVER_CONTINUOUS: SILVER=pipeline (its AUTO CDC pipelines) only"
    if s.silver == "pipeline" and s.silver_by == "group" and s.silver_log_slice:
        return "SILVER_LOG_SLICE: MERGE's reads; SILVER=pipeline's flows stream the log"

    if s.ag and (s.engine != "sqlserver" or s.schema_via != "connection" or s.sink != "zerobus"):
        return ("AG: SQL Server with Debezium Server, its schema through the connection (the connection and Debezium "
                "read the secondary) only")
    if s.sp_client_id and not (s.sp_secret_file and os.access(os.path.expanduser(s.sp_secret_file), os.R_OK)):
        return "SP_CLIENT_ID needs SP_SECRET_FILE, a readable file with the OAuth secret"
    return ""


def main(argv: list[str] | None = None) -> int:
    s = parse(sys.argv[1:] if argv is None else argv)
    why = check(s)
    if why:
        print(why, file=sys.stderr)
        return 2
    print(dataclasses.asdict(s))
    return 0


if __name__ == "__main__":
    sys.exit(main())

