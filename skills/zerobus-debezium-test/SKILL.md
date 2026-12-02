---
name: zerobus-debezium-test
description: "Test database change data capture through Debezium Server's Zerobus sink: CockroachDB in Podman on a cloud VM, a snapshot as of T into a Volume, Debezium Server 3.7 streaming the changes from T through Zerobus into one append-only bronze change log, and silver AUTO CDC tables built from the source schema read through a UC connection. Checks that silver equals the source after inserts, updates and deletes, records the versions, and cleans up. Silver is kept both ways, current rows (SCD type 1) and every version (SCD type 2), checked against the source's own changefeed. Then gold, a materialized view, and three harder rounds: Debezium killed and restarted, a column added, and a column dropped and another retyped. Phases 1 to 3 of the Debezium -> Zerobus -> bronze -> silver -> gold test."
parent: lfc-source-cloud-vm
---

# Debezium -> Zerobus -> bronze -> silver -> gold

[scripts/debezium-zerobus.sh](scripts/debezium-zerobus.sh) runs the whole test from your laptop. It drives a cloud VM over SSH, and the VM runs the source database and Debezium Server in Podman. Debezium pushes each change to Zerobus, which appends it to one change-log Delta table for all source tables. Debezium needs only outbound 443 to the Zerobus endpoint. Phase 2 adds a snapshot as of T, taken with `EXPORT INTO PARQUET` and copied into a Volume, and a silver pipeline. The pipeline is generated from the source's schema, read through a UC connection, so serverless reaches CockroachDB on `CRDB_PORT`. Phase 3 adds gold and rounds 3 and 4. `PHASE=1` stops after bronze, `PHASE=2` after silver.

This isn't Lakeflow Connect. It's for sources Lakeflow Connect doesn't cover, or for teams that want the change log itself as an append-only bronze table.

## What it creates, and removes at the end

The Databricks objects and VM containers a run creates, with their names, and what removes each one: [references/resources.md](references/resources.md).

The OAuth secret is never printed. It goes from the CLI's response into Debezium's `application.properties` in 0600 temp files, on the laptop and on the VM, which are deleted when the run ends. `KEEP=1` keeps everything for a look afterwards.

## Models

One canonical `schema.yaml` per model (statschema's format, **lfc-source-statschema**) drives the whole run, and no script names a table or a column. `MODEL=<name>` reads [models/](models/)`<name>.yaml`, or **lfc-source-statschema**'s `schemas/<name>.yaml` (`tpcb`, `tpcc`, `tpch`, `tpcds`, `tpce`, `tpcdi`). `shop`, the default, is [models/shop.yaml](models/shop.yaml). `SF` (default 0.001) scales the TPC models' `row_count_per_sf`.

| Step | Script |
|---|---|
| Size it, and tag each column for the data generator | **lfc-source-statschema** `shape.py --sf $SF` |
| The DDL | **lfc-source-statschema** `ddl.py --dialect cockroachdb` or `postgres` |
| Fill it, before T | **lfc-source-datagen** `fill.py pg`, in a container on the run's Podman network |
| The changes of rounds 1 to 3, the schema changes of rounds 4 and 5, and the queries every check compares | [scripts/model-sql.py](scripts/model-sql.py) |
| Silver | [scripts/silver-from-schema.py](scripts/silver-from-schema.py), from the canonical schema read back from the source |
| Gold | `models/<name>-gold.sql`, when there is one: `-- name:`, `-- cluster_by:`, `-- comment:` header lines and a query on the model's tables. No file, no gold claims |

The workload each round runs, what rounds 1 to 3 and 4 and 5 change, and how both sides are rendered for comparison: [references/rounds.md](references/rounds.md).

## What a production pipeline meets

Behaviors the tests found in the sources, Debezium, and the bronze and silver layers, each with the fix the harness uses and the combination it applies to: [references/production-findings.md](references/production-findings.md).

## Many sources, bronze layouts, schema drift

Many sources (`NSRC`): the producers, the bronze layouts (`shared`, `fanout`, `per-table`), moving a table, and schema drift with its evolution: [references/many-sources.md](references/many-sources.md).

## Many tables: silver by pipeline or by MERGE

`MIX=N` builds N tables from copies of the TPC models (`scripts/mix-models.py`: `tpcb001_branch` ... `tpcdi085_DimMessage`, 95 tables a copy). The settings for this test:

| Setting | What it does |
|---|---|
| `EMPTY=1` | Creates the tables with no rows (no fill.py, and the datagen tags are left out of the DDL) |
| `FKS=0` | Leaves the foreign keys out: CockroachDB takes much longer to add a foreign key than to create a table |
| `ROUNDS=0` | No changes. The run stops after the snapshot and silver's first update, then checks every silver table at once (columns and row counts against the source), times a second update with nothing new, and checks that each producer is streaming |
| `PIPES=K` | K silver pipelines (or K MERGE jobs), each with the tables of `crc32(name) % K` |
| `SPLIT=1` | With `SILVER=merge` and `PIPES=K`: job k writes its silver tables to their own schema, `<S>_s<k>` (bronze and the volume stay in `<S>`) |
| `SILVER=merge` | Silver without a pipeline: `scripts/merge-silver.py` as a serverless job, with MERGE instead of AUTO CDC (`BRONZE=shared` only so far) |
| `DBZ_SHARDS=K` | K Debezium Servers per source, each with the tables of `crc32(name) % K`, started one at a time (each waits up to `DBZ_START_WAIT` s for the one before) |

`ROUNDS=0 PHASE=1` runs the producers only.

`SILVER=merge`, the table counts measured on the Azure VM, the producer limit, and the composite placement file: [references/many-tables.md](references/many-tables.md).

## MySQL and an application's schema (`SOURCE=mysql APP=mautic`)

Foreign key actions that MySQL through 9.5 and MariaDB don't log, how silver applies them, and the Mautic test: [references/mysql-mautic.md](references/mysql-mautic.md).

## PostgreSQL, SQL Server, Oracle, Db2, Informix and MySQL with the TPC models (`SOURCE=pg`, `mssql`, `oracle`, `db2`, `informix`, `mysql`)

Each engine's change capture, T and sequence, snapshot, rounds, and what the tests found in its clients and types: [references/engines.md](references/engines.md).

PostgreSQL also runs through `python -m zerobus_debezium.vm --engine postgres --silver merge --snap remote_query`, with before images (every table `REPLICA IDENTITY FULL`) on by default, so a keyless table is kept by its whole row. `--snap files` is COPY ... CSV of every table right after the slot, before the producers start; `--snap qbc` is a query-based pipeline through the run's UC connection, after round 1, with before images on, as for remote_query.
Oracle does too, with `--engine oracle` and the same flags, for 3 rounds (LogMiner's online catalog doesn't follow a schema change). Every column is logged, so the events carry before images. The schema and the rows are read through an ORACLE connection on the PDB. Each unbounded string becomes `VARCHAR2(4000)`, because LogMiner sends no CLOB value.

Informix also runs through `python -m zerobus_debezium.vm --engine informix --silver merge --model tpch` (`--snap files`, 3 rounds, as the shell): its schema is the model in Informix's names, and its snapshot is export.py's CSV files, read once Debezium streams. The `shop` model's strings have no length, which Informix makes `LVARCHAR(32739)`: two in one table pass its row size (error -499).

Db2 also runs through `python -m zerobus_debezium.vm --engine db2 --silver merge --model tpcb` (`--snap files`, 3 rounds, as the shell): one database, LFCDB, a schema a source; its schema is the model in Db2's upper-case names, and its snapshot is export.py's CSV files through ibm-db, still at T (nothing writes before round 1). The `shop` model's strings have no length, which Db2 makes `CLOB(1M)`: ASN capture can't write a LOB to its change table (SQLCODE -804), stops, and no event comes. `tpch`'s fill fails on Db2 (SQL0138N in fill.py's CUSTOMER and SUPPLIER).

MySQL runs through it as PostgreSQL does (`--engine mysql --snap remote_query`), with the binlog's full row images as its before images, the schema and the read through a `MYSQL` connection, and T the binlog position once each producer streams. Its `ON DELETE` actions aren't in the binlog through 9.5, so silver derives them (lfc_log_silver's `fk`; the models' foreign keys have no actions, Mautic's do). `--app mautic` installs Mautic into each database (mautic-source's `setup.py`), collects the model from the first, and runs `--app-rounds` rounds of its own traffic, each followed by silver and a digest of every table per the plan (`--plan auto`, cdc-table-plan's `classify.py` with `truth/mautic.yaml`); after round 1 the plan is edited and applied (`plan.py diff`), as the shell does (`zerobus_debezium.app`).

SQL Server also runs through `python -m zerobus_debezium.vm --engine sqlserver --silver merge --snap remote_query` (ROUNDS=3): the schema and the snapshot through a SQLSERVER connection, the events ordered by `source.change_lsn`, and CDC's update and delete rows as the before images.

YugabyteDB runs through it too: `--engine yugabytedb --silver merge --snap remote_query --sink zerobus`. That is Debezium Server's PostgreSQL connector on the YugabyteDB slot, in place of the shell's Kafka Connect route: [references/yugabytedb.md](references/yugabytedb.md#debezium-server-through-zerobus_debeziumvm).

Hosts and principals in `zerobus_debezium.vm`:
- `--lima <instance>` runs on Podman in a local Lima VM. No UC connection reaches it, so it needs `--snap files` and `--schema-via volume`. If packages come only through a mirror, set `PIP_INDEX_URL`: the datagen container gets it.
- `--schema-via volume` on CockroachDB reads each source's information_schema on the host. Its schema.yaml goes in the volume's `_schema/`.
- `--sp-client-id` with `--sp-secret-file` uses an existing service principal, which is kept at the end.

A caller can read the run's log and Volume between rounds: `zerobus_debezium.vm.main(argv, round_hook=f)` calls `f(round, catalog, run schema)` after rounds 1 to 3, while the source and Debezium still run, and records what it returns as `round-hook-<n>` (lfc-fanin's `fanin_test.py` runs its bundle there). From the command line, `--round-hook module:function` names such a function, and `--round-hook '<command>'` runs a shell command with `ROUND`, `CATALOG` and `SCHEMA` set, as the shell's `ROUND_HOOK`.

The vm route also takes the shell's `--rounds 0` (every table at T, a round with nothing new, the producers streaming), `--phase 1` (bronze only) and `--phase 2` (silver, rounds 1 and 2, no gold), and `--mix N` (mix-models.py's N tables). `--app mautic` and `--plan auto | <plan.yaml>` run there too (above); `--plan` with `--silver merge` only so far.

Its silver is `--silver merge` (MERGE on the SQL warehouse) or `--silver pipeline` (the shell's default: lfc_log_silver's AUTO CDC route in a serverless pipeline a silver schema), on every engine, each sequenced by the engine's own position. With a replay read (`--snap remote_query` or `qbc`) and before images, the pipeline streams each snapshot as of T, so its history is claimed as MERGE's is. `--placement <file>` (composite, 5 rounds) runs on CockroachDB and MySQL, whose sources take a Debezium Server for each group (a MySQL server id each); PostgreSQL and YugabyteDB would need a slot each, and the 3-round engines (SQL Server, Oracle, Db2, Informix) aren't taken by a placement yet.

### Many sources and models at once: `zerobus_debezium.matrix`

[zerobus_debezium/matrix.py](scripts/zerobus_debezium/matrix.py) runs `python -m zerobus_debezium.vm` for every combination of `--sources` × `--models` × `--nsrcs` (how many source databases merge into one silver), at most `--parallel` at once. Flags it doesn't know (`--rounds`, `--sf`, `--keep`, ...) go to every run:

```bash
PYTHONPATH=skills/zerobus-debezium-test/scripts ~/.venvs/lfc/bin/python -m zerobus_debezium.matrix \
  --profile <cli-profile> --catalog <catalog> --vm-ip <vm-ip> --sources "pg mssql oracle" --models "tpch tpcb" --nsrcs "1 2" --parallel 4
```

Isolation, output, coverage records, choosing `--parallel`, and the laptop-sleep caveat: [references/matrix.md](references/matrix.md).

## Trade-offs

What silver gives up, and where, so a result can be read for what it is: [references/trade-offs.md](references/trade-offs.md).

## Before running

1. **A VM with Podman** from **lfc-source-cloud-vm**, reachable over SSH, with outbound 443.
2. **A Databricks CLI profile** for a workspace in a Zerobus region (see the **databricks-zerobus-ingest** skill), where you can create service principals.
3. **A catalog with its own storage**, which you can create schemas in.
4. **Phase 2:** `CRDB_PORT` (default 30026) free on the VM and open to the workspace's serverless egress. The shared NSG from **lfc-source-cloud-vm** opens 30000-30063. Only one run at a time can publish the port, so a `KEEP=1` run holds it until you remove its containers. You also need permission to create connections and pipelines.

## Run

```bash
cd skills/zerobus-debezium-test
export PROFILE=<cli-profile> CATALOG=<catalog> VM_IP=<vm-ip>   # SOURCE=yb for YugabyteDB (see below)
C=/tmp/dbz-$(date +%s).sh; cp scripts/debezium-zerobus.sh $C && OUT=/tmp/dbz-result.md bash $C
```

Run a copy with its own name, as above, so that editing the script, or starting another run, can't change a run in progress (bash reads a script as it runs). It exits 0 when every claim passed, 1 when one failed and 2 when a prerequisite is missing. The images are pinned by default: `CRDB_IMAGE` (CockroachDB v25.4.13) and `DBZ_IMAGE` (Debezium Server 3.7.0.Final).

Phase 2 (silver: the flows, SCD types 1 and 2, the history check, the DECIMAL export) and phase 3 (gold), and the traceability files: [references/silver.md](references/silver.md). Rounds 3 to 5, with what each one changed and found: [references/rounds.md](references/rounds.md).

The Debezium settings that matter, the event size each setting saved, and the commit time the CockroachDB connector drops: [references/debezium.md](references/debezium.md).

## Links to inspect

After silver, the run prints "Components created:" and a text diagram of the model, the source and its capture, the producer, Zerobus and bronze (**lfc-pipeline-diagram**), and saves it with the Mermaid as `diagram.md` in its work folder; `DIAGRAM=0` skips it.

Every Databricks object a run creates gets a clickable link, printed as `LINK <what>: <url>` when it's created: the schema, the change log, the service principal, the snapshot volume, the UC connection, the pipeline and its source folder, and the silver and gold tables. The result file lists them under "Created in Databricks". The run removes them when it ends, so to inspect them, run with `KEEP=1`; the links are printed again at the end, and `zerobus_debezium.sweep` removes the run later. On a VM, `zerobus_debezium.run_all` also writes **lfc-source-cloud-vm**'s `cloud-links.sh` links (the VM, its network rules, its disks) into `summary.md`.

## The repeatable test

[zerobus_debezium/run_all.py](scripts/zerobus_debezium/run_all.py) runs the committed skills unchanged, through `python -m zerobus_debezium.vm`, and records which commit passed. Use it after any change, and before relying on these skills:

```bash
PYTHONPATH=skills/zerobus-debezium-test/scripts ~/.venvs/lfc/bin/python -m zerobus_debezium.run_all \
  --profile <cli-profile> --catalog <catalog> --vm-ip <vm-ip> [--sources "crdb yb"]   # from the repo root
```

On the laptop: `--lima <instance>` (vm.py doesn't run on Lima or with an existing principal yet: the shell's `LIMA` and `SP_CLIENT_ID` route, [references/laptop.md](references/laptop.md)).

1. **Pre-flight.** It refuses to run with uncommitted changes in the skills it runs (`zerobus-debezium-test`, `zerobus-workspace-setup`, `lfc-source-statschema`, `lfc-source-datagen`, `lfc-source-podman` and the packages vm.py imports): commit them, or run from a clean checkout (`git worktree add <dir> HEAD`). `--allow-dirty` runs anyway and marks it in the summary. It also checks SSH to the VM first. When the laptop's public IP changes, the VM's firewall drops SSH, every source query comes back empty, and every claim fails. It runs **lfc-source-podman**'s `ensure-podman-socket.sh` on the VM (on the laptop, `ensure-lima-podman.sh`, which runs it inside Lima). So every container runs rootful through the root Podman socket (`$PODMAN`, default `podman --remote --url unix:///run/podman/podman.sock`), in the same store as the database sources, and with no `sudo` anywhere in the test. Files that containers write are removed from a container. `--sweep` first removes what earlier runs left behind ([`zerobus_debezium.sweep`](scripts/zerobus_debezium/sweep.py) below).
2. **The workspace.** **zerobus-workspace-setup** `check.py`: the Zerobus previews, and TCP 443 from the VM to the endpoint.
3. **Every source**, `--sources "crdb yb"` by default, in parallel on their own ports from `--port` (30040), from one copy of the skills folder, each started once the one before it has its epoch (a run's names hold its epoch). Each run cleans up after itself. Each engine runs its vm.py route (`--silver merge`, `--snap remote_query` where the snapshot is read through the connection, YugabyteDB with `--sink zerobus`) unless the flags say otherwise; other flags go to every run.
4. **The results**, in `~/.lfc-test/results/zerobus-<UTC time>/`: `check.txt`, `<source>.md` (the result table, with images), `<source>.log`, and `summary.md` (the commit, claims passed and failed per source). The exit code is 0 only when everything passed. When everything passed, it also writes one row per source into the "Successful runs" table of [docs/lakeflow-connect-zerobus.md](../../docs/lakeflow-connect-zerobus.md), newest first (`--no-record` to skip): commit that change with the run.

Leftovers from killed or kept runs, and `zerobus_debezium.sweep`: [references/leftovers.md](references/leftovers.md).

## Without cloud storage or service principal permissions: the laptop

The pieces of the laptop route (Lima, the managed Volume, the service principal, `SCHEMA_VIA=volume`) and its tested run: [references/laptop.md](references/laptop.md).

```bash
cd skills/zerobus-debezium-test
export PROFILE=<cli-profile> CATALOG=<a catalog you can create a schema in> LIMA=<lima instance with podman>
export SP_CLIENT_ID=<application id> SP_SECRET_FILE=<file with its OAuth secret>
C=/tmp/dbz-$(date +%s).sh; cp scripts/debezium-zerobus.sh $C && OUT=/tmp/dbz-result.md bash $C
```

## CockroachDB's snapshot straight to cloud storage

`python -m zerobus_debezium.vm --snap object_store`: CockroachDB exports to a bucket through an external connection made from a 0600 file on the VM, and Databricks reads the files through an external volume, with no copy off the VM. Built, not run yet. What it needs and what it does: [references/object-store.md](references/object-store.md).

## Debezium inside a workspace: two notebooks

Debezium Server with its Zerobus sink as a notebook's child process ([notebooks/debezium-server-zerobus.py](notebooks/debezium-server-zerobus.py)), or Debezium's embedded engine through pydbzengine with Spark writing the log ([notebooks/debezium-pydbzengine-append-log.py](notebooks/debezium-pydbzengine-append-log.py)). Both tested as serverless jobs. The Debezium Server one takes `engine`: PostgreSQL, SQL Server, MySQL, Oracle and Db2 all passed the rounds, run from a laptop by the [zerobus_debezium](scripts/zerobus_debezium) package (`python -m zerobus_debezium.run`: each engine's capture setup on a slot database, the change log and service principal, the producer in the workspace). The comparison, the results and what serverless needed: [references/in-workspace.md](references/in-workspace.md).

## YugabyteDB (`SOURCE=yb`): Kafka Connect into the Zerobus Kafka endpoint

The YugabyteDB route (`SOURCE=yb`): the logical slot and snapshot, Kafka Connect into the Zerobus Kafka endpoint, and what differs from the Debezium Server route: [references/yugabytedb.md](references/yugabytedb.md).

`python -m zerobus_debezium.vm --sink kafka` runs this route for CockroachDB and YugabyteDB (YugabyteDB's default there): one Kafka Connect worker with Debezium Server's connector settings. Its `Envelope` transform ([scripts/kafka-connect/Envelope.java](scripts/kafka-connect/Envelope.java)) writes each record as the change log's row, so silver, the table move and the checkpoint trim read it unchanged. YugabyteDB runs on Yugabyte's own connector with `--snap files`: [references/yugabytedb.md](references/yugabytedb.md#kafka-connect-through-zerobus_debeziumvm).

## CockroachDB licensing

`start-single-node` is enough; `cockroach demo` isn't needed. Tested on v25.4.13 with no license key (2026-10-20): a sinkless changefeed (what the connector uses), a changefeed into `nodelocal://self` with `initial_scan = 'only'`, and `EXPORT INTO PARQUET ... AS OF SYSTEM TIME` all work. Current CockroachDB has no Core edition. A cluster without a license key has a 7-day grace period, after which it's throttled to 5 concurrent open transactions, and Free and Trial licenses need telemetry. For anything that runs longer than a week, set a free Enterprise Trial key with `SET CLUSTER SETTING enterprise.license = '<key>'`.

## After running

Add the result table and the environment lines (images with digests, the CockroachDB version, the host) to the run record. Compare the per-op counts with the workload: the claims `changes-1` to `changes-3` list what each round's manifest expected, per table.
