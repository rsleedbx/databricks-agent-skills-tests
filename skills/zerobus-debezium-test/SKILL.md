---
name: zerobus-debezium-test
description: "Test database change data capture through Debezium Server's Zerobus sink: CockroachDB in Podman on a cloud VM, a snapshot as of T into a Volume, Debezium Server 3.7 streaming the changes from T through Zerobus into one append-only bronze change log, and silver AUTO CDC tables built from the source schema read through a UC connection. Checks that silver equals the source after inserts, updates and deletes, records the versions, and cleans up. Silver is kept both ways, current rows (SCD type 1) and every version (SCD type 2), checked against the source's own changefeed. Then gold, a materialized view, and three harder rounds: Debezium killed and restarted, a column added, and a column dropped and another retyped. Phases 1 to 3 of the Debezium -> Zerobus -> bronze -> silver -> gold test."
parent: lfc-source-cloud-vm
---

# Debezium -> Zerobus -> bronze -> silver -> gold

`python -m zerobus_debezium.vm` ([scripts/zerobus_debezium/vm.py](scripts/zerobus_debezium/vm.py)) runs the whole test from your laptop. It drives a cloud VM over SSH, and the VM runs the source database and Debezium Server in Podman. Debezium pushes each change to Zerobus, which appends it to one change-log Delta table for all source tables. Debezium needs only outbound 443 to the Zerobus endpoint. Then a snapshot as of T into a Volume (`--snap files`, the default) or read through a UC connection (`--snap remote_query`), and silver by lfc_log_silver: MERGE on the SQL warehouse (`--silver merge`) or AUTO CDC in a serverless pipeline (`--silver pipeline`, the default). The schema is read through a UC connection, so serverless reaches the source on `--src-port`. Phase 3 adds gold and rounds 3 to 5. `--phase 1` stops after bronze, `--phase 2` after silver.

This isn't Lakeflow Connect. It's for sources Lakeflow Connect doesn't cover, or for teams that want the change log itself as an append-only bronze table.

## The routes: Debezium outside or inside the workspace, or CockroachDB's changefeed

For a database of yours, the routes run the same workspace steps (config, change log, snapshot by size, silver rounds,
the dashboard with its config pages) and differ only in what carries the changes: Debezium Server through Zerobus,
`python -m zerobus_debezium.run_in_vm` (a container on a host of yours) or `python -m zerobus_debezium.run_in_ws` (a
notebook in the workspace, serverless or `--node-type`); or, on CockroachDB, its own changefeed, `python -m
zerobus_debezium.run_cdf` (a changefeed a table into the VM's folder, each new file copied into a Volume through this
machine and landed by COPY INTO: no object storage, no Debezium, no Zerobus). Each keeps what it made until `--cleanup`. The workspace's side, with
throughput measured on both: [references/workspace.md](references/workspace.md). A source's side:
[references/source-cockroachdb.md](references/source-cockroachdb.md),
[references/source-sqlserver.md](references/source-sqlserver.md). Every result names its workload as `<workload> on
<origin>:<schema>`: statschema's models (`model-rounds`, low load), CockroachDB's own TPC-C (`cockroach-tpcc`) or
pgbench's (`pgbench`): [references/workloads.md](references/workloads.md). `zerobus_debezium.vm` stays the test harness
(it makes its own source and workload).

## What it creates, and removes at the end

The Databricks objects and VM containers a run creates, with their names, and what removes each one: [references/resources.md](references/resources.md).

The OAuth secret is never printed. It goes from the CLI's response into Debezium's `application.properties` in 0600 temp files, on the laptop and on the VM, which are deleted when the run ends. `--keep` keeps everything for a look afterwards.

## Models

One canonical `schema.yaml` per model (statschema's format, **lfc-source-statschema**) drives the whole run, and no script names a table or a column. `--model <name>` reads [models/](models/)`<name>.yaml`, or **lfc-source-statschema**'s `schemas/<name>.yaml` (`tpcb`, `tpcc`, `tpch`, `tpcds`, `tpce`, `tpcdi`). `shop`, the default, is [models/shop.yaml](models/shop.yaml). `--sf` (default 0.001) scales the TPC models' `row_count_per_sf`.

| Step | Script |
|---|---|
| Size it, and tag each column for the data generator | **lfc-source-statschema** `shape.py --sf <sf>` |
| The DDL | **lfc-source-statschema** `ddl.py --dialect cockroachdb` or `postgres` |
| Fill it, before T | **lfc-source-datagen** `fill.py pg`, in a container on the run's Podman network |
| The changes of rounds 1 to 3, the schema changes of rounds 4 and 5, and the queries every check compares | [scripts/model-sql.py](scripts/model-sql.py) |
| Silver | **lfc-log-silver**'s FlowThrough rounds (MERGE, or its AUTO CDC pipeline), from the canonical schema read back from the source |
| Gold | `models/<name>-gold.sql`, when there is one: `-- name:`, `-- cluster_by:`, `-- comment:` header lines and a query on the model's tables. No file, no gold claims |

The workload each round runs, what rounds 1 to 3 and 4 and 5 change, and how both sides are rendered for comparison: [references/rounds.md](references/rounds.md).

## What a production pipeline meets

Behaviors the tests found in the sources, Debezium, and the bronze and silver layers, each with the fix the harness uses and the combination it applies to: [references/production-findings.md](references/production-findings.md).

## Many sources, bronze layouts, schema drift

Many sources (`--nsrc`): the producers, the bronze layouts, moving a table, and schema drift with its evolution: [references/many-sources.md](references/many-sources.md).

How each phase grows with the sources (flat, linear, above linear), its slope from runs at two or more `--nsrc` (`python -m zerobus_debezium.slopes <outs>`), and where to look inside a phase: [references/scaling.md](references/scaling.md).

## Many tables: silver by pipeline or by MERGE

`--mix N` builds N tables from copies of the TPC models (`scripts/mix-models.py`: `tpcb001_branch` ... `tpcdi085_DimMessage`, 95 tables a copy). The flags for this test:

| Flag | What it does |
|---|---|
| `--empty` | Creates the tables with no rows (no fill.py, and the datagen tags are left out of the DDL) |
| `--rounds 0` | No changes. The run stops after the snapshot and silver's first update, then checks every silver table at once (columns and row counts against the source), times a second update with nothing new, and checks that each producer is streaming |
| `--pipes K --split` | Silver over K schemas a source, `<silver schema>_s<k>`, each with the tables of `crc32(name) % K`, each its own step at once |
| `--silver merge` | Silver without a pipeline: MERGE on the SQL warehouse instead of AUTO CDC |
| `--dbz-shards K` | K Debezium Servers per source (CockroachDB), each with the tables of `crc32(name) % K`, started one at a time (each waits up to `--dbz-start-wait` s for the one before) |

`--rounds 0 --phase 1` runs the producers only.

The table counts measured on the Azure VM, the producer limit, and the composite placement file (`--placement`): [references/many-tables.md](references/many-tables.md).

## MySQL and an application's schema (`--engine mysql --app mautic`)

Foreign key actions that MySQL through 9.5 and MariaDB don't log, how silver applies them, and the Mautic test: [references/mysql-mautic.md](references/mysql-mautic.md).

## PostgreSQL, SQL Server, Oracle, Db2, Informix and MySQL with the TPC models (`--engine postgres`, `sqlserver`, `oracle`, `db2`, `informix`, `mysql`)

Each engine's change capture, T and sequence, snapshot, rounds, and what the tests found in its clients and types: [references/engines.md](references/engines.md).

PostgreSQL also runs through `python -m zerobus_debezium.vm --engine postgres --silver merge --snap remote_query`, with before images (every table `REPLICA IDENTITY FULL`) on by default, so a keyless table is kept by its whole row. `--snap files` is COPY ... CSV of every table right after the slot, before the producers start; `--snap qbc` is a query-based pipeline through the run's UC connection, after round 1, with before images on, as for remote_query. MySQL, SQL Server and Oracle take `--snap qbc` the same way (Oracle's pipeline reads the PDB, in the dictionary's upper-case names).
Oracle does too, with `--engine oracle` and the same flags, for 3 rounds (LogMiner's online catalog doesn't follow a schema change). Every column is logged, so the events carry before images. The schema and the rows are read through an ORACLE connection on the PDB. Each unbounded string becomes `VARCHAR2(4000)`, because LogMiner sends no CLOB value.

Informix also runs through `python -m zerobus_debezium.vm --engine informix --silver merge --model tpch` (`--snap files`, 3 rounds): its schema is the model in Informix's names, and its snapshot is export.py's CSV files, read once Debezium streams. The `shop` model's strings have no length, which Informix makes `LVARCHAR(32739)`: two in one table pass its row size (error -499).

Db2 also runs through `python -m zerobus_debezium.vm --engine db2 --silver merge --model tpcb` (`--snap files`, 3 rounds): one database, LFCDB, a schema a source; its schema is the model in Db2's upper-case names, and its snapshot is export.py's CSV files through ibm-db, still at T (nothing writes before round 1). The `shop` model's strings have no length, which Db2 makes `CLOB(1M)`: ASN capture can't write a LOB to its change table (SQLCODE -804), stops, and no event comes. `tpch`'s fill fails on Db2 (SQL0138N in fill.py's CUSTOMER and SUPPLIER).

MySQL runs through it as PostgreSQL does (`--engine mysql --snap remote_query`), with the binlog's full row images as its before images, the schema and the read through a `MYSQL` connection, and T the binlog position once each producer streams. Its `ON DELETE` actions aren't in the binlog through 9.5 (or on 9.6 and later with `innodb_native_foreign_keys=ON`), so silver derives them (lfc_log_silver's `fk`; the models' foreign keys have no actions, Mautic's do); `--fk-actions apply|logged` overrides the version's rule. `--app mautic` installs Mautic into each database (mautic-source's `setup.py`), collects the model from the first, and runs `--app-rounds` rounds of its own traffic, each followed by silver and a digest of every table per the plan (`--plan auto`, cdc-table-plan's `classify.py` with `truth/mautic.yaml`); after round 1 the plan is edited and applied (`plan.py diff`) (`zerobus_debezium.app`).

SQL Server also runs through `python -m zerobus_debezium.vm --engine sqlserver --silver merge --snap remote_query` (ROUNDS=3): the schema and the snapshot through a SQLSERVER connection, the events ordered by `source.change_lsn`, and CDC's update and delete rows as the before images.

YugabyteDB runs through it too: `--engine yugabytedb --silver merge --snap remote_query --sink zerobus`. That is Debezium Server's PostgreSQL connector on the YugabyteDB slot, in place of the Kafka Connect route: [references/yugabytedb.md](references/yugabytedb.md#debezium-server-through-zerobus_debeziumvm).

Hosts and principals in `zerobus_debezium.vm`:
- `--lima <instance>` runs on Podman in a local Lima VM. No UC connection reaches it, so it needs `--snap files` and `--schema-via volume`. If packages come only through a mirror, set `PIP_INDEX_URL`: the datagen container gets it.
- `--schema-via volume` on CockroachDB reads each source's information_schema on the host. Its schema.yaml goes in the volume's `_schema/`.
- `--sp-client-id` with `--sp-secret-file` uses an existing service principal, which is kept at the end.

A caller can read the run's log and Volume between rounds: `zerobus_debezium.vm.main(argv, round_hook=f)` calls `f(round, catalog, run schema)` after rounds 1 to 3, while the source and Debezium still run, and records what it returns as `round-hook-<n>` (lfc-fanin's `fanin_test.py` runs its bundle there). From the command line, `--round-hook module:function` names such a function, and `--round-hook '<command>'` runs a shell command with `ROUND`, `CATALOG` and `SCHEMA` set.

`--rounds 0` (every table at T, a round with nothing new, the producers streaming), `--phase 1` (bronze only), `--phase 2` (silver, rounds 1 and 2, no gold) and `--mix N` (mix-models.py's N tables) run on every engine. `--plan` runs with `--silver merge` only so far.

Its silver is `--silver merge` (MERGE on the SQL warehouse) or `--silver pipeline` (the default: lfc_log_silver's AUTO CDC route in a serverless pipeline a silver schema), on every engine, each sequenced by the engine's own position. With a replay read (`--snap remote_query` or `qbc`) and before images, the pipeline streams each snapshot as of T, so its history is claimed as MERGE's is. `--placement <file>` (composite, 5 rounds) runs on CockroachDB and MySQL, whose sources take a Debezium Server for each group (a MySQL server id each); PostgreSQL and YugabyteDB would need a slot each, and the 3-round engines (SQL Server, Oracle, Db2, Informix) aren't taken by a placement yet.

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
3. **A catalog with its own storage**, which you can create schemas in: the workspace's default catalog unless you pass `--catalog`.
4. **Phase 2:** `--src-port` (default 30026) free on the VM and open to the workspace's serverless egress. The shared NSG from **lfc-source-cloud-vm** opens 30000-30063. Only one run at a time can publish a port, so a `--keep` run holds it until you remove its containers. You also need permission to create connections and pipelines.

## Run

```bash
cd skills/zerobus-debezium-test/scripts   # PYTHONPATH: every skills/*/scripts folder the package imports
~/.venvs/lfc/bin/python -m zerobus_debezium.vm --profile <cli-profile> --vm-ip <vm-ip> \
  --engine cockroachdb --out /tmp/dbz-result.md   # any engine runs on its defaults; flags as above
```

A worked example, CockroachDB into a new Azure classic workspace (shop and TPC-C, with the commands): [references/cockroachdb-azure-workspace.md](references/cockroachdb-azure-workspace.md).

It exits 0 when every claim passed, 1 when one failed and 2 when a prerequisite is missing; `--cleanup <epoch>` removes what a stopped run left. The images are pinned by default: `--src-image` (CockroachDB v25.4.13) and `--dbz-image` (Debezium Server 3.7.0.Final). With `--perf-dir <perf/runs folder>` (or `LFC_PERF_DIR`), the run's configuration and numbers also go to the `record.sh` one level up.

Phase 2 (silver: the flows, SCD types 1 and 2, the history check, the DECIMAL export) and phase 3 (gold), and the traceability files: [references/silver.md](references/silver.md). Rounds 3 to 5, with what each one changed and found: [references/rounds.md](references/rounds.md).

The Debezium settings that matter, the event size each setting saved, and the commit time the CockroachDB connector drops: [references/debezium.md](references/debezium.md).

## Links to inspect

After silver, the run prints "Components created:" and a text diagram of the model, the source and its capture, the producer, Zerobus and bronze (**lfc-pipeline-diagram**), and saves it with the Mermaid as `diagram.md` in its work folder; `--no-diagram` skips it. With `--dashboard` (`vm`, and in a workspace `run` and `run_in_ws`), the first silver round deploys lfc-log-silver's FlowThrough dashboard on each silver schema, over the run's change log, and prints its link. With `--observe n` (`vm`: 1 or 2, with `--rounds 3` or `5` and no `--plan`, since round 3's history checks, the move and the app's digests need the pinned plan; `run`, `run_in_ws`: any), the first n silver rounds are lfc-log-silver's `flowthrough.observe`: each keyed table is a view over its snapshot and the log, its proposed route recorded, and round n+1 pins the plan. A keyless table has no silver while observed, so its checks (and `vm`'s gold, which may read it) say so instead of claiming.

Every Databricks object a run creates gets a clickable link, printed as `LINK <what>: <url>` when it's created: the schema, the change log, the service principal, the snapshot volume, the UC connection, the pipeline and its source folder, and the silver and gold tables. The result file lists them under "Created in Databricks". The run removes them when it ends, so to inspect them, run with `--keep`; the links are printed again at the end, and `zerobus_debezium.sweep` removes the run later. On a VM, `zerobus_debezium.run_all` also writes **lfc-source-cloud-vm**'s `cloud-links.sh` links (the VM, its network rules, its disks) into `summary.md`.

## The repeatable test

[zerobus_debezium/run_all.py](scripts/zerobus_debezium/run_all.py) runs the committed skills unchanged, through `python -m zerobus_debezium.vm`, and records which commit passed. Use it after any change, and before relying on these skills:

```bash
PYTHONPATH=skills/zerobus-debezium-test/scripts ~/.venvs/lfc/bin/python -m zerobus_debezium.run_all \
  --profile <cli-profile> --catalog <catalog> --vm-ip <vm-ip> [--sources "crdb yb"]   # from the repo root
```

On the laptop: `--lima <instance>` ([references/laptop.md](references/laptop.md)).

1. **Pre-flight.** It refuses to run with uncommitted changes in the skills it runs (`zerobus-debezium-test`, `zerobus-workspace-setup`, `lfc-source-statschema`, `lfc-source-datagen`, `lfc-source-podman` and the packages vm.py imports): commit them, or run from a clean checkout (`git worktree add <dir> HEAD`). `--allow-dirty` runs anyway and marks it in the summary. It also checks SSH to the VM first. When the laptop's public IP changes, the VM's firewall drops SSH, every source query comes back empty, and every claim fails. It runs **lfc-source-podman**'s `ensure-podman-socket.sh` on the VM (on the laptop, `ensure-lima-podman.sh`, which runs it inside Lima). So every container runs rootful through the root Podman socket (`$PODMAN`, default `podman --remote --url unix:///run/podman/podman.sock`), in the same store as the database sources, and with no `sudo` anywhere in the test. Files that containers write are removed from a container. `--sweep` first removes what earlier runs left behind ([`zerobus_debezium.sweep`](scripts/zerobus_debezium/sweep.py) below).
2. **The workspace.** **zerobus-workspace-setup** `check.py`: the Zerobus previews, and TCP 443 from the VM to the endpoint.
3. **Every source**, `--sources "crdb yb"` by default, in parallel on their own ports from `--port` (30040), from one copy of the skills folder, each started once the one before it has its epoch (a run's names hold its epoch). Each run cleans up after itself. Each engine runs its vm.py route (`--silver merge`, `--snap remote_query` where the snapshot is read through the connection, YugabyteDB with `--sink zerobus`) unless the flags say otherwise; other flags go to every run.
4. **The results**, in `~/.lfc-test/results/zerobus-<UTC time>/`: `check.txt`, `<source>.md` (the result table, with images), `<source>.log`, and `summary.md` (the commit, claims passed and failed per source). The exit code is 0 only when everything passed. When everything passed, it also writes one row per source into the "Successful runs" table of [docs/lakeflow-connect-zerobus.md](../../docs/lakeflow-connect-zerobus.md), newest first (`--no-record` to skip): commit that change with the run.

Leftovers from killed or kept runs, and `zerobus_debezium.sweep`: [references/leftovers.md](references/leftovers.md).

## Without cloud storage or service principal permissions: the laptop

The pieces of the laptop route (Lima, the managed Volume, the service principal, `--schema-via volume`) and its tested run: [references/laptop.md](references/laptop.md).

```bash
cd skills/zerobus-debezium-test/scripts
~/.venvs/lfc/bin/python -m zerobus_debezium.vm --profile <cli-profile> --catalog <a catalog you can create a schema in> \
  --lima <lima instance with podman> --snap files --schema-via volume \
  --sp-client-id <application id> --sp-secret-file <file with its OAuth secret>
```

## CockroachDB's snapshot straight to cloud storage

`python -m zerobus_debezium.vm --snap object_store`: CockroachDB exports to a bucket through an external connection made from a 0600 file on the VM, and Databricks reads the files through an external volume, with no copy off the VM. Built, not run yet. What it needs and what it does: [references/object-store.md](references/object-store.md).

## Debezium inside a workspace: two notebooks

Debezium Server with its Zerobus sink as a notebook's child process ([notebooks/debezium-server-zerobus.py](notebooks/debezium-server-zerobus.py)), or Debezium's embedded engine through pydbzengine with Spark writing the log ([notebooks/debezium-pydbzengine-append-log.py](notebooks/debezium-pydbzengine-append-log.py)). Both tested as serverless jobs. The Debezium Server one takes `engine`: PostgreSQL, SQL Server, MySQL, Oracle and Db2 all passed the rounds, run from a laptop by the [zerobus_debezium](scripts/zerobus_debezium) package (`python -m zerobus_debezium.run`: each engine's capture setup on a slot database, the change log and service principal, the producer in the workspace). The comparison, the results and what serverless needed: [references/in-workspace.md](references/in-workspace.md).

## YugabyteDB (`--engine yugabytedb`): Kafka Connect into the Zerobus Kafka endpoint

The YugabyteDB route: the logical slot and snapshot, Kafka Connect into the Zerobus Kafka endpoint, and what differs from the Debezium Server route: [references/yugabytedb.md](references/yugabytedb.md).

`python -m zerobus_debezium.vm --sink kafka` runs this route for CockroachDB and YugabyteDB (YugabyteDB's default there): one Kafka Connect worker with Debezium Server's connector settings. Its `Envelope` transform ([scripts/kafka-connect/Envelope.java](scripts/kafka-connect/Envelope.java)) writes each record as the change log's row, so silver, the table move and the checkpoint trim read it unchanged. YugabyteDB runs on Yugabyte's own connector with `--snap files`: [references/yugabytedb.md](references/yugabytedb.md#kafka-connect-through-zerobus_debeziumvm).

## CockroachDB licensing

`start-single-node` is enough; `cockroach demo` isn't needed. Tested on v25.4.13 with no license key (2026-10-20): a sinkless changefeed (what the connector uses), a changefeed into `nodelocal://self` with `initial_scan = 'only'`, and `EXPORT INTO PARQUET ... AS OF SYSTEM TIME` all work. Current CockroachDB has no Core edition. A cluster without a license key has a 7-day grace period, after which it's throttled to 5 concurrent open transactions, and Free and Trial licenses need telemetry. For anything that runs longer than a week, set a free Enterprise Trial key with `SET CLUSTER SETTING enterprise.license = '<key>'`.

## After running

Add the result table and the environment lines (images with digests, the CockroachDB version, the host) to the run record. Compare the per-op counts with the workload: the claims `changes-1` to `changes-3` list what each round's manifest expected, per table.
