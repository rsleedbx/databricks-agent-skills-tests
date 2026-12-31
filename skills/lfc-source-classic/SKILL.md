---
name: lfc-source-classic
description: "Run a source database on a Databricks workspace's own classic cluster (the driver of a single-node cluster), driven through the Command Execution API, its files (changefeeds, exports) written straight into a UC Volume: no VM, no relay. CockroachDB, PostgreSQL, MySQL and SQL Server, plus Oracle and Db2 in Apptainer; other engines are refused by name until they have a classic run. Use for high-volume change and export tests inside one workspace."
parent: lfc-source-setup
---

# Source database on a workspace's classic cluster

## Test and debug only

**Not a production deployment.** A classic cluster's driver runs the source database and Debezium Server side by
side, so a database + Debezium + Zerobus situation can be reproduced and debugged inside one workspace with no outside
cloud account. It isn't built to keep data:

- one node: the database runs as root on the driver's local disk, which is lost when the cluster terminates;
- localhost only: serverless and other clusters can't reach the database;
- its passwords are kept on the driver;
- no high availability and no backups;
- Debezium Server shares the driver's CPU and memory with the database.

A production setup keeps the database on its own host, runs Debezium Server on its own host or container (or uses
the Lakeflow Connect gateway), and writes through Zerobus into the tables. Code for this route points here
(`TEST_ONLY` in `lfc_classic`). What fails on it and how to check: [references/debugging.md](references/debugging.md);
one view of a cluster's database, Debezium and change log: `python -m lfc_classic status`.

A single-node classic cluster in the workspace runs the database on its driver, as root, on local disk. The
database's files folder is a UC Volume's folder, so what it writes there (a CockroachDB changefeed into
`nodelocal://self/<folder>`, an `EXPORT`) is in the Volume as it's written: `lfc_change_source.land.changefeed` and
the FlowThrough rounds read it as they read the shared VM's files, without the relay copy.

The engine's version and server flags are the shared VM's (`lfc-source-cloud-vm`'s `lfc_vm.engines`), so a classic
run and a VM run start the same database. PostgreSQL, MySQL and SQL Server come from the runtime's Ubuntu (24.04)
packages, so two versions differ from the VM's: MySQL 8.0 (the VM: 8.4) and SQL Server 2025 (the VM: 2022, whose
packages stop at Ubuntu 22.04). Each runs as its own OS user on localhost, with Debezium's prerequisites on
(PostgreSQL `wal_level=logical`; MySQL a ROW binlog, a server id and GTIDs; SQL Server Agent). `up` makes `lfc_user`
with the VM's rights; its password and SQL Server's `sa` password are made on the driver and stay there
(`/local_disk0/lfc/<engine>/*.pw`, mode 600). The slot record names `lfc_user`'s file, and the slot's `up` reads it
(`driver_slot`), so a route gets the login without a password on the laptop.

## Debezium on the same cluster

A database on the driver is `localhost` there and nowhere else: serverless and other clusters can't reach it. So
Debezium Server runs on the same cluster (`run_in_ws --debezium-cluster <name>`, a job run on that existing cluster),
and FlowThrough's snapshot comes from Debezium or from that cluster:

```bash
python -m zerobus_debezium.run_in_ws --profile P --catalog C --schema S --engine postgres --slot-name pg \
  --database lfc --source-schema lfc --tables customers,order_line --source-catalog /Volumes/C/S/io/postgres/catalog/lfc.lfc.json \
  --classic-cluster N --classic-slot postgres --debezium-cluster N --classic-snapshot debezium \
  --notebook <debezium-server-zerobus> --package <archive at a commit> --zb-client-id <id> --scope <scope> --capture --verify
```

- `--classic-snapshot debezium`: Debezium's own snapshot (`snapshot.mode=initial`): its read events are in the log
  before the changes, and FlowThrough's snapshot is an empty table at the log's start (`classic_snap.log_snapshot`).
  With `--source-catalog` it also writes the producer contract that lfc-fanin's `fanin_dbz_zbus` reads, in the same
  form as the VM route (`zerobus_debezium.sources_file`): `_sources.yaml` and `_schema/schema.yaml` in
  `/Volumes/<catalog>/<schema>/<volume>/`, with no snapshot table, so silver comes from the log alone.
  PostgreSQL, MySQL and SQL Server. CockroachDB's connector takes no snapshot of its own.
- `--classic-snapshot jdbc`: `spark.read.jdbc` to localhost on that cluster (`classic_snap.jdbc_snapshot`), each table
  at its newest event's position. Every engine; MySQL through the runtime's MariaDB driver.
- `--package`: an archive at a commit (`.../archive/<sha>.zip`), not a branch: on an all-purpose cluster the job's
  Python environment can keep an earlier install of the same URL.

## Oracle and Db2 in Apptainer

The driver has no Docker or Podman, so `oracle` and `db2` run the VM's images (`lfc_vm.engines`: Oracle Free 23,
Db2 Community 11.5.9.0) with [Apptainer](https://apptainer.org/docs/user/main/), installed from its release `.deb`.
`up` builds each image as a writable sandbox on local disk (`/local_disk0/lfc/<engine>/image`, its cache in
`/local_disk0/lfc/apptainer`) and starts it as root with the flags the driver container allows: Oracle `--no-privs`
then `--security uid:54321,gid:54321` (its image has no `su`), Db2 `--drop-caps` the five capabilities the container
lacks, its data on local disk as `/database`, no `--privileged`. The env file is the VM's, written on the driver with
the admin password from its file (mode 600). `up` then makes `lfc_user` with the VM's rights (Oracle: in `FREEPDB1`;
Db2: an OS user in the sandbox, `LFCDB` made as on the VM). `sql oracle --database FREEPDB1` runs in that PDB as
SYSDBA; `sql db2` connects to `LFCDB`. A UC connection of type `ORACLE` to `localhost` works from the same cluster
through `remote_query(..., service_name => 'FREEPDB1', query => ...)` (`database` isn't an Oracle option).

Debezium's Oracle prerequisites (ARCHIVELOG, supplemental logging, the LogMiner user) are zerobus-debezium-test's
`engines._oracle_capture`, run through the slot's `sql`. Db2's ASN capture needs shell steps in the container, which
`ClassicSlot.container` doesn't run yet: not done.

## Run

```bash
cd skills/lfc-source-classic/scripts   # PYTHONPATH: lfc-rest, lfc-change-source, lfc-source-cloud-vm, lfc-source-catalog,
                                       # lfc-statschema scripts too
python -m lfc_classic up cockroachdb --profile P --catalog C --schema S [--volume io] [--node-type T] [--name N]
python -m lfc_classic sql cockroachdb --profile P "SET CLUSTER SETTING kv.rangefeed.enabled = true"
python -m lfc_classic sql postgres --profile P --name N --database lfc "SELECT count(*) FROM lfc.customers"
python -m lfc_classic workload cockroachdb --profile P tpcc --init --args=--warehouses=10
python -m lfc_classic sql cockroachdb --profile P "CREATE CHANGEFEED FOR TABLE tpcc.order_line, tpcc.stock \
  INTO 'nodelocal://self/tpcc' WITH updated, resolved = '10s', diff, format = json, initial_scan = 'no'"
python -m lfc_classic workload cockroachdb --profile P tpcc "--args=--warehouses=10 --duration=10m --wait=0" \
  --log /local_disk0/lfc/cockroachdb/run.log      # detached: a run longer than a command's timeout
python -m lfc_classic sh --profile P --name N "ls /Volumes/C/S/io/cockroachdb/tpcc"
python -m lfc_classic py --profile P --name N changefeed_order.py /Volumes/C/S/io/cockroachdb/tpcc [--tables t]
python -m lfc_classic catalog cockroachdb --profile P --name N --database tpcc --schema public \
  --out /Volumes/C/S/io/cockroachdb/catalog/tpcc.public.json
python -m lfc_classic down --profile P --name N [--keep-cluster | --delete]
```

- `catalog` reads the database's catalog on the driver with its own client (the queries a UC connection would run:
  `lfc_source_catalog.source_file`) and writes one JSON file into the Volume. A route then takes
  `--source-catalog <that file>` instead of `--connection`: no UC connection reaches a database on the driver. The
  file is the catalog when it was read; write it again after a schema change.
- `up` also writes the database's slot record on the driver (`/local_disk0/lfc/slots/<engine>.json`). A route then
  reaches the database with `--classic-cluster <name>` in place of `--slot-host`:
  `lfc_source_contract.classic_slot.ClassicSlot` sends the VM's `lfc-slot` words (`up`, `sql`, `files`) through one
  execution context. The changefeed's files are read where they land in the Volume, with no relay copy:
  `python -m zerobus_debezium.run_cdf ... --classic-cluster N --source-catalog <file>`.

- `up` makes the schema and volume when missing, finds the cluster by name (default `<you>-lfc-classic-<engine>`) or
  makes it (newest LTS runtime, single user, single node, 8 cores: `Standard_D8ds_v5`, `m5d.2xlarge`,
  `n2-standard-8`; auto-terminated after `--idle-minutes`, 60), installs the engine and starts it unless it answers.
  It prints one JSON line: `cluster_id`, `url`, `files` (the Volume folder `nodelocal://self/` is), `version`,
  `context`.
- `up --nodes 3` (CockroachDB): that many nodes on the driver (each its own SQL port, HTTP port and store; the VM's
  memory flags split between them), joined and initialized: one cluster whose changefeed files come from several
  nodes. `ALTER TABLE t SPLIT AT ...` then `ALTER TABLE t SCATTER` spreads a table's ranges (balanced); without it
  one node can hold most leases (skewed). Test both.
- `py`: a local standard-library script's `main(argv)` on the driver, where the Volume's files are read as files.
  `scripts/changefeed_order.py <folder>` says how a changefeed's files landed: files by node, how far below the
  newest landed event each event was, events at or below a landed resolved mark, a key's events out of order
  (`--tables` for one table's files).
- `down --keep-cluster`: the servers stopped and their context closed, the cluster left running.
- `--args=...`: a value that starts with `--` is given with `=`.
- From Python: `lfc_classic.__main__.main([...])`, or `cluster.ensure`, `cluster.Shell` (`run`, `check`, `spawn`)
  and `engines.get(name)`.

## Behaviors

| What | Why |
|---|---|
| The server is a child of an execution context kept open (`up`'s `context`, closed by `down`) | The Volumes mount on a classic cluster refuses a process whose parent context is gone: a detached (`setsid`, `--background`) server's changefeed fails with `creating target local directory ... mkdir /Volumes/<catalog>: operation not permitted` while a shell's `mkdir` there works |
| Bash runs through a Python context (`subprocess.run`, one JSON result line) | The Command Execution API runs Python, SQL or Scala, not shell |
| A long command (a workload run) is detached with its log on the driver | A process that keeps the command's output open holds the command until its timeout |
| A terminated cluster loses the database | Its data is on the driver's local disk; `up` installs and starts it again (`workload --init` again) |
| `SET CLUSTER SETTING` runs alone | CockroachDB refuses it inside a multi-statement string |
| Debezium Server's HTTP is on a port found free | CockroachDB's HTTP (8080) on the same driver made Quarkus fail at its start |
| Zerobus signs in at the runtime's `spark.databricks.workspaceUrl` | A classic cluster's SDK host is the regional control plane, whose tokens Zerobus refuses ("UC token is in invalid format") |
| A SQL Server snapshot row is ordered by its `commit_lsn` | Debezium's read events have no `change_lsn` |
| Apptainer runs as root with `--no-privs` or `--drop-caps` | Plain root asks for capabilities the driver container lacks (`Requesting capability set ... while permitted capability set is ...`); as a normal user or with `--fakeroot` it fails too |
| Only this cluster reaches a database on its driver | A gateway can't run one on its own cluster either: its cluster refuses init scripts and Spark settings, from a cluster policy too |
| An engine without a classic run (`informix`, `yugabytedb`) is refused by name | Add its record to `lfc_classic/engines.py` (its Ubuntu package, the VM's version and flags) and run it |

## Tests

`python3 -m unittest skills/lfc-source-classic/tests/test_classic.py` (fake REST: cluster found, made or started; bash
through a context; spawn; each engine's argv, passwords and slot record; Oracle and Db2's sandbox, flags and clients; refused engines);
zerobus-debezium-test's `test_classic_snap.py` (the two snapshots, Debezium on an existing cluster).
