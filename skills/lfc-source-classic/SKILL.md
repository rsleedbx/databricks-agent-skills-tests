---
name: lfc-source-classic
description: "Run a source database on a Databricks workspace's own classic cluster (the driver of a single-node cluster), driven through the Command Execution API, its files (changefeeds, exports) written straight into a UC Volume: no VM, no relay. CockroachDB so far; other engines are refused by name until they have a classic run. Use for high-volume change and export tests inside one workspace."
parent: lfc-source-setup
---

# Source database on a workspace's classic cluster

A single-node classic cluster in the workspace runs the database on its driver, as root, on local disk. The
database's files folder is a UC Volume's folder, so what it writes there (a CockroachDB changefeed into
`nodelocal://self/<folder>`, an `EXPORT`) is in the Volume as it's written: `lfc_change_source.land.changefeed` and
the FlowThrough rounds read it as they read the shared VM's files, without the relay copy.

The engine's version and server flags are the shared VM's (`lfc-source-cloud-vm`'s `lfc_vm.engines`), so a classic
run and a VM run start the same database.

## Run

```bash
cd skills/lfc-source-classic/scripts   # PYTHONPATH: lfc-rest, lfc-change-source, lfc-source-cloud-vm, lfc-source-catalog,
                                       # lfc-statschema scripts too
python -m lfc_classic up cockroachdb --profile P --catalog C --schema S [--volume io] [--node-type T] [--name N]
python -m lfc_classic sql cockroachdb --profile P "SET CLUSTER SETTING kv.rangefeed.enabled = true"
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
| An engine without a classic run (`postgres`, `mysql`, `sqlserver`, ...) is refused by name | Add its record to `lfc_classic/engines.py` (its Ubuntu package, the VM's version and flags) and run it |

## Tests

`python3 -m unittest skills/lfc-source-classic/tests/test_classic.py` (fake REST: cluster found, made or started; bash
through a context; spawn; CockroachDB's argv; refused engines).
