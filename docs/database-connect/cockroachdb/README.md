# CockroachDB as a source

CockroachDB's changes reach Databricks by three routes. Each lands the same two things in Unity Catalog, a snapshot
table for each source table and one append-only change log, and FlowThrough keeps silver and gold from them. Back to
[database connectors](../README.md).

<!-- diagram: cockroachdb-routes -->
```mermaid
flowchart LR
  src[("1. CockroachDB<br/>rangefeeds on")]
  subgraph R ["2. Three routes: pick one"]
    direction TB
    cdf["run_cdf<br/>CockroachDB's own changefeed<br/>(a table each) and EXPORT INTO<br/>PARQUET at its cursor"]
    vm["run_in_vm<br/>Debezium Server in Podman<br/>on the database's VM"]
    ws["run_in_ws<br/>Debezium Server in a<br/>serverless notebook"]
  end
  vol["UC Volume<br/>the files copied in by the relay<br/>(the machine that reaches the VM:<br/>no object storage needed)"]
  obj["Object storage<br/>(external location),<br/>where the workspace can reach it"]
  zb["Zerobus<br/>service principal"]
  conn["UC connection<br/>POSTGRESQL type:<br/>remote_query, qbc"]
  subgraph L ["3. Landed in Unity Catalog"]
    direction TB
    snap[("Snapshot tables<br/>one per source table,<br/>with its position")]
    log[("Change log cdc_log<br/>append-only, changes only")]
  end
  ft["4. FlowThrough<br/>silver rounds, then gold"]
  src --> cdf
  src --> vm
  src --> ws
  cdf -- "JSON changes,<br/>Parquet snapshot" --> vol
  cdf -. "or straight" .-> obj
  vol -- "COPY INTO" --> log
  vol -- "intake.files" --> snap
  obj -.-> log
  obj -.-> snap
  vm --> zb
  ws --> zb
  zb --> log
  src -. "the Debezium routes'<br/>snapshot" .-> conn --> snap
  snap --> ft
  log --> ft
```

## 1. The source

CockroachDB with rangefeeds on (`kv.rangefeed.enabled`), a login with `SELECT` and `CHANGEFEED` on the tables, and,
for the Debezium routes' snapshot, a UC connection of type POSTGRESQL. Setup, and what each route reads:
[source-cockroachdb.md](../../../skills/zerobus-debezium-test/references/source-cockroachdb.md).

## 2. The routes

| Route | What carries the changes | The snapshot | Needs | Run it |
|---|---|---|---|---|
| `run_cdf` | CockroachDB's own changefeed, a table each, JSON files into a folder on the database's VM; the relay copies each new file into a UC Volume, COPY INTO lands it in the log | the source's `EXPORT INTO PARQUET ... AS OF SYSTEM TIME` its cursor, copied the same way (the plan's `snapshot_by`: volume) | a machine that reaches the VM (no object storage, no Debezium, no Zerobus) | `python -m zerobus_debezium.run_cdf` |
| `run_in_vm` | Debezium Server in Podman on the database's VM, through Zerobus into the log | through the UC connection: remote_query (small tables) or qbc (big) | outbound 443 from the VM to Zerobus; a service principal | `python -m zerobus_debezium.run_in_vm` |
| `run_in_ws` | Debezium Server in a serverless notebook, through Zerobus | the same | the workspace reaching the database | `python -m zerobus_debezium.run_in_ws` |

Where the workspace can reach object storage, the changefeed and the export can write there straight (an external
location) instead of through the relay: built for the export (`--snap object_store`), not yet tested end to end.

## 3. What lands

| | In Unity Catalog | Position |
|---|---|---|
| Snapshot | a Delta table per source table, `<schema>_snap_<route>_<slot>` | `run_cdf`: the changefeeds' cursor (an exact read); the Debezium routes: a replay read (the log's changes from the start replay over it, with before images) |
| Change log | `<schema>.cdc_log`, one row an event, every table | the changefeed's HLC (`updated`); Debezium's `ts_ns` |

## 4. FlowThrough

The snapshot and the change log hand off to FlowThrough: silver round 1 builds each table from its snapshot and the
log, each later round applies only the log's new events, and gold reads silver
([design.md, the rounds](../../design.md#rounds)). Each round's time is on the dashboard's Silver rounds page.

Each silver round first runs a routing round and carries out its plan (`routing_plan`, the dashboard's Plan page), so
the plan shows what silver did: `cell` is the silver method, `snapshot_by` how the snapshot travelled (`volume` for
`run_cdf`'s copy, `remote_query` or `qbc` for the Debezium routes) and `snapshot_export` what the export wrote
(`parquet` for `run_cdf`). A shared group's small tables are stored together in `_latest_merged_<group>` (each
changed key's latest row); each of them is a view of its own name over it and its snapshot.

## 5. Run it yourself

How the results below were made: all three routes at once on one source (`compare_routes`), then every table compared
with the source. Run it from `skills/zerobus-debezium-test/scripts` with the project's venv (`~/.venvs/<project>`).

**What you need** (once):

| | What | Where it's set up |
|---|---|---|
| A source | a slot database on a source VM: `lfc-slot up cockroachdb <slot> --from <master>` for statschema's models (a TPC master holds each model in `lfc.<model>`); for `crdb:TPC-C`, a slot where `cockroach workload init tpcc` ran (database `tpcc`, schema `public`) | lfc-source-cloud-vm [shared-vm-slots.md](../../../skills/lfc-source-cloud-vm/references/shared-vm-slots.md) |
| A UC connection | type POSTGRESQL to the slot's host and port, with its login | [source-cockroachdb.md](../../../skills/zerobus-debezium-test/references/source-cockroachdb.md) |
| Zerobus | a service principal: its application id, its secret in a file (mode 600) and in a secret scope (the notebook reads it there) | [workspace.md](../../../skills/zerobus-debezium-test/references/workspace.md) |
| The notebook | `debezium-server-zerobus` in your workspace folder, and the repo's archive it installs from (`--package`) | the same |
| SSH | your slot key (`~/.ssh/lfc_slot_ed25519`) and, for `crdb:TPC-C`, the VM admin key (`--admin-key`) | shared-vm-slots.md |

**A. `statschema:<model>`, the three routes** (`model-rounds`: rounds 1 to 3 of a few changes a table, low load).
`--tables` is every table of the model's schema:

```bash
python -m zerobus_debezium.compare_routes --profile <profile> --base lfc_cr_<tag> --engine cockroachdb \
  --vm-ip <vm> --slot-host <vm> --slot-name <slot> --database lfc --source-schema <model> \
  --tables <t1,t2,...> --connection <connection> \
  --zb-client-id <application id> --zb-secret-file <secret file> --scope <scope> \
  --notebook /Users/<you>/debezium-server-zerobus --package <archive url> --small-max-bytes 31457280 \
  --routes vm,ws,cdf --workload model-sql --model <model> --owner <owner> --out /tmp/compare_routes
```

`<model>`: `tpcc`, `tpch`, `tpcds`, `tpce`, `tpcdi`; for TPC-B, `--source-schema tpcb_spec --model tpcb` (a master's
`tpcb` is pgbench's shape, `pgbench:TPC-B`). A model's rounds run again on the same schema: each run adds its rows
after the last run's.

**B. `crdb:TPC-C`, CockroachDB's own workload** (load, at `--rate` transactions a second for `--duration`):

```bash
python -m zerobus_debezium.compare_routes --profile <profile> --base lfc_cr_<tag> --engine cockroachdb \
  --vm-ip <vm> --slot-host <vm> --slot-name <tpcc slot> --database tpcc --source-schema public \
  --tables customer,district,history,item,new_order,order,order_line,stock,warehouse --connection <connection> \
  --zb-client-id <application id> --zb-secret-file <secret file> --scope <scope> \
  --notebook /Users/<you>/debezium-server-zerobus --package <archive url> --small-max-bytes 31457280 \
  --routes vm,ws,cdf --workload cockroach-tpcc --duration 2m --rate 20 --owner <owner> --out /tmp/compare_routes
```

Leave out `--rate` for full speed. One route alone: `--routes cdf` (or `vm`, `ws`), or the route's own module
([source-cockroachdb.md](../../../skills/zerobus-debezium-test/references/source-cockroachdb.md)).

**The copy's times and sizes** (`run_cdf`): set `LFC_PERF_DIR=<your perf store's runs folder>` (with its `record.sh`
one level up) before the command, and each run adds a record (scenario `relay-copy-vm-to-volume`). Without it, the
same numbers are in the `copied` claim.

**What to read:**

- Each route's claims, one line each (`<route>: PASS|FAIL <engine> <claim>: ...`): `caught-up-N` (how far behind
  the source), `silver-N` (the round's routes, its seconds and new events, its routing round, and `(extra, missing)`
  against the snapshot and the log: `(0, 0)` each), `copied` (`run_cdf`).
- The comparison at the end: a `Workload:` line, then a row a table with its rows and digest in the source and in each
  route's silver, `same: yes` when every route matches (`run_cdf`'s against the source as of its own position).
- Each route's log (`--out`), and its FlowThrough dashboard (the run prints its link): Plan, Silver rounds, Stored
  silver.
- The plan in force: `SELECT tbl, cell, snapshot_by, snapshot_export FROM <catalog>.lfc_cr_<tag>_<route>.routing_plan
  WHERE round = (SELECT max(round) FROM <catalog>.lfc_cr_<tag>_<route>.routing_plan)`.

**After:** the runs stay (schemas `lfc_cr_<tag>_<route>`, `_silver_*`, `_snap_*`, the dashboards) for you to look at;
`--cleanup` on the same command removes them after the comparison. A 2.5 GB export (`statschema:TPC-E`) takes about
10 minutes to copy through a laptop; the others take a few.

## 6. Tested

CockroachDB 25.4.13 on a shared VM, an Azure serverless workspace; the routes at once on one source
(`compare_routes`), two silver rounds with `--verify`, then every table's rows and digest in the source and in each
route's silver (`run_cdf`'s against the source as of its own position, its changefeed's HLC). Each row says its
workload as `<workload> on <origin>:<schema>` ([workloads.md](../../../skills/zerobus-debezium-test/references/workloads.md)):
`model-rounds` is a low-load correctness test on statschema's models; `cockroach-tpcc` is load, on CockroachDB's own
TPC-C. A model is named by where it comes from: `statschema:TPC-C`, `crdb:TPC-C` (CockroachDB's own), `pgbench:TPC-B`.
The master's `lfc.tpcb` is pgbench's shape (`pgbench:TPC-B`); `statschema:TPC-B` ran on `lfc.tpcb_spec`, built from
statschema's TPC-B.

| Date | Workload | Model | Tables | run_in_vm | run_in_ws | run_cdf |
|---|---|---|---|---|---|---|
| 2026-12-15 | `cockroach-tpcc on cockroach:tpcc`, 20/s | crdb:TPC-C | 9 | equal | equal | (built 2026-12-16: the next rows) |
| 2026-12-15 | `cockroach-tpcc on cockroach:tpcc`, full rate | crdb:TPC-C | 9 | equal | equal once drained (690 vs 3,200 events/s) | not run at full rate yet |
| 2026-12-16 | `cockroach-tpcc on cockroach:tpcc`, 20/s for 2 minutes | crdb:TPC-C | 9 | equal | equal | equal (its UUID exported as text) |
| 2026-12-16 | `model-rounds on statschema:tpcc` | statschema:TPC-C | 9 | equal | equal | equal |
| 2026-12-16 | `model-rounds on statschema:tpch` | statschema:TPC-H | 8 | equal | equal | equal |
| 2026-12-16 | `model-rounds on statschema:tpcds` | statschema:TPC-DS | 24 | equal | equal | equal |
| 2026-12-16 | `model-rounds on statschema:tpcdi` | statschema:TPC-DI | 18 | equal | equal | equal |
| 2026-12-16 | `model-rounds on statschema:tpce` | statschema:TPC-E | 32 | equal | equal | equal (its 2.5 GB export copied through the laptop) |
| 2026-12-16 | `model-rounds on statschema:tpcb` | statschema:TPC-B | 4 | equal | equal | equal |
