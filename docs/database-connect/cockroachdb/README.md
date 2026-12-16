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

## Tested

CockroachDB 25.4.13 on a shared VM, an Azure serverless workspace; the routes at once on one source
(`compare_routes`), two silver rounds with `--verify`, then every table's rows and digest in the source and in each
route's silver (`run_cdf`'s against the source as of its own position, its changefeed's HLC). Two workloads, never to
be read as each other:

| Workload | Schema and data | What it changes | Load |
|---|---|---|---|
| **model rounds** | lfc-source-statschema's model (its spec's names, `a_id`, `c_w_id`, ...), filled by lfc-source-datagen at SF 1, in the master `crdb25-tpc-sf1` (`lfc.<model>`) | `model-sql.py`'s rounds 1 to 3: a few inserts, updates and deletes on every table | low: a correctness test (TPC-C: 93 changes over 44 s) |
| **CockroachDB's TPC-C** | CockroachDB's own TPC-C (`cockroach workload init tpcc`): warehouse 0, `history` keyed by a UUID `rowid` | `cockroach workload run tpcc` | 20 transactions a second, and full rate (about 3,200 events a second) |

The master's own `lfc.tpcb` is pgbench's shape (`aid`, `bid`, `abalance`), older than the model's names; TPC-B ran on
`lfc.tpcb_spec`, built from statschema's TPC-B the way a master is.

| Date | Workload | Model | Tables | run_in_vm | run_in_ws | run_cdf |
|---|---|---|---|---|---|---|
| 2026-12-15 | CockroachDB's TPC-C, 20/s | TPC-C | 9 | equal | equal | not built yet |
| 2026-12-15 | CockroachDB's TPC-C, full rate | TPC-C | 9 | equal | equal once drained (690 vs 3,200 events/s) | not built yet |
| 2026-12-16 | model rounds | TPC-C | 9 | equal | equal | equal |
| 2026-12-16 | model rounds | TPC-H | 8 | equal | equal | equal |
| 2026-12-16 | model rounds | TPC-DS | 24 | equal | equal | equal |
| 2026-12-16 | model rounds | TPC-DI | 18 | equal | equal | equal |
