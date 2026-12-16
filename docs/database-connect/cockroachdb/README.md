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

2026-12-16, CockroachDB 25.4.13 on a shared VM, an Azure serverless workspace; the three routes at once on one source
(`compare_routes --routes vm,ws,cdf`), statschema's TPC models at SF 1, `model-sql.py`'s rounds 1 to 3, two silver rounds
with `--verify`, then every table's rows and digest in the source and in each route's silver.

| Model | Tables | run_in_vm | run_in_ws | run_cdf |
|---|---|---|---|---|
| TPC-C | 9 | equal | equal | equal |
| TPC-H | 8 | equal | equal | equal |
| TPC-DS | 24 | equal | equal | equal |
