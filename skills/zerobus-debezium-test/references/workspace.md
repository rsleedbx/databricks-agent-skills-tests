# The workspace side: the same for every source

A source's changes reach the workspace the same way whichever database it is: Debezium reads the source, its
Zerobus sink writes each change into a change log (`cdc_log`), each table gets one snapshot, and FlowThrough keeps
silver from the snapshot and the log. What a source needs on its own side is in its page
([source-cockroachdb.md](source-cockroachdb.md), [source-sqlserver.md](source-sqlserver.md)). This page is what the workspace needs, whatever the source.

## Two routes: where Debezium runs

| | `python -m zerobus_debezium.run_in_vm` | `python -m zerobus_debezium.run_in_ws` |
|---|---|---|
| Debezium Server | in a container on a host of yours (Podman, over ssh) | inside the workspace: a notebook's child process (`notebooks/debezium-server-zerobus.py`, which calls `zerobus_debezium.workspace_server.run`) |
| The host needs | outbound 443 to the workspace's Zerobus endpoint; the source reachable from it | nothing outside Databricks |
| Compute | the host's | serverless by default; `--node-type <type>` for a classic single-node cluster |
| Secrets | the service principal's secret and the source's password in 0600 files on the host | a secret scope (`--scope`): `zb-client-secret`, and the source's password the route puts there |

Both run the same steps after the producer streams (`zerobus_debezium.route`). Each keeps what it made until
`--cleanup` (below).

## Before a run

1. **A Databricks CLI profile** for a workspace in a Zerobus region (the **databricks-zerobus-ingest** skill).
2. **A catalog with its own storage.** The workspace's default catalog unless you pass `--catalog`; a run stops before
   it creates anything when there is none, or when it is one a pipeline can't write to.
3. **A service principal for Zerobus** and its OAuth secret: `--zb-client-id`, and `--zb-secret-file` (run_in_vm) or
   the scope's `zb-client-secret` (run_in_ws). **zerobus-workspace-setup**'s `sp.py` makes one (it needs an admin);
   the route grants it `USE CATALOG`, `USE SCHEMA`, `SELECT` and `MODIFY` on the change log.
4. **A UC connection to the source** (`--connection`), of the type the snapshot reads it with: the engine's own for
   qbc (CockroachDB's: POSTGRESQL), the same for remote_query. The workspace's serverless egress must reach the source
   (**lfc-source-firewall**); classic compute leaves from the workspace's own NAT IP, which a firewall must allow too.

## What a run does, in order

| Step | What | Where it shows |
|---|---|---|
| Config | the source introspected through the connection, then routing round 1: each table's role, class, silver cell and snapshot method | the dashboard's config pages: Plan, Decisions, Plan history, Introspection, Runs |
| Change log | the schema and `cdc_log`, its grants | `<schema>.cdc_log` |
| Producer | Debezium Server, streaming | the claim `streaming`; the Runs page (`cdc_runs`) |
| Changes landed | each table's first change in the log | `changes-landed` |
| Snapshot | each table once, by its size: **remote_query** on the warehouse for a table of 1 GB or less, **qbc** (a query-based ingestion pipeline) for a bigger one; `--small-max-bytes` moves the line, `--snap` takes one method for all | `snapshot` (the qbc pipeline's flows from its `event_log`); the Runs page (`snapshot_runs`) |
| Caught up | before each round, the producer at most `--max-lag-s` (60) behind its source, or done sending (idle 30 s while it still runs) | `caught-up-<n>` |
| Silver rounds | FlowThrough over the snapshot and the log, `--verify` against the snapshot and the log | `silver-<n>`; the dashboard's monitoring pages |

A run keeps its own schema per route in tests (`<base>_vm`, `<base>_ws`: each its own change log). A deployment's
producers can share one log; each producer's dashboard then reads a `cdc_log` view of its own events in its silver
schema.

Column comments on `routing_plan` and `routing_decisions` say what each value means (`small_slow`, `merge_round`,
`remote_query`, ...), so Genie can explain the plan and carry out a decision.

## Cleanup

```bash
python -m zerobus_debezium.run_in_ws --cleanup --profile <p> --schema <s> --engine <e> --slot-name <n> --scope <scope>
python -m zerobus_debezium.run_in_vm --cleanup --profile <p> --schema <s> --engine <e> --slot-name <n> --vm-ip <host>
```

Removes the producer's own: the dashboard, the qbc pipeline, the snapshot and silver schemas, its Volume folder and
password (run_in_vm: the host's container, network and folder). The change log stays (other producers' log);
`--with-schema` drops the route's schema too, for a schema of the run's own. Something already gone isn't a failure.

## Throughput, measured

CockroachDB, TPC-C (1 warehouse, `cockroach workload run tpcc` at full rate, about 3,000 change events a second),
2026-12-15, each route in its own schema:

| Producer | Events a second | Keeps up |
|---|---|---|
| run_in_vm, Debezium Server on a 16-core VM | 3,145 to 3,337 | yes: 6 to 35 s behind |
| run_in_ws, serverless 4-core ARM, offsets on local disk | 645 to 766 (6 runs) | no: 2 min of load took 6 to 7 min |
| run_in_ws, offsets on the Volume | 578 | no |

The in-workspace producer keeps its offsets on local disk and copies them to the Volume: Debezium rewrites the whole
offsets file every second, and those writes through the Volume's mount cost about 40%. Serverless gives a run x64 or
ARM; the notebook downloads the Java runtime for the CPU and prints it (`compute: 4 cores, 16 GB, aarch64`). At 20
transactions a second (about 340 events a second) both routes keep up and match the source.

Both routes match the source on every table once they have sent everything (`zerobus_debezium.compare_routes`: per
table its rows and a digest, `lfc_medallion.checksum`).
