# FlowThrough: where the code meets the design

[design.md](design.md) and its pages say what FlowThrough is meant to be. This page says what the code does today:
what has been tested, and where it falls short. When a gap closes, its row goes and the test joins the tested list.

## Tested

| What | How |
|---|---|
| Every transport into the log, rebuilt equal to the source | each adapter landed live; the conformance scenario (`cdc_log`, `changefeed_log`, `gateway_log`, `gateway_staging`) on a warehouse after the snapshot/CDC split |
| One gateway, 100 to 5,000 tables | lfc-gateway-control [`scale`](../skills/lfc-gateway-control/scripts/lfc_gateway_control/scale.py) |
| Every silver cell | shaped rounds on 500 tables, each class's tables equal to the source |
| n:1 merges | lfc-medallion's tests and scale runs |
| PostgreSQL through Debezium and Zerobus, QBC snapshot after CDC | zerobus-debezium-test `--snap qbc`: the marker in the log shortly after Debezium streamed, the QBC snapshot after it, every table equal to the source in both rounds (timings: internal notes) |
| Observe, then pin | on that run: 8 views over the log, recreated over the snapshot tables, two pinned to MERGE; every table equal to the run's silver |
| A shared group from snapshot tables | on that run: 8 tables, one group of 29 changed rows, every table equal |
| Checkpoint and log trim | on a copy of that run's log: 8 tables (timings: internal notes), the log trimmed to empty, then 4 new changes through one round, every table equal to the untrimmed log over the original snapshot |
| A QBC read of chosen columns and rows | `table_configuration` with `include_columns` and `row_filter` (the SDK's classes lack `row_filter`; the API keeps it): `nation`, 2 columns and the 5 rows asked for |
| The dashboard | rendered with a signed-in session: links to raw CDC, raw snapshot and silver; the Snapshot and Snapshot + log pages for a chosen table |

## Snapshot methods by engine

Each snapshot method's read on each engine, as run so far (generated from `lfc_change_source.snapshot`; what each can
do is in [design-no-full-refresh.md](design-no-full-refresh.md#each-method-by-engine)).

<!-- snapshot:audit -->
| Method | cockroachdb | yugabytedb | postgres | mysql | sqlserver | oracle | db2 | informix |
|---|---|---|---|---|---|---|---|---|
| `volume` | ○ (exact ✅) | ○ (exact ✅) | ✅ | ✅ (exact ✅) | ✅ | ✅ (exact ○) | ✅ | ✅ |
| `object_store` | ○ (exact ◐) | — | — | — | ○ | ○ | — | — |
| `qbc` | ✅ | — | ✅ | ✅ | ✅ | ✅ | — | — |
| `jdbc` | ○ | ○ | ✅ | ✅ | ✅ | ✅ | ✅ | ◐ |
| `remote_query` | ✅ (exact —) | ✅ | ✅ | ✅ | ✅ | ✅ (exact ○) | — | — |
| `transport` | — | — | ✅ | ✅ | ✅ | ✅ | — | — |

✅ tested · ◐ built, not run · ○ to build · — not possible ([design](design-no-full-refresh.md)); (exact …): the opt-in read as of T

- `volume` postgres: zerobus_debezium.vm
- `volume` mysql: zerobus_debezium.vm
- `volume` sqlserver: zerobus_debezium.vm
- `volume` oracle: zerobus_debezium.vm
- `volume` db2: zerobus_debezium.vm
- `volume` informix: zerobus_debezium.vm
- `qbc` postgres: zerobus_debezium.bronze_rounds, zerobus_debezium.vm
- `qbc` mysql: zerobus_debezium.bronze_rounds, zerobus_debezium.vm
- `qbc` sqlserver: zerobus_debezium.bronze_rounds, zerobus_debezium.vm
- `qbc` oracle: zerobus_debezium.bronze_rounds, zerobus_debezium.vm
- `qbc` cockroachdb: zerobus_debezium.run_in_vm, run_in_ws (2026-12-15, TPC-C on CockroachDB v25.4)
- `jdbc` db2: zerobus_debezium.bronze_rounds
- `jdbc` postgres: zerobus_debezium.bronze_rounds
- `jdbc` mysql: zerobus_debezium.bronze_rounds
- `jdbc` sqlserver: zerobus_debezium.bronze_rounds
- `jdbc` oracle: zerobus_debezium.bronze_rounds
- `remote_query` cockroachdb: zerobus_debezium.vm
- `remote_query` yugabytedb: zerobus_debezium.vm
- `remote_query` postgres: zerobus_debezium.vm
- `remote_query` mysql: zerobus_debezium.vm
- `remote_query` sqlserver: zerobus_debezium.vm
- `remote_query` oracle: zerobus_debezium.vm
- `transport` postgres: a gateway n:1 run (internal notes)
- `transport` mysql: a gateway n:1 run (internal notes)
- `transport` oracle: a gateway n:1 run (internal notes)
- `transport` sqlserver: a gateway n:1 run (internal notes)
- `volume` cockroachdb, exact: zerobus_debezium.vm, zerobus_debezium.run_cdf
- `volume` yugabytedb, exact: zerobus_debezium.vm
- `volume` mysql, exact: debezium-zerobus.sh (the shell route, since removed)
<!-- /snapshot:audit -->

## Where the code falls short

| Design says | Today | Next |
|---|---|---|
| A keyless table is keyed by all its columns, so a replay is harmless | lfc-log-silver keys it by its whole row where its log carries before images (lfc-change-source `by_row`; live on CockroachDB and PostgreSQL, `zerobus_debezium.vm --model shopnokey --snap remote_query`); without them it appends the inserts (a row inserted while its snapshot is read lands twice) | before images on the engines `zerobus_debezium.vm` doesn't run yet (MySQL, SQL Server, Oracle, Db2, Informix, YugabyteDB) |
| Every snapshot is a replay read | the `volume` runs for CockroachDB, YugabyteDB and MySQL read as of T (exact) | their exports without AS OF / `yb_read_time` / the consistent-snapshot transaction |
| The snapshot comes from a snapshot method, inside Databricks | zerobus-debezium-test's Python rounds (`zerobus_debezium.bronze_rounds`): QBC for SQL Server, MySQL, Oracle and PostgreSQL, Spark's jdbc read for Db2, each after round 1 has landed; the shell test still exports on the VM for its other engines and rounds | the shell test's snapshot moved onto the same methods, then its export and upload deleted |
| Configuration stays in Databricks | the test uploads `_sources.yaml`, `_schema/` and `_plan.yaml` from the laptop | the fan-in job writes them |
| Busy is measured before the change capture starts | source counters for PostgreSQL, MySQL and SQL Server only; other engines start slow until the log's rate moves them | collectors for Oracle, Db2, Informix, CockroachDB, YugabyteDB |
| The plan is pinned once snapshots are ready | `flowthrough.observe` takes which snapshots are ready from its caller | read it from QBC's completed update or intake's record |
| The dashboard shows each ingestion | deployed by `lfc_log_silver/dashboard.py`; the fan-in bundle doesn't deploy it or run observe | a bundle resource, and observe in the fan-in job |
| A new snapshot or a type change never needs the source | AUTO CDC tables don't handle either yet | restart that table's flows from its snapshot table and the log |
| A new snapshot is a new table, swapped in | the old snapshot table (and a checkpoint's predecessor) isn't dropped | drop it once nothing reads it |
| A checkpoint when changes have rewritten much of a table, decided by routing | `flowthrough.checkpoint` runs when called | a trigger in routing: changes since the snapshot past a share of its rows, or a schedule |
| A checkpoint's steps each in their layer | `silver.checkpoint` writes the snapshot table and switches silver over in one function | "from silver" as a snapshot source beside `intake`'s; silver's part is its `renewed` handling |
| A gateway doing the CDC can take QBC's snapshot | the gateway's task always asks for its own snapshot | a task option to take none |
| A big table's snapshot from the customer's files | `intake.parquet_in_place` and `intake.files` exist, not run on a CockroachDB `initial_scan = 'only'` export | that run |
| 10,000s of tables, many sources through one log | not run | a scale run |
| A schema change is an event at its position (add with a default, rename, type change, drop), never a refresh | a change found by comparing columns recreates a view or rebuilds a MERGE table from its snapshot table and the log, which gets `ADD COLUMN ... DEFAULT x` (NULL instead of x) and renames wrong; the decision is in silver, not routing | schema events in the log from each source's record (ddl_history, Debezium's schema events, an event trigger for PostgreSQL), and routing reading them |
| A refresh is partial: a column or row patch at a position, combined by silver | a row patch for a MERGE table: a key list read once, its keys' rows fetched in parts under the source cap (lfc-change-source `patch`), applied by `silver.patch` with the log's changes after its position; a view, a shared group or a column patch still needs a new whole snapshot | patch tables (key and columns, or keys) from QBC (`table_configuration.include_columns` and `row_filter`: a probe kept 5 of 25 rows and 2 columns, as asked) or `intake`, silver's rule with the patch as one more input at its position, routing deciding from checks and drift |
| Routing as two boxes, introspect then classify, files between | introspect is spread over source skills (lfc-source-statschema, lfc-source-sizing); classify over cdc-table-plan (roles), lfc-routing (classes) and lfc-log-silver flowthrough (rates, observe, step), passing Python objects | lfc-routing `introspect` (schema, stats files) and `classify` (schema, stats, observed, decisions in; plan out), flowthrough only runs a plan |
| A person in the loop: routing_plan, routing_decisions (override columns), routing_iteration (a job's table update trigger) | decisions come as `Policy` fields in code; the dashboard shows routes, nothing to override them | the three tables, the job and its trigger; classify reads the overrides as `decisions` |
| The provisional snapshot: small tables with statistics, by spark.read.jdbc, kept as the real one while its position is in a log the table reads | none: snapshots are QBC, the gateway's, files or a test's copy | the method and the keep-or-take rule in step 7 |
| A person overrides the mapping (catalog, schema, table, column, data type) | names come from the source and the run's settings; types from the cast rules | `mapping_overrides` and silver reading it |
| Classify groups tables that repeat (n:1) by shape, a decision on a group for its members | n:1 is configured by the user (lfc-medallion stack_sql) | shape grouping in classify, groups in the plan and the dashboard |
| A log split while it runs (decisions or a rate), through one producer-restart module (Debezium, gateway adapters) | lfc-change-source `producer`: make before break and the Debezium adapter, tested live on PostgreSQL; no gateway adapter; the test's shell script still starts its servers its own way; silver reads a moved table from both logs (lfc-change-source `moved`, live on a kept Debezium split: 17 changes, the overlap's 2 once); no gateway adapter in this repo (it's internal), the test's shell script still starts its servers its own way | the plan names a new log; the producer restarts from its position into it; silver reads each table from its log after it |
| The snapshot method is chosen per table, by size, table count and transport | `snapshot_by` is `qbc`, `jdbc` (Spark's jdbc read, `lfc_change_source.jdbc_job`, chosen for an engine with no query-based connector) or `files` past 10 TB; no account of QBC's 250 tables a pipeline or of a gateway's own snapshot | jdbc for small tables by size too; routing choosing among it, QBC (in pipelines of up to 250 tables), the gateway's and files |
| Routing is a layer of its own | its decision is lfc-routing `routing.py` (the CDC package) and its runner lfc-log-silver `flowthrough.py` (the silver package) | one routing module both call |
| One silver | the fan-in builds silver with lfc-log-silver, and so does zerobus-debezium-test on all eight engines (`flowthrough.step`: MERGE, or its AUTO CDC pipeline), with history, drift and foreign key actions; the shell route and its own silver are removed | none |
| Each layer in its own skill | the snapshot sources (`qbc`, `intake`) live in the CDC package | a snapshot skill of its own |
| The log without snapshots is faster | expected, not measured | the same round with and without snapshot rows in the log, bytes read and time |

## Removed

The code that kept snapshots in the change log (`read` rows, the newest-snapshot rule, `land.gateway_snapshots`, the
log/direct snapshot path) is at the tag `snapshot-in-log-last`, if it's ever needed again.

## Where each part is checked

- **Transport:** each adapter's conformance scenario on a warehouse, and each transport landed and rebuilt equal to
  the source.
- **Silver:** every cell, offline (each reads its snapshot table and its changes) and live (each class's tables equal
  to the source after shaped rounds).
- **n:1:** the n:1 routes on their own (lfc-medallion's tests and scale runs).
- **Gold:** the marts against the model (lfc-lakehouse-builder's checks).
