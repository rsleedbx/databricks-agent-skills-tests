---
name: lfc-log-silver
description: "Silver from a change log: a typed silver table per source table, kept current from an lfc-change-source change log (a Lakeflow Connect gateway's files, Debezium through Zerobus, a CockroachDB changefeed, landed into one log), each table by its route's method: a group of small tables in one table with one MERGE a round, a view (no work a round), a MERGE every round, a MERGE only when it changed, or AUTO CDC flows in a continuous pipeline. Use when many tables share a change log and silver must stay cheap for the small, slow ones and fast for the big, busy ones."
---

# Silver from a change log

A change log holds every table's events in one place. Silver is a table per source table, typed, current. A table's
code path follows two things only, how its silver is kept and where its snapshot is:

| | `shared` (a group) | `view` (at read) | `merge` (each round) | `auto_cdc` (continuous) |
|---|---|---|---|---|
| snapshot in the log | 0 | 1 | 2 | 3 |
| snapshot read in place | - | 4 | 5 | 6 |

Every method reads a table's current rows one way, `combine.current_sql` (the snapshot wherever it is, then each
key's last change after it), so every cell gives the same table. lfc-routing `routing.py`'s classes pick the
cell: `small_slow` and `small_fast` 0, `big_slow` 5 (merged only in a round that changed it), `big_fast` 6; `routing.plan`
takes a small table out of its group (to 1 or 2) when it needs its own table, carries much of its group's changes, or
is read often. A small table costs per statement (a MERGE has a fixed floor of seconds whatever it merges), a big one
per byte; transport and how many sources feed a table don't change the cell.

Code: [scripts/lfc_log_silver/silver.py](scripts/lfc_log_silver/silver.py) (the tables' SQL and state) and [silver_round.py](scripts/lfc_log_silver/silver_round.py) (the round that runs them), installed as the package `lfc-log-silver`
(`lfc_packages.install(["lfc-log-silver"])`, with the siblings it uses: [lfc-packages](../lfc-packages/SKILL.md)). The AUTO CDC
pipeline source: [scripts/pipelines/auto_cdc_from_log.py](scripts/pipelines/auto_cdc_from_log.py).

FlowThrough, the four layers (transport, a table's silver, many sources into one, gold), each in one table: [docs/design.md](../../docs/design.md).

## Use

```python
from lfc_routing import routing
from lfc_log_silver import silver, silver_round

# a Table: its change source, its method, and (snapshot read in place) its snapshot_table and position
tables = {t: silver.from_route(src[t], routing.log_for(t, size, rate, policy)) for t, (size, rate) in stats.items()}
silver_round.run(session, tables, "`main`.`silver`", to, first=True)   # views created, merged tables built
silver_round.run(session, tables, "`main`.`silver`", to)               # a round
lists = silver.auto_cdc_tables({t: x for t, x in tables.items() if x.method == "auto_cdc"})
```

- `shared`: a group's tables (one log and transport, keys landed: lfc-change-source `land.gateway_keys`) keep their
  current rows in `<schema>._latest_merged_<group>` (destination, key, the event's row as a VARIANT): one scan of the log and
  one MERGE a round for the group, with nothing a table in its SQL, and a typed view a table (the source's own typing,
  `stored_values`). A table moved into a group has its own table dropped for the view; a group with unkeyed events is
  refused (`land.backfill_keys` fills them in).
- `build` makes each merged table from its current rows and keeps the run's position in `<silver schema>._log_silver`;
  `apply` runs one MERGE a table of each key's last change after it, `threads` at once; `only_changed` skips a table
  with no event past its position (one grouped query finds them).
- A round reads each table's events by the source's own order (its position, after < seq <= to), not by when they
  landed, so the MERGE needs no sequence check: an older event landing after a newer one was merged, or after a delete,
  is never read. Neither is any event that lands at or below a position a round already read: a log must land a
  table's events in source order (or carry RESOLVED positions, as a changefeed's). Local Spark:
  `tests/test_out_of_order.py`.
- A log several producers write a table's events into, each in source order (Kafka partitions, Debezium tasks,
  Zerobus streams): `CdcLog(producer="partition")` (an expression naming the producer); the round's position is then
  the smallest of each producer's newest (`cdc_log.complete_sql`). An idle producer keeps its place by landing a
  `resolved` row at its position.
- A log whose events can land below a read position (mixed feeds, replays, event-time data): `CdcLog(late=<lookback
  in position units>)` (a number kind). Each 1:1 MERGE round reads the lookback again and applies only each key's
  newest change, kept in `<table>__seen` (keys changed within the lookback; older entries dropped each round), so an
  older event, one after a delete too, is never applied, and a newer one landing below the position is. Not covered:
  history and shared groups. A late table is never skipped as quiet (`only_changed`): its events can land below its position. Local Spark with
  Delta: `tests/test_late.py`.
- A newer snapshot of a table (a gateway tags each snapshot's rows) replaces the older one: views and builds read
  only the newest snapshot and the changes after it, a MERGE table whose snapshot is newer than the one it was built
  from is rebuilt from the log, and so is a shared group when a member's is (the state keeps each one's snapshot).
- A schema change (a table's columns, by name and type, differ from its source's now): its view is recreated, its
  MERGE table rebuilt from the log, a shared member's view recreated. Never a read of the source. An AUTO CDC
  table's entry in its pipeline's list changes instead (its columns' SQL), and `auto_cdc_refresh(old, new)` names
  it and its history for the update's full refresh; so does a move (its logs) or a new snapshot.
- `auto_cdc_tables` writes the lists for `pipelines/auto_cdc_from_log.py`, at most 999 tables a pipeline (a pipeline
  takes up to 1,000 tables, and its setup grows with its flows). Each entry names its own logs (a moved table's, a
  `Moved` source's both). A snapshot read in place adds a second flow that streams its snapshot table (an AUTO CDC
  flow reads its source as a stream, so a batch view is refused), sequenced by the snapshot's position in the change
  flow's type (`seq_type`), its columns cast to the change flow's (one it lacks: its default; session given).
  A snapshot read after its position (a replay read) whose log carries before images is streamed from its copy
  as of that position, `<snapshot table>__at` (`at_snapshot`, made once at the first build), so the history's
  version at T is each key's row before its first change, as MERGE's history gives it.
  A table with history gets `<table>__history` (SCD type 2) from the same events, a producer's replays left out
  (`replays_s`: the same destination, idempotency key, key, operation and row within that many seconds). Drift is
  recorded for AUTO CDC tables too, by `run` on the warehouse (from the log's start each round: they keep no
  position there); they aren't checkpointed.
- A snapshot read in place is a Delta table with the source's column names and types (`snapshot_table`): whatever
  took it, lfc-change-source `intake` or `qbc` made it one, so no cell reads files.
- FlowThrough's runner (`flowthrough.step`) measures each table's rate from the log, routes it and moves it when its
  route changes. Before the plan is pinned, `flowthrough.observe` keeps every table a view while its snapshot is
  taken: a view over the log alone at first, recreated over its snapshot table once that is ready (a metadata change),
  and the route the plan would give it kept as `proposed` in `<schema>._flowthrough`. `step` with the pinned policy
  then moves each view to its route, from its snapshot and the log. A run takes it with `step(..., observe_rounds=n)`:
  its first n rounds are `observe`'s (each table's snapshot from `extra`; the result has step's keys, with `observing`
  and `left_out`), counted in `_flowthrough`, and the next pins the plan (none is observed once a table is pinned).
  zerobus-debezium-test's `vm`, `run` and `run_in_ws` pass `--observe n`, lfc-fanin `observe_rounds`. A keyless table
  whose log carries before images is keyed by its whole row (`silver.keyed`, lfc-change-source `by_row`): an update
  is its row before deleted and its row after upserted, so it takes its route like any table (MERGE where a group or
  AUTO CDC can't take it), is checkpointed, and keeps no history; it is a set, so rows the source holds twice are one. Without before images a
  keyless table is left out while observed (a view can't pick its rows, and it has no route to decide): it shows up
  at the first `step`, built from its snapshot at its position and then appended; checkpoints leave it out too (its
  rows are its log's inserts). A case- or accent-insensitive source key (SQL Server `_CI_AS`, MySQL `_ci`) is given
  its key collation (lfc-change-source `collation.of`, `CdcLog(collations=)`): typed `STRING COLLATE` in the log's
  columns and cast so from its snapshot, every match is the source's, and a MERGE sets the key to its newer text; a
  shared group or AUTO CDC matches a key's text byte for byte, so such a table is kept by MERGE.
  `tests/live_collation.py` shows it with and without.
- `silver.patch(session, table, schema, name, patch, key_list, at)`: some keys made right again without a whole
  snapshot. lfc-change-source `patch.fetch` reads only the key list's keys from the source (after the log's position
  `at`), in parts sized by the table's bytes a row and run at once under the source cap; the MERGE takes each key's
  patch row or its last change after `at`, and deletes a key with neither (a collated key set to its newer text). A MERGE table only; its kept position
  stays. `tests/live_patch.py` makes keys wrong in a real source's silver table and patches them back (SQL Server
  on a DBSQL warehouse, 2026-12-24: 3,001 keys of 200,000 rows in 4 parts, 8.9 s to fetch and 2.6 s to apply, all
  equal after; the whole table re-read took 3.8 s). Each part is a remote query of a few seconds, so a patch pays off
  only where its keys are a small share of a big table; for a small table take a new snapshot.
- `flowthrough.checkpoint(session, schema, sources, to, into)`: an internal resnapshot of each table at `to`, from silver
  (`silver.checkpoint`), recorded so later rounds start there, then the log's changes up to `to` trimmed (lfc-change-
  source `land.trim`): a rebuild or a view no longer replays every change since the first snapshot.
- `flowthrough.upkeep(session, schema, sources, policy, to, into)` after a round: each table's rows, events and distinct
  changed keys since its snapshot (`since`), lfc-routing `routing.upkeep` on them, then the hot tables' logs
  compacted (lfc-change-source `land.compact`: each key's last change) and the much-changed ones checkpointed. A
  MERGE table's checkpoint is a `DEEP CLONE` into one kept `<name>__ck`, so a later one copies only changed files.
- The dashboard (one, whatever ran) shows that schema. Its FlowThrough pages
  ([scripts/lfc_log_silver/lvdash/flowthrough.lvdash.json](scripts/lfc_log_silver/lvdash/flowthrough.lvdash.json)):
  change events a minute by table and the newest one's age (`cdc_log`, or the log `--log` names), snapshots waiting
  and ready, each table's route now and proposed, and the stored tables' positions (`_log_silver`). Its routing pages
  ([scripts/lfc_log_silver/lvdash/routing.lvdash.json](scripts/lfc_log_silver/lvdash/routing.lvdash.json), lfc-routing's
  tables, in the schema `--routing` names): the latest plan, the decisions, every round, introspection runs and the
  change capture, snapshot and ingestion runs. A page whose tables aren't there is left out, so a run without routing
  tables gets the FlowThrough pages. Every run can deploy it after its first silver round (`dashboard.each`):
  zerobus-debezium-test's `vm`, `run` and `run_in_ws` with `--dashboard`, a fan-in with `dashboard_warehouse`; a schema
  whose deploy failed is tried again the next round. A page whose tables come after its schema's deploy shows on the
  next deploy (this script, or a new vm, run or stream run), not by itself; one with no page that has its tables isn't deployed
  (tried again). Over a shared log (n:1: vm's sources, a fan-in's; run and stream runs on one `--schema`), each
  dashboard counts every producer's events on its CDC pages; its table pages are its own. The files name each table a query reads as
  `__TABLE_<name>__`, so no SQL is parsed to find them (a query copied from the dashboard editor needs its table
  names put back that way). Each table's row starts with
  links to its raw CDC (the Raw CDC page, filtered to it), raw snapshot and silver (CDC + snapshot, Catalog Explorer's
  sample data). `python3 -I scripts/lfc_log_silver/dashboard.py --profile <p> --warehouse <id> --catalog <c> --schema
  <s> [--log <c.s.t>] [--routing <c.s>] [--host https://<your workspace address>]` fills in the address, the workspace id and its own id, then creates or
  updates it and publishes it. Its formats, read back from what the dashboard editor saves (the documented
  `link.templatedURL` and `displayAs: link` are ignored): a column's link is
  `"actions": {"click": {"type": "link", "urlTemplate": "{{ <url column> }}"}}`, the URL column only in the widget's
  query fields; a filter preset in a link is `/published/pages/<page>?o=<workspace id>&f_<page>%7E<filter>.s=<value>`.
- A table read across logs (a cut-over: lfc-routing `routing.history_fq`) is a source like any other.
- The flowthrough config (YAML v1, [flowthrough.schema.json](scripts/lfc_log_silver/flowthrough.schema.json), the one
  file the ft-config app links to) is a Lakeflow pipeline create request with `connector_type: FLOWTHROUGH`; only
  `flowthrough_config` (`load`, `settings`) knows its shape:

  ```yaml
  name: flowthrough-sales
  catalog: main
  schema: silver                    # the silver schema: every tenant's destination (n:1)
  configuration:                    # pipeline-wide, string values
    flowthrough.mode: hybrid        # auto_cdc | merge | hybrid (unset: merge, hot table objects on AUTO CDC)
    flowthrough.capture: ct         # ct | cdc | auto (default ct on SQLSERVER, else cdc)
    flowthrough.snapshot.read_from: primary   # primary | secondary
    flowthrough.snapshot.reader: qbc          # qbc | flowthrough | gateway
    flowthrough.transport: gateway  # gateway | integrated_cdc | debezium_zerobus | crdb_changefeed
    flowthrough.round_minutes: "10"
  ingestion_definition:
    connection_name: janedoe-sales
    connector_type: FLOWTHROUGH
    source_type: SQLSERVER          # SQLSERVER | POSTGRESQL | MYSQL | ORACLE | DB2
    table_configuration: {scd_type: SCD_TYPE_2, flowthrough.method: merge_round}   # SCD_TYPE_2 = history
    objects:
      - schema: {source_catalog: sales, source_schema: t001, destination_catalog: main, destination_schema: silver}
      - schema: {source_catalog: sales, source_schema: t002, destination_catalog: main, destination_schema: silver}
      - table:                      # the hot tier: one table object a tenant, one AUTO CDC flow a table name
          source_catalog: sales
          source_schema: t001
          source_table: trade
          destination_catalog: main
          destination_schema: silver
          destination_table: trade
          table_configuration: {trigger_interval: 5s, flowthrough.method: auto_cdc}
  ```

  `flowthrough.mode` sets each table's method unless a table object overrides it; plan lists each one and why
  ([the three modes](../../docs/design-lfc-n1.md#the-three-modes)).

  More `configuration` keys: `flowthrough.gateway.tables_per_gateway`, `flowthrough.tenant_column` (`_source`),
  `flowthrough.hot.flows_per_pipeline` (10), `flowthrough.hot.max_flows_per_pipeline` (24: below 25 tables a
  continuous pipeline, [Databricks' guideline](https://docs.databricks.com/en/_extras/documents/best-practices-building-isv-integrations.pdf#page=32); a hot table past it opens another pipeline), `flowthrough.max_dbu_per_hour`, `flowthrough.source.engine`
  (`cockroachdb`, with POSTGRESQL) and `flowthrough.debezium.*` (below). A schema
  object's `include_tables` / `exclude_tables` pick tables (`exact_name` or `regex`), the same for every tenant;
  `table_configuration` also takes `primary_keys`, `sequence_by`, `include_columns`, `exclude_columns`,
  `clustering_columns` and `flowthrough.target_freshness`. An unknown `flowthrough.*` key is an error.
- Run the plan on a saved config by clicks: the notebook [notebooks/flowthrough_run.py](notebooks/flowthrough_run.py)
  with widgets `catalog` and `schema` (it reads `/Volumes/<catalog>/<schema>/flowthrough/flowthrough.yaml`), from a
  Git folder or the job in [bundle/](bundle/README.md) (`databricks bundle run flowthrough_plan --params
  catalog=<c>,schema=<s>`).
- `flowthrough.plan(config, session=None, check=False, coefficients=None)`: a flowthrough config as its setup plan, a dry run: whole tenants a gateway (`tables_per_gateway`; else the coefficients'; else the
  documented 250), the landing and silver jobs, one AUTO CDC flow per hot source table name, schemas, grants, source
  prerequisites, warnings, and an estimate from estimate coefficients (a dict, a JSON file or a UC table).
  Pipeline-wide settings go in an optional `configuration` map of strings, as in a Lakeflow pipeline's configuration,
  read through `flowthrough_config.setting`, `transport` and `debezium` (`flowthrough_plan` re-exports them). The `debezium_zerobus` transport needs
  `flowthrough.debezium.cluster`, `.slot`, `.zerobus.client_id` and `.zerobus.secret_scope` (secrets named by scope,
  never given), with `.snapshot` (`debezium` or `jdbc`) and `.source_catalog` optional; without any, Debezium Server
  is yours to run. With them the source is on a classic cluster's driver: `check=True` reads no connection, and checks
  the tables against the source catalog file (`read_files`); `source_type` left out comes from the slot.
  `check=True` reads the connection (`DESCRIBE CONNECTION`), every tenant's tables (one `remote_query`: found, keyed,
  change tracking or CDC on, read grant) and the catalog; it runs only SELECT, SHOW and DESCRIBE. On the laptop:
  `python -m lfc_log_silver.flowthrough_plan flowthrough.yaml --check --profile P --coefficients TABLE`.
- Carry the plan out (schemas, change log, gateways or Debezium, hot pipelines, landing and silver jobs), and
  stop or remove it: **lfc-flowthrough**. How each transport's gateway is driven:
  [lfc-gateway-control](../lfc-gateway-control/SKILL.md).

## Checks

`python3 -m unittest skills/lfc-log-silver/tests/test_log_silver.py` checks, offline (fake session): each of the six
cells reads the snapshot and the changes, the MERGE SQL (deletes first, a null-safe key match), each table merged from
its own kept position, `only_changed`, a round by method (views on the first round only) and the AUTO CDC lists.
`tests/test_flowthrough_plan.py`: the config's errors by field path and its n:1 rules, its settings read flat, the gateway split, hot flows, warnings, the
estimate (the app's numbers) and that check sends only read-only statements.

`tests/live_upkeep.py` (PROFILE, WAREHOUSE, CATALOG): `flowthrough.upkeep` after a round compacts a hot view's log (rows
unchanged, one event a key) and checkpoints a much-changed MERGE table by `DEEP CLONE` (rows unchanged, log trimmed,
a second clone into the same table). `tests/live_checkpoint_cost.py`: what a clone and a compaction copy, by table
size, key layout and deletion vectors (findings.md).
