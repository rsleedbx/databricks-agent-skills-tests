---
name: lfc-gateway-control
description: "Drive a Lakeflow Connect gateway for an applier of your own, without LFC's destination tables: a separate gateway run from a task you write, or an integrated CDC pipeline's gateway run by validate-only updates; then read what it staged (snapshots, change files, positions). Use when a test or an own applier (FlowThrough) needs a gateway's staged files, or when asked whether a gateway can run without its applier."
---

# Gateway control: a gateway for an applier of your own

A Lakeflow Connect gateway reads the source and stages snapshots and change files on a Volume; the applier (the
ingestion pipeline) writes the gateway's task and applies what it staged. There are two ways to have the gateway
without LFC's applier, and FlowThrough (**lfc-flowthrough**) uses either one, set by
`flowthrough.transport`:

| | Separate gateway, your own task (`gateway`) | Integrated CDC, validate-only (`integrated_cdc`) |
|---|---|---|
| What is made | a gateway pipeline (`gateway_definition`), continuous | an integrated CDC pipeline (`ingestion_definition`, `connector_type: CDC`) |
| Who writes the task | you: `gateway_task.py` (`manager/taskSet/input/<applier id>_config.json`, its `.md5`, a versioned copy) | the pipeline, at each update, from every table in its definition |
| How it captures | runs until stopped; with no task it waits | one validate-only update at a time: the gateway runs as long as the update, no flows run |
| Snapshot | per gateway: QBC or the replicant (`pipelines.gateway.snapshot.useQBCSparkSnapshot`); skippable (routes in the contract) | always QBC |
| Tables | any; one gateway serves several appliers' tasks | each source table needs its own destination name (none is written) |
| Stop | `pipelines/<id>/stop` | the update ends on its own |
| Staging | `/Volumes/<gateway storage catalog>/<schema>/__databricks_ingestion_gateway_staging_data-<id>/<id>/` | the same layout under `data_staging_options`, else the pipeline's catalog and schema |

`lfc_watch.core.root_of(spec, id)` gives either one's staging folder; everything that reads staging (landing, snapshot
copies, positions) is the same for both.

## Scripts

```bash
S=skills/lfc-gateway-control/scripts PY=${PYTHON:-$HOME/.venvs/<project>/bin/python3}
$PY $S/gateway_run.py <pipeline id> --profile <PROFILE>                    # one validate-only update, what it staged
$PY $S/gateway_run.py <pipeline id> --profile <PROFILE> --runs 3 --gap 60
$PY $S/gateway_run.py <pipeline id> --profile <PROFILE> --list             # the validate-only updates (event log)
cd $S
$PY -m lfc_gateway_control.gateway_task show|new|add-table|resnapshot --gateway <id> --profile <PROFILE> ...   # a separate gateway's task
$PY -m lfc_gateway_control.gateway_state <gateway id> --profile <PROFILE>          # where it stands per table, beside the source
$PY -m lfc_gateway_control.staging_gc --gateway <id> --warehouse <id> --log <table> --name <gw> --profile <PROFILE>   # dry run
$PY -m lfc_gateway_control.gateway_contract check --gateway <id> --profile <PROFILE>   # read-only, live
```

Leave out `--profile` inside a workspace. A notebook or job calls each module's `main([...])`. The packages it needs
(lfc-rest, lfc-change-source, lfc-pipeline-watch, lfc-fanin, lfc-source-contract) come from this checkout or
`lfc_packages.install(["lfc-gateway-control"])`.

| Module | Does |
|---|---|
| `task` | read, create, add a table to and resnapshot a separate gateway's task: compact JSON, its raw-MD5 `.md5`, the versioned copy, the supported-versions manifest first |
| `producer` | a separate gateway as a change-log producer: made or reused by name, the task written, started, landed |
| `integrated_gateway` | an integrated CDC pipeline used only for its gateway: its objects (one destination a source table), made or brought up to date by name, `capture()` starts a validate-only update unless one runs |
| `state` | a gateway's published cursor and state backup per table, against the source's own position |
| `contract` | what an applier of our own can make a separate gateway do, as claims with how to re-check each: [references/gateway-contract.md](references/gateway-contract.md) (`render` writes it) |
| `staging_gc` | change files the change log holds whole and unchanged for a grace period, deleted (dry run by default) |
| `fanin_cdc` | lfc-fanin's `fanin_cdc` connector: gateways of ours feeding one change log |

## Behaviors seen

Integrated CDC with validate-only updates, on SQL Server (CT and CDC tables):

- Each update writes a new task with every table in the ingestion definition, at
  `manager/taskSet/versioned_input/<pipeline id>/config.<epoch ms>.json`.
- A snapshot cut off when an update ended completed in a later update; a later update staged changes an earlier one
  had not; the destination schema stayed empty.
- Once ended, a validate-only update is neither listed nor returned by the updates API; its `create_update` event in
  the event log has `validate_only: true` (`gateway_run.py --list` reads it).
- Two source tables mapped to one destination name fail validation with
  `CDC_MULTIPLE_SOURCE_TABLES_MAPPED_TO_SAME_DESTINATION_TABLE`.
- Your own task beside the pipeline's (another applier id): the gateway took both; the update stopped once the
  pipeline's own tables were caught up, with your task's snapshots part way, and changes were staged only for
  tables already snapshotted. A table in both fails with `CDC_APPLIER_SOURCE_TABLE_ALREADY_REGISTERED_IN_GATEWAY`. So the
  integrated route lists every table in the pipeline's own definition.

A separate gateway with your own task: [references/gateway-contract.md](references/gateway-contract.md) (CDC without
a snapshot, setting a start position, a cursor older than the source keeps, the snapshot mode per gateway).

## Staging layout

`<root>/snapshot/<uoid>/<ts>/` (Parquet, encoded column names), `snapshot/<uoid>/qbc_checkpoint/`, `cdc/<start ms>/<n>`
(JSON lines with `table_id` and `cursor`), `metadata/general_table_schemas/` and `metadata/table_schemas/` (uoid to
table and columns), `manager/taskSet/`, `backup/` (state backups). Readers: lfc-change-source `gateway_staging`.

## Checks

`python3 -m unittest discover -s skills/lfc-gateway-control/tests` (offline; the sibling skills' `scripts/` on
`PYTHONPATH`).

Related: **lfc-flowthrough** (deploys either route), [lfc-change-source](../lfc-change-source/SKILL.md)
(landing and snapshot copies from staging), [lfc-pipeline-watch](../lfc-pipeline-watch/SKILL.md) (a pipeline's flows and errors).
