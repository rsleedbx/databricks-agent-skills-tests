---
name: lfc-staging-connector
description: "Read many Lakeflow Connect gateways' staging folders as one table per table name, every tenant's rows in it with a tenant column in the primary key, and serve that as a Lakeflow community connector, so the community framework's ingestion pipeline applies each table with one AUTO CDC flow. Use for the n:1 hot path (many tenant schemas with the same tables into one table each) without a land job, or to prototype FlowThrough as a community connector."
---

# Gateway staging as one table per table name (a community connector)

A prototype of T6 in [design-lfc-n1.md](../../docs/design-lfc-n1.md): the gateways stay as they are, and their
staging folders are read as one table per table name. The tenant (the source schema by default) becomes a column and
the first column of the primary key. Served through the
[Lakeflow community connectors](https://github.com/databrickslabs/lakeflow-community-connectors) framework's
`LakeflowConnect` interface (framework 0.2.0), its ingestion pipeline makes one AUTO CDC flow (`apply_changes`) per
destination table, plus a delete flow. With 60 table names that is 60 flows, whatever the tenant count.

| Part | What it does | Needs |
|---|---|---|
| `lfc_staging_connector.staging` | the tables, their keys and columns, rows and offsets, from the staging files | Python (and `pyarrow` for snapshots) |
| `lfc_staging_connector.connector` | `StagingLakeflowConnect` and `StagingDataSource` for the framework | `pyspark`, the framework's wheel |
| `scripts/pipelines/ingest.py` | a pipeline source file: register, then `ingest()` one object a table | a Lakeflow pipeline |

## How a table is read

- **Tables:** every gateway's schema files (`metadata/table_schemas/<table id>/target_schema.<n>.json`, the largest
  `n`). A table one tenant lacks is still one table, and that tenant gives no rows. Each column takes its widest type
  across tenants (`lfc_medallion.coltypes.widest`). The tenants' primary keys must agree. A keyless table is refused,
  because AUTO CDC needs a key: keep it on the merge route.
- **Rows:** a member (one tenant's table in one gateway) first gives its snapshot, as upserts at the snapshot's
  position, then the changes after that position. A snapshot is read only once its table token
  (`metadata/snapshot/table_tokens/<table id>.json`) says `FINISHED`; the token names its folder and its position
  (`startCursor`, else the largest `__sequence`). Until then the member gives nothing. Inserts and updates come through `read_table`, deletes (keys and cursor) through `read_table_deletes`.
- **Cursor column (`_seq`):** the gateway's cursor, then `-0` for a delete or `-1` otherwise, so a delete and an insert
  at one cursor are both read and apply delete first. It's the `sequence_by` of both flows. Cursors compare as text,
  which is commit order because the gateway writes them at a fixed width (`<LSN>-<counter>`). A snapshot with no
  position (no `startCursor`, no `__sequence`) is refused: the changes before it couldn't be told from those after.
- **Key changes:** change files carry the row after a change, not before, so an update that changes a primary key
  is applied correctly only if the gateway writes it as a DELETE and an INSERT. Not checked here.
- **Offset:** for each member, the change file it reads next (segment and file, re-read because the gateway may still
  be writing it) and the newest cursor it has given. A change is given once, when its cursor is past that. A tenant
  with no snapshot yet gives nothing, and starts from its gateway's first change file once its snapshot lands. A line
  that doesn't parse ends the file until the next read. `max_records_per_batch` spreads a read over calls.

## Connection options (`connector_spec.yaml`)

`staging_roots` (comma-separated gateway staging folders) or `staging_schema` (`/Volumes/<catalog>/<schema>`: every
`__databricks_ingestion_gateway_staging_data-<gateway id>` volume in it); `tenant_from` (`schema`, `catalog` or
`catalog.schema`); `database`, `tenants`, `tables` (filters); `tenant_column`, `cursor_column` (the added columns'
names). A tenant's table staged by two gateways is refused, and so is a gateway that writes partial row updates
(`partialRowUpdateEnabled` in its `metadata/general_metadata.json`): an update's missing columns would overwrite
stored values with null. Columns are matched by column id with the current schema file's names, so a rename keeps a
column's values and a change from before a column was added has none for it.

## Tests

| Test | Runs in the offline checks | Covers |
|---|---|---|
| `tests/test_staging.py` | yes (`uv run --with pyarrow`) | the reader on fixture folders: two gateways, three tenants, two tables (one only two tenants have), snapshot then changes, resumed offsets, deletes, a change file and a snapshot still being written, the token's position, an empty snapshot, a tenant staged later, limits, refusals |
| `tests/test_connector.py` | no: needs pyspark 4.2 and the framework's wheel | the interface: schema as Spark types, the metadata, both reads |
| `tests/test_spark_local.py` | no: also needs Java | through the framework's `lakeflow_connect` data source on local Spark: the metadata virtual table, a batch read, a stream and its delete flow, a stream resumed from its checkpoint |

Each file's docstring has its command.

## Not known until measured

- **Throughput.** A table reads every member's snapshot and every change file of its gateways in one Python process
  (the simple stream reader, no partitions), and each table reads the change files again, as does its delete flow. A
  1,000-tenant table's round time through the Python Data Source is unknown. Grow it with the design's ladder
  (N = 2, 4, 8, ...) and the 2x-N growth rule (the repo's perf method) before relying on it.
- **Offset size.** An offset holds one entry a member: about 1,000 a table at 1,000 tenants, each checkpointed.
- **AUTO CDC across the two flows.** The upsert and delete flows are ordered only by the cursor column; that a delete
  and a later insert of the same key land in order across the two flows is the framework's design, untested here.
- **Value types.** Change files carry decimals and timestamps as text, and snapshots are converted to the same; how the
  framework parses each type into its Spark type is tested here for the types in the fixtures only.

## Not done

- A new snapshot of a member (a newer snapshot folder) isn't read again, and rows missing from it aren't deleted: that
  table needs a full refresh.
- The tables' staging layout is the gateway's internal format
  ([gateway contract](../lfc-gateway-control/SKILL.md)); a gateway release can change it.
- A live try: a Unity Catalog connection of type `COMMUNITY` with these options (`CREATE CONNECTION ... TYPE
  COMMUNITY OPTIONS (sourceName ..., staging_roots ...)`, or **Add Custom Connector** in Add data), a pipeline whose
  environment has the framework's wheel and this skill's three packages, and `ingest.py` as its source. Whether a
  custom `sourceName` is accepted outside the framework's repo is to check there.
- FlowThrough YAML as the option: the staging folders are known only once the gateways exist; the plan listing each
  hot pipeline's staging folder (T1) is what the option would read.
