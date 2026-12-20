---
name: lfc-source-catalog
description: "The one reader of a live source database: its schema.yaml and stats.yaml (statschema's canonical format) from the catalog, no table scans and no row data. Two routes: through a Unity Catalog connection (introspect: tables, columns, keys, rows and bytes, ten engines, on demand and kept by run), or the collectors run on the database (column statistics, each table's activity, the top queries; PostgreSQL, MySQL, SQL Server) and to-canonical.py. Routing's first box, and the input for shaping test data. Use to describe a source's tables before planning CDC, sizing, or building a copy."
---

# A source's catalog

Routing's first box ([docs/design-intelligent.md](../../docs/design-intelligent.md), "Two boxes"): a source
database in, two files out, nothing else, so routing (lfc-routing `classify`), data generation (lfc-source-datagen)
and sizing (lfc-source-sizing) each take it without what the others need.

| File | Holds | Read from |
|---|---|---|
| `schema.yaml` | each base table's columns (canonical type, native type, not null, default), primary key, foreign keys with their actions | [`sql/infoschema-columns.sql`](scripts/lfc_source_catalog/sql/infoschema-columns.sql), [`sql/pg-keys.sql`](scripts/lfc_source_catalog/sql/pg-keys.sql) or [`sql/infoschema-keys.sql`](scripts/lfc_source_catalog/sql/infoschema-keys.sql), [`sql/mysql-*.sql`](scripts/lfc_source_catalog/sql/mysql-columns.sql) |
| `stats.yaml` | each table's rows and data bytes | [`sql/size/<engine>.sql`](scripts/lfc_source_catalog/sql/size/), the queries lfc-source-sizing runs |

```bash
uv run scripts/introspect.py --profile P --warehouse ID --connection lfcddemo-azurevm-pg --engine postgres \
  --database postgres --schema lfcddemo --out out/
```

In Python: through a UC **JDBC** connection with Spark's jdbc source (`via="jdbc"`, the default: a notebook or job,
any engine with a driver, Spark's read options later), or a standard connection with `remote_query` on a SQL
warehouse (`via="remote_query"`: from the laptop, the command line above). Either way
`from lfc_source_catalog.introspect import introspect; schema, stats = introspect(session, conn, "mysql", schema="app")`.
The documents are statschema's format, from [`canonical.convert`](scripts/lfc_source_catalog/canonical.py), the conversion the collectors' `to-canonical.py` uses too.

Engines: PostgreSQL, YugabyteDB, CockroachDB (keys from `pg_catalog`: `information_schema`'s constraint views show
only tables the login owns), SQL Server, MySQL and MariaDB (`information_schema`; MySQL names its columns in upper
case). Oracle, Db2 and Informix have size queries but no columns or keys query yet.

## On the database: column statistics, activity, top queries

When a UC connection isn't there, or the copy needs column-level statistics (null fractions, distinct counts, most
common values, histograms), the customer runs the collectors on their database ([references/collect.md](references/collect.md)
for privileges and fields), and [`to-canonical.py`](scripts/to-canonical.py) turns the output into the same two files.

| Collect | Script | Output |
|---|---|---|
| Schema and statistics | [`collect-postgres.sql`](scripts/collect-postgres.sql), [`collect-mysql.sql`](scripts/collect-mysql.sql) + [`mysql-normalize.jq`](scripts/mysql-normalize.jq) | `raw.json`, then `to-canonical.py raw.json schema.yaml stats.yaml` |
| Each table's inserts, updates and deletes, after real traffic | [`collect-activity-postgres.sql`](scripts/collect-activity-postgres.sql), [`collect-activity-mysql.sql`](scripts/collect-activity-mysql.sql) | `activity.json` (for **cdc-table-plan**) |
| Changes per table per hour, from the change journal | [`collect-activity-hourly-sqlserver.sql`](scripts/collect-activity-hourly-sqlserver.sql) (SQL Server, tables with change tracking or CDC); others below | `activity-hourly.psv` |
| The top queries and their plans | [`collect-queries-postgres.sql`](scripts/collect-queries-postgres.sql), [`collect-queries-mysql.sql`](scripts/collect-queries-mysql.sql) | `queries.json` (statschema's `replay.py`) |


```bash
psql -X -At -v schema=sales -v values=none -f collect-postgres.sql > raw.json                 # Postgres: catalog only
psql -X -At -v top=50 -v search_path=sales -f collect-queries-postgres.sql > queries.json     # plans only, nothing runs
# MySQL: the DBA builds histograms first (ANALYZE TABLE t UPDATE HISTOGRAM ON ...: samples each table once)
mysql -N -B -r -e "SET @db='sales', @vals='none'; SOURCE collect-mysql.sql" sales | jq -f mysql-normalize.jq > raw.json
mysql -N -B -r -e "SET @db='sales', @top=50; SOURCE collect-queries-mysql.sql" > queries.json
```

**Ask the customer which `values` level they accept** before they run it:

| `values` | The file has | The copy gets |
|---|---|---|
| `none` (default) | No data values: names, types, keys, counts, null fractions, distinct counts, frequencies, widths | The shape, with stand-in values |
| `ranges` | Also min, max, histograms, and most common values of numeric and date columns | Also real numeric and date ranges, peaks, and distributions |
| `all` | Also the most common values of text columns, and MySQL's statement samples | The same as `ranges`: text values are never copied |

Table and column names are in the files at every level; rename them consistently in the files if they are sensitive. The query texts have no literals (Postgres and MySQL replace them with `$1` / `?`).

The same collector on a generated copy checks it against the source (statschema's `compare.sql`).

## When each table is busy

The activity collectors give totals; it doesn't say *when*. The busy tables change with the time of day: an OLTP database has its order and payment tables hot by day, and a nightly batch (aggregation, loads, purges) hits a different set. A change-capture test or sizing that assumes one busy set misses the other, so read the hours from the database's own change journal, over the window it still holds:

| Source | Journal | How |
|---|---|---|
| SQL Server | change tracking, CDC | [`collect-activity-hourly-sqlserver.sql`](scripts/collect-activity-hourly-sqlserver.sql): change tracking per changed key (net: a key changed twice in an hour counts once) with `sys.dm_tran_commit_table` times; CDC per change with `cdc.lsn_time_mapping`. Needs `VIEW SERVER STATE`. Tested 2026-10-23 on SQL Server 2022 |
| SQL Server, no CDC/CT | none kept | sample `sys.dm_db_index_usage_stats.user_updates` per table every hour and take the differences (cumulative since the last restart) |
| MySQL | binary log | `mysqlbinlog --base64-output=DECODE-ROWS -v <binlog file>`: each event's `#yymmdd hh:mm:ss` line and its `Table_map: \`db\`.\`table\`` give changes per table per hour (not run yet) |
| PostgreSQL | WAL | no per-table history is kept beyond the WAL; sample `pg_stat_user_tables` (`n_tup_ins`, `n_tup_upd`, `n_tup_del`) every hour with the activity collector and take the differences (not run yet) |
| Oracle | redo | LogMiner `V$LOGMNR_CONTENTS` grouped by `SEG_NAME` and the hour of `TIMESTAMP` (not run yet) |

Without the customer's database, the TPC workloads give the usual shapes: which tables each transaction writes, and which a batch maintains ([lfc-source-sizing references/workload-patterns.md](../lfc-source-sizing/references/workload-patterns.md)). Use both phases in a test: a few hot tables, then a different hot set (lfc-schema-change-test `sqlserver-ct-net-changes` `BUSY_PCT`).

## Gotchas

- **Statistics are estimates.** Postgres samples 30,000 rows per table (`default_statistics_target` 100); MySQL's row counts are InnoDB's estimates and its histograms are sampled, and keep only the first 42 characters of a string: such a value is written as not known (`canonical.cut`). The copy reproduces what the statistics say. A flagged high-cardinality column on a MySQL copy is often MySQL's estimate: check it with `COUNT(DISTINCT)` on the copy (it's test data).
- **MySQL caches row counts** in `information_schema` for up to a day: the collector sets `information_schema_stats_expiry = 0`; run `ANALYZE TABLE` on the copy before collecting from it.

## On demand, kept by run

A person asks for a run by adding a row to `introspection_request` (n, source, engine, database, src_schema), from the
dashboard's editable table; the bundle's job ([bundle/](bundle/databricks.yml), a table update trigger on that table)
runs [`history.run_pending`](scripts/lfc_source_catalog/history.py) through the request's JDBC connection. Each run is appended: `introspection_runs` (status,
error, the documents classify reads, what changed since that source's previous run: tables and columns added or
dropped, a type or key changed, rows grown), `introspection_schema` (columns) and `introspection_stats` (rows, bytes).
`history.latest(session, schema, source)` gives a source's last documents. Live (2026-11-26): a row added, the
triggered run a short time later; a bad connection recorded as a failed run.

## Checks

`python3 -m unittest skills/lfc-source-catalog/tests/test_introspect.py` (offline, a fake session): the three
statements, type text per engine, a composite foreign key and its action, a keyless table, rows and bytes of the
schema asked for. `tests/test_history.py` (offline): rows, changes between runs, pending requests, a failed run.
Live (2026-11-26): the demo VM's PostgreSQL, MySQL and SQL Server `lfcddemo` tables, keys and
row counts as the databases have them.
