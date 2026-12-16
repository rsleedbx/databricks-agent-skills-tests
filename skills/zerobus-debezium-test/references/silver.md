# Silver, gold and traceability

## Traceability: the schema and silver's code, next to the snapshot

A run's volume holds everything silver was built from, so a table can be traced back to its inputs. The snapshot as of T is there (`--snap files`). The canonical schema is in `_schema/`: statschema's `schema.yaml`, from the UC connection ([scripts/schema-tsv-to-canonical.py](../scripts/schema-tsv-to-canonical.py)), from the model (Db2, Informix), or from the source's information_schema read on the host (`--schema-via volume`), each source's under `_schema/sources/`, and each evolved table's under `_schema/tables/`. Silver's code is in `_pipeline/<step>/`. Steps: `1-at-T`, then each schema change. Each is a claim (`trace-<step>`).

## Silver (phase 2)

**One rule, for every engine and model.** Silver is **lfc-log-silver**'s FlowThrough rounds (`flowthrough.step`): each table's change source (`lfc_change_source.cdc_log`, ordered by the engine's own position) over `cdc_log` and its snapshot, from the canonical `schema.yaml`. Nothing names a table, a column or a type. `--silver merge` MERGEs each table's changes on the SQL warehouse, up to the round's position; `--silver pipeline` routes every table to AUTO CDC in a serverless pipeline a silver schema (lfc-log-silver's `pipelines/auto_cdc_from_log.py`, deployed by `zerobus_debezium.silver_pipeline`). Each table gets `<table>` (SCD type 1, `CLUSTER BY` the key; a table without a key kept by its whole row when the log carries before images, else appended) and `<table>__history` (SCD type 2: each version from the row at T, a producer's replays left out by idempotency key and row). A schema change is a new `schema.yaml` and a rebuild of the changed tables from their snapshot and the log. No code is regenerated.

[scripts/scd2-history-check.py](../scripts/scd2-history-check.py) checks every version. The truth is the source's own history from T: CockroachDB's changefeed (`EXPERIMENTAL CHANGEFEED FOR ... WITH updated, cursor = T`), which has each row's commit time, or the other engines' audit table (`zerobus_debezium.audit`'s triggers). Each key's expected versions are its row at T, then its row after every insert or update, in commit order. The check compares those with the history table ordered by its start.

The types and the key come from the source's `information_schema` through a UC connection of the engine's type (POSTGRESQL for CockroachDB, PostgreSQL and YugabyteDB; MYSQL, SQLSERVER, ORACLE): `bigint`, `numeric(p,s)`, `text` map to `BIGINT`, `DECIMAL(p,s)`, `STRING`. An insecure CockroachDB node takes any password. The keys come from `key`, not `after`, because a delete's `after` is null.

The check compares every row of every table, source and silver, ordered by the key, after every round.

**CockroachDB `EXPORT INTO PARQUET` corrupts DECIMAL (v25.4.13).** It writes a DECIMAL column as `BYTE_ARRAY` annotated `DECIMAL(10,2)`, but fills it with the number's text. Readers decode the text as the unscaled integer: `21.00` (`0x32312E3030`) reads as `2155734753.76`, in Databricks and in DuckDB alike. Silver was wrong only for the snapshot rows; the change log's decimals were right. The export reads DECIMAL columns as `STRING` (`<column>::STRING`, from `information_schema`), and silver casts them back.

## Gold (phase 3)

`customer_orders` is a materialized view over silver: each customer with the count and total of their orders, `CLUSTER BY (tier)`. The check runs the same query on CockroachDB and compares every row. Results on 2026-10-20 (run 1792531795):

- **Gold equals the source** after every round (counts: internal notes).
- **The view refreshes incrementally.** The first update is `COMPLETE_RECOMPUTE` (`FIRST_COMPUTATION`), and the second is `GROUP_AGGREGATE`, `INCREMENTALIZATION_STATUS_INCREMENTAL`. That works because AUTO CDC's backing tables have row tracking and change data feed on (the shell route's pipeline, which made gold then). Read it from `event_log('<pipeline id>')`, `event_type = 'planning_information'`: `list-pipeline-events` returns those events without `details`.
- **Clustering** is as declared: bronze on `destination`, silver on `id`, gold on `tier`. `DESCRIBE DETAIL` fails on a materialized view; `DESCRIBE TABLE EXTENDED` shows `clusteringColumns` for all three.
