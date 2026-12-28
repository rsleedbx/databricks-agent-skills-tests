---
name: lfc-fanin
description: "Deploy a fan-in ingestion the way an integrated CDC pipeline is set up (name, catalog, schema, a connector type), as a Databricks bundle that runs a notebook: fanin_dbz_zbus builds silver from the append-only change log your Debezium Server writes through Zerobus and its snapshot Volume; fanin_crdb_cdf lands CockroachDB changefeed files from a Volume into a change log. Use when the source side (Debezium, Zerobus, a changefeed) already runs and silver tables are wanted from it."
---

# A fan-in ingestion as a bundle

You run the source side (Debezium Server through Zerobus, or a CockroachDB changefeed); this skill deploys the
Databricks side. It's set up like an [integrated CDC pipeline](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/sql-server-integrated-pipeline):
a name, a destination catalog and schema, and an ingestion definition with a connector type.

| `connector_type` | You give | It creates in `<catalog>.<schema>` | Each run |
|---|---|---|---|
| `fanin_dbz_zbus` | `change_log` (the log Debezium writes), `snapshot_volume` (`_sources.yaml`: each source's snapshot table and position; `_schema/`), `source_type` | a view `cdc_log` over your log, each table's silver and `<table>__history`, `_fanin` (several sources: a schema each and an n:1 view a table) | one FlowThrough round |
| `fanin_crdb_cdf` | `changefeed_path` (a folder a table), `tables` (`database.schema.table:key1\|key2`) | the change log `cdc_log`, `_fanin` | the new files into the log |

The source side, set up and checked end to end: [zerobus-debezium-test](../zerobus-debezium-test/SKILL.md) (`--engine <engine>`,
`--phase 2`, `--keep` leaves the log and the Volume this skill reads).

## Deploy

```bash
cd skills/lfc-fanin/bundle
export BUNDLE_VAR_pipeline_name=orders-fanin BUNDLE_VAR_connector_type=fanin_dbz_zbus \
  BUNDLE_VAR_dest_catalog=<catalog> BUNDLE_VAR_dest_schema=<schema> BUNDLE_VAR_source_type=SQLSERVER \
  BUNDLE_VAR_change_log=<catalog>.<dbz schema>.cdc_log BUNDLE_VAR_snapshot_volume=/Volumes/<catalog>/<dbz schema>/snapshot
databricks bundle deploy -p <profile>
databricks bundle run fanin_job -p <profile>       # or -t scheduled: every 15 minutes
```

Variables go in as `BUNDLE_VAR_<name>`: the CLI splits a `--var` value on commas. Each run is safe to repeat: it
reuses what it made and brings silver up to date. Without a bundle, the notebook
([bundle/notebooks/fanin.py](bundle/notebooks/fanin.py)) runs the same two calls:

```python
from lfc_fanin import fanin
p = fanin.create(w, spark, name=..., catalog=..., schema=..., ingestion_definition={"connector_type": ..., ...})
fanin.land(w, spark, p)
```

With `dashboard_warehouse` (a SQL warehouse id) in `ingestion_definition` (the bundle's `BUNDLE_VAR_dashboard_warehouse`),
the first `land` deploys lfc-log-silver's FlowThrough dashboard on each silver schema and keeps its URLs in `_fanin`; a
schema whose deploy failed is tried again the next run. Each schema is deployed once: tables that come later (the
routing tables), newer dashboard files, a new warehouse or a deleted dashboard need a redeploy, with lfc-log-silver's
`dashboard.py` (same name, updated in place). A schema that is no longer the fan-in's (a source renamed, one source
become several) keeps its dashboard and its URL in `_fanin`.

With `observe_rounds` (n) in `ingestion_definition` (`BUNDLE_VAR_observe_rounds`), the first n `land`s observe
(lfc-log-silver `flowthrough.step`'s `observe_rounds`): each keyed table is a view over its snapshot and the log, and
the route the plan would give it is recorded as `proposed` (the FlowThrough dashboard shows it); a keyless table
has no silver yet (`left_out`). The next `land` pins the plan and moves each view to its route. The count is kept in
silver's `_flowthrough`, so it holds across job runs.

With `silver_method` (`view`, `merge_round` or `merge_changed`) in `ingestion_definition`, every table's silver takes
that cell instead of the one routing gives its class. A value outside these, or a `history` that isn't true or false,
is refused by `create`.

Its `fanin_dbz_zbus` silver is FlowThrough's ([docs/design.md](../../docs/design.md)): each run routes each table by
its size and measured rate (lfc-routing) and keeps its silver by that cell (lfc-log-silver: a shared group, a view, a
MERGE), with every keyed table's history (SCD type 2; `history: false` in `ingestion_definition` keeps the latest
rows only), a keyless table appended, a value that doesn't fit recorded in
`schema_drift`, and, for MySQL, the foreign keys' ON DELETE actions the binlog lacks. Several sources: one silver
table and one history a table (a table group, keyed by `_source`) in the fan-in's schema, each source from its own
position; with MySQL's derived foreign key actions, `observe_rounds` or a table that makes no group (keyless, or
its sources' copies unalike), each source in `<schema>_<source>`, then one n:1 view a table with `_source`
(lfc-medallion). The first run's choice is kept in `_fanin` (`silver_by`); a fan-in that landed by source before keeps
doing so; one that landed one source in its schema refuses a second (a new
fan-in schema lands several). A table routed to AUTO CDC fails the run: this job doesn't run that
pipeline yet.

Code: [scripts/lfc_fanin/fanin.py](scripts/lfc_fanin/fanin.py), installed as the package `lfc-fanin`
(`lfc_packages.install(["lfc-fanin"])`, which brings `lfc-change-source`, `lfc-routing`, `lfc-medallion` and
`lfc-log-silver` from the same archive: [lfc-packages](../lfc-packages/SKILL.md)); no pipeline.

## Test a database end to end

[scripts/fanin_test.py](scripts/fanin_test.py) `engine` runs both sides and the check: zerobus-debezium-test for your
side (`zerobus_debezium.vm` in the same process, any of its eight engines, model tpch (Db2 tpcb), its round hook
calling the fan-in round after rounds 1 to 3). A fan-in round is this bundle on that log and Volume (deployed on round
1, run every round, every fan-in silver table against the skill's silver of that round: `compare.py`, count and a
hash of every row; deployed to the bundle's target `test` from the fan-in's own copy of the bundle folder (`<results>/bundles/<name>`: the CLI keeps a bundle's deployment state in its folder), so tests run side by side). Then the fan-in silver's update times (`pipeline_times.py`), and
the run's containers removed from the VM. `fanin_page.py <results> <source>` writes the database's page in
docs/database-connect from those results, and refuses a test that didn't pass every round.

```bash
PROFILE=<cli-profile> CATALOG=<catalog> VM_IP=<vm-ip> WAREHOUSE=<warehouse id> \
  python3 -I skills/lfc-fanin/scripts/fanin_test.py engine --source pg --source-type POSTGRESQL
python3 -I skills/lfc-fanin/scripts/fanin_page.py ~/.lfc-test/results/fanin pg
# on vm the run and its fan-in are removed at the end; engine --keep leaves them, and then:
python3 -I skills/lfc-fanin/scripts/fanin_test.py cleanup --source crdb --source-type COCKROACHDB --epoch <run>
```

Round 3 kills every producer and starts it again: CockroachDB's and YugabyteDB's replays come under a new `ts_ns`.
The skill's silver leaves them out of the history (`replays_ns`); so does the fan-in's, from each source's
`replays_ns` in `_sources.yaml` (and `before`: whether its events carry the row before), which `zerobus_debezium.vm`
and the classic-cluster route write (`zerobus_debezium.sources_file`), with `snapshot_method` (how its snapshot was taken, the snapshot registry's name), which the fan-in's
routing Policy takes as the source's. A `_sources.yaml` without them reads as 0, false and the engine's default.

## Checks

`python3 -m unittest skills/lfc-fanin/tests/test_fanin.py` (offline): names quoted part by part, what each
connector type refuses, which errors mean a folder isn't written yet, and an added connector type.

Tested end to end per database, with the result and how to repeat it: [docs/database-connect](../../docs/database-connect/README.md).
