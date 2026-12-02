# Many sources, bronze, and schema drift

The common case: N identical tables on many hosts, merged into one silver table per table. The design aims at 10,000s of source tables and many hosts, without a schema change stopping anything upstream.

**Many sources (`--nsrc N`).** The test runs N databases with the model side by side on one host.
- **Producers:** each database has its own producer (a Debezium Server each; on the Kafka route, every source's connector runs in one worker). Each producer's destination prefix is `<engine short name><i>.<schema>`.
- **Volume:** `_sources.yaml` lists each source's prefix, T and snapshot format. Snapshots go to `<table>/<prefix>/`, so the folder names the source.
- **Silver:** a schema a source (`<run schema>_silver<i>`); the run's schema has each table as a view over every source's silver, with `_source`, so identical keys from different hosts stay apart, and each key's changes are ordered within its own source.
- **Gold:** with more than one source, gold is `models/<model>-gold-multi.sql` (the same query, grouped by `_source` too). It's checked against the single-source query run on each source.

**Bronze.** Every producer writes the one shared change log, `cdc_log`, and silver reads it filtered by table. A placement (`--placement`) gives a group its own bronze, `cdc_log_<table>`. The shell route's fan-out job (`BRONZE=fanout`) and per-table routing at the source (`BRONZE=per-table`) are dropped: neither has a recorded run on this route.

**Moving a table.** After round 3 the first table with a key moves out of the shared log (`--no-move` to skip, `--move-table <t>` to choose another):
- its events, from the log's beginning, go into `cdc_log_<t>` in one statement;
- its change source reads that log from then on, and each round's new events are copied there before silver (`feed_moved`);
- its silver is rebuilt from it, that table only.

It needs `cdc_log` kept back to T, and the other tables don't stop. The claim is `move-<table>`, and rounds 4 and 5 then run with that table on its own bronze.

**Schema drift (`--on-drift record`, the default).** Silver keeps flowing on the columns it knows:
- a value that doesn't fit its type becomes NULL;
- a dropped column gets its default, or NULL;
- a new column waits.

Each drift is recorded once per table, source, kind (`type`, `missing`, `new`) and column in each silver schema's `schema_drift`, with the last position and a sample row.

Evolution is per table:
1. read every source's schema again;
2. merge them with [scripts/schema-union.py](../scripts/schema-union.py), which widens types (integer < long < decimal < string) and refuses tables whose primary keys differ;
3. write each changed table to `_schema/tables/<table>.yaml`;
4. rebuild only those tables from their snapshot and the append-only change log.

The other tables never stop. `--on-drift fail` (cast strictly, stop at the first misfit) is dropped: it has no recorded run.

In the test:
- **Round 4** adds `lfc_r4` on source 1 only.
- **Round 5** drops and retypes on source N only.
- **Claims:**
  - `drift-flows-on-<n>`: the update with the old schema completes;
  - `drift-recorded-<n>`: `schema_drift` has the expected rows;
  - `evolve-<n>`: the union changed only that table;
  - then silver equals each source on that source's own columns.
