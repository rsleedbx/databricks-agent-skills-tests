# Many tables: MERGE silver, measured limits, and placements

`--silver merge` is **lfc-log-silver**'s FlowThrough step on the SQL warehouse: each round, each table's changes up to the round's position are MERGEd into it, only for the tables that have any:
- **Current rows** take each key's newest change.
- **History:** each version ends at its key's next change (the next version or a delete), so a version that arrives late still lands in order.
- **Producer replays:** after a restart, Debezium resends events; a replay of one already applied (the same idempotency key and row) is left out of the history.
- **Schema drift** is recorded in `schema_drift`. A rebuild takes the changed tables from their snapshot and every event in their change log.
- **A moved table** reads its own log (`cdc_log_<t>`).
- **Gold** is a materialized view, made and refreshed by SQL after each round.

Through rounds 1 to 5 on `shop`, MERGE silver and the AUTO CDC pipeline (`--silver pipeline`) pass the same checks: changes, producer restart and history, the moved table, an added column, a dropped and a retyped one, and gold.

Tested on the Azure VM with empty tables, 2026-10-22, on the shell route (its own pipeline and MERGE jobs; outcomes: internal notes):

| Silver | Source tables that passed | Where it stopped |
|---|---|---|
| Pipeline (AUTO CDC) | the scales tried, on 4 pipelines | Not tried higher: start-up grows with the tables in a pipeline |
| MERGE job | the scales tried, in one schema | The schema's table quota (Unity Catalog's 10,000 tables per schema) |
| MERGE jobs, a schema each (4 jobs, split) | the scales tried, across 4 schemas | Not tried higher |

A pipeline declares every table, view and flow when each update starts, and resolving that graph is most of each update, even one with no changes. MERGE declares nothing per table, so a run with no changes doesn't grow with the table count. At large table counts, silver has to span more than one schema (`--pipes K --split`), or the account team raises the quota (it isn't fixed).

Found on the way, and fixed:
- TPC-E has both `holding` and `holding_history`, so the history tables' suffix is a setting (`cdc.history_suffix`); the run uses `__history` when `__history` would clash with a source table.
- On a VARIANT column a bracketed field follows a colon: `key:['SK_TimeID']`.
- An append-only table with a `TIMESTAMP_NTZ` column needs the `timestampNtz` table feature turned on.
- A `once` append flow takes a batch source only, so only the AUTO CDC snapshot flows are `once`.

**Producer limit.** Debezium Server 3.7.0 waits a fixed 40 s for its connector task to start, and doesn't read `task.management.timeout.ms`: the log says "Waiting max. for 40000 ms" whatever it's set to. At start, the CockroachDB connector runs the JDBC column-metadata query once per table, which is slow on CockroachDB, so one producer starts only a few hundred tables at most (measured counts: internal notes); several producers against the one node didn't help either.

**More producers, started one at a time.** `--dbz-shards K` splits the tables over K Debezium Servers, one changefeed each, and starts them one after another: each waits for the one before to reach `POLLING_TASKS` (or fail). Started all at once, the servers' JVMs compete for the host's CPU and spend the 40 s starting up. On the 4-vCPU test VM, servers started one at a time streamed their tables; servers started all at once mostly got none to stream (measured counts: internal notes). Keep a server's tables well under what starts in 40 s, and count its changefeed against CockroachDB's recommended maximum per cluster (see lfc-source-sizing's limits).

## Composite: a placement per table group

`--placement <placement.yaml>` gives each table group its own producers, bronze and silver ([scripts/placement.py](../scripts/placement.py); an example: [placements/shop-busy-quiet.yaml](../placements/shop-busy-quiet.yaml)). Each group lists its tables or a pattern, and says:
- its producers: how many Debezium Servers, started one at a time;
- its bronze: `own` (`cdc_log_<table>`, its events copied there from `cdc_log` each round) or `shared` (`cdc_log`);
- its silver: `pipeline` (AUTO CDC, a pipeline for the group's tables) or `merge` (MERGE on the warehouse).

`zerobus_debezium.layout` numbers the servers over the groups. Only MERGE tables are checkpointed; gold is made by SQL after both silvers, over both. With 5 rounds and no table move, on CockroachDB and MySQL so far (`--sink zerobus`).
