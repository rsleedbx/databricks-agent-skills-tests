# FlowThrough: from source changes to gold

FlowThrough is intelligent, low latency, high throughput, scales to 10,000s of tables and supports n:1 fan-in. Best of
all, there is never a full table refresh, by design.

- **Intelligent:** table relationships and database statistics decide whether each table is a dimension, a fact or
  realtime, and give it the snapshot and silver that fit. [design-intelligent.md](design-intelligent.md)
- **Latency:** Zerobus writes each change straight into the log, or a gateway's files are copied in once each; the
  busiest tables are kept by AUTO CDC in a continuous pipeline. [design-transport.md](design-transport.md)
- **Throughput:** one append-only log per transport, clustered by table; a table busy enough to slow the others gets
  a log of its own, sharded by key. [design-transport.md](design-transport.md)
- **Scale:** small tables share one table of changes and one MERGE a round, with a view each; big ones get a MERGE of
  their own or AUTO CDC. [design-scale.md](design-scale.md)
- **Fan-in:** each source (a line of business, a tenant, a region) into one table each, whatever transport or silver
  method it came through. [design-fanin.md](design-fanin.md)
- **No full refresh:** the source is read once a table; a schema change is an event at its position, a suspect part is
  re-read alone, and a checkpoint resnapshots from silver. [design-no-full-refresh.md](design-no-full-refresh.md)
- **Upkeep that costs the changes, not the table:** a table whose log repeats a few keys is compacted to each key's
  last change (costs the log); a checkpoint is due only once its distinct changed keys pass a share of its rows, and a
  MERGE table's is a repeated `DEEP CLONE` that copies only the files changed since the last one. Where FlowThrough
  fits poorly follows from this: [below](#where-flowthrough-fits-poorly).
  [design-no-full-refresh.md](design-no-full-refresh.md)

FlowThrough is a technique, not a package: six layers, each with many sources or ways in, and no layer depends on
another's choices.

<!-- diagram: flowthrough-overview -->
```mermaid
flowchart LR
  src[("Source<br/>databases")]
  subgraph PL ["Plan"]
    direction LR
    intro["Workspace: introspection<br/>schema + statistics"]
    plan[("Plan contract<br/>schema + stats tables,<br/>routing's decisions")]
    intro --> plan
  end
  subgraph SN ["Snapshot"]
    direction LR
    sw["Workspace: gateway,<br/>QBC, spark.read.jdbc"]
    so["Outside: the customer's<br/>own export (files)"]
    snap[("Snapshot contract<br/>a Delta or streaming<br/>table per source table")]
    sw --> snap
    so --> snap
  end
  subgraph LG ["Append-only log"]
    direction LR
    lw["Workspace: Lakeflow Connect<br/>gateway, Debezium + Zerobus"]
    lo["Outside: Debezium + Zerobus"]
    log[("Log contract<br/>one or more logs,<br/>changes only")]
    lw --> log
    lo --> log
  end
  rounds["FlowThrough rounds<br/>silver, n:1, gold<br/>(Rounds, below)"]
  src --> intro
  src --> sw
  src --> so
  src --> lw
  src --> lo
  plan --> rounds
  snap --> rounds
  log --> rounds
```

## Rounds

Every source, by any route, hands FlowThrough the same two things: a snapshot table for each source table, each as of
its position, and a change log of the changes after it. Silver is then kept in rounds:

<!-- diagram: flowthrough-rounds -->
```mermaid
flowchart LR
  snap[("1. Snapshot tables<br/>each as of its position P0")]
  log[("1. Change log<br/>the changes after P0")]
  s1["2. Silver round 1: build<br/>each table from its snapshot<br/>+ the log's events up to P1"]
  s2["3. Silver rounds 2, 3, ...: incremental<br/>only the log's events after the<br/>last round's position, up to Pn"]
  ck["Checkpoint (upkeep)<br/>keys changed ≥ 50% of rows:<br/>silver copied as the new snapshot,<br/>the log trimmed up to Pn"]
  n1["4. n:1<br/>many sources' tables<br/>into one (optional)"]
  gold["5. Gold<br/>materialized views<br/>over silver"]
  snap --> s1
  log --> s1
  s1 --> s2
  log --> s2
  s2 --> n1 --> gold
  s2 -. "when due" .-> ck
  ck -. "the next round<br/>starts from it" .-> s2
```

1. **Snapshot and change log.** What the route landed; FlowThrough reads them where they are.
2. **Silver round 1, build.** Each silver table made from its snapshot and the log's events up to the round's
   position.
3. **Silver rounds 2, 3, ..., incremental.** Only the log's events since the last round's position, up to the new one;
   a table that moved route is built again. When a table's changed keys reach half its rows, upkeep checkpoints it:
   silver itself is copied as its new snapshot and the log up to that position is trimmed (no source read). A new
   source snapshot is taken only when the old one can't be used (lfc-routing `snapshots.keep_or_take`).

   **One decider.** Each silver round runs a routing round first (lfc-routing `rounds.run_round`: the source's latest
   introspection, the events its log showed since the last round, the overrides in `routing_decisions`) and carries
   out that round's `routing_plan` (`routing.from_plan`); it doesn't plan again on its own. A table the plan lacks
   stops the round. A table moves to a new cell only after the plan proposed it `steady_rounds` rounds in a row (3
   by default; 1: at once), since each move rebuilds the table: each round records the cell its numbers gave
   (`proposed_cell`) beside the one in force (`cell`), and the `why` says when a table was held (`rounds.steady`). A
   `proposed_cell` that keeps changing is a table flapping: `proposal_changes` counts its changes over the last
   `flap_rounds` (6) rounds, and at `flap_changes` (3) its `why` says 'flapping: ...' (`rounds.flapping`; a flag: the
   hold already keeps it where it is). The plan's
   `snapshot_by` says how the snapshot travelled (`volume`: copied through a machine that
   reaches both; `object_store`: written straight to storage the workspace reads; or a query) and `snapshot_export`
   what the source's export wrote (`parquet`, `csv`, `bcp`, `backup`, `tsv`).
4. **n:1 (optional).** Many sources' copies of a table into one ([n:1 consolidation](#n1-consolidation)).
5. **Gold.** Materialized views over silver.

Each round is a row in the silver schema's `_rounds` (its kind, seconds, new change events and each silver method's
time), on the FlowThrough dashboard's Silver rounds page; it measures the time from what had landed to silver, not
the time from the source to the log. Each source's own page shows its routes into step 1:
[database-connect](database-connect/README.md).

## Three contracts

FlowThrough meets every source at three contracts, staged in Delta, and the process (silver, n:1, gold) reads only them:

| Contract | What it holds | Staged as | Today |
|---|---|---|---|
| Plan | the source's schema and statistics, and each table's route | Delta tables | lfc-source-catalog's `introspection_schema` and `introspection_stats`; lfc-routing's `routing_decisions` |
| Snapshot | every table's rows once, after its log has started | a Delta or streaming table per source table | lfc-change-source `SNAPSHOTS` (`qbc`, `jdbc`), `intake` |
| Append-only log | every table's changes, into one log or several | Delta tables, changes only | lfc-change-source's adapters (`cdc_log`, `gateway_log`, ...) |

Snapshots land per table, by any mix of methods; changes land into one or more logs, by any mix of transports. Silver
never knows which method or transport a table came through.

## n:1 consolidation

The same business data is scattered across an enterprise's databases. Each database can come through a different
transport, as long as it meets the contracts: MySQL through a Lakeflow Connect gateway and Db2 through Debezium and
Zerobus, say, consolidated into one silver, n:1 and gold.

## Transport

A transport lands contract data from a source into FlowThrough's staging. The ones tested for FlowThrough:

| Contract | Outside Databricks | In the Databricks workspace |
|---|---|---|
| Plan | | introspection: the source's schema and statistics |
| Snapshot | the customer's own export (files, landed by `intake.files`) | Lakeflow Connect gateway, QBC, `spark.read.jdbc` |
| Append-only log | Debezium + Zerobus | Lakeflow Connect gateway, Debezium + Zerobus |

## Where FlowThrough fits poorly

A checkpoint copies the files its changes touched (findings:
[deep-clone-copies-touched-files](findings.md#deep-clone-copies-touched-files)). "Contiguous" there means contiguous in
the table's files, not in its key as such: the changed rows sit in few files when the table is laid out in the order
they change in. That's primary-key order when the table is written in key order (a snapshot read in key order, or
`CLUSTER BY` its key) and its changes come in key ranges (new keys, a range of accounts); it's time order for a table
whose changes follow time (new orders, recent rows). Deletion vectors don't change it: a file whose deletion vector
changed is copied again.

What a whole copy costs is the table's bytes, its rows times its width, so width decides as much as the change
pattern:

| Table | Upkeep | Fit |
|---|---|---|
| Changes follow its layout (appends, recent rows, key ranges) | the clone copies the few files touched | good |
| A few keys changed over and over (counters, status rows), any width | compaction cuts the log to a row a key; the changed keys stay few, so a checkpoint is rare | good |
| Narrow (a normalized table), random keys changed all the time | every checkpoint copies the whole table, but the table is small | fine |
| Wide (a denormalized table, hundreds to 1,000 columns) with many rows, and changes reaching new random keys all the time | every checkpoint copies the whole wide table; between them the log is large (each event a whole wide row), so silver must be a MERGE or AUTO CDC | poor |

The poor case needs both: the bytes (wide and many rows) and distinct changed keys that keep growing across the files.
If the same random keys keep changing, the changed keys stay few: compaction handles it and the checkpoint stays rare.
There FlowThrough costs about what Lakeflow Connect's applier does: a materialized table kept every round, plus a whole
copy each time the changed keys pass the share (with a 50% share, about two bytes written for each byte of rows
changed). What it still keeps is the log, so it needs no source re-read and downstream history survives. A higher
`checkpoint_share` writes less often, and the log grows instead. Such a table is usually better ingested normalized
(the source's narrow tables) and denormalized in gold, where only the rows it joins change.

## Layers

| Layer | What it does | Detail | Skill |
|---|---|---|---|
| 1. Routing | first, the plan: the schema, the statistics and the tables in scope decide each table's CDC log, snapshot method and first silver cell; then every round, its measured rate moves it | [design-intelligent.md](design-intelligent.md) | lfc-routing `routing`, lfc-log-silver `flowthrough` |
| 2. CDC | every source's changes (Zerobus, a gateway, a changefeed, ...) into one shape: an append-only change log, changes only | [design-transport.md](design-transport.md) | lfc-change-source |
| 3. Snapshot | every table's rows once, by the method routing chose (a direct JDBC read, QBC, a gateway's own, the customer's files), into a Delta table of its own, after its CDC has started | [design-no-full-refresh.md](design-no-full-refresh.md) | lfc-change-source (`qbc`, `jdbc_job`, `intake`) |
| 4. Silver | combines them: the snapshot table and the log's changes after it, kept by the cell routing chose (view, shared group, MERGE, AUTO CDC) | [design-scale.md](design-scale.md) | lfc-log-silver `silver` |
| 5. n:1 | many sources' tables into one | [design-fanin.md](design-fanin.md) | lfc-medallion |
| 6. Gold | marts on the n:1 tables | [design-fanin.md](design-fanin.md) | lfc-lakehouse-builder |

So the cases add up instead of multiplying: a new CDC source is one row in layer 2, a new snapshot source one row in
layer 3, a new kind of table one cell in silver.

Where the code doesn't meet this design yet, and what has been tested: [design-audit.md](design-audit.md).
The three modes (hot, merge, hybrid) and the least change Lakeflow Connect's AUTO CDC ingestion needs for n:1:
[design-lfc-n1.md](design-lfc-n1.md).
