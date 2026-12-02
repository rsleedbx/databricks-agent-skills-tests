---
name: lfc-downstream-history
description: "Keep the history of a Lakeflow Connect destination table when the connector can't (SCD type 1 only, or a full refresh that overwrites it): the routes ranked by how simple they are to set up and operate, what breaks each one (a full refresh of the table, a gap, reruns), the recovery, and harness scripts that test a route through that whole lifecycle. Use when a field question asks for an audit trail, versions or SCD type 2 on a connector or table that doesn't offer it, before building one."
---

# History downstream of a Lakeflow Connect table

Some connectors write only SCD type 1 or append-only tables (SharePoint files: `SCD_TYPE_1`; structured files: `APPEND_ONLY`), and a full refresh empties and reloads a table. When a customer needs history anyway, there are several routes. **Pick the simplest one that survives the events the customer will hit**, and test it through those events before offering it: a route that works only until the first full refresh is a limitation, not an answer.

## Routes, simplest first

| # | Route | Setup | Operation | Full refresh of the table | Tested |
|---|---|---|---|---|---|
| 1 | The connector's own SCD type 2 | One setting | None | The connector's documented behavior | Per connector: check its docs |
| 2 | Append-only table (structured files) | None | None | History lost | Docs |
| 3 | [AUTO CDC FROM SNAPSHOT](#3-auto-cdc-from-snapshot) | One pipeline, 5 lines | Full scan per run | Keeps working, nothing to do | Yes: claims passed |
| 4 | [Change feed → log + AUTO CDC](#4-change-feed-into-a-log-and-auto-cdc) | One pipeline, ~60 lines | Recovery pipeline after a refresh | Breaks the reader; recover | Yes: claims passed |
| 5 | MERGE written by hand | Most code | You own ordering, deletes, replays | Your code decides | Debezium silver (below) |
| 6 | Delta time travel | None | Within the retention window | Versions kept until vacuum | Docs |

Rows 1, 2 and 6 aren't pipelines you build; check the connector's docs for 1 and 2. Rows 3 to 5 are. **Pick: route 3** where the connector has no SCD type 2: the simplest to set up, and nothing to do after a full refresh. Route 4 only when a full table scan per run costs too much (a large table, frequent runs): it reads only the changes. The ranked comparison is [options.yaml](options.yaml) (**options-first** `options.py render`).

## Data paths

```mermaid
flowchart LR
  SRC[("Source<br/>SharePoint, database")] --> LFC["Lakeflow Connect<br/>ingestion pipeline"]

  LFC -- "1 SCD_TYPE_2, where<br/>the connector offers it" --> D1[("Destination table<br/>SCD type 2")]
  LFC -- "2 APPEND_ONLY<br/>(structured files)" --> D2[("Destination table<br/>append-only")]
  LFC -- "SCD_TYPE_1" --> DEST[("Destination table<br/>SCD type 1")]

  DEST -- "3 full read each run" --> SNAP["History pipeline<br/>AUTO CDC FROM SNAPSHOT"]
  SNAP --> H3[("history<br/>SCD type 2")]

  DEST -- "4 change data feed" --> FEED["History pipeline<br/>append flow"]
  FEED --> LOG[("audit_log<br/>every change")]
  LOG --> SCD["AUTO CDC<br/>SCD type 2"]
  SCD --> H4[("audit_scd2")]

  DEST -- "5 change data feed" --> MERGE["Job or pipeline<br/>MERGE you write"]
  MERGE --> H5[("Your history table")]

  DEST -. "6 Delta time travel" .-> H6[("Past versions<br/>until vacuum")]
```

## 3. AUTO CDC FROM SNAPSHOT

A pipeline of its own reads the whole destination table on each update and compares it with the previous snapshot: a new or changed row opens a version, a missing row closes one ([AUTO CDC FROM SNAPSHOT](https://docs.databricks.com/ldp/cdc#cdc-from-snapshot)). It doesn't read the change feed, so the change feed's break on a full refresh doesn't apply.

- Code: [scripts/history-snapshot.py](scripts/history-snapshot.py) (settings `src`, `keys`).
- Harness: [scripts/sqlserver-history-snapshot.sh](scripts/sqlserver-history-snapshot.sh), the same lifecycle and expected history as route 4's, plus history runs while the full refresh is applied and the row count a snapshot would read at each version of the refresh.
- Costs: each run scans the whole table; edits between two runs collapse into one version; a delete is a row missing from the snapshot.

Result, through the same lifecycle and expected history as route 4 (claims passed):

- Load and a normal sync: the update, the delete and the insert each open or close a version.
- A gap (changes ingested while the history pipeline doesn't run): picked up at the next run, as the state then.
- Full refresh of the table, with history runs back to back while it was applied: every run completed, and the history after it is exactly the expected one, with no spurious versions and no recovery. One run fell in a moment when the table had no schema (a query on it failed with `UNRESOLVED_COLUMN`); it did no harm.
- The next change: a new version. A run with nothing new: no change.
- Reading the table `VERSION AS OF` the refresh's versions fails with `STREAMING_TABLE_NEEDS_REFRESH`, so the runs during the refresh are the evidence, not a time-travel probe.

### 3b. The same for an SCD type 2 destination

A full refresh reloads an SCD type 2 table with one row per live key: its older versions and the deleted keys are gone (Lakeflow Connect doesn't allow auto full refresh on SCD type 2 for this reason). The same route keeps them downstream, keyed by the key and the version's start:

- Code: [scripts/history-snapshot-scd2.py](scripts/history-snapshot-scd2.py) (settings `src` as `catalog.schema.table`, `keys`). `history` holds every version it has seen, with the source's `__START_AT` / `__END_AT` as `src_start` / `src_end` (AUTO CDC owns those names); a version closing in the source updates it in place, and a version the refresh dropped is closed there, not deleted. `versions` is one row per source version: a reloaded unchanged row joins the version before it, a version dropped while open ends where the next one starts, and `dropped_by_refresh` says the row left the destination in a refresh (its end stays the source's where the source recorded one).
- Snapshots: from a function, at most one per update (a source that keeps committing doesn't keep the update going), when the source has a commit after the last one; the guards use filters and `count()` only, so the pipeline logs no unsupported `DataFrame.collect`.
- Guards, each failing the update (run it again after the ingestion update):
  - A full refresh reloading the table: a `DLT REFRESH` after the last snapshot with no end of the reload after it in the ingestion pipeline's events ("Full Refresh completed for dataset: ..." or "Snapshot of ... APPLIED"); no such event counts as not finished. The first snapshot skips this check (the history is empty: nothing to close). The reload can take several commits (one per Auto Loader batch of the snapshot's files) and nothing in the table marks its end. The run-as identity needs to see the ingestion pipeline; `reload_check=history` uses the table's history only (a `DLT REFRESH` with no write of rows after it), which can't tell a reload in several commits is unfinished.
  - The table empty after rows were written to it; `allow_empty=true` lets such a snapshot through, for a table that is meant to be empty (also a refresh of an empty source with `reload_check=history`, which writes no rows after `DLT REFRESH`).
- `history` has `pipelines.reset.allowed = false`: a full refresh of this pipeline keeps it and rebuilds only `versions` (tested).
- Offline tests ([tests/test_history_snapshot_scd2.py](tests/test_history_snapshot_scd2.py)): the guards' rules, their DataFrame form on the same histories, the event match, `__START_AT` as a struct or a plain column, and `versions` on a recorded run's `history` table, a second refresh and composite keys. The Spark tests need pyspark and Java 17 or 21; without them they are skipped.
- What it can't keep:
  - A version made and replaced between two history runs, if a full refresh comes before the next run. Run it after each ingestion update and before a planned full refresh.
  - A key loaded by the first snapshot whose value goes away and comes back (d1, d2, d1), then a full refresh: the reload has the first-load row's key and data, so that row is updated in place, its end is lost and it reads as open (an expected-failure test holds the right answer; inferred from AUTO CDC's rules, not run).
- Harness: [scripts/sqlserver-scd2-history-snapshot.sh](scripts/sqlserver-scd2-history-snapshot.sh), the lifecycle and expected history above with an SCD type 2 destination (the source table on CDC: SCD type 2 needs CDC on SQL Server), and a claim that no run during the refresh closed every version.

Result, integrated CDC, SQL Server 2022, one workspace (claims passed):

- Load and a normal sync: each update, delete and insert opens or closes a version, as in the destination.
- A gap, then a full refresh of the destination (one row per live key afterwards) with history runs back to back while it was applied: the guard stopped the runs that ran after `DLT REFRESH` until the ingestion update logged the end of the reload; none closed every version. After it, `versions` holds every version seen before the refresh, deleted keys closed, and each unchanged key as one version.
- The end-of-reload event comes when the ingestion update finishes, not when the rows are written: history runs wait for the whole update. With an ingestion pipeline in continuous mode this wasn't tested.
- A 2,000,000-row table's full refresh reloaded in one commit; several commits weren't seen.
- The next change: a new version. A run with nothing new: no change.
- On a change-tracking source table the destination got no incremental changes at all, only the snapshots (integrated CDC holds an SCD type 2 change-tracking table's changes: lfc-schema-change-test `references/findings.md`); use CDC.

## 4. Change feed into a log and AUTO CDC

A pipeline of its own reads the destination's change data feed into an append-only `audit_log` and builds an SCD type 2 table from it with AUTO CDC.

- Code and harness: **lfc-schema-change-test** `scripts/audit-history.py` and `scripts/sqlserver-cdf-history-recovery.sh`.
- Normal syncs: updates, deletes and inserts are all captured.
- Full refresh of the table: the reader fails with `DELTA_SCHEMA_NOT_SET` (also `DELTA_STREAMING_CANNOT_CONTINUE_PROCESSING_POST_SCHEMA_EVOLUTION`) and retries on its own; `reset_checkpoint_selection`, a `startingVersion` after the refresh and renamed views don't fix it. `table_changes()` across the refresh fails with `DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_DATA_SCHEMA`; after it, the reload is inserts only.
- Recovery: a new pipeline with the same code and `backfill_from` set to the old schema copies the old log once, writes a delete for every row gone from the table, and continues; reruns don't repeat the one-time flows. Changes between the old pipeline's last run and the refresh show only as the state at the refresh.

```mermaid
flowchart LR
  A["1 Normal syncs<br/>pipeline A reads<br/>the change feed"] --> B["2 Full refresh<br/>of the table<br/>DLT REFRESH, reload"]
  B --> C["3 Pipeline A fails<br/>DELTA_SCHEMA_NOT_SET<br/>a reset doesn't help"]
  C --> D["4 New pipeline B<br/>backfill_from = A's schema"]
  D --> E["5 One-time flows<br/>copy A's log<br/>close rows gone from the table"]
  E --> F["6 Live flow<br/>reads the change feed<br/>from then on"]
  F --> G[("audit_scd2 in B<br/>complete history")]
```

### 4b. What a batch reader can still read after a full refresh

A streaming reader of the change feed stops at a full refresh (above). A batch reader, a job that remembers the version it last read, can catch up instead, because these still read after the refresh of an SCD type 2 destination:

| Read, after the refresh at version R | Result |
|---|---|
| `table_changes(t, last + 1, R - 1)`: a range that ends before the refresh | the same rows as before the refresh |
| `t VERSION AS OF R - 1` | every version the table had before the refresh |
| `table_changes(t, last + 1)`: a range across the refresh | fails: `DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_DATA_SCHEMA`, or `..._INCOMPATIBLE_SCHEMA_CHANGE` |
| `table_changes(t, R, L)`: the reload's own versions (`DLT REFRESH` to its last write) | fails: `Invalid Streaming Table CDF` |
| `table_changes(t, L + 1)`: after the reload | reads; the next change comes through |

So a reader catches up in three steps:
1. Read the change feed up to the version before the refresh.
2. Copy the table now, closing the versions it no longer has.
3. Carry on from the next version.

lfc-medallion's `merge_all` does this for SCD type 2 bronze ([its SKILL.md](../lfc-medallion/SKILL.md)).

Also seen in every run:
- **A source delete arrives as a close** (`update_preimage`/`update_postimage` setting `__END_AT`), never as a delete row; only a reset removes rows.
- **The table keeps its Unity Catalog id** across the refresh, and one continuous Delta log.
- **A snapshot row's start** (the first load and every reload) is `{__cdc_internal_value: "", __cdc_timestamp_value: null}`.
- **`__cdc_timestamp_value` is a `TIMESTAMP`.**

- Harness: [scripts/sqlserver-scd2-refresh-probe.sh](scripts/sqlserver-scd2-refresh-probe.sh). Its settings: `MODE`, `GAP=long`, `DDL=add-column|drop-column|int-to-bigint|int-to-string`, `REFRESHES=2`, `BULK_ROWS=<n>`, `CONT=1`.
- Results: SQL Server 2022 CDC, one AWS workspace (us-west-2), DBR 18.3 (dp-20261106), 2026-11-22. All runs passed (counts: internal notes).

| Run | Result | What it adds |
|---|---|---|
| standard CDC, base | passed | the reads above |
| long gap | passed | several versions over many commits; inserts and deletes of keys; a deleted key inserted again |
| `ADD COLUMN` in the gap (standard; integrated) | passed | a change-feed range across the schema change reads, before and after the refresh |
| `DROP COLUMN` in the gap | passed | the same |
| `INT` to `NVARCHAR` in the gap | passed | the table stops (`UNSUPPORTED_DATA_TYPE_CHANGE`); the refresh fixes it; the reload brings the stopped change |
| `INT` to `BIGINT` in the gap | passed | on this SCD type 2 destination it **stopped** the table too (`UNSUPPORTED_DATA_TYPE_CHANGE`); lfc-schema-change-test's DDL matrix saw it applied (dp-20261015) |
| two refreshes, a change between | passed | the range before each refresh, and between the reloads, reads after the second |
| 1,000,000 more rows, 100,000 updated in the gap | passed | the same versions read before and after the change |
| integrated CDC | passed | the same reads; a `CLUSTER BY` commit comes just before `DLT REFRESH` |
| continuous ingestion pipeline | passed | the same reads. A refresh of one table is refused ("Refresh selection is not supported for the continuous mode"): a full refresh is of the whole pipeline, every table's history in bronze. |

A column rename and a primary key drop can't happen in a gap: SQL Server refuses both on a CDC table (DDL matrix).

What the probe can't cover:
- **Vacuum.** The reads before the refresh need Delta's old files, kept 7 days by default, and Lakeflow Connect's tables don't take property changes. A reader has to catch up within that time.
- **`DLT REFRESH` and the reload are internal** and could change. Rerun the probe after a runtime release.
- **Changes that never reached the destination** can't be recovered. For example, a gateway down longer than the source's CDC retention (3 days by default on SQL Server).

## 5. MERGE

**zerobus-debezium-test** builds silver with AUTO CDC and, as an alternative, with MERGE (**lfc-log-silver**'s FlowThrough rounds, `--silver merge`): what MERGE has to carry by hand (sequence and idempotency columns, replay handling) is in its `references/trade-offs.md`, and `scripts/scd2-history-check.py` checks every SCD type 2 version against the source. Reach for MERGE only when routes 3 and 4 can't express the rule.

## Testing a route

Run it through: a load, a normal sync (an update, a delete, an insert), a gap (changes ingested while the history pipeline doesn't run), a full refresh of the destination table, history runs during and after the refresh, the next change, and a run with nothing new. With integrated CDC a full refresh is two updates (re-read, then apply): run both with `EARLY_STOP=0`. Needs and options of the harness scripts: as **lfc-schema-change-test** `lib.sh`, or `SOURCE_JSON=<contract file>` for a source with a contract ([lfc-source-contract](../lfc-source-contract/SKILL.md)); run a script with no arguments for its usage.
