# Synthetic sources against real ones: what differs, and what synth should model

Synthetic sources (`synth_sql`, `synth_source`, `zerobus_debezium --synth`) let a test run thousands of sources at
high volume without a database. This page lists where a real source's change log differs from synth's, as properties
of a log rather than of one engine, so each one can be added to synth once and used by every engine and transport.
Each property has a balanced setting and a skewed one: a real source is always skewed somewhere (a hot key, a busy
table, one partition or node holding most of the work, a slow producer), and the balanced one is the baseline a skewed
run is compared with.

How the real side was observed: a CockroachDB changefeed into a Volume on a workspace's classic cluster
(the classic source skill), TPC-C with no keying or think time, one node and three nodes, the ranges' leases on one node
(skewed) and scattered evenly (balanced), read with the classic source skill's `changefeed_order.py` (landing order:
lateness below the newest landed event, events at or below a landed resolved mark, a key's events out of order).
Measured numbers are kept with their configuration in the internal results store, not here.

## What differs

| Property | Real sources (seen in) | Synth today |
|---|---|---|
| Landing order within a table | One producer per table: nearly in order. Several producers per table (ranges on several nodes, partitions, tasks, streams): most events land after newer ones, up to about one flush or checkpoint interval late (changefeed, measured) | A table's round is one statement: in order, all at once |
| Landing order across tables | Each table (and range) flushes on its own: a table's events land behind another's | Table by table, each table's round at once |
| Completeness marks | Resolved marks every checkpoint interval (changefeed); Debezium's heartbeats go to their own topic, not a table's (a reader needs its own per-producer low mark) | None by default; with `--synth-producers` > 1 a mark per producer and table a round |
| Production over time | A stream during the workload: a round's read falls in the middle of a burst | One burst a round, before the round reads; `--synth-head` lands part of it, the rest with the next round |
| Transactions across tables | One commit position for several tables (TPC-C new order: order, new_order, order_line, stock, district) | Positions table by table; `--synth-txn` shares them |
| Hot keys | A few keys changed many times a second (TPC-C warehouse, district) | Spread by hash; `--synth-hot-keys`, `--synth-hot-share` |
| Table volume mix | Uneven by the workload (TPC-C: order_line and stock most of the events) | Even unless a shape file or `--synth-busy` sets them |
| Producers | Several per table, unevenly loaded (lease or partition skew) | One by default; `--synth-producers`, `--synth-lag-rounds` |
| Before images | Changefeed diff, PostgreSQL REPLICA IDENTITY FULL, MySQL full row images | After images; `--before` adds them |
| Replays | At-least-once after a producer restart (Debezium, Kafka, changefeed) | None; `--synth-replay` |
| Position kinds | lsn, binlog, scn, change_lsn, hlc, gateway cursor, ts_ns | change_lsn by default; `--synth-position` |
| An engine's event shape | Each engine's gateway cursor grammar (SQL Server CT version / CDC `~v`, PostgreSQL `<hi>/<lo>-<n>`, MySQL `binlog.<file>-<pos>-<row>`, Oracle `v0003-<SCN>-<seq>`), operations (SQL Server CT REPLACE), a delete's columns (keys or row), Debezium's source block per connector, idempotency_key, PostgreSQL's default replica identity, Oracle's NUMBER as text and upper-case columns, ids, a keyless update as DELETE + INSERT, heartbeats, a gateway's snapshot layout | synth's own (SQL Server-like) by default; `--synth-engine` |

## What synth should model (every engine, every transport)

Each is a setting of the synthetic producer, not of one engine: the events stay synth_sql's rows, and only how they
are cut into commits or files, ordered, marked and landed changes.

1. **Producers and landing skew:** a table's round written by P producers (a `partition` value each), each its own
   commits or files, landed in an order that lets one producer run up to a skew window behind the others. Balanced:
   equal shares, a small window. Skewed: one producer with most of the events, or one slow by the whole window.
   Tests `CdcLog(producer=...)` and a reader that goes past a slow producer. **Built** (`synth_source.Landing`;
   `zerobus_debezium --synth-producers P --synth-lag-rounds L`): a key's events in one producer, the last producer
   `L` rounds behind, silver checked against the state every producer has landed (`Landing.complete`).
2. **Completeness marks:** a resolved (or heartbeat) row per producer every interval, so a reader up to the newest
   mark can be compared with one up to the newest event. **Built** with 1: each producer's mark per table at the last
   round it landed (round 0, just after the snapshot, before its first), `synth_sql.mark_sql`.
3. **Streaming rounds:** a round's events landed over the round's time, with silver reading while they land, so a
   round's position falls inside a burst. **Built** (`Landing.head`; `--synth-head PCT`, one producer): the first PCT
   percent of a round's positions land with it and the rest with the next round, so the log is a prefix of the
   source's positions that ends inside a round (tables early in the round whole, one cut, the rest not yet), checked
   against the state at that prefix (`Landing.complete_sql`).
4. **Transactions across tables:** groups of events in several tables sharing one position, in the workload's mix.
   **Built** (`Spec.txn`; `--synth-txn a,b,c` or `*`): the tables' events of one source and order in the round share a
   position and land in one statement; the tables need one group of counts.
5. **Hot keys and table mix:** a share of a round's updates on a few keys, and each table's share of the events
   (already possible per table with a shape file; add a hot-key share). Balanced: even; skewed: one table and a few
   keys with most of the events. **Built** (`Spec.hot_keys`, `Spec.hot_share`; `--synth-hot-keys K --synth-hot-share
   PCT`, `--synth-busy table:factor`): PCT percent of a round's snapshot updates on a table's first K keys, so a key
   changes several times a round; one table's snapshot updates a factor times the others'.
6. **Before images and replays:** optional before images (for keyless tables and history), and replays of a window
   of events after a restart. **Built** (`Spec.before`, `Landing.replay`; `--before`, `--synth-replay PCT`): updates
   and deletes carry the row at the key's version before; the last PCT percent of each batch landed with the round
   before lands again with the next, at its positions (the expected state doesn't change).
7. **Position kinds:** the same plan written in each engine's position kind (lsn, binlog, scn, hlc, ts_ns), not only
   SQL Server's change_lsn, so every SEQUENCES kind is exercised. **Built** (`Spec.position`; `--synth-position KIND`,
   `synth_sql.POSITIONS`): the events carry the kind's fields, read back as it (hlc: `updated`, and resolved marks a
   round, since its watermark reads only them).
8. **Late events with no mark:** a source or transport that lands an event below positions already landed and has
   no completeness mark to say so (several streams into one log, a retry that lands after newer events). Not seen in
   the CockroachDB runs (resolved marks were never crossed), so synth is where a reader's lookback is tested.
   **Built** (`Landing.late`; `--synth-late PCT`, one producer, `--silver merge`): PCT percent of the keys land each
   round's events with the next round (a key's events still in order); silver's tables read with a lookback of a
   round (`CdcLog.late`) and are checked against every landed event.

## What the real runs confirmed (for every reader)

- A key's events landed in order in every run, balanced or skewed: per-key order is safe to rely on.
- No event landed at or below a resolved mark that had already landed: a reader up to the newest resolved position
  misses nothing.
- With several producers per table, the newest landed event is not a complete position: a reader needs resolved marks
  or the smallest of each producer's newest (`cdc_log.complete_sql`).
9. **An engine's event shape:** a synthetic source's events written as that engine's, through either transport:
   the gateway's change lines (cursor grammar, `d` codes, REPLACE for a SQL Server change-tracking insert, a
   delete's key columns only where the engine sends those, Oracle's `updated_columns` and NUMBER as text) and
   Debezium's (the connector's source block, `idempotency_key`, PostgreSQL's default replica identity before images,
   no key for a keyless table). **Built** (`Spec.engine`; `--synth-engine sqlserver|postgresql|mysql|oracle`, with
   that engine's `--synth-position`): each engine's lines and events diff clean against the recorded real ones
   (`synth_diff`, `tests/test_synth_engines.py`). Also built (`tests/test_synth_engine_layout.py`): table and column
   ids in each engine's grammar; Oracle's columns in upper case on both paths (a shape names an Oracle table in upper
   case); a keyless table's update as a DELETE of the old row and an INSERT of the new at one cursor, every engine (the
   real `dtix` lines), with its schema file's whole-row `primaryKey`; Debezium's heartbeat rows (SQL Server,
   PostgreSQL, MySQL); a gateway's snapshot in its staging as a real one lays it out (`snapshot/<table id>/<job>/`,
   `__sequence`, `__operation`, a token), read back through `gateway_staging`. Not yet: an Oracle source prefix's
   upper-case database and schema (the run's own prefixes), column ids per source (one a table, every source), a
   non-SQL Server snapshot's `__sequence` (no real file recorded: the cursor at T assumed), Debezium snapshot `r`
   rows (the run's snapshot stays out of the log).
