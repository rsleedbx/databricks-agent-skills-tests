# n:1 silver: one silver table a table group

Many sources with the same tables (tenants, regions, a database each) land in one change log, and the routing plan
already treats each table across them as one group. The question this design answers: **how does a silver round's
work stay the same as the number of sources grows?** Today it doesn't: each source has its own silver schema, so
every statement a round runs is repeated once a source.

## How to use this page

Start at [the tested starting point](#the-tested-starting-point). The plan's groups, the shared cell's one scan over
many destinations, the n:1 views and the checks already work across sources, and the table there says which code does
each part. Then do the tasks [S1](#s1-a-group-change-source-each-member-from-its-own-range) to
[S7](#s7-a-round-only-for-groups-with-new-events) in order, then S8 and S9: with silver a group, they're the costs
that still grow with the number of sources ([what grows with what](#what-grows-with-what)). Then
[S11](#s11-one-shared-snapshot-for-every-source): the snapshot goes straight into one table a table group too, so the
log and the snapshot are both shared. Each is one change with
its own check. The rules:
- the plan stays the one decider (lfc-routing `rounds.run_round`, `routing.from_plan`);
- every entry point (vm, the routes, the bundle) takes the same path;
- a run of one source is a group of one;
- each source keeps its own position.

Then S13 to S17, the changes a run of the target's size needed (thousands of sources, tens of tables a source, a
round's changes in the millions): they're the tuning the target runs use, summed up in
[the tuning in use](#the-tuning-in-use).

[Experiments](#experiments) are ideas a run hasn't shown to pay yet, and [Tried and not kept](#tried-and-not-kept) the
ones a run showed don't, each with what it showed and when to try it again. [Background](#background) and
[Not part of this work](#not-part-of-this-work) ask for no change. Measured numbers live in the run records, not here.

### The tuning in use

The settings of a run at the target's size (zerobus-debezium-test `vm`), and why each is on:

| Setting | Why | Task |
|---|---|---|
| `--silver merge`, silver by group (the default) | one MERGE a table group a round, not one a source | S1-S4 |
| `--snap files --shared-snapshot` | one snapshot table a table group, not one a source | S11 |
| `--silver-log-slice files` | the log read once a round, its older files skipped | S13 |
| `--silver-history-ends` | a history MERGE writes narrow end rows, not wide versions | S14 |
| `--silver-key-filter 5000` | a MERGE reads only the keys the round touched | S15 |
| always on | an idle target's position moved; positions as maps by member; every source's newest event in one query | S7, S9, S13, S16 |
| either transport | Debezium's log or a gateway's staging, read alike | S17 |

Off by default, because a run showed no gain: `--silver-cluster`, `--silver-optimize-every`, `--silver-key-equal`
([tried and not kept](#tried-and-not-kept)). AUTO CDC (`--silver pipeline`) is correct but slower than the MERGE at
every volume tested.

### How much was tested

How the design above was reached, counted from the run records and this repo's history (2026-12-16 to 2026-12-23;
runs before then aren't in the records):

| What | Count |
|---|---|
| Runs | 96: 94 of them n:1, 59 on synthetic sources |
| Runs with every check passing | 69; the other 27 failed a check or were stopped |
| Checks passed across the runs | 14,846 (every silver table equal to every source, a round at a time) |
| Numbers of sources tested | 15: 1, 2, 3, 4, 8, 10, 16, 20, 32, 40, 100, 200, 400, 1,000 and 1,818 |
| Sources and transports | SQL Server (an availability group) and PostgreSQL; Debezium + Zerobus, and synthetic gateways' staging |
| Shapes | TPC-E (33 tables a source); a 60-table tenant shape at a 14 GiB tenant's rows and at a small one's |
| Design changes kept | 17: S1 to S17 |
| Design changes tried and not kept | 7: X1 to X7 |
| Merged pull requests | 21 (#266 to #287 but #279), 84 commits, 202 tests added |

Each kept change has its own check (**Done when**), each one tried and dropped says what its run showed, and the runs
named in their **Found in testing** are the evidence. A run of the target's object count and change rate (1,000
sources of 60 tables, one round's 3.3 million changes) passed every check on both transports; the target's row counts
were run at 2, 40 and 200 sources, the last on both transports.

## Architecture

Every source's changes are in one change log, each destination named `<prefix>.<database>.<schema>.<table>`, and
every source's snapshot of a table is in one snapshot table, each row's source in `_source`, each source at its own T
(S11; before it, a snapshot table a source). Silver becomes one schema for the run. Each table group gets one silver table
and one history, keyed by `_source` and the table's key. They're built from the group's snapshots, then kept up to
date from the group's destinations by one MERGE a round, each member read from its own kept position up to its own
newest event. Terms: [glossary.txt](../glossary.txt) (silver schema, n:1 schema, change source, checksum).

The diagram shows one table group; the same holds for each group. Dashed: what goes away.

```mermaid
flowchart LR
  log[("change log<br/>destinations p1.t ... pN.t")]
  snaps[("shared snapshot t<br/>_source, each source at its own T")]
  plan["routing plan<br/>group t: members p1.t ... pN.t,<br/>one cell"]
  src["group change source<br/>each member: its destination,<br/>its own range, its _source"]
  silver[("silver t<br/>shared cell's view, or a table<br/>key: _source + t's key")]
  hist[("t__history<br/>key: _source + key, __START_AT")]
  dash["one dashboard,<br/>checks by _source"]
  old[("silver1.t ... silverN.t,<br/>their histories, an n:1 view")]
  oldsnap[("snap1.t ... snapN.t")]
  plan --> src
  log --> src
  snaps --> src
  src -->|"one build, then one MERGE a round"| silver
  src -->|"one MERGE a round"| hist
  silver --> dash
  old -.->|"replaced"| silver
  oldsnap -.->|"replaced (S11)"| snaps
```

## What to implement

### The tested starting point

| Part | Code that does it now |
|---|---|
| Each table across sources as one group, with its members | lfc-routing `shapes.classify_many`, `rounds.run_round` |
| A round's cell for the group, carried out | lfc-routing `routing.from_plan`; lfc-log-silver `flowthrough.step(routes=...)` |
| Many destinations read in one scan, each from its own snapshot position | lfc-log-silver `silver.shared_changes_sql` (its `floors`) |
| One MERGE over many destinations, keyed by destination and key | lfc-log-silver `silver.apply_shared` |
| Every source's copy of a table read as one, with `_source` | zerobus_debezium `silver_build.union_views` (the n:1 views) |
| Silver checked against every source in two queries, a difference narrowed by bisection | lfc-medallion `checksum.query(by=...)`, `checksum.diff`; zerobus_debezium `run_claims.same_all` |
| One dashboard over every source | lfc-log-silver `dashboard.over` |

**Found in testing** (statschema:TPC-E, 10 sources, SQL Server availability group, one Debezium Server, the plan's
own cells): the plan put every table in the shared cell, so a source's tables already took one MERGE a round. A steady
round still sent 380 MERGEs, queued about half their time on the warehouse:

| MERGEs in a steady round | Count | Share of the round's seconds |
|---|---|---|
| History, one a table a source | 330 | 88% |
| Drift and `_log_silver`, per source | 30 | 4% |
| Shared cell, one a source | 10 | 1% |

The workload changed 310 of the 330 tables every round, so skipping idle tables alone (S7) cuts little here. Running
the sources' steps at once made each one slower: the warehouse, not the client, was the limit.

Where to start: S1, then S2 (history, the biggest cut), S3, then S4 to S7.

#### S1. A group change source, each member from its own range

**Why:** a group's changes are read in one statement whatever the number of sources, without a common position that
could skip a member's late event.

**Effort:** Medium.

**Change:** lfc-change-source gets a group source beside `CdcLog`. It holds the members (each a `CdcLog` and its
`_source`), its columns are `_source` plus the union of the members' columns (a member lacking one gets its default,
as `change_sources.sources` types each source now), and its key is `_source` plus the table's key. Its `changes_sql` takes each
member's range, `(destination = p1.t AND seq > kept1 AND seq <= to1) OR ...`, the way `shared_changes_sql` takes each
member's floor. `_log_silver` keeps one row per (table, member), and a round saves every member's position in one
MERGE.

**Done when:**
- its `changes_sql` over a two-member group gives each member's rows with `_source`, and a key changed in both
  members is two rows;
- a member whose producer restarted replays only its own range, and the others' positions are kept.

#### S2. History a table group

**Why:** history is most of a steady round, one MERGE a table a source; a group's is one MERGE a table.

**Effort:** Medium.

**Change:** lfc-log-silver `history.build_sql`, `merge_sql` and `statements` over the group source: `t__history`
keyed by `_source`, the key and `__START_AT`, typed as today. Replays (`history.unreplayed`) and a snapshot's position
(`at_position`) are taken per member, partitioned by `_source`.

**Done when:** a two-member round sends one history MERGE for the table, and each member's versions equal its
per-source history's.

#### S3. The shared cell and merged tables across sources

**Why:** a group's silver table, a view or a table, is made once for every source, not once a source.

**Effort:** Medium.

**Change:**
- The shared cell keeps one `_latest_merged_<group>` in the run's silver schema for every member of every source, as
  it keeps one for every table of a source now. Each table group gets one typed view over it and the members'
  snapshots, with `_source`, in place of a view per table per source.
- A merged table (`merge_round`, `merge_changed`) is one table a group, built from a `UNION ALL` of the members'
  snapshot tables, each with its `_source` and its own position (`Table.snapshot_sql` takes several), then kept by one
  MERGE a round.

**Done when:** a two-member round sends one shared MERGE and no `CREATE VIEW`, and a group's rows equal the two n:1
views' rows.

#### S4. One silver schema for the run

**Why:** no per-source silver schemas and no n:1 views to keep.

**Effort:** Easy.

**Change:** zerobus_debezium `vm` and `route` give `flowthrough.step` the groups (`routing.from_plan`'s routes by
group) and one silver schema; `union_views` goes; `dashboard.over` becomes `dashboard.deploy` on that schema.

**Done when:** an n:1 run makes one silver schema and no `CREATE VIEW` of n:1 views.

**Default:** by group wherever a tested run covers what the run does: several sources, SILVER=merge, no split,
placement or observe rounds, no schema change or checkpoint (S6), and every table makes a group (`GroupLog.of`: keyed,
its members alike; no foreign key actions silver derives, MySQL's). Else by source. zerobus_debezium
`settings.by_group` with `change_sources.settle_silver_by`, and lfc-fanin `by_group`, are that one rule; `--silver-by` overrides
it. A fan-in keeps the layout it first landed with (`_fanin`'s `silver_by`): an older one's n:1 views hold the names.

**Found in testing** (statschema:TPC-E, 10 sources, SQL Server availability group, one Debezium Server): a steady
round sent 38 MERGEs against 380 by source, 313 statement-seconds against 3,198, and silver took 107 s against 205 s;
76 of 76 checks passed. With 20 sources the default chose group, a steady round still sent 38 MERGEs, silver took
146 s, and 76 of 76 passed. What grew, about 3.9 s a source added:
- the routing round, before the shared MERGE: 30.8 s to 43.9 s (S8);
- a history MERGE's compile time, 0.5 s to 1.0 s, and its execute time, 4.6 s to 6.9 s, with twice the changes (S9).

#### S5. Checks by `_source`

**Why:** the equal-to-source check stays two queries a round.

**Effort:** Easy.

**Change:** `run_claims.digests` reads the group's silver table grouped by `_source` (it reads the n:1 views that way now).
Each source's rows and changes are its own on the same keys: the fill takes `--seed` the source's index from 0, the
rounds `--tenant` (model-sql.py moves every value that isn't a key by 216 a source), the first source's as before.

**Found in testing:** with every source given the same rows and the same changes (tpce7's and tpce8's digests were
equal), a row or change applied to another member as well matched what that member had, so no check could see it. What
stays the same in every source: the fill's plain blocks (every 4th block of 1,000 keys, the first among them, so all
of a table of 1,000 rows or fewer but its foreign keys) and a table whose every column is a key (`trade_history`); a
mix-up there writes what the member already has.

**Done when:** a seeded difference in one member is found by `checksum.diff` with that member's `_source`.

#### S6. Drift, schema change and checkpoint a group

**Why:** the upkeep keeps the same per-table cost.

**Effort:** Medium.

**Change:**
- **Drift by member.** `schema_drift` already has `_source`; `drift_found` reads a group, each member from its own
  position. `source_columns` is `{table: {member: its columns}}` (`schema_document.group_columns`: one names query a source
  database, `remote_schema.names`), so a drop is recorded for the member that made it, not for every member.
- **Schema change.** A member's new column widens the group's table (its default for the others).
- **Checkpoint.** `silver.checkpoint` DEEP CLONEs the group's one table into `<table>__ck` at the member positions,
  every member's snapshot (a snapshot table several members share is read by `_source`). `land.trim` takes
  `{destination: position}`: one DELETE a log, each member up to its own position.
- **Rebuild.** `flowthrough.rebuild` builds tables again by the route each keeps: a shared one's group, a view, a
  MERGE table (by source too).
- **One log a shared group.** `flowthrough.one_log_a_group`: a table moved to its own log after the plan leaves its
  shared group for a MERGE, its route saying so (by source too); its rows leave by every member's destination.
- `settings.by_group` takes ROUNDS 5: the default is by group for the schema changes and the checkpoint too.
- **Upkeep.** `flowthrough.upkeep` due-checks a group as one table (lfc-routing `routing.upkeep`): `since` counts
  every member's snapshot rows (each snapshot table once) and the group's events and keys after each member's own
  position. A compaction is one MERGE a log, `land.compact` taking `{destination: position}` as `land.trim` does: each
  member's events up to its own position keep one a key.
- **SQL Server's schema change.** Its capture instance keeps the columns the table had when it was made. After round
  4's and 5's ALTERs, `source_changes.new_capture` makes the table's next instance, and Debezium moves to it once it reads past
  its start LSN (Debezium's online schema update). SQL Server keeps two instances a table. ROUNDS=5 is given; the
  default stays 3 until a run passes rounds 4 and 5.

**Found in testing:** five runs, statschema:TPC-E on Postgres, N=3, ROUNDS=5 (SQL Server can't run rounds 4 and 5
in the test: a schema change needs a new CDC capture instance). The first, on the code before S6, failed at the move
(round 3's end): the moved table stayed in its shared group, which scans one log. The next three each found one more:
`_move`'s DELETE read one destination; `flowthrough.save` lost the backslashes of a group checkpoint's position (JSON
inside the route's JSON: a SQL string literal reads a backslash as an escape); the rebuild made every table a MERGE
table, over a shared table's view. The fifth passed 463 of 463: the move; round 4's column on one member (the others
read its default, and `schema_drift` records it missing for them, not in their source schema); round 5's retype; the
checkpoint of 33 groups (989 events trimmed, none left at or before a member's position); round 6; and every table
rebuilt from the checkpoint. Round 5 on TPC-E drops no column (`taxrate` has none to drop), so a drop on one member
was checked offline only.

**Done when:** a column added on one member is in the group's table, NULL (its default) for the others.

#### S7. A round only for groups with new events

**Why:** a round's work follows the changes, not the table count: in production most tables of most sources are idle.

**Effort:** Easy.

**Change:** a group's MERGE and its history's run only when one of its members has an event past its own kept
position:
- lfc-log-silver `silver.idle` finds the targets with none: the shared cell's group tables, the `merge_changed`
  tables and every history. It sends one grouped query a log, `SELECT destination, max(<seq>) ... GROUP BY
  destination`, under the group read's condition (`_group_where`). Each member is read from the earliest position
  any target keeps for it, up to its own `to`. Each target's newest event is then compared with its own position.
- `silver_round.run` finds them once a round, before any MERGE, from the positions kept before it. `apply_shared` skips an
  idle group, with its column and key checks, unless a member is renewed or joining. `apply_statements` skips an
  idle `merge_changed` table, and `history.statements` an idle history. A build or rebuild still runs.
- An idle target's position stays where it was; the next round reads from there. A target with no kept position, a
  member with none, and a moved table kept at or before its cut are never idle.
- A single source takes the same path: its history is skipped when its table is idle.
- zerobus-debezium-test `--round-tables t1,t2` makes the change rounds touch only those tables (model-sql.py
  `--only`, with their foreign key parents), so a run has idle groups. vm records each group round's work as
  `silver-work-<round>`: each kind's statements run, of its tables.

`routing_observed` isn't used for this. Its counts are a log's events in total, taken when the routing round runs,
not at silver's `to`, and they fall when a checkpoint trims the log: a member with new events could look idle.

**Found in testing:** a read-only check on a kept run's log and state (statschema:TPC-E, Postgres, 3 sources, silver by
group, after its checkpoint's trim). It covered 34 targets: the shared cell and 33 histories, over the run's log and
a moved table's log. `silver.idle` sent one query a log and matched a count of the log's own events for every target
in three cases:
- at the kept positions: all idle;
- with one member a target moved back to its median event: 23 not idle;
- from the log's start: 23 not idle, and the 11 whose events were trimmed idle.

**Done when:** a round with one changed member sends that group's two MERGEs and nothing for idle groups.

#### S8. The routing round in a fixed number of queries

**Why:** the plan is made each round before silver, so its reads come before any MERGE. Read per source, they'd take
most of a round at thousands of sources.

**Effort:** Medium.

**Change:** lfc-routing `rounds.run_round` reads, and writes, every source's rows at once:
- Every source's latest good introspection run and its documents come from one query on `introspection_runs`, the
  newest `ok` run of each source. They're read now with two queries a source, one after another (`history.latest`).
  Sources whose documents are the same (the same `md5` of `schema_json` and `stats_json`) are fetched and parsed once.
- Each log's change counts come from one `GROUP BY destination` query, not one query a source with its own `LIKE`
  prefix. They're then split by prefix as now, so a table is still counted under its introspected name.
- `routing_observed` and `routing_plan` rows are written in statements sized by their bytes, not a fixed row count.
  Their row count grows with the tables times the sources.

**Found in testing** (statschema:TPC-E, SQL Server availability group, one Debezium Server, silver a group): the
routing round took 30.8 s with 10 sources and 43.9 s with 20. With 20, that was 15 s of introspection reads, 11 s of
change counts (one query a source) and 17 s for the rest. With S8, the same run's routing round sent 17 queries
before the shared MERGE and took 13.5 s.

**Done when:**
- a round of 2 sources and a round of 20 send the same number of routing queries;
- the plan rows are equal to the per-source reads' (offline, the same fake sources).

#### S9. Members' positions as one constant map

**Why:** a group statement named every member in its own clause: each member's range in an `OR`, a `CASE` from
destination to `_source`, a `CASE` of positions. A planner works through those member by member, so a statement's
planning grew with the members. A constant map is folded once, so planning stays about flat.

**Effort:** Medium.

**Change:**
- lfc-change-source `GroupLog._where`: the members' destinations as an `IN` list, which keeps the log's file skipping
  by destination. Each event's bounds are looked up by its destination, `seq > try_element_at(map(d1, after1, ...),
  destination)`, and the same for `to`.
- `GroupLog.column_exprs`: `_source` is the destination's text before `.<table>`, one expression for any number of
  members. A member named otherwise falls back to the `CASE`.
- `GroupLog.position_sql`: the members' positions as a map looked up by `_source`.
- The shared cell's read (lfc-log-silver `silver.shared_changes_sql`, `_group_where`) covers every table of every
  member. With each destination `<member>.<table>`, the member is the destination's first parts, the bounds are maps
  by member, and a snapshot's floor is kept only while it's ahead of its member's position. The destinations are
  named as members times tables when that's all of them. Otherwise the bounds are maps by destination.

**Found in testing** (EXPLAIN of the trade history MERGE over the N=20 run's tables, members past 20 synthetic):

| Members | Clauses a member: SQL, planning | Constant map: SQL, planning | A joined VALUES: SQL, planning |
|---|---|---|---|
| 20 | 33 KB, 1.3 s | 15 KB, 0.8 s | 9 KB, 1.0 s |
| 200 | 287 KB, 5.1 s | 92 KB, 1.0 s | 41 KB, 0.9 s |
| 1,818 | 2.6 MB, 42 s | 803 KB, 3.0 s | 336 KB, 1.1 s |

The shared cell's read, 33 tables times the members (EXPLAIN, the same tables):

| Members | A clause a destination | Maps by destination | Maps by member |
|---|---|---|---|
| 20 | 625 KB, 14.5 s | 86 KB, 0.8 s | 4 KB, 0.5 s |
| 200 | 6.2 MB, 117 s | 862 KB, 3.4 s | 23 KB, 0.8 s |
| 1,818 | about 57 MB, over a statement's 16 MiB | 8.0 MB, 48 s | 195 KB, 1.5 s |

At N=20 the shared MERGE took 18.7 s, and planning its read took about 14 of them. Over the N=20 log, the
maps-by-member read gave the same 656 rows as the clauses, and planned in 0.9 s against 13.3 s. That covered members
from the start, members with no upper bound, and floors ahead of some members.

The joined form plans fastest, but it turns each read into a join, and the log's file skipping by destination then
depends on the join's pruning. The map keeps a plain `WHERE`, and only `GroupLog` changes, not its callers. Over the
N=20 log, the map form's rows for trade and settlement equal each member's own read, `UNION ALL`, with their
`_source` (some members from the start, some with no upper bound).

In a run (20 sources, the same workload, S8 and S9 against main), 76 of 76 checks passed and a steady round's
silver took 57 s against 132 s, by query history from its first statement to its last `_log_silver` write:
- the shared MERGE took 7.6 s against 18.7 s;
- a history MERGE averaged 0.4 s to compile against 1.0 s, and 4.0 s to execute against 6.9 s, reading the same
  rows: each row was tested against every member's clause, so the clauses cost at run time as well;
- the 37 history, drift and state MERGEs took 30.5 s against 63.3 s, and the first build about 133 s against 212 s.

**Done when:**
- a group statement's position expression appears as often for 200 members as for 2, and it has no `OR` a member;
- a group's rows are the same as each member's own read (offline, and on a run's log);
- in a run, a group MERGE's planning time stays about the same from 10 sources to 20.

#### S11. One shared snapshot for every source

**Why:** with the log shared and silver a group, the snapshot was the one part still kept a source: a snapshot table a
source table (G x N tables, 60,000 at the target), and a first build whose read names every member. One snapshot table
a table group, each row's source in `_source`, makes the snapshot's statements and tables G, not G x N, and the first
build one read a table. Each source keeps its own T, so one source can be loaded again without the others.

**Effort:** Medium.

**Change:**
- lfc-change-source `intake.shared_files`: every source's files of a table, `<volume>/<table>/<_source>/`, copied once
  into one table with `_source` (the folder each file is in) first, then the source's columns typed as `files()` types
  them, `CLUSTER BY (_source)`.
- zerobus-debezium-test `snapshot-intake.py --shared <catalog>.<schema>` and vm `--shared-snapshot` (with
  `--snap files`): the run's snapshot tables in `<schema>_snap`, one a table; `_snapshot.tsv` names each source's
  snapshot table, which `snapshot_tables.snapshots` gives silver. Sources whose schemas differ are refused (one table a source
  then).
- lfc-log-silver `Table.snapshot_sql`: members whose snapshot table is the same table are read once, `WHERE _source
  IN (...)` (`_shared_snapshot`); a group's checkpoint, which every member shares, reads the same way.
- One source loaded again (its schema reloaded, its silver lost), the rest left as they are:
  1. its files under a path of their own, with the T they were taken at;
  2. its rows swapped in the shared snapshot table, one atomic replace a table:
     `INSERT INTO <snapshot table> REPLACE WHERE _source = '<source>' SELECT ...`;
  3. its rows deleted from the group's table (`_latest_merged_<group>`): its changes up to its new T are in the
     snapshot now;
  4. its member's snapshot position moved to its new T, so the next MERGE skips its events at or before it. The other
     members' positions and rows aren't touched.

**Found in testing** (statschema:TPC-E, 2 sources, SQL Server availability group, one database, silver a group,
`--snap files`; a run with a snapshot table a source beside it):
- both runs passed 76 of 76 checks: silver equal to both sources in every round;
- 33 snapshot tables against 66, loaded in 128 s against 235 s (one statement a table);
- a reload of source 2 on the kept run: with its rows deleted from the group's table, 31 of its 33 tables differed
  from the source and source 1's 33 were equal; after its rows were read again and swapped in with `REPLACE WHERE`
  (33 tables, 91 s, one at a time), all 66 table-source pairs were equal. The swap deleted only source 2's rows. At
  this size both sources' rows were in one file, so source 1's rows were copied into the new file (`numCopiedRows`).
- Not run: step 4, a round after the reload (the run had no round after it).

**Done when:**
- a run with `--shared-snapshot` has G snapshot tables, and its checks equal a run's with a table a source;
- the first build's snapshot read names each shared table once;
- a reload of one source, then a round of changes on every source: every table equal to every source, and the other
  sources' rows in the snapshot table unchanged.

#### S13. One read of the log a round (the log slice)

**Why:** each of a round's statements (drift, history, the shared cell, the merged tables) read the whole change log.
An event's position is inside its JSON, so the log's file statistics can't skip anything: each read grew with the log,
not with the round's changes.

**Effort:** Medium.

**Change:**
- lfc-log-silver `log_slice` (`--silver-log-slice round|files`): one statement a log writes the round's events past
  each destination's floor (the least position any target keeps for it) into `_log_slice_<hash>` in the silver
  schema. The round's sources read the slice, with the same columns and the same position filters. The log types a
  slice can stand for are listed in `SLICED`.
- `files` also reads only the log's files written since the last slice's start, less a margin
  (`_metadata.file_modification_time`, `MARGIN`). An OPTIMIZE's rewritten files are read once more.
- A log whose readers have more than one position kind isn't sliced (`update` says so).
- `silver._advance`: a target with no new events has its kept position moved to the round's `to`. Without it, the
  slice's floor stayed at round 1, and the slice and drift grew every round.
- Drift of a shared group's members reads from the group table's position, not from each member's own (which a
  shared group never moves).

**Found in testing** (statschema:TPC-E, N=2 to N=1,000, 33 and 60 tables a source):
- the slice kept drift's and history's log bytes flat from round to round; without it they grew every round;
- the round's silver time stayed about the same at N=40, and every check passed at N=1,000 with drift flat.

**Done when:** a run's drift and history log bytes are flat across rounds, and its checks equal a run's without the
slice.

#### S14. History as versions and ends

**Why:** with random updates to old rows, a history MERGE that sets `__END_AT` rewrites every column of each file it
touches. The bytes then grow with the table, not with the changes.

**Effort:** Medium.

**Change:** `--silver-history-ends` (lfc-log-silver `history.ENDS`) keeps each table's history in three parts:
- `<t>__history_versions`: append-only, written by an insert-only MERGE pruned by `__START_AT`;
- `<t>__history_ends`: narrow (key, start, end), which the round's MERGE updates;
- `<t>__history`: a view joining the two, with the same columns as before.

Readers pay the join. Folding the two back into one table (a compaction) isn't built.

**Found in testing** (the 60-table tenant shape, random updates among the changes, N=2 and N=40): history bytes a
round fell by about an order of magnitude, and every check passed. Wall time stayed about the same at those sizes: a
statement's own cost, not its bytes, is most of it there.

**Done when:** a round's history MERGE reads and writes only the ends table's files, and the view's rows equal the
one-table history's.

#### S15. Read only the touched keys

**Why:** a history MERGE scans its target twice, once for the touched keys' open versions and once in the MERGE
itself, every column each time.

**Effort:** Easy.

**Change:**
- `--silver-key-filter N` (lfc-log-silver `history.key_filters`, `key_filter_sql`): a table whose round touched at most
  N keys gets them as an `IN` list on the target, in the MERGE's `ON` and in the open versions' scan.
- The open versions read the key columns only (`CAST(NULL ...)` for the rest), whenever there are no replays (the
  default).

**Found in testing:** the key filter alone cut little. Random keys touch every file, and the bytes were the non-key
columns of the open versions' scan. Reading the key columns only cut about half of what was left. The rest was the
MERGE's own read of its target, which S14 removes.

**Done when:** a table's open-versions scan reads only its key columns, and its rows are unchanged.

#### S16. Per-source costs at thousands of sources

**Why:** anything sent once a source, or sized by the sources times the tables, comes to dominate a round at
thousands of sources.

**Effort:** Easy.

**Change:**
- zerobus-debezium-test `change_sources.uptos`: every source's newest event (the round's `to`) in one `GROUP BY` query, not one
  query a source, one after another.
- lfc-log-silver `silver._floor_lookups`: a member whose destinations share one floor takes one map entry, not one
  per destination (the first build's floors, S9).

**Found in testing:**
- at N=400, the per-source queries took most of a round's time;
- at N=1,818, the first build's map of a floor a destination took minutes to plan.

With both changes, the round and the first build no longer grew with those.

**Done when:** a round sends the same number of these queries at 2 sources and at 1,000.

#### S17. The gateway's staging as a group member

**Why:** a customer can bring changes through Debezium and Zerobus or through an ingestion gateway's staging. Silver
should be the same path for both, so the transport choice turns on the source side, not on silver.

**Effort:** Medium.

**Change:**
- lfc-change-source `GatewayLog` and `GatewayGroupLog` read a gateway's landed change files: columns by id, keys by
  place.
- A key value is read with `try_variant_get`: one log holds every table's rows, and a strict cast fails on another
  table's row before the destination filter.
- A table's capture (change tracking or CDC) is carried in its route.
- zerobus-debezium-test `--synth-producer gateway --synth-gateways G` gives each gateway its own staging and task
  file, as a real gateway has.

**Found in testing** (synthetic gateways): all checks passed:
- at N=2, with CDC on every table and with change tracking on most of them;
- at N=200 with 4 gateways, where silver a round was no slower than Debezium's.

**Done when:** a gateway run's checks equal a Debezium run's for the same changes.

### Experiments

#### S10. History and merged tables clustered by `_source` and key

**Why:** a history MERGE reads its target twice: once for each touched key's open version, and once in the MERGE
itself. Clustered by `_source` and key, a table with many files can skip the files no change touches.

**Effort:** Easy: `CLUSTER BY (_source, <key>)` in `history.build_sql` and in the merged tables' build.

**Found in testing:** with 20 sources, a history MERGE read about 107,000 rows (twice the 51,000 with 10) and pruned
no files. But every history table was one or two files, at most 0.5 MB, and the change log was three files, 0.4 MB.
So nothing could be pruned, and the data's size isn't what the MERGE's seconds go to at this size.

**Try it when:** a run's history holds many files a table. A group's history keeps every member's rows, so that
comes with more rows kept a member or with more members. Then compare the files pruned and the seconds with and
without the clustering.

#### S12. The gateway's snapshot as files, read by Auto Loader

**Why:** S11 reads files a run exported itself. A gateway that writes each source's snapshot as Parquet, under the
same `<table>/<_source>/` layout with each file's T beside it, would let Auto Loader load the shared snapshot: no
snapshot pipeline a source (and no 1,000-table limit a pipeline), and a reload picked up as new files in a new
folder.

**Effort:** Medium, once the gateway's output is known.

**Try it when:** these are answered, from the gateway's docs or its team:
- whether it writes to a path chosen per source and per reload;
- whether it records the snapshot's position (T) with the files;
- how long its snapshot takes at thousands of tables: a few seconds a table, as a `remote_query` read takes, would
  keep the snapshot's time growing with G x N.

Then compare one N run's snapshot time and first build with S11's export.

### Tried and not kept

Each was measured in a run and isn't on by default. It says what the run showed, and when it's worth trying again.

#### X1. Clustering the history and merged tables (S10, `--silver-cluster`)

**What it showed:** at N=200 and N=400, and with a million changes a round, no MERGE pruned files. Every round
changed every source, so every file was touched. With heavy changes the clustered tables were read more, and the
first build was slower.

**Try again when:** a history holds many files a table and a round touches few members.

#### X2. OPTIMIZE every few rounds (`--silver-optimize-every`)

**What it showed:** rounds no faster, plus the OPTIMIZEs' own time.

**Try again when:** X1 is worth trying again (with clustering, it reclusters).

#### X3. Plain key equality in the MERGE (`--silver-key-equal`)

**What it showed:** bytes read the same as with null-safe equality (`<=>`): the cost is reading the target's files, not
comparing keys.

#### X4. A log a table (`--log-partition table`, or a log of its own a table)

**What it showed:**
- for the MERGE, the evidence answered no without a run: the log was small and clustered by destination, so a
  table's read already skipped the rest (S13 then made the log's size not matter);
- for AUTO CDC, each flow read only its partition, but rounds were only slightly faster.

Kept for AUTO CDC only.

#### X5. AUTO CDC as silver (`--silver pipeline`: one-to-one triggered, n:1 continuous, a partitioned log)

**What it showed:** every check passed, but its rounds were slower than the MERGE with the slice at every volume
tested, from small rounds to a 1,000-tenant round's changes. Its time goes to the batches it makes a log commit,
across two flows a table, not to reading. Out for this target.

**Untested levers:** `pipelines.trigger.interval`, and one log commit a round.

#### X6. A clause a member, or a joined VALUES, for the members' positions (S9)

**What it showed:**
- a clause a member: planning grew with the members;
- a joined VALUES: planned fastest, but it turns each read into a join, so skipping log files by destination depends
  on the join's pruning.

The constant map is kept.

#### X7. Each source's steps at once (before silver by group)

**What it showed:** each step got slower. The warehouse was the limit, not the client (S1's finding).

### The test harness's own tuning

These make the test itself fit at the target's size. They don't change silver:
- **Synthetic master** (`--synth-master`): every source's snapshot files are written once and kept, and a later run
  writes only the folders the master's record (`synth_done`) lacks. The record is trusted, not the files: listing the
  files took longer than writing a run's.
- **One file a snapshot folder** (`synth_sql.ROWS_A_FILE`): the warehouse's own split made many tiny files a folder,
  and listing them dominated the snapshot's load. Globs by digit range weren't faster.
- **A master folder is named by its source's prefix**, which differs by transport (a gateway's is the catalog and
  schema). So a gateway run and a Debezium run each fill their own folders once.

## Background

The plan has grouped tables across sources since lfc-routing's `classify_many`; silver stayed per source because
each source came through its own route (a gateway, a Debezium Server each). With one change log for every source
(one Debezium Server, one database a schema a source), the group is the natural unit for silver too.

A position per member, not one per group: each source's round runs up to its own newest event (`vm.upto`). One
common position would skip an event of a member that lands below it after the round has read past it.

## Not part of this work

- A bigger warehouse: it hides the statement count instead of cutting it.
- One history table for every group (rows stored untyped, as the shared cell stores them): one MERGE a round, but
  history's replay handling and its checks read typed columns.
- Gold: it reads the n:1 tables either way ([design-fanin.md](design-fanin.md)).

## Reference

| MERGEs a steady round, 33 tables, N sources | Per-source silver | Silver a group |
|---|---|---|
| History | 33 × N | 33 (S7: only changed groups) |
| Shared cell | 1 × N | 1 |
| Merged tables (when the plan picks them) | one a table × N | one a table group |
| Drift and `_log_silver` | 3 × N | 2 |

### What grows with what

A round's costs grow with four things:
- G, the distinct tables;
- N, the sources (tenants: copies of the table set, each a schema, a database or a server);
- C, the changes in a round;
- R, the rows kept.

| A round's cost | Grows with | Taken out by |
|---|---|---|
| MERGEs sent | G × N; then G | S1 to S4 |
| Change rows read and merged | C | S7: none for idle groups |
| Introspection reads, change counts | N queries | S8 |
| `routing_observed` and `routing_plan` rows | G × N rows | S8: statements by size |
| A group statement's planning | N (G × N for the shared cell's) | S9 |
| History rows a MERGE reads | R (every member's) | S15 (touched keys); S10 tried, no gain |
| History bytes a MERGE writes, on random updates | R (the touched files' width) | S14: narrow ends |
| Log bytes each round statement reads | the log, every round | S13: one slice a round |
| Per-source queries a round (each source's `to`) | N | S16: one query |
| Snapshot tables, and the first build's snapshot read | G × N | S11: G |
