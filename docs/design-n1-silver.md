# n:1 silver: one silver table a table group

Many sources with the same tables (tenants, regions, a database each) land in one change log, and the routing plan
already treats each table across them as one group. The question this design answers: **how does a silver round's
work stay the same as the number of sources grows?** Today it doesn't: each source has its own silver schema, so
every statement a round runs is repeated once a source.

## How to use this page

Start at [the tested starting point](#the-tested-starting-point). The plan's groups, the shared cell's one scan over
many destinations, the n:1 views and the checks already work across sources, and the table there says which code does
each part. Then do the tasks [S1](#s1-a-group-change-source-each-member-from-its-own-range) to
[S7](#s7-a-round-only-for-groups-with-new-events) in order. Each is one change with its own check. The rules:
- the plan stays the one decider (lfc-routing `rounds.run_round`, `routing.from_plan`);
- every entry point (vm, the routes, the bundle) takes the same path;
- a run of one source is a group of one;
- each source keeps its own position.

[Background](#background) and [Not part of this work](#not-part-of-this-work) ask for no change. Measured numbers live in the run records, not here.

## Architecture

Every source's changes are in one change log, each destination named `<prefix>.<database>.<schema>.<table>`, and each
source's snapshot is a table of its own. Silver becomes one schema for the run. Each table group gets one silver table
and one history, keyed by `_source` and the table's key. They're built from the group's snapshots, then kept up to
date from the group's destinations by one MERGE a round, each member read from its own kept position up to its own
newest event. Terms: [glossary.txt](../glossary.txt) (silver schema, n:1 schema, change source, checksum).

The diagram shows one table group; the same holds for each group. Dashed: what goes away.

```mermaid
flowchart LR
  log[("change log<br/>destinations p1.t ... pN.t")]
  snaps[("snapshot tables<br/>snap1.t ... snapN.t")]
  plan["routing plan<br/>group t: members p1.t ... pN.t,<br/>one cell"]
  src["group change source<br/>each member: its destination,<br/>its own range, its _source"]
  silver[("silver t<br/>shared cell's view, or a table<br/>key: _source + t's key")]
  hist[("t__history<br/>key: _source + key, __START_AT")]
  dash["one dashboard,<br/>checks by _source"]
  old[("silver1.t ... silverN.t,<br/>their histories, an n:1 view")]
  plan --> src
  log --> src
  snaps --> src
  src -->|"one build, then one MERGE a round"| silver
  src -->|"one MERGE a round"| hist
  silver --> dash
  old -.->|"replaced"| silver
```

## What to implement

### The tested starting point

| Part | Code that does it now |
|---|---|
| Each table across sources as one group, with its members | lfc-routing `shapes.classify_many`, `rounds.run_round` |
| A round's cell for the group, carried out | lfc-routing `routing.from_plan`; lfc-log-silver `flowthrough.step(routes=...)` |
| Many destinations read in one scan, each from its own snapshot position | lfc-log-silver `silver.shared_changes_sql` (its `floors`) |
| One MERGE over many destinations, keyed by destination and key | lfc-log-silver `silver.apply_shared` |
| Every source's copy of a table read as one, with `_source` | zerobus_debezium `vm.union_views` (the n:1 views) |
| Silver checked against every source in two queries, a difference narrowed by bisection | lfc-medallion `checksum.query(by=...)`, `checksum.diff`; zerobus_debezium `vm.same_all` |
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
as `vm.sources` types each source now), and its key is `_source` plus the table's key. Its `changes_sql` takes each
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
`settings.by_group` with `vm.settle_silver_by`, and lfc-fanin `by_group`, are that one rule; `--silver-by` overrides
it. A fan-in keeps the layout it first landed with (`_fanin`'s `silver_by`): an older one's n:1 views hold the names.

**Found in testing** (statschema:TPC-E, 10 sources, SQL Server availability group, one Debezium Server): a steady
round sent 38 MERGEs against 380 by source, 313 statement-seconds against 3,198, and silver took 107 s against 205 s;
76 of 76 checks passed.

#### S5. Checks by `_source`

**Why:** the equal-to-source check stays two queries a round.

**Effort:** Easy.

**Change:** `vm.digests` reads the group's silver table grouped by `_source` (it reads the n:1 views that way now).

**Done when:** a seeded difference in one member is found by `checksum.diff` with that member's `_source`.

#### S6. Drift, schema change and checkpoint a group

**Why:** the upkeep keeps the same per-table cost.

**Effort:** Medium.

**Change:** `schema_drift` already has `_source`; `drift_found` reads a group, each member from its own position. A
member's new column widens the group's table (its default for the others). A checkpoint copies the group's table; the
log is trimmed per member up to its position.

**Done when:** a column added on one member is in the group's table, NULL (its default) for the others.

#### S7. A round only for groups with new events

**Why:** a round's work follows the changes, not the table count: in production most tables of most sources are idle.

**Effort:** Easy.

**Change:** a group's MERGE and its history's run only when the round's change counts (routing's observed events,
`routing_observed`) show new events for one of its members.

**Done when:** a round with one changed member sends that group's two MERGEs and nothing for idle groups.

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
