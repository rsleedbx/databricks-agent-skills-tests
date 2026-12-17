# n:1 silver: one silver table a table group

Many sources with the same tables (tenants, regions, a database each) land in one change log, and the routing plan
already treats each table across them as one group. The question this design answers: **how does a silver round's
work stay the same as the number of sources grows?** Today it doesn't: each source has its own silver schema, so
every statement a round runs is repeated once a source.

## How to use this page

Start at [the tested starting point](#the-tested-starting-point): the plan's groups, the n:1 views and the checks
already work across sources, and the table there says which code does each part. Then the tasks [S1](#s1-a-change-source-over-a-groups-destinations)
to [S8](#s8-a-round-only-for-groups-with-new-events), in order: each is one change with its own check. The rules:
the plan stays the one decider (lfc-routing `rounds.run_round`, `routing.from_plan`), every entry point (vm, the
routes, the bundle) takes the same path, and a run of one source is a group of one. [Background](#background) and
[Not part of this work](#not-part-of-this-work) ask for no change. Measured numbers live in the run records, not here.

## Architecture

Every source's changes are in one change log, each destination named `<prefix>.<database>.<schema>.<table>`, and each
source's snapshot is a table of its own. Silver becomes one schema for the run: each table group's silver table,
keyed by `_source` and the table's key, built from the group's snapshots and kept from the group's destinations by
one MERGE a round. Terms: [glossary.txt](../glossary.txt) (silver schema, n:1 schema, change source, checksum).

The diagram shows one table group; the same holds for each group. Dashed: what goes away.

```mermaid
flowchart LR
  log[("change log<br/>destinations p1.t ... pN.t")]
  snaps[("snapshot tables<br/>snap1.t ... snapN.t")]
  plan["routing plan<br/>group t: members p1.t ... pN.t,<br/>one cell"]
  src["group change source<br/>destination IN (p1.t ... pN.t),<br/>_source from the prefix"]
  silver[("silver t<br/>key: _source + t's key")]
  hist[("t__history<br/>key: _source + key, __START_AT")]
  dash["one dashboard,<br/>checks by _source"]
  old[("silver1.t ... silverN.t<br/>+ an n:1 view")]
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
| Every source's copy of a table read as one, with `_source` | zerobus_debezium `vm.union_views` (the n:1 views) |
| One MERGE a table over the changed sources | lfc-medallion merge route (`paths.py`), [design-fanin.md](design-fanin.md) |
| Silver checked against every source in two queries, a difference narrowed by bisection | lfc-medallion `checksum.query(by=...)`, `checksum.diff`; zerobus_debezium `vm.same_all` |
| One dashboard over every source | lfc-log-silver `dashboard.over` |

**Found in testing** (statschema:TPC-E, 10 sources, SQL Server availability group, one Debezium Server): a silver
round sent about 70 statements a source for 33 tables, each one queued behind the others on the warehouse. Running
the sources' steps at once made each slower (82 s alone, about 250 s with 8 at once): the warehouse, not the client,
was the limit. Cutting the bookkeeping (drift one MERGE a schema, snapshot columns one query a schema, the
dashboard's comments only on the state tables) left the per-table MERGEs, repeated once a source.

Where to start: S1, then S2 and S3 together (one build), S4, then S5 to S8.

#### S1. A change source over a group's destinations

**Why:** a group's changes are read in one statement, whatever the number of sources.

**Effort:** Medium.

**Change:** lfc-change-source `CdcLog` (or a new source beside it) takes the group's members: `destination IN (...)`
and `_source` from each destination's prefix; its key is `_source` plus the table's key; columns typed by the union
schema, a member lacking one gets its default (as `vm.sources` types each source now).

**Done when:** its `changes_sql` over a two-member group gives each member's rows with `_source`, and a key changed
in both members is two rows.

#### S2. The group's snapshot

**Why:** the build reads every member's snapshot in one statement.

**Effort:** Easy.

**Change:** the group's snapshot is a `UNION ALL` of the members' snapshot tables, each with its `_source`, and each
member's own position: lfc-log-silver `Table.snapshot_sql` takes several (table, position, source).

**Done when:** a build over two members' snapshots equals the two n:1 views' rows.

#### S3. One silver table and its history a group

**Why:** a round's statements grow with the tables, not with tables times sources.

**Effort:** Medium.

**Change:** lfc-log-silver `silver.build` and `apply_statements`, and `history.build_sql` and `statements`, keyed by
`_source` plus the key (history: plus `__START_AT`), into one silver schema for the run (the n:1 schema). The shared
cell keeps one table of changes for all its groups, as today.

**Done when:** a two-member round sends one MERGE for the table and one for its history.

#### S4. Positions kept per member

**Why:** each source has its own T and its own position in the log, so a group's MERGE reads each member's range.

**Effort:** Medium.

**Change:** `_log_silver` keeps a position per (group, member); the MERGE's source is `(destination = p1.t AND seq >
kept1 AND seq <= to1) OR ...`; one save of every member's position a round.

**Done when:** a member whose producer restarted replays only its own range; the others' positions are kept.

#### S5. Drift, schema change and checkpoint a group

**Why:** the upkeep keeps the same per-table cost.

**Effort:** Medium.

**Change:** `schema_drift` already has `_source`; `drift_found` reads a group. A member's new column widens the
group's table (its default for the others). A checkpoint copies the group's table; the log is trimmed per member up
to its position.

**Done when:** a column added on one member is in the group's table, NULL (its default) for the others.

#### S6. One silver schema for the run

**Why:** no per-source silver schemas and no n:1 views to keep.

**Effort:** Easy.

**Change:** zerobus_debezium `vm` and `route` give `flowthrough.step` the groups (`routing.from_plan`'s routes by
group) and one silver schema; `union_views` goes; `dashboard.over` becomes `dashboard.deploy` on that schema.

**Done when:** an n:1 run makes one silver schema and no `CREATE VIEW` of n:1 views.

#### S7. Checks by `_source`

**Why:** the equal-to-source check stays two queries a round.

**Effort:** Easy.

**Change:** `vm.digests` reads the group's silver table grouped by `_source` (it reads the n:1 views that way now).

**Done when:** a seeded difference in one member is found by `checksum.diff` with that member's `_source`.

#### S8. A round only for groups with new events

**Why:** a round's work follows the changes, not the table count (most tables of most sources are idle).

**Effort:** Easy.

**Change:** a group's MERGE and its history's run only when the round's change counts (routing's observed events,
`routing_observed`) show new events for one of its members.

**Done when:** a round with one changed member sends that group's two MERGEs and nothing for idle groups.

## Background

The plan has grouped tables across sources since lfc-routing's `classify_many`; silver stayed per source because
each source came through its own route (a gateway, a Debezium Server each). With one change log for every source
(one Debezium Server, one database a schema a source), the group is the natural unit for silver too.

## Not part of this work

- A bigger warehouse: it hides the statement count instead of cutting it.
- Gold: it reads the n:1 tables either way ([design-fanin.md](design-fanin.md)).

## Reference

| Statements a silver round, 33 tables | Per-source silver | Silver a group |
|---|---|---|
| Table MERGEs | 33 × N | 33 (S8: only changed groups) |
| History MERGEs | 33 × N | 33 (S8: only changed groups) |
| Drift | 1 × N | 1 |
| Shared cell (small, slow tables) | 1 × N | 1 |
