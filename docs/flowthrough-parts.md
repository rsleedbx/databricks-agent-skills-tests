# FlowThrough's parts

The module split of [design-lfc-n1.md T3](design-lfc-n1.md#t3-the-module-split): which part each FlowThrough module and
function is in. [skills/lfc-flowthrough/parts.yaml](../skills/lfc-flowthrough/parts.yaml) lists the modules, and
`bin/check_parts.py` checks the rule on every import: a module imports only its own part and the parts above it. The same
file lists the applier and the routes (below), and `bin/check_parts.py --changed origin/main` checks a branch's diff.

| Part | What it does | Modules |
|---|---|---|
| (a) spec | YAML -> the plan: gateways, tenants, tables, the hot tier's pipelines, jobs, checks, the deployment's names | `lfc_log_silver.flowthrough_config`, `lfc_log_silver.flowthrough_plan` |
| (b) hot | the n:1 AUTO CDC apply: each hot pipeline's spec, made or updated, and its table list kept current | `lfc_flowthrough.hot`, `pipelines/auto_cdc_from_log.py` |
| (c) merge | the merge tier: land job, snapshots, change log rounds, MERGE silver; the applier (`lfc_log_silver.flowthrough`) is here too | `lfc_log_silver.flowthrough`, `lfc_log_silver.flowthrough_run`, `lfc_flowthrough.rounds` |
| (d) test | synthetic sources, the test harness and ladder | `lfc_flowthrough.harness`, `lfc_flowthrough.hot_check`, `lfc_flowthrough.conn_check`, `lfc_flowthrough.ladder` |
| compose | a deployment: makes what the plan lists, from every part, and keeps its record | `lfc_flowthrough.deploy` |

The landing is the only route-specific part: `rounds.silver` (the gateway: copies and staged entries) and
`dbz_landing.inputs` (debezium_zerobus: the change log Debezium writes, the Volume's snapshot) each feed `applier.apply_round`,
the one silver round for both routes. The applier reaches no route's module, and no route reaches another's.

Not in a part: the libraries every part may use (`lfc_rest`, `lfc_change_source`, `lfc_log_silver.silver`, the
routing and watch packages). `lfc_log_silver.silver` holds both the AUTO CDC cell (b uses its `auto_cdc_refresh`) and
the MERGE cells (c).

## Modules that hold more than one part

| Module | Functions | Part |
|---|---|---|
| `lfc_flowthrough.deploy` | `settings`, `gateway_route`, `schemas_of`, `record_of`, `refusals`, `debezium_of`, `debezium_settings`, `debezium_args`, `producer_name` | (a) spec |
| | `job_settings` (the land and silver jobs) | (c) merge |
| | `integrated_up`, `producer_folder`, `active_runs`, `start_debezium`, `stop_debezium` | (d) test: gateway control, Debezium Server on a cluster |
| | `apply`, `status`, `stop`, `remove`, `run_work`, the shared code folder (`code_hash`, `code_folder`, `upload_code`, `upload`), the deployment record (`manifest`, `mine`, `_record`, ...) | compose |
| `lfc_flowthrough.rounds` | `silver` (the gateway's landing: copies and staged entries), `producer`, `land` (through `lfc_gateway_control`'s producer and task files) | (c) merge, using (d) for `producer` and `land`: listed in `parts-baseline.txt` |
| `lfc_flowthrough.applier` | `apply_round` (the one silver round, the only caller of `flowthrough.step`), `group_snapshot`, `chosen`, `silver_schema` | (c) merge |
| `lfc_flowthrough.dbz_landing` | `inputs`, `newest`, `silver` (debezium_zerobus's landing: the change log per source, its snapshot and positions) | (c) merge |
| `lfc_flowthrough.job` | `run` (dispatch to a route's landing), `job_main` (the job task's entry point) | compose |
| `lfc_log_silver.flowthrough_plan` | `estimate` and the warehouse sizing | (c) merge content in an (a) module |

## One applier, a landing adapter per route

Each route gets its changes into the change log through its own landing adapter, and one applier (`lfc_log_silver.flowthrough`,
its entry `step`) makes the silver from the log: the applier reaches no route's module, and a route's module reaches no other
route's. parts.yaml's `routes:` lists them: `gateway` and `integrated_cdc` share `lfc_gateway_control` (its producer, its task
files, the staging reads and the integrated pipeline's capture); it's a route's landing, not a test part, because the merge
tier's gateway rounds call it in production. `debezium_zerobus` is `lfc_fanin.fanin`, the `zerobus_debezium` package and `lfc_flowthrough.dbz_landing`. The applier is
`lfc_flowthrough.applier` (its `apply_round`, which routes call) and `lfc_log_silver.flowthrough` (whose `step` is the guarded entry). The check
fails on a route reaching another route, the applier reaching a route, a call of `step` outside the applier, and (with
`--changed`) a diff that changes a route's adapter and the applier together unless a commit in the range has the trailer
`Applier-change: <why it applies to every route>`. `parts-baseline.txt` is empty: every route's round calls `lfc_log_silver.round.apply_round` (parts.yaml
`route_entries:`, validated by the check: a function of an applier module), never the engine `step` (`applier_entries:`).

Two silver layouts, both from that one round. A table group (keyed members, no foreign key ON DELETE edges) is one table
in the silver schema with `_source` = the member. A table with a keyless member, or with foreign key ON DELETE edges, is
per member: each member's tables in their own schema (`<silver>_<member tag>`, a `_source`-free table), with its foreign
key actions (`fk.with_actions`). A silver schema built in the earlier layout (no `_source`) is refused with the tables to
drop (`lfc_change_source.fanin_state.check_group_layout`).

## What a hot-only deployment needs

Parts (a) and (b) import nothing from (c) or (d): the plan and the hot pipelines' specs and table lists are built with
those packages absent, the lists from the gateways' staging alone (`hot.hot_up`: no round, no land job;
`skills/lfc-flowthrough/tests/test_parts.py`). A whole hot deployment through `apply` still needs:

- `apply` to run `hot.hot_up` when every table is hot (today the rounds job gives the hot pipelines their lists, moved
  onto staging by `hot.hot_sync`);
- gateways made through `lfc_gateway_control` (our task files): Lakeflow Connect makes its own gateways from the
  standard gateway spec;
- `apply`'s functions moved by part, so a hot deployment composes (a) and (b) alone.

## The version bound: per round, by its sources

A round's position is the change log's Delta commit version (kind `log_version`), not the source sequence, when the round
is on the bound. The round decides it by its sources (`lfc_change_source.group_log.staged_by_gateway`): a round whose
change sources are all gateway-staged (a `GatewayLog`, or a table group of them, `GatewayGroupLog`: the gateway and
integrated_cdc routes) is on the bound; every other round keeps the sequence path. No global flag: `VERSION_BOUND` is gone.
A table group (n:1, the gateway's shared tables) reads the change data feed's rows for its commits since each member's
version, once per round, and keeps each key's newest change only when its sequence is above the row's own `_seq` (the
group's late guard; a delete is a marker row, so a late older event can't bring it back). A member's snapshot is the
floor: changes at or below its sequence are in the snapshot already, so the first round after a snapshot reads the feed
from version 0 and keeps each change above the floor. It exists because gateway events land out of sequence order: a
gateway can write one round's events into several files, and a round that ran between the writes skipped the lower
sequences for good (B13).

A gateway's log is made with the change data feed (`land.ensure_log(..., cdf=True)`, `cdc_log.create_props(cdf=True)`);
a log without it is refused with the rebuild. A round reads one log (one position for every member).

| Source | Round | Path |
|---|---|---|
| gateway route (`GatewayLog`, `GatewayGroupLog`), no AUTO CDC table in the round | all gateway-staged | the bound, by default (supported configuration, below) |
| integrated_cdc (the same gateway classes), no AUTO CDC table | all gateway-staged | the bound, by default |
| debezium_zerobus (Debezium's change log, `CdcLog` and its groups) | not gateway-staged | today's sequence path, unchanged |
| lsn, pg, and other `CdcLog` sources | not gateway-staged | today's sequence path, unchanged |
| gateway route, hybrid (merge tables and an AUTO CDC (hot) table) | all gateway-staged | the merge tables on the bound (`shared`, read by version); the hot tables keep their AUTO CDC pipeline (`scripts/pipelines/auto_cdc_from_log.py`), not read by version: it streams the change log (or the gateways' staging) with no batch watermark, so it skips nothing (B13 can't reach it). A hot-only gateway round: every table on its pipeline, nothing read by sequence |
| a round with an AUTO CDC (hot) table, not gateway-staged (debezium_zerobus, other transports) | not gateway-staged | today's sequence path, unchanged (hot cell as before) |
| a round that mixes gateway-staged and other sources | mixed | refused: one round takes one route's changes |

Refused on a gateway round (each names the setting to change; every reason in one error, before any statement):

| Refused gateway case | Why | What to set |
|---|---|---|
| a view cell (`flowthrough.method: view`, or a table's own `view`) | a view reads the log by sequence, so a view on the bound isn't read by version | `flowthrough.method: merge_round` for it |
| observe rounds (`observe_rounds`, a view over the snapshot) | the same: views read by sequence | `observe_rounds: 0` |
| a keyless table (also a keyless per-member table) | its rows have no key to keep the newest change of; the `__seen` path isn't read by version | keyed tables only until the keyless design (a later PR) |
| foreign key ON DELETE actions (`fk` edges on a table) | the cascade is computed from the sequence | no ON DELETE action on the table's foreign keys (until the FK design) |
| checkpoint, upkeep (trim or compact) | trim and compact cut the log by sequence | none for a gateway round (no upkeep) |
| a position kept before the bound: a table's silver state (`_log_silver`) or a checkpoint with a sequence position, or a member schema built without the bound (a `__seen` table) | its position is a sequence, and the bound reads versions | `DROP SCHEMA <schema> CASCADE`, then land and run the round again (rebuilt on the bound) |
| a gateway's change log made before the bound (no change data feed) | the versions written before the feed was on can't be read from it | rebuild it: drop the change log, its ledger and the silver schema, then land again (`ALTER TABLE` can't add the history) |
| a per-member table with collated keys, a whole-row or a non-shareable source | its view can't be a one-member group's view | none until a later change |
| more than one change log in a round | a round's position is one log's commit version | one log per deployment |

Debezium rounds are not refused by any of these: they keep the sequence path, with history, keyless and ON DELETE edges
as today. Trade-off: a keyed per-member table is a one-member group in its member's schema, so its silver table is a view
over the group's table (a streaming or change-data-feed reader of the silver table itself reads the group's table
instead). Known limits: a source whose sequence resets lower has its later changes to a key skipped (rebuild it); a
full read (a build with no position) reads the feed from the log's version 0, so Delta's log retention must still hold
that history (VACUUM ends that, and the table needs a rebuild).

The gateway e2e configuration (60 TPC-E tables, each with a primary key and no foreign key, `flowthrough.mode: merge`, history
off, 1 to 3 tenants, the bulk method `merge_round`) is on the bound with nothing refused (test_apply `RoundSource`).

Hot (AUTO CDC) tables are not read by version and need no bound: their pipelines read the gateways' staging or the change log as
streams, and AUTO CDC orders each row by its `sequence_by` (the cursor), so a late lower event still applies. A gateway round
with hot tables is on the bound for its merge tables (applier.round_bound; `flowthrough._keyed` leaves the hot sources as they
are, and `silver.Table` refuses a version read of any method but merge or shared).

History (SCD type 2, `history: true`) is kept on the bound (lfc_log_silver.history): the round's changes come from the log's
first version each read, above each snapshot's cursor (a member's floor), and each key's versions are ordered by the
source's cursor (`_seq`, per key: a row's later change commits later, so its cursor is higher). A change whose cursor is
below its key's newest kept point (a copy of an older event landed in a later commit) starts no version; an equal one is
one change. A delete closes the key's version; a key changed twice in one round gives two versions in cursor order.
Not on the bound yet: a history of a source with before images (a replay snapshot's before image reads by sequence).

Next: keyless per-member tables (insert-only reads) and foreign key ON DELETE actions. Each needs its own design.

## Tenants on different routes

One FlowThrough deployment can land its tenants through different routes (t001 through the Lakeflow Connect gateway,
t002 through Debezium + Zerobus), with one applier. The unit is the **landing group**: the members of a table group that
share one landing, one change log and one position kind ([glossary](../glossary.txt)). A deployment with one route has one
landing group, and its rounds are today's, unchanged.

- **Per-landing schemas.** Each landing group has its own silver schema `<silver>__<landing>`, with its own `_log_silver`,
  `_flowthrough`, log slice, drift and shared groups. A landing group's rows keep one position kind each, as today.
- **The union view.** The silver schema's `<table>` is a view that unions every landing group's table: an explicit
  column list, the union of the columns in the first landing's order, then each new column in landing order. A
  relation lacking a column selects `CAST(NULL AS <type>)` for it. A tenant of any landing reads the same table name
  from `<silver>`. A view is written only when its fingerprint (a hash of its SQL, kept as the view's comment) changed:
  the relations or their columns changed. A round where no landing ran reads nothing for the views and writes none.
- **Positions per landing.** Each landing group keeps its own positions and its own round's `to`; a slower landing
  never holds another back, and each tenant stays correct on its own. The landings' rounds run concurrently, each in a
  thread of the one silver job (applier.apply_landings): a landing's latency is its own round's, not the other's. Its
  round slices (cdc_log.SLICES) are held per thread, so one round never sees or clears another's. A landing that isn't ready (a gateway landing
  whose (tenant, table) snapshots aren't all copied) is skipped this round: its round doesn't run, the other landings'
  do, its refusals still run, and its relations that exist stay in the union views. The round's result names it
  (`waiting`). A Debezium landing never waits: a member with no snapshot table is built from the log alone.
- **Idle landings.** A landing with nothing to apply this round is idle (`idle`; applier.idle_landings): no snapshot
  copied for it, and each member's newest landed position is at or before the position its silver schema keeps for
  it, and every table is built. Its round doesn't run, its refusals still do, and it doesn't hold the others back. A
  one-landing deployment always runs its round.
- **Refusals per landing.** Each landing group's refusals (the version bound's, one log a landing) are gathered before
  any SQL, and any refusal refuses the round. A mixed round inside one landing stays refused as before.
- **Types.** A column must have the same type in every landing that has it: a different type is refused before any
  SQL, naming the table, the column, the landings and their types. Reconciling types across database products is a
  later step; the union view doesn't widen a type.
- **What stays refused.** Hot (AUTO CDC) tables and hybrid rounds with more than one landing: refused in this first cut.
  Going back from several landings to one (with the union views in `<silver>`) is not supported: it needs a rebuild
  (drop `<silver>`'s views and the landing schemas, then land and run again).
- **Trade-off.** A streaming or change-data-feed reader of a silver table reads its landing's table
  (`<silver>__<landing>.<table>`), not the union view: a view has no change feed of its own.
