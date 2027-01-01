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
| compose | a deployment: makes what the plan lists, from every part, and keeps its record | `lfc_flowthrough.apply` |

The landing is the only route-specific part: `rounds.silver` (the gateway: copies and staged entries) and
`dbz_landing.inputs` (debezium_zerobus: the change log Debezium writes, the Volume's snapshot) each feed `applier.apply_round`,
the one silver round for both routes. The applier reaches no route's module, and no route reaches another's.

Not in a part: the libraries every part may use (`lfc_rest`, `lfc_change_source`, `lfc_log_silver.silver`, the
routing and watch packages). `lfc_log_silver.silver` holds both the AUTO CDC cell (b uses its `auto_cdc_refresh`) and
the MERGE cells (c).

## Modules that hold more than one part

| Module | Functions | Part |
|---|---|---|
| `lfc_flowthrough.apply` | `settings`, `gateway_route`, `schemas_of`, `record_of`, `refusals`, `debezium_of`, `debezium_settings`, `debezium_args`, `producer_name` | (a) spec |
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

## The version bound (cdc_log.VERSION_BOUND, off)

With the flag on, a round's position is the change log's Delta commit version (kind `log_version`), not the source
sequence. A table group (n:1, the gateway's and Debezium's shared tables) reads the change data feed's rows for its
commits since each member's version, once per round, and keeps each key's newest change only when its sequence is
above the row's own `_seq` (the group's late guard; a delete is a marker row, so a late older event can't bring it
back). A member's snapshot is the floor: changes at or below its sequence are in the snapshot already, so the first
round after a snapshot reads the feed from version 0 and keeps each change above the floor. It exists because events
land out of sequence order: a gateway can write one round's events into several files, and a round that ran between the
writes skipped the lower sequences for good.

One change log per round. A round the flag would not run is refused before any SQL, with every reason in one error;
the key to set for history is `history: false` in the FlowThrough config. Refused on the bound (for now): history,
AUTO CDC (hot) tables, keyless tables, foreign key ON DELETE actions, checkpoint, upkeep, and observe rounds.

A keyed table kept per member (a keyless or foreign key round) is on the bound as a one-member group in its member's
schema: its rows keep `_seq` and delete markers like a group's, and its view is the member's table with the member's
own columns (no `_source`). Trade-off: the silver table is a view over the group's table, so a streaming or
change-data-feed reader of the silver table itself reads the group's table instead.

Accepted restrictions:
- Keyed per-member tables keep no side table (the row's `_seq`). Keyless per-member tables and foreign key rounds are
  still refused on the bound (their `__seen` path isn't read by version).
- A source whose sequence resets lower (a re-initialized source, a new gateway whose cursors sort lower) has its later
  changes to a key skipped, since the guard compares sequences. Such a source needs a rebuild.
- A backfill (land.backfill_keys) updates rows in place; the feed shows those as update postimages in a later window,
  and the guard keeps them from applying twice.
- A full read (a build, no position yet) reads the feed from the log's version 0, so the log's history must still be
  there: Delta's log retention (VACUUM, deleted log files) ends that, and the table needs a rebuild.

Next: keyless per-member tables (insert-only reads) and foreign key ON DELETE actions, then the migration, history, hot
and the flag's default.
