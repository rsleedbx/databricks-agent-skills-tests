---
name: lfc-flowthrough
description: "Deploy, run, stop and remove a FlowThrough deployment from a flowthrough config with this checkout alone: the change log, gateways (separate or integrated CDC) or Debezium Server, hot AUTO CDC pipelines, and the landing and silver jobs. Use when a FlowThrough config should become running pipelines and jobs, or to check, stop or clean one up."
---

# FlowThrough deployment

A flowthrough config (YAML v1, [lfc-log-silver](../lfc-log-silver/SKILL.md)'s `flowthrough_config`) says which tenants
and tables go into which silver schema and how changes leave the source. `flowthrough_plan` turns it into a plan (a
dry run); this skill carries the plan out, records what it made, and runs the deployment's rounds.

```bash
PY=${PYTHON:-$HOME/.venvs/<project>/bin/python3}
D=skills/lfc-flowthrough/scripts/flowthrough_deploy.py
$PY -m lfc_log_silver.flowthrough_plan flowthrough.yaml --check --profile <PROFILE>   # the plan, read-only checks
$PY $D apply flowthrough.yaml --profile <PROFILE>            # shows what it will make, then asks; --yes to skip
$PY $D status flowthrough.yaml --profile <PROFILE>
$PY $D run land|snapshots|silver flowthrough.yaml --profile <PROFILE>   # a job's work, from the laptop
$PY $D stop flowthrough.yaml --profile <PROFILE>             # gateways, hot pipelines, Debezium stopped (kept)
$PY $D remove flowthrough.yaml --profile <PROFILE>           # dry run; --delete deletes what this deployment made
```

`flowthrough_deploy.py` puts this checkout's skills on the path itself: nothing else is installed or cloned. `apply
--scheduled` gives the jobs the round schedule (`flowthrough.round_minutes`); without it they run on demand.

## Transports

`configuration.flowthrough.transport` picks how changes reach the change log:

| Transport | apply makes | Each round |
|---|---|---|
| `gateway` (default) | a separate gateway a tenant group (`tables_per_gateway`), with FlowThrough's own task | land copies each gateway's new change files into the log |
| `integrated_cdc` | an integrated CDC pipeline a tenant group, run by validate-only updates (no destination table written) | land starts each pipeline's next validate-only update, then copies what the last one staged |
| `debezium_zerobus` | the change log Debezium Server's Zerobus sink writes, its Volume; with `flowthrough.debezium.*`, Debezium Server on the classic cluster ([zerobus-debezium-test](../zerobus-debezium-test/SKILL.md)) | silver only: Debezium lands its own changes and snapshot |

`crdb_changefeed` is planned but not deployed (lfc-fanin `fanin_crdb_cdf` runs it). How the two gateway transports
differ, and what each one's gateway was seen to do: [lfc-gateway-control](../lfc-gateway-control/SKILL.md).

## What apply makes, in order

1. Schemas: the control schema (change log and state), the staging schema (gateway transports), the snapshot copies'
   schema, the silver schema.
2. The change log `<catalog>.<control>.cdc_log`.
3. Gateways (separate or integrated), each recorded before it's made.
4. The code: this checkout's packages in `/Workspace/Users/<you>/.flowthrough/code/<hash>`, a folder per content hash
   shared by every deployment of the same files: uploaded (in parallel) only when its `.complete.json` marker is
   missing, so a redeploy of unchanged code uploads nothing. `remove` keeps it; the deployment's own files (hot
   table lists, Debezium's notebook) are in `/Workspace/Users/<you>/.flowthrough/<control>`, which `remove` deletes.
   Old code versions stay until deleted by hand: `status` shows each deployment's `code` folder; a folder under
   `.flowthrough/code/` that no deployment's `status` shows can be deleted (the next deploy of it uploads it again).
5. Hot pipelines: one serverless AUTO CDC pipeline per `flowthrough.hot.flows_per_pipeline` hot tables (table objects
   with `flowthrough.method: auto_cdc`), triggered until its first round gives it a table list.
6. Jobs: `<base>_land_<epoch>` (gateway transports) and `<base>_silver_<epoch>`, serverless Python tasks. None
   when every table is on AUTO CDC on `gateway` (`flowthrough.mode: auto_cdc`, tables by exact name): apply then
   starts the hot pipelines on the gateways' staging once every hot table is staged (`--hot-wait`, default 1800 s),
   and `flowthrough_deploy.py hot` does it again for a tenant or table staged later.

Tenants on different routes (`flowthrough_gateways` entries with their own `configuration`, `flowthrough.gateway` on a
schema object): each landing gets its own change log (`cdc_log`, `cdc_log_<entry>`), its own silver schema
`<silver>__<landing>` (the union views in `<silver>`), its gateways (gateway or integrated_cdc landings) or its Debezium
Server (with `flowthrough.debezium.*`, its own Volume `debezium_<entry>`, secret scope and tenants only). Apply makes
one land job per gateway landing (`--landing`) and one silver job that runs every landing in one applier call; a
Debezium landing has no job of its own. `status` shows each landing's log and rounds. `hold_landing` (deploy.py) stops
one Debezium landing's server and starts it again from its offsets; the other landings keep running. A gateway landing
whose snapshots aren't all copied is waiting: it is skipped for that round, the other landings run, and the round's
result names it (`waiting`).

Every pipeline and job gets CAN_VIEW for workspace users. Each resource is a row of `<catalog>.<silver>._flowthrough_deploy`;
a rerun keeps the epoch and the names and makes only what's missing. `remove` deletes only rows this deployment made
(something there before, reused by name, is left). One deployment a silver schema.

A round: land, copy each (tenant, table) snapshot the gateway staged once (`snapshots`), then one silver round over
every tenant (`silver`: lfc-log-silver's `flowthrough.step` with the bulk method pinned, and each hot pipeline's table
list).

## Named gateways and the test section

`flowthrough_gateways` gives gateways their own connection (an AG primary, a readable secondary, another server); a
tenant picks one with `table_configuration.flowthrough.gateway` and apply makes those gateways on that connection.
`flowthrough_test` says how to test the config; `flowthrough_test.py` runs it on the
[zerobus-debezium-test](../zerobus-debezium-test/SKILL.md) harness, one run a warehouse (a list is a sweep), and writes
each round's landing and silver seconds and checks to `results.jsonl`:

```bash
T=skills/lfc-flowthrough/scripts/flowthrough_test.py
$PY $T plan flowthrough.yaml --profile <PROFILE>        # each run's warehouse and harness flags; makes nothing
$PY $T run flowthrough.yaml --profile <PROFILE> --yes   # --yes: make the {size} warehouses plan said were missing
```

A mixed run's round rows also say each landing's `started`, `ended`, `seconds`, `idle` and `waiting`
(`landings`), how many silver rounds ran (`passes`), and each tenant's `latency_s` (its read) and `landing_latency_s`
(its landing's end).

With `flowthrough.mode: auto_cdc` (or hot table objects) the run checks the hot tier too: a hot AUTO CDC pipeline
reading the synthetic gateways' staging (no land job), each round's seconds until its silver matches the run's
expected state in `results.jsonl` (`hot`), then the pipeline stopped, checked idle and deleted. A `{size}` warehouse is found by name (`<user>-ft-test-<size>`) or made
(serverless, RemoveAfter tag, CAN_VIEW for users) and removed after the sweep unless `keep`.

`source: connection` tests the config on its real source (SQL Server, the gateway route): apply deploys it on real
gateways. A hot-only config (every table on AUTO CDC, no job; two tenants or more) waits for its hot pipelines to match
the source. A merge or hybrid config (with its land and silver jobs; one tenant or more) runs the rounds in the test's
process as the jobs run them: land and copy the snapshots until every table is copied, one silver round, the digest
check; then the test's own inserts, updates and deletes on the source, land, silver, the digest check; then the
teardown. Each (tenant, table)'s count and digest in silver is compared with the source's, read through the UC
connection. Writes go through the source's SQL command (`--source-sql`, `--source-contract` or `SRC_SQL`): a UC
connection only reads. At the end: `remove --delete` (`keep`: stopped), then its rows deleted from the source.
`plan` refuses what `run` refuses (exit 2 with the reasons), so a plan that exits 0 is one `run` starts.

Each run writes its stage marks as `<route>-n<N>.times` next to `results.jsonl` (the driver's marks, in the stage
names of [stage-expectations.yaml](stage-expectations.yaml)); `stage_check.py check` reads that file or the results
line. The route is `gateway`; a hot-only deployment (no jobs) is `gateway_hot`, which has no stage bands; a
`flowthrough_test.variant` label (lowercase letters) is appended: `gateway_<variant>`. Tenants on more than one landing
are `mixed` (below).

### Tenants on different routes (mixed)

A config whose tenants land through more than one landing (a `flowthrough_gateways` entry with its own configuration;
[docs/flowthrough-parts.md](../../docs/flowthrough-parts.md), Tenants on different routes) is tested per tenant: each
tenant's writes go through its landing's connection and database, its digests are read through that connection, and its
silver is read from the silver schema's union view filtered by its `_source`. Each round's row in `results.jsonl`
(`hot.rounds`) says every tenant's `caught_up`, `caught_at` (the clock at its first matching poll) and `latency_s` from the
writes. `hot.claims` says what was checked, each with its result:

- `not_held_back`: in each round where every tenant caught up, the faster landing's tenants caught up no later than each
  other landing's. The faster landing is `faster`, default the config's own landing.
- `own_landing_only`: no tenant's rows are in another landing's table (a count per landing, read at each poll).
- `each_tenant_correct`: every tenant matched the source's digests in every round (the held rounds' held tenants aside).
- `hold`: when `hold` is given (below).

`hold` stops one debezium_zerobus landing's Debezium Server before the writes of its first `rounds` rounds, through
`deploy.hold_landing(w, session, config, name, hold=True, profile=...)` (provided by the deploy module; it returns what
it found). A gateway landing's producer can't be held (apply refuses it), so a hold on a gateway is refused before the
run. In the held rounds the other landings' tenants must catch up and the held tenants must not; the Debezium Server is
started again, and the round after the restart must catch the held tenants up.

A landing whose snapshot isn't in yet is `waiting` in its silver round: its tenants aren't expected to match that round
(the round's row lists the landing under `waiting`), and the other landings' tenants still must.

```yaml
flowthrough_test:
  source: connection
  hold: {landing: dz, rounds: 1}   # a debezium_zerobus landing's name: the flowthrough_gateways entry's, or the config's own route
  faster: gateway                  # optional: the landing the not_held_back claim holds to be no slower
  wait_s: 900                      # optional, source connection: seconds a change round may take to reach silver (default 900)
  snapshot_wait_s: 1800            # optional: seconds the snapshot may take (default 1800)
```

`wait_s` and `snapshot_wait_s` are the connection check's waits (positive whole seconds). On a customer source a round
reaches silver on the customer's LFC cycle, not FlowThrough's, so set `wait_s` to that cycle when it is longer than the
default; a round that misses the wait fails the run ("bronze history didn't move" or "silver not caught up").

A mixed run is named `mixed` (`mixed_<variant>`); its stage expectations are `partial` (no bands yet, not gating). A
one-landing run has no claims and no per-tenant rows: its results are as before. Examples: [examples/e2e-merge-connection.yaml](examples/e2e-merge-connection.yaml) (the full end-to-end test,
merge mode, N = 2 tenants: placeholders for the catalog, database, connection and warehouse) and
[examples/hot-real-gateways.yaml](examples/hot-real-gateways.yaml) (hot-only).

Run the source connection test with a login granted only the tenant schemas (the schemas the test reads and writes),
not a login that sees the whole server, and set `variant: scoped` on it. In the iteration-2 runs that login explored
180 tables instead of 10,143, and the plan's CT/DDL check took 20-26 s instead of 41-171 s. Its stage times are kept
apart as the `gateway_scoped` route in the expectations.

How to grow a test from small runs (the gate, a tenant ladder, each phase's growth for 2x N, when the ladder stops or
skips a step): [lfc-perf-method](../lfc-perf-method/SKILL.md).

## Stage expectations for an end-to-end run

Before an end-to-end run on a real source, read [stage-expectations.yaml](stage-expectations.yaml): each route x N x
stage's measured seconds, its growth for 2x N, and its band for the next run (`expectations`, the last entry: a
prediction, labelled `estimated`, with `measured_in` once a run measures it). After the run, compare stage by stage:

```bash
S=skills/lfc-flowthrough/scripts/stage_check.py
python3 $S show                                  # the table: measured, band, basis
python3 $S check <route>-n<N>.times              # each stage: seconds, band, ok / OVER / under
```

Investigate any stage marked OVER before scaling up (a larger N on the same route). A times file is the marks
(`<mark> <time> <epoch>`). The apply stages are split (`apply_schema`, `apply_gateways`, `apply_code`, `apply_jobs`):
a run whose marks don't split apply takes each part from its apply log's timings. After a new iteration,
`build <dir> --iteration K --change-load-s S` re-measures the directory and regenerates the bands and growth; the bands
are one environment's expectations, not limits.

## Checks

`python3 -m unittest discover -s skills/lfc-flowthrough/tests` (offline: fake sessions and APIs; what apply refuses,
nothing made without a yes, the order, rerun, remove's dry run, each transport's resources and jobs; a mixed run's
per-tenant reads, claims and hold round on a two-landing fake; the one-landing result against main's, field for field).

Related: [lfc-log-silver](../lfc-log-silver/SKILL.md) (the config, the plan, silver), [lfc-gateway-control](../lfc-gateway-control/SKILL.md),
[lfc-change-source](../lfc-change-source/SKILL.md) (landing), [zerobus-debezium-test](../zerobus-debezium-test/SKILL.md).
