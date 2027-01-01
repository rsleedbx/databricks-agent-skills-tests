# FlowThrough: three modes, and the least change Lakeflow Connect needs for n:1

Many tenants keep the same tables in schemas of their own, and their owners want one table per table name, every
tenant's rows in it. **What is the smallest change to Lakeflow Connect's AUTO CDC ingestion that serves this n:1 case,
and how should FlowThrough's code be split so that change can be read off it?** This page also cuts FlowThrough's
per-table choices down to three modes, and sets out what a customer's own agent needs to fix FlowThrough code.

## How to use this page

Start with [the tasks](#what-to-implement), in order: [T1](#t1-the-hot-path-reads-gateway-staging) changes the hot
path, [T2](#t2-three-modes-in-the-yaml-and-the-app) the config, [T3](#t3-the-module-split) the code layout, and
[T4](#t4-the-agent-test) tests whether an agent can fix the result. [The modes](#the-three-modes) and
[the Lakeflow Connect change](#the-change-lakeflow-connect-would-need) say what the tasks build toward.
[Not part of this work](#not-part-of-this-work) lists what stays as it is. FlowThrough's layers are in
[design.md](design.md); what the code meets today is in [design-audit.md](design-audit.md).

## The architecture

A Lakeflow Connect gateway stages every tenant's snapshots and change files in its staging volume, as it does today.
For n:1, one AUTO CDC flow per destination table reads that table's changes for every tenant straight from staging,
with the tenant column (`_source`) added to the key; the tables the mode puts on merge go through FlowThrough's own
landing and MERGE rounds instead. Terms: [glossary.txt](../glossary.txt).

The diagram shows the n:1 path. Solid lines are the part Lakeflow Connect would take on; dashed lines are
FlowThrough's optional merge tier.

<!-- diagram: lfc-n1 -->
```mermaid
flowchart LR
  subgraph src["Source database"]
    t1[("tenant t001<br/>orders, items, ...")]
    t2[("tenant t002<br/>orders, items, ...")]
  end
  gw["Gateway<br/>(unchanged)"]
  stg[("Staging volume<br/>snapshots + change files<br/>(unchanged)")]
  spec["Ingestion spec<br/>many source objects -> one table<br/>+ tenant column in the key"]
  flow["One AUTO CDC flow<br/>per destination table"]
  silver[("silver.orders<br/>every tenant's rows<br/>key: _source + pk")]
  land["Land job -> change log<br/>(merge tier)"]
  merge["MERGE rounds<br/>(merge tier)"]
  t1 --> gw
  t2 --> gw
  gw --> stg
  spec --> flow
  stg --> flow
  flow --> silver
  stg -.-> land
  land -.-> merge
  merge -.-> silver
```

## The three modes

One setting, `flowthrough.mode` in `configuration`, picks each table's method; the per-table keys stay as overrides.

| Mode | A table present in every tenant | A table only some tenants have | Who picks it |
|---|---|---|---|
| `auto_cdc` | AUTO CDC, one flow over every tenant | AUTO CDC, one flow over the tenants that have it | latency first |
| `merge` | MERGE rounds | MERGE rounds | cost first |
| `hybrid` | AUTO CDC | MERGE rounds, including a table only one tenant has | standard tables plus each tenant's own (for example ad accounts with custom tables) |

How a table's method is decided, the first rule that applies decides:

1. The table's own `flowthrough.method` (`auto_cdc`, `merge_round`, `merge_changed`, `view`) or `trigger_interval`
   (makes it hot) in its `table_configuration`.
2. The mode's rule in the table above. "Present in every tenant" is the tables step's count: a table name in as many
   tenant schemas as the config lists.
3. Without `flowthrough.mode`, today's behavior: merge rounds, and hot only for tables marked hot.

A table only one tenant has stays on MERGE rounds in `hybrid`, not plain 1:1 ingestion, so every table goes through
one FlowThrough route.

## The change Lakeflow Connect would need

| Part | Change |
|---|---|
| Gateway | None: it already captures many schemas and tables, split over several gateways when there are many |
| Staging | None |
| Ingestion spec | Several source objects may name the same destination table; a tenant column (name and value per source object) joins the primary key |
| Ingestion pipeline | One AUTO CDC flow per destination table, reading the changes of every source object mapped to it |
| Merge rounds, land job, landing warehouse | None: FlowThrough's merge tier, outside Lakeflow Connect |

With this mapping, the flows a pipeline runs count destination tables, not source tables: tenants times tables
becomes tables.

## What to implement

The tested starting point is this repo's FlowThrough code:

| Task | Code that does part of it today |
|---|---|
| T1 hot path from staging | `lfc_change_source.gateway_staging` reads staging in place; the hot pipelines are built by `lfc_flowthrough.deploy` |
| T2 modes | `lfc_log_silver.flowthrough_config` (the one reader of the YAML), `flowthrough_plan` (per-table method), the app's `shared/ftc/config.ts` and Tables step |
| T3 module split | `lfc_log_silver.flowthrough_*`, `lfc_flowthrough` (`apply`, `rounds`, `harness`), `lfc_gateway_control` |
| T4 agent test | `flowthrough_plan.plan(check=True)` (each check says what failed), `bin/test_scripts.py`, the unit tests |
| T5 staging cassette | `lfc_change_source.gateway_staging` (the file layout), `lfc_change_source.synth_source` (`--synth-producer gateway`) |
| T6 staging reader | `gateway_staging`; the community framework's `LakeflowConnect` interface and ingestion pipeline |

Where to start: T1, then T2, T3, T4. T5 and T6 follow the [community-connector shape](#the-community-connector-shape).

#### T1. The hot path reads gateway staging

**Why:** a hot pipeline that reads staging directly is the same shape as Lakeflow Connect's ingestion pipeline, so the
hot path is the part Lakeflow Connect could take on, and it no longer waits for a land job's round.

**Effort:** Medium.

**Change:** the hot pipelines' source becomes the gateway's staging volume (the snapshot, then the change files after
its position), read with `gateway_staging`'s file layout; the land job and change log serve the merge tier only.
`flowthrough_plan` lists, per hot pipeline, the staging volume it reads. Reading the change log stays as an option for
transports with no staging (Debezium through Zerobus, a changefeed).

**Found in testing:** a run of both ways on the same gateways showed the staging read with no land job in the hot
path; the change files it reads are the gateway's internal format, so a gateway release can change them
([gateway contract](../skills/lfc-gateway-control/SKILL.md)).

**Done when:** a hot table's silver follows the gateway with no land job running, and plan shows the staging source.

**Status:** offline. `flowthrough_plan.hot_source` picks a hot pipeline's source by route, and plan prints the
gateways whose staging it reads; `lfc_flowthrough.hot` moves a round's table list onto the gateways' staging
(`staging_logs`), or builds it from staging alone (`staging_entries`, `hot_up`: no round); `auto_cdc_from_log.py` reads
change files and snapshot files where the gateway wrote them. With every table on AUTO CDC on the gateway route,
plan makes no job and apply starts the hot pipelines on staging itself (`hot.hot_wait`); `flowthrough_test` checks it
on synthetic gateways (`hot_check`) and on real gateways (`source: connection`, `conn_check`: changes written on the
source each round, silver compared with the source through the UC connection). Not run live on real gateways yet.

#### T2. Three modes in the YAML and the app

**Why:** three choices a customer can make without knowing each table's method, with the per-table keys left for the
exceptions.

**Effort:** Medium.

**Change:** `flowthrough.mode` (`auto_cdc`, `merge`, `hybrid`) in the JSON Schema, `flowthrough_config.settings()` and the
app's zod copy; `flowthrough_plan` derives each table's method by the rules above and lists it; the app's Options step
asks for the mode first, and the Tables step shows each table's derived method with its override.

**Done when:** each mode's plan for the same tenants lists the methods in [the table above](#the-three-modes), and an
override sets that table's method whatever the mode.

#### T3. The module split

**Why:** the Lakeflow Connect change can be read as the difference between two modules and the product's own
behavior; everything else is visibly FlowThrough's.

**Effort:** Large.

**Change:** four parts, each importing only the ones above it:

| Part | Holds | Comes from |
|---|---|---|
| (a) Spec translator | YAML -> a standard gateway spec and a standard ingestion spec; the n:1 mapping (sources to one table, the tenant column) is the only field outside the standard spec | `flowthrough_config`, the gateway and pipeline parts of `flowthrough_plan` and `lfc_flowthrough.deploy` |
| (b) n:1 AUTO CDC apply | one AUTO CDC flow per destination table over every mapped source, reading staging | the hot pipelines in `lfc_flowthrough.deploy`, `gateway_staging` |
| (c) Merge tier | land job, change log, MERGE rounds, warehouse sizing | `lfc_log_silver.flowthrough` (rounds), `lfc_flowthrough.rounds`, the landing parts of `apply` |
| (d) Test only | gateway control, synthetic sources, the test harness | `lfc_gateway_control`, `lfc_flowthrough.harness`, the `flowthrough_test` section |

**Done when:** (a) and (b) import nothing from (c) or (d), a check in `bin/test_scripts.py` enforces it, and a hot-mode
deployment runs with (c) and (d) absent.

**Status:** each module's part and the functions of the mixed ones: [flowthrough-parts.md](flowthrough-parts.md),
checked by `bin/check_parts.py`; what a hot-only deployment still needs is listed there.

#### T4. The agent test

**Why:** shows whether a customer's own agent can fix FlowThrough code from the public repo alone.

**Effort:** Medium.

**Change:** seed a realistic bug on a branch (for example a config key read from the wrong place, or a plan check that
passes a missing grant), give an agent (Genie Code, or [Omnigent](https://docs.databricks.com/aws/en/omnigent/))
only the public repo and the failing output (a plan() check or a unit test), and record whether it produces a fix
that makes the offline checks pass without breaking others, how long it took, and what it needed to ask.

**Done when:** each seeded bug has a recorded outcome (fixed, fixed with help, not fixed) and the reason.

## What an agent needs to fix FlowThrough code

| Needs | Why |
|---|---|
| Green offline checks on the base branch | a failing check that was already failing hides whether a fix broke something |
| Every failure says what to do | plan()'s checks and the scripts' errors name the setting, the grant or the file to change |
| Offline tests for the config and code paths | the agent proves its fix without a workspace |
| A reviewed PR to return a fix | the public repo takes fixes through review; the PR carries code and tests, never the customer's data or names |

What an agent can't check offline: a gateway's behavior, billing, and timing. It can find a fault there from a run's
output, but confirming the fix needs a live run.

Omnigent is in Beta: it needs the Omnigent preview on the workspace and a region with Unity Gateway; a sandboxed
session also needs the Sandbox preview. It runs harnesses such as Claude Code or Codex with shared tools, skills and
policies.

## The community-connector shape

[Lakeflow community connectors](https://github.com/databrickslabs/lakeflow-community-connectors) already solve parts
of goals 2 and 3 for other sources, and come with a support model: maintained in the open, reviewed by maintainers,
without official SLAs. FlowThrough built the same way could use that model.

| Their technique | For FlowThrough |
|---|---|
| A spec translated into SDP `apply_changes` flows (`pipeline/ingestion_pipeline.py`), several named flows into one target (the delete flow) | Parts (a) and (b) of [the module split](#t3-the-module-split), on public APIs |
| A source simulator: record a cassette from the live source, replay it, or simulate from a spec and synthesized records | A staging cassette: one round of a real gateway's staging files, replayed with no source database ([T5](#t5-a-staging-cassette)) |
| Two phases split at the credential boundary: develop and test with no credentials, then validate live | The test ladder's small steps run on the cassette or synthetic staging; a short live run confirms |
| A scored self-review that CI requires before a merge | How an agent's fix is accepted with no one driving it ([T4](#t4-the-agent-test)) |
| Semantic versions by what an existing pipeline needs (major: a full refresh or a config change) | The same rules for the FlowThrough YAML and its code |
| A `COMMUNITY` connection type, prebuilt wheels, an Add data tile | A way to install FlowThrough with no Lakeflow Connect change ([T6](#t6-a-staging-reader-as-a-community-connector)) |

Limits:

- Their simulator intercepts HTTP calls made with `requests`. A gateway reads the database log inside a managed
  service, so the replay boundary is staging, not the source: a cassette tests everything after the gateway, not the
  gateway's capture.
- A gateway's capture still needs a real source database. PostgreSQL can run on classic compute in the workspace
  ([lfc-source-classic](../skills/lfc-source-classic/SKILL.md)); SQL Server and its availability groups need a server.
- The staging files are the gateway's internal format ([gateway contract](../skills/lfc-gateway-control/SKILL.md)), so
  a cassette is tied to the gateway release that recorded it.
- Genie Code's community-connector skill builds each connector in a new Git folder and doesn't edit an existing one;
  [T4](#t4-the-agent-test) needs an agent that edits existing code.

#### T5. A staging cassette

**Why:** a customer without cloud databases can test FlowThrough's landing, silver and AUTO CDC inside Databricks.

**Effort:** Medium.

**Change:** record one round of a real gateway's staging files (the snapshot and the change files after it) into a
volume, with the gateway release and the source type; a replay copies them into a run's staging location in order, so
FlowThrough reads them as from a gateway. Synthetic gateway staging (`--synth-producer gateway`) stays for sizes no recording has.

**Done when:** a run on a replayed cassette passes the same checks as the run that recorded it, with no source
database.

#### T6. A staging reader as a community connector

**Why:** FlowThrough's hot path through the community framework's ingestion pipeline: 60 flows for 60 table names,
not one per tenant and table, and installed like any community connector.

**Effort:** Large.

**Change:** a `LakeflowConnect` source whose tables are the gateway staging of every tenant's gateways, one table per
table name with a tenant column in the key; the framework's pipeline runs one AUTO CDC flow per destination table.

**Done when:** the reader keeps up within a round at N = 2, 4, 8 and grows sublinearly with N (each
doubling of N less than doubles a round); before that, its throughput at 1,000 tenants a table is unknown.

## Not part of this work

- Gateway control (task files, validate-only updates): test-only code; Lakeflow Connect drives its own gateways.
- The merge tier inside Lakeflow Connect: it stays FlowThrough's.
- Transports other than a gateway: their change log path is unchanged.

## Background

The n:1 mapping keeps one table per table name, where 1:1 keeps one per tenant and table, so a pipeline's flow count and
its tables follow the table names. FlowThrough's YAML is already a Lakeflow pipeline create spec with
`connector_type: FLOWTHROUGH` and `flowthrough.*` keys, so the spec translator maps to the standard spec with few
changes. The merge tier is for estates where minutes of latency are acceptable and a warehouse share per round costs
less than pipelines that are always up; [design-scale.md](design-scale.md) has its rounds.
