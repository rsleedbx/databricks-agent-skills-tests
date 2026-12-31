# FlowThrough's parts

The module split of [design-lfc-n1.md T3](design-lfc-n1.md#t3-the-module-split): which part each FlowThrough module and
function is in. [skills/lfc-flowthrough/parts.yaml](../skills/lfc-flowthrough/parts.yaml) lists the modules, and
`bin/check_parts.py` checks the rule on every import: a module imports only its own part and the parts above it.

| Part | What it does | Modules |
|---|---|---|
| (a) spec | YAML -> the plan: gateways, tenants, tables, the hot tier's pipelines, jobs, checks, the deployment's names | `lfc_log_silver.flowthrough_config`, `lfc_log_silver.flowthrough_plan` |
| (b) hot | the n:1 AUTO CDC apply: each hot pipeline's spec, made or updated, and its table list kept current | `lfc_flowthrough.hot`, `pipelines/auto_cdc_from_log.py` |
| (c) merge | the merge tier: land job, snapshots, change log rounds, MERGE silver | `lfc_log_silver.flowthrough`, `lfc_log_silver.flowthrough_run`, `lfc_flowthrough.rounds` |
| (d) test | gateway control, synthetic sources, the test harness and ladder | `lfc_gateway_control`, `lfc_flowthrough.harness`, `lfc_flowthrough.hot_check`, `lfc_flowthrough.ladder` |
| compose | a deployment: makes what the plan lists, from every part, and keeps its record | `lfc_flowthrough.apply` |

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
| `lfc_flowthrough.rounds` | `producer`, `land` (through `lfc_gateway_control`'s producer and task files) | (c) merge, using (d): listed in `parts-baseline.txt` |
| `lfc_log_silver.flowthrough_plan` | `estimate` and the warehouse sizing | (c) merge content in an (a) module |

## What a hot-only deployment needs

Parts (a) and (b) import nothing from (c) or (d): the plan and the hot pipelines' specs and table lists are built with
those packages absent, the lists from the gateways' staging alone (`hot.hot_up`: no round, no land job;
`skills/lfc-flowthrough/tests/test_parts.py`). A whole hot deployment through `apply` still needs:

- `apply` to run `hot.hot_up` when every table is hot (today the rounds job gives the hot pipelines their lists, moved
  onto staging by `hot.hot_sync`);
- gateways made through `lfc_gateway_control` (our task files): Lakeflow Connect makes its own gateways from the
  standard gateway spec;
- `apply`'s functions moved by part, so a hot deployment composes (a) and (b) alone.
