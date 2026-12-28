# FlowThrough config app (demo)

A Databricks App that walks through the same steps as the Lakeflow Connect ingestion wizard and writes a
**FlowThrough config** (`flowthrough.yaml`) plus a starter notebook. It shows what a one-file setup could look like.
The config has the shape of a Lakeflow pipeline create request (`name`, `catalog`, `schema`, `configuration`,
`ingestion_definition` with `connector_type: FLOWTHROUGH`): a schema object a tenant, all into one destination schema
(n:1), a table object a tenant for each hot table, and FlowThrough's own settings as `flowthrough.*` keys
(`configuration` for the pipeline, `table_configuration` for a table). Fields: the lfc-log-silver
[SKILL.md](../../skills/lfc-log-silver/SKILL.md) (FlowThrough config).
The notebook has two cells. The first installs lfc-log-silver with the sibling packages it uses through
[lfc-packages](../../docs/packages.md) (they are not on PyPI, so a plain `%pip install` of lfc-log-silver alone fails)
from this repo's `main` archive, then restarts Python. The second runs `flowthrough_plan.plan(..., check=True)`: a dry
run that checks the source read-only and prints what a deploy would create. Deploy (apply) is internal for now.

| Step | What it does | How |
|---|---|---|
| 1. Source | Lists the database connections the signed-in user can use | Unity Catalog connections API, as the user |
| 2. Tables | Database, then tenant schemas (one schema a tenant, picked by a regular expression), then tables | `remote_query` through the connection on the app's warehouse, one batched source query a step, as the user |
| 3. Destination | Catalog (the workspace default preselected) and an existing schema or a new name (suggested `flowthrough_<connection>`; shows "exists" or "will be created on Save", and warns when you can't create schemas in the catalog) | `config/queries/destinations.obo.sql`, `current_catalog()` and the catalog's grants in `information_schema`, as the user |
| 4. FlowThrough options | Capture (CT, CDC, auto), where snapshots read, snapshot reader, transport, round, history, hot tier | form |
| 5. Estimate | Gateways, primaries, round time, freshness, hot-tier latency, DBU an hour | coefficients from a Unity Catalog table (`estimate_table`); hidden when none is set |
| 6. YAML | The config, checked against [flowthrough.schema.json](flowthrough.schema.json); copy, download or **Save**; **Run plan** on the saved file; the starter notebook | Save and the file read run as the user; Run plan is a job run (below) |

Step 1 also has **Open a saved config**: the volumes named `flowthrough` you can read (one `information_schema.volumes`
query), loaded back into every step. Fields the wizard has no place for are shown read-only, not dropped.

Step 2 flags, per table across the picked tenants: a primary key, change tracking or CDC on, and the grant the
gateway needs (SQL Server `VIEW CHANGE TRACKING`, PostgreSQL `SELECT`). Browsing works for SQL Server and
PostgreSQL connections; other types still get a config.

## Deploy

Needs the Databricks CLI, Node.js 22+ and pnpm, and a SQL warehouse (serverless is best: it starts fast and stops
by itself).

```bash
cd apps/flowthrough-config
pnpm install
databricks bundle deploy -p <profile> --var warehouse_id=<warehouse id> [--var estimate_table=<catalog.schema.table>] [--var app_name=<name>]
databricks bundle run app -p <profile>      # only if the app isn't running yet
```

The bundle gives `users` CAN_USE and the app's own service principal CAN_MANAGE (so it can stop itself). If an
older deploy dropped that grant, `python3 scripts/grant_self_stop.py --profile <profile>` adds it back.

Viewers need `USE CONNECTION` on the source connections, `CAN_USE` on the warehouse, and `SELECT` on the estimate
table if one is set.

## Save, Open and Run plan

A config lives in its silver schema, at `/Volumes/<catalog>/<schema>/flowthrough/flowthrough.yaml`:

- **Save** (as the user): `CREATE SCHEMA IF NOT EXISTS`, `CREATE VOLUME IF NOT EXISTS <catalog>.<schema>.flowthrough`,
  the previous file kept as `flowthrough.<UTC time>.yaml`, then the new file (Files API).
- **Open**: lists and reads those files as the user.
- **Run plan**: one notebook for every run, [skills/lfc-log-silver/notebooks/flowthrough_run.py](../../skills/lfc-log-silver/notebooks/flowthrough_run.py),
  run straight from GitHub (`git_source`, serverless). The bundle's job `<app_name>-plan` runs it with
  `yaml_path` set to the saved file; the page polls the run and shows its checks, summary and run link. Deploy (apply)
  is internal for now.

The run notebook's job parameters: `yaml_path` (a saved file) or `yaml` (the config's text: saved to its volume
first, so later runs give `yaml_path`), `action` (`plan`; apply is internal for now) and `ref` (the git ref
lfc-log-silver is installed from, default `main`).

## Without the app

An SA can do the same from SQL and a job. 1. Create the schema and its volume (you need `USE CATALOG` and
`CREATE SCHEMA` on the catalog):

```sql
CREATE SCHEMA IF NOT EXISTS <catalog>.<schema>
  COMMENT 'FlowThrough silver schema: one silver table a source table (all tenants together) and FlowThrough state';
CREATE VOLUME IF NOT EXISTS <catalog>.<schema>.flowthrough
  COMMENT 'FlowThrough config: flowthrough.yaml, earlier versions as flowthrough.<UTC time>.yaml';
```

2. Put the YAML at `/Volumes/<catalog>/<schema>/flowthrough/flowthrough.yaml` (Catalog Explorer → the volume →
Upload, or `databricks fs cp flowthrough.yaml dbfs:/Volumes/<catalog>/<schema>/flowthrough/flowthrough.yaml -p <profile>`).
Or skip steps 1 and 2 and pass the YAML inline: the run creates the schema, the volume and the file.

3. Start the run notebook from GitHub, as yourself, on serverless:

```bash
cat > submit.json <<'JSON'
{
  "run_name": "flowthrough plan",
  "git_source": {"git_url": "https://github.com/rsleedbx/databricks-agent-skills-tests", "git_provider": "gitHub", "git_branch": "main"},
  "tasks": [{"task_key": "plan",
             "notebook_task": {"notebook_path": "skills/lfc-log-silver/notebooks/flowthrough_run", "source": "GIT",
                               "base_parameters": {"yaml_path": "/Volumes/<catalog>/<schema>/flowthrough/flowthrough.yaml",
                                                   "action": "plan", "ref": "main"}}}]
}
JSON
databricks jobs submit --json @submit.json -p <profile>
```

With the YAML inline instead, build the JSON from the file (the text becomes one JSON string):

```bash
python3 - flowthrough.yaml > submit.json <<'PY'
import json, sys
print(json.dumps({"run_name": "flowthrough plan",
    "git_source": {"git_url": "https://github.com/rsleedbx/databricks-agent-skills-tests", "git_provider": "gitHub", "git_branch": "main"},
    "tasks": [{"task_key": "plan", "notebook_task": {"notebook_path": "skills/lfc-log-silver/notebooks/flowthrough_run", "source": "GIT",
               "base_parameters": {"yaml": open(sys.argv[1]).read(), "action": "plan", "ref": "main"}}}]}))
PY
databricks jobs submit --json @submit.json -p <profile>
```

The run's output (job run page → Output, or `databricks jobs get-run-output <task run id>`) is the plan summary and
its checks as JSON. For repeated runs, make it a job once and run it with a parameter: in the UI, **Jobs & Pipelines →
Create → Job**; task type **Notebook**, Source **Git provider** → Add a git reference: URL
`https://github.com/rsleedbx/databricks-agent-skills-tests`, provider GitHub, branch `main`; Path
`skills/lfc-log-silver/notebooks/flowthrough_run`; Compute **Serverless**; job parameters `yaml_path` (the file),
`yaml` (empty), `action` = `plan`, `ref` = `main`. Then **Run now with different parameters** for another config. The
same as JSON for `databricks jobs create --json @job.json`: the submit JSON with `name` for `run_name`, and
`"parameters": [{"name": "yaml_path", "default": ""}, {"name": "yaml", "default": ""}, {"name": "action", "default": "plan"}, {"name": "ref", "default": "main"}]`
instead of `base_parameters`.

## It stops itself when idle

Apps built from code don't scale to zero, and a stopped app costs nothing. While a tab is open and visible, the page
pings the server every minute; after `idle_minutes` (default 30) with no ping or request, the server calls the Apps
API to stop the app. Start it again from the Apps page or with:

```bash
databricks apps start ft-config -p <profile>
```

`--var idle_minutes=0` keeps it running.

## The estimate table

One row a coefficient, read by the app as the user. Keys the estimate uses: `tables_per_gateway`,
`tables_per_primary`, `gateways_per_landing_warehouse`, `landing_s_per_tenant`, `silver_round_fixed_s`,
`silver_round_s_per_tenant`, `gateway_lag_p90_s`, `hot_latency_p50_s_per_flow`, `hot_latency_p90_s_per_flow`,
`hot_latency_p50_floor_s`, `hot_latency_p90_floor_s` (the per-micro-batch floor; hot latency = max(floor, per flow x flows)),
`warehouse_dbu_per_hour`, `gateway_dbu_per_hour`, `hot_pipeline_dbu_per_hour`. A missing key or NULL value shows as
"not measured", never a guess (`shared/ftc/estimate.ts`).

```sql
CREATE TABLE <catalog>.<schema>.estimate_coefficients (
  key STRING, value DOUBLE, unit STRING, applies_to STRING, basis STRING, source STRING, note STRING);
```

## Develop

```bash
cp .env.example .env    # DATABRICKS_CONFIG_PROFILE=<profile>, DATABRICKS_WAREHOUSE_ID=<id>, FT_ESTIMATE_TABLE=<table>
pnpm run dev            # http://localhost:8000, signed in as the profile's user
pnpm test               # config, YAML, estimate, browse summary, source queries, idle stop
pnpm run schema         # rewrite flowthrough.schema.json after changing shared/ftc/config.ts
databricks apps validate -p <profile> --var warehouse_id=<id>
```

## Trade-offs

- Browsing and the estimate run through server routes, not `config/queries/` files: AppKit's build describes every
  query file against the warehouse, and neither the user's connection nor the estimate table exists at build time.
- The connection, database and source query are bound as parameters (`remote_query` takes constants only); picked
  names must match a plain-name pattern (`server/introspect.ts`), so a schema name with a quote can't be browsed.
- Run plan isn't the user's own run: Apps have no OAuth scope for jobs, so the app's service principal starts the
  bundle's job and it runs as the bundle's deployer, with the deployer's grants. The app first reads the saved file
  as the user, so a run is only started on a file the user can read. A user who wants the run as themselves uses
  `databricks jobs submit` (Without the app).
- The plan comes back as the run's exit value, not a `plan.json` in the volume: the run-as identity then needs no
  write grant on the user's volume, and there is no second file to keep in step.
- Save uses the `files` user scope; adding a scope makes each user consent again on their next visit.
- The estimate is linear in tenants, from a few measured setups; it's a planning guide, not a quote.
