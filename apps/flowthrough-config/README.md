# FlowThrough config app (demo)

A Databricks App that walks through the same steps as the Lakeflow Connect ingestion wizard and writes a
**FlowThrough config** (`flowthrough.yaml`), saved to a volume that one fixed run notebook reads. It shows what a one-file setup could look like.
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
| 2. Tables | Database, then tenant schemas (one schema a tenant, picked by a regular expression), then tables; the mode (auto_cdc, merge, hybrid) and each table's method from it, with an override a table | `remote_query` through the connection on the app's warehouse, one batched source query a step, as the user |
| 3. Destination | Catalog (the workspace default preselected) and an existing schema or a new name (suggested `flowthrough_<connection>`; shows "exists" or "will be created on Save", and warns when you can't create schemas in the catalog) | `config/queries/destinations.obo.sql`, `current_catalog()` and the catalog's grants in `information_schema`, as the user |
| 4. FlowThrough options | The mode first, then capture (CT, CDC, auto), where snapshots read, snapshot reader, transport, round, history, hot tier | form |
| 5. Estimate | Gateways, primaries, round time, freshness, hot-tier latency, DBU an hour | coefficients from a Unity Catalog table (`estimate_table`); hidden when none is set |
| 6. YAML | The config, checked against [flowthrough.schema.json](flowthrough.schema.json); copy, download or **Save**; **Run plan** on the saved file, or the same run notebook by hand (its catalog and schema) | Save and the file read run as the user; Run plan is a job run (below) |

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

### In an App Space

An app in an App Space (compute `LIQUID`) scales to zero and starts on the first request; spaces are a preview a
workspace must be enrolled in, and only a workspace admin creates one. The space, not the app, sets the user scopes,
and a space app can declare neither a SQL warehouse nor a config through the API, so `scripts/deploy_space.py`
writes the command and env (the warehouse id as a value) to `app.yaml` for the deploy and removes it after:

```bash
cd apps/flowthrough-config
python3 scripts/deploy_space.py -p <profile> --var app_space=<space> --var warehouse_id=<warehouse id> [--var estimate_table=<catalog.schema.table>]
```

No idle stop (`idle_minutes` 0) and the start job is paused. Where the space lacks a scope, that step falls back to a
manual one:

| Scope the space lacks | What the app shows instead |
|---|---|
| `catalog.connections:read` (or `unity-catalog`) | A field to type the connection's name, with its source type and primary or secondary |
| `files` | Save it yourself: Download YAML, the schema and volume SQL, the volume's upload page, then "I uploaded it" |
| `files` (Run plan reads the saved file as you first) | Run the plan yourself: the plan job's Run now with different settings (`yaml_path`), or the CLI command |

## Save, Open and Run plan

A config lives in its silver schema, at `/Volumes/<catalog>/<schema>/flowthrough/flowthrough.yaml`:

- **Save** (as the user): `CREATE SCHEMA IF NOT EXISTS`, `CREATE VOLUME IF NOT EXISTS <catalog>.<schema>.flowthrough`,
  the previous file kept as `flowthrough.<UTC time>.yaml`, then the new file (Files API).
- **Open**: lists and reads those files as the user.
- **Run plan**: one notebook for every run, [skills/lfc-log-silver/notebooks/flowthrough_run.py](../../skills/lfc-log-silver/notebooks/flowthrough_run.py),
  run straight from GitHub (`git_source`, serverless). The bundle's job `<app_name>-plan` (the definition in
  `skills/lfc-log-silver/bundle/resources/flowthrough_plan.yml`, shared) runs it with `yaml_path` set to the saved file; the page polls the run and shows its checks, summary and run link. Deploy (apply)
  is internal for now.

The run notebook's parameters (widgets in a notebook, job parameters in a job): `catalog` and `schema` (the run reads
their `flowthrough/flowthrough.yaml`), `action` (`plan`; apply is internal for now) and `ref` (the git ref
lfc-log-silver is installed from, default `main`). `yaml_path` (another saved file) or `yaml` (the config's text, saved
to its volume first) override them. When the file is missing the run fails with one line,
`upload flowthrough.yaml to /Volumes/<catalog>/<schema>/flowthrough/ (Catalog Explorer: <link>)`, after making the
schema and its volume when you may.

## Run it

The config is one file, `/Volumes/<catalog>/<schema>/flowthrough/flowthrough.yaml`; every path below runs the same
notebook on it, read-only on the source, by clicks or one command:

1. **The app**: the YAML step's **Save**, then **Run plan**.
2. **A Git folder**: Workspace → Create → Git folder, URL `https://github.com/rsleedbx/databricks-agent-skills-tests`;
   open `skills/lfc-log-silver/notebooks/flowthrough_run`, **Run all** once (it shows the widgets and says to fill
   them), fill `catalog` and `schema`, **Run all**. Serverless compute.
3. **The job**: deploy the [plan job bundle](../../skills/lfc-log-silver/bundle/README.md) once a workspace
   (`flowthrough-plan`; this app's bundle makes the same job as `ft-config-plan`). Jobs & Pipelines → the job →
   Run now's arrow → **Run now with different settings** → Parameters: `catalog`, `schema` (the pencil) → Run.
   There is no URL that opens this dialog with the values filled in (the dialog opens over the job page; the URL
   doesn't change).
4. **The CLI**: `databricks bundle run flowthrough_plan -p <profile> --params catalog=<catalog>,schema=<schema>` in
   `skills/lfc-log-silver/bundle` (or in this folder, for the app's copy of the job).

To put the file there without the app: Catalog Explorer → `<catalog>` → `<schema>` → Volumes → `flowthrough` →
**Upload to this volume** (`https://<workspace>/explore/data/volumes/<catalog>/<schema>/flowthrough`), or
`databricks fs cp flowthrough.yaml dbfs:/Volumes/<catalog>/<schema>/flowthrough/flowthrough.yaml -p <profile>`. A run
with the catalog and schema of a missing file makes the schema and volume first (you need `USE CATALOG` and
`CREATE SCHEMA`), so the upload has a place to go.

The run's output (job run page → Output, or `databricks jobs get-run-output <task run id>`) is the plan summary and
its checks as JSON.

## It stops itself when idle

Outside an App Space an app built from code doesn't scale to zero, and a stopped app costs nothing. While a tab is open and visible, the page
pings the server every minute; after `idle_minutes` (default 240) with no ping or request, the server calls the Apps
API to stop the app. The bundle's job `<app_name>-start` starts it Mon-Fri at 08:00 (`start_timezone`, default
America/Los_Angeles; a serverless Python task, `scripts/start_app.py`, run as the deployer). Start it by hand from the
Apps page or with:

```bash
databricks apps start ft-config -p <profile>
```

`--var idle_minutes=0` keeps it running.

## The estimate table

One row a coefficient, read by the app as the user. Keys the estimate uses: `tables_per_gateway`,
`tables_per_primary`, `gateways_per_landing_warehouse`, `landing_s_per_tenant`, `silver_round_fixed_s`,
`silver_round_s_per_tenant`, `gateway_lag_p90_s`, `hot_latency_p50_s_per_flow`, `hot_latency_p90_s_per_flow`,
`hot_latency_p50_floor_s`, `hot_latency_p90_floor_s` (the per-micro-batch floor; hot latency = max(floor, per flow x flows)),
`warehouse_dbu_per_hour`, `gateway_dbu_per_hour`, `hot_pipeline_dbu_per_hour`, and the prices `gateway_usd_per_dbu`, `warehouse_usd_per_dbu`, `hot_pipeline_usd_per_dbu` (each component priced by its own). A missing key or NULL value shows as
"not measured", never a guess (`shared/ftc/estimate.ts`).

Warehouse sizes (`<size>` is `2xs`, `xs`, `s`, `m` or `l`): `warehouse_<size>_dbu_per_hour` and the round times
`warehouse_<size>_landing_s_fixed`, `warehouse_<size>_landing_s_per_tenant`, `warehouse_<size>_silver_s_fixed`,
`warehouse_<size>_silver_s_per_tenant`. Small falls back to the unsized keys above. The Estimate step recommends the
smallest size with all five keys whose steady round (landing plus silver) fits within `warehouse_round_margin` of the
round interval (a share, 0 to 1; 0.8 when the row is absent, since warm rounds run above steady ones). When no size
fits, it shows the closest and says so. It lets the user pick another size, draws each size's round against tenants
with the round interval, the margin line and the user's tenant count (with a table view), and lists the DBU an hour by
component (gateways, landing warehouses, the silver warehouse, hot-tier pipelines). The chart's caption names the
recommended size's `basis` and `source`.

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
  as the user, so a run is only started on a file the user can read. A user who wants the run as themselves runs the notebook
  in a Git folder (Run it, 2).
- The plan comes back as the run's exit value, not a `plan.json` in the volume: the run-as identity then needs no
  write grant on the user's volume, and there is no second file to keep in step.
- Save uses the `files` user scope; adding a scope makes each user consent again on their next visit.
- The estimate is linear in tenants, from a few measured setups; it's a planning guide, not a quote.
