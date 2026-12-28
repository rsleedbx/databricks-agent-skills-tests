# FlowThrough config app (demo)

A Databricks App that walks through the same steps as the Lakeflow Connect ingestion wizard and writes a
**FlowThrough config** (`flowthrough.yaml`) plus a starter notebook. It shows what a one-file setup could look like.
The notebook has two cells. The first installs lfc-log-silver with the sibling packages it uses through
[lfc-packages](../../docs/packages.md) (they are not on PyPI, so a plain `%pip install` of lfc-log-silver alone fails)
from this repo's `main` archive, then restarts Python. The second runs `flowthrough_plan.plan(..., check=True)`: a dry
run that checks the source read-only and prints what a deploy would create. Deploy (apply) is internal for now.

| Step | What it does | How |
|---|---|---|
| 1. Source | Lists the database connections the signed-in user can use | Unity Catalog connections API, as the user |
| 2. Tables | Database, then tenant schemas (one schema a tenant, picked by a regular expression), then tables | `remote_query` through the connection on the app's warehouse, one batched source query a step, as the user |
| 3. Destination | Catalog and schema for silver | `config/queries/destinations.obo.sql`, as the user |
| 4. FlowThrough options | Capture (CT, CDC, auto), where snapshots read, snapshot reader, transport, round, history, hot tier | form |
| 5. Estimate | Gateways, primaries, round time, freshness, hot-tier latency, DBU an hour | coefficients from a Unity Catalog table (`estimate_table`); hidden when none is set |
| 6. YAML | The config, checked against [flowthrough.schema.json](flowthrough.schema.json), copy or download, and the starter notebook | |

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
- The estimate is linear in tenants, from a few measured setups; it's a planning guide, not a quote.
