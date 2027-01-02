// The FlowThrough config (YAML v1), in the shape of a Lakeflow pipeline's create request (Pipelines API
// POST /api/2.0/pipelines): name, catalog, schema, configuration, and ingestion_definition with connection_name,
// connector_type FLOWTHROUGH, source_type, table_configuration and objects (schema and table specs). FlowThrough's
// own settings are `flowthrough.*` keys: pipeline-wide ones in configuration (strings, as in every pipeline's
// configuration), per-table ones in table_configuration next to its existing fields (scd_type, trigger_interval,
// primary_keys, sequence_by, ...). n:1: several schema objects (one a tenant) share one destination schema.
// flowthrough.schema.json is generated from this schema (scripts/write-schema.ts); the rules JSON Schema can't hold
// (one destination, one source database, the same tables a tenant) are in configRules() here and in the Python
// accessor lfc_log_silver.flowthrough_config.
import { z } from 'zod';

export const SOURCE_TYPES = ['SQLSERVER', 'POSTGRESQL', 'MYSQL', 'ORACLE', 'DB2'] as const;
export const CAPTURES = ['ct', 'cdc', 'auto'] as const;
export const READ_FROM = ['primary', 'secondary'] as const;
export const SNAPSHOTS = ['qbc', 'flowthrough', 'gateway'] as const;
export const ROUTES = ['gateway', 'integrated_cdc', 'debezium_zerobus', 'crdb_changefeed'] as const;
export const BULK_METHODS = ['merge_round', 'merge_changed', 'view'] as const;
export const TABLE_METHODS = [...BULK_METHODS, 'auto_cdc'] as const;
export const MODES = ['auto_cdc', 'merge', 'hybrid'] as const;
export const SCD_TYPES = ['SCD_TYPE_1', 'SCD_TYPE_2'] as const;
export const ENGINES = ['cockroachdb'] as const;
export const CLASSIC_SLOTS = ['postgres', 'mysql', 'sqlserver', 'cockroachdb', 'oracle', 'db2'] as const;
export const DEBEZIUM_SNAPSHOTS = ['debezium', 'jdbc'] as const;

const name = z.string().min(1).max(255);
const count = z.string().regex(/^[1-9]\d*$/, 'a whole number above 0, as a string');
// The default cap on flows in one continuous pipeline: below 25, the "live + streaming tables in a continuous
// pipeline" scalability guideline (Databricks, Best Practices - Building ISV Integrations v2.6.1, p. 32).
export const MAX_FLOWS_PER_PIPELINE = 24;
const duration = z.string().regex(/^\d+[smh]$/, 'a duration such as 5s, 10m or 1h');
const identifier = z.string().regex(/^[A-Za-z_][A-Za-z0-9_]{0,127}$/);
const secretName = z.string().regex(/^[A-Za-z0-9_.-]{1,128}$/, 'a secret scope or key name (never the secret)');

/** Pipeline-wide FlowThrough settings: the pipeline's configuration map, every value a string. Keys outside
 *  flowthrough.* are kept (a pipeline's own configuration); a flowthrough.* key not listed here is an error. */
export const configurationShape = {
  'flowthrough.mode': z
    .enum(MODES)
    .optional()
    .describe(
      "Every table's method: auto_cdc, every table on AUTO CDC; merge, every table on the bulk method (MERGE rounds); " +
        'hybrid, a table every tenant has on AUTO CDC and the rest on the bulk method. A table object\'s own ' +
        'flowthrough.method or trigger_interval overrides it. Unset: the bulk method, AUTO CDC only for hot table objects.',
    ),
  'flowthrough.capture': z
    .enum(CAPTURES)
    .optional()
    .describe('ct: change tracking (SQL Server); cdc: change data capture; auto: CT for keyed tables, CDC for the rest. Default ct on SQLSERVER, cdc otherwise.'),
  'flowthrough.snapshot.read_from': z
    .enum(READ_FROM)
    .optional()
    .describe('Where snapshots read (default primary). secondary needs applicationIntent=ReadOnly on the connection and read-only routing; change capture always reads the primary.'),
  'flowthrough.snapshot.reader': z.enum(SNAPSHOTS).optional().describe('Which reader takes the first copy of each table (default qbc).'),
  'flowthrough.transport': z.enum(ROUTES).optional().describe("How changes leave the source (default gateway): gateway, a separate gateway with FlowThrough's own task; integrated_cdc, an integrated CDC pipeline whose validate-only updates run only its gateway; debezium_zerobus; crdb_changefeed."),
  'flowthrough.gateway.tables_per_gateway': count.optional().describe('Gateway and integrated_cdc routes: tables a gateway polls (default: the estimate coefficients, else the documented guidance).'),
  'flowthrough.round_minutes': count.optional().describe('Target minutes between bulk rounds (default 10).'),
  'flowthrough.tenant_column': identifier.optional().describe('n:1: the silver column naming the tenant a row came from (default _source).'),
  'flowthrough.hot.flows_per_pipeline': count
    .optional()
    .describe(
      'Hot tier: AUTO CDC flows in one continuous pipeline (default 10); more hot tables make more pipelines. ' +
        'Latency grows with the flows a pipeline (the estimate step shows it). Capped by flowthrough.hot.max_flows_per_pipeline.',
    ),
  'flowthrough.hot.max_flows_per_pipeline': count
    .optional()
    .describe(
      `Hot tier: the most AUTO CDC flows one continuous pipeline gets, whatever flows_per_pipeline asks (default ${MAX_FLOWS_PER_PIPELINE}): ` +
        'a hot table past it opens another pipeline. The default stays below 25, the continuous-pipeline scalability guideline ' +
        '(Best Practices - Building ISV Integrations v2.6.1, p. 32); above it, plan warns.',
    ),
  'flowthrough.max_dbu_per_hour': z
    .string()
    .regex(/^\d+(\.\d+)?$/)
    .optional()
    .describe('A ceiling: plan warns and apply refuses above this estimated DBU an hour.'),
  'flowthrough.source.engine': z.enum(ENGINES).optional().describe('The engine behind a POSTGRESQL source when it is not PostgreSQL (cockroachdb).'),
  'flowthrough.debezium.cluster': name.optional().describe('debezium_zerobus, test and debug only: the classic cluster (name or id) with the source database on its driver; Debezium Server runs there too. Needs flowthrough.debezium.slot; no host, port, user.'),
  'flowthrough.debezium.slot': z.enum(CLASSIC_SLOTS).optional().describe("debezium_zerobus: the lfc-source-classic slot on that cluster."),
  'flowthrough.debezium.server_cluster': name.optional().describe('debezium_zerobus: run Debezium Server on this running cluster (name or id). Default: serverless.'),
  'flowthrough.debezium.host': z.string().min(1).max(255).optional().describe('debezium_zerobus, outside source: the address of the source, reached over the network. Needs port, user and password_key. Default: the connection\'s.'),
  'flowthrough.debezium.port': z.string().regex(/^[0-9]{1,5}$/, 'a port number').optional().describe('debezium_zerobus, outside source: the source port (with host).'),
  'flowthrough.debezium.user': z.string().min(1).max(255).optional().describe('debezium_zerobus, outside source: the source login user (with host).'),
  'flowthrough.debezium.password_key': secretName.optional().describe("debezium_zerobus, outside source: the key in zerobus.secret_scope holding the source login's password."),
  'flowthrough.debezium.snapshot': z.enum(DEBEZIUM_SNAPSHOTS).optional().describe("debezium_zerobus: debezium (default): Debezium's initial snapshot; jdbc: spark.read.jdbc."),
  'flowthrough.debezium.source_catalog': z.string().regex(/^\/Volumes\//, 'a /Volumes/ path').optional().describe('debezium_zerobus: the source catalog file in a Volume (plan --check reads the tables from it); default: the catalog read on the cluster.'),
  'flowthrough.debezium.zerobus.client_id': name.optional().describe('debezium_zerobus: the application id of the service principal Zerobus signs in as.'),
  'flowthrough.debezium.zerobus.secret_scope': secretName.optional().describe("debezium_zerobus: the secret scope holding that principal's secret (key zb-client-secret) and the source login's password."),
} as const;

export const CONFIGURATION_KEYS = Object.keys(configurationShape);

export const tableConfiguration = z
  .object({
    scd_type: z.enum(SCD_TYPES).optional().describe('SCD_TYPE_2 keeps every version (history) as well as the latest; SCD_TYPE_1 (default) the latest only.'),
    primary_keys: z.array(name).min(1).optional().describe('The key when the source table has none.'),
    sequence_by: z.array(name).min(1).optional().describe('Columns that order a key\'s changes, when the change position is not enough.'),
    include_columns: z.array(name).min(1).optional(),
    exclude_columns: z.array(name).min(1).optional(),
    clustering_columns: z.array(name).min(1).optional(),
    trigger_interval: duration.optional().describe('A table object: makes the table hot (AUTO CDC, continuous) with this trigger interval.'),
    'flowthrough.method': z
      .enum(TABLE_METHODS)
      .optional()
      .describe('How silver keeps the table: merge_round (default), merge_changed, view; auto_cdc (the hot tier) on table objects.'),
    'flowthrough.target_freshness': duration.optional().describe('Hot tier: SDP target freshness (Beta) instead of a trigger interval.'),
    'flowthrough.gateway': identifier
      .optional()
      .describe("A schema object (a tenant): the flowthrough_gateways entry whose gateway reads it. Unset: the tenants are split over gateways on ingestion_definition's connection by tables_per_gateway."),
  })
  .strict();

export const WAREHOUSE_SIZES = ['2xs', 'xs', 's', 'm', 'l'] as const;
export const TEST_SOURCES = ['synth', 'connection'] as const;
export const TEST_CAPTURES = ['ct', 'cdc'] as const;
export const LADDER_VARIES = ['tenants'] as const;
const whole = z.number().int().positive();

/** A gateway of its own: its connection (an AG primary, a readable secondary, another server) and where its
 *  snapshots read. The tenants that name it (flowthrough.gateway) are its; plan() splits them by tables_per_gateway. */
export const gatewaySpec = z
  .object({
    name: identifier.describe('The gateway\'s name in this config (the gateway pipeline is named <base>_gw_<name>_<epoch>).'),
    connection_name: name.describe('Unity Catalog connection this gateway reads.'),
    snapshot_read_from: z.enum(READ_FROM).optional().describe('Where its snapshots read (default: configuration flowthrough.snapshot.read_from).'),
    tables_per_gateway: whole.optional().describe('Tables one gateway on this connection polls; more tenants make more gateways (default: the config-wide value).'),
  })
  .strict();

const warehouseChoice = z.union([
  z.object({ size: z.enum(WAREHOUSE_SIZES).describe('A serverless SQL warehouse of this size: found by name, made when missing (the runner says so first).') }).strict(),
  z.object({ id: name.describe('An existing SQL warehouse.') }).strict(),
]);

const gateText = z.string().min(1).max(2000);

/** Why a test runs (lfc-perf-method's gate): run refuses a test without it. */
export const testGate = z
  .object({
    prediction: gateText.describe('What the run should show, from the model, the docs and earlier runs.'),
    decision: gateText.describe('Which choice changes if the run shows something else.'),
    why_not_known: gateText.describe('Why the docs, the system tables and earlier runs can\'t settle it.'),
  })
  .strict();

/** N grown step by step on one warehouse: start, start x factor, ... up to target (lfc-perf-method). */
export const testLadder = z
  .object({
    start: whole.describe('The first step\'s value (tenants).'),
    target: whole.describe('The last step\'s value; the steps grow by factor up to it.'),
    factor: z.number().int().min(2).optional().describe('Each step\'s value over the one before (default 2).'),
    vary: z.enum(LADDER_VARIES).optional().describe('What the steps vary (default tenants); everything else stays.'),
    budget_s: whole.optional().describe('A round\'s budget in seconds (default flowthrough.round_minutes x 60): a step the fit predicts over it is recorded as predicted, not run.'),
    continue_on_superlinear: z.boolean().optional().describe('Keep climbing after a phase grows superlinearly (default false: the ladder stops there).'),
  })
  .strict();

/** A test of this config: why it runs (gate), where the source rows come from, the warehouse (or a sweep of them,
 *  run one after another) or a ladder of tenants, the rounds, and what happens after. Production plan() checks
 *  ignore it; it is validated. */
export const testSpec = z
  .object({
    gate: testGate.optional().describe('Why the test runs: the prediction, the decision it changes, why nothing else settles it. run refuses without it.'),
    source: z.enum(TEST_SOURCES).optional().describe('synth (default): generated tenants written as gateway change files; connection: the real source of ingestion_definition.'),
    synth: z
      .object({
        shape: name.describe('The synth shape: a TSV file (table, like, rows, row_bytes, pad, creates, snapshot_updates, recent_updates), a local path or a /Volumes/ path.'),
        model: identifier.optional().describe('The model whose tables the shape\'s like column names (default tpce).'),
        master: name.describe('The synth master schema (catalog.schema) the tenants are copied from.'),
        tenants: whole.optional().describe('Synthetic tenants (required without a ladder; a ladder gives them).'),
        capture: z.enum(TEST_CAPTURES).optional().describe('ct (default) or cdc change files.'),
        gateways: whole.optional().describe('Synthetic gateways the tenants are split over (default: by tables_per_gateway).'),
      })
      .strict()
      .optional(),
    warehouse: z.union([warehouseChoice, z.array(warehouseChoice).min(1)]).optional().describe('One warehouse, or a list: a sweep, one after another on the same data.'),
    ladder: testLadder.optional().describe('Tenants grown step by step on one warehouse, a growth table after each step.'),
    rounds: z.number().int().min(2).optional().describe('Rounds a warehouse: the first warms, the rest are measured (default 4).'),
    wait_s: whole.optional().describe('A connection run: seconds a change round may take to reach silver (default 900). On a customer source the round is the customer\'s LFC cycle, not FlowThrough\'s: set it to that cycle.'),
    snapshot_wait_s: whole.optional().describe('A connection run: seconds the snapshot may take to reach silver (default 1800).'),
    keep: z.boolean().optional().describe('Keep what the test made (default false: removed after the run, results kept).'),
    results: z.string().regex(/^\/Volumes\//, 'a /Volumes/ path').optional().describe('A /Volumes/ folder the per-round results are uploaded to (results-<time>.jsonl); they are always written locally too.'),
  })
  .strict();

const tableSelector = z.union([
  z.object({ exact_name: name }).strict(),
  z.object({ regex: name }).strict(),
]);

const schemaSpec = z
  .object({
    source_catalog: name.describe('The source database.'),
    source_schema: name.describe('One tenant: its schema.'),
    destination_catalog: name.optional().describe('Default: the pipeline catalog.'),
    destination_schema: name.optional().describe('Default: the pipeline schema. Every tenant shares one (n:1).'),
    include_tables: z.array(tableSelector).min(1).optional().describe('Tables to take (default every table).'),
    exclude_tables: z.array(tableSelector).min(1).optional(),
    table_configuration: tableConfiguration.optional(),
  })
  .strict();

const tableSpec = z
  .object({
    source_catalog: name,
    source_schema: name,
    source_table: name,
    destination_catalog: name.optional(),
    destination_schema: name.optional(),
    destination_table: name.optional().describe('n:1: the same as source_table (one silver table a source table name).'),
    table_configuration: tableConfiguration.optional(),
  })
  .strict();

export const flowthroughConfig = z
  .object({
    name: name.describe("The FlowThrough setup's name."),
    catalog: name.describe('Default destination catalog.'),
    schema: name.describe('Default destination schema (the silver schema).'),
    continuous: z.boolean().optional(),
    serverless: z.boolean().optional(),
    development: z.boolean().optional(),
    channel: z.string().optional(),
    tags: z.record(z.string(), z.string()).optional(),
    budget_policy_id: z.string().optional(),
    flowthrough_gateways: z.array(gatewaySpec).min(1).optional().describe('Gateways of their own, each on its connection; a schema object names one with flowthrough.gateway.'),
    flowthrough_test: testSpec.optional(),
    configuration: z.object(configurationShape).catchall(z.string()).optional(),
    ingestion_definition: z
      .object({
        connection_name: name.describe('Unity Catalog connection to the source. A debezium_zerobus source on a classic cluster has none: the name only names the deployment.'),
        connector_type: z.literal('FLOWTHROUGH').describe('Required: marks a FlowThrough config (the managed connector types are CDC and QUERY_BASED).'),
        source_type: z.enum(SOURCE_TYPES).optional().describe("Default: the connection's type (plan with check reads it; the two must agree)."),
        table_configuration: tableConfiguration.optional().describe('Defaults for every object.'),
        objects: z
          .array(z.union([z.object({ schema: schemaSpec }).strict(), z.object({ table: tableSpec }).strict()]))
          .min(1),
      })
      .strict(),
  })
  .strict();

export type FlowthroughConfig = z.infer<typeof flowthroughConfig>;
export type TableConfiguration = z.infer<typeof tableConfiguration>;
export type SchemaObject = z.infer<typeof schemaSpec>;
export type TableObject = z.infer<typeof tableSpec>;
export type GatewaySpec = z.infer<typeof gatewaySpec>;
export type TestSpec = z.infer<typeof testSpec>;

/** The rules a JSON Schema can't hold; the same as lfc_log_silver.flowthrough_config.rules(). */
export function configRules(c: FlowthroughConfig): string[] {
  const out: string[] = [];
  for (const k of Object.keys(c.configuration ?? {})) {
    if (k.startsWith('flowthrough.') && !CONFIGURATION_KEYS.includes(k)) out.push(`configuration.${k}: unknown FlowThrough setting`);
  }
  const objs = c.ingestion_definition.objects;
  const schemas = objs.flatMap((o, i) => ('schema' in o ? [{ i, s: o.schema }] : []));
  if (schemas.length === 0) out.push('ingestion_definition.objects: at least one schema object (a tenant)');
  const dest = (cat?: string, sch?: string) => `${cat ?? c.catalog}.${sch ?? c.schema}`;
  const dests = new Set(schemas.map(({ s }) => dest(s.destination_catalog, s.destination_schema)));
  if (dests.size > 1) out.push(`ingestion_definition.objects: every tenant goes to one destination schema (n:1); got ${[...dests].join(', ')}`);
  const names = schemas.map(({ s }) => s.source_schema);
  const dup = [...new Set(names.filter((n, i) => names.indexOf(n) !== i))].sort();
  if (dup.length) out.push(`ingestion_definition.objects: a tenant has one schema object; more than one for ${dup.join(', ')}`);
  const dbs = new Set(schemas.map(({ s }) => s.source_catalog));
  if (dbs.size > 1) out.push(`ingestion_definition.objects: one source_catalog a config; got ${[...dbs].join(', ')}`);
  const sel = (s: SchemaObject) => JSON.stringify([s.include_tables ?? null, s.exclude_tables ?? null]);
  if (new Set(schemas.map(({ s }) => sel(s))).size > 1) out.push('ingestion_definition.objects: every tenant takes the same tables (include_tables and exclude_tables)');
  const scd = (s: SchemaObject) => s.table_configuration?.scd_type ?? c.ingestion_definition.table_configuration?.scd_type ?? 'SCD_TYPE_1';
  if (new Set(schemas.map(({ s }) => scd(s))).size > 1) out.push('ingestion_definition.objects: every tenant has the same scd_type (they share silver tables)');
  const meth = (s: SchemaObject) => s.table_configuration?.['flowthrough.method'] ?? c.ingestion_definition.table_configuration?.['flowthrough.method'] ?? 'merge_round';
  for (const { i, s } of schemas) {
    if (meth(s) === 'auto_cdc') out.push(`ingestion_definition.objects.${i}.schema.table_configuration.flowthrough.method: auto_cdc is for table objects (the hot tier)`);
  }
  if (new Set(schemas.map(({ s }) => meth(s))).size > 1) out.push('ingestion_definition.objects: every tenant has the same flowthrough.method');
  if (c.ingestion_definition.table_configuration?.['flowthrough.method'] === 'auto_cdc') out.push('ingestion_definition.table_configuration.flowthrough.method: auto_cdc is for table objects (the hot tier)');
  const tenantDest = dests.size === 1 ? [...dests][0] : undefined;
  objs.forEach((o, i) => {
    if (!('table' in o)) return;
    const t = o.table;
    if (t.destination_table !== undefined && t.destination_table !== t.source_table) out.push(`ingestion_definition.objects.${i}.table.destination_table: n:1 keeps the source table's name`);
    if (tenantDest && dest(t.destination_catalog, t.destination_schema) !== tenantDest) out.push(`ingestion_definition.objects.${i}.table: its destination is not the tenants' ${tenantDest}`);
    if (!schemas.some(({ s }) => s.source_catalog === t.source_catalog && s.source_schema === t.source_schema)) out.push(`ingestion_definition.objects.${i}.table: ${t.source_catalog}.${t.source_schema} is not a tenant (no schema object)`);
  });
  out.push(...gatewayRules(c), ...testRules(c));
  const engine = c.configuration?.['flowthrough.source.engine'];
  if (engine && (c.ingestion_definition.source_type ?? 'POSTGRESQL') !== 'POSTGRESQL') out.push('configuration.flowthrough.source.engine: cockroachdb goes with source_type POSTGRESQL');
  return out;
}

const STAGED_ROUTES: readonly string[] = ['gateway', 'integrated_cdc'];

/** flowthrough_gateways and flowthrough.gateway: names once, every named gateway known, the key only on schema
 *  objects, and only on a route a gateway stages (lfc_log_silver.flowthrough_config.gateway_rules). */
export function gatewayRules(c: FlowthroughConfig): string[] {
  const out: string[] = [];
  const gws = c.flowthrough_gateways ?? [];
  const names = gws.map((g) => g.name);
  const dup = [...new Set(names.filter((n, i) => names.indexOf(n) !== i))].sort();
  if (dup.length) out.push(`flowthrough_gateways: a gateway name once; more than one ${dup.join(', ')}`);
  if (c.ingestion_definition.table_configuration?.['flowthrough.gateway'] !== undefined)
    out.push('ingestion_definition.table_configuration.flowthrough.gateway: set it on schema objects (a tenant each)');
  const named = c.ingestion_definition.objects.some((o) => 'schema' in o && o.schema.table_configuration?.['flowthrough.gateway'] !== undefined);
  c.ingestion_definition.objects.forEach((o, i) => {
    if ('table' in o && o.table.table_configuration?.['flowthrough.gateway'] !== undefined)
      out.push(`ingestion_definition.objects.${i}.table.table_configuration.flowthrough.gateway: set it on the tenant's schema object`);
    if (!('schema' in o)) return;
    const g = o.schema.table_configuration?.['flowthrough.gateway'];
    if (g !== undefined && !names.includes(g))
      out.push(`ingestion_definition.objects.${i}.schema.table_configuration.flowthrough.gateway: ${g} is not in flowthrough_gateways`);
  });
  const route = c.configuration?.['flowthrough.transport'] ?? 'gateway';
  if ((gws.length || named) && !STAGED_ROUTES.includes(route))
    out.push(`flowthrough_gateways: gateways of their own need transport gateway or integrated_cdc (got ${route})`);
  return out;
}

/** flowthrough_test: source and synth agree, the tenants given once (synth.tenants or the ladder), and a ladder
 *  varies one thing on one warehouse with a steady round to fit (lfc_log_silver.flowthrough_config.test_rules). */
export function testRules(c: FlowthroughConfig): string[] {
  const out: string[] = [];
  const t = c.flowthrough_test;
  if (!t) return out;
  const synth = (t.source ?? 'synth') === 'synth';
  if (synth && !t.synth) out.push('flowthrough_test.synth: required for source synth');
  if (!synth && t.synth) out.push('flowthrough_test.synth: only for source synth');
  const l = t.ladder;
  if (t.synth && !l && t.synth.tenants === undefined) out.push('flowthrough_test.synth.tenants: required without a ladder');
  if (t.synth && l && t.synth.tenants !== undefined) out.push('flowthrough_test.synth.tenants: the ladder gives the tenants; leave it out');
  if (!l) return out;
  if (l.target < l.start) out.push(`flowthrough_test.ladder.target: at least start (${l.start})`);
  if (!synth) out.push('flowthrough_test.ladder: tenants vary only for source synth');
  const whs = Array.isArray(t.warehouse) ? t.warehouse.length : 1;
  if (whs > 1) out.push(`flowthrough_test.ladder: one variable a sweep; a ladder over tenants runs on one warehouse (got ${whs})`);
  if ((t.rounds ?? 4) < 3) out.push('flowthrough_test.rounds: a ladder needs 3 or more (the first measured round warms, later ones are fit)');
  return out;
}

/** The config read flat: the one place (with configRules) that knows where each setting sits in the v1 shape.
 *  Defaults are filled in; call it on a config configErrors() passed. */
export interface ConfigView {
  name: string;
  connection: string;
  sourceType?: (typeof SOURCE_TYPES)[number]; // undefined: the connection's type
  engine?: (typeof ENGINES)[number];
  database: string;
  tenants: string[];
  tables: string[] | '*';
  catalog: string; // the silver (destination) schema's catalog
  schema: string;
  history: boolean;
  capture: (typeof CAPTURES)[number];
  readFrom: (typeof READ_FROM)[number];
  snapshot: (typeof SNAPSHOTS)[number];
  route: (typeof ROUTES)[number];
  tablesPerGateway?: number;
  roundMinutes: number;
  bulkMethod: (typeof BULK_METHODS)[number];
  tenantColumn: string;
  hotTables: string[];
  mode?: (typeof MODES)[number]; // flowthrough.mode; undefined: no mode
  tableMethods: Record<string, (typeof BULK_METHODS)[number]>; // a table object's own bulk method, by table name (first kept)
  hotTriggerInterval?: string;
  targetFreshness?: string;
  flowsPerPipeline: number;
  maxDbuPerHour?: number;
  gateways: GatewaySpec[]; // flowthrough_gateways ([]: none)
  tenantGateway: Record<string, string>; // tenant -> its schema object's flowthrough.gateway
  test?: TestSpec; // flowthrough_test
}

/** A table object in the hot tier: flowthrough.method auto_cdc, or a trigger interval / target freshness and no
 *  method (lfc_log_silver.flowthrough_config._is_hot). */
export function isHot(t: TableObject): boolean {
  const own = t.table_configuration ?? {};
  if (own['flowthrough.method'] !== undefined) return own['flowthrough.method'] === 'auto_cdc';
  return own.trigger_interval !== undefined || own['flowthrough.target_freshness'] !== undefined;
}

const num = (v: string | undefined) => (v === undefined ? undefined : Number(v));

export function configView(c: FlowthroughConfig): ConfigView {
  const conf = c.configuration ?? {};
  const def = c.ingestion_definition.table_configuration ?? {};
  const schemas = c.ingestion_definition.objects.flatMap((o) => ('schema' in o ? [o.schema] : []));
  const tables = c.ingestion_definition.objects.flatMap((o) => ('table' in o ? [o.table] : []));
  const first = schemas[0];
  const hot = tables.filter((t) => isHot(t));
  const firstHot = hot[0]?.table_configuration ?? {};
  const include = first?.include_tables;
  return {
    name: c.name,
    connection: c.ingestion_definition.connection_name,
    sourceType: c.ingestion_definition.source_type,
    engine: conf['flowthrough.source.engine'],
    database: first?.source_catalog ?? '',
    tenants: schemas.map((s) => s.source_schema),
    tables: include && include.every((t) => 'exact_name' in t) ? include.map((t) => ('exact_name' in t ? t.exact_name : '')) : '*',
    catalog: first?.destination_catalog ?? c.catalog,
    schema: first?.destination_schema ?? c.schema,
    history: (first?.table_configuration?.scd_type ?? def.scd_type) === 'SCD_TYPE_2',
    capture:
      conf['flowthrough.capture'] ??
      ((c.ingestion_definition.source_type ?? (conf['flowthrough.source.engine'] ? 'POSTGRESQL' : 'SQLSERVER')) === 'SQLSERVER'
        ? 'ct'
        : 'cdc'),
    readFrom: conf['flowthrough.snapshot.read_from'] ?? 'primary',
    snapshot: conf['flowthrough.snapshot.reader'] ?? 'qbc',
    route: conf['flowthrough.transport'] ?? 'gateway',
    tablesPerGateway: num(conf['flowthrough.gateway.tables_per_gateway']),
    roundMinutes: num(conf['flowthrough.round_minutes']) ?? 10,
    bulkMethod: ((first?.table_configuration?.['flowthrough.method'] ?? def['flowthrough.method'] ?? 'merge_round') as (typeof BULK_METHODS)[number]),
    tenantColumn: conf['flowthrough.tenant_column'] ?? '_source',
    hotTables: [...new Set(hot.map((t) => t.source_table))],
    mode: conf['flowthrough.mode'],
    tableMethods: tables.reduce<Record<string, (typeof BULK_METHODS)[number]>>((acc, t) => {
      const m = t.table_configuration?.['flowthrough.method'];
      if (!isHot(t) && m !== undefined && m !== 'auto_cdc' && !(t.source_table in acc)) acc[t.source_table] = m;
      return acc;
    }, {}),
    hotTriggerInterval: firstHot.trigger_interval,
    targetFreshness: firstHot['flowthrough.target_freshness'],
    flowsPerPipeline: Math.min(
      num(conf['flowthrough.hot.flows_per_pipeline']) ?? 10,
      num(conf['flowthrough.hot.max_flows_per_pipeline']) ?? MAX_FLOWS_PER_PIPELINE,
    ),
    maxDbuPerHour: num(conf['flowthrough.max_dbu_per_hour']),
    gateways: c.flowthrough_gateways ?? [],
    tenantGateway: Object.fromEntries(
      schemas.flatMap((s) => (s.table_configuration?.['flowthrough.gateway'] ? [[s.source_schema, s.table_configuration['flowthrough.gateway']]] : [])),
    ),
    test: c.flowthrough_test,
  };
}

export const CONNECTOR_TYPE_HINT =
  'add ingestion_definition.connector_type: FLOWTHROUGH (it marks a FlowThrough config; the managed connector types are CDC and QUERY_BASED)';

/** Error messages for a config, each with its path; empty when the config is valid. */
export function configErrors(value: unknown): string[] {
  const parsed = flowthroughConfig.safeParse(value);
  if (!parsed.success) {
    return parsed.error.issues.map((i) => {
      const path = i.path.join('.') || '(root)';
      return `${path}: ${path === 'ingestion_definition.connector_type' ? CONNECTOR_TYPE_HINT : i.message}`;
    });
  }
  return configRules(parsed.data);
}

/** The JSON Schema committed as flowthrough.schema.json. */
export function configJsonSchema(): Record<string, unknown> {
  return {
    $id: 'flowthrough.schema.json',
    title: 'FlowThrough config v1 (a Lakeflow pipeline create request, connector_type FLOWTHROUGH)',
    ...z.toJSONSchema(flowthroughConfig),
  };
}
