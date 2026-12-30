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
  'flowthrough.debezium.cluster': name.optional().describe('debezium_zerobus: the classic cluster (name or id) with the source database on its driver and Debezium Server. With the other required flowthrough.debezium.* keys, the source is read there as localhost (no UC connection).'),
  'flowthrough.debezium.slot': z.enum(CLASSIC_SLOTS).optional().describe("debezium_zerobus: the lfc-source-classic slot on that cluster."),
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
  const engine = c.configuration?.['flowthrough.source.engine'];
  if (engine && (c.ingestion_definition.source_type ?? 'POSTGRESQL') !== 'POSTGRESQL') out.push('configuration.flowthrough.source.engine: cockroachdb goes with source_type POSTGRESQL');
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
  hotTriggerInterval?: string;
  targetFreshness?: string;
  flowsPerPipeline: number;
  maxDbuPerHour?: number;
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
    hotTriggerInterval: firstHot.trigger_interval,
    targetFreshness: firstHot['flowthrough.target_freshness'],
    flowsPerPipeline: Math.min(
      num(conf['flowthrough.hot.flows_per_pipeline']) ?? 10,
      num(conf['flowthrough.hot.max_flows_per_pipeline']) ?? MAX_FLOWS_PER_PIPELINE,
    ),
    maxDbuPerHour: num(conf['flowthrough.max_dbu_per_hour']),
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
