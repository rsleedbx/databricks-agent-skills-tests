// Wizard state -> FlowThrough config (v1: a Lakeflow pipeline create request, connector_type FLOWTHROUGH), and the
// starter notebook that runs it. Tenants are schema objects into one destination schema (n:1); a hot table is one
// table object a tenant with trigger_interval (or flowthrough.target_freshness) and flowthrough.method auto_cdc.
import type { BULK_METHODS, CAPTURES, FlowthroughConfig, GatewaySpec, MODES, READ_FROM, ROUTES, SNAPSHOTS, SOURCE_TYPES, TABLE_METHODS, TestSpec } from './config';
import { toYaml } from './yaml';

/** The hot tier's trigger interval when the wizard sets no target freshness. */
export const HOT_TRIGGER_INTERVAL = '5s';

/** The wizard's source choices: an ingestion source_type, or the engine behind one (cockroachdb: POSTGRESQL with
 *  configuration flowthrough.source.engine). */
export const WIZARD_SOURCES = ['sqlserver', 'postgresql', 'mysql', 'oracle', 'db2', 'cockroachdb'] as const;
export type WizardSource = (typeof WIZARD_SOURCES)[number];

export function sourceTypeOfWizard(w: WizardSource): (typeof SOURCE_TYPES)[number] {
  return w === 'cockroachdb' ? 'POSTGRESQL' : (w.toUpperCase() as (typeof SOURCE_TYPES)[number]);
}

export interface WizardState {
  name?: string; // default flowthrough-<schema>
  sourceTypeFromConnection?: boolean; // an opened config left source_type out: keep it out
  hotTriggerInterval?: string; // default HOT_TRIGGER_INTERVAL
  sourceType: WizardSource;
  connection: string;
  database: string;
  schemas: string[];
  tables: string[] | '*';
  capture: (typeof CAPTURES)[number];
  readFrom: (typeof READ_FROM)[number];
  snapshot: (typeof SNAPSHOTS)[number];
  route: (typeof ROUTES)[number];
  tablesPerGateway?: number;
  catalog: string;
  schema: string;
  history: boolean;
  roundMinutes: number;
  bulkMethod: (typeof BULK_METHODS)[number];
  hotTables: string[]; // overrides: these tables on AUTO CDC whatever the mode
  mode?: (typeof MODES)[number]; // flowthrough.mode; undefined: no mode (the bulk method, AUTO CDC only for hotTables)
  tableMethods?: Record<string, (typeof BULK_METHODS)[number]>; // overrides: a table's own bulk method
  tableTenants?: Record<string, number>; // the Tables step's count: how many tenants have each table (not in the config)
  flowsPerPipeline: number;
  targetFreshness?: string;
  maxDbuPerHour?: number;
  gateways?: GatewaySpec[]; // flowthrough_gateways: gateways of their own, each on its connection
  tenantGateway?: Record<string, string>; // tenant -> a gateway's name (unset: the config's connection)
  test?: TestSpec; // flowthrough_test: how to test this config (production ignores it)
}

/** Gateways of their own only on a staged route (the rules refuse them elsewhere). */
export function stagedGateways(s: WizardState): GatewaySpec[] {
  return s.route === 'gateway' || s.route === 'integrated_cdc' ? (s.gateways ?? []) : [];
}

type Objects = FlowthroughConfig['ingestion_definition']['objects'];

export interface DerivedMethod {
  table: string;
  method: (typeof TABLE_METHODS)[number];
  why: 'override' | `mode ${(typeof MODES)[number]}` | 'default';
}

/** Each picked table's method, the first rule that applies (lfc_log_silver.flowthrough_plan.table_methods): an override
 *  (hotTables, tableMethods); the mode's rule (hybrid: AUTO CDC for a table every tenant has, by the Tables step's
 *  count, else the bulk method); without a mode, the bulk method. A table with no count counts as in every tenant. */
export function derivedMethods(s: WizardState): DerivedMethod[] {
  const tables = s.tables === '*' ? [] : s.tables;
  const hot = new Set(s.hotTables);
  return tables.map((table) => {
    if (hot.has(table)) return { table, method: 'auto_cdc', why: 'override' };
    const own = s.tableMethods?.[table];
    if (own) return { table, method: own, why: 'override' };
    if (s.mode === 'auto_cdc') return { table, method: 'auto_cdc', why: 'mode auto_cdc' };
    if (s.mode === 'hybrid') {
      const n = s.tableTenants?.[table] ?? s.schemas.length;
      return { table, method: n >= s.schemas.length ? 'auto_cdc' : s.bulkMethod, why: 'mode hybrid' };
    }
    return { table, method: s.bulkMethod, why: s.mode === 'merge' ? 'mode merge' : 'default' };
  });
}

export const FROM_MODE = 'from mode';
export const OVERRIDES = [FROM_MODE, 'auto_cdc', 'merge_round', 'merge_changed', 'view'] as const satisfies readonly (typeof FROM_MODE | (typeof TABLE_METHODS)[number])[];
export type Override = (typeof OVERRIDES)[number];

/** A table's method override as state: auto_cdc in hotTables, a bulk method in tableMethods, 'from mode' in neither. */
export function withOverride(state: WizardState, table: string, o: Override): Partial<WizardState> {
  const hotTables = state.hotTables.filter((h) => h !== table);
  const tableMethods = Object.fromEntries(Object.entries(state.tableMethods ?? {}).filter(([t]) => t !== table));
  if (o === 'auto_cdc') hotTables.push(table);
  else if (o !== FROM_MODE) tableMethods[table] = o;
  return { hotTables, tableMethods: Object.keys(tableMethods).length ? tableMethods : undefined };
}

export function overrideOf(state: WizardState, table: string): Override {
  if (state.hotTables.includes(table)) return 'auto_cdc';
  return state.tableMethods?.[table] ?? FROM_MODE;
}

/** The hot tier's table names: the overrides, then every table the mode put on AUTO CDC ('*': the overrides only). */
export function hotOf(s: WizardState): string[] {
  const derived = derivedMethods(s).filter((m) => m.method === 'auto_cdc' && !s.hotTables.includes(m.table));
  return [...s.hotTables, ...derived.map((m) => m.table)];
}

export function buildConfig(s: WizardState): FlowthroughConfig {
  const configuration: Record<string, string> = {
    ...(s.sourceType === 'cockroachdb' ? { 'flowthrough.source.engine': 'cockroachdb' } : {}),
    'flowthrough.capture': s.capture,
    'flowthrough.snapshot.read_from': s.readFrom,
    'flowthrough.snapshot.reader': s.snapshot,
    'flowthrough.transport': s.route,
    ...((s.route === 'gateway' || s.route === 'integrated_cdc') && s.tablesPerGateway ? { 'flowthrough.gateway.tables_per_gateway': String(Math.round(s.tablesPerGateway)) } : {}),
    'flowthrough.round_minutes': String(Math.round(s.roundMinutes)),
    ...(s.mode ? { 'flowthrough.mode': s.mode } : {}),
    ...(hotOf(s).length > 0 ? { 'flowthrough.hot.flows_per_pipeline': String(Math.round(s.flowsPerPipeline)) } : {}),
    ...(s.maxDbuPerHour ? { 'flowthrough.max_dbu_per_hour': String(s.maxDbuPerHour) } : {}),
  };
  const dest = { destination_catalog: s.catalog, destination_schema: s.schema };
  const include = s.tables === '*' ? {} : { include_tables: s.tables.map((t) => ({ exact_name: t })) };
  const gateways = stagedGateways(s);
  const known = new Set(gateways.map((g) => g.name));
  const gatewayOf = (sch: string) => {
    const g = s.tenantGateway?.[sch];
    return g && known.has(g) ? { table_configuration: { 'flowthrough.gateway': g } } : {};
  };
  const objects: Objects = s.schemas.map((sch) => ({
    schema: { source_catalog: s.database, source_schema: sch, ...dest, ...include, ...gatewayOf(sch) },
  }));
  const hot = s.targetFreshness
    ? { 'flowthrough.target_freshness': s.targetFreshness, 'flowthrough.method': 'auto_cdc' as const }
    : { trigger_interval: s.hotTriggerInterval ?? HOT_TRIGGER_INTERVAL, 'flowthrough.method': 'auto_cdc' as const };
  for (const t of s.hotTables) {
    for (const sch of s.schemas) {
      objects.push({
        table: { source_catalog: s.database, source_schema: sch, source_table: t, ...dest, destination_table: t, table_configuration: { ...hot } },
      });
    }
  }
  for (const [t, m] of Object.entries(s.tableMethods ?? {})) {
    if (s.hotTables.includes(t)) continue; // a hot override wins
    for (const sch of s.schemas) {
      objects.push({
        table: { source_catalog: s.database, source_schema: sch, source_table: t, ...dest, destination_table: t, table_configuration: { 'flowthrough.method': m } },
      });
    }
  }
  return {
    name: s.name ?? `flowthrough-${s.schema}`,
    catalog: s.catalog,
    schema: s.schema,
    continuous: false,
    ...(gateways.length ? { flowthrough_gateways: gateways } : {}),
    ...(s.test ? { flowthrough_test: s.test } : {}),
    configuration,
    ingestion_definition: {
      connection_name: s.connection,
      connector_type: 'FLOWTHROUGH',
      ...(s.sourceTypeFromConnection ? {} : { source_type: sourceTypeOfWizard(s.sourceType) }),
      table_configuration: { scd_type: s.history ? 'SCD_TYPE_2' : 'SCD_TYPE_1', 'flowthrough.method': s.bulkMethod },
      objects,
    },
  };
}

export function configYaml(c: FlowthroughConfig): string {
  return toYaml(c);
}

/** The one notebook every FlowThrough run uses: it reads /Volumes/<catalog>/<schema>/flowthrough/flowthrough.yaml, so
 *  only its catalog and schema parameters change from run to run. */
export const RUN_NOTEBOOK_URL =
  'https://github.com/rsleedbx/databricks-agent-skills-tests/blob/main/skills/lfc-log-silver/notebooks/flowthrough_run.py';
