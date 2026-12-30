// Wizard state -> FlowThrough config (v1: a Lakeflow pipeline create request, connector_type FLOWTHROUGH), and the
// starter notebook that runs it. Tenants are schema objects into one destination schema (n:1); a hot table is one
// table object a tenant with trigger_interval (or flowthrough.target_freshness) and flowthrough.method auto_cdc.
import type { BULK_METHODS, CAPTURES, FlowthroughConfig, READ_FROM, ROUTES, SNAPSHOTS, SOURCE_TYPES } from './config';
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
  hotTables: string[];
  flowsPerPipeline: number;
  targetFreshness?: string;
  maxDbuPerHour?: number;
}

type Objects = FlowthroughConfig['ingestion_definition']['objects'];

export function buildConfig(s: WizardState): FlowthroughConfig {
  const configuration: Record<string, string> = {
    ...(s.sourceType === 'cockroachdb' ? { 'flowthrough.source.engine': 'cockroachdb' } : {}),
    'flowthrough.capture': s.capture,
    'flowthrough.snapshot.read_from': s.readFrom,
    'flowthrough.snapshot.reader': s.snapshot,
    'flowthrough.transport': s.route,
    ...((s.route === 'gateway' || s.route === 'integrated_cdc') && s.tablesPerGateway ? { 'flowthrough.gateway.tables_per_gateway': String(Math.round(s.tablesPerGateway)) } : {}),
    'flowthrough.round_minutes': String(Math.round(s.roundMinutes)),
    ...(s.hotTables.length > 0 ? { 'flowthrough.hot.flows_per_pipeline': String(Math.round(s.flowsPerPipeline)) } : {}),
    ...(s.maxDbuPerHour ? { 'flowthrough.max_dbu_per_hour': String(s.maxDbuPerHour) } : {}),
  };
  const dest = { destination_catalog: s.catalog, destination_schema: s.schema };
  const include = s.tables === '*' ? {} : { include_tables: s.tables.map((t) => ({ exact_name: t })) };
  const objects: Objects = s.schemas.map((sch) => ({ schema: { source_catalog: s.database, source_schema: sch, ...dest, ...include } }));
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
  return {
    name: s.name ?? `flowthrough-${s.schema}`,
    catalog: s.catalog,
    schema: s.schema,
    continuous: false,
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
