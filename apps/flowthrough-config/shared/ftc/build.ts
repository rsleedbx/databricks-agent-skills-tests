// Wizard state -> FlowThrough config, and the starter notebook that runs it.
import type { FlowthroughConfig } from './config';
import { toYaml } from './yaml';

export interface WizardState {
  sourceType: FlowthroughConfig['source']['type'];
  connection: string;
  database: string;
  schemas: string[];
  tables: string[] | '*';
  capture: FlowthroughConfig['source']['capture'];
  readFrom: FlowthroughConfig['source']['read_from'];
  snapshot: FlowthroughConfig['source']['snapshot'];
  route: FlowthroughConfig['transport']['route'];
  tablesPerGateway?: number;
  catalog: string;
  schema: string;
  history: boolean;
  roundMinutes: number;
  bulkMethod: FlowthroughConfig['tiers']['bulk']['method'];
  hotTables: string[];
  flowsPerPipeline: number;
  targetFreshness?: string;
  maxDbuPerHour?: number;
}

export function buildConfig(s: WizardState): FlowthroughConfig {
  return {
    flowthrough: 1,
    source: { type: s.sourceType, connection: s.connection, capture: s.capture, read_from: s.readFrom, snapshot: s.snapshot },
    tenants: { database: s.database, schemas: s.schemas, tables: s.tables },
    transport: {
      route: s.route,
      ...(s.route === 'gateway' && s.tablesPerGateway ? { tables_per_gateway: s.tablesPerGateway } : {}),
    },
    silver: { catalog: s.catalog, schema: s.schema, history: s.history, round_minutes: s.roundMinutes },
    tiers: {
      bulk: { method: s.bulkMethod },
      ...(s.hotTables.length > 0
        ? {
            hot: {
              method: 'auto_cdc' as const,
              tables: s.hotTables,
              flows_per_pipeline: s.flowsPerPipeline,
              ...(s.targetFreshness ? { target_freshness: s.targetFreshness } : {}),
            },
          }
        : {}),
    },
    ...(s.maxDbuPerHour ? { cost: { max_dbu_per_hour: s.maxDbuPerHour } } : {}),
  };
}

export function configYaml(c: FlowthroughConfig): string {
  return toYaml(c);
}

export const PACKAGE_ARCHIVE = 'https://github.com/rsleedbx/databricks-agent-skills-tests/archive/refs/heads/main.zip';

/** The two cells of the starter notebook: install the package, then plan() checks the source (read-only) and prints
 *  what a deploy would create. Deploy (apply) is internal for now. */
export function starterNotebook(yaml: string): string {
  return [
    `%pip install "${PACKAGE_ARCHIVE}#subdirectory=skills/lfc-log-silver/scripts"`,
    '',
    'from lfc_log_silver import flowthrough_plan',
    `p = flowthrough_plan.plan("""`,
    yaml.trimEnd(),
    `""", session=spark, check=True)`,
    'print(p.summary())',
    '',
  ].join('\n');
}
