// The FlowThrough config (YAML v0): one file that drives a FlowThrough setup. flowthrough.schema.json is generated
// from this schema (scripts/write-schema.ts) so the app and a later flowthrough.plan() validate the same shape.
import { z } from 'zod';

export const SOURCE_TYPES = ['sqlserver', 'postgresql', 'mysql', 'oracle', 'db2', 'cockroachdb'] as const;
export const CAPTURES = ['ct', 'cdc', 'auto'] as const;
export const READ_FROM = ['primary', 'secondary'] as const;
export const SNAPSHOTS = ['qbc', 'flowthrough', 'gateway'] as const;
export const ROUTES = ['gateway', 'debezium_zerobus', 'crdb_changefeed'] as const;
export const BULK_METHODS = ['merge_round', 'merge_changed', 'view'] as const;

const name = z.string().min(1).max(255);

export const flowthroughConfig = z
  .object({
    flowthrough: z.literal(1).describe('Config format version.'),
    source: z
      .object({
        type: z.enum(SOURCE_TYPES).describe('Source database engine.'),
        connection: name.describe('Unity Catalog connection to the source. A debezium_zerobus source on a classic cluster has none: the name only names the deployment.'),
        capture: z
          .enum(CAPTURES)
          .describe('ct: change tracking; cdc: change data capture; auto: CT for tables with a primary key, CDC for the rest.'),
        read_from: z
          .enum(READ_FROM)
          .describe('Where snapshots read: secondary needs ApplicationIntent=ReadOnly on the connection and read-only routing. Change tracking always reads the primary.'),
        snapshot: z.enum(SNAPSHOTS).describe('Which reader takes the first copy of each table.'),
      })
      .strict(),
    tenants: z
      .object({
        database: name.describe('Source database that holds the tenants.'),
        schemas: z.array(name).min(1).describe('One schema per tenant.'),
        tables: z.union([z.literal('*'), z.array(name).min(1)]).describe('Tables every tenant has, or * for all.'),
      })
      .strict(),
    transport: z
      .object({
        route: z.enum(ROUTES).describe('How changes leave the source.'),
        tables_per_gateway: z.number().int().positive().optional().describe('Gateway route: tables a gateway polls.'),
      })
      .strict(),
    silver: z
      .object({
        catalog: name,
        schema: name,
        history: z.boolean().describe('Keep every version of each row as well as the latest.'),
        round_minutes: z.number().int().min(1).max(1440).describe('Target time between bulk rounds.'),
      })
      .strict(),
    tiers: z
      .object({
        bulk: z.object({ method: z.enum(BULK_METHODS) }).strict(),
        hot: z
          .object({
            method: z.literal('auto_cdc'),
            tables: z.array(name).min(1).describe('Source table names (every tenant) that need low latency.'),
            flows_per_pipeline: z.number().int().min(1).max(1000).describe('AUTO CDC flows in one continuous pipeline.'),
            target_freshness: z.string().regex(/^\d+[smh]$/).optional().describe('SDP target freshness (Beta), for example 5s.'),
          })
          .strict()
          .optional(),
      })
      .strict(),
    cost: z
      .object({ max_dbu_per_hour: z.number().positive().optional() })
      .strict()
      .optional(),
    configuration: z
      .record(z.string().regex(/^flowthrough\.[a-z0-9_.]+$/), z.string())
      .optional()
      .describe('Pipeline-wide settings as string keys and values, like a Lakeflow pipeline configuration, for example flowthrough.debezium.cluster. Secrets are named by scope and key, never given.'),
  })
  .strict();

export type FlowthroughConfig = z.infer<typeof flowthroughConfig>;

/** Error messages for a config, each with its path; empty when the config is valid. */
export function configErrors(value: unknown): string[] {
  const parsed = flowthroughConfig.safeParse(value);
  if (parsed.success) return [];
  return parsed.error.issues.map((i) => `${i.path.join('.') || '(root)'}: ${i.message}`);
}

/** The JSON Schema committed as flowthrough.schema.json. */
export function configJsonSchema(): Record<string, unknown> {
  return {
    $id: 'flowthrough.schema.json',
    title: 'FlowThrough config v0',
    ...z.toJSONSchema(flowthroughConfig),
  };
}
