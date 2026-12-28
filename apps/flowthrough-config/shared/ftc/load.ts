// A saved FlowThrough config back into the wizard: every field the wizard has is filled, and anything that doesn't
// come back the same when the wizard rebuilds the config is returned, so the app shows it instead of dropping it.
import { buildConfig } from './build';
import type { WizardState } from './build';
import type { FlowthroughConfig } from './config';
import { toYaml } from './yaml';
import type { Value } from './yaml';

export function stateFromConfig(c: FlowthroughConfig, base: WizardState): WizardState {
  return {
    ...base,
    sourceType: c.source.type,
    connection: c.source.connection,
    capture: c.source.capture,
    readFrom: c.source.read_from,
    snapshot: c.source.snapshot,
    database: c.tenants.database,
    schemas: [...c.tenants.schemas],
    tables: c.tenants.tables === '*' ? '*' : [...c.tenants.tables],
    route: c.transport.route,
    tablesPerGateway: c.transport.tables_per_gateway,
    catalog: c.silver.catalog,
    schema: c.silver.schema,
    history: c.silver.history,
    roundMinutes: c.silver.round_minutes,
    bulkMethod: c.tiers.bulk.method,
    hotTables: c.tiers.hot ? [...c.tiers.hot.tables] : [],
    flowsPerPipeline: c.tiers.hot?.flows_per_pipeline ?? base.flowsPerPipeline,
    targetFreshness: c.tiers.hot?.target_freshness,
    maxDbuPerHour: c.cost?.max_dbu_per_hour,
  };
}

type Json = Value | undefined;

/** Plain data as a YAML value (typed walk, no casts). */
function toValue(x: unknown): Value {
  if (x === null || typeof x === 'string' || typeof x === 'number' || typeof x === 'boolean') return x;
  if (Array.isArray(x)) return x.map(toValue);
  if (typeof x === 'object') {
    const out: { [k: string]: Value } = {};
    for (const [k, v] of Object.entries(x)) if (v !== undefined) out[k] = toValue(v);
    return out;
  }
  return null;
}

function isMap(v: Json): v is { [k: string]: Json } {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

/** The parts of `a` that `b` doesn't have the same, as a nested map (undefined when there are none). */
function difference(a: Json, b: Json): Json {
  if (isMap(a) && isMap(b)) {
    const out: { [k: string]: Json } = {};
    for (const [k, v] of Object.entries(a)) {
      const d = difference(v, b[k]);
      if (d !== undefined) out[k] = d;
    }
    return Object.keys(out).length ? toValue(out) : undefined;
  }
  return JSON.stringify(a) === JSON.stringify(b) ? undefined : a;
}

/** The config's fields the wizard can't carry, as YAML, or '' when the wizard rebuilds it exactly. */
export function unmapped(c: FlowthroughConfig, state: WizardState): string {
  const d = difference(toValue(c), toValue(buildConfig(state)));
  return d === undefined ? '' : toYaml(d);
}
