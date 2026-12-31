// A saved FlowThrough config back into the wizard: every field the wizard has is filled, and anything that doesn't
// come back the same when the wizard rebuilds the config is returned, so the app shows it instead of dropping it.
import { buildConfig } from './build';
import type { WizardState } from './build';
import { configView } from './config';
import type { FlowthroughConfig } from './config';
import { toYaml } from './yaml';
import type { Value } from './yaml';

export function stateFromConfig(c: FlowthroughConfig, base: WizardState): WizardState {
  const v = configView(c);
  return {
    ...base,
    name: v.name,
    sourceTypeFromConnection: v.sourceType === undefined && v.engine === undefined,
    hotTriggerInterval: v.hotTriggerInterval,
    sourceType: v.engine ?? (v.sourceType ? (v.sourceType.toLowerCase() as WizardState['sourceType']) : base.sourceType),
    connection: v.connection,
    capture: v.capture,
    readFrom: v.readFrom,
    snapshot: v.snapshot,
    database: v.database,
    schemas: v.tenants,
    tables: v.tables,
    route: v.route,
    tablesPerGateway: v.tablesPerGateway,
    catalog: v.catalog,
    schema: v.schema,
    history: v.history,
    roundMinutes: v.roundMinutes,
    bulkMethod: v.bulkMethod,
    hotTables: v.hotTables,
    mode: v.mode,
    tableMethods: Object.keys(v.tableMethods).length ? v.tableMethods : undefined,
    flowsPerPipeline: v.flowsPerPipeline,
    targetFreshness: v.targetFreshness,
    maxDbuPerHour: v.maxDbuPerHour,
    gateways: v.gateways.length ? v.gateways : undefined,
    tenantGateway: Object.keys(v.tenantGateway).length ? v.tenantGateway : undefined,
    test: v.test,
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
  // Lists (the objects): item by item, so a hand-written item that leaves defaults out still matches.
  if (Array.isArray(a) && Array.isArray(b) && a.length === b.length) {
    return a.some((x, i) => difference(x, b[i]) !== undefined) ? a : undefined;
  }
  return JSON.stringify(a) === JSON.stringify(b) ? undefined : a;
}

/** The config's fields the wizard can't carry, as YAML, or '' when the wizard rebuilds it exactly. */
export function unmapped(c: FlowthroughConfig, state: WizardState): string {
  const d = difference(toValue(c), toValue(buildConfig(state)));
  return d === undefined ? '' : toYaml(d);
}
