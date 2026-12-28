import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { NOTEBOOK_CELL_BREAK, buildConfig, configYaml, starterNotebook } from './build';
import { configErrors, configJsonSchema } from './config';
import { estimate, hotLatency } from './estimate';
import { summarizeTables } from './tables';
import { toYaml } from './yaml';

const state = {
  sourceType: 'sqlserver' as const,
  connection: 'my-sqlserver',
  database: 'appdb',
  schemas: ['t001', 't002', 't003'],
  tables: ['orders', 'customers'],
  capture: 'ct' as const,
  readFrom: 'secondary' as const,
  snapshot: 'qbc' as const,
  route: 'gateway' as const,
  catalog: 'main',
  schema: 'silver',
  history: true,
  roundMinutes: 10,
  bulkMethod: 'merge_round' as const,
  hotTables: ['orders'],
  flowsPerPipeline: 10,
};

describe('config', () => {
  it('a full wizard state builds a valid config', () => {
    expect(configErrors(buildConfig(state))).toEqual([]);
  });

  it('rejects an empty tenant list and an unknown field', () => {
    const c = { ...buildConfig(state), tenants: { database: 'appdb', schemas: [], tables: '*' }, extra: 1 };
    const errs = configErrors(c);
    expect(errs.some((e) => e.startsWith('tenants.schemas'))).toBe(true);
    expect(errs.some((e) => e.includes('extra'))).toBe(true);
  });

  it('the committed JSON Schema matches the zod schema', () => {
    const committed: unknown = JSON.parse(
      readFileSync(new URL('../../flowthrough.schema.json', import.meta.url), 'utf8')
    );
    expect(committed).toEqual(configJsonSchema());
  });

  it('the starter notebook carries the YAML', () => {
    const yaml = configYaml(buildConfig(state));
    expect(yaml).toContain('connection: my-sqlserver');
    expect(yaml).toContain('schemas: [t001, t002, t003]');
    const nb = starterNotebook(yaml);
    const [install, plan] = nb.split(NOTEBOOK_CELL_BREAK);
    expect(install.startsWith('%pip install "lfc-packages @ ')).toBe(true);
    expect(install).toContain('#subdirectory=skills/lfc-packages/scripts"');
    expect(install).toContain('lfc_packages.install(["lfc-log-silver"], ref="main")');
    expect(install).toContain('dbutils.library.restartPython()');
    expect(plan).toContain('from lfc_log_silver import flowthrough_plan');
    expect(nb).toContain('p = flowthrough_plan.plan("""');
    expect(nb).toContain('""", session=spark, check=True)');
    expect(nb).toContain('print(p.summary())');
    expect(nb).toContain('schemas: [t001, t002, t003]');
  });
});

describe('yaml', () => {
  it('quotes strings plain YAML would misread', () => {
    expect(toYaml({ a: 'yes', b: '10', c: 'a b', d: 'ok', e: true, f: 3 })).toBe(
      'a: "yes"\nb: "10"\nc: "a b"\nd: ok\ne: true\nf: 3\n'
    );
  });
  it('nests maps and long lists', () => {
    const long = Array.from({ length: 9 }, (_, i) => `t${i}`);
    expect(toYaml({ x: { tables: long } })).toBe(`x:\n  tables:\n${long.map((t) => `    - ${t}`).join('\n')}\n`);
  });
});

describe('estimate', () => {
  const c = {
    tables_per_gateway: 5000,
    tables_per_primary: 10000,
    gateways_per_landing_warehouse: 2,
    landing_s_per_tenant: 0.1,
    silver_round_fixed_s: 10,
    silver_round_s_per_tenant: 0.1,
    gateway_lag_p90_s: 60,
    hot_latency_p50_s_per_flow: 1,
    hot_latency_p90_s_per_flow: 2,
    warehouse_dbu_per_hour: 10,
    gateway_dbu_per_hour: 5,
    hot_pipeline_dbu_per_hour: null,
  };
  const at = (lines: ReturnType<typeof estimate>, key: string) => lines.find((l) => l.key === key)?.value;

  it('counts gateways, primaries and the round', () => {
    const l = estimate({ tenants: 1000, tablesPerTenant: 60, roundMinutes: 10, hotTables: 0, flowsPerPipeline: 10 }, c);
    expect(at(l, 'gateways')).toBe(12);
    expect(at(l, 'primaries')).toBe(6);
    expect(at(l, 'landing_warehouses')).toBe(6);
    expect(at(l, 'round_s')).toBeCloseTo(210);
    expect(at(l, 'bulk_fresh_p90_s')).toBeCloseTo(60 + 600 + 210);
    expect(at(l, 'dbu_per_hour')).toBeCloseTo(12 * 5 + 6 * 10 + (110 / 600) * 10);
  });

  it('a hot tier without a measured pipeline rate leaves DBU unestimated', () => {
    const l = estimate({ tenants: 10, tablesPerTenant: 60, roundMinutes: 10, hotTables: 25, flowsPerPipeline: 10 }, c);
    expect(at(l, 'hot_pipelines')).toBe(3);
    expect(at(l, 'hot_p50_s')).toBe(10);
    expect(at(l, 'dbu_per_hour')).toBeNull();
  });

  it('hot-tier latency never goes below the micro-batch floor', () => {
    const floored = { ...c, hot_latency_p50_floor_s: 13, hot_latency_p90_floor_s: 19 };
    const two = estimate(
      { tenants: 1000, tablesPerTenant: 60, roundMinutes: 10, hotTables: 2, flowsPerPipeline: 10 },
      floored
    );
    expect(at(two, 'hot_p50_s')).toBe(13);
    expect(at(two, 'hot_p90_s')).toBe(19);
    expect(hotLatency(30, 1.45, 13)).toBeCloseTo(43.5);
    expect(hotLatency(2, 1.45, null)).toBeCloseTo(2.9);
    expect(hotLatency(2, null, 13)).toBeNull();
  });

  it('a missing coefficient gives null, not a guess', () => {
    const l = estimate({ tenants: 10, tablesPerTenant: 6, roundMinutes: 10, hotTables: 0, flowsPerPipeline: 10 }, {});
    expect(at(l, 'gateways')).toBeNull();
    expect(at(l, 'tables')).toBe(60);
  });
});

describe('tables', () => {
  it('summarizes across tenants', () => {
    const row = (schema_name: string, table_name: string, has_pk = 1, ct = 1) => ({
      schema_name,
      table_name,
      has_pk,
      ct_enabled: ct,
      cdc_enabled: 0,
      can_read_changes: 1,
      row_estimate: 10,
      column_count: 3,
    });
    const s = summarizeTables([row('t1', 'a'), row('t2', 'a', 0), row('t1', 'b')]);
    expect(s).toEqual([
      { table_name: 'a', tenants: 2, all_pk: false, all_ct: true, all_cdc: false, all_readable: true, rows: 20 },
      { table_name: 'b', tenants: 1, all_pk: true, all_ct: true, all_cdc: false, all_readable: true, rows: 10 },
    ]);
  });
});
