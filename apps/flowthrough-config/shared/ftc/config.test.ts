import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { FROM_MODE, buildConfig, configYaml, derivedMethods, hotOf, overrideOf, withOverride } from './build';
import type { WizardState } from './build';
import { CONNECTOR_TYPE_HINT, MODES, configErrors, configJsonSchema, configView } from './config';
import { stateFromConfig, unmapped } from './load';
import {
  chooseWarehouseSize,
  components,
  estimate,
  hotLatency,
  maxTenantsWithin,
  recommendWarehouseSize,
  roundMargin,
  roundTimes,
} from './estimate';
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

  it('rejects no tenant, an unknown field and an unknown flowthrough setting', () => {
    const c = buildConfig(state);
    const noTenant = { ...c, ingestion_definition: { ...c.ingestion_definition, objects: [] }, extra: 1 };
    const errs = configErrors(noTenant);
    expect(errs.some((e) => e.startsWith('ingestion_definition.objects'))).toBe(true);
    expect(errs.some((e) => e.includes('extra'))).toBe(true);
    const typo = { ...c, configuration: { ...c.configuration, 'flowthrough.captur': 'ct', 'spark.x': 'kept' } };
    expect(configErrors(typo)).toEqual(['configuration.flowthrough.captur: unknown FlowThrough setting']);
  });

  it('flows a hot pipeline: capped by max_flows_per_pipeline, default 24 (below the 25-table guideline)', () => {
    const c = buildConfig(state);
    const withConf = (more: Record<string, string>) => ({ ...c, configuration: { ...c.configuration, ...more } });
    expect(configErrors(withConf({ 'flowthrough.hot.flows_per_pipeline': '30' }))).toEqual([]);
    expect(configView(withConf({ 'flowthrough.hot.flows_per_pipeline': '30' })).flowsPerPipeline).toBe(24);
    expect(
      configView(withConf({ 'flowthrough.hot.flows_per_pipeline': '30', 'flowthrough.hot.max_flows_per_pipeline': '40' }))
        .flowsPerPipeline,
    ).toBe(30);
    const lines = estimate({ tenants: 10, tablesPerTenant: 60, roundMinutes: 10, hotTables: 30, flowsPerPipeline: 24 }, {});
    expect(lines.find((l) => l.key === 'hot_pipelines')?.value).toBe(2);   // the 25th hot table opens a second pipeline
  });

  it('flowthrough_test: a gate, a ladder of tenants on one warehouse, the tenants given once (lfc-perf-method)', () => {
    const c = buildConfig(state);
    const gate = { prediction: 'p', decision: 'd', why_not_known: 'w' };
    const synth = { shape: '/Volumes/c/s/v/shape.tsv', master: 'c.m' };
    const withTest = (t: Record<string, unknown>) => ({ ...c, flowthrough_test: t });
    expect(configErrors(withTest({ gate, synth, ladder: { start: 50, target: 800 }, warehouse: { size: 'xs' } }))).toEqual([]);
    expect(configErrors(withTest({ gate, synth, ladder: { start: 2, target: 8 }, warehouse: [{ size: 'xs' }, { size: 's' }] }))).toEqual([
      'flowthrough_test.ladder: one variable a sweep; a ladder over tenants runs on one warehouse (got 2)',
    ]);
    expect(configErrors(withTest({ synth: { ...synth, tenants: 4 }, ladder: { start: 2, target: 8 } }))).toEqual([
      'flowthrough_test.synth.tenants: the ladder gives the tenants; leave it out',
    ]);
    expect(configErrors(withTest({ synth }))).toEqual(['flowthrough_test.synth.tenants: required without a ladder']);
    expect(configErrors(withTest({ synth, ladder: { start: 8, target: 2 }, rounds: 2 }))).toEqual([
      'flowthrough_test.ladder.target: at least start (8)',
      'flowthrough_test.rounds: a ladder needs 3 or more (the first measured round warms, later ones are fit)',
    ]);
    expect(configErrors(withTest({ synth: { ...synth, tenants: 2 }, gate: { prediction: 'p', decision: '' } })).length).toBe(2);
  });

  it('connector_type FLOWTHROUGH is required, with the fix in the message; source_type is optional', () => {
    const c = buildConfig(state);
    const { connector_type: _drop, ...rest } = c.ingestion_definition;
    const errs = configErrors({ ...c, ingestion_definition: rest });
    expect(errs).toEqual([`ingestion_definition.connector_type: ${CONNECTOR_TYPE_HINT}`]);
    const { source_type: _st, ...noType } = c.ingestion_definition;
    expect(configErrors({ ...c, ingestion_definition: noType })).toEqual([]);
  });

  it('n:1 rules: one destination, the same tables, auto_cdc only on table objects', () => {
    const c = buildConfig(state);
    const objs = c.ingestion_definition.objects.map((o) =>
      'schema' in o && o.schema.source_schema === 't002' ? { schema: { ...o.schema, destination_schema: 'other', include_tables: [{ exact_name: 'x' }] } } : o
    );
    const errs = configErrors({ ...c, ingestion_definition: { ...c.ingestion_definition, objects: objs } });
    expect(errs.some((e) => e.includes('one destination schema'))).toBe(true);
    expect(errs.some((e) => e.includes('same tables'))).toBe(true);
    const bad = { ...c, ingestion_definition: { ...c.ingestion_definition, table_configuration: { 'flowthrough.method': 'auto_cdc' as const } } };
    expect(configErrors(bad).some((e) => e.includes('auto_cdc is for table objects'))).toBe(true);
  });

  it('the v1 shape: connector_type FLOWTHROUGH, a schema object a tenant, a table object a hot tenant table', () => {
    const c = buildConfig(state);
    expect(c.ingestion_definition.connector_type).toBe('FLOWTHROUGH');
    expect(c.ingestion_definition.source_type).toBe('SQLSERVER');
    expect(c.ingestion_definition.table_configuration?.scd_type).toBe('SCD_TYPE_2');
    const schemas = c.ingestion_definition.objects.filter((o) => 'schema' in o);
    const tables = c.ingestion_definition.objects.filter((o) => 'table' in o);
    expect(schemas).toHaveLength(3);
    expect(tables).toHaveLength(3);
    expect(c.configuration?.['flowthrough.snapshot.read_from']).toBe('secondary');
    const crdb = buildConfig({ ...state, sourceType: 'cockroachdb' as const });
    expect(crdb.ingestion_definition.source_type).toBe('POSTGRESQL');
    expect(crdb.configuration?.['flowthrough.source.engine']).toBe('cockroachdb');
  });

  it('the committed JSON Schema matches the zod schema', () => {
    const committed: unknown = JSON.parse(
      readFileSync(new URL('../../flowthrough.schema.json', import.meta.url), 'utf8')
    );
    expect(committed).toEqual(configJsonSchema());
  });

  it('the YAML carries the connection, connector type and tenants', () => {
    const yaml = configYaml(buildConfig(state));
    expect(yaml).toContain('connection_name: my-sqlserver');
    expect(yaml).toContain('connector_type: FLOWTHROUGH');
    expect(yaml).toContain('- schema:');
    expect(yaml).toContain('source_schema: t003');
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
  it('list items that are maps start on the dash; small maps in them go on one line', () => {
    expect(toYaml({ objects: [{ schema: { source_catalog: 'fis', source_schema: 't001' } }] })).toBe(
      'objects:\n  - schema: {source_catalog: fis, source_schema: t001}\n'
    );
    expect(toYaml({ l: [{ a: 1, b: { c: 2, d: [{ e: 3 }] } }] })).toBe('l:\n  - a: 1\n    b:\n      c: 2\n      d:\n        - e: 3\n');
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

  it('Small reads the unsized keys; other sizes only their own', () => {
    expect(roundTimes(c, 's', 100)).toEqual({ landing: 10, silver: 20 });
    expect(roundTimes(c, '2xs', 100)).toEqual({ landing: null, silver: null });
    expect(recommendWarehouseSize(c, 100, 10)).toBe('s');
  });

  it('recommends the smallest measured size whose round fits the interval', () => {
    const sized = {
      ...c,
      warehouse_2xs_dbu_per_hour: 4,
      warehouse_2xs_landing_s_fixed: 5,
      warehouse_2xs_landing_s_per_tenant: 0.5,
      warehouse_2xs_silver_s_fixed: 20,
      warehouse_2xs_silver_s_per_tenant: 0.5,
    };
    expect(recommendWarehouseSize(sized, 2, 10)).toBe('2xs'); // 27 s
    expect(recommendWarehouseSize(sized, 1000, 10)).toBe('s'); // 2X-Small: 1,025 s > 600 s
    const parts = components({ tenants: 2, tablesPerTenant: 2, roundMinutes: 10, hotTables: 0, flowsPerPipeline: 10 }, sized);
    const landing = parts.find((p) => p.key === 'landing');
    expect(landing?.size).toBe('2X-Small');
    expect(landing?.dbu).toBe(4);
    expect(parts.find((p) => p.key === 'silver')?.dbu).toBeCloseTo((21 / 600) * 4);
    expect(parts.find((p) => p.key === 'hot')?.dbu).toBe(0);
    const priced = components(
      { tenants: 2, tablesPerTenant: 2, roundMinutes: 10, hotTables: 0, flowsPerPipeline: 10 },
      { ...sized, gateway_usd_per_dbu: 0.5, warehouse_usd_per_dbu: 1 },
    );
    expect(priced.find((p) => p.key === 'gateways')?.usd).toBeCloseTo(2.5);
    expect(priced.find((p) => p.key === 'landing')?.usd).toBe(4);
    expect(priced.find((p) => p.key === 'hot')?.usd).toBe(0);
    const l = estimate({ tenants: 2, tablesPerTenant: 2, roundMinutes: 10, hotTables: 0, flowsPerPipeline: 10 }, sized);
    expect(at(l, 'dbu_per_hour')).toBeCloseTo(5 + 4 + (21 / 600) * 4);
  });

  // Fixture: three sizes' fit lines (fixed + per tenant, landing then silver), as a coefficient table would hold them.
  const fitted = {
    warehouse_2xs_dbu_per_hour: 4,
    warehouse_2xs_landing_s_fixed: 22.9,
    warehouse_2xs_landing_s_per_tenant: 0.229,
    warehouse_2xs_silver_s_fixed: 38.1,
    warehouse_2xs_silver_s_per_tenant: 0.233,
    warehouse_xs_dbu_per_hour: 6,
    warehouse_xs_landing_s_fixed: 26.8,
    warehouse_xs_landing_s_per_tenant: 0.201,
    warehouse_xs_silver_s_fixed: 57.3,
    warehouse_xs_silver_s_per_tenant: 0.162,
    warehouse_s_dbu_per_hour: 12,
    warehouse_s_landing_s_fixed: 25.0,
    warehouse_s_landing_s_per_tenant: 0.146,
    warehouse_s_silver_s_fixed: 43.1,
    warehouse_s_silver_s_per_tenant: 0.118,
  };

  it('recommends a size only when its round fits within 80% of the interval', () => {
    expect(roundMargin(fitted)).toBe(0.8);
    const at1000 = chooseWarehouseSize(fitted, 1000, 10);
    expect(at1000.limitS).toBe(480);
    expect(at1000.sizes.find((s) => s.size === '2xs')?.round).toBeCloseTo(523); // under 600 s, over 480 s
    expect(at1000).toMatchObject({ size: 'xs', fits: true });
    expect(recommendWarehouseSize(fitted, 800, 10)).toBe('2xs'); // 430.6 s
    const at1700 = chooseWarehouseSize(fitted, 1700, 10);
    expect(at1700).toMatchObject({ size: 's', fits: false }); // Small 516.9 s: the closest, not fitting
    expect(at1700.sizes.find((s) => s.size === 'm')).toMatchObject({ round: null, fits: null });
  });

  it('the margin comes from warehouse_round_margin when it is a share of the interval', () => {
    expect(chooseWarehouseSize({ ...fitted, warehouse_round_margin: 1 }, 1000, 10).size).toBe('2xs'); // 523 <= 600
    expect(roundMargin({ warehouse_round_margin: 1.5 })).toBe(0.8);
    expect(roundMargin({ warehouse_round_margin: 0 })).toBe(0.8);
  });

  it("each size's most tenants within a limit, where its line crosses it", () => {
    expect(maxTenantsWithin(fitted, 'xs', 480)).toBe(1090); // (480 - 84.1) / 0.363
    expect(maxTenantsWithin(fitted, '2xs', 480)).toBe(906); // (480 - 61) / 0.462
    expect(maxTenantsWithin(fitted, 'm', 480)).toBeNull();
  });

  it('no measured size: Small, marked as not fitting', () => {
    expect(chooseWarehouseSize({}, 10, 10)).toMatchObject({ size: 's', fits: false });
  });

  it('a size picked by hand without DBU leaves the total unestimated', () => {
    const l = estimate({ tenants: 2, tablesPerTenant: 2, roundMinutes: 10, hotTables: 0, flowsPerPipeline: 10, warehouseSize: 'm' }, c);
    expect(at(l, 'dbu_per_hour')).toBeNull();
    expect(at(l, 'round_s')).toBeNull();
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

describe('modes', () => {
  // The same tenants for every mode: trade is in two of the three (the Tables step's count).
  const base = { ...state, tables: ['orders', 'items', 'trade'], hotTables: [], tableTenants: { orders: 3, items: 3, trade: 2 } };
  const methods = (s: WizardState) => Object.fromEntries(derivedMethods(s).map((m) => [m.table, m.method]));

  it('each mode on the same tenants', () => {
    expect(methods({ ...base, mode: 'auto_cdc' })).toEqual({ orders: 'auto_cdc', items: 'auto_cdc', trade: 'auto_cdc' });
    expect(methods({ ...base, mode: 'merge' })).toEqual({ orders: 'merge_round', items: 'merge_round', trade: 'merge_round' });
    expect(methods({ ...base, mode: 'hybrid' })).toEqual({ orders: 'auto_cdc', items: 'auto_cdc', trade: 'merge_round' });
    expect(hotOf({ ...base, mode: 'hybrid' })).toEqual(['orders', 'items']);
    expect(derivedMethods({ ...base, mode: 'hybrid' }).map((m) => m.why)).toEqual(['mode hybrid', 'mode hybrid', 'mode hybrid']);
  });

  it('an override wins whatever the mode', () => {
    for (const mode of MODES) {
      const s = { ...base, mode, ...withOverride({ ...base, mode }, 'items', 'merge_changed') };
      const t = { ...s, ...withOverride(s, 'trade', 'auto_cdc') };
      expect(methods(t).items).toBe('merge_changed');
      expect(methods(t).trade).toBe('auto_cdc');
      expect(derivedMethods(t).find((m) => m.table === 'items')?.why).toBe('override');
      expect(overrideOf(t, 'orders')).toBe(FROM_MODE);
      expect(overrideOf({ ...t, ...withOverride(t, 'items', FROM_MODE) }, 'items')).toBe(FROM_MODE);
    }
  });

  it('no mode is unchanged: the bulk method, AUTO CDC for the hot tables only', () => {
    const s = { ...base, hotTables: ['trade'] };
    expect(methods(s)).toEqual({ orders: 'merge_round', items: 'merge_round', trade: 'auto_cdc' });
    expect(buildConfig(s).configuration).not.toHaveProperty(['flowthrough.mode']);
  });

  it('the config carries the mode and a table\u2019s own method, validates, and opens back the same', () => {
    const s = { ...base, mode: 'auto_cdc' as const, tableMethods: { items: 'merge_changed' as const } };
    const c = buildConfig(s);
    expect(configErrors(c)).toEqual([]);
    expect(c.configuration?.['flowthrough.mode']).toBe('auto_cdc');
    expect(c.configuration?.['flowthrough.hot.flows_per_pipeline']).toBe('10');   // the mode's AUTO CDC tables
    const own = c.ingestion_definition.objects.filter((o) => 'table' in o && o.table.table_configuration?.['flowthrough.method'] === 'merge_changed');
    expect(own).toHaveLength(3);
    expect(configView(c).tableMethods).toEqual({ items: 'merge_changed' });
    const back = stateFromConfig(c, base);
    expect(back.mode).toBe('auto_cdc');
    expect(unmapped(c, back)).toBe('');
  });

  it('a mode outside the three is refused', () => {
    const c = buildConfig(base);
    expect(configErrors({ ...c, configuration: { ...c.configuration, 'flowthrough.mode': 'hot' } }).some((e) => e.startsWith('configuration.flowthrough.mode'))).toBe(true);
  });
});
