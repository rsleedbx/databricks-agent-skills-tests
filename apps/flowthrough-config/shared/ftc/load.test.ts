import { describe, expect, it } from 'vitest';
import { buildConfig, configYaml } from './build';
import type { WizardState } from './build';
import { configErrors } from './config';
import { stateFromConfig, unmapped } from './load';
import { parseConfigYaml } from './parse';

const base: WizardState = {
  sourceType: 'sqlserver', connection: '', database: '', schemas: [], tables: [], capture: 'ct', readFrom: 'primary',
  snapshot: 'qbc', route: 'gateway', tablesPerGateway: undefined, catalog: '', schema: '', history: true, roundMinutes: 10,
  bulkMethod: 'merge_round', hotTables: [], flowsPerPipeline: 10, targetFreshness: undefined, maxDbuPerHour: undefined,
};

const full: WizardState = {
  ...base, connection: 'my-sqlserver', database: 'appdb', schemas: ['t001', 't002', 't003'], tables: ['orders', 'trade'],
  readFrom: 'secondary', tablesPerGateway: 500, catalog: 'main', schema: 'flowthrough_my_sqlserver', history: false,
  roundMinutes: 5, bulkMethod: 'merge_changed', hotTables: ['trade'], flowsPerPipeline: 4, targetFreshness: '5s',
  maxDbuPerHour: 200,
};

describe('saved config round trip', () => {
  it('wizard -> YAML -> wizard gives the same state and the same YAML', () => {
    for (const s of [full, { ...full, tables: '*' as const, hotTables: [] }, { ...base, connection: 'c', database: 'd', schemas: ['s'], tables: ['t'], catalog: 'k', schema: 'x' }]) {
      const yaml = configYaml(buildConfig(s));
      const parsed = parseConfigYaml(yaml);
      expect(parsed.errors).toEqual([]);
      const back = stateFromConfig(parsed.config!, base);
      expect(configYaml(buildConfig(back))).toBe(yaml);
      expect(unmapped(parsed.config!, back)).toBe('');
      expect(back.schemas).toEqual(s.schemas);
      expect(back.hotTables).toEqual(s.hotTables);
    }
  });
  it('hand-written YAML: same fields fill the wizard; a bad file reports field paths', () => {
    const hand = [
      'name: pg-app',
      'catalog: main',
      'schema: s1',
      'configuration: {flowthrough.capture: cdc, flowthrough.snapshot.reader: flowthrough, flowthrough.round_minutes: "15"}',
      'ingestion_definition:',
      '  connection_name: pg',
      '  connector_type: FLOWTHROUGH',
      '  source_type: POSTGRESQL',
      '  table_configuration: {scd_type: SCD_TYPE_2, flowthrough.method: view}',
      '  objects:',
      '    - schema: {source_catalog: app, source_schema: a}',
      '    - schema: {source_catalog: app, source_schema: b}',
    ].join('\n');
    const p = parseConfigYaml(hand);
    expect(p.errors).toEqual([]);
    const st = stateFromConfig(p.config!, base);
    expect(st.sourceType).toBe('postgresql');
    expect(st.tables).toBe('*');
    expect(st.schemas).toEqual(['a', 'b']);
    expect([st.catalog, st.schema, st.roundMinutes, st.bulkMethod, st.history]).toEqual(['main', 's1', 15, 'view', true]);
    expect(configErrors(buildConfig(st))).toEqual([]);
    expect(unmapped(p.config!, st)).toBe('');
    expect(parseConfigYaml(hand.replace('POSTGRESQL', 'NOPE')).errors.some((e) => e.startsWith('ingestion_definition.source_type'))).toBe(true);
    expect(parseConfigYaml(': : :').errors[0]).toMatch(/^YAML/);
    // source_type left out stays out; a hot table's own interval comes back the same
    const noType = hand.replace('  source_type: POSTGRESQL\n', '');
    const nt = stateFromConfig(parseConfigYaml(noType).config!, base);
    expect(buildConfig(nt).ingestion_definition.source_type).toBeUndefined();
    const hot = buildConfig({ ...nt, hotTables: ['a'], hotTriggerInterval: '30s' });
    const back = stateFromConfig(parseConfigYaml(configYaml(hot)).config!, base);
    expect(back.hotTriggerInterval).toBe('30s');
    expect(configYaml(buildConfig(back))).toBe(configYaml(hot));
  });
});

describe('named gateways and the test section', () => {
  const gw: WizardState = {
    ...base, connection: 'ag-primary', database: 'appdb', schemas: ['t001', 't002', 't003'], tables: ['orders'],
    catalog: 'main', schema: 'silver',
    gateways: [{ name: 'sec1', connection_name: 'ag-secondary', snapshot_read_from: 'secondary', tables_per_gateway: 100 }],
    tenantGateway: { t002: 'sec1', t003: 'sec1' },
    test: { source: 'synth', synth: { shape: '/Volumes/c/s/v/shape.tsv', master: 'c.masters', tenants: 500, gateways: 2 },
            warehouse: [{ size: '2xs' }, { size: 'xs' }, { size: 's' }], rounds: 4 },
  };
  it('writes flowthrough_gateways, each tenant\'s flowthrough.gateway and flowthrough_test, valid, and reads them back', () => {
    const c = buildConfig(gw);
    expect(configErrors(c)).toEqual([]);
    expect(c.flowthrough_gateways).toEqual(gw.gateways);
    const on = c.ingestion_definition.objects.flatMap((o) => ('schema' in o ? [[o.schema.source_schema, o.schema.table_configuration?.['flowthrough.gateway']]] : []));
    expect(on).toEqual([['t001', undefined], ['t002', 'sec1'], ['t003', 'sec1']]);
    const yaml = configYaml(c);
    const parsed = parseConfigYaml(yaml);
    expect(parsed.errors).toEqual([]);
    const back = stateFromConfig(parsed.config!, base);
    expect(configYaml(buildConfig(back))).toBe(yaml);
    expect(unmapped(parsed.config!, back)).toBe('');
    expect(back.tenantGateway).toEqual(gw.tenantGateway);
  });
  it('leaves gateways out off a staged route, and a tenant on a removed gateway on the config\'s connection', () => {
    expect(buildConfig({ ...gw, route: 'debezium_zerobus' }).flowthrough_gateways).toBeUndefined();
    const c = buildConfig({ ...gw, tenantGateway: { t001: 'gone' } });
    expect(c.ingestion_definition.objects.every((o) => !('schema' in o) || !o.schema.table_configuration)).toBe(true);
  });
  it('flags an unknown gateway, a gateway off a staged route and a test without synth', () => {
    const c = buildConfig(gw);
    const bad = structuredClone(c);
    bad.flowthrough_gateways = [{ name: 'other', connection_name: 'x' }];
    expect(configErrors(bad).join('\n')).toContain('flowthrough.gateway: sec1 is not in flowthrough_gateways');
    const off = structuredClone(c);
    off.configuration = { ...off.configuration, 'flowthrough.transport': 'debezium_zerobus' };
    expect(configErrors(off).join('\n')).toContain('need transport gateway or integrated_cdc');
    const t = structuredClone(c);
    t.flowthrough_test = { source: 'synth' };
    expect(configErrors(t).join('\n')).toContain('flowthrough_test.synth: required for source synth');
  });
});
