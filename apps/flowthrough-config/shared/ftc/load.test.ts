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
