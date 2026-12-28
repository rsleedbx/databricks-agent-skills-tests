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
      'flowthrough: 1',
      'source: {type: postgresql, connection: pg, capture: cdc, read_from: primary, snapshot: flowthrough}',
      'tenants:',
      '  database: app',
      '  schemas: [a, b]',
      "  tables: '*'",
      'transport: {route: gateway}',
      'silver: {catalog: main, schema: s1, history: true, round_minutes: 15}',
      'tiers: {bulk: {method: view}}',
    ].join('\n');
    const p = parseConfigYaml(hand);
    expect(p.errors).toEqual([]);
    const st = stateFromConfig(p.config!, base);
    expect(st.sourceType).toBe('postgresql');
    expect(st.tables).toBe('*');
    expect(configErrors(buildConfig(st))).toEqual([]);
    expect(unmapped(p.config!, st)).toBe('');
    expect(parseConfigYaml('flowthrough: 1\nsource: {type: nope}\n').errors.some((e) => e.startsWith('source.type'))).toBe(true);
    expect(parseConfigYaml(': : :').errors[0]).toMatch(/^YAML/);
  });
});
