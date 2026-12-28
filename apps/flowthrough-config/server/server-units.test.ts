import { describe, expect, it, vi } from 'vitest';
import { idleStopper } from './idle';
import { checkName, sourceQuery } from './introspect';
import { backupName, checkCatalog, checkSchema, configPath, qualified } from './volume';

describe('introspect', () => {
  it('escapes picked names into the source query and refuses odd ones', () => {
    const q = sourceQuery('SQLSERVER', 'tables', 'appdb', ['t001', 'sales-eu']);
    expect(q.database).toBe('appdb');
    expect(q.query).toContain("IN ('t001','sales-eu')");
    expect(() => sourceQuery('SQLSERVER', 'tables', 'appdb', ["o'brien"])).toThrow();
    expect(() => checkName('x; DROP TABLE y--')).toThrow();
    expect(() => sourceQuery('POSTGRESQL', 'tables', 'db', [])).toThrow();
  });
  it('database hop needs no database', () => {
    expect(sourceQuery('POSTGRESQL', 'databases').database).toBe('postgres');
  });
});

describe('idle stopper', () => {
  it('stops once after the idle period and not before', async () => {
    let t = 0;
    const stopApp = vi.fn(() => Promise.resolve());
    const s = idleStopper({ minutes: 2, now: () => t, stopApp, log: () => undefined, intervalMs: 1e9 });
    t = 60_000;
    expect(await s.check()).toBe(false);
    s.touch();
    t = 60_000 + 119_000;
    expect(await s.check()).toBe(false);
    t = 60_000 + 121_000;
    expect(await s.check()).toBe(true);
    expect(await s.check()).toBe(false);
    expect(stopApp).toHaveBeenCalledTimes(1);
    s.stop();
  });
  it('retries after another idle period when the stop call fails', async () => {
    let t = 0;
    const stopApp = vi.fn(() => Promise.reject(new Error('403')));
    const s = idleStopper({ minutes: 1, now: () => t, stopApp, log: () => undefined, intervalMs: 1e9 });
    t = 61_000;
    expect(await s.check()).toBe(false);
    t = 62_000;
    expect(await s.check()).toBe(false);
    expect(stopApp).toHaveBeenCalledTimes(1);
    s.stop();
  });
  it('minutes 0 disables it', async () => {
    const stopApp = vi.fn(() => Promise.resolve());
    const s = idleStopper({ minutes: 0, now: () => 1e12, stopApp });
    expect(await s.check()).toBe(false);
  });
});

describe('volume', () => {
  it('names the saved file and its backup', () => {
    expect(configPath('main', 'flowthrough_x')).toBe('/Volumes/main/flowthrough_x/flowthrough/flowthrough.yaml');
    expect(backupName(new Date('2026-12-27T19:05:09.123Z'))).toBe('flowthrough.20261227T190509Z.yaml');
    expect(qualified('main', 's', 'flowthrough')).toBe('`main`.`s`.`flowthrough`');
  });
  it('refuses names that could leave the volume path or the identifier', () => {
    expect(checkCatalog('catalog_9zn8gl_skl54b')).toBe('catalog_9zn8gl_skl54b');
    expect(checkSchema('robertlee_ftdest_new')).toBe('robertlee_ftdest_new');
    for (const bad of ['', '../x', 'a/b', 'a`b', 'a.b', "o'x", '-x']) expect(() => checkSchema(bad)).toThrow();
  });
});
