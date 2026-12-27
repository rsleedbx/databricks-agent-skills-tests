import { describe, expect, it, vi } from 'vitest';
import { idleStopper } from './idle';
import { checkName, sourceQuery } from './introspect';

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
