import { useState } from 'react';
import type { ReactNode } from 'react';
import { Checkbox, Input, Label, Select, SelectContent, SelectItem, SelectTrigger, SelectValue, Switch } from '@databricks/appkit-ui/react';
import type { WizardState } from '../../../shared/ftc/build';
import { TEST_CAPTURES, TEST_SOURCES, WAREHOUSE_SIZES } from '../../../shared/ftc/config';
import type { TestSpec } from '../../../shared/ftc/config';
import type { Patch } from './state';

type Synth = NonNullable<TestSpec['synth']>;
type Gate = NonNullable<TestSpec['gate']>;
type Ladder = NonNullable<TestSpec['ladder']>;
const GATE_FIELDS: { key: keyof Gate; label: string; help: string }[] = [
  { key: 'prediction', label: 'Prediction', help: 'What the run should show, from the model, the docs and earlier runs.' },
  { key: 'decision', label: 'Decision', help: 'Which choice changes if the run shows something else. No decision: no run.' },
  { key: 'why_not_known', label: 'Why it is not known yet', help: 'Why the docs, the system tables and earlier runs can\'t settle it.' },
];
type Choice = { size: (typeof WAREHOUSE_SIZES)[number] } | { id: string };

const STARTER: TestSpec = { source: 'synth', synth: { shape: '', master: '', tenants: 2 }, warehouse: [{ size: 'xs' }], rounds: 4 };
const whole = (v: string) => (v === '' ? undefined : Math.max(1, Math.round(Number(v)) || 1));

function Field({ id, label, help, children }: { id: string; label: string; help?: ReactNode; children: ReactNode }) {
  return (
    <div className="space-y-1">
      <Label htmlFor={id}>{label}</Label>
      {children}
      {help && <p className="text-xs text-muted-foreground max-w-md">{help}</p>}
    </div>
  );
}

/** The optional flowthrough_test section: what flowthrough_test.py runs (a warehouse list is a sweep). */
export function TestStep({ state, patch }: { state: WizardState; patch: Patch }) {
  const t = state.test;
  const set = (p: Partial<TestSpec>) => patch({ test: { ...(t ?? STARTER), ...p } });
  const synth: Synth = t?.synth ?? STARTER.synth!;
  const setSynth = (p: Partial<Synth>) => set({ synth: { ...synth, ...p } });
  const gate: Partial<Gate> = t?.gate ?? {};
  const setGate = (k: keyof Gate, v: string) => {
    const next = { ...gate, [k]: v };
    const any = GATE_FIELDS.some((f) => next[f.key]);
    set({ gate: any ? ({ prediction: next.prediction ?? '', decision: next.decision ?? '', why_not_known: next.why_not_known ?? '' } as Gate) : undefined });
  };
  const ladder = t?.ladder;
  const setLadder = (p: Partial<Ladder>) => ladder && set({ ladder: { ...ladder, ...p } });
  const ladderOn = (on: boolean) => {
    if (on) {
      const start = synth.tenants ?? 2;
      const rest: Synth = { ...synth };
      delete rest.tenants; // a ladder gives the tenants
      set({ synth: rest, ladder: { start, target: start * 8, factor: 2, vary: 'tenants' }, warehouse: list.length ? list.slice(0, 1) : undefined });
    } else set({ synth: { ...synth, tenants: ladder?.start ?? 2 }, ladder: undefined });
  };
  const list: Choice[] = t?.warehouse === undefined ? [] : Array.isArray(t.warehouse) ? t.warehouse : [t.warehouse];
  const sizes = new Set(list.flatMap((w) => ('size' in w ? [w.size] : [])));
  const ids = list.flatMap((w) => ('id' in w ? [w.id] : []));
  const [idText, setIdText] = useState(ids.join(' ')); // as typed: a trailing space stays while the next id is typed
  const setWarehouses = (s: Set<string>, idText: string) => {
    const next: Choice[] = [
      ...WAREHOUSE_SIZES.filter((z) => s.has(z)).map((size) => ({ size })),
      ...idText.split(/[\s,]+/).filter(Boolean).map((id) => ({ id })),
    ];
    set({ warehouse: next.length ? next : undefined });
  };

  return (
    <div className="space-y-6">
      <div className="flex items-center gap-3">
        <Switch id="test-on" checked={!!t} onCheckedChange={(on) => patch({ test: on ? STARTER : undefined })} />
        <Label htmlFor="test-on">Add a test section (flowthrough_test)</Label>
      </div>
      <p className="text-sm text-muted-foreground max-w-3xl">
        Optional, and ignored by a production deployment. <code>flowthrough_test.py plan</code> shows what a test would
        make; <code>run</code> runs it one warehouse after another and writes each round&apos;s landing and silver
        seconds. Warehouses picked by size are found by name or made (and removed after) only when run is given --yes.
      </p>
      {t && (
        <div className="grid grid-cols-1 md:grid-cols-2 gap-6">
          <div className="md:col-span-2 space-y-3">
            <p className="text-sm font-medium">Gate: why this test runs (run refuses a test without it)</p>
            {GATE_FIELDS.map((f) => (
              <Field key={f.key} id={`test-gate-${f.key}`} label={f.label} help={f.help}>
                <Input id={`test-gate-${f.key}`} className="w-full max-w-3xl" value={gate[f.key] ?? ''} onChange={(e) => setGate(f.key, e.target.value)} />
              </Field>
            ))}
          </div>
          <Field id="test-source" label="Source" help="synth: generated tenants written as gateway change files (no source database). connection: the config's real source.">
            <Select
              value={t.source ?? 'synth'}
              onValueChange={(v) => (v === 'synth' ? set({ source: 'synth', synth }) : patch({ test: { ...t, source: 'connection', synth: undefined } }))}
            >
              <SelectTrigger id="test-source" className="w-60">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {TEST_SOURCES.map((s) => (
                  <SelectItem key={s} value={s}>
                    {s}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </Field>
          {(t.source ?? 'synth') === 'synth' && (
            <>
              <Field id="test-shape" label="Synth shape (TSV path or /Volumes/ path)">
                <Input id="test-shape" className="w-80" value={synth.shape} onChange={(e) => setSynth({ shape: e.target.value })} />
              </Field>
              <Field id="test-master" label="Synth master (catalog.schema)">
                <Input id="test-master" className="w-80" value={synth.master} onChange={(e) => setSynth({ master: e.target.value })} />
              </Field>
              <div className="md:col-span-2 flex items-center gap-3">
                <Switch id="test-ladder" checked={!!ladder} onCheckedChange={ladderOn} />
                <Label htmlFor="test-ladder">Grow the tenants step by step (a ladder on one warehouse)</Label>
              </div>
              {ladder ? (
                <>
                  <Field id="test-ladder-start" label="Ladder start (tenants)" help="Each step doubles the tenants up to the target.">
                    <Input
                      id="test-ladder-start"
                      className="w-40"
                      type="number"
                      min={1}
                      value={ladder.start}
                      onChange={(e) => setLadder({ start: whole(e.target.value) ?? 1 })}
                    />
                  </Field>
                  <Field id="test-ladder-target" label="Ladder target (tenants)">
                    <Input
                      id="test-ladder-target"
                      className="w-40"
                      type="number"
                      min={1}
                      value={ladder.target}
                      onChange={(e) => setLadder({ target: whole(e.target.value) ?? 1 })}
                    />
                  </Field>
                  <Field id="test-ladder-budget" label="Round budget, seconds (blank: the round minutes)" help="A step the fit predicts over it is recorded as predicted, not run.">
                    <Input
                      id="test-ladder-budget"
                      className="w-40"
                      type="number"
                      min={1}
                      value={ladder.budget_s ?? ''}
                      onChange={(e) => setLadder({ budget_s: whole(e.target.value) })}
                    />
                  </Field>
                </>
              ) : (
                <Field id="test-tenants" label="Synth tenants">
                  <Input
                    id="test-tenants"
                    className="w-40"
                    type="number"
                    min={1}
                    value={synth.tenants ?? ''}
                    onChange={(e) => setSynth({ tenants: whole(e.target.value) ?? 1 })}
                  />
                </Field>
              )}
              <Field id="test-gateways" label="Synth gateways (blank: by tables a gateway)">
                <Input
                  id="test-gateways"
                  className="w-40"
                  type="number"
                  min={1}
                  value={synth.gateways ?? ''}
                  onChange={(e) => setSynth({ gateways: whole(e.target.value) })}
                />
              </Field>
              <Field id="test-capture" label="Synth change files">
                <Select value={synth.capture ?? 'ct'} onValueChange={(v) => setSynth({ capture: v as Synth['capture'] })}>
                  <SelectTrigger id="test-capture" className="w-40">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {TEST_CAPTURES.map((c) => (
                      <SelectItem key={c} value={c}>
                        {c}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </Field>
            </>
          )}
          <Field
            id="test-wh"
            label={ladder ? 'Warehouse (a ladder runs on one)' : 'Warehouses (more than one: a sweep, one after another)'}
            help="Blank: the runner picks a running warehouse."
          >
            <div className="flex flex-wrap gap-3">
              {WAREHOUSE_SIZES.map((z) => (
                <label key={z} className="flex items-center gap-1 text-sm">
                  <Checkbox
                    aria-label={`warehouse ${z}`}
                    checked={sizes.has(z)}
                    onCheckedChange={(on) => {
                      const s = new Set<string>(sizes);
                      if (on) s.add(z);
                      else s.delete(z);
                      setWarehouses(s, idText);
                    }}
                  />
                  {z}
                </label>
              ))}
            </div>
            <Input
              id="test-wh"
              className="w-80"
              placeholder="or warehouse ids, space separated"
              value={idText}
              onChange={(e) => {
                setIdText(e.target.value);
                setWarehouses(sizes, e.target.value);
              }}
            />
          </Field>
          <Field id="test-rounds" label="Rounds a warehouse (the first builds silver)">
            <Input
              id="test-rounds"
              className="w-40"
              type="number"
              min={2}
              value={t.rounds ?? 4}
              onChange={(e) => set({ rounds: Math.max(2, whole(e.target.value) ?? 2) })}
            />
          </Field>
          <Field id="test-results" label="Results folder (optional, /Volumes/...)">
            <Input id="test-results" className="w-80" value={t.results ?? ''} onChange={(e) => set({ results: e.target.value || undefined })} />
          </Field>
          <div className="flex items-center gap-3">
            <Switch id="test-keep" checked={!!t.keep} onCheckedChange={(keep) => set({ keep: keep || undefined })} />
            <Label htmlFor="test-keep">Keep what the test makes</Label>
          </div>
        </div>
      )}
    </div>
  );
}
