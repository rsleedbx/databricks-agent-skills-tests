import type { ReactNode } from 'react';
import {
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Switch,
} from '@databricks/appkit-ui/react';
import type { WizardState } from '../../../shared/ftc/build';
import { BULK_METHODS, CAPTURES, MAX_FLOWS_PER_PIPELINE, MODES, READ_FROM, ROUTES, SNAPSHOTS } from '../../../shared/ftc/config';
import type { Patch } from './state';

function Choice<T extends string>({
  id,
  label,
  value,
  options,
  onChange,
  help,
}: {
  id: string;
  label: string;
  value: T;
  options: readonly T[];
  onChange: (v: T) => void;
  help: ReactNode;
}) {
  return (
    <div className="space-y-1">
      <Label htmlFor={id}>{label}</Label>
      <Select value={value} onValueChange={(v) => onChange(v as T)}>
        <SelectTrigger id={id} className="w-60">
          <SelectValue />
        </SelectTrigger>
        <SelectContent>
          {options.map((o) => (
            <SelectItem key={o} value={o}>
              {o}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
      <p className="text-xs text-muted-foreground max-w-md">{help}</p>
    </div>
  );
}

const num = (v: string) => (v === '' ? undefined : Number(v));

const MODE_CHOICES = ['none', ...MODES] as const;
type ModeChoice = (typeof MODE_CHOICES)[number];

export function OptionsStep({ state, patch }: { state: WizardState; patch: Patch }) {
  return (
    <div className="grid grid-cols-1 md:grid-cols-2 gap-6">
      <div className="md:col-span-2">
        <Choice<ModeChoice>
          id="mode"
          label="Mode: each table's method"
          value={state.mode ?? 'none'}
          options={MODE_CHOICES}
          onChange={(m) => patch({ mode: m === 'none' ? undefined : m })}
          help={
            <>
              auto_cdc: every table on AUTO CDC (latency first). merge: every table on MERGE rounds with the bulk method
              below (cost first). hybrid: a table every tenant has on AUTO CDC, the rest (one a tenant added, a table only
              one tenant has) on MERGE rounds. none: MERGE rounds, AUTO CDC only for the tables marked hot. A table&apos;s
              own method on the Tables step overrides the mode.
            </>
          }
        />
      </div>
      <Choice
        id="capture"
        label="Change capture"
        value={state.capture}
        options={CAPTURES}
        onChange={(capture) => patch({ capture })}
        help="ct: change tracking (light on the source, needs a primary key). cdc: change data capture. auto: CT for keyed tables, CDC for the rest."
      />
      <Choice
        id="read_from"
        label="Snapshots read from"
        value={state.readFrom}
        options={READ_FROM}
        onChange={(readFrom) => patch({ readFrom })}
        help="secondary needs ApplicationIntent=ReadOnly on the connection plus AG read-only routing (a listener). Change tracking is always read on the primary."
      />
      <Choice
        id="snapshot"
        label="Snapshot reader"
        value={state.snapshot}
        options={SNAPSHOTS}
        onChange={(snapshot) => patch({ snapshot })}
        help="qbc: the gateway's newer reader (keeps ApplicationIntent). flowthrough: FlowThrough's own copy over the connection. gateway: the older reader (always the primary)."
      />
      <Choice
        id="route"
        label="Transport"
        value={state.route}
        options={ROUTES}
        onChange={(route) => patch({ route })}
        help="gateway: a separate Lakeflow Connect gateway with FlowThrough's own task. integrated_cdc: an integrated CDC pipeline whose validate-only updates run only its gateway. debezium_zerobus: Debezium Server pushing through Zerobus. crdb_changefeed: CockroachDB changefeed files."
      />
      {(state.route === 'gateway' || state.route === 'integrated_cdc') && (
        <div className="space-y-1">
          <Label htmlFor="tpg">Tables a gateway (blank: the measured default)</Label>
          <Input
            id="tpg"
            className="w-60"
            type="number"
            value={state.tablesPerGateway ?? ''}
            onChange={(e) => patch({ tablesPerGateway: num(e.target.value) })}
          />
        </div>
      )}
      <div className="space-y-1">
        <Label htmlFor="round">Bulk round, minutes</Label>
        <Input
          id="round"
          className="w-60"
          type="number"
          min={1}
          value={state.roundMinutes}
          onChange={(e) => patch({ roundMinutes: Math.max(1, Number(e.target.value) || 1) })}
        />
      </div>
      <Choice
        id="bulk"
        label="Bulk tier method"
        value={state.bulkMethod}
        options={BULK_METHODS}
        onChange={(bulkMethod) => patch({ bulkMethod })}
        help="merge_round: MERGE every round (throughput, cheapest at volume). merge_changed: only tables that changed. view: nothing stored."
      />
      <div className="space-y-1">
        <Label htmlFor="history">Keep history (every version)</Label>
        <div>
          <Switch id="history" checked={state.history} onCheckedChange={(history) => patch({ history })} />
        </div>
      </div>
      <div className="space-y-1">
        <Label htmlFor="flows">Hot tier: AUTO CDC flows a pipeline</Label>
        <Input
          id="flows"
          className="w-60"
          type="number"
          min={1}
          value={state.flowsPerPipeline}
          onChange={(e) =>
            patch({ flowsPerPipeline: Math.max(1, Number(e.target.value) || 1) })
          }
        />
        <p className="text-xs text-muted-foreground max-w-md">
          {state.hotTables.length} hot tables picked. A continuous pipeline works through its flows one micro-batch at a
          time, so latency grows with flows a pipeline; keep it at 10 or fewer for seconds (the Estimate step shows the
          measured rate). Capped at {MAX_FLOWS_PER_PIPELINE} a pipeline by default (flowthrough.hot.max_flows_per_pipeline):
          below 25 tables a continuous pipeline, per Databricks&apos; scalability guideline (Best Practices - Building
          ISV Integrations, p. 32); more hot tables make more pipelines.
        </p>
      </div>
      <div className="space-y-1">
        <Label htmlFor="freshness">Hot tier: target freshness (Beta, optional)</Label>
        <Input
          id="freshness"
          className="w-60"
          placeholder="e.g. 5s"
          value={state.targetFreshness ?? ''}
          onChange={(e) => patch({ targetFreshness: e.target.value || undefined })}
        />
      </div>
      <div className="space-y-1">
        <Label htmlFor="maxdbu">Stop the plan above this many DBU an hour (optional)</Label>
        <Input
          id="maxdbu"
          className="w-60"
          type="number"
          value={state.maxDbuPerHour ?? ''}
          onChange={(e) => patch({ maxDbuPerHour: num(e.target.value) })}
        />
      </div>
    </div>
  );
}
