import { useEffect, useState } from 'react';
import {
  Alert,
  AlertDescription,
  AlertTitle,
  Badge,
  Button,
  Label,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
  Textarea,
} from '@databricks/appkit-ui/react';
import { RUN_NOTEBOOK_URL, buildConfig, configYaml } from '../../../shared/ftc/build';
import type { WizardState } from '../../../shared/ftc/build';
import { configErrors } from '../../../shared/ftc/config';
import { api } from './api';
import type { AppConfig, PlanRun } from './api';
import { ExtraYaml } from './OpenSaved';
import { configPath } from '../../../shared/ftc/saved';

const savedPath = (catalog: string, schema: string) => {
  try {
    return configPath(catalog, schema);
  } catch {
    return '';
  }
};

/** The file this config was last saved to or opened from, with the text it had then. */
export interface SavedFile {
  path: string;
  yaml: string;
}

function download(name: string, text: string) {
  const url = URL.createObjectURL(new Blob([text], { type: 'text/yaml' }));
  const a = document.createElement('a');
  a.href = url;
  a.download = name;
  a.click();
  URL.revokeObjectURL(url);
}

function CopyButton({ text, label }: { text: string; label: string }) {
  const [done, setDone] = useState(false);
  return (
    <Button
      variant="outline"
      onClick={() =>
        void navigator.clipboard.writeText(text).then(() => {
          setDone(true);
          setTimeout(() => setDone(false), 1500);
        })
      }
    >
      {done ? 'Copied' : label}
    </Button>
  );
}

export function OutputStep({
  state,
  saved,
  extra,
  onSaved,
}: {
  state: WizardState;
  saved: SavedFile | null;
  extra: string;
  onSaved: (f: SavedFile) => void;
}) {
  const config = buildConfig(state);
  const errors = configErrors(config);
  const yaml = configYaml(config);
  const here = savedPath(state.catalog, state.schema);
  const current = !!saved && saved.path === here && saved.yaml === yaml;

  return (
    <div className="space-y-4">
      {errors.length > 0 ? (
        <Alert variant="destructive">
          <AlertTitle>Not valid yet</AlertTitle>
          <AlertDescription>
            <ul className="list-disc pl-4">
              {errors.map((e) => (
                <li key={e}>{e}</li>
              ))}
            </ul>
          </AlertDescription>
        </Alert>
      ) : (
        <Alert>
          <AlertTitle>Valid FlowThrough config</AlertTitle>
          <AlertDescription>Checked against flowthrough.schema.json (v1: a Lakeflow pipeline spec, connector_type FLOWTHROUGH).</AlertDescription>
        </Alert>
      )}
      <div className="space-y-2">
        <Label htmlFor="yaml">flowthrough.yaml</Label>
        <Textarea id="yaml" readOnly className="font-mono text-xs h-80" value={yaml} />
        <div className="flex gap-2">
          <CopyButton text={yaml} label="Copy YAML" />
          <Button variant="outline" onClick={() => download('flowthrough.yaml', yaml)}>
            Download YAML
          </Button>
        </div>
      </div>
      {extra && <ExtraYaml yaml={extra} />}
      <SaveAndPlan yaml={yaml} valid={errors.length === 0} here={here} current={current} saved={saved} onSaved={onSaved} state={state} />
    </div>
  );
}

const DONE = ['TERMINATED', 'INTERNAL_ERROR', 'SKIPPED'];

/** Save to the destination schema's flowthrough volume (as the user), then Run plan on the saved file. */
function SaveAndPlan({
  yaml,
  valid,
  here,
  current,
  saved,
  onSaved,
  state,
}: {
  yaml: string;
  valid: boolean;
  here: string;
  current: boolean;
  saved: SavedFile | null;
  onSaved: (f: SavedFile) => void;
  state: WizardState;
}) {
  const [busy, setBusy] = useState('');
  const [error, setError] = useState('');
  const [backup, setBackup] = useState('');
  const [runId, setRunId] = useState(0);
  const [run, setRun] = useState<PlanRun | null>(null);
  // Where the app can't write the volume or start the job (a space without the files scope, no grant), the same
  // steps by hand: these show after the first failure.
  const [saveFailed, setSaveFailed] = useState(false);
  const [cfg, setCfg] = useState<AppConfig | null>(null);

  useEffect(() => {
    api.config().then(setCfg).catch(() => setCfg(null));
  }, []);

  useEffect(() => {
    if (!runId) return;
    let stop = false;
    const poll = () => {
      api
        .planRun(runId)
        .then((r) => {
          if (stop) return;
          setRun(r);
          if (!DONE.includes(r.life)) setTimeout(poll, 5000);
        })
        .catch((e: Error) => !stop && setError(e.message));
    };
    poll();
    return () => {
      stop = true;
    };
  }, [runId]);

  const save = () => {
    setBusy('save');
    setError('');
    api
      .save(yaml)
      .then((r) => {
        setBackup(r.backup);
        onSaved({ path: r.path, yaml });
      })
      .catch((e: Error) => {
        setError(e.message);
        setSaveFailed(true);
      })
      .finally(() => setBusy(''));
  };
  const plan = () => {
    setBusy('plan');
    setError('');
    setRun(null);
    setRunId(0);
    api
      .plan(state.catalog, state.schema)
      .then((r) => setRunId(r.runId))
      .catch((e: Error) => setError(e.message))
      .finally(() => setBusy(''));
  };
  const running = !!runId && (!run || !DONE.includes(run.life));

  return (
    <div className="space-y-3 border rounded-md p-3">
      <div className="flex gap-2 items-center flex-wrap">
        <Button disabled={!valid || busy !== ''} onClick={save}>
          {busy === 'save' ? 'Saving' : 'Save'}
        </Button>
        <span className="text-sm font-mono">{here}</span>
        {current ? (
          <Badge variant="secondary">saved</Badge>
        ) : saved ? (
          <Badge variant="outline">unsaved changes</Badge>
        ) : null}
      </div>
      <p className="text-xs text-muted-foreground">
        Save creates the schema {state.catalog}.{state.schema} and its volume flowthrough if they don&apos;t exist (as
        you), keeps the previous file as flowthrough.&lt;UTC time&gt;.yaml, and writes flowthrough.yaml.
        {backup && ` Previous version: ${backup}.`}
      </p>
      <div className="flex gap-2 items-center flex-wrap">
        <Button variant="outline" disabled={!current || busy !== '' || running} onClick={plan}>
          {busy === 'plan' ? 'Starting' : running ? 'Running plan' : 'Run plan'}
        </Button>
        <span className="text-sm text-muted-foreground">
          plan(check=True) on the saved file, a serverless job run (read-only on the source).
        </span>
        <Badge variant="outline">Deploy: coming</Badge>
      </div>
      {!current && <p className="text-xs text-muted-foreground">Save first: Run plan reads the saved file.</p>}
      {error && (
        <Alert variant="destructive">
          <AlertDescription>{error}</AlertDescription>
        </Alert>
      )}
      {saveFailed && !current && (
        <ManualSave yaml={yaml} catalog={state.catalog} schema={state.schema} path={here} host={cfg?.host ?? ''} onDone={() => onSaved({ path: here, yaml })} />
      )}
      <RunElsewhere catalog={state.catalog} schema={state.schema} host={cfg?.host ?? ''} jobId={cfg?.planJobId ?? 0} />
      {run && <PlanResult run={run} />}
    </div>
  );
}

const ident = (...parts: string[]) => parts.map((p) => `\`${p.replace(/`/g, '``')}\``).join('.');

/** Save by hand: the schema and volume as SQL, the file through Catalog Explorer's upload. */
function ManualSave({
  yaml,
  catalog,
  schema,
  path,
  host,
  onDone,
}: {
  yaml: string;
  catalog: string;
  schema: string;
  path: string;
  host: string;
  onDone: () => void;
}) {
  const sql = `CREATE SCHEMA IF NOT EXISTS ${ident(catalog, schema)};\nCREATE VOLUME IF NOT EXISTS ${ident(catalog, schema, 'flowthrough')};`;
  const volumeUrl = host ? `${host}/explore/data/volumes/${encodeURIComponent(catalog)}/${encodeURIComponent(schema)}/flowthrough` : '';
  return (
    <Alert>
      <AlertTitle>Save it yourself</AlertTitle>
      <AlertDescription>
        <ol className="list-decimal pl-4 space-y-2 text-sm">
          <li>
            <Button variant="outline" size="sm" onClick={() => download('flowthrough.yaml', yaml)}>
              Download YAML
            </Button>
          </li>
          <li>
            If the schema or volume doesn&apos;t exist, run this in the SQL editor:
            <Textarea aria-label="Schema and volume SQL" readOnly className="font-mono text-xs h-14 mt-1" value={sql} />
            <CopyButton text={sql} label="Copy SQL" />
          </li>
          <li>
            Upload the file as <span className="font-mono">{path}</span>:{' '}
            {volumeUrl ? (
              <a className="underline" href={volumeUrl} target="_blank" rel="noreferrer">
                the volume in Catalog Explorer
              </a>
            ) : (
              'Catalog Explorer → the schema → Volumes → flowthrough'
            )}{' '}
            → Upload to this volume.
          </li>
          <li>
            <Button size="sm" onClick={onDone}>
              I uploaded it
            </Button>{' '}
            (then Run plan reads it).
          </li>
        </ol>
      </AlertDescription>
    </Alert>
  );
}

/** The same plan without the Run plan button: one notebook for every run, given only the saved file's catalog and
 *  schema (it reads /Volumes/<catalog>/<schema>/flowthrough/flowthrough.yaml), so nothing is copied into it. */
function RunElsewhere({ catalog, schema, host, jobId }: { catalog: string; schema: string; host: string; jobId: number }) {
  const params = `catalog = ${catalog}, schema = ${schema}`;
  const cli = jobId
    ? `databricks jobs run-now --json '{"job_id": ${jobId}, "job_parameters": {"catalog": "${catalog}", "schema": "${schema}"}}' -p <profile>`
    : '';
  return (
    <div className="space-y-2 text-sm">
      <Label>Or run it yourself (after Save)</Label>
      <p className="text-xs text-muted-foreground">
        Every run is the same notebook,{' '}
        <a className="underline" href={RUN_NOTEBOOK_URL} target="_blank" rel="noreferrer">
          flowthrough_run
        </a>
        ; only its parameters change: <span className="font-mono">{params}</span>.
      </p>
      <ul className="list-disc pl-4 text-xs space-y-1">
        {jobId > 0 && host && (
          <li>
            <a className="underline" href={`${host}/jobs/${jobId}`} target="_blank" rel="noreferrer">
              The plan job
            </a>{' '}
            → Run now&apos;s arrow → Run now with different settings → <span className="font-mono">{params}</span> → Run.
          </li>
        )}
        <li>
          A Git folder of the repo: open skills/lfc-log-silver/notebooks/flowthrough_run, fill the widgets{' '}
          <span className="font-mono">{params}</span>, Run all.
        </li>
        {cli && <li>The CLI (copy):</li>}
      </ul>
      {cli && (
        <div className="flex gap-2 items-start">
          <Textarea aria-label="Plan CLI command" readOnly className="font-mono text-xs h-14" value={cli} />
          <CopyButton text={cli} label="Copy command" />
        </div>
      )}
    </div>
  );
}

function PlanResult({ run }: { run: PlanRun }) {
  const done = DONE.includes(run.life);
  const checks = run.output?.checks ?? [];
  return (
    <div className="space-y-2">
      <div className="flex gap-2 items-center text-sm">
        <Badge variant={run.result === 'SUCCESS' ? 'secondary' : done ? 'destructive' : 'outline'}>
          {run.result || run.life}
        </Badge>
        {done && run.seconds > 0 && <span>{Math.round(run.seconds)} s</span>}
        <a className="underline" href={run.url} target="_blank" rel="noreferrer">
          run page
        </a>
        {run.output?.failed !== undefined && <span>{run.output.failed} checks failed</span>}
      </div>
      {(run.error || (done && run.result !== 'SUCCESS' && run.message)) && (
        <Alert variant="destructive">
          <AlertDescription>{run.error || run.message}</AlertDescription>
        </Alert>
      )}
      {checks.length > 0 && (
        <div className="max-h-72 overflow-auto border rounded-md">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead className="w-20">Status</TableHead>
                <TableHead>Check</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {checks.map((c) => (
                <TableRow key={`${c.status}:${c.check}`}>
                  <TableCell>
                    <Badge variant={c.status === 'FAIL' ? 'destructive' : c.status === 'PASS' ? 'secondary' : 'outline'}>
                      {c.status}
                    </Badge>
                  </TableCell>
                  <TableCell className="text-xs">{c.check}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </div>
      )}
      {run.output?.summary && (
        <Textarea aria-label="Plan summary" readOnly className="font-mono text-xs h-64" value={run.output.summary} />
      )}
    </div>
  );
}
