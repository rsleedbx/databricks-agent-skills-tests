import { createApp, analytics, server, getExecutionContext, getWarehouseId } from '@databricks/appkit';
import type { Request, Response } from 'express';
import { BROWSABLE, REMOTE_QUERY_SQL, sourceQuery, checkName } from './introspect';
import type { Browsable, Hop } from './introspect';
import { summarizeTables } from '../shared/ftc/tables';
import type { TableRow } from '../shared/ftc/tables';
import { idleStopper } from './idle';
import {
  CATALOG_ACCESS_SQL,
  CONFIG_FILE,
  CREATE_SCHEMA_SQL,
  CREATE_VOLUME_SQL,
  SAVED_CONFIGS_SQL,
  VOLUME,
  backupName,
  checkCatalog,
  checkSchema,
  configPath,
  qualified,
  volumeDir,
} from './volume';
import { catalogAccess } from '../shared/ftc/destination';
import { parseConfigYaml } from '../shared/ftc/parse';
import { configView } from '../shared/ftc/config';

// The connection types a FlowThrough source can be; others (HTTP, MANAGED_POSTGRESQL, ...) are hidden.
const DATABASE_TYPES = new Set(['SQLSERVER', 'POSTGRESQL', 'MYSQL', 'ORACLE', 'JDBC']);
const IDLE_MINUTES = Number(process.env.IDLE_MINUTES ?? '30');
// 'none' (the bundle's default: an app env value can't be empty) hides the Estimate step.
const ESTIMATE_TABLE = ['', 'none'].includes(process.env.FT_ESTIMATE_TABLE ?? '') ? '' : (process.env.FT_ESTIMATE_TABLE ?? '');
const APP_NAME = process.env.DATABRICKS_APP_NAME ?? '';
// The bundle's plan job (notebooks/flowthrough_plan.py); the app's service principal has CAN_MANAGE_RUN on it.
const PLAN_JOB_ID = Number(process.env.FT_PLAN_JOB_ID ?? '0');
const HOST = (process.env.DATABRICKS_HOST ?? '').replace(/\/$/, '');

type Client = ReturnType<typeof getExecutionContext>['client'];

/** Runs one statement on the app's warehouse in the current execution context; rows as objects. */
async function runStatement(client: Client, statement: string, params: Record<string, string>) {
  const warehouse_id = await getWarehouseId();
  let r = await client.statementExecution.executeStatement({
    warehouse_id,
    statement,
    wait_timeout: '50s',
    on_wait_timeout: 'CONTINUE',
    parameters: Object.entries(params).map(([name, value]) => ({ name, value })),
  });
  const deadline = Date.now() + 100_000; // the Apps proxy cuts a request at 120 s
  while ((r.status?.state === 'PENDING' || r.status?.state === 'RUNNING') && Date.now() < deadline) {
    await new Promise((res) => setTimeout(res, 2000));
    r = await client.statementExecution.getStatement({ statement_id: r.statement_id ?? '' });
  }
  if (r.status?.state !== 'SUCCEEDED') {
    throw new Error(r.status?.error?.message ?? `statement ${r.status?.state ?? 'unknown'}`);
  }
  const cols = (r.manifest?.schema?.columns ?? []).map((c) => c.name ?? '');
  return (r.result?.data_array ?? []).map((row) => Object.fromEntries(cols.map((c, i) => [c, row[i]])));
}

function toTableRow(r: Record<string, unknown>): TableRow {
  return {
    schema_name: typeof r.schema_name === 'string' ? r.schema_name : '',
    table_name: typeof r.table_name === 'string' ? r.table_name : '',
    has_pk: Number(r.has_pk),
    ct_enabled: Number(r.ct_enabled),
    cdc_enabled: Number(r.cdc_enabled),
    can_read_changes: Number(r.can_read_changes),
    row_estimate: Number(r.row_estimate),
    column_count: Number(r.column_count),
  };
}


type Legacy = ReturnType<Client['toLegacyWorkspaceClient']>;

// Volume files through the Files API with the client's own credentials (the user's under asUser). Plain fetch: the
// SDK's files.upload doesn't send the body, and its download hands back a stream type of its own.
async function filesApi(w: Legacy, path: string, init: { method: 'GET' | 'PUT'; body?: string }) {
  const headers = new Headers(init.method === 'PUT' ? { 'Content-Type': 'application/octet-stream' } : {});
  await w.config.authenticate(headers);
  const host = await w.config.getHost();
  const url = new URL(`/api/2.0/fs/files${path.split('/').map(encodeURIComponent).join('/')}`, host);
  if (init.method === 'PUT') url.searchParams.set('overwrite', 'true');
  return fetch(url, { method: init.method, headers, body: init.body });
}

async function readFile(w: Legacy, path: string): Promise<string | undefined> {
  const r = await filesApi(w, path, { method: 'GET' });
  if (r.status === 404) return undefined;
  if (!r.ok) throw new Error(`read ${path}: ${r.status} ${(await r.text()).slice(0, 300)}`);
  return r.text();
}

async function writeFile(w: Legacy, path: string, text: string) {
  const r = await filesApi(w, path, { method: 'PUT', body: text });
  if (!r.ok) throw new Error(`write ${path}: ${r.status} ${(await r.text()).slice(0, 300)}`);
}

const runUrl = (runId: number) => (HOST ? `${HOST.startsWith('http') ? HOST : `https://${HOST}`}/jobs/runs/${runId}` : '');

function fail(res: Response, e: unknown) {
  res.status(400).json({ error: e instanceof Error ? e.message : String(e) });
}

createApp({
  plugins: [analytics(), server()],
  // No query cache: the one query file lists the user's schemas, and a schema Save just made must show as existing.
  cache: { enabled: false },
  onPluginsReady(appkit) {
    const idle = idleStopper({
      minutes: process.env.NODE_ENV === 'production' && APP_NAME ? IDLE_MINUTES : 0,
      // Outside a caller scope the client is the app's service principal, which needs CAN_MANAGE on this app.
      stopApp: async () => {
        await getExecutionContext().client.toLegacyWorkspaceClient().apps.stop({ name: APP_NAME });
      },
    });

    appkit.server.extend((app) => {
      app.use('/api/ftc', (_req, _res, next) => {
        idle.touch();
        next();
      });

      app.post('/api/ftc/ping', (_req, res) => {
        res.json({ ok: true });
      });

      app.get('/api/ftc/config', (_req, res) => {
        res.json({
          estimateTable: ESTIMATE_TABLE,
          idleMinutes: IDLE_MINUTES,
          appName: APP_NAME,
          browsable: BROWSABLE,
          // For the manual steps when Save or Run plan can't run from the app (links to the volume and the job).
          host: HOST ? (HOST.startsWith('http') ? HOST : `https://${HOST}`) : '',
          planJobId: PLAN_JOB_ID,
        });
      });

      // The signed-in user's database connections (catalog.connections:read scope).
      app.get('/api/ftc/connections', async (req: Request, res: Response) => {
        try {
          const out = await appkit.asUser(req).run(async () => {
            const client = getExecutionContext().client.toLegacyWorkspaceClient();
            const rows: { name: string; type: string; comment: string; readOnlyIntent: boolean }[] = [];
            for await (const c of client.connections.list({})) {
              const type = String(c.connection_type ?? '');
              if (!c.name || !DATABASE_TYPES.has(type)) continue;
              const opts = c.options ?? {};
              const intent = Object.entries(opts).some(
                ([k, v]) => k.toLowerCase().includes('applicationintent') && String(v).toLowerCase() === 'readonly',
              );
              rows.push({ name: c.name, type, comment: c.comment ?? '', readOnlyIntent: intent });
            }
            return rows.sort((a, b) => a.name.localeCompare(b.name));
          });
          res.json(out);
        } catch (e) {
          fail(res, e);
        }
      });

      // One browse hop through remote_query, as the user (USE CONNECTION is theirs). Not a query file: the connection
      // is the user's pick, so build-time type generation has no connection to DESCRIBE it against.
      app.post('/api/ftc/browse', async (req: Request, res: Response) => {
        try {
          const body = req.body as { connection?: string; type?: string; hop?: Hop; database?: string; schemas?: string[] };
          const type = String(body.type ?? '') as Browsable;
          if (!BROWSABLE.includes(type)) throw new Error(`browsing ${type} isn't supported yet`);
          const hop = body.hop ?? 'databases';
          if (!['databases', 'schemas', 'tables'].includes(hop)) throw new Error(`unknown hop ${hop}`);
          const q = sourceQuery(type, hop, body.database, body.schemas ?? []);
          const conn = checkName(String(body.connection ?? ''));
          const rows = await appkit
            .asUser(req)
            .run(() => runStatement(getExecutionContext().client, REMOTE_QUERY_SQL, { conn, db: q.database, q: q.query }));
          res.json(hop === 'tables' ? { rows, tables: summarizeTables(rows.map(toTableRow)) } : { rows });
        } catch (e) {
          fail(res, e);
        }
      });

      // The user's default catalog (the workspace default, as their warehouse session sees it) and, for a catalog,
      // whether they can create a schema in it.
      app.get('/api/ftc/destination', async (req: Request, res: Response) => {
        try {
          const out = await appkit.asUser(req).run(async () => {
            const client = getExecutionContext().client;
            const [d] = await runStatement(client, 'SELECT current_catalog() AS default_catalog', {});
            const defaultCatalog = String(d?.default_catalog ?? '');
            const catalog = checkCatalog((typeof req.query.catalog === 'string' ? req.query.catalog : '') || defaultCatalog);
            const [row] = await runStatement(client, CATALOG_ACCESS_SQL, { cat: catalog });
            return { defaultCatalog, catalog, ...catalogAccess(row) };
          });
          res.json(out);
        } catch (e) {
          fail(res, e);
        }
      });

      // Save: as the user, the silver schema and its flowthrough volume (both IF NOT EXISTS), the previous config
      // kept as flowthrough.<UTC time>.yaml, then the new flowthrough.yaml.
      app.post('/api/ftc/save', async (req: Request, res: Response) => {
        try {
          const body = req.body as { yaml?: string };
          const parsed = parseConfigYaml(String(body.yaml ?? ''));
          if (!parsed.config) throw new Error(`not a valid config: ${parsed.errors.join('; ')}`);
          const catalog = checkCatalog(configView(parsed.config).catalog);
          const schema = checkSchema(configView(parsed.config).schema);
          const out = await appkit.asUser(req).run(async () => {
            const client = getExecutionContext().client;
            await runStatement(client, CREATE_SCHEMA_SQL, { schema: qualified(catalog, schema) });
            await runStatement(client, CREATE_VOLUME_SQL, { volume: qualified(catalog, schema, VOLUME) });
            const w = client.toLegacyWorkspaceClient();
            const path = configPath(catalog, schema);
            const before = await readFile(w, path);
            let backup = '';
            if (before !== undefined) {
              backup = `${volumeDir(catalog, schema)}/${backupName(new Date())}`;
              await writeFile(w, backup, before);
            }
            await writeFile(w, path, String(body.yaml));
            return { path, backup };
          });
          res.json(out);
        } catch (e) {
          fail(res, e);
        }
      });

      // The saved configs the user can see: every volume named flowthrough (one information_schema query).
      app.get('/api/ftc/saved', async (req: Request, res: Response) => {
        try {
          const rows = await appkit.asUser(req).run(() => runStatement(getExecutionContext().client, SAVED_CONFIGS_SQL, {}));
          res.json(
            rows.map((r) => ({
              catalog: String(r.volume_catalog),
              schema: String(r.volume_schema),
              lastAltered: String(r.last_altered ?? ''),
              path: configPath(String(r.volume_catalog), String(r.volume_schema)),
            })),
          );
        } catch (e) {
          fail(res, e);
        }
      });

      // Load one saved config as the user: its text, the parsed config, or why it isn't valid.
      app.post('/api/ftc/load', async (req: Request, res: Response) => {
        try {
          const body = req.body as { catalog?: string; schema?: string };
          const path = configPath(String(body.catalog ?? ''), String(body.schema ?? ''));
          const text = await appkit.asUser(req).run(() => readFile(getExecutionContext().client.toLegacyWorkspaceClient(), path));
          if (text === undefined) throw new Error(`no ${CONFIG_FILE} in ${path.replace(`/${CONFIG_FILE}`, '')}`);
          const parsed = parseConfigYaml(text);
          res.json({ path, yaml: text, config: parsed.config ?? null, errors: parsed.errors });
        } catch (e) {
          fail(res, e);
        }
      });

      // Run plan: the user must be able to read the saved file (checked as them), then the app's service principal
      // starts the bundle's plan job (the repo's run notebook, from GitHub) on it. Apps have no OAuth scope for jobs, so the run can't be the user's own: it
      // runs as the job's run-as identity (the bundle's deployer).
      app.post('/api/ftc/plan', async (req: Request, res: Response) => {
        try {
          if (!PLAN_JOB_ID) throw new Error('no plan job: deploy the bundle (it sets FT_PLAN_JOB_ID)');
          const body = req.body as { catalog?: string; schema?: string };
          const path = configPath(String(body.catalog ?? ''), String(body.schema ?? ''));
          const text = await appkit.asUser(req).run(() => readFile(getExecutionContext().client.toLegacyWorkspaceClient(), path));
          if (text === undefined) throw new Error(`Save first: no ${path}`);
          const w = getExecutionContext().client.toLegacyWorkspaceClient();
          const started = await w.jobs.runNow({ job_id: PLAN_JOB_ID, job_parameters: { yaml_path: path } });
          const runId = Number(started.run_id);
          res.json({ runId, url: runUrl(runId) });
        } catch (e) {
          fail(res, e);
        }
      });

      // A plan run's state and, once it ends, the notebook's exit value (the plan summary and its checks as JSON).
      app.get('/api/ftc/plan/:runId', async (req: Request, res: Response) => {
        try {
          const w = getExecutionContext().client.toLegacyWorkspaceClient();
          const run = await w.jobs.getRun({ run_id: Number(req.params.runId) });
          if (run.job_id !== PLAN_JOB_ID) throw new Error('not a plan run');
          const life = String(run.state?.life_cycle_state ?? '');
          const result = String(run.state?.result_state ?? '');
          let output: unknown = null;
          let error = '';
          const task = run.tasks?.[0]?.run_id;
          if (['TERMINATED', 'INTERNAL_ERROR', 'SKIPPED'].includes(life) && task) {
            const o = await w.jobs.getRunOutput({ run_id: task });
            error = o.error ?? '';
            try {
              output = o.notebook_output?.result ? JSON.parse(o.notebook_output.result) : null;
            } catch {
              output = { summary: o.notebook_output?.result ?? '' };
            }
          }
          const ms = (a?: number, b?: number) => (a && b ? b - a : undefined);
          res.json({
            life,
            result,
            message: run.state?.state_message ?? '',
            url: run.run_page_url ?? runUrl(Number(req.params.runId)),
            seconds: (ms(run.start_time, run.end_time) ?? 0) / 1000,
            output,
            error,
          });
        } catch (e) {
          fail(res, e);
        }
      });

      // The estimate coefficients: key -> value, from FT_ESTIMATE_TABLE; empty when it isn't set. Not a query file:
      // AppKit type generation DESCRIBEs every query file at build time, and this table exists only where it was made.
      app.get('/api/ftc/coefficients', async (req: Request, res: Response) => {
        if (!ESTIMATE_TABLE) {
          res.json({});
          return;
        }
        try {
          const rows = await appkit
            .asUser(req)
            .run(() =>
              runStatement(getExecutionContext().client, 'SELECT key, value, unit, basis, source FROM IDENTIFIER(:t)', {
                t: ESTIMATE_TABLE,
              }),
            );
          res.json(
            Object.fromEntries(
              rows.map((r) => [
                String(r.key),
                { value: r.value === null ? null : Number(r.value), unit: r.unit, basis: r.basis, source: r.source ?? '' },
              ]),
            ),
          );
        } catch (e) {
          fail(res, e);
        }
      });
    });
  },
}).catch(console.error);
