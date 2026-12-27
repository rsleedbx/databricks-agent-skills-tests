import { createApp, analytics, server, getExecutionContext, getWarehouseId } from '@databricks/appkit';
import type { Request, Response } from 'express';
import { BROWSABLE, REMOTE_QUERY_SQL, sourceQuery, checkName } from './introspect';
import type { Browsable, Hop } from './introspect';
import { summarizeTables } from '../shared/ftc/tables';
import type { TableRow } from '../shared/ftc/tables';
import { idleStopper } from './idle';

// The connection types a FlowThrough source can be; others (HTTP, MANAGED_POSTGRESQL, ...) are hidden.
const DATABASE_TYPES = new Set(['SQLSERVER', 'POSTGRESQL', 'MYSQL', 'ORACLE', 'JDBC']);
const IDLE_MINUTES = Number(process.env.IDLE_MINUTES ?? '30');
// 'none' (the bundle's default: an app env value can't be empty) hides the Estimate step.
const ESTIMATE_TABLE = ['', 'none'].includes(process.env.FT_ESTIMATE_TABLE ?? '') ? '' : (process.env.FT_ESTIMATE_TABLE ?? '');
const APP_NAME = process.env.DATABRICKS_APP_NAME ?? '';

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

function fail(res: Response, e: unknown) {
  res.status(400).json({ error: e instanceof Error ? e.message : String(e) });
}

createApp({
  plugins: [analytics(), server()],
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
        res.json({ estimateTable: ESTIMATE_TABLE, idleMinutes: IDLE_MINUTES, appName: APP_NAME, browsable: BROWSABLE });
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
              runStatement(getExecutionContext().client, 'SELECT key, value, unit, basis FROM IDENTIFIER(:t)', { t: ESTIMATE_TABLE }),
            );
          res.json(
            Object.fromEntries(
              rows.map((r) => [String(r.key), { value: r.value === null ? null : Number(r.value), unit: r.unit, basis: r.basis }]),
            ),
          );
        } catch (e) {
          fail(res, e);
        }
      });
    });
  },
}).catch(console.error);
