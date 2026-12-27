import type { TableSummary } from '../../../shared/ftc/tables';

export interface Connection {
  name: string;
  type: string;
  comment: string;
  readOnlyIntent: boolean;
}

export interface AppConfig {
  estimateTable: string;
  idleMinutes: number;
  appName: string;
  browsable: string[];
}

export interface Coefficient {
  value: number | null;
  unit: string;
  basis: string;
}

export interface SchemaRow {
  schema_name: string;
  tables: string;
  ct_tables: string;
  cdc_tables: string;
}

async function call<T>(path: string, body?: unknown): Promise<T> {
  const r = await fetch(path, body === undefined ? undefined : { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
  const j: unknown = await r.json();
  if (!r.ok) {
    const msg = typeof j === 'object' && j !== null && 'error' in j ? String((j as { error: unknown }).error) : r.statusText;
    throw new Error(msg);
  }
  return j as T;
}

export const api = {
  config: () => call<AppConfig>('/api/ftc/config'),
  connections: () => call<Connection[]>('/api/ftc/connections'),
  coefficients: () => call<Record<string, Coefficient>>('/api/ftc/coefficients'),
  databases: (connection: string, type: string) =>
    call<{ rows: { database_name: string }[] }>('/api/ftc/browse', { connection, type, hop: 'databases' }),
  schemas: (connection: string, type: string, database: string) =>
    call<{ rows: SchemaRow[] }>('/api/ftc/browse', { connection, type, hop: 'schemas', database }),
  tables: (connection: string, type: string, database: string, schemas: string[]) =>
    call<{ tables: TableSummary[] }>('/api/ftc/browse', { connection, type, hop: 'tables', database, schemas }),
  ping: () => fetch('/api/ftc/ping', { method: 'POST' }).catch(() => undefined),
};

export type { TableSummary };
