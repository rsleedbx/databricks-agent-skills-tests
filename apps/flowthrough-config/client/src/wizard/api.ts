import type { TableSummary } from '../../../shared/ftc/tables';
import type { FlowthroughConfig } from '../../../shared/ftc/config';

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
  host: string;
  planJobId: number;
}

export interface Coefficient {
  value: number | null;
  unit: string;
  basis: string;
  source: string; // where the number came from (the runs it was fitted on)
}

export interface SchemaRow {
  schema_name: string;
  tables: string;
  ct_tables: string;
  cdc_tables: string;
}

export interface Destination {
  defaultCatalog: string;
  catalog: string;
  canCreate: boolean;
  basis: string;
}

export interface SavedConfig {
  catalog: string;
  schema: string;
  lastAltered: string;
  path: string;
}

export interface LoadedConfig {
  path: string;
  yaml: string;
  config: FlowthroughConfig | null;
  errors: string[];
}

export interface PlanCheck {
  status: 'PASS' | 'FAIL' | 'NOTE';
  check: string;
}

export interface PlanRun {
  life: string;
  result: string;
  message: string;
  url: string;
  seconds: number;
  output: { summary?: string; checks?: PlanCheck[]; failed?: number } | null;
  error: string;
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
  destination: (catalog = '') =>
    call<Destination>(`/api/ftc/destination${catalog ? `?catalog=${encodeURIComponent(catalog)}` : ''}`),
  save: (yaml: string) => call<{ path: string; backup: string }>('/api/ftc/save', { yaml }),
  saved: () => call<SavedConfig[]>('/api/ftc/saved'),
  load: (catalog: string, schema: string) => call<LoadedConfig>('/api/ftc/load', { catalog, schema }),
  plan: (catalog: string, schema: string) => call<{ runId: number; url: string }>('/api/ftc/plan', { catalog, schema }),
  planRun: (runId: number) => call<PlanRun>(`/api/ftc/plan/${runId}`),
  ping: () => fetch('/api/ftc/ping', { method: 'POST' }).catch(() => undefined),
};

export type { TableSummary };
