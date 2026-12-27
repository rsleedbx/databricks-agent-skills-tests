import { useEffect, useMemo, useState } from 'react';
import {
  Alert,
  AlertDescription,
  Badge,
  Button,
  Checkbox,
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Skeleton,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@databricks/appkit-ui/react';
import type { WizardState } from '../../../shared/ftc/build';
import { api } from './api';
import type { SchemaRow, TableSummary } from './api';
import type { Patch } from './state';

const BROWSE_TYPE: Record<string, string> = { sqlserver: 'SQLSERVER', postgresql: 'POSTGRESQL' };

function Flag({ ok, yes, no }: { ok: boolean; yes: string; no: string }) {
  return ok ? <Badge variant="secondary">{yes}</Badge> : <Badge variant="destructive">{no}</Badge>;
}

export function TablesStep({ state, patch }: { state: WizardState; patch: Patch }) {
  const type = BROWSE_TYPE[state.sourceType];
  const [dbs, setDbs] = useState<string[] | null>(null);
  const [schemas, setSchemas] = useState<SchemaRow[] | null>(null);
  const [tables, setTables] = useState<TableSummary[] | null>(null);
  const [pattern, setPattern] = useState('');
  const [busy, setBusy] = useState('');
  const [error, setError] = useState('');

  const run = <T,>(label: string, p: Promise<T>, then: (v: T) => void) => {
    setBusy(label);
    setError('');
    p.then(then)
      .catch((e: Error) => setError(e.message))
      .finally(() => setBusy(''));
  };

  useEffect(() => {
    if (!type || !state.connection) return;
    run('databases', api.databases(state.connection, type), (r) => setDbs(r.rows.map((x) => x.database_name)));
    // Browse once a connection; the parent remounts this step when the connection changes.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const matching = useMemo(() => {
    if (!schemas) return [];
    let re: RegExp | null = null;
    try {
      re = pattern ? new RegExp(pattern) : null;
    } catch {
      re = null;
    }
    return schemas.filter((s) => (re ? re.test(s.schema_name) : true));
  }, [schemas, pattern]);

  const picked = new Set(state.schemas);
  const included = new Set(state.tables === '*' ? (tables ?? []).map((t) => t.table_name) : state.tables);
  const hot = new Set(state.hotTables);

  if (!type) {
    return (
      <Alert>
        <AlertDescription>
          Browsing {state.sourceType} isn&apos;t in this demo yet. The YAML step still writes a config; type the tenant
          schemas and tables there.
        </AlertDescription>
      </Alert>
    );
  }

  return (
    <div className="space-y-5">
      {error && (
        <Alert variant="destructive">
          <AlertDescription>{error}</AlertDescription>
        </Alert>
      )}

      <div className="space-y-2">
        <Label htmlFor="database">Database</Label>
        {!dbs && busy === 'databases' && <Skeleton className="h-9 w-72" />}
        {dbs && (
          <Select
            value={state.database || undefined}
            onValueChange={(database) => {
              patch({ database, schemas: [], tables: [], hotTables: [] });
              setTables(null);
              run('schemas', api.schemas(state.connection, type, database), (r) => setSchemas(r.rows));
            }}
          >
            <SelectTrigger id="database" className="w-72">
              <SelectValue placeholder="Choose a database" />
            </SelectTrigger>
            <SelectContent>
              {dbs.map((d) => (
                <SelectItem key={d} value={d}>
                  {d}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        )}
      </div>

      {busy === 'schemas' && <Skeleton className="h-24 w-full" />}
      {schemas && (
        <div className="space-y-2">
          <Label htmlFor="pattern">Tenant schemas (one schema a tenant)</Label>
          <div className="flex gap-2 items-center">
            <Input
              id="pattern"
              className="w-72"
              placeholder="regular expression, e.g. ^t0\d\d$"
              value={pattern}
              onChange={(e) => setPattern(e.target.value)}
            />
            <Button variant="outline" onClick={() => patch({ schemas: matching.map((s) => s.schema_name) })}>
              Select {matching.length} matching
            </Button>
            <Button variant="ghost" onClick={() => patch({ schemas: [] })}>
              Clear
            </Button>
            <span className="text-sm text-muted-foreground">{state.schemas.length} selected</span>
          </div>
          <div className="max-h-64 overflow-auto border rounded-md">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead className="w-10" />
                  <TableHead>Schema</TableHead>
                  <TableHead className="text-right">Tables</TableHead>
                  <TableHead className="text-right">CT on</TableHead>
                  <TableHead className="text-right">CDC on</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {matching.slice(0, 500).map((s) => (
                  <TableRow key={s.schema_name}>
                    <TableCell>
                      <Checkbox
                        aria-label={`tenant ${s.schema_name}`}
                        checked={picked.has(s.schema_name)}
                        onCheckedChange={(v) =>
                          patch({
                            schemas: v
                              ? [...state.schemas, s.schema_name]
                              : state.schemas.filter((x) => x !== s.schema_name),
                          })
                        }
                      />
                    </TableCell>
                    <TableCell>{s.schema_name}</TableCell>
                    <TableCell className="text-right">{Number(s.tables)}</TableCell>
                    <TableCell className="text-right">{Number(s.ct_tables)}</TableCell>
                    <TableCell className="text-right">{Number(s.cdc_tables)}</TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </div>
          <Button
            disabled={state.schemas.length === 0 || busy !== ''}
            onClick={() =>
              run('tables', api.tables(state.connection, type, state.database, state.schemas), (r) => {
                setTables(r.tables);
                const all = r.tables.filter((t) => t.tenants === state.schemas.length).map((t) => t.table_name);
                patch({ tables: all, hotTables: [] });
              })
            }
          >
            Load tables of {state.schemas.length} tenants
          </Button>
        </div>
      )}

      {busy === 'tables' && <Skeleton className="h-40 w-full" />}
      {tables && (
        <div className="space-y-2">
          <p className="text-sm text-muted-foreground">
            One row a table name across the {state.schemas.length} tenants. A table missing from some tenants starts
            unselected. Mark the tables that need seconds-level latency as hot (one AUTO CDC flow each).
          </p>
          <div className="max-h-96 overflow-auto border rounded-md">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead className="w-10">Include</TableHead>
                  <TableHead className="w-10">Hot</TableHead>
                  <TableHead>Table</TableHead>
                  <TableHead className="text-right">Tenants</TableHead>
                  <TableHead>Key</TableHead>
                  <TableHead>Change capture</TableHead>
                  <TableHead>Grant</TableHead>
                  <TableHead className="text-right">Rows (all tenants)</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {tables.map((t) => (
                  <TableRow key={t.table_name}>
                    <TableCell>
                      <Checkbox
                        aria-label={`include ${t.table_name}`}
                        checked={included.has(t.table_name)}
                        onCheckedChange={(v) => {
                          const next = v ? [...included, t.table_name] : [...included].filter((x) => x !== t.table_name);
                          patch({ tables: next, hotTables: state.hotTables.filter((h) => next.includes(h)) });
                        }}
                      />
                    </TableCell>
                    <TableCell>
                      <Checkbox
                        aria-label={`hot ${t.table_name}`}
                        disabled={!included.has(t.table_name)}
                        checked={hot.has(t.table_name)}
                        onCheckedChange={(v) =>
                          patch({
                            hotTables: v ? [...state.hotTables, t.table_name] : state.hotTables.filter((x) => x !== t.table_name),
                          })
                        }
                      />
                    </TableCell>
                    <TableCell className="font-mono text-xs">{t.table_name}</TableCell>
                    <TableCell className="text-right">{t.tenants}</TableCell>
                    <TableCell>
                      <Flag ok={t.all_pk} yes="primary key" no="no key" />
                    </TableCell>
                    <TableCell>
                      {t.all_ct ? <Badge variant="secondary">CT</Badge> : null}
                      {t.all_cdc ? <Badge variant="secondary">CDC</Badge> : null}
                      {!t.all_ct && !t.all_cdc ? <Badge variant="destructive">off</Badge> : null}
                    </TableCell>
                    <TableCell>
                      <Flag ok={t.all_readable} yes="ok" no="missing" />
                    </TableCell>
                    <TableCell className="text-right">{t.rows.toLocaleString()}</TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </div>
          <p className="text-xs text-muted-foreground">
            Grant: SQL Server VIEW CHANGE TRACKING for the connection&apos;s login; PostgreSQL SELECT. Key: tables
            without one need CDC (capture: auto picks it).
          </p>
        </div>
      )}
    </div>
  );
}
