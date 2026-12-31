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
import { OVERRIDES, derivedMethods, overrideOf, withOverride } from '../../../shared/ftc/build';
import type { DerivedMethod, Override, WizardState } from '../../../shared/ftc/build';
import { MODES } from '../../../shared/ftc/config';
import { api } from './api';
import type { SchemaRow, TableSummary } from './api';
import type { Patch } from './state';

const BROWSE_TYPE: Record<string, string> = { sqlserver: 'SQLSERVER', postgresql: 'POSTGRESQL' };

function Flag({ ok, yes, no }: { ok: boolean; yes: string; no: string }) {
  return ok ? <Badge variant="secondary">{yes}</Badge> : <Badge variant="destructive">{no}</Badge>;
}

/** The mode, also on the FlowThrough options step: here so each table's derived method shows as it is picked. */
function ModePick({ state, patch }: { state: WizardState; patch: Patch }) {
  return (
    <div className="flex gap-2 items-center">
      <Label htmlFor="tables-mode">Mode</Label>
      <Select value={state.mode ?? 'none'} onValueChange={(m) => patch({ mode: m === 'none' ? undefined : (m as (typeof MODES)[number]) })}>
        <SelectTrigger id="tables-mode" className="w-40">
          <SelectValue />
        </SelectTrigger>
        <SelectContent>
          {['none', ...MODES].map((m) => (
            <SelectItem key={m} value={m}>
              {m}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
      <span className="text-xs text-muted-foreground">auto_cdc, merge or hybrid sets every table&apos;s method; a table&apos;s own pick overrides it.</span>
    </div>
  );
}

function MethodCell({ state, patch, table, derived, disabled }: { state: WizardState; patch: Patch; table: string; derived?: DerivedMethod; disabled: boolean }) {
  return (
    <div className="flex gap-2 items-center">
      <Select value={overrideOf(state, table)} disabled={disabled} onValueChange={(o) => patch(withOverride(state, table, o as Override))}>
        <SelectTrigger aria-label={`method ${table}`} className="w-36">
          <SelectValue />
        </SelectTrigger>
        <SelectContent>
          {OVERRIDES.map((o) => (
            <SelectItem key={o} value={o}>
              {o}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
      {derived && (
        <Badge variant={derived.method === 'auto_cdc' ? 'default' : 'secondary'} title={derived.why}>
          {derived.method}
        </Badge>
      )}
    </div>
  );
}

export function TablesStep({ state, patch }: { state: WizardState; patch: Patch }) {
  const type = BROWSE_TYPE[state.sourceType];
  const [dbs, setDbs] = useState<string[] | null>(null);
  const [schemas, setSchemas] = useState<SchemaRow[] | null>(null);
  const [tables, setTables] = useState<TableSummary[] | null>(null);
  const [pattern, setPattern] = useState('');
  const [busy, setBusy] = useState('');
  const [error, setError] = useState('');

  const run = <T,>(label: string, p: Promise<T>, then: (v: T) => void, hint = '') => {
    setBusy(label);
    setError('');
    p.then(then)
      .catch((e: Error) =>
        setError(hint && e.message.includes('FAILED_JDBC.CONNECTION') ? `${hint} (${e.message})` : e.message)
      )
      .finally(() => setBusy(''));
  };

  useEffect(() => {
    if (!type || !state.connection) return;
    run('databases', api.databases(state.connection, type), (r) => setDbs(r.rows.map((x) => x.database_name)));
    // A config opened from a volume (or coming back to this step) already names the database, tenants and tables:
    // list them again without resetting the selection.
    if (state.database) {
      api
        .schemas(state.connection, type, state.database)
        .then((r) => setSchemas(r.rows))
        .catch((e: Error) => setError(e.message));
    }
    if (state.database && state.schemas.length > 0) {
      run('tables', api.tables(state.connection, type, state.database, state.schemas), (r) => setTables(r.tables));
    }
    // Browse once a connection; the parent remounts this step when the connection changes or a config is opened.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const browse = (database: string) => {
    patch({ database, schemas: [], tables: [], hotTables: [] });
    setTables(null);
    setSchemas(null);
    run(
      'schemas',
      api.schemas(state.connection, type, database),
      (r) => setSchemas(r.rows),
      `The connection's user can't connect to database ${database}: check the name and its CONNECT grant.`
    );
  };
  const [typedDb, setTypedDb] = useState('');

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
  // A new tenant set invalidates the loaded tables: their tenant counts and the selection came from the old one.
  const pickSchemas = (schemas: string[]) => {
    setTables(null);
    patch({ schemas, tables: [], hotTables: [] });
  };
  const included = new Set(state.tables === '*' ? (tables ?? []).map((t) => t.table_name) : state.tables);
  const derived = new Map(derivedMethods(state).map((m) => [m.table, m]));

  if (!type) {
    return <ManualTables state={state} patch={patch} />;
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
          <Select value={state.database || undefined} onValueChange={browse}>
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
        {type === 'POSTGRESQL' && (
          <>
            <p className="text-sm text-muted-foreground">
              PostgreSQL: the list comes from pg_database, read as the connection&apos;s user in the postgres database.
              If that user can&apos;t connect to postgres, or a database is missing, type its name.
            </p>
            <div className="flex gap-2 items-center">
              <Input
                id="typed-database"
                aria-label="Database name"
                className="w-72"
                placeholder="database name"
                value={typedDb}
                onChange={(e) => setTypedDb(e.target.value.trim())}
              />
              <Button variant="outline" disabled={!typedDb || busy !== ''} onClick={() => browse(typedDb)}>
                Browse {typedDb || 'database'}
              </Button>
            </div>
          </>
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
            <Button variant="outline" onClick={() => pickSchemas(matching.map((s) => s.schema_name))}>
              Select {matching.length} matching
            </Button>
            <Button variant="ghost" onClick={() => pickSchemas([])}>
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
                          pickSchemas(
                            v ? [...state.schemas, s.schema_name] : state.schemas.filter((x) => x !== s.schema_name)
                          )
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
                // With a mode, a table only some tenants have is a mode's case: picked too. Without one, as before.
                const all = r.tables.filter((t) => state.mode || t.tenants === state.schemas.length).map((t) => t.table_name);
                const tableTenants = Object.fromEntries(r.tables.map((t) => [t.table_name, t.tenants]));
                patch({ tables: all, hotTables: [], tableMethods: undefined, tableTenants });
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
            One row a table name across the {state.schemas.length} tenants. Without a mode, a table missing from some
            tenants starts unselected. Method: the mode decides each table&apos;s (the badge, with why on hover); pick one
            to override it (auto_cdc: one AUTO CDC flow over every tenant).
          </p>
          <ModePick state={state} patch={patch} />
          <div className="max-h-96 overflow-auto border rounded-md">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead className="w-10">Include</TableHead>
                  <TableHead>Method</TableHead>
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
                          const next = v
                            ? [...included, t.table_name]
                            : [...included].filter((x) => x !== t.table_name);
                          patch({
                            tables: next,
                            hotTables: state.hotTables.filter((h) => next.includes(h)),
                            tableMethods: Object.fromEntries(Object.entries(state.tableMethods ?? {}).filter(([x]) => next.includes(x))),
                          });
                        }}
                      />
                    </TableCell>
                    <TableCell>
                      <MethodCell
                        state={state}
                        patch={patch}
                        table={t.table_name}
                        derived={derived.get(t.table_name)}
                        disabled={!included.has(t.table_name)}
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

const splitNames = (v: string) =>
  v
    .split(/[\s,]+/)
    .map((x) => x.trim())
    .filter(Boolean);

/** A list-of-names input that keeps the typed text (so a separator can be typed) and reports the parsed names. The
 *  text is replaced only when the names change from outside, e.g. a tenant change clearing the hot tables. */
function NamesInput({ id, value, onNames }: { id: string; value: string; onNames: (text: string) => void }) {
  const [text, setText] = useState(value);
  const [seen, setSeen] = useState(value);
  if (value !== seen) {
    // adjust during render (not in an effect): keep the typed text if it already parses to the new names
    setSeen(value);
    if (splitNames(text).join(', ') !== value && !(text.trim() === '*' && value === '*')) setText(value);
  }
  return (
    <Input
      id={id}
      value={text}
      onChange={(e) => {
        setText(e.target.value);
        onNames(e.target.value);
      }}
    />
  );
}

/** Sources the demo can't browse yet: type the database, tenant schemas and tables. */
function ManualTables({ state, patch }: { state: WizardState; patch: Patch }) {
  const tables = state.tables === '*' ? '*' : state.tables.join(', ');
  return (
    <div className="space-y-4">
      <Alert>
        <AlertDescription>
          Browsing {state.sourceType} isn&apos;t in this demo yet: type the names (comma or space separated).
        </AlertDescription>
      </Alert>
      <div className="space-y-1">
        <Label htmlFor="m-db">Database</Label>
        <Input
          id="m-db"
          className="w-72"
          value={state.database}
          onChange={(e) => patch({ database: e.target.value.trim() })}
        />
      </div>
      <div className="space-y-1">
        <Label htmlFor="m-schemas">Tenant schemas</Label>
        <NamesInput
          id="m-schemas"
          value={state.schemas.join(', ')}
          onNames={(t) => patch({ schemas: splitNames(t), hotTables: [] })}
        />
      </div>
      <ModePick state={state} patch={patch} />
      <div className="space-y-1">
        <Label htmlFor="m-tables">Tables (every tenant), or *</Label>
        <NamesInput
          id="m-tables"
          value={tables}
          onNames={(t) => {
            const v = t.trim();
            const next = v === '*' ? '*' : splitNames(v);
            patch({
              tables: next,
              hotTables: next === '*' ? state.hotTables : state.hotTables.filter((h) => next.includes(h)),
            });
          }}
        />
      </div>
      <div className="space-y-1">
        <Label htmlFor="m-hot">Hot tables (seconds-level latency), optional</Label>
        <NamesInput
          id="m-hot"
          value={state.hotTables.join(', ')}
          onNames={(t) => patch({ hotTables: splitNames(t) })}
        />
      </div>
    </div>
  );
}
