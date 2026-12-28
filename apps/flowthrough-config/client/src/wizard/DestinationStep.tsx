import { useEffect, useMemo, useState } from 'react';
import {
  Alert,
  AlertDescription,
  Badge,
  Input,
  Label,
  RadioGroup,
  RadioGroupItem,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Skeleton,
  useAnalyticsQuery,
} from '@databricks/appkit-ui/react';
import type { WizardState } from '../../../shared/ftc/build';
import { schemaNameIssue, suggestSchemaName } from '../../../shared/ftc/destination';
import { api } from './api';
import type { Destination } from './api';
import type { Patch } from './state';

type Mode = 'new' | 'existing';

export function DestinationStep({ state, patch }: { state: WizardState; patch: Patch }) {
  const params = useMemo(() => ({}), []);
  const { data, loading, error } = useAnalyticsQuery('destinations', params);
  const catalogs = useMemo(() => [...new Set((data ?? []).map((r) => r.catalog_name))], [data]);
  const schemas = useMemo(
    () => (data ?? []).filter((r) => r.catalog_name === state.catalog).map((r) => r.schema_name),
    [data, state.catalog],
  );
  const [dest, setDest] = useState<Destination | null>(null);
  const [destError, setDestError] = useState('');
  const [mode, setMode] = useState<Mode>('new');
  const [typed, setTyped] = useState(state.schema || suggestSchemaName(state.connection));

  // The default catalog once (kept if the user already picked one), then access for whichever catalog is picked.
  useEffect(() => {
    api
      .destination(state.catalog)
      .then((d) => {
        setDest(d);
        if (!state.catalog && d.defaultCatalog) patch({ catalog: d.defaultCatalog });
      })
      .catch((e: Error) => setDestError(e.message));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [state.catalog]);

  // An already chosen schema that exists opens in "existing" mode (a saved config, or coming back to this step).
  // Decided once, when the list first loads, so the user can still switch to "New schema" afterwards.
  const [decided, setDecided] = useState(false);
  useEffect(() => {
    if (decided || schemas.length === 0) return;
    if (state.schema && schemas.includes(state.schema)) setMode('existing');
    setDecided(true);
  }, [decided, schemas, state.schema]);

  const issue = schemaNameIssue(typed, schemas);
  // A new name counts only once it is valid and unused; Next stays off until then.
  // An existing schema already chosen is left alone: the effect above switches to "existing" for it. state.schema is a
  // dependency so a catalog change (which clears it) puts a still-valid typed name back.
  useEffect(() => {
    if (mode !== 'new' || schemas.includes(state.schema)) return;
    const ok = !issue;
    if ((ok ? typed : '') !== state.schema) patch({ schema: ok ? typed : '' });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [mode, typed, issue, schemas, state.schema]);

  if (loading) return <Skeleton className="h-20 w-96" />;
  if (error)
    return (
      <Alert variant="destructive">
        <AlertDescription>{String(error)}</AlertDescription>
      </Alert>
    );

  const access = dest && dest.catalog === state.catalog ? dest : null;

  return (
    <div className="space-y-4">
      <p className="text-sm text-muted-foreground">
        Where FlowThrough writes the silver tables (one table a source table, all tenants together), its own state, and
        the saved config (a volume named flowthrough in this schema).
      </p>
      {destError && (
        <Alert variant="destructive">
          <AlertDescription>{destError}</AlertDescription>
        </Alert>
      )}
      <div className="space-y-2">
        <Label htmlFor="catalog">Catalog</Label>
        <div className="flex gap-2 items-center">
          <Select value={state.catalog || undefined} onValueChange={(catalog) => patch({ catalog, schema: '' })}>
            <SelectTrigger id="catalog" className="w-80">
              <SelectValue placeholder="Choose a catalog" />
            </SelectTrigger>
            <SelectContent>
              {catalogs.map((c) => (
                <SelectItem key={c} value={c}>
                  {c}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          {dest && state.catalog === dest.defaultCatalog && <Badge variant="secondary">workspace default</Badge>}
        </div>
        {access && !access.canCreate && (
          <Alert>
            <AlertDescription>
              You may not be able to create a schema in {access.catalog}: {access.basis}. Pick an existing schema, or
              another catalog.
            </AlertDescription>
          </Alert>
        )}
      </div>

      <div className="space-y-2">
        <Label>Schema</Label>
        <RadioGroup
          value={mode}
          onValueChange={(v) => {
            const m: Mode = v === 'existing' ? 'existing' : 'new';
            setMode(m);
            if (m === 'existing') patch({ schema: schemas.includes(state.schema) ? state.schema : '' });
            else {
              const name = schemas.includes(typed) ? suggestSchemaName(state.connection) : typed;
              setTyped(name);
              patch({ schema: schemaNameIssue(name, schemas) ? '' : name });
            }
          }}
          className="flex gap-6"
        >
          <div className="flex items-center space-x-2">
            <RadioGroupItem value="new" id="schema-new" />
            <Label htmlFor="schema-new">New schema</Label>
          </div>
          <div className="flex items-center space-x-2">
            <RadioGroupItem value="existing" id="schema-existing" />
            <Label htmlFor="schema-existing">Existing schema</Label>
          </div>
        </RadioGroup>

        {mode === 'new' ? (
          <div className="space-y-1">
            <div className="flex gap-2 items-center">
              <Input
                id="schema-name"
                aria-label="New schema name"
                className="w-80"
                value={typed}
                onChange={(e) => setTyped(e.target.value.trim())}
                disabled={!state.catalog}
              />
              {!issue && <Badge variant="secondary">will be created on Save</Badge>}
            </div>
            <p className={`text-xs ${issue ? 'text-destructive' : 'text-muted-foreground'}`}>
              {issue ?? `Save creates ${state.catalog}.${typed} and its flowthrough volume (as you).`}
            </p>
          </div>
        ) : (
          <div className="flex gap-2 items-center">
            <Select value={state.schema || undefined} onValueChange={(schema) => patch({ schema })} disabled={!state.catalog}>
              <SelectTrigger id="schema" aria-label="Existing schema" className="w-80">
                <SelectValue placeholder="Choose a schema" />
              </SelectTrigger>
              <SelectContent>
                {schemas.map((s) => (
                  <SelectItem key={s} value={s}>
                    {s}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
            {state.schema && <Badge variant="outline">exists</Badge>}
          </div>
        )}
      </div>
    </div>
  );
}
