import { useMemo } from 'react';
import {
  Alert,
  AlertDescription,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Skeleton,
  useAnalyticsQuery,
} from '@databricks/appkit-ui/react';
import type { WizardState } from '../../../shared/ftc/build';
import type { Patch } from './state';

export function DestinationStep({ state, patch }: { state: WizardState; patch: Patch }) {
  const params = useMemo(() => ({}), []);
  const { data, loading, error } = useAnalyticsQuery('destinations', params);
  const catalogs = useMemo(() => [...new Set((data ?? []).map((r) => r.catalog_name))], [data]);
  const schemas = useMemo(
    () => (data ?? []).filter((r) => r.catalog_name === state.catalog).map((r) => r.schema_name),
    [data, state.catalog],
  );

  if (loading) return <Skeleton className="h-20 w-96" />;
  if (error)
    return (
      <Alert variant="destructive">
        <AlertDescription>{String(error)}</AlertDescription>
      </Alert>
    );

  return (
    <div className="space-y-4">
      <p className="text-sm text-muted-foreground">
        Where FlowThrough writes the silver tables (one table a source table, all tenants together) and its own state.
      </p>
      <div className="flex gap-4">
        <div className="space-y-2">
          <Label htmlFor="catalog">Catalog</Label>
          <Select value={state.catalog || undefined} onValueChange={(catalog) => patch({ catalog, schema: '' })}>
            <SelectTrigger id="catalog" className="w-72">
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
        </div>
        <div className="space-y-2">
          <Label htmlFor="schema">Schema</Label>
          <Select value={state.schema || undefined} onValueChange={(schema) => patch({ schema })} disabled={!state.catalog}>
            <SelectTrigger id="schema" className="w-72">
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
        </div>
      </div>
    </div>
  );
}
