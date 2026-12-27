import { useEffect, useState } from 'react';
import {
  Alert,
  AlertDescription,
  Badge,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Skeleton,
} from '@databricks/appkit-ui/react';
import type { WizardState } from '../../../shared/ftc/build';
import { SOURCE_TYPES } from '../../../shared/ftc/config';
import { api } from './api';
import type { Connection } from './api';
import { sourceTypeOf } from './state';
import type { Patch, SourceType } from './state';

export function SourceStep({ state, patch }: { state: WizardState; patch: Patch }) {
  const [conns, setConns] = useState<Connection[] | null>(null);
  const [error, setError] = useState('');

  useEffect(() => {
    api.connections().then(setConns).catch((e: Error) => setError(e.message));
  }, []);

  const picked = conns?.find((c) => c.name === state.connection);

  return (
    <div className="space-y-4">
      <p className="text-sm text-muted-foreground">
        Pick the Unity Catalog connection to the source database, as in the Lakeflow Connect ingestion wizard. Only
        database connections you can use are listed.
      </p>
      {error && (
        <Alert variant="destructive">
          <AlertDescription>{error}</AlertDescription>
        </Alert>
      )}
      {!conns && !error && <Skeleton className="h-9 w-80" />}
      {conns && (
        <div className="space-y-2">
          <Label htmlFor="connection">Connection</Label>
          <Select
            value={state.connection || undefined}
            onValueChange={(name) => {
              const c = conns.find((x) => x.name === name);
              patch({
                connection: name,
                sourceType: sourceTypeOf(c?.type ?? '') ?? state.sourceType,
                database: '',
                schemas: [],
                tables: [],
                hotTables: [],
                readFrom: c?.readOnlyIntent ? 'secondary' : 'primary',
              });
            }}
          >
            <SelectTrigger id="connection" className="w-96">
              <SelectValue placeholder="Choose a connection" />
            </SelectTrigger>
            <SelectContent>
              {conns.map((c) => (
                <SelectItem key={c.name} value={c.name}>
                  {c.name} ({c.type})
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          <p className="text-xs text-muted-foreground">{conns.length} database connections</p>
        </div>
      )}
      {picked && (
        <div className="space-y-2">
          <div className="flex gap-2 items-center">
            <Badge variant="secondary">{picked.type}</Badge>
            {picked.readOnlyIntent ? (
              <Badge>ApplicationIntent=ReadOnly</Badge>
            ) : (
              <Badge variant="outline">reads the primary</Badge>
            )}
          </div>
          {picked.type === 'JDBC' && (
            <div className="space-y-2">
              <Label>Source type</Label>
              <Select value={state.sourceType} onValueChange={(v) => patch({ sourceType: v as SourceType })}>
                <SelectTrigger className="w-60">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {SOURCE_TYPES.map((t) => (
                    <SelectItem key={t} value={t}>
                      {t}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
          )}
        </div>
      )}
    </div>
  );
}
