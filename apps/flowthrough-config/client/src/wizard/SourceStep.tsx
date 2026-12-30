import { useEffect, useState } from 'react';
import {
  Alert,
  AlertDescription,
  Badge,
  Button,
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Skeleton,
} from '@databricks/appkit-ui/react';
import { WIZARD_SOURCES } from '../../../shared/ftc/build';
import type { WizardSource, WizardState } from '../../../shared/ftc/build';
import { READ_FROM } from '../../../shared/ftc/config';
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

  const [typing, setTyping] = useState(false);
  const picked = conns?.find((c) => c.name === state.connection);
  // No list (the scope or the API refused, or nothing to show): the user types the connection's name instead.
  const manual = typing || !!error || (conns !== null && conns.length === 0);

  return (
    <div className="space-y-4">
      <p className="text-sm text-muted-foreground">
        Pick the Unity Catalog connection to the source database, as in the Lakeflow Connect ingestion wizard. Only
        database connections you can use are listed.
      </p>
      {error && (
        <Alert>
          <AlertDescription>
            The app couldn&apos;t list your connections ({error}). Type the connection&apos;s name instead: Catalog
            Explorer → External data → Connections shows the ones you can use.
          </AlertDescription>
        </Alert>
      )}
      {!conns && !error && <Skeleton className="h-9 w-80" />}
      {manual && <TypedConnection state={state} patch={patch} />}
      {conns && conns.length > 0 && !typing && (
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
          <p className="text-xs text-muted-foreground">
            {conns.length} database connections.{' '}
            <Button variant="link" className="h-auto p-0 text-xs" onClick={() => setTyping(true)}>
              Type a name instead
            </Button>
          </p>
        </div>
      )}
      {picked && !manual && (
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

/** A connection typed by name, with what the list would have said: the source type and whether it reads a secondary. */
function TypedConnection({ state, patch }: { state: WizardState; patch: Patch }) {
  return (
    <div className="space-y-3">
      <div className="space-y-1">
        <Label htmlFor="connection-name">Connection name</Label>
        <Input
          id="connection-name"
          className="w-96"
          value={state.connection}
          placeholder="the Unity Catalog connection's name"
          onChange={(e) =>
            patch({ connection: e.target.value.trim(), database: '', schemas: [], tables: [], hotTables: [] })
          }
        />
      </div>
      <div className="flex gap-4">
        <div className="space-y-1">
          <Label>Source type</Label>
          <Select value={state.sourceType} onValueChange={(v) => patch({ sourceType: v as WizardSource })}>
            <SelectTrigger className="w-60" aria-label="Source type">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {WIZARD_SOURCES.map((t) => (
                <SelectItem key={t} value={t}>
                  {t}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
        <div className="space-y-1">
          <Label>Reads from</Label>
          <Select value={state.readFrom} onValueChange={(v) => patch({ readFrom: v as WizardState['readFrom'] })}>
            <SelectTrigger className="w-60" aria-label="Reads from">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {READ_FROM.map((r) => (
                <SelectItem key={r} value={r}>
                  {r === 'secondary' ? 'secondary (ApplicationIntent=ReadOnly)' : 'primary'}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
      </div>
      <p className="text-xs text-muted-foreground">
        The Tables step browses the source through this connection as you (USE CONNECTION); if the name or type is
        wrong, it says so there.
      </p>
    </div>
  );
}
