import { useEffect, useState } from 'react';
import {
  Button,
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@databricks/appkit-ui/react';
import type { WizardState } from '../../../shared/ftc/build';
import { READ_FROM } from '../../../shared/ftc/config';
import type { GatewaySpec } from '../../../shared/ftc/config';
import { api } from './api';
import type { Connection } from './api';
import type { Patch } from './state';

const DEFAULT = '(the config\u2019s connection)';
const num = (v: string) => (v === '' ? undefined : Math.max(1, Math.round(Number(v)) || 1));

/** Gateways of their own (flowthrough_gateways), each on its connection, and which gateway each tenant is on. */
export function GatewaysStep({ state, patch }: { state: WizardState; patch: Patch }) {
  const [conns, setConns] = useState<Connection[]>([]);
  useEffect(() => {
    api.connections().then(setConns).catch(() => setConns([]));
  }, []);
  const gws = state.gateways ?? [];
  const staged = state.route === 'gateway' || state.route === 'integrated_cdc';
  const set = (gateways: GatewaySpec[]) => {
    const names = new Set(gateways.map((g) => g.name));
    const tenantGateway = Object.fromEntries(Object.entries(state.tenantGateway ?? {}).filter(([, g]) => names.has(g)));
    patch({ gateways: gateways.length ? gateways : undefined, tenantGateway: Object.keys(tenantGateway).length ? tenantGateway : undefined });
  };
  const edit = (i: number, p: Partial<GatewaySpec>) => set(gws.map((g, j) => (j === i ? { ...g, ...p } : g)));
  const rename = (i: number, name: string) => {
    const old = gws[i].name;
    const tg = Object.fromEntries(Object.entries(state.tenantGateway ?? {}).map(([t, g]) => [t, g === old ? name : g]));
    patch({ gateways: gws.map((g, j) => (j === i ? { ...g, name } : g)), tenantGateway: tg });
  };
  const pick = (tenant: string, g: string) => {
    const tg = { ...(state.tenantGateway ?? {}) };
    if (g === DEFAULT) delete tg[tenant];
    else tg[tenant] = g;
    patch({ tenantGateway: Object.keys(tg).length ? tg : undefined });
  };
  const intentOf = (name: string) => conns.find((c) => c.name === name)?.readOnlyIntent;

  if (!staged) {
    return (
      <p className="text-sm text-muted-foreground">
        Gateways of their own are for the gateway and integrated_cdc transports (this config uses {state.route}).
      </p>
    );
  }
  return (
    <div className="space-y-6">
      <p className="text-sm text-muted-foreground max-w-3xl">
        Optional. A gateway of its own reads its tenants through its own connection: an availability group&apos;s
        primary, a readable secondary, another server. Tenants left on the config&apos;s connection ({state.connection || 'none yet'})
        are split into gateways as before. Each named gateway is split again by its own tables a gateway.
      </p>
      <datalist id="ftc-connections">
        {conns.map((c) => (
          <option key={c.name} value={c.name} />
        ))}
      </datalist>
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Name</TableHead>
            <TableHead>Connection</TableHead>
            <TableHead>Snapshots from</TableHead>
            <TableHead>Tables a gateway</TableHead>
            <TableHead />
          </TableRow>
        </TableHeader>
        <TableBody>
          {gws.map((g, i) => (
            // the row's place, not its name: a name key would remount the row's inputs on every keystroke of a rename
            // eslint-disable-next-line react/no-array-index-key
            <TableRow key={i}>
              <TableCell>
                <Input aria-label={`gateway ${i + 1} name`} className="w-40" value={g.name} onChange={(e) => rename(i, e.target.value)} />
              </TableCell>
              <TableCell>
                <Input
                  aria-label={`gateway ${i + 1} connection`}
                  className="w-56"
                  list="ftc-connections"
                  value={g.connection_name}
                  onChange={(e) => edit(i, { connection_name: e.target.value })}
                />
                {(g.snapshot_read_from ?? state.readFrom) === 'secondary' && intentOf(g.connection_name) === false && (
                  <p className="text-xs text-destructive">no ApplicationIntent=ReadOnly on this connection</p>
                )}
              </TableCell>
              <TableCell>
                <Select value={g.snapshot_read_from ?? state.readFrom} onValueChange={(v) => edit(i, { snapshot_read_from: v as GatewaySpec['snapshot_read_from'] })}>
                  <SelectTrigger aria-label={`gateway ${i + 1} snapshots from`} className="w-36">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {READ_FROM.map((r) => (
                      <SelectItem key={r} value={r}>
                        {r}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </TableCell>
              <TableCell>
                <Input
                  aria-label={`gateway ${i + 1} tables a gateway`}
                  className="w-28"
                  type="number"
                  placeholder={String(state.tablesPerGateway ?? 'default')}
                  value={g.tables_per_gateway ?? ''}
                  onChange={(e) => edit(i, { tables_per_gateway: num(e.target.value) })}
                />
              </TableCell>
              <TableCell>
                <Button size="sm" variant="ghost" onClick={() => set(gws.filter((_, j) => j !== i))}>
                  Remove
                </Button>
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
      <Button
        size="sm"
        variant="outline"
        onClick={() => set([...gws, { name: `gw${gws.length + 1}`, connection_name: '', snapshot_read_from: state.readFrom }])}
      >
        Add a gateway
      </Button>
      {gws.length > 0 && state.schemas.length > 0 && (
        <div className="space-y-2">
          <Label>Each tenant&apos;s gateway</Label>
          <div className="grid grid-cols-1 md:grid-cols-3 gap-2 max-h-96 overflow-auto">
            {state.schemas.map((t) => (
              <div key={t} className="flex items-center gap-2">
                <span className="w-32 truncate text-sm">{t}</span>
                <Select value={state.tenantGateway?.[t] ?? DEFAULT} onValueChange={(g) => pick(t, g)}>
                  <SelectTrigger aria-label={`${t} gateway`} className="w-48">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {[DEFAULT, ...gws.map((g) => g.name).filter(Boolean)].map((g) => (
                      <SelectItem key={g} value={g}>
                        {g}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
            ))}
          </div>
        </div>
      )}
    </div>
  );
}
