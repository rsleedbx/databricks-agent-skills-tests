import { useEffect, useState } from 'react';
import { MAX_FLOWS_PER_PIPELINE } from '../../../shared/ftc/config';
import {
  Alert,
  AlertDescription,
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
import { hotOf } from '../../../shared/ftc/build';
import type { WizardState } from '../../../shared/ftc/build';
import { WAREHOUSE_SIZES, components, estimate, recommendWarehouseSize, sizeLabel } from '../../../shared/ftc/estimate';
import type { ComponentLine, WarehouseSize } from '../../../shared/ftc/estimate';
import { api } from './api';
import type { Coefficient } from './api';

const fmt = (v: number | null, unit: string) =>
  v === null ? 'not measured' : `${unit === 's' || unit === 'DBU/h' ? v.toFixed(unit === 's' ? 0 : 1) : Math.round(v).toLocaleString()} ${unit}`;

export function EstimateStep({ state }: { state: WizardState }) {
  const [coef, setCoef] = useState<Record<string, Coefficient> | null>(null);
  const [error, setError] = useState('');
  // The browse step saw a few tenants; the estimate is for the whole estate.
  const [tenants, setTenants] = useState(Math.max(1, state.schemas.length));
  const tablesPerTenant = state.tables === '*' ? 0 : state.tables.length;
  const [size, setSize] = useState<WarehouseSize | 'auto'>('auto');

  useEffect(() => {
    api.coefficients().then(setCoef).catch((e: Error) => setError(e.message));
  }, []);

  if (error)
    return (
      <Alert variant="destructive">
        <AlertDescription>{error}</AlertDescription>
      </Alert>
    );
  if (!coef) return <Skeleton className="h-40 w-full" />;

  const values = Object.fromEntries(Object.entries(coef).map(([k, v]) => [k, v.value]));
  const input = {
    tenants,
    tablesPerTenant,
    roundMinutes: state.roundMinutes,
    hotTables: hotOf(state).length,
    flowsPerPipeline: Math.min(state.flowsPerPipeline, MAX_FLOWS_PER_PIPELINE), // plan's split: the default cap
    tablesPerGateway: state.tablesPerGateway,
    warehouseSize: size === 'auto' ? undefined : size,
  };
  const recommended = recommendWarehouseSize(values, tenants, state.roundMinutes);
  const parts = components(input, values);
  const lines = estimate(input, values);
  const total = lines.find((l) => l.key === 'dbu_per_hour')?.value ?? null;

  return (
    <div className="space-y-4">
      <p className="text-sm text-muted-foreground">
        From measured runs (coefficient table, each number&apos;s basis in its row). Linear in tenants; a planning
        guide, not a quote.
      </p>
      <div className="space-y-1">
        <Label htmlFor="tenants">Tenants in the estate</Label>
        <Input
          id="tenants"
          type="number"
          className="w-40"
          min={1}
          value={tenants}
          onChange={(e) => setTenants(Math.max(1, Number(e.target.value) || 1))}
        />
        <p className="text-xs text-muted-foreground">{tablesPerTenant} tables a tenant (from the tables step).</p>
      </div>
      <div className="space-y-1">
        <Label>Warehouse size (landing and silver)</Label>
        <Select value={size} onValueChange={(v) => setSize(v as WarehouseSize | 'auto')}>
          <SelectTrigger className="w-72" aria-label="Warehouse size">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="auto">Recommended: {sizeLabel(recommended)}</SelectItem>
            {WAREHOUSE_SIZES.map((w) => (
              <SelectItem key={w.size} value={w.size}>
                {w.label}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
        <p className="text-xs text-muted-foreground">
          Recommended: the smallest size with measured round times whose round fits in {state.roundMinutes} min; a size
          without measured times shows its DBU, and its round as not measured.
        </p>
      </div>
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Estimate</TableHead>
            <TableHead className="text-right">Value</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {lines.map((l) => (
            <TableRow key={l.key}>
              <TableCell>{l.label}</TableCell>
              <TableCell className="text-right font-mono">{fmt(l.value, l.unit)}</TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
      <DbuByComponent parts={parts} total={total} />
    </div>
  );
}

const num = (v: number | null, digits = 1) => (v === null ? 'not measured' : v.toFixed(digits));

/** The DBU an hour line by line, so each part's size and rate is visible: count x DBU/h each x share of the hour. */
function DbuByComponent({ parts, total }: { parts: ComponentLine[]; total: number | null }) {
  const usd = parts.every((p) => p.usd !== null) ? parts.reduce((a, p) => a + (p.usd ?? 0), 0) : null;
  return (
    <div className="space-y-1">
      <Label>DBU an hour by component</Label>
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Component</TableHead>
            <TableHead className="text-right">Count</TableHead>
            <TableHead>Size</TableHead>
            <TableHead className="text-right">DBU/h each</TableHead>
            <TableHead className="text-right">Share of the hour</TableHead>
            <TableHead className="text-right">DBU/h</TableHead>
            <TableHead className="text-right">USD/h</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {parts.map((p) => (
            <TableRow key={p.key}>
              <TableCell>{p.label}</TableCell>
              <TableCell className="text-right font-mono">{p.count === null ? 'not measured' : p.count}</TableCell>
              <TableCell>{p.size}</TableCell>
              <TableCell className="text-right font-mono">{p.count === 0 ? '' : num(p.dbuEach)}</TableCell>
              <TableCell className="text-right font-mono">
                {p.count === 0 ? '' : p.share === null ? 'not measured' : `${Math.round(p.share * 100)}%`}
              </TableCell>
              <TableCell className="text-right font-mono">{num(p.dbu)}</TableCell>
              <TableCell className="text-right font-mono">{num(p.usd, 2)}</TableCell>
            </TableRow>
          ))}
          <TableRow>
            <TableCell className="font-medium">Total</TableCell>
            <TableCell />
            <TableCell />
            <TableCell />
            <TableCell />
            <TableCell className="text-right font-mono font-medium">{num(total)}</TableCell>
            <TableCell className="text-right font-mono font-medium">{num(usd, 2)}</TableCell>
          </TableRow>
        </TableBody>
      </Table>
      <p className="text-xs text-muted-foreground">
        Gateways and landing warehouses are up all hour; the silver warehouse for its round&apos;s share of the round
        interval. DBU/h for each size and each component&apos;s price (USD a DBU) come from the coefficient table; its basis
        column says measured or assumed.
      </p>
    </div>
  );
}
