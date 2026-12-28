import { useEffect, useState } from 'react';
import { MAX_FLOWS_PER_PIPELINE } from '../../../shared/ftc/config';
import {
  Alert,
  AlertDescription,
  Input,
  Label,
  Skeleton,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@databricks/appkit-ui/react';
import type { WizardState } from '../../../shared/ftc/build';
import { estimate } from '../../../shared/ftc/estimate';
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
  const lines = estimate(
    {
      tenants,
      tablesPerTenant,
      roundMinutes: state.roundMinutes,
      hotTables: state.hotTables.length,
      flowsPerPipeline: Math.min(state.flowsPerPipeline, MAX_FLOWS_PER_PIPELINE),   // plan's split: the default cap
      tablesPerGateway: state.tablesPerGateway,
    },
    values,
  );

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
    </div>
  );
}
