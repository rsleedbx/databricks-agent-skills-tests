// The estimate panel's arithmetic. The coefficients come from a Unity Catalog table (FT_ESTIMATE_TABLE), one row a
// key, so measured numbers stay out of this repo; a missing key leaves its line unestimated rather than guessed.
export type Coefficients = Record<string, number | null | undefined>;

export interface EstimateInput {
  tenants: number;
  tablesPerTenant: number;
  roundMinutes: number;
  hotTables: number; // source table names in the hot tier: one AUTO CDC flow each (n:1, all tenants in one flow)
  flowsPerPipeline: number;
  tablesPerGateway?: number; // overrides the coefficient when the user set it
}

export interface EstimateLine {
  key: string;
  label: string;
  value: number | null;
  unit: string;
}

const ceil = (a: number, b: number) => (b > 0 ? Math.ceil(a / b) : 0);

function k(c: Coefficients, key: string): number | null {
  const v = c[key];
  return typeof v === 'number' && Number.isFinite(v) ? v : null;
}

// A continuous AUTO CDC pipeline runs its flows one micro-batch at a time and each micro-batch has a fixed cost, so a
// pipeline with few flows is bounded below by that cost, not by the per-flow slope.
export function hotLatency(flows: number, perFlowS: number | null, floorS: number | null): number | null {
  if (perFlowS === null) return null;
  return Math.max(floorS ?? 0, perFlowS * flows);
}

/** Each line is null when a coefficient it needs is missing. */
export function estimate(input: EstimateInput, c: Coefficients): EstimateLine[] {
  const tables = input.tenants * input.tablesPerTenant;
  const perGateway = input.tablesPerGateway ?? k(c, 'tables_per_gateway');
  const perPrimary = k(c, 'tables_per_primary');
  const gateways = perGateway ? ceil(tables, perGateway) : null;
  const primaries = perPrimary ? ceil(tables, perPrimary) : null;
  const gwPerWh = k(c, 'gateways_per_landing_warehouse');
  const landingWarehouses = gateways !== null && gwPerWh ? ceil(gateways, gwPerWh) : null;

  const landS = k(c, 'landing_s_per_tenant');
  const fixS = k(c, 'silver_round_fixed_s');
  const perTenantS = k(c, 'silver_round_s_per_tenant');
  const landing = landS !== null ? landS * input.tenants : null;
  const silver = fixS !== null && perTenantS !== null ? fixS + perTenantS * input.tenants : null;
  const round = landing !== null && silver !== null ? landing + silver : null;
  const lagP90 = k(c, 'gateway_lag_p90_s');
  // A change waits for the gateway, then up to one round interval, then the round itself.
  const bulkFreshP90 = lagP90 !== null && round !== null ? lagP90 + input.roundMinutes * 60 + round : null;

  const flows = Math.min(input.hotTables, input.flowsPerPipeline);
  const pipelines = input.hotTables > 0 ? ceil(input.hotTables, input.flowsPerPipeline) : 0;
  const hotP50 = hotLatency(flows, k(c, 'hot_latency_p50_s_per_flow'), k(c, 'hot_latency_p50_floor_s'));
  const hotP90 = hotLatency(flows, k(c, 'hot_latency_p90_s_per_flow'), k(c, 'hot_latency_p90_floor_s'));

  const whDbu = k(c, 'warehouse_dbu_per_hour');
  const gwDbu = k(c, 'gateway_dbu_per_hour');
  const hotDbu = k(c, 'hot_pipeline_dbu_per_hour');
  const silverDuty = silver !== null ? Math.min(1, silver / (input.roundMinutes * 60)) : null;
  const parts = [
    gateways !== null && gwDbu !== null ? gateways * gwDbu : null,
    landingWarehouses !== null && whDbu !== null ? landingWarehouses * whDbu : null,
    silverDuty !== null && whDbu !== null ? silverDuty * whDbu : null,
    pipelines === 0 ? 0 : hotDbu !== null ? pipelines * hotDbu : null,
  ];
  const dbu = parts.every((p): p is number => p !== null) ? parts.reduce((a, b) => a + b, 0) : null;

  return [
    { key: 'tables', label: 'Tables in all', value: tables, unit: 'tables' },
    { key: 'gateways', label: 'Gateways', value: gateways, unit: 'gateways' },
    { key: 'primaries', label: 'Source primaries at the measured load', value: primaries, unit: 'primaries' },
    { key: 'landing_warehouses', label: 'Landing warehouses', value: landingWarehouses, unit: 'warehouses' },
    { key: 'round_s', label: 'Bulk round (landing + silver)', value: round, unit: 's' },
    { key: 'bulk_fresh_p90_s', label: 'Bulk freshness, p90', value: bulkFreshP90, unit: 's' },
    { key: 'hot_pipelines', label: 'Hot-tier AUTO CDC pipelines', value: pipelines, unit: 'pipelines' },
    { key: 'hot_p50_s', label: 'Hot-tier apply latency, p50', value: pipelines ? hotP50 : null, unit: 's' },
    { key: 'hot_p90_s', label: 'Hot-tier apply latency, p90', value: pipelines ? hotP90 : null, unit: 's' },
    { key: 'dbu_per_hour', label: 'DBU an hour', value: dbu, unit: 'DBU/h' },
  ];
}
