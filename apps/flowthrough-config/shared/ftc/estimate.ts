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
  warehouseSize?: WarehouseSize; // the landing and silver warehouses' size; unset: recommendWarehouseSize()
}

/** Serverless SQL warehouse sizes the estimate offers, smallest first. Each size's DBU/h and round times are
 *  coefficient rows (warehouse_<size>_dbu_per_hour, warehouse_<size>_{landing,silver}_s_{fixed,per_tenant}); Small
 *  also reads the older unsized keys, which were measured on Small. */
export const WAREHOUSE_SIZES = [
  { size: '2xs', label: '2X-Small' },
  { size: 'xs', label: 'X-Small' },
  { size: 's', label: 'Small' },
  { size: 'm', label: 'Medium' },
  { size: 'l', label: 'Large' },
] as const;
export type WarehouseSize = (typeof WAREHOUSE_SIZES)[number]['size'];
export const DEFAULT_WAREHOUSE_SIZE: WarehouseSize = 's';
export const sizeLabel = (size: WarehouseSize) => WAREHOUSE_SIZES.find((w) => w.size === size)?.label ?? size;

/** One part of the DBU an hour: how many, each one's size and DBU/h while up, and the share of the hour it is up. */
export interface ComponentLine {
  key: 'gateways' | 'landing' | 'silver' | 'hot';
  label: string;
  count: number | null;
  size: string; // a warehouse size label, or '' for gateways and pipelines
  dbuEach: number | null;
  share: number | null; // 1: up all hour; the silver warehouse: its busy share of the round interval
  dbu: number | null;
  usd: number | null; // dbu x the component's own price (gateway_usd_per_dbu, warehouse_usd_per_dbu, hot_pipeline_usd_per_dbu)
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

export function warehouseDbu(c: Coefficients, size: WarehouseSize): number | null {
  return k(c, `warehouse_${size}_dbu_per_hour`) ?? (size === 's' ? k(c, 'warehouse_dbu_per_hour') : null);
}

/** Landing and silver seconds a round on a warehouse of this size; null when that size wasn't measured. */
export function roundTimes(c: Coefficients, size: WarehouseSize, tenants: number): { landing: number | null; silver: number | null } {
  const small = size === 's';
  const lf = k(c, `warehouse_${size}_landing_s_fixed`) ?? (small ? 0 : null);
  const lt = k(c, `warehouse_${size}_landing_s_per_tenant`) ?? (small ? k(c, 'landing_s_per_tenant') : null);
  const sf = k(c, `warehouse_${size}_silver_s_fixed`) ?? (small ? k(c, 'silver_round_fixed_s') : null);
  const st = k(c, `warehouse_${size}_silver_s_per_tenant`) ?? (small ? k(c, 'silver_round_s_per_tenant') : null);
  return {
    landing: lf !== null && lt !== null ? lf + lt * tenants : null,
    silver: sf !== null && st !== null ? sf + st * tenants : null,
  };
}

/** The share of the round interval a recommended size's steady round may use, from the coefficient row
 *  warehouse_round_margin (0 < m <= 1); 0.8 when unset: warm rounds run above steady ones, so a size is recommended
 *  only with room to spare. */
export const DEFAULT_ROUND_MARGIN = 0.8;
export function roundMargin(c: Coefficients): number {
  const m = k(c, 'warehouse_round_margin');
  return m !== null && m > 0 && m <= 1 ? m : DEFAULT_ROUND_MARGIN;
}

/** One size's predicted round at the tenants: null round when the size has no measured round times or DBU/h. */
export interface SizeFit {
  size: WarehouseSize;
  label: string;
  round: number | null;
  fits: boolean | null; // round <= margin x the interval; null without a round
}

export interface SizeChoice {
  size: WarehouseSize; // the recommendation: the smallest size that fits, else the measured size closest to fitting
  fits: boolean; // false: no measured size fits within the margin (size is then the closest, or Small if none measured)
  margin: number;
  limitS: number; // margin x the round interval, in seconds
  sizes: SizeFit[];
}

/** The smallest measured size whose steady round (landing + silver) fits within margin x the round interval. When
 *  none fits, the measured size with the shortest round, marked as not fitting; Small when no size is measured. */
export function chooseWarehouseSize(c: Coefficients, tenants: number, roundMinutes: number): SizeChoice {
  const margin = roundMargin(c);
  const limitS = margin * roundMinutes * 60;
  const sizes: SizeFit[] = WAREHOUSE_SIZES.map(({ size, label }) => {
    const t = roundTimes(c, size, tenants);
    const measured = t.landing !== null && t.silver !== null && warehouseDbu(c, size) !== null;
    const round = measured && t.landing !== null && t.silver !== null ? t.landing + t.silver : null;
    return { size, label, round, fits: round === null ? null : round <= limitS };
  });
  const first = sizes.find((s) => s.fits);
  if (first) return { size: first.size, fits: true, margin, limitS, sizes };
  let closest: SizeFit | null = null;
  for (const s of sizes) if (s.round !== null && (closest === null || s.round < (closest.round ?? Infinity))) closest = s;
  return { size: closest?.size ?? DEFAULT_WAREHOUSE_SIZE, fits: false, margin, limitS, sizes };
}

/** chooseWarehouseSize's size. */
export function recommendWarehouseSize(c: Coefficients, tenants: number, roundMinutes: number): WarehouseSize {
  return chooseWarehouseSize(c, tenants, roundMinutes).size;
}

/** The most tenants a size's steady round fits within limitS (its line crosses limitS there); null when the size is
 *  not measured or its round doesn't grow with tenants. */
export function maxTenantsWithin(c: Coefficients, size: WarehouseSize, limitS: number): number | null {
  const a = roundTimes(c, size, 0);
  const b = roundTimes(c, size, 1);
  if (a.landing === null || a.silver === null || b.landing === null || b.silver === null) return null;
  const fixed = a.landing + a.silver;
  const perTenant = b.landing + b.silver - fixed;
  if (perTenant <= 0) return null;
  return Math.max(0, Math.floor((limitS - fixed) / perTenant));
}

/** The DBU an hour by component; the estimate's total is their sum (null when any part is missing). */
export function components(input: EstimateInput, c: Coefficients): ComponentLine[] {
  const size = input.warehouseSize ?? recommendWarehouseSize(c, input.tenants, input.roundMinutes);
  const tables = input.tenants * input.tablesPerTenant;
  const perGateway = input.tablesPerGateway ?? k(c, 'tables_per_gateway');
  const gateways = perGateway ? ceil(tables, perGateway) : null;
  const gwPerWh = k(c, 'gateways_per_landing_warehouse');
  const landingWarehouses = gateways !== null && gwPerWh ? ceil(gateways, gwPerWh) : null;
  const { silver } = roundTimes(c, size, input.tenants);
  const silverShare = silver !== null ? Math.min(1, silver / (input.roundMinutes * 60)) : null;
  const pipelines = input.hotTables > 0 ? ceil(input.hotTables, input.flowsPerPipeline) : 0;
  const whDbu = warehouseDbu(c, size);
  const gwDbu = k(c, 'gateway_dbu_per_hour');
  const hotDbu = k(c, 'hot_pipeline_dbu_per_hour');
  const times = (n: number | null, each: number | null, share: number | null) =>
    n !== null && each !== null && share !== null ? n * each * share : n === 0 ? 0 : null;
  const priced = (line: Omit<ComponentLine, 'usd'>, price: number | null): ComponentLine => ({
    ...line,
    usd: line.dbu === 0 ? 0 : line.dbu !== null && price !== null ? line.dbu * price : null,
  });
  const whUsd = k(c, 'warehouse_usd_per_dbu');
  return [
    priced({ key: 'gateways', label: 'Gateways', count: gateways, size: '', dbuEach: gwDbu, share: 1, dbu: times(gateways, gwDbu, 1) }, k(c, 'gateway_usd_per_dbu')),
    priced({ key: 'landing', label: 'Landing warehouses', count: landingWarehouses, size: sizeLabel(size), dbuEach: whDbu, share: 1, dbu: times(landingWarehouses, whDbu, 1) }, whUsd),
    priced({ key: 'silver', label: 'Silver warehouse', count: 1, size: sizeLabel(size), dbuEach: whDbu, share: silverShare, dbu: times(1, whDbu, silverShare) }, whUsd),
    priced({ key: 'hot', label: 'Hot-tier AUTO CDC pipelines', count: pipelines, size: '', dbuEach: hotDbu, share: 1, dbu: times(pipelines, hotDbu, 1) }, k(c, 'hot_pipeline_usd_per_dbu')),
  ];
}

/** Each line is null when a coefficient it needs is missing. */
export function estimate(input: EstimateInput, c: Coefficients): EstimateLine[] {
  const size = input.warehouseSize ?? recommendWarehouseSize(c, input.tenants, input.roundMinutes);
  const tables = input.tenants * input.tablesPerTenant;
  const perGateway = input.tablesPerGateway ?? k(c, 'tables_per_gateway');
  const perPrimary = k(c, 'tables_per_primary');
  const gateways = perGateway ? ceil(tables, perGateway) : null;
  const primaries = perPrimary ? ceil(tables, perPrimary) : null;
  const gwPerWh = k(c, 'gateways_per_landing_warehouse');
  const landingWarehouses = gateways !== null && gwPerWh ? ceil(gateways, gwPerWh) : null;

  const { landing, silver } = roundTimes(c, size, input.tenants);
  const round = landing !== null && silver !== null ? landing + silver : null;
  const lagP90 = k(c, 'gateway_lag_p90_s');
  // A change waits for the gateway, then up to one round interval, then the round itself.
  const bulkFreshP90 = lagP90 !== null && round !== null ? lagP90 + input.roundMinutes * 60 + round : null;

  const flows = Math.min(input.hotTables, input.flowsPerPipeline);
  const pipelines = input.hotTables > 0 ? ceil(input.hotTables, input.flowsPerPipeline) : 0;
  const hotP50 = hotLatency(flows, k(c, 'hot_latency_p50_s_per_flow'), k(c, 'hot_latency_p50_floor_s'));
  const hotP90 = hotLatency(flows, k(c, 'hot_latency_p90_s_per_flow'), k(c, 'hot_latency_p90_floor_s'));

  const parts = components(input, c).map((p) => p.dbu);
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
