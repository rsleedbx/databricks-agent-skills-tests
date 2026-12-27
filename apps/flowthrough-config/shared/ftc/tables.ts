// Browse results: a source query's table rows, and one summary a table name across the picked tenant schemas.
export interface TableRow {
  schema_name: string;
  table_name: string;
  has_pk: number;
  ct_enabled: number;
  cdc_enabled: number;
  can_read_changes: number;
  row_estimate: number;
  column_count: number;
}

export interface TableSummary {
  table_name: string;
  tenants: number; // how many picked schemas have it
  all_pk: boolean;
  all_ct: boolean;
  all_cdc: boolean;
  all_readable: boolean;
  rows: number;
}

/** One row a table name across the picked tenant schemas: tenants is how many have it, the flags hold for all. */
export function summarizeTables(rows: TableRow[]): TableSummary[] {
  const by = new Map<string, TableSummary>();
  for (const r of rows) {
    const s = by.get(r.table_name) ?? {
      table_name: r.table_name,
      tenants: 0,
      all_pk: true,
      all_ct: true,
      all_cdc: true,
      all_readable: true,
      rows: 0,
    };
    s.tenants += 1;
    s.all_pk &&= Number(r.has_pk) === 1;
    s.all_ct &&= Number(r.ct_enabled) === 1;
    s.all_cdc &&= Number(r.cdc_enabled) === 1;
    s.all_readable &&= Number(r.can_read_changes) === 1;
    s.rows += Number(r.row_estimate) || 0;
    by.set(r.table_name, s);
  }
  return [...by.values()].sort((a, b) => a.table_name.localeCompare(b.table_name));
}
