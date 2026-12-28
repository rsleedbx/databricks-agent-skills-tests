// The destination step's rules: a new silver schema's name, its suggested default, and whether the signed-in user
// can create it. The schema itself is created by apply, never by the app.

const SCHEMA_NAME = /^[a-z0-9_]+$/;
const MAX_SCHEMA_NAME = 255;

/** Why a new schema name can't be used, or undefined when it can. */
export function schemaNameIssue(name: string, existing: readonly string[] = []): string | undefined {
  if (!name) return 'type a schema name';
  if (name.length > MAX_SCHEMA_NAME) return `at most ${MAX_SCHEMA_NAME} characters`;
  if (!SCHEMA_NAME.test(name)) return 'lowercase letters, digits and underscores only';
  if (existing.includes(name)) return 'already exists: choose it under Existing schema';
  return undefined;
}

/** flowthrough_<connection>, the connection name folded to a valid schema name. */
export function suggestSchemaName(connection: string): string {
  const base = connection
    .toLowerCase()
    .replace(/[^a-z0-9_]+/g, '_')
    .replace(/_+/g, '_')
    .replace(/^_|_$/g, '');
  return `flowthrough${base ? `_${base}` : ''}`.slice(0, MAX_SCHEMA_NAME);
}

/** What the catalog access query found for the user (counts, as the warehouse returns them). */
export interface CatalogAccessRow {
  is_owner?: unknown;
  can_create?: unknown;
  can_use?: unknown;
}

export interface CatalogAccess {
  canCreate: boolean;
  basis: string;
}

/** The access query's row -> can the user create a schema in the catalog, and why we think so. */
export function catalogAccess(row: CatalogAccessRow | undefined): CatalogAccess {
  const owner = Number(row?.is_owner ?? 0) > 0;
  const create = Number(row?.can_create ?? 0) > 0;
  const use = Number(row?.can_use ?? 0) > 0;
  if (owner) return { canCreate: true, basis: 'you own the catalog' };
  if (create && use) return { canCreate: true, basis: 'USE CATALOG and CREATE SCHEMA granted' };
  const missing = [use ? '' : 'USE CATALOG', create ? '' : 'CREATE SCHEMA'].filter(Boolean).join(' and ');
  return {
    canCreate: false,
    basis: `no ${missing} found for you (a metastore admin or a workspace-local group may still allow it)`,
  };
}
