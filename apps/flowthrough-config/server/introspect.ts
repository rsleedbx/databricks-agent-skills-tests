// Source catalog browsing through remote_query: databases, then schemas, then tables, one batched source query a hop.
// The source query is built here and bound as one constant parameter (remote_query takes constants only), so
// user-picked names go in as escaped string literals, never as SQL text.
export type Hop = 'databases' | 'schemas' | 'tables';
export const BROWSABLE = ['SQLSERVER', 'POSTGRESQL'] as const;
export type Browsable = (typeof BROWSABLE)[number];

const NAME = /^[A-Za-z0-9_$#@.\- ]{1,128}$/;

export function checkName(n: string): string {
  if (!NAME.test(n)) throw new Error(`unsupported name: ${JSON.stringify(n)}`);
  return n;
}

const lit = (n: string) => `'${checkName(n).replace(/'/g, "''")}'`;
const list = (ns: string[]) => {
  if (ns.length === 0 || ns.length > 2000) throw new Error('pick 1-2,000 schemas');
  return ns.map(lit).join(',');
};

export interface SourceQuery {
  database: string; // remote_query's database option
  query: string;
}

// Columns every engine returns, so the UI is engine-neutral:
//   databases: database_name
//   schemas:   schema_name, tables, ct_tables, cdc_tables
//   tables:    schema_name, table_name, has_pk, ct_enabled, cdc_enabled, can_read_changes, row_estimate, column_count
export function sourceQuery(type: Browsable, hop: Hop, database?: string, schemas: string[] = []): SourceQuery {
  if (type === 'SQLSERVER') {
    if (hop === 'databases') return { database: 'master', query: 'SELECT name AS database_name FROM sys.databases WHERE database_id > 4' };
    const db = checkName(database ?? '');
    if (hop === 'schemas')
      return {
        database: db,
        query:
          'SELECT s.name AS schema_name, COUNT(t.object_id) AS tables, ' +
          'SUM(CASE WHEN ct.object_id IS NOT NULL THEN 1 ELSE 0 END) AS ct_tables, ' +
          'SUM(CASE WHEN t.is_tracked_by_cdc = 1 THEN 1 ELSE 0 END) AS cdc_tables ' +
          'FROM sys.schemas s JOIN sys.tables t ON t.schema_id = s.schema_id ' +
          'LEFT JOIN sys.change_tracking_tables ct ON ct.object_id = t.object_id ' +
          'WHERE t.is_ms_shipped = 0 GROUP BY s.name',
      };
    return {
      database: db,
      query:
        'SELECT s.name AS schema_name, t.name AS table_name, ' +
        'CASE WHEN EXISTS (SELECT 1 FROM sys.indexes i WHERE i.object_id = t.object_id AND i.is_primary_key = 1) THEN 1 ELSE 0 END AS has_pk, ' +
        'CASE WHEN ct.object_id IS NOT NULL THEN 1 ELSE 0 END AS ct_enabled, CAST(t.is_tracked_by_cdc AS int) AS cdc_enabled, ' +
        "ISNULL(HAS_PERMS_BY_NAME(QUOTENAME(s.name) + '.' + QUOTENAME(t.name), 'OBJECT', 'VIEW CHANGE TRACKING'), 0) AS can_read_changes, " +
        'CAST((SELECT SUM(p.rows) FROM sys.partitions p WHERE p.object_id = t.object_id AND p.index_id IN (0, 1)) AS bigint) AS row_estimate, ' +
        '(SELECT COUNT(*) FROM sys.columns c WHERE c.object_id = t.object_id) AS column_count ' +
        'FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id ' +
        'LEFT JOIN sys.change_tracking_tables ct ON ct.object_id = t.object_id ' +
        `WHERE t.is_ms_shipped = 0 AND s.name IN (${list(schemas)})`,
    };
  }
  // PostgreSQL: no CT; "cdc" means logical replication can carry the table's changes: replica identity full or index,
  // or default (the primary key) when the table has one.
  if (hop === 'databases')
    return { database: 'postgres', query: 'SELECT datname AS database_name FROM pg_database WHERE NOT datistemplate' };
  const db = checkName(database ?? '');
  if (hop === 'schemas')
    return {
      database: db,
      query:
        "SELECT n.nspname AS schema_name, COUNT(*) AS tables, 0 AS ct_tables, SUM(CASE WHEN c.relreplident IN ('f','i') OR (c.relreplident = 'd' AND EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conrelid = c.oid AND k.contype = 'p')) THEN 1 ELSE 0 END) AS cdc_tables " +
        "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r','p') " +
        "AND n.nspname NOT IN ('pg_catalog','information_schema') AND n.nspname NOT LIKE 'pg_toast%' GROUP BY n.nspname",
    };
  return {
    database: db,
    query:
      'SELECT n.nspname AS schema_name, c.relname AS table_name, ' +
      "CASE WHEN EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conrelid = c.oid AND k.contype = 'p') THEN 1 ELSE 0 END AS has_pk, " +
      "0 AS ct_enabled, CASE WHEN c.relreplident IN ('f','i') OR (c.relreplident = 'd' AND EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conrelid = c.oid AND k.contype = 'p')) THEN 1 ELSE 0 END AS cdc_enabled, " +
      "CASE WHEN has_table_privilege(c.oid, 'SELECT') THEN 1 ELSE 0 END AS can_read_changes, " +
      'CAST(GREATEST(c.reltuples, 0) AS bigint) AS row_estimate, ' +
      '(SELECT COUNT(*) FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped) AS column_count ' +
      "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r','p') " +
      `AND n.nspname IN (${list(schemas)})`,
  };
}

/** The Databricks SQL that runs a source query through a connection; all three values are bound parameters.
 * remote_query wraps the source query in a subquery (SQL Server refuses ORDER BY there), so sorting happens here. */
export const REMOTE_QUERY_SQL = 'SELECT * FROM remote_query(:conn, database => :db, query => :q) ORDER BY ALL';
