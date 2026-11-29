-- cockroachdb.sql for a login that may not read SHOW RANGES (the ranges' bytes): the same columns, rows from the table
-- statistics (crdb_internal.table_row_statistics: the tables the login can see), no bytes. CockroachDB's
-- pg_stat_user_tables is there but empty, so it can't stand in.
SELECT t.schema_name AS table_schema, t.name AS table_name,
       st.estimated_row_count AS rows_est,
       NULL AS rows_alt,
       NULL AS rows_size,
       NULL AS stats_time,
       0 AS row_bytes,
       0 AS lob_bytes,
       0 AS index_bytes,
       0 AS total_bytes,
       NULL AS logical_row_bytes,
       NULL AS database_bytes
  FROM crdb_internal.tables t
  JOIN information_schema.tables i ON i.table_schema = t.schema_name AND i.table_name = t.name
  LEFT JOIN crdb_internal.table_row_statistics st ON st.table_id = t.table_id
 WHERE t.database_name = '__DB__' AND i.table_type = 'BASE TABLE' AND ('__SCHEMA__' = '' OR t.schema_name = '__SCHEMA__')
