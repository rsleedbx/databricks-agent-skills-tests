-- One row per table in database __DB__ (size.sh puts the --database name here), on CockroachDB. The PostgreSQL query
-- (postgres.sql) doesn't run on CockroachDB: it needs pg_relation_size and pg_stats. Here: rows from the table
-- statistics (crdb_internal.table_row_statistics, which counts from statistics and is NULL-free only after the first
-- automatic statistics run); bytes from each table's own span (crdb_internal.tenant_span_stats over
-- crdb_internal.table_span: its rows and indexes), the live bytes (MVCC's current versions, what a snapshot reads).
-- Not SHOW RANGES: a small database's tables share ranges, and a range's bytes went to the table it starts in (the
-- 1-row warehouse got 157 MB, the 1.2M-row order_line 0; 2026-12-15, TPC-C on v25.4). Tested as the connection's
-- user (lfc_user) through remote_query.
WITH tb AS (
  SELECT t.table_id AS tid, t.schema_name, t.name FROM crdb_internal.tables t
    JOIN information_schema.tables i ON i.table_schema = t.schema_name AND i.table_name = t.name
   WHERE t.database_name = '__DB__' AND i.table_type = 'BASE TABLE'
), sz AS (
  SELECT tb.tid, (s.stats->'total_stats'->>'live_bytes')::INT8 AS live
    FROM tb, LATERAL crdb_internal.tenant_span_stats(ARRAY(SELECT (crdb_internal.table_span(tb.tid)[1],
                                                                   crdb_internal.table_span(tb.tid)[2]))) s
)
SELECT tb.schema_name AS table_schema, tb.name AS table_name,
       st.estimated_row_count AS rows_est,
       NULL AS rows_alt,
       NULL AS rows_size,
       NULL AS stats_time,
       coalesce(sz.live, 0)::BIGINT AS row_bytes,
       0 AS lob_bytes,
       0 AS index_bytes,
       coalesce(sz.live, 0)::BIGINT AS total_bytes,
       NULL AS logical_row_bytes,
       (SELECT coalesce(sum(live), 0)::BIGINT FROM sz) AS database_bytes
  FROM tb
  LEFT JOIN sz ON sz.tid = tb.tid
  LEFT JOIN crdb_internal.table_row_statistics st ON st.table_id = tb.tid
