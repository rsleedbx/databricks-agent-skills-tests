-- Each base table's change counters in __SCHEMA__ (MySQL, MariaDB: the database is the schema), from
-- performance_schema (needs SELECT on it; statschema's collect-activity-mysql.sql reads the same); table_rows is an
-- estimate.
SELECT t.table_name AS table_name, t.table_rows AS live, w.count_insert AS ins, w.count_update AS upd,
       w.count_delete AS del
  FROM information_schema.tables t
  LEFT JOIN performance_schema.table_io_waits_summary_by_table w
         ON w.object_type = 'TABLE' AND w.object_schema = t.table_schema AND w.object_name = t.table_name
 WHERE t.table_schema = '__SCHEMA__' AND t.table_type = 'BASE TABLE'
