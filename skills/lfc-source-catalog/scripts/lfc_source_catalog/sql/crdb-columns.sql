-- CockroachDB: pg-columns.sql's rows without its hidden columns (a table without a primary key has a hidden rowid,
-- its key: the table is keyless to a reader, as Debezium and the changefeed send it). No double quotes.
SELECT c.table_name, c.ordinal_position, c.column_name, c.data_type, c.character_maximum_length,
       c.numeric_precision, c.numeric_scale, c.datetime_precision, c.is_nullable, c.column_default
  FROM information_schema.columns c
  JOIN information_schema.tables t ON t.table_catalog = c.table_catalog AND t.table_schema = c.table_schema
                               AND t.table_name = c.table_name
 WHERE c.table_schema = '__SCHEMA__' AND ('__DB__' = '' OR c.table_catalog = '__DB__') AND t.table_type = 'BASE TABLE'
   AND NOT EXISTS (SELECT 1 FROM pg_class pc JOIN pg_namespace pn ON pn.oid = pc.relnamespace
                    WHERE pn.nspname = c.table_schema AND pc.relname = c.table_name AND pc.relispartition)
   AND c.is_hidden = 'NO'
