-- Each table's change counters in __SCHEMA__ since the statistics were last reset (PostgreSQL, YugabyteDB, CockroachDB):
-- live rows, and rows inserted, updated and deleted. Readable by any login (pg_stat_user_tables).
SELECT relname AS table_name, n_live_tup AS live, n_tup_ins AS ins, n_tup_upd AS upd, n_tup_del AS del
  FROM pg_stat_user_tables WHERE schemaname = '__SCHEMA__'
