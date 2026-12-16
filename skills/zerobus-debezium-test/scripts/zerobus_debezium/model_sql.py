"""model_sql: what the test harness and compare_routes share about model-sql.py, the workload's SQL from a model (its
state, rounds and checks): its dialect for each engine. No imports, so a caller that only runs the workload doesn't
load the harness."""

SQLD = {"cockroachdb": "crdb", "postgres": "pg", "informix": "informix", "mysql": "mysql",
        "sqlserver": "mssql", "oracle": "oracle", "db2": "db2",
        "yugabytedb": "pg"}   # model-sql.py's --dialect
