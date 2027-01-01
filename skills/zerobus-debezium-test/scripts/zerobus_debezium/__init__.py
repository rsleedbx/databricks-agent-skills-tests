"""zerobus_debezium: a source's changes through Debezium into Zerobus, a bronze cdc_log, and FlowThrough silver.

Its modules are of two kinds, and a route module never imports a test module (tests/test_roles.py checks it):
- ROUTE: what a deployment runs against its own database: the workspace's objects, the producer's settings, the
  snapshot rules, silver (workspace: the steps every route shares). Debezium inside the workspace: run_in_ws; on a host of
  yours: run_in_vm; CockroachDB's own changefeed, its files copied into a Volume: run_cdf; all through route. (settings still holds the test's flags too.)
- TEST: the test harness: it makes a source, runs a workload, stops and restarts the producer, and checks claims
  against the source. vm also holds the route with Debezium outside the workspace, until that moves out.
"""
ROUTE = ("destination", "engines", "kafka_connect", "layout", "names", "settings", "silver_pipeline", "snaps", "run_in_ws", "run_in_vm", "run_cdf", "crdb_export", "perf", "control",
         "remote_schema", "route", "workspace", "workspace_server", "classic_snap", "sources_file")
TEST = ("vm_app", "harness_run", "audit", "calibrate", "compare_routes", "host_reads", "scale_grid", "model_sql", "modes", "outputs", "bronze_rounds", "run_all", "runs", "slopes", "source", "source_master", "sweep", "synth_source", "vm", "change_sources", "producers", "round_steps", "routing_policy", "run_claims", "run_cleanup", "run_sources", "schema_document", "silver_build", "snapshot_export", "snapshot_tables", "source_changes")
