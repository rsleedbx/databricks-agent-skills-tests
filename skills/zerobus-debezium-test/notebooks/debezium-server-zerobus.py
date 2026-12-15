# Databricks notebook source
# MAGIC %md
# MAGIC # Debezium Server -> Zerobus, run from a notebook
# MAGIC
# MAGIC Runs Debezium Server (the standalone Debezium distribution) as a child process of this notebook. Its Zerobus sink
# MAGIC writes every change, as Debezium's envelope, into one append-only bronze table, `cdc_log`. Nothing here writes
# MAGIC through Spark: the notebook only starts the process, watches it and stops it. Everything it does is
# MAGIC `zerobus_debezium.workspace_server.run` (installed from `package`): this notebook sets its widgets and calls it.
# MAGIC
# MAGIC `engine` is `postgres`, `sqlserver`, `mysql`, `oracle` or `db2`; the connector settings for each come from the
# MAGIC skill's `zerobus_debezium.engines` (installed from `package`). Prepare the source for capture first (the same
# MAGIC module's `setup` steps: CDC, a publication, ARCHIVELOG, ASN capture).
# MAGIC
# MAGIC ### Requirements
# MAGIC - **Serverless or classic compute.** Debezium Server needs Java 21: the notebook downloads a Java 21 runtime
# MAGIC   (Eclipse Temurin) and the Debezium Server package once into the Volume, then runs from local disk.
# MAGIC - Outbound access to the database, to `repo1.maven.org`, `api.adoptium.net` and GitHub (the first run), and to
# MAGIC   the workspace's Zerobus endpoint.
# MAGIC - The bronze table and a service principal with `USE CATALOG`, `USE SCHEMA` and `SELECT, MODIFY` on it; its OAuth
# MAGIC   secret and the database password in a secret scope.
# MAGIC
# MAGIC ### Stop and start
# MAGIC Each producer (`name`) has its own folder in the Volume: its offsets, schema history, STOP file and `status.json`.
# MAGIC A new run with the same name resumes where the last one stopped. The job loop stops Debezium (SIGTERM, so it
# MAGIC flushes its offsets) on the STOP file, after `idle_timeout_sec` with no new rows from it, after
# MAGIC `max_runtime_sec`, or when the job run is cancelled. Prefer the STOP file: a cancel on serverless ends the run
# MAGIC and Debezium (tested) without this notebook's cleanup, so `status.json` keeps its last state and the settings
# MAGIC file stays on that compute's local disk until the compute is recycled.

# COMMAND ----------

# The widgets (zerobus_debezium.workspace_server.WIDGETS: every one a caller can set; the defaults here)
dbutils.widgets.text("package", "https://github.com/rsleedbx/databricks-agent-skills-tests/archive/refs/heads/main.zip")   # the repo's archive, or a wheel of zerobus_debezium
dbutils.widgets.text("archive", "https://github.com/rsleedbx/databricks-agent-skills-tests/archive/refs/heads/main.zip")   # with a wheel: where its siblings come from
NAMES = ["name", "engine", "catalog", "schema", "volume", "log_table", "db_host", "db_port", "db_name", "db_user",
         "secret_scope", "secret_key", "zb_client_id", "zb_secret_key", "zb_endpoint", "tables", "db_schema",
         "offsets_on", "conn_options", "slot_name", "publication_name", "heartbeat_ms", "debezium_version",
         "java_major", "idle_timeout_sec", "max_runtime_sec", "start_timeout_sec"]
for n in NAMES:
    dbutils.widgets.text(n, "")   # empty: workspace_server's default

# COMMAND ----------

# The skill's package: pip from a Python cell, as the source is a widget. zerobus-debezium with the siblings it uses,
# from the repo's archive (package itself when it is one, an old #subdirectory= fragment dropped, else archive); then
# a wheel the caller built, over the archive's copy
import subprocess
import sys

PIP = [sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check"]
base = dbutils.widgets.get("package").split("#")[0]
archive = base if base.endswith(".zip") else dbutils.widgets.get("archive")
subprocess.run(PIP + [f"lfc-packages @ {archive}#subdirectory=skills/lfc-packages/scripts"], check=True)
import lfc_packages  # noqa: E402
lfc_packages.install(["zerobus-debezium"], ref=archive)
if not base.endswith(".zip"):
    subprocess.run(PIP + ["--no-deps", "--force-reinstall", dbutils.widgets.get("package")], check=True)

# COMMAND ----------

# Debezium Server until a stop trigger: the STOP file, idle, max runtime, a cancel, or the process ending
from zerobus_debezium import workspace_server  # noqa: E402

got = workspace_server.run({n: dbutils.widgets.get(n) or None for n in NAMES}, spark, dbutils)

# COMMAND ----------

# The producer's newest events (VARIANT columns as text: display() on serverless can't show VARIANT)
display(spark.sql(f"""SELECT destination, operation, key::STRING AS key, value:before::STRING AS before,
  value:after::STRING AS after FROM {got['log']} WHERE startswith(destination, '{got['prefix']}.')
ORDER BY value:ts_ms::BIGINT DESC LIMIT 20"""))
