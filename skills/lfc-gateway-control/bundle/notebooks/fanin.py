# Databricks notebook source
# MAGIC %md
# MAGIC # Create a fan-in ingestion (fanin_cdc)
# MAGIC
# MAGIC Set up like an [integrated CDC pipeline](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/sql-server-integrated-pipeline):
# MAGIC a name, the destination catalog and schema, the Unity Catalog connection and the objects. The connector type
# MAGIC `fanin_cdc` makes Lakeflow Connect gateways we control, one per connection, each with the same objects in its own
# MAGIC task, and the change log `cdc_log` they land into.
# MAGIC
# MAGIC `catalog` and `schema` hold this ingestion's own tables: the change log (`cdc_log`) and its state (`_fanin`).
# MAGIC Running the notebook again changes nothing it made already, and lands the new changes.

# COMMAND ----------

# ruff: noqa: F821  (a notebook: dbutils, spark and display are its built-ins)
dbutils.widgets.text("tests_repo_archive", "")
archive = dbutils.widgets.get("tests_repo_archive")
if not archive:
    raise ValueError("tests_repo_archive: the tests repo's archive URL (its main.zip) is needed to install the packages")
import subprocess
import sys

subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", f"lfc-packages @ {archive}#subdirectory=skills/lfc-packages/scripts"])
import lfc_packages  # noqa: E402
lfc_packages.install(["lfc-fanin", "lfc-gateway-control"], ref=archive)   # with the siblings they use (lfc-change-source), from the same archive

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create the fan-in
# MAGIC
# MAGIC Edit the values here, or pass them as job parameters (the bundle's variables). `tables` lists the source tables:
# MAGIC `database.schema.table`, or `database.schema.*` for every table in a schema.

# COMMAND ----------

for k, v in {"pipeline_name": "<pipeline-name>", "connector_type": "fanin_cdc",
             "connection_name": "<unity-catalog-connection-name>", "dest_catalog": "<destination-catalog>",
             "dest_schema": "<destination-schema>", "tables": "<source-database>.<source-schema>.<source-table>"}.items():
    dbutils.widgets.text(k, v)
arg = {k: dbutils.widgets.get(k) for k in ("pipeline_name", "connector_type", "connection_name", "dest_catalog",
                                         "dest_schema", "tables")}


def objects(tables: str) -> list:
    out = []
    for t in (x.strip() for x in tables.split(",") if x.strip() and x.strip() != "-"):
        db, sch, name = t.split(".", 2)
        out.append({"schema": {"source_catalog": db, "source_schema": sch}} if name == "*" else
                   {"table": {"source_catalog": db, "source_schema": sch, "source_table": name}})
    return out

# COMMAND ----------

from databricks.sdk import WorkspaceClient

from lfc_fanin import fanin  # noqa: E402
from lfc_gateway_control import fanin_cdc  # noqa: E402,F401  (registers the fanin_cdc connector type)

w = WorkspaceClient()

ingestion = fanin.create(
    w, spark,
    name=arg["pipeline_name"],
    catalog=arg["dest_catalog"],
    schema=arg["dest_schema"],
    ingestion_definition={
        "connection_name": arg["connection_name"],
        "connector_type": arg["connector_type"],
        "objects": objects(arg["tables"]),
        "code_archive": dbutils.widgets.get("tests_repo_archive"),   # restartPython cleared the first cell's variables
    },
)
print(f"Fan-in created: {ingestion['name']} ({ingestion['connector_type']}), change log {ingestion['log']}")
for part, what in ingestion["parts"].items():
    print(f"  {part}: {what}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Land the new changes
# MAGIC
# MAGIC Each run copies the change files that arrived since the last one into the change log, once each.

# COMMAND ----------

landed = fanin.land(w, spark, ingestion)
print(f"Landed: {landed}")
display(spark.sql(f"SELECT destination, operation, count(*) AS events FROM {ingestion['log']} GROUP BY ALL ORDER BY 1, 2"))
