# Databricks notebook source
# MAGIC %md
# MAGIC # Verify one module against its plan
# MAGIC Bronze (a schema per LOB, every table), n:1 (all_<table> with the LOB column), the marts' views; with data,
# MAGIC the rows carried through and the pack's signal read back from gold per LOB (lfc_lakehouse_builder.verify). The
# MAGIC refresh job's last task: it fails when a check does.

# COMMAND ----------

for name in ("module", "catalog", "prefix", "archive", "connection", "database", "control"):
    dbutils.widgets.text(name, "")

# COMMAND ----------

ARCHIVE = dbutils.widgets.get("archive")
import subprocess, sys
# the pack with the siblings it uses, all from the one archive (lfc-packages knows which)
subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", f"lfc-packages @ {ARCHIVE}#subdirectory=skills/lfc-packages/scripts"])
import lfc_packages
lfc_packages.install(["lfc-lakehouse-builder"], ref=ARCHIVE)
dbutils.library.restartPython()

# COMMAND ----------

from lfc_lakehouse_builder.verify import job
job(spark, {k: dbutils.widgets.get(k) for k in ("module", "catalog", "prefix", "connection", "database", "control")},
    plan_path="../source/plan.json", marts_dir="../marts", show=display)
