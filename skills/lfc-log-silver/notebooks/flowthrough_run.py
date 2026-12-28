# Databricks notebook source
# MAGIC %md
# MAGIC # FlowThrough run
# MAGIC One notebook for every FlowThrough run, started straight from GitHub (a job's `git_source`). Job parameters:
# MAGIC - `yaml_path`: a saved config, `/Volumes/<catalog>/<schema>/flowthrough/flowthrough.yaml` (the ft-config app's Save writes it), **or**
# MAGIC - `yaml`: the config's text; it is saved to that path first (the schema and its volume `flowthrough` are created when missing), so later runs give `yaml_path`;
# MAGIC - `action`: `plan` (a dry run: `flowthrough_plan.plan(..., check=True)` reads the source and the catalog, read-only). Apply is internal for now;
# MAGIC - `ref`: the git ref lfc-log-silver is installed from; set it to the job's branch.
# MAGIC
# MAGIC The result is the run's exit value (JSON: summary, checks, failed), which the app reads with the run's output.

# COMMAND ----------

# MAGIC %pip install --quiet "lfc-packages @ https://github.com/rsleedbx/databricks-agent-skills-tests/archive/main.zip#subdirectory=skills/lfc-packages/scripts"

# COMMAND ----------

import lfc_packages

dbutils.widgets.text("ref", "main")  # noqa: F821 - a notebook global
lfc_packages.install(["lfc-log-silver"], ref=dbutils.widgets.get("ref"))  # noqa: F821
dbutils.library.restartPython()  # noqa: F821

# COMMAND ----------

import json

from lfc_log_silver import flowthrough_run

for name, default in (("action", "plan"), ("yaml_path", ""), ("yaml", "")):
    dbutils.widgets.text(name, default)  # noqa: F821
out = flowthrough_run.run(dbutils.widgets.get("action"), yaml_path=dbutils.widgets.get("yaml_path"),  # noqa: F821
                          yaml=dbutils.widgets.get("yaml"), session=spark)  # noqa: F821
print(out["summary"])
dbutils.notebook.exit(json.dumps(out))  # noqa: F821
