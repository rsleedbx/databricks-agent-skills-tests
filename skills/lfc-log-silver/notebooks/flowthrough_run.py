# Databricks notebook source
# MAGIC %md
# MAGIC # FlowThrough run
# MAGIC One notebook for every FlowThrough run: from a Git folder (fill the widgets, Run all), or a job (the bundle in
# MAGIC `skills/lfc-log-silver/bundle`, or a job's `git_source`). Widgets / job parameters:
# MAGIC - `catalog` and `schema`: the silver schema; the run reads `/Volumes/<catalog>/<schema>/flowthrough/flowthrough.yaml`
# MAGIC   (the ft-config app's Save writes it, or upload it in Catalog Explorer). When it's missing the run fails with
# MAGIC   one line saying where to upload it (the schema and volume are made first when you may). Overrides, instead:
# MAGIC - `yaml_path`: another saved config path of that form, **or**
# MAGIC - `yaml`: the config's text; it is saved to that path first (the schema and its volume `flowthrough` are created when missing), so later runs give `yaml_path`;
# MAGIC - `action`: `plan` (a dry run: `flowthrough_plan.plan(..., check=True)` reads the source and the catalog, read-only). Apply is internal for now;
# MAGIC - `ref`: the git ref lfc-log-silver is installed from; set it to the job's branch.
# MAGIC
# MAGIC The result is the run's exit value (JSON: summary, checks, failed), which the app reads with the run's output.

# COMMAND ----------

# The widgets first, so a Git folder's first Run all shows them (fill catalog and schema, then Run all again).
for name, default in (("catalog", ""), ("schema", ""), ("action", "plan"), ("ref", "main"), ("yaml_path", ""), ("yaml", "")):
    dbutils.widgets.text(name, default)  # noqa: F821 - a notebook global

# COMMAND ----------

# MAGIC %pip install --quiet "lfc-packages @ https://github.com/rsleedbx/databricks-agent-skills-tests/archive/main.zip#subdirectory=skills/lfc-packages/scripts"

# COMMAND ----------

import lfc_packages

ref = dbutils.widgets.get("ref")  # noqa: F821
lfc_packages.install(["lfc-log-silver"], ref=ref)   # with their dependencies
# again, forced: pip takes a package of the same version from another ref as installed (a notebook's second Run all)
lfc_packages.install(["lfc-log-silver"], ref=ref, pip_args=["--force-reinstall", "--no-deps"])
dbutils.library.restartPython()  # noqa: F821

# COMMAND ----------

import json

from lfc_log_silver import flowthrough_run

w = {n: dbutils.widgets.get(n) for n in ("catalog", "schema", "action", "yaml_path", "yaml")}  # noqa: F821
try:
    out = flowthrough_run.run(w["action"], yaml_path=w["yaml_path"], yaml=w["yaml"], catalog=w["catalog"],
                              schema=w["schema"], session=spark,  # noqa: F821
                              host=spark.conf.get("spark.databricks.workspaceUrl", ""))  # noqa: F821
except (flowthrough_run.MissingConfig, ValueError) as e:
    raise RuntimeError(str(e)) from None   # one line: what to do
print(out["summary"])
dbutils.notebook.exit(json.dumps(out))  # noqa: F821
