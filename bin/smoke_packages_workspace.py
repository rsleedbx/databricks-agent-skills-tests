#!/usr/bin/env python3
"""bin/smoke_packages_workspace.py --profile P [--ref REF] [--folder DIR] [NAME...]: each package installed alone in a
serverless job of its own, from the repo's archive at REF (pushed), then lfc_packages.smoke() there.

The workspace twin of `packages.py clean`: a fresh serverless environment per package, lfc-packages installed from
the archive, install([NAME]) (its closure from the same archive), restartPython, every module imported from
site-packages and its data files checked. All runs start at once; each line says ok or the problems and the run's
link. NAME: pip names, skill folders or import names (default: every package). Exit 1 when one fails.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

R = Path(__file__).resolve().parent.parent
for d in ("lfc-rest", "lfc-change-source", "lfc-packages"):
    sys.path.insert(0, str(R / "skills" / d / "scripts"))
from lfc_change_source import jobs  # noqa: E402
from lfc_packages import archive, catalog, resolve  # noqa: E402
from lfc_rest import Rest  # noqa: E402

NOTEBOOK = '''# Databricks notebook source
# ruff: noqa: F821
dbutils.widgets.text("archive", "")
dbutils.widgets.text("package", "")
import subprocess
import sys

archive = dbutils.widgets.get("archive")   # lfc_packages.archive(ref), from the laptop
subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", f"lfc-packages @ {archive}#subdirectory=skills/lfc-packages/scripts"])
import lfc_packages
lfc_packages.install([dbutils.widgets.get("package")], ref=archive)

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import json

import lfc_packages

dbutils.notebook.exit(json.dumps(lfc_packages.smoke([dbutils.widgets.get("package")])))
'''


def main(argv: list | None = None) -> int:
    ap = argparse.ArgumentParser(description="Smoke-test each package alone in a serverless job.")
    ap.add_argument("names", nargs="*")
    ap.add_argument("--profile", required=True)
    ap.add_argument("--ref", default="main", help="a pushed branch, tag or commit of the repo (default main)")
    ap.add_argument("--folder", help="the workspace folder for the notebook (default: your home's lfc-packages/)")
    a = ap.parse_args(argv)
    api = Rest.connect(a.profile)
    cat = catalog()
    targets = [resolve(n, cat) for n in a.names] if a.names else sorted(cat)
    me = api.me()["userName"]
    path = jobs.upload_notebook(api, f"{a.folder or f'/Users/{me}/lfc-packages'}/smoke", NOTEBOOK)
    runs = {pip: jobs.submit(api, f"smoke-{pip}", path, {"archive": archive(a.ref), "package": pip}) for pip in targets}
    bad = 0
    for pip, rid in runs.items():
        st = jobs.wait(api, rid)
        out = jobs.output(api, st["task_run_id"]) if st["task_run_id"] else {}
        problems = json.loads(out["notebook_output"]["result"]) if st["result"] == "SUCCESS" and out.get(
            "notebook_output", {}).get("result") else [out.get("error") or st["result"] or st["life_cycle"]]
        bad += bool(problems)
        print(f"  {'FAIL' if problems else 'ok  '}  {pip}  {st['url']}")
        for p in problems:
            print(f"        {p}")
    print(f"workspace smoke at {a.ref}: {len(runs)} packages, {bad} failed")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
