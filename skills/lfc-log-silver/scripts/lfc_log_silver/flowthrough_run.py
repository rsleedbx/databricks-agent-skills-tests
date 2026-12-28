"""flowthrough_run: what the FlowThrough run notebook (skills/lfc-log-silver/notebooks/flowthrough_run.py) does, as
functions a test can call. A flowthrough config lives in its silver schema's volume `flowthrough`, at
/Volumes/<catalog>/<schema>/flowthrough/flowthrough.yaml: the ft-config app's Save writes it there, and a job given the
YAML inline saves it there too, so every later run (and the app's Open) reads the same file.

    from lfc_log_silver import flowthrough_run
    out = flowthrough_run.run("plan", yaml_path="/Volumes/main/ft/flowthrough/flowthrough.yaml", session=spark)
    out = flowthrough_run.run("plan", yaml=text, session=spark)          # saves the YAML first, then plans it
"""
from __future__ import annotations

import os
import re
import time

from . import flowthrough_config, flowthrough_plan

VOLUME = "flowthrough"
CONFIG_FILE = "flowthrough.yaml"
ACTIONS = ("plan",)   # apply: internal for now
SAFE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_-]{0,254}$")
CONFIG_PATH = re.compile(r"^/Volumes/[A-Za-z0-9_-]+/[A-Za-z0-9_-]+/flowthrough/flowthrough\.yaml$")
SCHEMA_COMMENT = "FlowThrough: silver tables, state and the saved config (volume flowthrough)"
VOLUME_COMMENT = "FlowThrough config: flowthrough.yaml, earlier versions as flowthrough.<UTC time>.yaml"


class LocalFiles:
    """Files by path; on Databricks compute /Volumes/... paths are plain files."""

    def read(self, path: str) -> str | None:
        if not os.path.exists(path):
            return None
        with open(path) as fh:
            return fh.read()

    def write(self, path: str, text: str) -> None:
        with open(path, "w") as fh:
            fh.write(text)


def config_path(catalog: str, schema: str) -> str:
    for n in (catalog, schema):
        if not SAFE.match(n or ""):
            raise ValueError(f"unsupported catalog or schema name for a volume path: {n!r}")
    return f"/Volumes/{catalog}/{schema}/{VOLUME}/{CONFIG_FILE}"


def backup_name(at: float) -> str:
    return time.strftime("flowthrough.%Y%m%dT%H%M%SZ.yaml", time.gmtime(at))


def save(text: str, session, files=None, now: float | None = None) -> dict:
    """Create the config's silver schema and its volume flowthrough when missing, keep the file there as
    flowthrough.<UTC time>.yaml, and write the config as flowthrough.yaml. -> {path, backup}"""
    st = flowthrough_config.settings(text)
    cat, sv = st.catalog, st.schema
    path = config_path(cat, sv)
    q = flowthrough_plan._ident
    session.sql(f"CREATE SCHEMA IF NOT EXISTS {q(cat)}.{q(sv)} COMMENT '{SCHEMA_COMMENT}'")
    session.sql(f"CREATE VOLUME IF NOT EXISTS {q(cat)}.{q(sv)}.{q(VOLUME)} COMMENT '{VOLUME_COMMENT}'")
    files = files or LocalFiles()
    before = files.read(path)
    backup = ""
    if before is not None and before != text:
        backup = f"{path.rsplit('/', 1)[0]}/{backup_name(time.time() if now is None else now)}"
        files.write(backup, before)
    files.write(path, text)
    return {"path": path, "backup": backup}


def run(action: str = "plan", yaml_path: str = "", yaml: str = "", session=None, files=None,
        now: float | None = None) -> dict:
    """One run of the notebook: the config from yaml_path, or yaml saved to its volume first; then the action.
    -> {action, yaml_path, saved, summary, checks, failed} (JSON-able: the notebook's exit value)."""
    if action not in ACTIONS:
        raise ValueError(f"action {action!r}: only plan for now (apply is internal for now)")
    if bool(yaml_path) == bool(yaml.strip()):
        raise ValueError("give one of yaml_path (a saved flowthrough.yaml) or yaml (the config's text)")
    files = files or LocalFiles()
    saved = None
    if yaml.strip():
        saved = save(yaml, session, files, now)
        yaml_path = saved["path"]
    if not CONFIG_PATH.match(yaml_path):
        raise ValueError(f"yaml_path must be /Volumes/<catalog>/<schema>/flowthrough/flowthrough.yaml, got {yaml_path!r}")
    text = files.read(yaml_path)
    if text is None:
        raise FileNotFoundError(yaml_path)
    p = flowthrough_plan.plan(text, session=session, check=True)
    checks = [{"status": s, "check": w} for s, w in p.checks]
    return {"action": action, "yaml_path": yaml_path, "saved": saved, "summary": p.summary(), "checks": checks,
            "failed": sum(1 for c in checks if c["status"] == "FAIL")}
