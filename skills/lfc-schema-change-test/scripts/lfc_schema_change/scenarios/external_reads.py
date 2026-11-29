"""external-reads: who else can read a Lakeflow Connect destination streaming table? dbt (a table model, an incremental model
and a view over table_changes() from the streaming table, declared as a dbt source), UniForm (ALTER TABLE, then ALTER
STREAMING TABLE ... SET TBLPROPERTIES for Iceberg reads; this upgrades the table's protocol for good, so use a table kept
for this test only: UNIFORM=0 skips it), temporary table credentials for READ (what an external engine with Unity Catalog
credential vending asks for), the Iceberg REST catalog's loadTable, and a Delta Sharing share (dropped at the end).

Runs against a destination table a test kept (TABLE=catalog.schema.table). TABLE_KEY=<col>[,<col>]: the merge key of the
incremental model when the table has no primary-key constraint. Creates and drops a schema <prefix>_dbt_<epoch> next to the
table and a share <prefix>_share_<epoch>. Prints an OBSERVED row per case; nothing has a claimed answer yet.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

from lfc_change_source import pipeline

from ._shell import cut_f, head1, output_of

SHORT = "extread"
UNIFORM_PROPS = ("('delta.enableIcebergCompatV2' = 'true', 'delta.universalFormat.enabledFormats' = 'iceberg')")
ANSI = re.compile(r"\x1b\[[0-9;]*m")


def token(r) -> str:
    """The login's bearer token (the shell's dbx auth token). The REST client keeps no token of its own, so the SDK config
    signs a request and the token is the Authorization header's last word."""
    from databricks.sdk.core import Config
    kw = {"profile": r.profile} if r.profile else {}
    return Config(**kw).authenticate()["Authorization"].split(" ", 1)[1]


def dbt_err(out: str) -> str:
    """The dbt error lines (grep -A3 of the error kinds, minus the separators), three of them, cut to 300."""
    lines = ANSI.sub("", out).splitlines()
    keep = set()
    for i, ln in enumerate(lines):
        if re.search("Database Error|Runtime Error|Compilation Error", ln):
            keep.update(range(i, min(i + 4, len(lines))))
    picked = [lines[i] for i in sorted(keep)
              if not (lines[i] == "--" or "Error in model" in lines[i] or re.fullmatch(r" *", lines[i]))]
    return " ".join(re.sub(" +", " ", ln) for ln in picked[:3])[:300]


def run(r) -> None:
    table = r.e.get("TABLE") or ""
    parts = table.split(".")
    if len(parts) != 3 or not all(parts):
        raise r.Setup("TABLE: the catalog.schema.table of a kept destination table")
    tc, ts, tt = parts
    ft = f"`{tc}`.`{ts}`.`{tt}`"
    ds, share = f"{r.prefix}_dbt_{r.epoch}", f"{r.prefix}_share_{r.epoch}"

    def nothing_to_clean() -> None:   # this run made no pipeline or schema: the table belongs to the run that kept it
        return None
    r.cleanup = nothing_to_clean

    try:
        tbl = r.api.get(f"/api/2.1/unity-catalog/tables/{table}")
    except Exception as e:  # noqa: BLE001
        raise r.Setup(f"table {table} not found: {head1(output_of(e), 160)}")
    ap = tbl.get("pipeline_id") or ""
    tid = tbl["table_id"]
    gw = ""
    if r.e.get("MODE"):   # a caller's MODE wins (the run record)
        mode = r.mode
    elif not ap:
        mode = "unknown"
    else:
        try:
            spec = pipeline.spec(r.api, ap)
            gw = (spec.get("ingestion_definition") or {}).get("ingestion_gateway_id") or ""
            mode = "standard" if gw else "integrated"
        except Exception as e:  # noqa: BLE001
            mode = "unknown"
            r.log(f"pipeline {ap} couldn't be read ({head1(output_of(e), 160)}): mode recorded as unknown")
    # the kept table's pipeline is the report's runtime; never stopped or deleted by this run
    r.mode, r.ap, r.gw = mode, ap, gw
    r.log(f"run {r.epoch}: table {table} (pipeline {ap or 'none'}, {mode}), dbt schema {tc}.{ds}, share {share}")
    key = _merge_key(r, tbl)

    w = Path(tempfile.mkdtemp())
    try:
        _cases(r, w, table, (tc, ts, tt), ft, tid, ds, share, key)
        r.result_md("external-reads")
    finally:
        r.q_or(f"DROP SCHEMA IF EXISTS `{tc}`.`{ds}` CASCADE")
        r.q_or(f"DROP SHARE IF EXISTS `{share}`")
        shutil.rmtree(w, ignore_errors=True)


def _merge_key(r, tbl: dict) -> list:
    """The incremental model's merge key: TABLE_KEY if given, else the primary-key constraint's columns; plus __START_AT
    on an SCD type 2 table (one row per version). [] when there is none: the incremental step is skipped, not run keyless."""
    if r.e.get("TABLE_KEY"):
        key = r.e["TABLE_KEY"].split(",")
    else:
        key = sorted({c for tc_ in tbl.get("table_constraints") or []
                      for c in ((tc_.get("primary_key_constraint") or {}).get("child_columns") or [])})
    if key and any(c.get("name") == "__START_AT" for c in tbl.get("columns") or []):
        key = sorted(set(key + ["__START_AT"]))
    return key


def _cases(r, w: Path, table: str, parts: tuple, ft: str, tid: str, ds: str, share: str, key: list) -> None:
    tc, ts, tt = parts
    models = w / "dbt" / "models"
    models.mkdir(parents=True)
    host = re.sub(r"^https://", "", r.host or "").rstrip("/")
    (w / "dbt" / "dbt_project.yml").write_text('name: lfc_reads\nversion: "1.0"\nprofile: lfc_reads\nmodel-paths: [models]\n')
    (w / "dbt" / "profiles.yml").write_text(
        "lfc_reads:\n  target: t\n  outputs:\n    t:\n      type: databricks\n"
        f"      host: {host}\n      http_path: /sql/1.0/warehouses/{r.wh.id}\n"
        "      token: \"{{ env_var('DBT_DATABRICKS_TOKEN') }}\"\n"
        f"      catalog: {tc}\n      schema: {ds}\n")
    (w / "dbt" / "models" / "sources.yml").write_text(
        f"version: 2\nsources:\n  - name: lfc\n    database: {tc}\n    schema: {ts}\n    tables:\n      - name: {tt}\n")
    v = r.q_or(f"SELECT MAX(version) FROM (DESCRIBE HISTORY {ft})")
    if not re.fullmatch(r"[0-9]+", v):
        r.observe("dbt-lfc_changes", f"no table version to read changes from: {v[:200]}")
        v = ""
    (models / "lfc_copy.sql").write_text(
        "{{ config(materialized='table') }}\nselect * from {{ source('lfc', '" + tt + "') }}\n")
    if key:
        incr = "lfc_incr"
        (models / "lfc_incr.sql").write_text(
            "{{ config(materialized='incremental', unique_key=" + json.dumps(key, separators=(",", ":")) +
            ", incremental_strategy='merge') }}\nselect * from {{ source('lfc', '" + tt + "') }}\n")
    else:
        incr = ""
        r.observe("dbt-lfc_incr", f"skipped: no primary-key constraint on {table} and no TABLE_KEY (a merge without a key "
                  "would only append)")
    if v:
        n = int(v) - 1 if int(v) > 1 else 1
        (models / "lfc_changes.sql").write_text(
            "{{ config(materialized='view') }}\nselect * from table_changes('" + ft + "', " + str(n) + ")\n")
    env = {**os.environ, "DBT_DATABRICKS_TOKEN": token(r)}

    def dbt(*args: str) -> bool:   # passes when dbt reports one model passed (its exit is 0 when --select matches none)
        p = subprocess.run(["uvx", "--quiet", "--from", "dbt-databricks", "dbt", *args, "--profiles-dir", "."],
                           cwd=str(w / "dbt"), env=env, capture_output=True, text=True, check=False)
        out = p.stdout + p.stderr
        (w / "dbt.out").write_text(out)
        return p.returncode == 0 and re.search(r"PASS=1( |$)", ANSI.sub("", out), re.MULTILINE) is not None

    for m in ["lfc_copy", *([incr] if incr else []), *(["lfc_changes"] if v else [])]:
        if dbt("run", "--select", m):
            rows = r.q_or(f"SELECT COUNT(*) FROM `{tc}`.`{ds}`.{m}")
            r.observe(f"dbt-{m}", f"dbt run passed; rows {rows} (streaming table {r.q_or(f'SELECT COUNT(*) FROM {ft}')})")
        else:
            r.observe(f"dbt-{m}", f"dbt run failed: {dbt_err((w / 'dbt.out').read_text())}")
    if incr:
        if dbt("run", "--select", "lfc_incr"):
            rows = r.q_or(f"SELECT COUNT(*) FROM `{tc}`.`{ds}`.lfc_incr")
            r.observe("dbt-incremental-rerun", f"a second run of the incremental model passed; rows {rows}")
        else:
            r.observe("dbt-incremental-rerun", f"failed: {dbt_err((w / 'dbt.out').read_text())}")
    version_q = ('import importlib.metadata as m; print("dbt-core", m.version("dbt-core") + ", dbt-databricks", '
                 'm.version("dbt-databricks"))')
    ver = subprocess.run(["uvx", "--quiet", "--from", "dbt-databricks", "python", "-c", version_q],
                         cwd=str(w / "dbt"), capture_output=True, text=True, check=False)
    r.observe("dbt-version", (ver.stdout + ver.stderr).strip())

    # UniForm (Iceberg reads) on the pipeline's table
    if r.e.get("UNIFORM", "1") == "1":
        for kind in ("TABLE", "STREAMING TABLE"):
            label = kind.replace(" ", "-")
            try:
                r.q(f"ALTER {kind} {ft} SET TBLPROPERTIES {UNIFORM_PROPS}")
            except Exception as e:  # noqa: BLE001  refused: the answer; the next kind is tried
                r.observe(f"uniform-alter-{label}", f"refused: {head1(output_of(e), 260)}")
                continue
            prop = cut_f(r.q_or(f"SHOW TBLPROPERTIES {ft} ('delta.universalFormat.enabledFormats')"), 2)
            r.observe(f"uniform-alter-{label}", f"accepted; delta.universalFormat.enabledFormats now: {prop}")
            break

    # credential vending, the Iceberg REST catalog, Delta Sharing
    ms = r.api.get("/api/2.1/unity-catalog/metastore_summary")
    r.observe("metastore-external-access", f"external_access_enabled: {json.dumps(ms.get('external_access_enabled'))}")
    try:
        out = r.api.post("/api/2.1/unity-catalog/temporary-table-credentials", {"table_id": tid, "operation": "READ"})
        r.observe("vending", f"credentials issued ({','.join(sorted(out))}); not printed")
    except Exception as e:  # noqa: BLE001
        r.observe("vending", f"refused: {head1(str(e), 260)}")
    try:
        out = r.api.get(f"/api/2.1/unity-catalog/iceberg-rest/v1/catalogs/{tc}/namespaces/{ts}/tables/{tt}")
        loc = str(out.get("metadata-location") or "none")
        r.observe("iceberg-rest", f"loadTable answered: metadata-location {loc.rsplit('/', 1)[-1]}")
    except Exception as e:  # noqa: BLE001
        r.observe("iceberg-rest", f"refused: {head1(str(e), 260)}")
    try:
        r.q(f"CREATE SHARE `{share}`")
    except Exception as e:  # noqa: BLE001
        r.observe("sharing", f"CREATE SHARE refused: {head1(output_of(e), 200)}")
    else:
        try:
            r.q(f"ALTER SHARE `{share}` ADD TABLE {ft}")
        except Exception as e:  # noqa: BLE001
            r.observe("sharing", f"ALTER SHARE ADD TABLE refused: {head1(output_of(e), 260)}")
        else:
            rows = r.q_or(f"SHOW ALL IN SHARE `{share}`").splitlines()[:2]
            r.observe("sharing", "the streaming table was added to a share: "
                      + " ".join("\t".join(x.split("\t")[:2]) for x in rows))
