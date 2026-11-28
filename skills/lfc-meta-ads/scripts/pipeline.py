#!/usr/bin/env python3
"""pipeline.py --profile <name> --connection <name> --account <act_id> --catalog <c> --schema <s> --name <pipeline>
            [--tables t1,t2,...] [--scd2 t1,t2] [--custom-report <dest_table>=<options.json>]...
            [--start-date YYYY-MM-DD] [--lookback <days>] [--dry-run]
Creates (or updates, when a pipeline of that name exists) a Meta Ads ingestion pipeline and its destination schema.

  --profile       the CLI profile on a laptop (PROFILE does the same); none in a workspace, which signs in as itself
  --tables        source tables (default: the 8 documented objects). Objects, prebuilt reports and ad_insights mix freely.
                  ad_accounts (every ad account the connection's Meta user can see) is read from source schema
                  "default", not the ad account.
  --scd2          tables to keep as SCD type 2 (history); the docs allow it for ads, ad_sets and campaigns only.
  --custom-report one custom_report object: its destination table and a JSON file holding custom_report_options
                  (level, breakdowns, action_breakdowns, time_increment, action_report_time,
                  action_attribution_windows). Repeat for more reports. Examples: ../references/custom-report-*.json
  --start-date    meta_ads_options.start_date for ad_insights, prebuilt and custom reports (default: connector's,
                  36 months back; a shorter range reads fewer days from Meta's Insights API on the first run)
  --lookback      meta_ads_options.custom_insights_lookback_window in days (connector default 7)
  --dry-run       print the pipeline JSON and stop
Prints the pipeline id on stdout's last line and the pipeline and schema links.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from urllib.parse import quote

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

from lfc_meta_ads import Fail, connect, link, not_found, parser, run_main

TABLES = "campaigns,ad_sets,ads,ad_images,ad_creatives,ad_videos,custom_audiences,custom_conversions"
BREAKDOWNS = os.path.join(HERE, "..", "references", "meta-breakdowns.tsv")
SHOW_DIAGRAM = os.path.join(HERE, "..", "..", "lfc-pipeline-diagram", "scripts", "show_diagram.py")


def is_insights(table: str) -> bool:
    """insights-style tables take meta_ads_options; object tables don't."""
    return table == "ad_insights" or table.endswith("_report")


def meta_options(start: str, look: str, custom=None) -> dict:
    """meta_ads_options: start_date, custom_insights_lookback_window, and custom_report_options when given."""
    out = {}
    if start:
        out["start_date"] = start
    if look:
        out["custom_insights_lookback_window"] = int(look)
    if custom is not None:
        out["custom_report_options"] = custom
    return out


def breakdowns_listed(bset: str) -> bool:
    """The breakdown combination is one of the ones Meta lists (references/meta-breakdowns.tsv)."""
    with open(BREAKDOWNS) as f:
        return any(line.startswith(bset + "\t") for line in f)


def find_pipeline(api, name: str) -> str:
    for p in api.pages("/api/2.0/pipelines", "statuses", filter=f"name LIKE '{name}'"):
        if p.get("name") == name:
            return p.get("pipeline_id") or ""
    return ""


def ensure_schema(api, catalog: str, schema: str) -> None:
    full = f"{catalog}.{schema}"
    try:
        api.get(f"/api/2.1/unity-catalog/schemas/{quote(full)}")
    except Exception as e:
        if not not_found(e):
            raise
        api.post("/api/2.1/unity-catalog/schemas", {"name": schema, "catalog_name": catalog})


def _main(argv, api):
    p = parser(__doc__, "pipeline.py")
    p.add_argument("--connection", default="")
    p.add_argument("--account", default="")
    p.add_argument("--catalog", default="")
    p.add_argument("--schema", default="")
    p.add_argument("--name", default="")
    p.add_argument("--tables", default=TABLES)
    p.add_argument("--scd2", default="")
    p.add_argument("--custom-report", action="append", default=[], dest="custom")
    p.add_argument("--start-date", default="")
    p.add_argument("--lookback", default="")
    p.add_argument("--dry-run", action="store_true")
    a = p.parse_args(argv)
    usage = __doc__
    for flag in ("connection", "account", "catalog", "schema", "name"):
        if not getattr(a, flag):
            raise Fail(f"missing --{flag}", 2, usage)
    if not re.fullmatch(r"act_[0-9]+", a.account):
        raise Fail("--account is the ad account id with its act_ prefix, e.g. act_1234567890", 2, usage)
    if a.start_date and not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", a.start_date):
        raise Fail("--start-date is YYYY-MM-DD", 2, usage)
    if a.lookback and not re.fullmatch(r"[0-9]+", a.lookback):
        raise Fail("--lookback is a number of days", 2, usage)

    scd2 = [t for t in a.scd2.split(",") if t]
    objects = []
    for t in (x for x in a.tables.split(",") if x):
        if not re.fullmatch(r"[a-z0-9_]+", t):
            raise Fail(f"bad table name: {t}", 2)
        table = {"source_schema": "default" if t == "ad_accounts" else a.account, "source_table": t,
                 "destination_catalog": a.catalog, "destination_schema": a.schema}
        if t in scd2:
            table["table_configuration"] = {"scd_type": "SCD_TYPE_2"}
        if is_insights(t):
            mo = meta_options(a.start_date, a.lookback)
            if mo:
                table["connector_options"] = {"meta_ads_options": mo}
        objects.append({"table": table})

    for cr in a.custom:
        dest, _, path = cr.partition("=")
        if not (re.fullmatch(r"[a-z0-9_]+", dest) and os.path.isfile(path)):
            raise Fail(f"--custom-report wants <dest_table>=<file.json>: {cr}", 2)
        try:
            with open(path) as f:
                custom = json.load(f)
        except ValueError:
            custom = None
        if not isinstance(custom, dict):
            raise Fail(f"{path}: not a JSON object", 2)
        bset = ",".join(sorted(str(b) for b in custom.get("breakdowns") or [])) or "-"
        if not breakdowns_listed(bset):
            print(f"warning: {dest}: breakdowns {bset} are not a combination Meta lists (references/meta-breakdowns.tsv);"
                  " Meta rejects unsupported ones and the table fails with META_ADS_SOURCE_API_ERROR. Try it with"
                  " probe.py first.", file=sys.stderr)
        objects.append({"table": {
            "source_schema": a.account, "source_table": "custom_report", "destination_catalog": a.catalog,
            "destination_schema": a.schema, "destination_table": dest,
            "connector_options": {"meta_ads_options": meta_options(a.start_date, a.lookback, custom)}}})

    if len(objects) > 250:
        raise Fail(f"{len(objects)} objects: the docs' maximum per pipeline is 250; split them into more pipelines", 2)
    spec = {"name": a.name, "catalog": a.catalog, "schema": a.schema,
            "ingestion_definition": {"connection_name": a.connection, "objects": objects}}
    if a.dry_run:
        print(json.dumps(spec, indent=2))
        return 0

    api = api or connect(a.profile)
    ensure_schema(api, a.catalog, a.schema)
    link(api, "schema", f"/explore/data/{a.catalog}/{a.schema}")
    pid = find_pipeline(api, a.name)
    if pid:
        api.put(f"/api/2.0/pipelines/{pid}", {**spec, "id": pid})
        print(f"updated pipeline {a.name} ({len(objects)} objects)", file=sys.stderr)
    else:
        pid = api.post("/api/2.0/pipelines", spec).get("pipeline_id", "")
        print(f"created pipeline {a.name} ({len(objects)} objects)", file=sys.stderr)
        # stderr only: stdout is the id
        diagram = [sys.executable, SHOW_DIAGRAM, pid] + (['--profile', a.profile] if a.profile else [])
        subprocess.run(diagram, stdout=sys.stderr, check=False)
    link(api, "pipeline", f"/pipelines/{pid}")
    print(pid)
    return 0


def main(argv=None, api=None) -> int:
    return run_main(__doc__, _main, argv, api)


if __name__ == "__main__":
    sys.exit(main())
