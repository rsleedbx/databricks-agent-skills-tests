#!/usr/bin/env python3
"""probe.py --profile <name> --connection <name> --account <act_id> --catalog <c> --schema <probe_schema>
         [--days <n>] [--keep] <custom_report_options.json>...
Tries custom report definitions before they go into a pipeline: one throwaway pipeline "<schema>_probe" with
one custom_report per file (destination table cr_<file name>), over the last --days days (default 7), one update,
then a line per report: COMPLETED (rows when the event has them), or FAILED with the error class and Meta's trace id.
Meta rejects some breakdown combinations, and the pipeline then fails with META_ADS_SOURCE_API_ERROR; the probe finds
which definition it was, since each report is its own table. The pipeline is deleted afterwards (its tables go with
it) unless --keep. Use a schema of its own.
"""
from __future__ import annotations

import contextlib
import datetime as dt
import io
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import pipeline
import run
from lfc_meta_ads import (
    ERROR_CLASS,
    Fail,
    connect,
    epoch,
    link,
    parser,
    run_main,
    uuid_arg,
)


def report_name(path: str) -> str:
    """The destination table of a custom report file: cr_ and its name (without .json), other characters as _, lower."""
    base = os.path.basename(path)
    base = base.removesuffix(".json")
    return "cr_" + re.sub(r"[^a-zA-Z0-9_]", "_", base).lower()


def _main(argv, api):
    p = parser(__doc__, "probe.py")
    p.add_argument("--connection", default="")
    p.add_argument("--account", default="")
    p.add_argument("--catalog", default="")
    p.add_argument("--schema", default="")
    p.add_argument("--days", default="7")
    p.add_argument("--keep", action="store_true")
    p.add_argument("files", nargs="*")
    a = p.parse_args(argv)
    usage = __doc__
    if not a.files:
        raise Fail("no custom report files", 2, usage)
    if not re.fullmatch(r"[0-9]+", a.days):
        raise Fail("--days is a number", 2, usage)
    start = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=int(a.days))).strftime("%Y-%m-%d")
    api = api or connect(a.profile)
    name = f"{a.schema}_probe"
    custom = []
    for f in a.files:
        custom += ["--custom-report", f"{report_name(f)}={f}"]

    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        rc = pipeline.main(["--connection", a.connection, "--account", a.account, "--catalog", a.catalog,
                            "--schema", a.schema, "--name", name, "--tables", "", "--start-date", start, *custom],
                           api=api)
    if rc:
        return rc
    lines = out.getvalue().strip().splitlines()
    pipe = lines[-1] if lines else ""
    uuid_arg(pipe)

    try:   # the pipeline exists from here: it's stopped and deleted (unless --keep) however the run ends
        # the update: run.py follows it to the end; its own report and messages are not shown (the update's id is its line)
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
            run.main([pipe], api=api)
        upd = ""
        for line in out.getvalue().splitlines():
            if line.startswith("update: ") and "/updates/" in line:
                upd = line.rsplit("/updates/", 1)[1]
        uuid_arg(upd)

        print(f"probe of {len(a.files)} custom reports, {start} to today, update {upd}:")
        evs = api.get(f"/api/2.0/pipelines/{pipe}/events", max_results=250).get("events") or []
        flows: dict = {}
        for e in evs:
            origin = e.get("origin") or {}
            if origin.get("update_id") == upd and e.get("event_type") == "flow_progress":
                flows.setdefault(origin.get("flow_name") or "", []).append(e)
        for fl in sorted(flows):
            last = max(flows[fl], key=lambda e: epoch(e.get("timestamp")))
            table = fl.split(".")[-1]
            prog = (last.get("details") or {}).get("flow_progress") or {}
            if prog.get("status") == "FAILED":
                msg = " ".join(x.get("message") or "" for x in (last.get("error") or {}).get("exceptions") or [])
                classes = ERROR_CLASS.findall(msg)
                cls = (next((c for c in classes if c.startswith("META_ADS")), None)
                       or (classes[0] if classes else None) or msg[:200])
                trace = re.findall(r"trace id[^:]*: *([A-Za-z0-9_-]+)", msg)
                print(f"  {table}  FAILED  {cls}" + (f"  Meta trace id {trace[0]}" if trace else ""))
            else:
                rows = (prog.get("metrics") or {}).get("num_output_rows")
                status = "null" if prog.get("status") is None else prog["status"]
                print(f"  {table}  {status}  rows={'-' if rows is None else rows}")

    finally:
        # a failed update is followed by one the pipeline starts itself (cause RETRY_ON_FAILURE): stop it, it would fail again
        with contextlib.suppress(Exception):
            api.post(f"/api/2.0/pipelines/{pipe}/stop")
        if a.keep:
            link(api, "kept probe pipeline", f"/pipelines/{pipe}")
        else:
            api.delete(f"/api/2.0/pipelines/{pipe}")
            print(f"deleted probe pipeline {name}", file=sys.stderr)
    return 0


def main(argv=None, api=None) -> int:
    return run_main(__doc__, _main, argv, api)


if __name__ == "__main__":
    sys.exit(main())
