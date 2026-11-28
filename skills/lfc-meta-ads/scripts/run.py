#!/usr/bin/env python3
"""run.py <pipeline-id> [--profile <name>] [--full-refresh [t1,t2]] [--by HH:MM] [--tz <zone>] [--no-wait]
Starts a pipeline update and waits for it, then prints the update's result (report.py --update): state, start, end
and duration, with --by whether it ended by that time of day (local to --tz, default UTC), each table's
final status and rows written, and the error classes in its events (META_ADS_RATE_LIMIT_EXCEEDED,
META_ADS_REQUESTED_DATA_LIMIT_EXCEEDED, ...).
--full-refresh alone refreshes every table; with a list, only those. Exit 0 when the update COMPLETED, 1 otherwise.
A pipeline that is already running is followed, not restarted. After a failed update the pipeline may start a retry of
its own (cause RETRY_ON_FAILURE); the script says so.
"""
from __future__ import annotations

import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import report
from lfc_meta_ads import TERMINAL, Fail, connect, link, parser, run_main, uuid_arg


def _main(argv, api):
    p = parser(__doc__, "run.py")
    p.add_argument("pipeline")
    p.add_argument("--full-refresh", nargs="?", const="ALL", default="")
    p.add_argument("--by", default="")
    p.add_argument("--tz", default="UTC")
    p.add_argument("--no-wait", dest="wait", action="store_false")
    a = p.parse_args(argv)
    usage = __doc__
    fr, pipe = a.full_refresh, a.pipeline
    if fr not in ("", "ALL") and not re.fullmatch(r"[a-z0-9_,]+", fr):
        raise Fail("--full-refresh takes table names, comma-separated, or nothing", 2, usage)
    api = api or connect(a.profile)
    uuid_arg(pipe)
    if a.by and not re.fullmatch(r"[0-9]{2}:[0-9]{2}", a.by):
        raise Fail("--by is HH:MM", 2, usage)
    link(api, "pipeline", f"/pipelines/{pipe}")

    running = next((u.get("update_id", "") for u in api.get(f"/api/2.0/pipelines/{pipe}").get("latest_updates") or []
                    if u.get("state") not in TERMINAL), "")
    if running:
        upd = running
        print(f"following the running update {upd}", file=sys.stderr)
    else:
        if not fr:
            body = {}
        elif fr == "ALL":
            body = {"full_refresh": True}
        else:
            body = {"full_refresh_selection": fr.split(",")}
        upd = api.post(f"/api/2.0/pipelines/{pipe}/updates", body).get("update_id", "")
        print(f"started update {upd}" + (f" (full refresh: {fr})" if fr else ""), file=sys.stderr)
    link(api, "update", f"/pipelines/{pipe}/updates/{upd}")
    if not a.wait:
        return 0

    done = api.poll_until(lambda: api.get(f"/api/2.0/pipelines/{pipe}/updates/{upd}"),
                          lambda r: (r.get("update") or {}).get("state") in TERMINAL,
                          every=20, timeout=float("inf"), sleep=lambda s: time.sleep(s))
    st = done["update"]["state"]
    rc = report.main([pipe, "--update", upd, "--tz", a.tz] + (["--by", a.by] if a.by else []), api=api)
    if rc:
        return rc

    if st == "FAILED":
        time.sleep(10)
        ups = api.get(f"/api/2.0/pipelines/{pipe}/updates", max_results=5).get("updates") or []
        retry = next((u for u in ups if u.get("update_id") != upd and u.get("cause") == "RETRY_ON_FAILURE"), None)
        if retry:
            print(f"the pipeline started a retry of its own (cause RETRY_ON_FAILURE): {retry['update_id']} "
                  f"{retry.get('state')}; stop it on the pipeline's page: {api.host}/pipelines/{pipe}", file=sys.stderr)
    return 0 if st == "COMPLETED" else 1


def main(argv=None, api=None) -> int:
    return run_main(__doc__, _main, argv, api)


if __name__ == "__main__":
    sys.exit(main())
