#!/usr/bin/env python3
"""schedule.py <pipeline-id> [--profile <name>] --cron "<quartz>" [--tz <zone>] [--email a@x,b@y] [--name <job>] [--paused]
Creates (or resets, when a job of that name exists) a Lakeflow Job that runs the pipeline on a schedule and emails on
failure. --cron is a Quartz expression ("0 0 6 * * ?" is daily at 06:00); --tz defaults to UTC; the job name to
"<pipeline name> schedule". The docs recommend no more often than hourly during the Beta (Meta rate limits).
--paused creates it with the schedule paused. Prints the job link and id.
"""
from __future__ import annotations

import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from lfc_meta_ads import Fail, connect, link, parser, run_main, uuid_arg


def _main(argv, api):
    p = parser(__doc__, "schedule.py")
    p.add_argument("pipeline")
    p.add_argument("--cron", default="")
    p.add_argument("--tz", default="UTC")
    p.add_argument("--email", default="")
    p.add_argument("--name", default="")
    p.add_argument("--paused", action="store_true")
    a = p.parse_args(argv)
    usage = __doc__
    api = api or connect(a.profile)
    uuid_arg(a.pipeline)
    if not a.cron:
        raise Fail("--cron is required", 2, usage)
    name = a.name or f"{api.get(f'/api/2.0/pipelines/{a.pipeline}').get('name')} schedule"
    pause = "PAUSED" if a.paused else "UNPAUSED"
    settings = {
        "name": name,
        "schedule": {"quartz_cron_expression": a.cron, "timezone_id": a.tz, "pause_status": pause},
        "max_concurrent_runs": 1,
        "tasks": [{"task_key": "refresh_pipeline", "pipeline_task": {"pipeline_id": a.pipeline}}],
    }
    if a.email:
        settings["email_notifications"] = {"on_failure": a.email.split(",")}

    job = next(api.pages("/api/2.1/jobs/list", "jobs", name=name), None)
    if job:
        jid = job["job_id"]
        api.post("/api/2.1/jobs/reset", {"job_id": jid, "new_settings": settings})
        print(f"reset job {name}", file=sys.stderr)
    else:
        jid = api.post("/api/2.1/jobs/create", settings).get("job_id")
        print(f"created job {name}: {a.cron} {a.tz} ({pause})", file=sys.stderr)
    link(api, "job", f"/jobs/{jid}")
    print(jid)
    return 0


def main(argv=None, api=None) -> int:
    return run_main(__doc__, _main, argv, api)


if __name__ == "__main__":
    sys.exit(main())
