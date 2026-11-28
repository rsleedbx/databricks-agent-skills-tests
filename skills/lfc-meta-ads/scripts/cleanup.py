#!/usr/bin/env python3
"""cleanup.py [--profile <name>] [--pipeline <id>]... [--job <id>]... [--drop-schema <catalog>.<schema>] [--yes]
Deletes the jobs, then the pipelines (a managed ingestion pipeline's streaming tables go with it), then
optionally the destination schema with whatever is left in it. Prints what it will delete and asks first unless --yes.
"""
from __future__ import annotations

import os
import re
import sys
from urllib.parse import quote

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from lfc_meta_ads import Fail, connect, parser, run_main, uuid_arg


def _main(argv, api):
    p = parser(__doc__, "cleanup.py")
    p.add_argument("--pipeline", action="append", default=[], dest="pipelines")
    p.add_argument("--job", action="append", default=[], dest="jobs")
    p.add_argument("--drop-schema", default="", dest="schema")
    p.add_argument("--yes", action="store_true")
    a = p.parse_args(argv)
    usage = __doc__
    api = api or connect(a.profile)

    for pid in a.pipelines:
        uuid_arg(pid)
        print(f"pipeline {pid}: {api.get(f'/api/2.0/pipelines/{pid}').get('name')}")
    for j in a.jobs:
        if not re.fullmatch(r"[0-9]+", j):
            raise Fail(f"job id is a number: {j}", 2)
        print(f"job {j}: {api.get('/api/2.1/jobs/get', job_id=j).get('settings', {}).get('name')}")
    sch = a.schema
    if sch:
        if not re.fullmatch(r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+", sch):
            raise Fail(f"want <catalog>.<schema>: {sch}", 2, usage)
        cat, name = sch.split(".", 1)
        if name in ("default", "information_schema"):
            raise Fail(f"refusing to drop {sch}", 2)
        tables = [t["name"] for t in api.pages("/api/2.1/unity-catalog/tables", "tables",
                                               catalog_name=cat, schema_name=name)]
        print(f"schema {sch}: {', '.join(tables)}")

    if not a.yes:
        sys.stderr.write("delete all of the above? [y/N] ")
        sys.stderr.flush()
        try:
            answer = input()
        except EOFError:
            answer = ""
        if answer != "y":
            return 1
    for j in a.jobs:
        api.post("/api/2.1/jobs/delete", {"job_id": int(j)})
        print(f"deleted job {j}")
    for pid in a.pipelines:
        api.delete(f"/api/2.0/pipelines/{pid}")
        print(f"deleted pipeline {pid}")
    if sch:
        api.delete(f"/api/2.1/unity-catalog/schemas/{quote(sch)}", force="true")
        print(f"dropped schema {sch}")
    return 0


def main(argv=None, api=None) -> int:
    return run_main(__doc__, _main, argv, api)


if __name__ == "__main__":
    sys.exit(main())
