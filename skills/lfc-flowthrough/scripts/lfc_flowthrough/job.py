"""job: a deployment's round for the job task and the laptop: dispatch to the route's landing (rounds for the gateway,
dbz_landing for debezium_zerobus), and the job's entry point (rounds.job_main's script). Composes the parts; no route
module imports this one."""
from __future__ import annotations

import json


def run(w, session, d: dict, what: str) -> dict:
    if d.get("route", "gateway") == "debezium_zerobus":
        from lfc_flowthrough import dbz_landing
        if what != "silver":
            raise ValueError(f"debezium_zerobus: Debezium lands its own changes and snapshots; what is silver, not {what!r}")
        return dbz_landing.silver(w, session, d)
    from lfc_flowthrough import rounds
    if what == "land":
        return {"land": rounds.land(w, session, d)}
    if what == "silver":
        return rounds.silver(w, session, d)
    if what == "snapshots":
        return rounds.snapshots(w, session, d)
    raise ValueError(f"what: land, snapshots or silver, not {what!r}")




def job_main(argv=None) -> int:
    """A deployment's job task (spark_python_task): --what land|silver --deploy <catalog.schema._flowthrough_deploy>
    --src <the uploaded folder>: the folder's packages put on sys.path, the deployment read, its work done, one JSON
    line printed."""
    import argparse
    import os
    import sys
    ap = argparse.ArgumentParser(prog="flowthrough_job")
    ap.add_argument("--what", required=True, choices=("land", "snapshots", "silver"))
    ap.add_argument("--deploy", required=True)
    ap.add_argument("--src", required=True)
    a = ap.parse_args(argv)
    for sub in sorted(os.listdir(os.path.join(a.src, "skills"))):
        sys.path.insert(0, os.path.join(a.src, "skills", sub))
    sys.path.insert(0, a.src)
    from databricks.sdk import WorkspaceClient
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    row = spark.sql(f"SELECT detail FROM {a.deploy} WHERE kind = 'deploy' ORDER BY at DESC LIMIT 1").collect()
    if not row:
        raise SystemExit(f"{a.deploy}: no deploy row")
    d = json.loads(row[0][0])["deploy"]
    out = run(WorkspaceClient(), spark, d, a.what)
    print(json.dumps(out, default=str), flush=True)
    return 0
