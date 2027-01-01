"""job: a deployment's round for the job task and the laptop: dispatch to the route's landing (rounds for the gateway,
dbz_landing for debezium_zerobus), and the job's entry point (job_main, the script). Composes the parts; no route
module imports this one."""
from __future__ import annotations

import json


def run(w, session, d: dict, what: str, landing: str | None = None) -> dict:
    """A deployment's work for what (land, snapshots, silver). A record with more than one landing (tenants on different
    routes) runs each landing on its own (run_landings); one landing, as before. landing: land (and snapshots) of that
    landing only; None: every gateway landing."""
    if len(d.get("landings") or []) > 1:
        return run_landings(w, session, d, what, landing)
    if landing is not None:
        raise ValueError(f"landing {landing!r}: this deployment has one landing")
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


def run_landings(w, session, d: dict, what: str, landing: str | None = None) -> dict:
    """Several landings (the record's landings): land and snapshots run each gateway landing on its own (its own
    land job, --landing), so a slower landing holds back no other; silver builds every landing's inputs and makes
    one applier.apply_landings call (silver_landings)."""
    from lfc_flowthrough import rounds
    if what == "silver":
        return silver_landings(w, session, d)
    if what not in ("land", "snapshots"):
        raise ValueError(f"what: land, snapshots or silver, not {what!r}")
    from lfc_log_silver.flowthrough_config import STAGED
    names = [x["name"] for x in d["landings"] if x["route"] in STAGED and landing in (None, x["name"])]
    if landing is not None and not names:
        raise ValueError(f"landing {landing!r}: no gateway landing of that name in this deployment")
    step = rounds.land if what == "land" else rounds.snapshots
    return {what: {n: step(w, session, rounds.landing_view(d, n)) for n in names}}


def silver_landings(w, session, d: dict) -> dict:
    """One silver round over every landing: each gateway landing's inputs (rounds.inputs) and each debezium landing's
    (dbz_landing.landing), then applier.apply_landings once. While a gateway landing's snapshots are not all copied, no
    landing's round runs (the union views need every landing's relations: applier's apply_landings has no way to keep
    a waiting landing's relations in them yet): {"waiting": {landing: snapshot summary}}."""
    from lfc_flowthrough import applier, dbz_landing, rounds
    landings, waiting = {}, {}
    for x in d["landings"]:   # the gateway landings first: a waiting one runs no round, so no Debezium landing is read
        if x["route"] == "debezium_zerobus":
            continue
        v = rounds.landing_view(d, x["name"])
        snap, got, missing = rounds.inputs(w, session, v)
        if got is None:
            waiting[x["name"]] = {"snapshots": snap, "missing": len(missing), "first_missing": missing[:5]}
            continue
        landings[x["name"]] = {"members": got["members"], "extra": got["extra"], "to": got["to"], "log": v["log"]}
    if waiting:
        return {"waiting": waiting, "silver": None,
                "why": "a landing's (tenant, table) has no snapshot copied yet: no landing's round runs until every one has"}
    for x in d["landings"]:
        if x["route"] == "debezium_zerobus":
            landings[x["name"]] = dbz_landing.landing(w, session, d, rounds.landing_view(d, x["name"]))
    return {"silver": applier.apply_landings(session, d, landings)}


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
    ap.add_argument("--landing", help="land (several landings): the gateway landing this job lands (default: every one)")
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
    out = run(WorkspaceClient(), spark, d, a.what, a.landing)
    print(json.dumps(out, default=str), flush=True)
    return 0
