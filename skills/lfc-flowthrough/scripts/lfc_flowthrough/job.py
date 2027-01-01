"""job: a deployment's round for the job task and the laptop: dispatch to the route's landing (rounds for the gateway,
dbz_landing for debezium_zerobus), and the job's entry point (job_main, the script). Composes the parts; no route
module imports this one."""
from __future__ import annotations

import json


def run(w, session, d: dict, what: str, landing: str | None = None, applied: dict | None = None) -> dict:
    """A deployment's work for what (land, snapshots, silver). A record with more than one landing (tenants on different
    routes) runs each landing on its own (run_landings); one landing, as before. landing: land (and snapshots) of that
    landing only; None: every gateway landing."""
    if len(d.get("landings") or []) > 1:
        return run_landings(w, session, d, what, landing, applied)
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


def run_landings(w, session, d: dict, what: str, landing: str | None = None, applied: dict | None = None) -> dict:
    """Several landings (the record's landings): land and snapshots run each gateway landing on its own (its own
    land job, --landing), so a slower landing holds back no other; silver builds every landing's inputs and makes
    one applier.apply_landings call (silver_landings)."""
    from lfc_flowthrough import rounds
    if what == "silver":
        return silver_landings(w, session, d)
    if what == "pending":
        return pending_landings(w, session, d, applied or {})
    if what not in ("land", "snapshots"):
        raise ValueError(f"what: land, snapshots or silver, not {what!r}")
    from lfc_log_silver.flowthrough_config import STAGED
    names = [x["name"] for x in d["landings"] if x["route"] in STAGED and landing in (None, x["name"])]
    if landing is not None and not names:
        raise ValueError(f"landing {landing!r}: no gateway landing of that name in this deployment")
    step = rounds.land if what == "land" else rounds.snapshots
    return {what: {n: step(w, session, rounds.landing_view(d, n)) for n in names}}


def silver_landings(w, session, d: dict) -> dict:
    """One silver round over every landing. A gateway landing whose (tenant, table) snapshots aren't all copied is
    waiting: its round doesn't run, the others' do (applier.apply_landings, waiting=: its refusals still run, and its
    relations that exist stay in the union views). A landing with nothing past its kept positions is idle (the same
    rule: applier.idle_landings): its round doesn't run either. A Debezium landing never waits: the applier builds a
    member with no snapshot table from the log alone. {"waiting": [landing names], "idle": [landing names], "silver":
    apply_landings' result or None, "snapshots": {waiting landing: its snapshot summary}}."""
    from lfc_flowthrough import applier
    landings, waiting, snaps = inputs_landings(w, session, d)
    dbz_names = {x["name"] for x in d["landings"] if x["route"] == "debezium_zerobus"}   # pending reads these only
    idle = idle_of(session, d, landings)
    out = {"waiting": sorted(waiting), "idle": sorted(idle), "snapshots": snaps, "silver": None,
           "to": {n: position_key(x.get("to")) for n, x in landings.items() if n in dbz_names}}   # each Debezium landing's read
    if landings or waiting:
        out["silver"] = applier.apply_landings(session, d, landings, waiting=waiting, idle=idle)
    return out


def position_key(to) -> dict:
    """{member: [kind, value]} of a landing's newest positions (JSON-friendly: a round's result keeps them)."""
    return {m: [p.kind, p.value] for m, p in (to or {}).items() if p is not None}


def inputs_landings(w, session, d: dict) -> tuple:
    """Each landing's silver inputs (rounds.inputs, dbz_landing.landing), without applying them: ({landing: inputs} for
    the ready landings, {waiting landing: its labels and log}, {waiting landing: its snapshot summary})."""
    from lfc_flowthrough import rounds
    landings, waiting, snaps = {}, {}, {}
    for x in d["landings"]:   # each gateway landing's inputs; a waiting one is named, its round not run
        if x["route"] == "debezium_zerobus":
            continue
        v = rounds.landing_view(d, x["name"])
        snap, got, missing = rounds.inputs(w, session, v, members_when_waiting=True)
        labels = [rounds.member(v, t["tenant"]) for t in v["tenants"]]
        if not got["ready"]:
            snaps[x["name"]] = {"copied": snap["copied"], "waiting": len(missing), "first_missing": missing[:5]}
            waiting[x["name"]] = {"members": got["members"], "labels": labels, "log": v["log"]}
            continue
        landings[x["name"]] = {"members": got["members"], "extra": got["extra"], "to": got["to"], "log": v["log"],
                               "copied": snap["copied"], "labels": labels}
    landings.update(dbz_inputs(w, session, d))
    return landings, waiting, snaps


def dbz_inputs(w, session, d: dict) -> dict:
    """{landing name: its inputs} of each debezium_zerobus landing (dbz_landing.landing: reads only, no snapshot copy)."""
    from lfc_flowthrough import dbz_landing, rounds
    out = {}
    for x in d["landings"]:
        if x["route"] == "debezium_zerobus":
            v = rounds.landing_view(d, x["name"])
            out[x["name"]] = {**dbz_landing.landing(w, session, d, v), "copied": 0,
                              "labels": [rounds.member(v, t["tenant"]) for t in v["tenants"]]}
    return out


def idle_of(session, d: dict, landings: dict) -> set:
    """The idle landings of a round (applier.idle_landings). A one-landing record is never idle: its round always runs."""
    from lfc_flowthrough import applier
    multi = len(d["landings"]) > 1
    return applier.idle_landings(session, d, landings) if landings and multi else set()


def pending_landings(w, session, d: dict, applied: dict) -> dict:
    """{"new": [Debezium landing names whose log's newest positions are past the ones their last silver round read]}.
    applied: {landing: position_key} of each landing's last silver round (silver_landings' "to"). Only Debezium landings
    are read: a gateway's staged changes reach its log by its land, which runs before the round's silver pass (the
    round's wait covers its writes), and a gateway's inputs copy snapshots (rounds.inputs), which a read must not do.
    With no Debezium landing there is no read at all."""
    from lfc_change_source import cdc_log
    landings = dbz_inputs(w, session, d) if any(x["route"] == "debezium_zerobus" for x in d["landings"]) else {}

    def past(n: str, cur: dict) -> bool:   # a member's newest position is past the one the round read (or it has none read)
        old = applied.get(n) or {}
        for m, (kind, value) in cur.items():
            if m not in old or old[m][0] != kind or not cdc_log._at_or_past(kind, old[m][1], value):
                return True
        return False
    new = [n for n, x in landings.items() if position_key(x.get("to")) and past(n, position_key(x.get("to")))]
    return {"new": sorted(new)}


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
