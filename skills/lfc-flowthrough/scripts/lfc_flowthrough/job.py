"""job: a deployment's round for the job task and the laptop: dispatch to the route's landing (rounds for the gateway,
dbz_landing for debezium_zerobus), and the job's entry point (job_main, the script). Composes the parts; no route
module imports this one."""
from __future__ import annotations

import json
import time


def run(w, session, d: dict, what: str, landing: str | None = None, applied: dict | None = None) -> dict:
    """A deployment's work for what (land, snapshots, silver). A record with more than one landing (tenants on different
    routes) runs each landing on its own (run_landings); one landing, as before. landing: land (and snapshots) of that
    landing only; None: every gateway landing."""
    if len(d.get("landings") or []) > 1:
        return run_landings(w, session, d, what, landing, applied)
    if landing is not None:
        raise ValueError(f"landing {landing!r}: this deployment has one landing")
    if d.get("route") == "lfc_bronze":   # the tenants' bronze tables: the land step copies their changes, silver rounds them
        from lfc_flowthrough import bronze_landing
        if what == "land":
            return {"land": bronze_landing.land(w, session, d)}
        if what == "silver":
            return bronze_landing.silver(w, session, d)
        raise ValueError(f"lfc_bronze: land or silver, not {what!r}")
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


LANDING_STEPS = ("inputs_s", "idle_s", "refusals_s")   # a landing's setup steps (seconds): silver_landings puts them on its rounds


def silver_landings(w, session, d: dict) -> dict:
    """One silver round over every landing. Each landing's setup runs in its own thread (landing_setup: its inputs, its idle
    check, its refusals' reads), with the base schema's warehouse reads (applier.base_names); one barrier after them all,
    then every refusal is known (applier.round_refusals) and raised before any write. A gateway landing whose (tenant, table)
    snapshots aren't all copied is waiting: its round doesn't run, the others' do (applier.apply_landings, waiting=: its
    refusals still run, and its relations that exist stay in the union views). A landing with nothing past its kept
    positions is idle (applier.idle_landings): its round doesn't run either. A Debezium landing never waits: the applier
    builds a member with no snapshot table from the log alone. {"waiting": [landing names], "idle": [landing names],
    "silver": apply_landings' result or None (its landings carry each setup step and the round's seconds, its "steps" the
    once-only ones: barrier_s, relations_s, views_s), "snapshots": {waiting landing: its snapshot summary}, "to": {...}}."""
    from concurrent.futures import ThreadPoolExecutor, wait

    from lfc_change_source import tracing
    from lfc_flowthrough import applier
    applier.check_landing_names([x["name"] for x in d["landings"]])   # before any read: a bad name is refused first
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=len(d["landings"]) + 1) as pool:
        base = pool.submit(tracing.child(applier.base_names), session, d)
        setup = {x["name"]: pool.submit(tracing.child(landing_setup), w, session, d, x) for x in d["landings"]}
        wait([base, *setup.values()])   # the barrier: every landing's reads are done before any write
    barrier_s = round(time.time() - t0, 1)
    failed = {n: f.exception() for n, f in setup.items() if f.exception() is not None}
    if base.exception() is not None:
        failed["base schema"] = base.exception()
    if failed:   # every landing's setup error, not the first: the run fails naming each one (no silver round ran)
        text = "FlowThrough setup failed (no silver round ran; a snapshot copy may have been made): " \
            + "; ".join(f"{n}: {type(e).__name__}: {e}" for n, e in failed.items())
        raise _setup_error(text, list(failed.values()))
    got = {n: f.result() for n, f in setup.items()}
    setup_steps = {n: g["steps"] for n, g in got.items()}   # every landing's, ran or not (the breakdown shows an idle one's)
    ready = {n: g for n, g in got.items() if g["ready"]}
    landings = {n: g["inputs"] for n, g in ready.items()}
    waiting = {n: g["inputs"] for n, g in got.items() if not g["ready"]}
    dbz_names = {x["name"] for x in d["landings"] if x["route"] == "debezium_zerobus"}   # pending reads these only
    out = {"waiting": sorted(waiting), "idle": sorted(n for n, g in ready.items() if g["idle"]),
           "snapshots": {n: g["snap"] for n, g in got.items() if not g["ready"]}, "silver": None,
           "to": {n: position_key(x.get("to")) for n, x in landings.items() if n in dbz_names}}   # each Debezium landing's read
    if landings or waiting:
        # apply_landings' one-landing path (one ready landing, nothing waiting or idle) is apply_round, which checks its own
        # silver schema as it always has: the gathered refusals (multi-landing ones) and their reads don't apply to it
        one = len(landings) == 1 and not waiting and not out["idle"]
        if not one:   # every refusal, the reads' failures with them (a refusal that needs no read is never hidden)
            lines = applier.round_refusals(d, {**landings, **waiting}, {n: g["refused"] for n, g in got.items()},
                                           base.result(), bool(waiting))
            errs = [g["check_error"] for g in got.values() if g["check_error"] is not None]
            if lines:
                applier.raise_refusals(lines + [f"{n}: its refusal reads failed ({type(g['check_error']).__name__}: "
                                                f"{g['check_error']})" for n, g in got.items() if g["check_error"] is not None])
            if errs:   # only reads failed: the first error as it was (its type kept)
                raise errs[0]
        silver = applier.apply_landings(session, d, landings, waiting=waiting, idle=set(out["idle"]), checked=not one)
        for n, r in (silver.get("landings") or {}).items():
            r.update(got[n]["steps"])
        if "landings" in silver:
            silver["steps"] = {**silver.get("steps", {}), "barrier_s": barrier_s}
            silver["setup_steps"] = setup_steps
        out["silver"] = silver
    return out


def landing_setup(w, session, d: dict, x: dict) -> dict:
    """One landing's setup, run in its own thread (silver_landings): its inputs (a gateway landing copies its staged
    snapshots first, rounds.inputs; a Debezium landing reads its log and Volume, dbz_inputs_of), its idle check (a ready
    landing: idle_of), and its refusals (applier.own_refusals, then applier.landing_built's reads). {name, ready (False: a gateway waiting for a
    snapshot), inputs (apply_landings' shape: the waiting one's members, labels and log), snap (a waiting gateway's
    snapshot summary), idle, refused (its lines), steps: {inputs_s, idle_s, refusals_s}}."""
    from lfc_flowthrough import applier, rounds
    name, steps = x["name"], {}
    v = rounds.landing_view(d, name)
    labels = [rounds.member(v, t["tenant"]) for t in v["tenants"]]
    snap = None
    if x["route"] == "debezium_zerobus":
        inp, ready = {**_timed(steps, "inputs_s", dbz_inputs_of, w, session, d, v), "copied": 0, "labels": labels}, True
    else:
        snap_all, got, missing = _timed(steps, "inputs_s", rounds.inputs, w, session, v, members_when_waiting=True)
        ready = bool(got["ready"])
        if ready:
            inp = {"members": got["members"], "extra": got["extra"], "to": got["to"], "log": v["log"],
                   "copied": snap_all["copied"], "labels": labels}
        else:
            snap = {"copied": snap_all["copied"], "waiting": len(missing), "first_missing": missing[:5]}
            inp = {"members": got["members"], "labels": labels, "log": v["log"]}
    idle = ready and name in _timed(steps, "idle_s", idle_of, session, d, {name: inp})
    t0, refused, check_error = time.time(), applier.own_refusals(d, name, inp), None   # pure: its errors are the round's
    if not refused:   # the silver layout's reads, only when nothing else refuses the landing already
        try:
            refused = [p for p in [applier.landing_built(session, d, name, inp)] if p]
        except Exception as e:  # noqa: BLE001  kept: silver_landings raises it unless the one-landing path ignores its reads
            check_error = e
    steps["refusals_s"] = round(time.time() - t0, 1)
    return {"name": name, "ready": ready, "inputs": inp, "snap": snap, "idle": idle, "refused": refused,
            "check_error": check_error, "steps": steps}


def _setup_error(text: str, errors: list) -> Exception:
    """The error a failed setup raises: a ValueError (a config refusal's type) when every error is one, else a RuntimeError,
    chained from the first."""
    cls = ValueError if all(isinstance(e, ValueError) for e in errors) else RuntimeError
    err = cls(text)
    err.__cause__ = errors[0]
    return err


def _timed(steps: dict, key: str, fn, *a, **kw):
    """fn(*a, **kw), its seconds kept as steps[key] (and a trace span of that name, when tracing is on)."""
    from lfc_change_source import tracing
    t0 = time.time()
    try:
        with tracing.span(key):
            return fn(*a, **kw)
    finally:
        steps[key] = round(time.time() - t0, 1)


def position_key(to) -> dict:
    """{member: [kind, value]} of a landing's newest positions (JSON-friendly: a round's result keeps them)."""
    return {m: [p.kind, p.value] for m, p in (to or {}).items() if p is not None}


def dbz_inputs_of(w, session, d: dict, v: dict) -> dict:
    """One debezium_zerobus landing's inputs (dbz_landing.landing: reads only, no snapshot copy), v its view."""
    from lfc_flowthrough import dbz_landing
    return dbz_landing.landing(w, session, d, v)


def dbz_inputs(w, session, d: dict) -> dict:
    """{landing name: its inputs} of each debezium_zerobus landing (pending_landings: its log's positions)."""
    from lfc_flowthrough import rounds
    out = {}
    for x in d["landings"]:
        if x["route"] == "debezium_zerobus":
            v = rounds.landing_view(d, x["name"])
            out[x["name"]] = {**dbz_inputs_of(w, session, d, v), "copied": 0,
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
