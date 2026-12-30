#!/usr/bin/env python3
"""gateway_run.py <integrated CDC pipeline id> [--profile P] [--runs N] [--gap S] [--list] [--json]: run integrated CDC's
gateway without its applier, as validate-only updates, and say what each one staged.

Each run starts a validate-only update (POST /api/2.0/pipelines/<id>/updates {"validate_only": true}), waits for it to
end, then reads its window from the event log (Extractor STARTED .. STOPPED, its snapshot flows' last state) and the
staging volume's files added or gone since the run before, by folder (snapshot/<uoid>, cdc/<ts>, manager/taskSet,
metadata). --list prints the pipeline's validate-only updates from the event log (each one's create_update event says
validate_only; the updates API neither lists nor returns them once they ended).

  PY=${PYTHON:-$HOME/.venvs/lfc/bin/python3}     # a venv with this repo's packages on its path (lfc-rest, lfc-change-source, lfc-pipeline-watch)
  $PY -I gateway_run.py 05695ec0-... --profile ws                     # one run
  $PY -I gateway_run.py 05695ec0-... --profile ws --runs 3 --gap 60   # three, a minute apart
  $PY -I gateway_run.py 05695ec0-... --profile ws --list

Exit 0: every run COMPLETED; 1: one didn't (FAILED, CANCELED, or timed out and stopped), or the staging volume wasn't
there after it; 2: usage, the packages missing, or not an integrated CDC pipeline.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter

try:   # the tests repo's owners: pipelines and their updates (lfc_change_source), the event log (lfc_watch)
    from lfc_change_source import pipeline
    from lfc_rest import Rest, not_found
    from lfc_watch import core as watch
except ImportError as x:
    sys.exit(f"gateway_run.py: {x}: run it with a python that has this repo's lfc-rest, lfc-change-source and "
             "lfc-pipeline-watch packages on its path")

DONE = ("COMPLETED", "FAILED", "CANCELED")


def events(api, pid: str, since_s: float = 0, limit: int | None = 5000) -> list:
    """The pipeline's events since since_s (epoch seconds; 0: the newest limit), oldest first."""
    evs = watch.events(api, pid, since_ms=since_s * 1000, max_events=limit)
    return sorted(evs, key=lambda e: e.get("timestamp", ""))


def staged(api, vol: str) -> Counter | None:
    """Files under the volume folder by their first two folders ({"cdc/<ts>": n, "snapshot/<uoid>": n, ...}); None
    when the folder isn't there."""
    n: Counter = Counter()
    todo = [vol]
    while todo:   # Rest.ls is one level (the pinned lfc-rest has no Rest.files yet)
        d = todo.pop()
        try:
            entries = list(api.ls(d))
        except Exception as e:
            if d == vol and not_found(e):
                return None
            raise
        for f in entries:
            if f.get("is_directory"):
                todo.append(f["path"].rstrip("/"))
                continue
            rel = f["path"][len(vol):].strip("/").split("/")
            n["/".join(rel[:2]) if len(rel) > 2 else rel[0]] += 1
    return n


def table_of(flow: str, suffix: str) -> str:
    """extractor_<connection>_<catalog>_<schema>_<table><suffix> -> <connection>_<catalog>_<schema>_<table> (the parts
    can hold _, so the whole middle is the key)."""
    return flow[len("extractor_"):-len(suffix)]


def window(evs: list, update_id: str) -> dict:
    """One update's gateway window from its events: started, stopped, snapshot flows' last state, error classes."""
    es = [e for e in evs if (e.get("origin") or {}).get("update_id") == update_id]
    at = lambda word: next((e["timestamp"] for e in es if e.get("message", "").startswith(word)), "")
    snaps = {}
    for e in es:
        f = (e.get("origin") or {}).get("flow_name") or ""
        st = ((e.get("details") or {}).get("flow_progress") or {}).get("status")
        if f.startswith("extractor_") and f.endswith("_snapshot_flow") and st:
            snaps[table_of(f, "_snapshot_flow")] = st
    errs = sorted({x.get("error_class") for e in es for x in (e.get("error") or {}).get("exceptions") or []
                   if x.get("error_class")})
    return {"update": update_id, "events": len(es), "gateway_started": at("Extractor STARTED"),
            "gateway_stopped": at("Extractor STOPPED"), "snapshot_flows": snaps, "errors": errs}


def validate_only_updates(evs: list) -> list:
    """The updates whose create_update event says validate_only, oldest first: first and last event, last state."""
    by: dict = {}
    for e in evs:
        u = (e.get("origin") or {}).get("update_id")
        if u:
            by.setdefault(u, []).append(e)
    out = []
    for u, es in by.items():
        cu = next((((e.get("details") or {}).get("create_update") or {}) for e in es
                   if e.get("event_type") == "create_update"), {})
        if cu.get("validate_only"):
            state = next((((e.get("details") or {}).get("update_progress") or {}).get("state") for e in reversed(es)
                          if ((e.get("details") or {}).get("update_progress") or {}).get("state")), "")
            out.append({"update": u, "first": es[0]["timestamp"], "last": es[-1]["timestamp"], "state": state})
    return out


def finish(api, pid: str, u: str, limit: float) -> str:
    """Update u's end state; past limit seconds it's stopped and waited for (TIMED_OUT)."""
    t0 = time.time()
    while time.time() - t0 < limit:
        st = pipeline.get_update(api, pid, u).get("state", "")
        if st in DONE:
            return st
        time.sleep(10)
    pipeline.stop(api, pid)
    for _ in range(30):   # the stop takes effect within minutes: read the window after it
        if pipeline.get_update(api, pid, u).get("state", "") in DONE:
            break
        time.sleep(10)
    return "TIMED_OUT"


def diff(before: Counter, after: Counter) -> dict:
    """Files added (+n) or gone (-n) per folder."""
    return {k: after.get(k, 0) - before.get(k, 0) for k in sorted(set(before) | set(after))
            if after.get(k, 0) != before.get(k, 0)}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("pipeline")
    ap.add_argument("--profile", default=None)
    ap.add_argument("--runs", type=int, default=1)
    ap.add_argument("--gap", type=float, default=0, help="seconds between runs")
    ap.add_argument("--limit", type=float, default=1800, help="seconds an update may take before it's stopped")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    api = Rest.connect(a.profile)
    spec = pipeline.spec(api, a.pipeline)
    ing = spec.get("ingestion_definition") or {}
    if not ing.get("connection_name") or ing.get("ingestion_gateway_id"):
        print(f"{a.pipeline}: not an integrated CDC pipeline (no connection_name, or a gateway)", file=sys.stderr)
        return 2
    if a.list:
        rows = validate_only_updates(events(api, a.pipeline, limit=None))
        print(json.dumps(rows, indent=1) if a.json else
              "\n".join(f"{r['update']}  {r['first'][:19]} .. {r['last'][11:19]}  {r['state']}" for r in rows)
              or "no validate-only updates in the event log")
        return 0
    vol = watch.root_of(spec, a.pipeline) or ""
    if not vol:
        print(f"{a.pipeline}: no catalog and schema for the staging volume in the spec", file=sys.stderr)
        return 2
    before, bad = staged(api, vol) or Counter(), 0
    print(f"pipeline {api.host.rstrip('/')}/pipelines/{a.pipeline}\nstaging {vol}: {sum(before.values())} files", flush=True)
    for i in range(a.runs):
        if i and a.gap:
            time.sleep(a.gap)
        t0 = time.time()
        u = pipeline.start_update(api, a.pipeline, validate_only=True)
        st = finish(api, a.pipeline, u, a.limit)
        secs = int(time.time() - t0)
        w = window(events(api, a.pipeline, since_s=t0 - 60), u)
        after = staged(api, vol)
        gone = after is None
        changed = diff(before, after or Counter())
        before = after or Counter()
        bad += st != "COMPLETED" or gone
        if a.json:
            print(json.dumps({"run": i + 1, "state": st, "seconds": secs, **w, "volume_missing": gone,
                              "files": changed}), flush=True)
            continue
        print(f"run {i + 1}: {st} in {secs}s; gateway {w['gateway_started'][11:19] or '?'}.."
              f"{w['gateway_stopped'][11:19] or '?'}; snapshot flows {w['snapshot_flows'] or '-'}; "
              f"errors {w['errors'] or 'none'}", flush=True)
        if not w["events"]:
            print("  no events for this update in the event log: the window and snapshot flows are unknown", flush=True)
        print(f"  staging volume not found: {vol}" if gone else f"  files (+added, -gone): {changed or 'none'}",
              flush=True)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
