#!/usr/bin/env python3
"""report.py <pipeline-id> [--profile <name>] [--update <id> | --days <n>] [--by HH:MM] [--tz <zone>] [--tables]
            [--counts] [--warehouse <id>]
A pipeline's updates, from the pipeline's own API:
  one line per update: start and end (local to --tz, default UTC), duration, state, cause;
  the error classes found in its ERROR and WARN events, counted ([META_ADS_RATE_LIMIT_EXCEEDED] and the like);
  with --tables (on by default for --update): each table's last status and rows written in that update (the
  flow_progress metric; "-" when the event has none, as the API's events often don't); --counts adds each table's
  row count now, from a SQL warehouse (--warehouse, or the first running one).
With --by HH:MM, then one line per day: whether an update COMPLETED that day at or before that time (with the time of
the last such update) or not. Then updates by state, and error classes with counts.
--days defaults to 7. Events come from /api/2.0/pipelines/<id>/events (INFO, WARN, ERROR; the API keeps 30 days or so
of history on a busy pipeline); updates from /api/2.0/pipelines/<id>/updates.
"""
from __future__ import annotations

import datetime as dt
import os
import re
import sys
import time
from collections import Counter
from zoneinfo import ZoneInfo

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from lfc_meta_ads import (
    ERROR_CLASS,
    TERMINAL,
    Fail,
    Sql,
    connect,
    epoch,
    events,
    ident,
    parser,
    run_main,
    uuid_arg,
)


def _zone(tz: str):
    try:
        return ZoneInfo(tz)
    except (KeyError, ValueError):
        raise Fail(f"unknown time zone: {tz}", 2) from None


def _local(ts, zone) -> str:
    """An API timestamp in the zone as "YYYY-MM-DD HH:MM"; "-" when there is none."""
    if not ts:
        return "-"
    return dt.datetime.fromtimestamp(int(epoch(ts)), zone).strftime("%Y-%m-%d %H:%M")


def _text(x) -> str:
    return "null" if x is None else str(x)


def _progress(e: dict) -> dict:
    return (e.get("details") or {}).get("flow_progress") or {}


def _messages(e: dict) -> str:
    """The event's message and its exceptions' messages, as one text (where the error classes are)."""
    return (e.get("message") or "") + " " + " ".join(x.get("message") or "" for x in (e.get("error") or {}).get("exceptions") or [])


def _summarize(u: dict, es: list) -> dict:
    """One update: its end (the terminal update_progress event), its error classes, and each table's last status and
    rows written (summed over the update's flow_progress events)."""
    ends = [e["timestamp"] for e in es if e.get("timestamp") and e.get("event_type") == "update_progress"
            and ((e.get("details") or {}).get("update_progress") or {}).get("state") in TERMINAL]
    errors = Counter()
    for e in es:
        if e.get("level") in ("ERROR", "WARN"):
            errors.update(ERROR_CLASS.findall(_messages(e)))
    flows: dict = {}
    for e in es:
        if e.get("event_type") == "flow_progress":
            flows.setdefault((e.get("origin") or {}).get("flow_name") or "", []).append(e)
    tables = []
    for flow in sorted(flows):
        group = flows[flow]
        counted = [r for r in ((_progress(e).get("metrics") or {}).get("num_output_rows") for e in group) if r is not None]
        last = max(group, key=lambda e: epoch(e.get("timestamp")))
        tables.append({"flow": flow, "status": _progress(last).get("status"), "rows": sum(counted) if counted else None})
    return {"update_id": u.get("update_id", ""), "creation_time": int(u.get("creation_time") or 0),
            "state": u.get("state"), "cause": u.get("cause") or "",
            "end": max(ends, key=epoch) if ends else None, "errors": dict(sorted(errors.items())), "tables": tables}


def _count(sql: Sql, flow: str) -> str:
    try:
        return sql.rows(f"SELECT count(*) FROM {ident(flow)}")[0][0]
    except Fail:
        return "?"


def _main(argv, api):
    p = parser(__doc__, "report.py")
    p.add_argument("pipeline")
    p.add_argument("--update", default="")
    p.add_argument("--days", default="7")
    p.add_argument("--by", default="")
    p.add_argument("--tz", default="UTC")
    p.add_argument("--tables", action="store_true")
    p.add_argument("--counts", action="store_true")
    p.add_argument("--warehouse", default="")
    a = p.parse_args(argv)
    usage = __doc__
    uuid_arg(a.pipeline)
    if not re.fullmatch(r"[0-9]+", a.days) or (a.by and not re.fullmatch(r"[0-9]{2}:[0-9]{2}", a.by)):
        raise Fail("--days is a number and --by is HH:MM", 2, usage)
    api = api or connect(a.profile)
    zone = _zone(a.tz)
    pipe = a.pipeline
    tables_on = a.tables or a.counts or bool(a.update)
    cutoff_ms = int((time.time() - int(a.days) * 86400) * 1000)

    # updates, newest first, back to the window (or to the one asked for)
    upds = []
    for u in api.pages(f"/api/2.0/pipelines/{pipe}/updates", "updates", max_results=100):
        upds.append(u)
        if a.update:
            if u.get("update_id") == a.update:
                break
        elif int(u.get("creation_time") or 0) < cutoff_ms:
            break
    if a.update:
        sel = [u for u in upds if u.get("update_id") == a.update]
        if len(sel) != 1:
            raise Fail(f"no update {a.update} on pipeline {pipe}")
        since_ms = int(sel[0].get("creation_time") or 0)
    else:
        sel = [u for u in upds if int(u.get("creation_time") or 0) >= cutoff_ms]
        since_ms = cutoff_ms
        if not sel:
            print(f"no updates in the last {a.days} days", file=sys.stderr)
            return 0


    # events, newest first, back to the first selected update's start
    evs = events(api, pipe, since_ms, max_events=50000)
    by_update: dict = {}
    for e in evs:
        by_update.setdefault((e.get("origin") or {}).get("update_id"), []).append(e)
    rep = [_summarize(u, by_update.get(u.get("update_id"), [])) for u in sel]

    print(f"pipeline {pipe}, times in {a.tz}")
    print(f"{'update':<10} {'start':<16} {'end':<16} {'minutes':>8} {'state':<10} {'cause':<22} errors")
    days = []   # (day, ok, HH:MM of the end)
    for r in rep:
        start = _local(r["creation_time"], zone)
        end = _local(r["end"], zone)
        mins = "-"
        if r["end"]:
            mins = str(int((int(epoch(r["end"])) - r["creation_time"] // 1000) / 60))
        errs = ",".join(f"{k}x{v}" for k, v in r["errors"].items())
        print(f"{r['update_id'][:8]:<10} {start:<16} {end:<16} {mins:>8} {_text(r['state']):<10} {r['cause']:<22} {errs}")
        ok = 0
        if r["state"] == "COMPLETED" and end != "-" and a.by and end[11:16] <= a.by:
            ok = 1
        days.append((start[:10], ok, end[11:16]))

    if a.by:
        print()
        print(f"completed by {a.by}, per day:")
        for d in sorted({x[0] for x in days}):
            times = [hh for dd, ok, hh in days if dd == d and ok]
            if times:
                print(f"  {d}  yes (completed at {max(times)})")
            else:
                print(f"  {d}  no (no update completed by {a.by})")

    if tables_on:
        print()
        print("tables (last status, rows written) per update:")
        sql = Sql(api, a.warehouse)
        for r in rep:
            for t in r["tables"]:
                rows = "-" if t["rows"] is None else t["rows"]
                n = f"  count={_count(sql, t['flow'])}" if a.counts else ""
                print(f"  {r['update_id'][:8]}  {t['flow'] or ''}  {t['status'] or ''}  rows={rows}{n}")

    print()
    states = Counter(_text(r["state"]) for r in rep)
    print("summary: " + " ".join(f"{k}={v}" for k, v in sorted(states.items())))
    total: Counter = Counter()
    for r in rep:
        total.update(r["errors"])
    print("error classes: " + (" ".join(f"{k}x{v}" for k, v in sorted(total.items())) or "none"))
    return 0


def main(argv=None, api=None) -> int:
    return run_main(__doc__, _main, argv, api)


if __name__ == "__main__":
    sys.exit(main())
