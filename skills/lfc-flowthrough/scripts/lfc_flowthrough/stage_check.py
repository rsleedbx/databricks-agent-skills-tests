"""stage_check: each stage of an end-to-end run against its expected band (the FlowThrough end-to-end test on a real
source). A run's times file (`<route>-n<N>.times`: `<mark> <hh:mm:ss or x> <epoch>` lines, the driver's marks) gives
each stage's seconds; the expectations file (skills/lfc-flowthrough/stage-expectations.yaml) gives each route x N x
stage its band for the next run. `build` measures a directory of runs as one iteration and regenerates the bands, the
growth ratios and the measurements; `check` compares one run's stages with the band; `show` prints the table.

The times depend on the environment that measured them: the bands are expectations, not limits. A stage over its high
end is a prompt to investigate before the next, larger run; `check` exits 1 for it.

Human-written sections of the file (kept by `build`): environment, route_status, slack, stages, exclusions,
adjustments, not_counted. Generated: measurements, expectations, growth.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import re
import sys
from pathlib import Path

import yaml
from zerobus_debezium import slopes

DEFAULT_EXPECT = Path(__file__).resolve().parents[2] / "stage-expectations.yaml"
RUN_FILE = re.compile(r"^(?P<route>[a-z_]+)-n(?P<n>\d+)\.times$")
MARK = re.compile(r"^(\w+)\s+\S+\s+(\d+)\s*$")          # <mark> <hh:mm:ss or x> <epoch>
PART = re.compile(r'"([a-z_]+_s)": ([0-9.]+)')          # a step's seconds in the apply log's JSON
POLL = re.compile(r"\.s(\d+)\.log$")
SLACK = {"ratio": 1.3, "seconds": 10, "low_ratio": 0.7}  # high = max(x1.3, x+10); low = x0.7 (floor 0)


# --- reading a run -------------------------------------------------------------------------------------------------

def marks_of(text: str) -> dict:
    """A times file's marks: {mark: epoch}; the first line of a mark wins."""
    out: dict = {}
    for line in text.splitlines():
        m = MARK.match(line.strip())
        if m:
            out.setdefault(m.group(1), int(m.group(2)))
    return out


def stage_seconds(marks: dict, stages: list) -> dict:
    """Each stage's seconds from the marks: `from` is a mark or the first present one of a list, `to` a mark; None when
    either is missing (a route that doesn't run the stage, or a partial run)."""
    out = {}
    for st in stages:
        src = st["from"] if isinstance(st["from"], list) else [st["from"]]
        a = next((m for m in src if m in marks), None)
        out[st["name"]] = marks[st["to"]] - marks[a] if a and st["to"] in marks else None
    return out


def _last_json(path: Path) -> dict:
    lines = [x for x in path.read_text().splitlines() if x.strip().startswith("{")]
    try:
        return json.loads(lines[-1]) if lines else {}
    except ValueError:
        return {}


def parts_of(folder: Path, run: str) -> dict:
    """A run's sub-steps (the adjustments' parts): the apply log's *_s seconds (first value of each), and the first
    snapshot copy poll's seconds (snapshot_first_copy_s)."""
    parts: dict = {}
    log = folder / f"{run}.apply.log"
    if log.exists():
        for k, v in PART.findall(log.read_text()):
            parts.setdefault(k, float(v))
    polls = sorted(folder.glob(f"{run}.snapshots.s*.log"), key=lambda p: int(POLL.search(p.name).group(1)))
    if polls:
        j = _last_json(polls[0])
        if j:
            parts["snapshot_first_copy_s"] = float((j.get("snapshots", j)).get("s", 0))
    return parts


def runs_in(folder: Path, stages: list, exclusions: list, iteration: int, change_load_s, date: str) -> dict:
    """A directory of <route>-n<N>.times files as one measurement: each run's stages (the excluded ones None, their
    measured value kept under `excluded`), its parts, and the iteration's change load and date."""
    runs: dict = {}
    for f in sorted(folder.glob("*.times")):
        m = RUN_FILE.match(f.name)
        if not m:
            continue
        route, n, name = m.group("route"), int(m.group("n")), f"{m.group('route')}-n{m.group('n')}"
        secs = stage_seconds(marks_of(f.read_text()), stages)
        cell: dict = {"route": route, "n": n, "stages": {}, "parts": parts_of(folder, name)}
        for st, v in secs.items():
            if v is not None:
                cell["stages"][st] = v
        for ex in exclusions:
            if ex["iteration"] == iteration and ex["run"] == name and ex["stage"] in cell["stages"]:
                cell.setdefault("excluded", {})[ex["stage"]] = {"measured_s": cell["stages"].pop(ex["stage"]),
                                                                "reason": ex["reason"]}
                if "total" in cell["stages"]:   # the end-to-end time holds the excluded stage's time too
                    cell["excluded"]["total"] = {"measured_s": cell["stages"].pop("total"),
                                                 "reason": f"includes the excluded {ex['stage']}"}
        runs[name] = cell
    return {"iteration": iteration, "date": date, "change_load_s": change_load_s, "runs": runs}


# --- expectations --------------------------------------------------------------------------------------------------

def estimate(route: str, n: int, parts: dict, stage: str, base: float, adjustments: list, for_iter: int,
             measured_cl) -> tuple:
    """A stage's (low, high) seconds for the next iteration: the measured value, each adjustment for that iteration
    applied (a part replaced by its expected seconds; the change load's difference), and the ids applied."""
    lo = hi = base
    ids = []
    for a in adjustments:
        if a.get("for_iteration") != for_iter or a["stage"] != stage:
            continue
        if a.get("routes") and route not in a["routes"]:
            continue
        if a.get("n") and n not in a["n"]:
            continue
        if "part" in a:
            v = parts.get(a["part"])
            if v is None:
                continue
            lo += a["expected_s"][0] - v
            hi += a["expected_s"][1] - v
        if "change_load_s" in a:
            d = a["change_load_s"] - measured_cl
            lo += d
            hi += d
        ids.append(a["id"])
    return lo, hi, ids


def band_of(lo: float, hi: float, slack: dict) -> dict:
    return {"low": int(math.floor(max(0.0, lo * slack["low_ratio"]))),
            "high": int(math.ceil(max(hi * slack["ratio"], hi + slack["seconds"])))}


def expectations(meas: dict, stages: list, adjustments: list, slack: dict, route_status: dict, for_iter: int) -> dict:
    """The bands for iteration for_iter, from the measurement it's based on: {route: {n<N>: {stage: {measured_s, low,
    high, basis}}}}. A cell with no measurement (an excluded one) takes the band of the nearest N of its route (ties to
    the higher N), marked borrowed; a partial route gets no band."""
    based = meas["iteration"]
    names = [s["name"] for s in stages]
    out: dict = {}
    for route in sorted({c["route"] for c in meas["runs"].values()}):
        cells = sorted((c for c in meas["runs"].values() if c["route"] == route), key=lambda c: c["n"])
        table: dict = {}
        ests: dict = {}   # stage -> {n: (low, high, ids)}
        for st in names:
            if not any(st in c["stages"] or st in c.get("excluded", {}) for c in cells):
                continue
            est = {}
            for c in cells:
                if st == "total":   # the end-to-end time is the sum of its stages' estimates (when all are there)
                    parts_ = [ests[s].get(c["n"]) for s in ests]
                    if c["stages"].get("total") is not None and all(p is not None for p in parts_):
                        ids = sorted({i for p in parts_ for i in p[2]})
                        est[c["n"]] = (sum(p[0] for p in parts_), sum(p[1] for p in parts_), ids)
                    elif c["stages"].get("total") is not None:
                        v = c["stages"]["total"]
                        est[c["n"]] = (v, v, [])
                elif st in c["stages"]:
                    lo, hi, ids = estimate(route, c["n"], c["parts"], st, c["stages"][st], adjustments, for_iter,
                                           meas.get("change_load_s"))
                    est[c["n"]] = (lo, hi, ids)
            ests[st] = est
            for c in cells:
                v = c["stages"].get(st)
                entry: dict = {"measured_s": v}
                if st in c.get("excluded", {}):
                    entry["excluded"] = True
                if route_status.get(route) == "partial":
                    entry |= {"low": None, "high": None, "basis": "partial route: no band until a complete run"}
                elif c["n"] in est:
                    lo, hi, ids = est[c["n"]]
                    entry |= band_of(lo, hi, slack) | {"basis": _basis(based, ids)}
                elif est:
                    donor = min(est, key=lambda k: (abs(k - c["n"]), -k))
                    lo, hi, ids = est[donor]
                    entry |= band_of(lo, hi, slack) | {
                        "basis": f"borrowed from n{donor}: this run's {st} excluded in iteration {based}"}
                table.setdefault(f"n{c['n']}", {})[st] = entry
        out[route] = table
    return out


def _basis(based: int, ids: list) -> str:
    return f"iteration {based}" + (f" + {', '.join(ids)}" if ids else ", carried")


def growth(meas: dict, stages: list) -> dict:
    """Each route's stage across N in the measurement: the ratio for 2x N between each two N and its class (route with
    two or more N only; an excluded value is left out)."""
    out: dict = {}
    for route in sorted({c["route"] for c in meas["runs"].values()}):
        cells = [c for c in meas["runs"].values() if c["route"] == route]
        for st in [s["name"] for s in stages]:
            pts = sorted((c["n"], c["stages"][st]) for c in cells if c["stages"].get(st) is not None)
            rows = []
            for (n1, t1), (n2, t2) in zip(pts, pts[1:]):
                r = slopes.ratio_2x(n1, t1, n2, t2)
                rows.append({"n1": n1, "n2": n2, "ratio": None if r is None else round(r, 2),
                             "class": slopes.growth_class(r)})
            if rows:
                out.setdefault(route, {})[st] = rows
    return out


# --- the file ------------------------------------------------------------------------------------------------------

def load(path) -> dict:
    with open(path) as f:
        return yaml.safe_load(f)


def save(path, data: dict) -> None:
    body = yaml.safe_dump(data, sort_keys=False, allow_unicode=True, width=110)
    with open(path, "w") as f:
        f.write("# Generated by lfc_flowthrough.stage_check build. Human-written sections: environment, route_status, slack,\n"
                "# stages, exclusions, adjustments, not_counted. Re-run build with a new iteration's times directory.\n")
        f.write(body)


def build(folder, path, iteration: int, change_load_s, date: str) -> dict:
    """Measure folder as iteration `iteration`, drop any earlier measurement of it, and regenerate the file's bands
    (for the iteration after the latest measured one), growth ratios and measurements. Returns the file's data."""
    data = load(path)
    stages = data["stages"]
    meas = [m for m in data.get("measurements", []) if m["iteration"] != iteration]
    new = runs_in(Path(folder), stages, data.get("exclusions", []), iteration, change_load_s, date)
    meas = sorted(meas + [new], key=lambda m: m["iteration"])
    latest = meas[-1]
    measured = {m["iteration"] for m in meas}
    kept = [e for e in data.get("expectations", []) if e["for_iteration"] <= latest["iteration"]]
    for e in kept:
        e["estimated"] = e["for_iteration"] not in measured
    nxt = latest["iteration"] + 1
    adj = [a for a in data.get("adjustments", []) if a.get("for_iteration") == nxt]
    cl = next((a["change_load_s"] for a in adj if "change_load_s" in a), None)
    kept.append({"for_iteration": nxt, "based_on": latest["iteration"], "estimated": True,
                 "change_load_s": cl,
                 "cells": expectations(latest, stages, adj, data.get("slack", SLACK), data.get("route_status", {}), nxt)})
    data["measurements"] = meas
    data["expectations"] = kept
    data["growth"] = {"based_on": latest["iteration"], "routes": growth(latest, stages)}
    save(path, data)
    return data


# --- reading the bands -------------------------------------------------------------------------------------------

def latest_expectation(data: dict, iteration: int | None = None) -> dict:
    exps = data.get("expectations", [])
    if not exps:
        raise SystemExit("no expectations in the file: run build first")
    if iteration is None:
        return exps[-1]
    return next(e for e in exps if e["for_iteration"] == iteration)


def check_rows(seconds: dict, cells: dict, route: str, n: int, stages: list) -> list:
    """One row a stage of the run: its seconds, its band (low, high), its status: ok, under (below the low end: noted),
    over (above the high end: flagged), no band, or - (not measured in this run)."""
    cell = cells.get(route, {}).get(f"n{n}", {})
    rows = []
    for st in [s["name"] for s in stages]:
        v = seconds.get(st)
        e = cell.get(st)
        if v is None and e is None:
            continue
        if v is None:
            status, low, high = "-", None, None
        elif e is None or e.get("high") is None:
            status, low, high = "no band", None if e is None else e.get("low"), None if e is None else e.get("high")
        else:
            low, high = e["low"], e["high"]
            status = "OVER" if v > high else "under" if v < low else "ok"
        rows.append({"stage": st, "seconds": v, "low": low, "high": high, "status": status,
                     "basis": None if e is None else e.get("basis")})
    return rows


def table_text(rows: list, title: str) -> str:
    lines = [title, f"  {'stage':10} {'seconds':>8} {'band':>12}  status"]
    for r in rows:
        s = "-" if r["seconds"] is None else f"{r['seconds']:g}"
        band = "-" if r["high"] is None else f"{r['low']}-{r['high']}"
        lines.append(f"  {r['stage']:10} {s:>8} {band:>12}  {r['status']}")
    return "\n".join(lines)


def show_text(data: dict, iteration: int | None) -> str:
    e = latest_expectation(data, iteration)
    out = [f"expectations for iteration {e['for_iteration']} (based on iteration {e['based_on']}; "
           f"{'estimated' if e['estimated'] else 'measured'}):"]
    for route, tbl in e["cells"].items():
        for n in sorted(tbl, key=lambda k: int(k[1:])):
            for st, c in tbl[n].items():
                band = "no band" if c.get("high") is None else f"{c['low']}-{c['high']} s"
                meas = "-" if c["measured_s"] is None else f"{c['measured_s']:g} s"
                out.append(f"  {route:16} {n:3} {st:10} measured {meas:>8}  band {band:>12}  ({c['basis']})")
    return "\n".join(out)


# --- command line --------------------------------------------------------------------------------------------------

def main(argv: list | None = None) -> int:
    p = argparse.ArgumentParser(prog="stage_check", description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build", help="measure a directory of runs as an iteration and regenerate the bands")
    b.add_argument("folder", help="a directory of <route>-n<N>.times (with their apply and snapshot logs)")
    b.add_argument("--iteration", type=int, required=True)
    b.add_argument("--change-load-s", type=float, required=True, help="the change load's seconds this iteration (churn.sh)")
    b.add_argument("--date", default=dt.date.today().isoformat())
    b.add_argument("--expect", default=str(DEFAULT_EXPECT))
    c = sub.add_parser("check", help="one run's stages against the expected band (the latest expectations)")
    c.add_argument("times", help="a <route>-n<N>.times file")
    c.add_argument("--route")
    c.add_argument("--n", type=int)
    c.add_argument("--iteration", type=int, help="the expectations for this iteration (default: the latest)")
    c.add_argument("--expect", default=str(DEFAULT_EXPECT))
    s = sub.add_parser("show", help="the expectations table (measured, band, basis)")
    s.add_argument("--iteration", type=int)
    s.add_argument("--expect", default=str(DEFAULT_EXPECT))
    a = p.parse_args(argv)

    if a.cmd == "build":
        data = build(a.folder, a.expect, a.iteration, a.change_load_s, a.date)
        print(show_text(data, None))
        return 0
    data = load(a.expect)
    if a.cmd == "show":
        print(show_text(data, a.iteration))
        return 0
    m = RUN_FILE.match(Path(a.times).name)
    route = a.route or (m and m.group("route"))
    n = a.n or (m and int(m.group("n")))
    if not route or not n:
        p.error("the file name must be <route>-n<N>.times, or give --route and --n")
    text = Path(a.times).read_text()
    seconds = stage_seconds(marks_of(text), data["stages"])
    exp = latest_expectation(data, a.iteration)
    rows = check_rows(seconds, exp["cells"], route, n, data["stages"])
    print(table_text(rows, f"{route} n{n} against iteration {exp['for_iteration']} expectations "
                           f"({'estimated' if exp['estimated'] else 'measured'}):"))
    over = [r["stage"] for r in rows if r["status"] == "OVER"]
    if over:
        print(f"over the high end: {', '.join(over)}: investigate before scaling up")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
