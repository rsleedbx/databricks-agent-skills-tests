"""stage_check: each stage of an end-to-end run against its expected band (the FlowThrough end-to-end test on a real
source). A run's times file (`<route>-n<N>.times`: `<mark> <hh:mm:ss or x> <epoch>` lines, the driver's marks) gives
each stage's seconds; the expectations file (skills/lfc-flowthrough/stage-expectations.yaml) gives each route x N x
stage its band for the next run. `build` measures a directory of runs as one iteration and regenerates the bands, the
growth ratios and the measurements; `check` compares one run's stages with the band; `show` prints the table.

The times depend on the environment that measured them: the bands are expectations, not limits. A stage over its high
end is a prompt to investigate before the next, larger run; `check` exits 1 for it on a route marked complete.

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
RUN_FILE = re.compile(r"^(?P<route>[a-z_]+)-n(?P<n>[1-9]\d*)\.times$")   # N without leading zeros
MARK = re.compile(r"^(\w+)\s+\S+\s+(\d+(?:\.\d+)?)\s*$")   # <mark> <hh:mm:ss or x> <epoch>
POLL = re.compile(r"\.s(\d+)\.log$")                        # a snapshot poll's log: <run>.snapshots.s<k>.log
SLACK = {"ratio": 1.3, "seconds": 10, "low_ratio": 0.7}    # high = max(x1.3, x+10); low = x0.7 (floor 0)


# --- reading a run -------------------------------------------------------------------------------------------------

def marks_of(text: str) -> dict:
    """A times file's marks: {mark: epoch}. A mark repeated with the same epoch is fine; with another one it's an
    error (a restarted run's marks mixed in), not a silent choice."""
    out: dict = {}
    for line in text.splitlines():
        m = MARK.match(line.strip())
        if not m:
            continue
        t = float(m.group(2))
        if m.group(1) in out and out[m.group(1)] != t:
            raise ValueError(f"mark {m.group(1)} appears twice with different epochs: the times file mixes attempts")
        out[m.group(1)] = t
    return out


def stage_seconds(marks: dict, stages: list) -> dict:
    """Each stage's seconds from the marks: `from` is a mark, or a list of marks: the first present one (from_rule
    first, the default) or the latest one (from_rule latest) starts the stage; `to` is a mark. None when either is missing (a route that doesn't run the stage, or a partial run). A `to`
    before its `from` is an error (a retried step or a clock change), not a negative time. A failed run (a `failed_at`
    mark) keeps the stages it completed and has no total: its end-to-end time isn't one."""
    out = {}
    for st in stages:
        src = st["from"] if isinstance(st["from"], list) else [st["from"]]
        present = [m for m in src if m in marks]
        if st.get("from_rule") == "latest":
            a = max(present, key=lambda m: marks[m]) if present else None
        else:   # first: the list's order (a route whose mark comes first starts the stage, the total stays contiguous)
            a = present[0] if present else None
        if st["name"] == "total" and "failed_at" in marks:
            out[st["name"]] = None
            continue
        if not (a and st["to"] in marks):
            out[st["name"]] = None
            continue
        if marks[st["to"]] < marks[a]:
            raise ValueError(f"stage {st['name']}: mark {st['to']} comes before {a}")
        out[st["name"]] = marks[st["to"]] - marks[a]
    return out


def with_parts(secs: dict, stages: list, parts: dict) -> dict:
    """A stage with a `part` (a key or a list of them) that has no marks in this run takes the sum of those parts (apply's
    timings: the split apply stages of a driver run, whose times file has only plan_ok and applied). A stage the marks
    gave is kept; a run without the parts gives none."""
    out = dict(secs)
    for st in stages:
        if "part" not in st or out.get(st["name"]) is not None:
            continue
        keys = st["part"] if isinstance(st["part"], list) else [st["part"]]
        if all(parts.get(k) is not None for k in keys):
            out[st["name"]] = round(sum(float(parts[k]) for k in keys), 1)
    return out


def last_result(path: Path) -> dict:
    """A results.jsonl's last line (a JSON object): ValueError when it has none."""
    lines = [x for x in path.read_text().splitlines() if x.strip().startswith("{")]
    if not lines:
        raise ValueError(f"{path.name}: no results line")
    return json.loads(lines[-1])


def read_marks(path: Path) -> str:
    """A run's marks as times-file text: the file itself, or a results line's (`marks`, a .jsonl: its last line,
    conn_check's marks written as <mark> <hh:mm:ss> <epoch> lines)."""
    if path.suffix != ".jsonl":
        return path.read_text()
    marks = last_result(path).get("marks") or {}
    return "".join(f"{k} x {float(v)}\n" for k, v in marks.items())


def _json_lines(path: Path) -> list:
    """The JSON objects on a log's lines, last first."""
    out = []
    for x in reversed(path.read_text().splitlines()):
        if x.strip().startswith("{"):
            try:
                d = json.loads(x)
            except ValueError:
                continue
            if isinstance(d, dict):
                out.append(d)
    return out


def _snapshots(path: Path) -> dict:
    """A snapshot poll's JSON (the last one on its log): {copied, failed, s, ...}."""
    for d in _json_lines(path):
        snap = d.get("snapshots", d)
        if isinstance(snap, dict) and "copied" in snap:
            return snap
    return {}


def parts_of(folder: Path, run: str) -> dict:
    """A run's sub-steps, for the adjustments: the apply log's timings (the last line with a `timings` object: each
    *_s seconds) and the first snapshot copy poll that copied rows (snapshot_first_copy_s, its seconds)."""
    parts: dict = {}
    log = folder / f"{run}.apply.log"
    if log.exists():
        timings = next((d["timings"] for d in _json_lines(log) if isinstance(d.get("timings"), dict)), {})
        for k, v in timings.items():
            if k.endswith("_s") and isinstance(v, (int, float)):
                parts[k] = float(v)
    polls = sorted((p for p in folder.glob(f"{run}.snapshots.s*.log") if POLL.search(p.name)),
                   key=lambda p: int(POLL.search(p.name).group(1)))
    for p in polls:
        snap = _snapshots(p)
        if (snap.get("copied") or 0) > 0 and isinstance(snap.get("s"), (int, float)):
            parts["snapshot_first_copy_s"] = float(snap["s"])
            break
    return parts


def runs_in(folder: Path, stages: list, exclusions: list, iteration: int, change_load_s, date: str,
            partial: tuple = ()) -> dict:
    """A directory of <route>-n<N>.times files as one measurement: each run's stages (an excluded one None, its measured
    value kept under `excluded`; the total with it), its parts, and the iteration's change load and date. A partial
    route's marks may not follow the stage list, so its total isn't taken."""
    runs: dict = {}
    used: set = set()
    present: set = set()
    for f in sorted(folder.glob("*.times")):
        m = RUN_FILE.match(f.name)
        if not m:
            print(f"skipped {f.name}: not <route>-n<N>.times (route a-z and _, N without leading zeros)", file=sys.stderr)
            continue
        present.add(f"{m.group('route')}-n{m.group('n')}")
        route, n, name = m.group("route"), int(m.group("n")), f"{m.group('route')}-n{m.group('n')}"
        try:
            secs = with_parts(stage_seconds(marks_of(f.read_text()), stages), stages, parts_of(folder, name))
            if route in partial:
                secs.pop("total", None)
        except ValueError as e:
            raise SystemExit(f"{f.name}: {e}")
        cell: dict = {"route": route, "n": n, "stages": {k: v for k, v in secs.items() if v is not None},
                      "parts": parts_of(folder, name)}
        exc: dict = {}
        for ex in exclusions:
            if ex["iteration"] == iteration and ex["run"] == name and ex["stage"] in cell["stages"]:
                exc[ex["stage"]] = {"measured_s": cell["stages"].pop(ex["stage"]), "reason": ex["reason"]}
                used.add((ex["run"], ex["stage"]))
        if exc:
            cell["excluded"] = exc
            if "total" in cell["stages"]:   # the end-to-end time holds the excluded stages' time too
                inc = ", ".join(exc)
                exc["total"] = {"measured_s": cell["stages"].pop("total"), "reason": f"includes the excluded {inc}"}
        runs[name] = cell
    for ex in exclusions:
        if ex["iteration"] == iteration and ex["run"] in present and (ex["run"], ex["stage"]) not in used:
            raise SystemExit(f"exclusion {ex['run']} {ex['stage']} (iteration {iteration}) matched no measured stage")
    return {"iteration": iteration, "date": date, "change_load_s": change_load_s, "runs": runs}


# --- expectations --------------------------------------------------------------------------------------------------

def estimate(route: str, n: int, parts: dict, stage: str, base: float, adjustments: list, for_iter: int,
             measured_cl) -> tuple:
    """A stage's (low, high) seconds for the next iteration: the measured value with each adjustment for that iteration
    applied (a part replaced by its expected seconds, the change load's difference), and the ids applied. A part the run
    doesn't have is skipped; the change load's difference applies whenever the measured load is known."""
    lo = hi = base
    ids = []
    replaced = set()   # a part is replaced once: a second adjustment for it would subtract it twice
    for a in adjustments:
        if a.get("for_iteration") != for_iter or a["stage"] != stage:
            continue
        routes = [a["routes"]] if isinstance(a.get("routes"), str) else list(a.get("routes") or [])
        ns = [int(x) for x in ([a["n"]] if isinstance(a.get("n"), (int, str)) else (a.get("n") or []))]
        if routes and route not in routes:
            continue
        if ns and n not in ns:
            continue
        used = False
        if "part" in a and parts.get(a["part"]) is not None and a["part"] not in replaced:
            v = parts[a["part"]]
            replaced.add(a["part"])
            lo += a["expected_s"][0] - v
            hi += a["expected_s"][1] - v
            used = True
        if "change_load_s" in a and measured_cl is not None:
            d = a["change_load_s"] - measured_cl
            lo += d
            hi += d
            used = True
        if used:
            ids.append(a["id"])
    lo, hi = max(min(lo, hi), 0.0), max(hi, lo, 0.0)
    return lo, hi, ids


def band_of(lo: float, hi: float, slack: dict) -> dict:
    return {"low": int(math.floor(max(0.0, lo * slack["low_ratio"]))),
            "high": int(math.ceil(max(hi * slack["ratio"], hi + slack["seconds"])))}


def _basis(based: int, ids: list) -> str:
    return f"iteration {based}" + (f" + {', '.join(ids)}" if ids else ", carried")


def _stage_band(st: str, c: dict, per: dict, by_n: dict, slack: dict, based: int, adjustments: list, for_iter: int,
                cl):
    """One stage's band in a cell: its own estimate; an excluded cell borrows the nearest measured N's value (ties to the
    higher N), that value adjusted as this N would be (this N's filters, the global adjustments); any other cell has no
    band (the stage wasn't reached). -> (band or None, basis)."""
    n = c["n"]
    if n in per:
        lo, hi, ids = per[n]
        return band_of(lo, hi, slack), _basis(based, ids)
    if st in c.get("excluded", {}) and not per:
        return None, f"excluded in iteration {based}; no other N measured it: no band"
    if st in c.get("excluded", {}) and per:
        donor = min(per, key=lambda k: (abs(k - n), -k))
        d = by_n[donor]
        lo, hi, ids = estimate(c["route"], n, d["parts"], st, d["stages"][st], adjustments, for_iter, cl)
        return band_of(lo, hi, slack), (f"borrowed from n{donor}: its measured value, adjusted as n{n}"
                                        + (f" + {', '.join(ids)}" if ids else "")
                                        + f"; excluded in iteration {based}")
    return None, "not measured at this N: no band"


def expectations(meas: dict, stages: list, adjustments: list, slack: dict, route_status: dict, for_iter: int) -> dict:
    """The bands for iteration for_iter from the measurement it's based on: {route: {n<N>: {stage: {measured_s, low,
    high, basis}}}}. A stage's band is its own estimate, borrowed for an excluded cell, or none when the run didn't reach
    it. The total's band is the sum of its stages' bands, so it can't disagree with them. A partial route has no band."""
    based = meas["iteration"]
    cl = meas.get("change_load_s")
    names = [s["name"] for s in stages if s["name"] != "total"]
    has_total = any(s["name"] == "total" for s in stages)
    out: dict = {}
    for route in sorted({c["route"] for c in meas["runs"].values()}):
        cells = sorted((c for c in meas["runs"].values() if c["route"] == route), key=lambda c: c["n"])
        by_n = {c["n"]: c for c in cells}
        partial = route_status.get(route) == "partial"
        table: dict = {f"n{c['n']}": {} for c in cells}
        est: dict = {}   # stage -> {n: (low, high, ids)} for the cells that measured it
        for st in names:
            if not any(st in c["stages"] or st in c.get("excluded", {}) for c in cells):
                continue
            est[st] = {c["n"]: estimate(route, c["n"], c["parts"], st, c["stages"][st], adjustments, for_iter, cl)
                       for c in cells if st in c["stages"]}
        nobands = "partial route: no band until a complete run"
        for st, per in est.items():
            for c in cells:
                entry: dict = {"measured_s": c["stages"].get(st)}
                if st in c.get("excluded", {}):
                    entry["excluded"] = True
                if partial:
                    entry |= {"low": None, "high": None, "basis": nobands}
                else:
                    band, basis = _stage_band(st, c, per, by_n, slack, based, adjustments, for_iter, cl)
                    entry |= (band or {"low": None, "high": None}) | {"basis": basis}
                table[f"n{c['n']}"][st] = entry
        if has_total and est:
            for c in cells:
                if "total" not in c["stages"] and "total" not in c.get("excluded", {}):
                    continue
                entry = {"measured_s": c["stages"].get("total")}
                if "total" in c.get("excluded", {}):
                    entry["excluded"] = True
                if partial:
                    entry |= {"low": None, "high": None, "basis": nobands}
                else:
                    bands = [_stage_band(st, c, per, by_n, slack, based, adjustments, for_iter, cl)
                             for st, per in est.items()]
                    if all(b is not None for b, _ in bands):
                        entry |= {"low": sum(b["low"] for b, _ in bands), "high": sum(b["high"] for b, _ in bands),
                                  "basis": f"sum of its stages' bands; iteration {based}"}
                    else:
                        entry |= {"low": None, "high": None, "basis": "not every stage reached in this run: no band"}
                table[f"n{c['n']}"]["total"] = entry
        out[route] = table
    return out


def growth(meas: dict, stages: list) -> dict:
    """Each route's stage across N in the measurement: the ratio for 2x N between each two N and its class (a route
    with two or more N only; an excluded value is left out)."""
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


def rounded(x):
    """Every float as 1 decimal place (seconds, ratios), recursively: a measured 20.700000047683716 is written 20.7."""
    if isinstance(x, float):
        return round(x, 1)
    if isinstance(x, dict):
        return {k: rounded(v) for k, v in x.items()}
    if isinstance(x, list):
        return [rounded(v) for v in x]
    return x


WIDTH = 110   # safe_dump's fold column (it breaks after it, at a space): lines stay within 120


def save(path, data: dict) -> None:
    # width: the file's own folding (lines under 120), so a rebuild changes only what it measured
    body = yaml.safe_dump(rounded(data), sort_keys=False, allow_unicode=True, width=WIDTH)
    with open(path, "w") as f:
        f.write("# Generated by lfc_flowthrough.stage_check build. Human-written sections: environment, route_status, slack,\n"
                "# stages, exclusions, adjustments, not_counted. Re-run build with a new iteration's times directory.\n")
        f.write(body)


def filled(meas: dict, stages: list) -> dict:
    """A measurement with each cell's split stages taken from its parts (with_parts): what an older measurement gives
    under the stage list as it is now. The stored measurement is not changed."""
    runs = {}
    for name, c in meas["runs"].items():   # an excluded stage stays out (it has no value to fill)
        left = [s for s in stages if s["name"] not in c.get("excluded", {})]
        runs[name] = {**c, "stages": with_parts(c["stages"], left, c.get("parts", {}))}
    return {**meas, "runs": runs}


def build(folder, path, iteration: int, change_load_s, date: str) -> dict:
    """Measure folder as iteration `iteration` (the latest measured one, or a newer one), replacing any earlier measurement
    of it, and regenerate the bands (for the iteration after the latest measured one), growth ratios and measurements.
    An expectation keeps its bands as the prediction it was; `measured_in` says which iteration measured it."""
    data = load(path)
    stages = data["stages"]
    if any(a.get("stage") == "total" for a in data.get("adjustments", [])):
        raise SystemExit("an adjustment for stage total has no effect: the total is the sum of its stages' bands")
    old = data.get("measurements", [])
    if old and iteration < max(m["iteration"] for m in old):
        raise SystemExit(f"iteration {iteration} is older than the measured iteration {max(m['iteration'] for m in old)}: "
                         "build the latest iteration or a newer one")
    meas = [m for m in old if m["iteration"] != iteration]
    partial = tuple(r for r, v in data.get("route_status", {}).items() if v == "partial")
    new = runs_in(Path(folder), stages, data.get("exclusions", []), iteration, change_load_s, date, partial)
    meas = sorted(meas + [new], key=lambda m: m["iteration"])
    latest = meas[-1]
    measured = {m["iteration"] for m in meas}
    kept = [e for e in data.get("expectations", []) if e["for_iteration"] <= latest["iteration"]]
    for e in kept:   # a prediction is kept as it was made; measured_in says which iteration measured it
        if e["for_iteration"] in measured:
            e["measured_in"] = e["for_iteration"]
    nxt = latest["iteration"] + 1
    adj = [a for a in data.get("adjustments", []) if a.get("for_iteration") == nxt]
    cl = next((a["change_load_s"] for a in adj if "change_load_s" in a), None)
    kept.append({"for_iteration": nxt, "based_on": latest["iteration"], "estimated": True, "change_load_s": cl,
                 "cells": expectations(filled(latest, stages), stages, adj, data.get("slack", SLACK),
                                       data.get("route_status", {}), nxt)})
    kept.sort(key=lambda e: e["for_iteration"])
    data["measurements"] = meas
    data["expectations"] = kept
    data["growth"] = {"based_on": latest["iteration"], "routes": growth(latest, stages)}
    save(path, data)
    return data


# --- reading the bands -------------------------------------------------------------------------------------------

def latest_expectation(data: dict, iteration: int | None = None, route: str | None = None, n: int | None = None) -> dict:
    """The expectations of an iteration; none given: the newest one that has the route and N (a later iteration may
    measure fewer routes), else the newest one."""
    exps = sorted(data.get("expectations", []), key=lambda e: e["for_iteration"])
    if not exps:
        raise SystemExit("no expectations in the file: run build first")
    if iteration is None and route is not None:
        has = [e for e in exps if f"n{n}" in e["cells"].get(route, {})]
        if has:
            return has[-1]
    if iteration is None:
        return exps[-1]
    found = next((e for e in exps if e["for_iteration"] == iteration), None)
    if found is None:
        raise SystemExit(f"no expectations for iteration {iteration}; have "
                         f"{', '.join(str(e['for_iteration']) for e in exps)}")
    return found


def check_rows(seconds: dict, cells: dict, route: str, n: int, stages: list) -> list:
    """One row a stage of the run: its seconds, its band (low, high) and its status: ok, under (below the low end),
    OVER (above the high end), no band, or - (not measured in this run)."""
    cell = cells.get(route, {}).get(f"n{n}", {})
    rows = []
    for st in [s["name"] for s in stages if s["name"] != "total"] + ["total"]:
        v = seconds.get(st)
        e = cell.get(st)
        if v is None and e is None:
            continue
        if v is None:
            status, low, high = "-", None, None
        elif e is None or e.get("high") is None:
            status, low, high = "no band", (e or {}).get("low"), (e or {}).get("high")
        else:
            low, high = e["low"], e["high"]
            status = "OVER" if v > high else "under" if v < low else "ok"
        rows.append({"stage": st, "seconds": v, "low": low, "high": high, "status": status,
                     "basis": (e or {}).get("basis")})
    # the total's band is the sum of the bands of the stages this run has (a run that makes no land_2 has none for it)
    total = rows[-1] if rows and rows[-1]["stage"] == "total" else None
    optional = {s["name"] for s in stages if s.get("optional")}   # a stage this route doesn't run (no time in the total)
    if total and total["seconds"] is not None:
        # an optional stage with time but no band (extra_rounds: a conn_check run's extra change rounds) is not in
        # the band sum, so its seconds come off the total: the total shown and the total judged are this one figure,
        # the sum of the stages named in its basis
        unbanded = [r for r in rows[:-1] if r["seconds"] is not None and r["high"] is None and r["stage"] in optional]
        left_out = {r["stage"] for r in unbanded}
        judged = round(total["seconds"] - sum(r["seconds"] for r in unbanded), 1)
        total["seconds"] = judged
        have = [r for r in rows[:-1] if r["seconds"] is not None and r["stage"] not in left_out]
        missing = [r["stage"] for r in rows[:-1] if r["seconds"] is None and r["stage"] not in optional
                   and (cell.get(r["stage"]) or {}).get("high") is not None]   # a band with no time in this run
        if have and not missing and all(r["high"] is not None for r in have):
            total["low"], total["high"] = sum(r["low"] for r in have), sum(r["high"] for r in have)
            total["status"] = "OVER" if judged > total["high"] else "under" if judged < total["low"] else "ok"
            total["basis"] = (f"sum of {', '.join(r['stage'] for r in have)} (the bands of the {len(have)} stage(s) "
                              "this run has)")
            if left_out:
                total["basis"] += f"; {', '.join(sorted(left_out))} left out (no band)"
        else:   # a stage of this run has no band (or a stage with a band has no time): the total isn't judged
            total.update(low=None, high=None, status="no band",
                         basis=f"sum of {', '.join(r['stage'] for r in have) or 'no stages'}: a stage of this run has "
                               "no band, or a stage with a band has no time")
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
    out = [f"expectations for iteration {e['for_iteration']} (predicted from iteration {e['based_on']}"
           + (f", measured in iteration {e['measured_in']}" if e.get("measured_in") else "") + "):"]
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
    b.add_argument("--change-load-s", type=float, required=True, help="the change load's seconds this iteration")
    b.add_argument("--date", default=dt.date.today().isoformat())
    b.add_argument("--expect", default=str(DEFAULT_EXPECT))
    c = sub.add_parser("check", help="one run's stages against the expected band (the latest expectations)")
    c.add_argument("times", help="a <route>-n<N>.times file, or a results.jsonl (its last line's marks)")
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
    route = a.route if a.route is not None else (m.group("route") if m else None)
    n = a.n if a.n is not None else (int(m.group("n")) if m else None)
    src = Path(a.times)
    try:
        if src.suffix == ".jsonl" and (route is None or n is None):   # a results line names its route and N
            last = last_result(src)
            route, n = route or last.get("route"), n or last.get("n")
        if route is None or n is None:
            p.error("the file name must be <route>-n<N>.times, or give --route and --n")
        # the apply log beside the marks (a driver's run): the split apply stages it gives, when they have no marks
        parts = parts_of(src.resolve().parent, f"{route}-n{n}")
        seconds = with_parts(stage_seconds(marks_of(read_marks(src)), data["stages"]), data["stages"], parts)
    except (OSError, ValueError) as e:
        print(f"{a.times}: {e}")
        return 2
    exp = latest_expectation(data, a.iteration, route, n)
    if route not in exp["cells"] or f"n{n}" not in exp["cells"][route]:
        print(f"no expectation for {route} n{n} in iteration {exp['for_iteration']}: nothing to compare")
        return 2
    rows = check_rows(seconds, exp["cells"], route, n, data["stages"])
    print(table_text(rows, f"{route} n{n} against iteration {exp['for_iteration']} expectations (predicted):"))
    over = [r["stage"] for r in rows if r["status"] == "OVER"]
    if not over:
        return 0
    if data.get("route_status", {}).get(route) in ("comparison", "partial"):
        print(f"over the high end: {', '.join(over)} (a {data['route_status'][route]} route: not gating)")
        return 0
    print(f"over the high end: {', '.join(over)}: investigate before scaling up")
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
