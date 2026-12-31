"""slopes: how each phase of zerobus_debezium.vm runs grows with the number of sources. Each run's phases come from
its output's claim markers ([+<seconds>s] at the end of a PASS, FAIL, OBSERVED or LINK line: a failed check still ends its phase); a phase is the time between
two of them (PHASES). Over runs of different --nsrc, each phase's slope (seconds per added source) is a least-squares
fit, and its class comes from the slope between each two runs next to each other: flat (the time barely changes over
the range), a steady slope (linear), or a rising slope (the last step's slope at least RISING times the first's:
above linear, or a floor the small runs sat on; another source count tells which).

    python -m zerobus_debezium.slopes n10.out n20.out n40.out              # each phase's slope and class
    python -m zerobus_debezium.slopes --jsonl rows.jsonl n10.out n40.out   # also a JSON line a phase a run
"""
from __future__ import annotations

import argparse
import json
import math
import re
import sys

# a phase: (from marker, to marker); a marker is a claim's name, "start" (0 s) or "end" (the run's last [+Ns])
PHASES = {
    "setup": ("start", "model-fill"),
    "changes-1 wait": ("model-fill", "changes-1"),
    "schema via connection": ("connection", "schema-from-connection"),
    "plan-1": ("schema-from-connection", "plan-1"),
    "snapshot": ("plan-1", "snapshot-contract"),
    "silver-1 + checks + changes-2": ("plan-2", "changes-2"),
    "silver-2 + checks": ("plan-3", "end"),
    "whole run": ("start", "end"),
}
FLAT, RISING = 1.25, 1.5   # flat: the largest run's time under FLAT times the smallest's; rising: the last step's
# slope at least RISING times the first's
# a step's growth class from its ratio for 2x N (to 2 decimals, as shown): under LOG_MAX log/flat, up to LINEAR_MAX
# linear, above superlinear (2x N giving more than 2x time)
LOG_MAX, LINEAR_MAX = 1.5, 2.0
_MARK = re.compile(r"^(?:PASS|FAIL|OBSERVED|LINK) ([a-z0-9-]+)[: ].*\[\+(\d+)s\]$")
_RUN = re.compile(r"^run (\d+):.*?; (\d+) source", re.M)


def markers(text: str) -> tuple[dict, int, int]:
    """A run's output: ({marker: seconds from the start}, its sources, its epoch). A claim seen twice keeps its first."""
    at, n, run = {"start": 0}, 0, 0
    m = _RUN.search(text)
    if m:
        run, n = int(m.group(1)), int(m.group(2))
    for line in text.splitlines():
        k = _MARK.match(line)
        if k:
            at.setdefault(k.group(1), int(k.group(2)))
    ends = re.findall(r"\[\+(\d+)s\]", text)
    at["end"] = int(ends[-1]) if ends else 0
    return at, n, run


def phases(text: str, name: str = "") -> list[dict]:
    """A run's phases: {run, nsrc, phase, seconds, file} each, for the PHASES whose two markers it has."""
    at, n, run = markers(text)
    return [{"run": run, "nsrc": n, "phase": ph, "seconds": at[b] - at[a], "file": name}
            for ph, (a, b) in PHASES.items() if a in at and b in at]


def fit(points: list[tuple[int, int]]) -> dict | None:
    """(sources, seconds) points: the least-squares slope and intercept, each step's slope (runs next to each other,
    a source count's times averaged) and the class; None with fewer than two different source counts."""
    if len({x for x, _ in points}) < 2:
        return None
    mx = sum(x for x, _ in points) / len(points)
    my = sum(y for _, y in points) / len(points)
    slope = sum((x - mx) * (y - my) for x, y in points) / sum((x - mx) ** 2 for x, _ in points)
    by: dict = {}
    for x, y in points:
        by.setdefault(x, []).append(y)
    xs = sorted(by)
    ys = [sum(by[x]) / len(by[x]) for x in xs]
    steps = [round((ys[k + 1] - ys[k]) / (xs[k + 1] - xs[k]), 1) for k in range(len(xs) - 1)]
    if ys[0] > 0 and ys[-1] / ys[0] < FLAT:
        kind = "flat"
    elif len(steps) >= 2 and steps[0] > 0 and steps[-1] >= RISING * steps[0]:
        kind = "rising slope"
    else:
        kind = "steady slope"
    return {"slope": round(slope, 1), "intercept": round(my - slope * mx), "steps": steps, "class": kind}


def ratio_2x(n1: float, t1: float, n2: float, t2: float) -> float | None:
    """Two steps' (N, seconds): the time's ratio when N doubles, a step of another size scaled to 2x
    (2 ** (ln(t2/t1) / ln(n2/n1))); None when N or a time doesn't grow from a positive value."""
    if n2 <= n1 or n1 <= 0 or t1 <= 0 or t2 <= 0:
        return None
    return 2 ** (math.log(t2 / t1) / math.log(n2 / n1))


def growth_class(ratio: float | None) -> str:
    """A ratio for 2x N's class: log/flat (the goal), linear (accepted, its slope tracked) or superlinear (a design
    problem: stop before the next N); "-" without a ratio."""
    if ratio is None:
        return "-"
    ratio = round(ratio, 2)
    return "log/flat" if ratio < LOG_MAX else "linear" if ratio <= LINEAR_MAX else "superlinear"


def main(argv: list[str]) -> int:
    p = argparse.ArgumentParser(prog="zerobus_debezium.slopes", description=__doc__.split("\n\n")[0])
    p.add_argument("outs", nargs="+", help="zerobus_debezium.vm outputs (the .out of each run)")
    p.add_argument("--jsonl", help="write a JSON line a phase a run here")
    a = p.parse_args(argv)
    rows = []
    for path in a.outs:
        with open(path) as f:
            rows += phases(f.read(), path.rsplit("/", 1)[-1])
    if a.jsonl:
        with open(a.jsonl, "w") as f:
            f.writelines(json.dumps(r) + "\n" for r in rows)
    for ph in PHASES:
        pts = sorted((r["nsrc"], r["seconds"]) for r in rows if r["phase"] == ph)
        got = fit(pts)
        print(f"{ph:32} " + (f"slope {got['slope']:7.1f} s/source, {got['class']} (steps {got['steps']}), "
                             if got else "one source count: no fit, ") + f"points {pts}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
