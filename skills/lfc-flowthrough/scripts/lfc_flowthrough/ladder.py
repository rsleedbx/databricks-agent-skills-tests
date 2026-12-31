"""ladder: a flowthrough test's tenants grown step by step (lfc-perf-method): the steps, each step's steady rounds
(the warm round apart), each phase's growth ratio and class between two steps, and the fit's prediction for a step
not run yet. No outside reads or writes; harness runs the steps.
"""
from __future__ import annotations

import statistics

from zerobus_debezium import slopes

PHASES = ("land", "silver", "round")   # a round's write-and-land, its silver, the two together


def steps(ladder: dict) -> list:
    """The ladder's values: start, start x factor, ... while under target, then target itself."""
    start, target, factor = ladder["start"], ladder["target"], ladder.get("factor", 2)
    out, n = [], start
    while n < target:
        out.append(n)
        n *= factor
    return out + [target]


def steady(rounds: list) -> dict:
    """A run's measured rounds (harness.rounds_of's, round 2 on) read: the warm round (the first measured) apart, and
    each phase's median seconds over the steady rounds after it (None without one)."""
    warm = next((r for r in rounds if r["round"] == 2), None)
    rest = [r for r in rounds if r["round"] > 2]

    def med(f):
        return round(statistics.median(f(r) for r in rest), 1) if rest else None
    return {"warm": None if warm is None else {"land_s": warm["land_s"], "silver_s": warm["silver_s"],
                                               "round_s": warm["land_s"] + warm["silver_s"]},
            "land_s": med(lambda r: r["land_s"]), "silver_s": med(lambda r: r["silver_s"]),
            "round_s": med(lambda r: r["land_s"] + r["silver_s"]), "steady_rounds": len(rest)}


def growth(n1: int, m1: dict, n2: int, m2: dict) -> list:
    """Two run steps' steady times: per phase the growth ratio for 2x N and its growth class."""
    out = []
    for ph in PHASES:
        t1, t2 = m1.get(f"{ph}_s"), m2.get(f"{ph}_s")
        r = None if t1 is None or t2 is None else slopes.ratio_2x(n1, t1, n2, t2)
        out.append({"phase": ph, "n1": n1, "t1": t1, "n2": n2, "t2": t2,
                    "ratio": None if r is None else round(r, 2), "class": slopes.growth_class(r)})
    return out


def superlinear(rows: list) -> list:
    """The phases growth() classed superlinear."""
    return [g["phase"] for g in rows if g["class"] == "superlinear"]


def predict(done: list, n: int) -> dict | None:
    """Run steps' (N, steady times): each phase's seconds at N from the least-squares fit (slopes.fit); None with fewer
    than two N."""
    out = {}
    for ph in PHASES:
        f = slopes.fit([(x, m[f"{ph}_s"]) for x, m in done if m.get(f"{ph}_s") is not None])
        if f is None:
            return None
        out[f"{ph}_s"] = round(f["intercept"] + f["slope"] * n, 1)
    return out


def growth_text(rows: list) -> str:
    """growth() as a table: phase, the two steps' seconds, the ratio for 2x N, the class."""
    if not rows:
        return ""
    n1, n2 = rows[0]["n1"], rows[0]["n2"]
    head = f"growth {n1} -> {n2} tenants (steady rounds; ratio scaled to 2x N):"
    body = [f"  {'phase':7} {n1:>8} {n2:>8} {'ratio':>6}  class"]
    for g in rows:
        def s(v):
            return "-" if v is None else f"{v:g}s"
        body.append(f"  {g['phase']:7} {s(g['t1']):>8} {s(g['t2']):>8} "
                    f"{'-' if g['ratio'] is None else format(g['ratio'], '.2f'):>6}  {g['class']}")
    return "\n".join([head, *body])
