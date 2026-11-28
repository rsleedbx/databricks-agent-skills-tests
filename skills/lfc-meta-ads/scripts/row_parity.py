#!/usr/bin/env python3
"""row_parity.py --profile <name> --fivetran <cat.schema> --lfc <cat.schema> --from YYYY-MM-DD --to YYYY-MM-DD
               [--report <ft_table>[:<date_col>]=<lfc_table>[:<date_col>]]... [--object <ft_table>=<lfc_table>]...
               [--metrics spend,impressions] [--target <pct>] [--warehouse <id>]
Rows and metrics per day on the Lakeflow Connect landing and an existing Fivetran landing, mapped table to table,
from SQL on both.
  --report  a report table pair, compared per day over [--from, --to]: rows, and the sum of each --metrics column
            (default spend,impressions) on both sides, then LFC as a percentage of Fivetran. Date columns default
            to date (Fivetran) and date_start (LFC). Pair a Fivetran custom report with the LFC custom_report or
            prebuilt report built with the same level, breakdowns, action breakdowns and attribution windows;
            otherwise the numbers differ by design.
  --object  an object table pair (ad_history=ads, campaign_history=campaigns, ...): distinct ids on both sides.
            Fivetran keeps one row per version, LFC one per object (SCD type 1) or per version (SCD type 2), so
            distinct id is the comparable count.
With --target <pct>, a pair is OK when every percentage is within <pct> and 100 + (100 - <pct>), and the script exits 1
when one isn't. Rows for recent days can still move inside the lookback (7 days by default) on both landings: count
closed days.
"""
from __future__ import annotations

import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from lfc_meta_ads import (
    Fail,
    Sql,
    SqlError,
    connect,
    ident,
    jq_round,
    jqnum,
    number,
    parser,
    run_main,
)


def pct(a: str, b: str) -> str:
    """b as a percentage of a, to one decimal ("100" when both are zero, "-" when only a is)."""
    fa, fb = number(a), number(b)
    if fa == 0:
        return "100" if fb == 0 else "-"
    return jqnum(jq_round(fb / fa * 1000) / 10)


def within(p: str, low: float, high: float) -> bool:
    return p != "-" and low <= float(p) <= high


def _report_pair(pr, ftq, lfq, frm, to, metrics):
    """One --report pair (ft_table[:date]=lfc_table[:date]): its tables, date columns and the day-by-day statement."""
    left, right = pr.split("=", 1) if "=" in pr else (pr, pr)
    ft_t, _, ft_d = left.partition(":")
    lf_t, _, lf_d = right.partition(":")
    ft_d, lf_d = ft_d or "date", lf_d or "date_start"
    sums, pick = "", ""
    for i, m in enumerate(metrics):
        sums += f", sum(CAST({ident(m)} AS DOUBLE)) AS m{i}"
        pick += f", coalesce(f.m{i}, 0), coalesce(l.m{i}, 0)"
    q = (f"WITH f AS (SELECT CAST({ident(ft_d)} AS DATE) AS d, count(*) AS n{sums} FROM {ftq}.{ident(ft_t)}\n"
         f"            WHERE CAST({ident(ft_d)} AS DATE) BETWEEN DATE'{frm}' AND DATE'{to}' GROUP BY 1),\n"
         f"     l AS (SELECT CAST({ident(lf_d)} AS DATE) AS d, count(*) AS n{sums} FROM {lfq}.{ident(lf_t)}\n"
         f"            WHERE CAST({ident(lf_d)} AS DATE) BETWEEN DATE'{frm}' AND DATE'{to}' GROUP BY 1)\n"
         f"SELECT coalesce(f.d, l.d), coalesce(f.n, 0), coalesce(l.n, 0){pick}\n"
         f"FROM f FULL OUTER JOIN l ON f.d = l.d ORDER BY 1")
    return ft_t, ft_d, lf_t, lf_d, q


def _main(argv, api):
    p = parser(__doc__, "row_parity.py")
    p.add_argument("--fivetran", default="")
    p.add_argument("--lfc", default="")
    p.add_argument("--from", dest="frm", default="")
    p.add_argument("--to", default="")
    p.add_argument("--report", action="append", default=[], dest="reports")
    p.add_argument("--object", action="append", default=[], dest="objects")
    p.add_argument("--metrics", default="spend,impressions")
    p.add_argument("--target", default="")
    p.add_argument("--warehouse", default="")
    a = p.parse_args(argv)
    usage = __doc__
    if not (re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", a.frm) and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", a.to)):
        raise Fail("--from and --to are YYYY-MM-DD", 2, usage)
    if not (re.fullmatch(r"[a-z0-9_,]+", a.metrics) and (not a.target or re.fullmatch(r"[0-9]+(\.[0-9]+)?", a.target))):
        raise Fail("", 2, usage)
    if not a.reports and not a.objects:
        raise Fail("nothing to compare: give --report or --object", 2)
    api = api or connect(a.profile)
    ftq, lfq = ident(a.fivetran), ident(a.lfc)
    low = number(a.target) if a.target else 0.0
    high = 200 - number(a.target) if a.target else 1e18
    metrics = a.metrics.split(",")
    sql = Sql(api, a.warehouse)
    bad = 0

    for pr in a.reports:
        ft_t, ft_d, lf_t, lf_d, q = _report_pair(pr, ftq, lfq, a.frm, a.to, metrics)
        print(f"report {ft_t} ({ft_d}) -> {lf_t} ({lf_d}), {a.frm} to {a.to}: day, rows ft/lfc %, then "
              f"{a.metrics.replace(',', ', ')} ft/lfc %")
        try:
            out = sql.rows(q)
        except SqlError as e:
            print(e, file=sys.stderr)
            bad = 1
            continue
        if not out:
            print("  no rows on either side in that range")
            continue
        pair_ok = True
        for c in out:
            row_pct = pct(c[1], c[2])
            line = f"  {c[0]}  rows {c[1]}/{c[2]} {row_pct}%"
            pair_ok = pair_ok and within(row_pct, low, high)
            for i in range(3, len(c), 2):
                mp = pct(c[i], c[i + 1])
                line += f"  {c[i]}/{c[i + 1]} {mp}%"
                pair_ok = pair_ok and within(mp, low, high)
            print(line)
        if a.target:
            if pair_ok:
                print(f"  OK (all within {a.target}-{jqnum(high)} %)")
            else:
                print("  UNDER TARGET")
                bad = 1

    for pr in a.objects:
        ft_t, _, lf_t = pr.partition("=")
        try:
            out = sql.rows(f"SELECT (SELECT count(DISTINCT id) FROM {ftq}.{ident(ft_t)}), "
                           f"(SELECT count(DISTINCT id) FROM {lfq}.{ident(lf_t)})")
        except SqlError as e:
            print(e, file=sys.stderr)
            bad = 1
            continue
        x, y = out[0][0], out[0][1]
        p_ = pct(x, y)
        s = ""
        if a.target:
            s = "OK" if within(p_, low, high) else "UNDER TARGET"
            bad = bad or int(s != "OK")
        print(f"object {ft_t} -> {lf_t}: distinct ids {x}/{y} {p_}%  {s}")
    return bad


def main(argv=None, api=None) -> int:
    return run_main(__doc__, _main, argv, api)


if __name__ == "__main__":
    sys.exit(main())
