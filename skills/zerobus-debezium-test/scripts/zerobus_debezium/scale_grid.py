"""scale_grid: python -m zerobus_debezium.vm over every combination of sources x models x nsrcs (the scale-out grid:
engines, models, and how many source databases merge into one silver), at most --parallel at once, and one table of
results.

    python -m zerobus_debezium.scale_grid --profile <p> [--catalog <c>] --vm-ip <vm> \\
        --sources "pg mssql oracle" --models "tpch tpcb" --nsrcs "1 2" --parallel 4 [--port 30040] [<vm.py flags>]

Every flag it doesn't know (--rounds, --sf, --keep, --trace, ...) goes to every run; each engine gets its route's
flags unless given (runs.route: --silver merge, --snap remote_query where it reads through the connection). Each run
has its own log and result file in --results (default ~/.lfc-test/results/matrix-<UTC time>), a port of its own from
--port up (vm.py takes the next free one if it's held), and runs from one copy of the skills folder taken at the
start. A run cleans up after itself (vm.py's cleanup, also on Ctrl-C).
<results>/summary.md: one row per run: source, model, sources, exit (0 every claim passed, 1 one failed, 2 a
prerequisite missing), claims passed and failed, the first failure, minutes. <results>/records.jsonl: each run's
combination and outcome as an lfc-test-results record (no names, no measured numbers): look, then
record.py < records.jsonl. Exit 0 only when every run exited 0.

From a notebook or another caller: scale_grid.main([...]) with the same flags.
"""
from __future__ import annotations

import argparse
import itertools
import json
import os
import sys
import time

from zerobus_debezium import names, runs, settings


def args(argv: list[str]) -> tuple[argparse.Namespace, list[str]]:
    ap = runs.parser("scale_grid", __doc__)
    ap.add_argument("--sources", default="pg", help="engines, full or short names (crdb, yb, pg, mssql, ...)")
    ap.add_argument("--models", default="tpch")
    ap.add_argument("--nsrcs", default="1")
    ap.add_argument("--parallel", type=int, default=2)
    ap.add_argument("--port", type=int, default=runs.PORTS[0])
    ap.add_argument("--results", default=None)
    ap.add_argument("--record-run", default=None, help="the records' run name (default <date>-zerobus-matrix)")
    return ap.parse_known_args(argv)


def record(s: settings.Settings, r: runs.Result, run: str) -> dict:
    """The combination tested and its outcome as an lfc-test-results record (test zerobus), for this public repo's
    results/runs after a look (record.py validates it): no names, no measured numbers."""
    rec = {"date": time.strftime("%Y-%m-%d", time.gmtime()), "run": run, "test": "zerobus",
           "subject": {"engine": s.engine, "version": " ".join(r.version.split())[:60]},
           "outcome": "pass" if r.failed == 0 and r.passed > 0 and r.rc == 0 else "fail",
           "result": f"{r.passed} claims passed, {r.failed} failed",
           "host": "lima-podman" if s.lima else "cloud-vm-podman", "workspace": {"compute": "serverless"},
           "setup": {"tool": "zerobus-debezium-test", "route": "debezium-zerobus",
                     "topology": "n:1" if s.nsrc > 1 else "1:1", "sources": s.nsrc,
                     "workload": {"name": s.model, "sf": str(s.sf)}, "rounds": s.rounds, "bronze": s.bronze,
                     "silver": s.silver, "layers": ["bronze", "silver"] + (["gold"] if r.gold else [])}}
    if rec["outcome"] == "fail":
        rec["error"] = r.first_failure or f"exit {r.rc}"
    return rec


def summary(rows: list[tuple]) -> str:
    out = ["| Source | Model | Sources | Exit | Passed | Failed | First failure | Minutes |",
           "|---|---|---|---|---|---|---|---|"]
    for (src, model, n), r in sorted(rows):
        out.append(f"| {src} | {model} | {n} | {r.rc} | {r.passed} | {r.failed} | {r.first_failure} | {r.minutes} |")
    return "\n".join(out) + "\n"


def main(argv: list[str] | None = None) -> int:
    a, rest = args(list(sys.argv[1:] if argv is None else argv))
    why = runs.need_python()
    if why:
        print(why, file=sys.stderr)
        return 2
    try:
        grid = list(dict.fromkeys((runs.engine(s), m, int(n)) for s, m, n in   # a combination once
                                  itertools.product(a.sources.split(), a.models.split(), a.nsrcs.split())))
    except ValueError as x:
        print(f"scale_grid: {x}", file=sys.stderr)
        return 2
    results = a.results or runs.default_results("matrix")
    if not (a.vm_ip or a.lima):
        print("scale_grid: --vm-ip (a cloud VM) or --lima (a local Lima instance)", file=sys.stderr)
        return 2
    base = [*runs.workspace_argv(a), *runs.host_argv(a), *rest]
    print(f"scale_grid: sources [{a.sources}] x models [{a.models}] x nsrc [{a.nsrcs}], {a.parallel} at a time, "
          f"into {results}")
    rs, port, plan = runs.Runs(results), runs.ports(a.port), {}
    try:
        for e, m, n in grid:
            name = f"{names.SHORT[e]}-{m}-n{n}"
            argv1 = [*base, "--engine", e, "--model", m, "--nsrc", str(n), *runs.route(e, rest)]
            plan[name] = ((names.SHORT[e], m, n), settings.parse(argv1))
            rs.wait(upto=a.parallel - 1)
            p = next(port)
            print(f"start {name} (port {p} or the next free one)")
            rs.start(name, argv1, p)
            time.sleep(30)   # one container start at a time on the VM
        rs.wait()
    finally:
        rs.close()
    rows = [(plan[k][0], r) for k, r in rs.done.items()]
    text = summary(rows)
    with open(os.path.join(results, "summary.md"), "w") as f:
        f.write(text)
    print(text)
    run = a.record_run or f"{time.strftime('%Y-%m-%d', time.gmtime())}-zerobus-matrix"
    with open(os.path.join(results, "records.jsonl"), "w") as f:
        f.writelines(json.dumps(record(plan[k][1], r, run)) + "\n" for k, r in rs.done.items())
    print(f"coverage records: {results}/records.jsonl (look, then: uv run skills/lfc-test-results/scripts/record.py "
          f"< it)")
    return 0 if rs.done and all(r.rc == 0 for r in rs.done.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
