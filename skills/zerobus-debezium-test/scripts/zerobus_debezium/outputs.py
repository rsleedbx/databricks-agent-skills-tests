"""outputs: what a run writes besides its report: the diagram of what it created (lfc-pipeline-diagram), and, with a
perf folder, its configuration and numbers as a performance record. Neither ever fails the run.

    outputs.diagram(v)       # --diagram (on by default): to stderr and <work>/diagram.md
    outputs.perf_record(v)   # --perf-dir or LFC_PERF_DIR: a perf/runs folder with record.sh one level up
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..")
DIAGRAM = os.path.join(SCRIPTS, "..", "..", "lfc-pipeline-diagram", "scripts", "pipeline-diagram.py")
# pipeline-diagram.py's --engine
ENGINE = {"cockroachdb": "cockroachdb", "yugabytedb": "yugabytedb", "postgres": "postgresql", "mysql": "mysql",
          "sqlserver": "sqlserver", "oracle": "oracle", "db2": "db2", "informix": "informix"}


def producer(s) -> str:
    return "Kafka Connect (Zerobus sink)" if s.sink == "kafka" else "Debezium Server (Zerobus sink)"


def diagram_args(v) -> list[str]:
    """pipeline-diagram.py's arguments for what the run created: the model, the source and its capture, the producer,
    Zerobus and bronze."""
    s = v.s
    return [sys.executable, "-I", DIAGRAM, "--ingest", "zerobus", "--engine", ENGINE[s.engine],
            "--bronze", f"{s.catalog}.{v.n.schema}.cdc_log", "--producer", producer(s),
            "--source-host", "Lima VM + Podman" if s.lima else "VM + Podman", "--model", s.app or s.model,
            "--model-tables", str(len(v.model_tables)), "--workspace-host", v.api.host]


def diagram(v, run=subprocess.run) -> None:
    """The run's components drawn, to stderr and <work>/diagram.md (--no-diagram skips it)."""
    if not v.s.diagram:
        return
    a = diagram_args(v)
    try:
        p = run([*a, "--format", "text"], capture_output=True, text=True, timeout=120)
        print("Components created:\n" + (p.stdout if p.returncode == 0 else "(diagram skipped)\n"), file=sys.stderr,
              end="")
        run([*a, "-o", v.file("diagram.md")], capture_output=True, text=True, timeout=120)
    except (OSError, subprocess.SubprocessError) as x:
        print(f"diagram skipped: {x}", file=sys.stderr)


def counted(results: list[str], what: str) -> int:
    return sum(1 for r in results if f"| {what} |" in r)


def claims(results: list[str]) -> str:
    """name=RESULT for each claim (the observations left out): the record's notes."""
    out = []
    for r in results:
        m = re.match(r"^\| `([^`]*)` \| ([A-Z]+) \|", r)
        if m and m[2] != "OBSERVED":
            out.append(f"{m[1]}={m[2]}")
    return " ".join(out)


def harness() -> str:
    def git(*a):
        return subprocess.run(["git", "-C", HERE, *a], capture_output=True, text=True).stdout.strip()
    dirty = " (uncommitted changes)" if git("status", "--porcelain", "--", ".") else ""
    return f"zerobus_debezium.vm @ {git('rev-parse', '--short', 'HEAD')}{dirty}"


def record(v, cloud: str = "", region: str = "", today: str | None = None) -> dict:
    """The run as a performance record (the shell route's format): its configuration and its numbers, the claims as notes."""
    from zerobus_debezium import names
    s, r = v.s, v.results
    today = today or time.strftime("%Y-%m-%d", time.gmtime())
    scen = {"0": "zerobus-silver-scale", "app": f"zerobus-app-{s.app}"}.get(s.rounds, "zerobus-silver-rounds")
    metrics = {"tables": len(v.tables), "first_update_s": getattr(v, "u1_s", None),
               "second_update_s": getattr(v, "u2_s", None), "snapshot_s": getattr(v, "snap_s", None),
               "upload_s": getattr(v, "up_s", None), "run_s": int(time.time() - v.t0),
               "claims_passed": counted(r, "PASS"), "claims_failed": counted(r, "FAIL"),
               "producers_streaming": sum(1 for x in r if x.startswith("| `producer-streaming-") and "| PASS |" in x)}
    return {"run_id": f"{today}-zb-{names.SHORT[s.engine]}-{s.app or s.model}-{v.n.epoch}", "date": today,
            "scenario": scen,
            "config": {"source": s.engine, "source_version": getattr(v, "version", ""),
                       "host": "lima-podman" if s.lima else "vm-podman", "workspace": s.profile or "", "cloud": cloud,
                       "region": region, "compute": "serverless", "producer": producer(s), "bronze": s.bronze,
                       "silver": s.silver, "model": s.app or s.model, "sf": str(s.sf), "empty": str(int(s.empty)),
                       "fks": s.fks, "rounds": s.rounds, "pipelines": str(s.pipes), "split_schemas": str(int(s.split)),
                       "sources": str(s.nsrc), "producers_per_source": str(s.dbz_shards), "harness": harness()},
            "metrics": {k: x for k, x in metrics.items() if x is not None}, "notes": claims(r)}


def perf_dir(s) -> str | None:
    """The perf/runs folder: --perf-dir, else LFC_PERF_DIR; only with record.sh one level up."""
    d = s.perf_dir or os.environ.get("LFC_PERF_DIR")
    return d if d and os.access(os.path.join(d, "..", "record.sh"), os.X_OK) else None


def perf_record(v, run=subprocess.run) -> None:
    """The run's record piped to <perf dir>/../record.sh, as lfc-schema-change-test's lib.sh does."""
    d = perf_dir(v.s)
    if not d:
        return
    try:
        from lfc_rest import uc
        ms = uc.metastore_summary(v.api)
        rec = record(v, ms.get("cloud", ""), ms.get("region", ""))
        p = run([os.path.join(d, "..", "record.sh")], input=json.dumps(rec) + "\n", text=True, capture_output=True,
                env={**os.environ, "LFC_PERF_DIR": d}, timeout=120)
        if p.returncode:
            raise RuntimeError((p.stderr or p.stdout).strip()[-300:])
        v.log(f"performance record {rec['run_id']} written")
    except Exception as x:  # noqa: BLE001 -- never fails the run
        print(f"performance record not written: {x}", file=sys.stderr)
