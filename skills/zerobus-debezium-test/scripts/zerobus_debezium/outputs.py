"""outputs: what a run writes besides its report: the diagram of what it created (lfc-pipeline-diagram). It never
fails the run.

    outputs.diagram(v)       # --diagram (on by default): to stderr and <work>/diagram.md
"""
from __future__ import annotations

import os
import subprocess
import sys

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
