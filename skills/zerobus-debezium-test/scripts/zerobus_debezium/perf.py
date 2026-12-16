"""perf: a run's performance record (its configuration and numbers) written outside this repo: piped to
<perf dir>/../record.sh, your own perf store's recorder, when --perf-dir or LFC_PERF_DIR names a runs folder with
record.sh one level up. Never fails the run. Standard library only.

    perf.write({"run_id": ..., "date": "2026-12-16", "scenario": "relay-copy", "config": {...}, "metrics": {...}})
"""
from __future__ import annotations

import json
import os
import subprocess
import sys


def folder(given: str | None = None) -> str | None:
    """The perf/runs folder: given (--perf-dir), else LFC_PERF_DIR; only with record.sh one level up."""
    d = given or os.environ.get("LFC_PERF_DIR")
    return d if d and os.access(os.path.join(d, "..", "record.sh"), os.X_OK) else None


def write(rec: dict, given: str | None = None, run=subprocess.run) -> bool:
    """rec piped to record.sh in the perf folder (folder()); False when there is none or it refused (said)."""
    d = folder(given)
    if not d:
        return False
    try:
        p = run([os.path.join(d, "..", "record.sh")], input=json.dumps(rec) + "\n", text=True, capture_output=True,
                env={**os.environ, "LFC_PERF_DIR": d}, timeout=120)
        if p.returncode:
            raise RuntimeError((p.stderr or p.stdout).strip()[-300:])
        return True
    except Exception as x:  # noqa: BLE001 -- never fails the run
        print(f"performance record not written: {x}", file=sys.stderr)
        return False
