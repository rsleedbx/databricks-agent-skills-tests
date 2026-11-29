"""pipeline_times.py <profile> <pipeline name>: each completed update of a pipeline, in order: its total seconds
(created to completed) and the seconds its flows ran (RUNNING to completed), from the pipeline's event log, as JSON."""
import json
import os
import sys
from datetime import datetime

_HERE = os.path.dirname(os.path.abspath(__file__))
for _sib in ("lfc-rest", "lfc-change-source", "lfc-pipeline-watch"):   # installed, else beside this skill
    _p = os.path.join(_HERE, "..", "..", _sib, "scripts")
    if _p not in sys.path:
        sys.path.append(_p)

from lfc_change_source import pipeline as pl  # noqa: E402
from lfc_rest import Rest  # noqa: E402
from lfc_watch.core import events  # noqa: E402


def times(w, name: str) -> list:
    """w: a WorkspaceClient or an lfc_rest.Rest."""
    api = Rest.of(w)
    ids = pl.find(api, name)
    if not ids:
        return []
    ev = events(api, ids[0], max_events=5250)
    by: dict = {}
    for e in ev:
        u = (e.get("origin") or {}).get("update_id")
        st = ((e.get("details") or {}).get("update_progress") or {}).get("state")
        if u and e.get("event_type") == "update_progress" and st:
            by.setdefault(u, {})[st] = datetime.fromisoformat(e["timestamp"].replace("Z", "+00:00"))
    out = []
    for d in by.values():
        if "COMPLETED" in d:
            start = d.get("CREATED") or d.get("WAITING_FOR_RESOURCES") or d.get("INITIALIZING")
            out.append({"completed": d["COMPLETED"].isoformat()[:19],
                        "total_s": round((d["COMPLETED"] - start).total_seconds()) if start else None,
                        "running_s": round((d["COMPLETED"] - d["RUNNING"]).total_seconds()) if "RUNNING" in d else None})
    return sorted(out, key=lambda x: x["completed"])


if __name__ == "__main__":
    print(json.dumps(times(Rest.connect(sys.argv[1]), sys.argv[2])))
