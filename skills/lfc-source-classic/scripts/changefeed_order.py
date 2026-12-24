"""changefeed_order: how a CockroachDB changefeed's files landed in a folder (its cloud storage sink:
nodelocal://self/<folder>, a Volume's on a classic cluster), read in landing order (file mtime, then name): which
node wrote each file, how far below the newest event already landed each event's `updated` time is (what a reader by
position must look back: CdcLog.late), whether an event at or below a RESOLVED mark lands after that mark (what a
reader up to the newest resolved position relies on), and whether a key's events land out of their order.
Standard library only, so it runs where the files are:

    python3 changefeed_order.py <folder> [--tables t1,t2]        # one JSON object
    python -m lfc_classic py cockroachdb --profile P changefeed_order.py /Volumes/c/s/io/cockroachdb/tpcc
"""
from __future__ import annotations

import argparse
import json
import os
import sys


def wall(hlc: str) -> int:
    """A changefeed's HLC text (<wall ns>.<logical>) as its wall time, ns."""
    return int(str(hlc).split(".", 1)[0])


def resolved_name(name: str) -> int:
    """A .RESOLVED file's name (YYYYMMDDHHMMSS + 9 digits of ns + logical) as its wall time, ns since the epoch."""
    import calendar
    import time
    s = name.split(".", 1)[0]
    secs = calendar.timegm(time.strptime(s[:14], "%Y%m%d%H%M%S"))
    return secs * 10**9 + int(s[14:23])


def node_of(name: str) -> str:
    """The node a data file's name says wrote it: <time>-<session>-<node>-<sink>-<file>-<topic>-<schema>.ndjson."""
    parts = name.split("-")
    return parts[2] if len(parts) > 3 else "?"


def files(folder: str) -> list:
    """[(mtime ns, relative path, bytes)] under folder, in landing order."""
    out = []
    for root, _, names in os.walk(folder):
        for n in names:
            p = os.path.join(root, n)
            st = os.stat(p)
            out.append((st.st_mtime_ns, os.path.relpath(p, folder), st.st_size))
    return sorted(out)


def pct(xs: list, q: float):
    return xs[min(len(xs) - 1, int(q * len(xs)))] if xs else None


def report(folder: str, tables: set | None = None) -> dict:
    landed = files(folder)
    newest = 0                       # the newest event's wall time in files landed so far
    late: list = []                  # ns below newest, of each event that landed after a newer one
    per_node: dict = {}
    events = data = resolved = 0
    marks: list = []                 # resolved wall times landed so far
    after_mark = 0                   # events at or below a mark already landed
    last_by_key: dict = {}
    key_back = 0
    for _, rel, _size in landed:
        name = os.path.basename(rel)
        if name.endswith(".RESOLVED"):
            resolved += 1
            marks.append(resolved_name(name))
            continue
        if not name.endswith(".ndjson"):
            continue
        topic = name.split("-")[5] if len(name.split("-")) > 6 else ""
        if tables and topic and topic not in tables:
            continue
        data += 1
        per_node[node_of(name)] = per_node.get(node_of(name), 0) + 1
        top_mark = max(marks) if marks else None
        file_max = 0
        with open(os.path.join(folder, rel)) as f:
            for line in f:
                if not line.strip():
                    continue
                e = json.loads(line)
                if "updated" not in e:
                    continue
                w = wall(e["updated"])
                events += 1
                if w < newest:
                    late.append(newest - w)
                if top_mark is not None and w <= top_mark:
                    after_mark += 1
                k = (topic, json.dumps(e.get("key")))
                if k in last_by_key and w < last_by_key[k]:
                    key_back += 1
                last_by_key[k] = max(w, last_by_key.get(k, 0))
                file_max = max(file_max, w)
        newest = max(newest, file_max)   # a file's events land together: lateness is against earlier files only
    late.sort()
    s = lambda ns: None if ns is None else round(ns / 1e9, 3)
    return {"folder": folder, "files": data, "resolved_files": resolved, "events": events, "files_by_node": per_node,
            "late_events": len(late), "late_share": round(len(late) / events, 6) if events else None,
            "late_s_p50": s(pct(late, 0.5)), "late_s_p99": s(pct(late, 0.99)), "late_s_max": s(late[-1] if late else None),
            "events_at_or_below_a_landed_mark": after_mark, "key_events_landed_out_of_order": key_back}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("folder")
    ap.add_argument("--tables", default="", help="only these tables' files (their topic in the file name)")
    a = ap.parse_args(argv)
    print(json.dumps(report(a.folder, {t for t in a.tables.split(",") if t} or None)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
