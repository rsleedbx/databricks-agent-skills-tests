"""staging_gc: delete a gateway's change files once they are landed, the job the gateway leaves to its applier (the
gateway never deletes staging files; with no ingestion pipeline running, nothing else does).

A change file `cdc/<producer>/<segment>` is deleted only when both hold:
  - landed whole: the change log has as many rows from it (its `file` column, lfc-change-source land.gateway) as the
    file has lines now; COPY INTO loads a file once by path, so a file still growing must not be deleted;
  - settled: not modified for `grace` seconds (default 120).
Snapshots, schema files and the task are left alone.

    python3 -m lfc_gateway_control.staging_gc --profile <p> --gateway <gateway pipeline id> --warehouse <id> \
        --log '`catalog`.`schema`.`cdc_log`' --name <the gateway's name in the log> [--apply]
"""
from __future__ import annotations

import argparse
import time

from lfc_rest import Rest

from .gateway_task import staging_root


def change_files(w, root: str) -> list:
    """Every file under the gateway's cdc/ folder."""
    api = Rest.of(w)

    def walk(p):
        for e in api.ls(p):
            yield from (walk(e["path"].rstrip("/")) if e.get("is_directory") else [e])
    return sorted(walk(f"{root}/cdc"), key=lambda e: e["path"])


def landed_rows(w, warehouse: str, log: str, name: str) -> dict:
    """{file path: rows landed from it} for one gateway's rows in the change log."""
    from lfc_change_source.engine import Warehouse
    rows = Warehouse(warehouse, Rest.of(w)).sql(f"SELECT file, count(*) AS n FROM {log} WHERE gateway = :g GROUP BY file",
                                               {"g": name}).collect()
    return {r[0].replace("dbfs:", "", 1): int(r[1]) for r in rows}


def plan(w, files: list, landed: dict, grace: int = 120, now: float | None = None) -> list:
    """[(file, lines, landed, delete?, why)] for each change file."""
    now = now or time.time()
    out = []
    api = Rest.of(w)
    for e in files:
        lines = sum(1 for line in api.download(e["path"]).splitlines() if line.strip())
        n = landed.get(e["path"], 0)
        age = now - (e.get("last_modified") or 0) / 1000
        why = ("not landed" if n == 0 else f"landed {n} of {lines} lines" if n != lines
               else f"changed {age:.0f}s ago" if age < grace else "landed whole")
        out.append((e["path"], lines, n, why == "landed whole", why))
    return out


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description="Delete a gateway's change files that the change log holds whole")
    ap.add_argument("--profile", help="the workspace's CLI profile (leave out inside a workspace)")
    ap.add_argument("--gateway", required=True, help="the gateway pipeline's id")
    ap.add_argument("--warehouse", required=True)
    ap.add_argument("--log", required=True, help="the change log table, quoted")
    ap.add_argument("--name", required=True, help="the gateway's name in the log's gateway column")
    ap.add_argument("--grace", type=int, default=120, help="seconds a file must be unchanged (default 120)")
    ap.add_argument("--apply", action="store_true", help="delete (default: print the plan only)")
    a = ap.parse_args(argv)
    w = Rest.connect(a.profile)
    root = staging_root(w, a.gateway)
    rows = plan(w, change_files(w, root), landed_rows(w, a.warehouse, a.log, a.name), a.grace)
    for path, lines, n, delete, why in rows:
        if delete and a.apply:
            w.rm(path)
        print(f"{'deleted' if delete and a.apply else 'delete' if delete else 'keep':8} {why:28} {path.split('/cdc/')[1]}")
    print(f"{sum(r[3] for r in rows)} of {len(rows)} change files {'deleted' if a.apply else 'to delete (dry run)'}")


if __name__ == "__main__":
    main()
