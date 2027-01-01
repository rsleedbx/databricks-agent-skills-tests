"""run_cleanup: a run's end: parking a kept run, removing what the run made (cleanup), and the names a run left
under its epoch for --cleanup (leftovers)."""

from __future__ import annotations

import os
import shlex
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..")
SKILLS = os.path.join(SCRIPTS, "..", "..")
for dep in ("lfc-rest", "lfc-change-source", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))   # a checkout: the sibling skills' packages

from lfc_change_source import pipeline, tracing  # noqa: E402
from lfc_log_silver import dashboard  # noqa: E402
from lfc_rest import uc  # noqa: E402
from lfc_rest.dashboard import trash as trash_dashboard  # noqa: E402
from zerobus_debezium import (
    destination,
    engines,
    harness_run,
    silver_pipeline,
    snaps,
    snapshot_export,
    source,
    source_master,
)  # noqa: E402

def park(v: harness_run.Vm) -> list[str]:
    """--keep: what's left stays, idle on the VM: the producers stopped (podman start resumes them from their offsets)
    and, on SQL Server, each database's capture job stopped (on pollinginterval 0 it scans without end, so a kept run
    holds the disk and CPU the next run on the VM needs). What was parked, said; a step that fails is said, the rest
    goes on."""
    said = []
    if v.producers:
        prod = " ".join(v.producers)
        try:
            v.go(f"{v.P} stop --ignore {prod} >/dev/null")
            said.append(f"producers stopped ({v.P} start {prod} resumes them)")
        except (RuntimeError, OSError) as x:
            said.append(f"producers not stopped: {str(x)[:160]}")
    dbs = list(dict.fromkeys(db.database for db in v.dbs)) if v.s.engine == "sqlserver" else []
    asked = ""
    if dbs:   # every database's stop and one wait for them all, from master (three-part names), then each read back:
        try:  # a batch that fails still leaves each database's own state to read
            v.r.sql(engines.mssql_capture_stop(dbs), "master")
        except (RuntimeError, OSError) as x:
            asked = f" (the stop batch: {str(x)[:120]})"
    for d in dbs:
        row, why = None, "no capture job read back"
        try:   # stopped only when Agent says so: the read-back's running column
            row = source._job_row(v.r.sql(engines.mssql_capture_job(d), d))
        except (RuntimeError, OSError) as x:
            why = str(x)[:160]
        if row and row[4] == "0":
            said.append(f"{d}: capture job stopped (EXEC sys.sp_cdc_start_job @job_type = N'capture', or a restart "
                        "of the source container, starts it)")
        else:
            said.append(f"{d}: capture job not stopped: " + (f"it reads back {','.join(row)}" if row else why) + asked)
    return said


@tracing.traced()
def cleanup(v: harness_run.Vm) -> None:
    on_vm = harness_run.sources_of(v).on_vm
    if not on_vm:   # nothing on the VM: the Databricks side only
        v.producers = []
    if v.s.silver_continuous:   # a continuous pipeline runs on until stopped: kept, not running
        silver_pipeline.stop_all(v)
    if v.s.keep:
        v.log(f"--keep: left {v.s.catalog}.{v.n.schema}, the principal, the VM containers and {v.rd}, to inspect:")
        for x in v.links:
            v.log(x)
        for x in park(v) if on_vm else []:
            v.log(f"--keep: {x}")
        return
    n, P, rd = v.n, v.P, shlex.quote(v.rd)
    left = "?" if on_vm else "-"
    try:
        if not on_vm:   # nothing was made there
            raise OSError("none (--synth)")
        v.go(f"{P} rm -f --ignore {' '.join(v.producers + getattr(v, 'apps', []))} {n.source} {n.secondary} {n.client} >/dev/null 2>&1; "
             f"{P} network rm {n.network} >/dev/null 2>&1; rm -rf -- {rd} 2>/dev/null || sudo -n rm -rf -- {rd}; "
             + source_master.remove_run(source_master.paths("", n.source)) + "; "   # its clones (masters stay)
             "true")   # a producer's data/ is its container user's: sudo where azureuser can't
        mine = "|".join([n.source, n.secondary, n.client, *v.producers, *getattr(v, "apps", [])])   # the client: Db2's and Informix's sq.py
        left = v.go(f"{P} ps -a --format '{{{{.Names}}}}' | grep -c -E '^({mine})$' "
                    f"|| true").strip()
    except (RuntimeError, OSError) as x:
        v.log(f"cleanup on the VM: {x}")
    for what, fn in (("pipelines", lambda: v.s.silver in ("pipeline", "composite") and silver_pipeline.cleanup(v)),
                     ("principal", lambda: v.sp_id and destination.delete_principal(v.api, v.sp_id)),
                     ("query-based pipelines", lambda: [pipeline.delete(v.api, p) for p in v.qbc]),
                     ("snapshot files", lambda: v.exported and snapshot_export.store_files(v)),
                     ("connection", lambda: v.conn and uc.delete_connection(v.api, v.conn)),
                     ("jdbc connection", lambda: v.s.snap == "jdbc" and uc.delete_connection(
                         v.api, snaps.apart(n.connection, "jdbc", "-"))),
                     *((f"dashboard {u}", lambda u=u: trash_dashboard(v.api, u)) for u in getattr(v, "dashboards", {}).values()),
                     *((f"schema {x}", lambda x=x: uc.delete_schema(v.api, f"{v.s.catalog}.{x}")) for x in
                       [n.schema, *v.snap_schemas, *harness_run.silver_schemas(v)])):   # each its own: one missing, the rest go
        try:
            fn()
        except Exception as x:  # noqa: BLE001 -- the rest are still removed
            v.log(f"cleanup {what}: {str(x)[:200]}")
    v.log(f"cleanup: containers left {left}; principal deleted; connection and schema(s) dropped")


def leftovers(v: harness_run.Vm) -> None:
    """A run's names by its epoch (--cleanup), for cleanup: its producers on the VM, its principal, its connection,
    its query-based snapshot pipelines, its schemas and their dashboards, and --snap object_store's files (cleanup drops what isn't there quietly)."""
    n = v.n
    got = "" if not harness_run.sources_of(v).on_vm else v.go(f"{v.P} ps -a --format '{{{{.Names}}}}' | grep -E "
                                    f"'^{n.prefix}-debezium[0-9]*-{n.epoch}(-s[0-9]+)?$' || true")
    v.producers = got.split()
    v.sp_id = destination.find_principal(v.api, n.principal)
    v.conn = n.connection
    v.snap_schemas = [n.snapshot_schema(i) for i in range(1, v.s.nsrc + 1)] + \
        ([n.shared_snapshot_schema()] if v.s.shared_snapshot else [])   # --cleanup takes the run's own flags
    v.exported = bool(harness_run.object_store(v))   # it may have (--cleanup takes the run's own --snap flags)
    v.qbc = [p for i in range(1, v.s.nsrc + 1) for p in pipeline.find(v.api, n.snapshot_pipeline(i))] \
        if v.s.snap == "qbc" else []
    try:   # --dashboard's on its silver schemas, with the flag given again or not
        mine = {*harness_run.silver_schemas(v), n.schema}   # an n:1 run's one is on its own schema
        v.dashboards = {s: d for s, d in dashboard.deployed(v.api, v.s.catalog, v.me).items() if s in mine}
    except Exception as x:  # noqa: BLE001 -- the rest is still cleaned up
        print(f"cleanup: the run's dashboards weren't looked up: {str(x)[:200]}", file=sys.stderr)
