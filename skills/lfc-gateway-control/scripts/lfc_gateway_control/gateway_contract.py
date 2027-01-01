"""gateway_contract: what an applier of our own can make a separate Lakeflow Connect gateway do, as claims: each one a
tested or refuted observation, with how it was run. The check and try commands re-run them on a live gateway.

Each claim gives the behavior, how it was tested, when and where it was last verified, and its status: tested (run on
a live gateway) or refuted (tested, and it doesn't hold).

    python3 -m lfc_gateway_control.gateway_contract check --profile <p> --gateway <id>
    python3 -m lfc_gateway_control.gateway_contract try skip-qbc --profile <p> --gateway <id> --applier <id> --table c.s.t
    python3 -m lfc_gateway_control.gateway_contract try skip-replicant --profile <p> --gateway <id> --applier <id> --table c.s.t
    python3 -m lfc_gateway_control.gateway_contract try rewind --profile <p> --gateway <id> --table s.t (--change-version N | --lsn 0x..)
    python3 -m lfc_gateway_control.gateway_contract render [--out <file.md>]

check: read-only checks on the gateway (its snapshot mode, the newest state backups and their .md5, the tokens, the task
layout). try: one write route on a stopped gateway, then a start, a wait for the reinit and a pass or fail with evidence;
the gateway is stopped again at the end (--keep-running leaves it). render: writes the claims as markdown (default: the
skill's references/gateway-contract.md). Every check or try writes its result as JSON (--out, default
~/.cache/lfc/gateway-contract/<command>-<ms>.json).
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import tempfile
import time
import uuid
from pathlib import Path

from lfc_change_source import pipeline
from lfc_rest import Rest
from lfc_watch import core as watch

from . import gateway_state as gs
from . import gateway_task as task_io

QBC_KEY = "pipelines.gateway.snapshot.useQBCSparkSnapshot"
VERIFIED = {"date": "2026-12-25", "workspace": "an Azure workspace"}
REPO_ROOT = Path(__file__).resolve().parents[4]
DEFAULT_REF = REPO_ROOT / "skills/lfc-gateway-control/references/gateway-contract.md"

CLAIMS: list[dict] = [
    {"id": "q1-reinit-by-timestamp", "status": "tested",
     "behavior": "The gateway sets a table up (reinit) when the task's snapshot_timestamp for it is new or newer than "
                 "the one its manager holds. In route d, CT went on with no gap in change versions (tested).",
     "how": "Write the task with a new snapshot_timestamp (gateway_task.add_table or resnapshot); the event is "
            "'Reinitializing. Tables added: a, removed: r, refreshed: f.'"},
    {"id": "readd-after-capture-switch", "status": "tested",
     "behavior": "A table moved to a gateway with the other capture method (CT to CDC) and given a new snapshot_timestamp "
                 "is snapshotted again; rows written just before the switch land in that snapshot, not in the cdc log, "
                 "so no write is lost. A count of cdc-log rows alone comes up short.",
     "how": "Tested 2026-12-25 on several hundred switched tables: for busy tables the cdc log held only part of the "
            "rows written just before the switch, the new snapshot all of them."},
    {"id": "q1-fake-cdc-job-filter", "status": "refuted",
     "behavior": "Putting the table at the task's timestamp in the manager backup (its filter entry, not a snapshot job) "
                 "does not give CDC without a snapshot: there is no reinit, and the table is never captured.",
     "how": "Tested 2026-12-25 (dtix): no schema file, no snapshot, no change staged, no event named it."},
    {"id": "q2-backup-restore", "status": "tested",
     "behavior": "A start restores each replicant's newest state backup whose .md5 (base64 of the MD5) matches; an "
                 "uploaded backup named with a time after the gateway's own last one is the one restored.",
     "how": "Gateway stopped: gateway_state.newest_backup, edit a local copy, gateway_state.put_backup."},
    {"id": "q2-set-cursor", "status": "tested",
     "behavior": "A table's start position is its cursor in the CDC replicant's state backup: change tracking's "
                 "changeVersion, CDC's lsn (base64 of 10 bytes); a start re-stages from there (CT and CDC).",
     "how": "try rewind: gateway_state.set_cursor on cdc_recovery_metadata.cursor and the extractor's cursor and "
            "committed_cursor, then put_backup, then start. Tested 2026-12-25: CT and CDC changes after the cursor re-staged."},
    {"id": "q3-snapshot-mode-per-gateway", "status": "tested",
     "behavior": "The snapshot mode is per gateway, not per table: integrated CDC is always QBC (Spark); a separate "
                 "gateway follows pipelines.gateway.snapshot.useQBCSparkSnapshot, and its pipeline configuration "
                 "overrides the rollout.",
     "how": "Set the key in the gateway's configuration (gateway_task.put_spec; a continuous gateway starts an update "
            "on the edit). Tested both ways."},
    {"id": "q3-mode-switch-resnapshots", "status": "tested",
     "behavior": "The first start of a gateway switched from QBC to replicant snapshots snapshots every table again.",
     "how": "Tested 2026-12-25: one SNAPSHOT job for every table, the live ones re-snapshotted."},
    {"id": "route-a-qbc-token", "status": "tested",
     "behavior": "QBC gateway: a FINISHED snapshot token at the task's snapshot_timestamp, with the gateway's desired "
                 "time for the table (metadata/table_schemas/all_tables.json) set to the same time when the table is "
                 "listed there, makes the gateway skip the table's snapshot; the reinit sets it up and CDC goes on from "
                 "there.",
     "how": "try skip-qbc (gateway_state.skip_snapshot writes both), gateway stopped, the task asks the table at T, "
            "start. Tested 2026-12-25: dtix (CDC, not yet desired: its changes staged), intpk (CT, desired at an "
            "older time); both no snapshot folder at T, cdc flow RUNNING. With the token alone on a desired table "
            "(intpk, first try), the gateway took a no-op snapshot at the older time at start and wrote "
            "the token back at that time."},
    {"id": "route-a-running-gateway", "status": "refuted",
     "behavior": "A token written while the gateway runs is not read: the gateway snapshots the table at T and "
                 "rewrites the token over ours.",
     "how": "Tested 2026-12-25 (dtix, QBC, running): token and task at T, then a snapshot folder at T, the token "
            "rewritten (schemaVersion 1). Stop the gateway before route a."},
    {"id": "uoid-predictable", "status": "tested",
     "behavior": "A SQL Server table's uoid is T_<Base62 of the database name>_<schema_id>_<object_id>, known from "
                 "sys.tables before the gateway sees the table.",
     "how": "gateway_state.predict_uoid(database, schema_id, object_id); read schema_id and object_id read-only, e.g. "
            "remote_query on the connection. Matched every table a gateway had assigned."},
    {"id": "route-a-new-table", "status": "tested",
     "behavior": "Route a works for a table added to the task (Tables added: 1) with the token written before the "
                 "gateway lists it; a table taken out of the task keeps its token and its general schema entry and "
                 "leaves the gateway's desired-snapshot list.",
     "how": "Tested 2026-12-25 on dtix taken out of the task, then try skip-qbc --uoid (gateway_state.predict_uoid): no snapshot "
            "at T, cdc flow RUNNING. Not run on a table the gateway never saw: the demo schema has no other table."},
    {"id": "route-b-replicant-job", "status": "tested",
     "behavior": "Replicant gateway: a COMPLETED SNAPSHOT job with the table at the task's snapshot_timestamp in the "
                 "manager backup leaves it out of the snapshot set; the reinit refreshes it and CDC goes on from "
                 "there. The job row names the table (no uoid). No token is written: a later switch to QBC snapshots "
                 "the table at that time.",
     "how": "try skip-replicant: QBC off, gateway stopped, insert the job row into the newest manager backup, "
            "put_backup, the task asks the table at T, start. Tested 2026-12-25 on intpk (CT: its changes staged) "
            "and, through try, cdcpk (CDC): no snapshot folder at T, no snapshot flow, cdc flow RUNNING. Turning QBC "
            "on later: intpk and cdcpk were snapshotted at their skipped times."},
    {"id": "route-c-snapshot-then-cursor", "status": "tested",
     "behavior": "Any gateway: add the table, let it snapshot, stop, set its cursor (q2-set-cursor), start.",
     "how": "Cost: the snapshot and one stop and start. try rewind on intpk to a CT version (2026-12-25): changes "
            "re-staged from the next version."},
    {"id": "cursor-older-than-retention", "status": "tested",
     "behavior": "A cursor older than the source keeps (CT below CHANGE_TRACKING_MIN_VALID_VERSION, CDC below the "
                 "capture instance's start_lsn) fails that table's cdc flow with INGESTION_GATEWAY_CDC_LOG_TRUNCATED; "
                 "the other tables go on; the gateway takes no full refresh on its own.",
     "how": "Tested 2026-12-25: intpk (CT, below the min valid version) failed soon after the start, cdcpk (CDC, below "
            "start_lsn) later; dtix kept RUNNING. A resnapshot "
            "through the task (new snapshot_timestamp) brought both back."},
    {"id": "route-d-columns-and-reason", "status": "tested",
     "behavior": "A column-selection change reinitializes a table already captured without a snapshot; the column "
                 "filter applies to CDC too. Changing the columns and back gives CDC with every column again and no "
                 "snapshot; rows changed in between lack the columns left out. A new table always takes a snapshot.",
     "how": "Tested 2026-12-25 (intpk, QBC, running): include_columns [pk, ops] -> refreshed, a new schemaVersion, "
            "rows carry pk and ops; removed again -> refreshed, rows carry every column; no snapshot either "
            "time; CT versions with no gap."},
    {"id": "integrated-task-layout", "status": "tested",
     "behavior": "Integrated CDC writes only manager/taskSet/versioned_input/<pipeline id>/config.<ms>.json.",
     "how": "check lists the task folders."},
    {"id": "validate-only-stop-rule", "status": "tested",
     "behavior": "A validate-only update stops once it reports zero snapshots pending and the lag converges. With an own "
                 "task, the update stopped with its snapshots only part way.",
     "how": "Seen 2026-12-25: an own task's snapshots stopped part way through its tables when the pipeline's own "
            "tables converged."},
]

# Claims whose status is code-only: known only from reading product code, so they are not published. Ids only.
NOT_PUBLIC_IDS = [
    "q1-task-fields",
    "capture-switch-needs-fresh-snapshot",
    "q2-no-start-position-setting",
    "q3-no-own-snapshot",
    "one-applier-per-table",
]

ROUTES = [  # CDC without a snapshot: route -> works? -> where CDC starts -> how -> cost
    ("a. QBC: FINISHED token (+ desired time) at T", "yes (tested; gateway stopped)", "the reinit",
     "try skip-qbc [--uoid]", "a stop and a start"),
    ("b. replicant: COMPLETED SNAPSHOT job at T", "yes (tested)", "the reinit",
     "QBC off, then try skip-replicant", "a stop and a start; switching modes snapshots every table once"),
    ("c. snapshot, stop, set cursor", "yes (tested)", "any position the source still has",
     "add the table, wait, try rewind", "the snapshot and a stop and a start"),
    ("d. column change and back", "captured tables only (tested)", "no gap; columns left out meanwhile",
     "edit include_columns twice", "two reinits"),
    ("fake the CDC job's filter", "no (tested): table never captured", "n/a", "none", "n/a"),
]


# ---- live, read-only ----

def snapshot_mode(api, gateway: str) -> str:
    """qbc or replicant, from the gateway's configuration (unset: the rollout's value, shown as 'rollout')."""
    conf = pipeline.spec(api, gateway).get("configuration") or {}
    v = str(conf.get(QBC_KEY, "")).lower()
    return {"true": "qbc", "false": "replicant"}.get(v, "rollout")


def live_checks(api, gateway: str) -> list[dict]:
    root = gs.staging_root(gateway, api)
    out = [{"check": "snapshot-mode", "result": "pass", "evidence": snapshot_mode(api, gateway)}]
    for folder in gs.replicants(root, api) + ["manager"]:
        newest = gs.newest_backup(root, api, folder)
        out.append({"check": f"backup-md5:{folder}", "result": "pass" if newest else "fail",
                    "evidence": newest[1].rsplit("/", 1)[-1] if newest else "no backup with a matching .md5"})
    toks = {}
    for name, uo in sorted(gs.uoids(root, api).items()):
        t = gs.table_token(root, api, uo)
        toks[name] = t and {"state": t.get("state"), "jobRequestTimestamp": t.get("jobRequestTimestamp")}
    out.append({"check": "tokens", "result": "pass" if toks else "skip", "evidence": toks})
    try:
        tasks = gs._ls(api, f"{root}/{task_io.VERSIONED}")
        out.append({"check": "task-layout", "result": "pass", "evidence": {"versioned_input": tasks}})
    except gs.StateError as e:
        out.append({"check": "task-layout", "result": "skip", "evidence": str(e)[:200]})
    return out


# ---- live, write routes ----

def state(api, gateway: str) -> str:
    return pipeline.get(api, gateway).get("state", "")


def stop(api, gateway: str, wait_s: int = 600) -> str:
    pipeline.stop(api, gateway)
    end = time.time() + wait_s
    while (s := state(api, gateway)) != "IDLE" and time.time() < end:
        time.sleep(10)
    return s


def table_flows(api, gateway: str, since_ms: int, table: str) -> tuple[dict[str, str], list[dict]]:
    """The table's snapshot and cdc flows' newest state since since_ms ({kind: state}), and those events."""
    evs = watch.events(api, gateway, since_ms=since_ms, max_events=None)
    return watch.flows(evs, [table])[0].get(table, {}), evs


def verdict(api, gateway: str, root: str, uoid: str, table: str, t: int, wait_s: int) -> dict:
    """After a start: wait for a reinit after T and then the table's cdc flow running (or a snapshot folder at T);
    pass when there's no snapshot folder at T and the cdc flow runs."""
    end = time.time() + wait_s

    def folders() -> list[str]:
        try:
            return [x.rstrip("/") for x in gs._ls(api, f"{root}/snapshot/{uoid}")]
        except gs.StateError:
            return []
    while True:
        f, evs = table_flows(api, gateway, t, table)
        reinit = [e for e in evs if "Reinitializing" in (e.get("message") or "")]
        # flow states after the newest reinit (events come newest first)
        after = watch.flows(evs[:evs.index(reinit[0])], [table])[0].get(table, {}) if reinit else {}
        if str(t) in folders() or (reinit and after.get("cdc") == "RUNNING") or time.time() > end:
            break
        time.sleep(20)
    fs = folders()
    ok = str(t) not in fs and bool(reinit) and f.get("cdc") == "RUNNING"
    return {"result": "pass" if ok else "fail",
            "evidence": {"reinit": [e["message"] for e in reinit[:1]], "flows": f, "snapshot_folders": fs,
                         "token": gs.table_token(root, api, uoid)}}


def ask_table(w, root: str, applier: str, fqn: str, t: int, reason: str) -> str:
    """The applier's task asking catalog.schema.table at snapshot time t (added if not listed); the path written."""
    cat, sch, tab = fqn.split(".")
    task = task_io.read(w, root, applier)
    try:
        task_io.resnapshot(task, cat, sch, tab, reason=reason, now_ms=t)
    except ValueError:
        task_io.add_table(task, cat, sch, tab, reason=reason, now_ms=t)
    return task_io.write(w, root, task, now_ms=t + 1)


def completed_snapshot_job(db: str | Path, catalog: str, schema: str, table: str, t: int) -> str:
    """Insert a COMPLETED SNAPSHOT job for one table at snapshot time t into a local manager backup; the job id."""
    jid = str(uuid.uuid4())
    cfg = {"recoverable": True, "filter": {"allow": [{"catalog": catalog, "schema": schema, "tables": [
        {"name": table, "snapshotTimestamp": t, "includeColumns": [], "excludeColumns": [], "scdType": "SCD_TYPE_1"}]}]}}
    con = sqlite3.connect(db)
    try:
        con.execute("INSERT INTO job (id, type, status, exit_code, configuration) VALUES (?, 'SNAPSHOT', 'COMPLETED', 0, ?)",
                    (jid, json.dumps(cfg, separators=(",", ":"))))
        con.commit()
    finally:
        con.close()
    return jid


def try_route(w, api, a) -> dict:
    """One write route on a stopped gateway, then a start and its verdict."""
    if state(api, a.gateway) != "IDLE":
        return {"result": "skip", "evidence": "the gateway isn't stopped (IDLE): stop it first"}
    root = gs.staging_root(a.gateway, api)
    t = int(time.time() * 1000)
    out: dict = {"route": a.route, "T": t}
    if a.route in ("skip-qbc", "skip-replicant"):
        cat, sch, tab = a.table.split(".")
        mode = snapshot_mode(api, a.gateway)
        if (a.route == "skip-qbc") != (mode == "qbc"):
            want = "true" if a.route == "skip-qbc" else "false"
            return {**out, "result": "skip", "evidence": f"snapshot mode is {mode}: set {QBC_KEY}={want} first "
                    "(gateway_task.put_spec; it starts an update: stop it again)"}
        uo = a.uoid or gs.uoids(root, api).get(f"{sch}.{tab}")
        if not uo and a.route == "skip-qbc":
            return {**out, "result": "skip", "evidence": f"{sch}.{tab} has no uoid yet (never explored by this gateway): "
                    "pass --uoid (gateway_state.predict_uoid from sys.tables' schema_id and object_id)"}
        if a.route == "skip-qbc":
            out["wrote"] = gs.skip_snapshot(root, api, uo, t)
        else:
            newest = gs.newest_backup(root, api, "manager")
            if not newest:
                return {**out, "result": "fail", "evidence": "no manager backup with a matching .md5"}
            with tempfile.TemporaryDirectory() as tmp:
                db = Path(tmp) / "manager.sqlite"
                db.write_bytes(api.download(newest[1]))
                out["job"] = completed_snapshot_job(db, cat, sch, tab, t)
                out["wrote"] = [gs.put_backup(root, api, "manager", db.read_bytes(), t)]
        out["wrote"].append(ask_table(w, root, a.applier, a.table, t,
                                      "NEW_TABLE" if a.route == "skip-qbc" else "FULL_REFRESH"))
    else:   # rewind
        uo = gs.uoids(root, api).get(a.table)
        out["wrote"] = []
        for rid in gs.replicants(root, api):
            newest = gs.newest_backup(root, api, rid)
            if not newest:
                continue
            with tempfile.TemporaryDirectory() as tmp:
                db = Path(tmp) / "state.sqlite"
                db.write_bytes(api.download(newest[1]))
                try:
                    changed = gs.set_cursor(db, a.table, change_version=a.change_version, lsn=a.lsn)
                except gs.StateError:   # a snapshot replicant's backup: no cdc_recovery_metadata
                    continue
                if changed:
                    out["wrote"].append(gs.put_backup(root, api, rid, db.read_bytes(), t))
        if not out["wrote"]:
            return {**out, "result": "fail", "evidence": f"{a.table}: in no CDC replicant's state backup"}
    pipeline.start_update(api, a.gateway)
    if a.route == "rewind":
        out.update(rewind_verdict(api, a.gateway, root, a.table, t, a.wait, a.warehouse,
                                  a.change_version, a.lsn, uo))
    else:
        out.update(verdict(api, a.gateway, root, uo, a.table.split(".")[2], t, a.wait))
    if not a.keep_running:
        out["stopped"] = stop(api, a.gateway)
    return out


def rewind_verdict(api, gateway, root, table, t, wait_s, wh, change_version, lsn, uoid) -> dict:
    """Pass when change files written after T hold the table's changes from the set position (CT: the change
    version; CDC: the LSN's hex in the cursor sequence)."""
    time.sleep(wait_s)
    schema, _, name = table.rpartition(".")
    q = (f"SELECT min(j:cursor.sequence::STRING) lo, count(*) n FROM (SELECT parse_json(value) j, "
         f"_metadata.file_modification_time m FROM read_files('{root}/cdc/', format => 'text', recursiveFileLookup => true)) "
         f"WHERE m >= timestamp_millis({t}) AND j:table_id.name::STRING = '{name}' AND j:table_id.schema::STRING = '{schema}'")
    from lfc_change_source.engine import Warehouse
    rows = Warehouse(gs.warehouse(wh, api), api).sql(q, raw=True, timeout_s=300).collect()
    lo, n = (rows[0] if rows else (None, 0))
    if change_version is not None:
        ok = bool(lo) and "-" not in lo and int(lo) <= int(change_version) + 1
    else:
        h = (lsn or "").removeprefix("0x").replace(":", "").upper()
        ok = bool(lo) and lo.split("-")[1][:16] <= h[:16] if lo and "-" in lo else False
    return {"result": "pass" if ok else "fail", "evidence": {"first_sequence_after_T": lo, "changes": n, "uoid": uoid}}


# ---- render ----

def render() -> str:
    v = VERIFIED
    head = (f"Generated by `python3 -m lfc_gateway_control.gateway_contract render` (the claims are in "
            f"lfc_gateway_control/gateway_contract.py). Last verified {v['date']} on {v['workspace']}, a SQL Server "
            "source (CT and CDC tables), serverless gateway.")
    recheck = ("Re-check: `check --gateway <id>` (read-only, live), `try <route>` (writes, gateway stopped first).")
    note = ("T is the table's snapshot_timestamp in the task. A table new to the gateway is captured from when the "
            "reinit sets it up: take a snapshot of our own after that, or set its position with route c.")
    lines = ["# Gateway contract: what an applier of our own can make a separate gateway do", "", head, "", recheck,
             "", "## CDC without a snapshot", "", "| Route | Works? | Where CDC starts | How | Cost |",
             "|---|---|---|---|---|"]
    lines += [f"| {r} | {w} | {s} | {h} | {c} |" for r, w, s, h, c in ROUTES]
    lines += ["", note, "", "## Claims", "", "| Claim | Status |", "|---|---|"]
    lines += [f"| [{c['id']}](#{c['id']}) | {c['status']} |" for c in CLAIMS]
    for c in CLAIMS:
        lines += ["", f"### {c['id']}", "", f"Status: {c['status']}.", "", c["behavior"], "", f"How: {c['how']}"]
    return "\n".join(lines) + "\n"


def write_json(out: str | None, command: str, data) -> str:
    path = Path(out) if out else Path.home() / ".cache/lfc/gateway-contract" / f"{command}-{int(time.time() * 1000)}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=1, default=str))
    return str(path)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python3 -m lfc_gateway_control.gateway_contract", description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("check", "try", "render"):
        p = sub.add_parser(name)
        if name == "render":
            p.add_argument("--out", default=str(DEFAULT_REF), help="the markdown file (default: the skill's references)")
        else:
            p.add_argument("--out", help="the JSON result file (default: ~/.cache/lfc/gateway-contract/<command>-<ms>.json)")
        if name in ("check", "try"):
            p.add_argument("--profile", help="the workspace's CLI profile (leave out inside a workspace)")
            p.add_argument("--gateway", required=True)
        if name == "try":
            p.add_argument("route", choices=["skip-qbc", "skip-replicant", "rewind"])
            p.add_argument("--table", required=True, help="catalog.schema.table (skip-*), schema.table (rewind)")
            p.add_argument("--applier", help="the applier id whose task asks the table (skip-*)")
            p.add_argument("--uoid", help="the table's uoid when the gateway hasn't seen it (gateway_state.predict_uoid)")
            g = p.add_mutually_exclusive_group()
            g.add_argument("--change-version", type=int)
            g.add_argument("--lsn")
            p.add_argument("--warehouse", default="")
            p.add_argument("--wait", type=int, default=600, help="seconds to wait for the reinit (rewind: before reading)")
            p.add_argument("--keep-running", action="store_true")
            p.add_argument("--json", action="store_true", help="print the route's result as JSON")
    a = ap.parse_args(argv)
    if a.cmd == "render":
        out = Path(a.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(render())
        print(out)
        return 0
    if a.cmd == "try":
        if a.route != "rewind" and (not a.applier or a.table.count(".") != 2):
            ap.error("skip-*: --applier and --table catalog.schema.table")
        if a.route == "rewind" and (a.change_version is None) == (a.lsn is None):
            ap.error("rewind: --change-version or --lsn")
    result: dict = {"command": a.cmd}
    api = w = Rest.connect(a.profile)   # the task's calls take the Rest as is (Rest.of)
    result["gateway"] = a.gateway
    if a.cmd == "check":
        result["live"] = live_checks(api, a.gateway)
    else:
        result["try"] = try_route(w, api, a)
    for x in result.get("live", []):
        print(f"{x['result']:5} {x['check']:24} {json.dumps(x['evidence'], default=str)[:200]}")
    if "try" in result:
        print(json.dumps(result["try"], indent=1, default=str) if a.json else
              f"{result['try'].get('result')}: {json.dumps(result['try'].get('evidence'), default=str)[:600]}")
    print("result:", write_json(a.out, a.cmd, result))
    bad = any(x["result"] == "fail" for x in result.get("live", [])) or result.get("try", {}).get("result") == "fail"
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
