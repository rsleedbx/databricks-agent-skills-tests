"""silver_pipeline: SILVER=pipeline for zerobus_debezium.vm, its default silver. FlowThrough routes every table
to AUTO CDC (lfc_log_silver's auto_cdc route), and one serverless pipeline a silver schema keeps them (SILVER_BY=group:
one for the run, each table group's every member, n:1):
lfc-log-silver's pipelines/auto_cdc_from_log.py over the lists flowthrough.step returns, which give each table its
SCD type 1 table, its history (SCD type 2, a producer's replays left out), its snapshot flow and its own logs. Each
round writes the lists again and runs one update of every pipeline at once (--silver-continuous: each pipeline runs
on, started again only when its lists changed or a table is to be fully refreshed, and a round waits until every
change flow has caught up with the log: caught_up); a table whose entry changed (its columns after a schema change, its
log after a move) is fully refreshed with its history (silver.auto_cdc_refresh). Drift is recorded by the step
(silver.run), on the warehouse.

The workspace folder (<run folder>/silver) holds the pipeline source, the lfc_change_source package it imports and a
list a pipeline; cleanup deletes the pipelines and the folder.
"""
from __future__ import annotations

import json
import os
import time

from lfc_change_source import jobs, lfc_bronze, pipeline
from lfc_change_source.cdc_log import TABLE_PART

HERE = os.path.dirname(os.path.abspath(__file__))
SKILLS = os.path.join(HERE, "..", "..", "..")
SOURCE = os.path.join(SKILLS, "lfc-log-silver", "scripts", "pipelines", "auto_cdc_from_log.py")
PACKAGE = os.path.join(SKILLS, "lfc-change-source", "scripts", "lfc_change_source")


def folder(v) -> str:
    return f"{v.n.folder(v.me)}/silver"


def deploy(v) -> None:
    """The pipeline source and lfc_change_source (its .py files) in the run's folder, once a run."""
    if getattr(v, "pipe_deployed", False):
        return
    f = folder(v)
    with open(SOURCE, "rb") as fh:
        jobs.upload_file(v.api, f"{f}/auto_cdc_from_log.py", fh.read())
    for root, dirs, files in os.walk(PACKAGE):
        dirs[:] = [d for d in dirs if d != "__pycache__"]
        rel = os.path.relpath(root, PACKAGE)
        for name in files:
            if name.endswith(".py"):
                with open(os.path.join(root, name), "rb") as fh:
                    jobs.upload_file(v.api, f"{f}/pkg/lfc_change_source/{'' if rel == '.' else rel + '/'}{name}",
                                     fh.read())
    v.pipe_deployed = True


ACTIVE = ("QUEUED", "CREATED", "WAITING_FOR_RESOURCES", "INITIALIZING", "RESETTING", "SETTING_UP_TABLES", "RUNNING",
          "STOPPING")   # an update's states before it ends (COMPLETED, FAILED, CANCELED)


def spec(v, name: str, schema: str, tables_json: str) -> dict:
    """A serverless pipeline (triggered; --silver-continuous: continuous) publishing to the silver schema (unquoted),
    reading the run's log."""
    f = folder(v)
    return {"name": name, "catalog": v.s.catalog, "schema": schema, "serverless": True,
            "continuous": bool(v.s.silver_continuous),
            "development": True, "channel": "CURRENT",
            "libraries": [{"file": {"path": f"{f}/auto_cdc_from_log.py"}}],
            "configuration": {**({"cdc.log_partition": TABLE_PART} if v.s.log_partition == "table" else {}),
                              "cdc.logs": v.log_table.replace("`", ""), "cdc.tables": f"/Workspace{tables_json}",
                              "cdc.package": f"/Workspace{f}/pkg"}}


def keep(v, key: tuple, schema: str, lists: list, refresh: list) -> tuple:
    """The pipeline of key (source, shard) on its lists now: written, the pipeline made the first time; (its id, the
    tables to fully refresh: explicit ones in it and those whose entry changed)."""
    if len(lists) > 1:
        raise ValueError(f"{schema}: {sum(map(len, lists))} AUTO CDC tables, one pipeline takes 999 so far")
    from lfc_log_silver import silver
    deploy(v)
    i, k = key
    name = v.n.silver_pipeline(i, k)
    path = f"{folder(v)}/tables-{i}{'' if k is None else f'-s{k}'}.json"
    jobs.upload_file(v.api, path, json.dumps(lists[0] if lists else []).encode())
    old = v.pipe_lists.get(key)
    if key not in v.pipes:
        v.pipes[key] = pipeline.create(v.api, spec(v, name, schema, path))
        v.link(f"silver pipeline {name} (AUTO CDC, {len(lists[0]) if lists else 0} tables)",
               f"{v.api.host}/pipelines/{v.pipes[key]}")
    v.pipe_changed = {**getattr(v, "pipe_changed", {}), key: old is not None and old != lists}   # continuous: restart
    v.pipe_lists[key] = lists
    mine = {x["target"]: x for part in lists for x in part}
    out = [] if old is None else silver.auto_cdc_refresh(old, lists)
    for t in refresh:
        if t in mine and t not in out:
            out += [t] + ([mine[t]["history"]] if mine[t].get("history") else [])
    return v.pipes[key], out


def run(v, todo: dict, timeout: int) -> tuple:
    """One update of each pipeline at once (todo: {key: (id, tables to fully refresh)}), waited for: ("COMPLETED",
    "") or the first other state and its errors. An update with a full refresh selection names every other table
    of its pipeline for a plain refresh, so they take the round's events too. The names in lower case, as the
    pipeline keeps a dataset's unquoted name (Oracle's and Db2's upper-case tables). --silver-continuous:
    run_continuous."""
    if v.s.silver_continuous:
        return run_continuous(v, todo, timeout)
    ups = {key: start(v, key, pid, r) for key, (pid, r) in todo.items()}
    t0, st = time.time(), {}
    while len(st) < len(ups) and time.time() - t0 < timeout:
        for key, u in ups.items():
            if key not in st:
                s = pipeline.get_update(v.api, todo[key][0], u).get("state")
                if s in ("COMPLETED", "FAILED", "CANCELED"):
                    st[key] = s
        if len(st) < len(ups):
            time.sleep(10)
    v.pipe_s = int(time.time() - t0)
    for key in ups:
        if st.get(key) != "COMPLETED":
            return st.get(key, "TIMEOUT"), errors(v, todo[key][0], ups[key])
    return "COMPLETED", ""


def start(v, key: tuple, pid: str, refresh: list) -> str:
    """An update of the pipeline of key started, its tables in refresh fully refreshed (the others named for a plain
    refresh: run's); its id."""
    r = [n.lower() for n in refresh]
    rest = [n.lower() for x in (x for part in v.pipe_lists.get(key, []) for x in part)
            for n in [x["target"]] + ([x["history"]] if x.get("history") else []) if n.lower() not in r]
    return pipeline.start_update(v.api, pid, refresh=r or None, **({"refresh_selection": rest} if r and rest else {}))


def flows(v, key: tuple) -> set:
    """The change flows of the pipeline of key (lower case, as its events name them): each target's and history's
    <name>_changes, the flows reading the log."""
    return {f"{n.lower()}_changes" for x in (x for part in v.pipe_lists.get(key, []) for x in part)
            for n in [x["target"]] + ([x["history"]] if x.get("history") else [])}


def snapshot_flows(v, key: tuple) -> set:
    """The snapshot flows of the pipeline of key (lower case): each target's and history's <name>_snapshot, for the
    tables with a snapshot (auto_cdc_from_log's), each read once per update."""
    return {f"{n.lower()}_snapshot" for x in (x for part in v.pipe_lists.get(key, []) for x in part)
            if x.get("snapshot") for n in [x["target"]] + ([x["history"]] if x.get("history") else [])}


def started(update: dict) -> str:
    """The update's creation time as an ISO time, UTC (flows_caught_up's since); "" when it has none."""
    ms = update.get("creation_time")
    if not ms:
        return ""
    import datetime
    t = datetime.datetime.fromtimestamp(int(ms) / 1000, datetime.timezone.utc)
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"


def caught_up(v, pid: str, want: set, since: str, seen: dict) -> str:
    """Which change flows in `want` have caught up with the log, into seen ({flow: the report's time}, kept across
    calls): a flow_progress report of it at or after `since` (the round's start, after its events were in the log)
    with no backlog (backlog_bytes 0: the Delta source's bytes not yet read; pipeline.flows_caught_up). "" or the
    first failed flow's name and message."""
    for r in pipeline.flows_caught_up(v.wh, pid, since):
        if r.failed is not None:
            return f"{r.flow}: FAILED {str(r.failed)[:200]}"
        if r.flow in want and r.caught is not None:
            seen.setdefault(r.flow, str(r.caught))
    return ""


def run_continuous(v, todo: dict, timeout: int) -> tuple:
    """--silver-continuous: each pipeline running on (started when it has no active update; stopped and started
    again when its lists changed or a table is to be fully refreshed: the source reads its list at an update's
    start), then waited for until every change flow has caught up with the log and every snapshot flow has read its
    table (caught_up): ("COMPLETED", "") or the update's state and its errors, a failed flow's, or TIMEOUT. v.pipe_s:
    the seconds to catch up."""
    # the change log's latest commit of rows: a flow's report after it has read the round's events. Not the clock
    # now (a running flow may have read them before the round got here, and an idle flow reports no backlog again),
    # nor a later OPTIMIZE's (no flow reads it: none reports after it)
    since = lfc_bronze.latest_commit(v.wh, v.log_table, lfc_bronze.TS, rows_only=True).value
    t0, ups = time.time(), {}
    for key, (pid, r) in todo.items():
        u = pipeline.newest_update(v.api, pid)
        state = pipeline.get_update(v.api, pid, u).get("state") if u else None
        again = bool(r) or getattr(v, "pipe_changed", {}).get(key)
        if state in ACTIVE and again:
            pipeline.stop(v.api, pid)
            while pipeline.get_update(v.api, pid, u).get("state") in ACTIVE and time.time() - t0 < timeout:
                time.sleep(10)
        ups[key] = start(v, key, pid, r) if again or state not in ACTIVE else u
    # a snapshot flow reads its table once per update: caught up once it reported no backlog since the update began
    # (an update left running caught up rounds ago; one started again, a full refresh too, reads it again)
    seen: dict = {key: {} for key in todo}
    every = {key: flows(v, key) | snapshot_flows(v, key) for key in todo}
    while time.time() - t0 < timeout:
        left = 0
        for key, (pid, _) in todo.items():
            update = pipeline.get_update(v.api, pid, ups[key])
            state = update.get("state")
            if state not in ACTIVE:
                return state or "UNKNOWN", errors(v, pid, ups[key])
            for want, at in ((flows(v, key) - set(seen[key]), since),
                             (snapshot_flows(v, key) - set(seen[key]), started(update) or since)):
                bad = caught_up(v, pid, want, at, seen[key]) if want else ""
                if bad:
                    return "FAILED", bad
            left += len(every[key] - set(seen[key]))
        if not left:
            v.pipe_s = int(time.time() - t0)
            return "COMPLETED", ""
        time.sleep(15)
    v.pipe_s = int(time.time() - t0)
    return "TIMEOUT", f"{sum(len(every[k] - set(seen[k])) for k in todo)} change or snapshot flows not caught up"


def stop_all(v) -> None:
    """--silver-continuous: the run's pipelines stopped (kept: --keep), so none runs on after the run."""
    for pid in getattr(v, "pipes", {}).values():
        try:
            pipeline.stop(v.api, pid)
        except Exception as x:  # noqa: BLE001 -- the next one still stops
            v.log(f"stop pipeline {pid}: {str(x)[:200]}")


def errors(v, pid: str, update: str) -> str:
    """The update's error events, newest first, short: each message and its first exception's."""
    try:
        got = pipeline.update_errors(v.api, pid, update)
    except Exception as x:  # noqa: BLE001 -- the state says it failed either way
        return f"(events not read: {str(x)[:100]})"
    return " | ".join(got)[:400]


def cleanup(v) -> None:
    """The run's pipelines (by name too: --cleanup knows no ids) and its workspace folder."""
    ids = set(getattr(v, "pipes", {}).values())
    try:
        ids |= {x["pipeline_id"] for x in pipeline.listed(v.api, f"{v.n.pipeline()}%")}
    except Exception as x:  # noqa: BLE001 -- the ids known still go
        v.log(f"cleanup pipelines: not listed: {str(x)[:200]}")
    for pid in ids:
        try:
            pipeline.delete(v.api, pid)
        except Exception as x:  # noqa: BLE001
            v.log(f"cleanup pipeline {pid}: {str(x)[:200]}")
    try:
        jobs.delete_folder(v.api, v.n.folder(v.me))
    except Exception as x:  # noqa: BLE001 -- none made (a merge run, or stopped before)
        v.log(f"cleanup folder: {str(x)[:120]}")
