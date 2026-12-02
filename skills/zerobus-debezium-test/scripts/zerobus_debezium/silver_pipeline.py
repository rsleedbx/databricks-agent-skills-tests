"""silver_pipeline: SILVER=pipeline for zerobus_debezium.vm, the shell's default silver. FlowThrough routes every table
to AUTO CDC (lfc_log_silver's auto_cdc route), and one serverless triggered pipeline a silver schema keeps them:
lfc-log-silver's pipelines/auto_cdc_from_log.py over the lists flowthrough.step returns, which give each table its
SCD type 1 table, its history (SCD type 2, a producer's replays left out), its snapshot flow and its own logs. Each
round writes the lists again and runs one update of every pipeline at once; a table whose entry changed (its columns
after a schema change, its log after a move) is fully refreshed with its history (silver.auto_cdc_refresh). Drift is
recorded by the step (silver.run), on the warehouse.

The workspace folder (<run folder>/silver) holds the pipeline source, the lfc_change_source package it imports and a
list a pipeline; cleanup deletes the pipelines and the folder.
"""
from __future__ import annotations

import json
import os
import time

from lfc_change_source import jobs, pipeline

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


def spec(v, name: str, schema: str, tables_json: str) -> dict:
    """A serverless triggered pipeline publishing to the silver schema (unquoted), reading the run's log."""
    f = folder(v)
    return {"name": name, "catalog": v.s.catalog, "schema": schema, "serverless": True, "continuous": False,
            "development": True, "channel": "CURRENT",
            "libraries": [{"file": {"path": f"{f}/auto_cdc_from_log.py"}}],
            "configuration": {"cdc.logs": v.log_table.replace("`", ""), "cdc.tables": f"/Workspace{tables_json}",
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
    pipeline keeps a dataset's unquoted name (Oracle's and Db2's upper-case tables)."""
    ups = {}
    for key, (pid, r) in todo.items():
        r = [n.lower() for n in r]
        rest = [n.lower() for x in (x for part in v.pipe_lists.get(key, []) for x in part)
                for n in [x["target"]] + ([x["history"]] if x.get("history") else []) if n.lower() not in r]
        ups[key] = pipeline.start_update(v.api, pid, refresh=r or None, **({"refresh_selection": rest}
                                                                             if r and rest else {}))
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
