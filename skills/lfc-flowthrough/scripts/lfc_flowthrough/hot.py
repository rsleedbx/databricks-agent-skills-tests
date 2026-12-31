"""lfc_flowthrough.hot: FlowThrough's hot tier, part (b) of docs/flowthrough-parts.md: the n:1 AUTO CDC apply. Each hot
pipeline is serverless AUTO CDC (lfc-log-silver pipelines/auto_cdc_from_log.py) over the change log into the silver
schema, one flow a table name with every tenant's rows in it; its table list is a JSON file each round writes.

  spec(n, h, base)              a hot pipeline's spec (made triggered: no list yet)
  ensure(api, n, h, base, ids)  the pipeline made, or its spec brought up to date: its id
  hot_sync(w, session, d, ...)  each pipeline on its current table list, (re)started only when the list changed

It imports nothing from the merge tier (lfc_flowthrough.rounds, lfc_log_silver.flowthrough) or the test code
(lfc_gateway_control, the harness): the parts check in docs/flowthrough-parts.md checks it.

n: the deployment's names (lfc_log_silver.flowthrough_plan.names). h: {"name", "id", "flows": [...], "tables_json"}.
d: the deployment record (lfc_flowthrough.rounds'), its "hot" a list of h.
"""
from __future__ import annotations

import json

HOT_TABLE = "_hot"
ACTIVE = ("QUEUED", "CREATED", "WAITING_FOR_RESOURCES", "INITIALIZING", "RESETTING", "SETTING_UP_TABLES", "RUNNING",
          "STOPPING")   # an update's states before it ends


def _q(name: str) -> str:
    # imported when called: apply and rounds import this module before _skills.add() puts the siblings on the path
    from lfc_change_source.contract import quote
    return quote(name)


def _lit(v: str) -> str:
    return "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"


def hot_tables(d: dict) -> set:
    """The table names the deployment's hot pipelines hold."""
    return {x for h in d.get("hot") or [] for x in h["flows"]}


def spec(n: dict, h: dict, base: str) -> dict:
    """A hot pipeline: serverless AUTO CDC over the change log into the silver schema, its table list (h["tables_json"])
    written by each round. Made triggered, so it doesn't start on an empty list; the first round with its list makes it
    continuous (hot_sync)."""
    ws = base[len("/Workspace"):] if base.startswith("/Workspace/") else base
    return {"name": h["name"], "catalog": n["catalog"], "schema": n["silver"], "serverless": True,
            "continuous": False, "development": False, "channel": "CURRENT",
            "libraries": [{"file": {"path": f"{ws}/skills/lfc-log-silver/pipelines/auto_cdc_from_log.py"}}],
            "configuration": {"cdc.logs": n["log"].replace("`", ""), "cdc.tables": h["tables_json"],
                              "cdc.package": f"{base}/skills/lfc-change-source"},
            "tags": {"flowthrough": n["control"]}}


def ensure(api, n: dict, h: dict, base: str, ids: list) -> str:
    """The hot pipeline made (ids empty), or the one in ids kept as it runs: continuous once a round gave it a list,
    its spec edited only when it changed (a PUT of a continuous spec starts it). Its id."""
    from lfc_change_source import pipeline
    s = spec(n, h, base)
    if not ids:
        return pipeline.create(api, s)   # CAN_VIEW for users with it
    cur = pipeline.spec(api, ids[0])
    s["continuous"] = bool(cur.get("continuous"))
    if any(cur.get(k) != v for k, v in s.items()):
        pipeline.edit(api, ids[0], s)
    return ids[0]


def _hot_state(session, d: dict) -> dict:
    t = f"{_q(d['catalog'])}.{_q(d['control'])}.{_q(HOT_TABLE)}"
    session.sql(f"CREATE TABLE IF NOT EXISTS {t} (name STRING COMMENT 'The hot pipeline.', lists STRING COMMENT "
                "'The table list its update started on (silver.auto_cdc_tables entries, JSON).', at TIMESTAMP "
                "COMMENT 'When it was written.') COMMENT 'lfc_flowthrough rounds: the table list of each hot "
                "AUTO CDC pipeline, so a round restarts it only when the list changed.'").collect()
    rows = session.sql(f"SELECT name, max_by(lists, at) FROM {t} GROUP BY 1").collect()
    return {r[0]: json.loads(r[1]) for r in rows}


def hot_sync(w, session, d: dict, lists: list) -> dict:
    """Each hot pipeline on its tables' entries (lists: auto_cdc_tables', flattened): written, then (re)started
    when they changed: {pipeline: {flows, started, refresh}}."""
    from lfc_change_source import jobs, pipeline
    from lfc_log_silver import silver as sv
    from lfc_rest import Rest
    api, old, out = Rest.of(w), _hot_state(session, d), {}
    for h in d.get("hot") or []:
        mine = [x for x in lists if x["target"] in h["flows"]]
        was = old.get(h["name"])
        if was == mine:
            out[h["name"]] = {"flows": len(mine), "started": False}
            continue
        jobs.upload_file(api, h["tables_json"], json.dumps(mine).encode())
        refresh = sv.auto_cdc_refresh([was], [mine]) if was else []
        cur = pipeline.spec(api, h["id"])
        if not cur.get("continuous"):   # made triggered by apply (no list yet): continuous from its first list on
            pipeline.edit(api, h["id"], {**cur, "continuous": True})
        u = pipeline.newest_update(api, h["id"])
        if u and pipeline.get_update(api, h["id"], u).get("state") in ACTIVE:
            pipeline.stop(api, h["id"])
            api.poll_until(lambda pid=h["id"]: pipeline.get(api, pid), lambda p: p.get("state") in ("IDLE", "FAILED"),
                           every=10, timeout=900)
        pipeline.start_update(api, h["id"], refresh=[r.lower() for r in refresh] or None)
        t = f"{_q(d['catalog'])}.{_q(d['control'])}.{_q(HOT_TABLE)}"
        session.sql(f"INSERT INTO {t} VALUES ({_lit(h['name'])}, {_lit(json.dumps(mine))}, current_timestamp())").collect()
        out[h["name"]] = {"flows": len(mine), "started": True, "refresh": refresh}
    return out
