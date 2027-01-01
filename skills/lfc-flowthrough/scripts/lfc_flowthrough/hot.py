"""lfc_flowthrough.hot: FlowThrough's hot tier, part (b) of docs/flowthrough-parts.md: the n:1 AUTO CDC apply. Each hot
pipeline is serverless AUTO CDC (lfc-log-silver pipelines/auto_cdc_from_log.py) into the silver schema, one flow a
table name with every tenant's rows in it; its table list is a JSON file. On a route a gateway stages (source
"staging": flowthrough_plan.hot_source) it reads the gateways' staging volumes where they wrote them, the snapshot
then the change files, with no land job between; on the others (debezium_zerobus, crdb_changefeed) the change log.

  spec(n, h, base)                   a hot pipeline's spec (made triggered: no list yet)
  ensure(api, n, h, base, ids)       the pipeline made, or its spec brought up to date: its id
  staging_roots(w, session, d)       each gateway's staging root (its pipeline's, or a synthetic one's own), entries, keys
  roots_of(d, entries)               the same from schema entries a round already read
  staging_logs(entries, roots)       table list entries on the gateways' staging instead of the change log
  staging_entries(d, roots)          the hot tables' entries from staging alone (no round: a hot-only deployment)
  hot_sync(w, session, d, ...)       each pipeline on its current table list, (re)started only when the list changed
  hot_up(w, session, d)              a hot-only deployment's step: staging_entries, then hot_sync
  unstaged(d, roots)                 the hot (tenant, table) pairs not staged yet (no schema entry or no snapshot)
  hot_wait(w, session, d)            hot_up once every hot pair is staged (or the wait is over): apply's last step
  stop_idle(api, pid)                a pipeline stopped and checked: no update active (before it's deleted)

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
    # imported when called: apply and rounds import this module before skill_paths.add() puts the siblings on the path
    from lfc_change_source.contract import quote
    return quote(name)


def _lit(v) -> str:
    from lfc_change_source.fanin_state import lit   # imported when called (see _q)
    return lit(v)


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
                              "cdc.package": f"{base}/skills/lfc-change-source",
                              # what its entries read: the gateways' staging, or the change log (cdc.logs)
                              "cdc.source": h.get("source") or "change_log"},
            "tags": {"flowthrough": n["control"]}}


def staging_roots(w, session, d: dict) -> list:
    """[{"name", "root", "tenants", "schemas", "keys", "snapshots"}]: each of the deployment's gateways with an id, its
    staging folder (from its pipeline's gateway definition), its schema files' entries (gateway_staging.schemas), their
    keys (land.gateway_keys) and each table's newest snapshot folder (gateway_staging.newest_snapshots). A gateway
    entry with no id but its own "root" (a synthetic gateway: staging written in a volume folder, no pipeline behind
    it) reads that root as it is. A gateway not made yet, with no staging folder yet, or whose staging can't be read
    yet (no schema files, laid out by name, a failed call) has "error" instead, so a list isn't built without its
    tenants. [x]"""
    from lfc_change_source import gateway_staging as gs
    from lfc_change_source import land
    from lfc_rest import Rest
    from lfc_watch.core import staging_root
    api, out = Rest.of(w), []
    for g in d.get("gateways") or []:
        r = {"name": g["name"], "tenants": list(g.get("tenants") or [])}
        out.append(r)
        if not g.get("id") and not g.get("root"):
            r["error"] = "not made yet"
            continue
        try:
            r["root"] = staging_root(api, g["id"]) if g.get("id") else g["root"]
            if not r["root"]:
                r["error"] = "no staging yet"
                continue
            entries = gs.schemas(session, r["root"])
            r.update(schemas=entries, keys=land.gateway_keys(entries), snapshots=gs.newest_snapshots(session, r["root"]))
        except Exception as e:  # noqa: BLE001  not staged yet, or unreadable: said, never a list without it
            r["error"] = str(e)[:200]
    return out


def roots_of(d: dict, entries: dict) -> list:
    """staging_roots' list from schema entries already read ({(tenant, table): (gateway, root, entry)}, as the rounds
    read them each round), so a round reads staging once: each gateway with its root, tenants, entries and keys."""
    from lfc_change_source import land
    out = {}
    for (t, x), (gw, root, e) in entries.items():
        r = out.setdefault(gw["name"], {"name": gw["name"], "root": root, "tenants": list(gw.get("tenants") or []),
                                        "schemas": {}, "snapshots": {}})
        r["schemas"][(d["database"], t, x)] = e
    for r in out.values():
        r["keys"] = land.gateway_keys(r["schemas"])
    return list(out.values())


def _ids(r: dict, destinations: list) -> set:
    """The table ids of these destinations (catalog.schema.table) in one gateway's schema files."""
    want = {tuple(x.split(".", 2)) for x in destinations}
    return {e["id"] for k, e in r["schemas"].items() if k in want}


def staging_logs(entries: list, roots: list) -> list:
    """Table list entries (silver.auto_cdc_tables') with their logs on the gateways' staging: one gateway_root entry
    for each gateway that stages one of the entry's tables (every gateway, while none is known to: never no logs, which
    reads the change log), its keys only for those tables; replays_s dropped (a gateway's replay keeps its cursor)."""
    out = []
    for e in entries:
        dests = e.get("destinations") or [e["destination"]]
        ids = {r["name"]: _ids(r, dests) for r in roots}
        mine = [r for r in roots if ids[r["name"]]] or roots
        logs = [{"gateway_root": r["root"], "gateway": r["name"],
                 "keys": {i: k for i, k in r["keys"].items() if i in ids[r["name"]]}} for r in mine]
        out.append({**{k: v for k, v in e.items() if k != "replays_s"}, "logs": logs})
    return out


def staging_snapshot(columns: dict, members: list) -> dict:
    """A table group's snapshot entry read from staging (pipelines/auto_cdc_from_log.py's "staging"): columns, the
    group's {name: SQL type} (GroupLog.columns: every member's); members [(member, root, schema entry, newest snapshot
    folder)], each member's newest snapshot's files, a column its schema file lacks NULL, each row at its own cursor
    (__sequence, text as the change flow's cursor; empty for change tracking: before every change)."""
    from lfc_change_source import gateway_staging as gs   # the snapshot folder's layout: the one owner's
    from lfc_change_source.group_log import SOURCE
    own = [c for c in columns if c != SOURCE]
    parts = []
    for m, root, e, at in members:
        ids = {c: cid for c, _, cid in e["columns"]}
        parts.append({"path": gs.snapshot_folder(root, e["id"], at) + "/", "source": m,
                      "columns": [[ids.get(c), c] for c in own]})
    return {"staging": parts, "columns": [SOURCE, *own],
            "exprs": [f"CAST({_q(SOURCE)} AS STRING) AS {_q(SOURCE)}"] + [f"CAST({_q(c)} AS {columns[c]}) AS {_q(c)}"
                                                                         for c in own],
            "position_sql": "nullif(__sequence, '')"}


def staging_entries(d: dict, roots: list, skipped: list | None = None) -> list:
    """The hot tables' table list entries from the gateways' staging alone, with no round (a hot-only deployment):
    each table name's tenants as one group (n:1, _source then its keys), every gateway's change files, its snapshot
    from the members whose newest snapshot is staged (a member snapshotted later: its next list, a refresh). A
    (tenant, table) the schema files don't have yet is left out until they do. Names match the schema files exactly,
    as the rounds' (rounds._entries). A table silver doesn't keep with AUTO CDC (silver.method_of: keyless, a collated
    or whole-row key) is left out, (table, its method) added to skipped."""
    from lfc_change_source import gateway_log
    from lfc_change_source.group_log import GroupLog
    from lfc_log_silver import silver
    skipped = [] if skipped is None else skipped
    absent = {tuple(k) for k in d.get("absent") or []}
    out = []
    for x in sorted(hot_tables(d)):
        members, snap = {}, []
        for r in roots:
            for t in r["tenants"]:
                e = r["schemas"].get((d["database"], t, x))
                if e is None or (t, x) in absent:
                    continue
                m = f"{d['database']}.{t}"
                members[m] = gateway_log.from_gateway(m, d["log"], e, f"{d['database']}.{t}.{x}")
                if r["snapshots"].get(e["id"]):
                    snap.append((m, r["root"], e, r["snapshots"][e["id"]]))
        if not members:
            continue
        try:
            src = silver.keyed(GroupLog.of(members))
        except ValueError as e:   # a keyless table (appended a source each), members that disagree on keys or types
            skipped.append((x, "append" if not all(m.keys for m in members.values()) else str(e)[:200]))
            continue
        method, _ = silver.method_of(src, "auto_cdc")
        if method != "auto_cdc":   # keyless, a collated or whole-row key: not an AUTO CDC flow (as the rounds decide)
            skipped.append((x, method))
            continue
        item = silver.auto_cdc_tables({x: silver.Table(src, "auto_cdc")})[0][0]
        if snap:
            item["snapshot"] = staging_snapshot(src.columns, snap)
        out.append(item)
    return staging_logs(out, roots)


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


def hot_sync(w, session, d: dict, lists: list, roots: list | None = None) -> dict:
    """Each hot pipeline on its tables' entries (lists: auto_cdc_tables', flattened; a staging pipeline's moved onto
    its gateways' staging, roots: staging_roots', read when not given): written, then (re)started when they changed:
    {pipeline: {flows, started, refresh}}. A staging pipeline never started isn't started on an empty list (waiting:
    no hot table staged yet)."""
    from lfc_change_source import jobs, pipeline
    from lfc_log_silver import silver as sv
    from lfc_rest import Rest
    api, old, out = Rest.of(w), _hot_state(session, d), {}
    staged = [h for h in d.get("hot") or [] if h.get("source") == "staging"]
    if staged and roots is None:
        roots = staging_roots(w, session, d)
    for h in d.get("hot") or []:
        mine = [x for x in lists if x["target"] in h["flows"]]
        if h.get("source") == "staging":   # the round's entries (change log) onto its gateways' staging
            own = set(h.get("gateways") or [g["name"] for g in d.get("gateways") or []])
            mine_roots = [r for r in roots if r["name"] in own]
            bad = [r["name"] for r in mine_roots if r.get("error")]
            if bad:   # a list without that gateway's tenants would drop their flows: kept as it runs
                out[h["name"]] = {"flows": len(mine), "started": False,
                                  "waiting": f"staging not readable yet: {', '.join(bad)}"}
                continue
            if not mine_roots:   # no gateway at all: an entry without logs would read the change log instead
                out[h["name"]] = {"flows": len(mine), "started": False, "waiting": "no gateway staging yet"}
                continue
            if not mine and h["name"] not in old:   # nothing staged yet: not started on an empty list
                out[h["name"]] = {"flows": 0, "started": False, "waiting": "no hot table staged yet"}
                continue
            mine = staging_logs(mine, mine_roots)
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


def hot_up(w, session, d: dict, roots: list | None = None) -> dict:
    """A hot-only deployment's step (no round, no land job): the hot tables' entries from the gateways' staging
    (staging_entries), then hot_sync: {"pipelines": hot_sync's, "not_auto_cdc": [{table, method}] (the tables left
    out)}. Run again when tenants or tables change; the data needs no run. Refused where a hot pipeline reads the change
    log, and on integrated_cdc. [x]"""
    if d.get("route") == "integrated_cdc":   # its gateway stages only when a validate-only update runs: a round's
        raise ValueError("hot_up: on integrated_cdc the gateway stages changes only when the land job starts its next "
                         "validate-only update; run the rounds job (its hot_sync reads staging too)")
    other = [h["name"] for h in d.get("hot") or [] if h.get("source") != "staging"]
    if other:   # a change_log pipeline's list comes from the rounds: an empty one here would drop its flows
        raise ValueError(f"hot_up: {', '.join(other)} read the change log (route {d.get('route')}): their lists come "
                         "from the rounds job")
    roots, skipped = staging_roots(w, session, d) if roots is None else roots, []
    lists = staging_entries(d, [r for r in roots if not r.get("error")], skipped)
    return {"pipelines": hot_sync(w, session, d, lists, roots=roots),
            "not_auto_cdc": [{"table": x, "method": m} for x, m in skipped]}


def unstaged(d: dict, roots: list) -> list:
    """The hot tables' (tenant, table) pairs whose gateway hasn't staged them yet: its staging not readable (error), no
    schema file entry, or no snapshot folder for it. A table a tenant doesn't have (absent) isn't one."""
    absent = {tuple(k) for k in d.get("absent") or []}
    out = []
    for r in roots:
        for t in r["tenants"]:
            for x in sorted(hot_tables(d)):
                if (t, x) in absent:
                    continue
                e = None if r.get("error") else r["schemas"].get((d["database"], t, x))
                if e is None or not r["snapshots"].get(e["id"]):
                    out.append((t, x))
    return out


def hot_wait(w, session, d: dict, wait_s: float = 1800, every_s: float = 30, out=print, clock=None,
             sleep=None) -> dict:
    """A hot-only deployment's start (apply's last step, flowthrough_deploy.py hot): the gateways' staging read every
    every_s until every hot (tenant, table) has its schema entry and snapshot (unstaged), or wait_s, then hot_up on
    what is there (a pair staged later: hot_up again, its pipeline restarted with that table refreshed). hot_up's
    answer, with "unstaged": the pairs still not staged (a few) and "unstaged_count". [x]"""
    import time
    clock, sleep = clock or time.time, sleep or time.sleep
    t0 = clock()
    while True:
        roots = staging_roots(w, session, d)
        missing = unstaged(d, roots)
        if not missing or clock() - t0 >= wait_s:
            break
        out(f"hot: {len(missing)} (tenant, table) pair(s) not staged yet, e.g. "
            f"{', '.join('.'.join(m) for m in missing[:3])}; again in {every_s:.0f} s")
        sleep(every_s)
    got = hot_up(w, session, d, roots=roots)
    return {**got, "unstaged": [list(m) for m in missing[:20]], "unstaged_count": len(missing)}


def stop_idle(api, pid: str, timeout: float = 900) -> str:
    """The pipeline stopped, waited for until IDLE or FAILED, and its newest update checked not active: RuntimeError
    when one still is (so it isn't deleted while it writes). Its newest update's state ("" for none). [x]"""
    from lfc_change_source import pipeline
    pipeline.stop(api, pid)
    api.poll_until(lambda: pipeline.get(api, pid), lambda p: p.get("state") in ("IDLE", "FAILED"), every=10,
                   timeout=timeout)
    u = pipeline.newest_update(api, pid)
    st = pipeline.get_update(api, pid, u).get("state") if u else ""
    if st in ACTIVE:
        raise RuntimeError(f"pipeline {pid}: update {u} still {st} after stop; not deleted")
    return st or ""
