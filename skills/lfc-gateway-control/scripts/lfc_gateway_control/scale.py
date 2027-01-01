"""scale: one gateway and lfc_gateway_control carrying many tables into the shared change log, each step timed.

  task      one task (a new applier id) listing every table of <catalog>.<schema> given
  snapshot  until every table's requested snapshot is in staging (its task's snapshot_timestamp, as a folder name)
  snapshots each table's newest snapshot into a Delta table of its own (lfc-change-source intake.gateway), once;
            the change log carries changes only
  changes   (by the caller, on the source) then:
  land      lfc-change-source land.gateway until the log has the expected events per table
  check     each table rebuilt from the change log alone, against the source's counts (lfc_gateway_control.source)
  silver-run          a silver round, each table by its class's method (lfc-log-silver): views, MERGE (every round or
                      when changed); --first builds them
  auto-cdc-pipelines  continuous AUTO CDC pipelines for the auto_cdc tables, 999 a pipeline
  keys                fill in the key of rows this gateway landed before keys were landed (one UPDATE)
  round               one shaped round (lfc_gateway_control.source), each step timed: changes, to the log, silver, the
                      AUTO CDC tables, and every silver table checked against the source

The source's tables and changes: lfc_gateway_control.source (tables, changes, counts), from its contract file
(--source-json, lfc-source-contract).

It needs the lfc-change-source, lfc-log-silver and lfc-routing packages on the path (lfc_packages.install, or
PYTHONPATH with their scripts folders).

    python3 -m lfc_gateway_control.scale task --profile <p> --gateway <id> --catalog <c> --schema s --tables t00001-t00100
    python3 -m lfc_gateway_control.scale snapshot --profile <p> --gateway <id> --catalog <c> --schema s --tables t00001-t00100
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from lfc_rest import Rest, not_found

from . import gateway_task as g

STATE = os.path.expanduser("~/.cache/lfc_gateway_control/scale.json")


def table_names(spec: str) -> list[str]:
    """t00001-t00100 -> [t00001, ..., t00100]; a comma list as given."""
    m = re.fullmatch(r"([a-z_]+)(\d+)-\1?(\d+)", spec)
    if not m:
        return spec.split(",")
    prefix, a, b = m.group(1), m.group(2), m.group(3)
    return [f"{prefix}{i:0{len(a)}d}" for i in range(int(a), int(b) + 1)]


def load() -> dict:
    """The run's state so far (task time, applier, timings)."""
    if not os.path.exists(STATE):
        return {}
    with open(STATE) as f:
        return json.load(f)


def save(**kv) -> dict:
    """Add to the run's state, kept between steps in ~/.cache/lfc_gateway_control/scale.json."""
    os.makedirs(os.path.dirname(STATE), exist_ok=True)
    st = load() | kv
    with open(STATE, "w") as f:
        json.dump(st, f, indent=1)
    return st


def write_task(w, root: str, catalog: str, schema: str, tables: list[str], applier: str | None) -> tuple[str, int]:
    """A task listing every table (one write); (applier id, the time it was written in ms)."""
    ids = g.appliers(w, root)
    version = g.read(w, root, ids[0])["version"]
    aid = applier or str(uuid.uuid4())
    task = g.read(w, root, aid) if aid in ids else g.new(aid, version)
    now = int(time.time() * 1000)
    listed = {t["name"] for o in task["create_or_update_extraction_process"]["objects"]
              if o["catalog"] == catalog and o["schema"] == schema for t in o["tables"]}
    for t in tables:   # a table listed already is asked again (a new snapshot_timestamp): a failed one isn't retried
        (g.resnapshot if t in listed else g.add_table)(task, catalog, schema, t, now_ms=now)
    g.write(w, root, task, now_ms=now)
    return aid, now


def requested(w, root: str, catalog: str, schema: str) -> dict:
    """{table: the snapshot_timestamp its task asked for}, from every applier's task on the gateway: the gateway names
    the table's snapshot folder with exactly that value, so a snapshot is matched by name, never by comparing times."""
    out = {}
    for aid in g.appliers(w, root):
        for o in g.read(w, root, aid)["create_or_update_extraction_process"]["objects"]:
            if o["catalog"] == catalog and o["schema"] == schema:
                for t in o["tables"]:
                    out[t["name"]] = max(out.get(t["name"], 0), int(t["snapshot_timestamp"]))
    return out


def snapshot_done(w, root: str, ids: dict, want: dict, threads: int = 16) -> dict:
    """{table: snapshot timestamp} for each table whose requested snapshot (want: requested()) is in staging:
    snapshot/<table id>/<that exact timestamp>/ holds a parquet file. From staging, not the gateway's events: a gateway
    can write no events for a while when many tables are new, while its snapshots keep landing. ids: {table: its table id}."""

    def one(item):
        t, tid = item
        ts = want.get(t)
        if ts is None:
            return t, None
        try:
            files = Rest.of(w).ls(f"{root}/snapshot/{tid}/{ts}")
            return t, ts if any(e["path"].endswith(".parquet") for e in files) else None
        except Exception as e:
            if not_found(e):   # not written yet: not done
                return t, None
            raise
    with ThreadPoolExecutor(threads) as pool:
        return {t: ts for t, ts in pool.map(one, ids.items()) if ts}


def land_until(session, root: str, log: str, name: str, catalog: str, schema: str, tables: list[str], expect: int,
               timeout: int) -> dict:
    """land.gateway until every table has `expect` events or more in the log; per round its rows and time."""
    from lfc_change_source import land
    land.ensure_log(session, log, cdf=True)
    from lfc_change_source import gateway_staging as gs
    keys = land.gateway_keys(gs.schemas(session, root))
    t0, rounds = time.time(), []
    while True:
        t1 = time.time()
        n = land.gateway(session, root, log, name, keys=keys)
        rows = session.sql(f"SELECT split_part(destination, '.', 3), count(*) FROM {log} WHERE gateway = '{name}' "
                           f"AND destination LIKE '{catalog}.{schema}.%' GROUP BY 1").collect()
        have = {r[0]: int(r[1]) for r in rows}
        short = [t for t in tables if have.get(t, 0) < expect]
        rounds.append({"rows": n, "s": round(time.time() - t1, 1), "short": len(short)})
        print(f"{time.strftime('%H:%M:%S', time.gmtime())} landed {n} rows in {rounds[-1]['s']}s; tables short of "
              f"{expect} events: {len(short)}", flush=True)
        if not short or time.time() - t0 > timeout:
            return {"land_s": round(time.time() - t0, 1), "rounds": rounds, "short": short[:20]}
        time.sleep(15)


def rebuilt_counts(session, log: str, name: str, catalog: str, schema: str, tables: list[str], root: str,
                   snaps: dict, batch: int = 100) -> dict:
    """{table: (rows, sum(id), sum(n))}: each table's current rows, its snapshot table (snaps: {table: [snapshot
    table, position]}, the snapshots step's) and the log's changes after it (lfc-log-silver combine.current_sql); a
    table with none yet, from the log alone. `batch` tables a statement."""
    from lfc_change_source import gateway_log as gl
    from lfc_change_source import gateway_staging as gs
    from lfc_change_source.contract import Position
    from lfc_log_silver import combine
    entries = gs.schemas(session, root)
    out = {}

    def rows(t):
        src = gl.from_gateway(name, log, entries[(catalog, schema, t)], f"{catalog}.{schema}.{t}")
        if t not in snaps:
            return src.snapshot_sql()   # from the log alone
        table, pos = snaps[t]
        return combine.current_sql(src, f"SELECT * FROM {table}", Position("gateway_cursor", pos))
    for i in range(0, len(tables), batch):
        parts = [f"SELECT '{t}' AS t, count(*) AS c, sum(id) AS i, sum(n) AS n FROM ({rows(t)})" for t in tables[i:i + batch]]
        for r in session.sql(" UNION ALL ".join(parts)).collect():
            out[r[0]] = (int(r[1]), int(r[2] or 0), int(r[3] or 0))
    return out


def snapshot_tables(session, root: str, name: str, catalog: str, schema: str, tables: list[str], into: str,
                    threads: int = 8) -> dict:
    """Every listed table's newest gateway snapshot copied once into <into>.<table> (lfc-change-source
    intake.gateway), `threads` at once: rows, each table's [snapshot table, position], the tables with none yet."""
    from lfc_change_source import gateway_staging as gs
    from lfc_change_source import intake
    entries = {k: v for k, v in gs.schemas(session, root).items() if k[:2] == (catalog, schema) and k[2] in set(tables)}
    session.sql(f"CREATE SCHEMA IF NOT EXISTS {into}").collect()
    t0 = time.time()

    def one(t):
        try:
            got = intake.gateway(session, gs.Staging(name, root, entries[(catalog, schema, t)]), f"{into}.`{t}`")
            return t, got
        except Exception as e:  # noqa: BLE001  no snapshot in staging yet, or a real error: both reported
            return t, {"error": str(e).splitlines()[0][:200]}
    with ThreadPoolExecutor(threads) as pool:
        got = dict(pool.map(one, [t for t in tables if (catalog, schema, t) in entries]))
    snaps = {t: [v["table"], v["position"].value] for t, v in got.items() if "table" in v}
    return {"snapshots_s": round(time.time() - t0, 1), "snapshot_rows": sum(v.get("rows") or 0 for v in got.values()),
            "snapshot_tables": {**load().get("snapshot_tables", {}), **snaps},   # a rerun's failure keeps the last copy
            "no_snapshot": [t for t in tables if t not in snaps][:20],
            "snapshot_errors": {**{t: "not in the gateway's staging (no schema file yet)" for t in tables if t not in got},
                                **{t: v["error"] for t, v in got.items() if "error" in v}}}


def silver_tables(w, session, root: str, log: str, name: str, catalog: str, schema: str, tables: list[str],
                  n_shape: int, methods: dict | None = None, snapshots: bool = True, threads: int = 16,
                  group_size: int | None = None) -> dict:
    """{table: lfc-log-silver Table}: each table's class from source.shape over n_shape tables (lfc-change-source routing), its method from the class (or chosen: methods {table: routing silver name}), and its snapshot table and
    position (the snapshots step's, in the run's state). Every round passes them: lfc-log-silver rebuilds a table whose
    snapshot table differs from the one it was kept from (silver.renewed), so leaving them out after the first round
    rebuilt each table from the log alone; with them, a round MERGEs from each kept position as before.
    snapshots=False leaves them out (a table never built from a snapshot)."""
    from lfc_change_source import gateway_log as gl
    from lfc_change_source import gateway_staging as gs
    from lfc_change_source.contract import Position
    from lfc_log_silver import silver
    from lfc_routing import routing

    from . import source
    cls = {source.name(i): c for c, (lo, hi) in source.shape(n_shape).items() for i in range(lo, hi + 1)}
    entries = gs.schemas(session, root)
    policy = routing.Policy(shared_log=log, chosen={t: cls[t] for t in tables if t in cls}, silver_chosen=methods or {},
                            **({"shared_group_size": group_size} if group_size else {}))
    routes = routing.plan({t: (0, 0.0) for t in tables}, policy)   # groups for the shared tables

    snaps = load().get("snapshot_tables", {})

    def one(t):
        src = gl.from_gateway(name, log, entries[(catalog, schema, t)], f"{catalog}.{schema}.{t}")
        if not snapshots or t not in snaps:
            return t, silver.from_route(src, routes[t])
        return t, silver.from_route(src, routes[t], snaps[t][0], Position("gateway_cursor", snaps[t][1]))
    with ThreadPoolExecutor(threads) as pool:
        return dict(pool.map(one, tables))


def run_position(session, log: str, name: str):
    """The run's position: the newest cursor of this gateway's change events in the log, read once."""
    from lfc_change_source.contract import Position
    row = session.sql(f"SELECT max(value:cursor.sequence::STRING) FROM {log} WHERE gateway = '{name}'").collect()[0]
    return Position("gateway_cursor", str(row[0] or ""))


def silver_run(w, session, root: str, log: str, name: str, catalog: str, schema: str, tables: list[str], target: str,
               threads: int, first: bool, n_shape: int, methods: dict | None = None,
               group_size: int | None = None) -> dict:
    """A silver round, each table by its class's method (lfc-log-silver silver_round.run). Timings by method."""
    from lfc_log_silver import silver, silver_round
    t0 = time.time()
    ts = silver_tables(w, session, root, log, name, catalog, schema, tables, n_shape, methods, snapshots=True,
                       threads=threads, group_size=group_size)
    prep = time.time() - t0
    to = run_position(session, log, name)
    session.sql(f"CREATE SCHEMA IF NOT EXISTS {target}")
    t0 = time.time()
    got = silver_round.run(session, ts, target, to, threads, first)
    return {"silver_run_s": round(time.time() - t0, 1), "silver_prep_s": round(prep, 1), "silver_run_to": to.value,
            "silver_run": got}


def auto_cdc_pipelines(w, session, root: str, logs: list[str], name: str, catalog: str, schema: str, tables: list[str],
                       target_catalog: str, target_schema: str, folder: str, package: str, n_shape: int,
                       methods: dict | None = None) -> list:
    """A continuous serverless pipeline per 999 auto_cdc tables (lfc-log-silver pipelines/auto_cdc_from_log.py), its
    table list uploaded to the workspace folder: the pipeline ids."""
    from lfc_change_source import jobs, pipeline
    from lfc_log_silver import silver
    ts = silver_tables(w, session, root, logs[0], name, catalog, schema, tables, n_shape, methods)
    ids = []
    for i, part in enumerate(silver.auto_cdc_tables({t: x for t, x in ts.items() if x.method == "auto_cdc"})):
        path = f"{folder}/auto_cdc_tables_{name}_{i}.json"
        api = Rest.of(w)
        jobs.upload_file(api, path, json.dumps(part).encode())
        ids.append(pipeline.create(api, {
            "name": f"{name}-auto-cdc-{i}", "catalog": target_catalog, "schema": target_schema, "serverless": True,
            "continuous": True, "libraries": [{"file": {"path": f"{folder}/auto_cdc_from_log.py"}}],
            "configuration": {"cdc.logs": ",".join(logs), "cdc.tables": path, "cdc.package": package}}, view_group=None))
    return ids


def log_counts(session, log: str, name: str, catalog: str, schema: str) -> dict:
    """{table: change events in the log} for one gateway's tables (snapshot rows left out)."""
    rows = session.sql(f"SELECT split_part(destination, '.', 3), count(*) FROM {log} WHERE gateway = '{name}' AND "
                       f"operation NOT IN ('read', 'resolved') AND destination LIKE '{catalog}.{schema}.%' "
                       "GROUP BY 1").collect()
    return {r[0]: int(r[1]) for r in rows}


def silver_counts(session, target: str, tables: list[str], batch: int = 100) -> dict:
    """{table: (rows, sum(id), sum(n))} of each silver table (a view, a MERGE table or an AUTO CDC table)."""
    out = {}
    for i in range(0, len(tables), batch):
        q = " UNION ALL ".join(f"SELECT '{t}', count(*), sum(id), sum(n) FROM {target}.`{t}`" for t in tables[i:i + batch])
        out.update({r[0]: (int(r[1]), int(r[2] or 0), int(r[3] or 0)) for r in session.sql(q).collect()})
    return out


def shaped_round(w, session, src_json: str, db: str, root: str, log: str, name: str, catalog: str, schema: str,
                 tables: list[str], target: str, threads: int, n_shape: int, rnd: int, slow_fraction: float,
                 fast_k: int, chosen: dict, timeout: int = 1800, group_size: int | None = None) -> dict:
    """One shaped round, each step timed: the source's changes (lfc_gateway_control.source, through its contract file),
    every changed table's events in the log, silver (silver_run), the AUTO CDC tables equal to the source, and every
    silver table checked."""
    from . import source
    src = source.Source(src_json)
    plan = source.round_plan(n_shape, rnd, slow_fraction, fast_k)
    want = {source.name(x): ev for cls in plan.values() for x, ev in cls.items()}
    before = log_counts(session, log, name, catalog, schema)
    out = {"changed": {c: len(t) for c, t in plan.items()}}
    t0 = time.time()
    source.changes_shaped(src, db, n_shape, rnd, slow_fraction, fast_k)
    out["changes_s"] = round(time.time() - t0, 1)
    t1 = time.time()
    last = None
    while True:   # every changed table has new events, and the log stopped growing between two polls (a delete of an
        have = log_counts(session, log, name, catalog, schema)   # id a small table lacks adds no event)
        short = [t for t in want if have.get(t, 0) <= before.get(t, 0)]
        if (not short and have == last) or time.time() - t1 > timeout:
            break
        last = have
        time.sleep(5)
    out["to_log_s"] = round(time.time() - t1, 1)
    out["log_short"] = short[:10]
    t2 = time.time()
    run = silver_run(w, session, root, log, name, catalog, schema, tables, target, threads, False, n_shape, chosen,
                     group_size)
    out["silver"] = run["silver_run"]
    out["silver_s"] = round(time.time() - t2, 1)
    out["silver_prep_s"] = run["silver_prep_s"]
    nums = [int(t[1:]) for t in tables]
    truth = source.counts(src, db, min(nums), max(nums))
    auto_set = silver_tables_methods(w, session, root, log, name, catalog, schema, tables, n_shape, chosen, "auto_cdc")
    auto = [t for t in tables if t in auto_set]
    t3 = time.time()
    while auto:
        got = silver_counts(session, target, auto)
        behind = [t for t in auto if got.get(t) != truth.get(t)]
        if not behind or time.time() - t3 > timeout:
            break
        time.sleep(10)
    out["auto_cdc_s"] = round(time.time() - t3, 1)
    got = silver_counts(session, target, tables)
    bad = [t for t in tables if got.get(t) != truth.get(t)]
    out["check"] = f"{len(tables) - len(bad)}/{len(tables)} silver tables equal the source"
    out["check_bad"] = bad[:10]
    out["end_to_end_s"] = round(time.time() - t0, 1)
    return out


def silver_tables_methods(w, session, root, log, name, catalog, schema, tables, n_shape, chosen, method) -> set:
    """The tables whose method is `method`, by their class and any chosen method (no staging reads)."""
    from lfc_log_silver import silver
    from lfc_routing import routing

    from . import source
    cls = {source.name(i): c for c, (lo, hi) in source.shape(n_shape).items() for i in range(lo, hi + 1)}
    policy = routing.Policy(shared_log=log, chosen={t: cls[t] for t in tables if t in cls}, silver_chosen=chosen or {})
    routes = routing.plan({t: (0, 0.0) for t in tables}, policy)
    return {t for t in tables if silver.FROM_ROUTE[routes[t].silver][0] == method}


def methods(spec: str) -> dict:
    """t00001=auto_cdc,t00438=view -> {table: method}."""
    return dict(x.split("=", 1) for x in spec.split(",") if "=" in x)


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description="A gateway with lfc_gateway_control at scale: task, snapshots, landing, check")
    ap.add_argument("step", choices=["task", "snapshot", "snapshots", "land", "check", "silver-run",
                                     "auto-cdc-pipelines", "round", "keys"])
    ap.add_argument("--group-size", type=int, help="silver-run, round: tables a shared group (routing's default if unset)")
    ap.add_argument("--round", type=int, default=1, help="round: the shaped round's number")
    ap.add_argument("--slow-fraction", type=float, default=0.02, help="round: slow tables changed a round")
    ap.add_argument("--fast-k", type=int, default=1, help="round: a fast table's events, x 20")
    ap.add_argument("--silver-method", default="", help="silver-run, auto-cdc-pipelines: a table's method chosen "
                                                         "instead of its class's (t00001=auto_cdc,t00438=view)")
    ap.add_argument("--first", action="store_true", help="silver-run: build the merged tables and create the views")
    ap.add_argument("--shape", type=int, help="silver-run: the n source.shape was made with (each table's class)")
    ap.add_argument("--folder", help="auto-cdc-pipelines: the workspace folder with auto_cdc_from_log.py and the package")
    ap.add_argument("--silver", help="silver-run, auto-cdc-pipelines: the silver schema, quoted (`catalog`.`schema`)")
    ap.add_argument("--profile", required=True, help="the workspace's CLI profile (on the laptop; never chosen for you)")
    ap.add_argument("--gateway", required=True)
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--schema", required=True)
    ap.add_argument("--tables", required=True, help="t00001-t00100, or a comma list")
    ap.add_argument("--applier", help="add to this applier's task, and snapshot its listed tables again (default: a new "
                                      "applier id, or the one of this run's last task)")
    ap.add_argument("--timeout", type=int, default=3600)
    ap.add_argument("--warehouse", help="land, check: a SQL warehouse")
    ap.add_argument("--log", help="land, check: the change log table, quoted")
    ap.add_argument("--name", default="gw", help="land, check: the gateway's name in the log")
    ap.add_argument("--expect", type=int, default=1, help="land: events a table must have in the log")
    ap.add_argument("--snapshot-schema", help="snapshots: where each table's snapshot table goes, quoted "
                                            "(default `<catalog>`.`<schema>_snap`)")
    ap.add_argument("--threads", type=int, default=8, help="snapshots: copies at once (one per table)")
    ap.add_argument("--source-json", help="check, round: the source's contract file (lfc-source-contract); the "
                                          "database is --catalog")
    a = ap.parse_args(argv)
    w = Rest.connect(a.profile)
    root = g.staging_root(w, a.gateway)
    tables = table_names(a.tables)
    if a.step == "task":
        aid, ms = write_task(w, root, a.catalog, a.schema, tables, a.applier or load().get("applier"))
        save(applier=aid, task_ms=ms, tables=a.tables)
        print(f"task for {len(tables)} tables, applier {aid}, written {time.strftime('%H:%M:%S', time.gmtime(ms / 1000))}")
        return
    if a.step in ("snapshots", "land", "check", "silver-run", "auto-cdc-pipelines", "round", "keys"):
        from lfc_change_source.engine import Warehouse
        session = Warehouse(a.warehouse, w)
        if a.step == "keys":   # rows landed before keys were filled in (lfc-change-source land.backfill_keys)
            from lfc_change_source import gateway_staging as gs
            from lfc_change_source import land
            t0 = time.time()
            n = land.backfill_keys(session, a.log, a.name, land.gateway_keys(gs.schemas(session, root)))
            print(json.dumps({"keys_filled": n, "keys_s": round(time.time() - t0, 1)}))
            return
        if a.step == "round":
            r = shaped_round(w, session, a.source_json, a.catalog, root, a.log, a.name, a.catalog, a.schema, tables,
                             a.silver, a.threads, a.shape or len(tables), a.round, a.slow_fraction, a.fast_k,
                             methods(a.silver_method), a.timeout, a.group_size)
            print(json.dumps(r))
            save(**{f"round_{a.round}": r})
            return
        if a.step == "silver-run":
            r = silver_run(w, session, root, a.log, a.name, a.catalog, a.schema, tables, a.silver, a.threads, a.first,
                           a.shape or len(tables), methods(a.silver_method), a.group_size)
            print(json.dumps(r))
            save(**r)
            return
        if a.step == "auto-cdc-pipelines":
            cat, sch = [x.strip("`") for x in a.silver.split("`.`")]
            ids = auto_cdc_pipelines(w, session, root, [x.strip() for x in a.log.split(",")], a.name, a.catalog,
                                     a.schema, tables, cat, sch, a.folder, a.folder, a.shape or len(tables),
                                     methods(a.silver_method))
            print(json.dumps({"auto_cdc_pipelines": ids}))
            save(auto_cdc_pipelines=ids)
            return
        if a.step == "snapshots":
            r = snapshot_tables(session, root, a.name, a.catalog, a.schema, tables,
                                a.snapshot_schema or f"`{a.catalog}`.`{a.schema}_snap`", a.threads)
            print(f"snapshots: {len(tables) - len(r['snapshot_errors'])} of {len(tables)} tables into snapshot tables "
                  f"({r['snapshot_rows']} rows) in {r['snapshots_s']}s"
                  + "".join(f"\n  {t}: {e}" for t, e in list(r["snapshot_errors"].items())[:10]))
            save(**r)
            sys.exit(1 if r["no_snapshot"] else 0)
        if a.step == "land":
            r = land_until(session, root, a.log, a.name, a.catalog, a.schema, tables, a.expect, a.timeout)
            save(**r)
            sys.exit(1 if r["short"] else 0)
        t0 = time.time()
        got = rebuilt_counts(session, a.log, a.name, a.catalog, a.schema, tables, root, load().get("snapshot_tables", {}))
        from . import source
        nums = [int(t[1:]) for t in tables]
        want = source.counts(source.Source(a.source_json), a.catalog, min(nums), max(nums))
        bad = [t for t in tables if got.get(t) != want.get(t)]
        print(f"check {len(tables) - len(bad)}/{len(tables)} tables equal the source in {time.time() - t0:.0f}s"
              + (f"; differ: {bad[:10]} e.g. {bad[0]} rebuilt {got.get(bad[0])} source {want.get(bad[0])}" if bad else ""))
        save(check_s=round(time.time() - t0, 1), check_bad=bad[:20])
        sys.exit(1 if bad else 0)
    from lfc_change_source import gateway_staging as gs
    from lfc_change_source.engine import Warehouse
    t0, ids = time.time(), {}
    while True:
        if len(ids) < len(tables):   # a table's schema file appears once the gateway has started on it
            ent = gs.schemas(Warehouse(a.warehouse, w), root)
            ids = {t: ent[(a.catalog, a.schema, t)]["id"] for t in tables if (a.catalog, a.schema, t) in ent}
        done = snapshot_done(w, root, ids, requested(w, root, a.catalog, a.schema))
        print(f"{time.strftime('%H:%M:%S', time.gmtime())} snapshots in staging {len(done)}/{len(tables)} "
              f"(schema files {len(ids)}), {time.time() - t0:.0f}s into the watch", flush=True)
        if len(done) == len(tables) or time.time() - t0 > a.timeout:
            save(snapshot_done=len(done), snapshot_watch_s=round(time.time() - t0, 1))
            sys.exit(0 if len(done) == len(tables) else 1)
        time.sleep(30)


if __name__ == "__main__":
    main()
