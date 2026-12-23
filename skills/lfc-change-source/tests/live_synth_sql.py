"""live_synth_sql.py: synth_sql on a warehouse against synth.py and itself. A schema's tables (few rows each), a few
sources: (1) each source's snapshot files read back by intake.shared_files equal expected_sql at round 0; (2) two
rounds' events in a change log: each event, its typed row given to synth.debezium, is synth's event (key, after, op,
change_lsn, ts_ns); (3) the log's events per table, source and operation are what round_sql planned; (4) the same events
as one gateway's change files (synth_source.GatewayStaging), landed (land.gateway_keyed) and read by column id
(gateway_log), equal each event's typed row, both ways. Not an offline test.

    PROFILE=<p> CATALOG=<c> SCHEMA=<scratch> SCHEMA_YAML=<statschema schema.yaml> [NSRC=3] [ROWS=40] \
        python3 -I live_synth_sql.py
"""
import datetime as dt
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
for s in ("lfc-change-source", "lfc-rest"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", s, "scripts"))
import yaml
from lfc_change_source import intake, synth, synth_sql
from lfc_change_source.engine import Warehouse
from lfc_rest import Rest

LOG_COLUMNS = ("target_table STRING, destination STRING, partition INT, operation STRING, idempotency_key STRING, "
               "key VARIANT, value VARIANT, source_position VARIANT, headers VARIANT")


def main() -> int:
    api = Rest.connect(os.environ["PROFILE"])
    wh = Warehouse.pick(api)
    cat, sch = os.environ["CATALOG"], os.environ["SCHEMA"]
    S, vol = f"`{cat}`.`{sch}`", f"/Volumes/{cat}/{sch}/v"
    with open(os.environ["SCHEMA_YAML"]) as f:
        tables = {t["name"]: t["columns"] for t in yaml.safe_load(f)["tables"]}
    n, rows = int(os.environ.get("NSRC", "3")), int(os.environ.get("ROWS", "40"))
    spec = synth_sql.Spec(tables, {t: rows for t in tables}, [f"mssql1.tpce.tpce{i}" for i in range(1, n + 1)])
    q = lambda x: wh.sql(x).collect()
    q(f"CREATE SCHEMA IF NOT EXISTS {S} COMMENT 'synth_sql live check, safe to drop'")
    q(f"CREATE VOLUME IF NOT EXISTS {S}.v")
    bad, t0 = [], time.time()
    for t, tcols in tables.items():   # (1) snapshot files, read back as the shared snapshot reads them
        for i, p in enumerate(spec.sources):
            q(synth_sql.snapshot_sql(spec, t, i, f"{vol}/{t}/{p}"))
        cols = [{"name": c["name"], "type": synth_sql.db_type(c)} for c in tcols]
        intake.shared_files(wh, f"{vol}/{t}", "parquet", f"{S}.`snap_{t}`", cols, sources=spec.sources)
    print(f"[1] snapshot files written and read: {len(tables)} tables x {n} sources, {int(time.time() - t0)}s", flush=True)
    ev, log = f"{S}._synth_events", f"{S}.cdc_log"
    q(f"DROP TABLE IF EXISTS {ev}")
    q(f"CREATE OR REPLACE TABLE {log} ({LOG_COLUMNS})")
    for r in (1, 2):
        for x in synth_sql.round_sql(spec, r, ev):
            q(x)
        for t in tables:
            q(synth_sql.log_sql(spec, t, ev, r, log))
    for t, tcols in tables.items():   # (1) the snapshot against the expected state at T
        exp = synth_sql.expected_sql(spec, t, ev, 0)
        names = ", ".join(synth_sql._q(c["name"]) for c in tcols)
        d = q(f"SELECT (SELECT count(*) FROM (SELECT _source, {names} FROM {S}.`snap_{t}` EXCEPT ALL "
              f"SELECT _source, {names} FROM ({exp}))), (SELECT count(*) FROM (SELECT _source, {names} FROM ({exp}) "
              f"EXCEPT ALL SELECT _source, {names} FROM {S}.`snap_{t}`))")[0]
        if d[0] or d[1]:
            bad.append(f"snapshot {t}: {d[0]} rows only in the files, {d[1]} only expected")
    print(f"[1] snapshot equals expected at T: {len(tables) - len([b for b in bad if b.startswith('snapshot')])} of "
          f"{len(tables)} tables", flush=True)
    checked = 0
    for t, cols in tables.items():   # (2) each event against synth.debezium of its typed row
        names = ", ".join(f"unix_micros(CAST(r.{synth_sql._q(c['name'])} AS TIMESTAMP))" if c["type"] == "timestamp"
                          else f"r.{synth_sql._q(c['name'])}" for c in cols)   # a result's timestamp: milliseconds only
        got = q(f"SELECT e.operation, e.n, l.key::string, l.value::string, {names} FROM {ev} e "
                f"JOIN {log} l ON l.destination = concat(element_at(array({', '.join(synth_sql._lit(p) for p in spec.sources)}), e.src + 1), '.', e.tbl) "
                f"AND l.value:ts_ns::BIGINT = e.n, LATERAL (SELECT {synth_sql.row_sql(spec, t, 'e.src', 'e.k', 'e.ver')}) r "
                f"WHERE e.tbl = '{t}' ORDER BY e.n LIMIT 12")
        for row in got:
            op, pos, key, val = row[0], int(row[1]), json.loads(row[2]), json.loads(row[3])
            typed = {c["name"]: (dt.datetime(1970, 1, 1) + dt.timedelta(microseconds=int(x)))
                     if c["type"] == "timestamp" and x is not None else x for c, x in zip(cols, row[4:])}
            dest = f"{val['source']['name']}.{val['source']['db']}.{val['source']['schema']}.{t}"
            wk, wv = synth.debezium(spec.engine, dest, op, typed, cols, pos)
            wv["source"].pop("snapshot", None)
            val["source"].pop("snapshot", None)
            if (key, val["after"], val["op"], val["source"]["change_lsn"], val["ts_ns"]) != (
                    json.loads(json.dumps(wk, default=str)), json.loads(json.dumps(wv["after"], default=str)),
                    wv["op"], wv["source"]["change_lsn"], wv["ts_ns"]):
                bad.append(f"event {t} {op} at {pos}: {json.dumps(val)[:300]} vs {json.dumps(wv, default=str)[:300]}")
            checked += 1
    print(f"[2] {checked} events compared with synth.debezium", flush=True)
    plan = {(r[0], r[1]): int(r[2]) for r in q(f"SELECT tbl, operation, count(*) FROM {ev} GROUP BY 1, 2")}
    landed = {(r[0], r[1]): int(r[2]) for r in q(f"SELECT substring_index(destination, '.', -1), operation, count(*) "
                                                  f"FROM {log} GROUP BY 1, 2")}
    if plan != landed:
        bad.append(f"events planned vs in the log differ: {sorted(set(plan.items()) ^ set(landed.items()))[:6]}")
    print(f"[3] events by table and operation: {sum(plan.values())} planned, {sum(landed.values())} in the log", flush=True)
    # (4) the same events as one gateway's change files in its staging, landed (land.gateway_keyed) and read back
    # by column id (gateway_log): each event's typed row is row_sql's, both ways
    from lfc_change_source import gateway_log, land
    from lfc_change_source.synth_source import GatewayStaging, SynthSource
    gspec = synth_sql.Spec(tables, spec.rows, [p.split(".", 1)[1] for p in spec.sources])   # <database>.<schema>
    q(f"CREATE VOLUME IF NOT EXISTS {S}.gw1")
    root, glog = f"/Volumes/{cat}/{sch}/gw1/synth-gw-1", f"{S}.cdc_log_gw"
    api.rm_tree(root, keep=True)
    staging = GatewayStaging({"synth-gw-1": (root, list(range(n)))}, put=api.upload)
    src = SynthSource(gspec, ev, run=q, rows=q)
    staging.setup(src)
    for r in (1, 2):
        staging.write(src, r)
    q(f"DROP TABLE IF EXISTS {glog}")
    land.gateway_keyed(wh, root, glog, "synth-gw-1")
    same = 0
    for t, tcols in tables.items():
        for i, p in enumerate(gspec.sources):
            g = gateway_log.from_gateway("synth-gw-1", glog, synth_sql.gateway_entry(gspec, t, i), f"{p}.{t}")
            names = ", ".join(synth_sql._q(c["name"]) for c in tcols)
            got = (f"SELECT value:cursor.sequence::STRING AS seq, {', '.join(g.column_exprs())} FROM {glog} "
                   f"WHERE destination = '{p}.{t}'")
            want = (f"SELECT lpad(CAST(e.n AS STRING), 20, '0') AS seq, r.* FROM {ev} e, LATERAL (SELECT "
                    f"{synth_sql.row_sql(gspec, t, 'e.src', 'e.k', 'e.ver')}) r WHERE e.tbl = '{t}' AND e.src = {i}")
            d = q(f"SELECT (SELECT count(*) FROM (SELECT seq, {names} FROM ({got}) EXCEPT ALL SELECT seq, {names} FROM "
                  f"({want}))), (SELECT count(*) FROM (SELECT seq, {names} FROM ({want}) EXCEPT ALL SELECT seq, {names} "
                  f"FROM ({got})))")[0]
            if d[0] or d[1]:
                bad.append(f"gateway {t} source {i}: {d[0]} rows only landed, {d[1]} only in the events")
            else:
                same += 1
    print(f"[4] gateway change files landed and read by column id: {same} of {len(tables) * n} table-sources "
          f"equal to the events' rows", flush=True)
    for b in bad[:20]:
        print("BAD", b)
    print("RESULT", "PASS" if not bad else f"FAIL ({len(bad)})")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
