"""live_flowthrough_gateway.py: FlowThrough's routing steps 1 to 4 through a gateway of ours on a source that is already
set up for change capture (its UC connection): introspection (remote_query on the warehouse), a cdc_request whose
producer is a GatewayProducer (the gateway made or reused, our task with every table), landing its change files and
copying its own snapshots (the transport method: the gateway snapshots each new table, so no second read), then a
classify round. The gateway keeps running (stop it with --stop). Not an offline test.

    python3 -I live_flowthrough_gateway.py --profile <p> --warehouse <id> --schema <s> --connection <uc conn> \
        --database <db> --src-schema <schema> [--catalog <c>] [--gateway-prefix lfc-gw] [--stop]
"""
import argparse
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
for _s in ("lfc-gateway-control", "lfc-fanin", "lfc-rest", "lfc-change-source", "lfc-pipeline-watch",
           "lfc-source-contract", "lfc-source-catalog", "lfc-log-silver", "lfc-medallion", "lfc-routing"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", _s, "scripts"))

from lfc_change_source import gateway_staging as gs  # noqa: E402
from lfc_change_source import intake  # noqa: E402
from lfc_change_source import pipeline  # noqa: E402
from lfc_change_source.engine import Warehouse  # noqa: E402
from lfc_change_source.producer import Spec  # noqa: E402
from lfc_gateway_control import gateway_task as g  # noqa: E402
from lfc_gateway_control.producer import GatewayProducer  # noqa: E402
from lfc_routing import provisional, rounds, tables  # noqa: E402
from lfc_rest import Rest, target_catalog  # noqa: E402
from lfc_source_catalog import history  # noqa: E402


def main(argv=None):
    ap = argparse.ArgumentParser(description="FlowThrough steps 1 to 4 through a gateway of ours (live)")
    ap.add_argument("--profile", required=True, help="the workspace's CLI profile (on the laptop; never chosen for you)")
    ap.add_argument("--warehouse", required=True)
    ap.add_argument("--catalog", help="the destination catalog (default: the workspace's target catalog)")
    ap.add_argument("--schema", required=True)
    ap.add_argument("--connection", required=True, help="the source's UC connection")
    ap.add_argument("--database", required=True, help="the source database")
    ap.add_argument("--src-schema", required=True, help="the source schema")
    ap.add_argument("--gateway-prefix", default="lfc-gw", help="the gateway's name starts with this")
    ap.add_argument("--stop", action="store_true", help="stop the gateway (kept) and exit")
    a = ap.parse_args(argv)
    w = Rest.connect(a.profile)
    CAT, SCH, CONN = target_catalog(w, a.catalog), a.schema, a.connection
    DB, SRC_SCHEMA = a.database, a.src_schema
    S = f"`{CAT}`.`{SCH}`"
    LOG = f"{S}.cdc_log"
    NAME = f"{a.gateway_prefix}-{SCH.replace('_', '-')}-gw"
    wh = Warehouse(a.warehouse, w)
    q = lambda s: wh.sql(s).collect()  # noqa: E731

    def make(spec):
        return GatewayProducer(spec, w, wh, CONN, CAT, SCH, DB)

    if a.stop:
        make(Spec(NAME, LOG, ())).stop()
        return print("gateway stopped (kept)")
    q(f"CREATE SCHEMA IF NOT EXISTS {S}")
    for stmt in history.ddl(S) + provisional.ddl(S) + tables.ddl(S) + rounds.ddl(S):
        q(stmt)
    nxt = lambda t, col="n": int(q(f"SELECT coalesce(max({col}), 0) + 1 FROM {S}.{t}")[0][0])  # noqa: E731
    # 1. introspection
    n = nxt(history.REQUEST)
    q(f"INSERT INTO {S}.{history.REQUEST} VALUES ({n}, '{CONN}', 'sqlserver', '{DB}', '{SRC_SCHEMA}', 'live', "
      "current_timestamp(), 'flowthrough gateway')")
    r = history.run_pending(wh, S, via="remote_query")
    print("1 introspection:", [(x["run"], x["status"], x["tables"], x["changes"]) for x in r], flush=True)
    # 2. provisional change capture through our gateway
    n = nxt(provisional.REQUEST)
    q(f"INSERT INTO {S}.{provisional.REQUEST} VALUES ({n}, '{CONN}', '{LOG}', '{NAME}', 'live', current_timestamp(), "
      "'every table')")
    c = provisional.run_cdc_requests(wh, S, make=make, running=lambda src: None)
    print("2 cdc:", [(x["action"], x["status"], x.get("tables"), x.get("error")) for x in c], flush=True)
    p = make(Spec(NAME, LOG, tuple(provisional.tables_of(history.latest(wh, S, CONN)[0], SRC_SCHEMA))))
    p.gateway_id = pipeline.find(w, NAME)[0]
    root = g.staging_root(w, p.gateway_id)
    # 3. its own snapshots copied (once each), and its change files landed, until every table has a snapshot
    snaps, t0 = {}, time.time()
    while time.time() - t0 < 1800:
        try:
            entries = {k: v for k, v in gs.schemas(wh, root).items() if k[0] == DB and k[1] == SRC_SCHEMA}
        except Exception as e:  # noqa: BLE001  no schema files yet
            entries = {}
            print("  waiting:", str(e)[:120], flush=True)
        for k, e in entries.items():
            if k[2] in snaps:
                continue
            try:
                st = gs.Staging(NAME, root, e)
                got = intake.gateway(wh, st, f"{S}.`snap_{k[2]}`")
                snaps[k[2]] = (got["table"], got["rows"], got["position"].value)
                print(f"  snapshot {k[2]}: {got['rows']} rows at {got['position'].value}", flush=True)
            except Exception as x:  # noqa: BLE001  not written yet
                if "PATH_NOT_FOUND" not in str(x) and "UNABLE_TO_INFER" not in str(x) and "No such" not in str(x):
                    print(f"  {k[2]}: {str(x)[:160]}", flush=True)
        landed = p.land()
        want = {t["name"] for t in history.latest(wh, S, CONN)[0]["tables"]}
        print(f"  landed {landed} rows; snapshots {sorted(snaps)} of {sorted(want)}", flush=True)
        if want <= set(snaps):
            break
        time.sleep(30)
    print("3 snapshots:", json.dumps(snaps), flush=True)
    dests = q(f"SELECT destination, count(*) FROM {LOG} GROUP BY 1 ORDER BY 1")
    print("  log:", [(d[0], d[1]) for d in dests], flush=True)
    # 4. a classify round: twice, a minute apart, so the log's rate shows
    prefix = f"{DB}.{SRC_SCHEMA}."
    for i in range(2):
        it = nxt("routing_iteration")
        q(f"INSERT INTO {S}.routing_iteration VALUES ({it}, 'live', current_timestamp(), 'round')")
        p.land()
        plan = rounds.run_round(wh, S, {CONN: {"log": LOG, "prefix": prefix}})
        print(f"4 round {plan['round']}:", flush=True)
        for t, x in sorted(plan["tables"].items()):
            print(f"  {t}: {x['role']}, {x['route']['class']}, {x['route']['silver']}, key {x['key']}", flush=True)
        if i == 0:
            time.sleep(60)
    print("the gateway keeps running: --stop stops it")


if __name__ == "__main__":
    main()
