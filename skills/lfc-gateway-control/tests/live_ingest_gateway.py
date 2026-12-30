"""live_ingest_gateway.py: FlowThrough's routing steps 6 and 7 through a gateway, after live_flowthrough_gateway.py on
the same schema: an override gives one table a log of its own, a round puts it in the plan, an ingestion_start row
carries the plan out (lfc_routing.ingest): each log's tables landed into it (the split is the landing's filter), the
gateway's snapshots copied and recorded, and each table's snapshot kept or taken. Checked: the moved table's changes
in its log, none of its new changes in the shared log after the split, the other tables' in the shared log, and every
snapshot kept (taken once, by the gateway). Not an offline test.

    python3 -I live_ingest_gateway.py --profile <p> --warehouse <id> --schema <s> --connection <uc conn> \
        --database <db> --src-schema <schema> [--move dtix] [--catalog <c>] [--gateway-prefix lfc-gw]
"""
import argparse
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
for _s in ("lfc-gateway-control", "lfc-fanin", "lfc-rest", "lfc-change-source", "lfc-pipeline-watch",
           "lfc-source-contract", "lfc-source-catalog", "lfc-log-silver", "lfc-medallion", "lfc-routing"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", _s, "scripts"))

from lfc_change_source.engine import Warehouse  # noqa: E402
from lfc_change_source.producer import Spec  # noqa: E402
from lfc_gateway_control.producer import GatewayProducer  # noqa: E402
from lfc_routing import ingest, provisional, rounds, snapshots  # noqa: E402
from lfc_rest import Rest, target_catalog  # noqa: E402
from lfc_source_catalog import history  # noqa: E402


def main(argv=None):
    ap = argparse.ArgumentParser(description="FlowThrough steps 6 and 7 through a gateway (live)")
    ap.add_argument("--profile", required=True, help="the workspace's CLI profile (on the laptop; never chosen for you)")
    ap.add_argument("--warehouse", required=True)
    ap.add_argument("--catalog", help="the destination catalog (default: the workspace's target catalog)")
    ap.add_argument("--schema", required=True)
    ap.add_argument("--connection", required=True)
    ap.add_argument("--database", required=True)
    ap.add_argument("--src-schema", required=True)
    ap.add_argument("--move", default="dtix", help="the table given its own log")
    ap.add_argument("--gateway-prefix", default="lfc-gw")
    a = ap.parse_args(argv)
    w = Rest.connect(a.profile)
    CAT, SCH, CONN = target_catalog(w, a.catalog), a.schema, a.connection
    DB, SRC, MOVE = a.database, a.src_schema, a.move
    S = f"`{CAT}`.`{SCH}`"
    LOG, NEW = f"{S}.cdc_log", f"{S}.`cdc_log_{MOVE}`"
    NAME = f"{a.gateway_prefix}-{SCH.replace('_', '-')}-gw"
    PREFIX = f"{DB}.{SRC}."
    wh = Warehouse(a.warehouse, w)
    q = lambda s: wh.sql(s).collect()  # noqa: E731
    for stmt in ingest.ddl(S) + snapshots.ddl(S):
        q(stmt)
    tables_ = tuple(provisional.tables_of(history.latest(wh, S, CONN)[0], SRC))
    p = GatewayProducer(Spec(NAME, LOG, tables_), w, wh, CONN, CAT, SCH, DB)
    nxt = lambda t: int(q(f"SELECT coalesce(max(n), 0) + 1 FROM {S}.{t}")[0][0])  # noqa: E731
    ok = True
    q(f"UPDATE {S}.routing_decisions SET override_log = '{NEW}', note = 'its own log (live_ingest_gateway)', "
      f"`by` = 'live', at = current_timestamp() WHERE tbl = '{MOVE}'")
    q(f"INSERT INTO {S}.routing_iteration VALUES ({nxt('routing_iteration')}, 'live', current_timestamp(), 'split {MOVE}')")
    plan = rounds.run_round(wh, S, {CONN: {"log": LOG, "prefix": PREFIX}})
    print(f"round {plan['round']}: {MOVE} log {plan['tables'][MOVE]['route']['log']}", flush=True)
    ok &= plan["tables"][MOVE]["route"]["log"] == NEW
    q(f"INSERT INTO {S}.{ingest.REQUEST} VALUES ({nxt(ingest.REQUEST)}, '{CONN}', 'live', current_timestamp(), 'confirmed')")
    before = {r[0]: r[1] for r in q(f"SELECT destination, count(*) FROM {LOG} GROUP BY 1")}
    runs = ingest.run_ingestion(wh, S, CONN, p, shared_log=LOG, prefix=PREFIX, snapshot_schema=S)
    r = runs[-1]
    print("ingestion:", r["status"], r.get("error"), flush=True)
    print(" logs:", {k: v["tables"] for k, v in (r.get("logs") or {}).items()}, flush=True)
    print(" snapshots:", {t: (v["keep"], v["why"][:60]) for t, v in (r.get("snapshots") or {}).items()}, flush=True)
    ok &= r["status"] == "ok" and all(v["keep"] for v in r["snapshots"].values())
    time.sleep(90)   # the demo's DML goes on: a later landing round, after the split
    p.land(LOG, [PREFIX + t.split(".", 1)[1] for t in tables_ if t.split(".", 1)[1] != MOVE])   # tables_: schema.table
    p.land(NEW, [PREFIX + MOVE])
    after = {r[0]: r[1] for r in q(f"SELECT destination, count(*) FROM {LOG} GROUP BY 1")}
    moved = int(q(f"SELECT count(*) FROM {NEW} WHERE destination = '{PREFIX}{MOVE}'")[0][0])
    grew = {d: after.get(d, 0) - before.get(d, 0) for d in after}
    checks = {f"{MOVE}'s changes in its own log": moved > 0,
              f"{MOVE}'s new changes not in the shared log": grew.get(PREFIX + MOVE, 0) == 0,
              "the other tables' new changes in the shared log": any(v > 0 for d, v in grew.items() if not d.endswith(MOVE))}
    print(" grew in the shared log:", grew, f"{MOVE} in its log: {moved}", flush=True)
    for k, v in checks.items():
        print(("ok   " if v else "FAIL ") + k, flush=True)
        ok &= v
    print("ALL OK" if ok else "MISMATCH")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
