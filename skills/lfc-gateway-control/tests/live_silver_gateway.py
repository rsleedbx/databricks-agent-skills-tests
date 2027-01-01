"""live_silver_gateway.py: FlowThrough's routing step 8 through a gateway, after live_ingest_gateway.py on the same
schema: silver from the latest plan (lfc_log_silver.planned: each table on the log the plan names, its cell, its
gateway snapshot), two rounds with a landing before each. Checked each round: every table's silver equals its
snapshot and its log's changes (combine.current_sql, both ways); shown beside it, the source's row count now through
its connection (the demo's DML goes on, so a small difference). Not an offline test.

    python3 -I live_silver_gateway.py --profile <p> --warehouse <id> --schema <s> --connection <uc conn> \
        --database <db> --src-schema <schema> [--catalog <c>] [--gateway-prefix lfc-gw]
"""
import argparse
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
for _s in ("lfc-gateway-control", "lfc-fanin", "lfc-rest", "lfc-change-source", "lfc-pipeline-watch",
           "lfc-source-contract", "lfc-source-catalog", "lfc-log-silver", "lfc-medallion", "lfc-routing"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", _s, "scripts"))

from lfc_change_source import gateway_staging as gs  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_change_source.engine import Warehouse  # noqa: E402
from lfc_change_source.gateway_log import from_gateway  # noqa: E402
from lfc_change_source.producer import Spec  # noqa: E402
from lfc_gateway_control import gateway_task as g  # noqa: E402
from lfc_gateway_control.producer import GatewayProducer  # noqa: E402
from lfc_log_silver import combine, planned  # noqa: E402
from lfc_routing import ingest, provisional, snapshots  # noqa: E402
from lfc_rest import Rest, target_catalog  # noqa: E402
from lfc_source_catalog import history  # noqa: E402


def main(argv=None):
    ap = argparse.ArgumentParser(description="FlowThrough step 8 through a gateway (live)")
    ap.add_argument("--profile", required=True, help="the workspace's CLI profile (on the laptop; never chosen for you)")
    ap.add_argument("--warehouse", required=True)
    ap.add_argument("--catalog", help="the destination catalog (default: the workspace's target catalog)")
    ap.add_argument("--schema", required=True)
    ap.add_argument("--connection", required=True)
    ap.add_argument("--database", required=True)
    ap.add_argument("--src-schema", required=True)
    ap.add_argument("--gateway-prefix", default="lfc-gw")
    a = ap.parse_args(argv)
    w = Rest.connect(a.profile)
    CAT, SCH, CONN = target_catalog(w, a.catalog), a.schema, a.connection
    DB, SRC = a.database, a.src_schema
    S, SIL = f"`{CAT}`.`{SCH}`", f"`{CAT}`.`{SCH}_silver`"
    LOG = f"{S}.cdc_log"
    NAME = f"{a.gateway_prefix}-{SCH.replace('_', '-')}-gw"
    PREFIX = f"{DB}.{SRC}."
    wh = Warehouse(a.warehouse, w)
    q = lambda s: wh.sql(s).collect()  # noqa: E731
    tables_ = tuple(provisional.tables_of(history.latest(wh, S, CONN)[0], SRC))
    p = GatewayProducer(Spec(NAME, LOG, tables_), w, wh, CONN, CAT, SCH, DB)
    rnd, plan = ingest.plan_of(wh, S)
    logs = snapshots.logs_of({"tables": plan}, LOG)
    log_of = {t: log for log, ts in logs.items() for t in ts}
    rows = [{"tbl": t, "cell": v["route"]["cell"], "log": log_of[t]} for t, v in plan.items()]
    snaps = {r[0]: {"snapshot_table": r[1], "position": r[2]} for r in q(
        f"SELECT tbl, snapshot_table, position FROM {S}.{snapshots.RUNS} WHERE status = 'ok' "
        "QUALIFY row_number() OVER (PARTITION BY tbl ORDER BY at DESC) = 1")}
    entries = {k[2]: e for k, e in gs.schemas(wh, g.staging_root(w, p._id())).items() if k[:2] == (DB, SRC)}
    src_of = lambda t, log: from_gateway(NAME, log, entries[t], PREFIX + t)  # noqa: E731
    tables = planned.tables(rows, snaps, src_of, fams=planned.families(wh, list(logs)))
    print(f"plan round {rnd}:", {t: (x.method, x.src.fq.split('.')[-1], x.snapshot_table is not None)
                                 for t, x in tables.items()}, flush=True)
    ok = True
    for i in range(2):
        for log, ts in logs.items():
            p.land(log, [PREFIX + t for t in ts])
        fams = planned.families(wh, list(logs))
        t0 = time.time()
        got = planned.run_families(wh, SIL, tables, fams)   # a round a cursor family, each with its own bound
        bounds = ", ".join(f"{k}: {v['to']}" for k, v in got.items())
        print(f"round {i + 1}: {{{bounds}}} ({time.time() - t0:.0f} s)", flush=True)
        bound = {t: got[fams.get(x.src.destination, "ct")]["to"] for t, x in tables.items()}
        for t, x in tables.items():
            want = combine.current_sql(x.src, f"SELECT * FROM {x.snapshot_table}" if x.snapshot_table else None,
                                       x.position, Position("gateway_cursor", bound[t]))   # what silver applied: up to its bound
            cols = ", ".join(f"`{c}`" for c in x.src.columns)
            have = f"SELECT {cols} FROM {SIL}.`{t}`"
            exp = f"SELECT {cols} FROM ({want})"
            extra = q(f"SELECT count(*) FROM (({have}) EXCEPT ALL ({exp}))")[0][0]
            missing = q(f"SELECT count(*) FROM (({exp}) EXCEPT ALL ({have}))")[0][0]
            n = q(f"SELECT count(*) FROM {SIL}.`{t}`")[0][0]
            src_n = q(f"SELECT * FROM remote_query('{CONN}', database => '{DB}', query => \"SELECT count(*) AS n FROM "
                      f"{SRC}.{t}\")")[0][0]
            good = int(extra) == 0 and int(missing) == 0
            print(f"  {'ok  ' if good else 'FAIL'} {t} ({x.method}): {n} rows, {extra} extra, {missing} missing; "
                  f"source now {src_n}", flush=True)
            ok &= good
        if i == 0:
            time.sleep(60)
    print("ALL OK" if ok else "MISMATCH")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
