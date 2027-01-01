"""live_n1_gateway.py: FlowThrough's routing steps 1 to 10 over two or more sources with the same tables (each a UC
connection with a gateway of ours): introspection of each, a gateway, a log and a snapshot schema each (the gateways
name their tables the same way, so one log would mix them), one classify round across them (the repeating tables as
groups), silver per source (rounds by cursor family), n:1 views (lfc-medallion stack_sql: each group's members with a
source column) and a gold view over them. Checked: the groups' members, every silver table equal to its snapshot and
log, each n:1 view the sum of its members. The gateways keep running. Not an offline test.

    python3 -I live_n1_gateway.py --profile <p> --warehouse <id> --schema <s> \
        --sources s22=<uc conn>,my=<uc conn>,ora=<uc conn> [--tables intpk,dtix] [--jdbc-sources conn=jdbc_conn,...]

Each source is a connection; its engine, catalog, schema, name case and the gateway's connection parameters come from
the connection (producer.profile), the same code for every engine. --jdbc-sources maps a connection to the UC JDBC
connection the introspection and a PostgreSQL slot go through (default: the connection's own name).
"""
import argparse
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
for _s in ("lfc-gateway-control", "lfc-fanin", "lfc-rest", "lfc-change-source", "lfc-pipeline-watch",
           "lfc-source-contract", "lfc-source-catalog", "lfc-log-silver", "lfc-medallion", "lfc-routing"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", _s, "scripts"))

from lfc_change_source import gateway_staging as gs  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_change_source.engine import Warehouse  # noqa: E402
from lfc_change_source.gateway_log import from_gateway  # noqa: E402
from lfc_gateway_control import producer as gp  # noqa: E402
from lfc_gateway_control import gateway_task as g  # noqa: E402
from lfc_log_silver import combine, planned  # noqa: E402
from lfc_medallion.stack import stack_sql  # noqa: E402
from lfc_routing import ingest, provisional, rounds, snapshots, tables  # noqa: E402
from lfc_rest import Rest, target_catalog  # noqa: E402
from lfc_source_catalog import history  # noqa: E402

ENGINE = {"SQLSERVER": "sqlserver", "MYSQL": "mysql", "POSTGRESQL": "postgres", "ORACLE": "oracle"}


def main(argv=None):
    ap = argparse.ArgumentParser(description="FlowThrough steps 1 to 10 over several sources (live)")
    ap.add_argument("--profile", required=True, help="the workspace's CLI profile (on the laptop; never chosen for you)")
    ap.add_argument("--warehouse", required=True)
    ap.add_argument("--catalog", help="the destination catalog (default: the workspace's target catalog)")
    ap.add_argument("--schema", required=True)
    ap.add_argument("--sources", required=True, help="label=connection, comma separated")
    ap.add_argument("--tables", default="intpk,dtix", help="the tables every source carries")
    ap.add_argument("--jdbc-sources", default="", help="connection=UC JDBC connection, comma separated")
    ap.add_argument("--gateway-prefix", default="lfc-gw")
    a = ap.parse_args(argv)
    w = Rest.connect(a.profile)
    CAT, SCH = target_catalog(w, a.catalog), a.schema
    SOURCES = dict(x.split("=", 1) for x in a.sources.split(","))   # label -> connection
    TABLES = a.tables.split(",")
    S = f"`{CAT}`.`{SCH}`"
    q_ = lambda n: f"`{CAT}`.`{n}`"  # noqa: E731
    wh = Warehouse(a.warehouse, w)
    q = lambda s: wh.sql(s).collect()  # noqa: E731
    log_of = {lb: f"{S}.`cdc_log_{lb}`" for lb in SOURCES}
    gw_of = {lb: f"{a.gateway_prefix}-{SCH.replace('_', '-')}-{lb}-gw" for lb in SOURCES}
    by_name = {gw_of[lb]: lb for lb in SOURCES}
    q(f"CREATE SCHEMA IF NOT EXISTS {S}")
    print("  tables made:", history.ensure(wh, S, history.ddl(S) + provisional.ddl(S) + tables.ddl(S) + rounds.ddl(S)
                                          + snapshots.ddl(S)), flush=True)   # only the missing ones
    nxt = lambda t: int(q(f"SELECT coalesce(max(n), 0) + 1 FROM {S}.{t}")[0][0])  # noqa: E731
    ok = True
    prof = {lb: gp.profile(w, conn) for lb, conn in SOURCES.items()}

    from databricks.connect import DatabricksSession
    spark = DatabricksSession.builder.profile(a.profile).serverless().getOrCreate()
    JDBC = dict(x.split("=", 1) for x in a.jdbc_sources.split(",") if x)
    jdbc_of = lambda c: JDBC.get(c, c)  # noqa: E731

    def make(spec):   # the provisional runner's Spec: our producer from the connection, with the same tables
        lb = by_name[spec.name]
        return gp.from_connection(spec.name, spec.log, [t.split(".", 1)[1] for t in spec.tables], w, wh, SOURCES[lb],
                                  CAT, SCH, jdbc=(spark, jdbc_of(SOURCES[lb])))

    def intro(lb):   # (engine, database, schema, service) for introspection, from the same profile
        pr = prof[lb]
        if pr["type"] == "ORACLE":
            return "oracle", None, pr["task_schema"].upper(), pr["task_catalog"]   # the PDB as its service
        return ENGINE[pr["type"]], (None if pr["type"] == "MYSQL" else pr["task_catalog"]), pr["task_schema"], None

    # 1, 2: each source introspected, then its gateway started with every table
    lit = lambda v: "NULL" if v is None else f"'{v}'"  # noqa: E731
    for lb, conn in SOURCES.items():
        eng, db, sch, svc = intro(lb)
        q(f"INSERT INTO {S}.{history.REQUEST} VALUES ({nxt(history.REQUEST)}, '{conn}', '{eng}', {lit(db)}, '{sch}', "
          f"'live', current_timestamp(), 'n:1', {lit(svc)})")
    print("1 introspection:", [(r["source"], r["status"], r["tables"], r.get("error")) for r in
                               history.run_pending(spark, S, via="jdbc", connection_for=jdbc_of)], flush=True)
    for lb, conn in SOURCES.items():
        q(f"INSERT INTO {S}.{provisional.REQUEST} VALUES ({nxt(provisional.REQUEST)}, '{conn}', '{log_of[lb]}', "
          f"'{gw_of[lb]}', 'live', current_timestamp(), 'n:1')")
    step2_ms = time.time() * 1000
    print("2 cdc:", [(r["source"], r["action"], r["status"], r.get("error")) for r in
                     provisional.run_cdc_requests(wh, S, make=make, running=lambda s: None)], flush=True)
    prods = {lb: gp.from_connection(gw_of[lb], log_of[lb], TABLES, w, wh, conn, CAT, SCH, jdbc=(spark, jdbc_of(conn)))
             for lb, conn in SOURCES.items()}
    for p_ in prods.values():   # step 2 started them: their checks read from its start, not the gateways' whole history
        p_.task_at = step2_ms
    # 4: one round across the sources, first: groups come from introspection and prefixes from the connections, so no
    # source waits for another's data
    PREFIX = {lb: p.prefix() for lb, p in prods.items()}
    print("  destinations:", PREFIX, flush=True)
    q(f"INSERT INTO {S}.routing_iteration VALUES ({nxt('routing_iteration')}, 'live', current_timestamp(), 'n:1 round')")
    plan = rounds.run_round(wh, S, {conn: {"log": log_of[lb], "prefix": PREFIX[lb]} for lb, conn in SOURCES.items()})
    print(f"4 round {plan['round']}:", {g_: (len(d["members"]), d["variant"]) for g_, d in plan["groups"].items()},
          flush=True)
    ok &= len(plan["groups"].get("intpk", {}).get("members", [])) == len(SOURCES)
    t0 = time.time()
    gone = {lb: {} for lb in SOURCES}

    def silver(lb, i):   # 8: one source's silver, the group's cell for each member its gateway carries; checked
        conn, p, good = SOURCES[lb], prods[lb], True
        p.land()
        mine = {t.split(".", 1)[1].lower() for t in p.tables}
        ent = {k[2]: e for k, e in gs.schemas(wh, g.staging_root(w, p._id())).items() if k[2].lower() in mine}
        by_low = {k.lower(): k for k in ent}
        lost = {x.lower() for x in gone[lb]}
        snaps = {r[0]: {"snapshot_table": r[1], "position": r[2]} for r in q(
            f"SELECT tbl, snapshot_table, position FROM {S}.{snapshots.RUNS} WHERE source = '{conn}' AND status = 'ok' "
            "QUALIFY row_number() OVER (PARTITION BY tbl ORDER BY at DESC) = 1")}
        rows = [{"tbl": by_low[m.split(".", 1)[1].lower()], "cell": plan["tables"][g_]["route"]["silver"], "log": log_of[lb]}
                for g_, d in plan["groups"].items() for m in d["members"]
                if m.startswith(conn + ".") and m.split(".", 1)[1].lower() in by_low and m.split(".", 1)[1].lower() not in lost]
        if not rows and mine - lost:
            print(f"  {lb} silver {i + 1} FAIL: none of {sorted(mine - lost)} matched the plan's members", flush=True)
            return False
        fams = planned.families(wh, [log_of[lb]])
        ts = planned.tables(rows, snaps, lambda t, log: from_gateway(gw_of[lb], log, ent[t], PREFIX[lb] + t), fams=fams)
        sil = q_(f"{SCH}_silver_{lb}")
        got = planned.run_families(wh, sil, ts, fams)
        for t, x in ts.items():
            to = Position("gateway_cursor", got[fams.get(x.src.destination, "ct")]["to"])
            want = combine.current_sql(x.src, f"SELECT * FROM {x.snapshot_table}", x.position, to)
            cols = ", ".join(f"`{c}`" for c in x.src.columns)
            bad = [int(q(f"SELECT count(*) FROM ((SELECT {cols} FROM {a}) EXCEPT ALL (SELECT {cols} FROM {b}))")[0][0])
                   for a, b in ((f"{sil}.`{t}`", f"({want})"), (f"({want})", f"{sil}.`{t}`"))]
            print(f"  [{int(time.time() - t0):>4}s] {lb} silver {i + 1} {'ok  ' if bad == [0, 0] else 'FAIL'} {t} ({x.method}): "
                  f"{bad[0]} extra, {bad[1]} missing", flush=True)
            good &= bad == [0, 0]
        return good

    def source(lb):   # 3 then 8 for one source, on its own: snapshots copied, changes landed; silver once its tables are in
        conn, p, done = SOURCES[lb], prods[lb], {}
        snap = q_(f"{SCH}_snap_{lb}")
        q(f"CREATE SCHEMA IF NOT EXISTS {snap}")
        want = {t.split(".", 1)[1] for t in p.tables}
        while time.time() - t0 < 1800:
            got = p.copy_snapshots(snap, done)
            ingest.record_snapshots(wh, S, conn, got)
            done.update({c["tbl"]: c["position"] for c in got})
            s_ = p.check(staging=set(done) != want)   # staging listed only while a snapshot is missing
            gone[lb] = s_.failed()
            print(f"  [{int(time.time() - t0):>4}s] {lb}: copied {sorted(done)}; {s_.line()}", flush=True)
            if s_.own_error():
                return False
            if set(done) | set(gone[lb]) >= want:
                break
            time.sleep(15)
        else:
            print(f"  {lb} FAIL: after {int(time.time() - t0)} s, no snapshot for {sorted(want - set(done) - set(gone[lb]))}",
                  flush=True)
            return False
        for t, why in gone[lb].items():
            print(f"  {lb}.{t} can't be captured: {why}", flush=True)
        good = silver(lb, 0)
        time.sleep(30)   # the demo's DML goes on: a second silver round picks up the changes since
        return silver(lb, 1) and good

    with ThreadPoolExecutor(len(SOURCES)) as pool:
        results = dict(zip(SOURCES, pool.map(source, SOURCES)))
    print("3+8 per source:", results, flush=True)
    ok &= all(results.values())
    # 9: n:1 views, each group's members stacked with their source; 10: a gold view over them
    n1, gold = q_(f"{SCH}_n1"), q_(f"{SCH}_gold")
    q(f"CREATE SCHEMA IF NOT EXISTS {n1}")
    q(f"CREATE SCHEMA IF NOT EXISTS {gold}")
    for g_, d in sorted(plan["groups"].items()):
        base = g_.split("~")[0]   # a variant group's members are silver tables of their own name
        srcs = [lb for lb, conn in SOURCES.items() if any(m.lower() == f"{conn}.{base}".lower() for m in d["members"])
                and base.lower() not in {x.lower() for x in gone[lb]}
                and base.lower() in {t.split(".", 1)[1].lower() for t in prods[lb].tables}]   # its gateway carries it
        if not srcs:
            continue
        member = {lb: next(t for c, t in [m.split(".", 1) for m in d["members"]] if c == SOURCES[lb]) for lb in srcs}
        cols = {lb: [(r[0].lower(), r[1]) for r in q(f"DESCRIBE TABLE {q_(SCH + '_silver_' + lb)}.`{member[lb]}`")
                     if r[0] and not r[0].startswith("#")] for lb in srcs}   # names lower-case: Oracle's PK is pk
        q(f"CREATE OR REPLACE VIEW {n1}.`{g_}` AS {stack_sql(CAT, f'{SCH}_silver_', base, cols, labels={lb: lb for lb in srcs})}")
        total = int(q(f"SELECT count(*) FROM {n1}.`{g_}`")[0][0])
        parts = sum(int(q(f"SELECT count(*) FROM {q_(SCH + '_silver_' + lb)}.`{base}`")[0][0]) for lb in srcs)
        by = {r[0]: r[1] for r in q(f"SELECT _source, count(*) FROM {n1}.`{g_}` GROUP BY 1")}
        print(f"9 n:1 {g_}: {total} rows = {parts} from {by}", flush=True)
        ok &= total == parts and set(by) == set(srcs)
    q(f"CREATE OR REPLACE VIEW {gold}.ops_by_source AS SELECT _source, ops, count(*) AS n FROM {n1}.`intpk` GROUP BY ALL")
    print("10 gold ops_by_source:", [tuple(r) for r in q(f"SELECT * FROM {gold}.ops_by_source ORDER BY 1, 2")], flush=True)
    print("ALL OK" if ok else "MISMATCH")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
