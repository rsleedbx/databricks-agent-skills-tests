"""compare_routes: the routes side by side on one source (the test harness): run_in_vm (Debezium on a host),
run_in_ws (Debezium in the workspace) and, on CockroachDB, run_cdf (its own changefeed, its files copied into a
Volume), each in a schema of its own (<base>_vm, <base>_ws, <base>_cdf: its own change log), the
source's workload started once both stream, then per table its rows and digest in the source and in each route's
silver (lfc_medallion.checksum), and each route's events a second. Everything is kept for a look; --cleanup removes
every run afterwards (each route's --cleanup --with-schema).

    python -m zerobus_debezium.compare_routes --profile <p> --base lfc_cmp --engine cockroachdb --vm-ip <host> \\
        --slot-host <vm> --slot-name ft-tpcc-crdb --database tpcc --source-schema public --tables <t1,t2,...> \\
        --connection <uc connection> --zb-client-id <application id> --zb-secret-file <0600 file> --scope <scope> \\
        --notebook /Users/<me>/debezium-server-zerobus --package <archive or wheel> [--duration 2m] [--rate 20] \\
        [--routes vm,ws,cdf] [--node-type <classic node>] [--cleanup] [-- <more route flags>]

The workload (--workload): cockroach-tpcc, CockroachDB's own TPC-C (cockroach workload run tpcc in the slot's
container, the database made by cockroach workload init tpcc), which never writes item, so one item row is touched
first; or model-sql (every other engine's default), model-sql.py's rounds 1 to 3 on a database built from
statschema's model (--model: a TPC master's database, lfc-vm masters), every table changed in round 1. Prints the
routes' claims as they come, then a markdown table: table | source | each route | same.
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
SKILLS = os.path.join(HERE, "..", "..", "..")
for dep in ("lfc-rest", "lfc-change-source", "lfc-source-contract", "lfc-medallion"):   # a checkout's siblings
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))

from lfc_change_source.engine import Warehouse  # noqa: E402
from lfc_medallion import checksum  # noqa: E402
from lfc_rest import Rest, target_catalog  # noqa: E402
from lfc_source_contract.slot import Slot  # noqa: E402

from zerobus_debezium import destination, remote_schema, route  # noqa: E402
from zerobus_debezium.model_sql import SQLD  # noqa: E402  (model-sql.py's dialect for each engine)

KIND = {"vm": "dbzvm", "ws": "dbz", "cdf": "cdf"}   # each route's producer kind (route.Route)
MODULE = {"vm": "run_in_vm", "ws": "run_in_ws", "cdf": "run_cdf"}
RENDER = {"sqlserver": "sqlserver"}   # lfc_medallion.checksum's form a source reads with (else postgres: CockroachDB...)
MODEL_SQL = os.path.join(HERE, "..", "model-sql.py")
MODELS = os.path.join(SKILLS, "lfc-source-statschema", "schemas")


def source_relation(engine: str, schema: str, table: str) -> str:
    """A source table as its engine quotes it."""
    return f"{schema}.[{table}]" if engine == "sqlserver" else f'{schema}."{table}"'


def model_sql_workload(slot: Slot, engine: str, model: str, database: str, schema: str, tables: list,
                       pause_s: int = 20) -> list:
    """model-sql.py's rounds 1 to 3 on the source's tables (--only: the run's, so a model table the database doesn't
    have is left out; its state first: each key's max, so the inserts are new), pause_s apart: what each round did."""
    y, d = os.path.join(MODELS, f"{model}.yaml"), SQLD[engine]

    def sql(*args) -> str:
        return subprocess.run([sys.executable, MODEL_SQL, y, *args, "--prefix", schema, "--dialect", d,
                               "--only", ",".join(tables)], check=True, capture_output=True, text=True).stdout
    state = os.path.join(os.environ.get("TMPDIR", "/tmp"), f"compare-{model}-{os.getpid()}.tsv")
    with open(state, "w") as f:
        f.write(slot.sql(sql("state"), database=database))
    done = []
    for n in (1, 2, 3):
        if n > 1:
            time.sleep(pause_s)
        slot.sql(sql("round", str(n), "--state", state), database=database)
        done.append(f"round {n}")
    return done


def tpcc_workload(slot: Slot, admin_key: str, owner: str, duration: str, rate: int | None = None) -> None:
    """CockroachDB's TPC-C transactions on the slot's tpcc database for duration (cockroach workload run tpcc, in the
    background in its container); item touched first (TPC-C never writes it)."""
    slot.sql("UPDATE item SET i_price = i_price + 0.01 WHERE i_id = 1;", database="tpcc")
    slot.container(f"nohup cockroach workload run tpcc --warehouses=1 --duration={duration}"
                   f"{f' --max-rate={rate}' if rate else ''} --wait=false "
                   "'postgresql://root@localhost:26257/tpcc?sslmode=disable' > /tmp/tpcc-run.log 2>&1 &",
                   admin_key, owner, detached=True)


def digests(wh, connection: str, database: str, source_schema: str, catalog: str, tables: list, silvers: dict,
            engine: str = "cockroachdb", sets=(), as_of: dict | None = None, at=None) -> list:
    """Per table: (table, {"source" and each silver's label: (rows, digest)}), the source read through the UC
    connection (remote_query), each silver on the warehouse, over the silver table's columns. A table in sets is kept
    by its whole row (lfc_change_source.by_row: a set), so its source is read as one: its distinct rows, and "copies"
    how many of its rows repeat another. as_of: {label: a source time} for a silver whose position is one (a
    changefeed's HLC): the source read as of it too ("source@<label>"), by at(query, time) -> (rows, digest), since
    remote_query can't (CockroachDB takes AS OF SYSTEM TIME only on a top-level statement)."""
    sql = lambda q: wh.sql(q)   # noqa: E731
    out = []
    for t in tables:
        first = destination.q(catalog, next(iter(silvers.values())), t)
        rel = source_relation(engine, source_schema, t)

        def remote(q: str) -> list:
            q = q.replace("\\", "\\\\").replace("'", "\\'")
            return wh.sql(f"SELECT * FROM remote_query('{connection}', database => '{database}', query => '{q}')").collect()
        # a source TIME column is checksummed as a time of day (silver keeps it as a timestamp: its type alone doesn't say)
        times = {r[0] for r in remote(f"SELECT column_name FROM information_schema.columns WHERE table_schema = "
                                      f"'{source_schema}' AND table_name = '{t}' AND data_type IN "
                                      "('time', 'time without time zone')")}
        cols = [{**c, "type": "time"} if c["name"] in times else c for c in checksum.describe(sql, first)
                if not c["name"].startswith("_")]

        def src(relation: str) -> tuple:
            r = remote(checksum.query(cols, RENDER.get(engine, "postgres"), relation))[0]
            return int(r[0]), int(r[1])
        whole = f"(SELECT DISTINCT * FROM {rel}) d" if t in sets else rel
        got = {"source": src(whole)}
        if t in sets:
            got["copies"] = src(rel)[0] - got["source"][0]
        for label, when in (as_of or {}).items():
            got[f"source@{label}"] = at(checksum.query(cols, RENDER.get(engine, "postgres"), whole), when)
        for label, sch in silvers.items():
            got[label] = checksum.databricks(sql, destination.q(catalog, sch, t), cols)
        out.append((t, got))
    return out


def with_silver(wh, catalog: str, silvers: dict, tables: list) -> list:
    """The routes whose silver schema holds every table (a route that failed before its silver has none to compare)."""
    out = []
    for r, sch in silvers.items():
        try:
            have = {x[1].lower() for x in wh.sql(f"SHOW TABLES IN {destination.q(catalog, sch)}").collect()}
        except Exception:  # noqa: BLE001 -- no schema
            continue
        if all(t.lower() in have for t in tables):
            out.append(r)
    return out


def hlc_position(wh, catalog: str, silver: str) -> str | None:
    """A silver schema's position when it is a source time, a changefeed's HLC: the last round's (the newest in
    _log_silver; a view's row keeps the round that made it), else None (Debezium's ts_ns is when an event was sent,
    not a source time)."""
    try:
        r = wh.sql(f"SELECT max(position) FROM {destination.q(catalog, silver)}._log_silver WHERE kind = 'hlc'").collect()
    except Exception:  # noqa: BLE001 -- no state table
        return None
    return r[0][0] if r and r[0][0] else None


def rate(wh, log: str) -> dict:
    """A change log's events: how many, how fast they were sent, and how long after the source's last commit the last
    one went. A changefeed's (no envelope): how many, and how fast the source committed them (its HLC)."""
    if not wh.sql(f"SELECT count(*) FROM {log} WHERE value:source IS NOT NULL").collect()[0][0]:
        n, s0, s1 = (int(x or 0) for x in wh.sql(
            f"SELECT count(*), min(CAST(split_part(value:updated::STRING, '.', 1) AS BIGINT)), "
            f"max(CAST(split_part(value:updated::STRING, '.', 1) AS BIGINT)) FROM {log} "
            "WHERE operation <> 'resolved'").collect()[0])
        secs = max(1.0, (s1 - s0) / 1e9)
        return {"events": n, "per_s": round(n / secs), "over_s": round(secs)}
    n, s0, s1, c1 = (int(x or 0) for x in wh.sql(
        f"SELECT count(*), min(CAST(value:ts_ms AS BIGINT)), max(CAST(value:ts_ms AS BIGINT)), "
        f"max(CAST(value:source.ts_ms AS BIGINT)) FROM {log} WHERE value:source IS NOT NULL").collect()[0])
    secs = max(1.0, (s1 - s0) / 1000)
    return {"events": n, "per_s": round(n / secs), "over_s": round(secs), "drain_s": round((s1 - c1) / 1000)}


def against(got: dict, label: str) -> tuple:
    """What a route's silver is checked against: the source as of its position when that was read (digests' as_of),
    else the source now."""
    return got.get(f"source@{label}", got["source"])


def workload_line(a, kind: str) -> str:
    """What the comparison ran on, said with the table: the schema and where its model came from, the workload and
    its load, so a low-load model round isn't read as a load test."""
    if kind == "cockroach-tpcc":
        return (f"Workload: CockroachDB's own TPC-C (cockroach workload init/run tpcc) on {a.database}, "
                f"{a.duration}" + (f" at most {a.rate} transactions/s" if a.rate else " at full rate") + "; schema: "
                "CockroachDB's TPC-C, not statschema's")
    return (f"Workload: model-sql.py {a.model} rounds 1 to 3 (a few inserts, updates and deletes on every table: a "
            f"correctness test, low load) on {a.database}.{a.source_schema}; schema: lfc-source-statschema's "
            f"{a.model}.yaml model (its spec names), filled by lfc-source-datagen")


def table(rows: list, labels: list) -> str:
    """table | source now | each route (its own source as of its position after it, where it has one) | same."""
    def cell(got, x):
        own = got.get(f"source@{x}")
        return f"{got[x][0]}/{got[x][1]}" + (f" (source as of its position: {own[0]}/{own[1]})" if own else "")
    head = "| table | source | " + " | ".join(labels) + " | same |\n|---|---|" + "---|" * len(labels) + "---|"
    lines = [head]
    for t, got in rows:
        same = all(got[x] == against(got, x) for x in labels)
        how = f" (a set: {got['copies']} source rows repeat another)" if "copies" in got else ""
        lines.append(f"| {t} | {got['source'][0]}/{got['source'][1]} | " + " | ".join(cell(got, x) for x in labels) +
                     f" | {'yes' if same else 'NO'}{how} |")
    return "\n".join(lines)


def main(argv=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    extra = argv[argv.index("--") + 1:] if "--" in argv else []
    argv = argv[:argv.index("--")] if "--" in argv else argv
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    for k in ("profile", "base", "engine", "slot-host", "slot-name", "database", "source-schema", "tables",
              "connection"):
        ap.add_argument(f"--{k}", required=True)
    for k in ("vm-ip", "zb-client-id", "zb-secret-file", "scope", "notebook", "package", "catalog", "node-type",
              "small-max-bytes"):
        ap.add_argument(f"--{k}")
    ap.add_argument("--routes", default="vm,ws")
    ap.add_argument("--workload", choices=("cockroach-tpcc", "model-sql"),
                    help="default: cockroach-tpcc on CockroachDB, else model-sql")
    ap.add_argument("--model", default="tpcc", help="model-sql's: statschema's model the database was built from")
    ap.add_argument("--duration", default="2m", help="the workload's (cockroach workload run --duration)")
    ap.add_argument("--rate", type=int, help="the workload's transactions a second at most (default: as fast as it goes)")
    ap.add_argument("--rounds", default="2")
    ap.add_argument("--round-wait", default="60")
    ap.add_argument("--catch-up-s", default="180")
    ap.add_argument("--admin-key", default="~/.ssh/lfc_test_rsa", help="the VM admin login, for the slot's container")
    ap.add_argument("--owner", default=os.environ.get("SLOT_OWNER", ""), help="your owner name on the VM")
    ap.add_argument("--out", default="/tmp/compare_routes", help="each route's log goes here")
    ap.add_argument("--cleanup", action="store_true", help="after the comparison: remove both runs")
    a = ap.parse_args(argv)
    route.stop_on_term()   # a SIGTERM here stops the routes too (the except below)
    routes = [r for r in a.routes.split(",") if r]
    os.makedirs(a.out, exist_ok=True)
    common = ["--profile", a.profile, "--engine", a.engine, "--slot-host", a.slot_host, "--slot-name", a.slot_name,
              "--database", a.database, "--source-schema", a.source_schema, "--tables", a.tables,
              "--connection", a.connection, "--rounds", a.rounds, "--round-wait", a.round_wait,
              "--catch-up-s", a.catch_up_s, "--capture", "--verify", "--dashboard",
              *(["--catalog", a.catalog] if a.catalog else []),
              *(["--small-max-bytes", a.small_max_bytes] if a.small_max_bytes else []), *extra]
    own = {"vm": ["--vm-ip", a.vm_ip or a.slot_host, "--zb-client-id", a.zb_client_id, "--zb-secret-file",
                  a.zb_secret_file],
           "ws": ["--scope", a.scope, "--notebook", a.notebook, "--package", a.package, "--zb-client-id",
                  a.zb_client_id, *(["--node-type", a.node_type] if a.node_type else [])],
           "cdf": []}
    procs, logs = {}, {}
    try:   # a failure here (the workload): the routes are stopped, each stopping its producer (route.stop_on_term)
        for r in routes:   # at once: each engine's capture setup is safe to run twice together (engines.CAPTURE_LOCK)
            logs[r] = os.path.join(a.out, f"{a.base}_{r}.log")
            procs[r] = subprocess.Popen([sys.executable, "-u", "-m", f"zerobus_debezium.{MODULE[r]}", *common,
                                         "--schema", f"{a.base}_{r}", *own[r]], cwd=os.path.join(HERE, ".."),
                                        stdout=open(logs[r], "w"), stderr=subprocess.STDOUT)
            print(f"{r}: started, its log {logs[r]}", flush=True)
        seen: dict = {r: 0 for r in routes}

        def claims() -> None:   # each route's new claim lines, as they come
            for r in routes:
                with open(logs[r], errors="replace") as f:
                    lines = [ln.rstrip() for ln in f if ln.startswith(("PASS ", "FAIL "))]
                for ln in lines[seen[r]:]:
                    print(f"{r}: {ln[:200]}", flush=True)
                seen[r] = len(lines)

        def streaming(r) -> bool:
            with open(logs[r], errors="replace") as f:
                return any(" streaming:" in ln or ln.startswith("FAIL") for ln in f) or procs[r].poll() is not None

        while not all(streaming(r) for r in routes):
            claims()
            time.sleep(5)
        slot = Slot(a.slot_host, a.slot_name, owner=a.owner or None, admin_user="azureuser")
        kind = a.workload or ("cockroach-tpcc" if a.engine == "cockroachdb" else "model-sql")
        if kind == "cockroach-tpcc":
            tpcc_workload(slot, os.path.expanduser(a.admin_key), a.owner, a.duration, a.rate)
            print(f"workload: cockroach workload run tpcc for {a.duration}" + (f", at most {a.rate}/s" if a.rate else ""),
                  flush=True)
        else:
            print(f"workload: model-sql.py {a.model}: {model_sql_workload(slot, a.engine, a.model, a.database, a.source_schema,
                                                             [t for t in a.tables.split(",") if t])}",
                  flush=True)
        while any(p.poll() is None for p in procs.values()):
            claims()
            time.sleep(10)
    except BaseException:
        for p in procs.values():
            p.terminate()
        for p in procs.values():
            p.wait(timeout=300)
        raise
    claims()
    api = Rest.connect(a.profile)
    catalog = target_catalog(api, a.catalog)
    wh = Warehouse.pick(api)
    tag = a.slot_name.replace("-", "_")
    silvers = {r: f"{a.base}_{r}_silver_{KIND[r]}_{tag}" for r in routes}
    for r in routes:
        print(f"{r}: {rate(wh, destination.q(catalog, f'{a.base}_{r}', 'cdc_log'))} (exit {procs[r].returncode})", flush=True)
    tables = [t for t in a.tables.split(",") if t]
    keyless = {t for t, k in remote_schema.keys(remote_schema.columns(wh, a.engine, a.connection, a.database,
                                                                      a.source_schema, tables=set(tables))).items() if not k}
    built = with_silver(wh, catalog, silvers, tables)
    for r in routes:
        if r not in built:
            print(f"{r}: no silver for every table (its run failed before it): left out of the comparison", flush=True)
    as_of = {r: p for r in built if (p := hlc_position(wh, catalog, silvers[r]))} if a.engine == "cockroachdb" else {}
    slot = Slot(a.slot_host, a.slot_name, owner=a.owner or None, admin_user="azureuser")

    def at(q: str, when: str) -> tuple:   # CockroachDB: the statement read as of a time
        r = slot.sql(f"{q} AS OF SYSTEM TIME '{when}';\n", database=a.database).splitlines()[-1].split("\t")
        return int(r[0]), int(r[1])
    rows = digests(wh, a.connection, a.database, a.source_schema, catalog, tables, {r: silvers[r] for r in built},
                   a.engine, sets=keyless, as_of=as_of, at=at) if built else []   # a keyless table: its whole row
    print(workload_line(a, kind), flush=True)
    print(table(rows, built), flush=True)
    same = len(built) == len(routes) and all(got[r] == against(got, r) for _, got in rows for r in built)
    if a.cleanup:
        for r in routes:
            subprocess.run([sys.executable, "-m", f"zerobus_debezium.{MODULE[r]}", "--cleanup", "--with-schema",
                            "--profile", a.profile, "--schema", f"{a.base}_{r}", "--engine", a.engine,
                            "--slot-name", a.slot_name, *(["--catalog", a.catalog] if a.catalog else []),
                            *{"vm": ["--vm-ip", a.vm_ip or a.slot_host], "ws": ["--scope", a.scope],
                              "cdf": ["--slot-host", a.slot_host]}[r]],
                           cwd=os.path.join(HERE, ".."), check=False)
    return 0 if same else 1


if __name__ == "__main__":
    sys.exit(main())
