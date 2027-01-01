"""run_in_ws: Debezium inside the workspace. A source's existing tables through FlowThrough by Debezium Server and Zerobus, the way a customer's would go:
change capture on the tables (optional), Debezium Server in the workspace streaming them into the log, a snapshot of
each once its first change has landed (routing's method, through a UC connection that's there already), then
FlowThrough silver rounds over the snapshot and the log. The source keeps changing, so each silver table is checked
against lfc-log-silver's combine.current_sql at the round's position (the snapshot and the log up to it), as the
gateway's live tests do, not against the source.

    python -m zerobus_debezium.run_in_ws --profile <p> [--catalog <c>] --schema <s> --engine mysql \\
        --slot-host <vm> --slot-name mysql --database lfcddemo --source-schema lfcddemo --tables intpk,dtix \\
        --keys intpk=pk --connection <uc connection> --notebook /Users/<me>/debezium-server-zerobus \\
        --package <zerobus_debezium wheel> --zb-client-id <application id> --scope <scope> [--capture] [--restart-ok] \\
        [--verify] [--dashboard]
    python -m zerobus_debezium.run_in_ws --cleanup --profile <p> [--catalog <c>] --schema <s> --engine mysql \\
        --slot-name mysql --scope <scope> [--snap <method>]   # remove what that producer made (its runs too)

An outside source (no --slot-host): --connection (its UC connection, the schemas are read through it) and --password-key
(the source login's password, a key in --scope already: not put there, not removed); --host, --port and --user default to
the connection's options. --debezium-cluster runs Debezium Server on a running cluster, else serverless. --under-flowthrough
(apply's producer path): FlowThrough's silver job reads the log and the contract, so no silver view, no snapshot tables.

--source-schema is one schema or a comma-separated list: each schema's tables are captured and streamed. Several need
--classic-snapshot (debezium or jdbc) and --rounds 0 (fan-in builds the silver); Oracle's database schema is the first one.

It keeps what it made (the log, the snapshot, silver, the dashboard) until --cleanup removes this producer's own:
the dashboard on its silver schema, the query-based snapshot pipeline, the snapshot and silver schemas, its offsets
folder in the Volume and its password in the scope. The change log stays (other producers write to it), and so does
--connection (it was there already). --verify checks each silver table against the snapshot and the log.

Writes, in <catalog>: <schema>.cdc_log (the shared log), <schema>_snap_dbz_<name>[_jdbc], <schema>_silver_dbz_<name> (dropped
and made again each run: a run's silver starts from its own snapshot); the
producer's folder in <schema>.<volume>. Prints one line a claim and a JSON summary.
"""

from __future__ import annotations

import argparse
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
SKILLS = os.path.join(HERE, "..", "..", "..")
for dep in ("lfc-rest", "lfc-change-source", "lfc-source-contract", "lfc-routing", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))

import json  # noqa: E402

from lfc_change_source import jobs  # noqa: E402
from lfc_change_source.producer import Spec, WorkspaceDebeziumServer  # noqa: E402

from zerobus_debezium import destination, route, workspace  # noqa: E402

connection_refused = route.connection_refused   # (its callers' name for it)


def existing_cluster(api, name: str) -> str:
    """A running cluster's id, by name or id."""
    from lfc_rest import compute
    c = compute.find(api, name)
    return c["cluster_id"] if c else name


def classic_snapshot(r, a, login: dict):
    """rounds' snapshot for --classic-snapshot (None: the connection's, --snap)."""
    if not a.classic_snapshot:
        return None
    from zerobus_debezium import classic_snap
    if a.classic_snapshot == "debezium":   # Debezium's own snapshot: through the log, no cluster needed
        return classic_snap.log_snapshot(r)
    if not a.classic_cluster:
        raise SystemExit("--classic-snapshot jdbc: with --classic-cluster (spark.read.jdbc runs there)")
    # lfc_user's password file on the driver (lfc_classic.engines); CockroachDB's insecure node: none
    pw_file = "" if a.engine == "cockroachdb" else f"/local_disk0/lfc/{a.engine}/lfc_user.pw"
    return classic_snap.jdbc_snapshot(r, existing_cluster(r.api, a.classic_cluster), login, pw_file, a.database)


def stop_producer_runs(api, name: str, folder: str) -> tuple:
    """--cleanup's stop: this producer's runs (a one-time run per start, named debezium-<name>-<time>) get a STOP file, then
    are cancelled; then the active-only list is checked for them. (name, folder) -> (stopped, detail)."""
    active = lambda: jobs.active_runs(api, f"debezium-{name}-")  # noqa: E731
    try:
        todo = active()
        if not todo:
            return True, "no active run of this producer"
        api.upload(f"{folder}/STOP", b"stop")   # the notebook's loop ends and Debezium flushes its offsets
        for x in todo:
            jobs.cancel(api, x["run_id"])
        left = active()
        return (not left), ("cancelled " + ", ".join(str(x["run_id"]) for x in todo)
                            + ("" if not left else f"; still active: {[x['run_id'] for x in left]}"))
    except Exception as x:  # noqa: BLE001 -- reported as a failed claim; cleanup goes on
        return False, f"{type(x).__name__}: {str(x)[:300]}"


def main(argv=None) -> int:
    sys.stdout.reconfigure(line_buffering=True)   # each claim as it's made, piped or redirected too
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    route.add_args(ap)
    ap.add_argument("--scope", required=True, help="the secret scope with zb-client-secret; the db password goes there")
    for k in ("notebook", "package", "zb-client-id"):
        ap.add_argument(f"--{k}")
    ap.add_argument("--node-type", help="run Debezium Server on a classic single-node cluster of this node type "
                                        "(e.g. Standard_D4ds_v5); default: serverless")
    ap.add_argument("--debezium-cluster", default="", help="run Debezium Server on this running cluster (a name or "
                    "id), e.g. --classic-cluster's, where the source's database is localhost. Test and debug only, not production: lfc-source-classic's SKILL.md.")
    ap.add_argument("--password-key", default="", help="the source login's password: a key in --scope already (not put "
                    "there from the slot's login, and not removed by --cleanup)")
    ap.add_argument("--under-flowthrough", action="store_true", help="the producer of a FlowThrough deployment: its silver "
                    "job is the applier, so no silver view, no snapshot tables here (the contract still is written)")
    ap.add_argument("--classic-snapshot", choices=("debezium", "jdbc"), help="with --classic-cluster: the snapshot "
                    "FlowThrough starts from: debezium, Debezium's own (snapshot.mode=initial, its read events in the "
                    "log); jdbc, spark.read.jdbc to localhost on that cluster. Test and debug only, not production: lfc-source-classic's SKILL.md.")
    a = ap.parse_args(argv)
    route.stop_on_term()
    if not a.cleanup and None in (a.notebook, a.package, a.zb_client_id):
        raise SystemExit("run_in_ws: --notebook --package --zb-client-id (or --cleanup)")
    r = route.Route(a, "dbz", "run_in_ws")
    n = r.names
    if a.cleanup:
        stopped = stop_producer_runs(r.api, n["name"], n["folder"])
        r.claim("stop", stopped[0], stopped[1])
        return r.cleanup(folders=[n["folder"]], secrets=[] if a.password_key else [(a.scope, n["pw_key"])])
    conn, login = r.prepare()
    pw_key = a.password_key or n["pw_key"]
    if not a.password_key:   # the source login's password goes to the scope (an outside source's is there already)
        destination.put_secret(r.api, a.scope, pw_key, login["password"])
    log = r.change_log(a.zb_client_id, a.log_table)
    r.wh.sql(f"CREATE VOLUME IF NOT EXISTS {destination.q(r.catalog, a.schema, a.volume)}")   # once, before the producer
    r.configure()
    opts = {**({"diff": True} if a.engine == "cockroachdb" and r.before else {}),
            **({"snapshot_mode": "initial"} if a.classic_snapshot == "debezium" else {})}
    params = workspace.producer_params(
        a.engine, a.package, r.catalog, a.schema, a.volume, login, a.service or a.database, a.scope, pw_key,
        a.zb_client_id, n["tag"], a.publication or "dbz_publication", 7200,
        db_schema=r.schema if a.engine == "oracle" else "",
        tables=r.e.include_schemas(r.schemas, r.tables, a.database),
        conn_options=json.dumps(opts) if opts else None,
        log_table=None if a.log_table == "cdc_log" else a.log_table)   # the notebook's default is cdc_log
    cluster = (existing_cluster(r.api, a.debezium_cluster) if a.debezium_cluster
               else jobs.single_node(r.api, a.node_type) if a.node_type else None)
    p = WorkspaceDebeziumServer(Spec(n["name"], log), r.api, a.notebook, n["folder"], params,
                                wait_s=1800 if cluster else 900, cluster=cluster)   # a classic cluster starts first
    try:
        t0 = time.time()
        p.start()
        r.started("start", True)
        r.claim("streaming", True, f"Debezium Server streaming {int(time.time() - t0)} s after submit ({p.run()['url']})")
        r.rounds(p, a.notebook, alive=p.active,
                 snapshot=classic_snapshot(r, a, login))
    except Exception as x:  # noqa: BLE001 -- recorded as a failed claim; the producer is stopped below
        r.claim("error", False, f"{type(x).__name__}: {str(x)[:500]}")
    finally:
        if not a.keep_running:
            try:
                if p.active():
                    r.claim("stop", p.stop() == "SUCCESS", "STOP file")
            except Exception as x:  # noqa: BLE001
                print(f"cleanup: {n['name']}: {x}", file=sys.stderr)
    return r.report()


if __name__ == "__main__":
    sys.exit(main())
