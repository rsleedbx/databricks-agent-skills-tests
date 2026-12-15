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
        --slot-name mysql --scope <scope> [--snap <method>]   # remove what that producer made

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
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
SKILLS = os.path.join(HERE, "..", "..", "..")
for dep in ("lfc-rest", "lfc-change-source", "lfc-source-contract", "lfc-routing", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))

from lfc_change_source.cdc_log import SEQUENCES
from lfc_change_source.contract import Position
from lfc_change_source.engine import Warehouse
from lfc_change_source.producer import Spec, WorkspaceDebeziumServer
from lfc_log_silver import combine, dashboard
from lfc_rest import Rest, target_catalog, uc
from lfc_source_contract import federation
from lfc_source_contract.slot import Slot

from zerobus_debezium import destination, engines, workspace
from zerobus_debezium import snaps as snap_rules   # (main's snaps: the snapshot tables)


def connection_refused(conn: dict, how: str, engine: str) -> str:
    """Why --connection (its UC record) can't take the snapshot method `how`: jdbc reads through a TYPE JDBC one, qbc
    through the engine's own type (federation.TYPES), or ''."""
    want = "JDBC" if how == "jdbc" else federation.TYPES.get(engine, "")
    got = conn.get("connection_type", "")
    return "" if got == want else (f"--connection {conn.get('name')}: {got or 'no'} type, and --snap {how} reads "
                                   f"through a {want or 'supported'} one")


def positions(wh, log: str, e, dests: dict) -> dict:
    """{table: its newest event's position in the log}, read just before the snapshot: the snapshot's position. Changes
    after it are applied on the snapshot; those before it are in it already. A keyed table's later changes carry whole
    rows, so one landing during the snapshot's read reapplies harmlessly; a keyless table's insert in that window counts
    twice (a short window: the snapshot runs right after)."""
    out = {}
    for t, d in dests.items():
        v = wh.sql(f"SELECT max({SEQUENCES[e.seq]}) FROM {log} WHERE destination = '{d}'").collect()[0][0]
        out[t] = Position(e.seq, str(v)) if v is not None else None
    return out


def check(wh, silver_schema: str, srcs: dict, snaps: dict, to, at: dict) -> dict:
    """{table: (extra, missing)}: silver against the snapshot at its position and the log up to `to`
    (combine.current_sql)."""
    out = {}
    for t, s in srcs.items():
        want = combine.current_sql(s, f"SELECT * FROM {snaps[t]}", at.get(t), to)
        cols = ", ".join(f"`{c}`" for c in s.columns)
        have = f"{silver_schema}.`{t}`"
        out[t] = tuple(int(wh.sql(f"SELECT count(*) FROM ((SELECT {cols} FROM {x}) EXCEPT ALL (SELECT {cols} FROM {y}))")
                           .collect()[0][0]) for x, y in ((have, f"({want})"), (f"({want})", have)))
    return out


def names_of(a, catalog: str, how: str) -> dict:
    """What this producer's objects are called: from the engine and the slot name, so --cleanup finds them again."""
    name = f"dbz-{a.engine}-{a.slot_name}"
    tag = a.slot_name.replace("-", "_")
    return {"name": name, "prefix": name.replace("-", "_"), "tag": tag, "pw_key": f"{a.slot_name}-dbz-password",
            "snap": snap_rules.apart(f"{a.schema}_snap_dbz_{tag}", how),   # jdbc's beside qbc's streaming tables
            "silver": f"{a.schema}_silver_dbz_{tag}", "pipeline": f"{name}-snapshot",
            "folder": f"/Volumes/{catalog}/{a.schema}/{a.volume}/{name}"}


def cleanup(api, a, catalog: str, how: str) -> int:
    """--cleanup: remove what this producer made (workspace.cleanup); the change log and --connection stay."""
    n = names_of(a, catalog, how)
    failed = workspace.cleanup(api, catalog, api.me()["userName"], [n["silver"], n["snap"]],
                               pipelines=[n["pipeline"]], folders=[n["folder"]], secrets=[(a.scope, n["pw_key"])])
    for f in failed:
        print(f"cleanup: {f}", file=sys.stderr)
    print(f"cleanup: {n['name']}: {'done' if not failed else f'{len(failed)} left'} (the change log and the connection "
          "stay)")
    return 1 if failed else 0


RUN_ONLY = ("slot-host", "source-schema", "tables", "connection", "notebook", "package", "zb-client-id")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    for k in ("profile", "schema", "engine", "slot-name", "scope"):
        ap.add_argument(f"--{k}", required=True)
    for k in RUN_ONLY:   # a run's; --cleanup needs only the names
        ap.add_argument(f"--{k}")
    ap.add_argument("--catalog", help="default: the workspace's (lfc_rest.target_catalog)")
    ap.add_argument("--cleanup", action="store_true", help="remove what this producer made, and stop")
    ap.add_argument("--database", default="", help="SQL Server, MySQL, PostgreSQL, Db2: the tables' database")
    ap.add_argument("--service", default="", help="Oracle: the PDB (the connector's pdb.name, QBC's catalog)")
    ap.add_argument("--keys", default="", help="table=col1+col2,...: each keyed table's key; others are keyless")
    ap.add_argument("--precision", default="", help="col=digits,...: a temporal column's digits of fraction where "
                                                     "they aren't 6 (Debezium's unit follows them)")
    ap.add_argument("--volume", default="debezium")
    ap.add_argument("--publication", default="", help="PostgreSQL: the publication with the tables")
    ap.add_argument("--slot-key", default="~/.ssh/lfc_slot_ed25519")
    ap.add_argument("--admin-key", help="the VM admin login, for an engine with shell setup steps (Db2)")
    ap.add_argument("--admin-user", default="azureuser")
    ap.add_argument("--owner", help="your owner name on the VM (the container's name), for shell steps")
    ap.add_argument("--capture", action="store_true", help="set up change capture on the tables first")
    ap.add_argument("--restart-ok", action="store_true", help="the capture may restart the database (Db2's ASN)")
    ap.add_argument("--snap", choices=tuple(snap_rules.WIRED["workspace"]),
                    help="the snapshot method (lfc_change_source.snapshot): qbc, a query-based pipeline through "
                         "--connection (the engine's own type); jdbc, Spark's jdbc read in a job through --connection "
                         "(TYPE JDBC; not Informix yet); default: the engine's (qbc, else jdbc)")
    ap.add_argument("--change-source-package", help="the jdbc snapshot's lfc_change_source wheel or archive")
    ap.add_argument("--host", help="with --user: the database's address (else the slot's up gives the login)")
    ap.add_argument("--port", type=int)
    ap.add_argument("--user", help="Debezium's login, instead of the slot's lfc_user (Oracle: c##dbzuser)")
    ap.add_argument("--password-file", help="--user's password: a file (0600)")
    ap.add_argument("--password-container-env", help="--user's password: this variable in the database's container, "
                                                      "read through the VM admin login (Informix's informix)")
    ap.add_argument("--rounds", type=int, default=2)
    ap.add_argument("--round-wait", type=int, default=90, help="seconds between silver rounds")
    ap.add_argument("--keep-running", action="store_true", help="leave Debezium streaming at the end")
    ap.add_argument("--observe", type=int, default=0, help=snap_rules.OBSERVE)
    ap.add_argument("--verify", action="store_true", help="each round: every silver table against the snapshot and "
                                                          "the log up to the round's position (combine.current_sql)")
    ap.add_argument("--dashboard", action="store_true", help="the FlowThrough dashboard on the silver schema, after "
                                                             "the first round (lfc_log_silver.dashboard)")
    a = ap.parse_args(argv)
    missing = [f"--{k}" for k in RUN_ONLY if not a.cleanup and getattr(a, k.replace("-", "_")) is None]
    if missing:
        raise SystemExit(f"run_in_ws: {' '.join(missing)} (or --cleanup)")
    if snap_rules.observe_refused(a.observe, a.rounds):
        raise SystemExit(snap_rules.observe_refused(a.observe, a.rounds))

    e = engines.get(a.engine)
    try:   # checked before Debezium starts
        how = engines.snapshot_method(e.name, a.change_source_package, a.snap)
    except ValueError as x:
        raise SystemExit(str(x)) from None
    api = Rest.connect(a.profile)
    try:
        catalog = target_catalog(api, a.catalog)
    except ValueError as x:
        raise SystemExit(f"run_in_ws: {x}") from None
    if a.cleanup:
        return cleanup(api, a, catalog, how)
    tables = [t.strip() for t in a.tables.split(",") if t.strip()]
    keys = {k: [c for c in v.split("+") if c] for k, v in (x.split("=", 1) for x in a.keys.split(",") if x)}
    precision = {k.lower(): int(v) for k, v in (x.split("=", 1) for x in a.precision.split(",") if x)}
    why = connection_refused(uc.connection(api, a.connection), how, e.name)
    if why:   # checked before Debezium starts too
        raise SystemExit(why)
    wh = Warehouse.pick(api)
    slot = Slot(a.slot_host, a.slot_name, key=a.slot_key, owner=a.owner, admin_user=a.admin_user)
    if a.user:   # a login of the test's own: no slot up (on a long-running demo database it re-applies lfc_user)
        if a.password_file:
            with open(os.path.expanduser(a.password_file)) as f:
                pw = f.read().strip()
        elif a.password_container_env:
            pw = slot.container(f"printenv {a.password_container_env}", a.admin_key, a.owner).strip()
        else:
            raise SystemExit("--user needs --password-file or --password-container-env")
        conn = {"host": a.host, "port": a.port, "user": a.user, "password": pw}
    else:
        info = slot.up(a.engine)
        conn = {"host": info["host"], "port": info["port"], "user": info["user"], "password": info.pop("password")}
    for k, v in (("database", a.database), ("service", a.service), ("owner", a.source_schema),
                 ("publication", a.publication)):
        if v:
            conn[k] = v
    login = dict(conn, user="c##dbzuser") if a.engine == "oracle" and not a.user else conn   # Oracle: LogMiner's user
    n = names_of(a, catalog, how)
    name, prefix = n["name"], n["prefix"]
    results = []

    def claim(cid, ok, detail):
        results.append({"claim": cid, "ok": bool(ok), "detail": detail})
        print(f"{'PASS' if ok else 'FAIL'} {a.engine} {cid}: {detail}", flush=True)

    if a.capture:
        slot.setup(e.capture(conn, a.source_schema, tables, restart=a.restart_ok), admin_key=a.admin_key, owner=a.owner)
        claim("capture", True, f"change capture on {a.source_schema}.{','.join(tables)}")
    destination.put_secret(api, a.scope, n["pw_key"], login["password"])
    log = destination.change_log(wh, catalog, a.schema, principal=a.zb_client_id)
    params = workspace.producer_params(
        a.engine, a.package, catalog, a.schema, a.volume, login, a.service or a.database, a.scope, n["pw_key"],
        a.zb_client_id, f"dbz_{n['tag']}", a.publication or "dbz_publication", 7200,
        db_schema=a.source_schema if a.engine == "oracle" else "", tables=e.include(a.source_schema, tables, a.database))
    p = WorkspaceDebeziumServer(Spec(name, log), api, a.notebook, n["folder"], params)
    silver_schema = destination.q(catalog, n["silver"])
    dash: dict = {}   # --dashboard: {silver schema: its URL}
    try:
        t0 = time.time()
        p.start()
        claim("streaming", True, f"Debezium Server streaming {int(time.time() - t0)} s after submit ({p.run()['url']})")
        end, dests = time.time() + 600, {}
        while time.time() < end:   # the source's own changes: each table's first event in the log
            dests = workspace.destinations(wh, log, prefix, tables)
            if len(dests) == len(tables):
                break
            time.sleep(20)
        claim("changes-landed", len(dests) == len(tables), f"destinations {dests}")
        if len(dests) != len(tables):
            return 1
        at = positions(wh, log, e, dests)   # the snapshot's position: each table's newest event, just before it
        got_s = workspace.snapshot(api, wh, e.name, how, a.connection, catalog, n["snap"], n["pipeline"],
                                   {t: (a.database or a.service, a.source_schema, t) for t in tables}, keys,
                                   f"{os.path.dirname(a.notebook)}/jdbc_snapshot", a.change_source_package)
        if got_s["state"] != "COMPLETED":
            raise RuntimeError(f"{how} snapshot {got_s['state']}: {got_s['link']} {got_s.get('error') or ''}")
        snaps = got_s["tables"]
        claim("snapshot", True, f"{snaps}")
        srcs = {t: workspace.cdc_source(e, log, prefix, t, d, keys.get(t, []), workspace.columns_of(wh, snaps[t]),
                                        precision) for t, d in dests.items()}
        workspace.fresh_schema(wh, silver_schema)
        for i in range(a.rounds):
            if i:
                time.sleep(a.round_wait)   # the source's changes go on; the next round picks them up
            # the newest of the tables' positions: numbers by length then digits (text would put 9 after 10); the TEXT
            # kinds are fixed-width, so the same key orders them too
            to = max((s.watermark(wh) for s in srcs.values()), key=lambda x: (len(x.value), x.value))
            got = workspace.silver_step(wh, silver_schema, srcs, to, a.engine, how, log,
                                        {t: {"snapshot_table": snaps[t], "position": at.get(t)} for t in srcs},
                                        a.observe)
            if a.dashboard:   # after the round made silver's state; one that failed is tried again next round
                dash = dashboard.each(api, wh.id, catalog, [n["silver"]], log, have=dash)
            built = {t: s for t, s in srcs.items() if t not in got.get("left_out", ())}   # --observe: keyless wait
            rows = {t: int(wh.sql(f"SELECT count(*) FROM {silver_schema}.`{t}`").collect()[0][0]) for t in built}
            wait = f"; no silver yet (keyless): {got['left_out']}" if got.get("left_out") else ""
            at_ = f"observing (views), against the whole log{wait}" if "observing" in got else f"at {to}"
            if a.verify:   # an observed table is a view: the whole log, read in the same statement as what it's checked against
                bad = check(wh, silver_schema, built, snaps, None if "observing" in got else to, at)
                claim(f"silver-{i + 1}", all(b == (0, 0) for b in bad.values()),
                      f"routes {got['routes']} {at_}: (extra, missing) vs snapshot + log {bad}; rows {rows} after")
            else:
                claim(f"silver-{i + 1}", True, f"routes {got['routes']} {at_}: rows {rows}")
    except Exception as x:  # noqa: BLE001 -- recorded as a failed claim; the producer is stopped below
        claim("error", False, f"{type(x).__name__}: {str(x)[:500]}")
    finally:
        if not a.keep_running:
            try:
                if p.active():
                    claim("stop", p.stop() == "SUCCESS", "STOP file")
            except Exception as x:  # noqa: BLE001
                print(f"cleanup: {name}: {x}", file=sys.stderr)
    ok = all(x["ok"] for x in results)
    print(json.dumps({"engine": a.engine, "ok": ok, "producer": name, "log": log, "silver": silver_schema,
                      "dashboards": dash, "results": results}, indent=1))
    print(f"kept: {silver_schema}, {destination.q(catalog, n['snap'])}, the dashboard; remove them with --cleanup "
          "(the same --profile --catalog --schema --engine --slot-name --scope --snap)", file=sys.stderr)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
