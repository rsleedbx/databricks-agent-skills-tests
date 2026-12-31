"""run_in_vm: Debezium outside the workspace. A source's existing tables through FlowThrough by Debezium Server in a
container on a host of yours (Podman, reached over ssh), writing through its Zerobus sink into the workspace's change
log; then, as run_in_ws does, a snapshot of each table once its first change has landed (through a UC connection that's
there already), and FlowThrough silver rounds (route).

    python -m zerobus_debezium.run_in_vm --profile <p> [--catalog <c>] --schema <s> --engine cockroachdb \\
        --vm-ip <host> --slot-host <vm> --slot-name ft-tpcc-crdb --database tpcc --source-schema public \\
        --tables warehouse,district,history --connection <uc connection> \\
        --zb-client-id <application id> --zb-secret-file <0600 file> [--capture] [--verify] [--dashboard]
    python -m zerobus_debezium.run_in_vm --cleanup --profile <p> [--catalog <c>] --schema <s> --engine cockroachdb \\
        --slot-name ft-tpcc-crdb --vm-ip <host> [--snap <method>]   # remove what that producer made

The host keeps the producer's folder (/tmp/<producer>-<schema>: its settings, offsets and the two secrets, 0600) and its
container; the principal is yours (--zb-client-id), granted on the change log. It keeps what it made until --cleanup
removes the container, its network and folder on the host, and in the workspace the dashboard on its silver schema,
the query-based snapshot pipeline and the snapshot and silver schemas. The change log stays (other producers write to
it), and so do --connection and the principal. A source on the host itself is reached at host.containers.internal.
"""
from __future__ import annotations

import argparse
import os
import shlex
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
SKILLS = os.path.join(HERE, "..", "..", "..")
for dep in ("lfc-rest", "lfc-change-source", "lfc-source-contract", "lfc-routing", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))

from lfc_change_source.producer import DebeziumServer, Spec  # noqa: E402
from lfc_source_contract.slot import ssh_run  # noqa: E402

from zerobus_debezium import destination, engines, route, settings  # noqa: E402

READY = {"cockroachdb": "POLLING_TASKS"}   # the connector's line that says it streams (CockroachDB logs no "Starting streaming")


def zerobus_sink(api, client_id: str, log: str) -> dict:
    """Debezium Server's Zerobus sink into the change log (quoted or not), its secret a placeholder the host fills
    (@ZB_SECRET@): events up to 10 MB."""
    return engines.sink_properties(destination.endpoint(api), api.host, client_id, "@ZB_SECRET@", log.replace("`", ""),
                                   max_record_bytes=10000000)


def host_producer(go, home: str, template: str, text: str, name: str, log: str, tables, image: str, network: str,
                  podman: str, folder: str, seq: str, ready: str | None, secrets: dict, wait_s: int = 600) -> DebeziumServer:
    """A Debezium Server in a container on the host, not started: its settings template written there (0600; the
    secrets stay placeholders, filled from their files on the host at the start)."""
    go(f"umask 077; cat > {template}", text)
    return DebeziumServer(Spec(name, log.replace("`", ""), tuple(tables)), go, home, template, image, network,
                          podman=podman, wait_s=wait_s, folder=folder, seq=seq, ready=ready, secrets=secrets)


def host_of(a) -> str:
    """The source's address as the container sees it: host.containers.internal for a source on the host itself."""
    return a.dbz_db_host or ("host.containers.internal" if (a.host or a.slot_host) == a.vm_ip else (a.host or a.slot_host))


def main(argv=None) -> int:
    sys.stdout.reconfigure(line_buffering=True)   # each claim as it's made, piped or redirected too
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    route.add_args(ap)
    ap.add_argument("--vm-ip", required=True, help="the host Debezium Server runs on (Podman, over ssh)")
    ap.add_argument("--vm-user", default=settings.Settings.vm_user)
    ap.add_argument("--ssh-key", default=settings.Settings.ssh_key)
    ap.add_argument("--podman", default=settings.Settings.podman)
    ap.add_argument("--dbz-image", default=settings.DBZ_IMAGE)
    ap.add_argument("--dbz-db-host", help="the source's address from the container (default: see the module doc)")
    ap.add_argument("--zb-client-id", help="the service principal Zerobus writes as (its application id)")
    ap.add_argument("--zb-secret-file", help="its OAuth secret: a file (0600), copied to the host's folder")
    a = ap.parse_args(argv)
    route.stop_on_term()
    if not a.cleanup and None in (a.zb_client_id, a.zb_secret_file):
        raise SystemExit("run_in_vm: --zb-client-id --zb-secret-file (or --cleanup)")
    r = route.Route(a, "dbzvm", "run_in_vm")
    n, e, P = r.names, r.e, a.podman
    name = n["name"]   # the events' topic prefix; the host's container, network and folder also carry the schema
    box = f"{name}-{a.schema.replace('_', '-')}"
    rd, net = f"/tmp/{box}", box
    go = ssh_run(a.vm_ip, os.path.expanduser(a.ssh_key), a.vm_user, sudo=False)
    if a.cleanup:
        try:
            go(f"{P} rm -f --ignore {shlex.quote(box)} >/dev/null; {P} network rm {shlex.quote(net)} >/dev/null 2>&1; "
               f"rm -rf -- {shlex.quote(rd)} 2>/dev/null || sudo -n rm -rf -- {shlex.quote(rd)}; true")
            print(f"cleanup: host {a.vm_ip}: container, network and {rd} removed", file=sys.stderr)
        except RuntimeError as x:
            print(f"cleanup: host {a.vm_ip}: {x}", file=sys.stderr)
        return r.cleanup()
    conn, login = r.prepare()
    log = r.change_log(a.zb_client_id)
    r.configure()
    with open(os.path.expanduser(a.zb_secret_file)) as f:
        go(f"umask 077; mkdir -p {rd} && cat > {rd}/zb.secret", f.read().strip())   # on stdin: no command line has it
    go(f"umask 077; cat > {rd}/src.pw", login["password"])
    tables = e.include_schemas(r.schemas, r.tables, a.database)
    src = {**login, "host": host_of(a), "password": "@SRC_PW@", "slot": n["tag"],
           "publication": a.publication or "dbz_publication",
           **({"diff": r.before, "server_name": n["prefix"]} if a.engine == "cockroachdb" else {})}
    props = e.source_properties(src, "/debezium/data", name, heartbeat_ms=10000, tables=tables)
    props.update(zerobus_sink(r.api, a.zb_client_id, log))
    go(f"{P} network exists {shlex.quote(net)} || {P} network create {shlex.quote(net)} >/dev/null")
    d = host_producer(go, rd, f"{rd}/template.properties", engines.render(props), box, log, tables.split(","),
                      a.dbz_image, net, P, f"{rd}/server", e.seq, READY.get(a.engine),
                      {"@ZB_SECRET@": f"{rd}/zb.secret", "@SRC_PW@": f"{rd}/src.pw"})
    started = False
    try:
        t0 = time.time()
        d.start()
        started = True
        r.started("start", True)
        r.claim("streaming", True, f"Debezium Server streaming {int(time.time() - t0)} s after its start on {a.vm_ip} "
                                   f"({a.dbz_image})")
        r.rounds(d, alive=lambda: go(f"{P} inspect -f '{{{{.State.Running}}}}' {shlex.quote(box)} 2>/dev/null || true")
                 .strip() == "true")
    except Exception as x:  # noqa: BLE001 -- recorded as a failed claim; the producer is stopped below
        r.claim("error", False, f"{type(x).__name__}: {str(x)[:500]}")
        if not started:   # its own log: why it didn't start
            print(go(f"{P} logs --tail 40 {shlex.quote(box)} 2>&1 || true")[-3000:], file=sys.stderr)
    finally:
        if not a.keep_running:
            try:
                d.stop()   # its offsets flushed; the container and folder stay until --cleanup
                r.claim("stop", True, "podman stop")
            except Exception as x:  # noqa: BLE001
                print(f"cleanup: {name}: {x}", file=sys.stderr)
    return r.report()


if __name__ == "__main__":
    sys.exit(main())
