"""sweep: remove what the test's runs left behind, found by name (names.patterns: each name holds its run's epoch).

    python -m zerobus_debezium.sweep --profile <p> [--catalog <c>] [--vm-ip <vm> | --lima <instance>] [--apply]
        [--min-age 7200] [--keep-runs "<epoch> ..."] [--only-runs "<epoch> ..."]

A run cleans up when it exits; a run that's killed, or kept with --keep, leaves its objects:
    the host (--vm-ip over SSH, or --lima): containers <prefix>-{<src>,debezium<i>[-s<k>],sq,<app>-web<i>}-<E>,
        networks <prefix>-<src>-dbz-<E>, folders /tmp/dbz-<prefix>-<src>-<E>
    the workspace: pipelines <prefix>-<src>-<model>-dbz-silver-<E>[-p<k>], jobs (merge, fan-out), connections
        <prefix>-<src>-dbz-<E>, service principals <prefix>-zerobus-dbz-<E>, folders /Users/<me>/<src>_dbz_<E>, schemas
        <prefix>_<src>_<model>_dbz_<E>[_snap<i>|_s<k>|_silver<i>] in the catalog, and --dashboard's dashboards on
        them (/Users/<me>/flowthrough/FlowThrough <catalog>.<schema>)
(<src>: crdb, yb, pg, mysql, mssql, oracle, db2, informix; <prefix>: the user's, so other users' runs on a shared VM
are left alone). It skips runs younger than --min-age seconds (one may still be running) and the epochs in
--keep-runs; --only-runs sweeps just those, whatever their age. Prints its plan; removes nothing without --apply.

From a notebook or another caller: sweep.main([...]) with the same flags (run_all's --sweep does).
"""
from __future__ import annotations

import argparse
import os
import shlex
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
for dep in ("lfc-rest", "lfc-change-source", "lfc-source-contract", "lfc-routing", "lfc-log-silver"):   # a checkout: the sibling skills' packages
    sys.path.insert(0, os.path.join(HERE, "..", "..", "..", dep, "scripts"))

from lfc_change_source import jobs, pipeline  # noqa: E402
from lfc_log_silver import dashboard  # noqa: E402
from lfc_rest import Rest, target_catalog, uc  # noqa: E402
from lfc_rest.dashboard import trash as trash_dashboard  # noqa: E402

from zerobus_debezium import destination, names, runs, settings, source  # noqa: E402


class Sweep:
    def __init__(self, a: argparse.Namespace, now: float | None = None):
        self.a, self.now, self.n = a, now or time.time(), 0
        self.keep, self.only = set(a.keep_runs.split()), set(a.only_runs.split())

    def old(self, name: str) -> bool:
        """Sweep this name's run? Its epoch in --only-runs, or else old enough and not kept."""
        e = names.epoch_of(name)
        if e is None:
            return False
        if self.only:
            return str(e) in self.only
        return str(e) not in self.keep and self.now - e >= self.a.min_age

    def act(self, what: str, fn) -> None:
        """Say it; with --apply do it."""
        self.n += 1
        if not self.a.apply:
            print(f"would remove  {what}")
            return
        try:
            fn()
            print(f"removed  {what}")
        except Exception as x:  # noqa: BLE001 -- the rest are still swept
            print(f"FAILED   {what}: {str(x)[:200]}")


def host(a: argparse.Namespace):
    """go(cmd) on the runs' host, or None without --vm-ip or --lima."""
    if not (a.vm_ip or a.lima):
        return None
    return source.vm_run(settings.Settings(catalog=a.catalog or "", vm_ip=a.vm_ip, lima=a.lima, vm_user=a.vm_user,
                                           ssh_key=a.ssh_key))


def rm_from_container(podman: str, d: str) -> str:
    """The command that removes d from a container through podman (no sudo); d an absolute path below a folder."""
    parent, base = os.path.split(d.rstrip("/"))
    if not d.startswith("/") or not parent.strip("/") or not base or base in (".", ".."):
        raise ValueError(f"{d!r} isn't an absolute path below a folder")
    return (f"{podman} run --rm -v {shlex.quote(parent)}:/p docker.io/library/alpine:3 rm -rf "
            f"{shlex.quote('/p/' + base)}")


def sweep_host(sw: Sweep, go, pat: dict, podman: str) -> None:
    def names_of(cmd: str) -> list[str]:
        try:
            return go(cmd).split()
        except (RuntimeError, OSError) as x:
            print(f"host: {str(x)[:200]}", file=sys.stderr)
            return []
    for c in names_of(f"{podman} ps -a --format '{{{{.Names}}}}'"):
        if pat["container"].match(c) and sw.old(c):
            sw.act(f"container {c}", lambda c=c: go(f"{podman} rm -f --ignore {shlex.quote(c)}"))
    for x in names_of(f"{podman} network ls --format '{{{{.Name}}}}'"):
        if pat["network"].match(x) and sw.old(x):
            sw.act(f"network {x}", lambda x=x: go(f"{podman} network rm {shlex.quote(x)}"))
    for d in names_of("ls -d /tmp/dbz-* 2>/dev/null || true"):
        if pat["host_dir"].match(d) and sw.old(d):   # files containers wrote as their own user: removed from one
            sw.act(f"host dir {d}", lambda d=d: go(rm_from_container(podman, d)))


def sweep_workspace(sw: Sweep, api, pat: dict, prefix: str, me: str, catalog: str) -> None:
    for p in pipeline.listed(api, f"{prefix}-%-dbz-silver-%"):
        if pat["pipeline"].match(p["name"]) and sw.old(p["name"]):
            sw.act(f"pipeline {p['name']}", lambda p=p: pipeline.delete(api, p["pipeline_id"]))
    for j in jobs.listed(api):
        nm = j.get("settings", {}).get("name", "")
        if pat["job"].match(nm) and sw.old(nm):
            sw.act(f"job {nm}", lambda j=j: jobs.delete_job(api, j["job_id"]))
    for c in uc.connections(api):
        if pat["connection"].match(c["name"]) and sw.old(c["name"]):
            sw.act(f"connection {c['name']}", lambda c=c: uc.delete_connection(api, c["name"]))
    for s in destination.principals(api, f"{prefix}-zerobus-dbz-", "sw"):
        if pat["principal"].match(s["displayName"]) and sw.old(s["displayName"]):
            sw.act(f"service principal {s['displayName']}", lambda s=s: destination.delete_principal(api, s["id"]))
    for w in jobs.folder_entries(api, f"/Users/{me}"):
        if pat["folder"].match(w.get("path", "")) and sw.old(w["path"]):
            sw.act(f"folder {w['path']}", lambda w=w: jobs.delete_folder(api, w["path"]))
    try:   # --dashboard's, on the run's silver schemas; a failed lookup leaves the schemas still swept
        found = dashboard.deployed(api, catalog, me)
    except Exception as x:  # noqa: BLE001
        print(f"dashboards not looked up: {str(x)[:200]}")
        found = {}
    for sch, did in found.items():
        if pat["schema"].match(sch) and sw.old(sch):
            sw.act(f"dashboard FlowThrough {catalog}.{sch}", lambda did=did: trash_dashboard(api, did))
    for s in uc.schemas(api, catalog):
        if pat["schema"].match(s["name"]) and sw.old(s["name"]):
            sw.act(f"schema {catalog}.{s['name']}", lambda s=s: uc.delete_schema(api, f"{catalog}.{s['name']}"))


def args(argv: list[str]) -> argparse.Namespace:
    ap = runs.parser("sweep", __doc__)
    ap.add_argument("--podman", default=settings.Settings.podman)
    ap.add_argument("--prefix", default=None, help="default: the user's (names.prefix_of)")
    ap.add_argument("--min-age", type=int, default=7200)
    ap.add_argument("--keep-runs", default="")
    ap.add_argument("--only-runs", default="")
    ap.add_argument("--apply", action="store_true")
    return ap.parse_args(argv)


def main(argv: list[str] | None = None, api=None) -> int:
    a = args(list(sys.argv[1:] if argv is None else argv))
    api = api or Rest.connect(a.profile)
    me = api.me()["userName"]
    prefix = a.prefix or names.prefix_of(me)
    pat, sw = names.patterns(prefix), Sweep(a)
    go = host(a)
    if go:
        sweep_host(sw, go, pat, a.podman)
    sweep_workspace(sw, api, pat, prefix, me, target_catalog(api, a.catalog))
    if sw.n == 0:
        print(f"nothing to sweep (runs younger than {a.min_age}s and --keep-runs are left)")
    elif not a.apply:
        print("plan only: run again with --apply")
    return 0


if __name__ == "__main__":
    sys.exit(main())
