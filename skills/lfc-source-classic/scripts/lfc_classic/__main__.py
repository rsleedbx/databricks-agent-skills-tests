"""python -m lfc_classic: a source database on a workspace's classic cluster (its driver), its files folder a UC Volume.
Test and debug only, not a production deployment (why, and what production uses: lfc-source-classic's SKILL.md, "Test and debug only").

    python -m lfc_classic up cockroachdb --profile P --catalog C --schema S [--volume io] [--name N] [--node-type T]
    python -m lfc_classic sql cockroachdb --profile P --name N "SELECT 1" [--database D]
    python -m lfc_classic workload cockroachdb --profile P --name N tpcc --init --args=--warehouses=10
    python -m lfc_classic workload cockroachdb --profile P --name N tpcc "--args=--warehouses=10 --duration=10m" --log L
    python -m lfc_classic sh --profile P --name N "ls -la /local_disk0/lfc"
    python -m lfc_classic catalog cockroachdb --profile P --name N --database tpcc --schema public \
        --out /Volumes/C/S/io/cockroachdb/catalog/tpcc.public.json   # the catalog file a route reads (--source-catalog)
    python -m lfc_classic status --profile P --name N [--engine E] [--producer /Volumes/..] [--log c.s.t]   # debug view
    python -m lfc_classic down --profile P --name N [--delete]

up prints one JSON line: cluster_id, url, files (the Volume folder the database's nodelocal://self/ is), engine,
version, context (the execution context the server is a child of: kept open, as the Volume needs; down closes it).
--profile picks the workspace on a laptop; leave it out in a workspace. The name defaults to
<you>-lfc-classic-<engine>.
"""
from __future__ import annotations

import argparse
import base64
import json
import sys
import time

from lfc_rest import compute as cluster

from . import TEST_ONLY, catalog, engines, status


def _api(profile):
    from lfc_rest import Rest
    return Rest.connect(profile)


def default_name(api, engine: str) -> str:
    user = api.me()["userName"].split("@")[0].replace(".", "")
    return f"{user}-lfc-classic-{engine}"


def up(api, engine: str, catalog: str, schema: str, volume: str = "io", name: str = "", node: str = "",
       idle_minutes: int = 60, nodes: int = 1) -> dict:
    """The volume (made if missing), the cluster (made or started), the engine installed and started with its files
    folder in the volume."""
    from lfc_rest import uc
    e = engines.get(engine)
    uc.ensure_schema(api, catalog, schema)
    uc.ensure_volume(api, catalog, schema, volume)
    name = name or default_name(api, engine)
    cid = cluster.ensure(api, name, node or cluster.node_type(api.host, 8), idle_minutes)
    cluster.share(api, cid)   # users can view and attach (the database's tests run there)
    files = f"/Volumes/{catalog}/{schema}/{volume}/{engine}"
    with cluster.Shell(api, cid) as sh:
        sh.check(e.install())
        sh.check(e.prepare(files))
        owner = sh.run(f"cat {e.home}/context 2>/dev/null")[1].strip()
        if sh.run(e.ready())[0] != 0:   # not answering: started as a child of a context kept open (cluster.Shell)
            keeper = cluster.Shell(api, cid, keep=True).__enter__()
            for i in range(nodes):
                keeper.spawn(e.argv(files, i, nodes), e.log(i))
            owner = keeper.ctx
            sh.check(f"echo {owner} > {e.home}/context")
            if nodes > 1:
                for _ in range(30):   # each node listening before init
                    if sh.run(e.init())[0] == 0:
                        break
                    time.sleep(2)
                else:
                    raise RuntimeError(f"{engine}: {nodes} nodes not initialized: {sh.run(e.init())[1][-500:]}")
        sh.check(e.wait(), timeout_s=600)
        if hasattr(e, "login"):   # lfc_user, its password the driver's file (driver_slot up gives it)
            sh.check(e.login())
        sh.check(slot_record_sh(e.name, e.slot_record(files)))   # what lfc_source_contract.ClassicSlot reads
    return {"cluster_id": cid, "url": cluster.url(api, cid), "name": name, "engine": engine, "version": e.version,
            "files": files, "nodelocal": "nodelocal://self/", "context": owner, "nodes": nodes}


SLOTS = "/local_disk0/lfc/slots"   # lfc_source_contract.driver_slot.HOME


def slot_record_sh(name: str, rec: dict) -> str:
    """Bash writing the slot record <SLOTS>/<name>.json on the driver."""
    data = base64.b64encode(json.dumps(rec, indent=1).encode()).decode()
    return f"mkdir -p {SLOTS} && echo {data} | base64 -d > {SLOTS}/{name}.json"


def down(api, name: str, delete: bool = False, keep_cluster: bool = False) -> str:
    """Each engine's server stopped and its context closed, then the cluster terminated (deleted when asked; kept
    running with keep_cluster)."""
    cid = _cid(api, name)
    c = api.get(f"{cluster.CLUSTERS}/get", cluster_id=cid)
    if c.get("state") == "RUNNING":
        with cluster.Shell(api, cid) as sh:
            for e in engines.ENGINES.values():
                owner = sh.run(f"cat {e.home}/context 2>/dev/null")[1].strip()
                sh.run(e.stop())
                if owner:
                    cluster.Shell(api, cid, ctx=owner).close()
                    sh.run(f"rm -f {e.home}/context")
    if not keep_cluster:
        cluster.terminate(api, cid, delete)
    return cid


def script_call(path: str, args: list) -> str:
    """Python that runs a local script's main(args) in a context (its module code, not its __main__ block)."""
    with open(path) as f:
        src = f.read()
    return (f"_lfc = {{'__name__': 'lfc_classic_py'}}\nexec(compile({src!r}, {path!r}, 'exec'), _lfc)\n"
            f"_lfc['main']({list(args)!r})")


def _cid(api, name: str) -> str:
    c = cluster.find(api, name)
    if not c:
        raise SystemExit(f"no cluster named {name}: run up first")
    return c["cluster_id"]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m lfc_classic", description=__doc__.split("\n\n")[0], epilog=TEST_ONLY)
    ap.add_argument("--profile")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("up")
    p.add_argument("engine")
    p.add_argument("--catalog", required=True)
    p.add_argument("--schema", required=True)
    p.add_argument("--volume", default="io")
    p.add_argument("--name", default="")
    p.add_argument("--node-type", default="")
    p.add_argument("--idle-minutes", type=int, default=60)
    p.add_argument("--nodes", type=int, default=1, help="CockroachDB: this many nodes on the driver, one cluster")
    for c in ("sql", "workload"):
        q = sub.add_parser(c)
        q.add_argument("engine")
        q.add_argument("--name", default="")
    sub.choices["sql"].add_argument("query")
    sub.choices["sql"].add_argument("--database", default="", help="in this database (default: the engine's)")
    w = sub.choices["workload"]
    w.add_argument("kind")
    w.add_argument("--init", action="store_true")
    w.add_argument("--args", default="")
    w.add_argument("--log", default="", help="a run detached, its output in this file on the driver")
    y = sub.add_parser("py", help="a local stdlib Python script's main(argv) run on the driver (where the files are)")
    y.add_argument("--name", required=True)
    y.add_argument("script")
    y.add_argument("args", nargs=argparse.REMAINDER)
    c = sub.add_parser("catalog", help="the source catalog file (lfc_source_catalog.source_file) into the Volume")
    c.add_argument("engine")
    c.add_argument("--name", default="")
    c.add_argument("--database", required=True)
    c.add_argument("--schema", required=True)
    c.add_argument("--out", required=True, help="a /Volumes/... file")
    s = sub.add_parser("sh")
    s.add_argument("--name", required=True)
    s.add_argument("script")
    t = sub.add_parser("status", help="one view of the database, Debezium Server and the change log (debugging); "
                   "exit 1 when it finds a problem", epilog=TEST_ONLY)
    status.add_args(t)
    d = sub.add_parser("down")
    d.add_argument("--name", required=True)
    d.add_argument("--delete", action="store_true")
    d.add_argument("--keep-cluster", action="store_true", help="only the servers stopped and their contexts closed")
    for x in sub.choices.values():   # --profile after the subcommand too
        x.add_argument("--profile", dest="profile2")
    a = ap.parse_args(argv)
    api = _api(a.profile or a.profile2)
    if a.cmd == "up":
        print(json.dumps(up(api, a.engine, a.catalog, a.schema, a.volume, a.name, a.node_type, a.idle_minutes, a.nodes)))
        return 0
    if a.cmd == "status":
        argv2 = ["--name", a.name, "--engine", a.engine, "--database", a.database, "--producer", a.producer,
                 "--log", a.log, "--lines", str(a.lines)]
        return status.main(argv2 if a.name else argv2[2:], api=api)
    if a.cmd == "down":
        cid = down(api, a.name, a.delete, a.keep_cluster)
        print(f"servers stopped on {cid}" if a.keep_cluster else f"terminated{' and deleted' if a.delete else ''} {cid}")
        return 0
    name = getattr(a, "name", "") or default_name(api, a.engine)
    with cluster.Shell(api, _cid(api, name)) as sh:
        if a.cmd == "py":
            print(sh.python(script_call(a.script, a.args), timeout_s=3600) or "")
            return 0
        if a.cmd == "catalog":
            print(json.dumps(catalog.write(api, sh, engines.get(a.engine), a.database, a.schema, a.out)))
            return 0
        if a.cmd == "sh":
            rc, out, err = sh.run(a.script)
        elif a.cmd == "sql":
            e = engines.get(a.engine)
            rc, out, err = sh.run(e.sql(a.query, database=a.database) if a.database else e.sql(a.query))
        else:
            rc, out, err = sh.run(engines.get(a.engine).workload(a.kind, a.init, a.args, a.log), timeout_s=7200)
    sys.stdout.write(out)
    sys.stderr.write(err)
    return rc


if __name__ == "__main__":
    sys.exit(main())
