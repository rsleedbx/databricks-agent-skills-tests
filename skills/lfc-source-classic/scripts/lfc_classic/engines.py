"""engines: how each database runs on a classic cluster's driver, as bash for lfc_rest.compute.Shell: install (once a cluster:
the local disk goes with it), argv (the server, started by lfc_rest.compute.Shell.spawn, its files folder the UC Volume's, so
what it writes there lands straight in the Volume), ready, sql, workload and stop. The version and server flags are
the VM's (lfc_vm.engines), so a classic run and a VM run start the same database.

    e = engines.get("cockroachdb")
    sh.check(e.install()); owner.spawn(e.argv("/Volumes/c/s/io/crdb"), e.log()); sh.check(e.wait())

Only engines with a recorded classic run are here; the others are refused by name (NOT_YET).
"""
from __future__ import annotations

import shlex
from dataclasses import dataclass

HOME = "/local_disk0/lfc"     # each engine's binaries, data and logs: <HOME>/<engine>
# no classic run yet: their packages install on the runtime's Ubuntu (apt), add a record here with a run
NOT_YET = ("postgres", "mysql", "sqlserver", "oracle", "db2", "informix", "yugabytedb")


def _vm(name: str):
    from lfc_vm.engines import ENGINES
    return ENGINES[name]


@dataclass(frozen=True)
class Cockroach:
    """CockroachDB, one insecure node on localhost (the VM's start-single-node and its memory flags)."""
    name: str = "cockroachdb"
    port: int = 26257

    @property
    def version(self) -> str:
        return _vm(self.name).image.rsplit(":", 1)[1]           # v25.4.13

    @property
    def home(self) -> str:
        return f"{HOME}/{self.name}"

    @property
    def url(self) -> str:
        return f"postgresql://root@localhost:{self.port}?sslmode=disable"

    def _bin(self) -> str:
        return f"{self.home}/cockroach"

    def install(self) -> str:
        tgz = f"https://binaries.cockroachdb.com/cockroach-{self.version}.linux-$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/').tgz"
        return (f"set -e; mkdir -p {self.home}; cd {self.home}; "
                f"[ -x cockroach ] && ./cockroach version | grep -q '{self.version}' || "
                f"{{ curl -sSfL {tgz} | tar xz --strip-components=1; }}; ./cockroach version | head -1")

    def ready(self) -> str:
        return f"{self._bin()} sql --insecure --host=localhost:{self.port} -e 'SELECT 1' >/dev/null 2>&1"

    def argv(self, files: str, node: int = 0, nodes: int = 1) -> list:
        """One node's server command, on localhost, its store on local disk, its nodelocal://self/ the folder files (a
        Volume's): nodes 1 is the VM's start-single-node; more, node 0..nodes-1 each its own SQL port (port + node),
        HTTP port and store, joined to the others (init() once they're all started). The VM's memory flags split
        between the nodes. lfc_rest.compute.Shell.spawn starts each."""
        flags = [a for a in _vm(self.name).args if a not in ("start-single-node", "--insecure")]
        if nodes > 1:   # one machine's memory for every node
            flags = [f"{f.split('=')[0]}={max(1, 4 // nodes)}GiB" if f.startswith(("--cache=", "--max-sql-memory="))
                     else f for f in flags]
        store = f"{self.home}/data" + (str(node) if nodes > 1 else "")
        common = [f"--listen-addr=localhost:{self.port + node}", f"--http-addr=localhost:{8080 + node}",
                  f"--store={store}", f"--external-io-dir={files}", *flags]
        if nodes == 1:
            return [self._bin(), "start-single-node", "--insecure", *common]
        join = ",".join(f"localhost:{self.port + i}" for i in range(nodes))
        return [self._bin(), "start", "--insecure", f"--join={join}", *common]

    def init(self) -> str:
        """A multi-node cluster initialized once (its nodes started): bash; 'already initialized' is fine."""
        return (f"out=$({self._bin()} init --insecure --host=localhost:{self.port} 2>&1); echo \"$out\"; "
                "echo \"$out\" | grep -qiE 'initialized|already been initialized'")

    def log(self, node: int = 0) -> str:
        return f"{self.home}/server{node or ''}.log"

    def prepare(self, files: str) -> str:
        return f"mkdir -p {shlex.quote(files)} {self.home}"

    def wait(self, wait_s: int = 180) -> str:
        return (f"for i in $(seq {wait_s // 2}); do {self.ready()} && exit 0; sleep 2; done; "
                f"tail -20 {self.log()}; exit 1")

    def sql(self, q: str, fmt: str = "csv", database: str = "") -> str:
        """q (one or more statements; SET CLUSTER SETTING alone) through the SQL client, in database if given."""
        db = f" --database={shlex.quote(database)}" if database else ""
        return f"{self._bin()} sql --insecure --host=localhost:{self.port}{db} --format={fmt} -e {shlex.quote(q)}"

    def slot_record(self, files: str) -> dict:
        """The database's slot record (lfc_source_contract.driver_slot): its client as the VM's lfc-slot runs it (tsv),
        its database flag, its ready check, its files folder (a Volume's) and its login on the driver."""
        return {"engine": self.name, "sql": [self._bin(), "sql", "--insecure", f"--host=localhost:{self.port}",
                                             "--format=tsv"],
                "database": "--database={}", "ready": self.ready(), "files": files,
                "login": {"host": "localhost", "port": self.port, "user": "root"}}

    def workload(self, kind: str, init: bool, args: str = "", log: str = "") -> str:
        """cockroach workload init|run <kind> (tpcc, kv, bank, ...) against this node; run with log: detached, its
        output there (a run longer than a command's timeout)."""
        verb = "init" if init else "run"
        cmd = f"{self._bin()} workload {verb} {kind} {args} {shlex.quote(self.url)}"
        if log and not init:
            return f"setsid nohup {cmd} > {shlex.quote(log)} 2>&1 < /dev/null & echo $!"
        return cmd

    def stop(self, wait_s: int = 120) -> str:
        return (f"pkill -x cockroach || true; for i in $(seq {wait_s // 2}); do pgrep -x cockroach >/dev/null || "
                f"exit 0; sleep 2; done; echo still running; exit 1")


ENGINES = {e.name: e for e in (Cockroach(),)}


def get(name: str):
    """The engine's record; ValueError for one with no classic run yet or unknown."""
    if name in ENGINES:
        return ENGINES[name]
    if name in NOT_YET:
        raise ValueError(f"{name}: no recorded run on classic compute yet; add its install and start to "
                         "lfc_classic.engines (its Ubuntu package, the VM's version and flags) and run it")
    raise ValueError(f"{name}: one of {', '.join(ENGINES)}")
