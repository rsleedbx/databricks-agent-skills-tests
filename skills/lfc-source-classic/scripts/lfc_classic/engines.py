"""engines: how each database runs on a classic cluster's driver, as bash for lfc_rest.compute.Shell: install (once a cluster:
the local disk goes with it), argv (the server, started by lfc_rest.compute.Shell.spawn, its files folder the UC Volume's, so
what it writes there lands straight in the Volume), ready, sql, workload and stop. The version and server flags are
the VM's (lfc_vm.engines), so a classic run and a VM run start the same database.

    e = engines.get("cockroachdb")
    sh.check(e.install()); owner.spawn(e.argv("/Volumes/c/s/io/crdb"), e.log()); sh.check(e.wait())

PostgreSQL, MySQL and SQL Server are the runtime's Ubuntu packages (SQL Server: Microsoft's for that Ubuntu), each
server run as its own OS user, listening on localhost only. Their passwords are made on the driver and stay there
(<home>/*.pw, mode 600): the slot record names lfc_user's file, which driver_slot up reads. Oracle and Db2 are the
VM's images run with Apptainer (the driver has no Docker or Podman), each a writable sandbox on local disk. Only
engines with a recorded classic run are here; the others are refused by name (NOT_YET).
"""
from __future__ import annotations

import shlex
from dataclasses import dataclass

HOME = "/local_disk0/lfc"     # each engine's binaries, data and logs: <HOME>/<engine>
# no classic run yet: add a record here with a run (an Ubuntu package, or the VM's image in Apptainer)
NOT_YET = ("informix", "yugabytedb")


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


# a query's rows as JSON (catalog.runner): the client's TSV with its header line read into [{column: value}], a
# separator line of dashes (sqlcmd's) skipped; NULL stays the text catalog.rows reads as None
TSV_JSON = ("python3 -c 'import json,sys\n"
            "ls=[l for l in sys.stdin.read().split(\"\\n\") if l.strip() and not set(l) <= set(\"-\\t \")]\n"
            "h=ls[0].split(\"\\t\") if ls else []\n"
            "print(json.dumps([dict(zip(h,[v.strip() for v in l.split(\"\\t\")])) for l in ls[1:]]))'")
# a password made on the driver (letters and digits, SQL Server's complexity met), kept in a mode-600 file
PASSWORD = "umask 077; [ -s {f} ] || echo \"Lfc$(openssl rand -hex 16)Aa1\" > {f}"


@dataclass(frozen=True)
class _Driver:
    """What PostgreSQL, MySQL and SQL Server share on the driver: <home>, a client run by bash with the database as
    its first argument (the slot record's sql and database words), a password file, wait and stop."""
    name: str = ""
    port: int = 0

    @property
    def home(self) -> str:
        return f"{HOME}/{self.name}"

    def pw(self, user: str) -> str:
        return f"{self.home}/{user}.pw"

    def log(self, node: int = 0) -> str:
        return f"{self.home}/server.log"

    def prepare(self, files: str) -> str:
        return (f"mkdir -p {shlex.quote(files)} {self.home} && {PASSWORD.format(f=self.pw('lfc_user'))} && "
                f"{PASSWORD.format(f=self.pw('admin'))}")

    def wait(self, wait_s: int = 180) -> str:
        return (f"for i in $(seq {wait_s // 2}); do {self.ready()} && exit 0; sleep 2; done; "
                f"tail -30 {self.log()}; exit 1")

    def client(self, wide: bool = False, header: bool = False) -> str:
        """bash: the admin's client reading statements on stdin, rows tab-separated (a header line first with
        header); $1 the database (none: the engine's default)."""
        raise NotImplementedError

    def sql(self, q: str, fmt: str = "tsv", database: str = "") -> str:
        """q through the admin's client in database: tsv rows, or json (catalog.runner's: one array of objects)."""
        run = f"bash -c {shlex.quote(self.client(header=fmt == 'json'))} x {shlex.quote(database)}"
        return f"printf '%s\\n' {shlex.quote(q)} | {run}" + (f" | {TSV_JSON}" if fmt == "json" else "")

    def slot_record(self, files: str) -> dict:
        """The slot record (lfc_source_contract.driver_slot): the admin's client (tsv, statements on stdin), the
        database as its argument, the ready check, the files folder, and lfc_user's login on localhost with its
        password file (driver_slot up reads it)."""
        return {"engine": self.name, "sql": ["bash", "-c", self.client(), "x"], "database": "{}",
                "ready": self.ready(), "files": files,
                "login": {"host": "localhost", "port": self.port, "user": "lfc_user",
                          "password_file": self.pw("lfc_user")}}

    def login(self) -> str:
        """bash: lfc_user made (or its password set again) with the VM's rights, its password from its file."""
        sql = _vm_login(self.name, "@@PW@@")
        return (f"pw=$(cat {self.pw('lfc_user')}); printf '%s' {shlex.quote(sql)} | sed \"s/@@PW@@/$pw/g\" | "
                f"bash -c {shlex.quote(self.client())} x {shlex.quote(self.admin_db)}")

    admin_db = ""

    def workload(self, kind: str, init: bool, args: str = "", log: str = "") -> str:
        raise ValueError(f"{self.name}: no built-in workload; run SQL with sql")


def _vm_login(name: str, pw: str) -> str:
    from lfc_vm.engines import login_sql
    return login_sql(_vm(name), pw)


APT = "export DEBIAN_FRONTEND=noninteractive; apt-get update -qq >/dev/null; apt-get install -y -qq"


@dataclass(frozen=True)
class Postgres(_Driver):
    """PostgreSQL (the runtime's Ubuntu package, the VM's major version) as user postgres, its data on local disk,
    the VM's flags (wal_level=logical, ...); local socket connections trusted, TCP ones by password."""
    name: str = "postgres"
    port: int = 5432
    admin_db: str = "postgres"

    @property
    def version(self) -> str:
        return _vm(self.name).image.rsplit(":", 1)[1]           # 16

    def _bin(self, b: str) -> str:
        return f"/usr/lib/postgresql/{self.version}/bin/{b}"

    def install(self) -> str:
        return (f"set -e; [ -x {self._bin('postgres')} ] || {{ {APT} postgresql-{self.version} >/dev/null; }}; "
                f"pg_dropcluster --stop {self.version} main 2>/dev/null || true; {self._bin('postgres')} --version")

    def prepare(self, files: str) -> str:
        data = f"{self.home}/data"
        return (super().prepare(files) + f" && chown postgres {self.home} && {{ [ -s {data}/PG_VERSION ] || "
                f"runuser -u postgres -- {self._bin('initdb')} -D {data} -U postgres --auth-local=trust "
                f"--auth-host=scram-sha-256 >/dev/null; }}")

    def argv(self, files: str, node: int = 0, nodes: int = 1) -> list:
        return ["runuser", "-u", "postgres", "--", self._bin("postgres"), "-D", f"{self.home}/data",
                "-p", str(self.port), "-k", self.home, "-c", "listen_addresses=localhost", *_vm(self.name).args]

    def ready(self) -> str:
        return f"runuser -u postgres -- {self._bin('pg_isready')} -q -h {self.home} -p {self.port}"

    def client(self, wide: bool = False, header: bool = False) -> str:
        rows = "-qAX -P null=NULL -P footer=off" if header else "-qtAX"
        return (f"cd /tmp; exec runuser -u postgres -- psql -h {self.home} -p {self.port} -U postgres "
                f"-d \"${{1:-postgres}}\" -v ON_ERROR_STOP=1 {rows} -F \"$(printf '\\t')\"")

    def stop(self, wait_s: int = 120) -> str:
        return (f"runuser -u postgres -- {self._bin('pg_ctl')} -D {self.home}/data stop -m fast -w "
                f"-t {wait_s} >/dev/null 2>&1 || true; ! {self.ready()}")


@dataclass(frozen=True)
class MySQL(_Driver):
    """MySQL (the runtime's Ubuntu package: 8.0 on Ubuntu 24.04, the VM runs 8.4) as user mysql, its data on local
    disk, the VM's binlog flags plus a binlog, a server id and GTIDs (Debezium's prerequisites; the VM's image has
    them on by default); root through the socket, no password."""
    name: str = "mysql"
    port: int = 3306
    version: str = "8.0"

    def install(self) -> str:
        return (f"set -e; command -v mysqld >/dev/null || {{ {APT} mysql-server-core-{self.version} "
                f"mysql-client-core-{self.version} >/dev/null; }}; id mysql >/dev/null 2>&1 || useradd -r -s "
                "/usr/sbin/nologin mysql; mysqld --version")

    def prepare(self, files: str) -> str:
        data = f"{self.home}/data"
        return (super().prepare(files) + f" && mkdir -p {self.home}/files && touch {self.log()} && "
                f"chown mysql {self.home} {self.home}/files {self.log()}"
                f" && {{ [ -d {data}/mysql ] || mysqld --initialize-insecure --user=mysql --datadir={data} "
                f"--secure-file-priv={self.home}/files --log-error={self.home}/init.log; }}")

    def argv(self, files: str, node: int = 0, nodes: int = 1) -> list:
        return ["mysqld", "--user=mysql", f"--datadir={self.home}/data", f"--socket={self.home}/mysql.sock",
                f"--port={self.port}", "--bind-address=127.0.0.1", "--mysqlx=OFF", "--server-id=1",
                f"--log-bin={self.home}/binlog", "--gtid-mode=ON", "--enforce-gtid-consistency=ON",
                f"--pid-file={self.home}/mysqld.pid", f"--log-error={self.log()}",
                f"--secure-file-priv={self.home}/files", *_vm(self.name).args]   # SELECT ... INTO OUTFILE's folder

    def ready(self) -> str:
        return f"mysqladmin -uroot -S {self.home}/mysql.sock ping >/dev/null 2>&1"

    def client(self, wide: bool = False, header: bool = False) -> str:
        return f"exec mysql -uroot -S {self.home}/mysql.sock {'-B' if header else '-N -B'} $1"

    def stop(self, wait_s: int = 120) -> str:
        return (f"mysqladmin -uroot -S {self.home}/mysql.sock shutdown 2>/dev/null || true; "
                f"for i in $(seq {wait_s // 2}); do pgrep -x mysqld >/dev/null || exit 0; sleep 2; done; exit 1")


SQLCMD = "/opt/mssql-tools18/bin/sqlcmd"


@dataclass(frozen=True)
class SqlServer(_Driver):
    """SQL Server, Developer edition, from Microsoft's packages for the runtime's Ubuntu (24.04: 2025; the VM runs 2022,
    whose packages stop at 22.04), sqlservr as user mssql with SQL Server Agent on (CDC's capture jobs); sa's password
    made on the driver (admin.pw), sqlcmd (mssql-tools18) as sa."""
    name: str = "sqlserver"
    port: int = 1433
    version: str = "2025"
    admin_db: str = "master"

    def install(self) -> str:
        ms = "https://packages.microsoft.com"
        return ("set -e; . /etc/os-release; "
                f"[ -x /opt/mssql/bin/sqlservr ] && [ -x {SQLCMD} ] || {{ "
                f"curl -sSfL {ms}/keys/microsoft.asc | gpg --dearmor --yes -o /usr/share/keyrings/microsoft-prod.gpg; "
                f"curl -sSfL {ms}/config/ubuntu/$VERSION_ID/mssql-server-{self.version}.list > "
                "/etc/apt/sources.list.d/mssql-server.list; "
                f"curl -sSfL {ms}/config/ubuntu/$VERSION_ID/prod.list > /etc/apt/sources.list.d/mssql-prod.list; "
                f"{APT} mssql-server >/dev/null; ACCEPT_EULA=Y apt-get install -y -qq mssql-tools18 unixodbc-dev "
                ">/dev/null; }; /opt/mssql/bin/sqlservr --version 2>/dev/null | head -1 || true")

    def argv(self, files: str, node: int = 0, nodes: int = 1) -> list:
        mem = next((o.split("=")[1] for o in _vm(self.name).runopts if o.startswith("MSSQL_MEMORY_LIMIT_MB=")), "5120")
        env = (f"export ACCEPT_EULA=Y MSSQL_PID=Developer MSSQL_AGENT_ENABLED=true MSSQL_MEMORY_LIMIT_MB={mem} "
               f"MSSQL_TCP_PORT={self.port} MSSQL_SA_PASSWORD=\"$(cat {self.pw('admin')})\"")
        return ["bash", "-c", f"{env}; exec runuser -u mssql -- /opt/mssql/bin/sqlservr"]

    def prepare(self, files: str) -> str:
        return super().prepare(files) + " && mkdir -p /var/opt/mssql && chown -R mssql /var/opt/mssql"

    def _sqlcmd(self, flags: str) -> str:
        return (f"f=$(mktemp); {{ echo 'SET NOCOUNT ON;'; cat; }} > $f; SQLCMDPASSWORD=$(cat {self.pw('admin')}) "
                f"{SQLCMD} -C -S localhost,{self.port} -U sa {flags} -d \"${{1:-master}}\" -i $f; r=$?; rm -f $f; "
                "exit $r")

    def ready(self) -> str:
        return f"echo 'SELECT 1;' | bash -c {shlex.quote(self._sqlcmd('-b -h -1'))} x >/dev/null 2>&1"

    def client(self, wide: bool = False, header: bool = False) -> str:
        # -b: stop at the first error; -W: no padding; -s tab; no header (-h -1) unless asked; -y 0: whole values
        rows = "-b -W" if header else ("-b -y 0" if wide else "-b -W -h -1")
        return self._sqlcmd(f"{rows} -s \"$(printf '\\t')\"")

    def stop(self, wait_s: int = 120) -> str:
        # SHUTDOWN WITH NOWAIT under a time limit (a plain SHUTDOWN can wait on the Agent's sessions), then the
        # process by its name (pgrep -f would match this command's own text)
        return (f"echo 'SHUTDOWN WITH NOWAIT;' | timeout 60 bash -c {shlex.quote(self._sqlcmd('-b'))} x >/dev/null "
                f"2>&1 || true; for i in $(seq {wait_s // 2}); do pgrep -x sqlservr >/dev/null || exit 0; sleep 2; "
                "done; pkill -x sqlservr; exit 1")


APPTAINER = "1.6.1"
APPTAINER_HOME = f"{HOME}/apptainer"
APPTAINER_ENV = f"export APPTAINER_CACHEDIR={APPTAINER_HOME}/cache APPTAINER_TMPDIR={APPTAINER_HOME}/tmp"
# capabilities the driver container doesn't have: Apptainer run as root asks for every one unless these are dropped
# ("Requesting capability set ... while permitted capability set is ...")
DROP_CAPS = "CAP_SYS_MODULE,CAP_SYS_RAWIO,CAP_SYS_TIME,CAP_MAC_OVERRIDE,CAP_MAC_ADMIN"


def apptainer_install() -> str:
    """bash: Apptainer from its GitHub release .deb (plus squashfuse, fuse2fs, uidmap), its cache and tmp on local
    disk; skipped when it's there."""
    deb = (f"https://github.com/apptainer/apptainer/releases/download/v{APPTAINER}/"
           f"apptainer_{APPTAINER}_$(dpkg --print-architecture).deb")
    return (f"set -e; mkdir -p {APPTAINER_HOME}/cache {APPTAINER_HOME}/tmp; command -v apptainer >/dev/null || "
            f"{{ curl -sSfL -o /tmp/apptainer.deb {deb}; {APT} /tmp/apptainer.deb squashfuse fuse2fs uidmap >/dev/null; }}; "
            "apptainer --version")


@dataclass(frozen=True)
class _Apptainer(_Driver):
    """What Oracle and Db2 share: the VM's image (lfc_vm.engines) as an Apptainer sandbox on local disk
    (<home>/image, writable), run as root with the flags the driver container allows (flags), its env file the VM's
    (env_new) with the admin password from its file on the driver (<home>/env, mode 600); the admin's client a second
    apptainer exec into the same sandbox."""
    flags: str = ""

    @property
    def image(self) -> str:
        return _vm(self.name).image

    @property
    def version(self) -> str:
        return self.image.rsplit(":", 1)[1]

    @property
    def sandbox(self) -> str:
        return f"{self.home}/image"

    def _fixup(self) -> str:
        return "true"

    def install(self) -> str:
        return (apptainer_install() + f" >/dev/null; {APPTAINER_ENV}; mkdir -p {self.home}; [ -d {self.sandbox}/etc ] || "
                f"apptainer build --sandbox {self.sandbox} docker://{self.image} > {self.home}/build.log 2>&1 || "
                f"{{ tail -20 {self.home}/build.log; exit 1; }}; {self._fixup()}; echo {self.image}")

    def prepare(self, files: str) -> str:
        env = "".join(line.format(pw="@@PW@@") + "\\n" for line in _vm(self.name).env_new)
        return (super().prepare(files) + f" && pw=$(cat {self.pw('admin')}) && (umask 077; printf '{env}' | "
                f"sed \"s/@@PW@@/$pw/\" > {self.home}/env) && mkdir -p {self.home}/data")

    def _exec(self, cmd: str, verb: str = "exec") -> str:
        return f"{APPTAINER_ENV}; exec apptainer -s {verb} --writable {self.flags} {self.sandbox} {cmd}"

    def log(self, node: int = 0) -> str:
        return f"{self.home}/server.log"

    def pid_file(self) -> str:
        return f"{self.home}/server.pid"

    def _start(self, verb: str, run: str) -> list:
        """The server's command: its pid kept (exec: the shell's pid is apptainer's), then apptainer verb run."""
        cmd = f"echo $$ > {self.pid_file()}; {APPTAINER_ENV}; exec apptainer -s {verb} --writable {self.flags} {run}"
        return ["bash", "-c", cmd]

    def stop(self, wait_s: int = 120) -> str:
        # the server's own shutdown, then the apptainer process start() kept the pid of (by pid: a pattern would also
        # match this command's own text)
        p = self.pid_file()
        return (f"command -v apptainer >/dev/null || exit 0; {{ {self._shutdown()}; }} >/dev/null 2>&1 || true; "
                f"p=$(cat {p} 2>/dev/null); [ -n \"$p\" ] || exit 0; kill $p 2>/dev/null; for i in $(seq {wait_s // 2}); "
                f"do kill -0 $p 2>/dev/null || {{ rm -f {p}; exit 0; }}; sleep 2; done; kill -9 $p; rm -f {p}; exit 1")

    def _shutdown(self) -> str:
        return "true"


@dataclass(frozen=True)
class Oracle(_Apptainer):
    """Oracle Database Free (the VM's gvenzl image), its server as the image's oracle user (uid 54321: Apptainer as
    root with --no-privs, then --security; the image has no su), the CDB FREE and the PDB FREEPDB1 on localhost:1521;
    the admin's client sqlplus / as sysdba in the sandbox, rows tab-separated, the database argument the PDB to switch
    to. lfc_user is PDB-local (the VM's login)."""
    name: str = "oracle"
    port: int = 1521
    flags: str = "--no-privs --security uid:54321,gid:54321"

    def _fixup(self) -> str:
        return f"chown -R 54321:54321 {self.sandbox}/opt/oracle"

    def argv(self, files: str, node: int = 0, nodes: int = 1) -> list:
        run = (f"--cleanenv --env-file {self.home}/env --env HOME=/opt/oracle --pwd /opt/oracle {self.sandbox} "
               "/opt/oracle/container-entrypoint.sh")
        return self._start("exec", run)

    def client(self, wide: bool = False, header: bool = False) -> str:
        head = "set heading on pagesize 50000" if header else "set heading off pagesize 0"
        pre = (f"whenever sqlerror exit failure\nset markup csv on delimiter '$(printf '\\t')' quote off\n"
               f"set feedback off verify off echo off\n{head}\n")
        return (f"f=$(mktemp); chmod 644 $f; {{ printf '%s' \"{pre}\"; [ -n \"$1\" ] && echo \"ALTER SESSION SET "
                "CONTAINER = $1;\"; cat; echo; echo exit; } > $f; "
                f"{self._exec('sqlplus -s -L / as sysdba')} < $f")

    def ready(self) -> str:
        return (f"grep -qF {shlex.quote(_ready_log(self.name))} {self.log()} && echo 'SELECT 1 FROM dual;' | "
                f"bash -c {shlex.quote(self.client())} x FREEPDB1 >/dev/null 2>&1")

    def _shutdown(self) -> str:
        return f"echo 'SHUTDOWN IMMEDIATE' | timeout 120 bash -c {shlex.quote(self.client())} x"


@dataclass(frozen=True)
class Db2(_Apptainer):
    """Db2 Community (the VM's image) as root with the driver's missing capabilities dropped (no --privileged needed:
    the driver's IPC limits are large already), its data on local disk (<home>/data as /database), localhost:50000;
    after the image's setup the VM's LFCDB (DB2_DB: 4K-sector I/O when the disk needs it). The admin's client the db2
    command line as db2inst1, connected to the database argument (LFCDB by default); lfc_user is an OS user in the
    sandbox (Db2 checks the OS password), granted DBADM as on the VM."""
    name: str = "db2"
    port: int = 50000
    flags: str = f"--drop-caps {DROP_CAPS}"
    admin_db: str = "LFCDB"

    def _fixup(self) -> str:
        return f"mkdir -p {self.sandbox}/database"   # a --bind target must exist in a writable sandbox

    def argv(self, files: str, node: int = 0, nodes: int = 1) -> list:
        run = f"--env-file {self.home}/env --bind {self.home}/data:/database {self.sandbox}"
        return self._start("run", run)

    def _exec(self, cmd: str, verb: str = "exec") -> str:
        # the instance owner's home is on /database (the VM's PERSISTENT_HOME=true): every exec binds it
        return (f"{APPTAINER_ENV}; exec apptainer -s {verb} --writable {self.flags} --bind {self.home}/data:/database "
                f"{self.sandbox} {cmd}")

    def _as_instance(self, cmd: str) -> str:
        return self._exec(f"su - db2inst1 -c {shlex.quote(cmd)}")

    def client(self, wide: bool = False, header: bool = False) -> str:
        x = "" if header else "-x "
        return (f"f=$(mktemp); chmod 644 $f; {{ echo \"connect to ${{1:-{self.admin_db}}};\"; cat; }} > $f; "
                f"( {self._exec(f'su - db2inst1 -c \"db2 {x}-t -s -f $f\"')} ); r=$?; rm -f $f; [ $r -lt 4 ]")

    def ready(self) -> str:
        return (f"grep -qF {shlex.quote(_ready_log(self.name))} {self.log()} && echo 'VALUES 1;' | "
                f"bash -c {shlex.quote(self.client())} x >/dev/null 2>&1")

    def wait(self, wait_s: int = 900) -> str:
        setup = (f"for i in $(seq {wait_s // 5}); do grep -qF {shlex.quote(_ready_log(self.name))} {self.log()} && "
                 f"break; sleep 5; done; ( {self._as_instance(_vm_db2_db())} ) >/dev/null")
        return f"{setup} || {{ echo LFCDB not made; exit 1; }}; " + super().wait(wait_s)

    def login(self) -> str:
        line = f"printf 'lfc_user:%s\\n' \"$(cat {self.pw('lfc_user')})\""   # chpasswd's user:password
        os_user = f"{line} | ( {self._exec('bash -c ' + shlex.quote(_vm_os_user()))} )"
        return f"{os_user} && {super().login()}"

    def _shutdown(self) -> str:
        return f"( {self._as_instance('db2stop force')} )"


def _ready_log(name: str) -> str:
    from lfc_vm.engines import READY_LOG
    return READY_LOG[name]


def _vm_db2_db() -> str:
    from lfc_vm.engines import DB2_DB
    return DB2_DB


def _vm_os_user() -> str:
    from lfc_vm.engines import OS_USER
    return OS_USER


ENGINES = {e.name: e for e in (Cockroach(), Postgres(), MySQL(), SqlServer(), Oracle(), Db2())}


def get(name: str):
    """The engine's record; ValueError for one with no classic run yet or unknown."""
    if name in ENGINES:
        return ENGINES[name]
    if name in NOT_YET:
        raise ValueError(f"{name}: no recorded run on classic compute yet; add its install and start to "
                         "lfc_classic.engines (its Ubuntu package, the VM's version and flags) and run it")
    raise ValueError(f"{name}: one of {', '.join(ENGINES)}")
