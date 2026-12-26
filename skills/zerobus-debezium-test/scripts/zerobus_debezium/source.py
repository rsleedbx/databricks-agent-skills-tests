"""source: the run's own source on the VM, made before T: a Podman network and the engine's container, a database per
source with the model's tables filled, the history check's audit triggers, change capture, and T (the position each
producer starts from).

    from zerobus_debezium import names, settings, source
    m = source.model_ddl(model_yaml, s.sf, s.engine, s.empty)        # (shaped model, expected rows, DDL, DDL to run)
    src = source.start(go, s, names.of(prefix, s.engine, s.model, epoch), m[3], model_yaml)
    src.dbs[0].t_ns, src.tables, src.version

    python -m zerobus_debezium.source --catalog c --engine postgres --vm-ip <vm> --epoch <E> --prefix <p> \\
        --model-yaml <model.yaml> --work <dir>     # -> <dir>/run.json, shaped.yaml, expected.json, ddl.sql, ddl.run

The container is the run's, not a slot database (each run starts from a fresh source), on the run's network; it is
published at src_port only when the schema comes through a UC connection. The clients stay as the checks after this step
read through them: SQL Server's and Oracle's sq.sh mounted at /lfc, and for Db2 and
Informix lfc-source-datagen's sq.py in a client container. Passwords are made on the VM, kept in host_dir's 0600 files
and the container's env, and any SQL with one goes on stdin. go: a run(command, input=None) on the VM
(slot.ssh_run); with input the command is bash -c's argument, so nothing is quoted through ssh twice.
"""
from __future__ import annotations

import argparse
import base64
import io
import json
import os
import shlex
import subprocess
import sys
import tarfile
import time
from dataclasses import dataclass, field

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
SKILLS = os.path.join(HERE, "..", "..", "..")
for dep in ("lfc-source-contract", "lfc-source-cloud-vm", "lfc-source-statschema", "lfc-source-podman"):   # a checkout
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))

import ag as always_on  # noqa: E402  (lfc-source-podman's availability group T-SQL)
from lfc_source_contract import slot  # noqa: E402
from lfc_vm import engines as vm_engines  # noqa: E402

from zerobus_debezium import audit, engines, names, remote_schema, settings  # noqa: E402
from zerobus_debezium import source_master as masters  # noqa: E402

DATAGEN = os.path.join(SKILLS, "lfc-source-datagen", "scripts", "python")
SOURCES = os.path.join(HERE, "..", "sources")
DIALECT = {"cockroachdb": "cockroachdb", "sqlserver": "tsql", "oracle": "oracle", "mysql": "mysql", "db2": "db2",
           "informix": "informix", "postgres": "postgres", "yugabytedb": "postgres"}
PY = "docker.io/library/python:3.12-slim"
MSSQL_PY = "localhost/lfc-datagen-mssql:3.12-2"   # mssql-python's ODBC driver needs libltdl and Kerberos too
# the fills at once (each its own datagen container and connection): the engines whose fills don't share a session or a
# client container (Informix's needs one session: it doesn't wait for a lock; Db2's and Oracle's go through one client
# or user setup); the rest one after another
FILL_TOGETHER = ("sqlserver", "postgres", "mysql", "cockroachdb", "yugabytedb")
FILL_AT_ONCE = 8
AG_MEM_MB = 4096   # SQL Server --ag: each node's memory (a node takes most of the host's by default)
GEN = "P=$(head -c 18 /dev/urandom | base64 | tr -d '/+=')"
GEN_AN = "P=P$(head -c 18 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')"   # letters and digits (Oracle, Db2)


class Failed(Exception):
    """A step of the source failed: the message says which (the run stops with exit 2)."""


@dataclass(frozen=True)
class Box:
    """How the run starts and talks to one engine's container (the shell's per-engine branch, as data)."""
    alias: str                    # its name on the run's network
    secret: str = ""              # shell in host_dir writing src.pw and src.env from $P (made by gen)
    gen: str = GEN
    opts: str = ""                # more podman run options ({rd}: host_dir)
    args: str = ""                # the image's command ({slots}: replication slots and senders)
    dirs: str = ""                # host folders to make first ({rd})
    ready: tuple = ("sql", "SELECT 1;\n")   # ("sql", text) | ("log", line) | ("exec", command, exec options)
    tries: tuple = (60, 3)        # (tries, seconds between)
    fill: str = ""                # fill.py's arguments ({db}, {schema})
    pip: str = ""
    client: bool = False          # sq.py in a client container (Db2, Informix)
    sq: str = ""                  # sources/<sq> mounted at /lfc (SQL Server, Oracle)
    version: str = "SELECT version();\n"


PG_SSL = ("-c wal_level=logical -c max_replication_slots={slots} -c max_wal_senders={slots} -c ssl=on "
          "-c ssl_cert_file=/etc/ssl/certs/ssl-cert-snakeoil.pem "
          "-c ssl_key_file=/etc/ssl/private/ssl-cert-snakeoil.key")
BOXES = {
    "cockroachdb": Box("cockroachdb", args="start-single-node --insecure --advertise-addr=cockroachdb", tries=(30, 2),
                       fill="fill.py pg public --host cockroachdb --port 26257 --user root --database {db} "
                            "--password-file /pw", pip="psycopg psycopg-binary"),
    "postgres": Box("postgres", "echo $P > {rd}/src.pw && echo POSTGRES_PASSWORD=$P > {rd}/src.env", args=PG_SSL,
                    ready=("exec", "pg_isready -U postgres -h 127.0.0.1", ""), tries=(60, 2),
                    fill="fill.py pg {db} --host postgres --port 5432 --user postgres --database {db} "
                         "--password-file /pw",
                    pip="psycopg psycopg-binary"),
    # --secure: TLS (yugabyted makes the certificates) and the yugabyte user's password; src.pgenv for its clients.
    # The password isn't YSQL_PASSWORD: with --secure, yugabyted 2026.1.2 sets it by logging in with it, which fails,
    # and stops. It makes one of its own (yugabyted_credentials.txt); ready logs in with that once and sets the run's
    # (on stdin: no command line holds it)
    "yugabytedb": Box("yugabytedb", "echo $P > {rd}/src.pw && : > {rd}/src.env "
                                    "&& printf 'PGPASSWORD=%s\\nPGSSLMODE=require\\n' $P > {rd}/src.pgenv",
                      args="bin/yugabyted start --background=false --secure --advertise_address=yugabytedb",
                      ready=("exec", "sh -c 'Y=\"bin/ysqlsh -h yugabytedb -U yugabyte -q -v ON_ERROR_STOP=1\"; "
                                     "$Y -c \"SELECT 1\" >/dev/null 2>&1 || printf \"ALTER ROLE yugabyte PASSWORD "
                                     "\\047%s\\047;\\n\" \"$PGPASSWORD\" | PGPASSWORD=$(sed -n \"s/^Password: //p\" "
                                     "var/data/yugabyted_credentials.txt | head -1) $Y'",
                             "--env-file {rd}/src.pgenv "),
                      fill="fill.py pg {db} --host yugabytedb --port 5433 --user yugabyte --database {db} "
                           "--password-file /pw", pip="psycopg psycopg-binary"),
    # the binlog in row format with whole row images and GTIDs; the snapshot is written by INTO OUTFILE into /snap
    "mysql": Box("mysql", "echo $P > {rd}/src.pw && cp {rd}/src.pw {rd}/mysql.pw "
                          "&& echo MYSQL_ROOT_PASSWORD=$P > {rd}/src.env",
                 opts="-v {rd}/snap:/snap:Z", dirs="{rd}/snap",
                 args="--server-id=1 --log-bin=binlog --binlog-format=ROW --binlog-row-image=FULL --gtid-mode=ON "
                      "--enforce-gtid-consistency=ON --secure-file-priv=/snap",
                 fill="fill.py mysql {db} --host mysql --port 3306 --user root --database {db} --password-file /pw",
                 pip="pymysql"),
    # SQL Server Agent runs CDC's capture jobs; sa's password: upper, lower, a digit and a symbol
    "sqlserver": Box("mssql", "echo $P > {rd}/src.pw && printf 'ACCEPT_EULA=Y\\nMSSQL_PID=Developer\\n"
                              "MSSQL_AGENT_ENABLED=true\\nMSSQL_SA_PASSWORD=%s\\n' $P > {rd}/src.env",
                     gen="P=Aa1!$(head -c 18 /dev/urandom | base64 | tr -d '/+=')", sq="mssql-sq.sh",
                     fill="fill.py sqlserver {schema} --host mssql --port 1433 --user sa --database {db} "
                          "--password-file /pw --trust-server-certificate", pip="mssql-python",
                     version="SELECT CONCAT('SQL Server ', CAST(SERVERPROPERTY('ProductVersion') AS VARCHAR(32)), ' ', "
                             "CAST(SERVERPROPERTY('Edition') AS VARCHAR(64)));\n"),
    "oracle": Box("oracle", "echo $P > {rd}/src.pw && echo ORACLE_PASSWORD=$P > {rd}/src.env", gen=GEN_AN,
                  sq="oracle-sq.sh", ready=("log", vm_engines.READY_LOG["oracle"]), tries=(120, 5),
                  fill="fill.py oracle {schema} --host oracle --user {db} --database FREEPDB1 --password-file /pw",
                  pip="oracledb", version="SELECT banner_full FROM v$version;\n"),
    "db2": Box("db2", "echo $P > {rd}/src.pw && printf 'LICENSE=accept\\nDB2INSTANCE=db2inst1\\nDB2INST1_PASSWORD=%s\\n"
                      "AUTOCONFIG=false\\n' $P > {rd}/src.env", gen=GEN_AN, opts="--privileged",
               ready=("log", "Setup has completed"), tries=(180, 5), client=True, pip="ibm-db",
               fill="fill.py db2 {schema} --host db2 --user db2inst1 --database LFCDB --password-file /pw",
               version="SELECT SERVICE_LEVEL FROM TABLE(SYSPROC.ENV_GET_INST_INFO()) AS t;\n"),
    # the developer image's own password; its volumes given to the container's user (:U), or the server stays offline
    "informix": Box("ifx", "echo in4mix > {rd}/src.pw", gen=":", dirs="{rd}/ifx-data {rd}/ifx-config",
                    opts="-e LICENSE=accept -v {rd}/ifx-data:/opt/ibm/data:U,Z -v {rd}/ifx-config:/opt/ibm/config:U,Z",
                    ready=("sql", "SELECT 1 AS ok FROM sysmaster:sysdual;\n"), tries=(120, 5), client=True,
                    pip="informix-driver",
                    # one session: Informix doesn't wait for a lock by default, so two filling at once collided
                    fill="fill.py informix {db} --host ifx --user informix --server informix --password-file /pw "
                         "--sessions 1",
                    version="SELECT DBINFO('version', 'full') AS v FROM sysmaster:sysdual;\n"),
}


@dataclass
class Db:
    """One source database: its names, and T once read (t_hlc: how the shell's later steps read it)."""
    i: int
    database: str
    schema: str
    t_ns: int | None = None
    t_hlc: str = ""
    t_us: int | None = None


@dataclass
class Source:
    engine: str
    dbs: list = field(default_factory=list)
    tables: list = field(default_factory=list)   # the first database's, as the source names them
    version: str = ""
    # SQL Server: each database's capture job as read back once set up (engines.CAPTURE_JOB_READ), {database: text}
    capture_job: dict = field(default_factory=dict)
    # --source-master: its folders and key (source_master.paths, key); cloned: started from it (else built, and
    # the checks' read-backs and master.json still to save: vm.make_source)
    master: dict | None = None
    key: dict | None = None
    meta: dict | None = None   # a build's master.json, written once the read-backs are in the master
    cloned: bool = False


def model_ddl(model_yaml: str, sf: float, engine: str, empty: bool = False) -> tuple[str, dict, str, str]:
    """(the model shaped at sf, the rows each table should get, its DDL in the engine's dialect, the DDL to run:
    without the datagen tags (COMMENT ON lines) when empty)."""
    from statschema.tools import ddl, shape
    shaped, expected = shape(model_yaml, sf)
    text = ddl(shaped, DIALECT[engine])
    run = "".join(x for x in text.splitlines(keepends=True) if not (empty and x.startswith("COMMENT ON ")))
    return shaped, expected, text, run


def _bundle():
    """lfc-source-datagen's bundle.py: what the generator needs beside it (dbapi.py too)."""
    import importlib.util
    spec = importlib.util.spec_from_file_location("lfc_datagen_bundle", os.path.join(DATAGEN, "..", "bundle.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def db_names(s: settings.Settings, n: names.Names, i: int) -> tuple:
    """Source i's (database, schema) as the source names them: a database of its own (n.database(i)) and the engine's
    schema in it, or with s.one_database (SQL Server) the one database every source shares, the model's name, and a
    schema of its own, <model><i>."""
    if s.one_database:
        return n.model, n.database(i)
    return n.database(i), _schema(s.engine, n.database(i))


SRCQ_USER = "lfc_{}"   # SQL Server one_database: a user without login whose default schema is a source's


def _schema(engine: str, db: str) -> str:
    return {"cockroachdb": "public", "sqlserver": "dbo", "informix": "informix",
            "oracle": db.upper(), "db2": db.upper()}.get(engine, db)


class Run:
    """The run's source container and its clients, through go."""

    def __init__(self, go, s: settings.Settings, n: names.Names, log=print, sleep=time.sleep):
        self.go, self.s, self.n, self.log, self.sleep = go, s, n, log, sleep
        self.e, self.box = s.engine, BOXES[s.engine]
        self.P, self.C, self.Q, self.rd = s.podman, n.source, n.client, n.host_dir
        # --source-master: its folder and the run's clones; meta: its master.json once cloned from it (None: built)
        self.master = masters.paths(s.source_master, n.source) if s.source_master else None
        self.meta: dict | None = None

    def vm(self, cmd: str, input: str | None = None) -> str:
        return self.go(cmd, input)

    # --- the clients (the shell's src and srcq) -------------------------------------------------------------------
    def client(self, db: str = "", schema: str = "", how: str = "src") -> str:
        """The client command for stdin: in db (how srcq: unqualified names in its schema); Oracle's how: the user,
        sysdba or cdb."""
        P, C, Q, e = self.P, self.C, self.Q, self.e
        if e == "cockroachdb":
            return f"{P} exec -i {C} cockroach sql --insecure --format=tsv" + (f" -d {db}" if how == "srcq" else "")
        if e == "yugabytedb":
            return (f"{P} exec -i --env-file {self.rd}/src.pgenv {C} bin/ysqlsh -h yugabytedb -U yugabyte -d "
                    f"{db or 'yugabyte'} -q -A -z -P footer=off -v ON_ERROR_STOP=1 | tr '\\000' '\\t'")
        if e == "postgres":
            return (f"{P} exec -i {C} psql -U postgres -d {db or 'postgres'} -q -A -z -P footer=off -v ON_ERROR_STOP=1 "
                    "| tr '\\000' '\\t'")
        if e == "mysql":   # utf8mb4: a digest over latin1 bytes differed from Databricks' UTF-8
            return (f"{P} exec -i {C} sh -c 'MYSQL_PWD=$MYSQL_ROOT_PASSWORD exec mysql -uroot -B "
                    f"--default-character-set=utf8mb4 {db}".rstrip() + "'")
        if e == "sqlserver":
            return f"{P} exec -i {C} sh /lfc/sq.sh {db or 'master'}"
        if e == "oracle":
            return f"{P} exec -i {C} sh /lfc/sq.sh {how if how in ('sysdba', 'cdb') else db}"
        if e == "db2":
            return (f"{P} exec -i {Q} python /dg/sq.py db2 --host db2 --user db2inst1 --database LFCDB "
                    "--password-file /pw"
                    + (f" --schema {schema}" if schema else ""))
        return (f"{P} exec -i {Q} python /dg/sq.py informix --host ifx --user informix --server informix --database "
                f"{db or 'sysmaster'} --password-file /pw")

    def sql(self, text: str, db: str = "", schema: str = "", how: str = "src") -> str:
        """text on the source's client; it ends in a newline: a client script that appends its own last line (Oracle's
        EXIT) would join it to a statement without one, which SQL*Plus then never runs (no rows, no error)."""
        if not text.endswith("\n"):
            text += "\n"
        if how == "srcq" and self.e in ("postgres", "yugabytedb"):
            text = f"SET search_path TO {db};\n" + text
        elif how == "srcq" and self.e == "sqlserver" and schema and schema != "dbo":   # unqualified names: its schema
            text = f"EXECUTE AS USER = N'{SRCQ_USER.format(schema)}';\n" + text
        return self.vm("set -o pipefail; " + self.client(db, schema, how), text)   # psql's status, not tr's

    def last(self, text: str, db: str = "", schema: str = "", how: str = "src") -> str:
        lines = [x for x in self.sql(text, db, schema, how).splitlines() if x.strip()]
        return lines[-1].strip() if lines else ""

    def container(self, cmd: str, detached: bool = False, root: bool = True) -> str:
        return self.vm(f"{self.P} exec {'-d ' if detached else ''}{'-u 0 ' if root else ''}{self.C} bash -lc "
                       f"{shlex.quote(cmd)}")

    # --- the container ---------------------------------------------------------------------------------------------
    def start_command(self) -> str:
        b, s, rd = self.box, self.s, self.rd
        port = f"-p {s.src_port}:{vm_engines.get(self.e).cport} " if s.schema_via == "connection" else ""
        if s.ag:   # the primary unpublished, the secondary at src_port (ag_command)
            return self._start(b, rd, "") + " && " + self.ag_command(port)
        return self._start(b, rd, port)

    def _start(self, b: Box, rd: str, port: str) -> str:
        s = self.s
        ag = (f"--hostname {b.alias} -v {rd}/certs:{always_on.CERTS}:z " if s.ag
              else f"--hostname {b.alias} " if s.source_master else "")   # a clone's server name its master's
        env = f"--env-file {rd}/src.env " if b.secret and self.e != "informix" else ""
        lfc = f"-v {rd}/lfc:/lfc:ro,Z " if b.sq else ""
        opts = b.opts.format(rd=rd) + " " if b.opts else ""
        cloned = self.meta is not None   # the master's passwords, certificates and group settings (clone_in)
        secret = f" && {b.gen} && {b.secret.format(rd=rd)}" if b.secret and not cloned else ""
        mount = (f" && cat > {rd}/lfc/sq.sh && chmod 755 {rd}/lfc && chmod 644 {rd}/lfc/sq.sh" if b.sq else "")
        hadr = (f" && mkdir -p {rd}/certs && chmod 777 {rd}/certs && printf 'MSSQL_ENABLE_HADR=1\\nMSSQL_MEMORY_LIMIT_MB={AG_MEM_MB}\\n' >> {rd}/src.env"
                if s.ag and not cloned else "")
        opts += self.data_mount("primary")
        return (f"umask 077; mkdir -p {rd} {b.dirs.format(rd=rd)}{' ' + rd + '/lfc' if b.sq else ''}".rstrip()
                + (f" && chmod 777 {rd}/snap" if self.e == "mysql" else "") + mount + secret + hadr
                + f" && {self.P} network create {self.n.network} >/dev/null && {self.P} run -d --name {self.C} "
                f"--network {self.n.network} --network-alias {b.alias} {ag}{env}{lfc}{opts}{port}{s.src_image} "
                + b.args.format(slots=s.nsrc + 4) + " >/dev/null")

    # --- SQL Server --ag: an availability group, the source container its primary ---------------------------------
    SECONDARY = "mssqls"   # the secondary's alias and host name on the run's network (the replica's name)

    def ag_command(self, port: str) -> str:
        """The secondary: the primary's image, env file and certificate folder, published at port."""
        rd = self.rd
        return (f"{self.P} run -d --name {self.n.secondary} --network {self.n.network} --network-alias {self.SECONDARY} "
                f"--hostname {self.SECONDARY} -v {rd}/certs:{always_on.CERTS}:z --env-file {rd}/src.env "
                f"-v {rd}/lfc:/lfc:ro,z {self.data_mount('secondary')}{port}{self.s.src_image} >/dev/null")

    def data_mount(self, node: str) -> str:
        """--source-master: the node's /var/opt/mssql on the run's JuiceFS folder (a clone, or the build's own);
        otherwise none (the container's own layer)."""
        if not self.master:
            return ""
        e = vm_engines.get(self.e)
        return f"-v {self.master['run']}/{node}:{e.mnt}:{e.volopt} "

    def on_secondary(self, text: str, db: str = "") -> str:
        """SQL on the secondary (its sq.sh, sa's password the container's own), its TSV."""
        return self.vm(f"set -o pipefail; {self.P} exec -i {self.n.secondary} sh /lfc/sq.sh {db or 'master'}",
                       text if text.endswith("\n") else text + "\n")

    def ag_group(self) -> None:
        """The group with no database yet: the certificate (sa's password, the containers' MSSQL_SA_PASSWORD,
        protects it), an endpoint on each node, the group on the primary, the secondary joined."""
        pw, name = "MSSQL_SA_PASSWORD", self.ag_name
        for _ in range(self.box.tries[0]):   # the secondary answers
            try:
                self.on_secondary("SELECT 1;")
                break
            except RuntimeError:
                self.sleep(self.box.tries[1])
        else:
            raise Failed("the secondary doesn't answer")
        try:
            self.sql(always_on.cert_sql(pw) + always_on.ENDPOINT_SQL)
            self.on_secondary(always_on.cert_secondary_sql(pw) + always_on.ENDPOINT_SQL)
            self.sql(always_on.ag_primary_sql(name, "", self.box.alias, self.SECONDARY))
            self.on_secondary(always_on.ag_secondary_sql(name))
            self.sql(always_on.LOG_BACKUP_JOB_SQL)   # the log stays small: no log backups, it fills the disk
            self.on_secondary(always_on.LOG_BACKUP_JOB_SQL)
        except RuntimeError as x:
            raise Failed(f"availability group {name}: {x}") from None
        self.log(f"availability group {name}: {self.box.alias} primary, {self.SECONDARY} readable secondary")

    @property
    def ag_name(self) -> str:
        return self.meta["ag_name"] if self.meta else f"ag{self.n.epoch}"

    def ag_join(self, db: Db, tries: int = 120, every: int = 5) -> int:
        """db into the group (after its fill and CDC: seeding copies them), then until the secondary's copy is
        SYNCHRONIZED: the seconds it took."""
        t0 = time.time()
        try:
            self.sql(always_on.add_database_sql(self.ag_name, db.database))
        except RuntimeError as x:
            raise Failed(f"{db.database} into the availability group: {x}") from None
        return self.synchronized(db, tries, every, t0)

    def synchronized(self, db: Db, tries: int = 120, every: int = 5, t0: float | None = None) -> int:
        """Until the secondary's copy of db is SYNCHRONIZED: the seconds it took (from t0)."""
        t0 = time.time() if t0 is None else t0
        for _ in range(tries):
            try:
                if "SYNCHRONIZED" in self.on_secondary(always_on.state_sql(db.database)).split():
                    return int(time.time() - t0)
            except RuntimeError:
                pass
            self.sleep(every)
        raise Failed(f"{db.database}: the secondary not SYNCHRONIZED after {tries * every} s")

    def start_container(self) -> None:
        sq = None
        if self.box.sq:
            with open(os.path.join(SOURCES, self.box.sq)) as f:
                sq = f.read()
        try:
            self.vm(self.start_command(), sq)
        except RuntimeError as x:
            raise Failed(f"{self.e} start failed: {x}") from None

    def wait_ready(self) -> None:
        kind, what, *opts = self.box.ready
        tries, every = self.box.tries
        for _ in range(tries):
            try:
                if kind == "log":
                    self.vm(f"{self.P} logs {self.C} 2>&1 | grep -q -F {shlex.quote(what)}")
                elif kind == "exec":
                    self.vm(f"{self.P} exec {opts[0].format(rd=self.rd)}{self.C} {what}")
                else:
                    self.sql(what)
                return
            except RuntimeError:
                self.sleep(every)
        raise Failed(f"{self.e} doesn't answer after {tries * every} s")

    # --- --source-master ---------------------------------------------------------------------------------------------
    def master_meta(self, key: dict) -> dict | None:
        """The master's master.json if it stands for this run's source (key); None: none yet, or an unfinished one
        (no master.json: a build that stopped), which this run builds again. One made otherwise is refused."""
        name = self.s.source_master
        out = self.vm(masters.read_meta(self.master)).strip()
        if out in ("none", "unfinished"):
            self.log(f"source master {name}: {'none yet' if out == 'none' else 'unfinished'}; this run builds it "
                     f"({self.master['master']})")
            return None
        try:
            meta = json.loads(out)
        except ValueError:
            raise Failed(f"source master {name}: {self.master['master']}/master.json isn't JSON: remove "
                         f"{self.master['master']} to build it again") from None
        bad = masters.differs(key, meta.get("key") or {})
        if bad:
            raise Failed(f"source master {name} was made for another source ({'; '.join(bad)}): name another, or "
                         f"remove {self.master['master']} to build it again")
        return meta

    def nodes(self) -> list[tuple[str, str]]:
        """(container, node) of each SQL Server node: the primary, and with --ag the secondary."""
        return [(self.C, "primary")] + ([(self.n.secondary, "secondary")] if self.s.ag else [])

    def own_table(self, db: Db, table: str, tries: int = 120, every: int = 5) -> None:
        """Until a query on db's own table answers: SQL Server answers SELECT 1 while its databases still recover
        after a start (Msg 904), so a started node is ready only then (engine-masters.md)."""
        for _ in range(tries):
            try:
                self.sql(f"SELECT TOP 1 1 FROM [{db.schema}].[{table}];\n", db.database, db.schema)
                return
            except RuntimeError:
                self.sleep(every)
        raise Failed(f"{db.database}.{db.schema}.{table}: no answer after a start ({tries * every} s)")

    def up_again(self, src: Source, tables: list[str]) -> None:
        """The nodes, started on their data, until the source answers on its own tables and (--ag) the secondary's
        copy is SYNCHRONIZED."""
        self.wait_ready()
        self.own_table(src.dbs[0], tables[0])
        if self.s.ag:
            for _ in range(self.box.tries[0]):
                try:
                    self.on_secondary("SELECT 1;")
                    break
                except RuntimeError:
                    self.sleep(self.box.tries[1])
            for db in src.dbs[:1] if self.s.one_database else src.dbs:
                self.synchronized(db)

    def from_master(self, src: Source) -> None:
        """The run's source from the master: each node's data cloned (juicefs clone), its passwords and certificates,
        the containers started on them; the datagen scripts copied as a build has them (export, the checks)."""
        t0 = time.time()
        self.vm(masters.clone_in(self.master, self.s.ag, self.rd))
        self.start_container()
        self.up_again(src, self.meta["tables"])
        self.datagen_copy()
        src.tables = self.tables(src.dbs[0])
        if src.tables != self.meta["tables"]:
            raise Failed(f"source master {self.s.source_master}: its first schema has {len(src.tables)} tables, "
                         f"master.json {len(self.meta['tables'])}")
        self.log(f"source master {self.s.source_master}: {len(src.dbs)} source(s) cloned and started in "
                 f"{int(time.time() - t0)}s (no DDL, fill, triggers, capture or read-back)")

    def save_master(self, src: Source) -> None:
        """A build's source into the master: each node stopped cleanly, its data cloned into the master with the run's
        passwords and certificates, the nodes started again. The capture jobs first, until Agent says none runs
        (SHUTDOWN waits on a scan still running), then SHUTDOWN, the primary first: with synchronous commit, a primary
        without its secondary can't commit, so its SHUTDOWN would wait on the capture job's commit (HADR_SYNC_COMMIT).
        Each step's seconds in the log. master.json is vm.make_source's, after the read-backs (src.key, src.meta)."""
        t0 = time.time()
        took, t = [], time.time()

        def step(what: str) -> None:
            nonlocal t
            took.append(f"{what} {int(time.time() - t)}s")
            t = time.time()
        primary = self.nodes()[0][0]
        self.vm(f"{self.P} exec -i {primary} sh /lfc/sq.sh master",
                engines.mssql_capture_stop(list(dict.fromkeys(db.database for db in src.dbs)), must_stop=True))
        step("capture stopped")
        for c, _ in self.nodes():
            self.vm(masters.shutdown(f"{self.P} exec -i {c} sh /lfc/sq.sh master"))
        names = " ".join(c for c, _ in self.nodes())
        self.vm(masters.stopped([c for c, _ in self.nodes()], self.P))
        step("shut down")
        self.vm(masters.save_data(self.master, self.s.ag, self.rd))
        step("data cloned")
        self.vm(f"{self.P} start {names} >/dev/null")
        self.up_again(src, src.tables)
        step("up again")
        src.meta = {"key": src.key, "ag_name": self.ag_name if self.s.ag else "", "tables": src.tables,
                    "dbs": [[db.database, db.schema] for db in src.dbs], "built_by": self.n.source,
                    "built": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
        self.log(f"source master {self.s.source_master}: saved in {int(time.time() - t0)}s ({', '.join(took)}; "
                 f"{self.master['master']}); the read-backs and master.json after the checks read them")

    # --- the fill ---------------------------------------------------------------------------------------------------
    def datagen_copy(self) -> None:
        """lfc-source-datagen's scripts and the password file onto the host (the fill's and sq.py's /dg, /pw)."""
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w") as tar:   # the bundle's python/ (fill.py, sq.py, export.py, dbapi.py)
            for name, full in _bundle().members():
                if name.startswith("python/"):
                    tar.add(full, arcname=name[len("python/"):])
        pw = "echo unused >" if self.e == "cockroachdb" else f"cp {self.rd}/src.pw"
        self.vm(f"umask 077; mkdir -p {self.rd}/datagen && base64 -d | tar -xf - -C {self.rd}/datagen "
                f"&& {pw} {self.rd}/datagen.pw", base64.b64encode(buf.getvalue()).decode())

    def _cache(self) -> str:
        """The datagen container's run: pip's cache on the host. On Lima, the caller's PIP_INDEX_URL, when set, is its
        index (a laptop's Lima VM reaches packages through the laptop's mirror); a cloud VM (--vm-ip) uses its own
        default index, as a laptop's mirror (a corporate proxy) is out of its reach."""
        idx = os.environ.get("PIP_INDEX_URL", "") if self.s.lima else ""
        env = f"-e PIP_INDEX_URL={shlex.quote(idx)} " if idx else ""
        return (f"C=$HOME/.cache/dbz-zerobus; mkdir -p $C/pip; {self.P} run {{how}} --network {self.n.network} {env}"
                f"-v {self.rd}/datagen:/dg:ro,Z -v {self.rd}/datagen.pw:/pw:ro,Z -v $C/pip:/root/.cache/pip:Z")

    def fill_image(self) -> str:
        """The fill's image, built once on the host where it isn't there (SQL Server's: mssql-python's ODBC needs)."""
        img = MSSQL_PY if self.e == "sqlserver" else PY
        if img == MSSQL_PY:
            self.vm(f"{self.P} image exists {img} || printf 'FROM {PY}\\nRUN apt-get update -qq "
                    "&& apt-get install -y -qq libltdl7 libkrb5-3 libgssapi-krb5-2 && rm -rf /var/lib/apt/lists/*\\n' "
                    f"| {self.P} build -q -t {img} "
                    "-f - >/dev/null")
        return img

    def fill(self, db: Db) -> None:
        """fill.py on db, --seed its index from 0: each source's rows are its own (the first's as before), its keys the
        same. A fill keeps every 4th block of 1,000 keys plain (the first among them), the same in every source."""
        img = self.fill_image()
        args = self.box.fill.format(db=db.database, schema=db.schema) + f" --seed {db.i - 1}"
        try:
            self.vm(self._cache().format(how="--rm") + f" {img} sh -c 'pip install -q --disable-pip-version-check "
                    f"{self.box.pip} && python /dg/{args}'")
        except RuntimeError as x:
            raise Failed(f"fill of {db.database} failed: {x}") from None

    def export_command(self, db: Db, tables: list[str], out: str) -> str:
        """export.py (lfc-source-datagen) of db's tables into the host folder out, one CSV a table: fill's connection
        (its engine, schema and login, the password from /pw) and image, fill.py's own options left out."""
        img = MSSQL_PY if self.e == "sqlserver" else PY
        args = self.box.fill.format(db=db.database, schema=db.schema).replace(" --sessions 1", "")
        assert args.startswith("fill.py "), args
        return (f"rm -rf {out} && mkdir -p {out} && " + self._cache().format(how="--rm") + f" -v {out}:/out:Z {img} "
                f"sh -c 'pip install -q --disable-pip-version-check {self.box.pip} && python /dg/export.py "
                f"{args[len('fill.py '):]} --tables {','.join(tables)} --out /out'")

    def start_client(self) -> None:
        """Db2's and Informix's client: sq.py in a container on the network, its driver installed once."""
        self.vm(self._cache().format(how=f"-d --name {self.Q}") + f" {PY} sh -c 'pip install -q "
                f"--disable-pip-version-check {self.box.pip} && touch /tmp/ready && sleep infinity' >/dev/null")
        for _ in range(60):
            try:
                self.vm(f"{self.P} exec {self.Q} test -f /tmp/ready")
                return
            except RuntimeError:
                self.sleep(5)
        raise Failed(f"{self.e}: the client container isn't ready")

    # --- per engine -------------------------------------------------------------------------------------------------
    def steps(self, steps: list, db: Db, how: str = "src") -> None:
        """An engine's capture steps (engines.capture) on db: sql through its client (Oracle: how cdb), shell in the
        source container."""
        slot.run_steps(steps, lambda text, d: self.sql(text, d or db.database, db.schema, how),
                       lambda text, detached, root: self.container(text, detached, root), log=self.log,
                       sleep=self.sleep, name=db.database)

    def prepare(self, first: Db) -> None:
        """What the engine needs once, before any database."""
        e = self.e
        if e == "cockroachdb":
            self.steps(engines.get(e).capture({}, "public", []), first)
        elif e == "oracle":   # ARCHIVELOG (restarts the instance), supplemental logging, LogMiner's user
            self.opw = self.vm(f"cat {self.rd}/src.pw").strip()
            self.steps(engines.get(e).capture({"password": self.opw}, first.schema, [], restart=True)[:2], first, "cdb")
        elif e == "db2":      # LFCDB on 4K sectors, the fill's package cache and log files, then the client
            self.container(engines._db2_as(vm_engines.DB2_DB + "\n    db2 update db cfg for LFCDB using PCKCACHESZ "
                                           "16384 LOGSECOND 200 >/dev/null"))

    def create(self, db: Db) -> None:
        e, d = self.e, db.database
        if e == "cockroachdb":
            self.sql(f"CREATE DATABASE {d};\n")
        elif e == "postgres":
            self.vm(f"{self.P} exec {self.C} psql -U postgres -q -c 'CREATE DATABASE {d}'")
            self.sql(f"CREATE SCHEMA {d};\n", d)
        elif e == "yugabytedb":
            self.vm(f"{self.P} exec --env-file {self.rd}/src.pgenv {self.C} bin/ysqlsh -h yugabytedb -U yugabyte "
                    f"-c 'CREATE DATABASE {d}'")
            self.sql(f"CREATE SCHEMA {d};\n", d)
        elif e == "mysql":
            self.sql(f"CREATE DATABASE `{d}`;\n")
        elif e == "sqlserver":   # the first exec into a new container has dropped its attach once: retried
            for k in range(3):
                try:
                    self.sql(f"IF DB_ID(N'{d}') IS NULL CREATE DATABASE [{d}];\n")
                    if self.s.one_database:   # its schema, and the user srcq runs as there (default schema it)
                        u = SRCQ_USER.format(db.schema)
                        self.sql(f"IF SCHEMA_ID(N'{db.schema}') IS NULL EXEC(N'CREATE SCHEMA [{db.schema}]');\n"
                                 f"IF USER_ID(N'{u}') IS NULL CREATE USER [{u}] WITHOUT LOGIN WITH DEFAULT_SCHEMA = "
                                 f"[{db.schema}];\nALTER ROLE db_owner ADD MEMBER [{u}];\n", d)
                    break
                except RuntimeError:
                    if k == 2:
                        raise
                    self.sleep(5)
        elif e == "oracle":
            self.sql(f'CREATE USER {d} IDENTIFIED BY "{self.opw}" QUOTA UNLIMITED ON USERS;\nGRANT CREATE SESSION, '
                     f"CREATE TABLE, CREATE TRIGGER, CREATE SEQUENCE, CREATE PROCEDURE, CREATE VIEW TO {d};\n",
                     how="sysdba")
        elif e == "db2":
            self.sql(f"CREATE SCHEMA {db.schema};\n", schema=db.schema)
        else:
            self.sql(f"CREATE DATABASE {d} WITH LOG;\n")

    def catalog(self, dbs: list[Db]) -> dict:
        """Every source's tables, {(database, schema): [tables]}, from the catalog in three hops (remote_schema.hops),
        each limited to the one before's: the run's databases the server has, then their schemas with tables, then
        those schemas' columns. Each hop is one VM command however many databases: SQL Server and CockroachDB a
        statement a CATALOG_BATCH of databases, PostgreSQL and YugabyteDB the client a database (a query reaches only
        its own), all in one shell loop. The columns go into host_dir's catalog.tsv (one read, on the host)."""
        scope: dict = {}
        for db in dbs:
            scope.setdefault(db.database, []).append(db.schema)
        one, two, three = remote_schema.hops(self.e, scope)
        have = {r[0] for r in self._hop(one)}
        if set(scope) - have:
            raise Failed(f"databases not on the server (or not online): {', '.join(sorted(set(scope) - have))}")
        pairs = {(d, x) for d, ss in scope.items() for x in ss}
        found = {(r[0], r[1]) for r in self._hop(two)} & pairs
        missing = [f"{d}.{x}" for d, ss in scope.items() for x in ss if (d, x) not in found]
        if missing:
            raise Failed(f"schemas without tables: {', '.join(missing)}")
        rows = [r for r in self._hop(three) if (r[0], r[1]) in pairs]
        text = "\t".join(remote_schema.CATALOG_COLUMNS) + "\n" + "".join("\t".join(r) + "\n" for r in rows)
        self.vm(f"umask 077; cat > {self.rd}/catalog.tsv", text)
        return remote_schema.catalog_tables(text)

    def _hop(self, statements: list[tuple[str, str]]) -> list[list[str]]:
        """One hop's rows (tab-separated, each statement's header dropped): its statements in one VM command, the
        client run in each one's database."""
        if not statements:
            return []
        if self.e in remote_schema.PER_DATABASE and len({q for _, q in statements}) == 1:   # one shell loop: the
            # statement on stdin, in each database
            dbs = " ".join(shlex.quote(d) for d, _ in statements)
            out = self.vm("set -o pipefail; S=$(cat); for d in " + dbs + "; do printf '%s\\n' \"$S\" | "
                          + self.client("$d") + "; done", statements[0][1] + ";\n")
            texts = [out]
        else:
            texts = [self.sql(q + ("\n" if self.e == "sqlserver" else ";\n"), d) for d, q in statements]
        rows = []
        for text in texts:
            lines = [x for x in text.splitlines() if x.strip()]
            head = lines[0] if lines else ""
            rows += [[f.strip() for f in x.split("\t")] for x in lines if x != head]
        return rows

    def tables(self, db: Db) -> list[str]:
        """Every base table of the source's schema but the audit table (the shell's TABLES)."""
        e = self.e
        if e == "oracle":
            q = "SELECT table_name FROM user_tables WHERE table_name NOT LIKE 'LFC\\_%' ESCAPE '\\' ORDER BY 1;\n"
        elif e == "db2":
            q = (f"SELECT tabname FROM syscat.tables WHERE tabschema = '{db.schema}' AND type = 'T' "
                 "AND tabname NOT LIKE 'LFC%' ORDER BY 1;\n")
        elif e == "informix":
            q = ("SELECT tabname FROM systables WHERE tabid >= 100 AND tabtype = 'T' AND tabname NOT LIKE 'lfc%' "
                 "ORDER BY 1;\n")
        else:
            q = (f"SELECT table_name FROM {db.database + '.' if e == 'cockroachdb' else ''}information_schema.tables "
                 f"WHERE table_schema = '{db.schema}' AND table_type = 'BASE TABLE' AND table_name NOT IN ('audit', "
                 "'systranschemas') ORDER BY 1;\n")
        out = self.sql(q, db.database, db.schema)
        return [x.strip() for x in out.splitlines()[1:] if x.strip()]

    def conn(self, db: Db) -> dict:
        return {"postgres": {"database": db.database, "publication": "dbz_pub", "slot": f"dbz_slot_{db.i}",
                             "make_slot": True, "full": self.s.before},
                "sqlserver": {"database": db.database, "replica": self.s.ag}, "mysql": {"database": db.database},
                "informix": {"database": db.database}, "oracle": {"password": getattr(self, "opw", "")},
                "db2": {"user": "db2inst1", "database": "LFCDB"}}.get(
            "postgres" if self.e == "yugabytedb" else self.e, {})

    def position(self, db: Db) -> None:
        e, eng = self.e, engines.get(self.e)
        if eng.position_sql is None:   # Informix: 0, every change Debezium sends applies
            db.t_ns, db.t_hlc = eng.position_of("")
            return
        conn = self.conn(db)
        v = self.last(eng.position_sql(conn), db.database, db.schema, "sysdba" if e == "oracle" else "src")
        try:
            db.t_ns, text = eng.position_of(v)
        except (ValueError, IndexError):
            raise Failed(f"{e}: no position in {db.database}: {v[:200]}") from None
        db.t_hlc = {"postgres": f"slot {conn.get('slot')} at {text}", "yugabytedb": f"slot {conn.get('slot')}, {text}",
                    "cockroachdb": v}.get(e, text)
        if e == "yugabytedb":
            db.t_us = int(v) >> 12

    def moved_position(self, db: Db, tries: int = 30, every: int = 5, stable: int = 6) -> str:
        """Db2: the register's synch point once it moved past the reinit, or once it held for `stable` reads (the
        reinit can move it before the first read, and with nothing writing it moves no more). Either is at or below
        the log's end, so no captured change comes below it: nothing writes until round 1."""
        eng, t0, same = engines.get(self.e), None, 0
        for _ in range(tries):
            self.sleep(every)
            try:
                v = self.last(eng.position_sql({}), schema=db.schema)
            except RuntimeError:
                continue
            if not v or any(c not in "0123456789ABCDEF" for c in v):
                continue
            if t0 is None:
                t0 = v
            elif v != t0:
                return v
            else:
                same += 1
                if same >= stable:
                    self.log(f"{self.e}: the capture synch point held at {v} for {same * every}s: T")
                    return v
        raise Failed(f"{self.e}: no capture synch point")


def start(go, s: settings.Settings, n: names.Names, ddl_run: str, model_yaml: str, log=print,
          sleep=time.sleep, install=None) -> Source:
    """The run's source: its network and container, then for each database the model's tables, the fill (none when
    s.empty), the audit triggers, change capture and T. CockroachDB: one T, the cluster time after every database is
    filled; Db2: one, the capture register's once it moved; MySQL: none here (T is the snapshot's, later).
    install(run, db): an application makes each database's tables and rows instead (APP: no model, fill nor audit)."""
    r, e = Run(go, s, n, log, sleep), s.engine
    model_tables = []
    if install is None:
        with open(model_yaml) as f:
            model_tables = yaml.safe_load(f)["tables"]
    src = Source(e, [Db(i, *db_names(s, n, i)) for i in range(1, s.nsrc + 1)])
    if r.master:
        with open(model_yaml) as f:
            src.master, src.key = r.master, masters.key(s, ddl_run, f.read())
        r.meta = r.master_meta(src.key)
    if r.meta:   # from the master: its data cloned, the containers started on it, T below
        r.from_master(src)
        src.cloned = True
        return _at_t(r, s, src)
    if r.master:   # a build: the setup below writes into the run's JuiceFS folders
        r.vm(masters.run_dirs(r.master, s.ag, vm_engines.get(e).data_owner))
    r.start_container()
    if e == "informix":   # it answers through its client, so the client starts before the wait
        r.datagen_copy()
        r.start_client()
    r.wait_ready()
    r.prepare(src.dbs[0])
    if s.ag:
        r.ag_group()
    if e != "informix":   # the fill's scripts (and Db2's client, after its database exists)
        r.datagen_copy()
    if e == "db2":
        r.start_client()
    for db in src.dbs:   # every source's tables first, one after another (each a few statements)
        t0 = time.time()
        try:
            r.create(db)
            if install:
                install(r, db)
            else:
                r.sql(ddl_run, db.database, db.schema, "srcq")
        except RuntimeError as x:
            raise Failed(f"{e} setup of {db.database} failed: {x}") from None
        if not install:
            log(f"{db.database}: {len(model_tables)} tables created in {int(time.time() - t0)}s")
    if not s.empty and not install:   # then the fills, FILL_AT_ONCE at a time where the engine takes it
        t0 = time.time()
        at_once = FILL_AT_ONCE if e in FILL_TOGETHER else 1
        r.fill_image()   # once, before the fills at once would each build it
        if at_once > 1 and len(src.dbs) > 1:
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(min(at_once, len(src.dbs))) as pool:
                for f in [pool.submit(r.fill, db) for db in src.dbs]:
                    f.result()   # the first failure raises (Failed: which source)
        else:
            for db in src.dbs:
                r.fill(db)
        log(f"{len(src.dbs)} source(s) filled in {int(time.time() - t0)}s, {min(at_once, len(src.dbs))} at a time")
    known = (r.catalog(src.dbs) if e in remote_schema.CATALOG_ENGINES and not install
             else {})   # every source's tables at once (catalog.tsv)
    for db in src.dbs:   # then each one's audit triggers, change capture, availability group and T
        if e != "cockroachdb" and not install:
            try:
                r.sql(audit.triggers(e, model_tables, schema=db.schema), db.database, db.schema)
            except RuntimeError as x:
                raise Failed(f"{e} audit triggers in {db.database} failed: {x}") from None
        tables = known.get((db.database, db.schema)) if known else r.tables(db)
        if not tables:
            raise Failed(f"no tables in {db.schema}")
        if db.i == 1:
            src.tables = tables
        if e != "cockroachdb":
            try:
                r.steps(engines.get(e).capture(r.conn(db), db.schema, tables, restart=e == "db2"), db,
                        "cdb" if e == "oracle" else "src")
            except RuntimeError as x:
                raise Failed(f"{e} change capture in {db.database} failed: {x}") from None
        if s.ag:   # T after the join: the primary's log, which the secondary's copy replays
            took = r.ag_join(db)   # one_database: joined with its first schema, the others' changes replayed
            if db.i == 1 or not s.one_database:
                log(f"{db.database}: in the availability group, SYNCHRONIZED on the secondary in {took}s")
        if e not in ("cockroachdb", "db2", "mysql") and not r.master:
            r.position(db)
    if r.master:   # the source as setup leaves it, into the master; T after the nodes start again
        capture_jobs(r, s, src)   # --capture-job saved with it: a clone starts on it, no restart
        r.save_master(src)
    return _at_t(r, s, src)


def _job_row(out: str) -> list | None:
    """engines.CAPTURE_JOB_READ's row: maxtrans, maxscans, continuous, pollinginterval, running (1 or 0)."""
    rows = [[c.strip() for c in x.split("\t")] for x in out.splitlines()]
    rows = [x[:5] for x in rows if len(x) >= 5 and x[0].isdigit()]
    return rows[-1] if rows else None


def capture_job(r: Run, database: str, setting: str) -> str:
    """database's capture job as read back. A setting it isn't already running on (a clone of a master saved on it
    is) is set and the job restarted (engines.mssql_capture_job); a job that then isn't running on it fails the run.
    Without a setting the read is a record only: a login without msdb's Agent tables, or no job, is said so rather
    than failing a run that never asked."""
    try:
        row = _job_row(r.sql(engines.mssql_capture_job(database), database))
        restarted = bool(setting) and (not row or f"{row[0]},{row[1]},{row[3]}" != setting or row[4] != "1")
        if restarted:
            row = _job_row(r.sql(engines.mssql_capture_job(database, setting), database))
    except RuntimeError as x:
        if setting:
            raise Failed(f"{database}: --capture-job {setting}: {str(x)[-200:]}") from None
        return f"not read: {str(x)[-120:]}"
    if not row:
        if setting:
            raise Failed(f"{database}: no capture job in msdb.dbo.cdc_jobs after --capture-job {setting}")
        return "no capture job in msdb.dbo.cdc_jobs"
    mt, ms, cont, poll, run = row
    if setting and (f"{mt},{ms},{poll}" != setting or run != "1"):
        raise Failed(f"{database}: --capture-job {setting}, but the job reads back {mt},{ms},{poll}, "
                     f"{'running' if run == '1' else 'not running'}")
    return (f"maxtrans {mt}, maxscans {ms}, continuous {cont}, pollinginterval {poll}, "
            f"{'running' if run == '1' else 'NOT running'}" + (", set and restarted" if restarted else ""))


def capture_jobs(r: Run, s: settings.Settings, src: Source) -> None:
    """Each database's capture job set (--capture-job) and read back into src.capture_job (SQL Server)."""
    if s.engine == "sqlserver":
        for d in dict.fromkeys(db.database for db in src.dbs):
            src.capture_job[d] = capture_job(r, d, s.capture_job)


def _at_t(r: Run, s: settings.Settings, src: Source) -> Source:
    """T and the version, once the source is set up (or cloned): --source-master's each database's position here,
    after its nodes started on their data (a clone's start, or the build's restart)."""
    e = s.engine
    capture_jobs(r, s, src)   # what round 1 is captured on (a build's: set before its master is saved, read here)
    if r.master:
        for db in src.dbs:
            r.position(db)
    if e == "cockroachdb":   # one cluster time for every database: each changefeed starts there
        r.position(src.dbs[0])
        for db in src.dbs[1:]:
            db.t_ns, db.t_hlc = src.dbs[0].t_ns, src.dbs[0].t_hlc
    elif s.one_database:   # one database, one T: its log's after every source's setup, where Debezium starts
        for db in src.dbs[:-1]:
            db.t_ns, db.t_hlc = src.dbs[-1].t_ns, src.dbs[-1].t_hlc
    elif e == "db2":
        v = r.moved_position(src.dbs[0])
        for db in src.dbs:
            db.t_ns, db.t_hlc = engines.get(e).position_of(v)
    lines = [x for x in r.sql(r.box.version, src.dbs[0].database, src.dbs[0].schema,
                              "sysdba" if e == "oracle" else "src").splitlines() if x.strip()]
    src.version = (lines[1] if e == "oracle" and len(lines) > 1 else lines[-1] if lines else "")[:80]
    return src


def retry_waits(minutes: int) -> tuple:
    """The waits between ssh tries for minutes, at most 2 minutes apart (15 s, 30 s, ... 120 s): the laptop's route
    to the VM has dropped for half an hour and more (a sleeping laptop, a VPN reconnect), and an answer lost then
    fails a check falsely."""
    out, total, i = [], 0, 1
    while total < minutes * 60:
        out.append(min(15 * i, 120))
        total, i = total + out[-1], i + 1
    return tuple(out)


def vm_run(s: settings.Settings):
    """go for the run's host: the VM over ssh (as the VM user: the root Podman socket needs no sudo), or Lima."""
    if s.lima:
        def go(cmd: str, input: str | None = None) -> str:
            p = subprocess.run(["limactl", "shell", s.lima, "--", "bash", "-c", cmd], input=input, text=True,
                               capture_output=True)
            if p.returncode:
                raise RuntimeError(f"lima: {cmd[:80]}: {(p.stderr or '').strip()[-300:]}")   # its end: a pull's progress comes first
            return p.stdout
        return go
    return slot.ssh_run(s.vm_ip, os.path.expanduser(s.ssh_key), s.vm_user, sudo=False,
                        waits=retry_waits(s.vm_retry_min))   # ssh itself failing: tried for --vm-retry-min minutes


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m zerobus_debezium.source", description=__doc__.split("\n\n")[0],
                                 add_help=False, allow_abbrev=False)   # --model and --prefix pass through whole
    for f in ("--epoch", "--model-yaml", "--work"):
        ap.add_argument(f, required=True)
    a, rest = ap.parse_known_args(argv)
    s = settings.parse(rest)
    why = settings.check(s)
    if why:
        print(why, file=sys.stderr)
        return 2
    if s.app:
        print("source: APP installs its own tables (python -m zerobus_debezium.vm --app)", file=sys.stderr)
        return 2
    if not s.prefix:
        print("source: --prefix (the run's names start with it)", file=sys.stderr)
        return 2
    n = names.of(s.prefix, s.engine, s.model, int(a.epoch))
    shaped, expected, ddl_text, ddl_run = model_ddl(a.model_yaml, s.sf, s.engine, s.empty)
    for name, text in (("shaped.yaml", shaped), ("expected.json", json.dumps(expected)), ("ddl.sql", ddl_text),
                       ("ddl.run", ddl_run)):
        with open(os.path.join(a.work, name), "w") as f:
            f.write(text)
    try:
        src = start(vm_run(s), s, n, ddl_run, a.model_yaml)
    except Failed as x:
        print(x, file=sys.stderr)
        return 2
    out = {"engine": src.engine, "version": src.version, "tables": src.tables,
           "names": {"network": n.network, "source": n.source, "client": n.client, "host_dir": n.host_dir},
           "dbs": [db.__dict__ for db in src.dbs]}
    with open(os.path.join(a.work, "run.json"), "w") as f:
        json.dump(out, f, indent=1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
