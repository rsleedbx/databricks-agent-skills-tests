"""vm: the VM run (debezium-zerobus.sh) in Python: a source on a VM, Debezium Server streaming it into one bronze change
log through Zerobus, silver by merge-silver.py jobs, gold a materialized view, and the shell's claims, round by round.
CockroachDB with SILVER=merge so far; the other engines and modes still run through the shell.

    python -m zerobus_debezium.vm --profile <p> --catalog <c> --vm-ip <vm> --engine cockroachdb --silver merge \\
        [--rounds 5] [--nsrc 1] [--model shop] [--keep] [--out result.md]

Steps (the shell's, in its order): the source (zerobus_debezium.source: container, databases, fill, T); the snapshot as
of T (EXPORT INTO PARQUET ... AS OF SYSTEM TIME); bronze (cdc_log), a service principal and its grants
(zerobus_debezium.destination); a Debezium Server per source from T (lfc_change_source.producer.DebeziumServer, the
OAuth secret written on the VM from a 0600 file there); round 1; the snapshot in a Volume, the schema through a UC
connection, the snapshot contract (snapshot-intake.py); silver by merge-silver.py as a serverless job, gold by SQL;
rounds 2 and 3 (a producer killed and started again), the history check (scd2-history-check.py against the
source's changefeed); a table moved to its own bronze (fanout.py); rounds 4 and 5 (schema drift on one source, then
evolved). The rounds' SQL and the checks' queries are model-sql.py's, so nothing here names a table. Every claim is
printed as it is made ("PASS <claim>: ..."), the table of them at the end; exit 0 when all passed, 1 when one failed,
2 when a prerequisite is missing. Everything the run made is removed at the end unless --keep.
"""
from __future__ import annotations

import io
import json
import os
import re
import shlex
import subprocess
import sys
import tarfile
import tempfile
import time

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..")
SKILLS = os.path.join(SCRIPTS, "..", "..")
for dep in ("lfc-rest", "lfc-change-source", "lfc-source-contract", "lfc-source-cloud-vm", "lfc-source-statschema"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))   # a checkout: the sibling skills' packages

from lfc_change_source import jobs  # noqa: E402
from lfc_change_source.engine import Warehouse  # noqa: E402
from lfc_change_source.producer import DebeziumServer, Spec  # noqa: E402
from lfc_rest import Rest, uc  # noqa: E402

from zerobus_debezium import destination, engines, names, settings, source  # noqa: E402

MODELS = os.path.join(SCRIPTS, "..", "models")
SCHEMAS = os.path.join(SKILLS, "lfc-source-statschema", "schemas")
SQLD = {"cockroachdb": "crdb"}   # model-sql.py's dialect
DONE = ("SUCCESS", "FAILED", "TIMEDOUT", "CANCELED", "INTERNAL_ERROR")
TYPES = {"integer": "INT", "long": "BIGINT", "float": "FLOAT", "double": "DOUBLE", "boolean": "BOOLEAN", "date": "DATE",
         "timestamp": "TIMESTAMP_NTZ", "timestamptz": "TIMESTAMP", "binary": "BINARY", "char": "CHAR", "time": "TIME",
         "timetz": "TIMETZ"}
# a source's schema through the UC connection: table, ordinal, column, Databricks type, 1 in the key, a literal default
FETCH = """SELECT table_name, ordinal_position, column_name,
       CASE data_type WHEN 'bigint' THEN 'BIGINT' WHEN 'integer' THEN 'INT' WHEN 'smallint' THEN 'SMALLINT'
         WHEN 'numeric' THEN CONCAT('DECIMAL(', numeric_precision, ',', numeric_scale, ')')
         WHEN 'boolean' THEN 'BOOLEAN'
         WHEN 'double precision' THEN 'DOUBLE' WHEN 'real' THEN 'FLOAT' WHEN 'date' THEN 'DATE'
         WHEN 'timestamp without time zone' THEN 'TIMESTAMP_NTZ' WHEN 'timestamp with time zone' THEN 'TIMESTAMP'
         WHEN 'time without time zone' THEN 'TIME' WHEN 'time with time zone' THEN 'TIMETZ'
         WHEN 'character' THEN 'CHAR' ELSE 'STRING' END, in_pk,
       COALESCE(CASE WHEN LEFT(column_default, 1) = CHR(39) OR column_default RLIKE '^-?[0-9.]+(:::?[A-Za-z ]+)?$'
                     THEN REGEXP_REPLACE(column_default, ':::?[A-Za-z ]+$', '') END, '')
     FROM remote_query('{conn}', database => '{db}', query => "
       SELECT c.table_name, c.ordinal_position, c.column_name, c.data_type, c.numeric_precision, c.numeric_scale,
              CASE WHEN k.column_name IS NULL THEN 0 ELSE 1 END AS in_pk, c.column_default
       FROM information_schema.columns c
       LEFT JOIN information_schema.table_constraints tc
         ON tc.table_schema = c.table_schema AND tc.table_name = c.table_name AND tc.constraint_type = 'PRIMARY KEY'
       LEFT JOIN information_schema.key_column_usage k
         ON k.constraint_schema = tc.constraint_schema AND k.constraint_name = tc.constraint_name
        AND k.column_name = c.column_name
       WHERE c.table_schema = '{schema}' AND c.table_name <> 'audit' AND c.is_hidden = 'NO'")
     ORDER BY 1, 2"""
REFRESH_SQL = """SELECT CONCAT(details:planning_information:incrementalization_status::STRING, ' ', CONCAT_WS(',',
    TRANSFORM(FILTER(FROM_JSON(details:planning_information:technique_information::STRING,
    'ARRAY<STRUCT<maintenance_type STRING, is_chosen BOOLEAN>>'), x -> x.is_chosen), x -> x.maintenance_type)))
  FROM event_log(TABLE({gold})) WHERE event_type = 'planning_information' ORDER BY timestamp DESC LIMIT 1"""


class Stop(Exception):
    """The run's end before its last step: exit rc (2: a prerequisite or a setup step; 1: a claim that ends it)."""

    def __init__(self, msg: str, rc: int = 2):
        super().__init__(msg)
        self.rc = rc


def refuse(s: settings.Settings) -> str:
    """Why this route doesn't run s yet (the shell does), or ""."""
    why = settings.check(s)
    if why:
        return why
    if s.engine != "cockroachdb":
        return f"vm: --engine cockroachdb only so far ({s.engine}: debezium-zerobus.sh)"
    for ok, what in ((s.silver == "merge", "--silver merge"), (s.sink == "zerobus", "--sink zerobus"),
                     (s.schema_via == "connection", "--schema-via connection"),
                     (s.rounds in ("3", "5"), "--rounds 3|5"),
                     (s.phase == 3, "--phase 3"), (s.pipes == 1 and not s.split, "one merge job (PIPES=1, no SPLIT)"),
                     (s.dbz_shards == 1 and not s.placement, "one Debezium Server per source"),
                     (not s.app and not s.mix and s.plan == "none", "a model's tables (no APP, MIX, PLAN)"),
                     (s.vm_ip and not s.lima, "--vm-ip (a VM; Lima's laptop can't be reached from serverless)"),
                     (not s.sp_client_id, "a principal of the run's own"), (not s.round_hook, "no ROUND_HOOK")):
        if not ok:
            return f"vm: {what} only so far (the rest: debezium-zerobus.sh)"
    return ""


def tsv(rows) -> str:
    """Rows as the shell's yq @tsv rendered them: tab-separated text, NULL as empty."""
    return "".join("\t".join("" if v is None else str(v) for v in r) + "\n" for r in rows)


def sorted_lines(text: str) -> list[str]:
    return sorted((x for x in text.splitlines() if x.strip()), key=lambda x: x.encode())   # LC_ALL=C sort


def tsv_of(schema_yaml: str) -> str:
    """table, ordinal, column, Databricks type, 1 for a key: the checks' schema.tsv from a canonical schema.yaml."""
    with open(schema_yaml) as f:
        tables = yaml.safe_load(f)["tables"]
    out = []
    for t in tables:
        for k, c in enumerate(t["columns"], 1):
            ty = c.get("type")
            db = TYPES.get(ty) or (f"DECIMAL({c.get('precision') or 38},{c.get('scale') or 0})" if ty == "decimal"
                                   else "STRING")
            out.append(f"{t['name']}\t{k}\t{c['name']}\t{db}\t{1 if c.get('primary_key') else 0}\n")
    return "".join(out)


class Vm:
    """One run: its settings and names, the VM (go), the workspace (api, wh), a work folder, and its claims."""

    def __init__(self, s: settings.Settings, n: names.Names, go, api, wh, work: str, me: str, log=print):
        self.s, self.n, self.go, self.api, self.wh, self.w, self.me, self.log = s, n, go, api, wh, work, me, log
        self.r = source.Run(go, s, n, log=lambda m: None)
        self.t0, self.results, self.links, self.failed = time.time(), [], [], False
        self.P, self.rd = s.podman, n.host_dir
        self.T = f"{destination.q(s.catalog)}.{n.schema}"   # the run's schema, quoted
        self.log_table = f"{self.T}.cdc_log"
        self.LOGQ = f"(SELECT *, value:ts_ns::BIGINT AS _seq, value:ts_ns::BIGINT AS _event_ns FROM {self.log_table})"
        self.vol = f"/Volumes/{s.catalog}/{n.schema}/{n.volume}"
        self.wsdir = n.folder(me)
        self.model_yaml = self._model()
        gf = os.path.join(MODELS, f"{s.model}-gold.sql")
        self.gold_file = gf if os.path.exists(gf) else ""
        with open(self.model_yaml) as f:
            self.model_tables = yaml.safe_load(f)["tables"]
        self.nodedup = next((t["name"] for t in self.model_tables
                             if any(c.get("primary_key") for c in t["columns"])), "")
        self.dbs, self.tables, self.version, self.i = [], [], "", 1
        self.destp = {i: f"{names.SHORT[s.engine]}{i}.public" for i in range(1, s.nsrc + 1)}
        self.sp_id = self.conn = self.fanout_job = None
        self.merge_jobs, self.merge_params, self.merge_extra, self.producers = [], [], [], []
        self.snap_schemas, self.gold, self.gold_q = [], "", ""

    # --- the record ----------------------------------------------------------------------------------------------
    def _stamp(self) -> str:
        return f"[+{int(time.time() - self.t0)}s]"

    def claim(self, name: str, ok: bool, text: str) -> bool:
        r = "PASS" if ok else "FAIL"
        self.results.append(f"| `{name}` | {r} | {text} |")
        self.failed |= not ok
        self.log(f"{r} {name}: {text} {self._stamp()}")
        return ok

    def observe(self, name: str, text: str) -> None:
        self.results.append(f"| `{name}` | OBSERVED | {text} |")
        self.log(f"OBSERVED {name}: {text} {self._stamp()}")

    def link(self, what: str, url: str) -> None:
        self.links.append(f"- {what}: <{url}>")
        self.log(f"LINK {what}: {url} {self._stamp()}")

    # --- the model, the source and the workspace --------------------------------------------------------------------
    def _model(self) -> str:
        for f in (os.path.join(MODELS, f"{self.s.model}.yaml"), os.path.join(SCHEMAS, f"{self.s.model}.yaml")):
            if os.path.exists(f):
                return f
        raise Stop(f"MODEL {self.s.model}: no models/{self.s.model}.yaml, nor lfc-source-statschema schemas/")

    def use(self, i: int) -> Vm:
        self.i = i
        return self

    @property
    def db(self):
        return self.dbs[self.i - 1]

    def src(self, text: str, srcq: bool = False) -> str:
        """SQL on the current source, its TSV with a header row (srcq: unqualified names in its database)."""
        return self.r.sql(text, self.db.database, self.db.schema, "srcq" if srcq else "src")

    def py(self, script: str, *args: str, input: str | None = None, check: bool = True) -> subprocess.CompletedProcess:
        p = subprocess.run([sys.executable, "-I", os.path.join(SCRIPTS, script), *args], input=input, text=True,
                           capture_output=True)
        if check and p.returncode:
            raise RuntimeError(f"{script}: {(p.stderr or p.stdout).strip()[-400:]}")
        return p

    def msql(self, *args: str, schema: str | None = None) -> str:
        """model-sql.py on the model (the rounds' changes) or a source's schema (schema: its file)."""
        pre = () if "--prefix" in args else ("--prefix", self.db.database)
        return self.py("model-sql.py", schema or self.model_yaml, *args, *pre, "--dialect", SQLD[self.s.engine]).stdout

    def q(self, sql: str, **kw) -> list:
        return self.wh.sql(sql, raw=True, **kw).collect()

    def one(self, sql: str):
        rows = self.q(sql)
        return rows[0][0] if rows and len(rows[0]) else None

    def qtsv(self, sql: str) -> str:
        return tsv(self.q(sql))

    def file(self, name: str) -> str:
        return os.path.join(self.w, name)

    def write(self, name: str, text: str) -> str:
        with open(self.file(name), "w") as f:
            f.write(text)
        return self.file(name)

    def read(self, name: str) -> str:
        with open(self.file(name)) as f:
            return f.read()

    def upload(self, path: str, data: bytes) -> None:
        self.api.mkdir(os.path.dirname(path))
        self.api.upload(path, data)


# --- source: made, filled, T ------------------------------------------------------------------------------------------
def counts(v: Vm) -> list[tuple[str, int]]:
    sql = "".join(f"SELECT '{t['name']}' AS tbl, COUNT(*) AS n FROM \"{t['name']}\";\n" for t in v.model_tables)
    out = []
    for x in v.src(sql, srcq=True).splitlines():
        p = x.split("\t")
        if len(p) == 2 and p[1].isdigit() and p[0] != "tbl":
            out.append((p[0], int(p[1])))
    return out


def make_source(v: Vm) -> None:
    s, n = v.s, v.n
    shaped, expected, ddl_text, ddl_run = source.model_ddl(v.model_yaml, s.sf, s.engine, s.empty)
    v.write("shaped.yaml", shaped)
    try:
        src = source.start(v.go, s, n, ddl_run, v.model_yaml, log=v.log)
    except source.Failed as x:
        raise Stop(str(x)) from None
    v.dbs, v.tables, v.version = src.dbs, src.tables, src.version
    filled, nt = [], len(v.model_tables)
    for db in v.dbs:
        v.use(db.i)
        c = counts(v)
        v.write(f"counts-{db.i}.tsv", "".join(f"{t}\t{k}\n" for t, k in c))
        if len(c) != nt:
            v.claim("model-fill", False, f"{db.database}: rows counted in {len(c)} of {nt} tables")
            raise Stop("model-fill", 1)
        if s.empty and any(k for _, k in c) or not s.empty and not all(k for _, k in c):
            v.claim("model-fill", False, f"{db.database}: " + " ".join(f"{t}={k}" for t, k in c))
            raise Stop("model-fill", 1)
        v.write(f"state-{db.i}.tsv", v.src(v.msql("state")))   # the key maxima: new keys come after them
        filled.append(f"{db.database}: " + (" ".join(f"{t}={k}" for t, k in c) if nt <= 20 else
                                             f"{nt} tables, {sum(k for _, k in c)} rows"))
    v.use(1)
    v.claim("model-fill", True, f"{s.model} at SF {s.sf} (shape.py, ddl.py, {'no rows' if s.empty else 'fill.py'}), "
                                f"{s.nsrc} database(s): {'; '.join(filled)}")
    v.hs = "__history" if any(f"{t.lower()}_history" in {x.lower() for x in v.tables} for t in v.tables) else "_history"


# --- the snapshot as of T: EXPORT INTO PARQUET, AS OF SYSTEM TIME, copied off the VM ----------------------------------
def export_snapshot(v: Vm) -> None:
    """Every table of every source as of its T into <work>/snap/<table>/<destination prefix>/ (silver's layout).
    DECIMAL goes out as STRING: v25.4.13 writes DECIMAL as BYTE_ARRAY filled with the number's text."""
    t0 = time.time()
    for db in v.dbs:
        v.use(db.i)
        cols = v.src(f"""SELECT table_name, string_agg(CASE WHEN data_type = 'numeric' THEN quote_ident(column_name)
            || '::STRING AS ' || quote_ident(column_name) ELSE quote_ident(column_name) END, ', '
            ORDER BY ordinal_position) FROM {db.database}.information_schema.columns
            WHERE table_schema = 'public' AND table_name <> 'audit' AND is_hidden = 'NO' GROUP BY table_name;""")
        stmts = []
        for x in cols.splitlines()[1:]:
            t, c = (unq(p) for p in x.split("\t", 1))
            stmts.append(f"EXPORT INTO PARQUET 'nodelocal://self/snap/{db.i}/{t}' FROM SELECT {c} FROM "
                         f"{db.database}.\"{t}\" AS OF SYSTEM TIME '{db.t_hlc}';\n")
        if len(stmts) != len(v.tables):
            raise Stop(f"column lists for EXPORT in {db.database}: {len(stmts)} of {len(v.tables)}")
        try:
            v.src("".join(stmts))
        except (RuntimeError, OSError) as x:
            raise Stop(f"EXPORT in {db.database} failed: {str(x)[:200]}") from None
    v.use(1)
    raw = v.go(f"{v.P} exec {v.n.source} sh -c 'mkdir -p /cockroach/cockroach-data/extern/snap && "
               f"tar -C /cockroach/cockroach-data/extern/snap -cf - . | base64 -w0'")
    snap = v.file("snap")
    with tarfile.open(fileobj=io.BytesIO(__import__("base64").b64decode(raw))) as tf:
        for m in tf.getmembers():
            p = m.name.lstrip("./").split("/")
            if not m.isfile() or len(p) != 3:
                continue
            i, t, f = int(p[0]), p[1], p[2]
            d = os.path.join(snap, t, v.destp[i])
            os.makedirs(d, exist_ok=True)
            with open(os.path.join(d, f), "wb") as out:
                out.write(tf.extractfile(m).read())
    v.snap_s = int(time.time() - t0)


def unq(x: str) -> str:
    """A TSV field cockroach quoted (one with a quote in it)."""
    return x[1:-1].replace('""', '"') if len(x) > 1 and x[0] == x[-1] == '"' else x


# --- destination and producers ---------------------------------------------------------------------------------------
def make_destination(v: Vm) -> str:
    """The schema, cdc_log, a service principal (its secret to a 0600 file on the VM, never here after) and grants."""
    s, n = v.s, v.n
    uc.create_schema(v.api, s.catalog, n.schema)
    v.link(f"schema {s.catalog}.{n.schema}", f"{v.api.host}/explore/data/{s.catalog}/{n.schema}")
    sp, secret = destination.new_principal(v.api, n.principal)
    v.sp_id = sp["id"]
    v.link(f"service principal {n.principal}",
           f"{v.api.host}/settings/workspace/identity-and-access/service-principals/{sp['id']}")
    v.go(f"umask 077; mkdir -p {v.rd} && cat > {v.rd}/zb.secret", secret)   # on stdin: no command line holds it
    del secret
    destination.change_log(v.wh, s.catalog, n.schema, sp["application_id"])
    v.link(f"change log (bronze) {s.catalog}.{n.schema}.cdc_log",
           f"{v.api.host}/explore/data/{s.catalog}/{n.schema}/cdc_log")
    return sp["application_id"]


def start_producers(v: Vm, client_id: str) -> None:
    """A Debezium Server per source from its T, the CockroachDB connector's sinkless changefeed; streaming once its
    engine polls (that connector logs no "Starting streaming")."""
    s, n, e = v.s, v.n, engines.get(v.s.engine)
    for db in v.dbs:
        name = n.producer(db.i)
        conn = {"host": "cockroachdb", "port": 26257, "user": "root", "password": "", "database": db.database,
                "server_name": f"crdb{db.i}", "cursor": db.t_hlc, "enriched": s.enriched_properties}
        props = e.source_properties(conn, "/debezium/data", f"crdb{db.i}-zerobus", heartbeat_ms=None,
                                    tables=e.include("public", v.tables), topic_prefix=f"crdb{db.i}")
        props.update({"debezium.source.task.management.timeout.ms": str(s.dbz_start_timeout_ms),
                      "debezium.source.extended.headers.enabled": "false"})
        if s.drop_fields:
            props.update({"debezium.transforms": "slim",
                          "debezium.transforms.slim.type": "org.apache.kafka.connect.transforms.ReplaceField$Value",
                          "debezium.transforms.slim.exclude": s.drop_fields})
        props.update(engines.sink_properties(destination.endpoint(v.api), v.api.host, client_id, "@ZB_SECRET@",
                                             f"{s.catalog}.{n.schema}.cdc_log", max_record_bytes=10000000))
        text = engines.render(props) + "".join(x + "\n" for x in s.dbz_extra.splitlines() if x.strip())
        tpl = f"{v.rd}/src{db.i}.template.properties"
        v.go(f"umask 077; cat > {tpl}", text)
        spec = Spec(name, f"{s.catalog}.{n.schema}.cdc_log", tuple(e.include("public", v.tables).split(",")))
        d = DebeziumServer(spec,
                           v.go, v.rd, tpl, s.dbz_image, n.network, podman=v.P, wait_s=s.dbz_start_wait,
                           folder=f"{v.rd}/src{db.i}", seq="ts_ns", ready="POLLING_TASKS",
                           secrets={"@ZB_SECRET@": f"{v.rd}/zb.secret"})
        v.producers.append(name)   # before its start: a start that fails leaves a container for cleanup
        try:
            d.start()
        except (RuntimeError, TimeoutError) as x:
            raise Stop(f"Debezium start for {db.database} failed: {x}") from None


# --- bronze checks ---------------------------------------------------------------------------------------------------
def have(v: Vm) -> dict:
    return {(d, o): int(c) for d, o, c in v.q(f"SELECT destination, operation, COUNT(*) FROM {v.LOGQ} GROUP BY 1, 2")}


def manifest(v: Vm, name: str, i: int) -> dict:
    with open(v.file(f"m{name}-{i}.json")) as f:
        return json.load(f)


def short(v: Vm, part: str) -> str:
    """The destinations and operations with fewer events than every source's manifest expects ("" when none)."""
    h, want = have(v), []
    for i in range(1, v.s.nsrc + 1):
        for t, ops in manifest(v, part, i)["expect"].items():
            want += [(f"{v.destp[i]}.{t}", op, k) for op, k in ops.items() if k > 0]
    if not want:
        return f"no expected events read from the manifests m{part}-*.json; "
    return "".join(f"{d} {o} {h.get((d, o), 0)} of {k}; " for d, o, k in want if h.get((d, o), 0) < k)


def expect(v: Vm, part: str) -> str:
    """"ok <seconds>" once every expected event is in the log, or the shortfalls after WAIT."""
    t0 = time.time()
    while True:
        r = short(v, part)
        if not r:
            return f"ok {int(time.time() - t0)}"
        if time.time() - t0 >= v.s.wait:
            return r
        time.sleep(5)


def probe(v: Vm, cond: str) -> bool:
    t0 = time.time()
    while time.time() - t0 < v.s.wait:
        try:
            if int(v.one(f"SELECT COUNT(*) FROM {v.LOGQ} WHERE {cond}") or 0) >= 1:
                return True
        except (RuntimeError, OSError):
            pass
        time.sleep(5)
    return False


def expected(v: Vm, part: str) -> str:
    return f"{json.dumps(manifest(v, part, 1)['expect'], separators=(',', ':')).replace(chr(34), '')[:400]} " \
           f"in each of {v.s.nsrc} source(s)"


def round_(v: Vm, n: int, part: str = "before") -> None:
    """model-sql.py's changes for round n on every source; manifests m<n><part>-<i>.json."""
    for db in v.dbs:
        v.use(db.i)
        sql = v.msql("round", str(n), "--part", part, "--state", v.file(f"state-{db.i}.tsv"),
                     "--manifest", v.file(f"m{n}{part}-{db.i}.json"))
        try:
            v.src(sql)
        except (RuntimeError, OSError) as x:
            v.claim(f"workload-{n}{'' if part == 'before' else '-' + part}", False,
                    f"the round's changes failed on CockroachDB, {db.database}: {str(x)[:200]}")
    v.use(1)


def probes(v: Vm, part: str) -> bool:
    ok = True
    for i in range(1, v.s.nsrc + 1):
        ok &= probe(v, f"({manifest(v, part, i)['probe']}) AND destination LIKE '{v.destp[i]}.%'")
    return ok


def changes_claim(v: Vm, n: int, r: str, part: str, what: str) -> None:
    if r.startswith("ok"):
        v.claim(f"changes-{n}", True, what.format(s=r[3:], e=expected(v, part)))
    else:
        v.claim(f"changes-{n}", False, f"fewer events than expected: {r}")


def round1(v: Vm) -> None:
    time.sleep(30)   # the change feed's start
    reads = v.one(f"SELECT COUNT(*) FROM {v.LOGQ} WHERE operation = 'read'")
    v.claim("no-snapshot-events", str(reads) == "0",
            f"no read events: the snapshot stays out of the log (feed starts at T={v.dbs[0].t_hlc})"
            if str(reads) == "0" else f"read events in the log: {reads}")
    round_(v, 1)
    changes_claim(v, 1, expect(v, "1before"), "1before",
                  "every table's changes arrive as create/update/delete events (within {s}s): {e}")
    nd = v.nodedup
    v.observe("delete-event", f"{nd} delete (key, after is null, ts_ns): " + " ".join(
        " ".join(map(str, r)) for r in v.q(
        f"SELECT TO_JSON(key), value:after IS NULL OR value:after::STRING = 'null', value:ts_ns::STRING FROM {v.LOGQ} "
        f"WHERE destination LIKE '%.{nd}' AND operation = 'delete' LIMIT 3")))
    v.observe("update-event", f"{nd} update (after, before is null with include.diff=false): " + " ".join(
        " ".join(map(str, r)) for r in v.q(f"SELECT TO_JSON(value:after), value:before IS NULL FROM {v.LOGQ} WHERE "
                                           f"destination LIKE '%.{nd}' AND operation = 'update' LIMIT 1"))[:300])
    v.observe("change-log", "rows by table and operation: " +
              " ".join(f"{d} {o}={k}" for (d, o), k in sorted(have(v).items()))[:400])


# --- phase 2: the snapshot in a Volume, the schema through a UC connection, the snapshot contract ---------------------
def fetch_schemas(v: Vm, evolve: bool = False) -> None:
    """Every source's canonical schema through the connection (schema-<i>.yaml and .tsv), then their union
    (schema.yaml, .tsv); evolve: the tables whose union changed into changed/<table>.yaml, their names changed.txt."""
    for db in v.dbs:
        v.use(db.i)
        rows = v.q(FETCH.format(conn=v.conn, db=db.database, schema=db.schema))
        if not rows:
            raise RuntimeError(f"no columns of {db.database} through {v.conn}")
        v.write(f"schema-{db.i}.tsv", tsv(rows))
        y = v.py("schema-tsv-to-canonical.py", v.file(f"schema-{db.i}.tsv"),
                 f"CockroachDB {v.version}, {db.database}'s information_schema through the UC connection "
                 f"{v.conn}").stdout
        v.write(f"schema-{db.i}.yaml", y)
    v.use(1)
    changed = v.file("changed")
    if os.path.isdir(changed):
        for f in os.listdir(changed):
            os.remove(os.path.join(changed, f))
    cur = []
    if evolve:
        v.write("schema-before.yaml", v.read("schema.yaml"))
        cur = ["--current", v.file("schema-before.yaml"), "--changed-dir", changed]
    p = v.py("schema-union.py", *[v.file(f"schema-{db.i}.yaml") for db in v.dbs], *cur, check=False)
    if p.returncode:
        raise RuntimeError(p.stderr.strip()[-300:])
    v.write("schema.yaml", p.stdout)
    v.write("changed.txt", p.stderr)
    v.write("schema.tsv", tsv_of(v.file("schema.yaml")))
    v.keyed = {x.split("\t")[0] for x in v.read("schema.tsv").splitlines() if x.split("\t")[4] == "1"}


def brief(v: Vm) -> str:
    cols = {}
    for x in v.read("schema.tsv").splitlines():
        t, _, c, ty, k = x.split("\t")
        cols.setdefault(t, []).append(f"{c} {ty}{' key' if k == '1' else ''}")
    if len(v.model_tables) <= 20:
        return "; ".join(f"{t} ({', '.join(c)})" for t, c in cols.items()) + "; "
    return f"{len(cols)} tables, {sum(map(len, cols.values()))} columns, {len(v.keyed)} with a primary key"


def snapshot_phase(v: Vm) -> None:
    s, n = v.s, v.n
    v.wh.sql(f"CREATE VOLUME {v.T}.{n.volume} COMMENT 'Snapshot as of T, one folder per source table, then one per "
             f"source'")
    v.link(f"volume {s.catalog}.{n.schema}.{n.volume}",
           f"{v.api.host}/explore/data/volumes/{s.catalog}/{n.schema}/{n.volume}")
    t0, local = time.time(), {}
    snap = v.file("snap")
    for root, _, files in os.walk(snap):
        for f in files:
            if f.endswith(".parquet"):
                rel = os.path.relpath(os.path.join(root, f), snap)
                with open(os.path.join(root, f), "rb") as fh:
                    v.upload(f"{v.vol}/{rel}", fh.read())
                k = "/".join(rel.split("/")[:2])
                local[k] = local.get(k, 0) + 1
    v.up_s = int(time.time() - t0)
    nlocal = sum(local.values())
    nofiles = [f"{t}/{v.destp[i]}" for i in range(1, s.nsrc + 1) for t, k in
               (x.split("\t") for x in v.read(f"counts-{i}.tsv").splitlines())
               if int(k) > 0 and f"{t}/{v.destp[i]}" not in local]
    nvol = int(v.one(f"SELECT COUNT(*) FROM read_files('{v.vol}', format => 'binaryFile', recursiveFileLookup => true, "
                     f"pathGlobFilter => '*.parquet')") or 0) if nlocal else 0
    v.claim("snapshot-in-volume", not nofiles and nvol == nlocal,
            f"the tables as of T (EXPORT INTO PARQUET ... AS OF SYSTEM TIME), {nlocal} parquet files in {v.vol} "
            f"(snapshot {v.snap_s}s, upload {v.up_s}s)" if not nofiles and nvol == nlocal else
            f"tables with rows but no parquet file: {' '.join(nofiles[:5]) or 'none'}; files here {nlocal}, "
            f"in the volume {nvol}")
    srcs = "".join(f'  - {{prefix: "{v.destp[db.i]}", t_ns: {db.t_ns}, database: "{db.database}", '
                   f'snapshot_table: "{s.catalog}.{n.snapshot_schema(db.i)}"}}\n' for db in v.dbs)
    v.upload(f"{v.vol}/_sources.yaml", (f"# the sources feeding this silver (zerobus_debezium.vm run {n.epoch}): "
                                        f"destination = <prefix>.<table>\nsource_key: "
                                        f"{'true' if s.nsrc > 1 else 'false'}\nsources:\n{srcs}").encode())
    # the schema: each source's information_schema through a POSTGRESQL connection (CockroachDB runs --insecure)
    v.conn = n.connection
    uc.create_connection(v.api, {"name": v.conn, "connection_type": "POSTGRESQL", "options": {
        "host": s.vm_ip, "port": str(s.src_port), "user": "root", "password": "unused-insecure-node",
        "trustServerCertificate": "true"}})
    v.link(f"connection {v.conn}", f"{v.api.host}/explore/connections/{v.conn}")
    try:
        fetch_schemas(v)
    except (RuntimeError, OSError) as x:
        v.claim("schema-from-connection", False, str(x)[:300])
        raise Stop("schema-from-connection", 1) from None
    v.claim("schema-from-connection", True, f"remote_query on a POSTGRESQL connection, each source, then "
                                            f"schema-union.py: {brief(v)}")
    # the snapshot contract: every source's files copied once into <schema>_snap<i>, typed by its schema
    t0, args = time.time(), []
    for db in v.dbs:
        sch = n.snapshot_schema(db.i)
        v.wh.sql(f"CREATE SCHEMA IF NOT EXISTS {destination.q(s.catalog, sch)} COMMENT 'Snapshot of source {db.i} "
                 f"(zerobus_debezium.vm run {n.epoch})'")
        v.snap_schemas.append(sch)
        args += ["--source", f"{v.destp[db.i]}={s.catalog}.{sch}={v.file(f'schema-{db.i}.yaml')}"]
    p = v.py("snapshot-intake.py", "--profile", s.profile, "--warehouse", v.wh.id, "--mode", "files", "--volume", v.vol,
             "--format", "parquet", "--csv", "{}", *args, "--out", v.file("_snapshot.tsv"), check=False)
    if p.returncode:
        v.claim("snapshot-contract", False, p.stderr.strip()[-300:])
        raise Stop("snapshot-contract", 1)
    v.upload(f"{v.vol}/_snapshot.tsv", open(v.file("_snapshot.tsv"), "rb").read())
    rows = [x.split("\t") for x in v.read("_snapshot.tsv").splitlines() if x.strip()]
    hows = {}
    for x in p.stdout.splitlines():
        h = json.loads(x).get("how")
        hows[h] = hows.get(h, 0) + 1
    v.claim("snapshot-contract", True, f"{len(rows)} Delta tables in {n.schema}_snap<i> ("
                                       f"{', '.join(f'{k} {h}' for h, k in hows.items())}), "
                                       f"{sum(int(r[3]) for r in rows)} rows, in {int(time.time() - t0)}s: silver "
                                       f"reads tables only")


# --- silver by merge-silver.py jobs, gold by SQL ---------------------------------------------------------------------
FILES = ("silver-from-schema.py", "canonical_sql.py", "fanout.py", "merge-silver.py")


def upload_code(v: Vm) -> None:
    """merge-silver.py and what it imports (canonical_sql.py, lfc_medallion, lfc_change_source) into the run's
    workspace folder; gold.sql made from the model's gold file."""
    for f in FILES:
        jobs.upload_file(v.api, f"{v.wsdir}/{f}", open(os.path.join(SCRIPTS, f), "rb").read())
    for pkg, skill in (("lfc_medallion", "lfc-medallion"), ("lfc_change_source", "lfc-change-source")):
        d = os.path.join(SKILLS, skill, "scripts", pkg)
        for f in sorted(os.listdir(d)):
            if f.endswith(".py"):
                jobs.upload_file(v.api, f"{v.wsdir}/{pkg}/{f}", open(os.path.join(d, f), "rb").read())
    v.link(f"job source folder {v.wsdir}", f"{v.api.host}/#workspace{v.wsdir}")
    gm = v.gold_file if v.s.nsrc == 1 else v.gold_file.replace(".sql", "-multi.sql")
    if v.gold_file and os.path.exists(gm):
        head = {k: val for k, val in re.findall(r"^-- (\w+): *(.*)$", open(gm).read(), re.M)}
        def body(f):
            return "\n".join(x for x in open(f).read().splitlines() if not x.startswith("--")).strip().rstrip(";")
        v.gold, v.gold_q = head["name"], body(v.gold_file)
        cb = f" CLUSTER BY ({head['cluster_by']})" if head.get("cluster_by") else ""
        v.gold_sql = (f"CREATE OR REFRESH MATERIALIZED VIEW {v.gold}{cb}\n  COMMENT "
                      f"'{head.get('comment', '').replace(chr(39), chr(39) * 2)}'\nAS {body(gm)}")
    else:
        v.observe("gold", f"no models/{v.s.model}-gold{'-multi' if v.s.nsrc > 1 else ''}.sql: no gold for this model")


def trace(v: Vm, step: str) -> None:
    """The volume keeps, beside the snapshot, the canonical schema silver was built from (statschema's model loads
    it), each source's, the evolved tables' and the job's files: _schema/..., _pipeline/<step>/."""
    from statschema.core.schema_io import load_canonical
    ok, what = True, ""
    try:
        t = load_canonical(v.file("schema.yaml"))
        what = f"{len(t)} tables, {sum(len(x.columns) for x in t)} columns, " \
               f"{sum(len(x.fk_constraints or []) for x in t)} foreign keys"
        for db in v.dbs:
            load_canonical(v.file(f"schema-{db.i}.yaml"))
        put = [("_schema/schema.yaml", "schema.yaml"), (f"_schema/history/{step}-schema.yaml", "schema.yaml")]
        if step == "1-at-T":
            put.append(("_schema/schema-at-T.yaml", "schema.yaml"))
        ch = v.file("changed")
        put += [(f"_schema/tables/{f}", os.path.join("changed", f)) for f in sorted(os.listdir(ch))] \
            if os.path.isdir(ch) else []
        put += [(f"_schema/sources/{v.destp[db.i]}/schema.yaml", f"schema-{db.i}.yaml") for db in v.dbs]
        for to, frm in put:
            v.upload(f"{v.vol}/{to}", open(v.file(frm), "rb").read())
        for f in FILES:
            v.upload(f"{v.vol}/_pipeline/{step}/{f}", open(os.path.join(SCRIPTS, f), "rb").read())
        nch = len(os.listdir(ch)) if os.path.isdir(ch) else 0
    except Exception as x:  # noqa: BLE001 -- the claim says what failed
        ok, what, nch = False, str(x)[:200], 0
    v.claim(f"trace-{step}", ok,
            f"in {v.vol}: the canonical schema ({what}, statschema's model), each source's, {nch} evolved table(s), "
            f"and the pipeline files ({' '.join(FILES)}) at step {step}" if ok else
            f"schema or pipeline files not written to the volume: {what}")


def make_merge_job(v: Vm) -> None:
    s, n = v.s, v.n
    params = ["--volume", v.vol, "--source", f"{v.T}.cdc_log", "--target", v.T, "--checkpoint", f"{v.vol}/_merge/p0",
              "--bronze", "zerobus", "--history-suffix", v.hs, "--on-drift", s.on_drift, "--once"]
    job = {"name": n.merge_job(), "environments": [{"environment_key": "default", "spec": {
        "environment_version": "4", "dependencies": ["pyyaml"]}}],
        "tasks": [{"task_key": "silver", "environment_key": "default", "spark_python_task": {
            "python_file": f"{v.wsdir}/merge-silver.py", "parameters": params}}]}
    jid, _ = jobs.upsert_job(v.api, job)
    v.merge_jobs.append(jid)
    v.merge_params.append(params)
    v.link(f"silver job {n.merge_job()} (merge-silver.py)", f"{v.api.host}/jobs/{jid}")


def make_fanout(v: Vm, target: str, checkpoint: str, tables: str) -> None:
    """fanout.py as a serverless job: one read of cdc_log into each table's own (only those given), run before each
    silver run."""
    params = ["--source", f"{v.T}.cdc_log", "--target", target, "--shards", "1", "--checkpoint", checkpoint, "--once"] \
        + (["--tables", tables] if tables else [])
    job = {"name": v.n.fanout_job,
           "environments": [{"environment_key": "default", "spec": {"environment_version": "4"}}],
           "tasks": [{"task_key": "fanout", "environment_key": "default", "spark_python_task": {
               "python_file": f"{v.wsdir}/fanout.py", "parameters": params}}]}
    v.fanout_job, _ = jobs.upsert_job(v.api, job)
    v.link(f"fan-out job {v.n.fanout_job} (tables {tables} to {target})", f"{v.api.host}/jobs/{v.fanout_job}")


def run_job(v: Vm, job_id: int, params: list | None = None) -> tuple[str, int]:
    rid = jobs.run_now(v.api, job_id, params)
    t0 = time.time()
    while time.time() - t0 < v.s.silver_wait:
        try:
            st = jobs.get_run(v.api, rid)["state"]
        except (TimeoutError, ConnectionError, OSError) as x:   # the workspace unreachable a while: the run goes on
            v.log(f"job run {rid}: status not read ({str(x)[:120]}); trying again")
            time.sleep(30)
            continue
        r = st.get("result_state") or st.get("life_cycle_state")
        if r in DONE:
            return r, rid
        time.sleep(15)
    return "TIMEDOUT", rid


def run_silver(v: Vm, refresh: list | None = None) -> tuple[str, str]:
    """Every merge job once (after the fan-out when there is one), then gold made or refreshed: (COMPLETED or what
    failed, the error)."""
    if v.fanout_job:
        st, rid = run_job(v, v.fanout_job)
        if st != "SUCCESS":
            return f"FANOUT_{st}", job_error(v, rid)
    t0 = time.time()
    for k, jid in enumerate(v.merge_jobs):
        extra = v.merge_extra + (["--refresh", ",".join(refresh)] if refresh else [])
        st, rid = run_job(v, jid, v.merge_params[k] + extra)
        if st != "SUCCESS":
            return st, job_error(v, rid)
    v.update_s = int(time.time() - t0)
    if v.gold:
        try:
            v.wh.sql(v.gold_sql, catalog=v.s.catalog, schema=v.n.schema)
        except (RuntimeError, OSError) as x:
            return "GOLD_FAILED", str(x)[:300]
    return "COMPLETED", ""


def job_error(v: Vm, rid: int) -> str:
    try:
        o = jobs.output(v.api, jobs.get_run(v.api, rid)["tasks"][0]["run_id"])
        return " ".join(((o.get("error") or "") + " " + (o.get("logs") or "")[-300:]).split())[:600]
    except Exception as x:  # noqa: BLE001 -- the error's own reading failed: say so
        return f"(no run output: {x})"


# --- the checks ------------------------------------------------------------------------------------------------------
def rows_src(v: Vm, t: str) -> list[str]:
    return sorted_lines("\n".join(v.src(v.msql("select", t, "--side", "source", schema=v.file(f"schema-{v.i}.yaml")))
                                  .splitlines()[1:]))


def rows_dbx(v: Vm, t: str, frm: str | None = None, where: str = "") -> list[str]:
    w = f"_source = '{v.destp[v.i]}'" + (f" AND {where}" if where else "")
    return sorted_lines(v.qtsv(v.msql("select", t, "--side", "databricks", "--prefix", v.T, "--from", frm or t,
                                      "--where", w, schema=v.file(f"schema-{v.i}.yaml"))))


def differ(a: list, b: list) -> str:
    sa, sb = set(a), set(b)
    return (", ".join(f"< {x}" for x in a if x not in sb) + ", " + ", ".join(f"> {x}" for x in b if x not in sa))\
        .replace("\t", ",")[:300]


def each(v: Vm, name: str, what: str, fn, *args) -> None:
    """The comparison on every source; one claim: PASS when every source's rows equal (a query that fails: FAIL)."""
    got = []
    for db in v.dbs:
        v.use(db.i)
        try:
            ok, r = fn(v, *args)
        except (RuntimeError, OSError) as x:
            ok, r = False, f"the check's query failed: {str(x)[:300]}"
        if not ok:
            v.use(1)
            v.claim(name, False, f"{db.database}: {r}")
            return
        got.append(f"{db.database} {r}")
    v.use(1)
    v.claim(name, True, f"{what}: {', '.join(got)}")


def cmp_rows(v: Vm, t: str, frm: str | None = None, where: str = "") -> tuple[bool, str]:
    a, b = rows_src(v, t), rows_dbx(v, t, frm, where)
    return (True, f"{len(a)} rows") if a == b else (False, differ(a, b))


def same(v: Vm, t: str, rnd) -> None:
    each(v, f"silver-{t}-{rnd}", f"silver {t} equals the source", cmp_rows, t)


def same_hist(v: Vm, t: str, rnd) -> None:
    if t in v.keyed:
        each(v, f"history-current-{t}-{rnd}", f"the current versions in {t}{v.hs} equal the source", cmp_rows, t,
             f"{t}{v.hs}", "__END_AT IS NULL")


def gold(v: Vm, rnd) -> None:
    if not v.gold:
        return
    a = []
    for db in v.dbs:
        v.use(db.i)
        lines = v.src(v.gold_q + ";", srcq=True).splitlines()[1:]
        a += [x if v.s.nsrc == 1 else f"{v.destp[db.i]}\t{x}" for x in lines]
    v.use(1)
    try:
        got = v.qtsv(f"SELECT * FROM {v.T}.{v.gold}")
    except (RuntimeError, OSError) as x:
        v.claim(f"gold-{rnd}", False, f"{v.gold} not read: {str(x)[:300]}")
        return
    a, b = sorted_lines("\n".join(a)), sorted_lines(got)
    v.claim(f"gold-{rnd}", a == b, f"{v.gold} equals the query on the source(s): {len(a)} rows" if a == b else
            f"source vs gold: {differ(a, b)}")


def refresh_observed(v: Vm, rnd) -> None:
    if v.gold:
        try:
            r = " ".join(map(str, v.q(REFRESH_SQL.format(gold=f"{v.T}.{v.gold}"))[0]))
        except (RuntimeError, OSError, IndexError) as x:
            r = str(x)[:200]
        v.observe(f"gold-refresh-{rnd}", f"update {rnd}: {r}")


def refresh_tables(v: Vm, tables) -> list:
    out = []
    for t in (x.lower() for x in tables):
        out += [t, f"{t}{v.hs}"] + ([f"{t}{v.hs}_nodedup"] if t == v.nodedup.lower() else [])
    return out


def feeds(v: Vm) -> None:
    """Each source's own history: its changefeed from T with each row's commit time (`updated`), for FEED_SECONDS."""
    for db in v.dbs:
        tables = ", ".join(f'{db.database}."{t}"' for t in v.tables)
        out = v.go(f"timeout {v.s.feed_seconds} {v.P} exec -i {v.n.source} cockroach sql --insecure --format=tsv "
                   f"2>/dev/null; true", f"EXPERIMENTAL CHANGEFEED FOR {tables} WITH updated, cursor = '{db.t_hlc}';\n")
        v.write(f"feed-{db.i}.tsv", out)


def cmp_hist(v: Vm, t: str, ht: str) -> tuple[bool, str]:
    sel = v.msql("select", t, "--side", "source", schema=v.file(f"schema-{v.i}.yaml"))
    v.write(f"snap-{v.i}-{t}.tsv", v.src(sel.replace(" ORDER BY ", f" AS OF SYSTEM TIME '{v.db.t_hlc}' ORDER BY ", 1)))
    v.write(f"hist-{v.i}-{ht}.tsv", v.qtsv(v.msql("select", t, "--side", "databricks", "--prefix", v.T, "--from", ht,
                                                  "--where", f"_source = '{v.destp[v.i]}'", "--order", "__START_AT",
                                                  schema=v.file(f"schema-{v.i}.yaml"))))
    p = v.py(os.path.basename(v.check), v.file(f"schema-{v.i}.tsv"), t, v.file(f"snap-{v.i}-{t}.tsv"),
             v.file(f"feed-{v.i}.tsv"), v.file(f"hist-{v.i}-{ht}.tsv"), check=False)
    return p.returncode == 0, (p.stdout + p.stderr).strip()


def history(v: Vm, t: str) -> None:
    if t in v.keyed:
        each(v, f"history-{t}{v.hs}", "every version equals the source's changefeed (expected, in silver, keys that "
                                       "differ)", cmp_hist, t, f"{t}{v.hs}")


def drift_rows(v: Vm, t: str, prefix: str) -> list[str]:
    try:
        return [r[0] for r in v.q(f"SELECT CONCAT(kind, ':', col) FROM {v.T}.schema_drift WHERE tbl = '{t}' AND "
                                  f"_source = '{prefix}' ORDER BY 1")]
    except (RuntimeError, OSError):
        return []


def evolve(v: Vm, n: int, tbl: str, i: int, kinds: list) -> None:
    """Schema evolution: silver flows on with the old schema and records the drift; every source's schema again and
    their union (the changed tables get _schema/tables/<table>.yaml); a full refresh of only those, then a plain run."""
    st, err = run_silver(v)
    v.claim(f"drift-flows-on-{n}", st == "COMPLETED", f"silver keeps flowing on the old schema after the source's "
                                                      f"change: update {st}" if st == "COMPLETED" else
            f"update with the old schema: {st} {err[:200]}")
    d = drift_rows(v, tbl, v.destp[i])
    miss = [k for k in kinds if k not in d]
    v.claim(f"drift-recorded-{n}", not miss, f"schema_drift has, for {tbl} from {v.destp[i]}: {' '.join(d)}"
            if not miss else f"missing from schema_drift for {tbl} from {v.destp[i]}: {' '.join(miss)} (has: "
                             f"{' '.join(d) or 'nothing'})")
    try:
        fetch_schemas(v, evolve=True)
    except (RuntimeError, OSError) as x:
        v.claim(f"evolve-{n}", False, f"the schemas didn't come through again: {str(x)[:300]}")
        return
    changed = v.read("changed.txt").split()
    now = ", ".join(f"{c} {ty}" for t, _, c, ty, _ in (x.split("\t") for x in v.read("schema.tsv").splitlines())
                    if t == tbl)
    v.claim(f"evolve-{n}", tbl in changed, f"schema-union.py over the {v.s.nsrc} source(s): only {' '.join(changed)} "
                                           f"changed, written to _schema/tables/; {tbl} now: {now}" if tbl in changed
            else f"the union didn't change {tbl} (changed: {' '.join(changed) or 'none'})")
    trace(v, f"{n - 2}-round-{n}")
    if changed:
        st, err = run_silver(v, refresh_tables(v, changed))
        if st != "COMPLETED":
            v.claim(f"silver-full-refresh-{n}", False, f"full refresh of {' '.join(changed)}: {st} {err[:300]}")
    st, err = run_silver(v)
    if st != "COMPLETED":
        v.claim(f"silver-update-{n}", False, f"plain update after the full refresh: {st}")


def silver_rounds(v: Vm) -> None:
    """Silver's first run, then rounds 2 to 5 with their checks (the shell's order)."""
    s = v.s
    t0 = time.time()
    st, err = run_silver(v)
    v.u1_s = int(time.time() - t0)
    if st != "COMPLETED":
        v.claim("silver-update-1", False, f"merge job: {st} {err[:300]}")
    for t in v.tables:
        same(v, t, 1)
    gold(v, 1)
    refresh_observed(v, 1)
    # round 2: two updates of one key, a delete and reinsert of one key, a reinsert of a key deleted in round 1
    round_(v, 2)
    changes_claim(v, 2, expect(v, "2before"), "2before", "round 2's changes in the log (within {s}s): {e}")
    st, _ = run_silver(v)
    if st != "COMPLETED":
        v.claim("silver-update-2", False, f"merge job: {st}")
    for t in v.tables:
        same(v, t, 2)
    gold(v, 2)
    refresh_observed(v, 2)
    # round 3, retries: changes, every producer killed (SIGKILL, no offset flush) and started again, one more change
    n0 = int(v.one(f"SELECT COUNT(*) FROM {v.LOGQ}") or 0)
    round_(v, 3)
    r = expect(v, "3before")
    if not r.startswith("ok"):
        v.claim("changes-3", False, f"fewer events than expected before the restart: {r}")
    prod = " ".join(v.producers)
    try:
        v.go(f"{v.P} kill {prod} >/dev/null && {v.P} start {prod} >/dev/null")
    except (RuntimeError, OSError) as x:
        v.claim("retry-restart", False, f"producer restart failed: {str(x)[:200]}")
    time.sleep(40)
    round_(v, 3, "after")
    n3 = sum(manifest(v, p, i)["events"] for i in range(1, s.nsrc + 1) for p in ("3before", "3after"))
    ok = probes(v, "3after")
    time.sleep(10)
    rb = v.q(f"SELECT COUNT(*) - {n0}, COUNT(*) - COUNT(DISTINCT idempotency_key), (SELECT COUNT(*) FROM "
             f"(SELECT 1 FROM "
             f"{v.LOGQ} GROUP BY destination, TO_JSON(key), TO_JSON(value:after), operation HAVING COUNT(*) > 1)) "
             f"FROM {v.LOGQ}")
    v.observe("retry-bronze", f"after the kill and restart, rows added since round 3 began ({n3} changes), rows "
                              f"sharing an idempotency key, change contents seen more than once: "
                              f"{' '.join(map(str, rb[0]))}")
    v.claim("retry-stream-resumes", ok, "a change after the restart reached bronze from every source" if ok else
            "no event for the change after the restart from some source")
    changes_claim(v, 3, expect(v, "3after"), "3after",
                  "round 3's changes, before and after the restart, in the log: {e}")
    st, _ = run_silver(v)
    if st != "COMPLETED":
        v.claim("silver-update-3", False, f"merge job: {st}")
    for t in v.tables:
        same(v, t, 3)
    gold(v, 3)
    feeds(v)
    for t in v.tables:
        history(v, t)
        same_hist(v, t, 3)
    if s.move:
        move(v)
    if s.rounds == "5":
        round4(v)
        round5(v)


def move(v: Vm) -> None:
    """A table moved out of the shared log while the others stay: the fan-out for it only, from the log's beginning,
    into cdc_log_<table>; merge-silver.py's --bronze-table reads it; a full refresh of that table rebuilds it."""
    mv = v.s.move_table or v.nodedup
    try:
        make_fanout(v, f"{v.T}.cdc_log_{{table}}", f"{v.vol}/_fanout_move", mv)
    except (RuntimeError, OSError) as x:
        v.claim(f"move-{mv}", False, f"fan-out job create failed: {str(x)[:200]}")
        return
    v.merge_extra += ["--bronze-table", f"{mv}=cdc_log_{mv}"]
    st, err = run_silver(v, refresh_tables(v, [mv]))
    a = v.one(f"SELECT COUNT(*) FROM {v.LOGQ} WHERE substring_index(destination, '.', -1) = '{mv}'")
    try:
        b = v.one(f"SELECT COUNT(*) FROM {v.T}.cdc_log_{mv}")
    except (RuntimeError, OSError) as x:
        b = str(x)[:100]
    v.claim(f"move-{mv}", st == "COMPLETED" and a == b,
            f"{mv} moved to its own bronze, cdc_log_{mv} (fan-out --tables {mv}, from the log's beginning: {b} of {a} "
            f"events), and silver rebuilt from it by a full refresh of that table only" if st == "COMPLETED" and a == b
            else f"update {st}; events in cdc_log {a}, in cdc_log_{mv} {b}; {err[:200]}")
    v.link(f"moved table's bronze cdc_log_{mv}", f"{v.api.host}/explore/data/{v.s.catalog}/{v.n.schema}/cdc_log_{mv}")
    st, _ = run_silver(v)
    if st != "COMPLETED":
        v.claim("silver-update-move", False, f"plain update after the move: {st}")
    for t in v.tables:
        same(v, t, "move")
    same_hist(v, mv, "move")
    gold(v, "move")


def alter(v: Vm, n: int, part: str, man: str | None = None) -> str:
    args = ["alter", str(n), "--part", part, "--state", v.file(f"state-{v.i}.tsv")]
    args += ["--manifest", v.file(man)] if man else []
    args += ["--gold", v.gold_file] if n == 5 and v.gold_file else []
    return v.msql(*args)


def round4(v: Vm) -> None:
    """Schema drift on one host: a column added on source 1 only, with a default, then a change that sets it."""
    v.use(1)
    try:
        v.src(alter(v, 4, "ddl", "a4.json"))
    except (RuntimeError, OSError) as x:
        v.observe("schema-add-ddl", f"the ALTER failed on CockroachDB: {str(x)[:200]}")
    with open(v.file("a4.json")) as f:
        a4 = json.load(f)
    t, c, d = a4["table"], a4["column"], a4["default"]
    pre = v.destp[1]
    time.sleep(15)
    try:
        v.src(alter(v, 4, "after"))
    except (RuntimeError, OSError) as x:
        v.claim("schema-new-column-bronze", False, f"the change after the ALTER failed: {str(x)[:300]}")
        return
    ok = probe(v, f"({a4['probe']}) AND destination LIKE '{pre}.%'")
    r = " ".join(map(str, v.q(f"SELECT COUNT(*), COUNT_IF(value:after:{c}::STRING = '{d}') FROM {v.LOGQ} WHERE "
                              f"destination = '{pre}.{t}' AND value:after:{c} IS NOT NULL")[0]))
    v.claim("schema-new-column-bronze", ok, f"the added column reaches bronze with no Databricks DDL ({pre}.{t} events "
                                            f"with {c}, with {c} = {d} from a backfill): {r}" if ok else
            f"no event with {c} = {a4['value']}: {r}")
    v.observe("schema-backfill-events", f"{t} events by operation since the ALTER: " + " ".join(
        f"{o}={k}" for o, k in v.q(f"SELECT operation, COUNT(*) FROM {v.LOGQ} WHERE destination = '{pre}.{t}' AND "
                                   f"value:after:{c} IS NOT NULL GROUP BY 1")))
    evolve(v, 4, t, 1, [f"new:{c}"])
    if v.s.nsrc > 1:
        v.observe(f"silver-{t}-4-other-source", f"{v.destp[2]}, without the column: {c} in silver is its default for "
                                                f"those rows: " + str(v.one(
                                                    f"SELECT CONCAT_WS(',', COLLECT_SET(CAST({c} AS STRING))) FROM "
                                                    f"{v.T}.{t} WHERE _source = '{v.destp[2]}'")))
    for x in v.tables:
        same(v, x, 4)
        same_hist(v, x, 4)
    gold(v, 4)


def round5(v: Vm) -> None:
    """Schema drift on another host: a dropped column and a retyped one on the last source, then a value only the new
    type holds."""
    i = v.s.nsrc
    v.use(i)
    try:
        v.src(alter(v, 5, "ddl", "a5.json"))
    except (RuntimeError, OSError) as x:
        v.observe("schema-change-ddl", f"the ALTERs failed on CockroachDB: {str(x)[:200]}")
    with open(v.file("a5.json")) as f:
        a5 = json.load(f)
    t, x5, p5 = a5["table"], a5.get("drop") or "", a5["probe"]
    c5 = (a5.get("retype") or {}).get("column") or ""
    time.sleep(15)
    try:
        v.src(alter(v, 5, "after"))
    except (RuntimeError, OSError) as x:
        v.claim("drift-recorded-5", False, f"the change after the ALTERs failed: {str(x)[:300]}")
        v.use(1)
        return
    if p5 is not True and p5 != "true":
        probe(v, f"({p5}) AND destination LIKE '{v.destp[i]}.%'")
    if x5:
        v.observe("schema-change-bronze", f"round 5 on {v.destp[i]}.{t}: dropped {x5}, retyped {c5} "
                                          f"{(a5.get('retype') or {}).get('to', '')}; its events by operation and "
                                          f"whether they have {x5}: " + " ".join(f"{o}={k}" for o, k in v.q(
                                              f"SELECT CONCAT(operation, ' {x5}=', value:after:{x5} IS NOT NULL), "
                                              f"COUNT(*) FROM {v.LOGQ} WHERE destination = '{v.destp[i]}.{t}' "
                                              f"GROUP BY 1")))
    # the drift silver should record: the new value doesn't fit the old type; a dropped column without a default
    with open(v.file("schema.yaml")) as f:
        cols = {c["name"]: c for tb in yaml.safe_load(f)["tables"] if tb["name"] == t for c in tb["columns"]}
    kinds = ([f"type:{c5}"] if c5 else []) + ([f"missing:{x5}"] if x5 and cols.get(x5, {}).get("default") in
                                              (None, "") else [])
    evolve(v, 5, t, i, kinds)
    v.use(1)
    for x in v.tables:
        same(v, x, 5)
        same_hist(v, x, 5)
    gold(v, 5)


# --- the run ---------------------------------------------------------------------------------------------------------
def free_port(v: Vm) -> None:
    """The published port: src_port, or the next free one up to 30063 (the shared firewall group's range)."""
    p = v.s.src_port
    while p <= 30063 and v.go(f"ss -ltnH 'sport = :{p}' | grep -c . || true").strip() not in ("", "0"):
        p += 1
    if p > 30063:
        raise Stop(f"no free port from {v.s.src_port} to 30063 on the VM")
    if p != v.s.src_port:
        v.log(f"port {v.s.src_port} is in use (a kept run?): using {p}")
        import dataclasses
        v.s = dataclasses.replace(v.s, src_port=p)
        v.r.s = v.s


def cleanup(v: Vm) -> None:
    if v.s.keep:
        v.log(f"--keep: left {v.s.catalog}.{v.n.schema}, the principal, the VM containers and {v.rd}, to inspect:")
        for x in v.links:
            v.log(x)
        return
    n, P = v.n, v.P
    left = "?"
    try:
        v.go(f"{P} rm -f --ignore {' '.join(v.producers)} {n.source} >/dev/null 2>&1; "
             f"{P} network rm {n.network} >/dev/null 2>&1; rm -rf -- {shlex.quote(v.rd)}; true")
        left = v.go(f"{P} ps -a --format '{{{{.Names}}}}' | grep -c -E '^({'|'.join([n.source, *v.producers])})$' "
                    f"|| true").strip()
    except (RuntimeError, OSError) as x:
        v.log(f"cleanup on the VM: {x}")
    for what, fn in (("principal", lambda: v.sp_id and destination.delete_principal(v.api, v.sp_id)),
                     ("jobs", lambda: [jobs.delete_job(v.api, j) for j in [*v.merge_jobs, v.fanout_job] if j]),
                     ("connection", lambda: v.conn and uc.delete_connection(v.api, v.conn)),
                     ("folder", lambda: jobs.delete_folder(v.api, v.wsdir)),
                     ("schemas", lambda: [uc.delete_schema(v.api, f"{v.s.catalog}.{x}") for x in
                                          [n.schema, *v.snap_schemas]])):
        try:
            fn()
        except Exception as x:  # noqa: BLE001 -- the rest are still removed
            v.log(f"cleanup {what}: {str(x)[:200]}")
    v.log(f"cleanup: containers left {left}; principal deleted; jobs, connection, folder and schema(s) dropped")


def report(v: Vm) -> str:
    s = v.s
    lines = [f"# zerobus_debezium.vm run {v.n.epoch} (CockroachDB)", "",
             f"- Date (UTC): {time.strftime('%Y-%m-%d', time.gmtime())}",
             f"- Source: CockroachDB {v.version}, image {s.src_image}",
             f"- Sources: {s.nsrc} database(s) on the one host, merged by silver; bronze shared; schema drift: "
             f"{s.on_drift}",
             f"- Model: {s.model} at SF {s.sf}, filled by lfc-source-datagen's fill.py; gold: {v.gold or 'none'}",
             f"- Debezium: {s.dbz_image}, CockroachDB connector, sinkless changefeed; silver: merge-silver.py job",
             "", f"Created in Databricks ({'kept, --keep' if s.keep else 'removed at the end of the run'}):",
             *v.links, "", "| Claim | Result | Observation |", "|---|---|---|", *v.results]
    return "\n".join(lines) + "\n"


def run(v: Vm) -> None:
    v.go(f"{v.P} info >/dev/null 2>&1 || command -v podman >/dev/null")
    free_port(v)
    make_source(v)
    export_snapshot(v)
    client = make_destination(v)
    start_producers(v, client)
    round1(v)
    snapshot_phase(v)
    upload_code(v)
    trace(v, "1-at-T")
    make_merge_job(v)
    silver_rounds(v)


def main(argv: list[str] | None = None) -> int:
    s = settings.parse(list(sys.argv[1:] if argv is None else argv))
    why = refuse(s)
    if why:
        print(why, file=sys.stderr)
        return 2
    if not s.profile:
        print("vm: --profile (the workspace's Databricks CLI profile)", file=sys.stderr)
        return 2
    api = Rest.connect(s.profile)
    me = api.me()["userName"]
    import dataclasses
    s = dataclasses.replace(s, prefix=s.prefix or names.prefix_of(me))
    wh = Warehouse(s.warehouse, api) if s.warehouse else Warehouse.pick(api)
    n = names.of(s.prefix, s.engine, s.model, int(time.time()))
    work = tempfile.mkdtemp(prefix="dbz-vm-")
    os.chmod(work, 0o700)
    v = Vm(s, n, source.vm_run(s), api, wh, work, me)
    v.check = os.path.join(SCRIPTS, "scd2-history-check.py")
    v.log(f"run {n.epoch}: schema {s.catalog}.{n.schema}, VM containers {n.source} and {n.producer(1)}; "
          f"{s.nsrc} source database(s), bronze shared, silver merge, drift {s.on_drift}")
    rc = 0
    try:
        run(v)
    except Stop as x:
        print(f"stopped: {x}", file=sys.stderr)
        rc = x.rc
    except KeyboardInterrupt:
        rc = 130
    except Exception as x:  # noqa: BLE001 -- an unexpected end: said, the report and cleanup still run
        import traceback
        traceback.print_exc()
        v.claim("run", False, f"stopped by {type(x).__name__}: {str(x)[:300]}")
        rc = 1
    finally:
        out = report(v)
        print(out)
        if s.out:
            with open(s.out, "w") as f:
                f.write(out)
        cleanup(v)
        import shutil
        shutil.rmtree(work, ignore_errors=True)
    return rc or (1 if v.failed else 0)


if __name__ == "__main__":
    sys.exit(main())
