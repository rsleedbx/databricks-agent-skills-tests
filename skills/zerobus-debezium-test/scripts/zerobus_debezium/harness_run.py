"""harness_run: the helpers every step of a run shares: its settings and names (Vm), the rows each source holds,
the silver schema a source writes to, the tables whose history silver keeps, and the sources a run reads (sources_of).
"""

from __future__ import annotations

import decimal
import json
import os
import re
import subprocess
import sys
import time

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..")
SKILLS = os.path.join(SCRIPTS, "..", "..")
for dep in ("lfc-rest", "lfc-change-source", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))   # a checkout: the sibling skills' packages

from lfc_change_source import tracing  # noqa: E402
from lfc_change_source.cdc_log import SEQUENCES, TEXT  # noqa: E402
from lfc_log_silver.silver import SUFFIX as HIST_SUFFIX  # noqa: E402
from lfc_rest import uc  # noqa: E402
from zerobus_debezium import destination, engines, layout, modes, names, settings, source  # noqa: E402
from zerobus_debezium.model_sql import SQLD  # noqa: E402

# how a table's name is quoted in the source's SQL (Informix: "x" is a string without DELIMIDENT; Oracle:
# ddl.py's names unquoted, kept in upper case)
QUOTE = {"informix": "", "mysql": "`", "oracle": "", "db2": ""}


class Stop(Exception):
    """The run's end before its last step: exit rc (2: a prerequisite or a setup step; 1: a claim that ends it)."""

    def __init__(self, msg: str, rc: int = 2):
        super().__init__(msg)
        self.rc = rc


def counts(v, db=None) -> list[tuple[str, int]]:
    """Each model table's rows on source db (the current one when not given)."""
    qt, named = QUOTE.get(v.s.engine, '"'), {x.upper(): x for x in v.tables}   # as the source names it
    sql = "".join(f"SELECT '{named.get(t['name'].upper(), t['name'])}' AS tbl, COUNT(*) AS n FROM {qt}{t['name']}{qt};\n"
                  for t in v.model_tables)
    out = []
    for x in v.src_on(db or v.db, sql, srcq=True).splitlines():
        p = x.split("\t")
        if len(p) == 2 and p[1].isdigit() and p[0] != "tbl":
            out.append((p[0], int(p[1])))
    return out


def hist_tables(v) -> set:
    """The tables whose history silver keeps: every keyed one, or those the plan gives scd2 (vm_app.use_plan)."""
    h = getattr(v, "hist", None)
    return v.keyed if h is None else h


def silver_of(v, i: int, t: str | None = None) -> str:
    """Source i's silver schema, quoted; with PIPES=K and SPLIT=1, table t's shard's (layout); SILVER_BY=group: the
    run's own schema, every source's (a table group's one silver table)."""
    if v.s.silver_by == "group":
        return destination.q(v.s.catalog, v.n.schema)   # both quoted, as silver splits it (v.T quotes the catalog)
    k = layout.silver_shards(v.s)
    return destination.q(v.s.catalog, v.n.silver_schema(i, None if k == 1 else layout.shard_of(t, k)))


MODELS = os.path.join(SCRIPTS, "..", "models")
SCHEMAS = os.path.join(SKILLS, "lfc-source-statschema", "schemas")

LABEL = {"cockroachdb": "CockroachDB", "postgres": "PostgreSQL", "informix": "Informix", "mysql": "MySQL",
         "sqlserver": "SQL Server", "oracle": "Oracle", "db2": "Db2",
         "yugabytedb": "YugabyteDB"}
SCHEMA_MODEL = ("informix", "db2")   # no UC connection type reads it: its schema is the model, in its names
UPPER = ("oracle", "db2")   # the engines that keep a model's unquoted names in upper case (Informix: lower)
# Debezium Server's login per engine (CockroachDB's is set in start_producers): user, port; the password from src.pw;
# the UC connection's user too (MySQL's root)
LOGIN = {"postgres": ("postgres", 5432), "informix": ("informix", 9088), "sqlserver": ("sa", 1433),
         "oracle": ("c##dbzuser", 1521),   # Oracle's: LogMiner's common user, which reads every source
         "db2": ("db2inst1", 50000), "yugabytedb": ("yugabyte", 5433)}
# the engines whose snapshot is export.py's CSV files only (no UC connection reads them: no remote_query)
EXPORT_CSV = ("informix", "db2")
# --snap files by export.py's CSV once Debezium streams, before round 1 (Informix's T 0: every change replays over it)
EXPORT_PY = EXPORT_CSV + ("mysql", "sqlserver", "oracle")
CSV_FILES = EXPORT_PY + ("postgres", "yugabytedb")   # --snap files as CSV (COPY, before the producers), not Parquet
KAFKA_ENGINES = ("cockroachdb", "yugabytedb")   # SINK=kafka (Kafka Connect, kafka_connect), so far
# --placement (ROUNDS=5): engines whose source takes several Debezium Servers each from T (a changefeed each, a binlog
# client each with its own server id); PostgreSQL and YugabyteDB would need a slot each; SQL Server, Oracle, Db2 and
# Informix run 3 rounds (no schema change round), which a placement doesn't take yet
COMPOSITE_ENGINES = ("cockroachdb", "mysql")
CSV = r'{"nullValue": "\\N", "escape": "\"", "multiLine": "true"}'   # export.py's CSV, as snapshot-intake reads it
PDB = "FREEPDB1"   # Oracle's: every source's user (schema) is there; the UC connection's service_name
TYPES = {"integer": "INT", "long": "BIGINT", "float": "FLOAT", "double": "DOUBLE", "boolean": "BOOLEAN", "date": "DATE",
         "timestamp": "TIMESTAMP_NTZ", "timestamptz": "TIMESTAMP", "binary": "BINARY", "char": "STRING",
         "time": "STRING", "timetz": "STRING"}   # a time: HH:mm:ss.SSSSSS text (the SQL warehouse has no TIME type)
TIMES = ("time", "timetz")   # decoded from Debezium's microseconds of the day (debezium.decode), kept as text
REFRESH_SQL = """SELECT CONCAT(details:planning_information:incrementalization_status::STRING, ' ', CONCAT_WS(',',
    TRANSFORM(FILTER(FROM_JSON(details:planning_information:technique_information::STRING,
    'ARRAY<STRUCT<maintenance_type STRING, is_chosen BOOLEAN>>'), x -> x.is_chosen), x -> x.maintenance_type)))
  FROM event_log(TABLE({gold})) WHERE event_type = 'planning_information' ORDER BY timestamp DESC LIMIT 1"""


def tsv(rows) -> str:
    """Rows as tab-separated text, NULL as empty (the checks' schema.tsv and the like)."""
    return "".join("\t".join("" if v is None else str(v) for v in r) + "\n" for r in rows)


def sorted_lines(text: str) -> list[str]:
    return sorted((x for x in text.splitlines() if x.strip()), key=lambda x: x.encode())   # LC_ALL=C sort


NUMBER = re.compile(r"-?(\d+\.?\d*|\.\d+)")


def by_value(text: str) -> str:
    """Each tab-separated field that is a number written as its value (Decimal, normalized), the rest as it is: a
    client prints a number its own way (SQL Server's sqlcmd and Oracle's SQL*Plus 0.05 as .05, SQL*Plus 0.00 as 0),
    Databricks at the column's scale."""
    def one(f: str) -> str:
        return format(decimal.Decimal(f).normalize(), "f") if NUMBER.fullmatch(f) else f
    return "\n".join("\t".join(one(f) for f in x.split("\t")) for x in text.splitlines())


def tsv_of(schema_yaml: str) -> str:
    """table, ordinal, column, Databricks type, 1 for a key: the checks' schema.tsv from a canonical schema.yaml."""
    with open(schema_yaml) as f:
        tables = yaml.safe_load(f)["tables"]
    return "".join(f"{t['name']}\t{k}\t{c['name']}\t{db_type(c)}\t{1 if c.get('primary_key') else 0}\n"
                   for t in tables for k, c in enumerate(t["columns"], 1))


def db_type(c: dict) -> str:
    """A canonical column's Databricks type (as silver and the checks type it): a char as STRING (its padded text, as
    Debezium sends it; a bare CHAR is refused, DATATYPE_MISSING_SIZE, and the checks RTRIM a char either way)."""
    ty = c.get("type")
    return TYPES.get(ty) or (f"DECIMAL({c.get('precision') or 38},{c.get('scale') or 0})" if ty == "decimal"
                             else "STRING")


def ordering(engine: str, sink: str = "zerobus") -> tuple:
    """(its engines.Engine, its events' order as SQL on the log: CockroachDB's ts_ns, PostgreSQL's source.lsn, how
    far back a moved table's copy looks: CockroachDB's replays come under new ts_ns, a replayed LSN is its own).
    SINK=kafka's YugabyteDB: Yugabyte's connector, ordered by the slot's LSN."""
    e = engines.of(engine, sink)
    return e, SEQUENCES[e.seq], REPLAY_NS if e.seq == "ts_ns" else 0


def bounded(model_yaml: str, out: str) -> str:
    """Oracle's copy of the model (out): each string without a length VARCHAR2(4000), not ddl.py's CLOB. LogMiner sends
    no CLOB value (lob.enabled off), and with it on an update that leaves a CLOB as it was sends a placeholder
    (__debezium_unavailable_value) for it, so silver would lose the value. The workaround a customer schema needs too."""
    with open(model_yaml) as f:
        m = yaml.safe_load(f)
    for t in m["tables"]:
        for c in t["columns"]:
            if str(c.get("type", "string")).lower() in ("string", "varchar", "text") and not c.get("length"):
                c["length"] = 4000
    with open(out, "w") as f:
        yaml.safe_dump(m, f, sort_keys=False)
    return out


class Vm:
    """One run: its settings and names, the VM (go), the workspace (api, wh), a work folder, and its claims."""

    def __init__(self, s: settings.Settings, n: names.Names, go, api, wh, work: str, me: str, log=print):
        self.s, self.n, self.api, self.wh, self.w, self.me, self.log = s, n, api, wh, work, me, log

        def traced_go(cmd: str, input: str | None = None) -> str:   # each VM command a span: its time on the VM
            with tracing.span("vm", "TOOL", cmd=cmd[:2000]):
                return go(cmd, input)
        self.go = traced_go
        self.r = source.Run(self.go, s, n, log=lambda m: None)
        self.t0, self.results, self.links, self.failed = time.time(), [], [], False
        self.dashboards: dict = {}   # --dashboard: {silver schema: its URL}, trashed at cleanup
        self.P, self.rd = s.podman, n.host_dir
        self.T = f"{destination.q(s.catalog)}.{n.schema}"   # the run's schema, quoted
        self.log_table = f"{self.T}.cdc_log"
        self.e, self.seqx, self.replay = ordering(s.engine, s.sink)
        self.LOGQ = f"(SELECT *, {self.seqx} AS _seq, value:ts_ns::BIGINT AS _event_ns FROM {self.log_table})"
        self.vol = f"/Volumes/{s.catalog}/{n.schema}/{n.volume}"
        self.model_yaml = (modes.mix_model(s.mix, work) if s.mix else modes.app_placeholder(work) if s.app else
                           self._model())   # --app: the app makes it (vm_app.make_source)
        if s.engine in modes.NO_BOOLEAN:
            self.model_yaml, nb = modes.no_boolean(self.model_yaml, os.path.join(work, "model-nobool.yaml"))
            if nb:
                log(f"model {s.model}: {nb} boolean column(s) as SMALLINT 0/1 ({s.engine}: Debezium can't capture "
                    f"BOOLEAN)")
        if s.engine == "oracle":
            self.model_yaml = bounded(self.model_yaml, os.path.join(work, "model.yaml"))
        gf = os.path.join(MODELS, f"{s.model}-gold.sql")
        self.gold_file = gf if os.path.exists(gf) else ""
        with open(self.model_yaml) as f:
            self.model_tables = yaml.safe_load(f)["tables"]
        self.nodedup = next((t["name"] for t in self.model_tables
                             if any(c.get("primary_key") for c in t["columns"])), "")
        self.dbs, self.tables, self.version, self.i = [], [], "", 1
        self.hs = HIST_SUFFIX   # silver's SCD type 2 tables and the run's views over them (every route: --synth too)
        self.destp = {i: f"{names.SHORT[s.engine]}{1 if s.one_database else i}."
                         f"{source.db_names(s, n, i)[0] + '.' if s.engine == 'sqlserver' else ''}"
                         f"{source.db_names(s, n, i)[1]}"
                      for i in range(1, s.nsrc + 1)}   # Debezium's topic: <prefix>.<schema> (SQL Server's .<db>.<schema>;
        # one_database: the one server's prefix, every source's schema)
        self.sp_id = self.conn = self.view_cols = None
        self.plan_now, self.decided = None, False   # decide: the routing round in force; control tables made
        self.precision = {}   # {source: {(table, column): digits of fraction}} where the schema says (MySQL's DATETIME)
        self.exported = False   # an EXPORT to the store was sent: cleanup removes its files (store_files)
        self.producers, self.snap_schemas, self.gold, self.gold_q, self.qbc = [], [], "", "", []
        self.kafka = None   # SINK=kafka: the Kafka Connect worker (start_kafka)
        self.src_base: dict = {}   # {(table, destination prefix): (rendering, (rows, digest))}: each source table's
        # digest now, kept up to date by the rounds (source_digests, round_)
        self.src_kept = False   # a round moved a baseline by its changed rows: source_check reads them all at the end
        self.src_wrong: dict = {}   # {pair: what}: kept digests a check found wrong reading the source again (recheck)
        self.src_used: set = set()   # the pairs the last source_digests took from the baseline
        self.apps, self.app_ports = [], {}   # --app: each source's web container, its port (vm_app.installer)
        self.plan, self.hist, self.appended = None, None, set()   # --plan: it, its history tables, its append ones
        self.moved, self.extra, self.last_to = {}, {}, {}   # {table: its own log}; per source
        self.pipes, self.pipe_lists = {}, {}   # SILVER=pipeline: {(source, shard): its id, its lists}
        from concurrent.futures import ThreadPoolExecutor
        self.bg, self.bg2, self.pending = ThreadPoolExecutor(1), ThreadPoolExecutor(1), None   # gold; the feeds

    # --- the record ----------------------------------------------------------------------------------------------
    def _stamp(self) -> str:
        return f"[+{int(time.time() - self.t0)}s]"

    def claim(self, name: str, ok: bool, text: str) -> bool:
        r = "PASS" if ok else "FAIL"
        self.results.append(f"| `{name}` | {r} | {text} |")
        self.failed |= not ok
        self.log(f"{r} {name}: {text} {self._stamp()}")
        tracing.note(**{f"claim.{name}": r})   # on the step's span: where in the trace each claim was made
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
        return self.src_on(self.db, text, srcq)

    def src_on(self, db, text: str, srcq: bool = False) -> str:
        """src() on source db, not the current one: what a step running its sources at once (on_sources) calls."""
        return self.r.sql(text, db.database, db.schema, "srcq" if srcq else "src")

    def py(self, script: str, *args: str, input: str | None = None, check: bool = True) -> subprocess.CompletedProcess:
        p = subprocess.run([sys.executable, "-I", os.path.join(SCRIPTS, script), *args], input=input, text=True,
                           capture_output=True)
        if check and p.returncode:
            raise RuntimeError(f"{script}: {(p.stderr or p.stdout).strip()[-400:]}")
        return p

    def msql(self, *args: str, schema: str | None = None, db=None) -> str:
        """model-sql.py on the model (the rounds' changes) or a source's schema (schema: its file), for source db (the
        current one when not given)."""
        db = db or self.db
        pre = () if "--prefix" in args else ("--prefix", db.schema if self.s.engine in ("sqlserver", "db2")
                                             else db.database)   # SQL Server's client is in the database; Db2's
        # sources are schemas of LFCDB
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
SOURCE_AT_ONCE = 8   # a step's calls on its sources at once, on an engine that takes them (source.FILL_TOGETHER)


def on_sources(v: Vm, fn, at_once: int | None = None) -> list:
    """fn(db) for every source, at_once at a time (not given: calls on the sources themselves, SOURCE_AT_ONCE on an
    engine that takes them together, else one), each call in the trace under the step; the results in v.dbs' order,
    every call ended before the first failure is raised. fn names its source (src_on, msql(db=)), never v.use: the
    current source is the run's one."""
    if at_once is None:
        at_once = SOURCE_AT_ONCE if v.s.engine in source.FILL_TOGETHER else 1
    k = min(at_once, len(v.dbs))
    if k <= 1:
        return [fn(db) for db in v.dbs]
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(k) as ex:
        futs = [ex.submit(tracing.child(fn), db) for db in v.dbs]
    return [f.result() for f in futs]


STORE = "lfc_snap"   # the source's external connection to --snap object_store's bucket


def object_store(v: Vm) -> str:
    """--snap object_store: the run's folder as CockroachDB writes it (external://<STORE>/<run schema>), else ""."""
    return f"external://{STORE}/{v.n.schema}" if v.s.snap == "object_store" else ""


def has_volume(v: Vm) -> bool:
    """The run's snapshot volume is there (UC); any error but a missing volume is raised."""
    return uc.volume_exists(v.api, f"{v.s.catalog}.{v.n.schema}.{v.n.volume}")


def snap_location(v: Vm) -> str:
    """The same folder as Databricks reads it (<snap-location>/<run schema>)."""
    return f"{v.s.snap_location.rstrip('/')}/{v.n.schema}"


# --- bronze checks ---------------------------------------------------------------------------------------------------
def have(v: Vm) -> dict:
    return {(d, o): int(c) for d, o, c in v.q(f"SELECT destination, operation, COUNT(*) FROM {v.LOGQ} GROUP BY 1, 2")}


def manifest(v: Vm, name: str, i: int) -> dict:
    with open(v.file(f"m{name}-{i}.json")) as f:
        return json.load(f)


def expected(v: Vm, part: str) -> str:
    return f"{json.dumps(manifest(v, part, 1)['expect'], separators=(',', ':')).replace(chr(34), '')[:400]} " \
           f"in each of {v.s.nsrc} source(s)"


# --- silver by lfc_log_silver on the warehouse, gold by SQL ---------------------------------------------------------
# the replay window: a producer's restart re-sends events within minutes, under new ts_ns
REPLAY_NS = 10 * 60 * 10**9
CODE = [os.path.join(SKILLS, "lfc-log-silver", "scripts", "lfc_log_silver", f) for f in
        ("flowthrough.py", "silver.py", "silver_round.py", "history.py", "combine.py", "log_slice.py")] + \
       [os.path.join(SKILLS, "lfc-change-source", "scripts", "lfc_change_source", "cdc_log.py")]


def schema_tables(v: Vm) -> list:
    with open(v.file("schema.yaml")) as f:
        return yaml.safe_load(f)["tables"]


def key_of(v: Vm, i: int, k: int) -> tuple:
    """A silver pipeline's key: (source, shard; None without SPLIT)."""
    return i, None if len(silver_parts(v)) == 1 else k


def silver_parts(v: Vm) -> dict:
    """{shard: its tables} of silver (one shard but with PIPES=K and SPLIT=1), by the schema's names."""
    return layout.split([t["name"] for t in schema_tables(v)], layout.silver_shards(v.s))


def silver_schemas(v: Vm) -> list:
    """Every silver schema the run makes (unquoted): a source's, or each of its shards' (--cleanup: every shard
    PIPES allows, as the tables aren't known). SILVER_BY=group: none, silver is in the run's own schema."""
    if v.s.silver_by == "group":
        return []
    k = layout.silver_shards(v.s)
    if k == 1:
        return [v.n.silver_schema(i) for i in range(1, v.s.nsrc + 1)]
    try:
        parts = list(silver_parts(v)) if v.tables else range(k)
    except OSError:   # stopped before the schema came: every shard (cleanup drops what isn't there quietly)
        parts = range(k)
    return [v.n.silver_schema(i, p) for i in range(1, v.s.nsrc + 1) for p in parts]


def shards(v: Vm, fn, together: bool = True) -> list:
    """fn(shard, its tables) for each silver shard, the shards at once (each a FlowThrough step of its own schema;
    together=False: one after another): their results in shard order; the first error raised once all have ended."""
    parts = silver_parts(v)
    if len(parts) == 1 or not together:
        return [fn(k, ts) for k, ts in parts.items()]
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(len(parts)) as ex:
        futs = [ex.submit(tracing.child(fn), k, ts) for k, ts in parts.items()]
    return [f.result() for f in futs]


def source_label(v: Vm, i: int) -> str:
    """Source i's name in the control tables: its database's (one_database: its schema's), no dot in it (the plan keys
    a table <source>.<table>)."""
    return v.n.database(i)


def piped(v: Vm, t: str) -> bool:
    """t kept by AUTO CDC in a pipeline: every table with SILVER=pipeline, its group's choice with a placement."""
    if v.s.silver == "composite":
        return layout.placed(v.s.placement, v.tables).get(t, {}).get("silver") == "pipeline"
    return v.s.silver == "pipeline"


def own_logs(v: Vm) -> None:
    """A placement's own bronze: each such table's events in cdc_log_<table>, from the log's beginning, made at its
    first round (one statement), which its change source reads from then on (feed_moved copies the next ones)."""
    if v.s.silver != "composite":
        return
    for t, r in layout.placed(v.s.placement, v.tables).items():
        if r["bronze"] == "own" and t not in v.moved:
            v.moved[t] = own_log(v, t)


def own_log(v: Vm, t: str) -> str:
    """cdc_log_<t>: the log's events of t so far (a move's, or a placement's own bronze); its name."""
    fq = f"{v.T}.cdc_log_{t}"
    v.wh.sql(f"CREATE TABLE {fq} AS SELECT * FROM {v.log_table} WHERE substring_index(destination, '.', -1) = '{t}'")
    return fq


def log_producer(v: Vm) -> str:
    """The change log's producer column when several producers land a table's events (--synth-producers): the
    watermark is the smallest of each one's newest (cdc_log.complete_sql); "" for one."""
    return "partition" if v.s.synth and v.s.synth_producers > 1 else ""


def lit(v: Vm, value) -> str:
    """A position as SQL to compare with seqx: quoted where its kind compares as text (Oracle's scn_rs)."""
    return f"'{value}'" if v.e.seq in TEXT else str(value)


def sources_of(v):
    """The run's sources: v.sources, which vm.main sets (--synth: synthetic)."""
    return v.sources


def exports_later(v: Vm) -> bool:
    """The snapshot comes once Debezium streams (export.py's), not before the producers."""
    return v.s.engine in EXPORT_PY and v.s.snap == "files"
