"""lfc_source_datagen.tpch_sources: TPC-H as several business sources in one Postgres database, one schema per source,
each at its own scale, ready for Lakeflow Connect CDC: n lines of business (or acquired companies) with the same tables
and repeating keys, for an n:1 test (lfc-medallion). The Python form of tpc/tpch-sources.sh.

In a notebook or job, every statement goes through a Unity Catalog connection of type JDBC (lfc_source_contract.jdbc),
so no password or database driver is in the code; on the laptop, through a direct connection:

    from lfc_source_contract.jdbc import JdbcSql
    from lfc_source_datagen.tpch_sources import tpch_sources, slot
    db = JdbcSql(spark, "my_pg_jdbc")                  # the writer's connection (lfc_source_contract.lakebase.setup)
    rows = tpch_sources(db, {"express": (0.05, "1,0,1,1,5,0,0,1,2"), "grocery": 0.1}, login="lfc_cdc")
    slot(db, "orders_slot")                             # after the gateway and ingestion pipeline exist
    # laptop: db = Pg(host=..., password=...).sql("orders_db"), or lakebase("my-project", profile=...).sql("orders_db")

Per source: spec TPC-H at the source's scale (tpc_schema, then statschema's ddl_to_schema and ddl), filled by the
skill's Python planner (python/planner.py and its Postgres engine), checked against the spec (tpc/tpch-verify.sql),
renamed to the source, the spec's words in its text columns (tpc/tpch-labels.sql), optional lead times a model can
learn (tpc/tpch-lead-times.sql: commit,handle_min,handle_span,slow_nation,slow_every,air,truck,sea,jitter), and SELECT
for the connection's login. Then one publication FOR TABLE every source's tables (a FOR TABLES IN SCHEMA one needs a
superuser; FOR TABLE only the tables' owner): created, or the missing tables added; one that already has them all, by
schema or by table, is kept. Every write is safe to run again, as a JDBC connection runs it again on a task retry:
the DDL and the rename in guarded DO blocks, the planner's INSERTs size themselves from the key already there, the
labels and lead times are deterministic UPDATEs, the grants repeat. A schema that already exists is kept as it is.
Returns one row per source: name, lines, % late, median days from order to receipt.

  lfc-tpch-sources [--lakebase P [--profile X] [--branch B] | --host H --port N --user U --password-file F]
                   [--login R] [--labels spec|anonymous] [--publication NAME] <database> <name>:<sf>[:<lead times>] ...
  lfc-tpch-sources [connection options] --slot <slot> [--drop] <database>
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
from dataclasses import dataclass

from .tpc_schema import tpc_schema

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.dirname(HERE)          # a checkout's scripts/; an installed package has the same files under _tpc, _planner
TPC = os.path.join(HERE, "_tpc") if os.path.isdir(os.path.join(HERE, "_tpc")) else os.path.join(SCRIPTS, "tpc")
PLANNER = os.path.join(HERE, "_planner") if os.path.isdir(os.path.join(HERE, "_planner")) else os.path.join(SCRIPTS, "python")
LEAD = ("commit", "handle_min", "handle_span", "slow_nation", "slow_every", "air", "truck", "sea", "jitter")
NAME = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


# ---- executors: execute(statement) for a write, query(sql, init=None) for a SELECT's rows ------------------------

class PgSql:
    """The laptop's executor: one psycopg connection (autocommit) to the database."""
    def __init__(self, pg: Pg, database: str):
        self.pg, self.database, self.con = pg, database, None

    def _c(self):
        if self.con is None:
            self.con = self.pg.connect(self.database)
        return self.con

    def execute(self, statement: str) -> None:
        self._c().execute(statement)

    def query(self, sql: str, init: str | None = None) -> list[tuple]:
        c = self._c()
        if init:
            c.execute(init)
        return [tuple(r) for r in c.execute(sql).fetchall()]


@dataclass
class Pg:
    """A PostgreSQL login as an administrator (laptop); .sql(database) is its executor, created when missing."""
    host: str
    password: str
    user: str = "postgres"
    port: int = 5432
    admin_database: str = "postgres"     # the database to connect to before <database> exists

    def connect(self, database: str | None = None):
        import psycopg
        return psycopg.connect(host=self.host, port=self.port, user=self.user, password=self.password,
                               dbname=database or self.admin_database, autocommit=True)

    def sql(self, database: str) -> PgSql:
        _check(database, "database")
        from psycopg import sql
        with self.connect() as c:
            if not c.execute("SELECT 1 FROM pg_database WHERE datname = %s", (database,)).fetchone():
                c.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))
        return PgSql(self, database)


def lakebase(project: str, branch: str | None = None, profile: str | None = None) -> Pg:
    """The laptop's way into a Lakebase project: its read-write endpoint, signed in as you (the project owner) with an
    OAuth database credential (about an hour). In a notebook, use the writer's JDBC connection instead."""
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.postgres import EndpointType
    w = WorkspaceClient(profile=profile) if profile else WorkspaceClient()
    name = f"projects/{project}"
    br = f"{name}/branches/{branch}" if branch else w.postgres.get_project(name).status.default_branch
    if not br.startswith("projects/"):
        br = f"{name}/branches/{br}"
    ep = next((e for e in w.postgres.list_endpoints(br)
               if e.status and e.status.endpoint_type == EndpointType.ENDPOINT_TYPE_READ_WRITE), None)
    if ep is None:
        raise RuntimeError(f"no read-write endpoint on {br}")
    token = w.postgres.generate_database_credential(endpoint=ep.name).token
    return Pg(host=ep.status.hosts.host, password=token, user=w.current_user.me().user_name,
              admin_database="databricks_postgres")


def _rows(db, sql: str, init: str | None = None) -> list[tuple]:
    """A SELECT's rows whatever its column types (oid, name[], duplicate names): one JSON text value from the server
    (each row as f1..fn), read back here, so a JDBC reader never has to map a Postgres type."""
    out = db.query(f"SELECT coalesce(json_agg(row_to_json(row(q.*))), '[]')::text AS j FROM ({sql}) q", init)
    return [tuple(d.values()) for d in json.loads(out[0][0])] if out else []


class _Cursor:
    """A DB-API cursor over an executor, for the planner's Postgres engine: execute(sql, params) with %s and %%."""
    def __init__(self, db):
        self.db, self.rows = db, []

    def execute(self, sql: str, params=None):
        if params is not None:
            vals = iter(params)
            sql = re.sub(r"%(%|s)", lambda m: "%" if m.group(1) == "%" else _lit(next(vals)), sql)
        head = sql.lstrip().split(None, 1)[0].upper() if sql.strip() else ""
        if head in ("SELECT", "WITH"):
            self.rows = _rows(self.db, sql)
        else:
            self.db.execute(sql)
            self.rows = []

    def fetchall(self):
        return self.rows

    def fetchone(self):
        return self.rows[0] if self.rows else None


def _lit(v) -> str:
    if isinstance(v, bool) or v is None:
        return {True: "true", False: "false", None: "NULL"}[v]
    if isinstance(v, (int, float)):
        return str(v)
    return "'" + str(v).replace("'", "''") + "'"


def _ident(s: str) -> str:
    return '"' + s.replace('"', '""') + '"'


# ---- checks and SQL files ------------------------------------------------------------------------------------

def _check(name: str, what: str) -> None:
    if not NAME.match(name or ""):
        raise ValueError(f"{what} '{name}': lower-case letters, digits and _ only")


def _sources(sources) -> list[tuple[str, float, str]]:
    """{name: sf | (sf, lead times)} or ["name:sf[:lead times]", ...] -> [(name, sf, lead times or "")], checked."""
    items = sources.items() if isinstance(sources, dict) else (s.split(":", 1) for s in sources)
    out = []
    for name, spec in items:
        sf, lt = (spec, "") if isinstance(spec, (int, float)) else \
                 (spec if isinstance(spec, tuple) else (tuple(str(spec).split(":", 1)) + ("",))[:2])
        _check(name, "source")
        try:
            sf = float(sf)
        except ValueError:
            raise ValueError(f"{name}: scale factor '{sf}'") from None
        if sf < 0.03:
            raise ValueError(f"{name}: TPC-H needs scale factor 0.03 or more (230 suppliers); got {sf:g}")
        lt = str(lt or "")
        if lt:
            if not re.fullmatch(r"[0-9]+(,[0-9]+){8}", lt):
                raise ValueError(f"{name}: lead times are 9 whole numbers, comma-separated")
            v = dict(zip(LEAD, map(int, lt.split(","))))
            if min(v["handle_span"], v["slow_every"], v["jitter"]) < 1:
                raise ValueError(f"{name}: handle_span, slow_every and jitter at least 1")
        if name in [o[0] for o in out]:
            raise ValueError(f"source {name} twice")
        out.append((name, sf, lt))
    if not out:
        raise ValueError("no sources")
    return out


def _statements(text: str) -> list[str]:
    """SQL text -> its statements (each ends with ; at the end of a line; -- comments dropped)."""
    body = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("--"))
    return [s.strip() for s in re.split(r";[ \t]*(?:\n|$)", body) if s.strip()]


def _psql_vars(text: str, values: dict) -> str:
    """psql's :'name' (a quoted literal) and :name (as is) for the names given; :: casts stay."""
    def lit(m):
        return "'" + str(values[m.group(1)]).replace("'", "''") + "'"
    text = re.sub(r":'([a-z_]+)'", lit, text)
    return re.sub(r"(?<![:\w]):([a-z_]+)\b", lambda m: str(values[m.group(1)]) if m.group(1) in values else m.group(0), text)


def _read(name: str) -> str:
    with open(os.path.join(TPC, name)) as f:
        return f.read()


def _guarded(exists: str, *statements: str) -> str:
    from lfc_source_contract.jdbc import guarded
    return guarded(exists, *statements)


# ---- the steps ---------------------------------------------------------------------------------------------------

def fill(db, schema: str, log=print) -> None:
    """The planner's fill of one schema to its lfc:rows targets, level by level, through the executor, as
    python/fill.py does, one statement at a time; each INSERT sizes itself from the key already there, so a rerun or
    a retried statement adds nothing."""
    sys.path.insert(0, PLANNER)
    try:
        import planner
        from engines import ENGINES
    finally:
        sys.path.remove(PLANNER)
    eng, cur = ENGINES["postgres"](), _Cursor(db)
    o = planner.Opts(rows=eng.rows, mode="fill", order="random", data="scramble", plain_every=4, block=1000,
                     lob_len=100, seed=0)
    tabs = eng.catalog(cur, schema)
    if not tabs:
        raise RuntimeError(f"fill: no tables in {schema}")
    stmts = planner.plan(eng, tabs, schema, o)
    planned = [t for t in tabs if not t.skipped]

    def status(ts):
        out = {}
        for q in eng.status(schema, ts):
            out.update({str(r[0]).strip(): (r[1], r[2]) for r in _rows(db, q)})
        return out

    for lv in sorted({lvl for lvl, _, _ in stmts}):
        batch = [(n, s) for lvl, n, s in stmts if lvl == lv]
        ts = [t for t in planned if t.name in {n for n, _ in batch}]
        for _ in range(1000):
            st = status(ts)

            def rows(n, st=st):
                lo, hi = st.get(n, (None, None))
                return 0 if lo is None else int(hi) - int(lo) + 1
            todo = [(n, s) for n, s in batch if rows(n) < next(t.target for t in ts if t.name == n)]
            if not todo:
                break
            for _n, s in todo:
                db.execute(s)
            if status(ts) == st:
                raise RuntimeError(f"fill: level {lv}: no rows added in {schema} ({', '.join(n for n, _ in todo)})")
    log(f"tpch-sources: {schema} filled ({len(planned)} tables)")


def tpch_sources(db, sources, login: str | None = None, labels: str = "spec", publication: str | None = None,
                 log=print) -> list[dict]:
    """Build the sources in the executor's database (the module's docstring); returns [{source, lines, late_pct,
    median_days}]."""
    srcs = _sources(sources)
    if labels not in ("spec", "anonymous"):
        raise ValueError("labels: spec or anonymous")
    if login is not None:
        _check(login, "login")
    database = _rows(db, "SELECT current_database()")[0][0]
    pub = publication or f"{database}_pub"
    _check(pub, "publication")
    from statschema.tools import ddl, ddl_to_schema
    for n, (name, sf, lt) in enumerate(srcs, 1):
        if _rows(db, f"SELECT 1 FROM pg_namespace WHERE nspname = {_lit(name)}"):
            log(f"tpch-sources: {database}.{name} exists: kept")
            continue
        cp = f"tpch_{n:04d}"
        # 1. spec TPC-H at the source's scale in copy n (all or nothing), filled, checked against the spec
        pg_ddl = ddl(ddl_to_schema(tpc_schema("tpch", sf), "mysql"), "postgres")
        db.execute(_guarded(f"SELECT 1 FROM information_schema.tables WHERE table_schema = {_lit(cp)}",
                            f"CREATE SCHEMA IF NOT EXISTS {_ident(cp)}", f"SET LOCAL search_path = {_ident(cp)}",
                            *_statements(pg_ddl)))
        log(f"tpch-sources: {name}: TPC-H at {sf:g} in {database}.{cp}, filling")
        fill(db, cp, log)
        verify = re.sub(r"DATEDIFF\(([^,]+), ([^)]+)\)", r"(\1 - \2)", _read("tpch-verify.sql"))
        bad = 0
        for s in _statements(verify):
            for r in _rows(db, s, init=f"SET search_path = {_ident(cp)}"):
                if str(r[0]).startswith("bad"):
                    bad += sum(1 for v in r[1:] if v not in (0, None))
        if bad:
            raise RuntimeError(f"{bad} TPC-H rules broken in {database}.{cp}")
        # 2. the source's name, the spec's words, and the lead times (deterministic: safe to repeat)
        db.execute(_guarded(f"SELECT 1 FROM pg_namespace WHERE nspname = {_lit(name)}",
                            f"ALTER SCHEMA {_ident(cp)} RENAME TO {_ident(name)}"))
        path = f"SET search_path = {_ident(name)};\n"
        db.execute(path + ";\n".join(_statements(_psql_vars(_read("tpch-labels.sql"), {"names": labels}))))
        if lt:
            lead = _psql_vars(_read("tpch-lead-times.sql"), dict(zip(LEAD, lt.split(","))))
            db.execute(path + ";\n".join(_statements(lead)))
        # 3. the connection's login reads it
        if login:
            db.execute(f"DO $g$ BEGIN EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), "
                       f"{_lit(login)}); END $g$;\n"
                       f"GRANT USAGE ON SCHEMA {_ident(name)} TO {_ident(login)};\n"
                       f"GRANT SELECT ON ALL TABLES IN SCHEMA {_ident(name)} TO {_ident(login)}")

    # 4. one publication with every source's tables: created, or the missing ones added; kept when it has them all
    names = [s[0] for s in srcs]
    inlist = ", ".join(_lit(x) for x in names)
    tables = [f"{a}.{b}" for a, b in _rows(db, "SELECT table_schema, table_name FROM information_schema.tables WHERE "
                                               f"table_type = 'BASE TABLE' AND table_schema IN ({inlist}) ORDER BY 1, 2")]
    have = {f"{a}.{b}" for a, b in _rows(db, "SELECT schemaname, tablename FROM pg_publication_tables WHERE "
                                             f"pubname = {_lit(pub)}")}
    exists = bool(_rows(db, f"SELECT 1 FROM pg_publication WHERE pubname = {_lit(pub)}"))

    def qt(t):
        return ".".join(_ident(x) for x in t.split("."))
    if not exists:
        db.execute(_guarded(f"SELECT 1 FROM pg_publication WHERE pubname = {_lit(pub)}",
                            f"CREATE PUBLICATION {_ident(pub)} FOR TABLE {', '.join(qt(t) for t in tables)}"))
    elif set(tables) <= have:
        log(f"tpch-sources: publication {pub} already has these sources: kept")
    else:
        for t in sorted(set(tables) - have):
            s, tb = t.split(".")
            try:
                db.execute(_guarded(f"SELECT 1 FROM pg_publication_tables WHERE pubname = {_lit(pub)} AND schemaname = "
                                    f"{_lit(s)} AND tablename = {_lit(tb)}", f"ALTER PUBLICATION {_ident(pub)} ADD TABLE {qt(t)}"))
            except Exception as e:  # noqa: BLE001 (any driver error here: say what to do)
                raise RuntimeError(f"publication {pub} lacks {t}, and adding it failed ({e.__class__.__name__}: "
                                   f"{str(e).strip()[:300]}): it belongs to another login (by schema, it needs a "
                                   "superuser); have its owner add the tables, or name another publication") from None

    # 5. what each source looks like
    rows = []
    for name in names:
        lines, late, median = _rows(db, f"SELECT COUNT(*), ROUND(100.0 * AVG((l_receiptdate > l_commitdate)::int), 1), "
                                        f"PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY l_receiptdate - o_orderdate) "
                                        f"FROM {_ident(name)}.lineitem JOIN {_ident(name)}.orders ON o_orderkey = l_orderkey")[0]
        rows.append({"source": name, "lines": int(lines), "late_pct": float(late), "median_days": float(median)})
    log(f"tpch-sources: {database} ready: sources {' '.join(names)}, publication {pub}")
    return rows


def slot(db, name: str, drop: bool = False) -> dict | None:
    """Create the pgoutput replication slot (kept when it exists; its own statement: a slot can't be made in a
    transaction that has written), or with drop=True drop it when not active. Returns {slot, active, held} or None."""
    _check(name, "slot")
    if drop:
        db.execute("DO $s$ BEGIN PERFORM pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = "
                   f"{_lit(name)} AND NOT active; END $s$")
    else:
        db.execute(f"DO $s$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = {_lit(name)}) THEN "
                   f"PERFORM pg_create_logical_replication_slot({_lit(name)}, 'pgoutput'); END IF; END $s$")
    r = _rows(db, "SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) "
                  f"FROM pg_replication_slots WHERE slot_name = {_lit(name)}")
    return {"slot": r[0][0], "active": r[0][1], "held": r[0][2]} if r else None


def main(argv: list[str] | None = None) -> int:
    a = argparse.ArgumentParser(prog="lfc-tpch-sources", description=__doc__.split("\n")[0])
    a.add_argument("--lakebase", metavar="PROJECT"); a.add_argument("--profile"); a.add_argument("--branch")
    a.add_argument("--host"); a.add_argument("--port", type=int, default=5432); a.add_argument("--user", default="postgres")
    a.add_argument("--password-file"); a.add_argument("--admin-database", default="postgres")
    a.add_argument("--login", help="the connection's Postgres login: SELECT on each source")
    a.add_argument("--labels", default="spec", choices=["spec", "anonymous"]); a.add_argument("--publication")
    a.add_argument("--slot", help="create this replication slot (with --drop: drop it) instead of building sources")
    a.add_argument("--drop", action="store_true")
    a.add_argument("database"); a.add_argument("sources", nargs="*", help="<name>:<sf>[:<lead times>]")
    x = a.parse_args(argv)
    try:
        if not x.slot:
            srcs = _sources(x.sources)       # bad arguments stop before any connection
        _check(x.database, "database")
        if x.lakebase:
            pg = lakebase(x.lakebase, x.branch, x.profile)
        elif x.host and x.password_file:
            with open(os.path.expanduser(x.password_file)) as f:
                pg = Pg(host=x.host, port=x.port, user=x.user, password=f.readline().rstrip("\r\n"),
                        admin_database=x.admin_database)
        else:
            a.error("give --lakebase PROJECT, or --host and --password-file")
        db = pg.sql(x.database)
        if x.slot:
            r = slot(db, x.slot, x.drop)
            if r:
                print(f"{r['slot']}\t{'t' if r['active'] else 'f'}\t{r['held']}")
            return 0
        rows = tpch_sources(db, [f"{n}:{sf:g}" + (f":{lt}" if lt else "") for n, sf, lt in srcs], x.login, x.labels,
                            x.publication, log=lambda m: print(m, file=sys.stderr))
    except (ValueError, RuntimeError) as e:
        print(f"tpch-sources: {e}", file=sys.stderr)
        return 2
    for r in rows:
        print(f"{r['source']}\t{r['lines']}\t{r['late_pct']}\t{r['median_days']:g}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
