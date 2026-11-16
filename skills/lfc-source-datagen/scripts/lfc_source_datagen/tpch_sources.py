"""lfc_source_datagen.tpch_sources: TPC-H as several business sources in one Postgres database, one schema per source,
each at its own scale, ready for Lakeflow Connect CDC: n lines of business (or acquired companies) with the same tables
and repeating keys, for an n:1 test (lfc-medallion). The Python form of tpc/tpch-sources.sh.

It runs on any DB-API connection to the source database, made by connect(): in a notebook or job, a Unity Catalog
connection of type JDBC through lfc_source_contract.jdbc.dbapi, so no password or driver is in the code; on the laptop,
psycopg:

    from lfc_source_contract.jdbc import dbapi
    from lfc_source_datagen.tpch_sources import tpch_sources, slot
    connect = lambda: dbapi(spark, "my_pg_jdbc")       # the writer's connection (lfc_source_contract.lakebase.setup)
    rows = tpch_sources(connect, {"express": (0.05, "1,0,1,1,5,0,0,1,2"), "grocery": 0.1}, login="lfc_cdc")
    slot(connect, "orders_slot")                        # after the gateway and ingestion pipeline exist
    # laptop: connect = Pg(host=..., password=...).connector("orders_db"), or lakebase(project, profile=...).connector(...)

Per source, in copy tpch_<n>: spec TPC-H at the source's scale (tpc_schema, then statschema's ddl_to_schema and ddl),
filled by the skill's planner (python/fill.py's fill(), on the same connections), checked against the spec
(tpc/tpch-verify.sql), the spec's words in its text columns (tpc/tpch-labels.sql), optional lead times a model can
learn (tpc/tpch-lead-times.sql: commit,handle_min,handle_span,slow_nation,slow_every,air,truck,sea,jitter), SELECT for
the connection's login, and last the source's name: a schema with that name is a finished source, and a rerun after a
failure resumes in tpch_<n>. Then one publication FOR TABLE every source's tables (a FOR TABLES IN SCHEMA one needs a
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
import os
import re
import sys
from dataclasses import dataclass

from lfc_source_contract.jdbc import guarded, literal

from .tpc_schema import tpc_schema

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.dirname(HERE)          # a checkout's scripts/; an installed package has the same files under _tpc, _planner
TPC = os.path.join(HERE, "_tpc") if os.path.isdir(os.path.join(HERE, "_tpc")) else os.path.join(SCRIPTS, "tpc")
PLANNER = os.path.join(HERE, "_planner") if os.path.isdir(os.path.join(HERE, "_planner")) else os.path.join(SCRIPTS, "python")
LEAD = ("commit", "handle_min", "handle_span", "slow_nation", "slow_every", "air", "truck", "sea", "jitter")
NAME = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
CHECKED = "lfc:tpch-spec-checked"     # tpch_<n>'s comment once its spec checks passed


@dataclass
class Pg:
    """A PostgreSQL login as an administrator (laptop); connector(database) is its connect(), the database created
    when missing."""
    host: str
    password: str
    user: str = "postgres"
    port: int = 5432
    admin_database: str = "postgres"     # the database to connect to before <database> exists

    def connect(self, database: str | None = None):
        import psycopg
        return psycopg.connect(host=self.host, port=self.port, user=self.user, password=self.password,
                               dbname=database or self.admin_database, autocommit=True)

    def connector(self, database: str):
        _check(database, "database")
        from psycopg import sql
        with self.connect() as c:
            if not c.execute("SELECT 1 FROM pg_database WHERE datname = %s", (database,)).fetchone():
                c.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))
        return lambda: self.connect(database)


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


def _check(name: str, what: str) -> None:
    if not NAME.match(name or ""):
        raise ValueError(f"{what} '{name}': lower-case letters, digits and _ only")


def _ident(s: str) -> str:
    return '"' + s.replace('"', '""') + '"'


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
    text = re.sub(r":'([a-z_]+)'", lambda m: literal(str(values[m.group(1)])), text)
    return re.sub(r"(?<![:\w]):([a-z_]+)\b", lambda m: str(values[m.group(1)]) if m.group(1) in values else m.group(0), text)


def _read(name: str) -> str:
    with open(os.path.join(TPC, name)) as f:
        return f.read()


def _fill(connect, schema: str, sessions: int) -> None:
    """python/fill.py's fill() on one schema, through connect(): the same planner and rounds as the command line."""
    sys.path.insert(0, PLANNER)
    try:
        import fill as fillpy
    finally:
        sys.path.remove(PLANNER)
    if fillpy.fill(fillpy.options(["postgres", schema, "--sessions", str(sessions)]), connect):
        raise RuntimeError(f"fill of {schema} failed (its output above)")


def _all(cur, sql: str, params=None) -> list[tuple]:
    cur.execute(sql, params)
    return [tuple(r) for r in cur.fetchall()]


def tpch_sources(connect, sources, login: str | None = None, labels: str = "spec", publication: str | None = None,
                 sessions: int = 4, log=print) -> list[dict]:
    """Build the sources in connect()'s database (the module's docstring); returns [{source, lines, late_pct,
    median_days}]."""
    srcs = _sources(sources)
    if labels not in ("spec", "anonymous"):
        raise ValueError("labels: spec or anonymous")
    if login is not None:
        _check(login, "login")
    from statschema.tools import ddl, ddl_to_schema
    con = connect()
    cur = con.cursor()
    database = _all(cur, "SELECT current_database()")[0][0]
    pub = publication or f"{database}_pub"
    _check(pub, "publication")
    for n, (name, sf, lt) in enumerate(srcs, 1):
        if _all(cur, "SELECT 1 FROM pg_namespace WHERE nspname = %s", (name,)):
            log(f"tpch-sources: {database}.{name} exists: kept")
            continue
        cp = f"tpch_{n:04d}"
        # The source is built in copy n and takes its name last, so a schema with the name is a finished source and a
        # rerun after any failure resumes in tpch_<n>: every step there is safe to repeat.
        # 1. spec TPC-H at the source's scale (all or nothing), filled, checked against the spec once (a schema comment
        #    marks it: after the lead times the spec's date rules no longer hold)
        pg_ddl = ddl(ddl_to_schema(tpc_schema("tpch", sf), "mysql"), "postgres")
        cur.execute(guarded(f"SELECT 1 FROM information_schema.tables WHERE table_schema = {literal(cp)}",
                            f"CREATE SCHEMA IF NOT EXISTS {_ident(cp)}", f"SET LOCAL search_path = {_ident(cp)}",
                            *_statements(pg_ddl)))
        log(f"tpch-sources: {name}: TPC-H at {sf:g} in {database}.{cp}, filling")
        _fill(connect, cp, sessions)
        if _all(cur, "SELECT obj_description(oid, 'pg_namespace') FROM pg_namespace WHERE nspname = %s", (cp,))[0][0] != CHECKED:
            # the checks name the tables bare: qualified here, as a JDBC read resolves names before any SET search_path
            verify = re.sub(r"DATEDIFF\(([^,]+), ([^)]+)\)", r"(\1 - \2)", _read("tpch-verify.sql"))
            verify = re.sub(r"(\b(?:FROM|JOIN)\s+)(region|nation|supplier|part|partsupp|customer|orders|lineitem)\b",
                            lambda m: f"{m.group(1)}{_ident(cp)}.{m.group(2)}", verify, flags=re.IGNORECASE)
            bad = sum(1 for s in _statements(verify) for r in _all(cur, s)
                      if str(r[0]).startswith("bad") for v in r[1:] if v not in (0, None))
            if bad:
                raise RuntimeError(f"{bad} TPC-H rules broken in {database}.{cp}")
            cur.execute(f"COMMENT ON SCHEMA {_ident(cp)} IS {literal(CHECKED)}")
        # 2. the spec's words and the lead times (deterministic: safe to repeat)
        scon = connect()
        scur = scon.cursor()
        scur.execute(f"SET search_path = {_ident(cp)}")
        for s in _statements(_psql_vars(_read("tpch-labels.sql"), {"names": labels})):
            scur.execute(s)
        if lt:
            for s in _statements(_psql_vars(_read("tpch-lead-times.sql"), dict(zip(LEAD, lt.split(","))))):
                scur.execute(s)
        scon.close()
        # 3. the connection's login reads it (the grants stay with the schema and tables through the rename)
        if login:
            cur.execute(f"DO $g$ BEGIN EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), "
                        f"{literal(login)}); END $g$")
            cur.execute(f"GRANT USAGE ON SCHEMA {_ident(cp)} TO {_ident(login)}")
            cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {_ident(cp)} TO {_ident(login)}")
        # 4. the source's name, last
        cur.execute(guarded(f"SELECT 1 FROM pg_namespace WHERE nspname = {literal(name)}",
                            f"COMMENT ON SCHEMA {_ident(cp)} IS NULL",
                            f"ALTER SCHEMA {_ident(cp)} RENAME TO {_ident(name)}"))

    # 5. one publication with every source's tables: created, or the missing ones added; kept when it has them all
    names = [s[0] for s in srcs]
    tables = [f"{a}.{b}" for a, b in _all(cur, "SELECT table_schema, table_name FROM information_schema.tables WHERE "
                                               "table_type = 'BASE TABLE' AND table_schema = ANY(%s::text[]) ORDER BY 1, 2",
                                          ("{" + ",".join(names) + "}",))]
    have = {f"{a}.{b}" for a, b in _all(cur, "SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = %s",
                                        (pub,))}
    exists = bool(_all(cur, "SELECT 1 FROM pg_publication WHERE pubname = %s", (pub,)))

    def qt(t):
        return ".".join(_ident(x) for x in t.split("."))
    if not exists:
        cur.execute(guarded(f"SELECT 1 FROM pg_publication WHERE pubname = {literal(pub)}",
                            f"CREATE PUBLICATION {_ident(pub)} FOR TABLE {', '.join(qt(t) for t in tables)}"))
    elif set(tables) <= have:
        log(f"tpch-sources: publication {pub} already has these sources: kept")
    else:
        for t in sorted(set(tables) - have):
            s, tb = t.split(".")
            try:
                cur.execute(guarded(f"SELECT 1 FROM pg_publication_tables WHERE pubname = {literal(pub)} AND schemaname = "
                                    f"{literal(s)} AND tablename = {literal(tb)}",
                                    f"ALTER PUBLICATION {_ident(pub)} ADD TABLE {qt(t)}"))
            except Exception as e:  # noqa: BLE001 (any driver error here: say what to do)
                raise RuntimeError(f"publication {pub} lacks {t}, and adding it failed ({e.__class__.__name__}: "
                                   f"{str(e).strip()[:300]}): it belongs to another login (by schema, it needs a "
                                   "superuser); have its owner add the tables, or name another publication") from None

    # 6. what each source looks like
    rows = []
    for name in names:
        lines, late, median = _all(cur, f"SELECT COUNT(*), ROUND(100.0 * AVG((l_receiptdate > l_commitdate)::int), 1), "
                                        f"PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY l_receiptdate - o_orderdate) "
                                        f"FROM {_ident(name)}.lineitem JOIN {_ident(name)}.orders ON o_orderkey = l_orderkey")[0]
        rows.append({"source": name, "lines": int(lines), "late_pct": float(late), "median_days": float(median)})
    con.close()
    log(f"tpch-sources: {database} ready: sources {' '.join(names)}, publication {pub}")
    return rows


def slot(connect, name: str, drop: bool = False) -> dict | None:
    """Create the pgoutput replication slot (kept when it exists; its own statement: a slot can't be made in a
    transaction that has written), or with drop=True drop it when not active. Returns {slot, active, held} or None."""
    _check(name, "slot")
    con = connect()
    cur = con.cursor()
    if drop:
        cur.execute("DO $s$ BEGIN PERFORM pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = "
                    f"{literal(name)} AND NOT active; END $s$")
    else:
        cur.execute(f"DO $s$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = {literal(name)}) "
                    f"THEN PERFORM pg_create_logical_replication_slot({literal(name)}, 'pgoutput'); END IF; END $s$")
    r = _all(cur, "SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) "
                  "FROM pg_replication_slots WHERE slot_name = %s", (name,))
    con.close()
    return {"slot": r[0][0], "active": r[0][1], "held": r[0][2]} if r else None


def main(argv: list[str] | None = None) -> int:
    a = argparse.ArgumentParser(prog="lfc-tpch-sources", description=__doc__.split("\n")[0])
    a.add_argument("--lakebase", metavar="PROJECT"); a.add_argument("--profile"); a.add_argument("--branch")
    a.add_argument("--host"); a.add_argument("--port", type=int, default=5432); a.add_argument("--user", default="postgres")
    a.add_argument("--password-file"); a.add_argument("--admin-database", default="postgres")
    a.add_argument("--login", help="the connection's Postgres login: SELECT on each source")
    a.add_argument("--labels", default="spec", choices=["spec", "anonymous"]); a.add_argument("--publication")
    a.add_argument("--sessions", type=int, default=4)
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
        connect = pg.connector(x.database)
        if x.slot:
            r = slot(connect, x.slot, x.drop)
            if r:
                print(f"{r['slot']}\t{'t' if r['active'] else 'f'}\t{r['held']}")
            return 0
        rows = tpch_sources(connect, [f"{n}:{sf:g}" + (f":{lt}" if lt else "") for n, sf, lt in srcs], x.login, x.labels,
                            x.publication, x.sessions, log=lambda m: print(m, file=sys.stderr))
    except (ValueError, RuntimeError) as e:
        print(f"tpch-sources: {e}", file=sys.stderr)
        return 2
    for r in rows:
        print(f"{r['source']}\t{r['lines']}\t{r['late_pct']}\t{r['median_days']:g}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
