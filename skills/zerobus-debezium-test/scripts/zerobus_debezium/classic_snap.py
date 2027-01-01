"""classic_snap: route.Route.rounds' snapshot for a source on a classic cluster's driver (lfc-source-classic), which no
UC connection reaches from a warehouse or serverless. Test and debug only, not a production deployment (why, and what production uses: lfc-source-classic's SKILL.md, "Test and debug only").
Two of them, as callables of the destinations:

    log_snapshot(r)            Debezium's own snapshot (snapshot.mode=initial): its read events are in the log before
                               the changes, so FlowThrough's snapshot is an empty table a source table, at the start
                               of its log: silver is the log alone (the read events, then each change)
    jdbc_snapshot(r, cid, e)   spark.read.jdbc to localhost on the source's own cluster (its driver is the database's
                               host), each table typed by the source catalog's columns, at its newest event's position
                               read just before (route.positions)

Each returns route.rounds' {"tables": {table: snapshot table}, "rows", "took", "seconds", "at"}. log_snapshot also
writes the producer contract (contract: sources_file's _sources.yaml and _schema/schema.yaml) in the route's Volume, so
lfc-fanin's fanin_dbz_zbus builds silver from the log alone.
"""
from __future__ import annotations

import json
import time

from zerobus_debezium import destination, remote_schema

# each engine's JDBC URL to localhost, as the runtime's drivers take it (database: {db})
JDBC_URL = {"postgres": "jdbc:postgresql://localhost:{port}/{db}",
            "cockroachdb": "jdbc:postgresql://localhost:{port}/{db}?sslmode=disable",
            "mysql": "jdbc:mysql://localhost:{port}/{db}?permitMysqlScheme",
            "sqlserver": "jdbc:sqlserver://localhost:{port};databaseName={db};encrypt=true;trustServerCertificate=true"}
JDBC_DRIVER = {"mysql": "org.mariadb.jdbc.Driver"}   # the runtime has MariaDB's driver, not MySQL's


def ddl(cols: list) -> str:
    """A table's columns (remote_schema.stored's) as CREATE TABLE's list."""
    return ", ".join(f"`{c['name']}` {c['type']}" for c in cols)


def contract(r, dests: dict) -> str:
    """The producer contract for a log-alone snapshot in /Volumes/<catalog>/<schema>/<volume>: _schema/schema.yaml
    from the source's schema (route.schema_doc: --source-catalog's file, else through --connection), and _sources.yaml
    with each destination prefix (no snapshot table, T 0, snapshot method transport: Debezium's own read events),
    another producer's entries in it kept. Returns the Volume path."""
    from zerobus_debezium import sources_file
    a, schema = r.a, r.schema_doc()
    if schema is None:
        raise ValueError("contract: --source-catalog or --connection (the source's schema), for _schema/schema.yaml")
    vol = f"/Volumes/{r.catalog}/{a.schema}/{a.volume}"
    mine = sorted({d.rsplit(".", 1)[0] for d in dests.values()})
    kept = [s for s in sources_file.read(r.api, vol) if s.get("prefix") not in mine]
    entries = kept + [{"prefix": p, "t_ns": 0, "database": a.database or a.service or "", "snapshot_shared": False,
                       "replays_ns": 0, "before": r.before, "snapshot_method": "transport"} for p in mine]
    sources_file.write(r.api, vol, sources_file.text(entries, len(entries) > 1, f"zerobus_debezium {r.names['name']}"),
                       sources_file.schema_text(schema))
    return vol


def log_snapshot(r):
    """Debezium's own snapshot through the log: an empty snapshot table a destination, typed by the source's columns,
    at no position (before every event), so silver takes every read event and change from the log."""
    def take(dests: dict) -> dict:
        from zerobus_debezium import route
        t0 = time.time()
        cols = schema_columns(r, dests)
        names = source_names(r, dests)
        tables = {}
        if not getattr(r.a, "under_flowthrough", False):   # FlowThrough's silver reads the log only: no snapshot tables
            r.wh.sql(f"CREATE SCHEMA IF NOT EXISTS {destination.q(r.catalog, r.names['snap'])}")
            for k, d in dests.items():
                target = destination.q(r.catalog, r.names["snap"], k)
                r.wh.sql(f"CREATE OR REPLACE TABLE {target} ({ddl(remote_schema.stored(cols[names[k]]))})")
                tables[k] = target
        try:
            vol = contract(r, dests)
            r.claim("contract", True, f"_sources.yaml and _schema/schema.yaml in {vol}")
        except ImportError:   # a missing package is this interpreter's: not a claim, the run stops
            raise
        except Exception as x:  # noqa: BLE001 -- the rounds go on; fanin_dbz_zbus then has no contract
            r.claim("contract", False, str(x)[:300])
        return {"tables": tables, "rows": {k: 0 for k in dests}, "seconds": round(time.time() - t0, 1),
                "took": {"debezium": f"{len(tables)} table(s): Debezium's initial snapshot, its read events in the log "
                                     "(an empty snapshot table each, at the log's start)"},
                "at": {k: None for k in dests}}
    return take


def read_code(url: str, driver: str, user: str, pw_file: str, reads: list) -> str:
    """Python for the cluster's context: each (source table, target, [(column, type)]) read by spark.read.jdbc into
    the target, cast to the source's types; the password read from its file on the driver (it never leaves it).
    Prints LFC_SNAP {target: rows}."""
    return ("import json\n"
            f"_pw = open({pw_file!r}).read().strip() if {pw_file!r} else ''\n_got = {{}}\n"
            f"for _src, _dst, _cols in {reads!r}:\n"
            f"    _r = spark.read.format('jdbc').option('url', {url!r}).option('dbtable', _src)"
            f".option('user', {user!r}).option('password', _pw)"
            + (f".option('driver', {driver!r})" if driver else "") + ".load()\n"
            "    _r = _r.selectExpr(*[f'CAST(`{c}` AS {t}) AS `{c}`' for c, t in _cols])\n"
            "    _r.write.mode('overwrite').option('overwriteSchema', 'true').saveAsTable(_dst)\n"
            "    _got[_dst] = spark.table(_dst).count()\n"
            "print('LFC_SNAP ' + json.dumps(_got))\n")


def source_names(r, dests: dict) -> dict:
    """{key: (schema, table)} of the source for each destination key: the route's own names (route.targets), not the
    destination's middle part, which is the database for CockroachDB."""
    names = {k: (sc, t) for k, sc, t in r.targets()}
    return {k: names[k] for k in dests}


def schema_columns(r, dests: dict) -> dict:
    """{(schema, table): the source's columns} for each destination in dests, one read a schema."""
    by_schema = {}
    for sc, t in source_names(r, dests).values():
        by_schema.setdefault(sc, set()).add(t)
    return {(sc, t): cs[t] for sc, ts in by_schema.items() for cs in [r.columns_read(ts, sc)] for t in ts}


def jdbc_snapshot(r, cid: str, login: dict, pw_file: str, database: str):
    """spark.read.jdbc to localhost on cluster cid (the source's), as login's user (its password pw_file's, on the
    driver), each table of each destination's schema at its newest event's position, read just before."""
    def take(dests: dict) -> dict:
        from lfc_rest import compute

        from zerobus_debezium import route
        t0 = time.time()
        at = route.positions(r.wh, r.log, r.seq, dests)
        cols = schema_columns(r, dests)
        r.wh.sql(f"CREATE SCHEMA IF NOT EXISTS {destination.q(r.catalog, r.names['snap'])}")
        e = r.e.name
        url = JDBC_URL[e].format(port=login["port"], db=database)
        names = source_names(r, dests)
        one = len({sc for sc, _ in names.values()}) == 1

        def src(sc, t):   # MySQL's one-schema reads name the database; several schemas name each schema
            return f"{database}.{t}" if e == "mysql" and one else f"{sc}.{t}"
        reads = []
        for k, d in dests.items():
            sc, t = names[k]
            reads.append((src(sc, t), destination.q(r.catalog, r.names["snap"], k),
                          [(c["name"], c["type"]) for c in remote_schema.stored(cols[(sc, t)])]))
        with compute.Shell(r.api, cid) as sh:
            out = str(sh.python(read_code(url, JDBC_DRIVER.get(e, ""), login["user"], pw_file, reads), 3600) or "")
        line = next((x for x in out.splitlines() if x.startswith("LFC_SNAP ")), None)
        if line is None:
            raise RuntimeError(f"jdbc snapshot on {cid}: no result: {out[-500:]}")
        got = json.loads(line[len("LFC_SNAP "):])
        tables = {k: dst for k, (_, dst, _) in zip(dests, reads)}
        return {"tables": tables, "rows": {k: got[dst] for k, dst in tables.items()},
                "seconds": round(time.time() - t0, 1),
                "took": {"jdbc": f"{len(tables)} table(s): spark.read.jdbc to localhost on {cid} in "
                                 f"{time.time() - t0:.0f} s"},
                "at": at}
    return take
