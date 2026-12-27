"""classic_snap: route.Route.rounds' snapshot for a source on a classic cluster's driver (lfc-source-classic), which no
UC connection reaches from a warehouse or serverless. Two of them, as callables of the destinations:

    log_snapshot(r)            Debezium's own snapshot (snapshot.mode=initial): its read events are in the log before
                               the changes, so FlowThrough's snapshot is an empty table a source table, at the start
                               of its log: silver is the log alone (the read events, then each change)
    jdbc_snapshot(r, cid, e)   spark.read.jdbc to localhost on the source's own cluster (its driver is the database's
                               host), each table typed by the source catalog's columns, at its newest event's position
                               read just before (route.positions)

Each returns route.rounds' {"tables": {table: snapshot table}, "rows", "took", "seconds", "at"}.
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


def log_snapshot(r):
    """Debezium's own snapshot through the log: an empty snapshot table a destination, typed by the source's columns,
    at no position (before every event), so silver takes every read event and change from the log."""
    def take(dests: dict) -> dict:
        t0 = time.time()
        cols = r.columns_read(set(dests))
        r.wh.sql(f"CREATE SCHEMA IF NOT EXISTS {destination.q(r.catalog, r.names['snap'])}")
        tables = {}
        for t in dests:
            target = destination.q(r.catalog, r.names["snap"], t)
            r.wh.sql(f"CREATE OR REPLACE TABLE {target} ({ddl(remote_schema.stored(cols[t]))})")
            tables[t] = target
        return {"tables": tables, "rows": {t: 0 for t in dests}, "seconds": round(time.time() - t0, 1),
                "took": {"debezium": f"{len(tables)} table(s): Debezium's initial snapshot, its read events in the log "
                                     "(an empty snapshot table each, at the log's start)"},
                "at": {t: None for t in dests}}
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


def jdbc_snapshot(r, cid: str, login: dict, pw_file: str, database: str, schema: str):
    """spark.read.jdbc to localhost on cluster cid (the source's), as login's user (its password pw_file's, on the
    driver), each table of database.schema at its newest event's position, read just before."""
    def take(dests: dict) -> dict:
        from lfc_rest import compute

        from zerobus_debezium import route
        t0 = time.time()
        at = route.positions(r.wh, r.log, r.seq, dests)
        cols = r.columns_read(set(dests))
        r.wh.sql(f"CREATE SCHEMA IF NOT EXISTS {destination.q(r.catalog, r.names['snap'])}")
        e = r.e.name
        url = JDBC_URL[e].format(port=login["port"], db=database)
        src = (lambda t: f"{database}.{t}") if e == "mysql" else (lambda t: f"{schema}.{t}")
        reads = [(src(t), destination.q(r.catalog, r.names["snap"], t),
                  [(c["name"], c["type"]) for c in remote_schema.stored(cols[t])]) for t in dests]
        with compute.Shell(r.api, cid) as sh:
            out = str(sh.python(read_code(url, JDBC_DRIVER.get(e, ""), login["user"], pw_file, reads), 3600) or "")
        line = next((x for x in out.splitlines() if x.startswith("LFC_SNAP ")), None)
        if line is None:
            raise RuntimeError(f"jdbc snapshot on {cid}: no result: {out[-500:]}")
        got = json.loads(line[len("LFC_SNAP "):])
        tables = {t: dst for t, (_, dst, _) in zip(dests, reads)}
        return {"tables": tables, "rows": {t: got[dst] for t, dst in tables.items()},
                "seconds": round(time.time() - t0, 1),
                "took": {"jdbc": f"{len(tables)} table(s): spark.read.jdbc to localhost on {cid} in "
                                 f"{time.time() - t0:.0f} s"},
                "at": at}
    return take
