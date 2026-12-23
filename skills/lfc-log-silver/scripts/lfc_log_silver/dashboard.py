"""dashboard: the FlowThrough dashboard on one silver schema, one dashboard whatever ran: CDC coming in, each table's
snapshot and route, with links to its raw CDC, raw snapshot and silver (lvdash/flowthrough.lvdash.json), and the
routing plan, decisions, rounds and runs (lvdash/routing.lvdash.json). A page whose tables aren't there is left out:
a run without lfc-routing's tables has the FlowThrough pages only. An n:1 run gets one for all its sources (over():
each source's silver state as views in its n:1 schema). Every run can deploy it (each(), after its first
silver round): zerobus_debezium vm, run and stream with --dashboard, a fan-in with dashboard_warehouse. A query
can't know the workspace's address, so the files hold __HOST__, __WSID__ and __DASHBOARD__
(its own id, for the Raw CDC page's link), filled in by lfc-rest's dashboard.deploy.

    python3 -I dashboard.py --profile <p> --warehouse <id> --catalog <c> --schema <s> [--log <catalog.schema.table>]
        [--routing <catalog.schema>] [--host https://<vanity host>]
"""
from __future__ import annotations

import json
import os

HERE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "lvdash")
FILES = [os.path.join(HERE, f) for f in ("flowthrough.lvdash.json", "routing.lvdash.json")]
LOG = "cdc_log"   # the change log, as the FlowThrough pages name it


def _rest():
    """lfc_rest and its dashboard module: installed (pip), else beside this skill in a checkout."""
    try:
        import lfc_rest
    except ImportError:
        import sys
        sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "lfc-rest",
                                        "scripts"))
        import lfc_rest
    from lfc_rest import dashboard
    return lfc_rest, dashboard


def where(log: str | None = None, routing: str | None = None) -> dict:
    """{bare table: full name}: the change log (log: its full name, when it isn't <schema>.cdc_log) and the routing
    tables (routing: their catalog.schema, when it isn't the silver schema)."""
    _, d = _rest()
    out = {LOG: d.quoted(log)} if log else {}
    if routing:
        with open(FILES[1]) as f:
            q = d.quoted(routing)
            out.update({t: f"{q}.`{t}`" for ds in json.load(f)["datasets"] for t in d.reads(ds)})
    return out


def deploy(api, warehouse: str, catalog: str, schema: str, log: str | None = None, routing: str | None = None,
           host: str | None = None, folder: str | None = None) -> str:
    """The dashboard on catalog.schema (a silver schema of flowthrough.step's), in the flowthrough folder: its URL.
    api: an lfc_rest Rest or a signed-in WorkspaceClient; log, routing: as where() takes them."""
    import sys
    _, d = _rest()
    from lfc_change_source.engine import Warehouse
    session = Warehouse(warehouse, api)
    try:   # every page from the first deploy: its tables made empty when they aren't there yet
        ensure_tables(session, f"{d.quoted(catalog)}.{d.quoted(schema)}")
    except Exception as x:  # noqa: BLE001 -- a page whose table can't be made is left out, as before
        print(f"dashboard tables skipped: {type(x).__name__}: {str(x)[:300]}", file=sys.stderr)
    try:   # what Genie and a person read about each column; a dashboard deploys without them
        commented(session, catalog, schema, log, routing)
    except Exception as x:  # noqa: BLE001
        print(f"dashboard comments skipped: {type(x).__name__}: {str(x)[:300]}", file=sys.stderr)
    return d.deploy(api, warehouse, catalog, schema, FILES, title="FlowThrough", host=host, folder=folder,
                    subfolder="flowthrough", where=where(log, routing))


def ensure_tables(session, schema: str) -> None:
    """The silver state tables the FlowThrough pages read (_flowthrough, _log_silver, _rounds) made in `schema` (a
    quoted catalog.schema), empty, when they aren't there: the dashboard has every page from its first deploy, and each
    fills as its rows arrive (each table's comment says when it's empty). The change log and the routing tables are
    their own owners' (made before a round reads them)."""
    from . import flowthrough, silver
    flowthrough.ensure_state(session, schema)
    silver.ensure_state(session, schema)
    flowthrough.ensure_rounds(session, schema)
    flowthrough.migrate_rounds(session, schema)   # an older one: the landing columns the Silver rounds page reads


def commented(session, catalog: str, schema: str, log: str | None = None, routing: str | None = None) -> list:
    """Every table the dashboard reads given its table and column comments, each by its owner, when one made before
    them lacks them (a DESCRIBE each, a statement only for what differs; a table not there is skipped): the change
    log (cdc_log), _log_silver (its columns' old names renamed first: silver.ensure_state), _flowthrough, each
    silver table and view and its history (silver.ensure_table_comments) and the routing tables (log, routing: as
    where() takes them). The statements run."""
    from lfc_change_source import cdc_log
    from lfc_routing import tables

    from . import flowthrough, silver
    _, d = _rest()
    s = f"{d.quoted(catalog)}.{d.quoted(schema)}"
    out = cdc_log.ensure_comments(session, d.quoted(log) if log else f"{s}.`{LOG}`")
    silver.ensure_state(session, s)
    out += flowthrough.ensure_comments(session, s) + silver.ensure_shared_comments(session, s)
    out += silver.ensure_table_comments(session, s)
    return out + tables.ensure_comments(session, d.quoted(routing) if routing else s)


def each(api, warehouse: str, catalog: str, schemas, log: str | None = None, routing: str | None = None,
         have: dict | None = None) -> dict:
    """The dashboard on each silver schema (unquoted names) not in `have` yet, over the run's change log (log,
    routing: as where() takes them): `have` with {schema: its URL} added for each deployed, each said on stderr; one
    that fails is said and left out, for a later call to try again (a dashboard never fails a run)."""
    import sys
    out = dict(have or {})
    for sch in [x for x in schemas if x not in out]:
        try:
            out[sch] = deploy(api, warehouse, catalog, sch, log=log, routing=routing)
            print(f"dashboard {catalog}.{sch}: {out[sch]}", file=sys.stderr)
        except Exception as x:  # noqa: BLE001 -- said, the run goes on
            print(f"dashboard {catalog}.{sch} skipped: {type(x).__name__}: {str(x)[:300]}", file=sys.stderr)
    return out


# _rounds in an n:1 schema: one row a round over every source's silver schema, its columns in _rounds' order
ROUNDS = ("round", "kind", "started_at", "seconds", "position_kind", "position", "tables", "events", "methods",
          "landed_rows", "landed_bytes", "landed_seconds")
OLD_ROUNDS = ROUNDS[:9]   # a _rounds from before the landing columns
METHODS = "map<string,struct<tables:int,done:int,seconds:double>>"   # _rounds.methods' JSON


def _rounds_sql(union: str, landed: bool = True) -> str:
    """_rounds over every source: a round's seconds from its first start to its last end (the sources' silver run
    at once or one after another), its tables, events and each silver method's tables and seconds summed; landed:
    the landing's rows and bytes summed and its longest seconds (False: a _rounds from before those columns)."""
    return (f"WITH r AS ({union}), m AS (SELECT round, k, SUM(v.tables) AS t, SUM(v.done) AS d, SUM(v.seconds) AS s "
            f"FROM r LATERAL VIEW explode(from_json(methods, '{METHODS}')) e AS k, v GROUP BY round, k), "
            "ms AS (SELECT round, to_json(map_from_entries(collect_list(struct(k, named_struct('tables', t, 'done', "
            "d, 'seconds', ROUND(s, 1)))))) AS methods FROM m GROUP BY round) "
            "SELECT r.round, first(r.kind) AS kind, MIN(r.started_at) AS started_at, "
            "ROUND(MAX(unix_micros(r.started_at) / 1e6 + r.seconds) - MIN(unix_micros(r.started_at) / 1e6), 3) "
            "AS seconds, first(r.position_kind) AS position_kind, MAX(r.position) AS position, "
            "CAST(SUM(r.tables) AS INT) AS tables, SUM(r.events) AS events, first(ms.methods) AS methods"
            + (", SUM(r.landed_rows) AS landed_rows, SUM(r.landed_bytes) AS landed_bytes, "
               "MAX(r.landed_seconds) AS landed_seconds" if landed else
               ", CAST(NULL AS BIGINT) AS landed_rows, CAST(NULL AS BIGINT) AS landed_bytes, "
               "CAST(NULL AS DOUBLE) AS landed_seconds")
            + " FROM r LEFT JOIN ms ON ms.round = r.round GROUP BY r.round")


def state_views(session, catalog: str, into: str, schemas) -> list:
    """Each table of silver state the dashboard reads (its FILES' tables but the change log), in every one of the
    silver schemas (unquoted names), made a view in the n:1 schema `into` over all of them: UNION ALL of their rows
    (_rounds: one row a round, _rounds_sql), its table's comment and its columns' (comments.describe of the first
    schema's, in the CREATE: a view's comments go with it). A table some schema lacks is left out (its page too).
    The statements run."""
    from lfc_change_source import comments
    _, d = _rest()
    wanted = set()
    for f in FILES:
        with open(f) as fh:
            wanted |= {t for ds in json.load(fh)["datasets"] for t in d.reads(ds)} - {LOG}
    have = None
    for s in schemas:
        try:
            got = {r[1] for r in session.sql(f"SHOW TABLES IN {d.quoted(catalog)}.{d.quoted(s)}").collect()}
        except Exception as x:   # before the first silver round: no silver schema, no state yet
            if "SCHEMA_NOT_FOUND" not in str(x):
                raise
            got = set()
        have = got if have is None else have & got
    out = []
    for t in sorted(wanted & (have or set())):
        parts = [f"{d.quoted(catalog)}.{d.quoted(s)}.`{t}`" for s in schemas]
        union = " UNION ALL ".join(f"SELECT * FROM {p}" for p in parts)
        about = comments.describe(session, parts[0]) or {"comment": None, "columns": {}}
        cols = list(about["columns"])
        body = (_rounds_sql(union, tuple(cols) == ROUNDS) if t == "_rounds" and tuple(cols) in (ROUNDS, OLD_ROUNDS)
                else union)
        what = ("one row a round over every source: its seconds from the first start to the last end, its tables, "
                "events and each method's seconds summed" if body != union else "every source's rows")
        note = f"{about['comment'] or t} (n:1: {what}, from {len(schemas)} silver schemas: {', '.join(schemas)})"
        col_list = ", ".join(f"`{c}`" + (f" COMMENT '{comments.sq(about['columns'][c])}'" if about["columns"][c]
                                          else "") for c in cols)
        q = (f"CREATE OR REPLACE VIEW {d.quoted(catalog)}.{d.quoted(into)}.`{t}` ({col_list}) "
             f"COMMENT '{comments.sq(note)}' AS {body}")
        session.sql(q).collect()
        out.append(q)
    return out


def over(api, warehouse: str, catalog: str, into: str, schemas, log: str | None = None, routing: str | None = None,
         host: str | None = None, folder: str | None = None) -> str:
    """One dashboard for every source of an n:1 run, on its n:1 schema `into` (unquoted; the run's own, holding its
    n:1 views): each source's silver schema given its comments (commented), their silver state as views in `into`
    (state_views), then the dashboard deployed there over the run's change log (log: its full name, when it isn't
    <into>.cdc_log; routing: as where() takes it). Its URL."""
    import sys

    from lfc_change_source.engine import Warehouse
    _, d = _rest()
    session = Warehouse(warehouse, api)
    try:   # what Genie and a person read: the change log and the routing tables once, on the n:1 schema
        from lfc_change_source import cdc_log
        from lfc_routing import tables
        q = f"{d.quoted(catalog)}.{d.quoted(into)}"
        cdc_log.ensure_comments(session, d.quoted(log) if log else f"{q}.`{LOG}`")
        tables.ensure_comments(session, d.quoted(routing) if routing else q)
    except Exception as x:  # noqa: BLE001
        print(f"dashboard comments on {into} skipped: {type(x).__name__}: {str(x)[:300]}", file=sys.stderr)
    for s in schemas:
        try:   # each silver schema's state tables (the views copy their comments); its silver tables were made with
            # theirs (silver's CREATE), not described again here: a DESCRIBE a table, every source, was most of it
            from . import flowthrough, silver
            q = f"{d.quoted(catalog)}.{d.quoted(s)}"
            silver.ensure_state(session, q)
            flowthrough.ensure_comments(session, q)
            silver.ensure_shared_comments(session, q)
        except Exception as x:  # noqa: BLE001
            if "SCHEMA_NOT_FOUND" not in str(x):   # before the first silver round: no silver schema yet, nothing to say
                print(f"dashboard comments on {s} skipped: {type(x).__name__}: {str(x)[:300]}", file=sys.stderr)
    state_views(session, catalog, into, list(schemas))
    return d.deploy(api, warehouse, catalog, into, FILES, title="FlowThrough", host=host, folder=folder,
                    subfolder="flowthrough", where=where(log, routing))


def deployed(api, catalog: str, me: str) -> dict:
    """{silver schema: dashboard id} of the dashboards deploy() made on `catalog`'s schemas (in user me's flowthrough
    folder; api: an lfc_rest Rest): what a cleanup or a sweep trashes with lfc_rest.dashboard.trash."""
    from lfc_change_source import jobs
    head = f"FlowThrough {catalog}."
    got = jobs.folder_entries(api, f"/Users/{me}/flowthrough")   # none when there's no folder
    # a schema name has no dot: one that does after the head is another catalog's (`<catalog>.x`.s)
    return {n.removeprefix(head): w["resource_id"] for w in got
            if w.get("object_type") == "DASHBOARD" and w.get("resource_id")
            and (n := w.get("path", "").rsplit("/", 1)[-1].removesuffix(".lvdash.json")).startswith(head)
            and "." not in n.removeprefix(head)}


def main(argv=None) -> None:
    import argparse
    ap = argparse.ArgumentParser(description="The FlowThrough dashboard on one silver schema")
    for a in ("profile", "warehouse", "catalog", "schema"):
        ap.add_argument(f"--{a}", required=True)
    ap.add_argument("--log", help="the change log's full name, when it isn't <schema>.cdc_log")
    ap.add_argument("--routing", help="the routing tables' catalog.schema, when it isn't the silver schema")
    ap.add_argument("--host", help="the address its links use (default: the profile's host)")
    a = ap.parse_args(argv)
    lfc_rest, _ = _rest()
    url = deploy(lfc_rest.Rest.connect(a.profile), a.warehouse, a.catalog, a.schema, a.log, a.routing, a.host)
    print(json.dumps({"url": url}))


if __name__ == "__main__":
    main()
