"""dashboard: the FlowThrough dashboard on one silver schema, one dashboard whatever ran: CDC coming in, each table's
snapshot and route, with links to its raw CDC, raw snapshot and silver (lvdash/flowthrough.lvdash.json), and the
routing plan, decisions, rounds and runs (lvdash/routing.lvdash.json). A page whose tables aren't there is left out:
a run without lfc-routing's tables has the FlowThrough pages only. Every run can deploy it (each(), after its first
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
    _, d = _rest()
    try:   # what Genie and a person read about each column; a dashboard deploys without them
        from lfc_change_source.engine import Warehouse
        commented(Warehouse(warehouse, api), catalog, schema, log, routing)
    except Exception as x:  # noqa: BLE001
        import sys
        print(f"dashboard comments skipped: {type(x).__name__}: {str(x)[:300]}", file=sys.stderr)
    return d.deploy(api, warehouse, catalog, schema, FILES, title="FlowThrough", host=host, folder=folder,
                    subfolder="flowthrough", where=where(log, routing))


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
