"""dashboard: an AI/BI dashboard from one or more .lvdash.json files (their datasets and pages together), on one schema,
created or updated by its name and published. A query can't know the workspace's address, so a file may hold
__HOST__, __WSID__ and __DASHBOARD__ (its own id, for links to its own pages), filled in here. Its queries name tables
bare (the dashboard's catalog and schema); `where` puts one elsewhere, and a page that reads a table that isn't there
is left out (a run without routing tables gets no routing pages). lfc-log-silver's FlowThrough dashboard deploys
through it.

    from lfc_rest import Rest, dashboard
    dashboard.deploy(Rest.connect("p"), "<warehouse>", "main", "silver", ["flowthrough.lvdash.json"],
                     title="FlowThrough", where={"cdc_log": "`main`.`bronze`.`cdc_log`"})
"""
from __future__ import annotations

import json
import re

# a bare table after FROM or JOIN: not a subquery, a function (IDENTIFIER(...)) or a qualified name
_READ = re.compile(r"\b(FROM|JOIN)(\s+)(`[^`.]+`|[A-Za-z_]\w*)(?![\w.(`])", re.IGNORECASE)


def filled(text: str, host: str, wsid: str, dashboard: str) -> str:
    return text.replace("__HOST__", host.rstrip("/")).replace("__WSID__", wsid).replace("__DASHBOARD__", dashboard)


def merged(docs: list) -> dict:
    """One dashboard from several (dicts): their datasets and pages in order, the first one's uiSettings. A dataset or
    page name in two of them is a ValueError (a widget names its dataset, a link its page)."""
    out: dict = {"datasets": [], "pages": []}
    for d in docs:
        for k in ("datasets", "pages"):
            twice = sorted({x["name"] for x in out[k]} & {x["name"] for x in d.get(k, [])})
            if twice:
                raise ValueError(f"{k} {twice} in two dashboard files")
            out[k] += d.get(k, [])
        if "uiSettings" in d and "uiSettings" not in out:
            out["uiSettings"] = d["uiSettings"]
    return out


def _query(ds: dict) -> str:
    return " ".join(ds.get("queryLines") or [ds.get("query", "")])


def reads(ds: dict) -> set:
    """The bare tables a dataset's query reads (FROM / JOIN), without backticks."""
    return {m.group(3).strip("`") for m in _READ.finditer(_query(ds))}


def placed(doc: dict, where: dict | None, there) -> tuple[dict, list]:
    """doc with each bare table in `where` ({name: its full name}) read from there, and without the datasets that
    read a table that isn't there (there(name): called with the bare name or the full one) and the pages that use
    them: (the doc, the names of the pages left out)."""
    where = where or {}
    seen: dict = {}

    def ok(t: str) -> bool:
        if t not in seen:
            seen[t] = bool(there(where.get(t, t)))
        return seen[t]

    datasets, gone = [], set()
    for ds in doc["datasets"]:
        if not all(ok(t) for t in reads(ds)):
            gone.add(ds["name"])
            continue
        if reads(ds) & set(where):
            q = _READ.sub(lambda m: m.group(1) + m.group(2) + where.get(m.group(3).strip("`"), m.group(3)), _query(ds))
            ds = {**{k: v for k, v in ds.items() if k != "query"}, "queryLines": [q]}
        datasets.append(ds)

    def uses(p: dict) -> set:
        return {q["query"]["datasetName"] for x in p["layout"] for q in x["widget"].get("queries", [])
                if "datasetName" in q.get("query", {})}
    out = [p["name"] for p in doc["pages"] if uses(p) & gone]
    return {**doc, "datasets": datasets, "pages": [p for p in doc["pages"] if p["name"] not in out]}, out


def deploy(api, warehouse: str, catalog: str, schema: str, files, title: str, host: str | None = None,
           folder: str | None = None, subfolder: str = "dashboards", where: dict | None = None) -> str:
    """Created (or updated, by its name and folder) and published: its published URL. api: an lfc_rest Rest (or a
    signed-in WorkspaceClient); files: one .lvdash.json path or several, deployed as one (merged); title: its name
    before catalog.schema; where: {bare table: full name} for the tables kept elsewhere (placed); folder: where it
    lives (default /Workspace/Users/<me>/<subfolder>)."""
    from . import Rest, uc
    api = Rest.of(api)
    host = (host or api.host).rstrip("/")
    wsid = uc.workspace_id(api)
    name = f"{title} {catalog}.{schema}"
    folder = folder or f"/Workspace/Users/{api.me()['userName']}/{subfolder}"
    api.post("/api/2.0/workspace/mkdirs", {"path": folder})   # the repo's bin/workspace_files.py isn't packaged
    docs = []
    for f in [files] if isinstance(files, str) else files:
        with open(f) as fh:
            docs.append(json.load(fh))
    full = lambda t: t.replace("`", "") if "." in t else f"{catalog}.{schema}.{t}"   # noqa: E731
    text = json.dumps(placed(merged(docs), where, lambda t: uc.table_exists(api, full(t)))[0], indent=1)
    bare = lambda f: (f or "").removeprefix("/Workspace").rstrip("/")   # noqa: E731  with or without /Workspace
    # the list gives no folder: each one of that name is read for its own
    have = [d for d in api.pages("/api/2.0/lakeview/dashboards", "dashboards", page_size=100)
            if d.get("display_name") == name
            and bare(api.get(f"/api/2.0/lakeview/dashboards/{d['dashboard_id']}").get("parent_path")) == bare(folder)]
    q = {"dataset_catalog": catalog, "dataset_schema": schema}   # what a bare table name is read in

    def put(did: str | None, body: str) -> str:
        d = {"display_name": name, "warehouse_id": warehouse, "serialized_dashboard": body}
        if did:
            return api.patch(f"/api/2.0/lakeview/dashboards/{did}", d, **q)["dashboard_id"]
        return api.post("/api/2.0/lakeview/dashboards", {**d, "parent_path": folder}, **q)["dashboard_id"]

    did = put(have[0]["dashboard_id"] if have else None, filled(text, host, wsid, "__DASHBOARD__"))
    put(did, filled(text, host, wsid, did))   # its own id, now known, in the links to its pages
    api.post(f"/api/2.0/lakeview/dashboards/{did}/published", {"warehouse_id": warehouse, "embed_credentials": False})
    return f"{host}/dashboardsv3/{did}/published?o={wsid}"
