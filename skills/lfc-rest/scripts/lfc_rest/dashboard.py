"""dashboard: an AI/BI dashboard from one or more .lvdash.json files (their datasets and pages together), on one schema,
created or updated by its name and published. A query can't know the workspace's address, so a file may hold
__HOST__, __WSID__ and __DASHBOARD__ (its own id, for links to its own pages), filled in here. A query names each
table it reads as __TABLE_<name>__: the bare name (the dashboard's catalog and schema) unless `where` puts it
elsewhere, and a page that reads a table that isn't there is left out (a run without routing tables gets no routing
pages), with the pages that link to it. No SQL is parsed. lfc-log-silver's FlowThrough dashboard deploys through it.

    from lfc_rest import Rest, dashboard
    dashboard.deploy(Rest.connect("p"), "<warehouse>", "main", "silver", ["flowthrough.lvdash.json"],
                     title="FlowThrough", where={"cdc_log": "`main`.`bronze`.`cdc_log`"})
"""
from __future__ import annotations

import json
import os
import re

TABLE = re.compile(r"__TABLE_(\w+?)__(?![A-Za-z0-9])")   # a table a query reads: __TABLE_<name>__


def filled(text: str, host: str, wsid: str, dashboard: str) -> str:
    return text.replace("__HOST__", host.rstrip("/")).replace("__WSID__", wsid).replace("__DASHBOARD__", dashboard)


def merged(docs: list) -> dict:
    """One dashboard from several (dicts): their datasets and pages in order, the first one's uiSettings. A dataset or
    page or widget name in two of them is a ValueError (a widget names its dataset, a link its page)."""
    out: dict = {"datasets": [], "pages": []}
    for d in docs:
        widgets = lambda doc: {w["widget"]["name"] for p in doc.get("pages", []) for w in p["layout"]}   # noqa: E731
        for k, names in (("datasets", lambda x: {y["name"] for y in x.get("datasets", [])}),
                         ("pages", lambda x: {y["name"] for y in x.get("pages", [])}), ("widgets", widgets)):
            twice = sorted(names(out) & names(d))
            if twice:
                raise ValueError(f"{k} {twice} in two dashboard files")
        for k in ("datasets", "pages"):
            out[k] += d.get(k, [])
        if "uiSettings" in d and "uiSettings" not in out:
            out["uiSettings"] = d["uiSettings"]
    return out


def _query(ds: dict) -> str:
    """A dataset's query as Lakeview runs it: its queryLines joined as they are."""
    return "".join(ds.get("queryLines") or [ds.get("query", "")])


def reads(ds: dict) -> set:
    """The tables a dataset's query reads (its __TABLE_<name>__ names)."""
    return set(TABLE.findall(_query(ds)))


def quoted(name: str) -> str:
    """A qualified name quoted part by part (a backtick in a part doubled): c-1.s -> `c-1`.`s`."""
    return ".".join("`" + x.replace("`", "``") + "`" for x in parts(name))


def parts(name: str) -> list:
    """A qualified name's parts, split on the dots outside backticks, unquoted (a doubled backtick is one):
    `a.b`.c -> ["a.b", "c"]."""
    return [x[1:-1].replace("``", "`") if x.startswith("`") else x for x in re.findall(r"`(?:[^`]|``)*`|[^.`]+", name)]


def placed(doc: dict, where: dict | None, there) -> tuple[dict, list]:
    """doc with each __TABLE_<name>__ read from `where` ({name: its full name}), else bare, and without the datasets that
    read a table that isn't there (there(name): called with the bare name or the full one), the pages that use them,
    and the datasets and pages that link to a page left out (/pages/<name>): (the doc, the pages left out)."""
    where = where or {}
    seen: dict = {}

    def ok(t: str) -> bool:
        if t not in seen:
            seen[t] = bool(there(where.get(t, t)))
        return seen[t]

    def uses(p: dict) -> set:
        return {q["query"]["datasetName"] for x in p["layout"] for q in x["widget"].get("queries", [])
                if "datasetName" in q.get("query", {})}

    gone = {ds["name"] for ds in doc["datasets"] if not all(ok(t) for t in reads(ds))}
    while True:   # a page left out takes the datasets that link to it, and so their pages
        out = {p["name"] for p in doc["pages"] if uses(p) & gone}
        more = {ds["name"] for ds in doc["datasets"] if ds["name"] not in gone
                and any(re.search(rf"/pages/{re.escape(n)}(?![A-Za-z0-9_])", _query(ds)) for n in out)}
        if not more:
            break
        gone |= more
    datasets = []
    for ds in doc["datasets"]:
        if ds["name"] in gone:
            continue
        if reads(ds):
            put = lambda m: where.get(m.group(1), f"`{m.group(1)}`")   # noqa: E731
            lines = [TABLE.sub(put, x) for x in ds.get("queryLines") or [ds.get("query", "")]]
            if TABLE.search("".join(lines)):   # a name split across lines: the query as one line
                lines = [TABLE.sub(put, "".join(lines))]
            ds = {**{k: v for k, v in ds.items() if k != "query"}, "queryLines": lines}
        datasets.append(ds)
    left = [p["name"] for p in doc["pages"] if p["name"] in out]
    return {**doc, "datasets": datasets, "pages": [p for p in doc["pages"] if p["name"] not in out]}, left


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
    if not wsid:   # every link carries it
        raise RuntimeError("no workspace id in the metastore assignment (this workspace has no metastore?)")
    name = f"{title} {catalog}.{schema}"
    folder = folder or f"/Workspace/Users/{api.me()['userName']}/{subfolder}"
    api.post("/api/2.0/workspace/mkdirs", {"path": folder})   # the repo's workspace-files helper (in bin/, not a package) isn't importable here
    docs = []
    for f in [files] if isinstance(files, (str, os.PathLike)) else files:
        with open(f) as fh:
            docs.append(json.load(fh))
    full = lambda t: ".".join(parts(t)) if len(parts(t)) > 1 else f"{catalog}.{schema}.{t}"   # noqa: E731
    doc, left = placed(merged(docs), where, lambda t: uc.table_exists(api, full(t)))
    if not doc["pages"]:   # not deployed: a caller tries again once the tables are there
        raise RuntimeError(f"no page has its tables in {catalog}.{schema} (left out: {', '.join(left)})")
    text = json.dumps(doc, indent=1)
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

    # an existing one: its id is known, one update; a new one: made, then its own id filled into its links
    did = have[0]["dashboard_id"] if have else put(None, filled(text, host, wsid, "__DASHBOARD__"))
    try:
        put(did, filled(text, host, wsid, did))
        api.post(f"/api/2.0/lakeview/dashboards/{did}/published", {"warehouse_id": warehouse, "embed_credentials": False})
    except Exception:
        if not have:   # made by this call and not finished: no caller has its URL to remove it
            try:
                trash(api, did)
            except Exception as x:  # noqa: BLE001 -- the deploy's own error is the one raised
                import sys
                print(f"dashboard {did}: not trashed after a failed deploy: {x}", file=sys.stderr)
        raise
    return f"{host}/dashboardsv3/{did}/published?o={wsid}"


def trash(api, url: str) -> None:
    """The dashboard of a URL deploy() returned (or its id) moved to the trash."""
    from . import Rest
    did = url.split("/dashboardsv3/")[1].split("/")[0] if "/dashboardsv3/" in url else url
    Rest.of(api).delete(f"/api/2.0/lakeview/dashboards/{did}")
