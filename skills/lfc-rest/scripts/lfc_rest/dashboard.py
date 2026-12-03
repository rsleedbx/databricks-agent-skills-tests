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
# a FROM that isn't a table's: EXTRACT(HOUR FROM x), TRIM(BOTH FROM x), IS DISTINCT FROM x
_NOT_READ = re.compile(r"(\b(EXTRACT|TRIM|SUBSTRING|OVERLAY|POSITION)\s*\([^()]*|\bDISTINCT\s+)$", re.IGNORECASE)
_LITERAL = re.compile(r"'(?:[^'\\]|\\.)*'")
_CTE = re.compile(r"(?:\bWITH|,)\s*(`[^`]+`|[A-Za-z_]\w*)\s+AS\s*\(", re.IGNORECASE)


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


def _lines(ds: dict) -> list:
    return list(ds.get("queryLines") or [ds.get("query", "")])


def _tables(line: str, ctes: set) -> list:
    """The bare-table matches on a line: string literals blanked first (same length), CTE names and a function's or
    DISTINCT's FROM left out."""
    text = _LITERAL.sub(lambda m: " " * len(m.group(0)), line)
    return [m for m in _READ.finditer(text) if m.group(3).strip("`") not in ctes
            and not (m.group(1).upper() == "FROM" and _NOT_READ.search(text[:m.start()]))]


def reads(ds: dict) -> set:
    """The bare tables a dataset's query reads (FROM / JOIN), without backticks."""
    ctes = {m.group(1).strip("`") for m in _CTE.finditer(" ".join(_lines(ds)))}
    return {m.group(3).strip("`") for line in _lines(ds) for m in _tables(line, ctes)}


def parts(name: str) -> list:
    """A qualified name's parts, split on the dots outside backticks, without them: `a.b`.c -> ["a.b", "c"]."""
    return [x.strip("`") for x in re.findall(r"`[^`]*`|[^.`]+", name)]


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
        if reads(ds) & set(where):   # each line on its own: Lakeview joins them as they are
            ctes = {m.group(1).strip("`") for m in _CTE.finditer(" ".join(_lines(ds)))}

            def put(line: str) -> str:
                for m in reversed(_tables(line, ctes)):
                    t = m.group(3).strip("`")
                    if t in where:
                        line = line[:m.start(3)] + where[t] + line[m.end(3):]
                return line
            ds = {**{k: v for k, v in ds.items() if k != "query"}, "queryLines": [put(x) for x in _lines(ds)]}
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
    if not wsid:   # every link carries it
        raise RuntimeError("no workspace id in the metastore assignment (this workspace has no metastore?)")
    name = f"{title} {catalog}.{schema}"
    folder = folder or f"/Workspace/Users/{api.me()['userName']}/{subfolder}"
    api.post("/api/2.0/workspace/mkdirs", {"path": folder})   # the repo's bin/workspace_files.py isn't packaged
    docs = []
    for f in [files] if isinstance(files, str) else files:
        with open(f) as fh:
            docs.append(json.load(fh))
    full = lambda t: ".".join(parts(t)) if len(parts(t)) > 1 else f"{catalog}.{schema}.{t}"   # noqa: E731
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


def trash(api, url: str) -> None:
    """The dashboard of a URL deploy() returned (or its id) moved to the trash."""
    from . import Rest
    did = url.split("/dashboardsv3/")[1].split("/")[0] if "/dashboardsv3/" in url else url
    Rest.of(api).delete(f"/api/2.0/lakeview/dashboards/{did}")
