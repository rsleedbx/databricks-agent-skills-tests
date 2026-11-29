"""dashboard: an AI/BI dashboard file (.lvdash.json) on one schema, created or updated by its name and published. A
query can't know the workspace's address, so the file may hold __HOST__, __WSID__ and __DASHBOARD__ (its own id, for
links to its own pages), filled in here. lfc-log-silver's FlowThrough dashboard and lfc-routing's routing dashboard
deploy through it.

    from lfc_rest import dashboard
    dashboard.deploy(w, "<warehouse>", "main", "silver", file="flowthrough.lvdash.json", title="FlowThrough")
"""
from __future__ import annotations


def filled(text: str, host: str, wsid: str, dashboard: str) -> str:
    return text.replace("__HOST__", host.rstrip("/")).replace("__WSID__", wsid).replace("__DASHBOARD__", dashboard)


def deploy(w, warehouse: str, catalog: str, schema: str, file: str, title: str, host: str | None = None,
           folder: str | None = None, subfolder: str = "dashboards") -> str:
    """Created (or updated, by its name and folder) and published: its published URL. file: a dashboard whose queries
    name tables bare (catalog and schema are the dashboard's defaults); title: its name before catalog.schema;
    folder: where it lives (default /Workspace/Users/<me>/<subfolder>)."""
    from databricks.sdk.service.dashboards import Dashboard
    host = (host or w.config.host).rstrip("/")
    wsid = str(w.get_workspace_id())
    name = f"{title} {catalog}.{schema}"
    folder = folder or f"/Workspace/Users/{w.current_user.me().user_name}/{subfolder}"
    w.workspace.mkdirs(folder)
    with open(file) as f:
        text = f.read()
    bare = lambda f: (f or "").removeprefix("/Workspace").rstrip("/")   # with or without the /Workspace prefix
    # the list gives no folder: each one of that name is read for its own
    have = [d for d in w.lakeview.list() if d.display_name == name
            and bare(w.lakeview.get(d.dashboard_id).parent_path) == bare(folder)]

    def put(did: str | None, body: str) -> str:
        d = Dashboard(display_name=name, warehouse_id=warehouse, parent_path=folder, serialized_dashboard=body)
        # the queries name tables bare: catalog and schema come from the dashboard's defaults
        q = {"dataset_catalog": catalog, "dataset_schema": schema}
        if did:
            return w.api_client.do("PATCH", f"/api/2.0/lakeview/dashboards/{did}", query=q,
                                   body={"display_name": name, "warehouse_id": warehouse, "serialized_dashboard": body})["dashboard_id"]
        return w.api_client.do("POST", "/api/2.0/lakeview/dashboards", query=q, body=d.as_dict())["dashboard_id"]

    did = put(have[0].dashboard_id if have else None, filled(text, host, wsid, "__DASHBOARD__"))
    put(did, filled(text, host, wsid, did))   # its own id, now known, in the Raw CDC link
    w.lakeview.publish(did, warehouse_id=warehouse, embed_credentials=False)
    return f"{host}/dashboardsv3/{did}/published?o={wsid}"
