"""dashboard: the FlowThrough dashboard (lvdash/flowthrough.lvdash.json, in this package) on one schema: CDC coming in, each table's
snapshot and route, with links to its raw CDC, raw snapshot and silver. A query can't know the workspace's address,
so the file holds __HOST__, __WSID__ and __DASHBOARD__ (its own id, for the Raw CDC page's link), filled in here.

    python3 -I dashboard.py --profile <p> --warehouse <id> --catalog <c> --schema <s> [--host https://<vanity host>]
"""
from __future__ import annotations

import json
import os

FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "lvdash", "flowthrough.lvdash.json")


def deploy(w, warehouse: str, catalog: str, schema: str, host: str | None = None, folder: str | None = None) -> str:
    """FlowThrough's dashboard on catalog.schema (lfc-rest dashboard.deploy, in the flowthrough folder): its URL."""
    try:   # installed (pip), else beside this skill in a checkout
        from lfc_rest import dashboard
    except ImportError:
        import sys
        sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "lfc-rest", "scripts"))
        from lfc_rest import dashboard
    return dashboard.deploy(w, warehouse, catalog, schema, file=FILE, title="FlowThrough", host=host, folder=folder,
                            subfolder="flowthrough")


def main(argv=None) -> None:
    import argparse
    ap = argparse.ArgumentParser(description="The FlowThrough dashboard on one schema")
    for a in ("profile", "warehouse", "catalog", "schema"):
        ap.add_argument(f"--{a}", required=True)
    ap.add_argument("--host", help="the address its links use (default: the profile's host)")
    a = ap.parse_args(argv)
    from databricks.sdk import WorkspaceClient
    print(json.dumps({"url": deploy(WorkspaceClient(profile=a.profile), a.warehouse, a.catalog, a.schema, a.host)}))


if __name__ == "__main__":
    main()
