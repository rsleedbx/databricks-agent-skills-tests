#!/usr/bin/env python3
"""dashboard.py: the routing dashboard (../dashboard/routing.lvdash.json) on one schema's routing tables: the latest
plan, the overrides, every round, introspection runs, and the change capture, snapshot and ingestion runs. Deployed
by lfc-rest's dashboard.deploy (created or updated by name, published), in the FlowThrough dashboard's folder.

    python3 -I dashboard.py --profile <p> --warehouse <id> --catalog <c> --schema <s>
"""
import argparse
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
try:   # installed (pip), else beside this skill in a checkout
    from lfc_rest import dashboard
except ImportError:
    sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-rest", "scripts"))
    from lfc_rest import dashboard

FILE = os.path.join(HERE, "..", "dashboard", "routing.lvdash.json")


def main(argv=None) -> None:
    a = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    for f in ("--profile", "--warehouse", "--catalog", "--schema"):
        a.add_argument(f, required=True)
    x = a.parse_args(argv)
    from databricks.sdk import WorkspaceClient
    print(dashboard.deploy(WorkspaceClient(profile=x.profile), x.warehouse, x.catalog, x.schema, file=FILE,
                           title="FlowThrough routing", subfolder="flowthrough"))


if __name__ == "__main__":
    main()
