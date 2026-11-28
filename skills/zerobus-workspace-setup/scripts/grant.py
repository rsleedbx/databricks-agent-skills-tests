#!/usr/bin/env python3
"""grant.py [--profile P] --table <catalog.schema.table> --sp <application id> [--apply]: grant a service principal
what a Zerobus producer needs, directly on each securable: USE CATALOG, USE SCHEMA, and SELECT and MODIFY on the table
(inherited grants may not satisfy the table-scoped token: error 4024). Run as the table's owner or someone with MANAGE.
Prints the plan; changes nothing without --apply. Uses the Unity Catalog REST API, so no SQL warehouse is needed.

    from grant import main; main(["--table", "c.s.t", "--sp", "<application id>", "--apply"], api=api)
"""
from __future__ import annotations

import argparse
import sys

from zerobus_setup import add_grants, connect, grants, service_principal


def main(argv=None, api=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--profile", default=None)
    ap.add_argument("--table", default="")
    ap.add_argument("--sp", default="")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args(argv)
    if not (a.table and a.sp):
        print("--table and --sp are required")
        return 2
    parts = a.table.split(".", 2)
    if len(parts) != 3 or not all(parts):
        print("--table must be catalog.schema.table")
        return 2
    cat, sch, tbl = parts
    api = connect(a.profile, api)
    needs = [("catalog", cat, ["USE_CATALOG"]), ("schema", f"{cat}.{sch}", ["USE_SCHEMA"]),
             ("table", a.table, ["SELECT", "MODIFY"])]
    for kind, name, privs in needs:
        have = grants(api, kind, name, a.sp)
        covered = "ALL_PRIVILEGES" in have
        add = [p for p in privs if p not in have and not covered]
        if not add:
            print(f"{kind:<7} {name:<50} already: {','.join(have)}")
            continue
        print(f"{kind:<7} {name:<50} grant: {' '.join(add)}")
        if not a.apply:
            continue
        try:
            add_grants(api, kind, name, a.sp, add)
            print("        done")
        except Exception:  # noqa: BLE001  the API's refusal is the answer
            print("        refused: run as the owner, or with MANAGE")
    host = api.host
    print(f"LINK table {a.table} (Permissions tab): {host}/explore/data/{cat}/{sch}/{tbl}")
    sp = service_principal(api, f'applicationId eq "{a.sp}"')
    if sp.get("id"):
        print(f"LINK service principal {a.sp}: {host}/settings/workspace/identity-and-access/service-principals/{sp['id']}")
    if not a.apply:
        print("plan only: run again with --apply")
    return 0


if __name__ == "__main__":
    sys.exit(main())
