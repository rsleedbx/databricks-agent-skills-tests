#!/usr/bin/env python3
"""schema.py <catalog>.<schema> [--profile <name>] [--warehouse <id>] [--tables t1,t2] > columns.tsv
Every column of every table in a Unity Catalog schema, as TSV with a header: table, column, type, position.
Run it on the Lakeflow Connect destination schema and on the Fivetran one (Fivetran lands in the same metastore, or
export its information_schema the same way), then compare them with schema-diff.py.
"""
from __future__ import annotations

import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from lfc_meta_ads import Fail, Sql, connect, ident, parser, run_main


def _main(argv, api):
    p = parser(__doc__, "schema.py")
    p.add_argument("fq")
    p.add_argument("--warehouse", default="")
    p.add_argument("--tables", default="")
    a = p.parse_args(argv)
    usage = __doc__
    if not re.fullmatch(r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+", a.fq):
        raise Fail(f"want <catalog>.<schema>: {a.fq}", 2, usage)
    if a.tables and not re.fullmatch(r"[a-z0-9_,]+", a.tables):
        raise Fail("--tables: comma-separated names", 2, usage)
    cat, sch = a.fq.split(".", 1)
    names = "'" + "','".join(a.tables.split(",")) + "'" if a.tables else ""
    table_filter = f"AND table_name IN ({names})" if names else ""
    print("table\tcolumn\ttype\tposition")
    api = api or connect(a.profile)
    for row in Sql(api, a.warehouse).rows(
            f"SELECT table_name, column_name, full_data_type, ordinal_position FROM {ident(cat)}.information_schema.columns "
            f"WHERE table_schema = '{sch}' {table_filter} AND table_name NOT LIKE '\\_\\_%' "
            f"AND table_name NOT LIKE 'event\\_log\\_%' ORDER BY table_name, ordinal_position"):
        print("\t".join(row))
    return 0


def main(argv=None, api=None) -> int:
    return run_main(__doc__, _main, argv, api)


if __name__ == "__main__":
    sys.exit(main())
