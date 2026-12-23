"""snapshot-intake.py: each source's snapshot into the snapshot contract (lfc-change-source intake.py), for silver.

  table  the tables a query-based pipeline wrote (qbc.py) in <catalog>.<schema>: used as they are, rows counted
  files  the export in the run's Volume, <volume>/<table>/<prefix>/, copied once into <catalog>.<schema>.<table>,
         each column typed as the canonical schema says (canonical_sql: lfc_medallion's types, Debezium's encodings)
  remote_query  each source table read once through --connection's remote_query on the warehouse, typed the same
         way (a replay read: the change capture runs first)

One --source a source: <prefix>=<catalog>.<schema>=<its canonical schema.yaml>, and for remote_query
=<its database>.<its schema>. Every table prints a line as it lands
(one at a time), and --out gets _snapshot.tsv: table, prefix, "table", rows, snapshot table (silver loads the tables
with rows). files with --shared <catalog>.<schema>: one table a source table there for every source (intake.shared_files,
_source the prefix), not one a source; the sources' schemas must have the same tables and columns.

    python3 -I snapshot-intake.py --profile <p> --warehouse <id> --mode files --volume /Volumes/c/s/snapshot \\
      --format csv --csv '{"nullValue": "\\\\N"}' --source pg1=c.s_snap1=schema-1.yaml --out _snapshot.tsv
"""
from __future__ import annotations

import argparse
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from canonical_sql import TEMPORAL, ctype, spark_type  # noqa: E402  (also puts lfc-change-source on sys.path)
from lfc_change_source import intake  # noqa: E402
from lfc_source_contract.jdbc import ident  # noqa: E402


def columns(cols: list) -> list:
    """Canonical columns as intake's: name, Databricks type, temporal kind, precision, default."""
    return [{"name": c["name"], "type": spark_type(c), "kind": ctype(c) if ctype(c) in TEMPORAL else None,
             "precision": c.get("precision"), "default": c.get("default")} for c in cols]


def source_of(spec: str, rq: bool = True) -> tuple:
    """A --source: (prefix, target, schema.yaml, (database, schema)); for remote_query the last "=" part names the
    source's database and schema (split at its last dot; a part with "/" is the yaml path's), so the yaml path may hold
    "=" in every mode. (db, schema) is () when not given or a part is empty."""
    src = ()
    if rq and spec.count("=") >= 3 and "/" not in spec.rsplit("=", 1)[1]:
        spec, last = spec.rsplit("=", 1)
        db, _, sch = last.rpartition(".")
        src = (db, sch) if db and sch else ()
    prefix, target, schema_yaml = spec.split("=", 2)
    return prefix, target, schema_yaml, src


def shared(wh, a, opts: dict) -> list:
    """--shared: one table a source table in a.shared for every --source (intake.shared_files over
    <volume>/<table>/, _source each file's folder, the prefix); _snapshot.tsv's lines, one a source a table. --replace:
    the one --source's rows in those tables replaced by its files there (intake.replace_source), the others' kept."""
    import yaml
    specs = [source_of(x, False) for x in a.source]
    tables = []
    for prefix, _, schema_yaml, _ in specs:
        with open(schema_yaml) as f:
            tables.append({t["name"]: t["columns"] for t in yaml.safe_load(f)["tables"]})
    if any(t != tables[0] for t in tables[1:]):
        raise SystemExit("--shared: the sources' schemas differ (tables or columns); one snapshot table a source then")
    lines = []
    for t, cols in tables[0].items():
        if a.replace:
            p = specs[0][0]
            got = intake.replace_source(wh, f"{a.volume}/{t}", a.format, f"{a.shared}.{t}", columns(cols), p, opts,
                                        a.binhex)
            print(json.dumps({"source": p, **got}), flush=True)
            lines.append(f"{t}\t{p}\ttable\t{got['rows']}\t{got['table']}\n")
            continue
        got = intake.shared_files(wh, f"{a.volume}/{t}", a.format, f"{a.shared}.{t}", columns(cols), opts, a.binhex,
                                  [p for p, *_ in specs])
        print(json.dumps({"source": "*", **got}), flush=True)
        lines += [f"{t}\t{p}\ttable\t{got['by'].get(p, 0)}\t{got['table']}\n" for p, *_ in specs]
    return lines


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description="Each source's snapshot into the snapshot contract's tables")
    ap.add_argument("--profile", required=True)
    ap.add_argument("--warehouse", required=True)
    ap.add_argument("--mode", choices=["table", "files", "remote_query"], required=True)
    ap.add_argument("--connection", help="remote_query: the UC connection to the source")
    ap.add_argument("--quote", choices=["double", "backtick"], default="double",
                    help="remote_query: how the source quotes a name (MySQL: backtick)")
    ap.add_argument("--db-option", default="database",
                    help="remote_query: the argument the database goes in (Oracle: service_name, its PDB)")
    ap.add_argument("--volume", help="files: the Volume with <table>/<prefix>/")
    ap.add_argument("--format", default="parquet", help="files: parquet or csv")
    ap.add_argument("--csv", default="{}", help="files: read_files options for CSV, JSON")
    ap.add_argument("--binhex", action="store_true", help="files: binary as hex text")
    ap.add_argument("--source", action="append", required=True, help="<prefix>=<catalog>.<schema>=<schema.yaml>[=<database>.<schema>] (remote_query: an absolute "
                    "schema.yaml path)")
    ap.add_argument("--shared", help="files: <catalog>.<schema> for one table a source table, every source's rows in it")
    ap.add_argument("--replace", action="store_true",
                    help="with --shared and one --source: its rows replaced by its files (a reload), the others kept")
    ap.add_argument("--out", required=True, help="_snapshot.tsv to write")
    a = ap.parse_args(argv)
    rq = a.mode == "remote_query"
    if a.shared and a.mode != "files":
        ap.error("--shared takes --mode files")
    if a.replace and (not a.shared or len(a.source) != 1):
        ap.error("--replace takes --shared and one --source")
    if rq and (not a.connection or not all(source_of(x)[3] for x in a.source)):
        ap.error("--mode remote_query takes --connection and --source <prefix>=<c>.<s>=<schema.yaml>=<db>.<schema>")
    import yaml
    from databricks.sdk import WorkspaceClient
    from lfc_change_source.engine import Warehouse
    wh = Warehouse(a.warehouse, WorkspaceClient(profile=a.profile))
    opts = {"header": "true", **json.loads(a.csv)} if a.format == "csv" else json.loads(a.csv)
    lines = []
    if a.shared:
        a.source, lines = [], shared(wh, a, opts)
    if a.mode == "table":   # every source's tables there already: their rows counted together (intake.tables)
        specs = []
        for spec in a.source:
            prefix, target, schema_yaml, _ = source_of(spec, rq)
            with open(schema_yaml) as f:
                specs += [(prefix, t, f"{target}.{t}") for t in (x["name"] for x in yaml.safe_load(f)["tables"])]
        for (prefix, t, _), got in zip(specs, intake.tables(wh, [n for _, _, n in specs])):
            print(json.dumps({"source": prefix, **got}), flush=True)
            lines.append(f"{t}\t{prefix}\ttable\t{got['rows']}\t{got['table']}\n")
        a.source = []
    for spec in a.source:
        prefix, target, schema_yaml, src = source_of(spec, rq)
        database, src_schema = src or ("", "")
        with open(schema_yaml) as f:
            tables = {t["name"]: t["columns"] for t in yaml.safe_load(f)["tables"]}
        for t, cols in tables.items():
            name = f"{target}.{t}"
            if a.mode == "table":
                got = intake.table(wh, name)
            elif a.mode == "remote_query":
                qi = ident if a.quote == "double" else (lambda x: "`" + str(x).replace("`", "``") + "`")
                got = intake.remote_query(wh, a.connection, database, f'{qi(src_schema)}.{qi(t)}', name,
                                          columns(cols), a.db_option)
            else:
                got = intake.files(wh, f"{a.volume}/{t}/{prefix}", a.format, name, columns(cols), opts, a.binhex)
            print(json.dumps({"source": prefix, **got}), flush=True)
            lines.append(f"{t}\t{prefix}\ttable\t{got['rows']}\t{got['table']}\n")
    with open(a.out, "w") as f:
        f.writelines(lines)


if __name__ == "__main__":
    main()
