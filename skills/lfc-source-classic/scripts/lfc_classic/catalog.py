"""catalog: the source catalog file (lfc_source_catalog.source_file) of a database on the classic cluster, read with the
engine's own client on the driver (no UC connection reaches it there) and put in a Volume, where a route reads it
(zerobus_debezium.route --source-catalog: the columns, keys and introspection a connection would have given).

    with cluster.Shell(api, cid) as sh:
        doc = catalog.write(api, sh, engines.get("cockroachdb"), "tpcc", "public",
                            "/Volumes/c/s/io/cockroachdb/catalog/tpcc.public.json")

The file is the catalog when it was read (read_at): after a schema change, write it again.
"""
from __future__ import annotations

import json

NULL = "NULL"   # a client printing NULL as text: None, as a connection gives it (a default written NULL is none too)
KEEP = 200_000_000   # characters of a query's output kept (Shell.run keeps the last keep; its default cuts a catalog)


def rows(out: str) -> list[dict]:
    """A query's rows from the client's JSON output (one array of {column: value}); NULL (null, or the text) as
    None."""
    text = out.strip()
    if not text:
        return []
    got = json.loads(text)
    return [{k: (None if v is None or v == NULL else v) for k, v in r.items()} for r in got]


def runner(sh, engine, database: str):
    """run(text) -> rows for source_file.read: each query through the engine's client on the driver, in database; a
    refusal raised with the client's words (catalog.sizes falls back on a refused size view)."""
    def run(text: str) -> list[dict]:
        rc, out, err = sh.run(engine.sql(text, fmt="json", database=database), keep=KEEP)
        if rc:
            raise RuntimeError((err.strip() or out.strip())[-400:] or f"exit {rc}")
        if len(out) >= KEEP:
            raise RuntimeError(f"a catalog query's output reached {KEEP} characters and was cut: read fewer tables")
        return rows(out)
    return run


def read(sh, engine, database: str, schema: str) -> dict:
    """The catalog file's content for schema in database."""
    from lfc_source_catalog import source_file
    return source_file.read(runner(sh, engine, database), engine.name, database, schema)


def write(api, sh, engine, database: str, schema: str, path: str) -> dict:
    """The catalog read and put at path (a /Volumes/... file, through the Files API): {path, tables, read_at}."""
    from lfc_source_catalog import source_file
    doc = read(sh, engine, database, schema)
    api.upload(path, source_file.dumps(doc).encode())
    return {"path": path, "tables": len({r[0] for r in doc["columns"]}), "read_at": doc["read_at"]}
