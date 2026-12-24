"""source_file: a source's catalog read where the database runs, kept as one JSON file, for a source no Unity Catalog
connection reaches (a database on a workspace's classic cluster, a VM behind a firewall, a laptop). The side next to
the database runs introspect's own three queries (columns, keys, sizes: sql/, sql/size/) with its own client and
writes the file; a reader anywhere takes from it what a connection would have given: statschema's documents
(documents(), as introspect returns them) and the raw column and key rows (the route's typing:
zerobus_debezium.remote_schema.file_rows).

    doc = source_file.read(run, "cockroachdb", "tpcc", "public")   # run(text) -> [{column: value}], in column order
    text = source_file.dumps(doc)                                     # one JSON object; source_file.loads(text) back
    schema, stats = source_file.documents(doc)

The file is what the catalog was when it was read: a schema change needs it read again (read_at says when).
"""
from __future__ import annotations

import datetime
import json

from . import catalog, introspect

FORMAT = 1   # the file's layout: columns, keys (sql/<engine's>.sql rows, in their columns' order) and sizes (named)


def read(run, engine: str, database: str | None, schema: str, service: str | None = None, now=None) -> dict:
    """The source's catalog for `schema`, every query through run(text) -> rows (each a {column: value} mapping in
    the query's column order; NULL as None): introspect's columns and keys queries and catalog.sizes' chain (a
    refused size view falls back to the catalog one, as through a connection)."""
    if engine not in introspect.ENGINES:
        raise ValueError(f"source_file: engine {engine!r}, one of {', '.join(introspect.ENGINES)}")
    cols_q, keys_q, _ = introspect.ENGINES[engine]
    fill = {"__SCHEMA__": schema}

    def q(f):
        return [list(r.values()) for r in run(catalog.query_text(engine, database, file=f, folder=introspect.SQL,
                                                                 fill=fill))]
    found = catalog.sizes(lambda f: run(catalog.query_text(engine, database, file=f, fill=fill)), engine)
    when = (now or datetime.datetime.now(datetime.timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {"format": FORMAT, "engine": engine, "database": database, "schema": schema, "service": service,
            "read_at": when, "columns": q(cols_q), "keys": q(keys_q), "sizes": [dict(r) for r in found]}


def dumps(doc: dict) -> str:
    """The file's text: one JSON object."""
    return json.dumps(doc, default=str, sort_keys=False) + "\n"


def loads(text: str) -> dict:
    """A file's catalog, its layout checked (FORMAT)."""
    doc = json.loads(text)
    if doc.get("format") != FORMAT or not {"engine", "schema", "columns", "keys"} <= set(doc):
        raise ValueError(f"source_file: not a source catalog file of format {FORMAT}")
    return doc


def documents(doc: dict) -> tuple:
    """(schema, stats): statschema's two documents, as introspect gives them through a connection."""
    return introspect.convert(introspect.raw(doc["columns"], doc["keys"], doc.get("sizes") or [], doc["engine"],
                                             doc["schema"]))
