"""sources_file: the producer contract's files in a Volume that lfc_fanin.dbz_sources reads, the same from every route
(zerobus_debezium.vm on a VM, route.Route on a classic cluster):

    <volume>/_sources.yaml          each source: its destination prefix (destination = <prefix>.<table>), T, database,
                                    snapshot schema (none: silver is built from the log alone), how silver reads its log
                                    (replays_ns, before) and how its snapshot was taken (snapshot_method)
    <volume>/_schema/schema.yaml    the sources' tables and columns, statschema's canonical form

    text(entries, source_key, note)    the _sources.yaml text
    schema_text(doc)                   a source catalog file's schema.yaml text
    read(api, volume) / write(api, volume, sources, schema)    the files in a Volume (lfc_rest.Rest's Files API)
"""
from __future__ import annotations

SOURCES = "_sources.yaml"
SCHEMA = "_schema/schema.yaml"


def _b(v) -> str:
    return "true" if v else "false"


def text(entries: list, source_key: bool, note: str) -> str:
    """_sources.yaml from entries [{prefix, t_ns, database, snapshot_table (optional), snapshot_shared, replays_ns,
    before, snapshot_method}], one flow-style line a source, under a comment naming who wrote it."""
    rows = []
    for s in entries:
        snap = f'snapshot_table: "{s["snapshot_table"]}", ' if s.get("snapshot_table") else ""
        rows.append(f'  - {{prefix: "{s["prefix"]}", t_ns: {int(s.get("t_ns") or 0)}, database: "{s["database"]}", '
                    f'{snap}snapshot_shared: {_b(s.get("snapshot_shared"))}, '
                    f'replays_ns: {int(s.get("replays_ns") or 0)}, before: {_b(s.get("before"))}, '
                    f'snapshot_method: {s["snapshot_method"]}}}\n')
    return (f"# the sources feeding this silver ({note}): destination = <prefix>.<table>\n"
            f"source_key: {_b(source_key)}\nsources:\n{''.join(rows)}")


def schema_text(doc: dict) -> str:
    """_schema/schema.yaml from a source catalog file (lfc_source_catalog.source_file.loads): its canonical schema,
    dumped as statschema's canonical.write does."""
    import yaml

    from lfc_source_catalog import source_file
    schema = source_file.documents(doc)[0]
    return yaml.safe_dump(schema, sort_keys=False, allow_unicode=True)


def read(api, volume: str) -> list:
    """The sources already in <volume>/_sources.yaml ([] when there is none)."""
    import yaml

    from lfc_rest import not_found
    try:
        return (yaml.safe_load(api.download(f"{volume}/{SOURCES}")) or {}).get("sources") or []
    except Exception as x:  # noqa: BLE001 -- none yet
        if not not_found(x):
            raise
        return []


def write(api, volume: str, sources: str, schema: str) -> None:
    """The producer contract into the Volume: _schema/schema.yaml first, then _sources.yaml (a reader that finds
    the sources finds their schema)."""
    api.upload(f"{volume}/{SCHEMA}", schema.encode())
    api.upload(f"{volume}/{SOURCES}", sources.encode())
