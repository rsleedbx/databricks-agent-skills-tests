"""source_schema: a module's tables as its sources have them, for the checks that compare the lakehouse with them.

A pack names a schema.yaml (`schema: schema.yaml`, beside its pack.yaml: a customer's own, as lfc-source-catalog reads
it from their database) or, without one, its model is a TPC model that lfc-source-datagen builds, and the schema is the
one datagen builds (for TPC-H the spec's DDL: CHAR columns, the spec's column order). datagen is needed only then:
install lfc-lakehouse-builder[source].
"""
from __future__ import annotations

import yaml


def tables(p: dict) -> list[dict]:
    """The pack's source tables (statschema's format): its schema file's, else the ones datagen builds."""
    if p.get("schema_path"):
        with open(p["schema_path"]) as fh:
            return (yaml.safe_load(fh) or {}).get("tables") or []
    try:
        from lfc_source_datagen.sources import model_schema
    except ImportError as e:
        raise ImportError(f"pack {p.get('name')}: its sources' schema is the one lfc-source-datagen builds for "
                          f"model {p['model']}: install lfc-lakehouse-builder[source], or give the pack a schema: "
                          "file (lfc-source-catalog reads one from a database)") from e
    return yaml.safe_load(model_schema(p["model"], 1))["tables"]


def columns(p: dict) -> dict[str, list[dict]]:
    """Each table's columns (name, type, scale), in the source's order."""
    return {t["name"]: [{"name": c["name"], "type": c.get("type"), "scale": c.get("scale")} for c in t["columns"]]
            for t in tables(p)}
