"""lfc_gateway_control.integrated_gateway: an integrated CDC pipeline used only for its gateway. Validate-only updates run the
gateway and no flows, so the pipeline stages snapshots and change files on its staging volume and writes no
destination table; an applier of our own reads the staging volume (lfc_watch.core.root_of finds it).

Seen on SQL Server (CT and CDC tables): each validate-only update writes a new task with every table in the
ingestion definition; a snapshot cut off when an update ended completed in a later one; a later update staged the
changes an earlier one had not; the destination schema stayed empty; every source table needs a destination name
of its own, though none is written (CDC_MULTIPLE_SOURCE_TABLES_MAPPED_TO_SAME_DESTINATION_TABLE otherwise)."""
from __future__ import annotations

from lfc_change_source import cdc_pipeline, pipeline

RUNNING = ("RUNNING", "STARTING", "DEPLOYING", "RESETTING")   # a pipeline state with an update under way


def destination(tenant: str, table: str) -> str:
    """The destination name a source table gets: one a (schema, table), never written by a validate-only update."""
    return f"{tenant}__{table}"


def objects(database: str, tenants, tables, catalog: str, schema: str) -> list:
    """The ingestion definition's objects: each tenant's (source schema's) tables, each to its own destination."""
    return [{"table": {"source_catalog": database, "source_schema": t, "source_table": x,
                       "destination_catalog": catalog, "destination_schema": schema,
                       "destination_table": destination(t, x)}} for t in tenants for x in tables]


def ensure(api, name: str, connection: str, catalog: str, schema: str, objs: list) -> tuple[str, bool]:
    """The integrated pipeline named `name` (its staging volume in catalog.schema), made when missing (CAN_VIEW for
    users) or its objects replaced when they differ: (pipeline id, made now)."""
    ids = pipeline.find(api, name)
    if not ids:
        return pipeline.create(api, cdc_pipeline.ingestion(name, catalog, schema, objs, connection=connection)), True
    spec = pipeline.spec(api, ids[0])
    idef = spec.get("ingestion_definition") or {}
    if idef.get("connector_type") != "CDC" or idef.get("connection_name") != connection:
        raise RuntimeError(f"pipeline {name} {ids[0]} is not integrated CDC from connection {connection}")
    if idef.get("objects") != objs:
        pipeline.edit(api, ids[0], {**spec, "ingestion_definition": {**idef, "objects": objs}})
    return ids[0], False


def capture(api, pid: str) -> str | None:
    """A validate-only update started unless one is under way: its id, or None when the pipeline already runs one."""
    if (pipeline.get(api, pid).get("state") or "") in RUNNING:
        return None
    return pipeline.start_update(api, pid, validate_only=True)
