"""lfc_gateway_control.gateway_task: a Lakeflow Connect gateway's task, as its applier (the ingestion pipeline) writes it, so an applier of
our own can tell the gateway what to capture with no ingestion pipeline running.

The gateway reads its task from its staging volume:

  manager/taskSet/input/<applier id>_config.json        the task: compact JSON (no spaces)
  manager/taskSet/input/<applier id>_config.json.md5    the raw 16-byte MD5 digest of those exact bytes
  manager/taskSet/versioned_input/<applier id>/config.<ms>.json   each version, by the time it was written (ms)
  versioning/supported_versions/ingestion_pipeline/ingestion_pipeline_<applier id>.json   the applier's supported
                                                        protocol versions (register; write publishes it first)

The task (protocol major 6): applier_id, status ACTIVE, create_or_update_extraction_process.objects (catalog, schema,
tables: name, snapshot_timestamp in ms, snapshot_reason such as NEW_TABLE, scd_type), its request_id (an update id),
and version {major, gitHash}. Once the gateway has a task it snapshots and captures on its own; a table added to the
source is captured only once a task lists it (seen 2026-11-24).

    python3 -m lfc_gateway_control.gateway_task show --profile <p> --gateway <gateway pipeline id>
    python3 -m lfc_gateway_control.gateway_task new --profile <p> --gateway <id> --catalog <source catalog> --schema <source schema> --table <table>
    python3 -m lfc_gateway_control.gateway_task add-table --profile <p> --gateway <id> --catalog <source catalog> --schema <source schema> --table <table>
    python3 -m lfc_gateway_control.gateway_task resnapshot --profile <p> --gateway <id> --catalog <source catalog> --schema <source schema> --table <table>
"""
from __future__ import annotations

import argparse
import hashlib
import json
import time
import uuid

from lfc_rest import Rest, not_found

VIEWERS = {"group_name": "users", "permission_level": "CAN_VIEW"}   # every workspace user can see a gateway
INPUT = "manager/taskSet/input"
VERSIONED = "manager/taskSet/versioned_input"
MANIFESTS = "versioning/supported_versions/ingestion_pipeline"
# what a real ingestion pipeline publishes as its supported versions (captured 2026-11-24). The gateway runs each
# protocol at the highest major any applier's manifest supports, from 1.0: with no manifest, TABLE_DATA_AND_METADATA
# stays 1.0, table and column ids stay off, and change tracking with non-trigger DDL refuses every table ("requires a
# non-null UOID"); at 3.0 they're on (and staging is laid out by table id, not by name)
APPLIER_VERSIONS = [
    {"protocol_type": "INGESTION_JOB_CONFIGURATION",
     "supported_versions": {"version_list": [{"major": v, "minor": 0} for v in (6, 5, 2, 1)]}},
    {"protocol_type": "TABLE_DATA_AND_METADATA",
     "supported_versions": {"version_list": [{"major": v, "minor": 0} for v in (1, 2, 3)]}},
    {"protocol_type": "VERSIONED_TASK_SET_PHASE", "supported_versions": {"version_list": [{"major": 2}]}},
]


def get_spec(w, gateway_id: str) -> dict:
    """The gateway pipeline's spec (REST: the fields as the API keeps them)."""
    from lfc_change_source import pipeline
    return pipeline.get(Rest.of(w), gateway_id)["spec"]


def put_spec(w, gateway_id: str, spec: dict) -> None:
    """Replace the gateway pipeline's spec (a settings change restarts a running gateway)."""
    from lfc_change_source import pipeline
    pipeline.edit(Rest.of(w), gateway_id, spec)


def create_gateway(w, name: str, connection: str, catalog: str, schema: str, serverless: bool = True,
                   connection_parameters: dict | None = None) -> str:
    """A continuous gateway pipeline on `connection`, its staging volume `name` in catalog.schema: its id.
    connection_parameters: the gateway definition's, e.g. Oracle's {"source_catalog": <the CDB$ROOT service name>}
    (a multi-tenant database: the PDB is the task's catalog, the CDB's service here)."""
    gd = {"connection_name": connection, "gateway_storage_catalog": catalog, "gateway_storage_schema": schema,
          "gateway_storage_name": name}
    if connection_parameters:
        gd["connection_parameters"] = dict(connection_parameters)
    api = Rest.of(w)
    from lfc_change_source import pipeline
    pid = pipeline.create(api, {"name": name, "catalog": catalog, "schema": schema, "serverless": serverless,
                                "continuous": True, "gateway_definition": gd}, view_group=None)
    grant_view(api, pid)
    return pid


def grant_view(api, pipeline_id: str) -> bool:
    """CAN_VIEW for all workspace users on a pipeline (added to its permissions, none replaced), so anyone can look at
    a test's gateway; a failed grant is printed and doesn't stop the caller. True when set."""
    from databricks.sdk.errors import DatabricksError

    try:
        from lfc_rest.compute import grant
        grant(api, "pipelines", pipeline_id, VIEWERS["permission_level"], VIEWERS["group_name"])
        return True
    except DatabricksError as e:   # an API answer, e.g. no permission to grant: the pipeline still works
        print(f"CAN_VIEW for users on {pipeline_id} not set: {e}", flush=True)
        return False


def staging_root(w, gateway_id: str) -> str:
    """The gateway's staging folder under /Volumes, from its pipeline's gateway definition."""
    from lfc_watch.core import staging_root as root
    return root(Rest.of(w), gateway_id)


def encode(task: dict) -> bytes:
    """The task's bytes as the applier writes them: compact JSON, keys in the order given."""
    return json.dumps(task, separators=(",", ":")).encode()


def digest(data: bytes) -> bytes:
    """The .md5 file's content: the raw MD5 digest (16 bytes), not hex."""
    return hashlib.md5(data).digest()


def appliers(w, root: str) -> list[str]:
    """The applier ids with a task in this gateway's staging (none for a new gateway: no input folder yet)."""
    try:
        entries = list(Rest.of(w).ls(f"{root}/{INPUT}"))
    except Exception as e:
        if not_found(e):
            return []
        raise
    names = [x.get("name") or x["path"].rsplit("/", 1)[-1] for x in entries]
    return sorted(n[:-len("_config.json")] for n in names if n.endswith("_config.json"))


def read(w, root: str, applier_id: str) -> dict:
    """An applier's current task, checked against its .md5."""
    api = Rest.of(w)
    data = api.download(f"{root}/{INPUT}/{applier_id}_config.json")
    md5 = api.download(f"{root}/{INPUT}/{applier_id}_config.json.md5")
    if md5 != digest(data):
        raise ValueError(f"{applier_id}: the task's .md5 doesn't match its bytes")
    return json.loads(data)


def manifest(applier_id: str, now_ms: int | None = None) -> dict:
    """The applier's version manifest, as an ingestion pipeline publishes it."""
    return {"publisher_entity": {"type": "INGESTION_PIPELINE", "id": applier_id},
            "last_updated_timestamp_ms": now_ms or int(time.time() * 1000), "supported_protocols": APPLIER_VERSIONS}


def register(w, root: str, applier_id: str, now_ms: int | None = None) -> str:
    """Publish the applier's version manifest in the gateway's staging, so the gateway negotiates the versions a real
    applier would (table and column ids on). The path written."""
    path = f"{root}/{MANIFESTS}/ingestion_pipeline_{applier_id}.json"
    Rest.of(w).upload(path, json.dumps(manifest(applier_id, now_ms)).encode())
    return path


def write(w, root: str, task: dict, now_ms: int | None = None) -> str:
    """Write a task as the applier does: a versioned copy, then the task and its .md5. Returns the versioned path."""
    data, aid = encode(task), task["applier_id"]
    ms = now_ms or int(time.time() * 1000)
    register(w, root, aid, ms)   # first: the gateway reads the manifest when it takes the task
    versioned = f"{root}/{VERSIONED}/{aid}/config.{ms}.json"
    api = Rest.of(w)
    api.upload(versioned, data)
    api.upload(f"{root}/{INPUT}/{aid}_config.json", data)
    api.upload(f"{root}/{INPUT}/{aid}_config.json.md5", digest(data))
    return versioned


def new(applier_id: str, version: dict) -> dict:
    """An empty task for an applier of our own (no ingestion pipeline): the protocol version copied from a task the
    gateway already took (version: {major, gitHash})."""
    return {"applier_id": applier_id, "status": "ACTIVE",
            "create_or_update_extraction_process": {"objects": [], "request_id": str(uuid.uuid4())},
            "version": dict(version)}


def add_table(task: dict, catalog: str, schema: str, table: str, reason: str = "NEW_TABLE",
              scd_type: str = "SCD_TYPE_1", now_ms: int | None = None) -> dict:
    """The task with one more table to snapshot and capture (a new request id); unchanged if it's already listed."""
    proc = task["create_or_update_extraction_process"]
    obj = next((o for o in proc["objects"] if o["catalog"] == catalog and o["schema"] == schema), None)
    if obj is None:
        obj = {"catalog": catalog, "schema": schema, "tables": []}
        proc["objects"].append(obj)
    if any(t["name"] == table for t in obj["tables"]):
        return task
    obj["tables"].append({"name": table, "snapshot_timestamp": now_ms or int(time.time() * 1000),
                          "snapshot_reason": reason, "scd_type": scd_type})
    proc["request_id"] = str(uuid.uuid4())
    return task


def keep_tables(task: dict, tables: set[tuple]) -> dict:
    """The task with only `tables` ((catalog, schema, table) each) left listed (a new request id when one goes);
    the tables that stay keep their snapshot_timestamp, so the gateway takes no new snapshot of them. A schema with no
    table left goes too."""
    proc = task["create_or_update_extraction_process"]
    before = sum(len(o["tables"]) for o in proc["objects"])
    for o in proc["objects"]:
        o["tables"] = [t for t in o["tables"] if (o["catalog"], o["schema"], t["name"]) in tables]
    proc["objects"] = [o for o in proc["objects"] if o["tables"]]
    if sum(len(o["tables"]) for o in proc["objects"]) != before:
        proc["request_id"] = str(uuid.uuid4())
    return task


def resnapshot(task: dict, catalog: str, schema: str, table: str, reason: str | None = None,
               now_ms: int | None = None) -> dict:
    """The task asking for a new snapshot of a listed table: a new snapshot_timestamp (and reason, if given) and a new
    request id. A failed snapshot isn't retried by the gateway on its own; a new timestamp asks again."""
    proc = task["create_or_update_extraction_process"]
    t = next((t for o in proc["objects"] if o["catalog"] == catalog and o["schema"] == schema
              for t in o["tables"] if t["name"] == table), None)
    if t is None:
        raise ValueError(f"{catalog}.{schema}.{table} isn't in the task: add it")
    t["snapshot_timestamp"] = now_ms or int(time.time() * 1000)
    if reason:
        t["snapshot_reason"] = reason
    proc["request_id"] = str(uuid.uuid4())
    return task


def main(argv=None) -> None:
    from databricks.sdk import WorkspaceClient
    ap = argparse.ArgumentParser(description="Read or change a Lakeflow Connect gateway's task in its staging volume")
    ap.add_argument("action", choices=["show", "new", "add-table", "resnapshot"])
    ap.add_argument("--profile", help="the workspace's CLI profile (leave out inside a workspace)")
    ap.add_argument("--gateway", required=True, help="the gateway pipeline's id")
    ap.add_argument("--applier", help="the applier id (default: the only one with a task)")
    ap.add_argument("--catalog")
    ap.add_argument("--schema")
    ap.add_argument("--table", help="a table, or for new a comma list")
    ap.add_argument("--version-from", help="new: a gateway whose task gives the protocol version (default: this one)")
    a = ap.parse_args(argv)
    w = WorkspaceClient(profile=a.profile)
    root = staging_root(w, a.gateway)
    ids = appliers(w, root)
    if a.action == "new":   # an applier of our own, its version from a task a gateway already took
        vroot = staging_root(w, a.version_from) if a.version_from else root
        vids = appliers(w, vroot) if a.version_from else ids
        if not (vids and a.catalog and a.schema and a.table):
            raise SystemExit("new needs a gateway with a task already (this one, or --version-from), and --catalog, "
                             "--schema and --table (a comma list)")
        if a.applier in ids:
            raise SystemExit(f"applier {a.applier} has a task on this gateway already: new would replace its tables; "
                             "use add-table")
        task = new(a.applier or str(uuid.uuid4()), read(w, vroot, vids[0])["version"])
        for t in a.table.split(","):
            add_table(task, a.catalog, a.schema, t)
        print("written:", write(w, root, task))
        print(json.dumps(task, indent=1))
        return
    aid = a.applier or (ids[0] if len(ids) == 1 else None)
    if not aid:
        raise SystemExit(f"appliers with a task: {ids or 'none'}; pick one with --applier")
    task = read(w, root, aid)
    if a.action in ("add-table", "resnapshot"):
        if not (a.catalog and a.schema and a.table):
            raise SystemExit(f"{a.action} needs --catalog, --schema and --table")
        change = add_table if a.action == "add-table" else resnapshot
        print("written:", write(w, root, change(task, a.catalog, a.schema, a.table)))
    print(json.dumps(task, indent=1))


if __name__ == "__main__":
    main()
