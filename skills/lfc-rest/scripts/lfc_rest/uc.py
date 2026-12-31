"""uc: the Unity Catalog REST calls (api: an lfc_rest.Rest), each the API's JSON as it comes. Names are quoted here;
an error is the API's own (lfc_rest.not_found tells a missing one).

    from lfc_rest import Rest, uc
    api = Rest.connect("my-profile")
    uc.workspace_id(api); uc.catalog(api, "main"); uc.ensure_schema(api, "main", "demo")
    for c in uc.connections(api): ...
"""
from __future__ import annotations

from urllib.parse import quote

UC = "/api/2.1/unity-catalog"
MANAGED = "__databricks_managed_storage_location"   # the metastore's default storage, as an external location


def _n(name: str) -> str:
    return quote(name, safe="")


# ---- the metastore
def assignment(api) -> dict:
    """This workspace's metastore assignment: workspace_id, metastore_id, default_catalog_name."""
    return api.get(f"{UC}/current-metastore-assignment")


def workspace_id(api) -> str:
    return str(assignment(api).get("workspace_id") or "")


def metastore_summary(api) -> dict:
    """The metastore: metastore_id, name, region, cloud, owner, storage_root, global_metastore_id, ..."""
    return api.get(f"{UC}/metastore_summary")


def metastore(api, metastore_id: str) -> dict:
    return api.get(f"{UC}/metastores/{metastore_id}")


def external_location(api, name: str) -> dict:
    return api.get(f"{UC}/external-locations/{_n(name)}")


def managed_storage(api) -> str:
    """The URL of the metastore's default storage ("" when it has none)."""
    return external_location(api, MANAGED).get("url") or ""


# ---- catalogs, schemas, tables
def catalog(api, name: str) -> dict:
    return api.get(f"{UC}/catalogs/{_n(name)}")


def catalogs(api, limit: int | None = None):
    yield from api.pages(f"{UC}/catalogs", "catalogs", limit)


def catalog_bindings(api, name: str) -> dict:
    """The workspaces a catalog is bound to ({} for an open one)."""
    return api.get(f"{UC}/workspace-bindings/catalogs/{_n(name)}")


def schema(api, full_name: str) -> dict:
    return api.get(f"{UC}/schemas/{_n(full_name)}")


def create_schema(api, catalog_name: str, name: str, **fields) -> dict:
    return api.post(f"{UC}/schemas", {"name": name, "catalog_name": catalog_name, **fields})


def ensure_schema(api, catalog_name: str, name: str) -> bool:
    """The schema, created when missing: True when it was made here."""
    from . import not_found
    try:
        schema(api, f"{catalog_name}.{name}")
        return False
    except Exception as e:  # noqa: BLE001
        if not not_found(e):
            raise
    create_schema(api, catalog_name, name)
    return True


def ensure_volume(api, catalog_name: str, schema_name: str, name: str) -> bool:
    """A managed volume, created when missing: True when it was made here."""
    from . import not_found
    try:
        api.get(f"{UC}/volumes/{_n(f'{catalog_name}.{schema_name}.{name}')}")
        return False
    except Exception as e:  # noqa: BLE001
        if not not_found(e):
            raise
    api.post(f"{UC}/volumes", {"catalog_name": catalog_name, "schema_name": schema_name, "name": name,
                               "volume_type": "MANAGED"})
    return True


def volume_exists(api, full_name: str) -> bool:
    """Whether the volume <catalog>.<schema>.<volume> is there; missing (or its schema or catalog): False, any other
    error is raised."""
    from . import not_found
    try:
        api.get(f"{UC}/volumes/{_n(full_name)}")
        return True
    except Exception as e:  # noqa: BLE001
        if not_found(e):
            return False
        raise


def schemas(api, catalog_name: str, limit: int | None = None):
    yield from api.pages(f"{UC}/schemas", "schemas", limit, catalog_name=catalog_name)


def delete_schema(api, full_name: str, force: bool = True) -> None:
    """The schema and (force) everything in it."""
    api.delete(f"{UC}/schemas/{_n(full_name)}", **({"force": "true"} if force else {}))


def table(api, full_name: str) -> dict:
    return api.get(f"{UC}/tables/{_n(full_name)}")


def table_exists(api, full_name: str) -> bool:
    """Whether the table (or view) is there, without reading it (the exists call: no permission on it needed); its
    schema or catalog missing: False (any other error is raised)."""
    try:
        return bool(api.get(f"{UC}/tables/{_n(full_name)}/exists").get("table_exists"))
    except Exception as e:  # noqa: BLE001
        if getattr(e, "error_code", "") in ("SCHEMA_DOES_NOT_EXIST", "CATALOG_DOES_NOT_EXIST", "NOT_FOUND",
                                            "TABLE_OR_VIEW_NOT_FOUND", "RESOURCE_DOES_NOT_EXIST"):
            return False
        raise


def tables(api, catalog_name: str, schema_name: str, limit: int | None = None):
    yield from api.pages(f"{UC}/tables", "tables", limit, catalog_name=catalog_name, schema_name=schema_name,
                         max_results=1000)


def table_credentials(api, table_id: str, operation: str = "READ") -> dict:
    """Short-lived storage credentials for one table (credential vending)."""
    return api.post(f"{UC}/temporary-table-credentials", {"table_id": table_id, "operation": operation})


def iceberg_table(api, catalog_name: str, namespace: str, name: str) -> dict:
    """The table as the Iceberg REST catalog serves it (a UniForm table's metadata)."""
    return api.get(f"{UC}/iceberg-rest/v1/catalogs/{_n(catalog_name)}/namespaces/{_n(namespace)}/tables/{_n(name)}")


# ---- connections
def connection(api, name: str) -> dict:
    """The connection: connection_type, options (never the password), owner, ..."""
    return api.get(f"{UC}/connections/{_n(name)}")


def connections(api, limit: int | None = None):
    yield from api.pages(f"{UC}/connections", "connections", limit)


def create_connection(api, body: dict) -> dict:
    """body: name, connection_type, options (and comment, ...)."""
    return api.post(f"{UC}/connections", body)


def update_connection(api, name: str, options: dict) -> dict:
    """The connection's options replaced (pass the password again: the API never returns it)."""
    return api.patch(f"{UC}/connections/{_n(name)}", {"options": options})


def upsert_connection(api, body: dict) -> str:
    """Create the connection, or update its options when it exists (a re-created database has a new password).
    Its name."""
    try:
        create_connection(api, body)
    except Exception as e:  # noqa: BLE001  it exists: update it (other errors are raised by the update)
        if "ALREADY_EXISTS" not in str(e).upper().replace(" ", "_"):
            raise
        update_connection(api, body["name"], body["options"])
    return body["name"]


def delete_connection(api, name: str) -> None:
    api.delete(f"{UC}/connections/{_n(name)}")


# ---- permissions and tags (kind: catalog, schema, table, connection, metastore, ...)
def permissions(api, kind: str, name: str, principal: str | None = None) -> dict:
    return api.get(f"{UC}/permissions/{kind}/{_n(name)}", principal=principal)


def effective_permissions(api, kind: str, name: str, principal: str | None = None) -> dict:
    """The privileges a principal has, inherited ones too."""
    return api.get(f"{UC}/effective-permissions/{kind}/{_n(name)}", principal=principal)


def update_permissions(api, kind: str, name: str, changes: list) -> dict:
    """changes: [{"principal", "add": [...], "remove": [...]}]."""
    return api.patch(f"{UC}/permissions/{kind}/{_n(name)}", {"changes": changes})


TAGS = f"{UC}/entity-tag-assignments"


def tag(api, entity_type: str, name: str, key: str) -> str:
    """A governed tag's value on a catalog, connection, ... (entity_type: catalogs, connections, ...). Raises the
    API's not-found when it isn't set."""
    return api.get(f"{TAGS}/{entity_type}/{_n(name)}/tags/{_n(key)}").get("tag_value") or ""


def set_tag(api, entity_type: str, name: str, key: str, value: str, exists: bool = False) -> None:
    """The tag set (exists: it's there already, so its value is updated)."""
    body = {"entity_type": entity_type, "entity_name": name, "tag_key": key, "tag_value": value}
    if exists:
        api.patch(f"{TAGS}/{entity_type}/{_n(name)}/tags/{_n(key)}", body, update_mask="tag_value")
    else:
        api.post(TAGS, body)
