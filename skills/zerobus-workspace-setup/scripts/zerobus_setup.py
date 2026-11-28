#!/usr/bin/env python3
"""zerobus_setup.py: the REST calls the zerobus-workspace-setup scripts share (workspace settings, service principals,
direct grants, the table's token). Every Databricks call goes through lfc_rest.Rest; the one other endpoint, the
workspace's OIDC token endpoint, is reached through a Rest too, with the producer's own secret as its login.

    from zerobus_setup import connect, value, turn_on, service_principal, grants, add_grants
"""
from __future__ import annotations

import base64
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from urllib.parse import quote

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "lfc-rest", "scripts"))
from lfc_rest import Rest, not_found

UC = "/api/2.1/unity-catalog"
SERVICE_PRINCIPALS = "/api/2.0/preview/scim/v2/ServicePrincipals"
HERE = os.path.dirname(os.path.abspath(__file__))
INTERFACES = {"core": "zerobus_ingest_core", "kafka": "zerobus_kafka_endpoint", "mqtt": "zerobus_mqtt_endpoint",
              "default-storage": "zerobus_default_storage_write", "rescue": "zerobus_rescue_column_json"}


def connect(profile: str | None = None, api=None) -> Rest:
    """The Rest to call: api when given (a test's fake, a notebook's client), else signed in with the profile (--profile,
    else PROFILE), or in a workspace (no profile) the notebook's own login."""
    if api is not None:
        return Rest.of(api)
    return Rest.connect(profile or os.environ.get("PROFILE") or None)


def profile_flag(profile: str | None) -> str:
    """'--profile P ' for a fix line, or '' when there is no profile (a workspace)."""
    return f"--profile {profile} " if profile else ""


def script(name: str) -> str:
    """The path of one of this folder's scripts, for a fix line."""
    return os.path.join(HERE, name)


def _bool_text(v) -> str:
    return "null" if v is None else ("true" if v is True else "false" if v is False else str(v))


def _parts(d: dict) -> tuple[str, str]:
    """(value, where) of a setting read from the API: set here (boolean_val) or inherited (effective_boolean_val)."""
    if not d:
        return "", ""
    if "boolean_val" in d:
        return _bool_text((d.get("boolean_val") or {}).get("value")), "set here"
    return _bool_text((d.get("effective_boolean_val") or {}).get("value")), "inherited"


def read_setting(api: Rest, name: str) -> dict:
    """The setting's answer, {} when it isn't readable here (not on this workspace, or not visible)."""
    try:
        return api.get(f"/api/2.1/settings/{name}")
    except Exception:  # noqa: BLE001  the row says "not found"
        return {}


def value(api: Rest, name: str) -> str:
    """The value as text: "true", "false" or "null"; "" when the setting isn't readable."""
    return _parts(read_setting(api, name))[0]


def value_text(api: Rest, name: str) -> str:
    """The value with where it is set: "true (set here)", "false (inherited)"; "" when not readable."""
    v, where = _parts(read_setting(api, name))
    return f"{v} ({where})" if v else ""


def turn_on(api: Rest, name: str):
    """Set the boolean setting to true (the body the CLI's patch-public-workspace-setting takes)."""
    return api.patch(f"/api/2.1/settings/{name}", {"name": name, "boolean_val": {"value": True}})


def service_principal(api: Rest, scim_filter: str) -> dict:
    """The first service principal the SCIM filter matches ({} when none, or the list is refused):
    {"id", "applicationId", "displayName", ...}."""
    try:
        return ((api.get(SERVICE_PRINCIPALS, filter=scim_filter).get("Resources") or [{}])[0]) or {}
    except Exception:  # noqa: BLE001  not visible: the caller says so
        return {}


def grants(api: Rest, kind: str, name: str, principal: str) -> list:
    """The privileges granted directly to principal on the securable, sorted (grants get, no inherited ones)."""
    try:
        v = api.get(f"{UC}/permissions/{kind}/{quote(name, safe='')}", principal=principal)
    except Exception:  # noqa: BLE001  not visible: no privileges shown
        return []
    return sorted({p for a in v.get("privilege_assignments") or [] for p in a.get("privileges") or []})


def add_grants(api: Rest, kind: str, name: str, principal: str, privileges: list):
    """Add privileges to principal on the securable (grants update, the change set Unity Catalog takes)."""
    return api.patch(f"{UC}/permissions/{kind}/{quote(name, safe='')}",
                     {"changes": [{"principal": principal, "add": privileges}]})


def metastore_summary(api: Rest) -> dict:
    """{metastore_id, workspace_id} of this workspace's assignment, and {cloud, region} of its metastore; {} parts when
    unreadable."""
    try:
        cur = api.get(f"{UC}/current-metastore-assignment")
    except Exception:  # noqa: BLE001
        cur = {}
    try:
        summary = api.get(f"{UC}/metastore_summary")
    except Exception:  # noqa: BLE001
        summary = {}
    return {"metastore_id": cur.get("metastore_id") or "", "workspace_id": cur.get("workspace_id") or "",
            "cloud": summary.get("cloud") or "", "region": summary.get("region") or ""}


def managed_storage_url(api: Rest) -> str:
    """The metastore's Default Storage location URL ('' when not visible)."""
    try:
        return api.get(f"{UC}/external-locations/__databricks_managed_storage_location").get("url") or ""
    except Exception as e:  # noqa: BLE001  not visible or none: the table check says so
        if not not_found(e):
            return ""
        return ""


def table(api: Rest, full_name: str):
    """The table's answer, None when it isn't there or isn't visible."""
    try:
        return api.get(f"{UC}/tables/{quote(full_name, safe='')}")
    except Exception:  # noqa: BLE001
        return None


def oidc_rest(host: str, sp: str, secret: str, timeout: float = 20) -> Rest:
    """A Rest on the workspace's OIDC endpoint, signed in as the service principal (Basic). Its answer is the JSON body
    whatever the status, so a refused token shows its own error."""
    auth = "Basic " + base64.b64encode(f"{sp}:{secret}".encode()).decode()

    def do(method, path, query, body, **kw):
        req = urllib.request.Request(host + path, data=urllib.parse.urlencode(body or {}).encode(), method=method,
                                     headers={"Authorization": auth,
                                              "Content-Type": "application/x-www-form-urlencoded"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
        except urllib.error.HTTPError as e:
            raw = e.read()
        except OSError as e:
            raise RuntimeError(f"no answer from {host}: {e.__class__.__name__}") from e
        try:
            return json.loads(raw or b"{}")
        except ValueError:
            return {"error": "not JSON", "error_description": (raw or b"")[:120].decode("utf-8", "replace")}

    return Rest(do, host=host)


def mint_table_token(host: str, sp: str, secret: str, workspace_id: str, authorization_details: list) -> dict:
    """The table-scoped token the producer gets: the answer's access_token, or its error and error_description."""
    api = oidc_rest(host, sp, secret)
    try:
        return api.post("/oidc/v1/token", {"grant_type": "client_credentials", "scope": "all-apis",
                                           "resource": f"api://databricks/workspaces/{workspace_id}/zerobusDirectWriteApi",
                                           "authorization_details": json.dumps(authorization_details)})
    except RuntimeError as e:
        return {"error": str(e), "error_description": ""}
