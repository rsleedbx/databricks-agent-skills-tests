"""pipeline: a Lakeflow pipeline created or updated by name, and one update of it run and waited for (the workspace
client given). Used by the snapshot methods (qbc) and lfc-fanin's silver."""
from __future__ import annotations

import time


def get(api, pid: str) -> dict:
    """The pipeline: name, spec, state, latest_updates, cluster_id, ..."""
    return api.get(f"/api/2.0/pipelines/{pid}")


def spec(api, pid: str) -> dict:
    """The pipeline's spec ({} when it has none)."""
    return get(api, pid).get("spec") or {}


def listed(api, like: str):
    """The pipelines whose name matches the SQL LIKE pattern `like` (the API's own filter): their status dicts."""
    yield from api.pages("/api/2.0/pipelines", "statuses", filter="name LIKE '" + like.replace("'", "''") + "'")


def find(api, name: str) -> list:
    """The ids of the pipelines named exactly `name`."""
    return [x["pipeline_id"] for x in listed(api, name) if x.get("name") == name]


def edit(api, pid: str, spec: dict) -> None:
    """The pipeline's whole spec replaced (a PUT; a running update restarts on it)."""
    api.put(f"/api/2.0/pipelines/{pid}", {**spec, "id": pid})


def upsert(api, spec: dict, view_group: str | None = "users") -> tuple:
    """(id, created): the pipeline named spec["name"], its spec put when one has that name, else created (with
    CAN_VIEW for view_group)."""
    have = find(api, spec["name"])
    if have:
        edit(api, have[0], spec)
        return have[0], False
    return create(api, spec, view_group), True


def upsert_pipeline(w, spec: dict) -> str:
    """upsert's id, for a w that is an lfc_rest.Rest or a WorkspaceClient."""
    from ._rest import Rest
    return upsert(Rest.of(w), spec)[0]


def grant_view(api, pipeline_id: str, group: str = "users") -> None:
    """CAN_VIEW for the workspace's users on a new pipeline, so anyone can follow its runs and events (a PATCH: adds,
    replaces nothing)."""
    from . import _rest  # noqa: F401 -- lfc_rest on the path
    from lfc_rest.compute import grant
    grant(api, "pipelines", pipeline_id, "CAN_VIEW", group)


def run_pipeline(w, pid: str, timeout: int = 3600, full_refresh: bool = False) -> str:
    """One update of a triggered pipeline, waited for: its final state (an update still running from before, e.g.
    on an older spec, is stopped first). full_refresh: every table rebuilt (a snapshot taken again from scratch)."""
    from ._rest import Rest
    api = Rest.of(w)
    if get(api, pid).get("state") == "RUNNING":   # no state: created and never run
        stop(api, pid)
        api.poll_until(lambda: get(api, pid), lambda p: p.get("state") in ("IDLE", "FAILED"), every=10, timeout=900)
    u = start_update(api, pid, full_refresh=full_refresh)
    t0 = time.time()
    while True:
        st = get_update(api, pid, u).get("state")
        if st in ("COMPLETED", "FAILED", "CANCELED") or time.time() - t0 > timeout:
            return st
        time.sleep(15)


# one pipeline's lifecycle, as REST calls (api: an lfc_rest.Rest); the callers above and the scenario harnesses use these
def create(api, spec: dict, view_group: str | None = "users") -> str:
    """A new pipeline (spec: a /api/2.0/pipelines body); its id. view_group gets CAN_VIEW (None: no grant)."""
    pid = api.post("/api/2.0/pipelines", spec)["pipeline_id"]
    if view_group:
        try:
            grant_view(api, pid, view_group)
        except Exception as e:  # noqa: BLE001  the pipeline exists: its id must reach the caller (to clean it up)
            import sys
            print(f"pipeline {pid}: CAN_VIEW for {view_group} not granted: {str(e)[:200]}", file=sys.stderr)
    return pid


def start_update(api, pid: str, refresh: list | None = None, full_refresh: bool = False, **body) -> str:
    """An update started (refresh: the tables to fully refresh; body: any other field of the request, e.g. cause);
    its id."""
    body = ({"full_refresh_selection": list(refresh)} if refresh else ({"full_refresh": True} if full_refresh else {})) | body
    return api.post(f"/api/2.0/pipelines/{pid}/updates", body)["update_id"]


def get_update(api, pid: str, update_id: str) -> dict:
    """The update's state, cause, ... ({} when it has none yet)."""
    return api.get(f"/api/2.0/pipelines/{pid}/updates/{update_id}").get("update") or {}


def list_updates(api, pid: str, max_results: int = 5) -> list:
    """The pipeline's latest updates, newest first ([] when it has none)."""
    return (api.get(f"/api/2.0/pipelines/{pid}/updates", max_results=max_results).get("updates") or [])[:max_results]


def all_updates(api, pid: str, limit: int | None = None):
    """Every update of the pipeline, newest first, page by page (limit: stop after that many)."""
    yield from api.pages(f"/api/2.0/pipelines/{pid}/updates", "updates", limit, max_results=100)


def update_errors(api, pid: str, update_id: str, limit: int = 20) -> list:
    """The update's ERROR events, newest first (of the pipeline's newest `limit`): each message and its first
    exception's ("Update ... is FAILED." says what, the exception why)."""
    from lfc_watch.core import iter_events   # the one reader of the events API (lfc-pipeline-watch)
    return [" ".join(x for x in (e.get("message", ""), ((e.get("error") or {}).get("exceptions") or [{}])[0]
                                 .get("message", "")) if x)
            for e in iter_events(api, pid, "level='ERROR'", limit)
            if (e.get("origin") or {}).get("update_id") == update_id]


def flows_caught_up(wh, pid: str, since: str) -> list:
    """Each flow's first report at or after `since` (an ISO time, UTC, e.g. 2026-12-22T06:06:17.953Z) of no backlog
    (flow_progress backlog_bytes 0), and its first FAILED one, from the pipeline's event log (event_log(), on the
    warehouse wh: the REST events API lists no METRICS events, and those carry the backlog): rows of flow (its
    name's last part, lower case), caught (that time or None), failed (that event's message or None); none while
    the pipeline has no event log yet (just created: EVENT_LOG_UNAVAILABLE)."""
    q = f"""SELECT lower(element_at(split(origin.flow_name, '[.]'), -1)) AS flow,
         min(CASE WHEN details:flow_progress.metrics.backlog_bytes = 0 THEN timestamp END) AS caught,
         min(CASE WHEN details:flow_progress.status = 'FAILED' THEN coalesce(message, 'FAILED') END) AS failed
       FROM event_log('{pid.replace("'", "")}')
       WHERE event_type = 'flow_progress' AND timestamp >= '{since.replace("'", "")}' AND origin.flow_name IS NOT NULL
       GROUP BY 1"""
    try:
        return wh.sql(q).collect()
    except Exception as x:  # noqa: BLE001 -- only a log not there yet is "no reports"; the rest raise
        if "EVENT_LOG_UNAVAILABLE" in str(x):
            return []
        raise


def newest_update(api, pid: str) -> str:
    """The id of the pipeline's latest update ("" when it has none)."""
    ups = list_updates(api, pid, 1)
    return ups[0].get("update_id", "") if ups else ""


def stop(api, pid: str) -> None:
    api.post(f"/api/2.0/pipelines/{pid}/stop")


def delete(api, pid: str) -> None:
    api.delete(f"/api/2.0/pipelines/{pid}")
