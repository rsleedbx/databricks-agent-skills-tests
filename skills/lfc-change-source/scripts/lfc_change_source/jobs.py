"""jobs: a notebook run once as a serverless job (jobs/runs/submit), its state, and its wait. api: an lfc_rest.Rest.
The workspace's Debezium Server (producer.WorkspaceDebeziumServer) and the JDBC snapshot (notebooks/jdbc_snapshot.py)
run this way.

    rid = jobs.submit(api, "jdbc-snapshot", "/Users/me/jdbc_snapshot", {"tables": "DBZ.CUSTOMERS", ...})
    jobs.wait(api, rid)            # {"life_cycle", "result", "url", "task_run_id"} once it has ended
"""
from __future__ import annotations

import time

ENDED = ("TERMINATED", "INTERNAL_ERROR", "SKIPPED")


def submit(api, name: str, notebook: str, params: dict, cluster: dict | str | None = None) -> int:
    """One run of the notebook with these widgets (strings): serverless, or on cluster: a new_cluster spec
    (single_node's), or a running cluster's id (existing_cluster_id: a database on its driver is localhost there).
    Its run id."""
    task = {"task_key": "notebook", "notebook_task": {
        "notebook_path": notebook, "base_parameters": {k: str(v) for k, v in params.items()}}}
    if isinstance(cluster, str) and cluster:
        task["existing_cluster_id"] = cluster
    elif cluster:
        task["new_cluster"] = cluster
    return api.post("/api/2.1/jobs/runs/submit", {"run_name": name, "tasks": [task]})["run_id"]


def spark_version(api) -> str:
    """The newest LTS runtime (lfc_rest.compute owns the cluster spec)."""
    from lfc_rest.compute import spark_version as newest
    return newest(api)


def single_node(api, node_type: str) -> dict:
    """A classic single-node cluster for a one-time run (lfc_rest.compute.single_node)."""
    from lfc_rest.compute import single_node as spec
    return spec(api, node_type)


def submit_run(api, body: dict) -> int:
    """A one-time run of any runs/submit body (a cluster, several tasks, ...); its run id."""
    return api.post("/api/2.1/jobs/runs/submit", body)["run_id"]


def get_run(api, run_id: int) -> dict:
    """The run as the API gives it: state, tasks, start_time, end_time, run_page_url, ..."""
    return api.get("/api/2.2/jobs/runs/get", run_id=run_id)


def cancel(api, run_id: int) -> None:
    api.post("/api/2.1/jobs/runs/cancel", {"run_id": run_id})


def state(api, run_id: int) -> dict:
    r = get_run(api, run_id)
    return {"life_cycle": r["state"].get("life_cycle_state"), "result": r["state"].get("result_state"),
            "url": r.get("run_page_url"), "task_run_id": (r.get("tasks") or [{}])[0].get("run_id")}


# a job (kept, with its settings and schedule), as REST calls
def get_job(api, job_id: int) -> dict:
    """The job: job_id, settings (name, schedule, tasks, ...)."""
    return api.get("/api/2.1/jobs/get", job_id=job_id)


def listed(api, limit: int | None = None):
    """Every job: {"job_id", "settings": {"name", ...}, ...}."""
    yield from api.pages("/api/2.1/jobs/list", "jobs", limit)


def find_job(api, name: str) -> int | None:
    """The id of the first job named exactly name (None: none)."""
    return next((j["job_id"] for j in api.pages("/api/2.1/jobs/list", "jobs", name=name)), None)


def upsert_job(api, settings: dict) -> tuple:
    """(id, created): the job named settings["name"], its settings reset when one has that name, else created."""
    jid = find_job(api, settings["name"])
    if jid:
        api.post("/api/2.1/jobs/reset", {"job_id": jid, "new_settings": settings})
        return jid, False
    return api.post("/api/2.1/jobs/create", settings)["job_id"], True


def pause(api, job_id: int) -> bool:
    """The job's schedule paused (a reset of its settings with a schedule unpauses it): True when it had one."""
    sched = (get_job(api, job_id).get("settings") or {}).get("schedule")
    if not sched:
        return False
    api.post("/api/2.1/jobs/update", {"job_id": int(job_id),
                                      "new_settings": {"schedule": {**sched, "pause_status": "PAUSED"}}})
    return True


def runs(api, limit: int | None = None, **filters) -> list:
    """Job runs, newest first, every page up to limit (None: all; filters: the runs list's, e.g. job_id,
    active_only="true", run_type="SUBMIT_RUN")."""
    return list(api.pages("/api/2.2/jobs/runs/list", "runs", limit, **filters))


def active_runs(api, prefix: str) -> list:
    """The one-time runs still active whose name starts with prefix (Debezium's: debezium-<name>-<time>)."""
    return [r for r in runs(api, active_only="true", run_type="SUBMIT_RUN") if (r.get("run_name") or "").startswith(prefix)]


def delete_job(api, job_id: int) -> None:
    api.post("/api/2.1/jobs/delete", {"job_id": int(job_id)})


def wait(api, run_id: int, timeout_s: int = 3600, sleep=time.sleep) -> dict:
    """The run's state once it has ended; TimeoutError after timeout_s."""
    end = time.time() + timeout_s
    while True:
        st = state(api, run_id)
        if st["life_cycle"] in ENDED:
            return st
        if time.time() >= end:
            raise TimeoutError(f"run {run_id} not ended after {timeout_s} s ({st['url']})")
        sleep(10)


def output(api, task_run_id: int) -> dict:
    """The task's exit value, error and log tail, if any: {"notebook_output", "error", "error_trace", "logs"}."""
    o = api.get("/api/2.1/jobs/runs/get-output", run_id=task_run_id)
    return {k: o.get(k) for k in ("notebook_output", "error", "error_trace", "logs") if o.get(k)}


def run_now(api, job_id: int, python_params: list | None = None) -> int:
    """A run of the job (python_params: its spark_python_task's parameters for this run); its run id."""
    body = {"job_id": int(job_id), **({"python_params": python_params} if python_params is not None else {})}
    return api.post("/api/2.1/jobs/run-now", body)["run_id"]


def make_folder(api, path: str) -> str:
    """A workspace folder at path, its parents made too; one already there is fine. path."""
    api.post("/api/2.0/workspace/mkdirs", {"path": path})
    return path


def upload_notebook(api, path: str, source: str) -> str:
    """A Python notebook's source (Databricks format) imported at path, the folder made. path."""
    import base64
    import posixpath
    make_folder(api, posixpath.dirname(path))
    api.post("/api/2.0/workspace/import", {"path": path, "format": "SOURCE", "language": "PYTHON", "overwrite": True,
                                           "content": base64.b64encode(source.encode()).decode()})
    return path


def import_file(api, path: str, data: bytes) -> str:
    """A workspace file (not a notebook: a job's python_file, a module it imports) at path, replaced if there; its
    folder must be there. path."""
    import base64
    api.post("/api/2.0/workspace/import", {"path": path, "format": "RAW", "overwrite": True,
                                           "content": base64.b64encode(data).decode()})
    return path


def upload_file(api, path: str, data: bytes) -> str:
    """A workspace file at path (import_file), the folder made. path."""
    import posixpath
    make_folder(api, posixpath.dirname(path))
    return import_file(api, path, data)



def path_exists(api, path: str) -> bool:
    """Whether a workspace path (a file, notebook or folder) is there."""
    from lfc_rest import not_found
    try:
        api.get("/api/2.0/workspace/get-status", path=path)
        return True
    except Exception as e:
        if not_found(e):
            return False
        raise


def folder_entries(api, path: str) -> list:
    """A workspace folder's entries, one level ({"path", "object_type", ...}); none when it isn't there."""
    from lfc_rest import not_found
    try:
        return api.get("/api/2.0/workspace/list", path=path).get("objects") or []
    except Exception as e:  # noqa: BLE001
        if not_found(e):
            return []
        raise


def delete_folder(api, path: str) -> None:
    """A workspace folder and everything in it."""
    api.post("/api/2.0/workspace/delete", {"path": path, "recursive": True})
