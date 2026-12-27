"""compute: classic clusters through REST, and code on a running cluster's driver through the Command Execution API:
a cluster's spec (spark_version, single_node, node_type), found by name or made and started (ensure), its state
(wait_state), stopped (terminate); bash or Python on its driver as root (Shell: run, check, python, spawn). api: an
lfc_rest.Rest.

    cid = compute.ensure(api, "me-lfc-classic-cockroachdb", compute.node_type(api.host, 8))
    with compute.Shell(api, cid) as sh:
        rc, out, err = sh.run("uname -m")
"""
from __future__ import annotations

import json
import time

CLUSTERS = "/api/2.1/clusters"
COMMANDS = "/api/1.2"
DONE = ("Finished", "Error", "Cancelled")


def spark_version(api) -> str:
    """The newest LTS runtime of the workspace's list (a classic cluster's spark_version)."""
    import re
    versions = api.get("/api/2.1/clusters/spark-versions").get("versions") or []
    lts = [v for v in versions if "LTS" in (v.get("name") or "")
           and re.search(r"^[0-9]+\.[0-9]+\.x-scala", v.get("key") or "")]
    if not lts:
        raise RuntimeError("the workspace lists no LTS runtime to run the job on")
    return max(lts, key=lambda v: int(v["key"].split(".")[0]))["key"]


def single_node(api, node_type: str) -> dict:
    """A classic single-node cluster for a one-time run: the newest LTS runtime, node_type, one user's (Unity
    Catalog: Volumes and secrets)."""
    return {"spark_version": spark_version(api), "node_type_id": node_type, "num_workers": 0,
            "data_security_mode": "SINGLE_USER",
            "spark_conf": {"spark.databricks.cluster.profile": "singleNode", "spark.master": "local[*]"},
            "custom_tags": {"ResourceClass": "SingleNode"}}


# a node with local disk, by cloud (the workspace's host) and cores: 4 is classic-egress's one-time job, 8 a database
NODES = {4: {"azure": "Standard_D4ds_v5", "gcp": "n2-standard-4", "aws": "m5d.large"},
         8: {"azure": "Standard_D8ds_v5", "gcp": "n2-standard-8", "aws": "m5d.2xlarge"}}


def node_type(host: str, cores: int = 4) -> str:
    """A node type for the workspace's cloud (NODE_TYPE in the environment wins)."""
    import os
    cloud = "azure" if "azuredatabricks.net" in host else "gcp" if "gcp.databricks.com" in host else "aws"
    return os.environ.get("NODE_TYPE") or NODES[cores][cloud]


def find(api, name: str) -> dict | None:
    """The cluster named exactly name (None: none)."""
    return next((c for c in api.pages(f"{CLUSTERS}/list", "clusters") if c.get("cluster_name") == name), None)


def spec(api, name: str, node_type: str, idle_minutes: int = 60) -> dict:
    """A new cluster's body: jobs.single_node's, named, auto-terminated after idle_minutes without a command (a
    database running on the driver doesn't count as use)."""
    return {**single_node(api, node_type), "cluster_name": name, "autotermination_minutes": int(idle_minutes)}


def ensure(api, name: str, node_type: str, idle_minutes: int = 60, timeout_s: int = 1800, sleep=time.sleep) -> str:
    """The cluster named name, running: made when missing, started when terminated; its id once RUNNING."""
    c = find(api, name)
    if c is None:
        cid = api.post(f"{CLUSTERS}/create", spec(api, name, node_type, idle_minutes))["cluster_id"]
    else:
        cid = c["cluster_id"]
        if c.get("state") in ("TERMINATED", "TERMINATING"):
            wait_state(api, cid, ("TERMINATED",), timeout_s, sleep)
            api.post(f"{CLUSTERS}/start", {"cluster_id": cid})
    wait_state(api, cid, ("RUNNING",), timeout_s, sleep)
    return cid


def wait_state(api, cid: str, states: tuple, timeout_s: int = 1800, sleep=time.sleep) -> dict:
    """The cluster once its state is one of states; RuntimeError when it ends up in ERROR, TimeoutError after
    timeout_s."""
    end = time.time() + timeout_s
    while True:
        c = api.get(f"{CLUSTERS}/get", cluster_id=cid)
        if c.get("state") in states:
            return c
        if c.get("state") == "ERROR" or (c.get("state") == "TERMINATED" and "RUNNING" in states
                                         and c.get("termination_reason", {}).get("type") not in (None, "SUCCESS")):
            raise RuntimeError(f"cluster {cid}: {c.get('state')} {c.get('state_message') or c.get('termination_reason')}")
        if time.time() >= end:
            raise TimeoutError(f"cluster {cid}: still {c.get('state')} after {timeout_s} s")
        sleep(15)


def terminate(api, cid: str, delete: bool = False) -> None:
    """The cluster stopped (its database and local disk go with it); delete: removed from the list too."""
    api.post(f"{CLUSTERS}/delete", {"cluster_id": cid})
    if delete:
        api.post(f"{CLUSTERS}/permanent-delete", {"cluster_id": cid})


def grant(api, kind: str, object_id: str, level: str, group: str = "users") -> None:
    """A permission level for a group added on a workspace object (kind: clusters, pipelines, jobs, ...; a PATCH:
    adds, replaces nothing)."""
    api.patch(f"/api/2.0/permissions/{kind}/{object_id}",
              {"access_control_list": [{"group_name": group, "permission_level": level}]})


def share(api, cid: str, level: str = "CAN_ATTACH_TO", group: str = "users") -> None:
    """The cluster's permission level for a group added (every workspace user can see and attach to it)."""
    grant(api, "clusters", cid, level, group)


def url(api, cid: str) -> str:
    return f"{api.host.rstrip('/')}/compute/clusters/{cid}"


# a command's bash, run from Python on the driver: its exit code and output as one JSON line
WRAP = ("import json, subprocess\n"
        "r = subprocess.run(['bash', '-c', {script!r}], capture_output=True, text=True, timeout={timeout})\n"
        "print('LFC_CLASSIC ' + json.dumps({{'rc': r.returncode, 'out': r.stdout[-{keep}:], 'err': r.stderr[-{keep}:]}}))")


def parsed(data) -> tuple:
    """(rc, out, err) from a command's output (its LFC_CLASSIC line)."""
    for line in reversed(str(data or "").splitlines()):
        if line.startswith("LFC_CLASSIC "):
            r = json.loads(line[len("LFC_CLASSIC "):])
            return r["rc"], r["out"], r["err"]
    raise RuntimeError(f"no result line in the command's output: {str(data)[:500]}")


class Shell:
    """Bash on a running cluster's driver, through one execution context, closed on exit unless keep (its id: ctx;
    ctx given: that open context used). A process that must write into /Volumes stays a child of an open context:
    once its parent context is gone (a detached setsid process, a closed context) the Volumes mount refuses it
    (mkdir: operation not permitted), so a server starts with spawn() in a kept context, not from bash."""

    def __init__(self, api, cid: str, sleep=time.sleep, keep: bool = False, ctx: str | None = None):
        self.api, self.cid, self.sleep, self.keep, self.ctx = api, cid, sleep, keep or bool(ctx), ctx

    def __enter__(self):
        if not self.ctx:
            self.ctx = self.api.post(f"{COMMANDS}/contexts/create", {"clusterId": self.cid, "language": "python"})["id"]
        return self

    def __exit__(self, *exc) -> None:
        if self.ctx and not self.keep:
            self.close()

    def close(self) -> None:
        """The context destroyed (a process spawn() started in it loses /Volumes)."""
        try:
            self.api.post(f"{COMMANDS}/contexts/destroy", {"clusterId": self.cid, "contextId": self.ctx})
        finally:
            self.ctx = None

    def python(self, code: str, timeout_s: int = 900):
        """Python code run in the context; its output text."""
        cmd = self.api.post(f"{COMMANDS}/commands/execute", {"clusterId": self.cid, "contextId": self.ctx,
                                                             "language": "python", "command": code})["id"]
        end = time.time() + timeout_s
        while True:
            s = self.api.get(f"{COMMANDS}/commands/status", clusterId=self.cid, contextId=self.ctx, commandId=cmd)
            if s.get("status") in DONE:
                res = s.get("results") or {}
                if res.get("resultType") == "error":
                    raise RuntimeError(f"command failed on {self.cid}: {res.get('summary') or res.get('cause')}")
                return res.get("data")
            if time.time() >= end:
                raise TimeoutError(f"command still {s.get('status')} after {timeout_s} s on {self.cid}")
            self.sleep(2)

    def spawn(self, argv: list, log: str) -> int:
        """argv started as a child of this context (kept open: keep=True), its output in log on the driver; its pid."""
        if not self.keep:
            raise RuntimeError("spawn: a Shell with keep=True (its context must outlive the command)")
        code = ("import subprocess\n"
                f"p = subprocess.Popen({list(argv)!r}, stdout=open({log!r}, 'a'), stderr=subprocess.STDOUT, "
                "stdin=subprocess.DEVNULL)\nprint('LFC_CLASSIC_PID', p.pid)")
        out = str(self.python(code) or "")
        for line in out.splitlines():
            if line.startswith("LFC_CLASSIC_PID "):
                return int(line.split()[1])
        raise RuntimeError(f"spawn: no pid in {out[:300]}")

    def run(self, script: str, timeout_s: int = 900, keep: int = 20000) -> tuple:
        """(exit code, stdout, stderr) of script under bash -c on the driver (the last keep characters of each)."""
        if not self.ctx:
            raise RuntimeError("Shell: use it in a with block")
        return parsed(self.python(WRAP.format(script=script, timeout=int(timeout_s), keep=int(keep)), timeout_s + 60))

    def check(self, script: str, timeout_s: int = 900) -> str:
        """run()'s stdout; RuntimeError with the output when it exits non-zero."""
        rc, out, err = self.run(script, timeout_s)
        if rc != 0:
            raise RuntimeError(f"exit {rc}: {(err or out)[-2000:]}")
        return out
