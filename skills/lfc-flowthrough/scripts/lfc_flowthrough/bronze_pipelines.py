"""bronze_pipelines: the Lakeflow Connect pipelines an lfc_bronze landing makes when its pipelines are make (apply). Per
source connection (tenants on different connections don't share a source): one standard gateway (its staging in the
deployment's staging schema) and one continuous ingestion pipeline reading it, writing each of that connection's tenants'
tables into the tenant's bronze schema. make() records each pipeline before it is created (remove() finds it by name when
no id was kept, as for the gateway route); wait_up() starts each gateway and its first ingestion update and waits for
them (the check, path 3: the snapshot land waits for all of them). A library module: apply and the check call it."""
from __future__ import annotations

import re
import time


def groups(d: dict) -> list:
    """The landing's tenants by source connection, in config order: [(connection, [tenant entry, ...]), ...]."""
    out: dict = {}
    for t in d["tenants"]:
        out.setdefault(t["connection"], []).append(t)
    return list(out.items())


ROLES = ("gateway", "ingestion")


def new_name(p, role: str, connection: str, taken: set) -> str:
    """A connection's pipeline name when none is recorded for it (the plan's rule: lfc_log_silver's
    bronze_pipeline_name, so the plan text shows the names apply makes)."""
    from lfc_log_silver import flowthrough_plan
    return flowthrough_plan.bronze_pipeline_name(p.base, role, p.epoch, connection, taken)


def gateway_spec(d: dict, name: str, connection: str) -> dict:
    """The gateway's body: a continuous gateway on the connection, staging in the deployment's staging schema."""
    from lfc_change_source import cdc_pipeline
    return cdc_pipeline.gateway(name, connection, d["catalog"], d["staging"])


def ingestion_spec(d: dict, name: str, gateway_id: str, tenants: list) -> dict:
    """The ingestion pipeline's body: each of the given tenants' listed tables, from the source's tenant schema into the
    tenant's bronze schema (<bronze catalog>.<bronze schema with {tenant}>), always SCD type 1: the lfc_bronze route reads
    bronze as one row a key and keeps the history itself (one version per key per LFC commit)."""
    from lfc_change_source import cdc_pipeline
    b = d["bronze"]
    objs = [cdc_pipeline.table(d["database"], t["tenant"], table, b["catalog"], b["schema"].format(tenant=t["tenant"]),
                               scd="SCD_TYPE_1")
            for t in tenants for table in d["tables"]]
    return cdc_pipeline.ingestion(name, b["catalog"], b["schema"].format(tenant=tenants[0]["tenant"]), objs,
                                  gateway_id=gateway_id, continuous=bool(b.get("continuous", True)))


def make(api, d: dict, p, rows: list, record) -> list:
    """Per source connection, the gateway then the ingestion pipeline reading it: [{"connection", "gateway", "ingestion"}]
    (the ids). A connection's pipelines are matched by the connection their records carry (detail), so their names and
    ids follow the connection, not the order of the tenants; a connection with none recorded gets new names (new_name).
    Every pipeline's spec is (re)put from the config (edit) when it's kept (recorded with its id) or found by name (one an
    earlier apply stopped before recording its id, or someone else's: not ours to remove); a new one is recorded before
    it's created (id None) and again with its id. rows: the deployment's pipeline rows ({name, id, created, detail}).
    record(name, role, id, created, connection)."""
    from lfc_change_source import pipeline
    recorded = {(r["detail"]["connection"], r["detail"]["role"]): r for r in rows
                if (r.get("detail") or {}).get("role") in ROLES and "connection" in (r.get("detail") or {})}
    taken = {r["name"] for r in rows}
    out = []
    for conn, tenants in groups(d):
        ids = {"connection": conn}
        for role in ROLES:
            rec = recorded.get((conn, role))
            name = rec["name"] if rec else new_name(p, role, conn, taken)
            taken.add(name)
            spec = (gateway_spec(d, name, conn) if role == "gateway"
                    else ingestion_spec(d, name, ids["gateway"], tenants))
            if rec and rec["id"]:
                ids[role] = rec["id"]
                pipeline.edit(api, ids[role], spec)
                continue
            found = pipeline.find(api, name)
            if found:
                ids[role] = found[0]
                record(name, role, found[0], False, conn)
                pipeline.edit(api, ids[role], spec)
                continue
            record(name, role, None, True, conn)
            # created from its spec and never put again here: a put restarts the pipeline's running update
            ids[role] = pipeline.create(api, spec, view_group="users")   # CAN_VIEW for the users group
            record(name, role, ids[role], True, conn)
        out.append(ids)
    return out


ACTIVE = ("QUEUED", "CREATED", "WAITING_FOR_RESOURCES", "INITIALIZING", "SETTING_UP_TABLES", "RUNNING", "STOPPING")


def _update_for(api, pid: str, want: str) -> str:
    """The pipeline's latest update when it is still active or already in the wanted state (a pipeline running since its
    create, or a check's earlier run: not started again); else a new update."""
    from lfc_change_source import pipeline
    upd = pipeline.newest_update(api, pid)
    if upd:
        state = str(pipeline.get_update(api, pid, upd).get("state") or "")
        if state in ACTIVE or state == want:
            return upd
    return pipeline.start_update(api, pid)


GRACE_S = 120   # a FAILED or CANCELED update fails a wait only when no newer update has started within this long


def _wait_one(api, role: str, pid: str, want: str, wait_s: float, every_s: float, clock, sleep,
              grace_s: float = GRACE_S) -> list:
    """Waits for the pipeline, not for one update: each poll reads the newest update. A FAILED or CANCELED update fails the
    wait only when no newer update has started within grace_s (a continuous pipeline can cancel its update and start
    another on its own), or at once when the pipeline's own state is FAILED. -> the update ids seen, in order."""
    from lfc_change_source import pipeline
    seen = [_update_for(api, pid, want)]
    t0 = clock()
    bad_since = None
    while True:
        if str(pipeline.get(api, pid).get("state") or "") == "FAILED":
            raise RuntimeError(f"{role} pipeline {pid}: the pipeline is FAILED (updates seen: {', '.join(seen)})")
        newest = pipeline.newest_update(api, pid) or seen[-1]
        if newest not in seen:
            seen.append(newest)
            bad_since = None   # a newer update started: its state decides from here
        state = str(pipeline.get_update(api, pid, newest).get("state") or "")
        if state == want:
            return seen
        if state in ("FAILED", "CANCELED"):
            bad_since = clock() if bad_since is None else bad_since
            if clock() - bad_since > grace_s:
                raise RuntimeError(f"{role} pipeline {pid}: update {newest} {state} and no newer update in "
                                   f"{grace_s:.0f} s (updates seen: {', '.join(seen)})")
        else:
            bad_since = None
        if clock() - t0 > wait_s:
            raise RuntimeError(f"{role} pipeline {pid}: update {newest} still {state or 'not started'} after "
                               f"{wait_s:.0f} s (waiting for {want}; updates seen: {', '.join(seen)})")
        sleep(every_s)


def wait_up(api, pipelines: list, ingestion_done: str = "COMPLETED", wait_s: float = 1800, every_s: float = 15,
            clock=time.time, sleep=time.sleep, grace_s: float = GRACE_S) -> dict:
    """For each connection's {"gateway": id, "ingestion": id}: the gateway's update runs (the gateway is up), then the
    ingestion pipeline's reaches ingestion_done (COMPLETED for a triggered ingestion, RUNNING for a continuous one: its
    update never completes; the check then waits for the tables' first commits, bronze_check). -> {pipeline id: the
    update ids seen}. Each wait is wait_s at most; see _wait_one for failed and canceled updates."""
    seen = {}
    for ids in pipelines:
        seen[ids["gateway"]] = _wait_one(api, "gateway", ids["gateway"], "RUNNING", wait_s, every_s, clock, sleep,
                                         grace_s)
        seen[ids["ingestion"]] = _wait_one(api, "ingestion", ids["ingestion"], ingestion_done, wait_s, every_s, clock,
                                           sleep, grace_s)
    return seen
