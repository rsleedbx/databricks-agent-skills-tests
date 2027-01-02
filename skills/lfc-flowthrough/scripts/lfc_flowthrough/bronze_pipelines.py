"""bronze_pipelines: the Lakeflow Connect pipelines an lfc_bronze landing makes when its pipelines are make (apply): one
standard gateway (its staging schema in the deployment's staging) and one continuous ingestion pipeline reading it, writing
each tenant's tables into its bronze schema. make() records each pipeline before it is created (remove() finds it by
name when no id was kept, as for the gateway route); wait_up() starts the gateway and its first ingestion update and waits
for them (the check, path 3: the snapshot land waits for it). A library module: apply and the check call it; the route's
module doesn't."""
from __future__ import annotations

import time


def names(p) -> dict:
    """The pipelines' names: {"gateway", "ingestion"}, the plan's base and epoch (one deployment's)."""
    return {"gateway": f"{p.base}_bgw_{p.epoch}", "ingestion": f"{p.base}_bap_{p.epoch}"}


def gateway_spec(d: dict, name: str) -> dict:
    """The gateway's body: a continuous gateway on the landing's connection (its tenants' connection), staging in the
    deployment's staging schema."""
    from lfc_change_source import cdc_pipeline
    return cdc_pipeline.gateway(name, d["tenants"][0]["connection"], d["catalog"], d["staging"])


def ingestion_spec(d: dict, name: str, gateway_id: str) -> dict:
    """The ingestion pipeline's body: every tenant's listed table, from the source's tenant schema into the tenant's bronze
    schema (<bronze catalog>.<bronze schema with {tenant}>), SCD type 2 when the deployment keeps history."""
    from lfc_change_source import cdc_pipeline
    b = d["bronze"]
    scd = "SCD_TYPE_2" if d.get("history") else "SCD_TYPE_1"
    objs = [cdc_pipeline.table(d["database"], t["tenant"], table, b["catalog"], b["schema"].format(tenant=t["tenant"]),
                               scd=scd)
            for t in d["tenants"] for table in d["tables"]]
    return cdc_pipeline.ingestion(name, b["catalog"], b["schema"].format(tenant=d["tenants"][0]["tenant"]), objs,
                                  gateway_id=gateway_id, continuous=bool(b.get("continuous", True)))


def make(api, d: dict, p, known: dict, record) -> dict:
    """The gateway, then the ingestion pipeline reading it: {role: pipeline id}. Every pipeline's spec is (re)put from the
    config (edit) when it's kept (known: {name: (id, created)} from an earlier apply) or found by name (one an earlier apply
    stopped before recording its id, or someone else's: not ours to remove); a new one is recorded before it's created
    (id None) and again with its id (record(name, role, id, created))."""
    from lfc_change_source import pipeline
    n, ids = names(p), {}
    for role, name in (("gateway", n["gateway"]), ("ingestion", n["ingestion"])):
        spec = gateway_spec(d, name) if role == "gateway" else ingestion_spec(d, name, ids["gateway"])
        if name in known and known[name][0]:
            ids[role] = known[name][0]
            pipeline.edit(api, ids[role], spec)
            continue
        found = pipeline.find(api, name)
        if found:
            ids[role] = found[0]
            record(name, role, found[0], False)
            pipeline.edit(api, ids[role], spec)
            continue
        record(name, role, None, True)
        ids[role] = pipeline.create(api, spec, view_group="users")   # CAN_VIEW for the users group
        record(name, role, ids[role], True)
    return ids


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


def wait_up(api, ids: dict, ingestion_done: str = "COMPLETED", wait_s: float = 1800, every_s: float = 15,
            clock=time.time, sleep=time.sleep) -> None:
    """Starts the gateway and waits for its update to be RUNNING (the gateway is up), then starts the ingestion pipeline's
    first update and waits for it to reach ingestion_done: COMPLETED for a triggered ingestion, RUNNING for a continuous
    one (its update never completes; the check then waits for the tables' first commits, bronze_check). A failed or
    canceled update is refused at once; each wait is wait_s at most."""
    from lfc_change_source import pipeline
    for role, want in (("gateway", "RUNNING"), ("ingestion", ingestion_done)):
        upd = _update_for(api, ids[role], want)
        t0 = clock()
        while True:
            state = str(pipeline.get_update(api, ids[role], upd).get("state") or "")
            if state == want:
                break
            if state in ("FAILED", "CANCELED"):
                raise RuntimeError(f"{role} pipeline {ids[role]}: update {upd} {state}")
            if clock() - t0 > wait_s:
                raise RuntimeError(f"{role} pipeline {ids[role]}: update {upd} still {state or 'not started'} after "
                                   f"{wait_s:.0f} s (waiting for {want})")
            sleep(every_s)
