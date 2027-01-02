"""lfc_flowthrough.deploy: a flowthrough config (the FlowThrough YAML v1, read only through the tests repo's
lfc_log_silver.flowthrough_config: settings() is the one place that knows its shape) carried out. The tests repo's
lfc_log_silver.flowthrough_plan.plan() says what the config needs (a dry run); apply() checks it again (check=True),
asks, then creates what is missing, in order:

  schemas      the control schema (change log and state), the gateways' staging schema, the snapshot copies'
               schema, the silver schema
  change log   <catalog>.<control>.cdc_log (lfc-change-source land.ensure_log)
  gateways     gateway: one GatewayProducer each (the gateway pipeline, our task with its tenants' tables, its update
               up; the gateway snapshots each new table on its own). integrated_cdc: one integrated CDC pipeline each
               (lfc_gateway_control.integrated_gateway: its tenants' tables, one destination name a table, never written),
               its first validate-only update started; the land job starts the next one each round
  code         this repo's packages the jobs import (lfc_flowthrough and lfc_log_silver among them), in a code folder
               shared by every deployment of the same files (~/.flowthrough/code/<content hash>, uploaded only when
               its marker file is missing, the files in parallel); the deployment's own folder
               (~/.flowthrough/<control>) holds only its files (the hot pipelines' table lists, Debezium's notebook)
  hot          the hot tier (table objects with flowthrough.method auto_cdc): one AUTO CDC pipeline a flows_per_pipeline tables (serverless, over the change log into the
               silver schema, one flow a table name across tenants), made triggered; its first round with a table list
               makes it continuous (hot.hot_sync)
  jobs         the plan's: <base>_land_<epoch> and <base>_silver_<epoch> (serverless; on the round schedule only with
               scheduled=True). None when every table is on AUTO CDC on the gateway route (flowthrough_plan.hot_only):
               then apply's last step is hot.hot_wait, the hot pipelines started on the gateways' staging once every
               hot table is staged (`hot` again for a pair staged later)

Every pipeline and job gets CAN_VIEW for workspace users. What it made is kept in <catalog>.<silver>._flowthrough_deploy,
one row a resource (the deploy row holds the deployment's record, rounds' input); a rerun reads its epoch
from there, so the names stay and only what's missing is made. remove() deletes what that table lists (a dry run unless
delete=True; each hot pipeline stopped and checked idle first); only what this deployment made is deleted. One deployment a silver schema. table_configuration
flowthrough.method pins every table's silver cell. Routes: gateway; integrated_cdc; debezium_zerobus (schemas, the change log Debezium's
Zerobus sink writes into, a Volume for its _sources.yaml and _schema/, the silver job over lfc-fanin fanin_dbz_zbus; no
hot tier). crdb_changefeed is refused. With the configuration's flowthrough.debezium.* settings (a source on a classic
cluster's driver, lfc-source-classic), apply also starts Debezium Server on that cluster (the tests repo's
zerobus_debezium.run_in_ws: capture on, its own initial snapshot, kept running) and stop() stops it; without them
Debezium Server is yours to run, and apply prints where it writes.

    python3 skills/lfc-flowthrough/scripts/flowthrough_deploy.py apply flowthrough.yaml --profile P [--yes] [--scheduled] [--warehouse ID] [--package URL]
    python3 skills/lfc-flowthrough/scripts/flowthrough_deploy.py status flowthrough.yaml --profile P
    python3 skills/lfc-flowthrough/scripts/flowthrough_deploy.py run land|silver flowthrough.yaml --profile P      # a job's work from the laptop
    python3 skills/lfc-flowthrough/scripts/flowthrough_deploy.py hot flowthrough.yaml --profile P [--hot-wait S]  # no job: hot lists from staging again
    python3 skills/lfc-flowthrough/scripts/flowthrough_deploy.py stop flowthrough.yaml --profile P                 # gateways and hot pipelines stopped (kept)
    python3 skills/lfc-flowthrough/scripts/flowthrough_deploy.py remove flowthrough.yaml --profile P [--delete]
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor

from . import skill_paths as skills
from . import hot

STATE = "_flowthrough_deploy"
STATE_COMMENT = ("lfc_flowthrough apply: every resource one FlowThrough deployment made (one row each, "
                 "rewritten when made again); the deploy row's detail is the deployment's record. remove() deletes "
                 "what is listed here.")
STATE_COLUMNS = {
    "kind": "deploy, schema, table, gateway, folder or job.",
    "name": "The resource's name (a schema or table quoted catalog.schema[.table]; a folder its workspace path).",
    "id": "Its id: a pipeline or job id, or the name again for a schema, table or folder.",
    "created": "true when this deployment made it (false: it was there already, so remove() leaves it).",
    "detail": "JSON: what else is known (a gateway's tenants and tables; the deploy row: the record and the config).",
    "at": "When the row was written.",
}
JOB_FILE = "flowthrough_job.py"
JOB_SOURCE = ("import os, sys\nsrc = sys.argv[sys.argv.index('--src') + 1]\n"
              "for s in sorted(os.listdir(os.path.join(src, 'skills'))):   # each uploaded skill's packages\n"
              "    sys.path.insert(0, os.path.join(src, 'skills', s))\n"
              "from lfc_flowthrough import job\nrc = job.job_main(sys.argv[1:])\n"
              "if rc:   # sys.exit(0) in a job's Python task fails the run (SystemExit: 0)\n    sys.exit(rc)\n")


class RemoveFailed(RuntimeError):
    """remove() went through every step; these failed (not-found steps count as removed)."""


class Refused(RuntimeError):
    """apply() won't go ahead: a check failed, the cost ceiling is exceeded, or the config asks for what it can't
    make yet."""


def _q(n: str) -> str:
    return "`" + n.replace("`", "``") + "`"


def _lit(v) -> str:
    from lfc_change_source.fanin_state import lit   # imported when called (see _q)
    return lit(v)


def _plan_mod():
    skills.add()
    from lfc_log_silver import flowthrough_plan
    return flowthrough_plan


def settings(config):
    """The config read flat (lfc_log_silver.flowthrough_config.Settings): YAML text, a dict, or Settings already."""
    skills.add()
    from lfc_log_silver import flowthrough_config
    return config if isinstance(config, flowthrough_config.Settings) else flowthrough_config.settings(config)


ROUTES = ("gateway", "integrated_cdc", "debezium_zerobus", "lfc_bronze")   # crdb_changefeed: refused (lfc_fanin fanin_crdb_cdf, not wired here yet)


def jobs_of(p) -> list:
    """The jobs apply makes, from the plan's: land and silver, each when the plan has it (Debezium's entry is no job
    apply makes; a hot-only deployment, flowthrough_plan.hot_only, has neither)."""
    return [w for w in ("land", "silver") if any(j["name"].startswith(f"{p.base}_{w}_") for j in p.jobs)]


def gateway_route(p) -> bool:
    """A route whose changes a gateway stages (gateway, integrated_cdc) on one of the deployment's landings: a staging
    schema and a land job."""
    from lfc_log_silver.flowthrough_config import STAGED
    return any(L.route in STAGED for L in p.settings.landings)


def snapshot_engine(source_type: str) -> str:
    """A source type's snapshot engine (flowthrough_plan.SNAPSHOT_ENGINE), zerobus_debezium's name for it."""
    from lfc_log_silver.flowthrough_plan import SNAPSHOT_ENGINE
    return SNAPSHOT_ENGINE[source_type]
NOTEBOOK = "skills/zerobus-debezium-test/notebooks/debezium-server-zerobus.py"   # in the tests repo


def debezium_of(config) -> dict | None:
    """The flowthrough.debezium.* settings (flowthrough_config.debezium), or None when the configuration has none:
    Debezium is yours. ConfigError (a ValueError) names every missing or wrong key when some are given."""
    s = settings(config)
    from lfc_log_silver import flowthrough_config as fc
    if not any(k.startswith("flowthrough.debezium.") for k in s.configuration):
        return None
    return fc.debezium(s)


def producer_name(p, L=None) -> str:
    """Debezium Server's slot name for run_in_ws: one a deployment (its secret key and offsets folder follow it); a landing
    of its own (a flowthrough_gateways entry's) has its name after the epoch."""
    return f"ft-{p.epoch}" if L is None or L.spec is None else f"ft-{p.epoch}-{L.name}"


def debezium_args(p, notebook: str, package: str, profile: str | None = None, L=None) -> list:
    """run_in_ws's arguments for one Debezium landing's Debezium Server (L: default the config's own): its log the
    landing's change log, its contract in the landing's Volume, its own snapshot (the log's read events), no silver of its
    own (the silver job runs the rounds), left running; only that landing's tenants and connection. The source: test and
    debug, cluster (the classic cluster's driver, Debezium there too, capture on); else outside: the connection's login
    (host, port, user given or the connection's), its password a key in the scope, Debezium on server_cluster or serverless,
    the customer's own capture."""
    s, n = p.settings, _plan_mod().names(p)
    L = L or s.landings[0]
    d = landing_debezium(p, L)
    out = ["--catalog", n["catalog"], "--schema", n["control"],
           "--volume", n["landing_volumes"][L.name].rsplit("/", 1)[1],   # run_in_ws takes the Volume's name
           "--engine", snapshot_engine(s.type), "--slot-name", producer_name(p, L),
           "--database", L.database, "--source-schema", ",".join(L.tenants), "--tables", ",".join(p.tables),
           "--classic-snapshot", d["snapshot"], "--notebook", notebook, "--package", package,
           "--zb-client-id", d["zerobus.client_id"], "--scope", d["zerobus.secret_scope"],
           "--rounds", "0", "--keep-running", "--no-dashboard", "--under-flowthrough"]
    if len(s.landings) > 1:   # a landing's own change log (the config's own landing's is cdc_log, as before)
        out += ["--log-table", _plan_mod().landing_log(s, L)]
    if d["cluster"]:   # test and debug: the source on the classic cluster's driver, Debezium Server on the same cluster
        out += ["--classic-cluster", d["cluster"], "--classic-slot", d["slot"], "--debezium-cluster", d["cluster"],
                "--capture"]
    else:   # outside: the connection's login (host, port, user given, else the connection's), no capture here
        out += ["--connection", L.connection, "--password-key", d["password_key"]]
        if d["host"]:
            out += ["--host", d["host"], "--port", d["port"], "--user", d["user"]]
        if d["server_cluster"]:
            out += ["--debezium-cluster", d["server_cluster"]]
    if d["source_catalog"]:
        out += ["--source-catalog", d["source_catalog"]]
    return out + (["--profile", profile] if profile else [])


def package_url(repo: str | None = None) -> str:
    """The tests repo's archive at its checkout's commit (a commit, not a branch: an all-purpose cluster's job
    environment can keep an earlier install of a branch URL); Refused when that commit isn't pushed."""
    import subprocess
    repo = repo or skills.tests_repo()

    def git(*a):
        return subprocess.run(["git", "-C", repo, *a], capture_output=True, text=True, check=True).stdout.strip()
    sha = git("rev-parse", "HEAD")
    if not git("branch", "-r", "--contains", sha):
        raise Refused(f"the tests repo's commit {sha[:12]} ({repo}) is on no remote branch: push it, or give --package")
    url = git("remote", "get-url", "origin")
    m = re.search(r"github\.com[:/]([^/]+)/([^/]+?)(\.git)?$", url)
    if not m:
        raise Refused(f"the tests repo's origin {url} is not on github.com: give --package")
    return f"https://github.com/{m.group(1)}/{m.group(2)}/archive/{sha}.zip"


def schemas_of(p) -> list:
    """The schemas apply makes, unquoted, the silver one first: the gateway route's staging and snapshot copies too, and
    with more than one landing each landing's silver schema (<silver>__<landing>)."""
    n = _plan_mod().names(p)
    out = [n["silver"], n["control"]] + ([n["staging"], n["snap"]] if gateway_route(p) else [])
    if any(_plan_mod().bronze_makes(L) for L in p.settings.landings) and n["staging"] not in out:
        out.insert(2, n["staging"])   # a bronze landing's pipelines make stage in it (no snapshot copies)
    if len(p.settings.landings) > 1:
        out += [n["landing_silvers"][L.name] for L in p.settings.landings]
    return out


def debezium_settings(p, L=None) -> dict:
    """debezium_zerobus: what Debezium Server (deployed by you, not by apply) writes to, for the silver job to read
    (lfc-fanin fanin_dbz_zbus): its Zerobus target table and the Volume for _sources.yaml and _schema/ (L: default the
    config's own landing)."""
    n = _plan_mod().names(p)
    L = L or p.settings.landings[0]
    return {"zerobus_table": n["landing_logs"][L.name].replace("`", ""), "snapshot_volume": n["landing_volumes"][L.name],
            "destination_prefix": f"{L.database}.<tenant>"}


def landing_debezium(p, L) -> dict | None:
    """A landing's flowthrough.debezium.* settings (debezium() checks them, ConfigError names every wrong key), None when
    it has none (Debezium is yours to run)."""
    if not L.debezium:
        return None
    skills.add()
    from lfc_log_silver import flowthrough_config as fc
    return fc.debezium({"configuration": {fc.DEBEZIUM_PREFIX + k: v for k, v in L.debezium.items()}})



def job_plan(p) -> list:
    """The jobs apply makes, from the plan's: (what, name, landing) for each land job (the landing it lands: the config's
    own, or a flowthrough_gateways entry's name) and the silver job (landing None). Debezium's entry is no job apply makes."""
    own = p.settings.landings[0].name
    out = []
    for what in ("land", "silver"):
        pre = f"{p.base}_{what}_"
        for j in p.jobs:
            if not j["name"].startswith(pre):
                continue
            rest = j["name"][len(pre):]
            lname = (own if rest == str(p.epoch) else rest[:-len(f"_{p.epoch}")]) if what == "land" else None
            out.append((what, j["name"], lname))
    return out



def gateway_landings(d: dict) -> dict:
    """{gateway name: its landing's name} from the record's landings (a record with one landing: {} -> rounds.landing_view
    returns the record as it is)."""
    return {g: x["name"] for x in d.get("landings") or [] for g in x["gateways"]}


def bronze_schemas(session, config, d: dict, have: dict) -> list:
    """Each tenant's bronze schema of an lfc_bronze landing (<bronze catalog>.<schema with {tenant}>) made if missing and
    recorded as a schema row (remove() drops the ones apply made); the ones there before are left as they are.
    have: the manifest's rows by (kind, name). -> the schemas (quoted names)."""
    b = d["bronze"]
    names = sorted({b["schema"].format(tenant=t["tenant"]) for t in d["tenants"]})
    there = _existing_schemas(session, b["catalog"], names)
    key = {x: f"{_q(b['catalog'])}.{_q(x)}" for x in names}
    _records(session, config, [
        ("schema", key[x], x, have[("schema", key[x])]["created"] if ("schema", key[x]) in have else x.lower() not in there,
         None) for x in names])
    for x in names:
        session.sql(f"CREATE SCHEMA IF NOT EXISTS {key[x]}").collect()
    return [key[x] for x in names]


def record_of(p) -> dict:
    """The deployment's record (rounds' input); gateway ids are filled in as they're made. Each gateway carries its
    own connection (a flowthrough_gateways entry's, else the config's). Its read_from is recorded for status only: the
    connection's applicationIntent is what sends snapshot reads to the secondary, and plan checks it a connection.
    The top-level route, log, database and tenants are the config's own landing's. With more than one landing (tenants
    on different routes) "landings" lists each one: its name, route, connection, capture, tenants, database, change log,
    silver schema, Debezium settings (or null) and gateways."""
    s, n = p.settings, _plan_mod().names(p)
    lands = s.landings
    groups = [(c or s.connection, t) for c, _, ts in _plan_mod().connection_groups(s) for t in ts]   # rounds.tenants_of

    def entry(t, conn, db):
        return {"tenant": t, "label": f"{db}.{t}", "database": db, "connection": conn}
    if len(lands) == 1:
        tenants, database = [entry(t, c, s.database) for c, t in groups], s.database
    else:
        tenants, database = [entry(t, c, lands[0].database) for c, t in groups if t in lands[0].tenants], lands[0].database
    d = {"catalog": n["catalog"], "control": n["control"], "staging": n["staging"], "silver": n["silver"],
         "log": n["log"], "database": database, "source_type": s.type,
         "history": s.history, "tables": list(p.tables),
         "round_minutes": s.round_minutes, "route": s.route,
         "volume": n["volume"], "method": s.bulk_method,
         "methods": {m.table: m.method for m in p.methods if m.method not in ("auto_cdc", s.bulk_method)},
         "absent": [[t, x] for x, have in p.presence.items() for t in p.tenants if t not in have],
         "tenants": tenants,
         "hot": [{"name": h.name, "id": None, "flows": list(h.flows), "tables_json": None, "source": h.source,
                  "gateways": list(h.gateways)} for h in p.hot],
         "gateways": [{"name": g.name, "id": None, "connection": g.connection or s.connection,
                       "read_from": g.read_from, "tenants": list(g.tenants)} for g in p.gateways]}
    if s.route == "lfc_bronze":   # the landing's settings; apply adds each table's keys and columns (bronze_landing.read_tables)
        d["bronze"] = dict(lands[0].bronze)
    if len(lands) > 1:
        conn = {t: c for c, t in groups}
        landings = []
        for L in lands:
            landings.append({
                "name": L.name, "route": L.route, "connection": L.connection, "capture": L.capture,
                "tenants": [entry(t, conn.get(t, L.connection), L.database) for t in L.tenants],
                "database": L.database, "log": n["landing_logs"][L.name],
                "silver": f"{_q(n['catalog'])}.{_q(n['landing_silvers'][L.name])}",
                "debezium": landing_debezium(p, L) if L.route == "debezium_zerobus" else None,
                **({"bronze": dict(L.bronze)} if L.route == "lfc_bronze" else {}),
                "gateways": [g.name for g in p.gateways if g.tenants and g.tenants[0] in L.tenants]})
        d["landings"] = landings
    return d


def state_table(config) -> str:
    s = settings(config)
    return f"{_q(s.catalog)}.{_q(s.schema)}.{_q(STATE)}"


def _exists_schema(session, catalog: str, schema: str) -> bool:
    return schema.lower() in _existing_schemas(session, catalog, [schema])


def _existing_schemas(session, catalog: str, schemas: list) -> set:
    """Which of the schemas exist (lower case), in one SHOW SCHEMAS (its LIKE takes a|b alternatives)."""
    rows = session.sql(f"SHOW SCHEMAS IN {_q(catalog)} LIKE {_lit('|'.join(schemas))}").collect()
    want = {x.lower() for x in schemas}
    return {str(r[0]).lower() for r in rows} & want


def manifest(session, config) -> list:
    """Every row of the deployment's table ([] when there's none yet): [{kind, name, id, created, detail}]."""
    s = settings(config)
    if not _exists_schema(session, s.catalog, s.schema):
        return []
    try:
        rows = session.sql(f"SELECT kind, name, id, created, detail FROM {state_table(config)} ORDER BY at").collect()
    except Exception as e:
        if "TABLE_OR_VIEW_NOT_FOUND" in str(e) or "not found" in str(e).lower():
            return []
        raise
    return [{"kind": r[0], "name": r[1], "id": r[2] if r[2] not in (None, "", "None") else None, "created": _true(r[3]), "detail": json.loads(r[4] or "{}")}
            for r in rows]


def _true(v) -> bool:
    """A BOOLEAN cell as Spark (True) or the statement API ("true") returns it."""
    return v is True or str(v).lower() == "true"


def others(rows: list, base: str, epoch=None) -> list:
    """The deployments other than this config's in a silver schema's table (deploy rows of another base, or of
    another epoch when one is given): the table's rows carry no deployment column, so one deployment a schema."""
    return sorted(r["name"] for r in rows if r["kind"] == "deploy" and not (
        r["name"] == f"{base}_{epoch}" if epoch is not None else re.fullmatch(re.escape(base) + r"_\d+", r["name"])))


def mine(session, config) -> list:
    """manifest(), refused when the table holds another config's deployment (others())."""
    s = settings(config)
    rows = manifest(session, s)
    other = others(rows, _plan_mod().base_name(s.connection))
    if other:
        raise Refused(f"silver schema {s.schema} holds another deployment ({', '.join(other)}), "
                      "not this config's")
    return rows


def _ensure_state(session, config) -> None:
    cols = ", ".join(f"{c} {'BOOLEAN' if c == 'created' else 'TIMESTAMP' if c == 'at' else 'STRING'} "
                     f"COMMENT {_lit(t)}" for c, t in STATE_COLUMNS.items())
    session.sql(f"CREATE TABLE IF NOT EXISTS {state_table(config)} ({cols}) COMMENT {_lit(STATE_COMMENT)}").collect()


def _record(session, config, kind: str, name: str, id_, created: bool, detail: dict | None = None) -> None:
    """One row a (kind, name): written again when made again, created kept true once true."""
    _records(session, config, [(kind, name, id_, created, detail)])


def _records(session, config, rows: list) -> None:
    """_record for many rows ((kind, name, id, created, detail)), in one MERGE."""
    if not rows:
        return
    t = state_table(config)
    src = " UNION ALL ".join(
        f"SELECT {_lit(kind)} AS kind, {_lit(name)} AS name, {'CAST(NULL AS STRING)' if id_ is None else _lit(str(id_))} AS id, "
        f"{'true' if created else 'false'} AS created, {_lit(json.dumps(detail or {}, default=str))} AS detail, "
        "current_timestamp() AS at" for kind, name, id_, created, detail in rows)
    session.sql(f"MERGE INTO {t} AS t USING ({src}) AS s ON t.kind = s.kind AND t.name = s.name "
                "WHEN MATCHED THEN UPDATE SET t.id = s.id, t.created = t.created OR s.created, t.detail = s.detail, "
                "t.at = s.at WHEN NOT MATCHED THEN INSERT *").collect()


def previous_epoch(session, config, rows: list | None = None) -> int | None:
    """The epoch of an earlier apply of this config (its deploy row), so a rerun keeps the names. rows: manifest()'s,
    when read already."""
    for r in manifest(session, config) if rows is None else rows:
        if r["kind"] == "deploy":
            return int(r["detail"]["epoch"])
    return None


def refusals(p) -> list:
    """Why apply won't carry out this plan (empty: it will)."""
    out = [f"check failed: {what}" for s, what in p.checks if s == "FAIL"]
    out += [w for w in p.warnings if "above flowthrough.max_dbu_per_hour" in w]
    lands = p.settings.landings
    dbz_lands = [L for L in lands if L.route == "debezium_zerobus"]
    if dbz_lands:
        out += [w for w in p.warnings if "apply refuses" in w]
    for L in dbz_lands:
        try:
            dbz = landing_debezium(p, L)
        except ValueError as e:   # flowthrough_config's ConfigError: every missing or wrong key named
            dbz = None
            out.append(str(e).replace("\n", "; "))
        # an outside source with no source_catalog: its silver contract is read through the connection (the zerobus
        # route's columns_read -> remote_schema: columns, keys, precision), so no refusal here
        if dbz and len(L.tenants) > 1:   # the log snapshot covers every tenant's schema, and the round reads its contract
            if dbz["snapshot"] != "debezium":
                out.append(f"flowthrough.debezium.* with {len(L.tenants)} tenants needs the classic snapshot debezium "
                           f"(the jdbc snapshot writes no per-tenant contract yet), not {dbz['snapshot']}")
            if snapshot_engine(p.settings.type) == "oracle":
                out.append(f"{len(L.tenants)} tenants on Oracle: the connector takes one database schema (the first tenant's)")
    for L in lands:
        if L.route == "lfc_bronze" and len(lands) > 1:   # one bronze landing per deployment in this cut (a record's landings)
            out.append("lfc_bronze with more than one landing: not in this cut (a bronze landing is the config's own)")
        elif L.route not in ROUTES:
            out.append(f"transport {L.route}: apply makes the {' and '.join(ROUTES)} routes")
    route = p.settings.route
    out += [f"lfc_bronze pipelines make with continuous false: not in this cut (a triggered ingestion is never scheduled "
            "here; use continuous true, or pipelines existing)" for L in lands
            if _plan_mod().bronze_makes(L) and not L.bronze["continuous"]]
    if len(lands) > 1 and p.hot:   # the applier refuses this too, at silver time: refused here, before any object is made
        out.append("hot tables (flowthrough.method auto_cdc) with more than one landing: refused in this first cut "
                   "(one landing, or no auto_cdc tables)")
    if route == "debezium_zerobus" and p.hot:
        out.append("hot tables (flowthrough.method auto_cdc) with debezium_zerobus: its silver (lfc-fanin fanin_dbz_zbus) runs no AUTO CDC pipeline")
    stray = sorted({x for h in p.hot for x in h.flows} - set(p.tables))
    if stray:
        out.append(f"hot tables not among the tenants' tables: {', '.join(stray)}")
    if not p.tables:
        out.append("no tables: list them in include_tables (or let --check read them)")
    return out


def secret_refusals(api, p) -> list:
    """Why the plan can't run for want of a secret: each Debezium landing reads zb-client-secret from its
    zerobus.secret_scope, and an outside source's password_key from there too (a classic cluster's run puts its own
    password there). The scope's keys are listed (the secrets list API), never read: a missing key, or a scope that
    isn't there, is named (with its landing when there are more than one). [] when no landing has Debezium settings."""
    from lfc_rest import not_found
    multi = len(p.settings.landings) > 1
    out = []
    for L in p.settings.landings:
        if L.route != "debezium_zerobus":
            continue
        try:
            d = landing_debezium(p, L)
        except ValueError:   # its own refusal names it
            continue
        if not d:
            continue
        scope = d["zerobus.secret_scope"]
        keys = ["zb-client-secret"] + ([d["password_key"]] if not d["cluster"] and d["password_key"] else [])
        who = f" (landing {L.name})" if multi else ""
        try:
            got = api.get("/api/2.0/secrets/list", scope=scope) or {}
        except Exception as e:  # noqa: BLE001 -- a scope that isn't there is named; anything else raises
            if not_found(e):
                out.append(f"flowthrough.debezium.zerobus.secret_scope {scope}{who}: no such secret scope (it must hold "
                           f"{', '.join(keys)})")
                continue
            raise
        have = {str(x.get("key")) for x in got.get("secrets") or []}
        out += [f"secret {scope}/{k}{who}: missing (put it in the scope; the plan reads its key, never its value)"
                for k in keys if k not in have]
    return out


def folder(api, p) -> str:
    """The deployment's workspace folder for its code: under the signed-in user's home."""
    return f"/Workspace/Users/{api.me()['userName']}/.flowthrough/{_plan_mod().names(p)['control']}"


def _read(path: str) -> bytes:
    with open(path, "rb") as fh:
        return fh.read()


def code_files() -> dict:
    """{relative path: bytes}: this repo's packages the jobs import (lfc_flowthrough with them; their .py, .json,
    .yaml and .sql files, tests and caches left out), plus the job's entry file."""
    out = {JOB_FILE: JOB_SOURCE.encode()}
    for s in skills.FLOWTHROUGH:
        root = skills.folder(s)
        for d, dirs, files in os.walk(root):
            dirs[:] = [x for x in dirs if x not in ("__pycache__", "tests") and not x.startswith(".")]
            for f in files:
                if f.endswith((".py", ".json", ".yaml", ".sql")):
                    rel = os.path.relpath(os.path.join(d, f), root)
                    out[f"skills/{s}/{rel}"] = _read(os.path.join(d, f))
    return out


def _path_exists(api, path: str) -> bool:
    from lfc_change_source import jobs
    return jobs.path_exists(api, path)


def _make_folder(api, path: str) -> str:
    from lfc_change_source import jobs
    return jobs.make_folder(api, path)


CODE_MARKER = ".complete.json"   # written last: a code folder without it is a half upload, redone
UPLOAD_WORKERS = 8
UPLOAD_TRIES = 4
# the uploads' POSTs, which Rest doesn't retry (mkdirs and an import with overwrite are safe to repeat): a dropped
# connection again after 2, 4, 6 s (lfc_rest.retry_dropped)
UPLOAD_WAITS = tuple(2.0 * (i + 1) for i in range(UPLOAD_TRIES - 1))


def code_hash(files: dict) -> str:
    """The code version: sha256 over each file's relative path and bytes, in path order (12 hex digits)."""
    import hashlib
    h = hashlib.sha256()
    for rel in sorted(files):
        h.update(rel.encode() + b"\0" + hashlib.sha256(files[rel]).digest())
    return h.hexdigest()[:12]


def code_folder(api, files: dict) -> str:
    """The shared code folder for these files: ~/.flowthrough/code/<code_hash>, the same for every deployment of the
    same code."""
    return f"/Workspace/Users/{api.me()['userName']}/.flowthrough/code/{code_hash(files)}"


def upload(api, base: str, files: dict, workers: int = UPLOAD_WORKERS, sleep=time.sleep) -> int:
    """files under base: each folder made once, then the files imported in parallel (workers at a time), each retried
    after a dropped connection. The count uploaded."""
    import posixpath
    from concurrent.futures import ThreadPoolExecutor
    skills.add("lfc-change-source")
    from lfc_change_source import jobs
    from lfc_rest import retry_dropped
    dirs = sorted({posixpath.dirname(f"{base}/{rel}") for rel in files})
    for d in dirs:   # leaves only: mkdirs makes the parents
        if not any(o != d and o.startswith(d + "/") for o in dirs):
            retry_dropped(lambda d=d: jobs.make_folder(api, d), UPLOAD_WAITS, sleep)

    def one(item):
        rel, data = item
        retry_dropped(lambda: jobs.import_file(api, f"{base}/{rel}", data), UPLOAD_WAITS, sleep)
    with ThreadPoolExecutor(max_workers=max(1, workers)) as ex:
        list(ex.map(one, sorted(files.items())))
    return len(files)


def upload_code(api, files: dict, workers: int = UPLOAD_WORKERS, sleep=time.sleep) -> tuple:
    """The shared code folder for files, uploaded only when its marker is missing (a half upload is redone; the
    marker goes last): (folder, files uploaded: 0 when it was there)."""
    base = code_folder(api, files)
    if _path_exists(api, f"{base}/{CODE_MARKER}"):   # a GET: Rest retries a dropped connection itself
        return base, 0
    n = upload(api, base, files, workers, sleep)
    marker = json.dumps({"hash": code_hash(files), "files": len(files)}).encode()
    upload(api, base, {CODE_MARKER: marker}, 1, sleep)
    return base, n


def job_settings(p, what: str, base: str, scheduled: bool, landing: str | None = None) -> dict:
    """A deployment job's settings: serverless, one spark_python_task running job.job_main. A land job of a record with
    more than one landing gets --landing (the landing it lands); the silver job runs every landing."""
    n, m = _plan_mod().names(p), p.settings.round_minutes
    lands = p.settings.landings
    want = landing or lands[0].name
    name = next(nm for w_, nm, lname in job_plan(p) if w_ == what and (what == "silver" or lname == want))
    params = ["--what", what] + (["--landing", want] if len(lands) > 1 and what == "land" else [])
    s = {"name": name, "max_concurrent_runs": 1,
         "environments": [{"environment_key": "ft", "spec": {"client": "2"}}],
         "tasks": [{"task_key": what, "environment_key": "ft", "spark_python_task": {
             "python_file": f"{base}/{JOB_FILE}",
             "parameters": params + ["--deploy", f"{_q(n['catalog'])}.{_q(n['silver'])}.{_q(STATE)}",
                                     "--src", base]}}],
         "tags": {"flowthrough": n["control"]}}
    if scheduled:   # landing at the round's start, silver two minutes later
        first = 0 if what == "land" else 2 % m
        s["schedule"] = {"quartz_cron_expression": f"0 {first}/{m} * * * ?", "timezone_id": "UTC"}
    return s


def grant_job_view(api, job_id) -> None:
    from lfc_rest.compute import grant
    grant(api, "jobs", job_id, "CAN_VIEW", "users")


GATEWAY_STARTS = 8   # gateways started at once by apply


def _start(pr) -> tuple:
    """(the task written, None) or (None, what start raised): one gateway's start, for a pool."""
    try:
        return pr.start(), None
    except Exception as e:  # noqa: BLE001  raised by the caller, in the gateways' order
        return None, e


def apply(config, w, session, yes: bool = False, scheduled: bool = False, coefficients=None, out=print,
          ask=input, profile: str | None = None, package: str | None = None, hot_wait_s: float = 1800,
          timings: dict | None = None) -> list:
    """The config's plan checked, shown, confirmed (yes=True: no question), then made: the deployment's rows.
    profile: the laptop's CLI profile, for Debezium's start (run_in_ws signs in itself); package: its archive URL
    (default: the tests repo's commit, package_url). A deployment with no job (every table hot on the gateway route:
    flowthrough_plan.hot_only) ends with hot.hot_wait: its hot pipelines started on the gateways' staging once every
    hot table is staged, up to hot_wait_s (what isn't staged by then: run_hot again). timings: a dict filled with the
    parts' seconds (plan_check_s, schemas_s, change_log_s, gateways_up_s, code_s, hot_s, jobs_s, ...), in the order
    they're made; the same dict is printed as the last line. With more than one landing (tenants on different routes)
    each landing gets its own change log, gateways or Debezium Server, secrets and land job; the silver job runs all."""
    fp = _plan_mod()
    from lfc_rest import Rest
    c = fp.load(config)   # the config as given: kept in the deploy row
    api = Rest.of(w)
    t0 = time.time()
    rows = manifest(session, c)   # read once: the epoch, then what an earlier apply made
    p = fp.plan(c, session, check=True, coefficients=coefficients, epoch=previous_epoch(session, c, rows))
    out(p.summary())
    why = refusals(p) + secret_refusals(api, p)
    if why:
        raise Refused("; ".join(why))
    cs = p.settings   # read once; the deployment table's calls below take it
    lands = cs.landings
    withdbz = [L for L in lands if L.route == "debezium_zerobus" and landing_debezium(p, L)]
    if withdbz and not package:
        package = package_url()
    other = others(rows, p.base, p.epoch)
    if other:   # one deployment a silver schema: its table's rows have no deployment column
        raise Refused(f"silver schema {p.settings.schema} holds another deployment ({', '.join(other)}): "
                      "give this config its own silver schema, or remove that one first")
    have = {(r["kind"], r["name"]): r for r in rows}
    job_list = job_plan(p)
    njobs = len(job_list)
    out(f"\nWill make what is missing of: {len(p.schemas)} schemas, the change log"
        f"{'s' if len(lands) > 1 else ''}, {len(p.gateways)} gateways, "
        f"the code folder, {f'{len(p.hot)} hot pipeline' + ('s' if len(p.hot) != 1 else '') + ', ' if p.hot else ''}"
        f"{njobs} job{'s' if njobs != 1 else ''}{' and Debezium Server' + ('s' if len(withdbz) > 1 else '') if withdbz else ''} "
        f"({len(have)} rows recorded from an earlier apply)")
    if not yes and ask("Type yes to create them: ").strip().lower() != "yes":
        raise Refused("not confirmed")
    n, d = _plan_mod().names(p), record_of(p)
    if cs.route == "lfc_bronze":   # the tenants' bronze schemas' keys and columns, read before anything is made
        from . import bronze_schema
        d["bronze"]["tables"] = bronze_schema.read_tables(session, p, lands[0])
    d["jobs"] = jobs_of(p)   # the jobs this deployment's record says it has (a check reads them, not a plan again)
    timings = {} if timings is None else timings
    timings["plan_check_s"] = round(time.time() - t0, 1)

    t = time.time()   # 1. schemas (the silver one first: the deployment's table lives there)
    every = schemas_of(p)   # snap: the gateway rounds' snapshot copies (rounds)
    key = {sch: f"{_q(n['catalog'])}.{_q(sch)}" for sch in every}
    unknown = [sch for sch in every if ("schema", key[sch]) not in have]
    there = _existing_schemas(session, n["catalog"], unknown) if unknown else set()
    # made by us = as first recorded; each recorded before it's made, so remove() finds it
    made = {sch: have[("schema", key[sch])]["created"] if sch not in unknown else sch.lower() not in there
            for sch in every}
    session.sql(f"CREATE SCHEMA IF NOT EXISTS {key[n['silver']]}").collect()
    _ensure_state(session, cs)
    rows = [("schema", key[sch], sch, made[sch], None) for sch in every]
    if ("deploy", n["control"]) not in have:   # the epoch first: a rerun after a failure further on keeps the names
        rows.append(("deploy", n["control"], n["control"], True,
                     {"epoch": p.epoch, "deploy": d, "config": c, "src": None, "complete": False}))
    _records(session, cs, rows)   # one MERGE for every schema and the deploy row
    for sch in every[1:]:
        session.sql(f"CREATE SCHEMA IF NOT EXISTS {key[sch]}").collect()
    timings["schemas_s"] = round(time.time() - t, 1)

    t = time.time()   # 2. the change log, one per landing (the Zerobus envelope's for a Debezium landing)
    from lfc_change_source import land
    from lfc_log_silver.flowthrough_config import BOUND_ROUTES
    for L in lands:
        log = n["landing_logs"][L.name]
        if L.route == "debezium_zerobus":
            from lfc_change_source.producer import zerobus_log_sql   # (and its principal's grant, when the config names it)
            principal = (landing_debezium(p, L) or {}).get("zerobus.client_id")
            for st in zerobus_log_sql(log, principal):
                session.sql(st).collect()
        else:
            land.ensure_log(session, log, cdf=L.route in BOUND_ROUTES)   # the bound reads the log's change data feed
            if L.route == "lfc_bronze":   # its landing's progress table: a reader before the first land finds it empty
                land.ensure_progress(session, log)
        _record(session, cs, "table", log, log, made[n["control"]])
        if L.route == "debezium_zerobus":   # the Volume its side fills (_sources.yaml, _schema/)
            vol = n["landing_volumes"][L.name].rsplit("/", 1)[1]
            session.sql(f"CREATE VOLUME IF NOT EXISTS {_q(n['catalog'])}.{_q(n['control'])}.{_q(vol)}").collect()
            if not landing_debezium(p, L):
                out("Debezium Server (deployed by you) writes into: " + json.dumps(debezium_settings(p, L)))
    timings["change_log_s"] = round(time.time() - t, 1)

    if cs.route == "lfc_bronze" and lands[0].bronze["pipelines"] == "make":   # 2b. the bronze gateway and ingestion pipeline
        from . import bronze_pipelines
        t = time.time()
        bronze_schemas(session, cs, d, have)   # the tenants' bronze schemas: the ingestion pipeline writes into them
        known = {nm: (r["id"], r["created"]) for (kind, nm), r in have.items() if kind == "pipeline"}
        pipes = bronze_pipelines.make(api, d, p, known, lambda nm, role, id_, created, conn: _record(
            session, cs, "pipeline", nm, id_, created, {"role": role, "connection": conn}))
        for ids in pipes:
            out(f"bronze pipelines for {ids['connection']}: gateway {ids['gateway']}, ingestion {ids['ingestion']}")
        timings["bronze_pipelines_s"] = round(time.time() - t, 1)

    t = time.time()   # 3. gateways: made or reused by name, our task, up (each on its own landing's log and database)
    from lfc_change_source.producer import Spec

    from lfc_gateway_control import fanin_cdc as fanin
    from lfc_gateway_control import gateway_task as g
    from lfc_gateway_control.producer import GatewayProducer

    from . import rounds as fr
    land_of = gateway_landings(d)
    for gw in d["gateways"]:
        v = fr.landing_view(d, land_of.get(gw["name"]))
        if v["route"] == "integrated_cdc":
            integrated_up(api, session, cs, v, n, gw, have, out)
    ups = []
    for gw in d["gateways"]:
        v = fr.landing_view(d, land_of.get(gw["name"]))
        if v["route"] != "gateway":
            continue
        tables = tuple(f"{tn}.{x}" for tn, x in fr.pairs(v, gw["tenants"]))   # rounds' producer's list
        pr = GatewayProducer(Spec(gw["name"], v["log"], tables), w, session, gw["connection"], n["catalog"],
                             n["control"], v["database"], staging_schema=n["staging"], up_s=1800)
        r = have.get(("gateway", gw["name"]))
        new = r["created"] if r else not fanin.named(api, gw["name"])   # reused by name: not ours to delete
        if not r:   # recorded before it's made, so a start that fails part way still leaves it to remove()
            _record(session, cs, "gateway", gw["name"], None, new, {"tenants": gw["tenants"]})
        ups.append((gw, pr, new, tables))
    # every gateway started at once (each start waits for its gateway to be up); the records written one at a
    # time after, as a MERGE on the deployment table at once would conflict
    with ThreadPoolExecutor(max(1, min(GATEWAY_STARTS, len(ups)))) as ex:
        started = list(ex.map(lambda u: _start(u[1]), ups))
    errors = []
    for (gw, pr, new, tables), (task, err) in zip(ups, started):
        if err is not None:   # the others still recorded (their ids: stop() and remove() find them), then raised
            errors.append((gw["name"], err))
            continue
        gw["id"] = pr.gateway_id
        if new:   # one there before is someone else's: its permissions left as they are
            g.grant_view(api, pr.gateway_id)
        _record(session, cs, "gateway", gw["name"], pr.gateway_id, new,
                {"tenants": gw["tenants"], "tables": len(tables), "task_written": task.get("written")})
        out(f"gateway {gw['name']} {pr.gateway_id}: up, {len(tables)} tables")
    if len(errors) == 1:
        raise errors[0][1]
    if errors:
        raise RuntimeError("gateways not up: " + "; ".join(f"{n}: {e}" for n, e in errors)) from errors[0][1]
    timings["gateways_up_s"] = round(time.time() - t, 1)

    t = time.time()   # 4. the code (shared, uploaded once a version), the deployment's own folder, the deploy row
    code, nfiles = upload_code(api, code_files())
    _record(session, cs, "code", code, code, False, {"uploaded": nfiles})   # shared: never this deployment's to delete
    base = folder(api, p)
    r = have.get(("folder", base))
    new = r["created"] if r else not _path_exists(api, base)
    if not r:   # ours only when it wasn't there; it holds this deployment's own files only
        _record(session, cs, "folder", base, base, new, {"files": 0})
        _make_folder(api, base)
    timings["code_s"] = round(time.time() - t, 1)
    timings["code_uploaded"] = nfiles

    t = time.time()   # 4b. hot pipelines (AUTO CDC), each recorded before it's made
    from lfc_change_source import pipeline
    for h in d["hot"]:
        h["tables_json"] = f"{base}/hot/{h['name']}.json"
        r = have.get(("pipeline", h["name"]))
        ids = pipeline.find(api, h["name"])
        new = r["created"] if r else not ids
        if not r:
            _record(session, cs, "pipeline", h["name"], None, new, {"flows": h["flows"]})
        h["id"] = hot.ensure(api, n, h, code, ids)
        _record(session, cs, "pipeline", h["name"], h["id"], new, {"flows": h["flows"]})
        out(f"hot pipeline {h['name']} {h['id']}: {len(h['flows'])} flows ({', '.join(h['flows'])})")
    if d["hot"]:
        timings["hot_s"] = round(time.time() - t, 1)
    _record(session, cs, "deploy", n["control"], n["control"], True,
            {"epoch": p.epoch, "deploy": d, "config": c, "src": code, "folder": base, "complete": True})

    t = time.time()   # 5. jobs: each land job (its landing) and the silver job
    from lfc_change_source import jobs
    for what, _, lname in job_list:
        s = job_settings(p, what, code, scheduled, landing=lname)
        jid, made_job = jobs.upsert_job(api, s)
        new = have[("job", s["name"])]["created"] if ("job", s["name"]) in have else made_job
        if new:
            grant_job_view(api, jid)
        detail = {"what": what, "scheduled": scheduled, **({"landing": lname} if len(lands) > 1 and what == "land" else {})}
        _record(session, cs, "job", s["name"], str(jid), new, detail)
        out(f"job {s['name']} {jid}{' (scheduled)' if scheduled else ''}")
    timings["jobs_s"] = round(time.time() - t, 1)
    if hot_only(p, d):
        t = time.time()   # 5b. no job runs the hot tier's lists: they come from the gateways' staging, here
        hot_started(hot.hot_wait(w, session, d, wait_s=hot_wait_s, out=out), out)
        timings["hot_up_s"] = round(time.time() - t, 1)
    for L in withdbz:
        t = time.time()   # 6. Debezium Server on the classic cluster, its initial snapshot into the log (per landing)
        sfx = "" if len(lands) == 1 else f"_{L.name}"
        r = start_debezium(api, session, cs, p, base, package, profile, have, out, L)
        timings["debezium" + sfx] = r["debezium"]
        timings["debezium_s" + sfx] = round(time.time() - t, 1)
    out(json.dumps({"timings": timings}))
    return manifest(session, cs)


def hot_only(p, d: dict) -> bool:
    """No job and hot pipelines that read the gateways' staging: apply (and run_hot) start them itself."""
    return not jobs_of(p) and bool(d["hot"]) and all(h.get("source") == "staging" for h in d["hot"])


def hot_started(got: dict, out) -> dict:
    """hot_wait's answer said, a line a pipeline, then the pairs not staged yet and the tables not on AUTO CDC."""
    for name, r in got["pipelines"].items():
        out(f"hot pipeline {name}: {r['flows']} flows, " + ("started" if r.get("started") else r.get("waiting")
                                                             or "running on the same list"))
    if got.get("unstaged_count"):
        out(f"hot: {got['unstaged_count']} (tenant, table) pair(s) not staged yet (e.g. "
            f"{', '.join('.'.join(m) for m in got['unstaged'][:3])}): run `flowthrough_deploy.py hot` again once "
            "they are")
    for x in got.get("not_auto_cdc") or []:
        out(f"hot: table {x['table']} left out: {x['method']}, not an AUTO CDC flow (put it on merge)")
    return got


def run_hot(config, w, session, wait_s: float = 1800, out=print) -> dict:
    """A hot-only deployment's hot pipelines brought onto the gateways' staging again (a tenant or table staged since
    apply): hot.hot_wait on the deployment's record. Started only when a list changed."""
    c = settings(config)
    dep = next((r["detail"] for r in mine(session, c) if r["kind"] == "deploy"), None)
    if not dep or dep.get("complete") is False:
        raise Refused("not deployed (or an apply stopped part way): run apply first")
    d = dep["deploy"]
    if not d.get("hot") or any(h.get("source") != "staging" for h in d["hot"]):
        raise Refused("hot: the deployment's hot pipelines don't all read the gateways' staging: the rounds job "
                      "gives their lists")
    return hot_started(hot.hot_wait(w, session, d, wait_s=wait_s, out=out), out)


def integrated_up(api, session, cs, d: dict, n: dict, gw: dict, have: dict, out) -> None:
    """integrated_cdc: the group's integrated pipeline (its staging volume in the staging schema, one destination name
    a source table, never written) made or brought to the group's tables, recorded before it's made, its first
    validate-only update started; gw["id"] set."""
    from lfc_change_source import pipeline

    from lfc_gateway_control import integrated_gateway
    absent = {tuple(k) for k in d.get("absent") or []}   # a table a tenant doesn't have: not an object
    objs = [o for o in integrated_gateway.objects(d["database"], gw["tenants"], d["tables"], n["catalog"], n["staging"])
            if (o["table"]["source_schema"], o["table"]["source_table"]) not in absent]
    r = have.get(("gateway", gw["name"]))
    new = r["created"] if r else not pipeline.find(api, gw["name"])
    if not r:
        _record(session, cs, "gateway", gw["name"], None, new, {"tenants": gw["tenants"], "integrated": True})
    gw["id"], _ = integrated_gateway.ensure(api, gw["name"], gw["connection"], n["catalog"], n["staging"], objs)
    upd = integrated_gateway.capture(api, gw["id"])
    _record(session, cs, "gateway", gw["name"], gw["id"], new,
            {"tenants": gw["tenants"], "tables": len(objs), "integrated": True})
    out(f"integrated pipeline {gw['name']} {gw['id']}: {len(objs)} tables, "
        + (f"validate-only update {upd} started" if upd else "an update already running"))


def producer_folder(p, L=None) -> str:
    """Debezium Server's folder in the landing's Volume (offsets, schema history, STOP file): run_in_ws's."""
    L = L or p.settings.landings[0]
    return f"{_plan_mod().names(p)['landing_volumes'][L.name]}/dbz-{snapshot_engine(p.settings.type)}-{producer_name(p, L)}"


def start_debezium(api, session, c, p, base: str, package: str, profile, have: dict, out, L=None) -> dict:
    """One Debezium landing's Debezium Server started through run_in_ws (left running), unless a run of it is active
    already; recorded as a producer row before it starts, with the snapshot schema it makes. {"debezium": "started" or
    "running"}. With more than one landing the row also holds the landing's secret scope (stop and remove find it there)."""
    from lfc_change_source import jobs
    L = L or p.settings.landings[0]
    n, folder_ = _plan_mod().names(p), producer_folder(p, L)
    name = folder_.rsplit("/", 1)[1]
    running = jobs.active_runs(api, f"debezium-{name}-")
    if running:
        out(f"Debezium Server {name}: running already ({running[0].get('run_page_url')})")
        return {"debezium": "running"}
    ws = base[len("/Workspace"):] if base.startswith("/Workspace/") else base
    with open(os.path.join(skills.tests_repo(), NOTEBOOK)) as fh:
        nb = jobs.upload_notebook(api, f"{ws}/debezium-server-zerobus", fh.read())
    detail = {"folder": folder_, "package": package, "notebook": nb, "secret": f"{producer_name(p, L)}-dbz-password"}
    if len(p.settings.landings) > 1:
        detail["scope"] = landing_debezium(p, L)["zerobus.secret_scope"]
    _record(session, c, "producer", name, folder_, True, detail)
    skills.add("zerobus-debezium-test")
    from zerobus_debezium import run_in_ws
    rc = run_in_ws.main(debezium_args(p, nb, package, profile, L))
    if rc:
        raise RuntimeError(f"Debezium Server {name}: run_in_ws failed (rc {rc}); its claims are above")
    out(f"Debezium Server {name}: streaming into {n['landing_logs'][L.name]}, its contract in {n['landing_volumes'][L.name]}")
    return {"debezium": "started"}


def stop_debezium(api, row: dict, wait_s: int = 300, out=print) -> str:
    """Its STOP file (Debezium flushes its offsets and ends), then its run's end awaited: the run's result."""
    from lfc_change_source import jobs
    folder_, name = row["id"], row["name"]
    runs = jobs.active_runs(api, f"debezium-{name}-")
    if not runs:
        return "not running"
    api.upload(f"{folder_}/STOP", b"stop")
    end = time.time() + wait_s
    while time.time() < end:
        st = jobs.state(api, runs[0]["run_id"])
        if st.get("life_cycle") in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            out(f"stopped Debezium Server {name}: {st.get('result')}")
            return st.get("result") or "TERMINATED"
        time.sleep(10)
    raise TimeoutError(f"Debezium Server {name}: still running {wait_s} s after its STOP file")


def status(config, w, session) -> dict:
    """Each gateway's state and tables, the change log's newest cursor a tenant, the last rounds, each job's last run."""
    from lfc_change_source import jobs, pipeline
    from lfc_rest import Rest
    api, c = Rest.of(w), settings(config)
    rows = mine(session, c)
    dep = next((r["detail"] for r in rows if r["kind"] == "deploy"), None)
    if not dep:
        return {"deployed": False}
    d, out = dep["deploy"], {"deployed": True, "code": dep.get("src"), "gateways": {}, "jobs": {}}
    for r in rows:
        if r["kind"] == "gateway":
            pl = pipeline.get(api, r["id"]) if r["id"] else {"state": "not started"}
            out["gateways"][r["name"]] = {"id": r["id"], "state": pl.get("state"), "tables": r["detail"].get("tables")}
        elif r["kind"] == "pipeline":
            pl = pipeline.get(api, r["id"]) if r["id"] else {"state": "not made"}
            out.setdefault("hot", {})[r["name"]] = {"id": r["id"], "state": pl.get("state"),
                                                    "flows": r["detail"].get("flows")}
        elif r["kind"] == "producer":
            run = jobs.active_runs(api, f"debezium-{r['name']}-")
            out.setdefault("debezium", {})[r["name"]] = {"running": bool(run), "folder": r["id"],
                                                         "run": run[0].get("run_page_url") if run else None}
        elif r["kind"] == "job":
            runs = jobs.runs(api, limit=1, job_id=int(r["id"]))
            st = (runs[0].get("state") or {}) if runs else {}
            out["jobs"][r["name"]] = {"id": r["id"], "last": st.get("result_state") or st.get("life_cycle_state"),
                                     "at": runs[0].get("start_time") if runs else None}
    def log_of(log: str):
        try:   # nothing landed yet: the error
            lg = session.sql(f"SELECT concat(split_part(destination, '.', 1), '.', split_part(destination, '.', 2)), "
                             f"count(*), max(value:cursor.sequence::STRING) FROM {log} GROUP BY 1 ORDER BY 1").collect()
            return {x[0]: {"rows": int(x[1]), "newest": x[2]} for x in lg}
        except Exception as e:  # noqa: BLE001
            return str(e)[:160]

    def rounds_of(silver):
        try:   # no round yet: the error (silver: a callable giving the quoted schema, read inside the try)
            rr = session.sql(f"SELECT round, kind, started_at, seconds, events FROM {silver()}.`_rounds` "
                             "ORDER BY round DESC LIMIT 5").collect()
            return [list(map(str, x)) for x in rr]
        except Exception as e:  # noqa: BLE001
            return str(e)[:160]
    if d.get("landings") and len(d["landings"]) > 1:   # tenants on different routes: each landing's own log and rounds
        out["landings"] = {x["name"]: {"log": log_of(x["log"]), "rounds": rounds_of(lambda x=x: x["silver"])} for x in d["landings"]}
    else:
        out["log"] = log_of(d["log"])
        out["rounds"] = rounds_of(lambda: f"{_q(d['catalog'])}.{_q(d['silver'])}")
    return out


def remove(config, w, session, delete: bool = False, out=print) -> list:
    """What the deployment's table lists, deleted in reverse order (jobs, folder, gateways, then the schemas this
    deployment made, the silver one last since the table is in it): the steps, run only with delete=True."""
    from lfc_rest import Rest, not_found
    api, c = Rest.of(w), settings(config)
    from lfc_change_source import jobs
    rows = mine(session, c)
    steps, ours = [], [r for r in rows if r["created"]]
    for r in ours:   # Debezium first: it writes the log and the Volume the schemas below hold
        if r["kind"] == "producer":
            steps.append(("debezium", r["name"], lambda r=r: stop_debezium(api, r, out=out)))
            scope = r["detail"].get("scope") or (debezium_of(c) or {}).get("zerobus.secret_scope")
            if scope and r["detail"].get("secret"):
                steps.append(("secret", f"{scope}/{r['detail']['secret']}", lambda s=scope, k=r["detail"]["secret"]:
                              api.post("/api/2.0/secrets/delete", {"scope": s, "key": k})))
    from lfc_change_source import pipeline
    for r in ours:   # hot pipelines stopped, no update active, before their code folder and gateways go
        if r["kind"] == "pipeline" and r["id"]:
            steps.append(("stop pipeline", f"{r['name']} {r['id']}", lambda r=r: hot.stop_idle(api, r["id"])))
    for r in ours:
        if r["kind"] == "job":
            steps.append(("job", r["name"], lambda r=r: jobs.delete_job(api, int(r["id"]))))
    for r in ours:
        if r["kind"] == "folder":
            steps.append(("folder", r["name"], lambda r=r: jobs.delete_folder(api, r["name"])))
    from lfc_gateway_control import fanin_cdc as fanin
    for r in ours:
        if r["kind"] == "pipeline":
            for pid in [r["id"]] if r["id"] else pipeline.find(api, r["name"]):
                steps.append(("pipeline", f"{r['name']} {pid}", lambda pid=pid: pipeline.delete(api, pid)))
    for r in ours:
        if r["kind"] == "gateway":   # no id: an apply stopped while it came up, so found by its name
            for pid in [r["id"]] if r["id"] else fanin.named(api, r["name"]):
                steps.append(("gateway", f"{r['name']} {pid}", lambda pid=pid: pipeline.delete(api, pid)))
    silver = state_table(c).rsplit(".", 1)[0]
    schemas = [r for r in ours if r["kind"] == "schema"]
    # the per-member schemas of a keyless or foreign-key table (the round makes <silver>_<member>, one a tenant): not
    # in the record, so computed from the plan and dropped where they exist. The silver schema's name is this
    # deployment's own (the names are only dropped when this deployment made the silver schema).
    ours_silver = any(r["name"] == silver and r["created"] for r in schemas)   # made by this deployment, not kept
    p = _plan_mod().plan(config) if ours_silver and rows else None
    n = _plan_mod().names(p) if p else {}
    there = {str(r[0]) for r in session.sql(f"SHOW SCHEMAS IN {_q(n['catalog'])}").collect()} if p else set()
    for L in p.settings.landings if p else []:   # each landing's tenants (a landing's database) and its silver schema
        lsilver = n["landing_silvers"][L.name]
        for t in L.tenants:
            member = _plan_mod().base_name(f"{L.database}.{t}")
            name = f"{_q(n['catalog'])}.{_q(lsilver + '_' + member)}"
            if lsilver + "_" + member in there and name not in {r["name"] for r in schemas}:
                steps.append(("schema", f"{name} (CASCADE)",
                              lambda name=name: session.sql(f"DROP SCHEMA IF EXISTS {name} CASCADE").collect()))
    for r in sorted(schemas, key=lambda r: r["name"] == silver):
        steps.append(("schema", f"{r['name']} (CASCADE)",
                      lambda r=r: session.sql(f"DROP SCHEMA IF EXISTS {r['name']} CASCADE").collect()))
    if rows and not any(r["name"] == silver for r in schemas):   # the silver schema stays: its record goes
        steps.append(("table", state_table(c),
                      lambda: session.sql(f"DROP TABLE IF EXISTS {state_table(c)}").collect()))
    for kind, name, _ in steps:
        out(f"{'delete' if delete else 'would delete'} {kind} {name}")
    kept = [f"{r['kind']} {r['name']}" for r in rows if not r["created"] and r["kind"] not in ("deploy", "code")]
    if kept:
        out(f"kept (there before this deployment): {', '.join(kept)}")
    shared = [r["name"] for r in rows if r["kind"] == "code"]
    if shared:   # another deployment's jobs may run from it; a later deploy of the same code reuses it
        out(f"kept (shared code folder): {', '.join(shared)}")
    if delete:   # every step runs: one that fails is said at the end, the rest still go (below: what waits)
        failed, kept, stopping = [], [], []
        for kind, name, fn in steps:
            if stopping:   # a stop that failed: what runs still runs, so its code, gateways and jobs stay
                kept.append(f"{kind} {name}")
                continue
            if failed and kind in ("schema", "table"):   # the record and the schema holding it stay: a retry finds the rest
                kept.append(f"{kind} {name}")
                continue
            try:
                fn()
            except Exception as e:  # noqa: BLE001 -- a step's failure is reported below, the next step still runs
                if not_found(e):   # already gone (a producer that never started has no secret): removed
                    continue
                failed.append(f"{kind} {name}: {type(e).__name__}: {str(e)[:200]}")
                if kind in ("debezium", "stop pipeline"):   # still running: nothing it runs from is deleted under it
                    stopping.append(name)
        if kept:
            out(f"kept (a step failed, so the rest waits for a retry): {', '.join(kept)}")
        if failed:
            for x in failed:
                out(f"failed {x}")
            raise RemoveFailed(f"{len(failed)} of {len(steps)} step(s) failed: " + "; ".join(failed))
    return [(k, nm) for k, nm, _ in steps]


def hold_landing(w, session, config, landing: str, hold: bool = True, profile=None, package=None, out=print) -> str:
    """One debezium_zerobus landing's Debezium Server held between rounds (hold True: its STOP file, its run ended, its
    offsets kept in its folder) or started again (hold False: the same producer folder, so it resumes from its offsets).
    landing: its name as the record has it. Returns the stop's result ("not running" when none) or the start's ("started"
    or "running"). Refused when the deployment isn't applied, or the landing has no Debezium settings (yours to run)."""
    from lfc_rest import Rest
    api, c = Rest.of(w), settings(config)
    rows = mine(session, c)
    dep = next((r["detail"] for r in rows if r["kind"] == "deploy"), None)
    if not dep or dep.get("complete") is False:
        raise Refused("not deployed (or an apply stopped part way): run apply first")
    p = _plan_mod().plan(config, epoch=int(dep["epoch"]))   # the names the deployment was made with
    L = next((x for x in p.settings.landings if x.name == landing), None)
    if L is None or L.route != "debezium_zerobus" or landing_debezium(p, L) is None:
        raise Refused(f"{landing}: not a debezium_zerobus landing with flowthrough.debezium.* settings")
    if hold:
        name = producer_folder(p, L).rsplit("/", 1)[1]
        row = next((r for r in rows if r["kind"] == "producer" and r["name"] == name), None)
        return "not started" if row is None else stop_debezium(api, row, out=out)
    have = {(r["kind"], r["name"]): r for r in rows}
    return start_debezium(api, session, c, p, dep["folder"], package or package_url(), profile, have, out, L)["debezium"]


def stop(config, w, session, out=print) -> list:
    """Every job's schedule paused and its active runs cancelled first (a scheduled land would start an integrated
    pipeline again), then every gateway, hot pipeline and Debezium Server of the deployment stopped (kept: a gateway's
    cursor stays in its staging, a hot pipeline's in its checkpoints, Debezium's offsets in its folder; apply
    --scheduled again resumes the schedules); the ids stopped."""
    from lfc_change_source import jobs, pipeline
    from lfc_rest import Rest
    api, c = Rest.of(w), settings(config)
    every = mine(session, c)
    done = []
    for r in every:
        if r["kind"] == "job" and r["id"]:
            paused = jobs.pause(api, int(r["id"]))
            for run in jobs.runs(api, job_id=int(r["id"]), active_only="true"):
                jobs.cancel(api, run["run_id"])
            out(f"job {r['name']} {r['id']}: {'schedule paused, ' if paused else ''}active runs cancelled")
            done.append(r["id"])
    for r in every:
        if r["kind"] == "producer" and stop_debezium(api, r, out=out) != "not running":
            done.append(r["name"])
    rows = [r for r in every if r["kind"] in ("gateway", "pipeline") and r["id"]]
    for r in rows:
        pipeline.stop(api, r["id"])
        out(f"stopped {'gateway' if r['kind'] == 'gateway' else 'hot pipeline'} {r['id']}")
    return done + [r["id"] for r in rows]


def run_work(config, w, session, what: str, landing: str | None = None) -> dict:
    """A job's work run here (the laptop): the deployment's record read, job.run (landing: a land job's landing)."""
    from . import job
    c = settings(config)
    dep = next((r["detail"] for r in mine(session, c) if r["kind"] == "deploy"), None)
    if not dep or dep.get("complete") is False:
        raise Refused("not deployed (or an apply stopped part way): run apply first")
    return job.run(w, session, dep["deploy"], what, landing)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="flowthrough_deploy.py", description=__doc__.split("\n\n")[0])
    ap.add_argument("command", choices=("apply", "status", "run", "hot", "stop", "remove"))
    ap.add_argument("args", nargs="+", help="apply|status|hot|stop|remove: the YAML; run: land|silver|snapshots, "
                                            "then the YAML")
    ap.add_argument("--profile", help="the workspace's CLI profile (laptop); none in a workspace")
    ap.add_argument("--warehouse", help="the SQL warehouse statements run on (default: one it picks)")
    ap.add_argument("--coefficients", help="estimate coefficients: a UC table or a JSON file (plan's)")
    ap.add_argument("--yes", action="store_true", help="apply without asking")
    ap.add_argument("--scheduled", action="store_true", help="put the jobs on the round schedule")
    ap.add_argument("--delete", action="store_true", help="remove: delete (default: a dry run that lists)")
    ap.add_argument("--landing", help="run land: the gateway landing to land (default: every one)")
    ap.add_argument("--hot-wait", type=float, default=1800,
                    help="apply (no job), hot: seconds to wait for every hot table's staging (default 1800)")
    ap.add_argument("--package", help="apply, debezium_zerobus: the tests repo's archive Debezium's notebook installs "
                                      "(default: its checkout's commit on GitHub)")
    a = ap.parse_args(argv)
    skills.add()
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.core import Config
    from lfc_change_source.engine import Warehouse
    from lfc_rest import Rest
    w = WorkspaceClient(config=Config(**({"profile": a.profile} if a.profile else {})))
    api = Rest.of(w)
    session = Warehouse(a.warehouse, api) if a.warehouse else Warehouse.pick(api)
    what, path = (a.args[0], a.args[1]) if a.command == "run" else (None, a.args[0])
    with open(path) as fh:
        text = fh.read()
    try:
        if a.command == "apply":
            apply(text, w, session, yes=a.yes, scheduled=a.scheduled, coefficients=a.coefficients, profile=a.profile,
                  package=a.package, hot_wait_s=a.hot_wait)
        elif a.command == "hot":
            print(json.dumps(run_hot(text, w, session, wait_s=a.hot_wait), default=str))
        elif a.command == "status":
            print(json.dumps(status(text, w, session), indent=2, default=str))
        elif a.command == "stop":
            stop(text, w, session)
        elif a.command == "run":
            print(json.dumps(run_work(text, w, session, what, a.landing), default=str))
        else:
            remove(text, w, session, delete=a.delete)
    except Refused as e:
        print(f"refused: {e}", file=sys.stderr)
        return 1
    except RemoveFailed as e:
        print(f"remove failed: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
