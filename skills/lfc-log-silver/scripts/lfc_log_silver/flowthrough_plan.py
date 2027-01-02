"""flowthrough_plan: a flowthrough config (the FlowThrough YAML v1, flowthrough.schema.json, read through
flowthrough_config) turned into its setup plan:
the gateways and their tenants, the landing and silver jobs, the hot tier's AUTO CDC pipelines, the schemas and the
change log, the grants and source prerequisites, warnings, and an estimate when estimate coefficients are given. A
dry run: it creates nothing. With check=True it reads the source and the workspace (read-only statements only) to
say what is missing before anything is made.

    from lfc_log_silver import flowthrough
    p = flowthrough.plan(open("flowthrough.yaml").read())                  # offline
    p = flowthrough.plan(text, spark, check=True,
                         coefficients="main.ft.estimate_coefficients")    # live checks + estimate
    print(p.summary())

    python -m lfc_log_silver.flowthrough_plan flowthrough.yaml [--check --profile P [--warehouse ID]]
        [--coefficients TABLE | FILE.json] [--epoch N] [--json]

Names follow the Lakeflow Connect skill's default names (`<base>_<epoch>`, gateways `<base>_gw_<epoch>`, more than
one of a kind `<base>_<role>_<epoch>`), with `<base>` the connection's name made lowercase letters, digits and `_`.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
import time
from dataclasses import asdict, dataclass, field

from .flowthrough_config import (  # noqa: F401 - load, schema, setting, transport, debezium, ConfigError: this module's API too
    BRONZE_ROUTE,
    DEBEZIUM_PREFIX,
    HOT_METHOD,
    ISV_GUIDELINE,
    SOURCE_TYPE_OF_CONNECTION,
    STAGED,
    ConfigError,
    Landing,
    Settings,
    classic,
    debezium,
    load,
    schema,
    setting,
    settings,
    transport,
)

# Lakeflow Connect's documented guidance: "Databricks recommends ingesting 250 or fewer tables per pipeline"
# (sql-server-limits; the tests repo's lfc-source-sizing limits table). The default when neither the config nor the
# estimate coefficients set tables_per_gateway.
DOCUMENTED_TABLES_PER_GATEWAY = 250
PIPELINE_TABLES_HARD = 999   # 1,000 tables a pipeline, one of them its staging table (limits table, tested)
HOT_FLOWS_LOW_LATENCY = 10   # flows a continuous pipeline above which its latency is minutes, not seconds

READ_ONLY = re.compile(r"^\s*(SELECT|SHOW|DESCRIBE)\b", re.IGNORECASE)
CONNECTION_TYPE = {"sqlserver": "SQLSERVER", "postgresql": "POSTGRESQL", "mysql": "MYSQL", "oracle": "ORACLE",
                   "db2": "JDBC", "cockroachdb": "POSTGRESQL"}   # Settings.type -> the UC connection's type
NAME = re.compile(r"^[A-Za-z0-9_$#@.\- ]{1,128}$")
TABLE_NAME = re.compile(r"^(`[^`]+`|[A-Za-z0-9_]+)(\.(`[^`]+`|[A-Za-z0-9_]+)){2}$")   # catalog.schema.table
# Whether the signed-in user can create a schema in a catalog: its owner (the user or an account group they are in),
# or USE CATALOG plus CREATE SCHEMA (or ALL PRIVILEGES) granted to them or such a group. information_schema spells
# privileges with underscores. Grants through workspace-local groups and metastore admin aren't seen here.
CATALOG_ACCESS_SQL = (
    "SELECT (SELECT count(*) FROM system.information_schema.catalogs WHERE catalog_name = :cat AND "
    "(catalog_owner = current_user() OR is_account_group_member(catalog_owner))) AS is_owner, "
    "(SELECT count(*) FROM system.information_schema.catalog_privileges WHERE catalog_name = :cat AND "
    "replace(privilege_type, '_', ' ') IN ('CREATE SCHEMA', 'ALL PRIVILEGES') AND "
    "(grantee = current_user() OR is_account_group_member(grantee))) AS can_create, "
    "(SELECT count(*) FROM system.information_schema.catalog_privileges WHERE catalog_name = :cat AND "
    "replace(privilege_type, '_', ' ') IN ('USE CATALOG', 'ALL PRIVILEGES') AND "
    "(grantee = current_user() OR is_account_group_member(grantee))) AS can_use")


@dataclass
class Gateway:
    name: str
    tenants: list
    tables: int
    connection: str = ""             # the connection it reads; "" in an older record: the config's connection
    read_from: str = "primary"       # where its snapshots read
    spec: str = ""                   # its flowthrough_gateways name; "" for the config's own connection


@dataclass
class Pipeline:
    name: str
    flows: list
    source: str = "change_log"       # what it reads: "staging" (its gateways' staging: hot_source) or "change_log"
    gateways: list = field(default_factory=list)   # the gateways whose staging it reads (source "staging")


@dataclass
class TableMethod:
    table: str                       # a source (and silver) table name
    method: str                      # auto_cdc | merge_round | merge_changed | view
    why: str                         # override | mode <mode> | default
    tenants: int | None = None       # how many tenants have it; None until check reads the tables


@dataclass
class Plan:
    config: dict
    settings: Settings
    base: str
    epoch: int
    tenants: list
    tables: list                     # source table names every tenant has ([] with "*" until check reads them); with
                                     # flowthrough.mode, every name at least one tenant has
    gateways: list = field(default_factory=list)
    jobs: list = field(default_factory=list)         # [{"name", "does", "schedule"}]
    schemas: list = field(default_factory=list)      # quoted catalog.schema, made by apply
    change_log: str = ""
    hot: list = field(default_factory=list)          # [Pipeline]
    grants: list = field(default_factory=list)       # [(where, sql text or permission)]
    prerequisites: list = field(default_factory=list)
    warnings: list = field(default_factory=list)
    estimate: dict | None = None
    checks: list = field(default_factory=list)       # [(PASS|FAIL|NOTE, what)]
    statements: list = field(default_factory=list)   # every sql text check ran
    methods: list = field(default_factory=list)      # [TableMethod]: each table name's method and why
    presence: dict = field(default_factory=dict)     # table -> the tenants that have it, for a table only some have

    @property
    def table_count(self) -> int:
        return sum(len(self.presence.get(t, self.tenants)) for t in self.tables)

    def as_dict(self) -> dict:
        d = asdict(self)
        d["table_count"] = self.table_count
        return d

    def _landing_lines(self) -> list:
        """With more than one landing: each one's route, connection, capture, snapshots, tenants, change log and silver
        schema, then the union views the tenants read through."""
        s, n = self.settings, names(self)
        silver = f"{_ident(s.catalog)}.{_ident(s.schema)}"
        out = [f"Landings ({len(s.landings)}): each its own change log and silver schema; every tenant reads the union "
               f"views in {silver}"]
        for L in s.landings:
            span = L.tenants[0] if len(L.tenants) == 1 else f"{L.tenants[0]}..{L.tenants[-1]}"
            who = "the config's own" if L.spec is None else "flowthrough_gateways entry"
            if L.route == BRONZE_ROUTE:   # the tenants' bronze tables, read for their change data feed (no capture)
                b = L.bronze
                made = (" (apply makes a gateway and an ingestion pipeline per source connection, each tenant's tables into its bronze schema)"
                        if b["pipelines"] == "make" else "")
                how = (f"bronze {b['catalog']}.{b['schema']}, pipelines {b['pipelines']}{made}, "
                       f"{'continuous' if b['continuous'] else 'triggered'}; reads each tenant's bronze change data feed"
                       + ("; SCD type 2 history keeps one version per key per LFC commit (changes in between within one "
                          "commit aren't kept; the gateway and Debezium routes keep every change)" if s.history else ""))
                out.append(f"  {L.name} ({who}): route {L.route} on {L.connection}, {how}; {len(L.tenants)} tenant(s) "
                           f"({span}) in {L.database}")
            else:
                snap = (f"snapshots from the {L.read_from} ({L.snapshot_reader})" if L.route in STAGED else
                        f"snapshot {L.debezium.get('snapshot', 'debezium')}")
                out.append(f"  {L.name} ({who}): route {L.route} on {L.connection}, capture "
                           f"{L.capture or 'the source type default'}, {snap}; {len(L.tenants)} tenant(s) ({span}) "
                           f"in {L.database}")
            out.append(f"    change log {n['landing_logs'][L.name]}; silver "
                       f"{_ident(s.catalog)}.{_ident(landing_silver(s, L))}")
        out.append(f"  union views in {silver}: one a table name, over every landing's table of that name (the union of "
                   "the columns; a column a landing lacks is NULL there)")
        return out

    def _bronze_lines(self) -> list:
        """A single lfc_bronze landing: its bronze schema pattern and pipelines mode; for make, the gateway and ingestion
        pipeline each source connection gets (the names apply makes for a new deployment, in tenant order)."""
        s = self.settings
        b = s.landings[0].bronze
        out = [f"  bronze {b['catalog']}.{b['schema']} (each tenant's own bronze schema), pipelines {b['pipelines']}, "
               f"{'continuous' if b['continuous'] else 'triggered'}; reads each tenant's bronze change data feed"]
        if b["pipelines"] != "make":
            return out
        out.append("  apply makes, per source connection: a gateway and an ingestion pipeline (that connection's tenants' "
                   "tables into their bronze schemas)")
        taken: set = set()
        for c, _, ts in connection_groups(s):
            if not ts:
                continue
            conn = c or s.connection
            span = ts[0] if len(ts) == 1 else f"{ts[0]}..{ts[-1]}"
            gw = bronze_pipeline_name(self.base, "gateway", self.epoch, conn, taken)
            ing = bronze_pipeline_name(self.base, "ingestion", self.epoch, conn, taken | {gw})
            taken |= {gw, ing}
            out.append(f"    {conn} ({len(ts)} tenant(s), {span}): gateway {gw}, ingestion {ing}")
        return out

    def summary(self) -> str:
        """The plan as text: what apply would create, what it needs first, and what to look at."""
        s, out = self.settings, []
        out.append(f"FlowThrough setup plan (dry run: nothing created), {s.name}: base {self.base}, epoch {self.epoch}")
        out.append(f"Source: {s.type or 'the connection type (check)'} via connection {s.connection}, "
                   f"capture {s.capture or 'the source type default'}, "
                   f"snapshots from the {s.read_from} ({s.snapshot})")
        n_tables = len(self.tables) if self.tables else "* (read by --check)"
        catalogs = list(dict.fromkeys(s.databases.values())) or [s.database]
        out.append(f"Tenants: {len(self.tenants)} in {s.database if len(catalogs) == 1 else ', '.join(catalogs)} x "
                   f"{n_tables} tables a tenant = "
                   f"{self.table_count or 'unknown'} source tables; silver: one table a table name "
                   f"({len(self.tables) if self.tables else 'read by --check'}), every tenant's rows ({s.tenant_column})")
        out.append("")
        out.append(f"Transport: {', '.join(dict.fromkeys(L.route for L in s.landings))}")
        for g in self.gateways:
            span = g.tenants[0] if len(g.tenants) == 1 else f"{g.tenants[0]}..{g.tenants[-1]}"
            on = f" on {g.connection}" + (f" (snapshots from the {g.read_from})" if g.read_from != s.read_from else "") \
                if g.connection and g.connection != s.connection else ""
            out.append(f"  gateway {g.name}{on}: {len(g.tenants)} tenants ({span}), {g.tables} source tables")
        if len(s.landings) > 1:
            out += self._landing_lines()
        else:
            out.append(f"Change log: {self.change_log}")
            if s.landings[0].route == BRONZE_ROUTE:
                out += self._bronze_lines()
        out.append("Schemas: " + ", ".join(self.schemas))
        for j in self.jobs:
            out.append(f"  job {j['name']}: {j['does']}" + (f" ({j['schedule']})" if j.get("schedule") else ""))
            out += [f"    writes {f}" for f in j.get("files", [])]
        if not self.jobs and self.hot:
            out.append("  no job: every table is on AUTO CDC, read from the gateways' staging (no land job, no "
                       "rounds); apply starts the hot pipelines, `flowthrough_deploy.py hot` again when tenants or "
                       "tables change")
        if self.methods:
            by = {}
            for m in self.methods:
                by.setdefault(m.method, []).append(m)
            out.append(f"Tables by method ({'mode ' + s.mode if s.mode else 'no mode'}): " +
                       ", ".join(f"{k} {len(v)}" for k, v in by.items()))
            for m in self.methods[:30]:
                have = "" if m.tenants is None else f", in {m.tenants} of {len(self.tenants)} tenants"
                out.append(f"  {m.table}: {m.method} ({m.why}{have})")
            if len(self.methods) > 30:
                out.append(f"  ... {len(self.methods) - 30} more")
        for p in self.hot:
            out.append(f"  hot pipeline {p.name} (AUTO CDC, continuous): {len(p.flows)} flows (a silver table each, "
                       f"every tenant's changes): {', '.join(p.flows)}")
            if p.source == "staging":
                out.append(f"    reads the staging volume of {len(p.gateways)} gateway(s), snapshot then change files, "
                           f"no land job between ({', '.join(p.gateways[:5])}{' ...' if len(p.gateways) > 5 else ''})")
            else:
                out.append(f"    reads the change log {self.change_log} (route {s.route}: no gateway staging)")
        out.append("")
        out.append("Grants:")
        out += [f"  {w}: {g}" for w, g in self.grants]
        out.append("Source prerequisites:")
        out += [f"  {p}" for p in self.prerequisites]
        if self.estimate:
            out.append("Estimate (from the estimate coefficients):")
            for k, (v, unit) in self.estimate.items():
                out.append(f"  {k}: {'not estimated' if v is None else _num(v)} {unit if v is not None else ''}".rstrip())
        if self.checks:
            out.append("Checks:")
            out += [f"  {s} {w}" for s, w in self.checks]
        if self.warnings:
            out.append("Warnings:")
            out += [f"  - {w}" for w in self.warnings]
        return "\n".join(out)


def _num(v) -> str:
    return f"{v:,.0f}" if isinstance(v, (int, float)) and (v >= 100 or float(v).is_integer()) else f"{v:,.2f}"


# a source type's snapshot engine (lfc_change_source.snapshot's registry, routing's Policy engine), by Settings.type
SNAPSHOT_ENGINE = {"postgresql": "postgres", "mysql": "mysql", "sqlserver": "sqlserver", "cockroachdb": "cockroachdb",
                   "oracle": "oracle", "db2": "db2"}


def base_name(connection: str) -> str:
    """`<base>` of the default names: the connection's name, lowercase, every other character than a letter or a
    digit turned into `_` (the connection already carries its owner, `<firstname><lastname>-...`)."""
    return re.sub(r"[^a-z0-9]", "_", connection.lower())


def _named(base: str, epoch: int, role: str, i: int, n: int) -> str:
    return f"{base}_{role}_{epoch}" if n == 1 else f"{base}_{role}{i + 1}_{epoch}"


def bronze_makes(L) -> bool:
    """A bronze landing whose pipelines apply makes (flowthrough.bronze.pipelines make): its gateway and ingestion pipeline
    read the source, and its staging schema is the deployment's."""
    return L.route == BRONZE_ROUTE and L.bronze.get("pipelines") == "make"


def split_gateways(tenants: list, tables_per_tenant: int, per_gateway: int) -> list:
    """Tenants in order, as many whole tenants a gateway as per_gateway holds (one at least: a tenant's tables stay on
    one gateway, so its changes are captured once) -> [[tenant, ...], ...]."""
    if not tenants:
        return []
    per = max(1, per_gateway // max(1, tables_per_tenant))
    return [tenants[k:k + per] for k in range(0, len(tenants), per)]


def gateways_of(s: Settings, tenants: list, tables: list, per_gw: int, base: str, epoch: int) -> list:
    """The gateways of the staged landings: the config's own landing's tenants that name no gateway split on the config's
    connection (`<base>_gw_<epoch>`, as before), then each flowthrough_gateways entry's tenants split by its own
    tables_per_gateway (else per_gw), named `<base>_gw_<name>_<epoch>` (more than one: `<base>_gw_<name><i>_<epoch>`),
    then each entry with its own configuration on a staged route, split the same way. [] until the tables are known."""
    if not tables:
        return []
    named = {t for g in s.gateways for t in g.tenants}
    landed = {t for L in s.landings[1:] for t in L.tenants}
    out = []
    if s.route in STAGED:
        own = [t for t in tenants if t not in named and t not in landed]
        groups = split_gateways(own, len(tables), per_gw)
        out += [Gateway(_named(base, epoch, "gw", i, len(groups)), g, len(g) * len(tables), s.connection, s.read_from)
                for i, g in enumerate(groups)]
    for spec in s.gateways:
        mine = [t for t in tenants if t in spec.tenants]
        parts = split_gateways(mine, len(tables), spec.tables_per_gateway or per_gw)
        out += [Gateway(_named(base, epoch, f"gw_{spec.name}", i, len(parts)), g, len(g) * len(tables), spec.connection,
                        spec.read_from, spec.name) for i, g in enumerate(parts)]
    for L in s.landings[1:]:
        if L.route not in STAGED:
            continue
        parts = split_gateways(L.tenants, len(tables), L.tables_per_gateway or per_gw)
        out += [Gateway(_named(base, epoch, f"gw_{L.name}", i, len(parts)), g, len(g) * len(tables), L.connection,
                        L.read_from, L.name) for i, g in enumerate(parts)]
    return out


DBZ_VOLUME = "debezium"   # debezium_zerobus: the Volume Debezium's side writes _sources.yaml and _schema/ into


def landing_log(s: Settings, L: Landing) -> str:
    """A landing's change log, unquoted: the config's own landing's is cdc_log, another landing's cdc_log_<entry>."""
    return "cdc_log" if L.spec is None else f"cdc_log_{L.name}"


def landing_silver(s: Settings, L: Landing) -> str:
    """A landing's silver schema, unquoted: the silver schema itself with one landing; with more, <silver>__<landing>
    (the union views of <silver> read each)."""
    return s.schema if len(s.landings) == 1 else f"{s.schema}__{L.name}"


def names(p: Plan) -> dict:
    """The deployment's unquoted names, from the plan (its schemas are quoted): catalog, control (`<base>_<epoch>`),
    staging, snap, silver, the change log (quoted) and the Debezium volume. Per landing: landing_logs (quoted change
    logs), landing_silvers (silver schemas) and landing_volumes (Debezium's Volume); `log` and `volume` are the
    config's own landing's."""
    s = p.settings
    cat, control = s.catalog, f"{p.base}_{p.epoch}"
    logs = {L.name: f"{_ident(cat)}.{_ident(control)}.{landing_log(s, L)}" for L in s.landings}
    vols = {L.name: f"/Volumes/{cat}/{control}/{DBZ_VOLUME}" + ("" if L.spec is None else f"_{L.name}")
            for L in s.landings}
    own = s.landings[0].name
    return {"catalog": cat, "control": control, "staging": f"{control}_staging", "snap": f"{control}_snap",
            "silver": s.schema, "log": logs[own], "volume": vols[own], "landing_logs": logs,
            "landing_silvers": {L.name: landing_silver(s, L) for L in s.landings}, "landing_volumes": vols}


def coefficients_of(coefficients, session=None, statements: list | None = None) -> dict:
    """{key: value} from a dict, a JSON file, or a Unity Catalog table's key and value columns (read with session;
    the statement added to statements)."""
    if coefficients is None:
        return {}
    if isinstance(coefficients, dict):
        return {k: (None if v is None else float(v)) for k, v in coefficients.items()}
    if os.path.isfile(coefficients):
        with open(coefficients) as fh:
            return coefficients_of(json.load(fh))
    if session is None:
        raise ValueError(f"reading {coefficients} needs a session")
    if not TABLE_NAME.match(coefficients):
        raise ValueError(f"estimate coefficients: {coefficients!r} is neither a JSON file nor a catalog.schema.table")
    rows = _sql(session, f"SELECT key, value FROM {coefficients}", [] if statements is None else statements,
                None).collect()
    return {r[0]: (None if r[1] is None else float(r[1])) for r in rows}


def hot_latency(flows: int, per_flow_s, floor_s):
    """A continuous AUTO CDC pipeline's apply latency: per_flow_s x flows, never below floor_s (one micro-batch's
    fixed cost)."""
    if per_flow_s is None:
        return None
    return max(floor_s or 0.0, per_flow_s * flows)


def estimate(tenants: int, tables_per_tenant: int, round_minutes: int, hot_tables: int, flows_per_pipeline: int,
             c: dict, tables_per_gateway: int | None = None) -> dict:
    """The setup's size, round time, freshness and DBU an hour from the estimate coefficients; a line whose
    coefficient is missing is None (not estimated). The same arithmetic as the ft-config app's estimate step."""
    def k(key):
        v = c.get(key)
        return v if isinstance(v, (int, float)) and math.isfinite(v) else None

    def ceil(a, b):
        return math.ceil(a / b) if b else 0

    tables = tenants * tables_per_tenant
    per_gw, per_primary = tables_per_gateway or k("tables_per_gateway"), k("tables_per_primary")
    gateways = ceil(tables, per_gw) if per_gw else None
    primaries = ceil(tables, per_primary) if per_primary else None
    gw_wh = k("gateways_per_landing_warehouse")
    warehouses = ceil(gateways, gw_wh) if gateways is not None and gw_wh else None
    land_s, fix_s, per_t = k("landing_s_per_tenant"), k("silver_round_fixed_s"), k("silver_round_s_per_tenant")
    landing = land_s * tenants if land_s is not None else None
    silver = fix_s + per_t * tenants if fix_s is not None and per_t is not None else None
    rnd = landing + silver if landing is not None and silver is not None else None
    lag = k("gateway_lag_p90_s")
    fresh = lag + round_minutes * 60 + rnd if lag is not None and rnd is not None else None
    flows = min(hot_tables, flows_per_pipeline)
    pipelines = ceil(hot_tables, flows_per_pipeline) if hot_tables else 0
    p50 = hot_latency(flows, k("hot_latency_p50_s_per_flow"), k("hot_latency_p50_floor_s")) if pipelines else None
    p90 = hot_latency(flows, k("hot_latency_p90_s_per_flow"), k("hot_latency_p90_floor_s")) if pipelines else None
    wh_dbu, gw_dbu, hot_dbu = k("warehouse_dbu_per_hour"), k("gateway_dbu_per_hour"), k("hot_pipeline_dbu_per_hour")
    duty = min(1.0, silver / (round_minutes * 60)) if silver is not None else None
    parts = [gateways * gw_dbu if gateways is not None and gw_dbu is not None else None,
             warehouses * wh_dbu if warehouses is not None and wh_dbu is not None else None,
             duty * wh_dbu if duty is not None and wh_dbu is not None else None,
             0.0 if pipelines == 0 else (pipelines * hot_dbu if hot_dbu is not None else None)]
    dbu = sum(parts) if all(p is not None for p in parts) else None
    return {"tables": (tables, "tables"), "gateways": (gateways, "gateways"), "source primaries": (primaries, "primaries"),
            "landing warehouses": (warehouses, "warehouses"), "bulk round": (rnd, "s"),
            "bulk freshness p90": (fresh, "s"), "hot pipelines": (pipelines, "pipelines"),
            "hot latency p50": (p50, "s"), "hot latency p90": (p90, "s"), "DBU an hour": (dbu, "DBU/h")}


def _sql(session, text: str, statements: list, args):
    """Every statement check or coefficients_of runs: read-only, or it raises before it reaches the session."""
    if not READ_ONLY.match(text):
        raise RuntimeError(f"flowthrough_plan runs read-only statements only: {text[:60]}")
    statements.append(text)
    return session.sql(text, args) if args else session.sql(text)


def _ident(n: str) -> str:
    return "`" + n.replace("`", "``") + "`"


def _lit(n: str) -> str:
    if not NAME.match(n):
        raise ValueError(f"unsupported source name: {n!r}")
    return "'" + n.replace("'", "''") + "'"


def tables_query(source_type: str, schemas: list):
    """One catalog query over every tenant schema (one batched source query): per table schema_name, table_name,
    has_pk, ct_enabled, cdc_enabled, can_read_changes, visible_tables (every table the login sees in the database,
    which a gateway's schema exploration reads); None for a source type plan can't read."""
    inlist = ",".join(_lit(s) for s in schemas)
    if source_type == "sqlserver":
        return ("SELECT s.name AS schema_name, t.name AS table_name, "
                "CASE WHEN EXISTS (SELECT 1 FROM sys.indexes i WHERE i.object_id = t.object_id AND i.is_primary_key = 1) "
                "THEN 1 ELSE 0 END AS has_pk, CASE WHEN ct.object_id IS NOT NULL THEN 1 ELSE 0 END AS ct_enabled, "
                "CAST(t.is_tracked_by_cdc AS int) AS cdc_enabled, ISNULL(HAS_PERMS_BY_NAME(QUOTENAME(s.name) + '.' + "
                "QUOTENAME(t.name), 'OBJECT', 'VIEW CHANGE TRACKING'), 0) AS can_read_changes, "
                "(SELECT count(*) FROM sys.tables v WHERE v.is_ms_shipped = 0) AS visible_tables "
                "FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id "
                "LEFT JOIN sys.change_tracking_tables ct ON ct.object_id = t.object_id "
                f"WHERE t.is_ms_shipped = 0 AND s.name IN ({inlist})")
    if source_type == "postgresql":
        return ("SELECT n.nspname AS schema_name, c.relname AS table_name, "
                "CASE WHEN EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conrelid = c.oid AND k.contype = 'p') "
                "THEN 1 ELSE 0 END AS has_pk, 0 AS ct_enabled, CASE WHEN c.relreplident IN ('f','i') OR "
                "(c.relreplident = 'd' AND EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conrelid = c.oid AND "
                "k.contype = 'p')) THEN 1 ELSE 0 END AS cdc_enabled, CASE WHEN has_table_privilege(c.oid, 'SELECT') "
                "THEN 1 ELSE 0 END AS can_read_changes, (SELECT count(*) FROM pg_class v JOIN pg_namespace m ON "
                "m.oid = v.relnamespace WHERE v.relkind IN ('r','p') AND m.nspname NOT IN ('pg_catalog', "
                "'information_schema') AND has_table_privilege(v.oid, 'SELECT')) AS visible_tables "
                "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                f"WHERE c.relkind IN ('r','p') AND n.nspname IN ({inlist})")
    return None


def bronze_pipeline_name(base: str, role: str, epoch: int, connection: str, taken) -> str:
    """A source connection's bronze pipeline name when none is recorded for it: <base>_bgw_<epoch> (<base>_bap_<epoch>
    for the ingestion) when that name is free among taken, else with the connection's slug, so two connections never
    share a name. The one rule: apply names the pipelines with it, and the plan text shows it."""
    stem = f"{base}_{'bgw' if role == 'gateway' else 'bap'}"
    name = f"{stem}_{epoch}"
    if name in taken:
        slug = re.sub(r"[^a-z0-9]+", "_", connection.lower()).strip("_")[:40]
        name = f"{stem}_{slug}_{epoch}"
    return name


def connection_groups(s: Settings) -> list:
    """(connection, snapshots read from, tenants) a connection: the config's own connection with the tenants that name
    no gateway or landing, then each flowthrough_gateways entry with its tenants (one with none is still listed), then
    each landing of its own (its connection, its tenants)."""
    named = {t for g in s.gateways for t in g.tenants}
    landed = {t for L in s.landings[1:] for t in L.tenants}
    own = [t for t in s.tenants if t not in named and t not in landed]
    out = [(s.connection, s.read_from, own)] if own or not (s.gateways or s.landings[1:]) else []
    return (out + [(g.connection, g.read_from, list(g.tenants)) for g in s.gateways]
            + [(L.connection, L.read_from, list(L.tenants)) for L in s.landings[1:]])


def _connection_check(p: Plan, session, conn: str, read_from: str, first: bool) -> bool:
    """One connection: it exists, its type is the source's (the first one may say the source type), and
    applicationIntent=ReadOnly when its snapshots read a secondary. False when it can't be read."""
    s, st = p.settings, p.statements
    who = f" {conn}" if s.gateways or len(s.landings) > 1 else ""   # one connection: the messages as before
    try:
        info = {r[0]: r[1] for r in _sql(session, f"DESCRIBE CONNECTION {_ident(conn)}", st, None).collect()}
        p.checks.append(("PASS", f"connection {conn} exists"))
        got = (info.get("Type") or "").upper()
        if s.source_type is None and first:   # source_type left out: the connection's type says it
            known = SOURCE_TYPE_OF_CONNECTION.get(got)
            if known is None:
                p.checks.append(("FAIL", (f"connection type {got or '?'} doesn't say the source: set "
                                          "ingestion_definition.source_type")))
            else:
                s.with_source_type(known)
                p.checks.append(("PASS", f"connection type {got}: source_type {known} (from the connection)"))
        elif s.type:
            want = CONNECTION_TYPE[s.type]
            p.checks.append(("PASS" if got == want else "FAIL",
                             f"connection{who} type {got or '?'} (want {want})" +
                             ("" if got == want else f": source_type {s.source_type} and the connection disagree")))
        if read_from == "secondary":
            ok = "applicationintent -> readonly" in (info.get("Options") or "").lower()
            p.checks.append(("PASS" if ok else "FAIL",
                             f"connection{who} option applicationIntent=ReadOnly (secondary snapshots)"))
        return True
    except Exception as e:  # noqa: BLE001 - a check reports, it doesn't stop the plan
        p.checks.append(("FAIL", f"connection {conn}: {str(e).splitlines()[0][:160]}"))
        return False


def _check(p: Plan, session) -> None:
    """Read-only checks: each connection and its type (and ApplicationIntent for secondary snapshots), every tenant's
    tables (one remote_query a connection, over its tenants), and the silver catalog. Fills p.checks, and p.tables
    when the config says "*"."""
    s, st = p.settings, p.statements
    if _classic_check(p, session):
        _catalog_check(p, session)
        return
    groups = connection_groups(s)
    ok = [_connection_check(p, session, conn, rf, i == 0) for i, (conn, rf, _) in enumerate(groups)]
    if not ok[0]:
        return
    rows, read, unread, seen = [], False, [], []
    for (conn, _, tenants), good in zip(groups, ok):
        q = tables_query(s.type, tenants) if s.type and good and tenants else None
        if not s.type or not good or not tenants:
            unread += tenants   # the source type isn't known, or the connection can't be read (a FAIL says why)
            continue
        if q is None:
            p.checks.append(("NOTE", f"tables not checked: plan reads {s.type} catalogs only through a later version"))
            break
        try:
            db = s.databases.get(tenants[0], s.database)   # a landing's tenants read their own catalog
            got = [tuple(r) for r in _sql(session, "SELECT * FROM remote_query(:conn, database => :db, query => :q)",
                                          st, {"conn": conn, "db": db, "q": q}).collect()]
            rows += got
            seen.append((conn, tenants, got))
            read = True
        except Exception as e:  # noqa: BLE001
            unread += tenants
            p.checks.append(("FAIL", f"source catalog read on {conn}: {str(e).splitlines()[0][:160]}"))
    if read:
        _table_checks(p, rows, unread)
        _visible_check(p, seen)
    _catalog_check(p, session)


VISIBLE_SLACK = 100   # tables a login may see beyond the run's before plan says so


def _visible_check(p: Plan, seen: list) -> None:
    """A connection whose login sees far more tables than the run captures: each gateway on it reads every one
    at its start (schema exploration), however few the run lists."""
    for conn, tenants, got in seen:
        visible = max((int(r[6]) for r in got if len(r) > 6 and r[6] is not None), default=None)
        mine = len(tenants) * len(p.tables)
        if visible is None or visible <= max(2 * mine, mine + VISIBLE_SLACK):
            continue
        p.checks.append(("NOTE", f"connection {conn}: its login sees {visible:,} tables in {p.settings.database}, "
                                 f"the run captures {mine:,}"))
        p.warnings.append(f"connection {conn}'s login sees {visible:,} tables, the run captures {mine:,}: a gateway "
                          "reads the metadata of every table its login can see when it starts (schema exploration), so "
                          "its start grows with the database, not the run. A login granted only the tenants' schemas "
                          "keeps it to the run's tables (SQL Server: GRANT SELECT, VIEW CHANGE TRACKING ON "
                          "SCHEMA::<tenant>; no database-wide role such as db_datareader)")


# A classic slot's source type (cockroachdb: POSTGRESQL with flowthrough.source.engine)
SOURCE_TYPE_OF_SLOT = {"postgres": "POSTGRESQL", "cockroachdb": "POSTGRESQL", "mysql": "MYSQL",
                       "sqlserver": "SQLSERVER", "oracle": "ORACLE", "db2": "DB2"}


def _classic_check(p: Plan, session) -> bool:
    """debezium_zerobus with its source on a classic cluster's driver: no UC connection reaches it (Debezium reads it as
    localhost there), so the tables are checked against the source catalog file, read with read_files. True when
    this check stood in for the connection's."""
    s, st = p.settings, p.statements
    d = classic(s)
    if d is None:
        return False
    p.checks.append(("NOTE", (f"source on classic cluster {d['cluster']} (slot {d['slot']}): no UC connection; "
                             "Debezium reads it as localhost there")))
    if not d["source_catalog"]:
        p.checks.append(("NOTE", f"tables not checked: no {DEBEZIUM_PREFIX}source_catalog"))
        return True
    try:
        rows = _sql(session, "SELECT value FROM read_files(:path, format => 'text', wholeText => true)", st,
                    {"path": d["source_catalog"]}).collect()
        doc = json.loads(rows[0][0])
    except Exception as e:  # noqa: BLE001
        p.checks.append(("FAIL", f"source catalog file {d['source_catalog']}: {str(e).splitlines()[0][:160]}"))
        return True
    keyed = {str(k[1]) for k in doc.get("keys") or [] if str(k[0]).upper() == "P"}
    have = {str(r[0]) for r in doc.get("columns") or []}
    if not p.tables:
        p.tables = sorted(have)
    if doc.get("schema") not in p.tenants or len(p.tenants) > 1:
        p.checks.append(("FAIL", (f"the source catalog file is schema {doc.get('schema')}; the tenants are "
                                 f"{', '.join(p.tenants)} (one file, one tenant)")))
    missing = [t for t in p.tables if t not in have]
    p.checks.append(("PASS" if not missing else "FAIL", f"{len(p.tables) - len(missing)} of {len(p.tables)} tables in "
                     "the source catalog file" + (f"; missing {', '.join(missing[:5])}" if missing else "")))
    no_pk = [t for t in p.tables if t in have and t not in keyed]
    if no_pk:
        p.checks.append(("NOTE", f"{len(no_pk)} tables without a primary key ({', '.join(no_pk[:5])})"))
    return True


def _catalog_check(p: Plan, session) -> None:
    s, st = p.settings, p.statements
    cat = s.catalog
    try:
        names = {r[0] for r in _sql(session, f"SHOW SCHEMAS IN {_ident(cat)}", st, None).collect()}
    except Exception as e:  # noqa: BLE001
        p.checks.append(("FAIL", f"catalog {cat}: {str(e).splitlines()[0][:160]}"))
        return
    sv = s.schema
    if sv in names:
        p.checks.append(("PASS", f"catalog {cat} readable; silver schema {sv} exists"))
        return
    p.checks.append(("PASS", f"catalog {cat} readable; silver schema {sv}: to create (the app's Save or apply creates it)"))
    try:
        row = _sql(session, CATALOG_ACCESS_SQL, st, {"cat": cat}).collect()
        owner, create, use = (int(v or 0) for v in (row[0] if row else (0, 0, 0)))
    except Exception as e:  # noqa: BLE001
        p.checks.append(("NOTE", f"CREATE SCHEMA on {cat} not checked: {str(e).splitlines()[0][:160]}"))
        return
    if owner or (create and use):
        p.checks.append(("PASS", f"you can create schema {sv} in {cat} ({'owner' if owner else 'CREATE SCHEMA grant'})"))
    else:
        p.checks.append(("NOTE", (f"no {'USE CATALOG and ' if not use else ''}CREATE SCHEMA on {cat} found for you "
                                  "(owner, your grants or an account group's; a metastore admin or a workspace-local "
                                  f"group may still allow it): ask for GRANT USE CATALOG, CREATE SCHEMA ON CATALOG {cat}")))


def _table_checks(p: Plan, rows: list, unread: list = ()) -> None:
    """The tables found, keys, capture and grants from the catalog rows; unread: tenants whose tables weren't read (a
    FAIL says why), so which tenants lack a table isn't known and no presence is kept."""
    capture = p.settings.capture
    by = {}
    for schema_name, table, has_pk, ct, cdc, can in (r[:6] for r in rows):
        by[(schema_name, table)] = (int(has_pk), int(ct), int(cdc), int(can))
    st = p.settings
    if not p.tables:   # "*" (or include_tables regexes): the first tenant's tables; with a mode, every tenant's
        rx = [re.compile(r) for r in st.table_regexes]
        out_rx = [re.compile(r) for r in st.exclude_regexes]
        p.tables = sorted({t for s, t in by if (st.mode or s == p.tenants[0]) and s in p.tenants and
                           t not in st.exclude_names and not any(r.fullmatch(t) for r in out_rx) and
                           (not rx or t in st.include_names or any(r.fullmatch(t) for r in rx))})
    if st.mode and unread:
        p.checks.append(("NOTE", f"{len(unread)} tenants' tables not read: which tenants have each table isn't known, "
                                 "so every table counts as in every tenant"))
    elif st.mode:   # a table only some tenants have is a mode's case, not a failure; one no tenant has fails
        p.presence = {t: have for t in p.tables
                      if len(have := [s for s in p.tenants if (s, t) in by]) < len(p.tenants)}
        none = [t for t, have in p.presence.items() if not have]
        some = {t: have for t, have in p.presence.items() if have}
        p.checks.append(("PASS" if not none else "FAIL",
                         f"{len(p.tables) - len(none)} of {len(p.tables)} table names found in a tenant" +
                         (f"; in none: {', '.join(none[:5])}{' ...' if len(none) > 5 else ''}" if none else "")))
        if some:
            p.checks.append(("NOTE", f"{len(some)} table names in only some tenants ({', '.join(list(some)[:5])}): "
                                     f"mode {st.mode} decides their method"))
    else:
        missing = [f"{s}.{t}" for s in p.tenants for t in p.tables if (s, t) not in by]
        p.checks.append(("PASS" if not missing else "FAIL",
                         f"{p.table_count - len(missing)} of {p.table_count} tables found" +
                         (f"; missing {', '.join(missing[:5])}{' ...' if len(missing) > 5 else ''}" if missing else "")))
    found = [(s, t, by[(s, t)]) for s in p.tenants for t in p.tables if (s, t) in by]
    no_pk = sorted({t for _, t, v in found if not v[0]})
    if no_pk:
        p.checks.append(("NOTE", (f"{len(no_pk)} tables without a primary key ({', '.join(no_pk[:5])}): "
                                  "change tracking needs one; capture auto takes CDC for them")))
    if capture in ("ct", "auto"):
        off = [f"{s}.{t}" for s, t, v in found if v[0] and not v[1]]
        p.checks.append(("PASS" if not off else "FAIL", f"change tracking on: {len(found) - len(off)} of {len(found)}"))
    if capture == "cdc" or (capture == "auto" and no_pk):
        need = [f"{s}.{t}" for s, t, v in found if (capture == "cdc" or not v[0]) and not v[2]]
        p.checks.append(("PASS" if not need else "FAIL", f"CDC on where needed: {len(need)} missing"))
    no_grant = [f"{s}.{t}" for s, t, v in found if not v[3]]
    p.checks.append(("PASS" if not no_grant else "FAIL",
                     f"read grant (VIEW CHANGE TRACKING / SELECT): {len(found) - len(no_grant)} of {len(found)}"))


EPOCH_AT_APPLY = "<epoch>"   # a plan whose epoch apply assigns when it runs (apply's own plan uses the time then)


def plan(config, session=None, check: bool = False, coefficients=None, epoch: int | str | None = None) -> Plan:
    """A flowthrough config's setup plan (a dry run, nothing created). check=True with a session also reads the
    source and the workspace, read-only. coefficients: a dict, a JSON file or a UC table of estimate coefficients.
    epoch: the names' epoch (default: now); EPOCH_AT_APPLY when the plan is shown before a run that assigns its own."""
    c = load(config)
    if check and session is None:
        raise ValueError("check=True needs a session (a Spark session or an lfc_change_source Warehouse)")
    s = settings(c)
    d = classic(s)
    if d and s.source_type is None:   # a classic-cluster source: no connection; its slot says the engine
        s.with_source_type(SOURCE_TYPE_OF_SLOT[d["slot"]])
    e = int(time.time()) if epoch is None else epoch
    b = base_name(s.connection)
    p = Plan(config=c, settings=s, base=b, epoch=e, tenants=list(s.tenants), tables=list(s.tables))
    if s.table_regexes:
        p.warnings.append(f"include_tables regex ({', '.join(s.table_regexes)}): tables are read by --check")
    coef = coefficients_of(coefficients, session, p.statements)
    if check:
        _check(p, session)
    if s.source_type is None:
        p.warnings.append("source_type left out: plan(check=True) takes it from the connection's type")

    per_gw, per_why = s.tables_per_gateway, "the config"
    if per_gw is None and coef.get("tables_per_gateway"):
        per_gw, per_why = int(coef["tables_per_gateway"]), "the estimate coefficients"
    if per_gw is None:
        per_gw, per_why = DOCUMENTED_TABLES_PER_GATEWAY, "the documented guidance"
    catalog = _ident(s.catalog)
    control = f"{catalog}.{_ident(f'{b}_{e}')}"
    p.change_log = f"{control}.cdc_log"
    p.schemas = [control, f"{catalog}.{_ident(s.schema)}"]
    p.methods = table_methods(s, p.tables, p.presence, len(p.tenants), known=check)
    hot_names = hot_of(s, p.methods)   # one flow a table name: its table objects (one a tenant) fold into it
    if s.mode and not p.tables:
        p.warnings.append(f"mode {s.mode}: each table's method is decided once --check has read the tables")
    if s.mode == "hybrid" and not check and p.tables:
        p.warnings.append("mode hybrid: until --check reads the tenants' tables, every listed table counts as in "
                          "every tenant (on AUTO CDC)")

    only = hot_only(s, p.methods, hot_names)
    if any(L.route in STAGED or bronze_makes(L) for L in s.landings):
        p.schemas.insert(1, f"{catalog}.{_ident(f'{b}_{e}_staging')}")
    if any(L.route in STAGED for L in s.landings):
        p.gateways = gateways_of(s, p.tenants, p.tables, per_gw, b, e)
        if not p.tables:
            p.warnings.append('tables "*": gateways are split once --check has read the tables')
    for L in s.landings:
        p.jobs += _landing_jobs(p, L, only)
    if any(L.route in STAGED for L in s.landings):
        biggest = max((g.tables for g in p.gateways), default=0)
        if biggest > PIPELINE_TABLES_HARD:
            p.warnings.append(f"a gateway holds {biggest:,} tables (tables_per_gateway {per_gw:,}, from {per_why}): "
                              "above the 1,000 tables a pipeline documented for ingestion pipelines, so it holds "
                              + ("for none: an integrated pipeline is an ingestion pipeline"
                                 if s.route == "integrated_cdc" else "only where the gateway runs without one"))
        if len(p.tables) > per_gw:
            p.warnings.append(f"a tenant's {len(p.tables)} tables are more than tables_per_gateway {per_gw}: each "
                              "gateway takes one tenant")
    bulk = s.bulk_method
    merged = [m for m in p.methods if m.method != HOT_METHOD]
    tiers = "" if not s.mode or not p.methods else (f", {len(merged)} tables on MERGE rounds" if merged else
                                                     ", no table on MERGE rounds: the AUTO CDC flows' snapshots")
    silver = f"{catalog}.{_ident(s.schema)}"
    if len(s.landings) > 1:   # one landing schema each, and the union views of the silver schema over them
        per = [f"{catalog}.{_ident(landing_silver(s, L))}" for L in s.landings]
        p.schemas += per
        into = f"{', '.join(per)} (the union views in {silver})"
    else:
        into = silver
    if not only:
        p.jobs.append({"name": f"{b}_silver_{e}", "does": f"FlowThrough rounds into {into} ({bulk}"
                                                          f"{', history' if s.history else ''}{tiers})",
                       "schedule": f"every {s.round_minutes} min"})
    if hot_names:
        n = min(s.flows_per_pipeline, s.max_flows_per_pipeline)
        chunks = [hot_names[k:k + n] for k in range(0, len(hot_names), n)]
        src = hot_source(s.route)
        gws = [g.name for g in p.gateways] if src == "staging" else []
        p.hot = [Pipeline(_named(b, e, "hot", i, len(chunks)), ch, src, gws) for i, ch in enumerate(chunks)]

    _grants(p)
    _prerequisites(p)
    _warnings(p, per_gw, coef)
    if coef:
        p.estimate = estimate(len(p.tenants), len(p.tables), s.round_minutes, len(hot_names),
                              min(s.flows_per_pipeline, s.max_flows_per_pipeline), coef, s.tables_per_gateway)
        if only:   # the same arithmetic as the ft-config app's: changed in both or neither
            p.warnings.append("no job (every table on AUTO CDC): the estimate's landing warehouses, bulk round and "
                              "their DBU don't run; its DBU an hour counts them")
        ceiling = s.max_dbu_per_hour
        dbu = p.estimate["DBU an hour"][0]
        if ceiling and dbu is not None and dbu > ceiling:
            p.warnings.append(f"estimated {dbu:,.1f} DBU an hour is above flowthrough.max_dbu_per_hour {ceiling:,}: the "
                              "setup is over its own ceiling")
        elif ceiling and dbu is None:
            p.warnings.append("flowthrough.max_dbu_per_hour is set but DBU an hour isn't estimated (a coefficient is missing)")
    return p


def _placement(p: Plan, L: Landing):
    """A Debezium landing's Debezium Server placement: (its debezium() settings or None, where it runs, in words). Settings
    that don't check are a warning here (apply refuses until they are set), and the plan says so."""
    s = p.settings
    try:
        d = debezium({"configuration": {DEBEZIUM_PREFIX + k: v for k, v in L.debezium.items()}})
        where = (f"on cluster {d['cluster']} (slot {d['slot']}, snapshot {d['snapshot']})" if d["cluster"] else
                 f"reading {d['host'] + ':' + d['port'] if d['host'] else L.connection} (snapshot {d['snapshot']}), "
                 f"on {d['server_cluster'] or 'serverless'}")
    except ConfigError as err:
        d, where = None, f"(yours to run: no {DEBEZIUM_PREFIX}* settings)"
        if L.debezium:
            where = "(settings incomplete)"
            p.warnings += [f"{m}: apply refuses until it is set" for m in str(err).splitlines()]
    return d, where


def _landing_jobs(p: Plan, L: Landing, only: bool) -> list:
    """The jobs one landing runs: a staged route's land job (its gateways' change files into its log; none on a hot-only
    deployment), debezium_zerobus's Debezium Server job (continuous, its Volume's files), or the changefeed's land job.
    The config's own landing's jobs keep their names; another landing's carry its name."""
    s, b, e = p.settings, p.base, p.epoch
    sfx = "" if L.spec is None else f"_{L.name}"
    log = names(p)["landing_logs"][L.name]
    if L.route in STAGED:
        if only:
            return []
        return [{"name": f"{b}_land{sfx}_{e}",
                 "does": f"land each gateway's change files into {log}"
                         + (" (first starting each integrated pipeline's next validate-only update)"
                            if L.route == "integrated_cdc" else ""),
                 "schedule": f"every {s.round_minutes} min, before silver"}]
    if L.route == BRONZE_ROUTE:   # the tenants' ingestion pipelines write the bronze tables; this job copies their changes in
        return [{"name": f"{b}_land{sfx}_{e}", "does": f"land each tenant's bronze change data feed into {log}",
                 "schedule": f"every {s.round_minutes} min, before silver"}]
    if L.route == "debezium_zerobus":
        d, where = _placement(p, L)
        who = "every tenant" if set(L.tenants) >= set(p.tenants) else (   # this landing's tenants only, as many as named
            ", ".join(L.tenants) if len(L.tenants) <= 5 else f"{len(L.tenants)} tenants")
        job = {"name": f"{b}_dbz{sfx}_{e}", "does": f"Debezium Server {where} pushing {who} through "
                                                    f"Zerobus into {log}", "schedule": "continuous"}
        if d:
            vol = names(p)["landing_volumes"][L.name]
            job["files"] = [f"{vol}/_sources.yaml", f"{vol}/_schema/schema.yaml"]
        return [job]
    return [{"name": f"{b}_land{sfx}_{e}", "does": f"land the changefeed files into {log}",
             "schedule": f"every {s.round_minutes} min"}]


def hot_only(s: Settings, methods: list, hot_names: list) -> bool:
    """A deployment with no job: every table on AUTO CDC (none on MERGE rounds) on the gateway route, its hot pipelines
    reading the gateways' staging, so nothing lands into the change log and no round runs (apply starts the hot
    pipelines; flowthrough_deploy.py hot again when tenants or tables change). Not on integrated_cdc (its land job
    starts each integrated pipeline's validate-only update, the only time it stages), nor before the tables are known
    (tables "*" without --check: a table could still be on MERGE)."""
    return (s.route == "gateway" and bool(hot_names) and bool(methods)
            and all(m.method == HOT_METHOD for m in methods))


def hot_source(route: str) -> str:
    """What the hot pipelines read on a route: a gateway's staging where a gateway stages the changes (gateway,
    integrated_cdc), else the change log (debezium_zerobus, crdb_changefeed: no staging)."""
    return "staging" if route in STAGED else "change_log"


def table_methods(s: Settings, tables: list, presence: dict, tenants: int, known: bool = False) -> list:
    """Each table name's method, the first rule that applies (docs/design-lfc-n1.md, the three modes): a table
    object's own flowthrough.method or trigger_interval (override); flowthrough.mode's rule (auto_cdc: AUTO CDC;
    merge: the bulk method; hybrid: AUTO CDC for a table every tenant has, the bulk method for the rest, a table one
    tenant has too); without a mode, the bulk method (default). presence: table -> the tenants that have it, for the
    tables only some have; known: the tables were read (check), so a count is given."""
    hot = set(s.hot_tables)
    out = []
    for t in tables:
        n = len(presence[t]) if t in presence else tenants
        if t in hot:
            m, why = HOT_METHOD, "override"
        elif t in s.method_overrides:
            m, why = s.method_overrides[t], "override"
        elif s.mode == "auto_cdc":
            m, why = HOT_METHOD, "mode auto_cdc"
        elif s.mode == "hybrid":
            m, why = (HOT_METHOD if n == tenants else s.bulk_method), "mode hybrid"
        elif s.mode == "merge":
            m, why = s.bulk_method, "mode merge"
        else:
            m, why = s.bulk_method, "default"
        out.append(TableMethod(t, m, why, n if known else None))
    return out


def hot_of(s: Settings, methods: list) -> list:
    """The hot tier's table names: the hot table objects' (in their order, also one not among the tables: plan warns),
    then every other table the mode put on AUTO CDC."""
    hot = list(s.hot_tables)
    return hot + [m.table for m in methods if m.method == HOT_METHOD and m.table not in hot]


def _grants(p: Plan) -> None:
    s = p.settings
    on_classic = classic(s) is not None
    who = "<Debezium's source login>" if on_classic else "<the connection's user>"
    if s.type == "sqlserver":
        for L in s.landings:   # a landing's capture sets its grants (one landing: every tenant, as before)
            if L.route == BRONZE_ROUTE and not bronze_makes(L):   # its source grants are the tenants' ingestion pipelines'
                continue
            verbs = "SELECT, VIEW CHANGE TRACKING" if L.capture in ("ct", "auto") else "SELECT"
            for t in L.tenants[:3]:
                p.grants.append(("source", f"GRANT {verbs} ON SCHEMA::[{t}] TO [{who}]"))
            if len(L.tenants) > 3:
                p.grants.append(("source", f"... the same on each of the {len(L.tenants)} tenant schemas"))
    elif s.type in ("postgresql", "cockroachdb"):
        p.grants.append(("source", (f"GRANT USAGE ON SCHEMA <tenant> TO {who}; GRANT SELECT ON ALL TABLES IN SCHEMA "
                                    f"<tenant> TO {who} (each of the {len(p.tenants)} tenant schemas)")))
    else:
        p.grants.append(("source", f"SELECT on every tenant's tables for {who}"))
    if not on_classic:   # a classic-cluster source: Debezium reads it as localhost, no connection
        for conn, _, tenants in connection_groups(s):
            whose = "" if not (s.gateways or len(s.landings) > 1) else f" ({len(tenants)} tenants)"
            p.grants.append(("Unity Catalog", f"USE CONNECTION on {conn}{whose}"))
    p.grants.append(("Unity Catalog", f"USE CATALOG and CREATE SCHEMA on {s.catalog}"))
    p.grants.append(("workspace", "CAN_VIEW for users on every gateway, pipeline and job it creates"))


def _secondary_connections(s) -> list:
    """The connections whose snapshots are read from the secondary (the config's, a named gateway's)."""
    return [c for c, rf, _ in connection_groups(s) if rf == "secondary"]


def _prerequisites(p: Plan) -> None:
    s = p.settings
    multi = len(s.landings) > 1
    captures = {L.capture for L in s.landings}
    if s.type == "sqlserver" and captures & {"ct", "auto"}:
        p.prerequisites.append("change tracking on the database and on every keyed table")
    if s.type == "sqlserver" and captures & {"cdc", "auto"}:
        p.prerequisites.append("CDC on the database and its tables (capture auto: the tables without a primary key)")
    if s.type == "postgresql":
        for who in dict.fromkeys("Debezium" if L.route == "debezium_zerobus" else "the gateway" for L in s.landings):
            p.prerequisites.append(f"wal_level = logical; a publication and a replication slot for {who}")
    secondary = _secondary_connections(s)
    if secondary:
        on = f" ({', '.join(secondary)})" if s.gateways or multi else ""
        p.prerequisites.append(f"snapshots from the secondary: applicationIntent=ReadOnly on the connection{on}, an AG "
                               "listener with read-only routing (change capture still reads the primary)")
    dbz = [L for L in s.landings if L.route == "debezium_zerobus"]
    if dbz:
        p.prerequisites.append("Debezium's own source setup for the engine (its connector's prerequisites)")
    for L in dbz:
        scope = L.debezium.get("zerobus.secret_scope")
        if scope:
            p.prerequisites.append(f"secret scope {scope} holds the Zerobus service principal's secret under "
                                   "zb-client-secret, and the principal can write the change log"
                                   + (f" ({L.name})" if multi else ""))


def _warnings(p: Plan, per_gw: int, coef: dict) -> None:
    s = p.settings
    if p.hot and s.flows_per_pipeline > s.max_flows_per_pipeline:
        p.warnings.append(f"flowthrough.hot.flows_per_pipeline {s.flows_per_pipeline} is above "
                          f"flowthrough.hot.max_flows_per_pipeline {s.max_flows_per_pipeline}: "
                          f"{s.max_flows_per_pipeline} flows a pipeline, {len(p.hot)} pipelines")
    if p.hot and s.max_flows_per_pipeline >= 25:
        p.warnings.append(f"flowthrough.hot.max_flows_per_pipeline {s.max_flows_per_pipeline}: Databricks' scalability "
                          f"guideline keeps a continuous pipeline below 25 live + streaming tables "
                          f"({ISV_GUIDELINE})")
    if s.capture == "ct" and s.type and s.type != "sqlserver":
        p.warnings.append(f"capture ct is SQL Server's change tracking; {s.type} has none: use cdc")
    if s.type == "sqlserver" and s.capture == "cdc" and p.table_count > per_gw:
        p.warnings.append("SQL Server CDC with many busy tables: the capture job builds a plan for every changed "
                          "table, and many can fill the plan cache and hold the log; change tracking avoids it")
    if _secondary_connections(s) and s.snapshot == "gateway":
        p.warnings.append("snapshot gateway (the older reader) ignores applicationIntent and reads the primary: use "
                          "qbc or flowthrough for secondary snapshots")
    for L in s.landings:
        if L.route != "debezium_zerobus" and L.debezium:
            p.warnings.append(f"configuration {DEBEZIUM_PREFIX}* is set but transport is {L.route}: it is unused"
                              + (f" ({L.name})" if len(s.landings) > 1 else ""))
    if s.route == "crdb_changefeed" and s.type and s.type != "cockroachdb":
        p.warnings.append("transport crdb_changefeed needs a cockroachdb source (flowthrough.source.engine)")
    for h in s.hot:
        if h.conflicts:
            p.warnings.append(f"hot table {h.name}: its table objects ask for different intervals; "
                              f"{h.trigger_interval or h.target_freshness} kept, not {', '.join(h.conflicts)}")
        missing = [t for t in p.tenants if t not in h.tenants]
        if missing:
            p.warnings.append(f"hot table {h.name}: no table object for {len(missing)} of {len(p.tenants)} tenants; "
                              "its one AUTO CDC flow takes every tenant")
    if s.unused:
        p.warnings.append(f"table_configuration {', '.join(s.unused[:3])}{' ...' if len(s.unused) > 3 else ''}: "
                          "kept but not used yet")
    if s.method_conflicts:
        p.warnings.append(f"flowthrough.method differs between a table's objects ({', '.join(s.method_conflicts[:3])}): "
                          "the first one is kept")
    if s.table_overrides:
        p.warnings.append(f"table_configuration on {len(s.table_overrides)} table objects "
                          f"({', '.join(list(s.table_overrides)[:3])}) is kept but not used yet")
    stray = [t for h in p.hot for t in h.flows if p.tables and t not in p.tables]
    if stray:
        p.warnings.append(f"hot tables not among the tenants' tables: {', '.join(stray)}")
    for h in p.hot:
        if len(h.flows) > HOT_FLOWS_LOW_LATENCY:
            p50 = hot_latency(len(h.flows), coef.get("hot_latency_p50_s_per_flow"), coef.get("hot_latency_p50_floor_s"))
            more = f" (about {p50:,.0f} s p50 from the estimate coefficients)" if p50 is not None else ""
            p.warnings.append(f"hot pipeline {h.name} has {len(h.flows)} flows: a continuous pipeline works through "
                              f"its flows one micro-batch at a time, so latency grows with flows{more}; keep "
                              f"{HOT_FLOWS_LOW_LATENCY} or fewer for seconds")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="python -m lfc_log_silver.flowthrough_plan", description=__doc__.split("\n\n")[0])
    ap.add_argument("config", help="the flowthrough YAML file")
    ap.add_argument("--check", action="store_true", help="read the source and the workspace (read-only)")
    ap.add_argument("--profile", help="the workspace's CLI profile (laptop); none in a workspace")
    ap.add_argument("--warehouse", help="the SQL warehouse --check and --coefficients run on (default: one it picks)")
    ap.add_argument("--coefficients", help="estimate coefficients: a UC table (catalog.schema.table) or a JSON file")
    ap.add_argument("--epoch", type=int, help="the names' epoch (default: now)")
    ap.add_argument("--json", action="store_true", help="print the plan as JSON")
    a = ap.parse_args(argv)
    with open(a.config) as fh:
        text = fh.read()
    session = None
    if a.check or (a.coefficients and not os.path.isfile(a.coefficients)):
        from lfc_change_source.engine import Warehouse
        from lfc_rest import Rest
        api = Rest.connect(a.profile)
        session = Warehouse(a.warehouse, api) if a.warehouse else Warehouse.pick(api)
    try:
        p = plan(text, session, check=a.check, coefficients=a.coefficients, epoch=a.epoch)
    except ConfigError as e:
        print(f"{a.config}: not a valid flowthrough config:\n{e}", file=sys.stderr)
        return 2
    print(json.dumps(p.as_dict(), indent=2, default=str) if a.json else p.summary())
    return 1 if any(s == "FAIL" for s, _ in p.checks) else 0


if __name__ == "__main__":
    sys.exit(main())
