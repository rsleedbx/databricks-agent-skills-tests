"""flowthrough_plan: a flowthrough config (the FlowThrough YAML, flowthrough.schema.json) turned into its setup plan:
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

SCHEMA_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "flowthrough.schema.json")

# Lakeflow Connect's documented guidance: "Databricks recommends ingesting 250 or fewer tables per pipeline"
# (sql-server-limits; the tests repo's lfc-source-sizing limits table). The default when neither the config nor the
# estimate coefficients set tables_per_gateway.
DOCUMENTED_TABLES_PER_GATEWAY = 250
PIPELINE_TABLES_HARD = 999   # 1,000 tables a pipeline, one of them its staging table (limits table, tested)
HOT_FLOWS_LOW_LATENCY = 10   # flows a continuous pipeline above which its latency is minutes, not seconds

READ_ONLY = re.compile(r"^\s*(SELECT|SHOW|DESCRIBE)\b", re.IGNORECASE)
CONNECTION_TYPE = {"sqlserver": "SQLSERVER", "postgresql": "POSTGRESQL", "mysql": "MYSQL", "oracle": "ORACLE",
                   "db2": "JDBC", "cockroachdb": "POSTGRESQL"}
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


class ConfigError(ValueError):
    """A flowthrough config that doesn't validate: args[0] every error, one a line, each with its field path."""


@dataclass
class Gateway:
    name: str
    tenants: list
    tables: int


@dataclass
class Pipeline:
    name: str
    flows: list


@dataclass
class Plan:
    config: dict
    base: str
    epoch: int
    tenants: list
    tables: list                     # source table names every tenant has ([] with "*" until check reads them)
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

    @property
    def table_count(self) -> int:
        return len(self.tenants) * len(self.tables)

    def as_dict(self) -> dict:
        d = asdict(self)
        d["table_count"] = self.table_count
        return d

    def summary(self) -> str:
        """The plan as text: what apply would create, what it needs first, and what to look at."""
        c, out = self.config, []
        src = c["source"]
        out.append(f"FlowThrough setup plan (dry run: nothing created), base {self.base}, epoch {self.epoch}")
        out.append(f"Source: {src['type']} via connection {src['connection']}, capture {src['capture']}, "
                   f"snapshots from the {src['read_from']} ({src['snapshot']})")
        n_tables = len(self.tables) if self.tables else "* (read by --check)"
        out.append(f"Tenants: {len(self.tenants)} in {c['tenants']['database']} x {n_tables} tables = "
                   f"{self.table_count or 'unknown'} source tables")
        out.append("")
        out.append(f"Transport: {transport(c)}")
        for g in self.gateways:
            span = g.tenants[0] if len(g.tenants) == 1 else f"{g.tenants[0]}..{g.tenants[-1]}"
            out.append(f"  gateway {g.name}: {len(g.tenants)} tenants ({span}), {g.tables} tables")
        out.append(f"Change log: {self.change_log}")
        out.append("Schemas: " + ", ".join(self.schemas))
        for j in self.jobs:
            out.append(f"  job {j['name']}: {j['does']}" + (f" ({j['schedule']})" if j.get("schedule") else ""))
            out += [f"    writes {f}" for f in j.get("files", [])]
        for p in self.hot:
            out.append(f"  hot pipeline {p.name} (AUTO CDC, continuous): {len(p.flows)} flows: {', '.join(p.flows)}")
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


def schema() -> dict:
    with open(SCHEMA_FILE) as fh:
        return json.load(fh)


def load(config) -> dict:
    """A flowthrough config from YAML text or a dict, validated against flowthrough.schema.json: ConfigError lists
    every error with its field path."""
    if isinstance(config, str):
        import yaml
        config = yaml.safe_load(config)
    if not isinstance(config, dict):
        raise ConfigError("(root): a flowthrough config is a mapping")
    import jsonschema
    v = jsonschema.Draft202012Validator(schema())
    errs = sorted(v.iter_errors(config), key=lambda e: list(e.absolute_path))
    if errs:
        raise ConfigError("\n".join(f"{'.'.join(map(str, e.absolute_path)) or '(root)'}: {e.message}" for e in errs))
    return config


# Pipeline-wide settings in the config's `configuration` map (string keys and values, as a Lakeflow pipeline's
# configuration): the Debezium route's keys, each required one marked True. Secrets are named by scope, never given.
DEBEZIUM_PREFIX = "flowthrough.debezium."
DEBEZIUM_KEYS = {
    "cluster": True,                  # classic cluster (name or id): the source database on its driver, Debezium Server
    "slot": True,                     # the lfc-source-classic slot on that cluster (postgres, mysql, sqlserver, ...)
    "snapshot": False,                # debezium (default): Debezium's initial snapshot; jdbc: spark.read.jdbc
    "source_catalog": False,          # source catalog file in a Volume; default: the catalog read on the cluster
    "zerobus.client_id": True,        # application id of the service principal Zerobus signs in as
    "zerobus.secret_scope": True,     # scope holding that principal's secret (key zb-client-secret); the source login
}                                     # password is put there too
CLASSIC_SLOTS = ("postgres", "mysql", "sqlserver", "cockroachdb", "oracle", "db2")
DEBEZIUM_SNAPSHOTS = ("debezium", "jdbc")


def setting(config: dict, key: str, default=None):
    """One pipeline-wide setting: the config's `configuration` map value for key (`flowthrough.<...>`), or default."""
    return (config.get("configuration") or {}).get(key, default)


def transport(config: dict) -> str:
    """The config's transport: configuration flowthrough.transport, else transport.route; ConfigError for another."""
    r = setting(config, "flowthrough.transport") or config["transport"]["route"]
    routes = schema()["properties"]["transport"]["properties"]["route"]["enum"]
    if r not in routes:
        raise ConfigError(f"configuration.flowthrough.transport: one of {', '.join(routes)}")
    return r


def debezium(config: dict) -> dict:
    """The Debezium route's settings from the configuration map, {cluster, slot, snapshot, source_catalog,
    zerobus.client_id, zerobus.secret_scope}; ConfigError names every missing or wrong key."""
    conf = config.get("configuration") or {}
    got = {k[len(DEBEZIUM_PREFIX):]: v for k, v in conf.items() if k.startswith(DEBEZIUM_PREFIX)}
    errs = [f"configuration.{DEBEZIUM_PREFIX}{k}: unknown key" for k in sorted(set(got) - set(DEBEZIUM_KEYS))]
    errs += [f"configuration.{DEBEZIUM_PREFIX}{k}: required for transport debezium_zerobus"
             for k, req in DEBEZIUM_KEYS.items() if req and not got.get(k)]
    got.setdefault("snapshot", "debezium")
    got.setdefault("source_catalog", None)
    if got.get("slot") and got["slot"] not in CLASSIC_SLOTS:
        errs.append(f"configuration.{DEBEZIUM_PREFIX}slot: one of {', '.join(CLASSIC_SLOTS)}")
    if got["snapshot"] not in DEBEZIUM_SNAPSHOTS:
        errs.append(f"configuration.{DEBEZIUM_PREFIX}snapshot: one of {', '.join(DEBEZIUM_SNAPSHOTS)}")
    if got["source_catalog"] and not got["source_catalog"].startswith("/Volumes/"):
        errs.append(f"configuration.{DEBEZIUM_PREFIX}source_catalog: a /Volumes/ path")
    if errs:
        raise ConfigError("\n".join(errs))
    return {k: got[k] for k in DEBEZIUM_KEYS}


def base_name(connection: str) -> str:
    """`<base>` of the default names: the connection's name, lowercase, every other character than a letter or a
    digit turned into `_` (the connection already carries its owner, `<firstname><lastname>-...`)."""
    return re.sub(r"[^a-z0-9]", "_", connection.lower())


def _named(base: str, epoch: int, role: str, i: int, n: int) -> str:
    return f"{base}_{role}_{epoch}" if n == 1 else f"{base}_{role}{i + 1}_{epoch}"


def split_gateways(tenants: list, tables_per_tenant: int, per_gateway: int) -> list:
    """Tenants in order, as many whole tenants a gateway as per_gateway holds (one at least: a tenant's tables stay on
    one gateway, so its changes are captured once) -> [[tenant, ...], ...]."""
    if not tenants:
        return []
    per = max(1, per_gateway // max(1, tables_per_tenant))
    return [tenants[k:k + per] for k in range(0, len(tenants), per)]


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
    has_pk, ct_enabled, cdc_enabled, can_read_changes; None for a source type plan can't read."""
    inlist = ",".join(_lit(s) for s in schemas)
    if source_type == "sqlserver":
        return ("SELECT s.name AS schema_name, t.name AS table_name, "
                "CASE WHEN EXISTS (SELECT 1 FROM sys.indexes i WHERE i.object_id = t.object_id AND i.is_primary_key = 1) "
                "THEN 1 ELSE 0 END AS has_pk, CASE WHEN ct.object_id IS NOT NULL THEN 1 ELSE 0 END AS ct_enabled, "
                "CAST(t.is_tracked_by_cdc AS int) AS cdc_enabled, ISNULL(HAS_PERMS_BY_NAME(QUOTENAME(s.name) + '.' + "
                "QUOTENAME(t.name), 'OBJECT', 'VIEW CHANGE TRACKING'), 0) AS can_read_changes "
                "FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id "
                "LEFT JOIN sys.change_tracking_tables ct ON ct.object_id = t.object_id "
                f"WHERE t.is_ms_shipped = 0 AND s.name IN ({inlist})")
    if source_type == "postgresql":
        return ("SELECT n.nspname AS schema_name, c.relname AS table_name, "
                "CASE WHEN EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conrelid = c.oid AND k.contype = 'p') "
                "THEN 1 ELSE 0 END AS has_pk, 0 AS ct_enabled, CASE WHEN c.relreplident IN ('f','i') OR "
                "(c.relreplident = 'd' AND EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conrelid = c.oid AND "
                "k.contype = 'p')) THEN 1 ELSE 0 END AS cdc_enabled, CASE WHEN has_table_privilege(c.oid, 'SELECT') "
                "THEN 1 ELSE 0 END AS can_read_changes FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                f"WHERE c.relkind IN ('r','p') AND n.nspname IN ({inlist})")
    return None


def _check(p: Plan, session) -> None:
    """Read-only checks: the connection and its type (and ApplicationIntent for secondary snapshots), every tenant's
    tables (one remote_query), and the silver catalog. Fills p.checks, and p.tables when the config says "*"."""
    c, st = p.config, p.statements
    src = c["source"]
    if _classic_check(p, session):
        _catalog_check(p, session)
        return
    try:
        info = {r[0]: r[1] for r in _sql(session, f"DESCRIBE CONNECTION {_ident(src['connection'])}", st, None).collect()}
        p.checks.append(("PASS", f"connection {src['connection']} exists"))
        want = CONNECTION_TYPE[src["type"]]
        got = (info.get("Type") or "").upper()
        p.checks.append(("PASS" if got == want else "FAIL", f"connection type {got or '?'} (want {want})"))
        if src["read_from"] == "secondary":
            ok = "applicationintent -> readonly" in (info.get("Options") or "").lower()
            p.checks.append(("PASS" if ok else "FAIL",
                             "connection option applicationIntent=ReadOnly (secondary snapshots)"))
    except Exception as e:  # noqa: BLE001 - a check reports, it doesn't stop the plan
        p.checks.append(("FAIL", f"connection {src['connection']}: {str(e).splitlines()[0][:160]}"))
        return
    q = tables_query(src["type"], p.tenants)
    if q is None:
        p.checks.append(("NOTE", f"tables not checked: plan reads {src['type']} catalogs only through a later version"))
    else:
        try:
            rows = _sql(session, "SELECT * FROM remote_query(:conn, database => :db, query => :q)", st,
                        {"conn": src["connection"], "db": c["tenants"]["database"], "q": q}).collect()
        except Exception as e:  # noqa: BLE001
            p.checks.append(("FAIL", f"source catalog read: {str(e).splitlines()[0][:160]}"))
            rows = None
        if rows is not None:
            _table_checks(p, [tuple(r) for r in rows])
    _catalog_check(p, session)


def _classic(config: dict) -> dict | None:
    """The Debezium settings when the source is on a classic cluster's driver (every flowthrough.debezium.* key
    given), else None."""
    if transport(config) != "debezium_zerobus":
        return None
    try:
        return debezium(config)
    except ConfigError:
        return None


def _classic_check(p: Plan, session) -> bool:
    """debezium_zerobus with its source on a classic cluster's driver: no UC connection reaches it (Debezium reads it as
    localhost there), so the tables are checked against the source catalog file, read with read_files. True when
    this check stood in for the connection's."""
    c, st = p.config, p.statements
    d = _classic(c)
    if d is None:
        return False
    p.checks.append(("NOTE", f"source on classic cluster {d['cluster']} (slot {d['slot']}): no UC connection; "
                             "Debezium reads it as localhost there"))
    if not d["source_catalog"]:
        p.checks.append(("NOTE", "tables not checked: no flowthrough.debezium.source_catalog"))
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
        p.checks.append(("FAIL", f"the source catalog file is schema {doc.get('schema')}; the tenants are "
                                 f"{', '.join(p.tenants)} (one file, one tenant)"))
    missing = [t for t in p.tables if t not in have]
    p.checks.append(("PASS" if not missing else "FAIL", f"{len(p.tables) - len(missing)} of {len(p.tables)} tables in "
                     "the source catalog file" + (f"; missing {', '.join(missing[:5])}" if missing else "")))
    no_pk = [t for t in p.tables if t in have and t not in keyed]
    if no_pk:
        p.checks.append(("NOTE", f"{len(no_pk)} tables without a primary key ({', '.join(no_pk[:5])})"))
    return True


def _catalog_check(p: Plan, session) -> None:
    c, st = p.config, p.statements
    cat = c["silver"]["catalog"]
    try:
        names = {r[0] for r in _sql(session, f"SHOW SCHEMAS IN {_ident(cat)}", st, None).collect()}
    except Exception as e:  # noqa: BLE001
        p.checks.append(("FAIL", f"catalog {cat}: {str(e).splitlines()[0][:160]}"))
        return
    sv = c["silver"]["schema"]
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


def _table_checks(p: Plan, rows: list) -> None:
    capture = p.config["source"]["capture"]
    by = {}
    for schema_name, table, has_pk, ct, cdc, can in (r[:6] for r in rows):
        by[(schema_name, table)] = (int(has_pk), int(ct), int(cdc), int(can))
    if not p.tables:   # "*": every tenant's tables, as the first tenant has them
        p.tables = sorted(t for s, t in by if s == p.tenants[0])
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


def plan(config, session=None, check: bool = False, coefficients=None, epoch: int | None = None) -> Plan:
    """A flowthrough config's setup plan (a dry run, nothing created). check=True with a session also reads the
    source and the workspace, read-only. coefficients: a dict, a JSON file or a UC table of estimate coefficients."""
    c = load(config)
    if check and session is None:
        raise ValueError("check=True needs a session (a Spark session or an lfc_change_source Warehouse)")
    src, ten, sv, tiers = c["source"], c["tenants"], c["silver"], c["tiers"]
    tr = dict(c["transport"], route=transport(c))
    e = int(time.time()) if epoch is None else epoch
    b = base_name(src["connection"])
    tables = [] if ten["tables"] == "*" else list(dict.fromkeys(ten["tables"]))
    p = Plan(config=c, base=b, epoch=e, tenants=list(dict.fromkeys(ten["schemas"])), tables=tables)
    coef = coefficients_of(coefficients, session, p.statements)
    if check:
        _check(p, session)

    per_gw, per_why = tr.get("tables_per_gateway"), "the config"
    if per_gw is None and coef.get("tables_per_gateway"):
        per_gw, per_why = int(coef["tables_per_gateway"]), "the estimate coefficients"
    if per_gw is None:
        per_gw, per_why = DOCUMENTED_TABLES_PER_GATEWAY, "the documented guidance"
    catalog = _ident(sv["catalog"])
    control = f"{catalog}.{_ident(f'{b}_{e}')}"
    p.change_log = f"{control}.cdc_log"
    p.schemas = [control, f"{catalog}.{_ident(sv['schema'])}"]
    hot_names = [t for t in dict.fromkeys(tiers.get("hot", {}).get("tables", []))]

    if tr["route"] == "gateway":
        p.schemas.insert(1, f"{catalog}.{_ident(f'{b}_{e}_staging')}")
        groups = split_gateways(p.tenants, len(p.tables), per_gw) if p.tables else []
        p.gateways = [Gateway(_named(b, e, "gw", i, len(groups)), g, len(g) * len(p.tables)) for i, g in enumerate(groups)]
        if not p.tables:
            p.warnings.append('tables "*": gateways are split once --check has read the tables')
        p.jobs.append({"name": f"{b}_land_{e}", "does": f"land each gateway's change files into {p.change_log}",
                       "schedule": f"every {sv['round_minutes']} min, before silver"})
        biggest = max((g.tables for g in p.gateways), default=0)
        if biggest > PIPELINE_TABLES_HARD:
            p.warnings.append(f"a gateway holds {biggest:,} tables (tables_per_gateway {per_gw:,}, from {per_why}): "
                              "above the 1,000 tables a pipeline documented for ingestion pipelines, so it holds "
                              "only where the gateway runs without one")
        if len(p.tables) > per_gw:
            p.warnings.append(f"a tenant's {len(p.tables)} tables are more than tables_per_gateway {per_gw}: each "
                              "gateway takes one tenant")
    elif tr["route"] == "debezium_zerobus":
        try:
            d = debezium(c)
            where = f"on cluster {d['cluster']} (slot {d['slot']}, snapshot {d['snapshot']})"
        except ConfigError as err:
            d, where = None, "(yours to run: no flowthrough.debezium.* settings)"
            if any(k.startswith(DEBEZIUM_PREFIX) for k in c.get("configuration") or {}):
                where = "(settings incomplete)"
                p.warnings += [f"{m}: apply refuses until it is set" for m in str(err).splitlines()]
        p.jobs.append({"name": f"{b}_dbz_{e}", "does": f"Debezium Server {where} pushing every tenant through "
                                                       f"Zerobus into {p.change_log}", "schedule": "continuous"})
        if d:
            vol = f"/Volumes/{sv['catalog']}/{b}_{e}/debezium"
            p.jobs[-1]["files"] = [f"{vol}/_sources.yaml", f"{vol}/_schema/schema.yaml"]
    else:
        p.jobs.append({"name": f"{b}_land_{e}", "does": f"land the changefeed files into {p.change_log}",
                       "schedule": f"every {sv['round_minutes']} min"})
    bulk = tiers["bulk"]["method"]
    p.jobs.append({"name": f"{b}_silver_{e}", "does": f"FlowThrough rounds into {p.schemas[-1]} ({bulk}"
                                                      f"{', history' if sv['history'] else ''})",
                   "schedule": f"every {sv['round_minutes']} min"})
    if hot_names:
        n = tiers["hot"]["flows_per_pipeline"]
        chunks = [hot_names[k:k + n] for k in range(0, len(hot_names), n)]
        p.hot = [Pipeline(_named(b, e, "hot", i, len(chunks)), ch) for i, ch in enumerate(chunks)]

    _grants(p)
    _prerequisites(p)
    _warnings(p, per_gw, coef)
    if coef:
        hot = tiers.get("hot", {})
        p.estimate = estimate(len(p.tenants), len(p.tables), sv["round_minutes"], len(hot_names),
                              hot.get("flows_per_pipeline", HOT_FLOWS_LOW_LATENCY), coef, tr.get("tables_per_gateway"))
        ceiling = (c.get("cost") or {}).get("max_dbu_per_hour")
        dbu = p.estimate["DBU an hour"][0]
        if ceiling and dbu is not None and dbu > ceiling:
            p.warnings.append(f"estimated {dbu:,.1f} DBU an hour is above cost.max_dbu_per_hour {ceiling:,}: the "
                              "setup is over its own ceiling")
        elif ceiling and dbu is None:
            p.warnings.append("cost.max_dbu_per_hour is set but DBU an hour isn't estimated (a coefficient is missing)")
    return p


def _grants(p: Plan) -> None:
    src, c = p.config["source"], p.config
    classic = _classic(c)
    who = "<Debezium's source login>" if classic else "<the connection's user>"
    if src["type"] == "sqlserver":
        verbs = "SELECT, VIEW CHANGE TRACKING" if src["capture"] in ("ct", "auto") else "SELECT"
        for s in p.tenants[:3]:
            p.grants.append(("source", f"GRANT {verbs} ON SCHEMA::[{s}] TO [{who}]"))
        if len(p.tenants) > 3:
            p.grants.append(("source", f"... the same on each of the {len(p.tenants)} tenant schemas"))
    elif src["type"] in ("postgresql", "cockroachdb"):
        p.grants.append(("source", (f"GRANT USAGE ON SCHEMA <tenant> TO {who}; GRANT SELECT ON ALL TABLES IN SCHEMA "
                                    f"<tenant> TO {who} (each of the {len(p.tenants)} tenant schemas)")))
    else:
        p.grants.append(("source", f"SELECT on every tenant's tables for {who}"))
    if not classic:   # a classic-cluster source: Debezium reads it as localhost, no connection
        p.grants.append(("Unity Catalog", f"USE CONNECTION on {src['connection']}"))
    p.grants.append(("Unity Catalog", f"USE CATALOG and CREATE SCHEMA on {c['silver']['catalog']}"))
    p.grants.append(("workspace", "CAN_VIEW for users on every gateway, pipeline and job it creates"))


def _prerequisites(p: Plan) -> None:
    src = p.config["source"]
    if src["type"] == "sqlserver" and src["capture"] in ("ct", "auto"):
        p.prerequisites.append("change tracking on the database and on every keyed table")
    if src["type"] == "sqlserver" and src["capture"] in ("cdc", "auto"):
        p.prerequisites.append("CDC on the database and its tables (capture auto: the tables without a primary key)")
    if src["type"] == "postgresql":
        p.prerequisites.append("wal_level = logical; a publication and a replication slot for "
                               + ("Debezium" if transport(p.config) == "debezium_zerobus" else "the gateway"))
    if src["read_from"] == "secondary":
        p.prerequisites.append("snapshots from the secondary: applicationIntent=ReadOnly on the connection, an AG "
                               "listener with read-only routing (change capture still reads the primary)")
    if transport(p.config) == "debezium_zerobus":
        p.prerequisites.append("Debezium's own source setup for the engine (its connector's prerequisites)")
        scope = setting(p.config, DEBEZIUM_PREFIX + "zerobus.secret_scope")
        if scope:
            p.prerequisites.append(f"secret scope {scope} holds the Zerobus service principal's secret under "
                                   "zb-client-secret, and the principal can write the change log")


def _warnings(p: Plan, per_gw: int, coef: dict) -> None:
    src, tr = p.config["source"], dict(p.config["transport"], route=transport(p.config))
    if src["capture"] == "ct" and src["type"] != "sqlserver":
        p.warnings.append(f"capture ct is SQL Server's change tracking; {src['type']} has none: use cdc")
    if src["type"] == "sqlserver" and src["capture"] == "cdc" and p.table_count > per_gw:
        p.warnings.append("SQL Server CDC with many busy tables: the capture job builds a plan for every changed "
                          "table, and many can fill the plan cache and hold the log; change tracking avoids it")
    if src["read_from"] == "secondary" and src["snapshot"] == "gateway":
        p.warnings.append("snapshot gateway (the older reader) ignores applicationIntent and reads the primary: use "
                          "qbc or flowthrough for secondary snapshots")
    conf = p.config.get("configuration") or {}
    if tr["route"] != "debezium_zerobus" and any(k.startswith(DEBEZIUM_PREFIX) for k in conf):
        p.warnings.append(f"configuration {DEBEZIUM_PREFIX}* is set but transport is {tr['route']}: it is unused")
    if conf.get("flowthrough.transport") and conf["flowthrough.transport"] != p.config["transport"]["route"]:
        p.warnings.append(f"configuration flowthrough.transport {conf['flowthrough.transport']} differs from "
                          f"transport.route {p.config['transport']['route']}: the configuration wins")
    if tr["route"] == "crdb_changefeed" and src["type"] != "cockroachdb":
        p.warnings.append("transport crdb_changefeed needs a cockroachdb source")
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
