"""flowthrough_config: the FlowThrough config (YAML v1, flowthrough.schema.json) read and checked; the one module that
knows where each setting sits. Everything else (flowthrough_plan, flowthrough_run, a deploy step)
reads the flat Settings that settings() returns.

v1 is a Lakeflow pipeline create request (Pipelines API, the ingestion_definition of ingestion.proto) with
connector_type FLOWTHROUGH:

    name, catalog, schema, continuous, configuration: {flowthrough.*: "string"}
    ingestion_definition:
      connection_name, connector_type: FLOWTHROUGH (required: it marks a FlowThrough config),
      source_type: SQLSERVER | POSTGRESQL | MYSQL | ORACLE | DB2 (optional: else the connection's type, read by
      plan(check=True); a config whose source_type and connection disagree fails the check)
      table_configuration: {scd_type, flowthrough.method, ...}          # defaults for every object
      objects:
        - schema: {source_catalog, source_schema, destination_catalog, destination_schema, include_tables, ...}
        - table: {source_catalog, source_schema, source_table, ..., table_configuration: {trigger_interval: 5s,
                                                                         flowthrough.method: auto_cdc}}

Gateways of their own (optional): flowthrough_gateways: [{name, connection_name, snapshot_read_from,
tables_per_gateway}], and a schema object's table_configuration flowthrough.gateway: <name> puts that tenant on it.
Tenants without one are split over gateways on ingestion_definition.connection_name, as before. flowthrough_test
(optional) describes a test run of the config (flowthrough_test.py in lfc-flowthrough); production ignores it.

A schema object is a tenant; every tenant goes to one destination schema (n:1, the silver schema). A table object
with flowthrough.method auto_cdc (or a trigger_interval) puts that table in the hot tier; one a tenant, and plan()
folds them into one flow a table name.

configuration flowthrough.mode (auto_cdc | merge | hybrid, optional) picks every table's method: auto_cdc, every table
on AUTO CDC; merge, every table on the bulk method (MERGE rounds); hybrid, a table every tenant has on AUTO CDC and the
rest on the bulk method. A table object's own flowthrough.method (or a trigger_interval) overrides the mode for that
table name; without a mode, today's behavior: the bulk method, AUTO CDC only for hot table objects
(flowthrough_plan.table_methods).
"""
from __future__ import annotations

import collections
import functools
import json
import os
import re
from dataclasses import dataclass, field

SCHEMA_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "flowthrough.schema.json")
CONNECTOR_TYPE = "FLOWTHROUGH"
HOT_METHOD = "auto_cdc"
MODES = ("auto_cdc", "merge", "hybrid")   # configuration flowthrough.mode
USED_TABLE_CONFIGURATION = ("scd_type", "flowthrough.method", "flowthrough.gateway")   # at ingestion and schema level; the rest kept, warned
# A UC connection's type -> its IngestionSourceType (a JDBC connection says nothing: set source_type)
SOURCE_TYPE_OF_CONNECTION = {"SQLSERVER": "SQLSERVER", "POSTGRESQL": "POSTGRESQL", "MYSQL": "MYSQL", "ORACLE": "ORACLE"}
CONNECTOR_TYPE_HINT = ("add ingestion_definition.connector_type: FLOWTHROUGH (it marks a FlowThrough config; the "
                       "managed connector types are CDC and QUERY_BASED)")


# configuration flowthrough.debezium.*: the Debezium route's keys. Debezium Server runs where you say (serverless by
# default, server_cluster: a running cluster) and reads the source from one of two places:
#   a UC connection (ingestion_definition.connection_name, the default: host, port and user come from it), or
#   host (+ port, user) over the network, the way the gateway reaches it;
#   cluster + slot: the source on a classic cluster's driver with Debezium Server there too (test and debug only:
#   lfc-source-classic's SKILL.md). Secrets are named by scope and key, never given: the source login's password is
#   password_key (in zerobus.secret_scope, put there by you); a classic cluster's run puts its own there.
DEBEZIUM_PREFIX = "flowthrough.debezium."
STAGED = ("gateway", "integrated_cdc")   # the routes whose changes a gateway stages, and a land job copies into the log
# A flowthrough_gateways entry with its own configuration is a landing of its own: its keys (the only ones it may carry)
# and the routes a landing of its own may take (a crdb changefeed's landing is the config's own for now).
LANDING_KEYS = ("flowthrough.transport", "flowthrough.capture", "flowthrough.snapshot.reader")
LANDING_ROUTES = ("gateway", "integrated_cdc", "debezium_zerobus", "lfc_bronze")
DEBEZIUM_KEYS = {
    "cluster": False,         # test and debug only: classic cluster (name or id) with the source on its driver (needs slot)
    "slot": False,            # with cluster: the lfc-source-classic slot on that cluster (postgres, mysql, sqlserver, ...)
    "server_cluster": False,  # where Debezium Server runs: a running cluster (name or id); default serverless
    "host": False,            # outside source over the network: its address (port and user too); default: the connection's
    "port": False,
    "user": False,
    "password_key": False,    # the source login's password: a key in zerobus.secret_scope (required without cluster)
    "snapshot": False,        # debezium (default): Debezium's initial snapshot; jdbc: spark.read.jdbc (needs cluster)
    "source_catalog": False,  # source catalog file in a Volume; default: the catalog read through the connection / cluster
    "zerobus.client_id": True,        # application id of the service principal Zerobus signs in as
    "zerobus.secret_scope": True,     # scope holding that principal's secret (key zb-client-secret)
}
CLASSIC_SLOTS = ("postgres", "mysql", "sqlserver", "cockroachdb", "oracle", "db2")
DEBEZIUM_SNAPSHOTS = ("debezium", "jdbc")
# configuration flowthrough.bronze.* (a landing of its own on transport lfc_bronze): the tenants' bronze tables are Lakeflow
# Connect's (its standard ingestion pipelines write them, one schema a tenant); FlowThrough reads their change data feed.
# catalog: the bronze catalog (required); schema: a pattern with {tenant} (default {tenant}_bronze); pipelines: existing
# (adopt the tenants' ingestion pipelines) or make (the gateway and ingestion pipeline are made by apply); continuous: the ingestion pipelines run continuously (default true).
BRONZE_ROUTE = "lfc_bronze"
BRONZE_PREFIX = "flowthrough.bronze."
# the routes whose round is on the version bound: the shared change log's commit version is the round's position, and
# the log carries the change data feed it reads (cdc_log.round_position, create_props). STAGED is the routes a land job
# copies into the log; a bronze landing is on the bound without a copy of its own (its land adds the rows).
BOUND_ROUTES = ("gateway", "integrated_cdc", BRONZE_ROUTE)
BRONZE_KEYS = ("catalog", "schema", "pipelines", "continuous")
BRONZE_PIPELINES = ("existing", "make")


# The default cap on AUTO CDC flows in one continuous pipeline: below 25, the "live + streaming tables in a continuous
# pipeline" scalability guideline (Databricks, Best Practices - Building ISV Integrations v2.6.1, p. 32).
ISV_GUIDELINE = "Best Practices - Building ISV Integrations v2.6.1, p. 32"
MAX_FLOWS_PER_PIPELINE = 24


class ConfigError(ValueError):
    """A flowthrough config that doesn't validate: args[0] every error, one a line, each with its field path."""


@dataclass
class HotTable:
    name: str                        # the source (and silver) table name
    tenants: list                    # the tenants with a table object for it
    trigger_interval: str | None = None
    target_freshness: str | None = None
    conflicts: list = field(default_factory=list)   # other intervals the tenants' objects asked for (first kept)


@dataclass
class GatewaySpec:
    """A flowthrough_gateways entry: a gateway of its own on its connection; the tenants naming it are its."""
    name: str
    connection: str
    read_from: str                   # primary | secondary: where its snapshots read
    tables_per_gateway: int | None = None
    tenants: list = field(default_factory=list)


@dataclass
class Landing:
    """A landing: one route's adapter with one change log and the tenants that land through it (docs/flowthrough-parts.md,
    Tenants on different routes). The config's own is first: named for its route, spec None; each flowthrough_gateways
    entry with its own configuration follows, named for the entry, spec its name. A tenant on an entry without its own
    configuration is a gateway of the config's own landing, as before."""
    name: str
    route: str                       # gateway | integrated_cdc | debezium_zerobus (crdb_changefeed: the config's own)
    connection: str
    capture: str | None              # ct | cdc | auto; None until the source type is known
    debezium: dict                   # flowthrough.debezium.* of this landing, without the prefix
    snapshot_reader: str             # qbc | flowthrough | gateway
    tenants: list                    # source_schema of each tenant that lands through it, in config order
    database: str = ""               # the source catalog its tenants read (landings may differ; one a landing)
    read_from: str = "primary"       # primary | secondary: where its snapshots read
    spec: str | None = None          # the flowthrough_gateways entry's name; None for the config's own landing
    tables_per_gateway: int | None = None
    bronze: dict = field(default_factory=dict)   # flowthrough.bronze.* of an lfc_bronze landing, defaults filled (bronze())


@dataclass
class Settings:
    """A flowthrough config read flat, defaults filled in."""
    name: str
    connection: str
    source_type: str | None          # IngestionSourceType: SQLSERVER, POSTGRESQL, ...; None: from the connection
    type: str | None                 # the source engine, lowercase: sqlserver, postgresql, cockroachdb, mysql, ...
    database: str                    # the tenants' one source_catalog
    tenants: list                    # source_schema of each schema object, in order
    tables: list                     # the tenants' include_tables exact names; [] = every table ("*")
    table_regexes: list              # include_tables regex selectors (plan reads the tables with check)
    include_names: list              # include_tables exact names, also when regexes are there
    exclude_names: list              # exclude_tables exact names
    exclude_regexes: list            # exclude_tables regex selectors
    catalog: str                     # the silver (destination) schema's catalog
    schema: str                      # the silver schema
    history: bool                    # scd_type SCD_TYPE_2
    capture: str | None              # ct | cdc | auto; None until the source type is known (its default)
    read_from: str                   # primary | secondary
    snapshot: str                    # qbc | flowthrough | gateway
    route: str                       # gateway | integrated_cdc | debezium_zerobus | crdb_changefeed
    tables_per_gateway: int | None
    round_minutes: int
    bulk_method: str                 # merge_round | merge_changed | view
    tenant_column: str
    hot: list = field(default_factory=list)          # [HotTable]
    mode: str | None = None                          # flowthrough.mode: auto_cdc | merge | hybrid; None: no mode
    method_overrides: dict = field(default_factory=dict)   # table name -> a table object's bulk flowthrough.method
    method_conflicts: list = field(default_factory=list)   # "table: method" other table objects asked for (first kept)
    flows_per_pipeline: int = 10                    # asked for (configuration), before the cap
    max_flows_per_pipeline: int = 24                # the cap; plan splits at min(the two)
    max_dbu_per_hour: float | None = None
    debezium: dict = field(default_factory=dict)     # flowthrough.debezium.* as given, without the prefix (debezium()
                                                     # checks them)
    configuration: dict = field(default_factory=dict)   # the configuration map as given (setting())
    table_overrides: dict = field(default_factory=dict)   # "tenant.table" -> table_configuration not used yet
    unused: list = field(default_factory=list)       # ingestion/schema-level table_configuration keys not used yet
    capture_given: bool = False
    continuous: bool = False
    pipeline: dict = field(default_factory=dict)     # the other top-level pipeline fields, passed through
    gateways: list = field(default_factory=list)     # [GatewaySpec]: flowthrough_gateways without their own configuration
    test: dict | None = None                         # flowthrough_test as given (validated); production ignores it
    landings: list = field(default_factory=list)    # [Landing]: the config's own first, then each entry with a configuration
    databases: dict = field(default_factory=dict)    # tenant -> its source catalog (Settings.database: the first tenant's)

    def with_source_type(self, source_type: str) -> None:
        """The source type known (given, or the connection's): type and the capture default filled in."""
        self.source_type = self.source_type or source_type
        self.type = self.type or self.source_type.lower()
        if self.capture is None and self.route != BRONZE_ROUTE:
            self.capture = "ct" if self.source_type == "SQLSERVER" else "cdc"
        for landing in self.landings:   # an lfc_bronze landing reads bronze's feed, not the source's capture
            if landing.route != BRONZE_ROUTE:
                landing.capture = landing.capture or _capture({}, self.source_type)

    @property
    def hot_tables(self) -> list:
        return [h.name for h in self.hot]

    @property
    def target_freshness(self) -> str | None:
        return next((h.target_freshness for h in self.hot if h.target_freshness), None)


@functools.lru_cache(maxsize=1)
def _schema_text() -> str:
    with open(SCHEMA_FILE) as fh:
        return fh.read()


def schema() -> dict:
    return json.loads(_schema_text())


@functools.lru_cache(maxsize=1)
def _known_configuration() -> frozenset:
    return frozenset(schema()["properties"]["configuration"]["properties"])


def load(config) -> dict:
    """A flowthrough config from YAML text or a dict, validated against flowthrough.schema.json and the rules a JSON
    Schema can't hold (rules()): ConfigError lists every error with its field path."""
    if isinstance(config, str):
        import yaml
        config = yaml.safe_load(config)
    if not isinstance(config, dict):
        raise ConfigError("(root): a flowthrough config is a mapping")
    import jsonschema
    v = jsonschema.Draft202012Validator(schema())
    errs = sorted(v.iter_errors(config), key=lambda e: list(e.absolute_path))
    idef = config.get("ingestion_definition")
    marked = isinstance(idef, dict) and idef.get("connector_type") == CONNECTOR_TYPE
    lines = [] if marked or not isinstance(idef, dict) else [f"ingestion_definition.connector_type: {CONNECTOR_TYPE_HINT}"]
    for e in errs:
        path = ".".join(map(str, e.absolute_path)) or "(root)"
        if not marked and (path == "ingestion_definition.connector_type" or "'connector_type'" in e.message):
            continue   # said once, with the fix
        lines.append(f"{path}: {e.message}")
    if lines:
        raise ConfigError("\n".join(lines))
    more = rules(config)
    if more:
        raise ConfigError("\n".join(more))
    return config


def _schemas(c: dict) -> list:
    return [(i, o["schema"]) for i, o in enumerate(c["ingestion_definition"]["objects"]) if "schema" in o]


def _tables(c: dict) -> list:
    return [(i, o["table"]) for i, o in enumerate(c["ingestion_definition"]["objects"]) if "table" in o]


def _tc(c: dict, spec: dict | None, key: str, default=None):
    """A table_configuration key: the object's, else the ingestion definition's, else default."""
    own = (spec or {}).get("table_configuration") or {}
    if key in own:
        return own[key]
    return (c["ingestion_definition"].get("table_configuration") or {}).get(key, default)


def _dest(c: dict, spec: dict) -> tuple:
    return spec.get("destination_catalog") or c["catalog"], spec.get("destination_schema") or c["schema"]


def _configured(c: dict) -> dict:
    """The flowthrough_gateways entries with their own configuration (landings of their own): name -> entry."""
    return {g["name"]: g for g in c.get("flowthrough_gateways") or [] if "configuration" in g}


def _landing_of(c: dict, spec: dict) -> str | None:
    """The landing a schema object's tenant lands through: its flowthrough_gateways entry with its own configuration, else
    None (the config's own landing)."""
    g = (spec.get("table_configuration") or {}).get("flowthrough.gateway")
    return g if g in _configured(c) else None


def _capture(cmap: dict, stype: str | None) -> str | None:
    """A landing's capture: its flowthrough.capture, else the source type's default (None until the type is known)."""
    return cmap.get("flowthrough.capture") or (None if stype is None else "ct" if stype == "SQLSERVER" else "cdc")


def bronze(config) -> dict:
    """The lfc_bronze landing's settings from configuration flowthrough.bronze.* (defaults filled in): catalog (required),
    schema (a pattern with {tenant}), pipelines (existing or make), continuous (true or false). ConfigError names
    every missing or wrong key, as debezium() does."""
    got = {k[len(BRONZE_PREFIX):]: v for k, v in _configuration(config).items() if k.startswith(BRONZE_PREFIX)}
    errs = [f"configuration.{BRONZE_PREFIX}{k}: unknown key" for k in sorted(set(got) - set(BRONZE_KEYS))]
    if not got.get("catalog"):
        errs.append(f"configuration.{BRONZE_PREFIX}catalog: required for transport {BRONZE_ROUTE} (the bronze catalog)")
    pattern = got.get("schema", "{tenant}_bronze")
    if "{tenant}" not in pattern:
        errs.append(f"configuration.{BRONZE_PREFIX}schema: a pattern with {{tenant}} (one bronze schema a tenant)")
    pipelines = got.get("pipelines", "existing")
    if pipelines not in BRONZE_PIPELINES:
        errs.append(f"configuration.{BRONZE_PREFIX}pipelines: existing or make")
    continuous = got.get("continuous", "true")
    if continuous not in ("true", "false"):
        errs.append(f"configuration.{BRONZE_PREFIX}continuous: true or false")
    if errs:
        raise ConfigError("\n".join(errs))
    return {"catalog": got["catalog"], "schema": pattern, "pipelines": pipelines, "continuous": continuous == "true"}


def _debezium_of(cmap: dict) -> dict:
    """flowthrough.debezium.* of a configuration map, the prefix off (debezium() checks them)."""
    return {k[len(DEBEZIUM_PREFIX):]: v for k, v in cmap.items() if k.startswith(DEBEZIUM_PREFIX)}


def _is_hot(c: dict, t: dict) -> bool:
    own = t.get("table_configuration") or {}
    return own.get("flowthrough.method") == HOT_METHOD or (
        "trigger_interval" in own or "flowthrough.target_freshness" in own) and "flowthrough.method" not in own


def rules(c: dict) -> list:
    """The checks flowthrough.schema.json can't hold, each `path: message` (the ft-config app's configRules)."""
    out = []
    known = _known_configuration()
    conf = c.get("configuration") or {}
    own_bronze = conf.get("flowthrough.transport") == BRONZE_ROUTE
    for k in conf:
        if k.startswith(BRONZE_PREFIX):
            if not own_bronze:
                out.append(f"configuration.{k}: needs transport {BRONZE_ROUTE} (the config's own landing, or a flowthrough_gateways "
                           "entry with its configuration)")
        elif k.startswith("flowthrough.") and k not in known:
            out.append(f"configuration.{k}: unknown FlowThrough setting")
    if own_bronze:   # the config's own landing is a bronze landing: its settings checked, no capture
        try:
            bronze(c)
        except ConfigError as e:
            out += str(e).splitlines()
        if "flowthrough.capture" in conf:
            out.append(f"configuration.flowthrough.capture: {BRONZE_ROUTE} reads the bronze tables' change data feed, not the "
                       "source's capture: leave it out")
    idef = c["ingestion_definition"]
    schemas, tables = _schemas(c), _tables(c)
    if not schemas:
        out.append("ingestion_definition.objects: at least one schema object (a tenant)")
    dests = sorted({".".join(_dest(c, s)) for _, s in schemas})
    if len(dests) > 1:
        out.append(f"ingestion_definition.objects: every tenant goes to one destination schema (n:1); got {', '.join(dests)}")
    seen = collections.Counter(s["source_schema"] for _, s in schemas)
    dup = sorted(k for k, n in seen.items() if n > 1)
    if dup:
        out.append(f"ingestion_definition.objects: a tenant has one schema object; more than one for {', '.join(dup)}")
    by_landing = collections.defaultdict(set)   # one source catalog a landing: tenants of different landings may differ
    for _, s in schemas:
        by_landing[_landing_of(c, s)].add(s["source_catalog"])
    for key, dbs in by_landing.items():
        if len(dbs) > 1:
            where = f" a landing ({key or transport(c)})" if len(by_landing) > 1 else " a config"
            out.append(f"ingestion_definition.objects: one source_catalog{where}; got {', '.join(sorted(dbs))}")
    if len({json.dumps([s.get("include_tables"), s.get("exclude_tables")]) for _, s in schemas}) > 1:
        out.append("ingestion_definition.objects: every tenant takes the same tables (include_tables and exclude_tables)")
    if len({_tc(c, s, "scd_type", "SCD_TYPE_1") for _, s in schemas}) > 1:
        out.append("ingestion_definition.objects: every tenant has the same scd_type (they share silver tables)")
    for i, s in schemas:
        if _tc(c, s, "flowthrough.method") == HOT_METHOD:
            out.append(f"ingestion_definition.objects.{i}.schema.table_configuration.flowthrough.method: auto_cdc is "
                       "for table objects (the hot tier)")
    if len({_tc(c, s, "flowthrough.method", "merge_round") for _, s in schemas}) > 1:
        out.append("ingestion_definition.objects: every tenant has the same flowthrough.method")
    if (idef.get("table_configuration") or {}).get("flowthrough.method") == HOT_METHOD:
        out.append("ingestion_definition.table_configuration.flowthrough.method: auto_cdc is for table objects (the hot tier)")
    tenants = {(s["source_catalog"], s["source_schema"]) for _, s in schemas}
    for i, t in tables:
        if t.get("destination_table") not in (None, t["source_table"]):
            out.append(f"ingestion_definition.objects.{i}.table.destination_table: n:1 keeps the source table's name")
        if len(dests) == 1 and ".".join(_dest(c, t)) != dests[0]:
            out.append(f"ingestion_definition.objects.{i}.table: its destination is not the tenants' {dests[0]}")
        if (t["source_catalog"], t["source_schema"]) not in tenants:
            out.append(f"ingestion_definition.objects.{i}.table: {t['source_catalog']}.{t['source_schema']} is not a "
                       "tenant (no schema object)")
    out += gateway_rules(c) + landing_rules(c) + test_rules(c)
    if (c.get("configuration") or {}).get("flowthrough.source.engine") and idef.get("source_type", "POSTGRESQL") != "POSTGRESQL":
        out.append("configuration.flowthrough.source.engine: cockroachdb goes with source_type POSTGRESQL")
    return out


def gateway_rules(c: dict) -> list:
    """flowthrough_gateways and flowthrough.gateway, each `path: message`: a gateway name once, every named gateway
    known, the key on schema objects only, on a route a gateway stages (the ft-config app's gatewayRules)."""
    out = []
    gws = c.get("flowthrough_gateways") or []
    names = [g["name"] for g in gws]
    dup = sorted(n for n, k in collections.Counter(names).items() if k > 1)
    if dup:
        out.append(f"flowthrough_gateways: a gateway name once; more than one {', '.join(dup)}")
    idef = c["ingestion_definition"]
    if "flowthrough.gateway" in (idef.get("table_configuration") or {}):
        out.append("ingestion_definition.table_configuration.flowthrough.gateway: set it on schema objects (a tenant each)")
    named, configured = False, _configured(c)
    for i, o in enumerate(idef["objects"]):
        if "table" in o and "flowthrough.gateway" in (o["table"].get("table_configuration") or {}):
            out.append(f"ingestion_definition.objects.{i}.table.table_configuration.flowthrough.gateway: set it on the "
                       "tenant's schema object")
        g = (o.get("schema", {}).get("table_configuration") or {}).get("flowthrough.gateway")
        if g is not None:
            named = named or g not in configured
            if g not in names:
                out.append(f"ingestion_definition.objects.{i}.schema.table_configuration.flowthrough.gateway: {g} is "
                           "not in flowthrough_gateways")
    plain = [g for g in gws if g["name"] not in configured]
    route = (c.get("configuration") or {}).get("flowthrough.transport", "gateway")
    if (plain or named) and route not in STAGED:
        out.append(f"flowthrough_gateways: gateways of their own need transport gateway or integrated_cdc (got {route})")
    return out


def landing_rules(c: dict) -> list:
    """The checks on flowthrough_gateways entries with their own configuration (landings of their own), each `path:
    message`: only the landing keys (and flowthrough.debezium.*), a route a landing of its own takes, the debezium keys
    checked as debezium() checks them, a tenant for each landing and for the config's own, no two landings on one route
    and connection, and no hot tier (AUTO CDC tables, mode auto_cdc or hybrid) with more than one landing."""
    out = []
    configured = _configured(c)
    if not configured:
        return out
    conf, idef, schemas = c.get("configuration") or {}, c["ingestion_definition"], _schemas(c)
    own_route = transport(c)
    landings = [(own_route, idef["connection_name"], "the config's own landing")]
    allowed = ", ".join(LANDING_KEYS + (DEBEZIUM_PREFIX + "*", BRONZE_PREFIX + "*"))
    for i, g in enumerate(c.get("flowthrough_gateways") or []):
        if g["name"] not in configured:
            continue
        path, gc = f"flowthrough_gateways.{i}.configuration", g["configuration"]
        for k in gc:
            if k not in LANDING_KEYS and not k.startswith((DEBEZIUM_PREFIX, BRONZE_PREFIX)):
                out.append(f"{path}.{k}: not a per-landing key (allowed: {allowed})")
        if g["name"] in ("gateway", "integrated_cdc", "debezium_zerobus", "crdb_changefeed", BRONZE_ROUTE):
            out.append(f"flowthrough_gateways.{i}.name: {g['name']} is a route's name; the config's own landing has it")
        merged = {**conf, **gc}
        route = transport({"configuration": merged})
        if route not in LANDING_ROUTES:
            out.append(f"{path}.flowthrough.transport: a landing of its own is one of {', '.join(LANDING_ROUTES)} "
                       f"(got {route})")
            continue
        if route != "debezium_zerobus" and any(k.startswith(DEBEZIUM_PREFIX) for k in gc):
            out.append(f"{path}: flowthrough.debezium.* needs transport debezium_zerobus (got {route})")
        if route != BRONZE_ROUTE and any(k.startswith(BRONZE_PREFIX) for k in gc):
            out.append(f"{path}: flowthrough.bronze.* needs transport {BRONZE_ROUTE} (got {route})")
        if route == BRONZE_ROUTE:
            if "flowthrough.capture" in gc:
                out.append(f"{path}.flowthrough.capture: {BRONZE_ROUTE} reads the bronze tables' change data feed, not the "
                           "source's capture: leave it out")
            try:
                bronze({"configuration": merged})
            except ConfigError as e:
                out += [f"flowthrough_gateways.{i}: {m}" for m in str(e).splitlines()]
        if route == "debezium_zerobus":
            try:
                debezium({"configuration": merged})
            except ConfigError as e:
                out += [f"flowthrough_gateways.{i}: {m}" for m in str(e).splitlines()]
        if not any(_landing_of(c, s) == g["name"] for _, s in schemas):
            out.append(f"flowthrough_gateways.{i}: a landing with no tenants ({g['name']}: no schema object names it)")
        landings.append((route, g["connection_name"], f"landing {g['name']}"))
    if not any(_landing_of(c, s) is None for _, s in schemas):
        out.append(f"ingestion_definition.objects: the config's own landing ({own_route}) has no tenants: a tenant with "
                   "no flowthrough.gateway lands through it")
    seen = {}
    for route, conn, label in landings:
        if (route, conn) in seen:
            out.append(f"flowthrough_gateways: {seen[(route, conn)]} and {label} are both {route} on {conn}: that's one "
                       "landing (put its tenants on one entry)")
        seen.setdefault((route, conn), label)
    if len(landings) > 1:
        if conf.get("flowthrough.mode") in ("auto_cdc", "hybrid"):
            out.append(f"configuration.flowthrough.mode {conf['flowthrough.mode']}: hot (AUTO CDC) tables and hybrid rounds "
                       "with more than one landing are refused in this first cut")
        for i, t in _tables(c):
            if _is_hot(c, t):
                out.append(f"ingestion_definition.objects.{i}.table: a hot (AUTO CDC) table with more than one landing is "
                           "refused in this first cut")
    return out


def test_rules(c: dict) -> list:
    """flowthrough_test, each `path: message`: source and synth agree, the tenants given once (synth.tenants or the
    ladder), a ladder varies one thing on one warehouse with a steady round to fit (the ft-config app's testRules)."""
    out = []
    t = c.get("flowthrough_test")
    if t is None:
        return out
    synth = t.get("source", "synth") == "synth"
    syn, ladder = t.get("synth"), t.get("ladder")
    if synth and not syn:
        out.append("flowthrough_test.synth: required for source synth")
    if not synth and syn:
        out.append("flowthrough_test.synth: only for source synth")
    if syn and not ladder and syn.get("tenants") is None:
        out.append("flowthrough_test.synth.tenants: required without a ladder")
    if syn and ladder and syn.get("tenants") is not None:
        out.append("flowthrough_test.synth.tenants: the ladder gives the tenants; leave it out")
    for k in ("wait_s", "snapshot_wait_s"):   # the connection check's waits: whole seconds above 0
        v = t.get(k)
        if v is not None and (not isinstance(v, int) or isinstance(v, bool) or v <= 0):
            out.append(f"flowthrough_test.{k}: a positive whole number of seconds")
    if not ladder:
        return out
    if ladder["target"] < ladder["start"]:
        out.append(f"flowthrough_test.ladder.target: at least start ({ladder['start']})")
    if not synth:
        out.append("flowthrough_test.ladder: tenants vary only for source synth")
    w = t.get("warehouse")
    whs = len(w) if isinstance(w, list) else 1
    if whs > 1:
        out.append(f"flowthrough_test.ladder: one variable a sweep; a ladder over tenants runs on one warehouse (got {whs})")
    if t.get("rounds", 4) < 3:
        out.append("flowthrough_test.rounds: a ladder needs 3 or more (the first measured round warms, later ones are fit)")
    return out


def _int(v, default=None):
    return default if v is None else int(v)


def settings(config) -> Settings:
    """A config (YAML text or a dict) validated (load) and read flat. A hot table's tenants and the table overrides
    nothing uses yet are kept in Settings (HotTable.tenants, table_overrides) for plan to warn about."""
    c = load(config)
    conf = c.get("configuration") or {}
    idef = c["ingestion_definition"]
    schemas = [s for _, s in _schemas(c)]
    first = schemas[0]
    tenants = list(dict.fromkeys(s["source_schema"] for s in schemas))
    include = first.get("include_tables") or []
    exact = list(dict.fromkeys(t["exact_name"] for t in include if "exact_name" in t))
    regexes = [t["regex"] for t in include if "regex" in t]
    exclude = first.get("exclude_tables") or []
    excl_names = [t["exact_name"] for t in exclude if "exact_name" in t]
    excl_rx = [t["regex"] for t in exclude if "regex" in t]
    kept = [t for t in exact if t not in excl_names and not any(re.fullmatch(r, t) for r in excl_rx)]
    engine = conf.get("flowthrough.source.engine")
    stype = idef.get("source_type") or ("POSTGRESQL" if engine else None)
    hot, overrides, methods, method_conflicts = {}, {}, {}, []
    above = {sc["source_schema"]: {**(idef.get("table_configuration") or {}), **(sc.get("table_configuration") or {})}
             for _, sc in _schemas(c)}   # what a tenant's table objects inherit
    for _, t in _tables(c):
        up = above.get(t["source_schema"], idef.get("table_configuration") or {})
        own = {k: v for k, v in (t.get("table_configuration") or {}).items() if k not in up or up[k] != v}
        key = f"{t['source_schema']}.{t['source_table']}"
        if _is_hot(c, t):
            h = hot.setdefault(t["source_table"], HotTable(t["source_table"], []))
            h.tenants.append(t["source_schema"])
            for attr, k in (("trigger_interval", "trigger_interval"), ("target_freshness", "flowthrough.target_freshness")):
                v = own.pop(k, None)
                if v is None:
                    continue
                if getattr(h, attr) is None:
                    setattr(h, attr, v)
                elif v != getattr(h, attr) and f"{k} {v}" not in h.conflicts:
                    h.conflicts.append(f"{k} {v}")
            own.pop("flowthrough.method", None)
        elif (t.get("table_configuration") or {}).get("flowthrough.method"):   # a bulk method for this table name
            m = t["table_configuration"]["flowthrough.method"]
            own.pop("flowthrough.method", None)
            if methods.setdefault(t["source_table"], m) != m and f"{t['source_table']}: {m}" not in method_conflicts:
                method_conflicts.append(f"{t['source_table']}: {m}")
        if own:
            overrides[key] = own
    unused = [f"ingestion_definition.table_configuration.{k}" for k in idef.get("table_configuration") or {}
              if k not in USED_TABLE_CONFIGURATION]
    unused += [f"ingestion_definition.objects.{i}.schema.table_configuration.{k}" for i, sc in _schemas(c)
               for k in sc.get("table_configuration") or {} if k not in USED_TABLE_CONFIGURATION]
    catalog, sv = _dest(c, first)
    read_from = conf.get("flowthrough.snapshot.read_from", "primary")
    gateways = [GatewaySpec(g["name"], g["connection_name"], g.get("snapshot_read_from", read_from),
                            g.get("tables_per_gateway")) for g in c.get("flowthrough_gateways") or []
                if "configuration" not in g]
    by_name = {g.name: g for g in gateways}
    for _, sc in _schemas(c):
        g = (sc.get("table_configuration") or {}).get("flowthrough.gateway")
        if g and g in by_name and sc["source_schema"] not in by_name[g].tenants:
            by_name[g].tenants.append(sc["source_schema"])
    landings = _landings(c, conf, idef, stype, read_from)
    pipeline_keys = ("serverless", "development", "channel", "tags", "budget_policy_id")
    return Settings(
        name=c["name"], connection=idef["connection_name"], source_type=stype,
        type=engine or (stype.lower() if stype else None), database=first["source_catalog"], tenants=tenants,
        tables=[] if regexes else kept, table_regexes=regexes, include_names=exact, exclude_names=excl_names,
        exclude_regexes=excl_rx,
        catalog=catalog, schema=sv, history=_tc(c, first, "scd_type", "SCD_TYPE_1") == "SCD_TYPE_2",
        capture=None if transport(c) == BRONZE_ROUTE else _capture(conf, stype),
        capture_given="flowthrough.capture" in conf,
        read_from=read_from,
        snapshot=conf.get("flowthrough.snapshot.reader", "qbc"),
        route=transport(c),
        tables_per_gateway=_int(conf.get("flowthrough.gateway.tables_per_gateway")),
        round_minutes=_int(conf.get("flowthrough.round_minutes"), 10),
        bulk_method=_tc(c, first, "flowthrough.method", "merge_round"),
        tenant_column=conf.get("flowthrough.tenant_column", "_source"),
        hot=list(hot.values()), mode=conf.get("flowthrough.mode"), method_overrides=methods,
        method_conflicts=method_conflicts,
        flows_per_pipeline=_int(conf.get("flowthrough.hot.flows_per_pipeline"), 10),
        max_flows_per_pipeline=_int(conf.get("flowthrough.hot.max_flows_per_pipeline"), MAX_FLOWS_PER_PIPELINE),
        max_dbu_per_hour=float(conf["flowthrough.max_dbu_per_hour"]) if conf.get("flowthrough.max_dbu_per_hour") else None,
        debezium=_debezium_of(conf),
        configuration=dict(conf),
        table_overrides=overrides, unused=unused, continuous=bool(c.get("continuous", False)),
        pipeline={k: c[k] for k in pipeline_keys if k in c}, gateways=gateways, test=c.get("flowthrough_test"),
        landings=landings, databases={s["source_schema"]: s["source_catalog"] for s in schemas})


def _landings(c: dict, conf: dict, idef: dict, stype, read_from: str) -> list:
    """The landings: the config's own first (its tenants: those not naming an entry with its own configuration), then each
    such entry (its tenants, in config order). One landing when no entry has a configuration."""
    configured = _configured(c)
    schemas = _schemas(c)
    own_tenants = [s["source_schema"] for _, s in schemas if _landing_of(c, s) is None]
    db_of = {s["source_schema"]: s["source_catalog"] for _, s in schemas}
    first = schemas[0][1]
    route = transport(c)
    own_b = route == BRONZE_ROUTE
    out = [Landing(route, route, idef["connection_name"], None if own_b else _capture(conf, stype), _debezium_of(conf),
                   conf.get("flowthrough.snapshot.reader", "qbc"), own_tenants,
                   db_of[own_tenants[0]] if own_tenants else first["source_catalog"], read_from, None,
                   _int(conf.get("flowthrough.gateway.tables_per_gateway")), bronze(c) if own_b else {})]
    for name, g in configured.items():
        gc = {**conf, **g["configuration"]}
        tenants = [s["source_schema"] for _, s in schemas if _landing_of(c, s) == name]
        lroute = transport({"configuration": gc})
        lbronze = lroute == BRONZE_ROUTE   # validated by load(): bronze() checks its keys
        out.append(Landing(name, lroute, g["connection_name"], None if lbronze else _capture(gc, stype),
                           _debezium_of(gc), gc.get("flowthrough.snapshot.reader", "qbc"), tenants,
                           db_of[tenants[0]] if tenants else first["source_catalog"],
                           g.get("snapshot_read_from", read_from), name, _int(g.get("tables_per_gateway")),
                           bronze({"configuration": gc}) if lbronze else {}))
    return out


def _configuration(config) -> dict:
    if isinstance(config, Settings):
        return config.configuration
    if isinstance(config, str):
        import yaml
        config = yaml.safe_load(config)
    return (config or {}).get("configuration") or {}


def setting(config, key: str, default=None):
    """One pipeline-wide setting: the configuration map's value for key (`flowthrough.<...>`), or default. config: a
    config dict or YAML text (not validated: load() does that), or Settings."""
    return _configuration(config).get(key, default)


def transport(config) -> str:
    """The transport: configuration flowthrough.transport, default gateway; ConfigError for another."""
    r = setting(config, "flowthrough.transport", "gateway")
    routes = schema()["properties"]["configuration"]["properties"]["flowthrough.transport"]["enum"]
    if r not in routes:
        raise ConfigError(f"configuration.flowthrough.transport: one of {', '.join(routes)}")
    return r


def debezium(config) -> dict:
    """The Debezium route's settings from configuration flowthrough.debezium.*: every DEBEZIUM_KEYS key, None when not
    given (snapshot debezium). ConfigError names every missing or wrong key. Placement: cluster (with slot) reads the
    source on that classic cluster; without it, the source is the connection's, or host (with port, user) and
    password_key when given; Debezium Server runs on server_cluster, else serverless."""
    got = {k[len(DEBEZIUM_PREFIX):]: v for k, v in _configuration(config).items() if k.startswith(DEBEZIUM_PREFIX)}
    errs = [f"configuration.{DEBEZIUM_PREFIX}{k}: unknown key" for k in sorted(set(got) - set(DEBEZIUM_KEYS))]
    errs += [f"configuration.{DEBEZIUM_PREFIX}{k}: required for transport debezium_zerobus"
             for k, req in DEBEZIUM_KEYS.items() if req and not got.get(k)]
    got.setdefault("snapshot", "debezium")
    for k in DEBEZIUM_KEYS:
        got.setdefault(k, None)
    if got["cluster"] and got["slot"] is None:
        errs.append(f"configuration.{DEBEZIUM_PREFIX}slot: required with cluster (the source on that cluster)")
    if got["slot"] and not got["cluster"]:
        errs.append(f"configuration.{DEBEZIUM_PREFIX}slot: needs cluster (a source on a classic cluster)")
    if got["cluster"] and any(got[k] for k in ("host", "port", "user", "password_key")):
        errs.append(f"configuration.{DEBEZIUM_PREFIX}cluster: one placement of the source: cluster (test and debug) or "
                    "host, port, user and password_key (outside)")
    if not got["cluster"] and not got["password_key"]:   # an outside source's login: its password is a key in the scope
        errs.append(f"configuration.{DEBEZIUM_PREFIX}password_key: required without cluster (the source login's secret)")
    if got["host"] and not (got["port"] and got["user"]):
        errs.append(f"configuration.{DEBEZIUM_PREFIX}host: needs port and user")
    if not got["host"] and (got["port"] or got["user"]):
        errs.append(f"configuration.{DEBEZIUM_PREFIX}host: the address of port and user")
    if got["port"] is not None and not str(got["port"]).isdigit():
        errs.append(f"configuration.{DEBEZIUM_PREFIX}port: a port number")
    if got["slot"] and got["slot"] not in CLASSIC_SLOTS:
        errs.append(f"configuration.{DEBEZIUM_PREFIX}slot: one of {', '.join(CLASSIC_SLOTS)}")
    if got["snapshot"] not in DEBEZIUM_SNAPSHOTS:
        errs.append(f"configuration.{DEBEZIUM_PREFIX}snapshot: one of {', '.join(DEBEZIUM_SNAPSHOTS)}")
    if got["snapshot"] == "jdbc" and not got["cluster"]:
        errs.append(f"configuration.{DEBEZIUM_PREFIX}snapshot: jdbc reads on the classic cluster (cluster, test and debug)")
    if got["source_catalog"] and not got["source_catalog"].startswith("/Volumes/"):
        errs.append(f"configuration.{DEBEZIUM_PREFIX}source_catalog: a /Volumes/ path")
    if errs:
        raise ConfigError("\n".join(errs))
    return {k: got[k] for k in DEBEZIUM_KEYS}


def classic(config) -> dict | None:
    """debezium() when the source is on a classic cluster's driver (transport debezium_zerobus, flowthrough.debezium.cluster
    given: test and debug), else None (the source is the connection's, or host's)."""
    if transport(config) != "debezium_zerobus":
        return None
    try:
        d = debezium(config)
    except ConfigError:
        return None
    return d if d["cluster"] else None
