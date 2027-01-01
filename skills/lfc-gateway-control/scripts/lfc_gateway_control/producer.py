"""lfc_gateway_control.producer: a Lakeflow Connect gateway as a producer of FlowThrough's routing (the tests repo's
lfc_change_source.producer interface: position, stop, start), so the same runner starts Debezium or a gateway. Built
from fanin_cdc's gateway route: the gateway pipeline made or reused (fanin_cdc.gateway), a task of our own listing the tables
(fanin_cdc.task_tables, task: no ingestion pipeline), the change files landed into the log (lfc-change-source
land.gateway). A gateway has one staging, so:

  start()     the gateway running, and our task listing spec.tables (a table added or dropped is a new task: the
              gateway takes it in its running update, no restart)
  stop()      the gateway pipeline stopped (its cursor stays in its staging)
  land()      its change files into spec.log (each file once); a split is landing some tables into another log
  position()  the newest cursor landed in spec.log for its tables (after land(): what the log holds from it)

    from lfc_gateway_control.producer import GatewayProducer
    p = GatewayProducer(Spec("lfcddemo-gw", "`c`.`s`.cdc_log", ("dbo.intpk", "dbo.dtix")), w, spark,
                        connection="lfcddemo-azurevm-sqlserver", catalog="c", schema="s", source_catalog="lfcddemo")
"""
from __future__ import annotations

import uuid
from urllib.parse import quote

from lfc_change_source import pipeline
from lfc_rest import Rest

from . import fanin_cdc as fanin
from . import gateway_task as g


class GatewayProducer:
    def __init__(self, spec, w, spark, connection: str, catalog: str, schema: str, source_catalog: str,
                 applier: str | None = None, serverless: bool = True, connection_parameters: dict | None = None,
                 up_s: int = 600, source_configurations: list | None = None, staging_catalog: str | None = None,
                 staging_schema: str | None = None):
        self.name, self.log, self.tables = spec.name, spec.log, tuple(spec.tables)
        self.w, self.spark, self.connection = w, spark, connection
        self.catalog, self.schema, self.source_catalog, self.serverless = catalog, schema, source_catalog, serverless
        # the same applier id every run for this gateway (never another applier's task)
        self.applier = applier or str(uuid.uuid5(uuid.NAMESPACE_URL, f"flowthrough/{self.name}"))
        self.gateway_id = None
        self.connection_parameters = connection_parameters   # Oracle: {"source_catalog": the CDB$ROOT service}
        self.up_s = up_s
        self.source_configurations = source_configurations   # PostgreSQL: the slot and publication (pg_slot)
        # the catalog the gateway's staging names its tables with (MySQL: default_catalog, not the task's database)
        self.staging_catalog = staging_catalog or source_catalog
        self.task_at = 0   # when our task was last written (ms): check() reads flows since then
        self.staging_schema = staging_schema   # the gateway's staging volume's schema (None: <schema>_stg)

    def _tables(self) -> list:
        return [(self.source_catalog, *t.split(".", 1)) for t in self.tables]

    def start(self) -> dict:
        """One order for every engine: the gateway made or updated with its engine's connection parameters, checked in
        its spec; its update started; our task written (a gateway can wait for its task, so the task comes before any
        wait); then up(), which raises the gateway's own error at its first failure. The task written."""
        import time
        since = time.time() * 1000
        self._id()
        self._check_spec()
        api = Rest.of(self.w)
        state = pipeline.get(api, self.gateway_id).get("state")   # None: never run
        if state in (None, "IDLE", "FAILED"):   # starting, deploying or running already: an update is on its way
            pipeline.start_update(api, self.gateway_id)
        task = fanin.task_tables(self.w, g.staging_root(self.w, self.gateway_id), self._tables(), self.applier,
                                 self.source_configurations, exact=True)   # the spec's tables: removed ones go too
        # what check() reads from: a task written now, else (the gateway holds ours already) its current update's start,
        # so the flows of that update count and older updates' errors don't
        self.task_at = time.time() * 1000 if task.get("written") else self._update_start(since)
        self.up(since)
        return task

    def _check_spec(self) -> None:
        """The engine's connection parameters are in the gateway's spec (put again if not; raise if they don't take):
        a spec without them fails every update, which the gateway retries on its own forever."""
        if not self.connection_parameters:
            return
        for _ in range(2):
            spec = g.get_spec(self.w, self.gateway_id)
            if spec["gateway_definition"].get("connection_parameters") == self.connection_parameters:
                return
            spec["gateway_definition"]["connection_parameters"] = dict(self.connection_parameters)
            g.put_spec(self.w, self.gateway_id, spec)
        raise RuntimeError(f"gateway {self.name}: its connection parameters {self.connection_parameters} didn't take")

    def stop(self) -> None:
        pipeline.stop(Rest.of(self.w), self._id())

    def _id(self) -> str:
        if self.gateway_id is None:
            self.gateway_id = fanin.gateway(self.w, self.name, self.connection, self.catalog, self.schema, self.serverless,
                                            connection_parameters=self.connection_parameters,
                                            staging_schema=self.staging_schema)
        return self.gateway_id

    def _update_start(self, default: float) -> float:
        ups = pipeline.list_updates(Rest.of(self.w), self._id(), 1)
        return float(ups[0].get("creation_time") or default) if ups else default

    def watch(self, until: str = "ready", since_ms: float | None = None, **kw):
        """lfc_watch.watch on this gateway (the tests repo's lfc-pipeline-watch): one line a check, raising at the
        gateway's own error, on a stall or past up_s; its last Status."""
        from lfc_watch import watch
        return watch(self.w, self._id(), since_ms=self.task_at if since_ms is None else since_ms,
                     tables=[t.split(".", 1)[1] for t in self.tables], max_s=kw.pop("max_s", self.up_s),
                     until=until, **kw)

    def up(self, since_ms: float) -> None:
        """The gateway's update running; its own error raised at once (a missing connection parameter, a login refused),
        not waited out while it retries."""
        self.watch(until="up", since_ms=since_ms, every=15)

    def land(self, log: str | None = None, only: list | None = None) -> int | None:
        """The change files not landed before into `log` (spec.log), with each table's keys, only `only`'s tables
        (catalog.schema.table) when given (a split: each log lands whole files with its own filter): the rows added
        (0 while the gateway hasn't written its schema files yet: a new gateway)."""
        from lfc_change_source import land
        try:
            return land.gateway_keyed(self.spark, g.staging_root(self.w, self._id()), log or self.log, self.name, only)
        except Exception as e:
            if not fanin._pub.not_yet(e):
                raise
            return 0

    def copy_snapshots(self, into: str, done: dict | None = None) -> list:
        """Each table's snapshot the gateway wrote, copied once into `into`.snap_<table> (lfc-change-source
        intake.gateway): [{tbl, table, rows, position, kind}] for the ones copied now (done: {tbl: position} copied
        before, skipped)."""
        from lfc_change_source import gateway_staging as gs
        from lfc_change_source import intake
        root, out = g.staging_root(self.w, self._id()), []
        try:
            entries = gs.schemas(self.spark, root)
        except Exception as e:
            if not fanin._pub.not_yet(e):
                raise
            return []
        want = {tuple(t.split(".", 1)) for t in self.tables}   # (schema, table): a name can repeat in other schemas
        names = [t for _, t in want]
        if len(names) != len(set(names)):
            raise ValueError(f"{self.name}: a table name in two schemas; copy_snapshots names its tables snap_<table>")
        for k, e in entries.items():
            if k[0] != self.staging_catalog or (k[1], k[2]) not in want:
                continue
            st = gs.Staging(self.name, root, e)
            try:
                pos = st.snapshot_position(self.spark).value
                if (done or {}).get(k[2]) == pos:
                    continue
                got = intake.gateway(self.spark, st, f"{into}.`snap_{k[2]}`")
                out.append({"tbl": k[2], "table": got["table"], "rows": got["rows"], "position": pos,
                            "kind": "gateway_cursor"})
            except Exception as x:
                # not yet: its folder not written, or only its checkpoint (no data file: no columns to read)
                if not (fanin._pub.not_yet(x) or ("UNRESOLVED_COLUMN" in str(x) and "__sequence" in str(x))):
                    raise
        return out

    def check(self, staging: bool = True):
        """One lfc_watch reading since our task was written: update, each table's flows, errors, and (staging, while a
        table waits) the staging files and bytes."""
        from lfc_watch import check
        return check(self.w, self._id(), since_ms=self.task_at, tables=[t.split(".", 1)[1] for t in self.tables],
                     root="auto" if staging else None)

    def prefix(self) -> str:
        """Its destinations' prefix as the gateway lands them, <staging catalog>.<schema>. (MySQL: default_catalog),
        from the connection, not the log: known before any row arrives."""
        return f"{self.staging_catalog}.{self.tables[0].split('.', 1)[0]}."

    def ready(self) -> tuple:
        """(ready, waiting): each table's snapshot completed and its capture running, or the table failed (failed()
        says why); waiting: the tables not there yet."""
        s = self.check()
        bad = {k.lower() for k in s.failed()}
        waiting = [t for t in s.waiting() if t.lower() not in bad]
        return not waiting and "_pipeline" not in bad, waiting

    def failed(self) -> dict:
        """{table: why} for the tables the gateway can't capture; "_gateway": its own error (its update can't run)."""
        f = self.check().failed()
        if "_pipeline" in f:
            f["_gateway"] = f.pop("_pipeline")
        return f

    def resnapshot(self, table: str) -> str:
        """Our task with a new snapshot of `table` (a new snapshot_timestamp): the gateway takes it again."""
        root = g.staging_root(self.w, self._id())
        task = g.read(self.w, root, self.applier)
        schema = next(t.split(".", 1)[0] for t in self.tables if t.split(".", 1)[1] == table)
        return g.write(self.w, root, g.resnapshot(task, self.source_catalog, schema, table))

    def position(self) -> str | None:
        """The newest cursor (cursor.sequence, ordered as text) landed for this gateway in spec.log."""
        r = self.spark.sql(f"SELECT max(value:cursor.sequence::STRING) FROM {self.log} WHERE gateway = "
                           f"'{self.name.replace(chr(39), chr(39) * 2)}'").collect()
        return r[0][0] if r else None


def profile(w, connection: str) -> dict:
    """What a gateway needs of its source, from its UC connection, the same for every engine: its type, the task's
    catalog and schema (the connection's comment, as lfcddemo's carry them: source_catalog, source_schema; MySQL has
    no catalog: its flows say default_catalog), the gateway's connection parameters (Oracle: source_catalog = the CDB
    service, the connection's service_name), and whether the source's names are upper case (Oracle)."""
    import json
    from lfc_rest import uc
    c = uc.connection(Rest.of(w), connection)
    kind = c.get("connection_type")
    opts = c.get("options") or {}
    try:
        note = json.loads(c.get("comment") or "{}")
    except ValueError:
        note = {}
    out = {"type": kind, "task_catalog": note.get("source_catalog") or opts.get("database"),
           "task_schema": note.get("source_schema"), "connection_parameters": None, "upper": kind == "ORACLE",
           "publication": note.get("publication")}   # PostgreSQL: the publication its tables are in
    if kind == "ORACLE":
        out["connection_parameters"] = {"source_catalog": opts.get("service_name")}
    if kind == "MYSQL" and not out["task_catalog"]:
        out["task_catalog"] = out["task_schema"]   # a MySQL task names its database where others name a catalog
    # what the staging names a table's catalog: MySQL's flows and schema files say default_catalog (seen 2026-11-26)
    out["staging_catalog"] = "default_catalog" if kind == "MYSQL" else None
    return out


def pg_slot(jdbc_spark, jdbc_connection: str, gateway: str, source_catalog: str, schemas: list,
            publication: str | None = None) -> list:
    """A PostgreSQL gateway's slot (and publication), made once through the source's UC JDBC connection
    (lfc_source_contract.cdc.pipeline_slot, the tests repo's pg-cdc-slot notebook's step): its id from the gateway's
    name, so a rerun finds the same slot rather than adding one (a slot holds WAL until read). publication: an
    existing one with the schemas' tables (the connection's comment names lfcddemo's), else lfc_pub_<id> is made.
    The task's source_configurations."""
    from lfc_source_contract import cdc
    from lfc_source_contract.jdbc import dbapi
    sid = uuid.uuid5(uuid.NAMESPACE_URL, f"flowthrough-slot/{gateway}").hex[:32]
    out = cdc.pipeline_slot(dbapi(jdbc_spark, jdbc_connection).cursor(), "create", id=sid, schemas=schemas,
                            publication_name=publication)
    return [{"catalog": {"source_catalog": source_catalog, **out["slot_config"]}}]


def from_connection(name: str, log: str, tables: list, w, spark, connection: str, catalog: str, schema: str,
                    task_schema: str | None = None, task_catalog: str | None = None, jdbc=None) -> GatewayProducer:
    """A GatewayProducer whose source names come from its connection (profile()): tables are bare names, put in the
    task's schema and case; task_schema / task_catalog: given when the connection's comment lacks them. jdbc:
    (a Spark session, the source's UC JDBC connection): a PostgreSQL source's slot made through it (pg_slot)."""
    from lfc_change_source.producer import Spec
    pr = profile(w, connection)
    sch, cat = pr["task_schema"] or task_schema, pr["task_catalog"] or task_catalog
    if not sch or not cat:
        raise ValueError(f"{connection}: no source_catalog/source_schema in its comment: pass task_catalog, task_schema")
    case = str.upper if pr["upper"] else (lambda x: x)
    sc = None
    if pr["type"] == "POSTGRESQL":
        if not jdbc:
            raise ValueError(f"{connection}: a PostgreSQL gateway needs a slot: pass jdbc=(spark, <UC JDBC connection>)")
        sc = pg_slot(jdbc[0], jdbc[1], name, cat, [sch], pr["publication"])
    return GatewayProducer(Spec(name, log, tuple(f"{case(sch)}.{case(t)}" for t in tables)), w, spark, connection,
                           catalog, schema, case(cat), connection_parameters=pr["connection_parameters"],
                           source_configurations=sc, staging_catalog=pr["staging_catalog"])
