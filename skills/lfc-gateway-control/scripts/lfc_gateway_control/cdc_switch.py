"""cdc_switch: keep a SQL Server CDC gateway on an Always On readable secondary, and move it to the primary only while
a table's capture instance switch is pending (after an ALTER TABLE ... ADD), recording each step as a pipeline-style
event.

The utility script (1.7) starts the switch inside the customer's ALTER, on the primary: its trigger creates the next
capture instance and writes old and new into dbo.lakeflowCaptureInstanceInfo_<v>. The gateway then finishes the switch
itself, with writes (its cursor, the old capture instance). On a read-only secondary the cursor UPDATE fails with error
3906, the gateway retries with no end and no event, and the table stops.

The switch has to be the gateway's own. Observed: merging and disabling on the primary from outside left the gateway
retrying its UPDATE on the secondary; moved to the primary, it then found its position before the new capture
instance's start and failed the table ("CDC log has been truncated ... Full refresh required"). So here, per poll:

  pending   a tracker row with old and new (or a queued ADD COLUMN): the gateway's connection set to the primary's
            (gateway_definition.connection_name; the settings change restarts it), where it does the switch itself
  done      no row pending (read on the secondary, so the availability group has copied it): the connection set back
            to the secondary's
  reinit    triggerReinit = 1, or a key change in ddlStatement: a WARN event only (the gateway decides)

Two SQLSERVER connections with the same login, one a node: no connection update needs the password. The tracker is
read through the secondary's connection (remote_query), whichever node the gateway is on.

Events go to a Delta table with the columns of system.lakeflow_pipeline_events_preview.pipeline_events (pipeline_id:
the gateway's; origin.pipeline_type LFC_GATEWAY_CONTROL; details VARIANT), so one query reads the gateway's events and these:

    SELECT event_time, level, message FROM system.lakeflow_pipeline_events_preview.pipeline_events
    WHERE pipeline_id = :gw UNION ALL SELECT event_time, level, message FROM <events> WHERE pipeline_id = :gw

    python3 -m lfc_gateway_control.cdc_switch watch --profile P --gateway <id> --secondary <conn> --primary <conn>
        --database <db> --events `c`.`s`.`gateway_control_events`
"""
from __future__ import annotations

import argparse
import json
import re
import time
import uuid

from lfc_rest import Rest

from . import gateway_task as g

EVENT_COLUMNS = ("account_id STRING, workspace_id STRING, pipeline_id STRING, update_id STRING, pipeline_event_id "
                 "STRING, event_type STRING, origin STRUCT<pipeline_type: STRING, pipeline_name: STRING, "
                 "ingestion_source_type: STRING, ingestion_source_connection_name: STRING, "
                 "ingestion_source_catalog_name: STRING, ingestion_source_schema_name: STRING, "
                 "ingestion_source_table_name: STRING>, message STRING, level STRING, maturity_level STRING, error "
                 "STRUCT<fatal: BOOLEAN, exceptions: ARRAY<STRUCT<sql_state: STRING, error_class: STRING, message: "
                 "STRING>>>, details VARIANT, event_time TIMESTAMP")
KEY_CHANGE = re.compile(r"\b(PRIMARY\s+KEY|UNIQUE)\b", re.IGNORECASE)   # a key change: the gateway reinitializes the table


def tracker_sql(version: str) -> str:
    """Every tracker row with something to do (T-SQL, read on the secondary)."""
    return ("SELECT schemaName, tableName, oldCaptureInstance, newCaptureInstance, CAST(pendingAddColumn AS int) AS "
            "pendingAddColumn, CAST(triggerReinit AS int) AS triggerReinit, ddlStatement FROM "
            f"dbo.[lakeflowCaptureInstanceInfo_{version}] WHERE oldCaptureInstance IS NOT NULL OR pendingAddColumn = 1 "
            "OR triggerReinit = 1 OR ISNULL(ddlStatement, '') <> ''")


def plan(row: dict) -> str:
    """What a tracker row needs: reinit (an event only), pending (the gateway on the primary) or none."""
    if row.get("triggerReinit") or KEY_CHANGE.search(row.get("ddlStatement") or ""):
        return "reinit"
    if (row.get("oldCaptureInstance") and row.get("newCaptureInstance")) or row.get("pendingAddColumn"):
        return "pending"
    return "none"


def decide(rows: list[dict], on: str, secondary: str, primary: str) -> str | None:
    """The connection the gateway should move to now (None: stay): the primary while any row is pending, else back
    to the secondary."""
    pending = any(plan(r) == "pending" for r in rows)
    if pending and on != primary:
        return primary
    if not pending and on != secondary:
        return secondary
    return None


class Events:
    """Pipeline-style events into a Delta table (EVENT_COLUMNS), one INSERT an event."""

    def __init__(self, spark, table: str, gateway: str, database: str):
        self.spark, self.table, self.gateway, self.database = spark, table, gateway, database

    def ensure(self) -> None:
        self.spark.sql(f"CREATE TABLE IF NOT EXISTS {self.table} ({EVENT_COLUMNS}) COMMENT 'lfc_gateway_control events, the "
                       "columns of the pipeline events system table'")

    def emit(self, event_type: str, level: str, message: str, connection: str, schema: str = "", table: str = "",
             details: dict | None = None, error: str | None = None) -> None:
        err = ("named_struct('fatal', false, 'exceptions', array(named_struct('sql_state', CAST(NULL AS STRING), "
               f"'error_class', 'LFC_GATEWAY_CONTROL_{event_type.upper()}', 'message', :error)))" if error else
               "CAST(NULL AS STRUCT<fatal: BOOLEAN, exceptions: ARRAY<STRUCT<sql_state: STRING, error_class: STRING, "
               "message: STRING>>>)")
        self.spark.sql(
            f"INSERT INTO {self.table} SELECT NULL, NULL, :gw, NULL, :id, :type, named_struct('pipeline_type', "
            "'LFC_GATEWAY_CONTROL', 'pipeline_name', 'lfc_gateway_control', 'ingestion_source_type', 'SQLSERVER', "
            "'ingestion_source_connection_name', :conn, 'ingestion_source_catalog_name', :db, "
            "'ingestion_source_schema_name', nullif(:sch, ''), 'ingestion_source_table_name', nullif(:tbl, '')), :msg, "
            f":level, 'STABLE', {err}, parse_json(:details), current_timestamp()",
            args={"gw": self.gateway, "id": str(uuid.uuid4()), "type": event_type, "conn": connection,
                  "db": self.database, "sch": schema, "tbl": table, "msg": message, "level": level,
                  "details": json.dumps({event_type: details or {}}), **({"error": error} if error else {})})


class Gateway:
    """The gateway's connection: read and change gateway_definition.connection_name (a settings change restarts it)."""

    def __init__(self, w, pipeline_id: str):
        self.w, self.id = w, pipeline_id

    def connection(self) -> str:
        return g.get_spec(self.w, self.id)["gateway_definition"]["connection_name"]

    def move(self, connection: str) -> None:
        spec = g.get_spec(self.w, self.id)
        spec["gateway_definition"]["connection_name"] = connection
        g.put_spec(self.w, self.id, spec)


class Switcher:
    """One poll at a time: read the tracker on the secondary, move the gateway if needed, emit events."""

    def __init__(self, spark, gateway: Gateway, secondary: str, primary: str, database: str, events: Events,
                 version: str | None = None):
        self.spark, self.gateway, self.secondary, self.primary = spark, gateway, secondary, primary
        self.database, self.events = database, events
        self.version = version or self.find_version()
        self.warned: set = set()
        self.moved_at: float | None = None

    def read(self, sql: str) -> list[dict]:
        """A T-SQL SELECT on the secondary (remote_query on its connection)."""
        rows = self.spark.sql("SELECT * FROM remote_query(:c, database => :d, query => :q)",
                              args={"c": self.secondary, "d": self.database, "q": sql}).collect()
        return [r.asDict() for r in rows]

    def find_version(self) -> str:
        names = sorted(r["name"] for r in self.read(
            "SELECT name FROM sys.tables WHERE name LIKE 'lakeflowCaptureInstanceInfo[_]%'"))
        if not names:
            raise ValueError(f"{self.database}: no dbo.lakeflowCaptureInstanceInfo_<version>: the utility script "
                             "isn't installed (CDC needs it)")
        return names[-1].removeprefix("lakeflowCaptureInstanceInfo_")

    def poll(self) -> dict:
        """One pass: {on, moved_to, pending: [schema.table]}."""
        rows = self.read(tracker_sql(self.version))
        for r in rows:
            key = (r["schemaName"], r["tableName"], r.get("ddlStatement"), r.get("triggerReinit"))
            if plan(r) == "reinit" and key not in self.warned:
                self.warned.add(key)
                self.events.emit("schema_change", "WARN", f"{r['schemaName']}.{r['tableName']}: a change the gateway "
                                 "reinitializes for (a key change, or no free capture instance slot)", self.secondary,
                                 r["schemaName"], r["tableName"], {k: r.get(k) for k in ("ddlStatement", "triggerReinit")})
        pending = [f"{r['schemaName']}.{r['tableName']}" for r in rows if plan(r) == "pending"]
        on = self.gateway.connection()
        to = decide(rows, on, self.secondary, self.primary)
        out = {"on": on, "moved_to": to, "pending": pending}
        if to is None:
            return out
        try:
            self.gateway.move(to)
        except Exception as e:  # noqa: BLE001  an ERROR event; the next poll tries again
            self.events.emit("capture_instance_switch", "ERROR", f"moving the gateway to {to} failed; retried next "
                             "poll", on, details={"to": to}, error=str(e)[:2000])
            out["error"] = str(e)[:500]
            return out
        if to == self.primary:
            self.moved_at = time.time()
            self.events.emit("capture_instance_switch", "INFO", f"capture instance switch pending for {', '.join(pending)}"
                             f": gateway moved to the primary ({to}) to finish it", to, details={
                                 "pending": pending, "from": on, "to": to})
        else:
            took = round(time.time() - self.moved_at, 1) if self.moved_at else None
            self.events.emit("capture_instance_switch", "INFO", "capture instance switches done: gateway moved back "
                             f"to the secondary ({to})" + (f" after {took:.0f} s on the primary" if took else ""), to,
                             details={"from": on, "to": to, "seconds_on_primary": took})
            self.moved_at = None
        return out


def session(profile: str):
    """A serverless Spark session (Databricks Connect): remote_query needs Spark."""
    from databricks.connect import DatabricksSession
    return DatabricksSession.builder.profile(profile).serverless().getOrCreate()


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description="Keep a SQL Server CDC gateway on the secondary; on the primary only for "
                                             "capture instance switches")
    ap.add_argument("step", choices=["watch", "once"])
    ap.add_argument("--profile", required=True, help="the workspace's CLI profile (on the laptop; never chosen for you)")
    ap.add_argument("--gateway", required=True, help="the gateway's pipeline id (also the events' pipeline_id)")
    ap.add_argument("--secondary", required=True, help="the SQLSERVER connection to the readable secondary")
    ap.add_argument("--primary", required=True, help="the SQLSERVER connection to the primary (same login)")
    ap.add_argument("--database", required=True)
    ap.add_argument("--events", required=True, help="the events table, quoted")
    ap.add_argument("--interval", type=float, default=15.0)
    ap.add_argument("--for", dest="seconds", type=float, default=0, help="watch: stop after this long (0: never)")
    a = ap.parse_args(argv)
    spark = session(a.profile)
    ev = Events(spark, a.events, a.gateway, a.database)
    ev.ensure()
    sw = Switcher(spark, Gateway(Rest.connect(a.profile), a.gateway), a.secondary, a.primary, a.database, ev)
    t0 = time.time()
    while True:
        try:
            got = sw.poll()
        except Exception as e:  # a failed read (the secondary down, a failover): keep watching
            got = {"error": str(e)[:500]}
            try:
                ev.emit("capture_instance_switch", "ERROR", "a poll failed; watching on", a.secondary, error=str(e)[:2000])
            except Exception:  # noqa: BLE001,S110  the events table unreachable too: the printed line has it
                pass
            if a.step == "once":
                raise
        print(json.dumps({"at": time.strftime("%H:%M:%S"), **got}), flush=True)
        if a.step == "once" or (a.seconds and time.time() - t0 > a.seconds):
            return
        time.sleep(a.interval)


if __name__ == "__main__":
    main()
