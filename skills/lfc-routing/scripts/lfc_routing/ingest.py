"""ingest: routing's steps 6 and 7 (docs/design-intelligent.md, "The steps"): the real change capture and snapshots,
from the latest plan, after a person confirms it by adding a row to ingestion_start (n, source, by, at, note).
run_ingestion() carries out each pending request through the source's producer (lfc_change_source.producer: a
Debezium Server, a gateway) and appends ingestion_runs:

  6  the logs the plan names (snapshots.logs_of): a producer that lands (a gateway, land(log, only)) lands each log's
     tables into it, a split being only that; one that writes its log itself (Debezium) is split make before break
     (producer.split) for each table with a log of its own
  7  each table's snapshot: the producer's own copied first (copy_snapshots, a gateway's), recorded in snapshot_runs;
     then keep or take (snapshots.keep_or_take, against the first position each of its logs holds); take asks the
     producer for a new one (resnapshot) when it can

    from lfc_routing import ingest
    ingest.run_ingestion(session, "`c`.`s`", "pg1", producer, shared_log="`c`.`s`.`cdc_log`", prefix="lfcddemo.lfcddemo.")
"""
from __future__ import annotations

import json

from . import snapshots

REQUEST, RUNS = "ingestion_start", "ingestion_runs"
# ingestion_runs' columns and comments, true for both writers: run_ingestion and a route's start of its silver rounds
# (zerobus_debezium.control)
RUNS_COLUMNS = (("run", "INT"), ("source", "STRING"), ("at", "TIMESTAMP"), ("status", "STRING"), ("error", "STRING"),
                ("plan_round", "INT"), ("logs", "STRING"), ("snapshots", "STRING"))
RUNS_COMMENT = ("lfc_routing: one row per real ingestion carried out for a source (its change logs, and each table's "
                "snapshot kept or taken), appended, a failure too. Empty until a real ingestion is carried out: a plan "
                "that only observes leaves it empty.")
RUNS_COMMENTS = {
    "run": "The run's number: the ingestion_start.n it carries out, or the next number (max + 1) for a route's start.",
    "source": "The source: its Unity Catalog connection's name (as introspection_runs.source).",
    "at": "When the run was recorded (after it was carried out).",
    "status": "ok, or failed (error says why).",
    "error": "Why it failed: the error's type and message (its first 500 characters); NULL when ok.",
    "plan_round": "The routing round whose plan it carried out (routing_plan.round); 0 from a route with no plan; "
                  "NULL when it failed first.",
    "logs": "JSON: the change logs it used. {log: {tables: [...], landed: what the landing returned for that log "
            "(the events it copied; NULL when not counted)}} for each log the plan names, or a route's array of its "
            "one log's name.",
    "snapshots": "JSON: each table's snapshot. {table: {keep, why, asked}}: keep, the snapshot is kept; asked, a new "
                 "one was asked of the producer. why, one of: 'no snapshot yet: take one'; 'its <schema or method> "
                 "changed since the snapshot: take a new one'; 'its snapshot comes before every change in <log>' (a "
                 "gateway's); 'its position <p> is in <log>: the log applies after it'; 'no log the table reads holds "
                 "its position <p> (trimmed or started later): take a new one'; 'no log the table reads has its "
                 "changes yet: take a new one'. A route's: {table: its snapshot table}.",
}


def ddl(schema: str) -> list:
    from lfc_change_source.comments import columns_sql, sq
    return [f"CREATE TABLE IF NOT EXISTS {schema}.{REQUEST} (n INT, source STRING, `by` STRING, at TIMESTAMP, note STRING) "
            "TBLPROPERTIES (delta.enableChangeDataFeed = true) "
            "COMMENT 'lfc_routing: add a row (n + 1, the source) when the plan is confirmed: the real ingestion runs'",
            f"CREATE TABLE IF NOT EXISTS {schema}.{RUNS} ({columns_sql(RUNS_COLUMNS, RUNS_COMMENTS)}) "
            f"COMMENT '{sq(RUNS_COMMENT)}'"]


def _lit(v) -> str:
    return "NULL" if v is None else "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"


def _dicts(rs) -> list:
    return [r.asDict() if hasattr(r, "asDict") else dict(r) for r in rs]


def plan_of(session, schema: str) -> tuple:
    """(round, {tbl: {"route": {"log", "cell", "snapshot_by"}}}) of the latest round in routing_plan."""
    rows = _dicts(session.sql(f"SELECT * FROM {schema}.routing_plan WHERE round = (SELECT max(round) FROM "
                              f"{schema}.routing_plan)").collect())
    if not rows:
        raise ValueError("routing_plan has no round yet (routing_iteration first)")
    return int(rows[0]["round"]), {r["tbl"]: {"route": {"log": r["log"], "cell": r["cell"],
                                                         "snapshot_by": r["snapshot_by"]}} for r in rows}


def first_positions(session, logs: dict, prefix: str, kind_sql: str = "value:cursor.sequence::STRING") -> dict:
    """{tbl: {log: the first position it holds for the table, or None}} for {log: [tbl]}."""
    out: dict = {}
    for log, tbls in logs.items():
        got = {}
        try:
            got = {r["destination"][len(prefix):]: r["p"] for r in _dicts(session.sql(
                f"SELECT lower(destination) AS destination, min({kind_sql}) AS p FROM {log} WHERE lower(destination) IN "
                f"({', '.join(_lit((prefix + t).lower()) for t in tbls)}) GROUP BY 1").collect())}
        except Exception as e:  # noqa: BLE001  a new log not made yet holds nothing
            if "TABLE_OR_VIEW_NOT_FOUND" not in str(e):
                raise
        for t in tbls:   # a plan's table is its group's lower-case key; the log has the source's spelling
            out.setdefault(t, {})[log] = got.get(t.lower())
    return out


def record_snapshots(session, schema: str, source: str, copied: list, method: str = "transport") -> None:
    """Each copied snapshot a snapshot_runs row (snapshots.record: by column name, its rows and bytes when known)."""
    snapshots.record(session, schema, [{"source": source, "tbl": c["tbl"], "method": method, "status": "ok",
                                        "snapshot_table": c["table"], "position_kind": c.get("kind"),
                                        "position": c["position"], "rows": c.get("rows") or None,
                                        "seconds": c.get("seconds"), "bytes": c.get("bytes")} for c in copied])


def run_ingestion(session, schema: str, source: str, producer, shared_log: str, prefix: str,
                  snapshot_schema: str | None = None, make=None, landed_check=None) -> list:
    """Each pending ingestion_start row of `source` carried out (module doc). make(Spec) -> Producer: for a split of a
    producer that writes its own log (Debezium); landed_check(p) -> bool: a moved table's change is in p's new log (default:
    an event of its tables there, so the old producer stops only then: make before break). The runs' rows."""
    from lfc_change_source.cdc_log import SEQUENCES
    kind_sql = SEQUENCES.get(getattr(producer, "seq", "gateway_cursor"), SEQUENCES["gateway_cursor"])

    def count(log: str, tables) -> int:
        dests = ", ".join(_lit((prefix + t.split(".", 1)[-1]).lower()) for t in tables)
        try:
            return int(session.sql(f"SELECT count(*) FROM {log} WHERE lower(destination) IN ({dests})").collect()[0][0])
        except Exception as e:  # noqa: BLE001  only a new log not made yet counts as none
            if "TABLE_OR_VIEW_NOT_FOUND" not in str(e):
                raise
            return 0

    def has_event_after(before: int):   # an event that arrived after the split started (not an earlier try's)
        return lambda p: count(p.log, p.tables) > before
    from lfc_change_source import producer as prod
    reqs = [r for r in _dicts(session.sql(f"SELECT * FROM {schema}.{REQUEST} WHERE source = {_lit(source)}").collect())]
    done = {int(r["run"]) for r in _dicts(session.sql(f"SELECT run FROM {schema}.{RUNS} WHERE source = {_lit(source)}").collect())}
    out = []
    for req in sorted((r for r in reqs if int(r["n"]) not in done), key=lambda r: int(r["n"])):
        row = {"run": int(req["n"]), "source": source}
        try:
            rnd, plan = plan_of(session, schema)
            logs = snapshots.logs_of({"tables": plan}, shared_log)
            if hasattr(producer, "land"):          # a gateway: one staging, a log a landing
                landed = {log: producer.land(log, [prefix + t for t in tbls]) for log, tbls in logs.items()}
            else:                                  # writes its log itself: a split for each log of its own
                landed, running = {}, prod.Spec(producer.name, producer.log, tuple(producer.tables))
                for log, tbls in logs.items():
                    low = {x.lower() for x in tbls}   # plan names are lower-case group keys; the producer's, the source's
                    want = [t for t in running.tables if t.split(".", 1)[-1].lower() in low]
                    if log == shared_log or not want:   # already in their log (an earlier request): nothing to split
                        continue
                    check = landed_check or has_event_after(count(log, want))
                    landed[log] = prod.carry_out(prod.split(running, want, log, make), landed=check)
                    running = prod.Spec(running.name, running.log, tuple(t for t in running.tables if t not in want))
            copied = producer.copy_snapshots(snapshot_schema) if hasattr(producer, "copy_snapshots") and snapshot_schema else []
            record_snapshots(session, schema, source, copied)
            runs = {r["tbl"]: r for r in _dicts(session.sql(
                f"SELECT * FROM {schema}.{snapshots.RUNS} WHERE source = {_lit(source)} AND status = 'ok' "
                "QUALIFY row_number() OVER (PARTITION BY tbl ORDER BY at DESC) = 1").collect())}
            firsts = first_positions(session, logs, prefix, kind_sql)
            verdicts = {t: snapshots.keep_or_take(runs.get(t), firsts.get(t, {})) for t in plan}
            for t, v in verdicts.items():
                if not v["keep"] and hasattr(producer, "resnapshot"):
                    producer.resnapshot(t)
                    v["asked"] = True
            row.update(status="ok", plan_round=rnd, logs={k: {"tables": v, "landed": landed.get(k)} for k, v in logs.items()},
                       snapshots=verdicts)
        except Exception as e:  # noqa: BLE001  recorded as a failed run, with why
            row.update(status="failed", error=f"{type(e).__name__}: {str(e)[:500]}")
        session.sql(f"INSERT INTO {schema}.{RUNS} VALUES ({row['run']}, {_lit(source)}, current_timestamp(), "
                    f"{_lit(row['status'])}, {_lit(row.get('error'))}, {row.get('plan_round') or 'NULL'}, "
                    f"{_lit(json.dumps(row.get('logs'), default=str))}, {_lit(json.dumps(row.get('snapshots')))})").collect()
        out.append(row)
    return out
