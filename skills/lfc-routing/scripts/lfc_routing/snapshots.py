"""snapshots: routing's provisional snapshot (step 3) and whether step 7 keeps it (docs/design-intelligent.md, "The
provisional snapshot"). Plain decisions; the read is lfc_change_source.intake.jdbc, run by the generic notebook
(bundle/notebooks/provisional_snapshot.py), which records each in snapshot_runs.

    picked = snapshots.pick(stats_doc)                 # [(table, why)] small tables with statistics; the rest: why not
    verdict = snapshots.keep_or_take(run, logs, changed=set())   # step 7: keep it, or take a new one, with why
"""
from __future__ import annotations

from lfc_change_source.fanin_state import lit as _lit

from .routing import SMALL_MAX_BYTES

RUNS = "snapshot_runs"
# snapshot_runs' columns and comments, true for every writer: the provisional snapshot notebook, ingest's copy of a
# producer's own (record_snapshots) and a route's snapshots (zerobus_debezium.control)
RUNS_COLUMNS = (("source", "STRING"), ("tbl", "STRING"), ("at", "TIMESTAMP"), ("method", "STRING"), ("status", "STRING"),
                ("error", "STRING"), ("snapshot_table", "STRING"), ("position_kind", "STRING"), ("position", "STRING"),
                ("rows", "BIGINT"), ("seconds", "DOUBLE"), ("introspection_run", "INT"), ("bytes", "BIGINT"))
RUNS_COMMENT = ("lfc_routing: one row per snapshot of a source table taken (provisional or real), appended, a failure "
                "too: where it is and the change-log position the log's events apply after. Empty until a snapshot is "
                "taken: a plan that takes none leaves it empty.")
RUNS_COMMENTS = {
    "source": "The source: its Unity Catalog connection's name (as introspection_runs.source).",
    "tbl": "The source table (as routing_plan.tbl, or the route's table name).",
    "at": "When the snapshot was recorded (after it finished).",
    "method": "How it was taken: provisional_jdbc (routing's provisional snapshot through JDBC), transport (the "
              "producer's own, a gateway's, copied), or a route's snapshot method (qbc, jdbc, remote_query, volume, "
              "object_store): the plan's snapshot_by (routing_plan.snapshot_by), set by the table's size "
              "(Policy.snapshot_small_bytes 1 GiB, Policy.snapshot_big_bytes 10 TiB), by name "
              "(routing_decisions.override_snapshot_by), or by the run (one method for every table).",
    "status": "ok or failed (error says why); COMPLETED from a route, which records finished snapshots only.",
    "error": "Why it failed: the error's type and message; NULL when it didn't.",
    "snapshot_table": "The Delta table holding the snapshot (catalog.schema.table); NULL when it failed.",
    "position_kind": "The kind of position in position (lsn, binlog, scn, change_lsn, hlc, gateway_cursor, ...), as "
                     "_log_silver.kind.",
    "position": "The change-log position the snapshot is at: the log's events after it are applied over it. NULL or "
                "empty: a gateway's snapshot, which comes before every change its log holds.",
    "rows": "Rows in the snapshot; NULL when not counted.",
    "seconds": "Wall-clock seconds the snapshot took. From a route: the whole run of its method for all the tables "
               "taken with it, the same on each of their rows. NULL when not timed.",
    "introspection_run": "The introspection run (introspection_runs.run) whose statistics picked the table; NULL when "
                         "none did.",
    "bytes": "Bytes of the snapshot's rows in Delta (the snapshot table's size, compressed Parquet). A shared snapshot "
             "table holds every source's rows: its size is split across its sources by their share of its rows (an "
             "estimate). rows / seconds and bytes / seconds are the load's rate; when seconds is a whole run's (the "
             "same on each of its rows), the run's rate is its rows' sum over that seconds. NULL when not measured.",
}


def migrate(session, schema: str) -> list:
    """An existing snapshot_runs (made before a column was added: bytes) given the RUNS_COLUMNS it lacks, each with
    its comment, so the writers' INSERTs and the Runs page find them. The columns added ([] when none, or no table
    yet: ddl() makes it whole)."""
    from lfc_change_source.comments import column_sql, describe
    have = describe(session, f"{schema}.{RUNS}")
    if not have or not have["columns"]:
        return []
    cols = {c.lower() for c in have["columns"]}
    new = [(c, t) for c, t in RUNS_COLUMNS if c.lower() not in cols]
    if new:
        session.sql(f"ALTER TABLE {schema}.{RUNS} ADD COLUMNS ("
                    + ", ".join(column_sql(c, t, RUNS_COMMENTS[c]) for c, t in new) + ")").collect()
    return [c for c, _ in new]


def run_row(source: str, tbl: str, method: str, snapshot_table: str | None, *, status: str | None = "ok",
            error: str | None = None, position_kind: str | None = None, position: str | None = None,
            rows: int | None = None, seconds: float | None = None, nbytes: int | None = None) -> dict:
    """One snapshot_runs row by column name (record() writes it): a table's snapshot taken by method, with what it
    holds (its position and kind) and its rows, seconds and bytes when known. Every writer builds its rows here."""
    return {"source": source, "tbl": tbl, "method": method, "status": status, "error": error,
            "snapshot_table": snapshot_table, "position_kind": position_kind, "position": position, "rows": rows,
            "seconds": seconds, "bytes": nbytes}


def inserts(schema: str, rows: list) -> list:
    """INSERTs of snapshot_runs rows ({column: value}; at: current_timestamp() unless given), by column name, as few
    statements as fit a statement's size (a run's rows grow with tables x sources)."""
    from .rounds import _inserts
    names = [c for c, _ in RUNS_COLUMNS]
    vals = ["(" + ", ".join("current_timestamp()" if c == "at" and r.get("at") is None else _lit(r.get(c))
                            for c in names) + ")" for r in rows]
    return _inserts(f"INSERT INTO {schema}.{RUNS} ({', '.join(f'`{c}`' for c in names)}) VALUES ", vals)


def record(session, schema: str, rows: list) -> None:
    """snapshot_runs rows written (inserts()); an older table, made before a column was added, given it (migrate())
    once and written again."""
    qs = inserts(schema, rows)
    if not qs:
        return
    try:
        session.sql(qs[0]).collect()
    except Exception as x:  # noqa: BLE001 -- an older snapshot_runs: its missing columns added once
        if not any(c in str(x) for c, _ in RUNS_COLUMNS[-1:]) or not migrate(session, schema):
            raise
        session.sql(qs[0]).collect()
    for q in qs[1:]:
        session.sql(q).collect()


def ddl(schema: str) -> list:
    from lfc_change_source.comments import columns_sql, sq
    return [f"CREATE TABLE IF NOT EXISTS {schema}.{RUNS} ({columns_sql(RUNS_COLUMNS, RUNS_COMMENTS)}) "
            f"COMMENT '{sq(RUNS_COMMENT)}'"]


def pick(stats_doc: dict, max_bytes: int = SMALL_MAX_BYTES) -> tuple:
    """(picked, skipped): [(table, why)] each. A table gets a provisional snapshot only when its statistics say it is
    small: bytes known and at most max_bytes (a table with no statistics could take long, so none)."""
    picked, skipped = [], []
    for t in stats_doc.get("tables") or []:
        b = t.get("data_size_bytes")
        if b is None:
            skipped.append((t["name"], "no statistics of its size: no provisional snapshot"))
        elif b > max_bytes:
            skipped.append((t["name"], f"{b:,} bytes, over {max_bytes:,}: its snapshot waits for step 7"))
        else:
            picked.append((t["name"], f"{b:,} bytes, {t.get('row_count') or 0:,} rows: small, with statistics"))
    return picked, skipped


def keep_or_take(run: dict | None, logs: dict, changed: set | None = None) -> dict:
    """Step 7 for one table: {"keep": bool, "why"}. run: its snapshot_runs row (None: it has none); logs: {log: the
    first position it holds for the table} of the logs the table reads in the plan; changed: what the decisions
    changed for it since the snapshot ("schema", "method"). A snapshot is kept while some log the table reads still
    holds its position (a split overlaps, so it does)."""
    if not run or run.get("status") != "ok":
        return {"keep": False, "why": "no snapshot yet: take one"}
    for c in sorted(changed or ()):
        return {"keep": False, "why": f"its {c} changed since the snapshot: take a new one"}
    p = run.get("position")
    if p in (None, ""):   # a gateway's snapshot (SQL Server change tracking): before every change its log holds
        held = [log for log, first in logs.items() if first is not None]
        return ({"keep": True, "why": f"its snapshot comes before every change in {held[0]}"} if held else
                {"keep": False, "why": "no log the table reads has its changes yet: take a new one"})
    held = [log for log, first in logs.items() if first is not None and _le(first, p)]
    if held:
        return {"keep": True, "why": f"its position {p} is in {held[0]}: the log applies after it"}
    return {"keep": False, "why": f"no log the table reads holds its position {p} (trimmed or started later): take a new one"}


def _le(a, b) -> bool:
    """a <= b for two positions of one kind: numbers as numbers (an LSN, an SCN), else as text (a gateway's cursor,
    fixed width, ordered as text)."""
    a, b = str(a), str(b)
    return int(a) <= int(b) if a.lstrip("-").isdigit() and b.lstrip("-").isdigit() and len(a) < 19 else a <= b


def logs_of(plan: dict, shared_log: str) -> dict:
    """{log: [tables]} the plan sends each table's changes to: the shared log, or a log of its own (a chosen log, or
    the route's own: <shared>_<table>). The real change capture lands (a gateway) or splits (Debezium) by it."""
    out: dict = {}
    for t, p in sorted(plan["tables"].items()):
        r = p.get("route") or {}
        log = r.get("log") or "shared"
        name = shared_log if log == "shared" else (shared_log.rstrip("`") + f"_{t.split('~')[0]}`"
                                                   if log == "own" and shared_log.endswith("`")
                                                   else f"{shared_log}_{t}" if log == "own" else log)
        out.setdefault(name, []).append(t)
    return out
