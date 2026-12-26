"""iw_append: an ingestion-workbench append sink (write_mode append) as a change source. IW appends a table's seed as
snapshot rows (__change_op S) and each read's changes as change rows (I, U, D, and for a keyless CDC table B: an
update's row before) with __change_version (CT's commit version, or CDC's operation LSN as a number) and __run_id
(the IW run that wrote them). This lands those rows into the shared change log in its Debezium shape, so a CdcLog
reads them like any other transport, and copies the seed into a snapshot table of its own:

  destination   the name given (<source>.<schema>.<table>)
  operation     create (I), update (U), delete (D); a keyless table's B row is folded into its update as value:before
  key           the primary key's columns by name (NULL for a keyless table)
  value         after (the row, NULL on a delete), before (a keyless table's row before an update or delete), source:
                iw_run and iw_seq (the position: __run_id then __change_version, fixed-width text)
  gateway       the landing name given; file NULL

Positions are kind iw_seq: one key's rows order by (__run_id, __change_version). A seed's rows and the changes read
after it are always written by different runs, and a CDC change can commit after the seed's position with an
operation LSN below it, so the run comes first. The snapshot's position is its run's end: every later run's rows
sort after it.

    from lfc_change_source import iw_append
    pos = iw_append.snapshot(session, "`c`.`iw`.`orders`", "`c`.`snap`.`orders`", ["id", "total"])
    iw_append.land(session, "`c`.`iw`.`orders`", log, "iw1.s.orders", ["id"], ["id", "total"], "iw1")
    src = CdcLog("iw1", log, "orders", "iw1.s.orders", ["id"], {"id": "INT", "total": "DECIMAL(12,2)"}, seq="iw_seq",
                 capture="ct")

What it gives up: a reseed (IW appends a new set of S rows) isn't landed as deletes of the keys the new seed lacks:
take a new snapshot (snapshot() again) and rebuild silver from it. Values land as their Delta types inside the
VARIANT, not in Debezium's encodings, so a column CdcLog decodes from Debezium's (a date as days, a timestamp as
epoch units) needs a caller's exprs.
"""
from __future__ import annotations

from .contract import Position, quote

KIND = "iw_seq"
OP, VERSION, RUN = "__change_op", "__change_version", "__run_id"
RUN_WIDTH, VERSION_WIDTH = 20, 40


def seq_sql(run: str = RUN, version: str = VERSION) -> str:
    """A row's position as fixed-width text: its run, then its version (text order is (run, version) order)."""
    return (f"concat(lpad(CAST({run} AS STRING), {RUN_WIDTH}, '0'), "
            f"lpad(CAST(CAST({version} AS DECIMAL(38,0)) AS STRING), {VERSION_WIDTH}, '0'))")


def run_end(run: int) -> Position:
    """The position after every row of run `run` (before every row of a later one)."""
    return Position(KIND, str(int(run)).zfill(RUN_WIDTH) + "9" * VERSION_WIDTH)


def _lit(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def snapshot(session, sink: str, into: str, columns: list[str]) -> Position:
    """The sink's newest seed (its S rows of the last run that wrote any) into the table `into`; its position."""
    cols = ", ".join(quote(c) for c in columns)
    rows = session.sql(f"SELECT max({RUN}) FROM {sink} WHERE {OP} = 'S'").collect()
    run = rows[0][0]
    if run is None:
        raise ValueError(f"{sink}: no snapshot rows (operation S): the table isn't seeded yet")
    session.sql(f"CREATE OR REPLACE TABLE {into} AS SELECT {cols} FROM {sink} WHERE {OP} = 'S' AND {RUN} = {int(run)}")
    return run_end(run)


def land_sql(sink: str, log: str, destination: str, keys: list[str], columns: list[str], name: str,
             after: Position) -> str:
    """The INSERT that lands the sink's change rows of the runs after `after` (and not landed yet) into the log."""
    row = lambda alias: "named_struct(" + ", ".join(f"{_lit(c)}, {alias}.{quote(c)}" for c in columns) + ")"  # noqa: E731
    key = ("to_variant_object(named_struct(" + ", ".join(f"{_lit(k)}, c.{quote(k)}" for k in keys) + "))"
           if keys else "CAST(NULL AS VARIANT)")
    if keys:
        before = "CAST(NULL AS STRUCT<x: INT>)"
        joined = f"{sink} c"
    else:   # a keyless table: an update's B row (same run and operation LSN) is its row before; a delete's row too
        before = f"CASE WHEN c.{OP} = 'D' THEN {row('c')} WHEN c.{OP} = 'U' THEN {row('b')} END"
        joined = (f"{sink} c LEFT JOIN (SELECT * FROM {sink} WHERE {OP} = 'B') b ON b.{RUN} = c.{RUN} "
                  f"AND floor(b.{VERSION} / 4) = floor(c.{VERSION} / 4)")
    landed = (f"(SELECT max(value:source:iw_run::BIGINT) FROM {log} WHERE destination = {_lit(destination)} "
              f"AND gateway = {_lit(name)})")
    floor = int(after.value[:RUN_WIDTH])
    return (f"INSERT INTO {log} (destination, operation, key, value, gateway, file) "
            f"SELECT {_lit(destination)}, CASE c.{OP} WHEN 'I' THEN 'create' WHEN 'U' THEN 'update' ELSE 'delete' END, "
            f"{key}, to_variant_object(named_struct('after', CASE WHEN c.{OP} <> 'D' THEN {row('c')} END, "
            f"'before', {before}, 'source', named_struct('iw_run', c.{RUN}, 'iw_seq', {seq_sql('c.' + RUN, 'c.' + VERSION)}))), "
            f"{_lit(name)}, CAST(NULL AS STRING) FROM {joined} "
            f"WHERE c.{OP} IN ('I', 'U', 'D') AND c.{RUN} > greatest({floor}, coalesce({landed}, 0))")


def land(session, sink: str, log: str, destination: str, keys: list[str], columns: list[str], name: str,
         after: Position) -> int | None:
    """Land the sink's change rows of the runs after `after` not landed yet (each run once, by the newest iw_run the
    log holds for the destination and name); the rows added."""
    rows = session.sql(land_sql(sink, log, destination, keys, columns, name, after)).collect()
    try:
        return int(rows[0][0]) if rows and rows[0] else None
    except (TypeError, ValueError, IndexError):
        return None
