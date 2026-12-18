"""history: a keyed table's every version (SCD type 2) in <table>__history: its columns, __START_AT (the version's
position) and __END_AT (its key's next point: the next version or a delete; at one position a delete first; NULL while
current), as AUTO CDC's SCD type 2 keeps them. Built from the snapshot's rows
(starting at the snapshot's position) and every change after; then each round one MERGE: the new versions inserted,
and the key's open version and each new one ended at the next point. Only open rows change, so history kept before a
checkpoint's trim stays. A change replayed at one position (same key, position and operation) counts once. A source
whose positions are when its producer sent each event (replays_ns, CockroachDB's ts_ns) gets a restart's replays under
new positions: unreplayed() drops them from the versions (a delete within that window after one of its key's, then a
version the same as its key's point before it). A replay snapshot (read after its position) holds a key changed
since at its later value; with a source whose events carry before images (src.before), the key's version at the
snapshot's position is the row before its first change after it, and a key created after it has none (at_position).

    from lfc_log_silver import history
    history.build_sql(table, "`<catalog>`.`silver`.`orders__history`", to)
    history.merge_sql(table, "`<catalog>`.`silver`.`orders__history`", after, to)
"""
from __future__ import annotations

SUFFIX = "__history"   # a double underscore (as __START_AT): a source table named <t>_history keeps its own name
# a history table's comment, what Genie reads: given in its CREATE (a REPLACE drops one), and at dashboard deploy
COMMENT = ("lfc_log_silver: the SCD type 2 history of one source table (the silver table of this name without "
           "__history): one row per version of each key, __START_AT the change-log position the version began at, "
           "__END_AT the one it ended at (NULL: the current version; a delete ends it). Built from the table's snapshot "
           "and the log, then MERGEd each round with the changed keys; routing_plan.history says which tables keep "
           "one (a key that isn't the whole row).")


def _q(n: str) -> str:
    return "`" + n.replace("`", "``") + "`"


def _points(t, events: str) -> str:
    """The key's points from events (columns, _op, _seq): p its position, ver 1 a version (one a key and position),
    0 a delete (one a key and position)."""
    from lfc_change_source.contract import DELETE, OP, SEQ
    keys = ", ".join(_q(k) for k in t.src.keys)
    cols = ", ".join(_q(c) for c in t.src.columns)
    return (f"SELECT {cols}, {SEQ}.v AS p, CASE WHEN {OP} = '{DELETE}' THEN 0 ELSE 1 END AS ver FROM ({events}) "
            f"QUALIFY ROW_NUMBER() OVER (PARTITION BY {keys}, {SEQ}.v, {OP} = '{DELETE}' ORDER BY {SEQ}.o DESC) = 1")


def unreplayed(t, events: str, prior: str = "", opened: str = "") -> str:
    """events (columns, _op, _seq) without a producer's replays, for a source whose positions are when it sent each
    event (src.replays_ns > 0: a restart re-sends the events after its offset, in order, under new positions within
    that many): a delete whose key had a delete in the window before it (in events or prior, the key's events before
    them, for context only), then a version the same row as its key's point before it with no delete between (a
    restart's copy, or an update that changed nothing: one version). A second real delete of a key within the window
    is taken for a replay too, and so is a version back to an earlier row of its key within the window (A, B, A),
    as the shell route's MERGE job did. opened (a merge's open versions) is always kept and only orders the others. events as
    they are (opened added) when replays_ns is 0."""
    from lfc_change_source.contract import DELETE, OP, SEQ
    w = int(getattr(t.src, "replays_ns", 0) or 0)
    if not w:
        return f"{opened} UNION ALL {events}" if opened else events
    keys = ", ".join(_q(k) for k in t.src.keys)
    cols = ", ".join(_q(c) for c in t.src.columns)
    order = f"PARTITION BY {keys} ORDER BY {SEQ}.v, {SEQ}.o"
    both = f"SELECT {cols}, {OP}, {SEQ}, 0 AS _ctx FROM ({events})" + (
        f" UNION ALL SELECT {cols}, {OP}, {SEQ}, 1 AS _ctx FROM ({prior})" if prior else "") + (
        f" UNION ALL SELECT {cols}, {OP}, {SEQ}, 2 AS _ctx FROM ({opened})" if opened else "")
    dels = (f"SELECT * FROM (SELECT *, max(CASE WHEN {OP} = '{DELETE}' THEN {SEQ}.v END) OVER ({order} ROWS BETWEEN "
            f"UNBOUNDED PRECEDING AND 1 PRECEDING) AS _pd FROM ({both})) WHERE NOT ({OP} = '{DELETE}' "
            f"AND _pd IS NOT NULL AND _pd >= {SEQ}.v - {w})")
    img = f"to_json(struct({cols}))"
    same = (f"PARTITION BY {keys}, {OP} = '{DELETE}', {img} ORDER BY {SEQ}.v, {SEQ}.o ROWS BETWEEN UNBOUNDED "
            "PRECEDING AND 1 PRECEDING")
    return (f"SELECT {cols}, {OP}, {SEQ} FROM (SELECT *, LAG({OP}) OVER ({order}) AS _lo, max({SEQ}.v) OVER ({same}) "
            f"AS _pi FROM ({dels})) WHERE _ctx = 2 OR _ctx = 0 AND NOT ({OP} <> '{DELETE}' AND _lo IS NOT NULL AND _lo <> '{DELETE}' "
            f"AND _pi IS NOT NULL AND _pi < {SEQ}.v AND _pi >= {SEQ}.v - {w})")


def _ended(t, points: str) -> str:
    """Each version with __END_AT: the next point of its key."""
    keys = ", ".join(_q(k) for k in t.src.keys)
    return (f"SELECT * FROM (SELECT *, LEAD(p) OVER (PARTITION BY {keys} ORDER BY p, ver) AS e FROM ({points})) "
            "WHERE ver = 1")


def at_position(t, snapshot: str) -> str:
    """The snapshot (a table or a parenthesized query, its columns) as of its position, the same kind of FROM item:
    where the source's events carry before images (src.before), a key whose first change after the position (in any
    round: the read may come after this build's `to`) says its row then (the row before it, or none for a create)
    takes that instead of the snapshot's; else the snapshot. One join of the snapshot, typed as the source's columns,
    with each key's first change. The versions at T are fixed at the first build (a merge doesn't redo them): build
    once the log holds every change up to the read (as the runs do: the read follows a round whose events arrived)."""
    if not (getattr(t.src, "before", False) and t.position is not None and t.src.keys
            and not getattr(t.src, "whole_row", False)):
        return snapshot
    keys = [_q(k) for k in t.src.keys]
    typed = ", ".join(f"CAST({_q(c)} AS {ty}) AS {_q(c)}" for c, ty in t.src.columns.items())
    pick = ", ".join(f"CASE WHEN b._was = 1 THEN b.{_q(c)} ELSE s.{_q(c)} END AS {_q(c)}" for c in t.src.columns)
    on = " AND ".join(f"s.{k} <=> b.{k}" for k in keys)
    return (f"(SELECT {pick} FROM (SELECT {typed}, 1 AS _in FROM {snapshot}) s FULL JOIN "
            f"(SELECT * FROM ({t.src.before_sql(t.position, None)}) WHERE _was IS NOT NULL) b ON {on} "
            "WHERE b._was = 1 OR b._was IS NULL AND s._in = 1)")


def build_sql(t, target: str, to) -> str:
    """The history from the snapshot's rows and every change after its position up to `to`."""
    from lfc_change_source.cdc_log import TEXT
    from lfc_change_source.comments import sq
    from lfc_change_source.contract import OP, SEQ, UPSERT
    cols = ", ".join(_q(c) for c in t.src.columns)
    changes = f"SELECT {cols}, {OP}, {SEQ} FROM ({t.src.changes_sql(t.position, to)})"
    events = changes
    if t.snapshot_table:
        v = (t.src.position_sql(t.position) if t.position is not None else ("''" if t.src.seq in TEXT else "-1"))
        typed = ", ".join(f"CAST({_q(c)} AS {ty}) AS {_q(c)}" for c, ty in t.src.columns.items())
        events = (f"SELECT {typed}, '{UPSERT}' AS {OP}, named_struct('v', {v}, 'o', 0) AS {SEQ} FROM "
                  f"{at_position(t, t.snapshot_from)} UNION ALL {changes}")
    return (f"CREATE OR REPLACE TABLE {target} COMMENT '{sq(COMMENT)}' AS SELECT {cols}, "
            "p AS __START_AT, e AS __END_AT "
            f"FROM ({_ended(t, _points(t, unreplayed(t, events)))})")


def merge_sql(t, target: str, after, to) -> str:
    """A round: the changes after `after` up to `to`, with each touched key's open version, into the history (with
    replays_ns, the touched keys' deletes in that window before `after` too, to tell a replayed delete)."""
    from lfc_change_source.contract import DELETE, OP, SEQ, UPSERT
    from lfc_change_source.group_log import shifted
    keys = [_q(k) for k in t.src.keys]
    cols = ", ".join(_q(c) for c in t.src.columns)
    new = f"SELECT {cols}, {OP}, {SEQ} FROM ({t.src.changes_sql(after, to)})"
    touched = f"SELECT DISTINCT {', '.join(keys)} FROM ({new})"
    # each touched key's open version, as a version at its start (o 0: a new change at that position wins)
    opened = (f"SELECT {', '.join('h.' + _q(c) for c in t.src.columns)}, '{UPSERT}' AS {OP}, "
              f"named_struct('v', h.__START_AT, 'o', 0) AS {SEQ} FROM {target} h LEFT SEMI JOIN ({touched}) k ON "
              f"{' AND '.join(f'h.{k} <=> k.{k}' for k in keys)} WHERE h.__END_AT IS NULL")
    w = int(getattr(t.src, "replays_ns", 0) or 0)
    prior = ""
    if w and after is not None:   # each member's window before its own position, for a group
        lo = shifted(after, -w)
        prior = (f"SELECT {cols}, {OP}, {SEQ} FROM ({t.src.changes_sql(lo, after)}) c LEFT SEMI JOIN ({touched}) k ON "
                 f"{' AND '.join(f'c.{k} <=> k.{k}' for k in keys)}")
    s = _ended(t, _points(t, unreplayed(t, new, prior, opened)))
    on = " AND ".join(f"h.{k} <=> s.{k}" for k in keys)
    return (f"MERGE INTO {target} h USING ({s}) s ON {on} AND h.__START_AT = s.p "
            "WHEN MATCHED AND NOT (h.__END_AT <=> s.e) THEN UPDATE SET h.__END_AT = s.e "
            f"WHEN NOT MATCHED THEN INSERT ({cols}, __START_AT, __END_AT) "
            f"VALUES ({', '.join('s.' + _q(c) for c in t.src.columns)}, s.p, s.e)")


def run(session, tables: dict, schema: str, to, threads: int = 16, first: bool = False, rebuild=()) -> dict:
    """Each table's history built (first, not built yet, or in `rebuild`: its columns changed) or merged from its kept
    position, kept at `to`. A new snapshot with the same columns merges: a rebuild would lose the versions before
    the snapshot once the log is trimmed. {name: (rows, seconds)}."""
    from . import silver
    done = silver._each(session, statements(session, tables, schema, to, first, rebuild), threads)
    silver._save(session, schema, [(n, *silver._at(to), r, s) for n, (r, s) in done.items()])
    return done


def statements(session, tables: dict, schema: str, to, first: bool = False, rebuild=(), kept: dict | None = None,
               quiet=()) -> dict:
    """run()'s statements, {target name: SQL}, not run (kept: silver.positions() read already): silver.run runs them
    with the round's others. quiet: the history tables (<table>__history) silver.idle() found with no event past
    their kept position: no MERGE, their positions kept where they were (a build or rebuild still runs)."""
    from . import silver
    kept = kept if kept is not None else silver.positions(session, schema)
    stmts = {}
    built = {n for n in tables if first or kept.get(n + SUFFIX, (None, None))[1] is None or n in rebuild}
    tables = {**tables, **silver.aligned(session, {n: tables[n] for n in built})}
    tables = {n: t for n, t in tables.items() if n in built or n + SUFFIX not in quiet}
    for n, t in tables.items():
        target = silver._target(schema, n + SUFFIX)
        after = silver._after(kept, n + SUFFIX, to)   # a group's: its member positions
        stmts[n + SUFFIX] = (build_sql(t, target, to) if first or after is None or n in rebuild else
                             merge_sql(t, target, after, to))
    return stmts
