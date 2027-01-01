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
snapshot's position is the row before its first change after it, and a key created after it has none (silver.at_position).

    from lfc_log_silver import history
    history.build_sql(table, "`<catalog>`.`silver`.`orders__history`", to)
    history.merge_sql(table, "`<catalog>`.`silver`.`orders__history`", after, to)
"""
from __future__ import annotations

# On the version bound (the source's by_version: a gateway round), the rows are read by commit version, from the log's
# start floored at each snapshot's cursor (floored), and a change past its key's newest kept point only (not_replayed):
# each key's versions are ordered by the cursor, as the sequence path orders them.
# ENDS: a history kept in two tables, <t>__history a view joining them (the same columns, the same rows):
# <t>__history_versions, each version's row and __START_AT, only ever appended to, and <t>__history_ends, each
# version's key, __START_AT and __END_AT, the table a round MERGEs. A round then reads and rewrites the narrow ends
# table's files, never the versions' rows (a MERGE's cost is the files holding its touched keys: with random updates,
# every file); readers pay the join. For a source without replays (replays_ns 0: a replay check reads the open
# version's whole row); the others keep one table. Set by the caller (zerobus_debezium --silver-history-ends); a
# schema keeps the form it was built with (a table isn't replaced by a view).
ENDS = False
VERSIONS_SUFFIX, ENDS_SUFFIX = "_versions", "_ends"
VERSIONS_COMMENT = ("lfc_log_silver: every version of one source table's rows (its <table>__history view joins this "
                    "and <table>__history_ends): __START_AT the change-log position the version began at, then the "
                    "row; only appended to.")
ENDS_COMMENT = ("lfc_log_silver: when each version of one source table's rows ended (its <table>__history view joins "
                "this and <table>__history_versions): the key, __START_AT and __END_AT (NULL: the current version; a "
                "delete ends it); MERGEd each round with the changed keys.")


def split(t) -> bool:
    """Whether a table's history is kept as versions and ends (ENDS, a keyed source without replays)."""
    return bool(ENDS and t.src.keys and not int(getattr(t.src, "replays_ns", 0) or 0))


def _part(target: str, suffix: str) -> str:
    """A history's part: its quoted name with `suffix` added (`c`.`s`.`t__history` -> `c`.`s`.`t__history_ends`)."""
    return target[:-1] + suffix + "`"


def _floor(t, after) -> str | None:
    """A literal every change after `after` is past (the least member position), None when a member has none (or
    a group's member is missing from `after`). None on the version bound (after is a version, and __START_AT a cursor)."""
    from lfc_change_source.cdc_log import TEXT
    if _bound(t):
        return None
    ps = list(after.values()) if isinstance(after, dict) else [after]
    if not ps or any(p is None for p in ps):
        return None
    if isinstance(after, dict) and any(m not in after for m in getattr(t.src, "members", {})):
        return None   # a member with no position (new to the group) reads from the log's start
    least = min(ps, key=(lambda p: p.value) if t.src.seq in TEXT else (lambda p: int(p.value)))
    return t.src.position_sql(least)


def _q(n: str) -> str:
    return "`" + n.replace("`", "``") + "`"


def _bound(t) -> bool:
    """Whether the source is read on the version bound (by commit version): its positions are versions, and its
    cursor (the change's _seq) orders the versions and guards them."""
    return bool(getattr(t.src, "by_version", False))


def _cursor_lit(t, p) -> str:
    """A cursor position (the source's own kind, as its _seq orders it) as a SQL literal: a snapshot's floor or start."""
    from lfc_change_source.cdc_log import TEXT
    return "'" + str(p.value).replace("'", "") + "'" if t.src.seq in TEXT else str(int(p.value))


def cursor_map(t, floors: dict) -> str | None:
    """SQL over a change row giving its member's cursor literal ({destination: Position}: silver._floors), NULL for a
    member not in floors; None when none is. A table group's rows are told apart by _source, a table's by its one
    destination's literal."""
    from lfc_change_source.group_log import SOURCE
    from .silver import _lit
    if not floors:
        return None
    if not hasattr(t.src, "members"):
        p = floors.get(t.src.destination)
        return _cursor_lit(t, p) if p is not None else None
    by = {d: s for s, d in t.src.members.items()}
    whens = " ".join(f"WHEN {_lit(by[d])} THEN {_cursor_lit(t, p)}" for d, p in floors.items() if d in by and p is not None)
    return f"CASE {_q(SOURCE)} {whens} END" if whens else None


def floored(t, sql: str) -> str:
    """The change rows (sql: _seq and, for a group, _source) above each snapshot's cursor (silver._floors). On the bound
    a read starts at the log's first version, so the changes the snapshot already holds are dropped here, on every round
    (a replay of one landed later must not start a version)."""
    from lfc_change_source.cdc_log import ordered
    from lfc_change_source.contract import SEQ
    from . import silver
    fl = cursor_map(t, silver._floors(t))
    if fl is None:
        return sql
    return (f"SELECT * FROM ({sql}) WHERE {fl} IS NULL OR "
            f"{ordered(t.src.seq, f'{SEQ}.v')} > {ordered(t.src.seq, fl)}")


def not_replayed(t, new: str, touched: str, into: str, known: str) -> str:
    """The change rows (new) past each touched key's newest kept point (the larger of its versions' __END_AT and
    __START_AT in `into`): on the bound a replay re-landed in a later version with an older cursor is not a version.
    An equal cursor stays (`_points` keeps one point per key and position)."""
    from lfc_change_source.cdc_log import ordered
    from lfc_change_source.contract import SEQ
    from .silver import KEY_EQ
    keys = [_q(k) for k in t.src.keys]
    on_h = " AND ".join(f"h.{k} {KEY_EQ} k.{k}" for k in keys)
    latest = (f"SELECT {', '.join('h.' + k for k in keys)}, max(coalesce(h.__END_AT, h.__START_AT)) AS _latest FROM {into} h "
              f"LEFT SEMI JOIN ({touched}) k ON {on_h}" + (f" WHERE {known}" if known else "")
              + f" GROUP BY {', '.join('h.' + k for k in keys)}")
    on_n = " AND ".join(f"n.{k} {KEY_EQ} l.{k}" for k in keys)
    return (f"SELECT n.* FROM ({new}) n LEFT JOIN ({latest}) l ON {on_n} WHERE l._latest IS NULL OR "
            f"{ordered(t.src.seq, f'n.{SEQ}.v')} >= {ordered(t.src.seq, 'l._latest')}")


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


def build_sql(t, target: str, to) -> str:
    """The history from the snapshot's rows and every change after its position up to `to`."""
    from lfc_change_source.cdc_log import TEXT
    from lfc_change_source.comments import sq
    from lfc_change_source.contract import OP, SEQ, UPSERT
    from .silver import COMMENT, at_position
    cols = ", ".join(_q(c) for c in t.src.columns)
    if _bound(t):   # the version bound: every change up to `to` from the log's start, above each snapshot's cursor
        if getattr(t.src, "before", False):
            raise ValueError(f"{t.src.destination}: a history from before images isn't on the version bound yet")
        changes = floored(t, f"SELECT {cols}, {OP}, {SEQ} FROM ({t.src.changes_sql(None, to)})")
    else:
        changes = f"SELECT {cols}, {OP}, {SEQ} FROM ({t.src.changes_sql(t.position, to)})"
    events = changes
    if t.snapshot_table:
        if _bound(t):   # the snapshot's rows start at its cursor (a version kind can't be one: silver.Table's position)
            from . import silver
            fl, none = cursor_map(t, silver._floors(t)), "''" if t.src.seq in TEXT else "-1"
            v = f"coalesce({fl}, {none})" if fl else none   # a member with no snapshot: before every change
        else:
            v = (t.src.position_sql(t.position) if t.position is not None else ("''" if t.src.seq in TEXT else "-1"))
        typed = ", ".join(f"CAST({_q(c)} AS {ty}) AS {_q(c)}" for c, ty in t.src.columns.items())
        events = (f"SELECT {typed}, '{UPSERT}' AS {OP}, named_struct('v', {v}, 'o', 0) AS {SEQ} FROM "
                  f"{at_position(t, t.snapshot_from)} UNION ALL {changes}")
    from .silver import KEY_EQ, cluster_by
    if not split(t):
        return (f"CREATE OR REPLACE TABLE {target} {cluster_by(t.src.keys)}COMMENT '{sq(COMMENT)}' AS SELECT {cols}, "
                "p AS __START_AT, e AS __END_AT "
                f"FROM ({_ended(t, _points(t, unreplayed(t, events)))})")
    # versions (__START_AT first: in a file's statistics, which a round's insert skips files by), then ends from the
    # versions' keys and the changes' deletes (narrow: only the keys read again), then the view
    tv, te = _part(target, VERSIONS_SUFFIX), _part(target, ENDS_SUFFIX)
    keys = ", ".join(_q(k) for k in t.src.keys)
    on = " AND ".join(f"v.{_q(k)} {KEY_EQ} e.{_q(k)}" for k in t.src.keys)
    pts = (f"SELECT {keys}, __START_AT AS p, 1 AS ver FROM {tv} UNION ALL SELECT {keys}, p, ver FROM "
           f"({_points(t, changes)}) WHERE ver = 0")
    return [(f"CREATE OR REPLACE TABLE {tv} COMMENT '{sq(VERSIONS_COMMENT)}' AS SELECT p AS __START_AT, {cols} FROM "
             f"({_points(t, events)}) WHERE ver = 1"),
            (f"CREATE OR REPLACE TABLE {te} {cluster_by(t.src.keys)}COMMENT '{sq(ENDS_COMMENT)}' AS SELECT {keys}, "
             f"p AS __START_AT, e AS __END_AT FROM ({_ended(t, pts)})"),
            (f"CREATE OR REPLACE VIEW {target} COMMENT '{sq(COMMENT)}' AS SELECT "
             f"{', '.join('v.' + _q(c) for c in t.src.columns)}, v.__START_AT, e.__END_AT FROM {tv} v JOIN {te} e ON "
             f"{on} AND v.__START_AT = e.__START_AT")]


def reads_after(t, after):
    """Where a round's read of the log starts: after its kept position, or for a late source (CdcLog.late) `late`
    below it, never below the snapshot's (silver.lookback). Not on the version bound: a replay there is dropped by its
    key's newest cursor (not_replayed), and a version can't be read back by `late` (a cursor is not a version)."""
    from . import silver
    late = silver.late_of(t.src) and after is not None and not _bound(t)
    return silver.lookback(t.src, after, t.position) if late else after


def merge_sql(t, target: str, after, to, known: str = "") -> str | list:
    """A round: the changes after `after` up to `to`, with each touched key's open version, into the history (with
    replays_ns, the touched keys' deletes in that window before `after` too, to tell a replayed delete). known: a
    condition on the target's key columns every touched key meets (key_filter_sql), on the open versions' scan and
    in ON: the warehouse skips the files it rules out (a superset of the touched keys: no match is lost). A split
    history (ENDS): two statements, run in order: the new versions inserted into its versions table (an insert-only
    MERGE, which a rerun after a failure doesn't repeat, reading only the files with a version past the round's least
    position), then the MERGE into its ends table (keys and positions only). A late source (CdcLog.late): the
    changes after the lookback below `after` (reads_after), with each touched key's versions still open there (not
    only the current one), so a late event lands between two versions and the one before it ends at it; a version
    already kept matches its own row and changes nothing."""
    from lfc_change_source.contract import DELETE, OP, SEQ, UPSERT
    from lfc_change_source.group_log import shifted

    from .silver import KEY_EQ as eq  # how a key matches (silver.KEY_EQ)
    keys = [_q(k) for k in t.src.keys]
    cols = ", ".join(_q(c) for c in t.src.columns)
    from .silver import late_of
    late = bool(late_of(t.src)) and after is not None and not _bound(t)   # a late source: read again from its lookback
    after = reads_after(t, after)
    new = f"SELECT {cols}, {OP}, {SEQ} FROM ({t.src.changes_sql(after, to)})"
    if _bound(t):   # the version bound: above each snapshot's cursor (floored); each key's own later changes only
        new = floored(t, new)
    touched = f"SELECT DISTINCT {', '.join(keys)} FROM ({new})"
    w = int(getattr(t.src, "replays_ns", 0) or 0)
    # each touched key's open version, as a version at its start (o 0: a new change at that position wins). Without
    # a replay window its other columns are never read (it matches its own row: only its __END_AT is set), so only
    # its key is: the scan reads the key columns, not every column of the touched files
    keyed = set(t.src.keys)
    parts = split(t)
    into = _part(target, ENDS_SUFFIX) if parts else target
    if _bound(t):
        new = not_replayed(t, new, touched, into, known)
    picks = [f"h.{_q(c)}" if w or c in keyed else f"CAST(NULL AS {ty}) AS {_q(c)}" for c, ty in t.src.columns.items()]
    lo = t.src.position_sql(after) if late else None   # over the row's own columns (a group's: by _source)
    versions = f"(SELECT * FROM {into} WHERE __END_AT IS NULL OR __END_AT > {lo})" if lo is not None else into
    opened = (f"SELECT {', '.join(picks)}, '{UPSERT}' AS {OP}, "
              f"named_struct('v', h.__START_AT, 'o', 0) AS {SEQ} FROM {versions} h LEFT SEMI JOIN ({touched}) k ON "
              f"{' AND '.join(f'h.{k} {eq} k.{k}' for k in keys)}" + ("" if lo is not None else " WHERE h.__END_AT IS NULL")
              + (f" {'WHERE' if lo is not None else 'AND'} {known}" if known else ""))
    prior = ""
    if w and after is not None:   # each member's window before its own position, for a group
        lo = shifted(after, -w)
        prior = (f"SELECT {cols}, {OP}, {SEQ} FROM ({t.src.changes_sql(lo, after)}) c LEFT SEMI JOIN ({touched}) k ON "
                 f"{' AND '.join(f'c.{k} {eq} k.{k}' for k in keys)}")
    s = _ended(t, _points(t, unreplayed(t, new, prior, opened)))
    on = " AND ".join(f"h.{k} {eq} s.{k}" for k in keys) + (f" AND {known}" if known else "")
    put = t.src.keys if parts else list(t.src.columns)
    merge = (f"MERGE INTO {into} h USING ({s}) s ON {on} AND h.__START_AT = s.p "
             "WHEN MATCHED AND NOT (h.__END_AT <=> s.e) THEN UPDATE SET h.__END_AT = s.e "
             f"WHEN NOT MATCHED THEN INSERT ({', '.join(_q(c) for c in put)}, __START_AT, __END_AT) "
             f"VALUES ({', '.join('s.' + _q(c) for c in put)}, s.p, s.e)")
    if not parts:
        return merge
    floor = _floor(t, after)
    von = (" AND ".join(f"v.{k} {eq} s.{k}" for k in keys) + " AND v.__START_AT = s.p"
           + (f" AND v.__START_AT > {floor}" if floor else ""))
    return [(f"MERGE INTO {_part(target, VERSIONS_SUFFIX)} v USING (SELECT {cols}, p FROM ({_points(t, new)}) "
             f"WHERE ver = 1) s ON {von} WHEN NOT MATCHED THEN INSERT (__START_AT, {cols}) "
             f"VALUES (s.p, {', '.join('s.' + _q(c) for c in t.src.columns)})"), merge]


def _round_trips(ty: str) -> bool:
    """A key type whose value, as text, casts back to itself (integers, STRING, DECIMAL); a timestamp's, a float's, a
    date's or a binary's may not, and its key then gets no literal filter."""
    t = ty.upper()
    return t in ("TINYINT", "SMALLINT", "INT", "INTEGER", "BIGINT", "LONG", "STRING") or t.startswith("DECIMAL")


def key_filter_sql(t, keys: list) -> str:
    """The condition a history's key columns meet for every touched key: each key column IN its touched values,
    typed as the source's (a superset of the touched tuples); "" for none, or a key type that doesn't round-trip
    as text (_round_trips)."""
    from .silver import _lit
    if not keys or not all(_round_trips(t.src.columns[c]) for c in t.src.keys):
        return ""
    parts = []
    for i, c in enumerate(t.src.keys):
        ty = t.src.columns[c]
        vals = sorted({k[i] for k in keys}, key=str)
        lits = [_lit(str(v)) if ty.upper() == "STRING" else f"CAST({_lit(str(v))} AS {ty})" for v in vals]
        parts.append(f"h.{_q(c)} IN ({', '.join(lits)})")
    return " AND ".join(parts)


def key_filters(session, tables: dict, after_of: dict, to, most: int, threads: int = 16) -> dict:
    """{table name: key_filter_sql} of the tables whose touched keys after their position up to `to` are at most
    `most` and none NULL (one DISTINCT read of each table's changes, `threads` at once); the others left out."""
    from concurrent.futures import ThreadPoolExecutor

    from lfc_change_source import tracing   # the round's context (its log slices) for each table's read

    def one(item):
        n, t = item
        keys = ", ".join(_q(k) for k in t.src.keys)
        q = f"SELECT DISTINCT {keys} FROM ({t.src.changes_sql(after_of[n], to)}) LIMIT {most + 1}"
        got = [tuple(r) for r in session.sql(q).collect()]
        ok = got and len(got) <= most and all(v is not None for k in got for v in k)
        return n, key_filter_sql(t, got) if ok else ""
    with ThreadPoolExecutor(max(1, min(threads, len(tables)))) as pool:
        return {n: f for n, f in pool.map(tracing.child(one), tables.items()) if f}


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
    """run()'s statements, {target name: SQL}, not run (kept: silver.positions() read already): silver_round.run runs them
    with the round's others. quiet: the history tables (<table>__history) silver.idle() found with no event past
    their kept position: no MERGE, their positions kept where they were (a build or rebuild still runs)."""
    from . import silver
    from .silver import SUFFIX
    kept = kept if kept is not None else silver.positions(session, schema)
    stmts = {}
    built = {n for n in tables if first or kept.get(n + SUFFIX, (None, None))[1] is None or n in rebuild}
    tables = {**tables, **silver.aligned(session, {n: tables[n] for n in built})}
    tables = {n: t for n, t in tables.items() if n in built or n + SUFFIX not in quiet}
    after_of = {n: silver._after(kept, n + SUFFIX, to) for n in tables}   # a group's: its member positions
    merging = {n: t for n, t in tables.items() if not (first or after_of[n] is None or n in rebuild)}
    reads = {n: reads_after(t, after_of[n]) for n, t in merging.items()}   # a late table's: from its lookback
    known = key_filters(session, merging, reads, to, silver.KEY_FILTER) if silver.KEY_FILTER and merging else {}
    for n, t in tables.items():
        target = silver._target(schema, n + SUFFIX)
        stmts[n + SUFFIX] = (merge_sql(t, target, after_of[n], to, known.get(n, "")) if n in merging else
                             build_sql(t, target, to))
    return stmts
