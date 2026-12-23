"""log_slice: a change log read once a round. A round's drift, idle check, shared, merge and history statements each
read the log from their own kept positions (a drift MERGE alone: a subquery a table, each reading every log file the
position can't rule out, which is all of them: the position is in the event's VARIANT, no file statistic). With a
slice, one statement first writes the events past every destination's floor (the least position any of the round's
readers is after) into a table of the silver schema, `_log_slice_<hash>`, and each read takes it instead of the log
when it holds every event the read wants (lfc_change_source cdc_log.read_from, set through cdc_log.SLICES for the
round; any other read, the log).

MODE (zerobus_debezium --silver-log-slice):
  ""         off: every read takes the log.
  "round"    the slice made anew each round from the whole log (one read of every log file a round, not one a read).
  "files"    the slice kept: one MERGE a round adds the events of the log files written since its last read (less
             MARGIN seconds: a file written before a read began can commit after it), drops those at or below their
             floor and keeps a marker row (destination '', operation 'lfc_slice': the read's time and floors). A file
             read again (the margin, a compaction's rewrite) adds nothing: an event is matched by its destination,
             operation, position, key, idempotency key and whole value. A destination new to the slice, or whose floor
             went back, is read from the whole log. The trade-off: a file that commits more than MARGIN after it was
             written is never read (the files are chosen by their write time, which the warehouse skips files by);
             a log with row tracking could choose them by commit version (_metadata.row_commit_version) exactly, if
             the warehouse skips files by it.

A floor is looked up by member (<member>.<schema>.<table>: the floor most of its destinations have, one map entry a member,
as silver's group reads do) and, for a destination behind it (a table no change moves), by destination (keyed).

    from lfc_log_silver import log_slice
    log_slice.MODE = "files"
    log_slice.update(session, tables, schema, kept, to)   # silver.run does this, and clear() after the round
"""
from __future__ import annotations

import hashlib
import json

MODE = ""
MODES = ("", "round", "files")
MARGIN = 600            # seconds before the last read's start a file written then is read again
PREFIX = "_log_slice_"
MARK = "lfc_slice"      # the marker row's operation
COMMENT = ("lfc_log_silver: this round's events of one change log past each destination's floor (the least position a "
           "round reads it after), read once a round instead of the log; operation lfc_slice: its marker row (the "
           "last read's time and floors), not an event. Rebuilt or MERGEd each round; safe to drop (the next round "
           "reads the whole log).")


def name(fq: str) -> str:
    """The slice table's name (in the silver schema) for log `fq`."""
    return PREFIX + hashlib.sha1(fq.encode()).hexdigest()[:10]


def readers(t, n: str, kept: dict) -> list:
    """The names in _log_silver whose kept positions a round reads table `t` (named n) after: its merge's (a shared
    member: its group's, which drift reads too once the group keeps one) and its history's."""
    from . import history
    from .silver import SHARED
    out = [n]
    if t.method == "shared":
        g = SHARED.format(group=t.group or "0")
        out = [g] + ([n] if kept.get(g, (None, None))[1] is None else [])
    if getattr(t, "history", False):
        out.append(n + history.SUFFIX)
    return out


def floors(tables: dict, kept: dict, to) -> dict:
    """{(log, kind): {destination: Position}}: each destination's least position a round's reader of it is after, of
    the merge and shared tables whose source a slice can serve (cdc_log.SLICED, keyed); a reader with none kept reads
    the log and sets no floor."""
    from lfc_change_source.cdc_log import SLICED, TEXT

    from .silver import _after
    out: dict = {}
    for n, t in tables.items():
        if t.method not in ("merge", "shared") or type(t.src) not in SLICED or not t.src.keys:
            continue
        lo = out.setdefault((t.src.fq, t.src.seq), {})
        for r in readers(t, n, kept):
            after = _after(kept, r, to)
            if after is None:
                continue
            for d, p in t.src.starts(after):
                if p is None:
                    continue
                if d not in lo or (p.value < lo[d].value if t.src.seq in TEXT else int(p.value) < int(lo[d].value)):
                    lo[d] = p
    return {k: v for k, v in out.items() if v}


def _members(tables: dict, fq: str) -> dict:
    """{destination: its member} of the log's tables: a table group's member, or a source's name."""
    out = {}
    for t in tables.values():
        if getattr(t.src, "fq", None) != fq:
            continue
        if hasattr(t.src, "members"):
            out.update({d: s for s, d in t.src.members.items()})
        elif getattr(t.src, "name", None):
            out[t.src.destination] = t.src.name
    return out


def _less(kind: str, a, b) -> bool:
    return str(a) < str(b) if kind in _text() else int(a) < int(b)


def keyed(lo: dict, members: dict, kind: str) -> dict:
    """The floors as the slice's SQL looks them up: {"by": the member's SQL from destination, "m": {member: its
    floor}, "d": {destination: its own floor}, "of": {destination: its member}, "held": {destination: the floor the
    slice holds it from}, "sig": {member: its destinations' signature}}. By member when every destination is
    <member>.<rest> with the members alike in dots: a member's floor the one most of its destinations have (the
    later of those tied), a destination behind it its own in "d" (a table no change moves: its position stays, and
    has no events to hold); else every destination its own member (by "destination"). The signature tells a member
    whose destinations changed (a table new to it: its events before the last read aren't in the slice)."""
    from collections import Counter
    ms = {d: members.get(d) for d in lo}
    dots = {m.count(".") for m in ms.values() if m}
    if not (all(m and d.startswith(m + ".") for d, m in ms.items()) and len(dots) == 1):
        ms = {d: d for d in lo}
        by = "destination"
    else:
        by = f"substring_index(destination, '.', {dots.pop() + 1})"
    of: dict = {}
    for d in lo:
        of.setdefault(ms[d], []).append(d)
    mv, dv = {}, {}
    for m, ds in of.items():
        n = Counter(lo[d].value for d in ds)
        top = max(n.values())
        mv[m] = max((v for v, c in n.items() if c == top), key=lambda v: v if kind in _text() else int(v))
        dv.update({d: lo[d].value for d in ds if _less(kind, lo[d].value, mv[m])})
    held = {d: dv.get(d, mv[ms[d]]) for d in lo}
    return {"by": by, "m": mv, "d": dv, "of": ms, "held": held, "sig": {m: _sig(ds) for m, ds in of.items()}}


def _text() -> set:
    from lfc_change_source.cdc_log import TEXT
    return TEXT


def _sig(dests: list) -> str:
    return hashlib.sha1(",".join(sorted(dests)).encode()).hexdigest()[:12]


def _lookup(kind: str, key: str, values: dict, alias: str = "") -> str | None:
    """SQL: a constant map lookup of `key` (an expression over destination) in values (NULL: none); None for none."""
    from .silver import _lit
    if not values:
        return None
    kv = ", ".join(f"{_lit(k)}, {_lit(v) if kind in _text() else int(v)}" for k, v in values.items())
    return f"try_element_at(map({kv}), {key.replace('destination', alias + 'destination')})"


def bound(kind: str, f: dict, members=None, alias: str = "") -> str:
    """SQL: an event's floor (NULL: none): the lesser of its member's and its destination's own (least() skips a
    NULL); members: only these members' (and their destinations')."""
    mv = f["m"] if members is None else {m: v for m, v in f["m"].items() if m in members}
    dv = f["d"] if members is None else {d: v for d, v in f["d"].items() if f["of"][d] in members}
    parts = [x for x in (_lookup(kind, f["by"], mv, alias), _lookup(kind, "destination", dv, alias)) if x]
    return parts[0] if len(parts) == 1 else f"least({', '.join(parts)})"


def _seq(kind: str, alias: str = "") -> str:
    from lfc_change_source.cdc_log import SEQUENCES
    return SEQUENCES[kind].replace("value:", f"{alias}value:")


def round_sql(fq: str, kind: str, target: str, f: dict) -> str:
    """MODE round: the slice made anew from the whole log, every event past its floor (keyed's f)."""
    from lfc_change_source.cdc_log import EVENT

    from .silver import _lit
    return (f"CREATE OR REPLACE TABLE {target} CLUSTER BY (destination) COMMENT {_lit(COMMENT)} AS SELECT * FROM {fq} "
            f"WHERE {EVENT} AND {_seq(kind)} > {bound(kind, f)}")


def marker(text: str | None) -> tuple:
    """(read time text or None, {"m": {member: [floor, signature]}, "d": {destination: floor}}) from a marker's value
    (JSON text; None: no slice yet)."""
    if not text:
        return None, {}
    v = json.loads(text)
    return v.get("read_at"), v.get("floors") or {}


def held_on(kind: str, f: dict, was: dict) -> set:
    """The members the slice goes on holding from its last read (keyed's f, the marker's floors): the same
    destinations, and none of their floors gone back. The others are read from the whole log."""
    wm, wd = was.get("m") or {}, was.get("d") or {}
    out = set()
    for m in f["m"]:
        if m not in wm or wm[m][1] != f["sig"][m]:
            continue
        ds = [d for d, x in f["of"].items() if x == m]
        if all(not _less(kind, f["held"][d], wd.get(d, wm[m][0])) for d in ds):
            out.add(m)
    return out


def files_sql(fq: str, kind: str, target: str, f: dict, old: tuple, columns: dict) -> str:
    """MODE files: one MERGE into the slice: the events past their floors (keyed's f) of the log's files written
    since its last read (less MARGIN), of the whole log for a member it doesn't go on holding (held_on: new, its
    destinations changed, a floor gone back); the events at or below their floor dropped; the marker set to this
    read's time (its start) and floors. columns: the log's {column: SQL type}, in order (the marker's row)."""
    from lfc_change_source.cdc_log import EVENT

    from .silver import _lit
    at, was = old
    inc = held_on(kind, f, was) if at else set()
    fresh = set(f["m"]) - inc
    seq = _seq(kind)
    parts = []
    if inc:
        parts.append(f"SELECT * FROM {fq} WHERE _metadata.file_modification_time >= TIMESTAMP {_lit(at)} - "
                     f"INTERVAL {int(MARGIN)} SECONDS AND {EVENT} AND {seq} > {bound(kind, f, inc)}")
    if fresh:
        parts.append(f"SELECT * FROM {fq} WHERE {EVENT} AND {seq} > {bound(kind, f, fresh)}")
    idem = ", idempotency_key" if "idempotency_key" in columns else ""
    # an event's identity: its destination, operation, position, key (idempotency key) and its whole value, so two
    # events alike in all the rest are two; one written twice (a file read again) is one
    events = (f"SELECT * FROM ({' UNION ALL '.join(parts)}) QUALIFY ROW_NUMBER() OVER (PARTITION BY destination, "
              f"operation, {seq}, key::STRING{idem}, md5(to_json(value)) ORDER BY destination) = 1")
    floors = json.dumps({"m": {m: [str(v), f["sig"][m]] for m, v in f["m"].items()},
                         "d": {d: str(v) for d, v in f["d"].items()}}, separators=(",", ":"))
    mark = {"destination": "''", "operation": _lit(MARK),
            "value": f"parse_json(concat('{{\"read_at\":\"', CAST(current_timestamp() AS STRING), '\",\"floors\":', "
                     f"{_lit(floors)}, '}}'))"}
    row = ", ".join(f"{mark.get(c) or f'CAST(NULL AS {ty})'} AS `{c}`" for c, ty in columns.items())
    on = (f"s.destination = n.destination AND s.operation = n.operation AND {_seq(kind, 's.')} <=> {_seq(kind, 'n.')} "
          "AND s.key::STRING <=> n.key::STRING" + (" AND s.idempotency_key <=> n.idempotency_key" if idem else "") +
          f" AND (n.operation = {_lit(MARK)} OR md5(to_json(s.value)) = md5(to_json(n.value)))")   # the marker: by place
    keep = f"coalesce({_seq(kind, 's.')} > {bound(kind, f, None, 's.')}, false)"
    return (f"MERGE INTO {target} s USING ({events} UNION ALL SELECT {row}) n ON {on} "
            f"WHEN MATCHED AND s.operation = {_lit(MARK)} THEN UPDATE SET s.value = n.value "
            "WHEN NOT MATCHED THEN INSERT * "
            f"WHEN NOT MATCHED BY SOURCE AND NOT {keep} THEN DELETE")


def _columns(session, fq: str) -> dict:
    """The log's {column: SQL type}, in order (DESCRIBE's rows up to its partition section)."""
    out = {}
    for r in session.sql(f"DESCRIBE TABLE {fq}").collect():
        if not r[0] or r[0].startswith("#"):
            break
        out[r[0]] = r[1]
    return out


def update(session, tables: dict, schema: str, kept: dict, to) -> dict:
    """The round's slices written (MODE) and set for its reads (cdc_log.SLICES): {log: slice table}. A log whose
    slice fails is read as it is this round (its error printed); with MODE files its slice stays as it was (one
    MERGE), so the next round's MERGE goes on from it."""
    from lfc_change_source import cdc_log

    from .silver import _lit, _target
    clear()
    if not MODE:
        return {}
    if MODE not in MODES:
        raise ValueError(f"log_slice.MODE {MODE!r}: one of {', '.join(repr(m) for m in MODES)}")
    out = {}
    got = floors(tables, kept, to)
    kinds: dict = {}
    for fq, kind in got:
        kinds.setdefault(fq, set()).add(kind)
    for (fq, kind), lo in got.items():
        if len(kinds[fq]) > 1:   # one slice a log (name, SLICES): a log of two position kinds is read as it is
            print(f"log_slice: {fq}: not sliced, its readers' positions are of {len(kinds[fq])} kinds "
                  f"({', '.join(sorted(kinds[fq]))})", flush=True)
            continue
        target = _target(schema, name(fq))
        f = keyed(lo, _members(tables, fq), kind)
        try:
            if MODE == "round":
                session.sql(round_sql(fq, kind, target, f)).collect()
            else:
                cols = _columns(session, fq)
                have = session.sql(f"SHOW TABLES IN {schema} LIKE '{name(fq)}'").collect()
                if not have:
                    session.sql(f"CREATE TABLE {target} CLUSTER BY (destination) COMMENT {_lit(COMMENT)} AS "
                                f"SELECT * FROM {fq} WHERE false").collect()
                rows = [] if not have else session.sql(
                    f"SELECT value::STRING FROM {target} WHERE destination = '' AND operation = '{MARK}'").collect()
                session.sql(files_sql(fq, kind, target, f, marker(rows[0][0] if rows else None),
                                      cols)).collect()
        except Exception as e:  # noqa: BLE001 -- any failure: the log, as it is, this round (printed)
            print(f"log_slice: {fq}: not sliced this round ({str(e)[:300]})", flush=True)
            continue
        cdc_log.SLICES[fq] = (target, kind, f["held"])
        out[fq] = target
    return out


def clear() -> None:
    """No read takes a slice (after the round: a read past its `to` would miss the events landed since)."""
    from lfc_change_source import cdc_log
    cdc_log.SLICES.clear()
