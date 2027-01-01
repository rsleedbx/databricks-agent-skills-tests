"""silver_round: one silver round for every table of a schema at a position, each kept by its silver method (silver's
specs): the first round builds them (views, merged tables and their history, shared groups), a round after it merges,
appends or rebuilds them, with their versions and drift. Its steps are silver's helpers (silver.py holds the tables'
SQL and state); this module is the one that calls them in order, so silver, history and log_slice never import each
other. Callers: flowthrough.step, planned.run, lfc_gateway_control's scale.silver_run.

    from lfc_log_silver import silver_round
    tables = {"orders": silver.Table(src, "merge")}
    silver_round.run(session, tables, "`<catalog>`.`silver`", to, first=True)   # views created, merged tables built
    silver_round.run(session, tables, "`<catalog>`.`silver`", to)                # a round
"""
from __future__ import annotations

import time

from .silver import (
    DRIFT, DRIFT_CHUNK, METHODS, SHARED, STATE, SUFFIX, _advance, _at, _drop_kind, _drop_tables, _each, _groups, _save,
    _target, appended, apply_shared, apply_statements, build, build_shared, cell_targets, drift_found, drift_merge,
    ensure_drift, ensure_state, idle, method_changed, objects, positions, renewed, schema_changed, shared_view_sql,
    snapshots, state, views)


def run(session, tables: dict, schema: str, to, threads: int = 16, first: bool = False,
        source_columns: dict | None = None) -> dict:
    """_round(), its log slices (log_slice.MODE) read for it and cleared after it."""
    from . import log_slice
    try:
        return _round(session, tables, schema, to, threads, first, source_columns)
    finally:
        log_slice.clear()


def _round(session, tables: dict, schema: str, to, threads: int = 16, first: bool = False,
           source_columns: dict | None = None) -> dict:
    """One round for every table by its method: shared groups built (with their views) on the first round, one MERGE
    a group after it; views created on the first round (and again after a schema change); merged tables built on the
    first round, merged after it (only_changed: only those with events past their position; rebuilt from the log
    after a schema change or a newer snapshot); auto_cdc tables left to their pipelines. {method: {"tables": n, "done": n, "seconds": s}} (shared: "done" counts groups)."""
    from lfc_change_source import tracing
    objs = objects(session, schema)   # one query: silver's columns and kinds, and the state tables'
    if STATE.lower() not in objs or "snapshot_table" not in objs[STATE.lower()]["columns"]:
        ensure_state(session, schema)
    st = state(session, schema)       # one read a round: every kept position and snapshot table
    kept = positions(session, schema, st)
    if not first:   # the log once: each read below takes its slice when that holds the events it wants
        from . import log_slice
        with tracing.span("log_slice", mode=log_slice.MODE):
            log_slice.update(session, tables, schema, kept, to)
    mine = {n: t for n, t in tables.items() if t.method != "auto_cdc"}
    # every table's drift, AUTO CDC's too (its pipeline applies it, this records it): an AUTO CDC table keeps no
    # position here, so its drift is read from the log's start each round (the MERGE leaves what it has as it was)
    found = drift_found(session, tables, schema, to, kept, source_columns)   # kept positions: before this round's
    if found and DRIFT not in objs:
        ensure_drift(session, schema)
    # drift reads from its table's kept position (none of its own), so it runs before any position is saved: every
    # table's here, first, DRIFT_CHUNK tables a MERGE; a chunk that fails, its tables one MERGE each, so only a table
    # whose own drift fails is held back (its position not saved, the round raises after the others are saved)
    held: list = []
    if found:
        names = list(found)
        chunks = {("drift", k): names[k:k + DRIFT_CHUNK] for k in range(0, len(names), DRIFT_CHUNK)}
        with tracing.span("drift", tables=len(names)):
            bad: list = []
            _each(session, {c: drift_merge(schema, [found[n] for n in ns]) for c, ns in chunks.items()}, threads, bad)
            alone = [n for c, _ in bad for n in chunks[c]]
            if alone:
                _each(session, {("drift", n): drift_merge(schema, [found[n]]) for n in alone}, threads, held)
    drift: dict = {}
    by = {m: {n: t for n, t in tables.items() if t.method == m} for m in METHODS}
    moved = [] if first else schema_changed(session, mine, schema, objs)
    reshaped = list(moved)   # their history too is rebuilt: its MERGE would name columns the table lacks
    bad = [n for n, t in tables.items() if t.method not in METHODS]
    if bad:
        raise ValueError(f"tables with no method here: {bad[:5]} (one of {', '.join(METHODS)})")
    out = {}
    changed = {} if first else method_changed(session, tables, schema, objs)
    # only the merged tables' batch, after the first round, can hold a table back: a failed drift of any other table
    # (saved before that batch) fails the round here, before anything is saved
    if held and (first or any(n not in by["merge"] or n in changed.get("merge", []) for (_, n), _ in held)):
        raise held[0][1]
    if changed.get("merge") or changed.get("append"):   # were views: dropped, built as tables below
        _drop_kind(session, schema, changed.get("merge", []) + changed.get("append", []), view=True)
    if changed.get("view") or changed.get("shared"):     # were tables (dropped) or the other kind of view: made below
        _drop_tables(session, schema, changed.get("view", []) + changed.get("shared", []))
    moved = list(dict.fromkeys(moved + changed.get("view", [])))
    t0 = time.time()
    rejoin = changed.get("shared", [])
    hist = {n: t for n, t in tables.items() if t.history and t.method != "auto_cdc"}   # AUTO CDC keeps its own
    from . import history
    # the targets with no event past their kept position (one grouped query a log, from the positions kept before
    # this round): a shared group, a merge_changed table or a history left as it is (S7)
    quiet = set() if first else idle(session, {
        **(cell_targets(by["shared"]) if by["shared"] else {}),
        **{n: [t.src] for n, t in by["merge"].items() if t.only_changed},
        # a history on the version bound is never quiet: its reads are by version, which idle()'s sequence query doesn't read
        **{n + SUFFIX: [t.src] for n, t in hist.items() if not getattr(t.src, "by_version", False)}}, to, kept)
    done = (build_shared(session, by["shared"], schema, to, threads) if first else
            apply_shared(session, by["shared"], schema, to, threads, rejoin, quiet)) if by["shared"] else {}
    ran = {SHARED.format(group=g) for g in done}   # the quiet targets left as they are: positions moved after
    remade = [n for n in moved if n in by["shared"]]   # a member's new columns: its view over the group, again
    if remade:
        _each(session, {n: shared_view_sql(by["shared"][n], schema, _target(schema, n)) for n in remade}, threads)
    out["shared"] = {"tables": len(by["shared"]), "groups": len(_groups(by["shared"])) if by["shared"] else 0,
                     "done": len(done), "seconds": round(time.time() - t0, 1)}
    t0 = time.time()
    if by["view"] and not first:
        moved = list(dict.fromkeys(moved + renewed(by["view"], snapshots(session, schema, st))))
    done = views(session, by["view"] if first else {n: by["view"][n] for n in moved if n in by["view"]}, schema,
                 threads, to) if by["view"] else {}
    out["view"] = {"tables": len(by["view"]), "done": len(done), "seconds": round(time.time() - t0, 1)}
    t0 = time.time()
    remerge = {n: by["merge"][n] for n in changed.get("merge", [])}
    if remerge:   # moved here from another method: built from its snapshot and the log, as a first round would
        pre = {n: drift.pop(n) for n in list(drift) if n in remerge}   # its drift before build() saves its position
        if pre:
            _each(session, pre, threads)
        build(session, remerge, schema, to, threads)
    merged = {n: t for n, t in by["merge"].items() if n not in remerge}
    t1 = time.time()
    reapp = {n: by["append"][n] for n in changed.get("append", [])}
    if reapp:   # moved here from another method: built, then appended to from the next round
        appended(session, reapp, schema, to, threads, True)
    rest = {n: t for n, t in by["append"].items() if n not in reapp}
    done = appended(session, rest, schema, to, threads, first) if rest else {}
    out["append"] = {"tables": len(by["append"]), "done": len(done), "seconds": round(time.time() - t1, 1)}
    out["auto_cdc"] = {"tables": len(by["auto_cdc"]), "done": 0, "seconds": 0.0}
    t1 = time.time()
    if first:   # built: the merged tables, then their history
        with tracing.span("merge", tables=len(merged)):
            done = build(session, merged, schema, to, threads) if merged else {}
        out["merge"] = {"tables": len(by["merge"]), "done": len(done), "seconds": round(time.time() - t0, 1)}
        t1 = time.time()
        with tracing.span("history", tables=len(hist)):
            hd = history.run(session, hist, schema, to, threads, True, rebuild=reshaped) if hist else {}
        out["history"] = {"tables": len(hist), "done": len(hd), "seconds": round(time.time() - t1, 1)}
        return out
    # after the first round: every table's MERGE, its history's and its drift's at once (each reads the log, from
    # the positions kept before this round, and writes its own table), then one save of the kept positions
    stmts = {("merge", n): q for n, q in (apply_statements(session, merged, schema, to, [n for n in moved if n in merged],
                                                           st, quiet) if merged else {}).items()}
    stmts.update({("history", n): q for n, q in (history.statements(session, hist, schema, to, False, reshaped, kept,
                                                                    quiet)
                                                 if hist else {}).items()})
    stmts.update({("drift", n): q for n, q in drift.items()})
    with tracing.span("merge+history+drift", tables=len(merged), history=len(hist), drift=len(drift)):
        failed: list = []   # one statement's failure doesn't lose the others' positions: those are saved first
        done = _each(session, stmts, threads, failed) if stmts else {}
        # drift reads from its table's kept position (none of its own): a table whose drift failed stays where it was,
        # so the next round records that range again
        failed += held
        redo = {n for (k, n), _ in failed if k == "drift"}
        _save(session, schema, [(n, *_at(to), r, s, merged[n].snapshot_table)
                                for (k, n), (r, s) in done.items() if k == "merge" and n not in redo]
              + [(n, *_at(to), r, s) for (k, n), (r, s) in done.items() if k == "history"])
        if failed:
            raise failed[0][1]
        # a round with no failure: the quiet targets it left as they were (no event in their range) now kept at `to`
        ran |= {n for k, n in done if k != "drift"}
        _advance(session, schema, [q for q in quiet if q not in ran and kept.get(q, (None, None))[1] is not None], to)
    took = round(time.time() - t1, 1)
    out["merge"] = {"tables": len(by["merge"]), "done": sum(k == "merge" for k, _ in done), "seconds": took}
    out["history"] = {"tables": len(hist), "done": sum(k == "history" for k, _ in done), "seconds": took}
    return out
