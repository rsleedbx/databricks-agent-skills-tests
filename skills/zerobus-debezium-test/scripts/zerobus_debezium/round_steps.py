"""round_steps: a run's rounds in order: round 1 and rounds 2 to 5 (an update, a producer restart, a schema drift
and its evolution, a table moved out, a reload, the checkpoint), each with its silver round and its checks."""

from __future__ import annotations

import json
import os
import sys
import time

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..")
SKILLS = os.path.join(SCRIPTS, "..", "..")
for dep in ("lfc-change-source", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))   # a checkout: the sibling skills' packages

from lfc_change_source import tracing  # noqa: E402
from lfc_change_source.cdc_log import position_of  # noqa: E402
from lfc_log_silver import flowthrough, silver  # noqa: E402
from zerobus_debezium import (
    change_sources,
    harness_run,
    run_claims,
    schema_document,
    silver_build,
    snapshot_export,
    snapshot_tables,
    source_changes,
)  # noqa: E402

@tracing.traced()
def round1(v: harness_run.Vm) -> None:
    """Round 1 at once (the feed starts at T: a change made before it polls still comes), then no read events."""
    source_changes.round_(v, 1)
    source_changes.changes_claim(v, 1, source_changes.expect(v, "1before"), "1before",
                  "every table's changes arrive as create/update/delete events (within {s}s): {e}")
    reads = v.one(f"SELECT COUNT(*) FROM {v.LOGQ} WHERE operation = 'read'")
    v.claim("no-snapshot-events", str(reads) == "0",
            f"no read events: the snapshot stays out of the log (feed starts at T={v.dbs[0].t_hlc})"
            if str(reads) == "0" else f"read events in the log: {reads}")
    nd = v.nodedup
    v.observe("delete-event", f"{nd} delete (key, after is null, ts_ns): " + " ".join(
        " ".join(map(str, r)) for r in v.q(
        f"SELECT TO_JSON(key), value:after IS NULL OR value:after::STRING = 'null', value:ts_ns::STRING FROM {v.LOGQ} "
        f"WHERE destination LIKE '%.{nd}' AND operation = 'delete' LIMIT 3")))
    v.observe("update-event", f"{nd} update (after, before is null without --before): " + " ".join(
        " ".join(map(str, r)) for r in v.q(f"SELECT TO_JSON(value:after), value:before IS NULL FROM {v.LOGQ} WHERE "
                                           f"destination LIKE '%.{nd}' AND operation = 'update' LIMIT 1"))[:300])
    v.observe("change-log", "rows by table and operation: " +
              " ".join(f"{d} {o}={k}" for (d, o), k in sorted(harness_run.have(v).items()))[:400])


@tracing.traced(lambda v, n, *a: f"evolve-{n}")
def evolve(v: harness_run.Vm, n: int, tbl: str, i: int, kinds: list) -> None:
    """Schema evolution: silver flows on with the old schema and records the drift; every source's schema again and
    their union (the changed tables get _schema/tables/<table>.yaml); the next round rebuilds only the tables whose
    columns changed (lfc_log_silver's schema change: from the snapshot and the log, their history too)."""
    st, err = silver_build.run_silver(v, with_gold=False)   # rebuilt below: gold is refreshed and checked after that
    v.claim(f"drift-flows-on-{n}", st == "COMPLETED", f"silver keeps flowing on the old schema after the source's "
                                                      f"change: round {st}" if st == "COMPLETED" else
            f"round with the old schema: {st} {err[:200]}")
    d = run_claims.drift_rows(v, tbl, i)
    miss = [k for k in kinds if k not in d]
    v.claim(f"drift-recorded-{n}", not miss, f"schema_drift has, for {tbl} from {v.destp[i]}: {' '.join(d)}"
            if not miss else f"missing from schema_drift for {tbl} from {v.destp[i]}: {' '.join(miss)} (has: "
                             f"{' '.join(d) or 'nothing'})")
    try:
        schema_document.fetch_schemas(v, evolve=True)
    except (RuntimeError, OSError) as x:
        v.claim(f"evolve-{n}", False, f"the schemas didn't come through again: {str(x)[:300]}")
        return
    changed = v.read("changed.txt").split()
    now = ", ".join(f"{c} {ty}" for t, _, c, ty, _ in (x.split("\t") for x in v.read("schema.tsv").splitlines())
                    if t == tbl)
    v.claim(f"evolve-{n}", tbl in changed, f"schema-union.py over the {v.s.nsrc} source(s): only {' '.join(changed)} "
                                           f"changed, written to _schema/tables/; {tbl} now: {now}" if tbl in changed
            else f"the union didn't change {tbl} (changed: {' '.join(changed) or 'none'})")
    schema_document.trace(v, f"{n - 2}-round-{n}")
    st, err = silver_build.run_silver(v)
    if st != "COMPLETED":
        v.claim(f"silver-full-refresh-{n}", False, f"rebuild of {' '.join(changed)} on the new schema: {st} "
                                                   f"{err[:300]}")


def silver_rounds(v: harness_run.Vm) -> None:
    """Silver's first run, then rounds 2 to 5 with their checks, a trace each (--trace)."""
    steps = [("round-1", silver_round1)] + ([("reload-take", snapshot_export.reload_take)] if v.s.reload_source else []) + \
        [("round-2", silver_round2)] + ([("reload", reload)] if v.s.reload_source else [])
    steps += harness_run.sources_of(v).later_rounds(v)
    if v.s.phase >= 3:   # --phase 2: silver and round 2, no gold
        steps += [("round-3", silver_round3)] + ([("move", move)] if v.s.move else [])
        steps += [("round-4", round4), ("round-5", round5),
                  ("checkpoint-6", lambda v: getattr(v, "round5_done", False) and checkpoint(v))] \
            if v.s.rounds == "5" else []
    for name, fn in steps:
        with round_trace(v, name):
            fn(v)
            if name in HOOKED or (name.startswith("round-") and getattr(getattr(v, "round_hook", None), "wants_vm",
                                                                           False)):
                hook(v, int(name.split("-")[1]))
    with round_trace(v, "end"):
        run_claims.source_check(v)   # the rounds' kept source digests against the sources read in full
        run_claims.settle(v)   # the last gold check


HOOKED = ("round-1", "round-2", "round-3")   # the rounds a --round-hook follows (one with wants_vm: every round)


def hook(v: harness_run.Vm, n: int) -> None:
    """main's round_hook after round n's checks, while the source and Debezium still run: another reader of the same
    log and Volume (lfc-fanin's fanin_test.py runs its bundle there), called with (round, catalog, run schema). What
    it returns, or raises, is recorded (round-hook-<n>), not a claim of this test. A function with wants_vm = True
    follows every round (--synth-rounds' too) and gets the run itself (v=): lfc-flowthrough's hot check reads its
    gateways, warehouse and digests."""
    fn = getattr(v, "round_hook", None)
    if not fn:
        return
    if getattr(fn, "wants_vm", False):   # once a round (a synth run's later rounds can name round-3 again)
        if getattr(v, "hooked", None) is None:
            v.hooked = set()
        if n in v.hooked:
            return
        v.hooked.add(n)
    try:
        kw = {"v": v} if getattr(fn, "wants_vm", False) else {}
        got = f"returned {fn(n, v.s.catalog, v.n.schema, **kw)!r}"
    except Exception as x:  # noqa: BLE001 -- the hook's failure is its own; the run goes on
        got = f"raised {type(x).__name__}: {x}"
    v.observe(f"round-hook-{n}", f"{getattr(fn, '__name__', 'round_hook')} {got[:300]}")


def close_hook(v: harness_run.Vm) -> None:
    """A wants_vm round hook's close(v), when it has one, before the run's cleanup (what it made reads the run's schema): what
    it returns, or raises, said."""
    h = getattr(v, "round_hook", None)
    fn = getattr(h, "close", None) if getattr(h, "wants_vm", False) else None   # a wants_vm hook's own close only
    if not fn:
        return
    try:
        got = fn(v)
    except Exception as x:  # noqa: BLE001 -- the hook's failure is its own; the cleanup still runs
        got = f"raised {type(x).__name__}: {x}"
    v.log(f"round hook closed: {str(got)[:500]}")


def round_trace(v: harness_run.Vm, name: str):
    """A trace of its own for one round (--trace): session [engine, run-<epoch>, name]."""
    v.rname = name
    return tracing.root(name, session=[name], engine=v.s.engine, run=v.n.epoch)


def silver_round1(v: harness_run.Vm) -> None:
    t0 = time.time()
    st, err = silver_build.run_silver(v)
    v.u1_s = int(time.time() - t0)
    if st != "COMPLETED":
        v.claim("silver-update-1", False, f"merge job: {st} {err[:300]}")
    run_claims.same_all(v, 1)
    run_claims.gold(v, 1, observe=True)


def history_claims(v: harness_run.Vm, n: int) -> None:
    """After round n's silver, for each table that keeps history (an SCD type 2 run): the history's versions against
    the source's own feed (run_claims.history) and its current versions against the source (same_hist). The feeds are
    read here, as silver_round3 reads them, so every round that checks silver checks its history too: without it a
    --phase 2 run (and a synthetic one) recorded no history claim at all. Nothing for a run that keeps no history."""
    if not harness_run.hist_tables(v):
        return
    run_claims.feeds(v)
    for t in v.tables:
        if t in harness_run.hist_tables(v):
            run_claims.history(v, t)
            run_claims.same_hist(v, t, n)


def silver_round2(v: harness_run.Vm) -> None:
    """Two updates of one key, a delete and reinsert of one key, a reinsert of a key deleted in round 1."""
    source_changes.round_(v, 2)
    source_changes.changes_claim(v, 2, source_changes.expect(v, "2before"), "2before", "round 2's changes in the log (within {s}s): {e}")
    t0 = time.time()
    st, _ = silver_build.run_silver(v)
    v.u2_s = int(time.time() - t0)
    if st != "COMPLETED":
        v.claim("silver-update-2", False, f"merge job: {st}")
    silver_build.optimize(v, 2)
    run_claims.same_all(v, 2)
    history_claims(v, 2)
    run_claims.gold(v, 2, observe=True)


def synth_round(v: harness_run.Vm, n: int) -> None:
    """--synth-rounds: round n (3 on) as round 2: its changes, silver, every table against the expected state, and the
    history claims of an SCD type 2 run; no gold (the sources are synthetic: no gold query to run on them)."""
    source_changes.round_(v, n)
    source_changes.changes_claim(v, n, source_changes.expect(v, f"{n}before"), f"{n}before", f"round {n}'s changes in the log (within {{s}}s): {{e}}")
    st, _ = silver_build.run_silver(v, with_gold=False)
    if st != "COMPLETED":
        v.claim(f"silver-update-{n}", False, f"merge job: {st}")
    silver_build.optimize(v, n)
    run_claims.same_all(v, n)
    history_claims(v, n)


def silver_round3(v: harness_run.Vm) -> None:
    """Retries: changes, every producer killed (SIGKILL, no offset flush) and started again, one more change."""
    s = v.s
    n0 = int(v.one(f"SELECT COUNT(*) FROM {v.LOGQ}") or 0)
    source_changes.round_(v, 3)
    r = source_changes.expect(v, "3before")
    if not r.startswith("ok"):
        v.claim("changes-3", False, f"fewer events than expected before the restart: {r}")
    prod = " ".join(v.producers)
    try:
        v.go(f"{v.P} kill {prod} >/dev/null && {v.P} start {prod} >/dev/null")
    except (RuntimeError, OSError) as x:
        v.claim("retry-restart", False, f"producer restart failed: {str(x)[:200]}")
    source_changes.round_(v, 3, "after")   # at once: the feed resumes from its offset, so the change comes once it polls
    n3 = sum(harness_run.manifest(v, p, i)["events"] for i in range(1, s.nsrc + 1) for p in ("3before", "3after"))
    ok = source_changes.probes(v, "3after")   # the replay comes before it, in order
    rb = v.q(f"SELECT COUNT(*) - {n0}, COUNT(*) - COUNT(DISTINCT idempotency_key), (SELECT COUNT(*) FROM "
             f"(SELECT 1 FROM "
             f"{v.LOGQ} GROUP BY destination, TO_JSON(key), TO_JSON(value:after), operation HAVING COUNT(*) > 1)) "
             f"FROM {v.LOGQ}")
    v.observe("retry-bronze", f"after the kill and restart, rows added since round 3 began ({n3} changes), rows "
                              f"sharing an idempotency key, change contents seen more than once: "
                              f"{' '.join(map(str, rb[0]))}")
    v.claim("retry-stream-resumes", ok, "a change after the restart reached bronze from every source" if ok else
            "no event for the change after the restart from some source")
    source_changes.changes_claim(v, 3, source_changes.expect(v, "3after"), "3after",
                  "round 3's changes, before and after the restart, in the log: {e}")
    fed = v.bg2.submit(tracing.child(run_claims.feeds), v)   # the sources' changefeeds (FEED_SECONDS on the VM) while silver runs
    st, _ = silver_build.run_silver(v)
    if st != "COMPLETED":
        v.claim("silver-update-3", False, f"merge job: {st}")
    run_claims.same_all(v, 3)
    run_claims.gold(v, 3)
    fed.result()
    for t in v.tables:
        run_claims.history(v, t)
        run_claims.same_hist(v, t, 3)


def reload(v: harness_run.Vm) -> None:
    """--reload-source i, after round 2's checks: source i loaded again from reload_take's files, the others left as
    they are (docs/design-n1-silver.md S11): 1. its rows in each shared snapshot table swapped for them
    (snapshot-intake.py --replace); 2. its rows deleted from each group's table (_latest_merged_<group>); 3. its
    member position in _log_silver moved back to T' and its snapshot's position (the floor) set to T'. Round 3's checks
    then need round 2's changes to it read again from the log."""
    s, n, i, db = v.s, v.n, v.s.reload_source, v.reload_db
    p, t0 = v.destp[i], time.time()
    shared = f"{s.catalog}.{n.shared_snapshot_schema()}"
    pr = v.py("snapshot-intake.py", "--profile", s.profile, "--warehouse", v.wh.id, "--mode", "files", "--volume",
              f"{v.vol}/reload", "--format", "csv", "--csv", harness_run.CSV, "--binhex", "--shared", shared, "--replace",
              "--source", f"{p}={shared}={v.file(f'schema-{i}.yaml')}", "--out", v.file("_reload.tsv"), check=False)
    if pr.returncode:
        v.claim(f"reload-{i}", False, f"swap: {pr.stderr.strip()[-300:]}")
        raise harness_run.Stop(f"reload-{i}", 1)
    got = [json.loads(x) for x in pr.stdout.splitlines() if x.startswith("{")]
    moved_others = [g["table"] for g in got if g["others"] != g["others_before"]]
    swap_s = int(time.time() - t0)
    merged = 0
    for r in v.wh.sql(f"SHOW TABLES IN {v.T} LIKE '{silver.SHARED.format(group='*')}'").collect():
        x = v.wh.sql(f"DELETE FROM {v.T}.`{r[1]}` WHERE destination LIKE '{p}.%'").collect()
        merged += int(x[0][0]) if x and x[0] and x[0][0] is not None else 0
    at = position_of(v.e.seq, db.t_ns)
    kept, missing = {}, []
    for target, pos in v.wh.sql(f"SELECT target, position FROM {v.T}.{silver.STATE} "
                                f"WHERE position LIKE '{{%'").collect():
        m = json.loads(pos)
        if p not in m:
            missing.append(target)
            continue
        m[p] = at
        kept[target] = json.dumps(m, sort_keys=True)
    if kept:
        case = " ".join(f"WHEN {silver._lit(t)} THEN {silver._lit(x)}" for t, x in kept.items())
        v.wh.sql(f"UPDATE {v.T}.{silver.STATE} SET position = CASE target {case} END "
                 f"WHERE target IN ({', '.join(silver._lit(t) for t in kept)})")
    v.dbs[i - 1].t_ns, v.dbs[i - 1].t_hlc = db.t_ns, db.t_hlc
    v.extra[i] = snapshot_tables.snapshots(v, i)
    ok = len(got) == len(v.tables) and not moved_others and not missing and bool(kept)
    v.claim(f"reload-{i}", ok,
            f"source {i} ({p}) loaded again as of T' {db.t_hlc}: {len(got)} shared snapshot tables swapped "
            f"({sum(g['deleted'] for g in got)} of its rows out, {sum(g['rows'] for g in got)} in, the other sources' "
            f"{sum(g['others'] for g in got)} unchanged, {swap_s}s), {merged} merged rows deleted, its position moved "
            f"back to T' in {len(kept)} silver table(s), {int(time.time() - t0)}s"
            if ok else f"swapped {len(got)} of {len(v.tables)}; other sources' rows changed in {moved_others[:3]}; "
                       f"no member {p} in {missing[:3]}; positions moved in {len(kept)}")


def move(v: harness_run.Vm) -> None:
    """A table moved out of the shared log while the others stay: its events, from the log's beginning, into
    cdc_log_<table> (one statement), which its change source reads from then on (the next events copied there each
    round, feed_moved); its silver rebuilt from it, that table only."""
    mv = v.s.move_table or v.nodedup
    fq = f"{v.T}.cdc_log_{mv}"
    try:
        v.moved[mv] = harness_run.own_log(v, mv)
    except (RuntimeError, OSError) as x:
        v.claim(f"move-{mv}", False, f"the table's own log not made: {str(x)[:200]}")
        return
    st, err = silver_build.run_silver(v, [mv])
    a = v.one(f"SELECT COUNT(*) FROM {v.LOGQ} WHERE substring_index(destination, '.', -1) = '{mv}'")
    try:
        b = v.one(f"SELECT COUNT(*) FROM {fq}")
    except (RuntimeError, OSError) as x:
        b = str(x)[:100]
    v.claim(f"move-{mv}", st == "COMPLETED" and a == b,
            f"{mv} moved to its own bronze, cdc_log_{mv} (from the log's beginning: {b} of {a} events), and silver "
            f"rebuilt from it, that table only" if st == "COMPLETED" and a == b
            else f"round {st}; events in cdc_log {a}, in cdc_log_{mv} {b}; {err[:200]}")
    v.link(f"moved table's bronze cdc_log_{mv}", f"{v.api.host}/explore/data/{v.s.catalog}/{v.n.schema}/cdc_log_{mv}")
    run_claims.same_all(v, "move")
    run_claims.same_hist(v, mv, "move")
    run_claims.gold(v, "move")


@tracing.traced()
def checkpoint(v: harness_run.Vm) -> None:
    """Round 5's end: every keyed table (a keyless one too with --before: keyed by its whole row) checkpointed at its last round's position (lfc_log_silver flowthrough.checkpoint:
    a DEEP CLONE of each silver table, from silver, never the source) and the log trimmed up to it; one more change
    (round 6); the checks; then every table built again from its checkpoint and the log after it. SILVER_BY=group:
    each table group's one table, every member's rows, at the member positions, the log trimmed each member up to its
    own."""
    if v.s.silver == "pipeline":
        v.observe("checkpoint-5", "not taken: AUTO CDC tables keep their own state in their pipeline "
                                  "(lfc_log_silver checkpoints the tables it MERGEs)")
        return
    run_claims.settle(v)   # round 5's gold first: a view or shared table reads the log, which the trim cuts
    srcs1 = change_sources.group_sources(v) if v.s.silver_by == "group" else change_sources.sources(v, 1)   # the tables flowthrough.checkpoint
    keyed = [t for t in v.tables if (t in v.keyed or silver.keyed(srcs1[t]).keys) and not harness_run.piped(v, t)]  # takes
    if len(keyed) < len([t for t in v.tables if t in v.keyed]):
        v.observe("checkpoint-auto-cdc", "not taken of the AUTO CDC tables (their pipeline keeps their state): "
                                         + " ".join(t for t in v.tables if harness_run.piped(v, t)))
    left, made, trimmed = 0, 0, 0
    try:
        if v.s.silver_by == "group":   # one step: every table group, each member at its own position
            to = {v.destp[db.i]: v.last_to[db.i] for db in v.dbs}
            got = flowthrough.checkpoint(v.wh, harness_run.silver_of(v, 0), srcs1, to, harness_run.silver_of(v, 0), keyed, trim=True,
                                         extra=silver_build.group_extra(v))
            made, trimmed = got["tables"], got["trimmed"]
            for t in keyed:
                left += int(v.one(f"SELECT COUNT(*) FROM {srcs1[t].fq} WHERE operation <> 'resolved' AND (" + " OR ".join(
                    f"destination = '{d}' AND {v.seqx} <= {harness_run.lit(v, to[m].value)}" for m, d in srcs1[t].members.items())
                    + ")") or 0)
        for db in ([] if v.s.silver_by == "group" else v.dbs):
            srcs, to = change_sources.sources(v, db.i), v.last_to[db.i]

            def part(k, names, db=db, srcs=srcs, to=to):   # a shard's tables, from its own schema
                sch, mine = harness_run.silver_of(v, db.i, names[0]), [t for t in keyed if t in names]
                return flowthrough.checkpoint(v.wh, sch, {t: srcs[t] for t in names}, to, sch, mine, trim=True,
                                              extra=v.extra[db.i]) if mine else {"tables": 0, "trimmed": 0}
            for got in harness_run.shards(v, part, together=False):   # each trims the one cdc_log: no two DELETEs at once
                made, trimmed = made + got["tables"], trimmed + got["trimmed"]
            for t in keyed:
                left += int(v.one(f"SELECT COUNT(*) FROM {srcs[t].fq} WHERE destination = '{srcs[t].destination}' AND "
                                  f"operation <> 'resolved' AND {v.seqx} <= {harness_run.lit(v, to.value)}") or 0)
    except (RuntimeError, OSError, ValueError) as x:
        v.claim("checkpoint-5", False, f"the checkpoint failed: {str(x)[:300]}")
        return
    want = len(keyed) * (1 if v.s.silver_by == "group" else v.s.nsrc)   # a table group's: one, every member's rows
    v.claim("checkpoint-5", made == want and left == 0 and trimmed > 0,
            f"{made} table(s) checkpointed from silver (DEEP CLONE into <table>__ck, no source read), the log trimmed "
            f"up to each checkpoint{' (each member up to its own position)' if v.s.silver_by == 'group' else ''}: "
            f"{trimmed} events deleted, {left} left at or before it")
    source_changes.round_(v, 6)
    ok = source_changes.probes(v, "6before")
    v.claim("changes-6", ok, "the change after the checkpoint reached bronze from every source" if ok else
            "no event for the change after the checkpoint from some source")
    st, err = silver_build.run_silver(v)
    if st != "COMPLETED":
        v.claim("silver-update-6", False, f"round after the checkpoint: {st} {err[:300]}")
    run_claims.same_all(v, 6)
    for t in v.tables:
        run_claims.same_hist(v, t, 6)
    run_claims.gold(v, 6)
    st, err = silver_build.run_silver(v, keyed)
    v.claim("silver-full-refresh-checkpoint", st == "COMPLETED",
            f"{' '.join(keyed)} built again from the checkpoint and the log after it (the log before it is gone)"
            if st == "COMPLETED" else f"{st} {err[:300]}")
    run_claims.same_all(v, "refresh")
    run_claims.gold(v, "refresh")


@tracing.traced()
def round4(v: harness_run.Vm) -> None:
    """Schema drift on one host: a column added on source 1 only, with a default, then a change that sets it."""
    v.use(1)
    try:
        v.src(source_changes.alter(v, 4, "ddl", "a4.json"))
        source_changes.schema_jobs_done(v, 4)
        source_changes.new_capture(v, 4, "a4.json")
    except (RuntimeError, OSError) as x:
        v.observe("schema-add-ddl", f"the ALTER failed on {harness_run.LABEL[v.s.engine]}: {str(x)[:200]}")
    with open(v.file("a4.json")) as f:
        a4 = json.load(f)
    t, c, d = a4["table"], a4["column"], a4["default"]
    pre = v.destp[1]
    source_changes.audit_redo(v, t)
    try:
        v.src(source_changes.alter(v, 4, "after"))
    except (RuntimeError, OSError) as x:
        v.claim("schema-new-column-bronze", False, f"the change after the ALTER failed: {str(x)[:300]}")
        return
    ok = source_changes.probe(v, f"({a4['probe']}) AND destination LIKE '{pre}.%'")
    r = " ".join(map(str, v.q(f"SELECT COUNT(*), COUNT_IF(value:after:{c}::STRING = '{d}') FROM {v.LOGQ} WHERE "
                              f"destination = '{pre}.{t}' AND value:after:{c} IS NOT NULL")[0]))
    v.claim("schema-new-column-bronze", ok, f"the added column reaches bronze with no Databricks DDL ({pre}.{t} events "
                                            f"with {c}, with {c} = {d} from a backfill): {r}" if ok else
            f"no event with {c} = {a4['value']}: {r}")
    v.observe("schema-backfill-events", f"{t} events by operation since the ALTER: " + " ".join(
        f"{o}={k}" for o, k in v.q(f"SELECT operation, COUNT(*) FROM {v.LOGQ} WHERE destination = '{pre}.{t}' AND "
                                   f"value:after:{c} IS NOT NULL GROUP BY 1")))
    evolve(v, 4, t, 1, [f"new:{c}"])
    if v.s.nsrc > 1:
        v.observe(f"silver-{t}-4-other-source", f"{v.destp[2]}, without the column: {c} in silver is its default for "
                                                f"those rows: " + str(v.one(
                                                    f"SELECT CONCAT_WS(',', COLLECT_SET(CAST({c} AS STRING))) FROM "
                                                    f"{v.T}.{t} WHERE _source = '{v.destp[2]}'")))
    run_claims.same_all(v, 4)
    for x in v.tables:
        run_claims.same_hist(v, x, 4)
    run_claims.gold(v, 4)


@tracing.traced()
def round5(v: harness_run.Vm) -> None:
    """Schema drift on another host: a dropped column and a retyped one on the last source, then a value only the new
    type holds."""
    i = v.s.nsrc
    v.use(i)
    try:
        v.src(source_changes.alter(v, 5, "ddl", "a5.json"))
        source_changes.new_capture(v, 5, "a5.json")
    except (RuntimeError, OSError) as x:
        v.observe("schema-change-ddl", f"the ALTERs failed on {harness_run.LABEL[v.s.engine]}: {str(x)[:200]}")
    source_changes.schema_jobs_done(v, 5)
    with open(v.file("a5.json")) as f:
        a5 = json.load(f)
    t, x5, p5 = a5["table"], a5.get("drop") or "", a5["probe"]
    source_changes.audit_redo(v, t)
    c5 = (a5.get("retype") or {}).get("column") or ""
    try:
        v.src(source_changes.alter(v, 5, "after"))
    except (RuntimeError, OSError) as x:
        v.claim("drift-recorded-5", False, f"the change after the ALTERs failed: {str(x)[:300]}")
        v.use(1)
        return
    if p5 is not True and p5 != "true":
        source_changes.probe(v, f"({p5}) AND destination LIKE '{v.destp[i]}.%'")
    if x5:
        v.observe("schema-change-bronze", f"round 5 on {v.destp[i]}.{t}: dropped {x5}, retyped {c5} "
                                          f"{(a5.get('retype') or {}).get('to', '')}; its events by operation and "
                                          f"whether they have {x5}: " + " ".join(f"{o}={k}" for o, k in v.q(
                                              f"SELECT CONCAT(operation, ' {x5}=', value:after:{x5} IS NOT NULL), "
                                              f"COUNT(*) FROM {v.LOGQ} WHERE destination = '{v.destp[i]}.{t}' "
                                              f"GROUP BY 1")))
    # the drift silver should record: the new value doesn't fit the old type; a dropped column without a default
    with open(v.file("schema.yaml")) as f:
        cols = {c["name"]: c for tb in yaml.safe_load(f)["tables"] if tb["name"] == t for c in tb["columns"]}
    kinds = ([f"type:{c5}"] if c5 else []) + ([f"missing:{x5}"] if x5 and cols.get(x5, {}).get("default") in
                                              (None, "") else [])
    evolve(v, 5, t, i, kinds)
    v.use(1)
    run_claims.same_all(v, 5)
    for x in v.tables:
        run_claims.same_hist(v, x, 5)
    run_claims.gold(v, 5)
    v.round5_done = True   # the checkpoint follows only a whole round 5
