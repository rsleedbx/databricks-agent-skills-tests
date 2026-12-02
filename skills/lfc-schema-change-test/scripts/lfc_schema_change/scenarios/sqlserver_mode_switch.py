"""sqlserver-mode-switch: can an integrated CDC pipeline be switched from continuous to triggered (a night schedule) and
back without a full refresh, losing or doubling no change? One CDC table `ms`, 10 rows. Continuous: the snapshot, then
an insert and an update applied while the same update runs; stop. Triggered: `continuous` set to false (stop first,
then the whole spec, the documented order), a delete, an insert and an update, one triggered update. Continuous again:
`continuous` back to true, more changes, applied while it runs; stop. Each phase checks the destination against the
source row for row, and that no snapshot ran after the first. MODE=integrated is set by the scenario."""
from __future__ import annotations

from lfc_change_source import pipeline
from lfc_watch import core as watch

SHORT = "modesw"
SRC = ("SET NOCOUNT ON; SELECT STRING_AGG(CONCAT(id, ':', v), ',') WITHIN GROUP (ORDER BY id) FROM lfcddemo.ms;\n")


def run(r) -> None:
    if r.mode != "integrated":
        raise r.Setup("sqlserver-mode-switch is an integrated CDC test: set MODE=integrated")
    db, t = r.db, r.t
    db.create("CREATE TABLE lfcddemo.ms (id INT NOT NULL PRIMARY KEY, v VARCHAR(20));")
    db.fill("ms", 10)
    db.utility_objects()
    db.track("cdc", ["ms"])
    r.e["PIPELINE_CONTINUOUS"] = "1"
    r.pipelines_create([r.obj("ms")])
    dst = (f"SELECT ARRAY_JOIN(TRANSFORM(ARRAY_SORT(COLLECT_LIST(STRUCT(id, v))), x -> CONCAT(x.id, ':', x.v)), ',') "
           f"FROM {t}.ms")
    dups = f"SELECT COUNT(*) - COUNT(DISTINCT id) FROM {t}.ms"

    def running() -> str:
        """The running update's id, starting one when none runs (a continuous pipeline starts itself, mostly)."""
        for _ in range(6):
            u = pipeline.newest_update(r.api, r.ap)
            if u and pipeline.get_update(r.api, r.ap, u).get("state") not in ("COMPLETED", "FAILED", "CANCELED"):
                return u
            r.sleep(10)
        return pipeline.start_update(r.api, r.ap)

    def caught_up(u: str, polls: int = 60) -> bool:
        """The destination equals the source while update u keeps running (polls 20 s apart)."""
        want = db.sql(SRC).strip()
        for _ in range(polls):
            if r.q_or(dst) == want:
                return pipeline.get_update(r.api, r.ap, u).get("state") not in ("COMPLETED", "FAILED", "CANCELED")
            if r.past_deadline():
                return False
            r.sleep(20)
        return False

    def snapshots(updates: list) -> list:
        """The updates among these whose snapshot flow of ms COMPLETED (it read the table again). Every update starts
        the flow (QUEUED, STARTING, RUNNING); with nothing to read it never completes (2026-12-02 run 1796229400)."""
        evs = watch.events(r.api, r.ap, max_events=1000)
        return sorted({(e.get("origin") or {}).get("update_id") for e in evs
                       if (e.get("origin") or {}).get("update_id") in set(updates)
                       and (e.get("origin") or {}).get("flow_name", "").endswith("_ms_snapshot_flow")
                       and e.get("event_type") == "flow_progress"
                       and ((e.get("details") or {}).get("flow_progress") or {}).get("status") == "COMPLETED"})

    def rewrites() -> str:
        """The destination's history after the first load: a reload shows as a write that isn't a MERGE of a phase's
        few changes (a TRUNCATE, a WRITE / REPLACE, or a MERGE inserting 10 rows or more again)."""
        hist = r.q_or(f"SELECT CONCAT_WS(', ', COLLECT_LIST(CONCAT(version, ' ', operation, ' ', COALESCE("
                      f"operationMetrics['numTargetRowsInserted'], '-')))) FROM (SELECT * FROM (DESCRIBE HISTORY {t}.ms) "
                      "ORDER BY version) WHERE operation NOT IN ('DLT SETUP', 'CLUSTER BY', 'OPTIMIZE', 'CREATE TABLE')")
        steps = [x.split(" ") for x in hist.split(", ") if x]
        merges = [x for x in steps if x[1:2] == ["MERGE"] and x[-1].isdigit() and int(x[-1]) >= 10]
        other = [x for x in steps if x[1:2] not in (["MERGE"], ["DELETE"])]
        return "" if len(merges) <= 1 and not other else hist

    def stop(u: str) -> None:
        pipeline.stop(r.api, r.ap)
        r.stopped(u, 20)

    def set_continuous(on: bool) -> bool:
        spec = pipeline.spec(r.api, r.ap)
        spec["continuous"] = on
        pipeline.edit(r.api, r.ap, spec)
        return bool(pipeline.spec(r.api, r.ap).get("continuous")) == on

    # 1. continuous: the snapshot, then changes applied by the running update
    u1 = running()
    loaded = caught_up(u1)
    r.check("continuous-load", loaded, "10 rows loaded, the update still running", f"destination: {r.q_or(dst)[:200]}")
    db.sql("INSERT INTO lfcddemo.ms (id, v) VALUES (11, 'c1'), (12, 'c1'); UPDATE lfcddemo.ms SET v = 'c1' WHERE id = 1;\n")
    r.check("continuous-applies", caught_up(u1), "ids 11-12 and id 1 = c1 applied by the same running update",
            f"destination: {r.q_or(dst)[:200]}")
    stop(u1)

    # 2. triggered: stop, then continuous = false (the whole spec), changes, one triggered update
    r.check("switch-to-triggered", set_continuous(False), "the spec reads continuous = false", "the edit didn't stick")
    db.sql("INSERT INTO lfcddemo.ms (id, v) VALUES (13, 't1'); UPDATE lfcddemo.ms SET v = 't1' WHERE id = 2; "
           "DELETE FROM lfcddemo.ms WHERE id = 3;\n")
    r.update(fp_tables=["ms"])
    tr = pipeline.newest_update(r.api, r.ap)
    want = db.sql(SRC).strip()
    got = r.q_or(dst)
    r.check("triggered-applies", got == want, f"insert 13, update 2, delete 3 applied by a triggered update ({r.chain})",
            f"source {want[:160]} / destination {got[:160]} ({r.chain})")

    # 3. continuous again: continuous = true, changes applied while it runs
    r.check("switch-to-continuous", set_continuous(True), "the spec reads continuous = true", "the edit didn't stick")
    db.sql("INSERT INTO lfcddemo.ms (id, v) VALUES (14, 'c2'); UPDATE lfcddemo.ms SET v = 'c2' WHERE id = 4; "
           "DELETE FROM lfcddemo.ms WHERE id = 5;\n")
    u3 = running()
    r.check("continuous-again-applies", caught_up(u3), "insert 14, update 4, delete 5 applied by the running update",
            f"destination: {r.q_or(dst)[:200]}")
    stop(u3)

    # no reload and no doubled rows after the first snapshot
    later = snapshots([tr, u3])
    r.check("no-snapshot-after-switch", not later, "no snapshot flow completed in the triggered or the second continuous "
            "update", f"a snapshot completed in update(s) {', '.join(later)}")
    rw = rewrites()
    r.check("no-reload-in-history", not rw, "the destination's history after the load has only MERGEs of each phase's "
            "changes", f"history: {rw[:300]}")
    d = r.q_or(dups)
    r.check("no-duplicates", d == "0", "every id once", f"{d} duplicated ids")
    r.observe("final", f"source {db.sql(SRC).strip()[:200]} / destination {r.q_or(dst)[:200]}")
    r.result_md("sqlserver-mode-switch")

