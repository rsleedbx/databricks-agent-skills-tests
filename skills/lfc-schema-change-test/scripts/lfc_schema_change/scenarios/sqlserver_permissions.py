"""sqlserver-permissions: what does the pipeline report when the gateway can't read a table's data or its change table, or
the table isn't tracked; do the other tables keep loading; does fixing the source and a full refresh recover them?
Tables: p_ok (control), p_noselect (SELECT denied), p_notrack (not tracked), p_cdcdeny (SELECT on its CDC change table
denied), p_ciideny (UPDATE on lakeflowCaptureInstanceInfo denied), p_locked (a Sch-M lock held for LOCK_MIN minutes, 15,
from a second session while the pipeline starts)."""
from __future__ import annotations

import os
import subprocess
import threading

SHORT = "perm"
TABLES = ("p_ok", "p_noselect", "p_notrack", "p_cdcdeny", "p_ciideny", "p_locked")
CT_OF = ("DECLARE @ct sysname = (SELECT OBJECT_SCHEMA_NAME(object_id) + '.' + name FROM sys.tables WHERE object_id = "
         "(SELECT object_id FROM cdc.change_tables WHERE source_object_id = OBJECT_ID('lfcddemo.p_cdcdeny')));\n")
CII_OF = "DECLARE @cii sysname = (SELECT TOP 1 name FROM sys.tables WHERE name LIKE 'lakeflowCaptureInstanceInfo%');\n"


def run(r) -> None:
    db, t, u = r.db, r.t, r.conn_user
    tabs = list(TABLES)
    db.create("".join(f"CREATE TABLE lfcddemo.{x} (id INT NOT NULL PRIMARY KEY, v VARCHAR(20));\n" for x in tabs))
    for x in tabs:
        db.fill(x, 10)
    db.utility_objects()
    db.track("ct", ["p_ok", "p_noselect", "p_locked"])
    db.track("cdc", ["p_cdcdeny", "p_ciideny"])
    db.sql(f"GRANT SELECT ON lfcddemo.p_notrack TO {u};\n")
    db.sql(f"DENY SELECT ON lfcddemo.p_noselect TO {u};\n{CT_OF}EXEC ('DENY SELECT ON ' + @ct + ' TO {u}');\n"
           f"{CII_OF}IF @cii IS NOT NULL EXEC ('DENY UPDATE ON dbo.' + @cii + ' TO {u}');\n")

    # the lock: a second session holds Sch-M on p_locked for LOCK_MIN minutes (it rolls back at the end)
    lock_min = int(r.e.get("LOCK_MIN") or 15)
    plid = db.sql("SET NOCOUNT ON; SELECT OBJECT_ID('lfcddemo.p_locked');\n").strip()
    locker = subprocess.Popen(r.src.words + [db.name], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL, text=True, env={**os.environ, **r.src.env})
    locker.stdin.write(f"BEGIN TRAN; ALTER TABLE lfcddemo.p_locked ADD lockcol INT NULL; WAITFOR DELAY "
                       f"'{lock_min // 60:02d}:{lock_min % 60:02d}:00'; ROLLBACK;\n")
    locker.stdin.close()
    held_q = (f"SET NOCOUNT ON; SELECT COUNT(*) FROM sys.dm_tran_locks WHERE resource_type = 'OBJECT' AND "
              f"resource_database_id = DB_ID() AND resource_associated_entity_id = {plid} AND request_mode = 'Sch-M' AND "
              "request_status = 'GRANT';\n")

    def lock_held():
        try:
            return "".join(db.sql(held_q).split())
        except Exception:  # noqa: BLE001
            return ""
    spid = ""
    for _ in range(6):
        r.sleep(10)
        try:
            spid = "".join(db.sql(f"SET NOCOUNT ON; SELECT TOP 1 request_session_id FROM sys.dm_tran_locks WHERE "
                                  f"resource_type = 'OBJECT' AND resource_database_id = DB_ID() AND "
                                  f"resource_associated_entity_id = {plid} AND request_mode = 'Sch-M' AND request_status "
                                  "= 'GRANT' ORDER BY request_session_id;\n").split())
        except Exception:  # noqa: BLE001
            spid = ""
        if spid.isdigit():
            break
        spid = ""
    lock0, waiters, stop = lock_held(), [], threading.Event()

    def sample():   # the sessions the lock blocks, every 30 s while it's held
        while spid and locker.poll() is None and not stop.is_set():
            try:
                out = r.src(f"SET NOCOUNT ON; SELECT s.login_name + ' ' + s.program_name + ' ' + DB_NAME(r.database_id) "
                            "+ ' ' + r.wait_type FROM sys.dm_exec_requests r JOIN sys.dm_exec_sessions s ON s.session_id "
                            f"= r.session_id WHERE r.blocking_session_id = {spid};\n", "master")
                waiters.extend(ln.strip() for ln in out.splitlines() if ln.strip())
            except Exception:  # noqa: BLE001
                pass
            stop.wait(30)
    sampler = threading.Thread(target=sample, daemon=True)
    sampler.start()

    r.pipelines_create([r.obj(x) for x in tabs])
    r.update(fp_tables=tabs)
    if r.q_or(f"SELECT COUNT(*) FROM {t}.p_ok") != "10":
        r.update(fp_tables=tabs)
    lock1 = lock_held()
    seen = {}
    for w in waiters:
        seen[w] = seen.get(w, 0) + 1
    r.observe("lock-held", f"Sch-M on p_locked: {lock0 or '?'} before the pipeline started (holder session "
              f"{spid or 'not found in 60 s, so no sessions sampled'}), {lock1 or '?'} after the first load "
              f"({lock_min}-minute lock); sessions it blocked (sampled every 30 s): "
              f"{'; '.join(f'{n} {w}' for w, n in sorted(seen.items()))}")
    for x in tabs:
        e = " ".join(r.errs_for(x))
        msg = f"; {(r.msgs_for(x) or [''])[0][:220]}" if e else ""
        r.observe(x, f"rows {r.q_or(f'SELECT COUNT(*) FROM {t}.{x}')}; errors: {e or 'none'}{msg}")
    r.observe("update-chain", f"state {r.state}; all errors: {' '.join(r.errs) or 'none'}; {r.chain}")

    db.sql("INSERT INTO lfcddemo.p_ok (id, v) VALUES (11, 'after');\n")
    ok = r.settle_rows(f"SELECT COUNT(*) FROM {t}.p_ok", "11", fp_tables=tabs)
    r.check("others-keep-loading", ok, f"p_ok picked up a new row while the other tables failed (errors: "
            f"{' '.join(r.errs) or 'none'})", f"p_ok rows {r.q_or(f'SELECT COUNT(*) FROM {t}.p_ok')}; errors: "
            f"{' '.join(r.errs) or 'none'}")

    def ciideny(want, name):   # up to 4 updates until the rows arrive or the table has an error
        r.settle_rows(f"SELECT COUNT(*) FROM {t}.p_ciideny", want, "p_ciideny", fp_tables=tabs)
        e = " ".join(r.errs_for("p_ciideny"))
        msg = f"; {(r.msgs_for('p_ciideny') or [''])[0][:220]}" if e else ""
        cols = r.q_or(f"SELECT CONCAT_WS(',', COLLECT_LIST(column_name)) FROM `{r.catalog}`.information_schema.columns "
                      f"WHERE table_schema = '{r.schema}' AND table_name = 'p_ciideny'")
        r.observe(name, f"rows {r.rows} (source {want}); columns {cols}; errors: {e or 'none'}{msg}")
    db.sql("INSERT INTO lfcddemo.p_ciideny (id, v) VALUES (11, 'after');\n")
    ciideny("11", "ciideny-row-after-load")
    db.sql("ALTER TABLE lfcddemo.p_ciideny ADD c INT NULL;\n")
    db.sql("INSERT INTO lfcddemo.p_ciideny (id, v, c) VALUES (12, 'ddl', 1);\n")
    ciideny("12", "ciideny-column-after-load")
    inst = db.sql("SET NOCOUNT ON; SELECT capture_instance FROM cdc.change_tables WHERE source_object_id = "
                  "OBJECT_ID('lfcddemo.p_ciideny');\n")
    r.observe("ciideny-capture-instances", " ".join(inst.split()))

    locker.wait()          # the lock is released when its LOCK_MIN minutes are up
    stop.set()
    sampler.join(timeout=60)
    db.sql(f"REVOKE SELECT ON lfcddemo.p_noselect TO {u};\n{CT_OF}EXEC ('REVOKE SELECT ON ' + @ct + ' TO {u}');\n"
           f"{CII_OF}IF @cii IS NOT NULL EXEC ('REVOKE UPDATE ON dbo.' + @cii + ' TO {u}');\n")
    db.track("ct", ["p_notrack"])
    r.sleep(r.wait)

    def want(x):   # p_ciideny got two rows after the load
        return "12" if x == "p_ciideny" else "10"

    def count(x):
        return (r.q_or(f"SELECT COUNT(*) FROM {t}.{x}").splitlines() or [""])[0][:40]
    fr = [x for x in ("p_noselect", "p_notrack", "p_cdcdeny", "p_ciideny", "p_locked") if count(x) != want(x)]
    if fr:
        r.update(fr, fp_tables=tabs)
        # standard CDC: the gateway snapshots the refreshed tables again, so the tables can arrive a few updates later
        for _ in range(3):
            if all(count(x) == want(x) for x in fr):
                break
            r.sleep(r.wait)
            r.update(fp_tables=tabs)
        bad = [f"{x}(rows {count(x)}; errors {''.join(r.errs_for(x))})" for x in fr if count(x) != want(x)]
        r.check("fix-then-refresh-recovers", not bad,
                f"after fixing the source, a full refresh of {','.join(fr)} loads each table's source rows",
                f"after fixing and refreshing {','.join(fr)}, still off: {' '.join(bad)}")
    r.result_md("sqlserver-permissions")
