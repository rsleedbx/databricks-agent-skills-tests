"""sqlserver-table-lifecycle: what a SQL Server source table's lifecycle does to a Lakeflow Connect pipeline, for a
change-tracking and a CDC table each. Is change data feed on for the destination streaming tables, and can table_changes()
read it (#3); DELETE every row and INSERT again: applied incrementally (#6); add a table to the ingestion definition:
does it need a full refresh, and are the other tables reset (#4); TRUNCATE: refused on a CDC table by SQL Server, and on
change tracking what the pipeline does (#6); DROP and recreate with tracking set up again, and does a full refresh of
that table recover it (#5, #6).
"""
from __future__ import annotations

import datetime as dt

from ._shell import (
    cells,
    cut_f,
    err_note,
    errs_text,
    flat,
    grep1,
    head1,
    output_of,
    quiet,
)

SHORT = "life"
TABLES = ("ctdel", "cdcdel", "cttr", "cdctr", "ctdrop", "cdcdrop", "ctnew")
FP = ["ctdel", "cdcdel", "cttr", "cdctr", "ctdrop", "cdcdrop"]   # ctnew joins once it's in the ingestion definition
SIX_TENS = "10 10 10 10 10 10"
TEN_TEN, TEN_ELEVEN, FIVE_FIVE, SIX_SIX = "10\t10", "10\t11", "5\t5", "6\t6"
RELOAD = """DELETE FROM lfcddemo.ctdel; DELETE FROM lfcddemo.cdcdel;
INSERT INTO lfcddemo.ctdel (id, v) SELECT TOP 10 ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 'reload' FROM sys.all_objects;
INSERT INTO lfcddemo.cdcdel (id, v) SELECT TOP 10 ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 'reload' FROM sys.all_objects;
"""
TRUNCATE_CDC = "TRUNCATE TABLE lfcddemo.cdctr;\n"
TRUNCATE_CT = ("TRUNCATE TABLE lfcddemo.cttr;\nINSERT INTO lfcddemo.cttr (id, v) SELECT TOP 5 ROW_NUMBER() OVER "
               "(ORDER BY (SELECT 1)), 'after_truncate' FROM sys.all_objects;\n")
# the documented way on CDC: disable CDC, TRUNCATE, the inserts (CDC is set up again after it, by the caller)
CDC_TRUNCATE = ("EXEC sys.sp_cdc_disable_table @source_schema = 'lfcddemo', @source_name = 'cdctr', "
                "@capture_instance = 'all';\nTRUNCATE TABLE lfcddemo.cdctr;\nINSERT INTO lfcddemo.cdctr (id, v) SELECT "
                "TOP 5 ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 'after_truncate' FROM sys.all_objects;\n")
DROP_RECREATE = """EXEC sys.sp_cdc_disable_table @source_schema = 'lfcddemo', @source_name = 'cdcdrop', @capture_instance = 'all';
DROP TABLE lfcddemo.ctdrop; DROP TABLE lfcddemo.cdcdrop;
GO
CREATE TABLE lfcddemo.ctdrop (id INT NOT NULL PRIMARY KEY, v VARCHAR(20));
CREATE TABLE lfcddemo.cdcdrop (id INT NOT NULL PRIMARY KEY, v VARCHAR(20));
GO
INSERT INTO lfcddemo.ctdrop (id, v) SELECT TOP 5 ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 'recreated' FROM sys.all_objects;
INSERT INTO lfcddemo.cdcdrop (id, v) SELECT TOP 5 ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 'recreated' FROM sys.all_objects;
"""


def select(*columns: str) -> str:
    return "SELECT " + ", ".join(columns)


def run(r) -> None:
    db, t = r.db, r.t
    fp = list(FP)
    db.create("".join(f"CREATE TABLE lfcddemo.{x} (id INT NOT NULL PRIMARY KEY, v VARCHAR(20));\n" for x in TABLES))
    for x in TABLES:
        db.fill(x, 10)
    db.utility_objects()
    db.track("ct", ["ctdel", "cttr", "ctdrop", "ctnew"])
    db.track("cdc", ["cdcdel", "cdctr", "cdcdrop"])
    seen = r.rq("SELECT (SELECT COUNT(*) FROM lfcddemo.ctdel) AS a, (SELECT COUNT(*) FROM lfcddemo.cdcdrop) AS b")
    if seen != TEN_TEN:
        raise r.Setup(f"serverless can't read the source through {r.connection}: {seen}")
    objs = [r.obj(x) for x in fp]
    r.pipelines_create(objs)

    def counts(tabs) -> str:
        return cells(r.q_or(select(*(f"(SELECT COUNT(*) FROM {t}.{x})" for x in tabs))))

    def changes(table: str, frm) -> str:
        return r.q_or(f"SELECT _change_type, COUNT(*) FROM table_changes('`{r.catalog}`.{r.schema}.{table}', {frm}) "
                      "GROUP BY 1 ORDER BY 1")

    # baseline: a row count of 10 per table
    r.update(fp_tables=fp)
    got = counts(fp)
    if got != SIX_TENS:
        r.update(fp_tables=fp)
        got = counts(fp)
    if got != SIX_TENS:
        r.log(f"baseline row counts wrong ({' '.join(fp)}): {got}; {' '.join(r.errs)}")
        r.failed = True
        return

    # #3: change data feed on the destination
    cdf = cut_f(r.q_or(f"SHOW TBLPROPERTIES {t}.ctdel ('delta.enableChangeDataFeed')"), 2)
    r.observe("cdf-property", f"delta.enableChangeDataFeed on a destination table: {cdf or 'not set'}")
    r.observe("cdf-table-changes", f"table_changes() on ctdel after the first load: {flat(changes('ctdel', 0)) or 'no rows'}")
    # version 0 (the pipeline's create) has no change data (DELTA_MISSING_CHANGE_DATA, 2026-10-21): read from the first
    # version after change data feed was turned on, as DESCRIBE HISTORY shows
    frm = r.q_or(f"SELECT MIN(version) FROM (DESCRIBE HISTORY {t}.ctdel) WHERE version > 0").strip() or "1"
    hist = r.q_or(f"SELECT CONCAT_WS(' ', COLLECT_LIST(CONCAT(version, ':', operation))) FROM (SELECT version, "
                  f"operation FROM (DESCRIBE HISTORY {t}.ctdel) ORDER BY version)")[:200]
    r.observe(f"cdf-table-changes-from-v{frm}", f"table_changes() on ctdel from version {frm}: "
              f"{flat(changes('ctdel', frm)) or 'no rows'}; history: {hist}")

    # #6: DELETE every row, then INSERT them again
    quiet(r, RELOAD)
    ok = r.settle_rows(select(f"(SELECT SUM(CASE WHEN v = 'reload' THEN 1 ELSE 0 END) FROM {t}.ctdel)",
                              f"(SELECT SUM(CASE WHEN v = 'reload' THEN 1 ELSE 0 END) FROM {t}.cdcdel)"),
                       TEN_TEN, fp_tables=fp)
    e_del = r.errs_for("ctdel") + r.errs_for("cdcdel")
    if ok and not e_del:
        r.claim("delete-all-insert-incremental", "PASS", "ctdel and cdcdel: 10 rows each now 'reload', no error and "
                f"no full refresh ({r.chain})")
    else:
        reload_rows = cells(r.q_or(select(f"(SELECT COUNT(*) FROM {t}.ctdel WHERE v = 'reload')",
                                          f"(SELECT COUNT(*) FROM {t}.cdcdel WHERE v = 'reload')")))
        r.claim("delete-all-insert-incremental", "FAIL", f"reload rows: {reload_rows}; errors: {errs_text(e_del)}")
    r.observe("cdf-after-reload", f"table_changes() on cdcdel after the reload: {flat(changes('cdcdel', 0)) or 'no rows'}")

    # #4: add a table to the ingestion definition
    quiet(r, "INSERT INTO lfcddemo.ctdel (id, v) VALUES (11, 'before_add');\n")
    objs.append(r.obj("ctnew"))
    r.set_objects(objs)
    fp.append("ctnew")
    t0 = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    r.update(fp_tables=fp)
    got = r.expect(TEN_ELEVEN, select(f"(SELECT COUNT(*) FROM {t}.ctnew)", f"(SELECT COUNT(*) FROM {t}.ctdel)"))
    if got == TEN_ELEVEN:
        r.claim("add-table-snapshots-new-table", "PASS", "ctnew loaded its 10 rows with no full refresh requested; "
                f"ctdel picked up its new row (11 rows) ({r.chain})")
    else:
        r.claim("add-table-snapshots-new-table", "FAIL", f"ctnew, ctdel rows: {cells(got)}; errors: "
                f"{errs_text(r.errs)} ({r.chain})")
    ops = r.q_or(f"SELECT CONCAT_WS(',', COLLECT_SET(operation)) FROM (DESCRIBE HISTORY {t}.cdcdrop) "
                 f"WHERE timestamp >= '{t0}'")
    n = r.q_or(f"SELECT COUNT(*) FROM {t}.cdcdrop")
    if "CREATE OR REPLACE" not in ops and "TRUNCATE" not in ops and n == "10":
        r.claim("add-table-others-not-reset", "PASS", f"cdcdrop kept its 10 rows; its operations since the change: "
                f"{ops or 'none'}")
    else:
        r.claim("add-table-others-not-reset", "FAIL", f"cdcdrop rows {n}; operations since the change: {ops or 'none'}")
    quiet(r, "INSERT INTO lfcddemo.ctnew (id, v) VALUES (11, 'after_add');\n")
    if r.settle_rows(f"SELECT COUNT(*) FROM {t}.ctnew", "11", fp_tables=fp):
        r.claim("add-table-then-incremental", "PASS", "a row inserted into ctnew after its snapshot arrived "
                "incrementally (11 rows)")
    else:
        r.claim("add-table-then-incremental", "FAIL", f"ctnew rows: {r.q_or(f'SELECT COUNT(*) FROM {t}.ctnew')}; "
                f"errors: {errs_text(r.errs)}")

    # #6: TRUNCATE on a CDC table (refused by SQL Server), then on a change-tracking table
    try:
        db.sql(TRUNCATE_CDC)
    except Exception as e:  # noqa: BLE001  the refusal is the answer
        r.claim("truncate-cdc-refused-by-sqlserver", "PASS", "SQL Server refuses TRUNCATE on a CDC table: "
                f"{grep1(output_of(e), '(?i)truncate', 160)}")
    else:
        r.claim("truncate-cdc-refused-by-sqlserver", "FAIL", "TRUNCATE on cdctr succeeded")
    try:
        db.sql(TRUNCATE_CT)
        allowed = "allowed"
    except Exception as e:  # noqa: BLE001
        allowed = f"refused: {head1(output_of(e), 160)}"
    r.observe("truncate-ct-allowed", f"TRUNCATE on the change-tracking table cttr: {allowed}")
    after_truncate = "SELECT COUNT(*), SUM(CASE WHEN v = 'after_truncate' THEN 1 ELSE 0 END) FROM {}.{}"
    r.settle_rows(after_truncate.format(t, "cttr"), FIVE_FIVE, fp_tables=fp)
    r.observe("truncate-ct-pipeline", "cttr after TRUNCATE + 5 inserts: rows, after_truncate rows: "
              f"{cells(r.q_or(after_truncate.format(t, 'cttr')))}; {err_note(r, 'cttr')}")

    # the documented way on CDC: disable CDC, TRUNCATE, the inserts, then CDC set up again
    quiet(r, CDC_TRUNCATE)
    db.track("cdc", ["cdctr"])
    r.settle_rows(after_truncate.format(t, "cdctr"), FIVE_FIVE, fp_tables=fp)
    r.observe("truncate-cdc-reenabled-pipeline", "cdctr after disable CDC, TRUNCATE, 5 inserts, CDC again: rows, "
              f"after_truncate rows: {cells(r.q_or(after_truncate.format(t, 'cdctr')))}; {err_note(r, 'cdctr')}")
    fr = [x for x in ("cttr", "cdctr") if r.q_or(f"SELECT COUNT(*) FROM {t}.{x}") != "5"]
    if fr:
        r.update(fr, fp_tables=fp)
        got = r.expect(FIVE_FIVE, select(f"(SELECT COUNT(*) FROM {t}.cttr)", f"(SELECT COUNT(*) FROM {t}.cdctr)"))
        if got == FIVE_FIVE:
            r.claim("truncate-full-refresh-recovers", "PASS", f"a full refresh of {','.join(fr)} leaves 5 rows each, "
                    "as in the source")
        else:
            r.claim("truncate-full-refresh-recovers", "FAIL", f"cttr, cdctr rows after refreshing {','.join(fr)}: "
                    f"{cells(got)}; errors: {errs_text(r.errs)}")

    # #5 / #6: DROP and recreate, tracking set up again
    quiet(r, DROP_RECREATE)
    db.track("ct", ["ctdrop"])
    db.track("cdc", ["cdcdrop"])
    r.settle_rows(select(f"(SELECT COUNT(*) FROM {t}.ctdrop)", f"(SELECT COUNT(*) FROM {t}.cdcdrop)"), FIVE_FIVE,
                  fp_tables=fp)
    for x in ("ctdrop", "cdcdrop"):
        recreated = cells(r.q_or(f"SELECT COUNT(*), SUM(CASE WHEN v = 'recreated' THEN 1 ELSE 0 END) FROM {t}.{x}"))
        r.observe(f"drop-recreate-{x}", "after DROP, CREATE, 5 inserts, tracking again: rows, recreated rows: "
                  f"{recreated}; {err_note(r, x)}")
    r.observe("drop-recreate-chain", f"updates after the drop: {r.chain}")
    r.update(["ctdrop", "cdcdrop"], fp_tables=fp)
    got = r.expect(FIVE_FIVE, select(f"(SELECT SUM(CASE WHEN v = 'recreated' THEN 1 ELSE 0 END) FROM {t}.ctdrop)",
                                     f"(SELECT SUM(CASE WHEN v = 'recreated' THEN 1 ELSE 0 END) FROM {t}.cdcdrop)"))
    if r.ok_state() and got == FIVE_FIVE:
        r.claim("drop-recreate-full-refresh-recovers", "PASS", "a full refresh of ctdrop and cdcdrop leaves the "
                "recreated tables' 5 rows each")
    else:
        r.claim("drop-recreate-full-refresh-recovers", "FAIL", f"after the refresh ({r.state}): recreated rows "
                f"{cells(got)}; errors: {errs_text(r.errs)}")
    quiet(r, "INSERT INTO lfcddemo.ctdrop (id, v) VALUES (6, 'after_refresh'); "
             "INSERT INTO lfcddemo.cdcdrop (id, v) VALUES (6, 'after_refresh');\n")
    both_six = select(f"(SELECT COUNT(*) FROM {t}.ctdrop)", f"(SELECT COUNT(*) FROM {t}.cdcdrop)")
    if r.settle_rows(both_six, SIX_SIX, fp_tables=fp):
        r.claim("drop-recreate-then-incremental", "PASS", "after the refresh, a new row in each recreated table "
                "arrives incrementally")
    else:
        r.claim("drop-recreate-then-incremental", "FAIL", f"rows: {cells(r.q_or(both_six))}; errors: "
                f"{errs_text(r.errs)}")
    r.result_md("sqlserver-table-lifecycle")
