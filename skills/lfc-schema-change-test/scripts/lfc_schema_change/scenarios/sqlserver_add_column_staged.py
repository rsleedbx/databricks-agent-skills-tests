"""sqlserver-add-column-staged: can a column with a default be added without a full refresh by staging it? ADD the column
nullable, fill it with UPDATEs, then ADD the default as a constraint; on CDC and change tracking, with ADD ... NOT NULL
DEFAULT as the control (direct_*) and ALTER COLUMN ... NOT NULL afterwards observed. GATEWAY_COMPUTE=classic puts the
gateway on a classic cluster."""
from __future__ import annotations

SHORT = "addcolstg"
MODES = ("cdc", "ct")


def run(r) -> None:
    db, t = r.db, r.t
    tabs = [x for m in MODES for x in (f"direct_{m}", f"staged_{m}")]
    db.create("".join(f"CREATE TABLE lfcddemo.{x} (id INT NOT NULL, v VARCHAR(20), x INT, CONSTRAINT pk_{x} PRIMARY KEY "
                      "(id));\n" for x in tabs))
    for x in tabs:
        db.fill(x, 10)
    db.utility_objects()
    db.track("cdc", ["direct_cdc", "staged_cdc"])
    db.track("ct", ["direct_ct", "staged_ct"])
    r.pipelines_create([r.obj(x) for x in tabs])

    def count(x):
        return r.q_or(f"SELECT COUNT(*) FROM {t}.{x}")

    def cval(x):   # rows with c = 7
        return r.q_or(f"SELECT COALESCE(CAST(SUM(CASE WHEN c = 7 THEN 1 ELSE 0 END) AS STRING), 'no c') FROM {t}.{x}")

    def cols(x):
        return r.q_or(f"SELECT CONCAT_WS(',', COLLECT_LIST(column_name)) FROM `{r.catalog}`.information_schema.columns "
                      f"WHERE table_schema = '{r.schema}' AND table_name = '{x}'")

    def wait_for(test, tables):   # up to 4 updates until each table passes test or asks for a refresh
        for _ in range(4):
            r.sleep(r.wait)
            r.update(fp_tables=tabs)
            if all(r.needs_refresh(x) or test(x) for x in tables):
                return

    def errs(x):
        return " ".join(r.errs_for(x)) or "none"

    def first_msg(x):
        return (r.msgs_for(x) or [""])[0]

    r.update(fp_tables=tabs)
    for _ in range(5):
        if all(count(x) == "10" for x in tabs):
            break
        r.sleep(r.wait)
        r.update(fp_tables=tabs)
    else:
        raise r.Setup(f"baseline rows wrong; {' '.join(r.errs)}")
    for m in MODES:
        db.sql(f"ALTER TABLE lfcddemo.direct_{m} ADD c INT NOT NULL CONSTRAINT df_direct_{m} DEFAULT 7;\nGO\n"
               f"INSERT INTO lfcddemo.direct_{m} (id, v) VALUES (11, 'after');\n"
               f"ALTER TABLE lfcddemo.staged_{m} ADD c INT NULL;\nGO\n"
               f"INSERT INTO lfcddemo.staged_{m} (id, v, c) VALUES (11, 'after', 7);\n")
    wait_for(lambda x: count(x) == "11", tabs)
    for m in MODES:
        e = r.errs_for(f"direct_{m}")
        if r.has("ADD_COLUMN_WITH_BACKFILL", f"direct_{m}"):
            r.claim(f"direct-{m}-needs-refresh", "PASS", f"ADD c NOT NULL DEFAULT 7: {' '.join(e)}")
        else:
            r.observe(f"direct-{m}-needs-refresh", f"errors: {' '.join(e) or 'none'}; rows {count(f'direct_{m}')}; "
                      f"columns {cols(f'direct_{m}')}")
        s = f"staged_{m}"
        r.check(f"staged-{m}-1-add-nullable",
                not r.needs_refresh(s) and count(s) == "11" and "c" in cols(s).split(","),
                f"no refresh needed; 11 rows; c in the destination; rows with c = 7: {cval(s)}",
                f"errors: {errs(s)} {first_msg(s)}; rows {count(s)}; columns {cols(s)}")
    for m in MODES:
        db.sql(f"UPDATE lfcddemo.staged_{m} SET c = 7 WHERE id BETWEEN 1 AND 5;\n"
               f"UPDATE lfcddemo.staged_{m} SET c = 7 WHERE c IS NULL;\n")
    staged = [f"staged_{m}" for m in MODES]
    wait_for(lambda x: cval(x) == "11", staged)
    for s, m in zip(staged, MODES):
        r.check(f"staged-{m}-2-backfill-by-update", not r.needs_refresh(s) and cval(s) == "11",
                "no refresh needed; all 11 rows have c = 7",
                f"errors: {errs(s)} {first_msg(s)}; rows with c = 7: {cval(s)} of {count(s)}")
    for m in MODES:
        db.sql(f"ALTER TABLE lfcddemo.staged_{m} ADD CONSTRAINT df_staged_{m} DEFAULT 7 FOR c;\nGO\n"
               f"INSERT INTO lfcddemo.staged_{m} (id, v) VALUES (12, 'default');\n")
    wait_for(lambda x: count(x) == "12", staged)
    for s, m in zip(staged, MODES):
        r.check(f"staged-{m}-3-default-later", not r.needs_refresh(s) and count(s) == "12" and cval(s) == "12",
                "no refresh needed; 12 rows, all with c = 7 (the new row from the default)",
                f"errors: {errs(s)} {first_msg(s)}; rows {count(s)}; with c = 7: {cval(s)}")
    for m in MODES:
        db.sql(f"ALTER TABLE lfcddemo.staged_{m} ALTER COLUMN c INT NOT NULL;\nGO\n"
               f"INSERT INTO lfcddemo.staged_{m} (id, v) VALUES (13, 'notnull');\n")
    wait_for(lambda x: count(x) == "13", staged)
    for s, m in zip(staged, MODES):
        e = r.errs_for(s)
        msg = f"; {first_msg(s)[:160]}" if e else ""
        r.observe(f"staged-{m}-4-not-null", f"errors: {' '.join(e) or 'none'}{msg}; rows {count(s)}; with c = 7: {cval(s)}")
    r.result_md("sqlserver-add-column-staged")
