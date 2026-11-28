"""sqlserver-cii-deny: on a CDC table, does a column added after the first load need the login's UPDATE on the utility
objects' lakeflowCaptureInstanceInfo table? CII_DENY=1 (default) denies it: the documented behavior is that the column
arrives but rows after it don't, with no error (committedCursor stays NULL). CII_DENY=0 grants it: the row arrives."""
from __future__ import annotations

import re

SHORT = "cii"


def run(r) -> None:
    db, t = r.db, r.t
    deny = r.e.get("CII_DENY", "1") == "1"
    r.conf["cii_deny"] = "1" if deny else "0"
    title = f"sqlserver-cii-deny (CII_DENY={r.conf['cii_deny']})"
    db.create("CREATE TABLE lfcddemo.p_cii (id INT NOT NULL PRIMARY KEY, v VARCHAR(20));")
    db.fill("p_cii", 10)
    db.utility_objects()
    db.track("cdc", ["p_cii"])
    cii = db.sql("SET NOCOUNT ON; SELECT TOP 1 name FROM sys.tables WHERE name LIKE 'lakeflowCaptureInstanceInfo%';\n").strip()
    if not re.fullmatch(r"lakeflowCaptureInstanceInfo[A-Za-z0-9_]*", cii):
        r.claim("setup", "FAIL", f"no lakeflowCaptureInstanceInfo table found (got '{cii[:120]}')")
        r.result_md(title)
        return
    if deny:
        db.sql(f"DENY UPDATE ON dbo.{cii} TO {r.conn_user};\n")
    perm = "".join(db.sql(f"SET NOCOUNT ON; SELECT ISNULL(MAX(state_desc), 'none') FROM sys.database_permissions WHERE "
                          f"major_id = OBJECT_ID('dbo.{cii}') AND permission_name = 'UPDATE' AND grantee_principal_id = "
                          f"USER_ID('{r.conn_user}');\n").split())
    if deny and perm != "DENY":
        r.claim("setup", "FAIL", f"DENY UPDATE on dbo.{cii} to {r.conn_user} didn't take (permission state: {perm[:120]})")
        r.result_md(title)
        return
    r.observe("setup", f"CDC on p_cii; UPDATE on dbo.{cii} {'denied' if deny else 'granted'} to the login (permission "
              f"state: {perm})")
    fp = ["p_cii"]
    r.pipelines_create([r.obj("p_cii")])
    r.update(fp_tables=fp)
    if r.q_or(f"SELECT COUNT(*) FROM {t}.p_cii") != "10":
        r.update(fp_tables=fp)

    def cols():
        return r.q_or(f"SELECT CONCAT_WS(',', COLLECT_LIST(column_name)) FROM `{r.catalog}`.information_schema.columns "
                      f"WHERE table_schema = '{r.schema}' AND table_name = 'p_cii'")

    def info():
        out = db.sql(f"SET NOCOUNT ON; SELECT CONCAT(oldCaptureInstance, ' -> ', newCaptureInstance, ', committedCursor ', "
                     f"ISNULL(committedCursor, 'NULL'), ', triggerReinit ', triggerReinit) FROM dbo.{cii} WHERE tableName = "
                     "'p_cii';\nSELECT STRING_AGG(capture_instance, ' ') FROM cdc.change_tables WHERE source_object_id = "
                     "OBJECT_ID('lfcddemo.p_cii');\n")
        lines = [ln.strip() for ln in out.splitlines() if ln.strip()]
        return "; capture instances: ".join(lines)

    def step(want: str, name: str) -> bool:   # up to 4 updates until the rows arrive or the table has an error
        ok = r.settle_rows(f"SELECT COUNT(*) FROM {t}.p_cii", want, "p_cii", fp_tables=fp)
        terrs = " ".join(r.errs_for("p_cii"))
        msg = f"; {(r.msgs_for('p_cii') or [''])[0][:200]}" if terrs else ""
        ids = r.q_or(f"SELECT CONCAT_WS(',', COLLECT_LIST(id)) FROM (SELECT id FROM {t}.p_cii WHERE id > 10 ORDER BY id)")
        r.observe(name, f"rows {r.rows} (source {want}); ids {ids}; columns {cols()}; errors: {terrs or 'none'}{msg}; "
                  f"source: {info()}")
        return ok

    r.observe("after-load", f"rows {r.q_or(f'SELECT COUNT(*) FROM {t}.p_cii')}; columns {cols()}; source: {info()}")
    db.sql("INSERT INTO lfcddemo.p_cii (id, v) VALUES (11, 'after');\n")
    if not step("11", "row-after-load"):
        r.claim("row-after-load", "FAIL", f"a plain row after the load didn't arrive (rows {r.rows}; errors "
                f"{' '.join(r.errs_for('p_cii')) or 'none'}): the ADD COLUMN step can't be judged")
        r.result_md(title)
        return
    db.sql("ALTER TABLE lfcddemo.p_cii ADD c INT NULL;\n")
    db.sql("INSERT INTO lfcddemo.p_cii (id, v, c) VALUES (12, 'ddl', 1);\n")
    arrived = step("12", "column-after-load")
    c, i, terrs = cols(), info(), " ".join(r.errs_for("p_cii"))
    if not deny:
        r.check("column-row-arrives", arrived, f"after ADD COLUMN the new row arrived (UPDATE on {cii} granted)",
                f"after ADD COLUMN the new row didn't arrive in 4 updates (UPDATE on {cii} granted); errors "
                f"{terrs or 'none'}; source: {i}")
    elif arrived:
        r.claim("column-row-stops-when-denied", "FAIL", f"after ADD COLUMN the new row arrived although UPDATE on {cii} "
                "is denied: the documented behavior changed")
    elif terrs:
        r.claim("column-row-stops-when-denied", "FAIL", f"the row didn't arrive, but with an error on p_cii ({terrs}): "
                f"no longer silent; {(r.msgs_for('p_cii') or [''])[0][:200]}")
    elif "c" not in c.split(",") or "committedCursor NULL" not in i:
        r.claim("column-row-stops-when-denied", "FAIL", f"the row didn't arrive, but not the documented way (columns {c}; "
                f"source: {i}): the stop is another cause")
    else:
        r.claim("column-row-stops-when-denied", "PASS", f"after ADD COLUMN column c arrived but the new row didn't (4 "
                f"updates), no error, committedCursor NULL (UPDATE on {cii} denied), as documented; source: {i}")
    r.result_md(title)
