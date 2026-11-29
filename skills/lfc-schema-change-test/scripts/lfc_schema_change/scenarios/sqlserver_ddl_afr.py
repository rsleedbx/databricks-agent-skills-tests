"""sqlserver-ddl-afr: which SQL Server DDL needs a full refresh, and does auto_full_refresh_policy do it on its own? Each
operation (widen, narrow, rename, drop a column, a new primary key) on three tables: <op>_off (CDC, no policy), <op>_on
(CDC, the policy), <op>_ct (change tracking; none for pk)."""
from __future__ import annotations

import re

SHORT = "ddlafr"
OPS = ("widen", "narrow", "rename", "dropcol", "pk")
REFRESH = re.compile("CDC_INCOMPATIBLE_SCHEMA_CHANGES|PRIMARY_KEY_CHANGE|DDL_NOT_SUPPORTED|UNTRACEABLE|CDC_LOG_TRUNCATED")


def tables() -> list:
    return [t for o in OPS for t in (f"{o}_off", f"{o}_on", *([] if o == "pk" else [f"{o}_ct"]))]


def ddl(op: str, t: str) -> str:
    if op == "widen":
        return f"ALTER TABLE lfcddemo.{t} ALTER COLUMN v VARCHAR(50);\n"
    if op == "narrow":
        return f"ALTER TABLE lfcddemo.{t} ALTER COLUMN v VARCHAR(10);\n"
    if op == "rename":   # sp_rename of a CDC-captured column is refused (Msg 4928): CDC off around it on the CDC tables
        off = "" if t.endswith("_ct") else (f"EXEC sys.sp_cdc_disable_table @source_schema = 'lfcddemo', @source_name = "
                                            f"'{t}', @capture_instance = 'all';\n")
        return off + f"EXEC sp_rename 'lfcddemo.{t}.v', 'v2', 'COLUMN';\n"
    if op == "dropcol":
        return f"ALTER TABLE lfcddemo.{t} DROP COLUMN x;\n"
    # SQL Server refuses to drop the index CDC uses (Msg 22979): CDC off, the new key, CDC on again afterwards
    return (f"EXEC sys.sp_cdc_disable_table @source_schema = 'lfcddemo', @source_name = '{t}', @capture_instance = 'all';\n"
            f"ALTER TABLE lfcddemo.{t} DROP CONSTRAINT pk_{t};\nALTER TABLE lfcddemo.{t} ADD CONSTRAINT pk_{t} PRIMARY KEY "
            "(id, k);\n")


def run(r) -> None:
    db, t, tabs = r.db, r.t, tables()
    db.create("".join(f"CREATE TABLE lfcddemo.{x} (id INT NOT NULL, k INT NOT NULL DEFAULT 0, v VARCHAR(20), x INT, "
                      f"CONSTRAINT pk_{x} PRIMARY KEY (id));\n" for x in tabs))
    for x in tabs:
        db.fill(x, 10)
    db.utility_objects()
    db.track("ct", [x for x in tabs if x.endswith("_ct")])
    db.track("cdc", [x for x in tabs if not x.endswith("_ct")])
    r.pipelines_create([r.obj(x, auto_full_refresh=x.endswith("_on")) for x in tabs])

    def count(x):
        return r.q_or(f"SELECT COUNT(*) FROM {t}.{x}")

    def allrows():
        return r.q_or("SELECT " + ", ".join(f"(SELECT COUNT(*) FROM {t}.{x})" for x in tabs)).replace("\t", " ")

    want = " ".join(["10"] * len(tabs))
    r.update(fp_tables=tabs)
    got = allrows()
    if got != want:
        r.update(fp_tables=tabs)
        got = allrows()
    if got != want:
        raise r.Setup(f"baseline rows wrong: {got}; {' '.join(r.errs)}")
    for o in OPS:
        for x in (f"{o}_off", f"{o}_on", f"{o}_ct"):
            if x == "pk_ct":
                continue
            ins = "" if x.startswith(("pk_o", "rename_o")) else f"INSERT INTO lfcddemo.{x} (id) VALUES (11);\n"
            try:
                db.sql(ddl(o, x) + "GO\n" + ins)
            except Exception as e:  # noqa: BLE001  shown, the run goes on (as the shell did)
                r.log(f"source DDL on {x} failed: {str(e)[:200]}")
    again = ["pk_off", "pk_on", "rename_off", "rename_on"]
    db.track("cdc", again)
    for x in again:
        db.sql(f"INSERT INTO lfcddemo.{x} (id) VALUES (11);\n")
    for _ in range(4):
        r.sleep(r.wait)
        r.update(fp_tables=tabs)
        if all(r.errs_for(x) or count(x) == "11" for x in tabs):
            break
    errs = {x: r.errs_for(x) for x in tabs}

    def cols(x):
        return r.q_or(f"SELECT CONCAT_WS(',', COLLECT_LIST(CONCAT(column_name, ':', data_type))) FROM "
                      f"`{r.catalog}`.information_schema.columns WHERE table_schema = '{r.schema}' AND table_name = '{x}'")

    for x in tabs:
        e = " ".join(errs[x])
        msg = f"; {(r.msgs_for(x) or [''])[0][:160]}" if e else ""
        r.observe(f"{x}-after-ddl", f"errors: {e or 'none'}{msg}; rows {count(x)}; columns {cols(x)}")
    for _ in range(3):
        if all(count(f"{o}_on") == "11" for o in OPS):
            break
        r.update(fp_tables=tabs)
    for o in OPS:
        rows, e = count(f"{o}_on"), " ".join(errs[f"{o}_off"])
        if not e:
            r.observe(f"{o}-inline", f"no error without the policy ({o}_off rows {count(f'{o}_off')}, columns "
                      f"{cols(f'{o}_off')}); with it {o}_on rows {rows}")
        elif REFRESH.search(e):
            r.check(f"{o}-afr-recovers", rows == "11",
                    f"{o}_off asked for a full refresh ({e}); {o}_on recovered on its own: 11 rows, columns {cols(f'{o}_on')}",
                    f"{o}_off: {e}; {o}_on rows {rows}, errors {' '.join(r.errs_for(f'{o}_on'))}")
        else:
            r.observe(f"{o}-other-error", f"{o}_off: {e} (not a full-refresh error); {o}_on rows {rows}")
    fr = [x for x in tabs if not x.endswith("_on") and count(x) != "11"]
    if fr:
        r.update(fr, fp_tables=tabs)
        # standard CDC: the gateway snapshots the refreshed tables again, so their rows can arrive a few updates later
        for _ in range(3):
            if all(count(x) == "11" for x in fr):
                break
            r.sleep(r.wait)
            r.update(fp_tables=tabs)
        bad = [x for x in fr if count(x) != "11"]
        r.check("full-refresh-recovers", not bad, f"full refresh of {','.join(fr)}: 11 rows each",
                f"still short after refreshing {','.join(fr)}: {' '.join(bad)}; errors: {' '.join(r.errs) or 'none'}")
    r.result_md("sqlserver-ddl-afr")
