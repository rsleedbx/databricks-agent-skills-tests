"""sqlserver-cdf: can the destination streaming tables' change data feed be read, and what does it show for an insert,
an update and a delete? cdf1 (change tracking, SCD type 1) and cdf2 (CDC, SCD type 2), 5 rows each."""
from __future__ import annotations

SHORT = "cdf"
TAB = "\t"


def run(r) -> None:
    db, t = r.db, r.t
    db.create("CREATE TABLE lfcddemo.cdf1 (id INT NOT NULL PRIMARY KEY, v VARCHAR(20));\n"
              "CREATE TABLE lfcddemo.cdf2 (id INT NOT NULL PRIMARY KEY, v VARCHAR(20));")
    db.fill("cdf1", 5)
    db.fill("cdf2", 5)
    db.utility_objects()
    db.track("ct", ["cdf1"])
    db.track("cdc", ["cdf2"])
    fp = ["cdf1", "cdf2"]
    r.pipelines_create([r.obj("cdf1"), r.obj("cdf2", scd="SCD_TYPE_2")])
    r.update(fp_tables=fp)
    if r.q_or(f"SELECT COUNT(*) FROM {t}.cdf1") != "5":
        r.update(fp_tables=fp)

    def hist(x):
        return r.q_or(f"SELECT CONCAT_WS(' ', COLLECT_LIST(CONCAT(version, ':', operation))) FROM (SELECT version, "
                      f"operation FROM (DESCRIBE HISTORY {t}.{x}) ORDER BY version)")[:240]

    for x in fp:
        prop = r.q_or(f"SHOW TBLPROPERTIES {t}.{x} ('delta.enableChangeDataFeed')").split(TAB)[-1]
        r.observe(f"{x}-cdf-property", f"delta.enableChangeDataFeed: {prop}; history: {hist(x)}")
        r.observe(f"{x}-from-v0", r.q_or(f"SELECT COUNT(*) FROM table_changes('`{r.catalog}`.{r.schema}.{x}', 0)")[:160])
    v1 = r.q_or(f"SELECT MAX(version) FROM (DESCRIBE HISTORY {t}.cdf1)")
    v2 = r.q_or(f"SELECT MAX(version) FROM (DESCRIBE HISTORY {t}.cdf2)")
    db.sql("".join(f"INSERT INTO lfcddemo.{x} (id, v) VALUES (6, 'new'); UPDATE lfcddemo.{x} SET v = 'changed' WHERE id = 2; "
                   f"DELETE FROM lfcddemo.{x} WHERE id = 3;\n" for x in fp))
    r.settle_rows(f"SELECT (SELECT COUNT(*) FROM {t}.cdf1), (SELECT COUNT(*) FROM {t}.cdf1 WHERE v = 'changed')",
                  TAB.join(["5", "1"]), fp_tables=fp)

    def changes(x, v):
        after = int(v) + 1 if v.isdigit() else 1
        return r.q_or(f"SELECT CONCAT_WS(', ', COLLECT_LIST(c)) FROM (SELECT CONCAT(_change_type, ' id ', id, ' ', "
                      f"COALESCE(v, 'null')) AS c FROM table_changes('`{r.catalog}`.{r.schema}.{x}', {after}) ORDER BY "
                      "_commit_version, id, _change_type)")[:400]
    c1, c2 = changes("cdf1", v1), changes("cdf2", v2)
    r.observe("cdf1-changes", f"SCD type 1, change tracking, from the version after the load: {c1}")
    r.observe("cdf2-changes", f"SCD type 2, CDC, from the version after the load: {c2}")
    ok = ("insert id 6" in c1 and "update_postimage id 2 changed" in c1 and "delete id 3" in c1)
    r.check("cdf-scd1-readable", ok, "table_changes() shows the insert, the update (pre/post image) and the delete",
            f"cdf1 changes: {c1 or 'none'}")
    r.observe("history-after", f"cdf1: {hist('cdf1')}; cdf2: {hist('cdf2')}")
    r.result_md("sqlserver-cdf")
