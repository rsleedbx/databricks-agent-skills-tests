"""integrated-scd2-ct: SCD_TYPE_2 on a change-tracking table, on integrated CDC. Tables (10 rows each): s1ct (change tracking,
SCD type 1), s2ct (change tracking, SCD type 2), s2cdc (CDC, SCD type 2). Steps: A inserts 2 rows per table, A2 2 more,
B adds a nullable column and inserts 2; after each, the destination rows, s2ct's ids and the changes in the CDC staging
table per table are printed. Seen 2026-10-20: s2ct got none of A's or A2's rows until B's ADD COLUMN released them, and
then held B's; no error. SCD_TYPE_2 needs CDC on SQL Server. A diagnostic: it prints what it sees, claims nothing.
SERVER_STATE=1 grants the connection's login VIEW SERVER STATE for the run (revoked at the end): on change tracking, SCD
type 2 reads each change's commit time from sys.dm_tran_commit_table, which shows a login without it no rows.
Integrated CDC is fixed for this script. The run deletes its pipeline, schema and source database at the end.
"""
from __future__ import annotations

import contextlib

from ._shell import ask, cells, force_mode, quiet

SHORT = "scd2ct"
FP = ["s1ct", "s2ct", "s2cdc"]   # the early stop's counts (the staging table and the schema's columns are added by it)
SETUP = """CREATE TABLE lfcddemo.s1ct (id INT NOT NULL PRIMARY KEY, v VARCHAR(20));
CREATE TABLE lfcddemo.s2ct (id INT NOT NULL PRIMARY KEY, v VARCHAR(20));
CREATE TABLE lfcddemo.s2cdc (id INT NOT NULL PRIMARY KEY, v VARCHAR(20));
GO
INSERT INTO lfcddemo.s1ct (id, v) SELECT TOP 10 ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 'before' FROM sys.objects;
INSERT INTO lfcddemo.s2ct (id, v) SELECT TOP 10 ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 'before' FROM sys.objects;
INSERT INTO lfcddemo.s2cdc (id, v) SELECT TOP 10 ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 'before' FROM sys.objects;
"""
STEP_A = """INSERT INTO lfcddemo.s1ct (id, v) VALUES (11, 'a'), (12, 'a');
INSERT INTO lfcddemo.s2ct (id, v) VALUES (11, 'a'), (12, 'a');
INSERT INTO lfcddemo.s2cdc (id, v) VALUES (11, 'a'), (12, 'a');
"""
STEP_A2 = """INSERT INTO lfcddemo.s1ct (id, v) VALUES (21, 'a2'), (22, 'a2');
INSERT INTO lfcddemo.s2ct (id, v) VALUES (21, 'a2'), (22, 'a2');
INSERT INTO lfcddemo.s2cdc (id, v) VALUES (21, 'a2'), (22, 'a2');
"""
STEP_B = """ALTER TABLE lfcddemo.s1ct ADD c1 INT NULL;
ALTER TABLE lfcddemo.s2ct ADD c1 INT NULL;
ALTER TABLE lfcddemo.s2cdc ADD c1 INT NULL;
GO
INSERT INTO lfcddemo.s1ct (id, v, c1) VALUES (13, 'b', 1), (14, 'b', 1);
INSERT INTO lfcddemo.s2ct (id, v, c1) VALUES (13, 'b', 1), (14, 'b', 1);
INSERT INTO lfcddemo.s2cdc (id, v, c1) VALUES (13, 'b', 1), (14, 'b', 1);
"""
SOURCE_CT = ("SET NOCOUNT ON; SELECT STRING_AGG(t, ' ') FROM (SELECT 's1ct=' + CAST(COUNT(*) AS varchar) t FROM "
             "CHANGETABLE(CHANGES lfcddemo.s1ct, 0) c UNION ALL SELECT 's2ct=' + CAST(COUNT(*) AS varchar) FROM "
             "CHANGETABLE(CHANGES lfcddemo.s2ct, 0) c) x;\n")
COMMIT_TIME = ("SET NOCOUNT ON; EXECUTE AS LOGIN = '{user}'; SELECT COUNT(*) FROM sys.dm_tran_commit_table; REVERT;\n")


def run(r) -> None:
    force_mode(r, "integrated")
    r.keep_days = 0   # the shell deleted the pipeline, the schema and the source database at the end
    db, t = r.db, r.t
    grant = r.e.get("SERVER_STATE") == "1"
    try:
        db.create(SETUP)
        db.utility_objects()
        db.track("ct", ["s1ct", "s2ct"])
        db.track("cdc", ["s2cdc"])
        if grant:
            quiet(r, f"GRANT VIEW SERVER STATE TO {r.conn_user};\n", "master")
        seen = ask(r, COMMIT_TIME.format(user=r.conn_user), r.db.name)
        r.log(f"commit-time rows the login sees in sys.dm_tran_commit_table: {''.join(seen.split())}")
        r.pipelines_create([r.obj("s1ct", scd="SCD_TYPE_1"), r.obj("s2ct", scd="SCD_TYPE_2"),
                            r.obj("s2cdc", scd="SCD_TYPE_2")])
        r.log(f"pipeline {r.ap}")
        staging = f"{t}.__{r.ap.replace('-', '_')}_cdc_staging_table"
        counts_q = (f"SELECT (SELECT COUNT(*) FROM {t}.s1ct), (SELECT COUNT(*) FROM {t}.s2ct), "
                    f"(SELECT COUNT(*) FROM {t}.s2cdc)")
        ids_q = f"SELECT CONCAT_WS(',', SORT_ARRAY(COLLECT_LIST(id))) FROM {t}.s2ct"
        staged_q = ("SELECT CONCAT_WS(' ', COLLECT_LIST(c)) FROM (SELECT __table__ || ':' || operation || '=' || "
                    f"CAST(COUNT(*) AS STRING) AS c FROM {staging} GROUP BY __table__, operation ORDER BY 1)")

        def show() -> None:
            r.log(f"  destination rows (s1ct s2ct s2cdc): {cells(r.q_or(counts_q))}; s2ct ids: {r.q_or(ids_q)}")
            r.log(f"  staging changes by table: {r.q_or(staged_q)}")

        r.log("initial load")
        r.update(fp_tables=FP)
        show()
        r.log("step A: 2 inserts per table, no DDL")
        quiet(r, STEP_A)
        r.update(fp_tables=FP)
        show()
        r.update(fp_tables=FP)
        show()
        r.log("step A2: 2 more inserts per table, no DDL")
        quiet(r, STEP_A2)
        r.update(fp_tables=FP)
        show()
        r.log("step B: nullable ADD COLUMN + 2 inserts per table")
        quiet(r, STEP_B)
        r.update(fp_tables=FP)
        show()
        r.update(fp_tables=FP)
        show()
        r.log("source change tracking: " + ask(r, SOURCE_CT, r.db.name).rstrip("\n"))
        rt = r.runtime(r.ap, summary=True)
        if rt:
            r.log(f"Lakeflow runtime: {rt}")
    finally:
        if grant:
            with contextlib.suppress(Exception):
                r.src(f"REVOKE VIEW SERVER STATE FROM {r.conn_user};\n", "master")
