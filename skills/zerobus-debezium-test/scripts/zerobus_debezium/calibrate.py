"""calibrate: a layer's maximum, measured on its own before a scaling run, so each phase's slope can be read as the
source's limit or the pipeline's. So far SQL Server's CDC capture job, on a source the run set up (a kept run's
primary): for each capture-job setting, one row's latency at idle, then the capture rate of bursts into scratch
tables (schema lfcburst, CDC on, dropped after), timed inside SQL Server; rows counted from sys.partitions of the
scratch change tables, never COUNT(*). The job is put back on the setting it had.

    python -m zerobus_debezium.calibrate --vm-ip <ip> --container <primary> --database <db> --jsonl capture.jsonl
    python -m zerobus_debezium.calibrate ... --setting defaults:500,10,5 --setting big:5000,100,0 --bursts R1000

Bursts (5,000 single-statement transactions each): A one table; D100 / D1000 round robin over 100 / 1,000 tables;
R1000 a round's shape (table after table, 5 each: 3 inserts, an update, a delete).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time

from . import engines, settings, source

TX = 5000
BURSTS = ("A", "D100", "D1000", "R1000")
SETTINGS = ("defaults:500,10,5", "poll0:500,10,0", "big:5000,100,0")
# the scratch change tables' rows, from the partitions' row counts
COUNT = ("(SELECT ISNULL(SUM(p.rows), 0) FROM sys.partitions p JOIN sys.tables t ON t.object_id = p.object_id "
         "WHERE t.schema_id = SCHEMA_ID(N'cdc') AND t.name LIKE N'lfcburst[_]t%[_]CT' AND p.index_id IN (0, 1))")
DROP = ("DECLARE @n sysname, @q nvarchar(400);\nDECLARE c CURSOR LOCAL FAST_FORWARD FOR SELECT t.name FROM sys.tables t "
        "WHERE t.schema_id = SCHEMA_ID(N'lfcburst');\nOPEN c; FETCH NEXT FROM c INTO @n;\nWHILE @@FETCH_STATUS = 0 BEGIN\n"
        "  IF EXISTS (SELECT 1 FROM cdc.change_tables WHERE source_object_id = OBJECT_ID(N'lfcburst.' + QUOTENAME(@n)))\n"
        "    EXEC sys.sp_cdc_disable_table @source_schema = N'lfcburst', @source_name = @n, @capture_instance = N'all';\n"
        "  SET @q = N'DROP TABLE lfcburst.' + QUOTENAME(@n); EXEC (@q); FETCH NEXT FROM c INTO @n; END\n"
        "CLOSE c; DEALLOCATE c;\nIF SCHEMA_ID(N'lfcburst') IS NOT NULL EXEC (N'DROP SCHEMA lfcburst');\n")


def scratch(tables: int) -> str:
    """T-SQL: schema lfcburst with tables t1..t<tables> (an identity key and an int), CDC on each."""
    return ("EXEC (N'CREATE SCHEMA lfcburst');\nDECLARE @k int = 1, @q nvarchar(max), @n sysname;\n"
            f"WHILE @k <= {tables} BEGIN SET @n = N't' + CAST(@k AS nvarchar);\n"
            "  SET @q = N'CREATE TABLE lfcburst.' + @n + N' (id INT IDENTITY(1, 1) PRIMARY KEY, v INT)'; EXEC (@q);\n"
            "  EXEC sys.sp_cdc_enable_table @source_schema = N'lfcburst', @source_name = @n, @role_name = NULL, "
            "@supports_net_changes = 0; SET @k += 1; END;\n")


def writes(burst: str) -> tuple[str, int]:
    """A burst's T-SQL and the change rows it makes (an update is two: before and after)."""
    if burst == "R1000":
        t = "lfcburst.t' + CAST(@k AS nvarchar) + N'"
        return (("DECLARE @k int = 1, @q nvarchar(max);\nWHILE @k <= 1000 BEGIN SET @q = "
                 f"N'INSERT INTO {t} (v) VALUES (1); INSERT INTO {t} (v) VALUES (2); INSERT INTO {t} (v) VALUES (3); "
                 f"UPDATE {t} SET v = v + 1 WHERE id = (SELECT MAX(id) FROM {t}); "
                 f"DELETE FROM {t} WHERE id = (SELECT MIN(id) FROM {t})'; EXEC (@q); SET @k += 1; END"), 6000)
    n = {"A": 1, "D100": 100, "D1000": 1000}[burst]
    return ((f"DECLARE @i int = 0, @q nvarchar(200);\nWHILE @i < {TX} BEGIN SET @q = N'INSERT INTO lfcburst.t' + "
             f"CAST(@i % {n} + 1 AS nvarchar) + N' (v) VALUES (' + CAST(@i AS nvarchar) + N')'; EXEC (@q); "
             "SET @i += 1; END"), TX)


def timed(body: str, rows: int, limit: int = 1200) -> str:
    """T-SQL: body, then a 200 ms wait loop until the scratch change tables hold rows more (at most limit seconds);
    its row: seconds of writes, seconds until captured, rows captured, and the capture's scans since the start."""
    return (f"DECLARE @base bigint = {COUNT}, @t0 datetime2 = SYSDATETIME(), @t1 datetime2;\n{body};\n"
            f"SET @t1 = SYSDATETIME();\nWHILE {COUNT} - @base < {rows} AND DATEDIFF(second, @t0, SYSDATETIME()) < {limit} "
            "WAITFOR DELAY '00:00:00.200';\nSELECT DATEDIFF(millisecond, @t0, @t1) / 1000.0, "
            f"DATEDIFF(millisecond, @t0, SYSDATETIME()) / 1000.0, {COUNT} - @base, "
            "(SELECT COUNT(*) FROM sys.dm_cdc_log_scan_sessions WHERE session_id > 0 AND start_time >= @t0 AND tran_count > 0);\n")


def _row(out: str) -> list[str]:
    rows = [x.split("\t") for x in out.splitlines() if x.strip()]
    return [c.strip() for c in rows[-1]] if rows else []


def job_text(out: str) -> str:
    """CAPTURE_JOB_READ's row as maxtrans,maxscans,pollinginterval ('' when there's none)."""
    r = _row(out)
    return f"{r[0]},{r[1]},{r[3]}" if len(r) >= 5 and r[0].isdigit() else ""


def capture(sql, setting_list: list[tuple[str, str]], bursts: list[str], log=print, sleep=time.sleep) -> list[dict]:
    """The capture job's calibration through sql(T-SQL) -> output on the source's database: a row a measure. The job
    is checked running first, and put back on the setting it had (and the scratch schema dropped) whatever happens."""
    before = sql(engines.CAPTURE_JOB_READ)
    had = job_text(before)
    if not had or _row(before)[4] != "1":
        raise RuntimeError(f"the capture job isn't running ({_row(before)}): start it first")
    rows = []

    def put(**r):
        rows.append(r)
        log(json.dumps(r))

    sql(DROP)   # an earlier calibration's scratch tables
    try:
        t0 = time.time()
        sql(scratch(1000 if set(bursts) - {"A", "D100"} else 100))
        put(measure="scratch tables", seconds=round(time.time() - t0))
        for name, value in setting_list:
            back = sql(engines.mssql_capture_job("", value))
            got = job_text(back)
            put(setting=name, wanted=value, got=got)
            if got != value or _row(back)[4] != "1":
                raise RuntimeError(f"{name}: the job reads back {_row(back)}, not {value} and running")
            lat = []
            for k in range(6):
                sleep(1 + (k * 1.7) % 5)   # spread over a poll interval
                lat.append(float(_row(sql(timed("INSERT INTO lfcburst.t1 (v) VALUES (-1)", 1, 120)))[1]))
            put(setting=name, measure="latency", seconds=lat, mean=round(sum(lat[1:]) / 5, 2))   # the first: a start
            for b in bursts:
                body, want = writes(b)
                w, s, n, scans = _row(sql(timed(body, want)))
                put(setting=name, burst=b, rows=int(n), write_s=float(w), captured_s=float(s), scans=int(scans),
                    tx_per_s=round(TX * int(n) / want / float(s), 1))
    finally:   # each step whatever the one before did; the first failure raised after
        failed = []
        for step in (lambda: sql(DROP), lambda: sql(engines.mssql_capture_job("", had))):
            try:
                step()
            except RuntimeError as x:
                failed.append(x)
        after = sql(engines.CAPTURE_JOB_READ)
        put(measure="after", setting=job_text(after), running=_row(after)[4:5] == ["1"], wanted=had)
        if failed:
            raise failed[0]
    return rows


def parse_settings(values: list[str]) -> list[tuple[str, str]]:
    out = []
    for v in values:
        m = re.fullmatch(r"([\w-]+):(\d+,\d+,\d+)", v)
        if not m:
            raise SystemExit(f"--setting {v}: name:maxtrans,maxscans,pollinginterval")
        out.append((m.group(1), m.group(2)))
    return out


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="zerobus_debezium.calibrate", description=__doc__.split("\n\n")[0])
    p.add_argument("--vm-ip", required=True)
    p.add_argument("--container", required=True, help="the SQL Server container (an availability group's primary)")
    p.add_argument("--database", required=True)
    p.add_argument("--setting", action="append", help=f"name:maxtrans,maxscans,pollinginterval (default {SETTINGS})")
    p.add_argument("--bursts", default=",".join(BURSTS), help=f"of {','.join(BURSTS)}")
    p.add_argument("--ssh-key", default=settings.Settings.ssh_key)
    p.add_argument("--jsonl", help="append a JSON line a measure here")
    a = p.parse_args(argv)
    bursts = [b for b in a.bursts.split(",") if b]
    if not bursts or set(bursts) - set(BURSTS):
        raise SystemExit(f"--bursts: of {','.join(BURSTS)}")
    s = settings.Settings(vm_ip=a.vm_ip, ssh_key=a.ssh_key)
    go = source.vm_run(s)
    if not re.fullmatch(r"[\w.-]+", a.container + a.database, re.ASCII):
        raise SystemExit("--container, --database: letters, digits, '.', '_' and '-'")

    def sql(text: str) -> str:
        return go(f"{s.podman} exec -i {a.container} sh /lfc/sq.sh {a.database}", text)

    def log(line: str) -> None:
        print(line, flush=True)
        if a.jsonl:
            with open(os.path.expanduser(a.jsonl), "a") as f:
                f.write(line + "\n")

    capture(sql, parse_settings(a.setting or list(SETTINGS)), bursts, log)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
