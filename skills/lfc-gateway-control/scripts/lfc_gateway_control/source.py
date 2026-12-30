"""source: many small tables on a SQL Server source for a gateway scale run, through the source's contract file
(lfc-source-contract: one JSON file, contract 1, that says where the database is and how to log in). The file's
sql_cmd runs the SQL when it has one; without it, the contract's default client (sql_client.py) runs it, and the
password reaches that client only in its environment. No password goes on a command line or into a file here.

  tables   s.t<from>..t<to> (t00001 ..) in a database (created with change tracking on, the utility objects, lfc_user's grants),
           `rows` rows each (id, v, n=0); a table that exists is left as it is
  changes  one round on each table: 5 inserts (ids 1000*round + 1..5), 10 updates (ids 1..10: n = round), 5 deletes
           (ids 10*round + 11..15): 20 change events a table
  counts   {table: (rows, sum(id), sum(n))} for every table, in one query

    python3 -m lfc_gateway_control.source tables --source-json <contract.json> --database gwscale --from 1 --to 100
    python3 -m lfc_gateway_control.source changes --source-json <contract.json> --database gwscale --from 1 --to 100 --round 1
    python3 -m lfc_gateway_control.source counts --source-json <contract.json> --database gwscale --from 1 --to 100
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from lfc_source_contract import source_env, sqlserver

EVENTS_A_ROUND = 20   # changes(): 5 inserts, 10 updates, 5 deletes
# a table number's text in T-SQL, as name() spells it: five digits
NUM_SQL = "RIGHT(CONCAT('00000', @i), 5)"
USER = "lfc_user"   # the login the gateway reads as


MAX_TABLES = 99_999   # names have five digits: t00001 .. t99999


def name(i: int) -> str:
    """The i-th table's name: t00001 (five digits, 1 to MAX_TABLES)."""
    if not 1 <= i <= MAX_TABLES:
        raise ValueError(f"table number {i}: 1 to {MAX_TABLES:,}")
    return f"t{i:05d}"


class Source:
    """A SQL Server source by its contract file: SQL from stdin through the contract's sql_cmd (or its default client)."""

    def __init__(self, contract: str | Path):
        path = Path(contract).resolve()
        d = json.loads(path.read_text())
        if not (isinstance(d, dict) and type(d.get("contract")) is int and d["contract"] == 1):
            raise ValueError(f"{path}: not a contract 1 file (lfc-source-contract)")
        bad = source_env.problems(d)
        if bad:
            raise ValueError(f"{path}: {', '.join(bad)}")
        if d.get("engine") != "sqlserver":
            raise ValueError(f"{path}: a {d.get('engine')} source; this module writes T-SQL")
        if d.get("sql_cmd"):
            self.cmd = d["sql_cmd"].split()   # a consumer expands the command's words as they are: no quoting
        elif d.get("password"):
            self.cmd = [sys.executable, "-I", str(source_env.SQL_CLIENT)]   # the default client: its password from its environment
        else:
            raise ValueError(f"{path}: no sql_cmd and no password: the default client needs the password (give sql_cmd)")
        self.env = dict(os.environ, SRC_CONTRACT=str(path))

    def sql(self, text: str, database: str = "master") -> str:
        """Run T-SQL (GO-separated batches) in a database; its output, or an error with its first error line."""
        r = subprocess.run([*self.cmd, database], input=text, capture_output=True, text=True, check=False, env=self.env)
        if r.returncode != 0 or "Msg " in r.stdout:
            line = next((x for x in (r.stdout + r.stderr).splitlines() if "Msg " in x or "rror" in x), r.stderr[-300:])
            raise RuntimeError(f"T-SQL failed in {database}: {line.strip()}")
        return r.stdout


def database_sql(db: str) -> str:
    return (f"IF DB_ID('{db}') IS NULL BEGIN CREATE DATABASE {db}; END\nGO\n"
            f"IF NOT EXISTS (SELECT 1 FROM sys.change_tracking_databases WHERE database_id = DB_ID('{db}'))\n"
            f"  ALTER DATABASE {db} SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 3 DAYS, AUTO_CLEANUP = ON);\nGO\n"
            f"USE {db};\nGO\nIF SCHEMA_ID('s') IS NULL EXEC('CREATE SCHEMA s');\n"
            "IF USER_ID('lfc_user') IS NULL CREATE USER lfc_user FOR LOGIN lfc_user;\nGO\n")


def tables_sql(a: int, b: int, rows: int) -> str:
    """Create s.t<a>..t<b> (rows each) with change tracking, skipping one that exists: one T-SQL loop."""
    return f"""SET NOCOUNT ON;
DECLARE @i int = {a}, @n sysname, @q nvarchar(max);
WHILE @i <= {b} BEGIN
  SET @n = CONCAT('t', {NUM_SQL});
  IF OBJECT_ID('s.' + @n) IS NULL BEGIN
    SET @q = CONCAT('CREATE TABLE s.', @n, ' (id int PRIMARY KEY, v nvarchar(40), n int); ',
      'INSERT INTO s.', @n, ' SELECT TOP ({rows}) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), CONCAT(''', @n,
      '_'', ROW_NUMBER() OVER (ORDER BY (SELECT NULL))), 0 FROM sys.all_objects a CROSS JOIN sys.all_objects b; ',
      'ALTER TABLE s.', @n, ' ENABLE CHANGE_TRACKING;');
    EXEC sp_executesql @q;
  END
  SET @i += 1;
END
GO
"""


def changes_sql(a: int, b: int, rnd: int) -> str:
    """One round of changes on s.t<a>..t<b>: EVENTS_A_ROUND change events a table."""
    return f"""SET NOCOUNT ON;
DECLARE @i int = {a}, @n sysname, @q nvarchar(max);
WHILE @i <= {b} BEGIN
  SET @n = CONCAT('s.t', {NUM_SQL});
  SET @q = CONCAT('INSERT INTO ', @n, ' SELECT 1000 * {rnd} + k, CONCAT(''r{rnd}_'', k), {rnd} FROM (VALUES (1),(2),(3),(4),(5)) v(k); ',
                  'UPDATE ', @n, ' SET n = {rnd} WHERE id BETWEEN 1 AND 10; ',
                  'DELETE FROM ', @n, ' WHERE id BETWEEN 10 * {rnd} + 11 AND 10 * {rnd} + 15;');
  EXEC sp_executesql @q;
  SET @i += 1;
END
GO
"""


def counts_sql(a: int, b: int) -> str:
    """table, rows, sum(id), sum(n) for s.t<a>..t<b>, one row a table, in one statement."""
    return f"""SET NOCOUNT ON;
DECLARE @q nvarchar(max) = N'', @i int = {a};
WHILE @i <= {b} BEGIN
  SET @q += CONCAT(CASE WHEN @q = N'' THEN N'' ELSE N' UNION ALL ' END, N'SELECT ''t', {NUM_SQL},
    N''' AS t, COUNT(*) AS c, SUM(CAST(id AS bigint)) AS i, ISNULL(SUM(CAST(n AS bigint)), 0) AS n FROM s.t',
    {NUM_SQL});
  SET @i += 1;
END
EXEC sp_executesql @q;
GO
"""


def parse_counts(out: str) -> dict:
    """counts_sql's output (sqlcmd's columns) as {table: (rows, sum(id), sum(n))}."""
    rows = {}
    for line in out.splitlines():
        f = line.split()
        if len(f) == 4 and f[0].startswith("t") and f[0][1:].isdigit():
            rows[f[0]] = (int(f[1]), int(f[2]), int(f[3]))
    return rows


def tables(src: Source, db: str, a: int, b: int, rows: int = 100, batch: int = 200) -> float:
    """Database, schema, user and utility objects once; then the tables, `batch` a call; lfc_user's grants. Seconds."""
    t0 = time.time()
    if not _ready(src, db):
        src.sql(database_sql(db))
        utility_objects(src, db)
    for lo in range(a, b + 1, batch):
        src.sql(tables_sql(lo, min(lo + batch - 1, b), rows), db)
    # on the schema, so every table in it (and one added later) is covered: the utility's per-table grants left out
    # VIEW CHANGE TRACKING on tables tracked by ALTER TABLE (the gateway reported "Missing VIEW CHANGE TRACKING permission")
    src.sql(f"{sqlserver.fix_permissions_sql(USER, 'SCHEMAS:s')}\nGO\n{sqlserver.schema_grants_sql(USER, ['s'])}GO\n", db)
    return time.time() - t0


def utility_objects(src: Source, db: str) -> None:
    """Databricks' utility script (lakeflow* procedures) into the database: lfc_source_contract.sqlserver's copy."""
    src.sql(sqlserver.utility_script(), db)


def _ready(src: Source, db: str) -> bool:
    """The database exists and has the utility objects."""
    q = (f"SET NOCOUNT ON; SELECT CASE WHEN DB_ID('{db}') IS NOT NULL AND OBJECT_ID('{db}.dbo.lakeflowUtilityVersion') "
         "IS NOT NULL THEN 'ready' ELSE 'no' END;\nGO\n")
    return "ready" in src.sql(q)


def track(src: Source, db: str, tables: list[str]) -> float:
    """Change tracking on existing tables (schema.table), on the database first, with lfc_user's grants (SELECT and
    VIEW CHANGE TRACKING on each table's schema), and the utility objects. Seconds."""
    t0 = time.time()
    if not _ready(src, db):
        src.sql(f"IF NOT EXISTS (SELECT 1 FROM sys.change_tracking_databases WHERE database_id = DB_ID('{db}'))\n"
                f"  ALTER DATABASE {db} SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 3 DAYS, AUTO_CLEANUP = ON);\nGO\n"
                f"USE {db};\nGO\nIF USER_ID('lfc_user') IS NULL CREATE USER lfc_user FOR LOGIN lfc_user;\nGO\n")
        utility_objects(src, db)
    for t in tables:
        src.sql(f"IF NOT EXISTS (SELECT 1 FROM sys.change_tracking_tables WHERE object_id = OBJECT_ID('{t}'))\n"
                f"  ALTER TABLE {t} ENABLE CHANGE_TRACKING;\nGO\n", db)
    for schema in sorted({t.split(".")[0] for t in tables}):
        src.sql(sqlserver.schema_grants_sql(USER, [schema]) + "GO\n", db)
    return time.time() - t0


def changes(src: Source, db: str, a: int, b: int, rnd: int, batch: int = 500) -> float:
    """One round of changes on every table, `batch` tables a call. Seconds."""
    t0 = time.time()
    for lo in range(a, b + 1, batch):
        src.sql(changes_sql(lo, min(lo + batch - 1, b), rnd), db)
    return time.time() - t0


# example shares of tables by class (small or big, slow or fast) for a shaped run: the defaults, not a measurement
SHARES = {"small_slow": 0.75, "small_fast": 0.125, "big_slow": 0.075, "big_fast": 0.05}


def shape(n: int, shares: dict | None = None) -> dict:
    """{class: (first table number, last)}: n tables in a block per class, in SHARES order, by its share (the last
    takes what rounding leaves)."""
    shares = shares or SHARES
    out, at = {}, 1
    for i, (cls, share) in enumerate(shares.items()):
        k = n - at + 1 if i == len(shares) - 1 else round(n * share)
        if k > 0:
            out[cls] = (at, at + k - 1)
        at += k
    return out


def tables_shaped(src: Source, db: str, n: int, small_rows: int = 100, big_rows: int = 200_000,
                  shares: dict | None = None) -> dict:
    """n tables shaped by class (shape): small ones of small_rows, big ones of big_rows. {class: seconds}."""
    return {cls: tables(src, db, a, b, big_rows if cls.startswith("big") else small_rows)
            for cls, (a, b) in shape(n, shares).items()}


def changes_list_sql(nums: list[int], rnd: int, k: int = 1) -> str:
    """A round of changes on the tables numbered nums, k times the 20 events each (inserts of new ids, updates of ids
    1..10k, deletes of the round's own ids)."""
    ids = ", ".join(f"({i})" for i in nums)
    ins = ",".join(f"({x})" for x in range(1, 5 * k + 1))
    return f"""SET NOCOUNT ON;
DECLARE @n sysname, @q nvarchar(max), @i int;
DECLARE c CURSOR LOCAL FAST_FORWARD FOR SELECT i FROM (VALUES {ids}) v(i);
OPEN c; FETCH NEXT FROM c INTO @i;
WHILE @@FETCH_STATUS = 0 BEGIN
  SET @n = CONCAT('s.t', {NUM_SQL});
  SET @q = CONCAT('INSERT INTO ', @n, ' SELECT 1000000 * {rnd} + k, CONCAT(''r{rnd}_'', k), {rnd} FROM (VALUES {ins}) v(k); ',
                  'UPDATE ', @n, ' SET n = {rnd} WHERE id BETWEEN 1 AND {10 * k}; ',
                  'DELETE FROM ', @n, ' WHERE id BETWEEN {100 * k} * {rnd} + 11 AND {100 * k} * {rnd} + {10 + 5 * k};');
  EXEC sp_executesql @q;
  FETCH NEXT FROM c INTO @i;
END
CLOSE c; DEALLOCATE c;
GO
"""


def round_plan(n: int, rnd: int, slow_fraction: float = 0.02, fast_k: int = 1, shares: dict | None = None) -> dict:
    """{class: {table number: events}} a shaped round changes: every fast table (fast_k x 20 events), a slow_fraction
    of the slow ones (a different set each round, 20 events each)."""
    out = {}
    for cls, (a, b) in shape(n, shares).items():
        nums = list(range(a, b + 1))
        if cls.endswith("slow"):
            step = max(1, round(1 / slow_fraction)) if slow_fraction > 0 else 0
            nums = [x for x in nums if step and (x + rnd) % step == 0]
        k = fast_k if cls.endswith("fast") else 1
        out[cls] = {x: EVENTS_A_ROUND * k for x in nums}
    return out


def changes_shaped(src: Source, db: str, n: int, rnd: int, slow_fraction: float = 0.02, fast_k: int = 1,
                   shares: dict | None = None, batch: int = 500) -> dict:
    """One shaped round (round_plan) on the source. {class: tables changed}."""
    plan = round_plan(n, rnd, slow_fraction, fast_k, shares)
    for cls, tables in plan.items():
        nums = sorted(tables)
        k = fast_k if cls.endswith("fast") else 1
        for i in range(0, len(nums), batch):
            src.sql(changes_list_sql(nums[i:i + batch], rnd, k), db)
    return {cls: len(t) for cls, t in plan.items()}


def counts(src: Source, db: str, a: int, b: int, batch: int = 500) -> dict:
    """{table: (rows, sum(id), sum(n))} for every table, `batch` tables a statement."""
    out = {}
    for lo in range(a, b + 1, batch):
        out.update(parse_counts(src.sql(counts_sql(lo, min(lo + batch - 1, b)), db)))
    return out


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description="Many small SQL Server tables for a gateway scale run")
    ap.add_argument("step", choices=["tables", "changes", "counts", "tables-shaped", "changes-shaped"])
    ap.add_argument("--source-json", required=True, help="the source's contract file (lfc-source-contract, contract 1)")
    ap.add_argument("--database", required=True)
    ap.add_argument("--from", dest="a", type=int, default=1)
    ap.add_argument("--to", dest="b", type=int, required=True)
    ap.add_argument("--rows", type=int, default=100, help="tables: rows a table")
    ap.add_argument("--round", type=int, default=1, help="changes: the round (sets the ids and n)")
    ap.add_argument("--big-rows", type=int, default=200_000, help="tables-shaped: rows a big table")
    ap.add_argument("--slow-fraction", type=float, default=0.02, help="changes-shaped: slow tables changed a round")
    ap.add_argument("--fast-k", type=int, default=1, help="changes-shaped: a fast table's events, x 20")
    a = ap.parse_args(argv)
    src = Source(a.source_json)
    if a.step == "tables-shaped":
        print({c: round(x, 1) for c, x in tables_shaped(src, a.database, a.b, a.rows, a.big_rows).items()}, shape(a.b))
        return
    if a.step == "changes-shaped":
        t0 = time.time()
        got = changes_shaped(src, a.database, a.b, a.round, a.slow_fraction, a.fast_k)
        print(f"round {a.round}: tables changed {got} in {time.time() - t0:.0f}s")
        return
    if a.step == "tables":
        print(f"{name(a.a)}..{name(a.b)} ready in {tables(src, a.database, a.a, a.b, a.rows):.0f}s")
    elif a.step == "changes":
        print(f"round {a.round} on {name(a.a)}..{name(a.b)} in {changes(src, a.database, a.a, a.b, a.round):.0f}s "
              f"({EVENTS_A_ROUND} events a table)")
    else:
        for t, c in sorted(counts(src, a.database, a.a, a.b).items()):
            print(t, *c, sep="\t")


if __name__ == "__main__":
    main()
