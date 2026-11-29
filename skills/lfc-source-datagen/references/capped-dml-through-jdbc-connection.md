# Changes at a fixed rate through a Unity Catalog JDBC connection

A CDC or query-based test needs a steady trickle of inserts, updates and deletes on the source, for example **at most 10 changed rows a minute per table**, while several notebooks, jobs and retries run the same change step without knowing about each other. A statement that caps itself does that, and a Unity Catalog connection of type `JDBC` runs it from Databricks with no password in the code (a federation connection, type `POSTGRESQL`, `MYSQL` or `SQLSERVER`, refuses Spark options).

## How a statement caps itself

1. Every row a change touches gets `dt = now`. The rows whose `dt` falls in the last *W* seconds are the changes already made in the window, by anyone.
2. The budget is `b = max(0, B - rows in the window)`. The statement updates (or deletes) only the `b` rows with the oldest `dt`, outside the window.
3. **A delete is paired with an insert** of one new row per deleted row, so it counts in the window through its replacement (Postgres: one statement, below).
4. Run again inside the window, it finds `b = 0` and changes nothing; after the window it changes up to *B* again. **Repeats are safe, and the cap is a rate.**
5. **Take a lock first when runs can overlap.** Overlapping runs each read the budget before the others commit, and together go over it. Take the engine's named lock, then count, then change:

| Engine | Lock, held to the end of the run |
|---|---|
| PostgreSQL | `SELECT pg_advisory_xact_lock(hashtext('<table>'));` |
| MySQL | `SELECT GET_LOCK('<table>', 60);` … `DO RELEASE_LOCK('<table>');` |
| SQL Server | `EXEC sp_getapplock @Resource = '<table>', @LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = 60000;` … `sp_releaseapplock` |
| Oracle | `DBMS_LOCK.ALLOCATE_UNIQUE` + `DBMS_LOCK.REQUEST(h, DBMS_LOCK.X_MODE, 60, TRUE)` (released at `COMMIT`; needs `EXECUTE ON DBMS_LOCK`) |
| Db2 | `LOCK TABLE <table> IN EXCLUSIVE MODE;` inside the compound statement (Db2 has no named lock; this one is held to the statement's commit) |

A fixed row order (`ORDER BY dt, pk`) without the lock keeps the window at *B* rows, since overlapping runs pick the same rows, but each run still updates them: CDC sees every update (with several overlapping runs, each one updates the same rows again; the counts are in internal notes).

## Run it from Databricks

Spark's JDBC source runs a statement only as `sessionInitStatement`, on every connection it opens: once per partition, per action, and per task attempt. It commits before the read's query runs, and stays committed if the read fails. The cap above makes those repeats harmless; still read with one partition and one action:

```python
(spark.read.format("jdbc").option("databricks.connection", "<connection>")
      .option("query", "SELECT 1 AS x")                # Oracle: SELECT 1 AS x FROM dual
      .option("numPartitions", "1")
      .option("sessionInitStatement", capped_update)   # one engine's statement below
      .load().collect())
```

The connection (TYPE JDBC, [append-through-connection.md](append-through-connection.md)) needs:

- `externalOptionsAllowList` with `sessionInitStatement` and `numPartitions` added to `dbtable,query`. Without them Spark refuses: `[DATA_SOURCE_OPTION_NOT_ALLOWED_BY_CONNECTION] Option sessioninitstatement is not allowed by connection ...`.
- On MySQL, `allowMultiQueries=true` in the URL, for a statement with several parts.
- A login with `SELECT, INSERT, UPDATE, DELETE` on the test tables only. Make it its own connection: anyone with `USE CONNECTION` can run any SQL that login may run.

## The statements, B = 10 rows, W = 60 seconds

Each spends half the budget on deletes with their replacement inserts, and the rest on updates.

**PostgreSQL**:

```sql
SELECT pg_advisory_xact_lock(hashtext('public.t'));
WITH del AS (DELETE FROM public.t WHERE pk IN (
               SELECT pk FROM public.t WHERE dt < now() - interval '60 seconds' ORDER BY dt, pk
               LIMIT (SELECT greatest(0, 10 - count(*)) / 2 FROM public.t WHERE dt >= now() - interval '60 seconds'))
             RETURNING pk)
INSERT INTO public.t (dt, ops) SELECT clock_timestamp(), 'insert' FROM del;
UPDATE public.t SET dt = clock_timestamp(), ops = 'update', n = n + 1
WHERE pk IN (SELECT pk FROM public.t WHERE dt < now() - interval '60 seconds' ORDER BY random()
             LIMIT (SELECT greatest(0, 10 - count(*)) FROM public.t WHERE dt >= now() - interval '60 seconds'));
```

The driver runs the `;`-separated statements in one transaction, so the advisory lock is held to the end, and each statement counts what the one before it changed.

**MySQL** (`allowMultiQueries=true`):

```sql
SELECT GET_LOCK('t', 60);
SET @b = (SELECT greatest(0, 10 - count(*)) FROM db.t WHERE dt >= now(6) - INTERVAL 60 SECOND) DIV 2;
DELETE FROM db.t WHERE pk IN (SELECT pk FROM (SELECT pk, row_number() OVER (ORDER BY dt, pk) AS rn FROM db.t
                                             WHERE dt < now(6) - INTERVAL 60 SECOND) o WHERE rn <= @b);
SET @d = ROW_COUNT();
INSERT INTO db.t (dt, ops) SELECT now(6), 'insert'
FROM (WITH RECURSIVE g(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM g WHERE i < @d) SELECT i FROM g) x WHERE @d > 0;
SET @b = (SELECT greatest(0, 10 - count(*)) FROM db.t WHERE dt >= now(6) - INTERVAL 60 SECOND);
UPDATE db.t t JOIN (SELECT pk, row_number() OVER (ORDER BY rand()) AS rn FROM db.t
                    WHERE dt < now(6) - INTERVAL 60 SECOND) o ON o.pk = t.pk AND o.rn <= @b
SET t.dt = now(6), t.ops = 'update', t.n = t.n + 1;
DO RELEASE_LOCK('t');
```

The window function makes MySQL materialize the derived table, so the `DELETE` and `UPDATE` may read their own table.

**SQL Server**:

```sql
EXEC sp_getapplock @Resource = 't', @LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = 60000;
DECLARE @b int = (SELECT CASE WHEN 10 - count(*) > 0 THEN 10 - count(*) ELSE 0 END FROM dbo.t
                  WHERE dt >= dateadd(second, -60, sysutcdatetime())) / 2;
DECLARE @d TABLE (pk int);
WITH o AS (SELECT TOP (@b) * FROM dbo.t WHERE dt < dateadd(second, -60, sysutcdatetime()) ORDER BY dt, pk)
DELETE FROM o OUTPUT deleted.pk INTO @d;
INSERT INTO dbo.t (dt, ops) SELECT sysutcdatetime(), 'insert' FROM @d;
SET @b = (SELECT CASE WHEN 10 - count(*) > 0 THEN 10 - count(*) ELSE 0 END FROM dbo.t
          WHERE dt >= dateadd(second, -60, sysutcdatetime()));
WITH o AS (SELECT TOP (@b) * FROM dbo.t WHERE dt < dateadd(second, -60, sysutcdatetime()) ORDER BY newid())
UPDATE o SET dt = sysutcdatetime(), ops = 'update', n = n + 1;
EXEC sp_releaseapplock @Resource = 't', @LockOwner = 'Session';
```

**Oracle**, one PL/SQL block:

```sql
DECLARE b NUMBER; d NUMBER; h VARCHAR2(128); r NUMBER;
BEGIN
  DBMS_LOCK.ALLOCATE_UNIQUE('t', h); r := DBMS_LOCK.REQUEST(h, DBMS_LOCK.X_MODE, 60, TRUE);
  SELECT TRUNC(GREATEST(0, 10 - COUNT(*)) / 2) INTO b FROM app.t WHERE dt >= LOCALTIMESTAMP - INTERVAL '60' SECOND;
  DELETE FROM app.t WHERE pk IN (SELECT pk FROM (
    SELECT pk FROM app.t WHERE dt < LOCALTIMESTAMP - INTERVAL '60' SECOND ORDER BY dt, pk) WHERE ROWNUM <= b);
  d := SQL%ROWCOUNT;
  INSERT INTO app.t (dt, ops) SELECT LOCALTIMESTAMP, 'insert' FROM dual WHERE d > 0 CONNECT BY LEVEL <= d;
  SELECT GREATEST(0, 10 - COUNT(*)) INTO b FROM app.t WHERE dt >= LOCALTIMESTAMP - INTERVAL '60' SECOND;
  UPDATE app.t SET dt = LOCALTIMESTAMP, ops = 'update', n = n + 1 WHERE pk IN (SELECT pk FROM (
    SELECT pk FROM app.t WHERE dt < LOCALTIMESTAMP - INTERVAL '60' SECOND ORDER BY DBMS_RANDOM.VALUE) WHERE ROWNUM <= b);
  COMMIT;
END;
```

`WHERE d > 0` matters: `CONNECT BY LEVEL <= 0` still returns one row.

**Db2** (LUW 11.5), one compound statement:

```sql
BEGIN
  DECLARE b INT; DECLARE d INT;
  LOCK TABLE app.t IN EXCLUSIVE MODE;
  SET b = (SELECT GREATEST(0, 10 - COUNT(*)) FROM app.t WHERE dt >= CURRENT TIMESTAMP - 60 SECONDS) / 2;
  DELETE FROM app.t WHERE pk IN (SELECT pk FROM (SELECT pk, ROW_NUMBER() OVER (ORDER BY dt, pk) AS rn FROM app.t
                                                 WHERE dt < CURRENT TIMESTAMP - 60 SECONDS) AS o WHERE rn <= b);
  GET DIAGNOSTICS d = ROW_COUNT;
  INSERT INTO app.t (dt, ops) WITH g(i) AS (VALUES 1 UNION ALL SELECT i + 1 FROM g WHERE i < d)
    SELECT CURRENT TIMESTAMP, 'insert' FROM g WHERE d > 0;
  SET b = (SELECT GREATEST(0, 10 - COUNT(*)) FROM app.t WHERE dt >= CURRENT TIMESTAMP - 60 SECONDS);
  UPDATE app.t SET dt = CURRENT TIMESTAMP, ops = 'update', n = n + 1 WHERE pk IN (SELECT pk FROM (
    SELECT pk, ROW_NUMBER() OVER (ORDER BY MOD(BIGINT(pk) * 1103515245 + MICROSECOND(CURRENT TIMESTAMP), 2147483647)) AS rn
    FROM app.t WHERE dt < CURRENT TIMESTAMP - 60 SECONDS) AS o WHERE rn <= b);
END
```

Db2 refuses `RAND()` in a window's `ORDER BY` (`SQLCODE=-583`), so the update's row order is a hash of the key seeded by the clock. A read for the `query` option is `SELECT 1 AS x FROM SYSIBM.SYSDUMMY1`.

## PostgreSQL CDC setup through the connection

The slot and publication a Postgres CDC test needs can be made from Databricks too, each guarded so a rerun does nothing:

- **Replication slot**, through `query`. A `SELECT` that calls the function works with the allowlist `dbtable,query`, and needs a login with `REPLICATION`:

  ```sql
  SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = 'test_slot') THEN 'exists'
              ELSE (pg_create_logical_replication_slot('test_slot', 'pgoutput')).slot_name::text END AS s
  ```

  The unguarded call fails the second time: the slot already exists. Drop the slot after the test (`pg_drop_replication_slot`): a slot keeps WAL on the source until it is dropped.
- **Publication**, through `sessionInitStatement`. The login must own the table (`ERROR: must be owner of table ...`) and have `CREATE` on the database:

  ```sql
  DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'test_pub') THEN
    CREATE PUBLICATION test_pub FOR TABLE public.t; END IF; END $$;
  ```

## The allowlist doesn't stop writes; the login's grants do

`dbtable,query` refuses `sessionInitStatement`, but a `query` can still change data. Spark wraps it as `SELECT * FROM (<query>) SPARK_GEN_SUBQ_0`, so a query that closes the parenthesis can carry a second statement: `SELECT 1 AS x) q; UPDATE t SET n = n + 1 WHERE pk = 1; SELECT * FROM (SELECT 1 AS x`.

| Engine | The `UPDATE` in a `query` (allowlist `dbtable,query`) |
|---|---|
| PostgreSQL | Ran once, then Spark failed: `Multiple ResultSets were returned by the query` |
| SQL Server | Ran twice (Spark's schema query and the read), and Spark succeeded |
| MySQL | Refused (syntax error), unless the URL has `allowMultiQueries=true`: then it ran twice |
| Oracle | Refused: `ORA-03405: End of query reached; no additional text should follow.` |
| Db2 | Refused: `SQLCODE=-104, SQLSTATE=42601` (a syntax error), also with `sessionInitStatement` allowed |

PostgreSQL also runs a function's side effects inside a `SELECT` (the slot above). A connection meant for reads and appends needs a login with only those grants.

## Tested

2026-10-31, Databricks serverless (environment 4), PostgreSQL 16, MySQL 8.4, SQL Server 2022 and Oracle Database 23 Free in containers on one VM, all four at once; Db2 11.5.9 (container, no TLS: the image serves plain TCP) the same day, on its own. Drivers: PostgreSQL 42.7.4, MySQL Connector/J 9.1.0, mssql-jdbc 12.8.1.jre11, ojdbc11 23.5.0.24.07, IBM JCC 11.5.9.0. Tables of 100 rows, all outside the window; B = 10; a 2-second wait inside each run (between reading the budget and the update) to make the overlap certain.

The counts behind each row are in internal notes. What they showed, with *B* the cap:

| Run | Rows in the window | Updates run |
|---|---|---|
| Capped, 3 actions in a row, all engines | *B* | *B* |
| Fixed `UPDATE ... LIMIT B`, 3 actions (PostgreSQL) | a multiple of *B* | the same multiple |
| Capped, a failing read retried (PostgreSQL) | *B* | *B* |
| Capped, overlapping tasks, no lock | more than *B* | more than *B* (overlapping runs update the same rows again) |
| Capped, overlapping tasks, lock, all engines | *B* | *B* |
| Capped, many tasks (a few at a time) on the first four engines at once, lock | *B* while the runs overlapped; the queued runs added rows over the whole run | more than *B* over the whole run, each action within its cap |
| Delete + insert, then update, lock, 3 actions then many tasks (PostgreSQL) and then more (all engines) | *B*: part deleted and replaced, the rest updated | the updated part |
