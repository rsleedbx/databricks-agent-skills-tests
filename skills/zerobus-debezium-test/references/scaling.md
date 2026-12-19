# Scaling with the number of sources: what grows with what, and how to measure it

A run's phases as `--nsrc` grows, for one source table set (a model) per source: which ones stay flat, which grow
linearly, and how to measure each one's slope (seconds per added source). The rule the runs follow: a flat or
logarithmic phase is the goal; a linear one is acceptable, so its slope is the thing to lower; a phase that grows
faster than linearly is a design problem to fix before a larger N.

## Measure a run's phases and their slopes

Run the same command at two or more `--nsrc` (each run's output saved, `> n<N>.out`), then:

```bash
cd skills/zerobus-debezium-test/scripts
python -m zerobus_debezium.slopes n10.out n20.out n40.out               # each phase's slope and class
python -m zerobus_debezium.slopes --jsonl rows.jsonl n10.out n40.out    # also a JSON line a phase a run
```

A phase is the time between two of the run's claim markers (`[+<seconds>s]` at the end of a `PASS`, `FAIL`,
`OBSERVED` or `LINK` line: a failed check still ends its phase; `slopes.PHASES` lists them). For each phase it prints the least-squares slope, the slope of each step
between runs next to each other, and a class: flat, a steady slope (linear), or a rising slope (the last step's slope
well over the first's: above linear, or a fixed floor the small runs sat on; a third source count tells which).

## What each phase grows with

| Phase | Grows with | Why | Flat when |
|---|---|---|---|
| Setup, a built source | sources and tables | each table's DDL, CDC enable (one table after another under SQL Server's capture lock), the fill, and the test's read-back of each table (its rows, key maxima and every row at T: the history check's truth, for test data only) | never; a cloned source |
| Setup, a cloned source (`--source-master`) | nothing (nearly) | the nodes' data cloned on JuiceFS (metadata only), the containers started, T | always |
| The catalog (each source's tables and columns) | the columns read, once | three hops, each limited to the one before's: the databases, their schemas with tables, those schemas' columns; a statement a batch of databases (SQL Server's sys catalog and CockroachDB, by name) or the client a database in one shell loop (PostgreSQL, YugabyteDB) | the statements' count doesn't grow with schemas |
| Round 1's changes in the log | changes, tables written | the round's changes applied source after source; SQL Server's capture job, one a database (with `--one-database`, one for every source): a plan compile a capture instance written once the plans outgrow the cache; Debezium's polling (a floor) | one database a source: a capture job each |
| Schema through the connection | nothing | the catalog's third hop in one remote_query a batch of databases | always |
| Snapshot | tables | a statement a table over the source (remote_query), a Delta count and a DESCRIBE each, a fixed number of sources at once | |
| Silver, first build | tables and rows | one UNION ALL of every member's snapshot a table group | |
| Silver, a steady round | changes | a MERGE a table group (its count fixed by the model, not the sources) | always (history MERGE execute stayed flat while its rows read grew) |
| The checks | sources and tables | each table's silver against every source | |

## Repeat a run at each source count with no setup

Build each source count's master once, then clone it for every run at that count. `--phase 0` sets up the source
only: it builds the master (or finds it already built) and removes the run's own containers, with nothing made in
the workspace. A master is for one source count (`--nsrc` is part of its key), so build one each:

```bash
for n in 100 200 400; do   # once: the masters
  python -m zerobus_debezium.vm ... --nsrc $n --one-database --source-master tpce-n$n --capture-job 5000,100,0 --phase 0
done
python -m zerobus_debezium.vm ... --nsrc 200 --one-database --source-master tpce-n200 --capture-job 5000,100,0   # each run
```

A run on a master starts its nodes on a clone of the master's data (JuiceFS: metadata only), so its setup is the
nodes' start and T, not the fill. A master built with `--capture-job` keeps the job's setting, so its clones start on
it; a run with a different setting restarts the job on its own. Read each run's setup from its `model-fill` marker.

## Calibrate each layer before a scaling run

A linear phase's slope is one layer's limit: the source's change capture, Debezium and Zerobus, or the warehouse's
statements (snapshot, FlowThrough's silver). Measure each layer's maximum on its own first, record it with its
configuration, then read each slope against it: a slope at a layer's measured maximum is that layer's; one well under
every maximum is the pipeline's design.

SQL Server's capture job, on a source a run set up (`--keep`: its primary), before any `--capture-job` choice:

```bash
python -m zerobus_debezium.calibrate --vm-ip <ip> --container <primary> --database <db> --jsonl capture.jsonl
```

Each setting (`--setting name:maxtrans,maxscans,pollinginterval`; default: the defaults, poll 0, and big scans) gets one
row's latency at idle and the capture rate of 5,000 single-statement transactions over 1, 100 and 1,000 scratch
tables, round robin, and in a round's shape (table after table). It makes the scratch schema `lfcburst` (CDC on 1,000
tables) and drops it after; the job goes back on its setting. What it has shown:

- `pollinginterval` sets idle latency (a few seconds at 5, under a second at 0), not throughput.
- On a round's shape, the rate falls with the number of different tables written once their capture procedures'
  plans (`cdc.sp_batchinsert_<object_id>`, one a capture instance, a few MB each) no longer stay in the plan cache:
  each one written costs a compile on the job's one thread, whatever `maxtrans` or `maxscans` say. A database a source gives
  each its own capture job, so those compiles run in parallel.

A round's changes reach the log one source after another, each behind its source's capture, so the checks' wait
grows with the sources: the larger of `--wait` (180 s) and `--wait-per-source` (6 s) times `--nsrc`; a check stops as
soon as every change is there, and says how long it took. With `--one-database`, SQL Server's capture job is one for
every source (about 4 s a source a round at N=100), and no capture setting or our statements change that: every
captured table has its own `cdc.sp_batchinsert_<object_id>`, about 3 MB of plan whatever its width.

`--capture-job maxtrans,maxscans,pollinginterval` sets every database's capture job (restarted on it) before round 1.
Every SQL Server run reads the job back either way (`OBSERVED capture-job`). The job runs on the primary only, so the
read goes through the source's client, not the UC connection, which reaches an availability group's secondary.

## Find what grows inside a phase

- **The warehouse's statements:** `system.query.history` for the statements whose text names the run's epoch, split
  by the run's `routing_iteration` times (`SELECT at FROM <schema>.routing_iteration ORDER BY n`): their count, total
  and queued time by kind (`regexp_extract(statement_text, '^\\s*((\\w+\\s+){0,2}\\w+)', 1)`). A kind whose count or
  time grows faster than the sources is the cause.
- **One MERGE's split:** for a round, `compilation_duration_ms`, `execution_duration_ms`, `read_rows`, `read_files`
  and `pruned_files` of its `MERGE INTO ... __history` statements: execute time that stays put while rows read grow is
  fixed cost.
- **SQL Server's setup:** each schema's CDC enable from `cdc.change_tables.create_date` (min and max a schema, and the
  gap from the schema before): a gap that grows with the schema's position is something re-read each time.
- **SQL Server's capture job:** `sys.dm_cdc_log_scan_sessions` (`tran_count`, `duration`, `log_record_count`,
  `latency` a scan): the time a transaction at two source counts says whether capture grows a transaction or only with
  the transactions.
- **Debezium's batches:** in the change log, `value:ts_ns` (when Debezium processed an event) to the second, with the
  commit times (`value:source.ts_ms`) each batch covers: a fixed interval is a floor, not growth.
- **A catalog query by itself:** the same query at two table counts, on the source (SQL Server: `SET STATISTICS TIME`
  or `DATEDIFF` around it): `information_schema`'s joins grew faster than the tables on SQL Server; the `sys` catalog
  didn't.
