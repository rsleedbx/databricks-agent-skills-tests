# SQL Server as a source

The source's side for either route ([workspace.md](workspace.md) is the workspace's side). A deployment has its
database already; a test makes one.

## A database of yours

1. **CDC on the database and on each table**, with SQL Server Agent running (it runs the capture jobs): as an admin,
   `EXEC sys.sp_cdc_enable_db;` then `EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'<t>',
   @role_name = NULL;` for each table. `--capture` does it for you, each table only once. It holds the database's
   application lock (`sp_getapplock`) while it checks and enables, so two setups at the same time take turns.
2. **A login for Debezium and the snapshot**, `db_owner` in the database (Debezium reads the `cdc` schema's tables).
3. **A UC connection of type SQLSERVER** to it: the snapshot reads through it, qbc with Lakeflow Connect's SQL Server
   query-based connector and remote_query on the warehouse. Each table's primary key, size and the digits of each
   `DATETIME2` and `TIME` column are read through it too (`remote_schema`), so `--keys` and `--precision` aren't needed.
4. **Before images**: SQL Server's CDC carries the row before each update and delete, so a table without a key is
   kept by its whole row (`lfc_change_source.by_row`): rows the source holds twice are one row there.

Run a route with `--engine sqlserver --database <db> --source-schema dbo --tables <t1,t2,...> --connection <conn>`,
and, for the source's login, `--host`, `--port`, `--user` and `--password-file` (or `--password-env <VAR>`, a variable
the caller set from its secret store, so no password file is needed).

**Temporal columns.** Debezium sends a `DATETIME` (0 to 3 digits of fraction) as milliseconds, a `DATETIME2(7)` and a
`TIME(7)` as nanoseconds. The routes read each column's digits from `information_schema` (`remote_schema.precision`);
without them a `DATETIME2(7)`'s changes land 1,000 times off.

## A test database

The slot databases on a source VM (**lfc-source-cloud-vm**'s `lfc-slot`): `lfc-slot up sqlserver <name> --from
<master>` gives a login (`--slot-host`, `--slot-name`) and one database per TPC model (`tpcc`, `tpch`, ...).
`model-sql.py`'s rounds 1 to 3 are the workload (`compare_routes --model <m>`), on the run's tables only; its state
reads each key's largest value first (integer, date and time, and the text keys it made itself), so the rounds run
again on the same database without a duplicate key.

Both routes on it at once, and the comparison:

```bash
cd skills/zerobus-debezium-test/scripts
python -m zerobus_debezium.compare_routes --profile <p> --base <base> --engine sqlserver --vm-ip <host> \
  --slot-host <vm> --slot-name <slot> --database tpcc --source-schema dbo \
  --tables customer,district,history,item,new_order,order_line,orders,stock,warehouse --connection <conn> \
  --model tpcc --small-max-bytes 31457280 --zb-client-id <application id> --zb-secret-file <0600 file> \
  --scope <scope> --notebook /Users/<me>/debezium-server-zerobus --package <archive> --owner <you> [--cleanup]
```

**A master's TPC-B** may be pgbench's shape (`aid`, `bid`, `abalance`), from before the model took the TPC-B spec's
names (`a_id`, `a_b_id`, `a_balance`): `model-sql.py`'s rounds don't fit it. Make the model's TPC-B in a database of
its own, as a master build does: **lfc-source-statschema**'s DDL (`zerobus_debezium.source.model_ddl`), then
**lfc-source-datagen**'s `fill.py ms dbo` through sqlcmd in the slot's container (`MSSQL`, as `lfc_vm.masters`).

## What was tested (2026-12-16, an Azure classic workspace, serverless compute)

Each TPC model at SF 1 from a SQL Server 2022 master (lfc-source-statschema's models, filled by lfc-source-datagen;
TPC-B in `tpcb_spec`, the master's `tpcb` being pgbench's shape), both routes at once, `model-sql.py`'s rounds 1 to 3
as the workload (a few inserts, updates and deletes on every table: a correctness test, low load, not a load test), two silver rounds with `--verify`, then each table's rows and digest (`lfc_medallion.checksum`) in the source
and in each route's silver:

| Model | Tables | Rows (largest table) | Result |
|---|---|---|---|
| TPC-B | 4 | 100,004 | every claim passed; all 4 equal to the source (`history`, keyless, as a set) |
| TPC-C | 9 | 300,012 | every claim passed; all 9 equal to the source (`history` as a set) |
| TPC-H | 8 | 6,000,008 | every claim passed; all 8 equal to the source |
| TPC-DS | 24 | 11,745,004 | every claim passed; all 24 equal to the source |
| TPC-E | 32 | (80 million in all) | every claim passed; all 32 equal to the source (20 snapshotted before their first change landed) |
| TPC-DI | 18 | 86,404 | every claim passed; all 18 equal to the source |

At the workload's rate (1 to 4 changes a second) both routes sent their last event 1 to 5 s after the source's last
commit.

What the TPC models found on SQL Server, each fixed where it applies to every source:

| Found | Fix |
|---|---|
| A `DATETIME2(7)`'s changes landed 1,000 times off (nanoseconds taken as microseconds) | the routes read each column's digits from the source (`remote_schema.precision`, which the harness uses too) |
| A keyless table wasn't kept by its whole row, though the events carry before images; the check built a `PARTITION BY` over no keys | the routes pass their before images to the change source; `combine.current_sql` keys a source as silver does |
| Two routes enabling CDC on one database at the same time: error 22926, the capture instance already exists | the setup runs under the database's application lock (PostgreSQL's under an advisory lock) |
| A table the workload never changes (TPC-E's bridge tables) failed `changes-landed` | once the producer caught up, such a table gets its destination by name and its snapshot at the start of its log |
| A second run of the rounds repeated a timestamp or text key (TPC-E's `trade_history`, `security`, `sector`) | the state reads those keys' largest value, and the rounds count on from it |
| A model table the database doesn't have (TPC-E's `settlement` in the master) | the workload runs on the run's tables only (`--only`) |
| A `TIME` column checksummed 70 years off (SQL Server casts `TIME` to a `datetime2` on 1900-01-01) | the checksum has a time-of-day kind, read from the source's `information_schema` |
| `lfc-slot sql` gave SQL Server's rows space-separated, with row counts | it uses sqlcmd's tab separator and `SET NOCOUNT ON`, as its usage says |
