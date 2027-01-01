# Engines: PostgreSQL, SQL Server, Oracle, Db2, Informix and MySQL

Each runs the TPC models through Debezium Server's own connector and the Zerobus sink. The same model, rounds and checks apply to every source; only these parts differ:

| Source | Change capture | T, and silver's sequence | Snapshot as of T | Rounds |
|---|---|---|---|---|
| PostgreSQL 16 | `wal_level=logical`, a publication and a `pgoutput` slot per database | the slot's LSN; `source.lsn` | `COPY ... CSV` | 1 to 5 |
| SQL Server 2022 Developer | CDC on the database and every table, SQL Server Agent running the capture job | the log's last LSN; `source.change_lsn` as one number | `export.py` | 1 to 3 (`--rounds 3`) |
| Oracle AI Database 26ai Free (23.26) | ARCHIVELOG, supplemental logging (all columns), LogMiner with the online catalog | the database's SCN; `source.scn` | `export.py` | 1 to 3 (`--rounds 3`) |
| Db2 11.5 Community | archive logging; ASN capture with Debezium's management scripts (debezium-examples, pinned): `ADDTABLE` per table, the capture agent started and reinitialized | the capture's synch point; `source.change_lsn`'s low 8 bytes | `export.py` | 1 to 3 (`--rounds 3`) |
| Informix 14.10 Developer (14.10.FC7W1DE) | `syscdcv1` (the image's script), a logged database per source; Debezium Server with the Informix JDBC driver and change-stream client added | 0: the snapshot is exported once Debezium streams, and every change replays over it; `source.change_lsn` | `export.py` | 1 to 3 (`--rounds 3`) |
| MySQL 8.4 | binlog in row format with GTIDs (as for Mautic) | the snapshot's binlog position, taken after the producers start; the binlog file, position and row | `export.py` | 1 to 5 |

- **T is taken while nothing writes.** PostgreSQL can't read as of an earlier LSN, and neither SQL Server nor Oracle reads as of a log position the way the snapshot needs. So the harness writes nothing between the fill and the snapshot: the snapshot is the state at T. The rows at T for the history check are kept from that moment (`snapT` files).
- **Clients.** SQL Server and Oracle use their own command-line clients in their containers (`sources/mssql-sq.sh`, `sources/oracle-sq.sh`). Db2's CLP prints space-padded columns and Informix's `dbaccess` no columns at all, so those two use lfc-source-datagen's `scripts/python/sq.py`: SQL on stdin, tab-separated rows out, through the same drivers as `fill.py`, in a container kept for the run.
- **The snapshot exporter.** lfc-source-datagen's `scripts/python/export.py` reads each table through the same driver as `fill.py` and writes CSV with a header: NULL as `\N`, a quote doubled inside quotes. It runs in a container on the run's network.
- **The history check's truth.** Each source records its own changes: audit triggers write every row change, in commit order, as JSON, to a table its change capture leaves out (`zerobus_debezium/audit.py`, one dialect per engine). Informix has no `JSON_OBJECT`, so its triggers build the JSON as text.
- **Names.** Oracle keeps unquoted names in upper case, and its change events carry them that way (`ORACLE1.TPCH1.ORDERS`). `model-sql.py --dialect oracle` folds every name it writes, and silver's schema for Oracle is the model in upper case.
- **Types.**
  - SQL Server's `DATETIME2` and `TIME` default to 7 digits of fraction, which Debezium sends as nanoseconds: silver reads 7 to 9 digits as nanoseconds.
  - Oracle's `DATE` holds a time and comes as epoch milliseconds: silver's schema gives it as a timestamp to the second.
- **Not yet: rounds 4 and 5 on SQL Server and Oracle.** A column added to a CDC table needs a new capture instance in SQL Server. In Oracle, the online catalog doesn't follow DDL; the redo-log catalog would.

Found while building the test (what a pipeline itself meets is in [What a production pipeline meets](../SKILL.md#what-a-production-pipeline-meets)):
- **The workload's updates always set a new value**, since SQL Server logs no update that changes nothing (`model-sql.py`'s values are base 36 of the seed, so a 1-character column gets a different one each time).
- **`mssql-python` on Linux needs OS libraries**: `libltdl7`, `libkrb5-3` and `libgssapi-krb5-2`, none of them in `python:3.12-slim`. The harness builds an image with them once on the VM (`localhost/lfc-datagen-mssql:3.12-2`).
- **Containers that run as their own user** (SQL Server's `mssql`, Oracle's `oracle`) can't read a mounted file the run wrote at mode 0600, so the client scripts (no secrets in them) are mounted readable.
- **`AUDIT` is a reserved word in Oracle**: the audit table there is `LFC_AUDIT`, which the test's table list and capture leave out with every `LFC_` table.
- **Db2 on the VM's 4096-byte-sector disk**: the image's own `CREATE DATABASE` fails (`SQL0293N`) while its log still says setup completed. The harness starts Db2 without `DBNAME`, sets `DB2_4K_DEVICE_SUPPORT=ON`, restarts the instance, creates `LFCDB` with archive logging (`LOGARCHMETH1`) and stops if it can't connect (lfc-source-podman's engines.md, Db2).
- **Db2 names an unnamed result column `1`, `2`, ...**: a query's header row then reads like data; the harness names every column it parses.
- **Informix's developer image needs its volumes given to its user**: `/opt/ibm/data` and `/opt/ibm/config` mounted with `:U` (lfc-source-podman's engines.md), without `--privileged`; otherwise its start script's `sudo` fails and the server goes offline. The tested image, 14.10.FC7W1DE, is the harness's default.
- **The checks trim strings on both sides for Informix**, which ignores trailing blanks.
- **Informix's `VARCHAR` stops at 255 bytes, and a row's casts share a size limit** (error -361 on TPC-DS's `catalog_returns`): the checks cast a string column to `LVARCHAR` of its own length, and other types to `LVARCHAR(40)`.
- **Informix pads a `CASE` that mixes a literal with an `LVARCHAR` cast** to 2048 characters: the audit trigger's JSON for TPC-DS's `date_dim` (16 integers) passed the audit column's 32000 and was cut off. Each value is trimmed.
- **At a small scale a composite key can need more child rows than its parents allow.** TPC-E at SF 0.001 has 7 securities but gives each watch list 15 items, so `watch_item.wi_s_symb` pointed at securities that don't exist; TPC-DI's `FactWatches` hit the same problem. statschema's `shape.py` now caps the rows per first-key value at the second key column's values, and the table's rows at the pairs both parents allow.
- **The laptop's route to the VM drops for half an hour and more** (sleep, VPN reconnects): an answer lost then reads as an empty source and fails a check. The VM client retries for `VM_RETRY_MIN` minutes (default 120).

## Running each engine through `zerobus_debezium.vm`

PostgreSQL also runs through `python -m zerobus_debezium.vm --engine postgres --silver merge --snap remote_query`, with before images (every table `REPLICA IDENTITY FULL`) on by default, so a keyless table is kept by its whole row. `--snap files` is COPY ... CSV of every table right after the slot, before the producers start; `--snap qbc` is a query-based pipeline through the run's UC connection, after round 1, with before images on, as for remote_query. MySQL, SQL Server and Oracle take `--snap qbc` the same way (Oracle's pipeline reads the PDB, in the dictionary's upper-case names).
Oracle does too, with `--engine oracle` and the same flags, for 3 rounds (LogMiner's online catalog doesn't follow a schema change). Every column is logged, so the events carry before images. The schema and the rows are read through an ORACLE connection on the PDB. Each unbounded string becomes `VARCHAR2(4000)`, because LogMiner sends no CLOB value.

Informix also runs through `python -m zerobus_debezium.vm --engine informix --silver merge --model tpch` (`--snap files`, 3 rounds): its schema is the model in Informix's names, and its snapshot is export.py's CSV files, read once Debezium streams. The `shop` model's strings have no length, which Informix makes `LVARCHAR(32739)`: two in one table pass its row size (error -499).

Db2 also runs through `python -m zerobus_debezium.vm --engine db2 --silver merge --model tpcb` (`--snap files`, 3 rounds): one database, LFCDB, a schema a source; its schema is the model in Db2's upper-case names, and its snapshot is export.py's CSV files through ibm-db, still at T (nothing writes before round 1). The `shop` model's strings have no length, which Db2 makes `CLOB(1M)`: ASN capture can't write a LOB to its change table (SQLCODE -804), stops, and no event comes. `tpch`'s fill fails on Db2 (SQL0138N in fill.py's CUSTOMER and SUPPLIER).

MySQL runs through it as PostgreSQL does (`--engine mysql --snap remote_query`), with the binlog's full row images as its before images, the schema and the read through a `MYSQL` connection, and T the binlog position once each producer streams. Its `ON DELETE` actions aren't in the binlog through 9.5 (or on 9.6 and later with `innodb_native_foreign_keys=ON`), so silver derives them (lfc_log_silver's `fk`; the models' foreign keys have no actions, Mautic's do); `--fk-actions apply|logged` overrides the version's rule. `--app mautic` installs Mautic into each database (mautic-source's `setup.py`), collects the model from the first, and runs `--app-rounds` rounds of its own traffic, each followed by silver and a digest of every table per the plan (`--plan auto`, cdc-table-plan's `classify.py` with `truth/mautic.yaml`); after round 1 the plan is edited and applied (`plan.py diff`) (`zerobus_debezium.vm_app`).

SQL Server also runs through `python -m zerobus_debezium.vm --engine sqlserver --silver merge --snap remote_query` (ROUNDS=3): the schema and the snapshot through a SQLSERVER connection, the events ordered by `source.change_lsn`, and CDC's update and delete rows as the before images.

YugabyteDB runs through it too: `--engine yugabytedb --silver merge --snap remote_query --sink zerobus`. That is Debezium Server's PostgreSQL connector on the YugabyteDB slot, in place of the Kafka Connect route: [references/yugabytedb.md](yugabytedb.md#debezium-server-through-zerobus_debeziumvm).

Hosts and principals in `zerobus_debezium.vm`:
- `--lima <instance>` runs on Podman in a local Lima VM. No UC connection reaches it, so it needs `--snap files` and `--schema-via volume`. If packages come only through a mirror, set `PIP_INDEX_URL`: the datagen container gets it.
- `--schema-via volume` on CockroachDB reads each source's information_schema on the host. Its schema.yaml goes in the volume's `_schema/`.
- `--sp-client-id` with `--sp-secret-file` uses an existing service principal, which is kept at the end.

A caller can read the run's log and Volume between rounds: `zerobus_debezium.vm.main(argv, round_hook=f)` calls `f(round, catalog, run schema)` after rounds 1 to 3, while the source and Debezium still run, and records what it returns as `round-hook-<n>` (lfc-fanin's `fanin_test.py` runs its bundle there). From the command line, `--round-hook module:function` names such a function, and `--round-hook '<command>'` runs a shell command with `ROUND`, `CATALOG` and `SCHEMA` set.

`--rounds 0` (every table at T, a round with nothing new, the producers streaming), `--phase 1` (bronze only), `--phase 2` (silver, rounds 1 and 2, no gold) and `--mix N` (mix-models.py's N tables) run on every engine. `--plan` runs with `--silver merge` only so far.

Its silver is `--silver merge` (MERGE on the SQL warehouse) or `--silver pipeline` (the default: lfc_log_silver's AUTO CDC route in a serverless pipeline a silver schema), on every engine, each sequenced by the engine's own position. With a replay read (`--snap remote_query` or `qbc`) and before images, the pipeline streams each snapshot as of T, so its history is claimed as MERGE's is. `--placement <file>` (composite, 5 rounds) runs on CockroachDB and MySQL, whose sources take a Debezium Server for each group (a MySQL server id each); PostgreSQL and YugabyteDB would need a slot each, and the 3-round engines (SQL Server, Oracle, Db2, Informix) aren't taken by a placement yet.
