# FlowThrough: snapshot (layer 3) and no full refresh

A table's silver is its snapshot plus every change after it ([design.md](design.md)). The two come apart: the
transport carries the changes ([design-transport.md](design-transport.md)), and a snapshot method takes the snapshot,
chosen a table at a time like its class. So a gateway doing the CDC can take QBC's snapshot, its task set to take none
of its own; Debezium through Zerobus carries a CockroachDB table's changes while a changefeed exports its 10 TB
snapshot; another method later is one more entry.

## The order

The change capture runs first, and a change of its own (a marker: a no-op update of one row) is seen in the log; only
then does the snapshot start. The log then holds every change from before the snapshot on, so the source may change
while the snapshot is read, at its usual isolation and with no long transaction: the log's changes replay over the
snapshot (replay, every method's default). The log carries whole rows, so a change the snapshot already holds replays
to the same row, and one it missed is applied. A table without a key is keyed by all its columns (lfc-routing
`classify.keys`; lfc-change-source `by_row`): a replayed row matches itself, and duplicates collapse to one row. An
update or delete names its row by the row before it, so the log needs before images (PostgreSQL's `REPLICA IDENTITY
FULL`, CockroachDB's `diff`); without them the table's inserts are appended. Since the snapshot takes time
anyway, the rates the plan needs are measured meanwhile ([design-intelligent.md](design-intelligent.md)).

A read as of a position T (exact: `AS OF SYSTEM TIME`, `yb_read_time`, a consistent-snapshot transaction, `AS OF SCN`)
needs no replay, but it costs the source for as long as the read runs: versions or undo kept from T. On a big
extract that is the cost to avoid, so exact is an option a table can be given, never the default. A gateway's own
snapshot is replay too (SQL Server: READ COMMITTED, no snapshot isolation).

Replay's limit is SCD2 history. A key changed after the capture starts but before the snapshot reads it arrives at its
later value. Its version before that change is in neither the snapshot nor the log, unless the log's events carry a
before image (CockroachDB's changefeed sends none without `diff`, and Debezium's `before` can be dropped). So that
key's history starts at its first change after the capture started, while silver's current state is still right. A
table whose history must start at T takes an exact read, or a log with before images: a key's version at T is then the
row before its first change after T, and a key created after T has none (lfc-log-silver `history.at_position`). Seen
live: `zerobus_debezium.vm --snap remote_query` (CockroachDB, 5 rounds) without before images matched the source on
every current-state claim, but each history table lacked key 1's version at T; with them (`include.diff`, `before`
kept, its default for a replay read), the bronze events carry the row before each update and delete. PostgreSQL
does the same with every table `REPLICA IDENTITY FULL` (`zerobus_debezium.vm --engine postgres --snap remote_query`,
5 rounds): every claim passed, history included.

## The contract: a snapshot is a Delta table

A snapshot is a Delta table (a streaming table too) with the source's column names and types. Views and MERGE read it
in batch, AUTO CDC streams it, each with the log's changes after its position over it (lfc-log-silver
`Table.snapshot_table`, `combine.current_sql`). Files alone aren't a snapshot: lfc-change-source
`intake` turns every arrival into the contract's table (a table as it is, Parquet converted in place, other files
copied once and typed, a gateway's staging copied by name with its position), so no silver cell knows a format,
decodes text or lists folders.

Routing picks each table's method up front, from its size, how many tables are in scope and how its CDC arrives:

| Method | For | Becomes the Delta table by | Limit |
|---|---|---|---|
| `remote_query`: a `CREATE TABLE ... AS SELECT` from `remote_query` on the SQL warehouse | small tables (dimensions, lookups): most of 10,000 | itself: no pipeline or job to start | one read a table; only the engines with a UC connection type |
| `jdbc`: Spark's jdbc read (`SELECT *`) through a UC connection of TYPE JDBC, in a serverless job | small tables where `remote_query` can't reach (Db2, Informix), or one read needing a session setting | `intake.jdbc`, one table a read | a job's start-up |
| `qbc`: a Lakeflow Connect query-based pipeline through a UC connection, each table once | medium tables, or where a managed pipeline is wanted | itself: it writes a streaming table | 250 tables a pipeline, and a pipeline's start-up each |
| `volume`: the source's export on its host, uploaded to a UC Volume | any engine; what the tests do where nothing else reads it | `intake.files`, copied once and typed | the export and the upload pass through the source's host |
| `object_store`: the source writes to cloud storage itself (e.g. CockroachDB `EXPORT INTO PARQUET 's3://...'`, or a changefeed with `initial_scan = 'only'`), read through a UC external location | big (past `snapshot_big_bytes`, 10 TB) | `intake.parquet_in_place` (`CONVERT TO DELTA`, no copy; the files mustn't change), else `intake.files` (copied once) | the source's credential to write, and the workspace's and principal's to read |
| `transport`: the gateway's own | a source whose CDC is a gateway with many tables | `intake.gateway`: copied by name, with its position | none |

### Each method by engine

Generated from `lfc_change_source.snapshot` (`python -m lfc_change_source.snapshot <repo root>`); what has run is in
[design-audit.md](design-audit.md#snapshot-methods-by-engine). An engine a method can't serve is refused with the
reason before anything is made; unset, an engine takes qbc, else jdbc, else volume.

<!-- snapshot:design -->
| Method | cockroachdb | yugabytedb | postgres | mysql | sqlserver | oracle | db2 | informix |
|---|---|---|---|---|---|---|---|---|
| `volume` | replay, exact | replay, exact | replay | replay, exact | replay | replay, exact | replay | replay |
| `object_store` | replay, exact | — | — | — | replay | replay | — | — |
| `qbc` | replay | — | replay | replay | replay | replay | — | — |
| `jdbc` | replay | replay | replay | replay | replay | replay | replay | replay |
| `remote_query` | replay | replay | replay | replay | replay | replay, exact | — | — |
| `transport` | — | — | replay | replay | replay | replay | — | — |

- `volume`: the source exports its tables to files on its host, uploaded to a UC Volume, copied once into Delta (intake.files).
  - cockroachdb: EXPORT INTO PARQUET, no AS OF
  - yugabytedb: COPY ... CSV
  - postgres: COPY ... CSV after the slot's LSN
  - mysql: export.py (pymysql) after the binlog position, nothing writing
  - sqlserver: export.py (mssql-python) after the log's last LSN
  - oracle: export.py (python-oracledb) after the SCN
  - db2: export.py (ibm-db) after the ASN capture's synch point
  - informix: export.py (informix driver) once Debezium streams: T is 0
  - cockroachdb, exact: EXPORT ... AS OF SYSTEM TIME T: every version since T kept (garbage collection held) until the read ends
  - yugabytedb, exact: COPY ... under yb_read_time T: every version since T kept until the read ends
  - mysql, exact: FLUSH TABLES WITH READ LOCK (writes stop a moment), then START TRANSACTION WITH CONSISTENT SNAPSHOT at the binlog position: InnoDB keeps undo for that one transaction until the export ends
  - oracle, exact: AS OF SCN T: undo from T needed for the whole read (ORA-01555 when it's gone)
- `object_store`: the source writes its tables straight to cloud object storage with its own credential; Databricks reads them through a UC external location the workspace and the run's principal can read (intake.files, or intake.parquet_in_place: no copy).
  - cockroachdb: EXPORT INTO PARQUET 'external://<connection>/...' (an external connection to s3, azure-blob or gs: its credential stays in the database), no AS OF (or a changefeed with initial_scan = 'only')
  - sqlserver: CREATE EXTERNAL TABLE AS SELECT (SQL Server 2022 and later, PolyBase export on): Parquet to Azure Blob / ADLS or S3-compatible storage
  - oracle: DBMS_CLOUD.EXPORT_DATA (Autonomous Database; installed by hand elsewhere)
  - cockroachdb, exact: EXPORT ... AS OF SYSTEM TIME T: every version since T kept (garbage collection held) until the read ends; read through an external volume on the same folder (zerobus_debezium.vm --snap object_store; its export to azure-blob ran live, read back with a SAS on classic compute; the volume step not yet: no external location)
  - yugabytedb, postgres, mysql, db2, informix: no export to object storage in this engine as run here (self-managed); use volume
- `qbc`: a Lakeflow Connect query-based pipeline through a UC connection, each table read once (SCD type 1, no cursor).
  - postgres: a pipeline through the engine's own connection type
  - mysql: a pipeline through the engine's own connection type
  - sqlserver: a pipeline through the engine's own connection type
  - oracle: a pipeline through the engine's own connection type
  - cockroachdb: Lakeflow Connect's PostgreSQL query-based connector through a POSTGRESQL connection (CockroachDB speaks PostgreSQL's protocol): order_line and stock, the big tables, its flows COMPLETED; silver equal to the source
  - yugabytedb, db2, informix: no query-based connector (Lakeflow Connect's: SQL Server, MySQL, Oracle, PostgreSQL); use jdbc
- `jdbc`: Spark's jdbc read (SELECT *) through a UC connection of TYPE JDBC, in a serverless job (intake.jdbc).
  - db2: the JCC driver
  - informix: the Informix JDBC driver
  - postgres: the PostgreSQL driver (sslmode=prefer on a server with no TLS listener); its LSN can be read before it (intake.POSITION_NOW), the rounds take qbc's positions
  - mysql: the MySQL driver, TLS required
  - sqlserver: the SQL Server driver, encrypted, the server's certificate trusted
  - oracle: the Oracle thin driver through the PDB's service, as LogMiner's common user, Oracle Net encryption required
  - cockroachdb: the PostgreSQL driver speaks its protocol; no driver entry for it (lfc_source_contract.jdbc.MAVEN)
  - yugabytedb: the PostgreSQL driver speaks its protocol; no driver entry for it (lfc_source_contract.jdbc.MAVEN)
- `remote_query`: CREATE TABLE AS SELECT from remote_query through a UC connection, on the SQL warehouse.
  - cockroachdb: a POSTGRESQL connection (CockroachDB started --insecure), read after round 1 (intake.remote_query); silver's current state equals the source, and SCD2 history keeps each key's version at T from the events' before images (include.diff: the replay limit, module doc); federation types an unbounded NUMERIC as DECIMAL(38,18), so more than 20 integer digits don't fit
  - yugabytedb: a POSTGRESQL connection (port 5433, TLS), read after round 1 (intake.remote_query); silver's current state equals the source, and SCD2 history keeps each key's version at T from the events' before images (every table REPLICA IDENTITY FULL)
  - postgres: a POSTGRESQL connection, read after round 1 (intake.remote_query); silver's current state equals the source, and SCD2 history keeps each key's version at T from the events' before images (every table REPLICA IDENTITY FULL)
  - mysql: a MYSQL connection, read after round 1 (intake.remote_query); silver's current state equals the source, and SCD2 history keeps each key's version at T from the binlog's full row images
  - sqlserver: a SQLSERVER connection (as sa), read after round 1 (intake.remote_query); silver's current state equals the source, and SCD2 history keeps each key's version at T from CDC's update and delete rows (an unchanged VARCHAR(MAX) column of an update the row after's: Debezium sends it as unavailable)
  - oracle: an ORACLE connection on the PDB as LogMiner's common user, read after round 1 (intake.remote_query, service_name); silver's current state equals the source, and SCD2 history keeps each key's version at T from the events' before images (every column logged); strings as VARCHAR2 (LogMiner sends no CLOB value)
  - cockroachdb, exact: no: Spark wraps the query (SELECT * FROM (<query>) ...), CockroachDB takes AS OF SYSTEM TIME only on a top-level statement, and remote_query refuses prepareQuery; use volume or object_store
  - oracle, exact: SELECT ... AS OF SCN T: undo from T needed for the whole read (ORA-01555 when it's gone)
  - db2, informix: no Unity Catalog connection type remote_query reads (POSTGRESQL, SQLSERVER, MYSQL, ORACLE); use jdbc
- `transport`: the transport's own snapshot: a gateway's, in its staging (intake.gateway).
  - postgres: a Lakeflow Connect gateway's snapshot, after its cursor
  - mysql: a Lakeflow Connect gateway's snapshot, after its cursor
  - oracle: a Lakeflow Connect gateway's snapshot, after its cursor
  - sqlserver: a Lakeflow Connect gateway's snapshot, after its cursor; observed at READ COMMITTED (transaction_isolation_level 2 in sys.dm_exec_requests during a snapshot on the primary)
  - cockroachdb, yugabytedb, db2, informix: no gateway for this engine; Debezium's own snapshot is off (snapshot.mode=no_data)
<!-- /snapshot:design -->

### `jdbc` and `remote_query`

Both read a table through a UC connection with one `SELECT`. Where both reach an engine they read the same rows; the
choice is where it runs:

| | `jdbc` (Spark) | `remote_query` |
|---|---|---|
| Engines | every one with a JDBC driver (`lfc_source_contract.jdbc.MAVEN`): all eight, CockroachDB and YugabyteDB through PostgreSQL's | the UC connection types (POSTGRESQL, SQLSERVER, MYSQL, ORACLE), CockroachDB and YugabyteDB through POSTGRESQL; not Db2 or Informix |
| Runs on | Spark: a serverless job or notebook, its start-up paid | the SQL warehouse a run already has |
| Session | `sessionInitStatement` sets the session first (YugabyteDB's `yb_read_time`, an isolation level) | one statement, no session setting |

So `jdbc` is the method every engine has, and `remote_query` the cheaper one for a small table where the engine has a
connection type.

## The log carries CDC only

A snapshot is never in the change log. That keeps each part easy to see and to keep: raw CDC (the log, a table's
events), raw snapshot (its table) and the two combined (silver) are three things to look at, and the dashboard links
each. The log holds no second copy of every row as a VARIANT, so it grows with changes only; no reader filters out
snapshot rows or picks the newest of several. A new snapshot is a new table, swapped in: a table built from another
snapshot table (or from the log alone, before its snapshot was ready) is rebuilt from the new one, or its view
recreated (lfc-log-silver `silver.renewed`).

A shared group keeps only its members' changes: each key's last change, a delete kept as a marker. Each member's view
is its rows in the group plus its snapshot table's rows for the keys the group hasn't changed or deleted, matched by
the key typed from the group's stored key (`stored_key_values`). So the group's table and its one MERGE stay the same
for every member, and a member's new snapshot only recreates its view ([design-scale.md](design-scale.md)).

## No full refresh

The source is read once a table, for its snapshot; every later state comes from the log. A table that must change
shape (a type change) is rebuilt from its snapshot table and the log, never from the source.

**A schema change is an event at its position, not a refresh.** Databases treat `ADD COLUMN ... DEFAULT x`, a
rename and a type change as metadata: existing rows aren't rewritten, and the change is a fact at a moment. The change
log records it the same way, at its position P (layer 2, CDC), and silver reads each row by which side of P its last
change is on. No new snapshot, no rebuild from the source:

| Change at P | In the log at P | A row whose last change is before P (snapshot rows taken before P too) | after P |
|---|---|---|---|
| `ADD COLUMN c DEFAULT x` | `{operation: schema, add: c, default: x}` | `c` reads `x` | carries `c` |
| rename `a` -> `b` | `{rename: a -> b}` | `b` reads `a` | carries `b` |
| type change of `c` | `{retype: c, from, to}` | decoded as the old type, cast to the new (a narrowing change is flagged, not applied) | the new type |
| drop `c` | `{drop: c}` | as it was | `c` NULL, or dropped: routing's choice |

Routing reads the schema events and decides each table's action; silver carries it out: a view or a shared member's
view is recreated with the rules (one `CASE` on the row's position a schema event), a MERGE table gets the column
added or widened (`ALTER TABLE`) and its existing rows set by the rule. A snapshot taken after P already has the new
shape. n:1 and gold see an ordinary column change.

**A refresh is partial: only what's suspect is read again.** When part of a table is known to be wrong, a patch is
taken at a position P, the same way as any snapshot (its CDC running, its marker seen first), and the rest of the
table stays as it is:

| Patch | Read from the source | When |
|---|---|---|
| columns | the key and the suspect columns, every row | a column known to be wrong: a missed default, a type decoded wrongly, a rename with no schema event |
| rows | every column of the suspect keys or a key range | rows known to be wrong: a gap in the log for a window, one source partition |

For each key and patched column, the newest by position wins: a change after P from the log, else the patch's value at
P, else the snapshot and the changes before it, for what the patch doesn't cover. That's silver's one rule with one
more input at P, and the overlap is harmless as before: a change after P carries the whole row. Routing decides a
patch is needed and what it covers (from a failed check against the source, the drift record, or a schema event the
log can't resolve); the snapshot layer takes it (a direct read is any `SELECT`; a query-based pipeline's
`table_configuration` takes both: `include_columns` for the key and the suspect columns, `row_filter` for the suspect
keys; or `intake` over files holding them); silver recreates views over it, or runs one MERGE into a MERGE table
setting only those columns; a checkpoint later folds it into a whole snapshot table. A column patch of a wide table
reads a fraction of its bytes, and a row patch only its range; neither rewrites the table.

**A checkpoint is an internal resnapshot.** A year of changes can rewrite a table; a rebuild or a view shouldn't replay
them from the first snapshot. A checkpoint isn't a layer of its own: it's a loop, silver's output going back in as a
snapshot, each step in the layer that already does that job:

| Step | Layer |
|---|---|
| decide when: its distinct changed keys since its snapshot pass a share of its rows (`routing.upkeep`), or a schedule | 1. Routing |
| write its current rows as of a position P into a new snapshot table: silver is one more snapshot source, beside QBC, files and a gateway (a MERGE table's is a `DEEP CLONE` of itself into one kept table; a view's or a shared member's is its rows) | 3. Snapshot |
| switch to it: views recreated over it, a MERGE table recorded at P, not rebuilt (`silver.renewed`) | 4. Silver |
| trim the log up to P, once every table reading that log has a checkpoint at or past it (`land.trim`) | 2. CDC |

The log then holds only what's after the last checkpoint. A rebuild after a schema change is different: silver
recomputing from its own inputs, the snapshot table and the log, with no new snapshot.

**What a checkpoint costs.** A whole-table checkpoint writes the table once, whatever its size: the same bytes as a
full refresh's reload, without the source read. Two cheaper steps cover most of it, each costing what changed rather
than the table (lfc-log-silver `tests/live_checkpoint_cost.py`):

| Step | Costs | Pays off when | Measured |
|---|---|---|---|
| compact the log: each key's last change, a delete kept as one | the log's size | events far outnumber the distinct keys they change (hot keys) | [log-compaction-follows-changed-keys](findings.md#log-compaction-follows-changed-keys) |
| a MERGE table's checkpoint as a repeated `DEEP CLONE` into one kept target | the files the changes touched | changes cluster in few files (appends, time-ordered or clustered keys) | [deep-clone-copies-touched-files](findings.md#deep-clone-copies-touched-files) |

Deletion vectors don't make the clone cheaper: a file whose deletion vector changed is copied again. So the trigger
counts a table's distinct changed keys, not its events, against the share of rows: compaction handles the repeats,
and a checkpoint is due only when the changed keys themselves pass the share; for a table whose changes spread over
every file, that checkpoint is a whole copy whichever way it's taken ([where FlowThrough fits
poorly](design.md#where-flowthrough-fits-poorly)). lfc-routing `routing.upkeep` decides (`checkpoint_share` 0.5,
`compact_repeats` 4, `upkeep_min_events` 100,000; neither for an AUTO CDC table, whose pipeline streams the log, or a
history table, whose history isn't brought up to the position first); lfc-log-silver `flowthrough.upkeep` measures each table (`since`) and runs the compaction (lfc-change-source
`land.compact`) and the checkpoint after a round, at its position (`tests/live_upkeep.py`).
