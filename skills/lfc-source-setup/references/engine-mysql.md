# MySQL and MariaDB Source Configuration for Lakeflow Connect

This guide documents the database configuration required for Lakeflow Connect (LFC) query-based ingestion and CDC (Change Data Capture) on MySQL and MariaDB servers.

## Quick Reference

| Requirement | Query-Based | CDC (Binlog) |
|---|---|---|
| **Server Parameter** | `log_bin=ON` | `binlog_format=ROW`, `binlog_row_image=FULL` |
| **User Privilege** | `SELECT`, `INDEX` | + `REPLICATION SLAVE`, `REPLICATION CLIENT` |
| **Cursor Column** | Any `TIMESTAMP` or datetime | Not needed; CDC is event-based |
| **Primary/Unique Key** | Required for SCD1 / SCD2 (declare it as `primary_keys`) | Recommended; without one the table is keyed on all columns and duplicate rows collapse |

### Key Differences: MySQL vs MariaDB

| Aspect | MySQL | MariaDB |
|--------|-------|---------|
| Binary logging | Defaults to ON (8.0+); settable at runtime | Defaults to OFF; read-only; must enable at startup via `--log-bin` |
| GTID variables | `@@gtid_executed` | `@@gtid_binlog_pos` / `@@gtid_slave_pos` |
| Auth plugin | `caching_sha2_password` (8.x) or `sha256_password`: the CDC gateway checks the user's plugin and fails with `CDC_NOT_ENABLED` on `mysql_native_password` (tested 2026-10-26, Azure Flexible Server 8.0, where it is the default) | `mysql_native_password` or `ed25519` |
| Binlog format | Runtime-settable | Runtime-settable |

## Prerequisites for Query-Based Ingestion

### MySQL Server Parameters

The following parameters must be set for binlog CDC to work (required for both query-based and CDC modes):

```sql
-- Check current settings
SELECT @@log_bin, @@binlog_format, @@binlog_row_image, @@require_secure_transport;
```

| Parameter | Required Value | Scope | Platform Notes |
|-----------|----------------|-------|----------------|
| `log_bin` | ON | Startup | AWS RDS/Aurora, GCP Cloud SQL, Azure Flexible Server: set via parameter group/flags |
| `binlog_format` | ROW | Runtime (MySQL 8.0+) / Startup (older) | Must be ROW, not STATEMENT |
| `binlog_row_image` | FULL | Runtime (MySQL 8.0+) / Startup (older) | Required for change capture; FULL includes all columns |
| `require_secure_transport` | OFF | Runtime | Optional but typically OFF for dev/test |
| `sql_generate_invisible_primary_key` | OFF | Runtime | MySQL 8.0.23+; optional; when ON, interferes with PK detection |
| `binlog_expire_logs_seconds` | 604800+ | Runtime | Optional; at least 7 days for recovery window |

**MariaDB-specific:** The first three parameters are runtime-settable in MariaDB; `log_bin` must be enabled at startup.

### Cloud-Specific Parameter Setup

**AWS RDS MySQL/Aurora:**
```
Parameter group -> Create custom group
  binlog_format = ROW (immediate)
  binlog_row_image = FULL (immediate)
  require_secure_transport = 0 (immediate)
```

**GCP Cloud SQL MySQL:**
```
Flags:
  binlog_row_image = full
  binlog_expire_logs_seconds = 604800
```

**Azure Flexible Server MySQL:**
```
Server parameters:
  binlog_row_image = full
  binlog_format = row
  require_secure_transport = off
  sql_generate_invisible_primary_key = off
  binlog_expire_logs_seconds = 604800
```

## LFC User Setup

### Create or Update LFC User

```sql
-- Connect as admin (root or equivalent)

-- Create LFC user (idempotent)
CREATE USER IF NOT EXISTS '<lfc_user>'@'%' IDENTIFIED WITH caching_sha2_password BY '<password-from-file>';
ALTER USER '<lfc_user>'@'%' IDENTIFIED WITH caching_sha2_password BY '<password-from-file>';

-- Grant privileges on target schema
GRANT ALTER, CREATE, CREATE ROUTINE, ALTER ROUTINE, DROP, EXECUTE,
      INDEX, SELECT, INSERT, DELETE, UPDATE ON <database>.* 
  TO '<lfc_user>'@'%';

-- Grant replication privileges (required for binlog CDC)
GRANT REPLICATION CLIENT ON *.* TO '<lfc_user>'@'%';
GRANT REPLICATION SLAVE ON *.* TO '<lfc_user>'@'%';

-- Grant auxiliary privileges
GRANT RELOAD, SHOW DATABASES ON *.* TO '<lfc_user>'@'%';

-- CDC (from the public mysql-privileges page): read every user database, and the auth plugin column
GRANT SELECT ON *.* TO '<lfc_user>'@'%';
GRANT SELECT (plugin, user) ON mysql.user TO '<lfc_user>'@'%';

FLUSH PRIVILEGES;
```

For CDC only, the [public page](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/mysql-privileges) needs just `REPLICATION SLAVE, REPLICATION CLIENT ON *.*`, `SELECT ON *.*`, and `SELECT (plugin, user) ON mysql.user`; the write grants above are for seeding test data as this user.

**MySQL in a container:** pass the binlog settings as server options, for example `docker.io/library/mysql:8.4 --server-id=1 --log-bin=mysql-bin --binlog-format=ROW --binlog-row-image=FULL --binlog-expire-logs-seconds=172800 --gtid-mode=ON --enforce-gtid-consistency=ON` (tested with integrated CDC).

### Verify LFC User

```sql
-- Connect as LFC user and run:
SELECT 1;
SELECT @@gtid_executed;
SHOW BINARY LOGS;
SHOW MASTER STATUS;
```

## Seed Tables for Demo/Testing

LFC uses two seed tables for testing ingestion:

```sql
-- Create schema/database (if needed)
CREATE SCHEMA IF NOT EXISTS <database>;

USE <database>;

-- Create intpk (integer primary key for query-based ingestion)
CREATE TABLE IF NOT EXISTS intpk (
  pk  SERIAL PRIMARY KEY,
  dt  TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  ops VARCHAR(255) DEFAULT 'insert',
  INDEX idx_dt (dt)
);

-- Create dtix (no explicit PK, for CDC testing)
CREATE TABLE IF NOT EXISTS dtix (
  pk  BIGINT,
  dt  TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  ops VARCHAR(255) DEFAULT 'insert',
  INDEX idx_dt (dt)
);

-- Seed 10 rows into each (run as <lfc_user>)
INSERT INTO intpk (dt) VALUES (CURRENT_TIMESTAMP()), (CURRENT_TIMESTAMP()), (CURRENT_TIMESTAMP()), (CURRENT_TIMESTAMP()), (CURRENT_TIMESTAMP()),
  (CURRENT_TIMESTAMP()), (CURRENT_TIMESTAMP()), (CURRENT_TIMESTAMP()), (CURRENT_TIMESTAMP()), (CURRENT_TIMESTAMP());

INSERT INTO dtix (pk, dt) SELECT @i := @i+1, CURRENT_TIMESTAMP() FROM (SELECT @i:=0) x, 
  (SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9 UNION SELECT 10) t;
```

## CDC Requirements (Binlog-based)

### Enable Binlog (Platform-Specific)

The binlog must be enabled **before** CDC is configured.

**Self-Managed / Podman:**
```
Edit my.cnf or start with:
  mysqld --log-bin=[path]  # Enables binary logging
  
Or if already running, verify:
  SHOW VARIABLES LIKE 'log_bin';  # Should return 'ON'
```

**AWS RDS MySQL/Aurora:**
```
RDS automatically enables binlog when you create the instance.
Verify: SHOW VARIABLES LIKE 'log_bin';
```

**GCP Cloud SQL MySQL:**
```
Binary logging is enabled by default.
Set flags: binlog_row_image = full
```

**Azure Flexible Server MySQL:**
```
Parameter: binlog_format = ROW
Parameter: binlog_row_image = full
Binary logging is enabled by default.
```

### Enable Binlog Parameters (Runtime)

```sql
-- For MySQL 8.0+ (most cloud instances)
SET GLOBAL binlog_format = 'ROW';
SET GLOBAL binlog_row_image = 'FULL';

-- Verify:
SHOW VARIABLES LIKE 'binlog_format';
SHOW VARIABLES LIKE 'binlog_row_image';
```

### Check Binlog Status

```sql
-- Show current binary log position (needed to start CDC)
SHOW MASTER STATUS;

-- Show list of binary logs (verify rotation)
SHOW BINARY LOGS;

-- Check retention (for recovery window)
SHOW VARIABLES LIKE 'binlog_expire_logs_seconds';
```

### Gateway Connections on the Source

Each gateway holds one binlog connection: a `Binlog Dump` row in `SHOW PROCESSLIST`, with the gateway's address as the host. `SHOW REPLICAS` stays empty for gateways (tested 2026-10-25, MySQL 8.4.13, with six gateways and with one).

After a gateway stops, its row can stay for many minutes after the pipeline shows `IDLE` and the update `CANCELED`; it closed after `KILL <id>` on the source. Wait for it, or kill it, before a run you measure (tested 2026-10-25, MySQL 8.4.13).

## MariaDB-Specific Configuration

### Enable Binlog at Startup (MariaDB)

```
Edit /etc/mysql/my.cnf:
  [mysqld]
  log-bin         # or log-bin=/path/to/mariadb-bin
  
Restart MariaDB.
```

### MariaDB Runtime Parameters

```sql
-- These are runtime-settable in MariaDB
SET GLOBAL binlog_format = 'row';
SET GLOBAL binlog_row_image = 'full';
SET GLOBAL require_secure_transport = 0;

-- Verify (log_bin should be 'ON' from startup)
SHOW GLOBAL VARIABLES LIKE 'log_bin';
SHOW GLOBAL VARIABLES LIKE 'binlog_format';
SHOW GLOBAL VARIABLES LIKE 'binlog_row_image';
```


## Password Rotation

```sql
-- Rotate LFC user password (via ALTER USER)
-- Connect as admin

ALTER USER '<lfc_user>'@'%' IDENTIFIED WITH caching_sha2_password BY '<new-password>';

-- Verify by connecting as LFC user:
mysql -h <host> -u <lfc_user> -p<new-password> <database> -e "SELECT 1;"
```

## Troubleshooting

### Binary Log Not Enabled

**Symptom:** `SHOW MASTER STATUS` returns empty.

**Fix:**
- MySQL: Check parameter group (cannot enable at runtime). Requires startup parameter.
- MariaDB: Must set `--log-bin` at startup; cannot be enabled at runtime.

### Wrong Binlog Format

**Symptom:** CDC reports "STATEMENT" or "MIXED" format; changes not captured.

**Fix:**
```sql
SET GLOBAL binlog_format = 'ROW';
SHOW VARIABLES LIKE 'binlog_format';
```

### Binlog Retention Too Short

**Symptom:** Binlog position advances past available logs before CDC catches up.

**Fix:** Increase retention to at least 7 days. Self-managed MySQL 8.0:
```sql
SET PERSIST binlog_expire_logs_seconds = 604800;
```
RDS and Aurora MySQL don't allow `SET GLOBAL` for this. Use the RDS procedure (hours):
```sql
CALL mysql.rds_set_configuration('binlog retention hours', 168);
CALL mysql.rds_show_configuration;
```
Cloud SQL and Azure Flexible Server set retention through their own flags / server parameters (`binlog_expire_logs_seconds`).

### Keyless Table Short After COMPLETED

**Symptom:** A keyless table of 10,000,000 rows: the update reports `COMPLETED` and the destination holds fewer rows than the source, in a regular gap pattern. Two full refreshes kept the same count, and the gateway had staged all 10,000,000 ids (tested 2026-10-25, MySQL 8.4.13, one run). In another run a keyless table reached its full count on a plain second update.

**Fix:** Count the destination after the gateway's `SNAPSHOT_COMPLETED` event, not at `COMPLETED`. Run the update again and count. If it's still short, record both counts with the gateway's events.

### Server max_execution_time Doesn't Bound the Snapshot

**Symptom:** With a global `max_execution_time` of 180 s, the gateway's snapshot `SELECT` on a 10,000,000-row keyless table ran in the gateway's pool sessions and wasn't ended. Those sessions run with `max_execution_time` 0 (`performance_schema.variables_by_thread`). A separate session with a 2 s limit was ended with `ERROR 3024` (tested 2026-10-25, MySQL 8.4.13).

**Fix:** Don't use the server limit to bound a snapshot. Count rows after `SNAPSHOT_COMPLETED`, as above.

### Integrated CDC: Schema Changes

**Symptom:** Tested 2026-10-26, MySQL 8.4.13, integrated CDC (one run per case unless noted):
- `ADD COLUMN ... FIRST` and `ADD COLUMN ... AFTER <column>`: the destination column lands at the end of the table, not in the named position. Values arrive under their column names.
- `ADD COLUMN ... AFTER`: the running update was cancelled and restarted with cause `SCHEMA_CHANGE`.
- `RENAME COLUMN`: the ingestion update FAILED at analysis with "Failed to resolve flow" for the table's applier flows. The destination keeps the old name, and no new row arrived for a long time. Two fresh tables both failed.
- `DROP COLUMN`: applied at the source; the destination kept the column through two later updates, with NULL in new rows. No schema-change event for the drop appeared.
- `VARCHAR` length widened or narrowed: supported. The destination type stays `STRING`, and new rows carry the value.

**Fix:** Select columns by name, not by position. For a rename or a drop, check the destination after each change; the fix for either wasn't tested.

### Integrated CDC: Snapshot Event Stays at IN_PROGRESS

**Symptom:** Each table's operation event shows "Snapshot of <table> has SCHEDULED", then "IN_PROGRESS", and never "COMPLETED", with every event page read well after the update ended. The applier's snapshot flows stay RUNNING until the update ends; the destination counts were right (tested 2026-10-26, MySQL 8.4.13, integrated CDC, 4 tables from 0 to 1,000 rows).

**Fix:** Wait for the `flow_progress` COMPLETED event of `extractor_..._<table>_snapshot_flow` (it came within seconds), or count rows, instead of the operation event.

### Dropped Table: Flow Messages Are Raw Text

**Symptom:** A table dropped at the source (`TABLE_DROPPED`), and a binlog file purged before the gateway read it (`MYSQL_BINLOG_FILE_DELETED`), show the flow's own text, "Flow ... has failed because of a fatal error during realtime phase", not the catalog's messages ("Table has been dropped on source", "MySQL binlog file ... has been deleted from the source server"). The event type in the gateway's events is the name to look up (tested 2026-10-26, MySQL 8.4.13, standard gateway, one run each).

**Fix:** Read the event type and the flow's table name from the gateway's events. For a dropped table, the ingestion pipeline also fails until the table is removed: see the next section.

### Dropped Table Blocks the Ingestion Pipeline

**Symptom:** After a source table is dropped, every ingestion update fails at analysis ("Failed to resolve flow" for that table's flow) until the table is removed from the pipeline (tested 2026-10-26, MySQL 8.4.13, standard gateway, one run).

**Fix:** Remove the dropped table from the ingestion pipeline. The other tables in the pipeline stop updating until then.

### Revoked SELECT Shows as Missing Table

**Symptom:** SELECT revoked from the LFC login on one table (tested 2026-10-26, MySQL 8.4.13, standard gateway, one run). Schema exploration listed one table fewer (`Found 1 table(s)`). The table's flow reported `MISSING_TABLE_IN_SOURCE` ("has failed because of a fatal error during realtime phase"), and the ingestion update FAILED at analysis. No privilege message appeared. With no visible tables at all, the gateway reported `INGESTION_GATEWAY_CONNECTION_ERROR.SOURCE_CONNECTION_FAILURE` ("Connection failure to the Source storage during operation"), which is misleading.

**Fix:** Grant SELECT on the table again, then check that schema exploration lists it. The regrant wasn't run in this round.

### AWS RDS: Replication Privileges Denied

**Symptom:** `GRANT REPLICATION SLAVE` fails.

**Fix:** Run the grant as the RDS master user, which holds both privileges `WITH GRANT OPTION`. A user created by another non-master account can't pass them on:
```sql
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '<lfc_user>'@'%';
```
(`rds_replication` is an RDS **PostgreSQL** role; it doesn't exist on RDS MySQL.)

## Verification Checklist

Before starting LFC ingestion:

1. **Binlog enabled:**
   ```sql
   SHOW MASTER STATUS;  -- Should return pos, file, Binlog_Do_DB, etc.
   ```

2. **Correct parameters:**
   ```sql
   SELECT @@binlog_format, @@binlog_row_image, @@log_bin;
   -- Should be: 'ROW', 'FULL', 'ON'
   ```

3. **LFC user can replicate:**
   ```sql
   -- Connect as <lfc_user>
   SHOW MASTER STATUS;  -- Read-only, but should not error
   ```

4. **Seed tables populated:**
   ```sql
   SELECT COUNT(*) FROM intpk, dtix;
   ```

5. **Audit configured (optional):**
   ```sql
   SELECT * FROM mysql.general_log LIMIT 1;
   -- or check cloud audit logs (CloudWatch, Cloud Logging, Azure Monitor)
   ```
