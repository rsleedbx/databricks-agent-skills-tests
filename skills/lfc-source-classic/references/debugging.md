# Debugging a database + Debezium + Zerobus on a classic cluster

Test and debug only, not a production deployment: why, and what production uses, is in
[SKILL.md, "Test and debug only"](../SKILL.md#test-and-debug-only).

Start with the status command. It reads only, and each problem line names a section below:

```bash
python -m lfc_classic status --profile P --name N [--engine postgres] \
  [--producer /Volumes/C/S/debezium/<producer>] [--log C.S.cdc_log]      # laptop
```

```python
from lfc_classic import status
status.main(["--name", "N", "--engine", "postgres", "--log", "C.S.cdc_log"])   # notebook or Genie Code: no --profile
```

It exits 1 when it finds a problem. To look further, `python -m lfc_classic sh --name N "<bash>"` runs bash on the
driver, and `python -m lfc_classic sql <engine> --name N "<SQL>"` runs SQL in the database (both `main([...])` too).

| Symptom | What to check | Fix |
|---|---|---|
| `no cluster named N`, or the cluster isn't RUNNING | `status` | [cluster-terminated](#cluster-terminated) |
| the database doesn't answer | `status`; the engine's log on the driver | [db-not-up](#db-not-up) |
| no Debezium Server on the driver | `status` | [debezium-not-started](#debezium-not-started) |
| Debezium Server stopped | `status`; the producer's `status.json` | [debezium-exited](#debezium-exited) |
| `Engine has failed` in Debezium's log | `status` (log lines) | [debezium-engine-failed](#debezium-engine-failed) |
| `UC token is in invalid format` | `status` (log lines) | [zerobus-token](#zerobus-token) |
| `PERMISSION_DENIED`, error 4024 | `status` (log lines) | [zerobus-grants](#zerobus-grants) |
| `Address already in use` | `status` (log lines) | [debezium-port](#debezium-port) |
| `Unrecognized VM option`, `PrintGCDateStamps` | `status` (log lines) | [java-options](#java-options) |
| the offsets file doesn't change | `status` (offsets age) | [offsets-stuck](#offsets-stuck) |
| no new rows in the change log | `status --log` | [no-rows](#no-rows) |
| PostgreSQL: no slot, or it isn't active | `status --engine postgres` | [pg-slot](#pg-slot) |
| PostgreSQL: no publication | `status --engine postgres` | [pg-publication](#pg-publication) |
| SQL Server: no change events | `status --engine sqlserver` | [sqlserver-agent](#sqlserver-agent) |
| `FAILED_JDBC.CONNECTION` from a warehouse or serverless | where the reader runs | [serverless-localhost](#serverless-localhost) |
| `mkdir: operation not permitted` under `/Volumes` | how the process was started | [volume-mkdir](#volume-mkdir) |
| silver misses rows or repeats them after the snapshot | `--classic-snapshot` | [snapshot-order](#snapshot-order) |
| the driver's disk is full | `status` (disk) | [disk-full](#disk-full) |

### cluster-terminated

The database lives on the driver's local disk: when the cluster terminates (by hand, or after its idle minutes:
`up --idle-minutes`), the database and Debezium's local run folder are gone. Message: `no cluster named {name}: run
up first` (`scripts/lfc_classic/__main__.py:117`). Fix: `python -m lfc_classic up <engine> ...` again, then the
route's setup; a producer resumes from the offsets copied into its Volume folder only if the database's log still
has that position, which a new database doesn't, so start the producer fresh.

### db-not-up

`status` shows `answers=False` or `listening=False`. Check the engine's own log on the driver (`lfc_classic sh --name
N "tail -50 /local_disk0/lfc/<engine>/*.log"`). Fix: `up` again; it starts the engine when it doesn't answer
(`scripts/lfc_classic/__main__.py`, `up`).

### debezium-not-started

No `debezium-server-*` folder on the driver: Debezium Server runs only where the route started it. With the database
on the driver it must be the same cluster: `run_in_ws --debezium-cluster <the classic cluster>`. A serverless
producer can't reach it ([serverless-localhost](#serverless-localhost)).

### debezium-exited

The folder is there but no process; the producer's `status.json` (in its Volume folder) has `state` and `why`. The
reasons, from `stop_reason` (`zerobus_debezium/workspace_server.py:133`): `Debezium Server exited with <code>` (line
144), `Debezium not streaming after <n>s` (line 142), the STOP file, an idle timeout, the maximum runtime. A stop on
purpose prints `Offsets saved: True` (line 286). Fix: the reason's own section; then start the producer again (it
resumes from its offsets).

### debezium-engine-failed

`Engine has failed` (`zerobus_debezium/engines.py:604`, the marker the server watches): the source connector
stopped. The `ERROR` lines just before it say why: usually the source's capture setup
([pg-slot](#pg-slot), [pg-publication](#pg-publication), [sqlserver-agent](#sqlserver-agent)) or the login.

### zerobus-token

`UC token is in invalid format` from the Zerobus sink: on a classic cluster the SDK's host is the regional control
plane, whose tokens Zerobus refuses; the workspace's own URL must be used (`workspace_url`,
`zerobus_debezium/workspace_server.py:157`). Fix: run the notebook from this repo's package at a commit that has
`workspace_url`, not a copy.

### zerobus-grants

The service principal's token is scoped to its tables, so the change log needs its grants on the table itself, not
inherited (error 4024, `lfc_change_source/producer.py:305`). Fix: `GRANT SELECT, MODIFY ON TABLE <log> TO
<principal>` (the route's setup does this; rerun it for a log made by hand).

### debezium-port

A classic driver can have port 8080 taken, so the server takes a free port (`zerobus_debezium/workspace_server.py:219`).
`Address already in use` means a copy of the notebook without that; run the package's notebook.

### java-options

The runtime's Java options are for its own Java 8 (`PrintGCDateStamps`), and Java 21 refuses them
(`zerobus_debezium/workspace_server.py:43`, `JAVA_OPT_VARS`). The server's environment drops them; a hand-started
`run.sh` must too.

### offsets-stuck

The offsets file changes when Debezium commits a batch. Unchanged while the process runs: no new changes at the
source (check the source position in `status`), or the sink is blocked (see the log lines). The local file is copied
to the Volume when it changes (`workspace_server.Files`).

### no-rows

The change log's last write is old while Debezium runs, or the table can't be read. Check: the source has new changes
(`lfc_classic sql`), Debezium is streaming (`status`), the log name is the producer's (`--log`). The log has no time
column; `status` reads its last commit from `DESCRIBE HISTORY`.

### pg-slot

Debezium reads PostgreSQL through a logical slot (`dbz_slot` by default, `zerobus_debezium/engines.py:466`), which
needs `wal_level=logical` (set by `up`, `scripts/lfc_classic/engines.py:196`). No slot: the capture setup didn't run
(`run_in_ws --capture`). Not active: no reader is attached (Debezium isn't running). A slot nobody reads keeps WAL on
the driver's disk ([disk-full](#disk-full)).

### pg-publication

The publication (`dbz_publication` by default) is per database and lists the captured tables
(`zerobus_debezium/engines.py:461`). Fix: `run_in_ws --capture` with the tables; check with `lfc_classic sql postgres
--database <db> "SELECT * FROM pg_publication_tables"`.

### sqlserver-agent

CDC's capture jobs run under SQL Server Agent, which `up` starts (`MSSQL_AGENT_ENABLED=true`,
`scripts/lfc_classic/engines.py:300`). No Agent session, or no database with CDC enabled: no change events reach
Debezium. Fix: `up` again (restarts the engine with the Agent), then the capture setup (`run_in_ws --capture`).

### serverless-localhost

A database on the driver is `localhost` there and nowhere else ([SKILL.md](../SKILL.md#debezium-on-the-same-cluster)):
a UC connection to it works only from that cluster, and a warehouse or serverless gets `FAILED_JDBC.CONNECTION`. So
Debezium runs on the same cluster, and the snapshot comes from Debezium or that cluster (`--classic-snapshot`).

### volume-mkdir

A process that writes into `/Volumes` must stay a child of an open execution context; a detached process loses the
mount (`mkdir: operation not permitted`, `lfc_rest/compute.py:135`). Fix: start servers with `Shell.spawn` in a kept
context, as `up` does.

### snapshot-order

`--classic-snapshot debezium` (`log_snapshot`, `zerobus_debezium/classic_snap.py:54`): Debezium's read events are in
the log before the changes and silver comes from the log alone. `--classic-snapshot jdbc` (`jdbc_snapshot`, line 94)
reads each table over JDBC at its newest event's position; `jdbc snapshot on <cluster>: no result` (line 114) means
the JDBC read printed nothing (check the login file and the database name).

### disk-full

`/local_disk0` is the database's disk and Debezium's run folder. Free space under 10%: a slot nobody reads keeps WAL
([pg-slot](#pg-slot)), or the workload grew the database. Fix: drop the unused slot, or `down` and `up` on a node
type with more disk.
