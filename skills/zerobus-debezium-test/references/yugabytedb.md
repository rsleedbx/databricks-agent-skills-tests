# YugabyteDB

`--engine yugabytedb` runs the same test on YugabyteDB 2026.1.2.0 (`yugabytedb/yugabyte:2026.1.2.0-b137`), tables in a schema named `shop`. Every claim passed on 2026-10-21 (run and commit: internal notes; on the shell route, since removed).

**What works:**

| Step | How |
|---|---|
| T | Create the publication and the logical replication slot first (`pg_create_logical_replication_slot('dbz_slot', 'pgoutput')`). The slot's consistent snapshot is `pg_replication_slots.yb_restart_commit_ht`, a hybrid time: shift it right by 12 bits for microseconds (it matches `yb_restart_time`). Logical replication is on by default in 2026.1 (`wal_level=logical`, `yb_enable_replication_commands=on`) |
| Snapshot as of T | `SET yb_read_time TO <microseconds>`, then `COPY (SELECT * FROM shop.<table>) TO STDOUT WITH (FORMAT csv, HEADER)`. A row updated after the slot was created still reads as it was at T. Silver reads the CSV with `read_files(..., format => 'csv', header => true)` |
| Schema | `remote_query` on a POSTGRESQL UC connection (port 5433, user `yugabyte`) |
| History truth | An audit trigger writes every change to `shop.audit`, which isn't in the publication |

**Debezium Server 3.7 can't read the slot** (tested 2026-10-20):

| Connector in Debezium Server 3.7.0.Final | Result |
|---|---|
| Debezium's PostgreSQL connector | Fails and retries forever: "ERROR: pg_current_wal_lsn() is not yet supported", [yugabyte-db#30243](https://github.com/yugabyte/yugabyte-db/issues/30243) |
| Yugabyte's connector `dz.2.5.2.yb.2026.1.2.0.1`, in place of the PostgreSQL connector jar | Doesn't start: `ClassNotFoundException: io.debezium.connector.postgresql.PostgresConnector` (Quarkus expects it) |
| The same jar next to the PostgreSQL connector jar | Starts and connects to Zerobus, but the engine never runs (health `DOWN`): the jar bundles Debezium core 2.5.2 |

**So `--sink kafka`** (YugabyteDB's default; Debezium Server's PostgreSQL connector gets past the first row through `zerobus_debezium.vm`, [below](#debezium-server-through-zerobus_debeziumvm)): Kafka Connect, without a broker, runs Yugabyte's connector, which is built for Kafka Connect. Its producer writes straight to Zerobus's Kafka-compatible endpoint.

| Piece | How |
|---|---|
| Kafka Connect | `apache/kafka:3.7.2`, `connect-standalone.sh`: offsets in a file, so no broker. The worker's admin client only describes the cluster, which Zerobus answers; `topic.creation.enable=false` |
| Producer settings | `bootstrap.servers=<workspace-id>.zerobus.<region>.<domain>:9092`, `SASL_SSL`, `OAUTHBEARER`, `acks=all`, `compression.type=none`, `enable.idempotence=false`; the same for `admin.` and `producer.` |
| Token | `sasl.login.callback.handler.class=io.debezium.server.databricks.zerobus.ZerobusOAuthBearerLoginCallbackHandler`, from Debezium's Zerobus sink jar on the worker's `CLASSPATH`. JAAS options `clientId`, `clientSecret`, `workspaceUrl`, `workspaceId`, `tables`: it mints and refreshes the table-scoped token |
| Workspace | The `zerobus_kafka_endpoint` preview on (**zerobus-workspace-setup** `enable.sh kafka --apply`); without it, SASL fails with error 4062 |
| Record shape | The Kafka API ingests only the record value. `HoistField` wraps the event as `value`, `InsertField` adds the topic as `destination`, [`StringifyField`](../scripts/kafka-connect/StringifyField.java) (in this skill, built with `javac` on the VM) makes `value` JSON text, and `RegexRouter` sends every topic to `<catalog>.<schema>.cdc_log`. A nested object for a `VARIANT` column is refused: "invalid type: map, expected a string" (error 4044) |
| Source | The tables get `REPLICA IDENTITY FULL` before the slot is created. `pgoutput` refuses YugabyteDB's default `CHANGE` ("replica identity CHANGE ... is not supported for output plugin pgoutput"), and a slot keeps the identity it was created with. `decimal.handling.mode=string`, `snapshot.mode=never` |

**What's different from the Debezium Server route:**
- **Bronze has two columns**, `destination` and `value` (`VARIANT`). The pipeline reads it through `cdc_log_norm`, which gives both routes the same shape:
  - the operation comes from `value:op`;
  - a delete's key comes from `before`, because its `after` is a JSON null, which `COALESCE` keeps;
  - the sequence is `source.lsn`. It follows commit order, and the snapshot is sequence 0. That's better than CockroachDB, whose connector drops the commit time.
- **No replays after a restart:** each change arrived once. Kafka Connect resumed from the slot's confirmed position. SCD type 2 without deduplication matched the history exactly.
- **An added column isn't resent** (PostgreSQL protocol). Rows from the snapshot, and changes made before the `ALTER`, have no field. Silver uses the column's default, read through the connection, when the field is missing, but keeps an explicit JSON null as NULL.
- **Event size:** the event keeps `before`, `source` and `transaction` (sizes: internal notes). Kafka Connect has no `DROP_FIELDS` here yet.

## Debezium Server, through `zerobus_debezium.vm`

`python -m zerobus_debezium.vm --engine yugabytedb --silver merge --snap remote_query --sink zerobus` runs Debezium's PostgreSQL connector in Debezium Server 3.7.0.Final on the YugabyteDB slot. It passed every claim of the vm route on 2026-11-30, twice: 57 PASS, 0 FAIL, ROUNDS=5, `--model shopnokey`.

| Problem | What the run does |
|---|---|
| YSQL has no `pg_current_wal_lsn()` ([yugabyte-db#30243](https://github.com/yugabyte/yugabyte-db/issues/30243)). The connector reads it at its start | The capture makes a function of that name in schema `lfc_yb`. It returns the `confirmed_flush_lsn` of the connector's slot (`0/0` before the slot exists; the slot's own position wins then). The connector's connections set `search_path=lfc_yb,pg_catalog,public` (`driver.options`), so they call it in place of the missing one. Nothing else calls it |
| `pgoutput` refuses YugabyteDB's default replica identity, `CHANGE`. A slot keeps the identity its tables had when it was made | Every table gets `REPLICA IDENTITY FULL` before the slot is made. Each update and delete then carries its whole row before, which history at T and the keyless table need |
| With `--secure` and `YSQL_PASSWORD`, yugabyted 2026.1.2 logs in with the new password in order to set it. That fails for 60 s, and yugabyted stops | The container starts without `YSQL_PASSWORD`. The ready check logs in once with yugabyted's own password (`var/data/yugabyted_credentials.txt`) and sets the run's password, sent on stdin |

**What the run showed:**
- T is the slot's hybrid time. The events are ordered by `ts_ns`, as CockroachDB's are, so replays are matched within the same look-back window.
- History equals the audit table: 17 of 17 versions for `customers` and for `orders`.
- `visits` has no key. It equals the source every round.
- A kill and restart replayed nothing: 10 changes, 0 rows sharing an idempotency key.
- The schema drift in rounds 4 and 5 was recorded and silver kept flowing.
- The 3 tables were checkpointed with the log trimmed (37 events deleted, 0 left) and built again from the checkpoint.

**Limit:** `ts_ns` is when Debezium sent the event, not the commit's position. The slot's own order, `source.lsn`, follows commit order on YugabyteDB, but ordering by it would change `lfc_change_source`'s positions for this engine. Not done.

## Kafka Connect, through `zerobus_debezium.vm`

`python -m zerobus_debezium.vm --engine yugabytedb --silver merge` (`--sink kafka` and `--snap files` are its defaults) runs the Kafka route above with vm's steps and claims. `--engine cockroachdb --sink kafka` runs CockroachDB's connector on it too.

| Piece | How |
|---|---|
| Worker | `kafka_connect.KafkaConnect`: the same image, files and login as above. Each connector's file is Debezium Server's `debezium.source.*` settings with the prefix off. The worker keeps the offsets. |
| Record shape | [`Envelope`](../scripts/kafka-connect/Envelope.java) writes the change log's row, column for column, as Debezium Server's Zerobus sink does: `destination` is the topic and `operation` comes from `op`. `key` and `value` (the whole event) are JSON text. A record that isn't a change event (a tombstone or heartbeat) is dropped. |
| Idempotency key | The connector's source offset, as JSON. YugabyteDB's is unique per event. CockroachDB's is the last resolved cursor, which several events share. |
| YugabyteDB's connector | Yugabyte's own, with `snapshot.mode=never` (its fork predates `no_data`) and no `pg_current_wal_lsn()` shim. |
| YugabyteDB's order and snapshot | Events are ordered by `source.lsn` (the fork sends no `ts_ns`). The snapshot is COPY ... CSV under `yb_read_time` T, before the producer starts, at LSN 0: every event comes after the slot, so each replays over it. |

Live, 5 rounds, `shop`: YugabyteDB 58 PASS / 0 FAIL, CockroachDB 58 PASS / 0 FAIL.
- The history equals the source's for both tables: 17 of 17 versions.
- A kill and restart of the worker replayed nothing on YugabyteDB (0 rows share an idempotency key).
- The 2 tables were checkpointed with the log trimmed, then built again from the checkpoint.
