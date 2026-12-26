"""formats: the canonical definition of each change source's events: how an event is laid out, where its position
is, how its key comes, how each type's values are encoded, and which recorded sample (tests/samples) holds real ones.
The adapters read these shapes (cdc_log, gateway_log, changefeed_log; debezium.decode for the values); synthetic
tests write them; tests/check_formats.py decodes every sample on a warehouse and compares it with the row the source
had, so a producer whose output changes shows up there first. Plain data, no Spark.

Debezium Server through Zerobus, one row an event in the change log: destination (<server>.<schema>.<table>),
operation (create, update, delete, read), key and value (VARIANT); value: after (the row; NULL for a delete), op
(c, u, d, r), source (where the event is from, its position), ts_ns. Values, unless an engine says otherwise: an
integer a number, a decimal its text (decimal.handling.mode=string), a date its days since 1970-01-01, a timestamp its
epoch milli-, micro- or nanoseconds by the column's digits of fraction (3 or fewer, 4 to 6, 7 to 9), a time its
microseconds of the day (nanoseconds at 7 to 9 digits), a string its text.
"""
from __future__ import annotations

OPS = {"c": "create", "u": "update", "d": "delete", "r": "read"}

DEBEZIUM = {
    "POSTGRESQL": {"sample": "debezium/pg.jsonl", "position": "lsn",
                   "source": "lsn (a number), txId, sequence ([last commit lsn, lsn] as text), ts_ms, ts_ns",
                   "key": "an object of the key columns, as numbers"},
    "SQLSERVER": {"sample": "debezium/mssql.jsonl", "position": "change_lsn",
                  "source": "change_lsn and commit_lsn (hex vlf:block:slot text, 0000002e:00003ea0:0002), "
                            "event_serial_no, ts_ms, ts_ns",
                  "key": "an object of the key columns, as numbers",
                  "values": "DATETIME2(7) and TIME(7): nanoseconds"},
    "MYSQL": {"sample": "debezium/mysql.jsonl", "position": "binlog",
              "source": "file (binlog.000003), pos, row, server_id, thread, ts_ms, ts_ns",
              "key": "an object of the key columns, as numbers",
              "values": "binary: hex text (binary.handling.mode=hex); ON DELETE CASCADE and SET NULL not in the binlog "
                        "through 9.5 (lfc-log-silver fk derives them)"},
    "ORACLE": {"sample": "debezium/oracle.jsonl", "position": "scn",
               "source": "scn and commit_scn (numbers as text), txId, ts_ms, ts_ns; names upper case",
               "key": "an object of the key columns, numbers as text ('5')",
               "values": "DATE holds a time: epoch milliseconds, a TIMESTAMP(0) column"},
    "INFORMIX": {"sample": "debezium/informix.jsonl", "position": "ifx_lsn",
                 "source": "change_lsn and commit_lsn (numbers as text), txId, ts_ms, ts_ns",
                 "key": "an object of the key columns, as numbers"},
    "COCKROACHDB": {"sample": "debezium/crdb.jsonl", "position": "ts_ns",
                    "source": "none: no source block; ordered by the event's ts_ns",
                    "key": "an object of the key columns, as numbers"},
    "DB2": {"sample": None, "position": "db2_lsn",
            "source": "change_lsn or commit_lsn (00000000:0000:0000000000a1b2c3 text: its last 15 hex digits order it)",
            "key": "not recorded yet"},
}

GATEWAY = {"sample": "gateway/cdc_history_update.jsonl", "position": "gateway_cursor",
           "sqlserver_ct": "gateway/sqlserver_ct_t0001.jsonl and _schema.json: a SQL Server change-tracking gateway's "
                           "keyed table, REPLACE (an insert, as an upsert), UPDATE and DELETE; cursor.sequence 20 "
                           "digits, seqNum base64; no INSERT",
           "sqlserver_cdc": "gateway/sqlserver_cdc_t1.jsonl and _schema.json: a SQL Server CDC gateway's keyed table, "
                            "INSERT, UPDATE and DELETE; cursor.sequence ~v<version>-<LSN hex>-<n> (fixed width, ordered "
                            "as text), lsn and seqNum base64",
           "event": "table_id {catalog, schema, name, uoid}, cursor {sequence (fixed-width text, ordered as text), "
                    "timestamp, extractionTimestamp}, txnID, operation (INSERT, UPDATE, DELETE; REPLACE an upsert), "
                    "data (columns by id, C_<uoid>_<n>)",
           "ties": "a keyless table's update is a DELETE and an INSERT at one cursor.sequence: its key is every "
                   "column, and a delete orders before an insert at one position (cdc_log changes_sql), so the pair "
                   "applies in order. Neither txnID (a SQL Server CDC gateway's is always 0) nor the LSN names a transaction "
                   "(after a schema change, separate commits share one LSN; only cursor.seqNum differs): each "
                   "record is its own change, ordered by sequence, then seqNum, then its line in the file",
           "schema": "gateway/target_schema.0.json: metadata/table_schemas/<table id>/, each column id's name and type",
           "snapshot": "GATEWAY_ENGINE's layout (a SQL Server gateway's, 2026-12-25: tests/samples/gateway/"
                       "sqlserver_snapshot_layout.json)"}

# A gateway's change lines by source engine (and, for SQL Server, by how a table is captured), as real gateways wrote
# them (lfcddemo's four engines, 2026-12-25): cursor.sequence's grammar (each part fixed width, so text orders it),
# what cursor.lsn and cursor.seqNum hold, which columns a delete's data has (keys: the key columns only; row: every
# column, the old row; a keyless table's delete is always its row), a create's operation (REPLACE: change tracking
# reports an insert as an upsert), whether a read gives each key's net change (change tracking) or every change, and
# cursor.timestamp's unit, and whether an insert and an update list their column ids (updated_columns).
# synth_sql.Spec.engine writes these.
GATEWAY_LINES = {
    ("SQLSERVER", "ct"): {"sequence": "version (20 digits)", "lsn": None, "seqNum": "base64 of 10 zero bytes",
                          "delete": "keys", "create": "REPLACE", "net": True, "timestamp": "ms"},
    ("SQLSERVER", "cdc"): {"sequence": "~v00001-<LSN, 20 upper-case hex>-<n, 20 digits>",
                           "lsn": "base64 of the 10-byte LSN", "seqNum": "base64 of the 10-byte LSN",
                           "delete": "row", "create": "INSERT", "net": False, "timestamp": "ms"},
    ("POSTGRESQL", "cdc"): {"sequence": "<LSN high 32 bits, 8 upper-case hex>/<low 32 bits, 8 upper-case hex>-"
                                        "<ordinal, 19 digits>", "lsn": None, "seqNum": None,
                            "delete": "keys", "create": "INSERT", "net": False, "timestamp": "ms"},
    ("MYSQL", "cdc"): {"sequence": "binlog.<file, 6 digits>-<pos, 20 digits>-<row, 20 digits>", "lsn": None,
                       "seqNum": None, "delete": "keys", "create": "INSERT", "net": False, "timestamp": "s"},
    ("ORACLE", "cdc"): {"sequence": "v0003-<SCN, 16 hex>-<seq, 16 hex>", "lsn": "base64 of the SCN's decimal text",
                        "seqNum": "base64 of seq's decimal text", "delete": "row", "create": "INSERT", "net": False,
                        "timestamp": "s", "updated_columns": True},
}
GATEWAY_D = {"INSERT": 101, "DELETE": 102, "UPDATE": 103, "REPLACE": 122}   # a change line's d by its operation

# Beyond a change line, by engine (every capture), as the same gateways wrote them: the table and column id grammar
# (num: T_<prefix>_<database number>_<object number>, a column's C_<its table's body>_<column number>, SQL Server and
# PostgreSQL; md5: T_<md5>, C_<md5>, lower-case hex, MySQL; MD5: T_<MD5>_<container>_<MD5>, a column's
# C_<its table's body>_<MD5>, upper-case hex, Oracle), how the source names a table and its columns (upper: Oracle's
# dictionary, LFCDDEMO.INTPK, PK), and a snapshot row's __sequence (SQL Server's: '', CT and CDC; the others: not
# recorded yet, the cursor at the snapshot assumed). For every engine: a keyless table's update is a DELETE of the old
# row and an INSERT of the new at one cursor (dtix), and its schema file's primaryKey is every column, named
# <table>_pk; a snapshot is snapshot/<table id>/<jobRequestTimestamp>/part-*.parquet of the columns by id (typed),
# __sequence and __operation (INSERT), with metadata/snapshot/table_tokens/<table id>.json (jobRequestTimestamp,
# schemaVersion, startCursor, endCursor, state FINISHED).
GATEWAY_ENGINE = {
    "SQLSERVER": {"ids": "num", "names": "as is", "snapshot_sequence": ""},
    "POSTGRESQL": {"ids": "num", "names": "as is", "snapshot_sequence": "cursor"},
    "MYSQL": {"ids": "md5", "names": "as is", "snapshot_sequence": "cursor"},
    "ORACLE": {"ids": "MD5", "names": "upper", "snapshot_sequence": "cursor"},
}

# Debezium's heartbeat rows (heartbeat.interval.ms set), as the samples hold them: destination
# __debezium-heartbeat.<topic prefix>, operation change, key {serverName}, value {ts_ms}; Oracle's run recorded none
DEBEZIUM_HEARTBEAT = ("SQLSERVER", "POSTGRESQL", "MYSQL")

# Debezium's source block by connector besides the position's own fields (Spec.position's), as tests/samples/debezium
# holds them: what synth_sql.Spec.engine writes there
DEBEZIUM_SOURCE = {
    "SQLSERVER": ("connector sqlserver", "name", "db", "schema", "table", "snapshot", "version", "sequence (null)",
                  "event_serial_no", "ts_ms", "ts_us", "ts_ns"),
    "POSTGRESQL": ("connector postgresql", "name", "db", "schema", "table", "snapshot", "version",
                   "sequence ([commit lsn, lsn] as text)", "txId", "xmin, origin, origin_lsn (null)", "ts_ms", "ts_us",
                   "ts_ns"),
    "MYSQL": ("connector mysql", "name", "db", "table (no schema)", "snapshot", "version", "sequence (null)",
              "server_id", "thread", "gtid, query (null)", "ts_ms", "ts_us", "ts_ns"),
    "ORACLE": ("connector oracle", "name", "db", "schema", "table", "snapshot", "version", "sequence (null)",
               "commit_scn, start_scn (text)", "row_id", "ssn", "txId (hex text)", "txSeq", "user_name", "redo_thread",
               "redo_sql, lcr_position (null)", "commit_ts_ms, start_ts_ms", "ts_ms", "ts_us", "ts_ns"),
}

CHANGEFEED = {"sample": "object_store/changefeed_orders.ndjson", "position": "hlc",
              "event": "after (the row; null for a delete), key (an array, key order), updated (<wall ns>.<logical>)",
              "resolved": "<time>.RESOLVED files: {resolved: <hlc>}, every change up to it arrived",
              "formats": "object_store/changefeed_formats.json"}

KAFKA_CONNECT = {"sample": None, "note": "Kafka Connect into Zerobus's Kafka endpoint (zerobus-debezium-test's "
                                         "SINK=kafka): the same row as Debezium Server's (its Envelope transform), "
                                         "idempotency_key and source_position the connector's source offset as JSON; "
                                         "YugabyteDB's own connector sends no ts_ns (ordered by source.lsn). The shell's "
                                         "older layout (destination, value) is read by its silver only; not recorded"}
