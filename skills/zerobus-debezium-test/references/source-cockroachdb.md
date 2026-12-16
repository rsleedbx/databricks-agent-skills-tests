# CockroachDB as a source

The source's side for either route ([workspace.md](workspace.md) is the workspace's side). A deployment has its
database already; a test makes one.

## A database of yours

1. **Rangefeeds on** (the changefeed needs them): `SET CLUSTER SETTING kv.rangefeed.enabled = true;` as an admin.
   `--capture` does it for you.
2. **A login for Debezium and the snapshot**, with `SELECT` and `CHANGEFEED` on the tables:
   `GRANT SELECT, CHANGEFEED ON TABLE <db>.<schema>.* TO <user>;`. `--capture` grants them on the run's tables to the
   route's login; without them CockroachDB refuses Debezium's changefeed, and Debezium Server retries forever with
   nothing sent (seen with a model in a schema of its own, which `lfc_user`'s grants on `public` don't cover).
3. **A UC connection of type POSTGRESQL** to it (CockroachDB speaks PostgreSQL's protocol): the snapshot reads through
   it, qbc with Lakeflow Connect's PostgreSQL query-based connector and remote_query on the warehouse. Each table's
   primary key and size are read through it too (`remote_schema`, the introspection), so `--keys` isn't needed.
4. **Before images**: the routes ask the changefeed for them (`include.diff`), so a table without a key is kept by
   its whole row.

Run a route with `--engine cockroachdb --database <db> --source-schema public --tables <t1,t2,...> --connection
<conn>`, and, for the source's login, `--host`, `--port`, `--user` and `--password-file`.

**CockroachDB's own changefeed (`run_cdf`), no object storage.** No Debezium and no Zerobus: one changefeed a table
(`format = 'json', updated, diff, resolved`, from a cursor, no initial scan) writes JSON files into a folder on the
database's host (`nodelocal://self/<folder>`, a slot's `files` folder), and this machine copies each new file into the
route's Volume (lfc-source-contract's `relay`) and lands each pass's files into the route's change log in one COPY INTO
(`land.changefeeds`). The snapshot comes the same way by default: each table's `EXPORT INTO PARQUET ... AS OF SYSTEM
TIME <cursor>` (numeric and time as text, `crdb_export`), copied and read as files; every table's snapshot position is
the cursor. `--snap remote_query` or `qbc` reads it through the connection instead. A round reads each table up to the
oldest table's newest RESOLVED mark (every table's changes up to it are in), and the route is caught up when that mark
is at most `--max-lag-s` old. For a workspace that can reach the host's object storage, a changefeed straight into a
bucket and Auto Loader need no copy through this machine; this route is for a workspace or a test without one.

```bash
python -m zerobus_debezium.run_cdf --profile <p> --schema <s> --engine cockroachdb --slot-host <vm> --slot-name <slot> \
  --database <db> --source-schema <schema> --tables <t1,t2,...> --connection <conn> --capture --verify --dashboard
```

**Table sizes.** The introspection reads each table's live bytes from its own span
(`crdb_internal.tenant_span_stats` over `crdb_internal.table_span`). `SHOW RANGES` doesn't do: a small database's
tables share ranges, and a range's bytes went to the table it starts in (a 1-row table got 157 MB, a 1.2M-row one 0).

## A test database

The slot databases on a source VM (**lfc-source-cloud-vm**'s `lfc-slot`): `lfc-slot up cockroachdb <name>` gives a
login (`--slot-host`, `--slot-name`); TPC-C from CockroachDB itself:

```bash
cockroach workload init tpcc --warehouses=1 'postgresql://root@localhost:26257?sslmode=disable'   # in the slot's container
```

Its TPC-C is CockroachDB's: warehouse 0, `history` keyed by a UUID `rowid`, composite foreign keys. `model-sql.py`'s
rounds don't fit it (they insert `zz1` into a UUID key and pick parents without the foreign keys a connection's schema
doesn't carry): drive it with `cockroach workload run tpcc`, which never writes `item` (touch one row first, so every
table has a change to land).

The three routes on it at once (`run_in_vm`, `run_in_ws`, `run_cdf`), and the comparison:

```bash
cd skills/zerobus-debezium-test/scripts
python -m zerobus_debezium.compare_routes --profile <p> --base <base> --engine cockroachdb --vm-ip <host> \
  --slot-host <vm> --slot-name <slot> --database tpcc --source-schema public \
  --tables customer,district,history,item,new_order,order,order_line,stock,warehouse --connection <conn> \
  --zb-client-id <application id> --zb-secret-file <0600 file> --scope <scope> \
  --notebook /Users/<me>/debezium-server-zerobus --package <archive> --owner <you> --routes vm,ws,cdf \
  --workload cockroach-tpcc --duration 2m [--rate 20] [--cleanup]
```

## What was tested (2026-12-15, an Azure classic workspace)

All three routes since (`run_cdf` included, `statschema:` models and `crdb:TPC-C` under load), each with its
workload: [the CockroachDB page's Tested table](../../../docs/database-connect/cockroachdb/README.md#6-tested), and
how to run them yourself there (section 5).

| What | Result |
|---|---|
| Both Debezium routes, `crdb:TPC-C` at 20 transactions a second | every claim passed; all 9 tables equal to the source |
| Both Debezium routes, `crdb:TPC-C` at full rate | run_in_vm equal to the source; run_in_ws equal once it had sent everything |
| The snapshot by size | qbc for `order_line` and `stock` (over 30 MB in the test), remote_query for the 7 others; the pipelines' flows COMPLETED |
| The harness (`zerobus_debezium.vm`), on the same code | shop 58/0; statschema:TPC-B 71/0, statschema:TPC-C 136/0, statschema:TPC-H 128/0, statschema:TPC-DS 336/0, statschema:TPC-E 453/0, statschema:TPC-DI 266/0 (PASS/FAIL) |

What the TPC models found on CockroachDB, each fixed where it applies to every source:

| Found | Fix |
|---|---|
| A dropped column stays in every event as JSON `null` (Debezium's CockroachDB connector), so the events can't tell it from a column set to null | silver takes a drop from the source's schema, read through the connection each round (`silver.drift_statements`' `source_columns`) |
| TPC-E has `holding` and `holding_history`: silver's history table of `holding` took the other's name | silver's SCD type 2 tables are `<table>__history` |
| `EXPORT INTO PARQUET` writes a `TIME` column as `INT64 TIME(MICROS)`, which `read_files` refuses | the export casts `TIME` to text (as `numeric`) |
| An `ALTER` runs as a background schema-change job | rounds 4 and 5 wait for it (`SHOW JOBS`) |

The harness's own worked example, with its commands: [cockroachdb-azure-workspace.md](cockroachdb-azure-workspace.md).
