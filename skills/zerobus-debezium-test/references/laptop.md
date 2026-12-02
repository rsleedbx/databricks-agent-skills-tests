# The laptop route

Many users can't create object storage (an S3 bucket, an Azure storage account), can't get the Databricks permissions that reach it (a storage credential, an external location), or can't create service principals. They can still run the whole test:

| Piece | On a cloud VM (above) | On the laptop |
|---|---|---|
| Source and Debezium | Podman on a VM over SSH (`--vm-ip`) | Podman in a local Lima VM (`--lima <instance>`). Images and the Zerobus native library exist for arm64 |
| Change log | Zerobus | Zerobus, the same. Zerobus authenticates only with a service principal's OAuth secret, and Debezium's sink takes only `client.id` and `client.secret`. So someone who can create one makes it once and hands over its application ID and secret: `--sp-client-id` and `--sp-secret-file` (a 0600 file). The run then creates no service principal, and keeps it at the end; as the owner of `cdc_log`, you grant it `SELECT` and `MODIFY` |
| Snapshot | `databricks fs cp` into a Volume | The same: dumped on the laptop, then `databricks fs cp` into a **managed** Volume. A managed Volume uses the catalog's own storage, so it needs no storage credential or external location: only `CREATE SCHEMA` (or a schema you own) in a catalog you can use |
| Schema | `remote_query` through a UC connection (serverless must reach the database) | **Through the Volume too** (`--schema-via volume`, the default with `--lima`; `--snap files` with it). CockroachDB's information_schema, read on the host, becomes statschema's canonical `schema.yaml` and goes to `<volume>/_schema/schema.yaml`, with a copy as at T, `schema-at-T.yaml` |
| Silver | lfc-log-silver's rounds | The same |

Passed every claim on 2026-10-20 (a Lima VM `<lima-vm>`, Ubuntu 25.10 arm64, Podman 5.4.2) on the shell route, the same claims as on the VM (run ids and counts: internal notes), and again through `zerobus_debezium.vm --lima` on CockroachDB (58 PASS, 0 FAIL). The schema changes in rounds 4 and 5 went through a new `schema.yaml` in the Volume and a rebuild.

`--schema-via volume` reads CockroachDB's schema on the host only, so far (Db2 and Informix take the model; the others' come through the connection). The shell route dumped CockroachDB's DDL through **lfc-source-statschema**'s `ddl-to-schema.py` instead, which needed `ASC`, `DESC` and `:::<type>` removed from `SHOW CREATE ALL TABLES` first (sqlglot's postgres dialect rejects them).
