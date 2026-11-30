# CockroachDB's snapshot straight to cloud storage (`--snap object_store`)

`python -m zerobus_debezium.vm --snap object_store` has CockroachDB write the snapshot (`EXPORT INTO PARQUET ... AS OF SYSTEM TIME`) to a bucket, and Databricks reads it there through an external volume. Nothing is copied off the VM, and no Volume upload happens. The default, `--snap files`, exports on the node and uploads the files to a managed Volume.

**Status:** run live up to the volume (2026-11-30, Azure): the external connection from the file and the export wrote `<dir>/<run schema>/<table>/<source>/*.parquet` to an ADLS account (`AZURE_ACCOUNT_KEY` in the URI), and the files read back as of T. The external volume step hasn't run: it needs an external location over the folder, which an FEVM workspace's users can't make (no `CREATE STORAGE CREDENTIAL`, or the storage is in another tenant). CockroachDB takes no SAS token: an account key, a service principal or `AUTH=implicit`. `lfc_change_source.snapshot` records it as built, and the audit table in `docs/design-audit.md` shows it.

## What it needs

1. **Databricks:** a UC external location over the bucket folder (a storage credential and the location: [external locations](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/)). The run's user needs `CREATE EXTERNAL VOLUME` on it.
2. **The source:** a file on the VM, mode 0600, holding one line: the same folder as CockroachDB names it, with a credential that can write there ([CockroachDB cloud storage URIs](https://docs.cockroachlabs.com/docs/stable/use-cloud-storage)):

   | Cloud | The file (`--snap-store-file`) | `--snap-location` |
   |---|---|---|
   | Azure | `azure-blob://<container>/<dir>?AUTH=specified&AZURE_ACCOUNT_NAME=<account>&AZURE_CLIENT_ID=<id>&AZURE_CLIENT_SECRET=<secret>&AZURE_TENANT_ID=<tenant>` | `abfss://<container>@<account>.dfs.core.windows.net/<dir>` |
   | AWS | `s3://<bucket>/<dir>?AWS_ACCESS_KEY_ID=<id>&AWS_SECRET_ACCESS_KEY=<key>` | `s3://<bucket>/<dir>` |
   | GCP | `gs://<bucket>/<dir>?AUTH=specified&CREDENTIALS=<base64 of the key's JSON>` | `gs://<bucket>/<dir>` |

```bash
python -m zerobus_debezium.vm --profile <p> --catalog <c> --vm-ip <vm> --engine cockroachdb --silver merge \
  --snap object_store --snap-store-file /home/<vm user>/snap.uri \
  --snap-location abfss://<container>@<account>.dfs.core.windows.net/<dir>
```

## What the run does

- **On the VM:** it makes the source's external connection `lfc_snap` from the file. The URI goes from the file into `cockroach sql` on stdin, so it never appears on a command line or leaves the VM. An error from the database is shown with each URI cut at its `?`.
- **The export:** each table goes to `external://lfc_snap/<run schema>/<table>/<source>/`, the layout silver reads.
- **In Databricks:** the run makes an external volume over `<snap-location>/<run schema>` and counts the Parquet files there against the tables that have rows. A mismatch fails `snapshot-in-volume`; check first that the file and `--snap-location` name the same folder. The snapshot contract is then built from the volume, as with `--snap files`.
- **Cleanup:** the run deletes the volume's files through the Files API, then drops the schemas. On ADLS (hierarchical namespace) the emptied `<dir>/<run schema>/` folder stays. If the run stops after the export but before the volume is made, its files stay in `<dir>/<run schema>/` and the log says so. `--cleanup <epoch>` needs the run's own `--snap` flags to find them.
