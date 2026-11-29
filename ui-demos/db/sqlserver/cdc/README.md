# SQL Server, integrated CDC

| Setting | Value |
|---|---|
| Workspace | an AWS field demo workspace |
| Connection | an existing SQL Server connection to an Azure SQL Database (database CDC and change tracking on; `dtix` has CDC, `intpk` change tracking) |
| Source | schema `lfcddemo`: `intpk` (primary key `pk`) and `dtix` (no key) |
| Pipeline, schema, job | `janedoe_lfcddemo_azure_sqlserver_<epoch>`, in the default catalog; the staging volume goes in the same schema |
| Compute | serverless (the wizard defaults CDC to Classic) |

Captured with `python -m lfc_ui.wizard sqlserver --mode cdc --launch`.

## Captured runs

- **Committed: [`runs/robertlee_lfcddemo_azure_sqlserver_1792374946/png/`](runs/robertlee_lfcddemo_azure_sqlserver_1792374946/png/)** (2026-10-18, masked in the page): the update was stopped before smart closure ended it (step counts: internal notes).
- **2026-10-18, `<name>_1792366433`:** then the update ran to Completed. `intpk` rows were all loaded and `dtix` was deduplicated (counts: internal notes; see below). Job and pipeline deleted afterwards.

## What the wizard does (seen 2026-10-18)

- **Ingestion setup:** pick **Change data capture**, then **Serverless** (Classic is the default for CDC). Advanced settings has **Pipeline mode**: *Integrated CDC connector* (Recommended, the default) or *Gateway + ingestion pipeline connector*. The staging location fills in with the event log's schema.
- **Source:** the connection's database is listed directly (no database name to type); the schema list is long and virtualized, so scroll to `lfcddemo`. Per table there's nothing to pick: keys and order come from the source. Options: History tracking (Off = SCD type 1), Sequence by, Auto full refresh.
- **Database setup** (new step): **Validate** checks the source. Here it gave 2 warnings: the database's Lakeflow utility and DDL-support objects are version 1.5 and 1.7 is expected, and change-tracking DDL objects that aren't needed. "Complete configuration" shows the scripts to run on the source (it runs nothing). Warnings don't block Next; ingestion worked without the upgrade.
- **Schedules:** Pipeline schedule *Continuous* or *Schedule*; the hourly job `<name> job` already exists (rename it). **Save and run pipeline**.
- **A keyless table is deduplicated.** `dtix` has one column and no key: SCD type 1 keeps one row per distinct row, a fraction of the source's rows (counts: internal notes; its distinct `dt` values). `APPEND_ONLY` isn't allowed for CDC: "APPEND_ONLY can only be used for incremental ingestion of query based connector. The cursor_columns must be set in such cases."
- **The update keeps running well after a small snapshot is done:** smart closure ends it once the change lag converges, not when the snapshot finishes. Wait for it, or stop it, rather than reading a long update as a stuck one.
