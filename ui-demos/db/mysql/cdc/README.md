# MySQL, integrated CDC

| Setting | Value |
|---|---|
| Workspace | an AWS field demo workspace |
| Connection | an existing MySQL connection to an Azure Database for MySQL Flexible Server (binlog on, `ROW`, `FULL` row image, GTID off) |
| Source | database `lfcddemo`: `intpk` (primary key `pk`) and `dtix` (no key), 10 rows each, no writes during the run |
| Pipeline, schema, job | `janedoe_lfcddemo_azure_mysql_<epoch>`, in the default catalog |
| Compute | serverless (the wizard defaults CDC to Classic) |

Captured with `python -m lfc_ui.wizard mysql --mode cdc --launch` (it stops the update after `--max-wait`, 10 minutes by default, once Running).

## Captured runs

- **Committed: [`runs/robertlee_lfcddemo_azure_mysql_1792373882/png/`](runs/robertlee_lfcddemo_azure_mysql_1792373882/png/)** (2026-10-18, masked in the page): update Stopped by hand once Running (timings: internal notes).
- **2026-10-18, `<name>_1792368468`:** the last step the graph while the update was still running; stopped by the wait limit. `intpk` and `dtix` rows were all loaded (counts: internal notes). Job and pipeline deleted afterwards.

## What the wizard does (seen 2026-10-18)

The same as SQL Server integrated CDC ([../../sqlserver/cdc/README.md](../../sqlserver/cdc/README.md)), with these differences:

- **Database setup validation can take a few minutes** ("Validating pipeline configuration"); the database is shown as `default_catalog`.
- **The update doesn't end on an idle source**: smart closure waits for the change lag to converge, and with no writes it can't. After the wait limit the run status still read "Setting up tables" although both tables had rows. Earlier tests ran far longer; stop it after a set time.
- **`dtix` is deduplicated** (SCD type 1 without a key; `APPEND_ONLY` is refused for CDC), as on SQL Server.
