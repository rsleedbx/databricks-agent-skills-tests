# MySQL, standard CDC (gateway + ingestion pipeline)

| Setting | Value |
|---|---|
| Workspace | an AWS field demo workspace |
| Connection | the same MySQL connection as integrated CDC ([../cdc/README.md](../cdc/README.md)) |
| Source | database `lfcddemo`: `intpk` (primary key `pk`) and `dtix` (no key), 10 rows each |
| Names | gateway `janedoe_lfcddemo_azure_mysql_gw_<epoch>`, applier `..._ap_<epoch>`, schema, staging, and job `..._<epoch>` |
| Compute | serverless for both (the gateway switched by the script) |

Captured with `python -m lfc_ui.wizard mysql --mode gateway --launch`. The wizard is the same as for SQL Server standard CDC ([../../sqlserver/gateway/README.md](../../sqlserver/gateway/README.md)).

## Captured runs

- **Committed: [`runs/robertlee_lfcddemo_azure_mysql_1792373613/png/`](runs/robertlee_lfcddemo_azure_mysql_1792373613/png/)** (2026-10-18, masked in the page): update Completed (timings: internal notes).
- **2026-10-18, `<name>_1792370956`:** the applier's update completed in under a minute (timings: internal notes), then the gateway was captured running. Unlike integrated CDC on this idle source (still running after 10 minutes), the applier ends on its own: the gateway does the reading. Job, applier, and gateway deleted afterwards.
