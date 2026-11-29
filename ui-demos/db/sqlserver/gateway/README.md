# SQL Server, standard CDC (gateway + ingestion pipeline)

| Setting | Value |
|---|---|
| Workspace | an AWS field demo workspace |
| Connection | the same SQL Server connection as integrated CDC ([../cdc/README.md](../cdc/README.md)) |
| Source | schema `lfcddemo`: `intpk` (primary key `pk`) and `dtix` (no key) |
| Names | gateway `janedoe_lfcddemo_azure_sqlserver_gw_<epoch>`, ingestion pipeline (applier) `..._ap_<epoch>`, schema, staging, and job `..._<epoch>` |
| Compute | serverless for both (the gateway switched by the script, see below) |

Captured with `python -m lfc_ui.wizard sqlserver --mode gateway --launch`.

## Captured runs

- **Committed: [`runs/robertlee_lfcddemo_azure_sqlserver_1792373323/png/`](runs/robertlee_lfcddemo_azure_sqlserver_1792373323/png/)** (2026-10-18, masked in the page): update Completed (timings: internal notes).
- **2026-10-18, `<name>_1792370583`:** the applier's update completed in under a minute; the last two screenshots are the applier's completed graph (with the gateway's status, Running) and the gateway itself, running. `intpk` and `dtix` loaded, `dtix` deduplicated as with integrated CDC (counts: internal notes). Job, applier, and gateway deleted afterwards.

## What the wizard does (seen 2026-10-18)

- **Ingestion setup:** Change data capture, then Advanced settings → Pipeline mode **Gateway + ingestion pipeline connector**. The form then has a separate *Ingestion gateway configuration*: Gateway name and its own staging location. **The Serverless/Classic choice disappears**, and the new schema isn't selected for you in either schema box: pick it in both. **Create pipelines and continue** creates both pipelines; the gateway starts at once, and runs continuously.
- **The gateway is created on classic compute** (`serverless` unset, waiting for a classic cluster). The script sets `serverless: true` on it right away through the API (the same as editing its YAML); it restarts on serverless.
- Source, Destination, Database setup (Validate: the same 2 warnings), and Schedules are as for integrated CDC; the hourly job is named after the applier, rename it to the schema's name.
- **The applier's run is short** (much shorter than integrated CDC's run; timings: internal notes): the gateway does the reading. Its page shows an *Ingestion gateway* panel with the gateway's status and a link that **opens the gateway in a new tab**.
- **Clean up promptly:** the gateway bills until it's stopped. Deleting it stops it.
