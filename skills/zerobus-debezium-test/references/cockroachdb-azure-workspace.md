# CockroachDB on an Azure VM into a new Azure classic workspace

How to repeat the 2026-12-15 runs. CockroachDB runs on an Azure VM, and Debezium Server (the CockroachDB connector, a
sinkless changefeed) writes to a Zerobus bronze `cdc_log`. Silver is kept by MERGE on the warehouse, over five rounds
with a checkpoint and a log trim. Each run is one `python -m zerobus_debezium.vm` command.

| Run | Options | Result (2026-12-15) |
|---|---|---|
| shop model | (the defaults) | 58 PASS / 0 FAIL, 11.3 min |
| TPC-C | `--model tpcc` | 136 PASS / 0 FAIL, 15 min |

## 1. A workspace you own

`vm.py` creates its own Zerobus service principal, and that needs workspace admin. On a workspace where you aren't an
admin, the run stops with `PermissionDenied` at `POST .../ServicePrincipals`. Either use a workspace you own, or pass
an existing principal with `--sp-client-id` and `--sp-secret-file`.

These runs used a new Azure classic workspace in the VM's region (centralus), made from FEVM's
`azure_sandbox_classic` template. Log in to it under a profile of your choice:

```bash
databricks auth login --host <workspace-url> --profile <cli-profile>
```

If the login says the address is already in use, another program holds localhost:8020, the port the OAuth callback
needs. Stop that program for the login, then start it again.

The run writes to the workspace's default catalog unless you pass `--catalog`. If the workspace has no default
catalog, or its default is one a pipeline can't write to (`system`, `hive_metastore`, `samples`), the run stops before
it creates anything and asks for `--catalog`.

## 2. The VM

You need a VM with Podman from **lfc-source-cloud-vm**. Accept its host key once on each laptop:

```bash
ssh -o StrictHostKeyChecking=accept-new -i ~/.ssh/lfc_test_rsa azureuser@<vm-ip> true
```

## 3. Run

```bash
cd skills/zerobus-debezium-test/scripts

# the shop model
~/.venvs/lfc/bin/python -m zerobus_debezium.vm --profile <cli-profile> --vm-ip <vm-ip> \
  --engine cockroachdb --silver merge --out /tmp/crdb-shop.md > /tmp/crdb-shop.log 2>&1

# TPC-C (statschema's schemas/tpcc.yaml)
~/.venvs/lfc/bin/python -m zerobus_debezium.vm --profile <cli-profile> --vm-ip <vm-ip> \
  --engine cockroachdb --silver merge --model tpcc --out /tmp/crdb-tpcc.md > /tmp/crdb-tpcc.log 2>&1

grep -c '| PASS |' /tmp/crdb-tpcc.md; grep '| FAIL |' /tmp/crdb-tpcc.md
```

Each run creates its own CockroachDB and Debezium Server containers on the VM, plus a schema, a UC connection and a
service principal, and it removes them at the end. The log's last line says so: `cleanup: containers left 0; principal
deleted; connection and schema(s) dropped`. A run that stopped early prints its epoch. To remove what it left, run the
same command with `--cleanup <epoch>` added.

## TPC-C's keyless `history` table

TPC-C's `history` table has no key, and silver detects that by itself (`silver.keyed` → `lfc_change_source.by_row.keyed`):
- **no key, and the log has before images** (`--snap remote_query` or `qbc` turns on `--before`): the table is kept
  with `ByRow`, which uses the whole row as the key, by MERGE.
- **no key and no before images** (the default `--snap files`): the table is append-only, and each insert event is
  appended.

Round 3 kills and restarts Debezium, and the restart replays changes under new positions (CockroachDB's position is
`ts_ns`, the time the producer sent the event). The run reports them as `retry-bronze: ... change contents seen more
than once: 22`. `CdcLog.inserts_sql` drops a replay, meaning an insert whose same event came earlier within
`replays_ns`, the same way `history.unreplayed` does for keyed tables. That way the append-only path counts each insert
once.

The trade-offs:
- `ByRow` is a set: rows the source holds twice are one row in silver.
- In the append path, a real insert of the identical row within the replay window counts as a replay.

## What tripped the runs

| Symptom | Cause | Fix |
|---|---|---|
| `fill of shop1 failed`: pip timed out on a PyPI proxy | the caller's `PIP_INDEX_URL` was passed to the datagen container on a cloud VM, which can't reach the proxy | only a Lima VM gets it (#251) |
| `PermissionDenied` at `POST .../ServicePrincipals` | `vm.py` creates its own Zerobus principal, which needs workspace admin | a workspace you own, or `--sp-client-id` and `--sp-secret-file` |
| `silver-history-*` failed from round 3 on (130/6) | append-only `history` appended the restart's replayed inserts | inserts within `replays_ns` count once (#252) |
| the OAuth login says the address is already in use | another program holds localhost:8020 | stop it for the login |
