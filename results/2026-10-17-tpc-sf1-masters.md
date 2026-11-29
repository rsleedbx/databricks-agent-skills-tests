# 2026-10-17: TPC SF 1 masters, four engines, three hosts (baseline timings)

All six TPC workloads (B, C, H, DS, E, DI) at scale factor 1, built as reusable masters by `lfc-source-cloud-vm` [`scripts/tpc-master.sh`](../skills/lfc-source-cloud-vm/scripts/tpc-master.sh) on PostgreSQL 16, MySQL 8.4, SQL Server 2022 and Oracle 23ai Free. Every row is generated inside the database with `INSERT ... SELECT` over the engine's own row generator (Postgres `generate_series`, MySQL a seed table filled by doubling, SQL Server `GENERATE_SERIES`, Oracle `CONNECT BY LEVEL`): only SQL text crosses the network. Every table of every master reached its target (109,712,237 rows in 95 tables per engine, the spec total), with every foreign key enforced, **except Oracle's TPC-DI**: `DimTime` was never created (a `TIME` column from `ddl.py`, which Oracle rejects), found on 2026-10-17 when the AWS masters were read back ([AWS end to end](2026-10-17-aws-two-workspaces.md)). Fixed in `ddl.py` and rebuilt in the AWS master; the Azure master still needs the same rebuild. Records: `results/runs/2026-10-17-tpc-sf1-masters.jsonl`.

Fill times per workload and host are the baseline for how long a load should take: measured results, internal notes. A build far slower than that baseline is disk-bound or starved (see [disk-io-limits.md](../skills/lfc-source-cloud-vm/references/disk-io-limits.md)).

## Hosts

| Host | CPU / RAM | Data disk | Notes |
|---|---|---|---|
| Laptop: MacBook (Apple Silicon), Lima VZ VM, rootful Podman | 4 vCPU / 10 GiB | virtio disk on APFS | fio 4k and sequential numbers: measured results, internal notes |
| AWS m6i.xlarge | 4 vCPU / 16 GB | gp3 128 GiB, default 3,000 IOPS / 125 MB/s | fio: measured results, internal notes |
| Azure Standard_D4s_v5 | 4 vCPU / 16 GB | Premium SSD P10 128 GiB, 500 IOPS / 100 MB/s | fio read a burst-credit figure after the builds, far above the baseline (measured results, internal notes); the builds themselves ran at the baseline write rate |

SQL Server runs as x86_64 under Rosetta on the laptop; Oracle Free uses at most 2 CPUs everywhere. Oracle's TPC-E is a master of its own (Oracle Free's 12 GB user-data limit is in its docs).

## Masters on disk

| Master | Workloads | Size (laptop / AWS / Azure in JuiceFS) |
|---|---|---|
| `postgres16-tpc-sf1` | all six | measured results, internal notes (after `pg_resetwal`) |
| `mysql84-tpc-sf1` | all six | measured results, internal notes |
| `mssql2022-tpc-sf1` | all six | measured results, internal notes |
| `oracle23ai-tpc-sf1` | B, C, H, DS, DI | measured results, internal notes |
| `oracle23ai-tpce-sf1` | E | measured results, internal notes |

## What the numbers say

- **The disk decides MySQL and Oracle; SQL Server and Postgres barely notice.** Postgres (`fsync=off`) and SQL Server (`SIMPLE` recovery, `TABLOCK`) took about the same time on all three hosts. MySQL and Oracle write much more per row, and on the Azure P10 they took several times as long as on the laptop.
- **The Azure P10 was faster in short tests than in this run.** Its burst credits gave higher write rates in earlier, shorter tests; after hours of builds it stayed at its baseline. An Oracle TPC-H fill took longer in this run than in a short test.
- **The laptop is the fastest host for these loads**, though its writes are only at gp3's level: reads are far faster, and the CPUs are faster. SQL Server under Rosetta was within a modest margin of native x86_64.
- **Oracle Free's 2-CPU cap dominates TPC-E** (80M rows): it takes hours on every host, against minutes to about an hour for the other engines.
- **A short benchmark on a burstable disk predicts the wrong time.** `fio` on the Azure P10 right after the builds read burst-level IOPS and throughput, because the light Postgres rebuild had let the credits refill; the long builds before it ran at the baseline. On Azure Premium SSD v1, judge from the disk's baseline, not from a 30-second test. The masters on Azure are in JuiceFS (Blob); on AWS, on the VM's gp3 volume (no instance profile for S3 yet).

## What broke, and the fixes

| Problem | Fix |
|---|---|
| TPC-E `daily_market`: duplicate keys at SF 1 on every engine | `shape.py`: a date or timestamp key counts the values in its rule's range (1,826 trading days); it took one day per row and ran past 9999-12-31 |
| Postgres with `generate_series`: `integer out of range` | the Postgres planner casts the series to `bigint` (the seed table's column already was) |
| Oracle TPC-E: SQL\*Plus asked `Enter value for defense:` | `fill.sh` runs Oracle statements with `SET DEFINE OFF` (a value list holds `& defense`) |
| The build hung on a container that had exited (SELinux in the Lima VM denied its data directory) | `tpc-master.sh` mounts with `:Z` and checks the container is still running while it waits |
| On the cloud VMs, stopping a unit left its `podman exec` sessions running and holding locks | watch-progress documents it: end them in the database |
