# Calibrate statement size and sessions

Each engine and version has its own best statement size (rows per `INSERT ... SELECT`) and its own point where more sessions stop helping, and bulk inserts can flood the disk. **Before a big load (about 100M rows or more), measure both on the actual server**, then use the winners for the whole load. For smaller loads, start from the measured defaults below.

## Measured (4 vCPUs, Podman VM, local NVMe, 12 columns, `order=random`, `data=scramble`)

The rates and the iowait and utilisation figures behind these choices are in internal notes. The winners, and what limited each engine:

| Engine | Best rows per statement | Best sessions | Bottleneck |
|---|---|---|---|
| PostgreSQL 16 | **1M–2M** (larger statements dip slightly past that) | **4** (8 was clearly slower) | CPU: run queue ≈ CPUs, disk not the limit. One core per INSERT |
| MySQL 8.4 | **100k** (smaller statements were slower; larger ones slowed as the table grew) | **1–2** (more sessions gained nothing and cost more disk wait) | Disk: iowait rose with sessions and with statement size |

**MySQL slows down as the table grows**: statements that ran at a steady rate while the table was small slowed once the table and its random-order key index outgrew the buffer pool. Calibrate with a table near the size the load will reach, not an empty one.

## What to watch while it runs

| Signal | Where | Healthy | Too much |
|---|---|---|---|
| Run queue `r` | `vmstat 1` (first column) | About the number of CPUs | Well above the CPUs: more sessions only queue |
| iowait `wa` | `vmstat 1` | Under about 20% | Rising with each added session: the disk is the limit |
| Disk await | `/proc/diskstats`: Δ(read ms + write ms) ÷ Δ(reads + writes) | Steady, low single-digit ms | Climbing: the device queue is full |
| Disk util | `/proc/diskstats`: Δ(io ms) ÷ 10 per second | Under about 80% | Near 100%: saturated |

Fedora CoreOS (the `podman machine` VM) has no `iostat`, so the script reads `/proc/diskstats` directly. Stop adding sessions at the first count that doesn't raise rows/s, and drop back one if `r` or await jumped there.

## Run it

Inside the database's VM (`podman machine ssh`, the Lima VM, or the cloud VM), with the engine's cast and insert planners from [postgres.md](postgres.md) or [mysql.md](mysql.md) in `/tmp` as `pg-cast.sql` / `pg-plan-insert.sql` or `my-cast.sql` / `my-plan-insert.sql`, a `cal` schema (database) of 8 tables made with `make-dataset`, and a seed table at least as large as the biggest statement size. Containers are named `dg-pg` and `dg-my`; change `SQL=` for others.

Copy [`scripts/calib.py`](../scripts/calib.py) and the engine's planner directory to the VM, then (with `DIR` set to it):

```bash
sudo DIR=/tmp/postgres python3 /tmp/calib.py pg size                                     # Postgres: 250k ... 4M rows per statement
sudo DIR=/tmp/mysql SIZES="25000 50000 100000 250000" TOTAL=1000000 python3 /tmp/calib.py my size   # MySQL: start small
sudo DIR=/tmp/postgres B=1000000 PER=2000000 python3 /tmp/calib.py pg sessions           # then sessions at the winning size
sudo DIR=/tmp/mysql B=100000 PER=1000000 python3 /tmp/calib.py my sessions
```

`DEV` is the data disk's name in `/proc/diskstats` (`vda` in `podman machine`; `sdc` or `nvme1n1` on a cloud VM: check `lsblk`).

**Run the sweeps in the background and check them early** (**watch-progress**): look at the first statement within a minute, and stop a sweep as soon as its points have decided the answer. If each larger size is slower than the last, the larger sizes won't win; sweep smaller ones instead.
