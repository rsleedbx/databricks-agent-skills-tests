# Branch layers for master databases, 2026-10-16

Can a large master database live in object storage and be branched per test, like a Lakebase branch, for any engine? Azure VM (Standard_D4s_v5, 32 GB Premium SSD, XFS), Blob Hot in the same region, JuiceFS 1.4 with Redis metadata. Each engine master: a 5M-row table. Details and per-engine rules: lfc-source-cloud-vm `references/juicefs-branches.md`, `master-snapshots.md`, `engine-masters.md`; `scripts/branch-test.sh` reruns any cell. Records: `recall.py --run 2026-10-16-branch-layers --all`.

| Engine | rclone pull + XFS reflink | `juicefs clone -p` | Reflink isolation (master checksum unchanged after a write on the clone) |
|---|---|---|---|
| SQL Server 2022 | ✅ owners restored after pull | ✅ | ✅ clone takes no extra space |
| Oracle 23ai Free | ✅ | ✅ | ✅ |
| Db2 11.5 | ✅ needs `.lfc-dirs` (setgid, setuid) | ✅ | ✅ |
| CockroachDB 25 | ✅ `--links` | ✅ | ✅ |
| YugabyteDB 2025 | ✅ `--links`, owners | ✅ | ✅ |
| PostgreSQL 16 (30M rows) | ✅ | ✅ clone is near-instant | ✅ (earlier test) |

Performance (Postgres, pgbench 8 clients): JuiceFS was well below the XFS reflink clone on write-heavy work, and the gap was wider with durability off. Snapshot-style full read of a 3.8 GB table: JuiceFS from Blob was faster than local XFS on the small 32 GB SSD, and the in-memory read was fastest (measured results: internal notes).

Rejected: SeaweedFS (no copy-on-write; a branch is a full copy). `cp --reflink` on a JuiceFS mount: `Operation not supported` (use `juicefs clone`).

Found along the way: `juicefs clone` without `-p` makes root own every file; mounting a bucket with a second, stale metadata copy gives `input/output error` (one metadata database per volume); a harness bug that would have deleted a master was caught before it ran.
