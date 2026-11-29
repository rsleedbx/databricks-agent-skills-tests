# JuiceFS write tuning for Postgres branches, 2026-10-16

Question: can a JuiceFS branch get closer to local XFS for write-heavy tests, keeping the setup simple? Postgres 16 branch of a pgbench scale-300 master (30M rows), 8 clients, Azure Standard_D4s_v5. Details: [juicefs-branches.md](../skills/lfc-source-cloud-vm/references/juicefs-branches.md) "Write performance". Records: `recall.py --run 2026-10-16-juicefs-write-tuning --all`.

Each change was tried against the default JuiceFS branch and against an XFS reflink clone (throughput: measured results, internal notes):

- **Defaults:** JuiceFS well below the XFS reflink clone.
- **WAL on local XFS (copied), data on JuiceFS:** a small gain; more with durability off.
- **Empty local `pg_wal`** (an idea from a generated script): doesn't start: `PANIC: could not locate a valid checkpoint record`.
- **One mount option at a time** (`--buffer-size`, `--upload-delay`, `--prefetch 0`, bigger or RAM cache): small gains.
- **Warmed 10 GB cache + `--buffer-size 1024 --prefetch 0`:** a clearer gain.
- **+ Postgres `shared_buffers=4GB`, fewer checkpoints (60 s run):** the largest gain; JuiceFS moved ahead of the XFS clone for that short run, and with durability off it was faster again.
- **Same, 6 min, checkpoint every 2 min:** JuiceFS throughput dropped at each checkpoint; XFS was steadier.

The JuiceFS client was CPU-bound writing every evicted Postgres page. Giving Postgres the memory is the simplest and biggest win; for long write-heavy runs the XFS reflink clone stays steadier.
