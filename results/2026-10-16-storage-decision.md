# Which storage for master databases: XFS reflink, JuiceFS, or copies, 2026-10-16

Question: masters of TPC-H at several scale factors live once per cloud; each test should start from a fresh copy in a couple of seconds. Is JuiceFS (master in object storage, branched in place) good enough, given that Lakeflow Connect may pull slower than local disk serves? Postgres 16 on an Azure Standard_D4s_v5, 128 GB Premium SSD (P10) with XFS, Blob Hot in the same region, JuiceFS 1.4 with Redis metadata; masters built with `lfc-source-datagen` (`tpc-schema.sh tpch <sf>`, `fill.sh`), stopped cleanly, WAL trimmed with `pg_resetwal`. Every run started cold (page cache dropped; for JuiceFS, the cache emptied unless "warm"). Lakeflow Connect: one query-based pipeline (serverless, all eight tables SCD1 with their primary keys, no cursor), full refresh per run. Records: `recall.py --run 2026-10-16-storage-decision --all`.

| TPC-H | Rows (spec) | Clone to Postgres ready: XFS reflink / JuiceFS / pull from Blob | Raw full read: XFS / JuiceFS cold / JuiceFS warm |
|---|---|---|---|
| SF 1 | 8.66M | clone: seconds; pull from Blob: slower | XFS fastest; JuiceFS cold somewhat below; warm about level with XFS |
| SF 2 | 17.3M | clone: seconds; pull from Blob: slower | JuiceFS cold far below XFS; a warm cache barely helped |
| SF 4 | 34.6M | clone: seconds; pull from Blob: slowest | XFS and JuiceFS warm similar; cold JuiceFS similar |

(Timings and throughputs by size: measured results, internal notes.)

- **Both clone paths start a database in seconds at every size;** a copy from object storage takes far longer and needs disk for every master.
- **Lakeflow Connect, not the storage, set the pace:** the query-based snapshot read well below what either storage serves, so the storage made little difference end to end; the spread between repeated runs was as large as the storage difference (a warm JuiceFS cache wasn't reliably faster than a cold one). The ingest timings are in the private results store.
- **Building the masters:** fills took minutes at SF 1 and grew with the scale factor; publishing to Blob and into JuiceFS took seconds to about a minute. The build's WAL (GBs) must be trimmed before publishing, or every clone carries it.

## Size and cost

Master sizes are the same bytes in each place (JuiceFS doesn't compress by default); sizes and prices by place: measured results, internal notes.

Object storage is several times cheaper per GB-month than provisioned Premium SSD, and an SSD is paid for by its size whether used or not, so keeping the masters on every VM costs a disk per VM. Keeping them once per region in object storage costs a small monthly amount, whether as plain copies or in JuiceFS.

**Extra space for each person's clone** (SF 4 master; JuiceFS: object storage and Redis metadata; XFS: local disk):

| Step | JuiceFS bucket | JuiceFS metadata | XFS reflink |
|---|---|---|---|
| Clone | none | negligible | none |
| Start, read all of `lineitem`, stop | none | negligible | none |
| Update 1% of `lineitem` (rows spread over the table) | large | negligible | large |
| Delete the clone | returns to near zero | returns to zero | returns to zero |

What a clone costs depends on how many **pages** the test changes, not how many rows: reads and snapshots cost nothing, appends and changes to a narrow key range cost little, and an update spread across a table rewrites most of its pages (plus WAL), which here made the clone as big as a full copy (larger on JuiceFS, which stores rewritten data in whole 4 MB blocks). Budget a full master per concurrent person for wide-update tests, nothing extra for snapshot and read tests; the space comes back when the clone is deleted. On JuiceFS that space is Blob; on XFS it's provisioned SSD.

**Decision:** keep masters in JuiceFS, one volume per cloud, and branch per test; use an XFS reflink clone of a local copy for long, write-heavy runs (see [JuiceFS write tuning](2026-10-16-juicefs-write-tuning.md)); plain copies in object storage only to seed XFS.

Not yet: the same on AWS (S3), MySQL / SQL Server / Oracle masters, larger scale factors, and CDC at fixed change rates (Postgres CDC isn't enabled on the test workspaces).
