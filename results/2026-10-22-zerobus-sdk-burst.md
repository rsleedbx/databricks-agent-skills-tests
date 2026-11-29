# 2026-10-22: Zerobus SDK producer, 10x burst over 10 streams

Two 15-minute runs: 3,000 events/s, then 10x for 2 minutes from minute 5, then 3,000 events/s again, over 10 Zerobus
streams. Records: `recall.py --run 2026-10-22-zerobus-sdk-burst --all`.

**Workspace:** Azure FEVM, centralus. **Producer:** a Databricks job on a single 8-core node in the same region, the
Python SDK (`databricks-zerobus-ingest-sdk` >= 1.10.0), JSON records, Zerobus only. **Workload:** 200 assets x 15 tags x 1 Hz,
0.1% duplicates. **Tooling:** earlier versions of [zerobus-sdk-freshness-test](../skills/zerobus-sdk-freshness-test/SKILL.md);
metrics recomputed with `report.py --window` from the table and the saved samples. **Freshness:** sampled on a
serverless SQL warehouse (Small, 1 cluster): `current_timestamp()` minus the newest event time.

Both runs matched their sent counts in the table (measured results, internal notes). Write commits came every few seconds
in both runs, and freshness during the burst stayed close to the freshness before it.

**Run 1 is partial.** Its freshness probe ran from a laptop that lost its network during the run, so it has no usable
samples. Logs that arrived late also made the run look as if it had stopped early; the run's own start and end times and
the rows in the table show it ran its full 15 minutes. `report.py` takes the window from the run, not from logs, for
that reason.

An earlier run that day, with one stream, was cancelled by hand and isn't recorded.
