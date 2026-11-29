# 2026-10-29: zerobus-sdk-freshness-test scripts, end to end

The scripts as committed in [zerobus-sdk-freshness-test](../skills/zerobus-sdk-freshness-test/SKILL.md), run end to end: `table.sql`, `producer.py`, `freshness_probe.py` and `report.py` from a laptop, and `producer.py` as a job. Records:
`recall.py --run 2026-10-29-zerobus-sdk-scripts --all`.

**Workspace:** Azure FEVM, centralus; a new table from `table.sql`, the service principal granted directly on it.
**Producer:** a laptop (macOS) over the internet to the region, `databricks-zerobus-ingest-sdk` 1.10.0.
**Workload:** 50 assets x 15 tags x 1 Hz over 2 streams for 2 minutes, 5x for 30 s from minute 1.

| Measure | Value |
|---|---|
| Sent = landed | matched |
| Rate in the data | held at the producer's target; the burst was visible in the data |
| Write commits | a few seconds apart |
| Freshness p50 / p90 / max | measured results, internal notes |

The first version recorded the run's end after the producer's last progress line, well after its last send, so samples
from that idle tail entered the "after" phase. `producer.py` now records the time of its last send.

## As a job

`producer.py` as a one-time job, as in [run-as-job.md](../skills/zerobus-sdk-freshness-test/references/run-as-job.md):
a single 8-core node, DBR 17.3 LTS, the secret from a secret scope through `spark_env_vars`, `run.json` written to a
Volume. 200 assets x 15 tags x 1 Hz over 2 streams for 2 minutes, no probe.

| Run | Outcome | Task |
|---|---|---|
| 1 | sent = landed | failed: the script ended with `sys.exit(0)`, which a Python task counts as a failure |
| 2, after the fix | sent = landed | SUCCESS |


## Kafka fan-out

`producer.py --no-zerobus --kafka-bootstrap ...` against a bootstrap address with nothing listening, a short run of a few assets: every event queued and none was delivered. The first version counted them as sent with 0 errors, because the flush timeout (60 s) passed silently; now the messages still queued after the flush count as Kafka errors and the run exits 1. A Zerobus-only run after the change: sent = landed. Not yet run against a live broker.
