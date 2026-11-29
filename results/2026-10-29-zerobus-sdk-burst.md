# 2026-10-29: Zerobus SDK producer, 10x burst, with OPTIMIZE and with a second fan-out

Four 15-minute burst runs (3,000 events/s, 10x for 2 minutes from minute 5) over 10 Zerobus streams. One ran an
`OPTIMIZE` during the burst; three also wrote every event to Event Hubs from the same process. Records:
`recall.py --run 2026-10-29-zerobus-sdk-burst --all`.

**Workspace:** Azure FEVM, centralus. **Producer:** a Databricks job on a single 8-core node in the same region, the
Python SDK (`databricks-zerobus-ingest-sdk` >= 1.10.0), JSON records. **Workload:** 200 assets x 15 tags x 1 Hz, 0.1%
duplicates. **Tooling:** earlier versions of [zerobus-sdk-freshness-test](../skills/zerobus-sdk-freshness-test/SKILL.md);
metrics recomputed with `report.py --window`. **Freshness:** sampled on a serverless SQL warehouse (Small, 1 cluster)
every 2 s (the OPTIMIZE run: every 4 s, by the commit monitor).

| Run | Also wrote to | Burst in the data | Sent = landed | Write commits | Freshness |
|---|---|---|---|---|---|
| A | (none; OPTIMIZE during the burst) | at the 30,000/s target | matched | every few seconds, plus one OPTIMIZE | measured results, internal notes |
| B | Event Hubs | below the target | matched | every few seconds | measured results, internal notes |
| C | Event Hubs | below the target | matched | every few seconds | measured results, internal notes |
| D | Event Hubs | below the target | matched | every few seconds | measured results, internal notes |

Freshness p50 by phase (before / during / after the burst): measured results, internal notes.

- **Run A:** a manual `OPTIMIZE` on the table started during the burst and finished within it.
- **Runs B to D:** with the second fan-out, the producer fell well short of the 30,000/s target on average during the burst. Freshness in B and C was higher than in A and D, with the same commit intervals; the cause wasn't investigated.
- **Run D:** the Event Hubs copy fed a Lakeflow Connect Kafka pipeline, which is recorded separately.
