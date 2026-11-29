# 2026-11-03: Kafka through the source contract, producer on a laptop

The first run with the broker as a source: **lfc-source-eventhubs** `eventhubs.sh up` made the namespace and wrote the
source contract (engine `kafka`), and **lfc-kafka-freshness-test**'s `connection.sh`, `pipeline.sh` and the producer took
the bootstrap, SASL user, password file and topic from it (`SOURCE_JSON`). The subscription, region, resource group,
workspace and catalog came from the saved settings (**lfc-test-settings**); nothing was asked. Records:
`recall.py --run 2026-11-03-lfc-kafka-contract --all`.

**Workspace:** Azure FEVM, centralus; its own login worked. **Broker:** Azure Event Hubs Standard, Kafka endpoint, 4
throughput units with auto-inflate to 40, 32 partitions, in an existing resource group (not created or changed).
**Pipeline:** serverless, continuous, channel `PREVIEW`, `starting_offset` `latest`, key `STRING`, value `VARIANT`.
**Producer:** `producer.py` on a macOS laptop, Kafka only, 10 streams. **Workload:** 200 assets x 15 tags x 1 Hz, 0.1%
duplicates, 4 minutes, 10x for 1 minute from minute 1.5. **Freshness:** a serverless SQL warehouse (Small) made for the
run, every 2 s.

## Results

| Measure | Value |
|---|---|
| Sent = landed | matched, with no errors (counts: measured results, internal notes) |
| Distinct events | every sent event landed; the deliberate duplicates were counted separately, and none were lost or landed extra |
| Rate in the data | held at the producer's target outside the burst; the burst reached the 30,000/s target |
| Commits | `STREAMING UPDATE` every few seconds; a few `OPTIMIZE` |
| Freshness p50 / p90 / max | measured results, internal notes |

With `dups_sent` in the run file, `report.py --id-column` tells lost events from extra copies: here both were 0. The
15-minute run before the move (`2026-11-03-lfc-kafka-laptop.md`) landed more rows than it sent, which that run's
producer couldn't yet separate.

## Teardown

The pipeline, the schema, the connection, the warehouse, the namespace (by its `CreatedBy` tag), the password and the
contract file were removed; the resource group's tags were unchanged.
