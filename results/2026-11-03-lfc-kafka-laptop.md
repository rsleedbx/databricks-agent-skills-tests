# 2026-11-03: Kafka (Event Hubs) -> Lakeflow Connect -> Delta, producer on a laptop

One 15-minute run of **lfc-kafka-freshness-test** as committed, end to end: `eventhubs.sh`, `connection.sh` and
`pipeline.sh` created the broker, the connection and the pipeline; **zerobus-sdk-freshness-test**'s producer sent to
Kafka only (`--no-zerobus`) from a laptop; teardown removed only what the run made. Records: `recall.py --run 2026-11-03-lfc-kafka-laptop --all`.

**Workspace:** Azure FEVM, centralus. **Broker:** Azure Event Hubs Standard, Kafka endpoint, 4 throughput units with
auto-inflate to 40, one event hub with 32 partitions, keyed by `asset_id`, in an existing resource group (not created
or changed). **Connection:** UC `KAFKA`, SASL PLAIN. **Pipeline:** serverless, continuous, channel `PREVIEW`,
`starting_offset` `latest`, key `STRING`, value `VARIANT`; DBR 19.x, dlt:19.12.6 build 20261023
(`bin/lfc-runtime.sh --summary`). **Producer:** `producer.py` on a macOS laptop, 10 streams, over the internet to
centralus. **Workload:** 200 assets x 15 tags x 1 Hz, 0.1% duplicates, 10x for 2 minutes from minute 5.
**Freshness:** a serverless SQL warehouse (Small, 1 cluster) every 2 s; the workspace had none, so the run made one and
deleted it after.

The diagram (**lfc-pipeline-diagram**) was drawn from `pipeline.sh`'s spec before anything was created, and again by
`pipeline.sh` from the created pipeline; the two matched:

```text
model tag-simulator: 1 table, 200 assets x 15 tags x 1 Hz = 3,000/s; 10x for 2 min at minute 5
        | simulates
Laptop: producer.py, 10 streams, Kafka only (--no-zerobus)
        | Kafka produce, SASL PLAIN
Azure: Event Hubs (Kafka endpoint)
  Standard, 4-40 TU auto-inflate, 32 partitions, 24 h
  topic tag-observations
        |
Databricks (Azure)
  connection <connection> (KAFKA, SASL PLAIN)  <-- stored in the connection
        |
  ingestion pipeline <pipeline> (serverless, continuous, channel PREVIEW): Kafka consumer from offset latest
        |
  streaming table (append-only): <catalog>.<schema>.tag_observations: key STRING, value VARIANT (JSON)
        |
  freshness_probe.py: SQL warehouse, every 2 s
```

## Results

| Measure | Value |
|---|---|
| Sent | no errors, no Kafka errors (counts: measured results, internal notes) |
| Landed | more rows than were sent, from duplicate copies (see below; counts: measured results, internal notes) |
| Rate in the data | held at the producer's target outside the burst; the burst reached the 30,000/s target |
| Commits | `STREAMING UPDATE` every few seconds; a number of `OPTIMIZE` |

Freshness (p50 / p90 / max): measured results, internal notes. This run's freshness was higher than the Zerobus-in-region
run of 2026-10-29 in every phase, and its maximum came from the first two minutes, when the new pipeline's first commits came in.

- **The burst reached the 30,000/s target** with one process writing only Kafka; on 10-29 one process writing Kafka and Zerobus fell short of it.
- **More rows landed than were sent.** The producer sends 0.1% of events twice on purpose (at-least-once upstream); some ids landed twice. Its run file didn't count those duplicates yet, so the extra copies (Kafka delivers at least once) and any lost events can't be told apart exactly. The expected number of deliberate duplicates was close to the measured excess. `producer.py` now writes `dups_sent` and `report.py` reports lost events and extra copies.
- **The maximum is the first two minutes**, as the new pipeline's first commits came in; after that the worst outside the burst was a few seconds.

## What broke

- **No SQL warehouse in the workspace** for the probe: one was created (Small, serverless, auto-stop 10 minutes) and
  deleted after. The skill now says so.
- **The workspace login had expired.** **account-token-fallback** (`ws-token.sh`) gave a token from the Azure CLI; no
  login was needed.
