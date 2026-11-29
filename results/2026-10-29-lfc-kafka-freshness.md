# 2026-10-29: Kafka (Event Hubs) -> Lakeflow Connect -> Delta, with a 10x burst

One 15-minute run through the Lakeflow Connect Kafka connector (Beta), with the same events written to Zerobus by the
same process at the same moments, and a check of the skill's connection and pipeline scripts. Records:
`recall.py --run 2026-10-29-lfc-kafka-freshness --all`.

**Workspace:** Azure FEVM, centralus. **Broker:** Azure Event Hubs Standard, Kafka endpoint, 4 throughput units with
auto-inflate to 40, one event hub with 32 partitions, keyed by `asset_id`. **Connection:** UC `KAFKA`, SASL PLAIN.
**Pipeline:** serverless, continuous, channel `PREVIEW`, `starting_offset` `latest`, key `STRING`, value `VARIANT`;
DBR 19.x, dlt:19.12.6 build 20261023 (`bin/lfc-runtime.sh --summary`). **Producer:** a Databricks job on a single
8-core node in the same region, writing each event to Zerobus and to Kafka (confluent-kafka). **Workload:** 200 assets x
15 tags x 1 Hz, 0.1% duplicates, 10x for 2 minutes from minute 5. **Tooling:** earlier versions of
**zerobus-sdk-freshness-test**'s producer and probe; metrics recomputed with its `report.py --window --column
'timestamp_micros(value:<time field>::bigint)'`. **Freshness:** a serverless SQL warehouse (Small, 1 cluster) every 2 s.

## Results

The Zerobus table landed the same count as was sent; the rate in the data held at the producer's target outside the
burst; commits came every few seconds. Figures: measured results, internal notes.

Freshness (p50 / p90 / max), with the Zerobus column from run D of `2026-10-29-zerobus-sdk-burst` (pull request #61),
sampled at the same moments:

| Phase | Kafka -> Lakeflow Connect | Zerobus, same events |
|---|---|---|
| Whole run | seconds | seconds, slightly lower |
| Before the burst | seconds | seconds |
| During | higher than before | about the same as before |
| After | back to the baseline | back to the baseline |

With both outputs in one process, the burst fell short of the 30,000/s target.

## What broke

- **The first pipeline spec was refused at create.** It had `value_transformer: {format: JSON, json_options:
  {schema_evolution_mode: rescue}}`: `JSON transformer options were specified but no parsing configuration was provided.
  Specify at least one of 'schema', 'schema_file_path', or 'schema_evolution_mode', or omit json_options entirely to
  parse the value as a Variant column.` Without `json_options` it was accepted, and the value landed as `VARIANT`.
  `pipeline.sh` writes that spec.

## The scripts as committed

`connection.sh` and `pipeline.sh` were run against a bootstrap server that doesn't exist, because no Azure resource
group was available for a new Event Hubs namespace that day. The connection was created; the continuous pipeline
started on its own (`WAITING_FOR_RESOURCES` to `RUNNING` in under a minute) and its flow failed with `[STREAM_FAILED] ...
Failed to create new KafkaAdminClient SQLSTATE: XXKST`; it was then stopped. `eventhubs.sh` wasn't run as committed.
