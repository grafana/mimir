---
aliases:
  - ../operators-guide/configure/kafka-capacity-planning/
description: Learn how to plan Kafka topic capacity for the Grafana Mimir ingest storage architecture.
menuTitle: Kafka capacity planning
title: Kafka capacity planning for the ingest storage architecture
weight: 131
---

# Kafka capacity planning for the ingest storage architecture

When you run Grafana Mimir with the [ingest storage architecture](https://grafana.com/docs/mimir/<MIMIR_VERSION>/configure/configure-kafka-backend/), Kafka is the first layer of ingestion.
This guide helps you size the Kafka topic (partition count and retention) and choose a broker topology that matches your availability goals.

## How Mimir uses the Kafka topic

Mimir producers (distributors) append received series to a single Kafka topic, and Mimir consumers (ingesters) read from it.
Each Kafka partition is an ordered log that is consumed by exactly one consumer replica per zone at a time.
Partition count therefore bounds the write and read parallelism of the ingest path, and retention bounds how much in-flight data is replayable after a consumer restart.

## Plan the partition count

- The number of partitions must be **at least the number of ingesters in one zone**, because each ingester replica in a zone is assigned at least one partition.
- A common starting point is to set the partition count to the number of ingesters in a single zone, then increase it if a single partition becomes a throughput bottleneck.
- Increasing the partition count later is possible, but it changes the partition-to-ingester assignment and triggers a rebalance. Prefer over-provisioning slightly at creation time rather than resizing frequently.
- Use `-ingest-storage.kafka.auto-create-topic-default-partitions=<number>` to set the partition count used when Mimir auto-creates the topic, or create the topic out-of-band with your Kafka tooling.

## Plan the retention period

- Retention must comfortably exceed the longest expected consumer outage plus the time needed to replay and catch up.
- A typical production value is between a few hours and one day. Longer retention increases Kafka storage cost and replay time.
- Keep retention aligned with your ingester replay and recovery objectives; the data is durably stored in object storage once an ingester flushes a block, so Kafka retention only needs to cover the in-flight window.

## Choose a broker topology

- **Stretch cluster:** A single Kafka cluster stretched across multiple sites gives a single logical topic and simplifies failover, but it adds cross-site latency to every produce and consume. Choose this when sites have low, stable inter-site latency.
- **MirrorMaker (mirroring):** Separate per-site clusters mirrored with MirrorMaker avoid cross-site produce latency, but they require a strategy for switching producers and consumers between sites. Choose this when sites are geographically distant.

## Plan for site failover

- Document which site is primary and how producers and consumers are redirected to the secondary site.
- For a stretch cluster, failover is largely automatic because there is one cluster.
- For a MirrorMaker topology, define the procedure and tooling to repoint `-ingest-storage.kafka.address` to the secondary cluster and to handle the mirror lag accumulated on the secondary.

Refer to [Configure the Grafana Mimir Kafka backend](https://grafana.com/docs/mimir/<MIMIR_VERSION>/configure/configure-kafka-backend/) for the full set of configuration flags.
