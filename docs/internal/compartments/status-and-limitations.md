# Status and limitations

Compartments are **experimental and disabled by default**. Only part of the architecture described in
the other files is implemented today; this page tracks the gap.

## Implemented today

- The compartments configuration and per-tenant routing by metric name.
- The **write path** shards series across read compartments and writes each to its compartment's topic.
  Each write compartment produces to its own Kafka cluster.
- Each read compartment has its own partition ring, and ingesters own their partition in the right
  compartment's ring.
- **Multi-cluster consumption**: an ingester consumes its read compartment's topic from **every** write
  compartment's Kafka cluster and unions the records into its TSDB. Each per-cluster consumption tracks
  its own offsets independently.
- **Compartment-aware querying of ingesters and store-gateways**: the query layer narrows a query to the
  compartments that can hold the selected metric names (a single compartment for an equality matcher, the
  union for an enumerable metric-name set) and fans out to all compartments otherwise, then merges the
  results (see [Read compartments](./read-compartments.md)). For blocks, it queries each targeted
  compartment's store-gateways and discovers that compartment's blocks from its dedicated bucket.
- **Per-compartment store-gateway and compactor rings**: a store-gateway or compactor configured for a
  read compartment registers into that compartment's own dedicated ring, separate from the
  non-compartment ring and from the other compartments' rings.
- **Compartment-aware block-builders**: each read compartment runs its own block-builder scheduler and
  pool of block-builders. The scheduler cuts a single job per partition and time window that bundles
  each write compartment cluster's offset range, and the block-builder consumes those ranges together,
  merges them by record timestamp, and builds one block per window into the compartment's bucket.
- **Compartment-aware strong read consistency**: the query-frontend monitors the last produced offset of
  every read compartment's topic in every write compartment's Kafka cluster and propagates them to the
  ingesters, so an ingester enforcing strong read consistency waits for the specific requested offsets of
  each Kafka cluster (falling back to the last produced offset when offsets aren't propagated).
- **Global ruler evaluation and writes**: rulers evaluate rules through the remote, compartment-aware
  query path and send generated series through a zonal distributor endpoint pool that spans all write
  compartments. The selected distributor then applies the normal read-compartment sharding (see
  [Ruler](./ruler.md)).
- **Adding write compartments**: the consumers of the write compartments' Kafka clusters can be
  configured with more write compartments than there are distributor pools, and strong read consistency
  tolerates components that run with a different number of write compartments (see
  [Add write compartments](./add-write-compartments.md)).
- **Converting a cell without compartments**: compartment 0 can keep the names that a cell without
  compartments uses, so a cell can enable compartments with 1 read and 1 write compartment and continue
  to use its existing Kafka cluster, topic, rings, bucket, and offsets (see
  [Convert a cell to compartments](./convert-classic-cell.md)).
- A local development environment (`development/mimir-compartments`).
- The compartment epochs configuration: every component loads and validates the compartment epochs
  from the runtime configuration, and exports a hash of them.
- Queries read the read compartments of each compartment epoch that their time range overlaps, from
  the ingesters and from the store-gateways.
- The distributor routes the series of a write by the compartment epochs of their timestamps. It splits
  a series whose timestamps are in compartment epochs that put the series into different read
  compartments (see [Sharding](./sharding.md#changing-the-number-of-read-compartments)).

## Not yet addressed

- When a split puts only exemplars of a series into a read compartment, the ingesters of that read
  compartment drop the exemplars if they do not have the series yet.
- Even on the write path, some things are not done yet — for example integration tests. There is no
  changelog or experimental-feature documentation entry until compartments work end-to-end.

## Local development environment

`development/mimir-compartments` runs 2 write compartments and 2 read compartments. Each write
compartment has its own single-broker Kafka cluster, and each read compartment has its own topic and
ingester set. The ingesters of each read compartment consume that compartment's topic from both Kafka
clusters.

Metrics in either compartment are queryable: a query that pins a metric name is served from the owning
compartment, and a query without a metric-name equality matcher fans out to both.
