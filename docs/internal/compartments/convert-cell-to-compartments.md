# Convert a cell to compartments

You can convert a cell that runs without compartments into a cell with compartments
while the cell serves traffic.
The existing cell becomes read compartment 0 and write compartment 0.
This page gives the procedure and explains why it's safe.

The procedure uses Mimir configuration options.

## Overview

Compartment 0 keeps the names that a cell without compartments uses.
A cell with compartments enabled, 1 read compartment, and 1 write compartment
then uses the same Kafka cluster, topic, rings, bucket, cache keys, Kafka offsets, and consumer groups
as the cell without compartments.
The workloads keep their names too.

So the conversion is a configuration change.
It doesn't need a new Kafka cluster, a data migration, or a second set of components.

The conversion only gives a cell with 1 read compartment and 1 write compartment,
which by itself is not very useful unless more read and write compartments get added later.
Adding read compartments and adding write compartments are separate procedures,
which you do after the conversion.
To add write compartments, see [Add write compartments](./add-write-compartments.md).

## Configuration

Set these options on every component:

- `-compartments.enabled=true`
- `-compartments.read.num-compartments=1`
- `-compartments.write.num-compartments=1`
- `-compartments.compartment-0-without-suffix=true`

The last option makes read compartment 0 and write compartment 0 use the names without a compartment suffix
for these resources:

- The ingester partition ring.
- The store-gateway ring and the compactor ring.
- The cache keys of the blocks metadata.
- The ingesters' offset files and Kafka consumer groups.
- The tenant IDs that the distributors send to the usage-trackers.

Some components generate a name from a template that contains a compartment ID placeholder.
Overrides keep the existing name for compartment 0:

- **Topic.** The distributors and the query-frontends need a topic that contains the read compartment ID placeholder,
  for example `ingest-rc-<read-compartment-id>`.
  Set `-ingest-storage.kafka.overrides.rc-0.topic` to the existing topic on them.
  The ingesters, the block-builders, and the block-builder-schedulers keep the existing topic.
- **Blocks bucket.** The queriers need a bucket name that ends with the read compartment ID placeholder,
  for example `mimir-blocks-rc-<read-compartment-id>`.
  Set `-blocks-storage.bucket-name-mappings` to map the generated name of read compartment 0 to the existing bucket,
  for example `mimir-blocks-rc-0:mimir-blocks`.
  The other components keep the existing bucket name.

The Kafka address and credentials don't change.
With 1 write compartment, they don't need the write compartment ID placeholder.

## Safety rules

During the rollout, components with and without compartments run at the same time.

- **The distributors write the same records to the same partitions.**
  With 1 read compartment, a distributor with compartments selects the same partition for a series
  as a distributor without compartments.
  The format of the Kafka records is the same.
- **Strong read consistency works in both directions.**
  A query-frontend with compartments sends the offsets in a format that includes the read compartment and the Kafka cluster.
  A query-frontend without compartments sends the offsets in a format that only includes the partition.
  For read compartment 0 and 1 Kafka cluster, both formats give the same offsets,
  and ingesters with and without compartments accept both formats.
- **Shared state doesn't change.**
  The distributor ring, the HA tracker, and the ingester ring don't depend on compartments.
  The partition ring, the store-gateway ring, and the compactor ring keep their names,
  so the components with and without compartments use the same rings.
- **Stored data doesn't change.**
  The ingesters resume from the same offsets.
  The queriers, store-gateways, compactors, and block-builders use the same bucket and cache keys.
- **The block-builders are the exception.**
  The block-builder-schedulers and the block-builders use a different job format with compartments,
  and each rejects the jobs of the other format.
  Jobs fail until the schedulers and the block-builders run with the same setting.
  No data is lost or read twice,
  because the scheduler commits an offset only after a job completes,
  and it plans the jobs again from the committed offsets when it starts.
  The committed offsets don't change.

## Before you begin

Make sure that:

1. Ingest storage is enabled,
   and the distributors don't also send writes directly to the ingesters.
   Compartments require it.
2. The rulers evaluate rules through the query-frontends,
   and write the results through the distributors.
   Compartments require it.
   See [Ruler](./ruler.md).
3. Every component runs a version that supports `-compartments.compartment-0-without-suffix`
   and the overrides of the topic and the bucket name.
4. No other rollout is in progress.

## Enable compartments

Apply the [configuration](#configuration) to every component in one change.
The components can restart in any order,
but roll out the block-builder-schedulers and the block-builders at the same time.

Don't consider the conversion complete until all of these are true:

- Every component runs with compartments enabled,
  and no component failed at startup because of the configuration validation.
- The ingesters consume their partitions without a growing lag.
- The partition ring has the same partitions, in the same states, as before the change.
- The store-gateway ring and the compactor ring have the same instances as before the change.
- No query with strong read consistency failed during the rollout.
- Queries return the samples of the blocks in the bucket.
- The block-builder jobs complete.

To roll back, remove the configuration from every component with the same rules.

## What changes for operators

Some names stay different from a cell without compartments:

- The Kafka reader metrics of the ingesters, and the metrics of the block-builders and the block-builder-schedulers,
  get a write compartment label.
  Check the dashboards and the alerts that aggregate these metrics.
- The partition ring page becomes an index page
  with a link to the partition ring of read compartment 0.
  The store-gateway and compactor ring pages don't change.

## After the conversion

Compartment 0 keeps the names without a suffix permanently.
Compartments with an ID of 1 or more use the names with a suffix.
See [Naming conventions](./naming.md).

Before you add a write compartment,
change the Kafka address and credentials to templates that contain the write compartment ID placeholder.
Set `-ingest-storage.kafka.overrides.wc-0.address`, `-ingest-storage.kafka.overrides.wc-0.sasl-username`,
and `-ingest-storage.kafka.overrides.wc-0.sasl-password` to the existing values,
so that write compartment 0 continues to use the existing Kafka cluster.
Then follow [Add write compartments](./add-write-compartments.md).
