# Add read compartments

You can increase the number of read compartments while the cell serves traffic.
This page gives the procedure and explains the order of its steps.

The procedure uses Mimir configuration options
and the compartment epochs defined in the runtime configuration.
The examples go from `N` to `M` read compartments,
so the new read compartments are `rc-N` to `rc-(M-1)`.

The number of read compartments can only be increased, not decreased.

## Overview

The number of read compartments decides which read compartment a series belongs to.
When the number increases, some series move to the new read compartments,
but their stored samples don't.
Queries must therefore know which read compartment held a series at any given time.

The compartment epochs provide this information to the distributors and the queriers.
Based on them, the distributors know where to write a sample, and the queriers know where to read it.
See [Changing the number of read compartments](./sharding.md#changing-the-number-of-read-compartments).

Two settings control the number of read compartments:

- `-compartments.read.num-compartments` is the number of read compartments that exist.
  Every component has this option, with the same value.
  This option does not directly make services use the defined number of read compartments
  if compartment epochs are defined.
- `compartments_epochs` in the runtime configuration defines the number of read compartments
  that the series are sharded to over time.
  This number can't be greater than the value of `-compartments.read.num-compartments`.

The procedure first deploys the new read compartments while they are empty,
and then gradually moves the series to them:

1. **Pin the current number of read compartments.**
   Add a compartment epoch with `N` read compartments.
   This doesn't change anything yet,
   but it makes sure that all series stay in their current read compartments during step 2.
2. **Deploy the new read compartments.**
   Increase `-compartments.read.num-compartments` to `M`, and deploy the components of the new read compartments.
   They now run, but nothing writes to them or queries them,
   because the compartment epoch still has `N` read compartments.
3. **Start the migration at 0%.**
   Append a migration compartment epoch from `N` to `M` read compartments that starts at 0%.
   Once the migration compartment epoch has started, queries also read the new read compartments,
   but the distributors don't write to them yet.
4. **Increase the migrated percentage.**
   Increase the percentage in steps, up to 100%.
   With each increase, the distributors write more of the series to the new read compartments.
5. **End the migration.**
   Append a static compartment epoch with `M` read compartments.
   Queries that only cover the time range of this compartment epoch
   then read only one read compartment for each metric name again.

Of all the series, about `(M-N)/M` move.
They only move to the new read compartments, never between the existing ones.

## Safety rules

- **Without compartment epochs, the configured number applies at all times.**
  If you increase `-compartments.read.num-compartments` without compartment epochs,
  the distributors immediately write to the new read compartments,
  and queries no longer find the older samples of the series that moved.
  Step 1 prevents this.
- **A migration compartment epoch at 0% shards the series in the same way as static `N`.**
  At 100%, it shards them in the same way as static `M`.
  So adding a migration compartment epoch doesn't move any series by itself.
  Only increasing the migrated percentage does.
- **Every percentage is a stable state.**
  In a migration compartment epoch, queries read both possible read compartments of each metric name.
  You can stay at a percentage for as long as you need, and you can decrease it again.
  The distributors can also use different percentages for a short time, while they reload the runtime configuration.
- **The final static compartment epoch must start late enough.**
  From its start, queries only use the sharding for `M` read compartments.
  The distributors accept samples with a timestamp in the future, up to the creation grace period.
  If the start is too close to the time when you add the compartment epoch,
  a sample that was written before the percentage reached 100 can have a timestamp after that start,
  and queries then don't find it.
  So when you add the final static compartment epoch,
  its start must be more than one creation grace period and one configmap reload interval in the future.

## Before you begin

Make sure that:

1. Every component loads the runtime configuration file that contains the compartment epochs,
   and all of them report the same hash of the compartment epochs.
2. The cluster has capacity for the new read compartments at their full size.
   Each one gets about `1/M` of the series.
3. The existing ingesters have memory headroom.
   They keep the series that moved until the next head compactions,
   so the total number of in-memory series in the cell is higher for a few hours after each increase of the percentage.

## Step 1: Pin the current number of read compartments

If the runtime configuration has no compartment epochs, add one:

```yaml
compartments_epochs:
  - type: static
    read_compartments: N
```

If it already has compartment epochs, the last one must be static with `N` read compartments.
In that case, this step needs no change.

Don't continue until every component has loaded the compartment epoch.
Verify this with the metric `cortex_compartments_epochs_hash`.

**Rollback.**
Remove the compartment epoch, if you added it in this step.

## Step 2: Deploy the new read compartments

1. Create the blocks storage bucket of each new read compartment.
   A querier checks the buckets of all the configured read compartments at startup,
   and doesn't start if one of them is missing.
2. Create the topic of each new read compartment in the Kafka cluster of **every** write compartment.
   Don't rely on topic auto-creation,
   because the query-frontends read the topics but don't create them.
3. Set `-compartments.read.num-compartments` to `M` on every component.
4. Deploy the ingesters, block-builder-schedulers, block-builders, store-gateways, and compactors
   of each new read compartment, also with this option set to `M`.

The components can restart in any order.
The compartment epoch still has `N` read compartments,
so nothing writes to the new read compartments or queries them.

Don't continue until all of these are true:

- Every component runs with the new configuration.
  A component with the old number of read compartments rejects a runtime configuration
  that has a compartment epoch with `M` read compartments.
- Every new read compartment has active partitions with healthy ingesters in every zone.
  A query fails if it reads a read compartment that has no partitions,
  or that has a partition without a healthy ingester.
- The store-gateways, compactors, block-builder-schedulers, and block-builders of the new read compartments are ready.

**Rollback.**
Set the option to `N` again, and remove the components of the new read compartments.
No data is lost, because the new read compartments are empty.

## Step 3: Start the migration at 0%

Append a migration compartment epoch that starts at the next full hour:

```yaml
compartments_epochs:
  - type: static
    read_compartments: N
  - type: migration
    start: 2030-01-10T09:00:00Z
    from_read_compartments: N
    to_read_compartments: M
    migrated_percent: 0
```

After the start time, queries also read the new read compartments, which are still empty.

Don't continue until all of these are true:

- The start time has passed.
- Every component has loaded the new compartment epochs.
- The new read compartments get queries, and the query error rate and latency haven't changed.

**Rollback.**
Remove the migration compartment epoch.
This is only safe if the percentage has never been greater than 0.

## Step 4: Increase the migrated percentage

Increase `migrated_percent` in steps, for example 1, 10, 25, 50, and 100.

After each increase, we recommend waiting until the head compaction of the existing ingesters
has removed the series that moved.
This keeps the number of duplicate in-memory series to a minimum.
With the default block range, it takes about 3 hours.

Before each increase, check that:

- Every component has loaded the current percentage.
  Verify this with the metric `cortex_compartments_epochs_hash`.
- The ingesters of all read compartments have memory headroom, and consume their partitions without a growing lag.
- The new read compartments have the expected share of the series.
- The error rate and latency of writes and queries haven't changed.
- The block-builder jobs of the new read compartments succeed, and their blocks are queryable.
- The rate of series rejected by the max series limit hasn't changed.

**Series limits.**
The max series limit applies to each read compartment separately.
A new read compartment uses the limit of the tenant, unless it has its own limit.
If you set limits for each read compartment, set them for the new ones before the first increase.

**Metadata.**
Metric metadata only moves when `migrated_percent` is at 100%.

**Rollback.**
**Samples that have already been written to the new read compartments can't be moved back.**
A rollback only changes where new samples go.
Decrease `migrated_percent`, down to 0 if necessary.
New samples then go to the existing read compartments again,
and queries still find the samples in the new read compartments.
Never remove the migration compartment epoch or the new read compartments,
because the samples in the new read compartments exist nowhere else.

## Step 5: End the migration

Append a static compartment epoch:

```yaml
compartments_epochs:
  - type: static
    read_compartments: N
  - type: migration
    start: 2030-01-10T09:00:00Z
    from_read_compartments: N
    to_read_compartments: M
    migrated_percent: 100
  - type: static
    start: 2030-01-13T09:00:00Z
    read_compartments: M
```

Its start must be at a full hour.
It must also be later than the time when the last distributor loaded 100%, plus the largest creation grace period of all tenants.
The creation grace period is 10 minutes by default.

The writes don't change when the new static compartment epoch starts.
A query that only covers its time range reads only one read compartment for each metric name again.

**Rollback.**
**Samples that have already been written to the new read compartments can't be moved back.**
Never remove the migration compartment epoch or the new read compartments.
You can only remove the static compartment epoch.
The migration compartment epoch at 100% then applies again,
so the writes don't change, and queries read both possible read compartments of each metric name again.
If you also want to decrease the percentage, first wait until every component has loaded this change.
Otherwise, queriers that still use the static compartment epoch don't find the samples
that go to the existing read compartments again.

## After the migration

Keep all the compartment epochs.
Queries need them to find the samples from before and during the migration.

Once all samples from before the start of the final static compartment epoch are past the retention period of every tenant,
you can replace all the compartment epochs with one static compartment epoch with `M` read compartments and no start time.
