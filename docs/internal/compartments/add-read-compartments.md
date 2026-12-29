# Add read compartments

You can increase the number of read compartments while the cell serves traffic.
This page gives the procedure and explains the order of its steps.

The procedure uses Mimir configuration options, and the compartment epochs in the runtime configuration.
The examples go from `N` to `M` read compartments,
so the new read compartments are `rc-N` to `rc-(M-1)`.

You can't decrease the number of read compartments.

## Overview

The number of read compartments decides which read compartment a series belongs to.
When the number increases, some series move to the new read compartments.
Their stored samples don't move,
so queries must know which read compartments held a series at which time.

The compartment epochs give this information to the distributors and the queriers.
See [Changing the number of read compartments](./sharding.md#changing-the-number-of-read-compartments).

Two settings control the number of read compartments:

- `-compartments.read.num-compartments` is the number of read compartments that exist.
  Every component has this option, with the same value.
- `compartments_epochs`, in the runtime configuration,
  is the number of read compartments that the series are sharded to over time.
  It can't be greater than the configured number.

The procedure deploys the new read compartments while they are empty,
and then moves the series to them in steps:

| Step | Compartment epochs                                   | Effect                                    |
| ---- | ---------------------------------------------------- | ----------------------------------------- |
| 1    | static `N`                                           | None. It pins the current sharding.       |
| 2    | static `N`                                           | The new read compartments run, but empty. |
| 3    | static `N`, migration `N` to `M` at 0%               | Queries also read the new compartments.   |
| 4    | static `N`, migration `N` to `M` at 1% to 100%       | The series move in steps.                 |
| 5    | static `N`, migration `N` to `M` at 100%, static `M` | Queries read one compartment per metric.  |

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
  So adding a compartment epoch doesn't move any series. Only the migrated percentage does.
- **Every percentage is a stable state.**
  In a migration compartment epoch, queries read both possible read compartments of each metric name.
  You can stay at a percentage for as long as you need, and you can decrease it again.
  The distributors can also use different percentages for a short time, while they reload the runtime configuration.
- **Queries must read a new read compartment before the first write to it.**
  Otherwise, they miss the samples.
  This is why the migration compartment epoch starts at 0%,
  and why the percentage only increases after every component has loaded it.
- **The final static compartment epoch must start late enough.**
  From its start, queries only read the read compartment for `M`.
  The distributors accept samples with a timestamp in the future, up to the creation grace period.
  A sample written before the percentage was 100 can have a timestamp after the start of the final compartment epoch,
  if that start is too early.
  Queries then don't find this sample.

## Before you begin

Make sure that:

1. Every component runs a version that routes the writes by the compartment epochs.
2. Every component loads the runtime configuration file that contains the compartment epochs,
   and all of them report the same hash of the compartment epochs.
3. No other rollout is in progress.
4. The cluster has capacity for the new read compartments at their full size.
   Each one gets about `1/M` of the series.
5. The existing ingesters have memory headroom.
   They keep the series that moved until the next head compactions,
   so the total number of in-memory series in the cell increases for some hours after each increase of the percentage.

## Step 1: Pin the current number of read compartments

If the runtime configuration has no compartment epochs, add one:

```yaml
compartments_epochs:
  - type: static
    read_compartments: N
```

If it has compartment epochs, the last one must be static with `N` read compartments. Then this step needs no change.

Don't continue until every component has loaded the compartment epoch.

To roll back, remove the compartment epoch.

## Step 2: Deploy the new read compartments

1. Create the blocks storage bucket of each new read compartment.
   A querier checks the buckets of all the configured read compartments at startup,
   and doesn't start if one of them is missing.
2. Create the topic of each new read compartment in the Kafka cluster of **every** write compartment.
   Don't rely on topic auto-creation,
   because the query-frontends read the topics but don't create them.
3. Set `-compartments.read.num-compartments` to `M` on every component.
4. Deploy the ingesters, block-builder-schedulers, block-builders, store-gateways, and compactors
   of each new read compartment, also with `M`.
   Configure them with the topic and the bucket of their read compartment.
   Set the read compartment ID with `-ingester.read-compartment-id`, `-store-gateway.read-compartment-id`,
   and `-compactor.read-compartment-id`.

The components can restart in any order.
The compartment epoch still has `N` read compartments,
so nothing writes to the new read compartments or queries them.

Don't continue until all of these are true:

- Every component runs with the new number.
  A component with the old number rejects a runtime configuration with a compartment epoch of `M` read compartments.
- Every new read compartment has active partitions with healthy ingesters in every zone.
  A query fails if it reads a read compartment that has no partitions,
  or that has a partition without a healthy ingester.
- The store-gateways, compactors, block-builder-schedulers, and block-builders of the new read compartments are ready.

To roll back, set the option to `N` again, and remove the components of the new read compartments.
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
- The new read compartments get queries, and the query error rate and latency didn't change.

To roll back, remove the migration compartment epoch.
This is only safe while the percentage has never been greater than 0.

## Step 4: Increase the migrated percentage

Increase `migrated_percent` in steps, for example 1, 10, 25, 50, and 100.

After each increase, wait until the existing ingesters have compacted the series that moved out of their heads.
With the default block range, this takes about 3 hours.
Wait longer after the larger steps, for example 1 day after 50 and after 100.

Before each increase, check that:

- Every component has loaded the current percentage.
- The ingesters of all read compartments have memory headroom, and consume their partitions without a growing lag.
- The new read compartments have the expected share of the series.
- The error rate and latency of writes and queries didn't change.
- The block-builder jobs of the new read compartments succeed, and their blocks are queryable.
- The rate of series rejected by the max series limit didn't change.

**Series limits.**
The max series limit applies to each read compartment separately.
A new read compartment uses the limit of the tenant, unless it has its own limit.
If you set limits for each read compartment, set them for the new ones before the first increase.
A series that moved counts in both read compartments until it's idle in the old one.

**Metadata.**
Metric metadata only moves at 100%.

To roll back, decrease the percentage, down to 0 if necessary.
The series go back to the existing read compartments.
Don't remove the migration compartment epoch or the new read compartments,
because the new read compartments now hold samples that exist nowhere else.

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

Its start must be a full hour,
and later than the time when the last distributor loaded 100% plus the largest creation grace period of all tenants.
The creation grace period is 10 minutes by default.

The writes don't change.
For samples after the start time, a query for one metric name reads one read compartment again.
Until then, such a query can read two.

To roll back, remove the static compartment epoch.
The migration compartment epoch at 100% then continues to apply.

## After the migration

Keep all the compartment epochs.
Queries need them to find the samples from before and during the migration.

When the samples from before the start of the final static compartment epoch are past the retention period of every tenant,
you can replace all the compartment epochs with one static compartment epoch with `M` read compartments and no start time.

To add more read compartments later, start again at step 1.
The final static compartment epoch is then the pinned one.
