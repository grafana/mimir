# Adding write compartments

The number of write compartments can increase while the cell serves traffic.
This page gives the procedure and the reasons for the order of its steps.
It uses the settings of the Mimir Jsonnet library.
The examples go from `N` to `N+1` write compartments,
so the new write compartment is `wc-N`.

Removing a write compartment is not covered.

## The rule behind the procedure

Every consumer of the write compartments' Kafka clusters
must read the new Kafka cluster **before** a distributor writes to it.
The consumers are the ingesters, the block-builders, the block-builder-schedulers and the query-frontends.

An ingester that does not consume the new Kafka cluster
can't return the samples that were written through it.
The samples are not lost,
because the ingester consumes them when it restarts with the new number of write compartments.
But until then, queries miss them.

For this reason, two settings control the number of write compartments:

- `compartments_write_consumers_count` is the number of write compartments
  that every component is configured with.
  It sets how many Kafka clusters the consumers read.
- `compartments_write_count` is the number of distributor pools that are deployed.
  It is the default of the setting above,
  and it can't be greater than it.

The procedure increases the first setting,
waits until every consumer runs with it,
and then increases the second setting.

## Why the steps are safe

- **A distributor accepts a larger number of write compartments.**
  It only uses the number to check its own write compartment ID.
- **A new Kafka cluster is empty until a distributor writes to it.**
  An ingester that starts to consume it has nothing to replay.
- **Strong read consistency tolerates a different number of write compartments.**
  The ingesters restart one at a time,
  so the query-frontends and the ingesters do not agree on the number of write compartments during the rollout.
  An ingester that gets an offset for a Kafka cluster that it does not consume
  ignores it when the partition is empty there.
  It fails the query only when the offset shows that records exist that it can't see,
  which can only happen when the rule above is broken.
  An ingester that gets no offset for a Kafka cluster
  waits for the next poll of the last produced offset of that cluster,
  which makes the query slower.
  This only happens when the ingesters roll out before the query-frontends.
- **The load balancer needs no change.**
  The zonal distributor service selects the distributor pods of all write compartments,
  and the load balancer spreads requests across pods.
  A new pod gets requests when it is ready and the load balancer has discovered it.
  The share of requests of the new write compartment is its share of the distributor pods.
- **Rate limits need no change.**
  A new distributor counts in the global distributor ring a short time before it gets requests,
  so the per-distributor limit is slightly too low for that time.
  This is the same as in any scale-out of the distributors,
  and the same scale-up policy limits how many distributors start in one step.

## Procedure

### Step 0: Checks before you start

1. Every component runs a version
   that tolerates a different number of write compartments for strong read consistency.
2. No other rollout is in progress.
3. There is node capacity for the new distributor pods.
   A node only runs the distributors of one write compartment,
   so the new pool needs its own nodes.

### Step 1: Provision the Kafka cluster of `wc-N`

1. Create the Kafka cluster.
   The Kafka address and the credentials that Mimir generates from the write compartment ID placeholder
   must resolve to it for the ID `N`.
2. Create one topic for each read compartment,
   with the same number of partitions as in the Kafka clusters of the other write compartments.
   Do not rely on topic auto-creation,
   because it uses the default number of partitions of the Kafka cluster,
   and the block-builder-scheduler can't handle partitions that appear after it started.
3. Size the Kafka cluster for its share of the write requests,
   and for the fetches of the ingesters and block-builders of all read compartments.
4. Do not produce test records to the topics.
   The ingesters ingest them.

To roll back, delete the Kafka cluster.
Nothing uses it.

### Step 2: Make every consumer read the Kafka cluster of `wc-N`

Set `compartments_write_consumers_count` to `N+1`.
Keep `compartments_write_count` at `N`.

Roll out the components in this order:

1. The block-builders.
   A block-builder rejects a job that includes a Kafka cluster that it does not know,
   so they must know the new Kafka cluster before the schedulers do.
2. The block-builder-schedulers.
   They read the offsets of the new Kafka cluster when they start.
3. The query-frontends, including the ones that serve the rulers.
   They must roll out before the ingesters.
   An ingester with the new number that gets offsets from a query-frontend with the old number
   waits up to `-ingest-storage.kafka.last-produced-offset-poll-interval` in each query with strong read consistency.
4. The ingesters, with the usual zone-by-zone rollout.

The other components also get the new number.
It changes nothing for them.

Do not continue until all of these are true:

- Every ingester of every read compartment and zone runs with the new number,
  and exports its Kafka reader metrics for the write compartment `N`.
- Every block-builder, block-builder-scheduler and query-frontend runs with the new number,
  and fetches the offsets of the new Kafka cluster without errors.
- No query with strong read consistency failed during the rollout.

From this step on,
each ingester divides its Kafka fetch and ingestion budgets across `N+1` Kafka clusters.

To roll back, set the previous value.
It is another rollout of the same components, in the reverse order,
and no data is lost because the Kafka cluster of `wc-N` is empty.

### Step 3: Deploy the distributors of `wc-N`

Set `compartments_write_count` to `N+1`.
The distributors that already run do not restart,
because their configuration does not change.

This creates the distributors of `wc-N` and their autoscaling.
It also changes the autoscaling of the other write compartments,
because each write compartment is scaled for an equal share of the zone's load:

- The new pool scales up to its share.
  The scale-up policy limits each step.
- The other pools scale down to their smaller share,
  after their scale-down stabilization period.

The new pool must reach its share before the other pools start to scale down.
If it can't, for example because there are no nodes for it,
set `compartments_write_count` back to `N`.
This is safe,
because the consumers continue to read the Kafka cluster of `wc-N`.

To control the size of the new pool by hand,
disable the autoscaling of the new write compartment and give it a static number of replicas,
increase that number in steps,
and then enable its autoscaling.

Check these while the new pool scales up:

- The rate of records produced to the Kafka cluster of `wc-N` grows to an equal share.
- The ingesters' consumption lag for the write compartment `N` stays low.
- The latency of the queries with strong read consistency does not change.
- The rate of requests rejected by the rate limits does not change.
- The block-builder jobs include the Kafka cluster of `wc-N` and succeed.

### Step 4: Clean up

Remove the explicit value of `compartments_write_consumers_count`,
so that it follows `compartments_write_count` again.

## After the first write to the new write compartment

The distributors of `wc-N` can be removed at any time by decreasing `compartments_write_count`.

`compartments_write_consumers_count` must **not** decrease
while the Kafka cluster of `wc-N` holds records that an ingester can still replay,
or that the block-builders did not put into blocks.

## Adding more than one write compartment

The procedure is the same for more than one new write compartment.
The change to the autoscaling in step 3 is larger,
so check the scale-up more closely,
or control the size of the new pools by hand.
