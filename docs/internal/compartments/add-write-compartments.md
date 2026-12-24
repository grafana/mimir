# Add write compartments

You can increase the number of write compartments while the cell serves traffic.
This page gives the procedure and explains the order of its steps.

The procedure uses the settings of the Mimir Jsonnet library.
The examples go from `N` to `N+1` write compartments,
so the new write compartment is `wc-N`.

This page doesn't cover how to remove a write compartment.

## Overview

Every consumer of the write compartments' Kafka clusters
must read the new Kafka cluster _before_ a distributor writes to it.
The consumers are the ingesters, the block-builders, the block-builder-schedulers, and the query-frontends.
If the cell runs aggregators that consume the Kafka clusters of all write compartments,
the aggregators are consumers too.

An ingester that doesn't consume the new Kafka cluster
can't return the samples that were written through it.
The samples aren't lost,
because the ingester consumes them when it restarts with the new number of write compartments.
Until then, queries miss them.

An aggregator that doesn't consume the new Kafka cluster
computes its aggregates without the samples that were written through it.
These aggregates are too low,
and the aggregator doesn't compute them again when it restarts with the new number of write compartments.

For this reason, two settings control the number of write compartments:

- `compartments_write_consumers_count` is the number of write compartments
  that every component is configured with.
  It sets how many Kafka clusters the consumers read.
- `compartments_write_count` is the number of distributor pools that are deployed.
  It's the default of `compartments_write_consumers_count`,
  and it can't be greater than it.

The procedure increases `compartments_write_consumers_count`,
waits until every consumer runs with it,
and then increases `compartments_write_count`.

## Safety rules

- **A distributor accepts a larger number of write compartments.**
  It only uses the number at startup,
  to check that `-distributor.write-compartment-id` is lower than it.
- **A new Kafka cluster is empty until a distributor writes to it.**
  An ingester that starts to consume it has nothing to replay.
- **Strong read consistency tolerates a different number of write compartments.**
  The ingesters restart one at a time,
  so the query-frontends and the ingesters don't agree on the number of write compartments during the rollout.
  - An ingester ignores an offset for a Kafka cluster that it doesn't consume
    when the partition is empty there.
    It fails the query only when the offset shows records that it can't see.
    This only happens when the procedure isn't followed.
  - An ingester that gets no offset for a Kafka cluster
    waits for its own next poll of the last produced offset of that cluster.
    This makes the query slower.
    This only happens when the ingesters roll out before the query-frontends.
- **An aggregator tolerates an empty Kafka cluster.**
  An aggregator consumes each of its partitions from every Kafka cluster, or from none of them.
  It holds the records of a partition until every Kafka cluster has delivered the same time range.
  A Kafka cluster that is consumed to the end counts as delivered up to a short margin for clock skew,
  so the empty Kafka cluster of `wc-N` doesn't hold back the aggregates.
  When the distributors of `wc-N` start to write, the aggregator consumes the new records with no restart.
- **The load balancer needs no change.**
  The zonal distributor service selects the distributor Pods of all write compartments,
  and the load balancer spreads requests across Pods.
  A new Pod gets requests when it's ready and the load balancer has discovered it.
  The share of requests of the new write compartment is its share of the distributor Pods.
- **Rate limits need no change.**
  A new distributor counts in the global distributor ring a short time before it gets requests,
  so the per-distributor limit is slightly too low for that time.
  This is the same as in any scale-out of the distributors.
  The same scale-up policy limits how many distributors start in one step.

## Before you begin

Make sure that:

1. Every component runs a version
   that tolerates a different number of write compartments for strong read consistency.
2. No other rollout is in progress.
3. The cluster has nodes for the new distributor Pods.
   A node only runs the distributors of one write compartment,
   so the new pool needs its own nodes.

## Step 1: Provision the Kafka cluster of `wc-N`

1. Create the Kafka cluster.
   The Kafka address and the credentials that Mimir generates from the write compartment ID placeholder
   must resolve to it for the ID `N`.
2. Create one topic for each read compartment,
   with the same number of partitions as in the Kafka clusters of the other write compartments.
   Don't rely on topic auto-creation.
   Only the ingesters and the distributors create missing topics,
   and in step 2 the query-frontends roll out before them.
   A query-frontend fails the queries with strong read consistency while a topic of any Kafka cluster is missing.
3. Size the Kafka cluster for its share of the write requests,
   and for the fetches of the ingesters and block-builders of all read compartments.
4. Don't produce test records to the topics.
   The ingesters ingest them.
5. If the cell runs aggregators, make sure that they can connect to the Kafka cluster.
   An aggregator creates its own topic in every Kafka cluster when it starts.
   It doesn't start to consume a partition until it can read that partition from every Kafka cluster.

To roll back, delete the Kafka cluster.
Nothing uses it.

## Step 2: Make every consumer read the Kafka cluster of `wc-N`

1. Set `compartments_write_consumers_count` to `N+1`.
   Keep `compartments_write_count` at `N`.
2. Roll out the block-builders.
   A block-builder rejects a job that includes an unknown Kafka cluster,
   so the block-builders must know the new Kafka cluster before the schedulers do.
3. Roll out the block-builder-schedulers.
   They read the offsets of the new Kafka cluster when they start.
4. Roll out the query-frontends, including the ones that serve the rulers.
   Roll them out before the ingesters.
   Otherwise, an ingester with the new number gets no offset for the new Kafka cluster from the query-frontends.
   In each query with strong read consistency, it then waits for its own next poll of the last produced offset of that cluster.
   The poll interval is `-ingest-storage.kafka.last-produced-offset-poll-interval`.
5. Roll out the ingesters, with the usual zone-by-zone rollout.
6. If the cell runs aggregators, roll them out.
   The order relative to the other consumers doesn't matter.
   The Mimir Jsonnet library doesn't deploy the aggregators,
   so give them the same number of write compartments as `compartments_write_consumers_count`, not `compartments_write_count`.
   Otherwise, they get the new number only in step 3, together with the distributors of `wc-N`.

The other components also get the new number.
It changes nothing for them.

Don't continue to the next step until all of these are true:

- Every ingester of every read compartment and zone runs with the new number,
  and exports its Kafka reader metrics for the write compartment `N`.
- Every block-builder, block-builder-scheduler, and query-frontend runs with the new number,
  and fetches the offsets of the new Kafka cluster without errors.
- No query with strong read consistency failed during the rollout.
- If the cell runs aggregators, every aggregator runs with the new number,
  and consumes every partition that it owns from the Kafka cluster of `wc-N`.

From this step on,
each ingester divides its Kafka fetch and ingestion budgets across `N+1` Kafka clusters.

To roll back, set the previous value,
and roll out the same components in the reverse order.
No data is lost, because the Kafka cluster of `wc-N` is empty.

## Step 3: Deploy the distributors of `wc-N`

Set `compartments_write_count` to `N+1`.
The distributors that already run don't restart,
because their configuration doesn't change.

This creates the distributors of `wc-N` and their autoscaling.
It also changes the autoscaling of the other write compartments,
because each write compartment is scaled for an equal share of the zone's load:

- The new pool scales up to its share.
  The scale-up policy limits each step.
- The other pools scale down to their smaller share,
  after their scale-down stabilization period.

The new pool must reach its share before the other pools start to scale down.
If it can't, for example because no nodes are free for it,
set `compartments_write_count` back to `N`.
This is safe, because the consumers continue to read the Kafka cluster of `wc-N`.

To control the size of the new pool by hand:

1. Disable the autoscaling of the new write compartment, and give it a static number of replicas.
2. Increase that number in steps.
3. Enable its autoscaling.

While the new pool scales up, check that:

- The rate of records produced to the Kafka cluster of `wc-N` grows to an equal share.
- The ingesters' consumption lag for the write compartment `N` stays low.
- The latency of the queries with strong read consistency doesn't change.
- The rate of requests rejected by the rate limits doesn't change.
- The block-builder jobs include the Kafka cluster of `wc-N` and succeed.
- If the cell runs aggregators, their consumption lag for the write compartment `N` stays low.

## Step 4: Clean up

Remove the explicit value of `compartments_write_consumers_count`,
so that it follows `compartments_write_count` again.

## Roll back after the first write

After the first write to `wc-N`,
you can remove the distributors of `wc-N` at any time.
To do this, decrease `compartments_write_count`.

Don't decrease `compartments_write_consumers_count`
while the Kafka cluster of `wc-N` holds records that an ingester can still replay,
that the block-builders didn't put into blocks,
or that the aggregators didn't consume.

If you decrease it later, and then recreate the Kafka cluster or the topics of `wc-N`,
delete the ingesters' offset files of `wc-N` before you increase it again.
Otherwise, an ingester can resume from its old offset and skip records of the new topics.

## Add more than one write compartment

The procedure is the same for more than one new write compartment.
The change to the autoscaling in step 3 is larger.
Check the scale-up more closely, or control the size of the new pools by hand.
