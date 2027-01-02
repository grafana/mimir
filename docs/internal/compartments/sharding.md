# Sharding

Compartments use **two levels of sharding**: a series is first assigned to a read compartment, and then
to a partition within that compartment.

## Two-level sharding

1. **To a read compartment, by metric name.** Each series (and each metadata item) is assigned to a read
   compartment by hashing the tenant and the routing metric name:

   ```
   routing_name     = strip_classic_histogram_suffix(metric_name)
   slot             = mix32(hash(user_id, routing_name)) >> 16
   read_compartment = slot_table[slot]
   ```

   Before hashing, a trailing `_bucket`, `_sum`, or `_count` suffix is removed when a non-empty base
   name remains. This sends all series of a classic histogram (`<name>_bucket`, `<name>_sum`, and
   `<name>_count`), along with its base name `<name>` (metadata and any native histogram of the same
   name), to the same read compartment. Because routing only inspects the metric name, other metrics
   ending in those suffixes (such as a summary's `_sum` and `_count` series) also route with their
   base name.

   The slot table has 65536 slots and is built from the number of read compartments. Each compartment
   owns its fair share of slots. Adding one compartment moves only the slots of its fair share, and
   only into the new compartment.

   The assignment is per tenant: because the user ID is part of the hash, the same metric name can map
   to different compartments for different tenants.

2. **To a partition, by series labels.** Within a read compartment, the series is assigned to a partition
   using the existing series label-hash sharding that Mimir already uses.

## Sharded for the consumer, not the producer

Sharding is driven by the **read** side. The distributor shards across `N` topics, where `N` is the
number of **read** compartments. The number of write compartments can differ and is a deployment
concern; it does not change how series are sharded.

The number of read compartments can increase while the cell runs. See
[Changing the number of read compartments](#changing-the-number-of-read-compartments).

## Changing the number of read compartments

The number of read compartments can only increase. Data that is already stored does not move: each read
compartment keeps its data until the data reaches the end of its retention period.

A list of **compartment epochs** in the runtime configuration defines the number of read compartments
over time. The first compartment epoch has no start time. Each other compartment epoch starts at a full
hour. A compartment epoch ends when the next compartment epoch starts. There are two types of
compartment epochs:

- A **static** compartment epoch has a fixed number of read compartments.
- A **migration** compartment epoch moves the series from one number of read compartments to a larger
  number.

When there are no compartment epochs, the configured number of read compartments applies at all times.

When a sample is written, its compartment epoch is selected by the sample timestamp, not by the current
time. So the read path can find the read compartment of a sample from the time range of the query. A
series can have its older samples in one read compartment and its newer samples in a different read
compartment.

One write request can have samples of a series in more than one compartment epoch. When these
compartment epochs put the series into different read compartments, the distributor splits the series
into one part for each read compartment. Each sample goes to the read compartment of its own compartment
epoch. If the distributor routed all the samples of the series by one timestamp, some samples could go to
a read compartment that the queries of their time range do not read. Histograms and exemplars are routed
by their own timestamps in the same way.

Only one part keeps the created timestamp of the series and the start timestamps of its samples and
histograms. The ingesters and the block-builders use them only to write a zero sample before a sample or
histogram, never before an exemplar. So the part with the earliest sample or histogram that is not older
than the created timestamp keeps them.

The max series limit counts the series once in each read compartment that it goes to. When the max series
limit of one read compartment rejects the series, only the part in that read compartment is dropped.

Metadata has no timestamp, so the distributor routes it with the compartment epoch of the current time.
A series without samples, histograms and exemplars has no timestamp and nothing to write. The distributor
does not write it, and the max series limit does not count it.

During a migration compartment epoch, each metric name has two possible read compartments: the read
compartment for the old number and the read compartment for the new number. When the two are the same,
the metric name does not move. When they are different, a hash of the series labels selects the read
compartment of each series:

- The migrated percentage sets the share of the moving series that go to the read compartment for the
  new number. The operator increases it in steps, so a metric name with many series moves step by step.
- A series that moves at a lower percentage also moves at a higher percentage.
- Metadata has no series labels. It stays in the read compartment for the old number until the migrated
  percentage is 100.

A query reads the read compartments of each compartment epoch that its time range overlaps, and the
time range includes the lookback of the query. For a migration compartment epoch, the query reads both
possible read compartments of each metric name. A read compartment that no compartment epoch of the
time range uses is not queried.

The ingesters only hold the samples from the ingester lookback period before the current time to the
creation grace period after the current time. So a query to the ingesters only uses the compartment
epochs of that period. A query without a time range, such as a metadata or cardinality query, reads the
read compartments of all the compartment epochs of that period.

Every distributor and querier must load the same compartment epochs. Each component exports a hash of
the compartment epochs that it loaded, so that a difference is visible.

## Tenant shard size

The tenant shard size is applied in its entirety to each read compartment's ring (partitions, store-gateways
and compactors), clamped to the ring's size. It isn't divided across the compartments, and `0` means the
whole ring. So a tenant uses up to the shard size in every compartment it has series in, and at least one
partition in each of them.

Adding a read compartment doesn't change the existing shards. Changing the shard size follows the usual
procedure: increasing is safe, and decreasing means lowering the write shard size, waiting for the TSDB
retention, and then lowering the read shard size.

## Why the metric name is the segmentation label

The purpose of a segmentation label is that a query can be served from only the compartments that hold
the selected values. If a compartment has a problem, only queries that need data from that compartment
are affected — which is what reduces the query blast radius.

A good segmentation label has two properties:

1. The majority of queries filter it with an equality matcher.
2. Series are well distributed across its value space.

In the Prometheus ecosystem the **metric name** fits well: there are typically many distinct metric
names, and they are referenced in nearly every query. Conceptually this is similar to a partition key
in systems such as DynamoDB or Google Spanner, where data is sharded by a well-defined key.

In the OTLP ecosystem the choice is harder: tenants often have a very large number of series but
relatively few distinct metric names, so an OTLP tenant may need a different segmentation label (for
example `cluster` or `namespace`) that most of its queries match with equality.

### Outcome of the largest-tenants analysis

An analysis of the largest Grafana Labs tenants reached two conclusions:

- No tenant had a good segmentation label other than the metric name.
- The metric name is a good segmentation candidate for most tenants.

The table below reports the per-tenant outcome for every analysed tenant (see the column legend below
it). Each tenant is shown as an anonymized letter.

| Tenant | Ecosystem  | Unique names | Series dist | Top metric series % | Queries shardable | Avg metrics / query |
| ------ | ---------- | ------------ | ----------- | ------------------- | ----------------- | ------------------- |
| A      | Prometheus | 29061        | 0.91        | 4%                  | 90%               | 1.53                |
| B      | Prometheus | 80942        | 0.96        | 4%                  | 100%              | 1.52                |
| C      | Prometheus | 51642        | 0.98        | 1%                  | 87%               | 1.76                |
| D      | Prometheus | 48454        | 0.68        | 20%                 | 97%               | 1.34                |
| E      | Prometheus | 82321        | 0.92        | 4%                  | 94%               | 1.33                |
| F      | Prometheus | 5527667      | 0.99        | 3%                  | 100%              | 1.01                |
| G      | Prometheus | 12520        | 0.93        | 7%                  | 99%               | 1.51                |
| H      | Prometheus | 47837        | 0.94        | 3%                  | 100%              | 1.31                |
| I      | Prometheus | 34744        | 0.93        | 4%                  | 100%              | 1.13                |
| J      | Prometheus | 13474        | 0.70        | 36%                 | 96%               | 1.05                |
| K      | OTLP       | 110268       | 0.99        | 4%                  | 96%               | 1.15                |
| L      | OTLP       | 7905         | 0.79        | 16%                 | 77%               | 2.13                |
| M      | OTLP       | 7899         | 0.81        | 11%                 | 76%               | 2.13                |
| N      | OTLP       | 8237         | 0.87        | 8%                  | 77%               | 2.14                |
| O      | OTLP       | 90205        | 0.82        | 19%                 | 100%              | 1.10                |
| P      | OTLP       | 15029        | 0.93        | 6%                  | 87%               | 1.37                |
| Q      | OTLP       | 5883         | 1.00        | 1%                  | 85%               | 1.60                |
| R      | OTLP       | 7601         | 0.75        | 20%                 | 96%               | 1.26                |
| S      | OTLP       | 449          | 0.20        | 85%                 | 100%              | 1.87                |
| T      | OTLP       | 5043         | 0.97        | 4%                  | 100%              | 1.42                |
| U      | OTLP       | 2901         | 0.70        | 33%                 | 96%               | 1.05                |
| V      | OTLP       | 1199         | 0.87        | 9%                  | 95%               | 1.63                |
| W      | OTLP       | 7194         | 0.87        | 8%                  | 100%              | 1.86                |
| X      | OTLP       | 855          | 1.00        | 2%                  | 99%               | 1.06                |
| Y      | OTLP       | 6018         | 0.85        | 12%                 | 90%               | 1.48                |
| Z      | OTLP       | 5970         | 0.93        | 7%                  | 93%               | 1.28                |
| AA     | OTLP       | 120196       | 0.90        | 3%                  | 100%              | 1.00                |

Column legend:

- **Tenant** — anonymized tenant identifier.
- **Ecosystem** — metric ecosystem (Prometheus or OTLP).
- **Unique names** — number of distinct metric names.
- **Series dist** — how evenly series are spread across metric names (0–1; higher means more even, lower
  means concentrated on few names; **higher is better**).
- **Top metric series %** — share of all series that belong to the single highest-cardinality metric name
  (**lower is better**).
- **Queries shardable** — share of queries that can be sharded by metric name, i.e. that filter the
  metric name with an equality matcher (**higher is better**).
- **Avg metrics / query** — average number of distinct metric names referenced per query
  (**lower is better**).

Takeaway: for nearly all tenants the large majority of queries can be sharded by metric name, and for
most tenants no single metric name dominates the series. A minority of tenants concentrate a large
fraction of their series on one metric name (low "Series dist", high "Top metric series %").

### Caveat: limited blast-radius reduction in some cases

The blast-radius reduction is limited when:

- A tenant concentrates a large fraction of its series or queries on a single metric name, so most of
  its load still lands on one compartment.
- A query spans many metric names (many vector selectors, or metric-less queries), since each selector
  may resolve to a different compartment and the query then touches many (or all) of them.
