---
aliases:
  - ../configuring/about-versioning/
description: Learn about guarantees for this Grafana Mimir major release.
menuTitle: Versioning
title: About Grafana Mimir versioning
weight: 35
---

# About Grafana Mimir versioning

This topic describes our guarantees for this Grafana Mimir major release.

## Flags, configuration, and minor version upgrades

Upgrading Grafana Mimir from one minor version to the next minor version should work, but we don't want to bump the major version every time we remove a configuration parameter.
We will keep [deprecated features](#deprecated-features) in place for two minor releases.
You can use the `deprecated_flags_inuse_total` metric to generate an alert that helps you determine if you're using a deprecated flag.

These guarantees don't apply to [experimental features](#experimental-features).

## Reading old data

The Grafana Mimir maintainers commit to ensuring that future versions can read data written by versions within the last two years.
In practice, we expect to be able to read data written more than two years ago, but a minimum of two years is our guarantee.

## API Compatibility

Grafana Mimir strives to be 100% compatible with the Prometheus HTTP API which is by default served by endpoints with the /prometheus HTTP path prefix `/prometheus/*`.

We consider any deviation from this 100% API compatibility to be a bug, except for the following scenarios:

- Additional API endpoints for creating, removing, modifying alerts, and recording rules.
- Additional APIs that push metrics (under `/prometheus/api/push`).
- Additional API endpoints for management of Grafana Mimir, such as the ring. These APIs are not included in any compatibility guarantees.
- [Delete series API](https://prometheus.io/docs/prometheus/latest/querying/api/#delete-series).

## Experimental features

Grafana Mimir is an actively developed project and we encourage the introduction of new features and capabilities.
Not everything in each release of Grafana Mimir is considered production-ready.
We mark as "Experimental" all features and flags that we don't consider production-ready.

We do not guarantee backwards compatibility for experimental features and flags.
Experimental configuration and flags are subject to change.

The following features are currently experimental:

- Auth
  - Label-Based Access Control (LBAC) for metric read queries
    - `-auth.label-access-control-enabled`
- Cost attribution
  - Configure labels for cost attribution
    - `cost_attribution_labels_structured`
  - Configure cost attribution limits, such as cardinality:
    - `-validation.max-cost-attribution-cardinality`
  - Configure cooldown periods and eviction intervals for cost attribution
    - `-validation.cost-attribution-cooldown`
    - `-cost-attribution.eviction-interval`
  - Configure the metrics endpoint dedicated to cost attribution
    - `-cost-attribution.registry-path`
  - Configure the cost attribution cleanup process run interval
    - `-cost-attribution.cleanup-interval`
- Alertmanager
  - Health check grace period for connections to other replicas (`-alertmanager.alertmanager-client.health-check-grace-period`)
- Block-builder
  - Verify blocks before uploading them to object storage (`-block-builder.verify-blocks-before-upload`)
- Compactor
  - Limit blocks processed in each compaction cycle. Blocks uploaded prior to the maximum lookback aren't processed.
    - `-compactor.max-lookback`
  - Limit how many block indexes are validated for health concurrently during a compaction job.
    - `-compactor.block-health-validation-concurrency`
  - The `cortex_bucket_index_size_bytes` metric, which reports the uncompressed size of each tenant's bucket index
- Compactor scheduler
  - Coordinate compactors through a shared job queue and expose additional metrics about pending and active compaction work.
    - `-compactor-scheduler.*`
    - `-compactor.scheduler-client.*`
- Ruler
  - Allow defining limits on the maximum number of rules allowed in a rule group by namespace and the maximum number of rule groups by namespace. If set, this supersedes the `-ruler.max-rules-per-rule-group` and `-ruler.max-rule-groups-per-tenant` limits.
  - `-ruler.max-rules-per-rule-group-by-namespace`
  - `-ruler.max-rule-groups-per-tenant-by-namespace`
  - Allow protecting rule groups from modification by namespace. Rule groups can always be read, and you can use the `X-Mimir-Ruler-Override-Namespace-Protection` header with namespace names as values to override protection from modification.
  - `-ruler.protected-namespaces`
  - Allow control over independent rules to be evaluated concurrently as long as they exceed a certain threshold on their rule group last duration runtime against their interval. We have both a limit on the number of rules that can be executed per ruler and per tenant:
  - `-ruler.max-independent-rule-evaluation-concurrency`
  - `-ruler.max-independent-rule-evaluation-concurrency-per-tenant`
  - `-ruler.independent-rule-evaluation-concurrency-min-duration-percentage`
  - `-ruler.rule-evaluation-write-enabled`
  - Push rule-result series to remote distributors over native gRPC instead of using the internal distributor.
    - `-ruler.distributor.address`
    - `-ruler.distributor.remote-timeout`
  - Allow control over rule sync intervals.
    - `ruler.outbound-sync-queue-poll-interval`
    - `ruler.inbound-sync-queue-poll-interval`
  - Debounce ring-change-triggered rule syncs.
    - `-ruler.ring-change-debounce`
    - `-ruler.ring-change-max-debounce`
  - Keep evaluating rule groups on shutdown after leaving the ring, so other rulers can take them over (`-ruler.shutdown-handover-period`)
  - `-ruler.min-rule-evaluation-interval`
  - Attach headers identifying the rule being evaluated to the queries sent to the query-frontend.
    - `-ruler.query-frontend.enable-rule-detail-headers`
  - Configure metric and label name validation scheme
    - `-validation.name-validation-scheme`
  - Health check grace period for connections to other replicas (`-ruler.client.health-check-grace-period`)
  - Encode the namespaces of the list rule groups API response at the same time (`-ruler.list-rules-encode-concurrency`)
- Distributor
  - Influx ingestion
    - `/api/v1/push/influx/write` endpoint
    - `-distributor.influx-endpoint-enabled`
    - `-distributor.max-influx-request-size`
  - Limit exemplars per series per request
    - `-distributor.max-exemplars-per-series-per-request`
  - Limit OTLP write request byte size
    - `-distributor.max-otlp-request-size`
  - Enforce a maximum pool buffer size for write requests
    - `-distributor.max-request-pool-buffer-size`
  - Enable conversion of OTel start timestamps to Prometheus zero samples to mark series start
    - `-distributor.otel-created-timestamp-zero-ingestion-enabled`
  - Promote a certain set of OTel resource attributes to labels
    - `-distributor.otel-promote-resource-attributes`
  - Allow keeping OpenTelemetry `service.instance.id`, `service.name` and `service.namespace` resource attributes in `target_info` on top of converting them to the `instance` and `job` labels.
    - `-distributor.otel-keep-identifying-resource-attributes`
  - Enable conversion of OTel explicit bucket histograms into native histograms with custom buckets.
    - `-distributor.otel-convert-histograms-to-nhcb`
  - Enable promotion of OTel scope metadata to metric labels
    - `-distributor.otel-promote-scope-metadata`
  - Enable native ingestion of delta OTLP metrics. This means storing the raw delta sample values without converting them to cumulative values and having the metric type set to "Unknown". Delta support is in an early stage of development. The ingestion and querying process is likely to change over time. You can find considerations around querying and gotchas in the [corresponding Prometheus documentation](https://prometheus.io/docs/prometheus/3.4/feature_flags/#otlp-native-delta-support).
    - `distributor.otel-native-delta-ingestion`
  - Configure metric and label name validation scheme
    - `-validation.name-validation-scheme`
  - Configure metric and label name translation strategy in OTLP endpoint
    - `-distributor.otel-translation-strategy`
  - `cortex_distributor_otlp_requests_with_job_or_instance_resource_attribute_total` metric. Counts OTLP requests, per tenant, whose payload carries `job` or `instance` as a raw resource attribute key. Temporary measurement metric to inform work on the [OpenTelemetry specification](https://github.com/open-telemetry/opentelemetry-specification/pull/4956); will be removed once we have collected enough data.
  - Configure how to handle label values over the length limit
    - `-validation.label-value-length-over-limit-strategy`
  - Reject series carrying a value for a label name whose distinct label value bytes have reached `label_value_bytes_metric_threshold`
    - `-validation.blocked-label-names-for-label-value-bytes`
  - Enforce the out-of-order time window on the distributor when `past_grace_period` is 0
    - `-validation.enforce-out-of-order-window-on-distributor`
  - Ingester health check grace period (`-distributor.ingester-health-check-grace-period`)
  - Evaluate HA deduplication per timeseries within a write request instead of using the first series' labels for the whole request
    - `-distributor.ha-tracker.per-sample-dedupe`
  - Merge timeseries that share the same label set and created timestamp within a single write request, so that duplicate samples within that same request are deduplicated and counted instead of being silently dropped by ingesters
    - `-distributor.merge-duplicate-timeseries`
- Ingester
  - `cortex_ingester_tsdb_head_chunks_max_mmapped` metric. Reports the maximum, across all per-tenant TSDBs, of the maximum number of head chunks memory-mapped for any individual series during the last memory-mapping pass. Temporary measurement metric; will be removed once we have collected enough data.
  - Add variance to chunks end time to spread writing across time (`-blocks-storage.tsdb.head-chunks-end-time-variance`)
  - Snapshotting of in-memory TSDB data on disk when shutting down (`-blocks-storage.tsdb.memory-snapshot-on-shutdown`)
  - Per-tenant float chunk encoding selection (`-blocks-storage.tsdb.float-chunk-encoding`)
  - Per-tenant V4 TSDB index writing (`-blocks-storage.tsdb.index-v4-enabled`). Disabled by default. Upgrade all block readers before enabling V4 writes or uploading V4 blocks. The ingester and block-builder read the setting when they open the tenant TSDB. The compactor reads it at the start of each tenant compaction pass, or for each job when using the compactor scheduler. Disabling V4 writes does not convert existing V4 blocks. The compactor symbol table size threshold applies only to V2 output blocks. V4 embeds symbol samples and the postings directory in the index, so no sparse index-header sidecar is needed. Store-gateways still keep a local index-header. V4 page bounds let store-gateways estimate postings reads before loading value pages and defer expensive matcher scans to series filtering.
  - Per-tenant histogram chunk encoding selection (`-blocks-storage.tsdb.histogram-chunk-encoding`)
  - Out-of-order samples ingestion (`-ingester.out-of-order-time-window`)
  - Shipper labeling out-of-order blocks before upload to cloud storage (`-ingester.out-of-order-blocks-external-label-enabled`)
  - Early TSDB Head compaction to reduce in-memory series:
    - `-blocks-storage.tsdb.early-head-compaction-min-in-memory-series`
    - `ingester_limits.early_head_compaction_min_in_memory_series` (runtime configuration)
    - `-blocks-storage.tsdb.early-head-compaction-min-estimated-series-reduction-percentage`
  - Per-tenant early TSDB Head compaction based on owned series count:
    - `-ingester.early-head-compaction-owned-series-threshold`
    - `-ingester.early-head-compaction-min-estimated-series-reduction-percentage`
  - Early TSDB Head compaction of non-owned series after ring changes:
    - `-ingester.early-compaction-non-owned-series-enabled`
    - `-ingester.early-compaction-non-owned-series-min-grace-period`
    - `-ingester.early-compaction-non-owned-series-max-grace-period`
  - Timely head compaction (`-blocks-storage.tsdb.timely-head-compaction-enabled`)
  - Per-label-name metric threshold on the total size of distinct label values:
    - `ingester_limits.label_value_bytes_metric_threshold` (runtime configuration)
    - `label_value_bytes_metric_threshold` (per-tenant override)
  - Logging the tenant and labels of series that have both float samples and native histograms in a write request (`-ingester.log-series-with-floats-and-histograms`)
  - Count owned series and use them to enforce series limits:
    - `-ingester.track-ingester-owned-series`
    - `-ingester.use-ingester-owned-series-for-limits`
    - `-ingester.owned-series-update-interval`
  - Per-ingester circuit breaking based on requests timing out or hitting per-instance limits
    - `-ingester.push-circuit-breaker.enabled`
    - `-ingester.push-circuit-breaker.failure-threshold-percentage`
    - `-ingester.push-circuit-breaker.failure-execution-threshold`
    - `-ingester.push-circuit-breaker.thresholding-period`
    - `-ingester.push-circuit-breaker.cooldown-period`
    - `-ingester.push-circuit-breaker.initial-delay`
    - `-ingester.push-circuit-breaker.request-timeout`
    - `-ingester.read-circuit-breaker.enabled`
    - `-ingester.read-circuit-breaker.failure-threshold-percentage`
    - `-ingester.read-circuit-breaker.failure-execution-threshold`
    - `-ingester.read-circuit-breaker.thresholding-period`
    - `-ingester.read-circuit-breaker.cooldown-period`
    - `-ingester.read-circuit-breaker.initial-delay`
    - `-ingester.read-circuit-breaker.request-timeout`
  - Reactive concurrency limiters
    - `-distributor.reactive-limiter.enabled`
    - `-distributor.reactive-limiter.min-limit`
    - `-distributor.reactive-limiter.max-limit`
    - `-distributor.reactive-limiter.initial-limit`
    - `-distributor.reactive-limiter.max-limit-factor`
    - `-distributor.reactive-limiter.recent-window-min-duration`
    - `-distributor.reactive-limiter.recent-window-max-duration`
    - `-distributor.reactive-limiter.recent-window-min-samples`
    - `-distributor.reactive-limiter.recent-quantile`
    - `-distributor.reactive-limiter.baseline-window-age`
    - `-distributor.reactive-limiter.correlation-window`
    - `-distributor.reactive-limiter.initial-rejection-factor`
    - `-distributor.reactive-limiter.max-rejection-factor`
    - `-ingester.push-reactive-limiter.enabled`
    - `-ingester.push-reactive-limiter.min-limit`
    - `-ingester.push-reactive-limiter.max-limit`
    - `-ingester.push-reactive-limiter.initial-limit`
    - `-ingester.push-reactive-limiter.max-limit-factor`
    - `-ingester.push-reactive-limiter.recent-window-min-duration`
    - `-ingester.push-reactive-limiter.recent-window-max-duration`
    - `-ingester.push-reactive-limiter.recent-window-min-samples`
    - `-ingester.push-reactive-limiter.recent-quantile`
    - `-ingester.push-reactive-limiter.baseline-window-age`
    - `-ingester.push-reactive-limiter.correlation-window`
    - `-ingester.push-reactive-limiter.initial-rejection-factor`
    - `-ingester.push-reactive-limiter.max-rejection-factor`
    - `-ingester.read-reactive-limiter.enabled`
    - `-ingester.read-reactive-limiter.min-limit`
    - `-ingester.read-reactive-limiter.max-limit`
    - `-ingester.read-reactive-limiter.initial-limit`
    - `-ingester.read-reactive-limiter.max-limit-factor`
    - `-ingester.read-reactive-limiter.recent-window-min-duration`
    - `-ingester.read-reactive-limiter.recent-window-max-duration`
    - `-ingester.read-reactive-limiter.recent-window-min-samples`
    - `-ingester.read-reactive-limiter.recent-quantile`
    - `-ingester.read-reactive-limiter.baseline-window-age`
    - `-ingester.read-reactive-limiter.correlation-window`
    - `-ingester.read-reactive-limiter.initial-rejection-factor`
    - `-ingester.read-reactive-limiter.max-rejection-factor`
    - `-ingester.rejection-prioritizer.calibration-interval`
  - Postings for matchers cache sharing and invalidation. Sharing allows caches to be shared across multiple TSDBs. Invalidation allows cache entries to be marked as invalid, after which they'll be lazily evicted when they hit their normal TTL or when the cache hits its max size.
    - `-blocks-storage.tsdb.shared-postings-for-matchers-cache`
    - `-blocks-storage.tsdb.head-postings-for-matchers-cache-invalidation`
    - `-blocks-storage.tsdb.head-postings-for-matchers-cache-versions`
  - Index lookup planning comparison to validate planning correctness
    - `-blocks-storage.tsdb.index-lookup-planning.enabled`
    - `-blocks-storage.tsdb.index-lookup-planning.comparison-portion`
  - Head statistics refresh on head series count change
    - `-blocks-storage.tsdb.index-lookup-planning.statistics-change-check-frequency`
    - `-blocks-storage.tsdb.index-lookup-planning.statistics-change-ratio`
    - `-blocks-storage.tsdb.index-lookup-planning.statistics-change-min-series`
  - Per-tenant max number of active series additional custom trackers is configurable via `-validation.max-active-series-additional-custom-trackers`.
  - File based Kafka consumer group offset tracking enforcement
    - `-ingest-storage.kafka.consumer-group-offset-commit-file-enforced`
  - Shared tenant-fair compute worker pool (first used by the label-values-cardinality endpoint)
    - `-ingester.compute-workers`
    - `-ingester.label-values-count-chunk-size`
  - WarpStream-aware Kafka producer backend
    - `-ingest-storage.kafka.backend`
    - all flags beginning with `-ingest-storage.kafka.warpstream-`
  - Kafka write request timeout overhead
    - `-ingest-storage.kafka.write-timeout-overhead`
  - Highest Kafka ApiVersions request version
    - `-ingest-storage.kafka.api-versions-max-version`
  - Largest decompressed size of a fetched Kafka record batch
    - `-ingest-storage.kafka.max-decompress-batch-bytes`
- Querier
  - [Query cost estimation HTTP endpoints](../../references/http-api/#query-cost) `/api/v1/query_cost` and `/api/v1/query_range_cost`
    - `-querier.experimental-query-cost-api-enabled`
    - `-querier.query-cost-estimated-scrape-interval`
  - Streaming label/value search HTTP endpoints `/api/v1/search/{metric_names,label_names,label_values}` returning NDJSON, mirroring the [Prometheus search API](https://github.com/prometheus/prometheus/pull/18573) (`-querier.experimental-search-api-enabled`).
    - The `search` parameter, and the `substring` and `substring_left` values of the `algorithm` parameter.
    - Cursor pagination: the `cursor` parameter and the `next_cursor` field of the response trailer.
    - The `/api/v1/search/metadata` endpoint, which only Mimir provides.
    - The largest `limit` of a search request (`-querier.max-search-limit`).
  - Default time range for series, label names, label values and search requests, except `/api/v1/search/metadata`, that do not specify both start and end (`-querier.metadata-default-time-range`)
  - Max concurrency for tenant federated queries (`-tenant-federation.max-concurrent`)
  - [Mimir query engine](https://grafana.com/docs/mimir/<MIMIR_VERSION>/references/architecture/mimir-query-engine) (`-querier.query-engine` and `-querier.enable-query-engine-fallback`, and all flags beginning with `-querier.mimir-query-engine`)
  - Maximum estimated memory consumption per query limit (`-querier.max-estimated-memory-consumption-per-query`)
  - Maximum number of blocks per store-gateway request (`-querier.max-blocks-per-store-request`)
  - Enable the experimental Prometheus feature for delayed name removal (`-querier.enable-delayed-name-removal`)
  - Ignore deletion marks while querying delay (`-blocks-storage.bucket-store.ignore-deletion-marks-while-querying-delay`)
  - Querier ring (all flags beginning with `-querier.ring`)
  - Query-frontend health check grace period (`-querier.frontend-client.health-check-grace-period`)
  - Store-gateway health check grace period (`-querier.store-gateway-client.health-check-grace-period`)
  - Ingester health check grace period (`-distributor.ingester-health-check-grace-period`)
  - Minimum of 5 querier-worker connections per query-scheduler for the separate strong read consistency queue (`-querier.strong-read-consistency-queue-enabled`)
  - The `cortex_querier_blocks_queried_with_deletion_mark_total` metric
- Query-frontend
  - Lower TTL for cache entries overlapping the out-of-order samples ingestion window (re-using `-ingester.out-of-order-time-window` from ingesters)
  - Length-delimited framed format for active series responses between queriers and query-frontends (`-query-frontend.active-series-framed-responses`)
  - Server-side write timeout for responses to active series requests (`-query-frontend.active-series-write-timeout`)
  - Bounding the concurrency of sharded active series requests (`-query-frontend.active-series-max-shard-concurrency`)
  - Blocking HTTP requests on a per-tenant basis (configured with the `blocked_requests` limit)
  - Rate limiting queries on a per-tenant basis (configured with the `limited_queries` limit)
  - Spinning off (as actual range queries) subqueries from instant queries (`-query-frontend.subquery-spin-off-enabled` and the `subquery_spin_off_enabled` per-tenant limit, as well as `-query-frontend.subquery-spin-off-simple-subqueries` and `-query-frontend.subquery-spin-off-with-excess-downstream-queries`)
  - Support for cluster validation via `-query-frontend.client-cluster-validation.label` or `-common.client-cluster-validation.label`.
    Requests with invalid cluster validation labels are tracked via the `cortex_client_invalid_cluster_validation_label_requests_total` metric.
  - Support for configuring the maximum series limit for cardinality API requests on a per-tenant basis via `cardinality_analysis_max_results`.
  - Separate query sharding limit for cardinality API requests (active series and active native histogram metrics): `-query-frontend.cardinality-sharding-max-sharded-queries`
  - [Mimir query engine](https://grafana.com/docs/mimir/<MIMIR_VERSION>/references/architecture/mimir-query-engine) (`-query-frontend.query-engine` and `-query-frontend.enable-query-engine-fallback`)
  - Remote execution of queries in queriers: `-query-frontend.enable-remote-execution=true`
  - Waiting for the querier ring to be populated during startup before reporting the query-frontend as ready: `-query-frontend.wait-for-querier-ring-on-startup` (enabled by default, and only used when remote execution is enabled)
  - Performing query sharding within MQE: `-query-frontend.use-mimir-query-engine-for-sharding=true`
  - Sharding eligible queries by a subset of labels, such as the grouping labels of an aggregation, instead of by all labels of each series (`-query-frontend.query-sharding-subset-labels-enabled` and the `query_sharding_subset_labels_enabled` per-tenant limit). Requires query sharding within MQE.
  - Computing multiple aggregations over the same data without buffering: `-querier.mimir-query-engine.enable-multi-aggregation=true`
  - Subset selector elimination: `-querier.mimir-query-engine.enable-subset-selector-elimination=true`
  - Range query range vector common subexpression elimination: `-querier.mimir-query-engine.enable-range-query-range-vector-common-subexpression-elimination=true`
  - Running splitting and caching inside MQE: `-query-frontend.use-mimir-query-engine-for-splitting-and-caching-results=true`
  - Propagating label matchers across binary expressions in MQE: `-querier.mimir-query-engine.enable-propagate-matchers=true`
  - Rewriting of queries to optimize processing: `-query-frontend.rewrite-histogram-queries`
  - Dedicated cache for cardinality estimates: `-query-frontend.cardinality-estimation-cache.*`
  - Experimental PromQL functions and aggregations, including `mad_over_time`, `ts_of_min_over_time`, `ts_of_max_over_time`, `ts_of_first_over_time`, `ts_of_last_over_time`, `sort_by_label`, `sort_by_label_desc`, `limitk`, `limit_ratio` and `histogram_quantiles` (`-query-frontend.enabled-promql-experimental-functions=...`)
  - Enable experimental PromQL binary operation fill modifiers `fill`, `fill_left`, and `fill_right` (`-query-frontend.enabled-promql-binop-fill-modifiers`)
  - Configuring cardinality estimation: all flags beginning with `-querier.mimir-query-engine.cardinality-estimation`
  - Cardinality estimation cache key metrics. Report the number, the total size and the size of each of the cache keys generated for each estimate and each store of seen cardinality:
    - `cortex_mimir_query_engine_cardinality_estimation_cache_keys_per_query`
    - `cortex_mimir_query_engine_cardinality_estimation_cache_keys_per_query_bytes`
    - `cortex_mimir_query_engine_cardinality_estimation_cache_key_size_bytes`
  - Process memory snapshots in query stats logs and histograms: `-query-frontend.query-stats-memory-tracking-enabled`
  - Peak in-flight request count and age metrics: `-query-frontend.max-inflight-metrics-enabled`
  - Including a `Retry-After` header on HTTP 429 responses: all flags beginning with `-query-frontend.retry-after-header`
  - Queue reservation for the remote execution sub-requests of a query evaluation: `-query-frontend.queue-reservation-enabled`
  - Separate query-scheduler queue for strong read consistency requests: `-query-frontend.strong-read-consistency-queue-enabled`
- Query-scheduler
  - `-query-scheduler.querier-forget-delay`
  - `-query-scheduler.max-queue-length-metric-enabled`
  - `-query-scheduler.queue-reservation-enabled`
  - `-query-scheduler.queue-reservation-timeout`
  - `-query-scheduler.preferred-query-component-enabled`
  - `-query-scheduler.strong-read-consistency-queue-enabled`
- Store-gateway
  - Allow more than the default of 3 store-gateways to own recent blocks `-store-gateway.dynamic-replication`
  - Per-zone shard size, useful for computing automatic shard sizes based on the number of zone `-store-gateway.tenant-shard-size-per-zone`
  - Specify the partitioner gap size for chunks (excluding posting & series) `-blocks-storage.bucket-store.partitioner-max-gap-bytes-chunks`
  - Load only symbols table onto disk index-header `-blocks-storage.bucket-store.index-header.version=2`
  - Logarithmic in-memory postings offsets sampling for high-cardinality labels `-blocks-storage.bucket-store.posting-offsets-in-mem-sampling-cardinality-threshold`
- Metric separation by an additionally configured group label
  - `-validation.separate-metrics-group-label`
  - `-max-separate-metrics-groups-per-user`
- Vault
  - Fetching TLS secrets from Vault for various clients (`-vault.enabled`)
  - Vault client authentication token lifetime watcher. Ensures the client token is always valid by renewing the token lease or re-authenticating. Includes the metrics:
    - `cortex_vault_token_lease_renewal_active`
    - `cortex_vault_token_lease_renewal_success_total`
    - `cortex_vault_auth_success_total`
- Timeseries Unmarshal caching optimization in distributor (`-timeseries-unmarshal-caching-optimization-enabled`)
- Reusing buffers for marshalling write requests in distributors (`-distributor.write-requests-buffer-pooling-enabled`)
- Logging of requests that did not send any HTTP request: `-server.http-log-closed-connections-without-response-enabled`.
- Ingester: track "owned series" and use owned series instead of in-memory series for tenant limits.
  - `-ingester.use-ingester-owned-series-for-limits`
  - `-ingester.track-ingester-owned-series`
  - `-ingester.owned-series-update-interval`
- Server
  - [PROXY protocol](https://www.haproxy.org/download/2.3/doc/proxy-protocol.txt) support
    - `-server.proxy-protocol-enabled`
  - Cross-cluster validation support for gRPC and HTTP communication
    - `-server.cluster-validation.label`
    - `-server.cluster-validation.grpc.enabled`
    - `-server.cluster-validation.grpc.soft-validation`
    - `-server.cluster-validation.http.enabled`
    - `-server.cluster-validation.http.soft-validation`
    - `-server.cluster-validation.http.excluded-paths`
    - Requests with invalid cluster validation labels are tracked via the `cortex_server_invalid_cluster_validation_label_requests_total` metric.
- gRPC clients
  - Cross-cluster validation support for gRPC communication:
    - Assuming that a gRPC client configuration can be reached via `-<grpc-client-config-path>`, cluster validation label is configured via: `-<grpc-client-config-path>.cluster-validation.label`.
    - The cluster validation label of all gRPC clients can be configured via `-common.client-cluster-validation.label`.
    - Requests with invalid cluster validation labels are tracked via the `cortex_client_invalid_cluster_validation_label_requests_total` metric.
- Instrument a fraction of pooled objects for references that outlive their lifetime.
  - Only implemented for objects embedding `mimirpb.BufferHolder`.
  - Flags:
    - `-instrument-reference-leaks.percentage`
    - `-instrument-reference-leaks.before-reuse-period`
    - `-instrument-reference-leaks.max-inflight-instrumented-bytes`
- Preferred available zones for querying ingesters and store-gateways
  - `-querier.prefer-availability-zones`
- Memberlist zone-aware routing
  - `-memberlist.zone-aware-routing.enabled`
  - `-memberlist.zone-aware-routing.instance-availability-zone`
  - `-memberlist.zone-aware-routing.role`
- Memberlist rejoin custom seed nodes
  - `-memberlist.rejoin-seed-nodes`
- Runtime configuration
  - Method used to decode runtime configuration files (`-runtime-config.loader`)
- Memberlist backoff between CAS retries
  - `-memberlist.cas-retry-min-backoff`
  - `-memberlist.cas-retry-max-backoff`
- Derived partition tokens in the ingester partition ring
  - `-ingester.partition-ring.use-derived-tokens`
  - `-ingester.partition-ring.max-derived-token-partitions`
- Template of the ingester links on the ingester ring status page
  - `-ingester.ring.status-page-ingester-link-template`
- Configuring the gzip compression level used for compressed HTTP responses with `-http.response-compression-level`.

## Deprecated features

Deprecated features are usable up until the release that indicates their removal.
For details about what _deprecated_ means, see [Parameter lifecycle](../configuration-parameters/#parameter-lifecycle).

The following features or configuration parameters are currently deprecated and will be **removed in a future release (to be announced)**:

- Tracing configuration through Jaeger `JAEGER_*` environment variables and Jaeger tracing exposition protocol (deprecated since Mimir 2.17)
  - Use OpenTelemetry configuration instead, as Jaeger supports OTLP ingestion natively
- Rule group configuration file
  - `evaluation_delay` field: use `query_offset` instead
- The `-store-gateway.sharding-ring.auto-forget-enabled` is deprecated and will be removed in a future release. Set the `-store-gateway.sharding-ring.auto-forget-unhealthy-periods` flag to 0 to disable the auto-forget feature. Deprecated since Mimir 2.17.
- The `-distributor.otel-start-time-quiet-zero` parameter no longer has any effect and will be removed in a future release. Deprecated since Mimir 3.0.

The following features or configuration parameters were deprecated in Mimir 3.3 and will be removed in Mimir 3.5:

- The `-blocks-storage.bucket-store.index-header.max-idle-file-handles` CLI flag is deprecated and has no effect. The store-gateway keeps a single file handle open for each loaded index-header and shares it across concurrent readers.
