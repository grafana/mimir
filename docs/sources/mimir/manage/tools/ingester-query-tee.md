---
description: Compare read responses and performance across ingesters that own the same Kafka partition.
menuTitle: Ingester query-tee
title: Ingester query-tee
weight: 31
---

# Ingester query-tee

Ingester query-tee is an experimental standalone gRPC proxy for comparing ingester implementations or configurations.
Each tee forwards requests to a primary ingester and mirrors supported reads to one or more shadow ingesters that own the same Kafka partition and ingest the same data.
Callers receive the primary response, including streaming messages, headers, trailers, and errors, without waiting for shadow responses or comparisons.
The tee compares each shadow independently against the primary. Repeat `-shadow-address` for each shadow ingester.

```text
-shadow-address=ingester-shadow-a-0.ingester-shadow-a:9095
-shadow-address=ingester-shadow-b-0.ingester-shadow-b:9095
```

## Build

Build from the Mimir source tree:

```bash
go build -o ingester-query-tee ./cmd/ingester-query-tee
```

## Deployment

Use dedicated tee pods when comparing latency, CPU, or other resource usage. A sidecar on the primary is an option for response parity checks.

Deploy one tee per primary ingester in the zone being validated. Queriers use the primary ingester's ring entry, whose advertised address points to the tee. The primary keeps its ring identity, availability zone, partition ownership, and Kafka consumption.

Point the tee at the gRPC address of each pod that owns the partition. A zone-wide load-balanced Service can select a pod that owns a different partition.
Use the primary's own gRPC listener as the backend to avoid a proxy loop, and keep shadows out of normal query selection during comparison.
Set `-sample-rate=0.01` to compare 1% of supported reads while mirroring all of them.
For gRPC TLS or mTLS, configure the tee's incoming TLS and each backend's TLS settings.

### Dedicated tee pods

Dedicated pods reach the primary and all shadows over the network, so each backend incurs the network costs of serving the tee.

Run the tees as a StatefulSet. If the ingester StatefulSets use the same ordinal for a given partition, tee pod `N` can target primary and shadow pods `N`. Otherwise, configure the addresses using the actual partition assignments.
The following example starts tee pod `0`.

```bash
./ingester-query-tee \
  -primary-address=ingester-zone-a-0.ingester-zone-a:9095 \
  -shadow-address=ingester-shadow-0.ingester-shadow:9095 \
  -server.grpc-listen-port=9095 \
  -server.http-listen-port=9900 \
  -skip-recent-samples=30s
```

Have each primary ingester advertise its tee's address in the ring:

```text
-ingester.ring.instance-addr=ingester-query-tee-0.ingester-query-tee
-ingester.ring.instance-port=9095
```

Set each primary's advertised address at startup. For example, have an init container write `ingester.ring.instance_addr` into the configuration loaded with `-config.file`.
A primary without a tee advertises its own address.

Use a headless Service with `publishNotReadyAddresses: true` for the tees so their per-pod DNS names resolve during startup.
Expose the tee's gRPC port to queriers and allow traffic from the tee to the primary and shadows.
If a dedicated tee stops, reads for its partition through that zone fail until the tee recovers. Queriers rely on the remaining serving zones.

### Primary pod sidecar

A sidecar reaches the primary over loopback and the shadows over the network. This difference biases latency and resource measurements.
Keep the primary ingester's gRPC listener on port `9095` and configure it to advertise the sidecar's port in the ring:

```text
-server.grpc-listen-port=9095
-ingester.ring.instance-port=9096
```

Run the tee in the same pod, with its own gRPC listener on port `9096`:

```bash
./ingester-query-tee \
  -primary-address=127.0.0.1:9095 \
  -shadow-address=ingester-shadow-0.ingester-shadow:9095 \
  -server.grpc-listen-port=9096 \
  -server.http-listen-port=9900 \
  -skip-recent-samples=30s
```

Queriers use the primary ingester's existing pod address in the ring, with the advertised tee port `9096`.
Expose port `9096` in the relevant Services and NetworkPolicies, and expose port `9900` for metrics and readiness probes.
Keep the primary ingester's existing readiness probe; the tee's `/ready` endpoint checks only proxy startup.
When a primary pod is evicted or restarted, its tee sidecar stops with it.

### Availability and promotion

The tee returns primary errors to the caller. Mimir relies on its remaining serving zones for availability.
To promote a shadow zone after validation, use the normal ingester ring and rollout process.

The HTTP server exposes `/metrics` and `/ready` on port `9900` by default. Use `/ready` to check tee startup and retain separate ingester readiness probes for backend health.
The tee forwards gRPC health requests to the primary.

## Comparison behavior

The tee compares these ingester read RPCs:

- `QueryStream`
- `QueryExemplars`
- `LabelNames` and `LabelValues`
- `MetricsForLabelMatchers` and `MetricsMetadata`
- `LabelNamesAndValues` and `LabelValuesCardinality`
- `ActiveSeries`
- `SearchLabelNames` and `SearchLabelValues`

`QueryStream` comparisons decode chunks, identify series by their labels, and compare sample timestamps, start timestamps, and values within the requested time range.
Overlapping chunks are merged with the same conflict resolution as the querier before comparing samples.
Series order, batch sizes, and chunk boundaries do not affect equality.
A series' advertised chunk count is not compared, because the Prometheus TSDB counts chunks before it merges overlapping ones, such as out-of-order chunks.
Integer and float native histograms are compared in their float representation with compacted bucket spans.
Gauge identity and conflicting known counter reset hints are compared; unknown reset hints can match either counter hint because they depend on chunk boundaries.
Float comparisons use exact bit patterns, including stale NaNs, infinities, and signed zero.

Set `-skip-recent-samples` to exclude samples newer than the arrival time of each request minus the specified duration.
This exclusion affects only the `QueryStream` comparison, leaving the forwarded request and primary response intact.
The default is `0s`, which compares all samples within the requested time range. When the entire query range is newer than the cutoff, the tee records the comparison as `skipped`.

Set `-retention-period` to the ingesters' `-blocks-storage.tsdb.retention-period` to account for differing block deletion times around the retention boundary. The default `0` disables this handling.
For each request, the tee compares the samples between `request arrival - retention period - retention edge` and `request arrival - retention period` separately. Differences confined to that window are recorded as `beyond_retention`. Samples outside the window, including older samples, are compared together.
`-retention-edge` defaults to `4h`, twice the default block range.

Even with a recent-sample exclusion, retention, out-of-order writes, ingestion lag, limits, or partition ownership changes can produce mismatches.
Both backends must enforce the same tenant limits and retain the same queryable data.

Other comparisons ignore ordering for unordered label, series, exemplar, metadata, and cardinality responses.
A `LabelNames`, `LabelValues`, or `MetricsForLabelMatchers` response that reaches the request limit is recorded as `limit` because an ingester can return a subset. For `MetricsMetadata`, this applies when either backend reaches the metric-family limit or the per-metric metadata limit. If a retry reaches a limit, the tee preserves the last known mismatch.
Search comparisons preserve result ordering and scores, while ignoring batch boundaries.

Ingesters that agree can still differ for a while on time-dependent results, such as active series between their periodic updates, or samples written late that one ingester consumed before the other.
Set `-mismatch-retries` to ask the primary and the shadow that differed again, after `-mismatch-retry-delay` (default `70s`) each time, when a comparison's items or samples differ.
A mismatch persists when some of the same items or samples still differ in the same way on every retry. The tee records `match_after_retry` once none of the original differences persist. Failed or interrupted retries preserve the last known mismatch.
Search retries compare the rank and score of each hit.
`QueryStream` retries use the original recent-sample cutoff, so samples with older timestamps can become visible if an ingester consumes them between attempts.
Retries have a separate pool with `-max-concurrent-comparisons` slots. When all retry slots are busy, the tee records the original mismatch immediately.
The default `-mismatch-retries=0` disables retries.
Push, user statistics, health, and other RPCs are forwarded only to the primary.
The proxy supports unary and server-streaming requests, matching the ingester API; client-streaming and bidirectional RPCs are unsupported.

Incoming gRPC metadata is forwarded to all backends, including tenant identity, read consistency, partition offsets, and the only-replica marker.
The primary request follows the caller's cancellation and deadline.
Each shadow has an independent `-shadow-timeout`, defaulting to `30s`, so it can finish after the primary response completes.

## Bound shadow load

- `-sample-rate`: fraction of mirrored read requests compared; defaults to `1`. Set `0.01` to compare 1%, or `0` to disable comparison while continuing to mirror reads.
- `-max-concurrent-comparisons`: concurrent comparisons; defaults to `8`. Requests arriving at capacity still mirror but skip comparison.
- `-max-response-bytes`: captured response budget per backend, including frame overhead; defaults to `16777216` (16 MiB).
- `-max-samples`: decoded samples or series per `QueryStream` response; defaults to `100000`.
- `-shadow-timeout`: maximum duration of each shadow request; defaults to `30s`.

If a comparison exceeds its capture or sample budget, the tee records `limit` and continues serving the primary response. Unsampled requests and requests that arrive when comparison slots are full are recorded as `skipped` for each shadow.
The tee continues draining each shadow stream even when it skips comparison or reaches the capture budget. Draining ends when the stream completes, fails, or times out.
Uncompared responses use a reusable frame buffer.
Size the tee and each shadow for the full read load. The timeout bounds individual shadow requests, and mirroring has no concurrency cap.
The response budget bounds captured wire data; decoding and comparison require additional memory.
A sampled request uses one slot to compare the primary with each shadow. The slot is released after the primary and all shadows finish and their comparisons complete.

## Log slow reads

Set `-log-slow-response-threshold` to log the mirrored reads, compared or not, where the slowest backend took at least that much longer than the fastest; defaults to `0`, disabled.
Each log has the method and the fastest and slowest backends' durations, and with `-log-mismatched-queries=true`, the tenant and the request.
At most 10 such logs are written a second.

## Amplify the read load

To compare the ingesters above the read traffic's load, send each backend copies of the reads:

- `-amplification`: how many times each read is sent to each ingester, on average; defaults to `1`, the read alone. `3` adds two copies of each read, and `2.5` one or two.
- `-amplification-delay`: copies are sent after a random delay between 0 and this, so they spread over time instead of arriving with the read; defaults to `0`.

Each copy goes to the primary and every shadow at the same time, so all ingesters see the same load.
The delay and `-shadow-timeout` bound how many copies a tee holds at its read rate.
Copies are never compared, and the caller's response doesn't wait for them.
A copy of a read hits what the ingesters cached when answering the read, so copies load them less than as many different reads would.

### Target primary CPU usage

Set `-amplification-target-cpu` to the number of CPU cores to target on the primary. The default `0` disables adaptive replay.
The tee samples recent reads and adjusts how many extra requests it sends to all backends based on the primary's CPU usage:

- Set `-primary-metrics-url` to the primary ingester's metrics endpoint, which must expose `process_cpu_seconds_total`.
- Set `-amplification-interval` to control how often the tee scrapes CPU usage and adjusts the replay rate. The default is `15s`.
- Set `-amplification-window` to limit the age of a replayed read. The default is `5m`.
- Set `-amplification-samples` to limit how many recent reads the tee retains. The default is `4096`.
- Set `-amplification-max-rate` and `-amplification-max-in-flight` to cap replay rate and concurrency. The defaults are `5000` replays per second and `512` in flight.

The tee seeds the first replay rate using the live read rate measured over the same interval as CPU usage. It adjusts the replay rate based on the distance from the CPU target. Replay pauses when the sampling window empties and starts from the observed live read rate when traffic resumes. When the window contains usable reads, a failed CPU scrape leaves the replay rate unchanged.
The controller adjusts extra replay load. Live reads continue at their original rate.
Each replay goes to the primary and every shadow and is excluded from comparison. Keep `-amplification=1` when adaptive replay is enabled.

## Shadow some pods only

If shadows cover only the first partitions by pod index, set `-pod-index` to the tee's pod index and `-shadow-pod-count` to the number of covered pods.
Tees at or above that count forward all requests to the primary alone. The default `-shadow-pod-count=0` enables mirroring at every index.

## gRPC and TLS

The tee defaults to a 100 MiB gRPC send and receive limit, a minimum interval of 10 seconds between client keepalive pings, and permission to ping without an active stream. These defaults match Mimir's ingester server settings.

Use `-server.grpc-tls-cert-path` and `-server.grpc-tls-key-path` for incoming TLS. To require and verify client certificates, set `-server.grpc-tls-client-auth=RequireAndVerifyClientCert` and provide the client CA with `-server.grpc-tls-ca-path`.
Configure backend TLS with `-primary.tls-enabled` for the primary and `-shadow.tls-enabled` for all shadows. Each prefix also has `tls-ca-path`, `tls-cert-path`, `tls-key-path`, and `tls-server-name` flags.
Run the binary with `-help` for the complete client and server options.

## Metrics

`ingester_query_tee_comparisons_total{method,backend,result}` counts comparisons and skipped requests for each shadow. Shadows are labeled `shadow`, `shadow2`, and so on in flag order.
The `result` label is one of `match`, `mismatch`, `match_after_retry`, `beyond_retention`, `skipped`, `limit`, `unavailable`, `primary_error`, `shadow_error`, or `comparison_error`.
If either backend returns gRPC `Unavailable` or `DeadlineExceeded`, the result is `unavailable`. This includes the shadow request timeout. These outcomes increment the metric without emitting comparison or RPC error logs. Other errors retain the `primary_error` or `shadow_error` classification.
Backend errors are counted separately from data mismatches; malformed responses are comparison errors.
No comparison is reported as a match when either backend fails or a comparison limit is exceeded.

`ingester_query_tee_mirrored_requests_total{method,backend,result}` counts completed shadow attempts, including requests not compared.
The result is `success` when the full response has been consumed, `unavailable` for availability errors or timeouts, and `shadow_error` for other failures.

`ingester_query_tee_copies_total{method,backend,result}` counts the copies of `-amplification` and the replays of `-amplification-target-cpu`, for each backend. The result is `success`, `unavailable`, or `error`.

`ingester_query_tee_adaptive_replay_rate` and `ingester_query_tee_adaptive_primary_cpu` show the configured replay rate and measured primary CPU usage in cores. `ingester_query_tee_adaptive_replays_total{result}` counts replays `sent`, skipped with `no_sample` in the sampling window, or `dropped` at the concurrency cap. `ingester_query_tee_adaptive_scrape_failures_total` counts failed CPU scrapes.

`ingester_query_tee_backend_duration_seconds{method,backend}` measures elapsed time for the original primary and shadow requests, as well as copies and replays. Primary timing excludes time spent writing the response to the caller. The `backend` label identifies the primary or a shadow, with a `_copy` suffix for fixed amplification and adaptive replay requests.

## Mismatch and replay diagnostics

QueryStream mismatch logs include primary/shadow series, label-pair and sample counts, missing/extra series and samples, and the number of differing sample values. Counts reflect normalized samples after the requested time range and recent-sample exclusion. Other RPCs report response item counts.
Comparison errors log the failing backend (`primary`, `shadow`, `request`, or `comparison`), the decoder/validation error, and captured frame/byte counts. A successful empty QueryStream is compared as an empty result.
Set `-log-mismatched-queries=true` to include the original QueryStream request and a `replay` object in mismatch and comparison-error logs, including mismatches that persist after retries. Replay details contain the tenant ID, allowed gRPC metadata (tenant, read-consistency level/offsets/maximum delay, only-replica marker, and cluster label), primary/shadow addresses, tee hostname, request arrival time, effective comparison end time, recent-sample exclusion, and shadow timeout. Authorization and unrelated headers are never logged.

Set `-log-mismatched-samples=true` to include one deterministic first-difference example. It identifies the series labels, sample and start timestamps, missing/extra samples, value differences, or histogram reset-hint differences. Each backend includes its sample type and chunk encoding. Floats include the value and exact IEEE-754 bits; histograms include normalized count, sum, schema, zero bucket, original reset hint, and bucket/span previews. Previews contain at most eight entries per array. The example also names differing histogram fields and shows the first differing bucket even when it is beyond the preview.

Both flags default to `false` because these details can contain sensitive tenant data. Detailed payloads have a combined 16 KiB budget before logfmt escaping and are emitted at most once per second per tee. Truncated fields contain a valid JSON wrapper with a reason or prefix and have an additional truncation flag; they are not complete replay records. Oversized input is rejected before JSON serialization. `diagnostics_suppressed=true` identifies logs where the detail rate limit was reached. Comparison metrics and summary/error fields are unaffected; tenant IDs remain on summary logs when query logging is enabled, with a 256-byte cap.

To replay a QueryStream, use the original `query` object and metadata from `replay.metadata`, and call `cortex.Ingester/QueryStream` against both recorded backends. A sidecar's localhost primary address refers to `replay.tee_host`: reach that pod's ingester port `9095`, not its tee port `9096`. Retain the shard matcher and streaming batch size. For comparison, apply the recorded `comparison_end_ms` instead of recomputing the recent-sample cutoff at replay time. Responses may change as ingestion, compaction, or retention progresses; replay is not an immutable snapshot of the original responses.
