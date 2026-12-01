---
description: Compare ingester read responses between a primary partition and a shadow partition.
menuTitle: Ingester query-tee
title: Ingester query-tee
weight: 31
---

# Ingester query-tee

Ingester query-tee is an experimental standalone gRPC proxy for comparing ingester implementations or configurations.
Deploy one tee per partition being validated, in front of the primary ingester that owns it, either as its own pod or as a sidecar in the primary ingester's pod.
Pair each tee with a shadow ingester that owns the same Kafka partition and ingests the same data.
Each tee forwards requests to its primary ingester and mirrors all supported read requests to the corresponding shadow ingester.
Callers receive the primary response, including its streaming messages, headers, trailers, and errors.
Comparisons run asynchronously; callers do not wait for the shadows.
Repeat `-shadow-address` to mirror the same requests to multiple shadow ingesters that own the partition. The tee compares each shadow independently against the primary.

```text
-shadow-address=ingester-shadow-a-0.ingester-shadow-a:9095
-shadow-address=ingester-shadow-b-0.ingester-shadow-b:9095
```

The tee always returns only primary responses. It never falls back to the shadow, even when the primary is unavailable and the shadow succeeds.

## Build and run

Build from the Mimir source tree:

```bash
go build -o ingester-query-tee ./cmd/ingester-query-tee
```

## Deployment

Both deployments below put a tee in front of each primary ingester of the zone being validated.
Queriers find the primary ingester in the ring as usual, at an address that reaches its tee.
The ingester keeps its ring identity, zone, and partition ownership, and keeps ingesting from Kafka; the tee doesn't register in the ring.
Set `-sample-rate=0.01` to compare 1% of reads while mirroring all of them.

Point each tee's primary and shadow backends at the pods that own its partition.
A load-balanced Service for an entire zone is unsuitable as a backend: it can select an ingester owning a different partition.
Always point the primary backend at the ingester's own gRPC port, so requests can't loop back into the tee.
Keep shadow ingesters isolated from normal query selection during comparison.
For deployments using gRPC TLS or mTLS, configure the tee's incoming TLS and each backend's TLS settings as described below.

### Dedicated tee pods

Use dedicated tee pods to compare the primary and shadow ingesters' resource usage and latency.
Both ingesters then receive the tee's requests over the network.
A sidecar reaches its primary ingester over loopback and the shadow over the network, which spares the primary ingester the network's CPU costs that the shadow pays.

Run one tee per partition, for example as a StatefulSet whose pod `N` is in front of the primary and shadow ingesters `N`:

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

The address differs for each pod. When only some of the zone's ingesters have a tee, the others advertise their own address.
A StatefulSet's pods share their flags, so set the address from the pod's index at startup.
For example, an init container can write `ingester.ring.instance_addr` to a configuration file that the ingester loads with `-config.file`; flags override the file, so the ingester's other settings stay as they are.

Serve the tees from a headless Service with `publishNotReadyAddresses: true`, so their addresses resolve as soon as they run.
A primary ingester that restarts drops out of the ring as usual. A tee that stops makes its partition's reads to that zone fail until it restarts, and queriers read the partition from the remaining zones.

### Primary pod sidecar

A sidecar needs no per-pod wiring, but biases resource comparisons, as described above.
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

Availability comes from Mimir's remaining serving zones; the tee never substitutes the shadow response.
To promote the shadow zone after validation, use the normal ingester ring and rollout process.
The tee doesn't discover partitions or perform the zone cutover.

The HTTP server exposes `/metrics` and `/ready`.
Readiness indicates that the proxy has started; it does not verify backend health or data parity.
gRPC health requests are forwarded to the primary.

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
The default is `0s`, which compares all samples within the requested time range.

Set `-retention-period` to the ingesters' `-blocks-storage.tsdb.retention-period` to compare `QueryStream` samples between the retention period and `-retention-edge` older than the arrival time of each request apart from the others.
Ingesters keep an in-order block past the retention period until it was also written longer than the retention period ago, and early compactions write blocks at times that follow restarts and ring changes, so two ingesters can disagree on these samples for hours.
A comparison that differs only in them is recorded as `beyond_retention` instead of `mismatch`.
`-retention-edge` defaults to `4h`, twice the default block range: an in-order block is written at most a block range after it ends.
Older samples are only in out-of-order blocks, which both ingesters keep for the retention period after they write them, and are compared with the others.
Tenants whose queriers query ingesters further back than the retention period, such as with a long out-of-order time window, send such requests.

Even with a recent-sample exclusion, retention, out-of-order writes, ingestion lag, limits, or partition ownership changes can produce mismatches.
Both backends must enforce the same tenant limits and retain the same queryable data.

Other comparisons ignore ordering for unordered label, series, exemplar, metadata, and cardinality responses.
A `LabelNames` or `LabelValues` request with a limit whose response from either backend reaches the limit is recorded as `limit` and not compared: an ingester may return any of the names or values up to the limit.
Search comparisons preserve result ordering and scores, while ignoring batch boundaries.

Ingesters that agree can still differ for a while on time-dependent results, such as active series between their periodic updates, or samples written late that one ingester consumed before the other.
Set `-mismatch-retries` to ask the primary and the shadow that differed again, after `-mismatch-retry-delay` (default `70s`) each time, when a comparison's items or samples differ.
The comparison is a mismatch only if some of the same items or samples are missing from the same backend, or still have different values, on every retry; otherwise it counts as `match_after_retry`.
`QueryStream` retries compare samples up to the original request's recent-sample cutoff, so samples written since don't count.
Retries run outside `-max-concurrent-comparisons`, with as many concurrent retries; mismatches arriving when all retry slots are busy are counted without retrying.
The default `0` disables retries.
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

Exceeding a comparison limit skips comparison and keeps serving the primary response.
The shadow response is always drained to completion or its timeout, including when comparison is skipped or exceeds its budget.
Uncompared responses use a reusable frame buffer without capturing or decoding the full response.
Mirroring has no concurrency cap: size the shadow and tee for the full read load. The timeout bounds shadow request lifetimes; comparison limits do not bound total mirroring concurrency or network traffic.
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

### Hold the ingesters at a CPU target

Instead of a fixed `-amplification`, set `-amplification-target-cpu` to the cores the primary ingester should use. The tee replays reads sampled from the last few minutes to all backends, at the rate that holds the primary's CPU at the target:

- `-primary-metrics-url`: the primary ingester's metrics endpoint, whose `process_cpu_seconds_total` the tee reads. Required.
- `-amplification-interval`: how often the tee reads the CPU and adjusts the replay rate; defaults to `15s`.
- `-amplification-window`: how old replayed reads can be; defaults to `5m`. The tee keeps the latest `-amplification-samples` reads, `4096` by default.
- `-amplification-max-rate` and `-amplification-max-in-flight`: the most replays a second, `5000` by default, and in flight, `512` by default.

Each step moves the rate by the CPU's distance to the target, at most doubling or halving it. Like copies, replays go to the primary and every shadow at once and are never compared, so the shadows' CPU at the same load compares with the primary's. `-amplification` must be `1`.

## Shadow some pods only

When the shadow covers only some partitions, such as a shadow statefulset with fewer replicas than the primary's, set `-pod-index` to the tee's pod index and `-shadow-pod-count` to the number of shadowed pods.
The tees of pods whose index is at or above the count pass reads to the primary alone, without mirroring, amplifying or comparing them.

## TLS

Use the server's `-server.grpc-tls-cert-path` and `-server.grpc-tls-key-path` flags for incoming TLS.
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

`ingester_query_tee_adaptive_replay_rate` and `ingester_query_tee_adaptive_primary_cpu` show the replay rate and the primary's CPU it holds at the target. `ingester_query_tee_adaptive_replays_total{result}` counts replays `sent`, skipped with `no_sample` of the last window, or `dropped` at `-amplification-max-in-flight`.

`ingester_query_tee_backend_duration_seconds{method,backend}` measures the time to consume each backend response. The `backend` label identifies the primary or a shadow, with a `_copy` suffix for amplified requests.
QueryStream mismatch logs include primary/shadow series, label-pair and sample counts, missing/extra series and samples, and the number of differing sample values. Counts reflect normalized samples after the requested time range and recent-sample exclusion. Other RPCs report response item counts.
Comparison errors log the failing backend (`primary`, `shadow`, `request`, or `comparison`), the decoder/validation error, and captured frame/byte counts. A successful empty QueryStream is compared as an empty result.
Set `-log-mismatched-queries=true` to include the QueryStream request and a `replay` object in mismatch and comparison-error logs. Replay details contain the tenant ID, allowed gRPC metadata (tenant, read-consistency level/offsets/maximum delay, only-replica marker, and cluster label), primary/shadow addresses, tee hostname, request arrival time, effective comparison end time, recent-sample exclusion, and shadow timeout. Authorization and unrelated headers are never logged.

Set `-log-mismatched-samples=true` to include one deterministic first-difference example. It identifies the series labels, sample and start timestamps, missing/extra samples, value differences, or histogram reset-hint differences. Each backend includes its sample type and chunk encoding. Floats include the value and exact IEEE-754 bits; histograms include normalized count, sum, schema, zero bucket, original reset hint, and bucket/span previews. Previews contain at most eight entries per array. The example also names differing histogram fields and shows the first differing bucket even when it is beyond the preview.

Both flags default to `false` because these details can contain sensitive tenant data. Detailed payloads have a combined 16 KiB budget before logfmt escaping and are emitted at most once per second per tee. Truncated fields contain a valid JSON wrapper with a reason or prefix and have an additional truncation flag; they are not complete replay records. Oversized input is rejected before JSON serialization. `diagnostics_suppressed=true` identifies logs where the detail rate limit was reached. Comparison metrics and summary/error fields are unaffected; tenant IDs remain on summary logs when query logging is enabled, with a 256-byte cap.

To replay a QueryStream, use the original `query` object and metadata from `replay.metadata`, and call `cortex.Ingester/QueryStream` against both recorded backends. A sidecar's localhost primary address refers to `replay.tee_host`: reach that pod's ingester port `9095`, not its tee port `9096`. Retain the shard matcher and streaming batch size. For comparison, apply the recorded `comparison_end_ms` instead of recomputing the recent-sample cutoff at replay time. Responses may change as ingestion, compaction, or retention progresses; replay is not an immutable snapshot of the original responses.
