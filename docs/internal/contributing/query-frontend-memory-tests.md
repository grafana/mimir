# Testing query-frontend memory admission

The experimental `-query-frontend.memory-utilization-limit` flag rejects new query API requests with HTTP 429 when the process Go heap reaches a threshold. It reuses the ingester utilization limiter, samples once per second, and takes an initial sample before becoming ready. It is disabled by default.

The threshold is a process-wide admission check. It does not reserve memory, cancel admitted requests, or cap container memory. In monolithic mode, other components contribute to the sampled heap. Requests resume after a sample falls below the threshold.

## Run the regression tests

```sh
go test -race ./pkg/api ./pkg/util/limiter ./pkg/frontend/transport ./pkg/frontend ./pkg/mimir
go test -race -v ./integration -run '^TestQueryFrontendMemoryProtection$' -count=1 -timeout=10m
```

The package tests check authentication before admission, rejection before request-body parsing and activity tracking, the error response and rejection counter, recovery, concurrent requests, and completion of admitted requests. Readiness, metrics, and build information remain available during rejection.

`TestQueryFrontendMemoryProtection` combines the production HTTP transport, query middleware, MQE planning, sharding, splitting, remote execution, response encoding, and heap sampler. It starts a fresh process for each query shape and admission setting to isolate its heap from other tests. It does not require Docker. The querier dispatcher executes queries against synthetic in-memory series. A channel carries serialized protobuf messages between the frontend and querier, replacing the scheduler and gRPC transport.

Each query shape is tested in 3 stages:

1. Stage 1: accept requests below the threshold. Verify that `vector(1)` succeeds, then submit the selected query shape and 2 range queries, each spanning 1 hour, across 2 synthetic tenants. All 3 requests pass admission because the sampled heap is below the threshold. A barrier prevents execution from starting until all 3 have been admitted.

2. Stage 2: retain completed results and reject new requests. Allow the 3 queries to finish computing, but hold their response bodies before consumption. Their HTTP requests remain in flight because the responses have not been sent. The production encoder keeps the completed query results in memory. Collect garbage, assert that the retained heap exceeds the initial heap plus 8 MiB, and wait for the heap sampler to report memory pressure.

   While those results are held, submit 1 query of the selected shape and 1 `vector(1)` query from each tenant: 4 new requests across 2 tenants. With admission enabled, all 4 must receive HTTP 429 before entering the query pipeline. Check the memory error ID and that the rejection counter equals 4. With admission disabled, all 4 must succeed under the same retained load. The 3 original requests remain admitted throughout this stage.

3. Stage 3: accept new requests after pressure falls. Release the 3 original responses, require HTTP 200, and check their series and sample counts. Collect garbage and wait for the sampler to observe heap usage below the threshold. Verify that admission has reopened by submitting a new `vector(1)` request and requiring HTTP 200.

The corpus covers nested counts, wide instant vectors, month-long range selectors, label joins, dense subqueries, fine-step range queries with an empty matcher, histogram range queries, and generated expressions. All metric names, labels, and data are synthetic. The data contains 256 primary series with 3,601 samples each, plus information and histogram series. The 30-day selector runs against one hour of data.

This test checks admission and recovery under pressure from completed query results retained in memory. It deliberately controls response consumption to guarantee overlap. It does not test memory growth during query computation, measure each query shape's peak memory, reproduce historical incidents, or establish a safe production threshold. The static dataset and querier share the test process, but the pressure assertion runs after querier execution finishes and garbage collection removes temporary allocations.

## Check the deployed service wiring

Build the changed Mimir image as described in [How integration tests work](how-integration-tests-work.md), then run:

```sh
go test -v ./integration -run '^TestQueryFrontendMemoryUtilizationLimit$' -count=1 -timeout=15m
```

This Docker test checks disabled admission, rejection at a one-byte threshold, and successful queries with a high threshold. It exercises query, range-query, remote-read, series, label, metadata, and cardinality endpoints.

## Earlier buffer-only replay

The replaced transport replay allocated synthetic buffers instead of executing PromQL. In a separate experiment, it used eight 32 MiB buffers, a threshold of initial heap plus 48 MiB, and a 192 MiB container limit. Each outcome below was reproduced in three runs. These are historical results from the removed harness, not results from `TestQueryFrontendMemoryProtection`.

| Scenario  | Admission | OOM kills | Observed behavior                                                 |
| --------- | --------- | --------- | ----------------------------------------------------------------- |
| Staggered | Disabled  | 3/3       | Later requests continued allocating after pressure rose.          |
| Staggered | Enabled   | 0/3       | Two requests completed and six were rejected.                     |
| Burst     | Enabled   | 3/3       | Eight requests passed admission before allocating.                |
| Growth    | Enabled   | 3/3       | One admitted request continued allocating after admission closed. |

An admission gate alone cannot prevent all OOM kills. Threshold calibration must allow for allocations between samples, growth of admitted requests, and memory outside the Go heap. Evaluate completed work, rejection and retry rates, and latency under representative load before choosing a deployment threshold.
