# Testing query-frontend memory admission

The experimental `-query-frontend.memory-utilization-limit` flag rejects new query API requests with HTTP 429 when the process Go heap reaches a threshold. It reuses the ingester utilization limiter, samples once per second, and takes an initial sample before becoming ready. It is disabled by default.

The threshold is a process-wide admission check. It does not reserve memory, cancel admitted requests, or cap container memory. In monolithic mode, other components contribute to the sampled heap. Requests resume after a sample falls below the threshold.

## Run the regression tests

```sh
go test -race ./pkg/api ./pkg/util/limiter ./pkg/frontend/transport ./pkg/frontend ./pkg/mimir
```

These tests check authentication before admission, rejection before request-body parsing and activity tracking, the error response and rejection counter, recovery, concurrent requests, and completion of admitted requests. Readiness, metrics, and build information remain available during rejection.

`TestMemoryLimitedHandler_HeapPressure` starts a fresh process for each scenario so unrelated test allocations do not affect admission. It uses the real HTTP transport handler, runtime heap scanner, timer service, and garbage collector. Its downstream round tripper allocates synthetic buffers and retains them until the test releases the requests. It does not execute PromQL or reproduce a historical incident.

| Scenario  | Allocation schedule                                                                          | What it tests                                                                |
| --------- | -------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------- |
| Staggered | Admit two requests, wait until the sampler sees their retained buffers, then submit six more | New work is rejected after pressure is observed. Existing requests complete. |
| Burst     | Admit eight requests before allowing any of them to allocate                                 | An admission gate cannot reserve capacity for later allocations.             |
| Growth    | One admitted request allocates eight buffers, 1.1 seconds apart                              | Closing admission does not stop memory growth within an admitted request.    |

Each ordinary test buffer is 8 MiB. The threshold is the initial process heap plus 1.5 buffers. The tests report accepted and rejected requests, elapsed time, the threshold, and the heap sampled before releasing results. That final heap reading is not a continuous peak measurement. The elapsed time includes deliberate coordination and garbage collection, so it is not a query-latency benchmark.

## Run the PromQL workload corpus

Build the changed Mimir image as described in [How integration tests work](how-integration-tests-work.md), then run:

```sh
go test -v ./integration -run '^TestQueryFrontendMemory(UtilizationLimit|Workloads)$' -count=1 -timeout=15m
```

`TestQueryFrontendMemoryUtilizationLimit` checks disabled admission, rejection at a one-byte threshold, and successful queries with a high threshold. It exercises query, range-query, remote-read, series, label, metadata, and cardinality endpoints.

`TestQueryFrontendMemoryWorkloads` runs through real frontends, schedulers, queriers, and ingesters. It uses two synthetic tenants and sends six overlapping requests for each expression. It runs with admission disabled and with a 1 GiB threshold, query sharding configured for four shards, MQE splitting, and results caching disabled.

The corpus covers nested counts, wide instant vectors, month-long range selectors, label joins, dense subqueries, fine-step range queries with an empty matcher, histogram range queries, and generated expressions. All metric names, labels, and data are synthetic. The data volume is bounded for routine tests: 256 primary series with 128 samples each, plus metadata and histogram series. A 30-day selector therefore tests the query shape, not 30 days of dense data. The tests verify result cardinality under healthy admission. They do not establish production memory costs or a safe threshold.

## Reproduce container OOM kills

The controlled replay can run inside an isolated container with a hard memory limit. Build a test-only image for the Docker server's architecture:

```sh
memory_replay_dir=$(mktemp -d)
memory_replay_arch=$(docker version --format '{{.Server.Arch}}')
CGO_ENABLED=0 GOOS=linux GOARCH="$memory_replay_arch" go test -c -tags netgo,stringlabels \
  -o "$memory_replay_dir/memory.test" ./pkg/frontend/transport
cat > "$memory_replay_dir/Dockerfile" <<'DOCKERFILE'
FROM scratch
COPY memory.test /memory.test
ENTRYPOINT ["/memory.test"]
DOCKERFILE
docker build -t mimir-memory-replay:local "$memory_replay_dir"
```

Run one scenario at a time. Exit code 137 is expected for an OOM kill. Check `OOMKilled` explicitly because other causes can also produce exit code 137.

```sh
docker run --name mimir-memory-replay --network none \
  --memory 192m --memory-swap 192m \
  -e MIMIR_MEMORY_REPLAY_SCENARIO=staggered \
  -e MIMIR_MEMORY_REPLAY_ENABLED=true \
  -e MIMIR_MEMORY_REPLAY_MIB=32 \
  mimir-memory-replay:local \
  -test.run='^TestMemoryLimitedHandler_ReplayProcess$' -test.v -test.timeout=1m
docker inspect --format '{{json .State}}' mimir-memory-replay
docker rm mimir-memory-replay
```

Repeat with admission disabled, then with the `burst` and `growth` scenarios enabled. With 32 MiB buffers and a 192 MiB container limit, the staggered replay completed with two accepted requests and six rejections when admission was enabled. The same replay was OOM-killed when disabled. Both the burst and growth scenarios were OOM-killed with admission enabled. Each outcome was reproduced in three runs.

These results demonstrate protection when pressure is observed before more work is admitted. They also demonstrate that this proposal alone cannot prevent all OOM kills. Threshold calibration must allow for allocations between samples, growth of admitted requests, and memory outside the Go heap. Evaluate completed work, rejection and retry rates, and latency under representative load before choosing a deployment threshold.
