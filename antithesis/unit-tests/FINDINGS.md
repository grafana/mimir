# Findings from running the unit tests in Antithesis

Compute budget for this task: 300 compute hours.

## Runs

| Run | Shard | Compute hours | Result |
| --- | ----- | ------------- | ------ |
| `3a8456a5f70ba929d918eb2add909c66-67-43` | write | 12 | 75 properties pass, 6 fail: 5 test failures (below), plus the expected `Containers joined the Antithesis network` |
| `b597a0d724902e71cfec947d2a1c909b-67-43` | read | 24 | in progress |

## Harness and tooling issues

- **antithesis-go-toolexec v0.9.0 can't catalog packages with `.pb.go` files.** It skips `.pb.go`
  files when instrumenting, as intended, but then type-checks only the remaining files to catalog
  the package's assertions, so types defined in generated code are undefined:
  `type-checking github.com/grafana/mimir/pkg/blockbuilder/schedulerpb for cataloguing:
  pkg/blockbuilder/schedulerpb/client.go:27:27: undefined: JobKey`. The same happens for
  `pkg/streamingpromql/types`. Worked around with `ANTITHESIS_SKIP_CATALOG=1`; Mimir's assertions
  are all `Unreachable`, which need no catalog. Worth reporting on
  `antithesishq/antithesis-sdk-go`.

- **`Containers joined the Antithesis network` fails, as expected.** It needs traffic over the
  Antithesis network bridge, and the tests only use loopback.
- **Three streamingpromql tests reach Mimir's `assert.Unreachable` on purpose**, failing six
  properties in run `b597a0d7…-67-43`: `TestRingBuffer_ViewBetweenSearchingBackwards` checks that
  `ViewBetweenSearchingBackwards(4, 3, …)` panics, and the two
  `TestRemoveStaticallyEmptyExpressions_IsAlwaysEmptyFunctionCall_*` tests call functions with no
  arguments or an unknown function to check the errors. Not bugs; `skip.txt` now excludes them, and
  whole-package runs pass them to `-test.skip`, so a hit from any other test stands out.

## Bugs

### Production

1. **store-gateway: a ring change right after start could be missed** (fixed, `pkg/storegateway/gateway.go`).
   Found by `TestStoreGateway_SyncOnRingTopologyChanged/should_sync_when_an_healthy_instance_becomes_unhealthy`
   (`gateway_test.go:778: expected 2, got 1`), run `3a8456a5…-67-43`, `GOMAXPROCS=8`, with no fault
   events in the timeline, so thread pausing or CPU modulation. `running()` took the ring state it
   compares with on its first line, but dskit marks the service Running, which releases
   `StartAndAwaitRunning`, before it calls `running()`. A ring change in between became part of
   that state and never triggered a sync, however long the test waited. Proven by sleeping 300 ms
   at the top of `running()`: all five "should sync" subtests then fail the same way, and pass
   with the fix. The fix takes the state at the end of `starting()`, as the alertmanager does.
   **Remaining gap, not fixed:** a ring change during the initial sync (which can take minutes) is
   still absorbed until the next periodic sync (`-blocks-storage.bucket-store.sync-interval`). The
   ruler handles this by recording the ring before its initial sync and syncing again at the start
   of `running()` if it changed (`ringBeforeInitialSync`); the store-gateway could do the same.

### Tests

2. **block-builder-scheduler: `TestProbeSingleClusterOffsets` used over 3.5 GB of memory** (fixed).
   Seven cases paired a 100 or 200 ms job size with a 9-day scan window, and the scanner
   precomputes a probe every `jobSize/4` over the window: 15 to 31 million `time.Time` values per
   case, 3.6 GB peak RSS (5.6 GB with `-race`), OOM-killed in an 8 GB VM. Found by the local loop.
   Production allocates the same way, `maxScanAge / (jobSize/4)` probes up front, but that's 48
   with the defaults. A `jobSize` under 4 ns would loop forever in `scanProbeTimes`; validation
   only requires it to be positive.

3. **distributor: `TestDistributor_PushInstanceLimits` raced the distributor's own ticker** (fixed).
   7 failures in run `3a8456a5…-67-43`. The test ticks the instance ingestion-rate EWMA by hand and
   expects an exact sequence of rates, but the running distributor ticks it every second too, so
   one extra decay lets a push through that the test expects to be rate limited. Proven by
   setting the ticker to 1 ms: the same subtest fails 3/3. The fix lets tests set the ticker's
   period (an unexported `Config` field, like the ingester's), and this test sets it to an hour.
