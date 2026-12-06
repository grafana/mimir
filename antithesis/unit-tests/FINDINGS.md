# Findings from running the unit tests in Antithesis

Compute budget for this task: 300 compute hours; about 292 used across 15 runs (280.2 for the first 14, and the 12-hour cap of the last, whose usage wasn't posted yet).

## Summary

Every Mimir package with tests (173 packages, 3,824 tests) ran in Antithesis with `-race`, under
thread pausing, CPU modulation and clock skips. Every failure was root-caused, most with a
deterministic local reproduction (an injected delay, clock offset or test order), and fixed in a
separate commit on this branch, except where noted.

Production bugs fixed (6):
- **store-gateway** (1): a ring change right after start could be missed until the next periodic sync.
- **compactor scheduler** (41): right after start, it rejected workers' plan and job updates as
  Unavailable while already reporting itself Running.
- **alertmanager** (18): stopping leaked the gRPC connections to peer alertmanagers.
- **usagetrackerclient** (21): the async batcher could drop its size-triggered flush.
- **mimir** (26): a shutdown signal during startup made `Run()` exit non-zero without waiting for
  started services to stop.
- **blockbuilder** (35): a nil-pointer panic crashed the block-builder when another cluster's
  consumption failed first.

Production issues found but not fixed, for maintainers to judge: the alertmanager client pool is
never started (19); the store-gateway still misses ring changes during its initial sync (1);
a usage-tracker partition handler can start without consuming the other zone's events (34);
a lost CANCEL in the query-frontend worker (29, unconfirmed); an early SIGTERM kills Mimir
without a graceful shutdown (36); and smaller ones noted under each finding.

Test bugs fixed: the rest, mostly timing assumptions (fixed sleeps, short deadlines, background
tickers, wall-clock jumps), state leaked between tests (process-wide KV stores, globals, ports,
tracer providers, goroutines), and resource use beyond small machines (memory, disk).

## Runs

| Run | Shard | Compute hours | Result |
| --- | ----- | ------------- | ------ |
| `3a8456a5f70ba929d918eb2add909c66-67-43` | write | 12.3 | 75 properties pass, 6 fail: 5 test failures (below), plus the expected `Containers joined the Antithesis network` |
| `b597a0d724902e71cfec947d2a1c909b-67-43` | read | 24 | 82 properties pass, 10 fail: 3 test failures (below), 6 `assert.Unreachable` reached on purpose by tests now skipped, and the expected network property |
| `f48670b5ee823d225eaed1100d7e254e-67-43` | write | 24.3 | 75 pass, 6 fail: blockbuilder (ENOSPC), distributor compartments, storage/ingest trace_id, usagetracker, usagetrackerclient (all fixed but distributor compartments, under investigation), plus the network property |
| `49af83642ab3ca7722cfb6b03b2ee0ed-67-43` | rest | 24.3 | 66 pass, 8 fail: alertmanager, continuoustest, mimir, ruler, usagestats (all fixed), limiter tests reaching `assert.Unreachable` on purpose (now skipped), and setup properties |
| `9661de0beb966fe0a526dbe53776e69d-67-43` | tools | 24.3 | 55 pass, 4 fail: mimirtool (fixed), sync-upstream-promql-tests (needed git, now installed), and setup properties |
| `471eca382f8c9704e596333f7b22c196-67-43` | query | ~24 | 50 pass, 4 fail: queue, scheduler (both fixed after this build), and setup properties |
| `297f97a1560fc319db9c8de32582a46c-67-43` | write | 24.3 | verification round: 76 pass, 5 fail: compactor, distributor (Kafka helper), ingester, usagetracker (all fixed after this build) |
| `871f3a2a1e5f3a9c22e4f5693ebb99d0-67-43` | rest | 24.3 | verification round: api, mimir, ruler, usagestats failures (all fixed after this build) |
| `fc0b66f0beaba5cf2a7ee70ba9dab66a-67-43` | query | 12.3 | verification round: 51 pass, 3 fail: frontend/v2, scheduler (both fixed after this build), and setup properties |
| `5c66760d6261df1f55ffa03d598442f6-67-43` | tools | 12.3 | verification round: no test failures (57 pass; the only failures were the network property and the since-removed "a unit test run fails") |
| `8aba2c4b2242b9e544bc5b61ec128c94-67-43` | read | 12.3 | verification round: no test failures (63 pass, same two non-test failures) |
| `29ca11a5d942c1fa591696987bdbf8a8-67-43` | write | 24.3 | final round: blockbuilder (production crash), compactor cleaner, distributor rate limiter, mimirpb ref leaks (all fixed after this build) |
| `a67664c532874c9c76d89eba1742a3ea-67-43` | rest | 24.3 | final round: mimir runtime config and SIGINT tests (both fixed after this build) |
| `6e892fdd80bc568e681744dd903ebeff-67-43` | query | 12.3 | final round: no test failures (52 pass) |
| `520076283a94f1218571b1a4ce083c6a-67-43` | write | 12 | confirmation round: blockbuilder, compactor cleaner and distributor rate limiter didn't recur; 3 new failures: compactor scheduler, ingester compartments, mimirpb pool (fixed after this build, verified locally; no budget left for another run) |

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

4. **ingester: circuit breaker tests timed a real push against a short timeout** (fixed).
   `TestIngester_IngestStorage_PushToStorageAndReleaseRequest_CircuitBreaker/deadline_exceeded_with_initial_delay_disabled`,
   run `3a8456a5…-67-43`, `GOMAXPROCS=8`. The test slows later pushes with `testRequestDelay`, but
   its first push, which creates the tenant's TSDB, has no delay and was judged against the real
   100 ms `RequestTimeout`. A slow first push counted as a timeout, so the breaker opened a request
   early (`success` 0 instead of 1, `circuit_breaker_open` 3 instead of 2). Proven with a 150 ms
   sleep at the start of `PushWithCleanup`. `TestIngester_Push_CircuitBreaker_DeadlineExceeded` had
   the same assumption with 1 s and got the same fix.

5. **distributor: HA tracker tests leaked state through the process-wide `inmemory` KV store**
   (fixed). `TestHATrackerCheckReplicaMultiCluster` failed in 3 shuffled whole-package runs:
   `TestHATrackerCheckReplicaMultiClusterTimeout` leaves replica2 elected for user/c1, and the
   tracker syncs that state at start. Deterministic: shuffle seeds that order the two tests that
   way fail every time, and `-count=3` of the test alone fails from the 2nd iteration. Normal CI
   runs them in the other order. Each test run now gets its own key prefix.

6. **store-gateway: RF migration tests' ring expired after a minute** (fixed).
   `TestShuffleShardingStrategy_RFMigration`, run `3a8456a5…-67-43`, `GOMAXPROCS=2`. The tests
   write ring instances once and never heartbeat them, so once a slow run passed the 1-minute
   heartbeat timeout every instance was unhealthy (`store-gateway is unhealthy in the ring`).
   Proven with a 61 s sleep before step 3. The heartbeat timeout of these static rings is now the
   maximum.

7. **ingester: owned series test helper accepted a stale ring** (fixed).
   `TestOwnedSeriesServiceWithIngesterRing/shard_size_=_1,_scale_ingesters_up_and_down,_series_move_to_new_ingester`,
   run `3a8456a5…-67-43`, `GOMAXPROCS=4`. `updateRingAndWaitForWatcherToReadUpdate` returned when
   the ring watcher delivered any value, but a lifecycler heartbeat written just before the test's
   update can be delivered after it, leaving the ring client without the update. Proven with a
   150 ms delay in the watch callback: 3/3 failures before, 3/3 passes after. The helper now waits
   for a delivered ring that includes its update.

8. **querymiddleware: results cache fuzz test hit the engine's query timeout** (fixed).
   `TestSplitAndCacheMiddlewareAndMQEImplementations_ResultsCacheFuzzy`, run `b597a0d7…-67-43`,
   `GOMAXPROCS=4`: `context deadline exceeded: query timed out` after 112 s. Its reference phase runs
   10 concurrent range queries over 1,000 series and takes about 100 s natively with `-race`, right
   at the test engine's 100 s `Timeout`. Its engines now get an hour.

9. **scheduler: utilization check raced the querier handler** (fixed).
   `TestSchedulerBasicEnqueue_ProtobufPayload`, run `b597a0d7…-67-43`, `GOMAXPROCS=4`:
   `scheduler_test.go:1423: Should be zero, but was 1`. `forwardRequestToQuerier` removes the
   request from the pending requests before it decrements the query component utilization (two
   deferred calls), and the scheduler doesn't wait for the handler to return when it stops, so the
   test read the counter in between. Proven with a 200 ms sleep between the two deferred calls. The
   helper now polls until it reaches zero. Swapping the two deferred calls in `scheduler.go` would
   also make `verifyNoPendingRequestsLeft` a barrier for it; not changed.

10. **querier worker: response stream cancellation test spun and raced** (fixed).
    `TestSchedulerProcessor_ResponseStream/should_abort_streaming_if_query_is_cancelled`, run
    `b597a0d7…-67-43`, 4 failures in two modes. With `GOMAXPROCS=1` (`Condition never satisfied`),
    the `QuerierLoop` mock returned `Canceled` on every reconnect after the simulated cancellation,
    so the worker reconnected 3,000+ times in a tight loop and starved the streaming goroutines
    (it failed 2/5 natively at `-cpu=1`). With `GOMAXPROCS=4` (`"4194305" is not less than
    "4194305"`), the test assumed the asynchronous cancellation reached the query before the
    5-chunk body was sent. The mock now blocks after the cancellation, and the test holds each body
    chunk until the query's context is done; a mutant that ignores cancellation still fails it.

### Open

11. **blockbuilder: `TestBlockBuilder/with_concurrent_fetchers/*` failed 3 times** (resolved: the
    disk filled up, see finding 20).
    Whole-package runs in run `3a8456a5…-67-43` (`GOMAXPROCS=1` and `8`). The failing assertion was
    cut off by the excerpt logic of that run's driver, and ~2,000 local runs under heavy scheduling
    perturbation didn't reproduce it. Consumption completed normally in both failing logs, so it
    fails during compaction, upload or the checks after them. The next write-shard run, with
    assertion lines first in excerpts, should show it. Two things found while reading the code,
    neither linked to the failure:
    - `consumePartitionSection` (`pkg/blockbuilder/blockbuilder.go`) doesn't wait for its prefetch
      goroutine to exit: the deferred `<-fetches` takes one value, after which the goroutine can
      call `PollFetches` again while `Stop()` runs, a possible data race on `lastReturnedOffset`.
    - `uploadBlocks` returns at the first block with no samples instead of skipping it, so it
      would skip the tenant's remaining blocks. Unreachable in practice as far as we can tell:
      `metas` come from `db.Blocks()` after compaction, and the TSDB compactor deletes empty blocks.

## More harness notes

- **`tools/sync-upstream-promql-tests` needs `git`** (`TestThreeWayMerge` runs `git merge-file`);
  failed 12/20 in run `9661de0b…-67-43`. The image now installs it.
- **Three `pkg/util/limiter` tests reach `assert.Unreachable` on purpose**
  (`returning memory to consumption tracker would result in negative number of bytes`, 13 hits in
  run `49af8364…-67-43`): `TestMemoryConsumptionTracker_Unlimited`, `_Limited` and
  `_NegativeMemoryConsumptionPanicWithTracing` check that the tracker panics. Now in `skip.txt`.

12. **queue: test consumers could close the stop channel twice** (fixed).
    `TestMultiDimensionalQueueAlgorithmSlowConsumerEffects`, shuffled package run in
    `471eca38…-67-43`, `GOMAXPROCS=2`: `panic: close of closed channel` in
    `runQueueConsumerUntilEmpty`. Each consumer sends to a shared counter, then closes `stop` if
    it's full; two consumers paused between those steps both close it. Proven with a 1 ms sleep
    between them (fake time in the synctest bubble, so it fails every time). A probe for repeated
    or extra deliveries never fired, so the queue doesn't dequeue twice. Fixed with
    `sync.OnceFunc`.

13. **scheduler: `TestSchedulerShutdown_FrontendLoop` assumed the loop was waiting for a request**
    (fixed). Shuffled package run in `471eca38…-67-43`, `GOMAXPROCS=1`: the `Send` after stopping
    the scheduler got `EOF`. If `FrontendLoop` checks `isRunning()` only after the test stopped the
    scheduler, it sends `SHUTTING_DOWN` and ends the stream before the test's `Send`. Proven with
    a 500 ms sleep after the INIT reply plus a 1 s sleep before the test's `Send`. The test now
    accepts `io.EOF` from `Send`; `Recv` still returns `SHUTTING_DOWN` either way.

14. **continuoustest: `TestManager_PeriodicRun` counted ticks in a fixed window** (fixed).
    Shuffled package run in `49af8364…-67-43`, `GOMAXPROCS=1`: `"4" is not greater than or equal to
    "5"`. It expected 5 runs of a 10 ms ticker within 50 ms; tickers drop ticks when the receiver
    is slow. Proven with a 25 ms sleep before the ticker starts. It now cancels after the 5th run.

15. **usagestats: long-failure skip test assumed exactly 10 checks per interval** (fixed).
    `TestReporter_SendReportShouldSkipToNextReportOnLongFailure`, 2 shuffled package runs in
    `49af8364…-67-43`: the second report was 1 s after the first instead of at least 2 s. The mock
    failed exactly 10 requests, but a late tick gives the 1 s interval an 11th check, which
    succeeded before the reporter skipped the report. Proven by delaying the check that straddles
    the report time. The mock now rejects every attempt to send that interval's report.
    Not fixed: `TestReporter_SendReportPeriodically` can fail similarly and has an index-out-of-range
    path; the reporter's schedule compares wall-clock times (the seed's `CreatedAt` comes from JSON,
    without a monotonic reading), so clock jumps can skip or repeat a report.

16. **mimirtool: ring removal discarded after a backward clock step** (fixed).
    `TestRemovePartitionCommand/operates_on_the_partition_ring_identified_by_the_custom_ring_key`,
    run `9661de0b…-67-43`. The timeline has a `clock/skip offset=-0.34s` fault 1.6 s into the test.
    The test created partition 0 and the command removed it within the same second; dskit's merge
    keeps the change with the later second-resolution timestamp, so the seed discarded the
    removal for good. Proven by stamping the partition 2 s ahead (3/3 failures, 3/3 passes after
    the fix). The remove tests now create their entries an hour in the past (8 subtests). The
    command itself is fine; the general last-writer-wins clock-skew caveat in dskit remains: an
    operator whose clock is behind the cluster can have a removal silently dropped while the CLI
    reports success.

17. **ruler: multi-ruler tests raced each ruler's first ring read, and allowed 1 s per sync**
    (fixed). `TestGetRules/Shuffle_Shard_Size_2_with_1_joining_ruler` and
    `TestRuler_notifySyncRules_IgnoresLeavingRulers` (2 shuffled package runs in `49af8364…-67-43`):
    rulers started back to back, and a ruler whose `run()` read the ring after the next one joined
    did a `first-run` sync, as it should (`TestRuler_RingChangeAfterInitialSync` expects it).
    `TestRuler_NotifySyncRulesAsync_ShouldTriggerRulesSyncingOnAllRulersWhenEnabled`
    (`GOMAXPROCS=2`): `verifySyncRulesMetrics` polls for 1 s of wall-clock time, and a sync took
    over 1.2 s. Proven by yielding in `run()` until another ruler joins, and by CPU-bound work in
    `api-change` syncs. The tests now wait for each ruler with `synctest.Wait()`, and the async test
    runs on fake time. Not fixed: other single-ruler tests in `api_test.go` and `ruler_test.go` use
    the same 1 s `verifySyncRulesMetrics` deadline.

### Production (continued)

18. **alertmanager: stopping leaked the gRPC connections to peer alertmanagers** (fixed,
    `pkg/alertmanager/multitenant.go`, `alertmanager_client.go`). `TestDistributor_DistributeRequest`,
    `TestMultitenantAlertmanager_loadAndSyncConfigs` and `TestApplyConfigStopRace_NoInhibitorLeak`
    failed together in 7 shuffled package runs of `49af8364…-67-43`: their process-wide
    `goleak.VerifyNone` found gRPC goroutines left by earlier tests. `MultitenantAlertmanager` dials
    peers through its client pool for state replication and the initial state sync, and never
    closed those clients when it stopped. Deterministic: each failing test fails when one of
    `TestMultitenantAlertmanager_zoneAwareSharding`, `_PerTenantSharding` or
    `TestAlertmanager_ReplicasPosition` runs before it; all 7 seeds pass with the fix, which
    closes the pool's clients in `stopping()`. Small impact in practice, since the process usually
    exits after stopping.

19. **alertmanager: the alertmanager client pool is never started** (not fixed, found while
    reviewing 18). The pool is a dskit timer service, but it isn't among the
    `MultitenantAlertmanager` subservices (only the lifecycler, ring and distributor are), and
    nothing else starts it. So its 10 s health checks and its removal of clients for instances
    that left the ring never run: `-alertmanager.alertmanager-client.health-check-grace-period`
    has no effect, and with pod churn, connections to departed alertmanagers pile up, retrying
    with backoff forever. Suggested fix: add the dskit pool to the subservices, as
    `pkg/ruler/client_pool.go` does, after checking that health checks against alertmanagers
    succeed.

20. **blockbuilder: `TestBlockBuilder` needed ~6 GiB of transient disk** (fixed; was open item 11).
    The rerun `f48670b5…-67-43`, with assertion lines first, showed `Condition never satisfied:
    expected job completion` in all four `with_concurrent_fetchers` subtests after ~0.5 s of real
    time. The full output, read with `snouty runs exec` at the failing moment, had `write chunks:
    preallocate: no space left on device`: writing a block preallocates a 512 MiB chunk segment, and
    the parallel subtests each compacted three tenants at once (`ShipConcurrency` 10), while the
    container's RAM-backed disk had 4.7 GB free. The failed job never completed, every goroutine in
    the synctest bubble went idle, and the fake clock reached the `Eventually` deadline. Reproduced
    on a 2.8 GiB disk image; the test now compacts one tenant at a time. In production, a block
    builder needs `ShipConcurrency` × 512 MiB of transient disk while compacting. The driver now
    tags runs whose output mentions ENOSPC with `disk-full`.

21. **usagetrackerclient: the async batcher could drop its size-triggered flush** (fixed,
    `pkg/usagetracker/usagetrackerclient/client.go`). Production bug, found by
    `TestUsageTrackerClient_TrackSeriesBatch/should_flush_batch_when_max_series_count_is_exceeded`
    (`timed out waiting for flush`, shuffled package run in `f48670b5…-67-43`). `signalFlush`
    sends to `flushChan` without blocking, and `flushChan` was unbuffered, so the signal was lost
    whenever the flush worker wasn't waiting on it: before it first reached its `select`, or while
    it was flushing. The oversized batch then waits for the next timer flush (750 ms by default).
    Proven with a 200 ms sleep at the top of `flushWorker`. Now buffered, as the sync batcher's is.

22. **usagetracker: test helper gave partitions 5 s to activate** (fixed).
    `TestUsageTracker_InvalidTenantID` (`expected 16, actual 15: All partitions should be active
    now`), twice at `GOMAXPROCS=1` in `f48670b5…-67-43`. Each partition lifecycler activates its
    partition on a later poll, and one paused lifecycler goroutine missed the deadline. Proven by
    pausing one lifecycler for 6 s. The helper now activates them through the lifecyclers.
    Not fixed: the same helper's 1 s `waitUntilAllTrackersSeeAllInstancesInTheirZones`, and other
    5 s/30 s activation waits in `tracker_test.go`.

23. **ingest: tests installed a tracer provider as otel's global** (fixed).
    `TestPusherConsumer/ingester_{client,server}_error` logged an unexpected `trace_id` in a
    shuffled package run of `f48670b5…-67-43`. `TestSampledOnlyTracer_FetchHooks` and
    `_ProduceHooks` set an always-sampling provider as the global and restored the old one, but
    otel binds tracers created from its default provider (like the package's `tracer`) to the first
    provider ever set, so restoring doesn't undo it. Deterministic for orders that run a tracer
    test first. The tests now pass the provider to kotel. Not fixed: `BenchmarkWriter_WriteSync`
    sets the global too (benchmarks only).

24. **mimir: tests leaked a memberlist KV on port 7946 and the default limits** (fixed).
    `TestMimirServerShutdownWithActivityTrackerEnabled` (and `...WhileModuleIsStarting`) failed in
    ~10 shuffled package runs of `49af8364…-67-43`: `TestMultiKVSetup`'s ring clients started a
    memberlist KV on the default port that nothing stopped, so the shutdown tests' memberlist module
    failed to bind (`address already in use`) and the server never became ready. The
    `TestRuntimeConfigLoader_*` failures came from
    `TestRuntimeConfigLoader_ActiveSeriesCustomTrackersMergingShouldNotInterfereBetweenTenants`
    changing the process-wide default limits without restoring them. Both deterministic for the
    right order or `-count=2`. Tests now use free memberlist ports, stop the KV, restore the
    default limits and `flag.CommandLine`. Not fixed: `TestOnlyValidRuntimeConfigIsLoaded` uses
    fixed ports 8080/9095 and can read a truncated runtime config file between `os.WriteFile`'s
    truncate and write.

## More tooling notes

- **`No Antithesis session errors` failed in the query, rest and tools runs**: "Module
  'go-cd1b4715352b' (github.com/grafana/mimir/pkg/querier [github.com/grafana/mimir/pkg/streamingpromql/optimize/plan.test])
  reported address 0x69b that is not in its symbol catalog: the catalog was extracted
  incompletely." That module is `pkg/querier` recompiled for another package's test binary. It
  only affects coverage attribution for that module; worth reporting to Antithesis with the
  toolexec cataloging issue above.

25. **distributor: test Kafka reader gave up after a 1 s idle poll** (fixed).
    `TestDistributor_Push_Compartments_ShouldEnforceMaxSeriesLimitsPerCompartment` (7 failures across
    `f48670b5…` and `297f97a1…`, `expected [metric_c], actual nil`). `readAllRecordsFromKafkaTopics`
    and `readAllRecordsFromKafka` stopped at the first `PollFetches` that returned nothing within
    1 s, so a fresh client that took longer to fetch metadata and connect returned no records,
    though the write had been acknowledged. This is the flake that the public issue
    [grafana/mimir#9299](https://github.com/grafana/mimir/issues/9299) added debugging for.
    Proven by stalling every fake-Kafka fetch for 1.5 s. The helpers now list the end offsets and
    read until each partition reaches them.

26. **mimir: a shutdown signal during startup made `Run()` fail and skip stopping services**
    (fixed, `pkg/mimir/mimir.go`). Production bug, found by `TestMimirServerShutdownWhileModuleIsStarting`
    (`invalid service state: Terminated, expected: New`, single-test run in `871f3a2a…-67-43`,
    `GOMAXPROCS=2`). If SIGTERM/SIGINT arrives while `Run()` is in `sm.StartAsync`, the signal
    handler's `sm.StopAsync()` moves services still in `New` to `Terminated`, so starting the next
    one fails. `Run()` returned that error without `sm.AwaitStopped`: `cmd/mimir` exits with status
    1 for a routine restart, and services already started don't finish stopping. Proven by pausing
    the start loop for 1 s after the first module. `Run()` now treats it as a requested shutdown
    and waits for the services to stop. Needs a CHANGELOG entry with the PR. Not fixed: a module
    failing during the start loop (the `serviceFailed` listener also calls `StopAsync`) still
    returns the misleading `invalid service state` error without waiting for started services.

27. **ruler: evaluation and sharding tests assumed timing** (fixed).
    `TestRuler_PrometheusRules_Evaluation/initially_unknown_(before_evaluation)` (2 single-test runs
    in `871f3a2a…-67-43`): Prometheus schedules a group's first evaluation at a hash-based slot in
    the interval, and the hash covers the random `t.TempDir()` path, so it landed 6 to 18 ms after
    the rule manager started, before the test's check (computed from the logs with
    `EvalTimestamp`). The test now holds the first evaluation in its query until it has checked.
    `TestSharding/shard_size_2,_three_rulers,_single_enabled_user` (and JOINING-ruler cases): a
    fixed 100 ms sleep for the ring update; a ruler whose ring was still empty skipped the user
    silently. Proven by delaying ring watch updates 300 ms. Each case now runs in a synctest bubble
    and waits with `synctest.Wait()`.

28. **compactor: tests assumed block ULIDs sort in creation order** (fixed).
    `TestMultitenantCompactor_ShouldSupportSplitAndMergeCompactor/smaller_compaction_ranges...` and
    `TestGroupCompactE2E/filesystem`, shuffled package runs in `297f97a1…-67-43`. Both timelines had
    backward clock skips (−0.54 s and −1.31 s). ULIDs carry the wall-clock creation time, and
    `Compaction.Sources` is sorted by ULID, so a block created after a backward step sorted earlier;
    `TestGroupCompactE2E` also picked the highest-ULID block per group, which became a source block
    marked for deletion instead of the compacted one. Proven by shifting ULID timestamps. Tests now
    compare sources as sets and skip deletion-marked blocks. Production planning only sees blocks
    not marked for deletion, so it doesn't depend on ULID order. Not verified: the
    shard-aware deduplication filter breaks ties between blocks with as many sources by ULID, so
    after a backward clock step and a crash before marking the original for deletion, an original
    block could be split again (wasted work, not data loss, as far as we can tell).

29. **frontend v2: failed-cancellation test slept instead of waiting for the enqueue** (fixed).
    `TestFrontendFailedCancellation` (single-test run in `fc0b66f0…-67-43`, `GOMAXPROCS=8`, `expected 1,
    actual 0` messages at the scheduler). The test removed the only scheduler worker 100 ms after
    starting the query, assuming it was enqueued by then; the log shows the worker removed before
    "enqueuing request attempt=1". Proven with a 300 ms sleep at the start of
    `enqueueRequestWithRetries`. It now waits for the `enqueued` counter. Not confirmed: a CANCEL
    taken off a worker's `cancelCh` by a stream whose `Send` then fails is lost, and the worker's
    other streams keep the scheduler from cancelling the query on disconnect.

30. **ingester: a test leaked a failure-watcher goroutine, and another compacted after 30 s**
    (fixed). `TestIngester_compactBlocksToReduceInMemorySeries_Concurrency` failed its leak check in a
    shuffled package run of `297f97a1…-67-43` (`FailureWatcher.WatchService.func1` stuck on a
    channel send). The leak came from `TestIngester_Startup_PartitionRingActiveBlocksOnInstanceRingActive`,
    earlier in that order: it aborts an ingester's start, the lifecycler fails, and nothing reads
    the ingester's `subservicesWatcher` after `starting()` failed. Deterministic for that test order.
    The test's cleanup now drains and closes the watcher. Verifying it exposed a second flake:
    the concurrency test disabled `HeadCompactionInterval`, but the ingester compacts on the 30 s
    `HeadCompactionIntervalWhileStarting` while starting, which rejected its writes in runs over
    30 s; disabled too. In production the ingester leaks one goroutine when a subservice fails
    after it stopped reading the watcher, only when it's already terminal; negligible.

31. **api: test helper picked a port, released it and bound it again later** (fixed).
    `TestNewRouteMaxBodySize/form-encoded_body_within_limit:_handler_runs`, 6 failures in shuffled
    package runs of `871f3a2a…-67-43`: `server.New` failed with `bind: address already in use`
    before any request. `getHostnameAndRandomPort` listened on port 0, closed it and returned the
    port, so it could be reused before `server.New` bound it (including by the helper's own second
    pick). Proven by making both picks return the same port. Test servers now bind port 0 and read
    the address back. Not fixed: `pkg/mimir/mimir_test.go` has the same helper; dskit's `server.New`
    doesn't close its HTTP listener when the gRPC bind fails.

32. **usagestats: `TestCounter` assumed exactly 1 s between reset and rate update** (fixed).
    3 single-test runs in `871f3a2a…-67-43` (`560 is not >= 590`). The rate is total / time since
    reset, so 1.07 s gives 560/s. Proven with a 100 ms sleep in `updateRate`. The test now checks
    the rate against the measured elapsed time. Not fixed: `report.go` reads a counter's value
    and resets it in separate steps, so an `Inc` in between is lost from the usage report.

33. **scheduler: tests gave the scheduler 200 ms to end a stream** (fixed).
    `TestSchedulerForwardsErrorToFrontend_ProtobufPayload` (`timed out waiting to exhaust stream
    after calling CloseSend`, `fc0b66f0…-67-43`). After `CloseSend`, the scheduler forwards the
    error to the frontend over gRPC (or runs `frontendDisconnected`) before its handler returns, and
    `util.CloseAndExhaust` waits only 200 ms. Proven with a 500 ms sleep in `forwardErrorToFrontend`.
    A test helper now waits for the stream's context to end; used at all 13 call sites. Not fixed:
    `TestSchedulerQuerierMetrics` gives a metric 1 s to drop after cancelling a stream.

34. **usagetracker: tests' 50 ms lifecycler polling starved the fake Kafka broker** (fixed).
    `TestUsageTracker_PartitionAssignment` (single-test run in `297f97a1…-67-43`, `GOMAXPROCS=1`):
    `unable to load events in reasonable amount of time` from a partition handler's start. The
    failing call was a Kafka Metadata request, which ran out of franz-go's retries; the
    10-minute startup deadline never fired. With 13 parallel subtests, hundreds of lifecyclers
    polled every 50 ms (production: 5 s), each decoding the partition ring, starving the in-process
    broker. Proven by stalling the events-topic Metadata requests; unmodified, `-race -cpu=1` timed
    out after 15 minutes with 419 Kafka i/o timeouts, and passes in 28 s with the fix. Tests now
    poll every second. Not verified, found while reading the code: a partition handler whose startup
    deadline expires before its events reader is assigned starts without ever consuming the other
    zone's events, so its series counts drift; a failed handler start leaks its two Kafka clients.

35. **blockbuilder: a nil-pointer panic when the context is done before creating fetchers**
    (fixed, `pkg/blockbuilder/blockbuilder.go`). Production bug, found by
    `TestConsumeJob_FailsWhenAClusterFetchFails` (panic in `(*ConcurrentFetchers).Start` on a nil
    receiver, run `29ca11a5…-67-43`, `GOMAXPROCS=4`). `newFetchers` loops `for boff.Ongoing()`, so
    with a context that is already done it makes no attempt and returns `(nil, nil)`, and
    `consumePartitionSection` calls `Start` on the nil fetchers. On the multi-cluster merge path,
    one cluster's failure cancels the shared context, so another cluster's goroutine that hasn't
    created its fetchers yet crashes the whole block-builder instead of failing the job; a job
    context cancelled just before (e.g. on shutdown) does the same on the single-cluster path.
    New test `TestConsumePartitionSection_FailsWhenTheContextIsCancelledBeforeCreatingFetchers`
    panics before the fix every time. `newFetchers` now returns the backoff's cause.

36. **mimir: shutdown test's SIGINT could arrive before Mimir's signal handler listened** (fixed).
    A shuffled `pkg/mimir` package run in `a67664c5…-67-43` (`GOMAXPROCS=1`) was killed by
    `signal=interrupt` right after "Application stopped". `Run()` registers its signal handler
    (`signal.Notify` inside dskit's `Handler.Loop`) in a goroutine, which `/ready` doesn't wait for;
    `TestMimirServerShutdownWithActivityTrackerEnabled` sent SIGINT once `/ready` returned 200, so a
    paused handler goroutine let Go's default action kill the test binary. Proven with a 3 s sleep
    before `handler.Loop()`. The test now catches SIGINT itself and resends it until Mimir stops,
    like `TestMimirServerShutdownWhileModuleIsStarting` already did. Not fixed (production): a
    SIGTERM in the first moments of startup, before that goroutine registers, kills Mimir without a
    graceful shutdown.

37. **mimir: `TestOnlyValidRuntimeConfigIsLoaded` slept instead of waiting for reloads** (fixed).
    Shuffled package run in `a67664c5…-67-43`, `GOMAXPROCS=8`: `expected 20h, actual 15h`. After
    each write the test slept 2 × the 100 ms reload period and assumed the reload had happened.
    Proven by delaying non-initial reloads by 500 ms in the vendored runtime-config manager: the old
    test (with free ports) fails at the reload metric check, the new one passes. The test now polls
    for each reload's outcome, replaces the file atomically (an `os.WriteFile` truncation could be
    read as a valid empty config), and binds free ports instead of 8080/9095.

38. **distributor: rate limiter test relied on no time passing between pushes** (fixed).
    `TestDistributor_PushIngestionRateLimiter/evenly_share_the_ingestion_limit_across_distributors`
    (`29ca11a5…-67-43`, `GOMAXPROCS=2`): a push the test expected to be rate limited succeeded.
    The token bucket refills 5 tokens/s per distributor, and the timeline had a +0.71 s clock skip
    during the test. Proven with a 1 s sleep before each push. The test now freezes `mtime`.

39. **compactor: partial block deletion tests used a 1 ns delay against just-written files**
    (fixed). `TestBlocksCleaner_ShouldRemovePartialBlocksOutsideDelayPeriod` (`29ca11a5…-67-43`,
    `GOMAXPROCS=8`), with a −0.41 s clock skip during the test; the sibling
    `..._ShouldRemovePartiallyDeletedBlocksWithMarkerOutsideDelayPeriod` has the same pattern. Proven
    by moving the cleaner's cutoff back 500 ms. The tests now backdate the block files by 2 h and use
    a 1 h delay. In production a backward skip only keeps partial blocks longer (the safe
    direction); deleting a block still being uploaded would need hours of skew against the 4 h
    minimum delay.

40. **mimirpb: ref leak test assumed a freed buffer's address isn't reused** (fixed).
    `TestInstrumentRefLeaks`, shuffled package run in `29ca11a5…-67-43`, `GOMAXPROCS=1`: the read of
    a reference into a freed buffer didn't fault. In tests the global codec unmaps freed buffers
    immediately (`BeforeReusePeriod: 0`), so another mapping from any thread (instrumented buffers of
    leftover goroutines, the race runtime) can reuse the address before the read. Proven on Linux by
    mapping one page right after `FreeBuffer`: the identical assertion fails. The test now checks
    the fault with a codec that keeps freed pages mapped with `PROT_NONE` (as production's 2 m
    default does) and the metrics with a codec of its own, which also makes it pass `-count>1`.

41. **compactor scheduler: rejected requests between reporting Running and calling `run()`**
    (fixed, `pkg/compactor/scheduler/scheduler.go`). Production bug, found by
    `TestScheduler_JobLifecycleMetrics` (`compactor scheduler is not currently running`, shuffled
    package run in `52007628…-67-43`, `GOMAXPROCS=2`). The scheduler set its `running` flag in
    `run()`, but dskit marks the service Running, which releases `StartAndAwaitRunning`, before it
    calls `run()`. In between, the guarded handlers (`PlannedJobs`, `UpdatePlanJob`,
    `UpdateCompactionJob`, ...) returned Unavailable; `LeaseJob` has no guard, which is why the
    test's lease succeeded and its plan update failed. Same pattern as finding 1. Proven with a
    200 ms sleep at the top of `run()`: the test fails every time, and passes with the fix and the
    sleep. The flag is now set at the end of `start()`; dskit still calls `stop()`, which clears it,
    if the context is cancelled before Running. Workers retry Unavailable, so the impact was
    spurious errors and retries at startup.

42. **ingester: startup replay tests gave replay one second from the Fetch request** (fixed).
    `TestIngester_Compartments_ShouldConsumeReadCompartmentTopicAtStartup` (`52007628…-67-43`,
    `GOMAXPROCS=2`): `Condition never satisfied`. After seeing a Fetch request on each fake Kafka
    cluster, the test gave `compactionsTriggered > 0` one second, which also had to cover the
    response, decoding, creating the tenant's TSDB (slow under `-race`) and a 100 ms compaction
    tick; in the failing timeline the TSDB was still being opened 0.8 s after the Fetch. Proven
    with a 1.5 s sleep in `createTSDB`, which reproduces the exact failure. The tests now wait for
    the replayed series to reach the head before the 1 s checks. The non-compartment twin,
    `TestIngester_ShouldReplayPartitionAtStartupAndThenJoinTheRings`, failed the same way under
    that sleep and got the same fix. The failure excerpt had no line number because testify's
    `Error Trace:` line wasn't kept; the driver now keeps it.

43. **mimirpb: dirty-pool tests left a dirty `TimeSeries` in the global pool** (fixed).
    `TestRW2Unmarshal/rw2_compatible_produces_expected_WriteRequest` panicked with `pool returned
    dirty TimeSeries` in a shuffled package run of `52007628…-67-43` (`GOMAXPROCS=4`), four tests
    after `TestTimeseriesFromPool`. Its "panics if pool returns dirty TimeSeries" subtests put a
    dirty object into the global pool 100 times, then drained it with 1000 `Get` calls. `Get`
    can't reach another P's private slot, so if the test goroutine moved to another P after the
    `Put`s, one dirty object stayed in that slot until a later test on that P took it. Proven by
    pinning the goroutine to chosen Ps: the old drain left the object 20/20 times, and the
    original seed then failed 3/3 with the Antithesis stack; with the fix it passed 3/3. The
    cleanup now runs two GCs, which empty every pool slot. No production code puts dirty objects
    into the pool, despite what the panic message suggests.
