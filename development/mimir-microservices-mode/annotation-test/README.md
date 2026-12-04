# Compose test for PR #15060 (typed annotations)

Files:
Test files only, for a temporary branch. Do NOT merge. The compose changes they need are in the local `dockercompose` commit, and the `sgn()` cases need the local `add test annotation` commit.

- `push-test-histograms.sh`: pushes non-monotonic classic histograms through the distributor Influx endpoint.
- `annotation-queries.sh`: the annotation test queries (sharding, splitting, CSE, `@ end()`, spin-off, range vector splitting, `histogram_quantile` nested in a split subquery, cache, querier HTTP API, custom `sgn()` kind).
- `check-partial-cache-annotations.sh`: queries A-D for cache hits that cover part of a cached extent.
- `check-range-vector-splitting-cache-annotations.sh`: `histogram_quantile` nested in a split subquery, with part of the result from the range vector splitting cache. Needs a temporary runtime override, see "Range vector splitting cache" below.
- `build-old-mimir.sh`: builds `mimir-old` from the merge base (git archive, no checkout change) for the mixed-version test.

## What the compose changes do (docker-compose.jsonnet `_config`)

- `ruler_use_remote_execution: true` (ruler -> query-frontend, like GC).
- `enable_second_querier: true` -> `querier-2` on port 8009.
- `querier_2_old_binary` (default false) -> querier-2 runs `./mimir-old`, mounted read-only.
- `enable_subquery_spin_off: true` -> `-query-frontend.subquery-spin-off-enabled=true`.
- `enable_range_vector_splitting: true` -> range vector splitting on query-frontend and queriers, memcached backend, with subquery splitting.
- `short_split_intervals: true` -> 10m for `-query-frontend.split-queries-by-interval` and the range vector split interval (dev only has ~20m of queryable recent data).
- `enable_influx_push: true` -> `-distributor.influx-endpoint-enabled=true` (hidden flag; verified it parses).
- mimirService gets a `binary` option. `.gitignore` gets `mimir-old`.

## Run

```
cd ~/Projects/mimir-anno/development/mimir-microservices-mode
BUILDX_BUILDER=default LATEST_BUILD_IMAGE_TAG=latest ./compose-up.sh -d
annotation-test/push-test-histograms.sh   # FOLLOW=false to only backfill
```

- `BUILDX_BUILDER=default` is needed: the selected buildx builder (docker-container driver) can't see the local build image and tries the registry (gcloud auth expired). Per-command env var, no global change.
- Only the last ~20m of data is queryable (`query_ingesters_within: 20m`; store-gateways had no blocks for backfilled data during the test). Keep query ranges inside that window.
- Stop: `./compose-down.sh`.

## Range vector splitting cache

The range vector splitting cache doesn't store splits inside the out-of-order window, which is 1h in `config/mimir.yaml`. Only ~20m of data is queryable, so with the default config nothing is cached, and cases 9b-9d of `annotation-queries.sh` don't use the cache. For `check-range-vector-splitting-cache-annotations.sh`, add this override for the test tenant to `config/runtime.yaml` (it reloads every 10s, no restart needed), and remove it afterwards:

```
overrides:
  anonymous:
    out_of_order_time_window: 5m
```

Result 2026-12-05: query 2 used the cached split (1 request, 1 hit in the queriers), and its info had the same details as the no-store query (60 samples) and a position (1:43).

## Queries

Expected count for one metric = 16 non-monotonic series x steps with data. Both metrics have the same message (no metric name after rate()), so `a or b` merges into one annotation.

```
now=$(date +%s); end=$((now - now%60 - 720)); start=$((end-480))
# Sharded (histogram_quantile runs in the query-frontend):
curl -s localhost:8007/prometheus/api/v1/query_range --data-urlencode 'query=histogram_quantile(0.9, rate(anno_test_a_bucket[1m]))' -d start=$start -d end=$end -d step=60 | jq .infos
# Not sharded, not cached (each 10m split runs completely on a querier, so annotations cross the querier -> frontend hop):
curl -s -H 'Sharding-Control: 0' -H 'Cache-Control: no-store' localhost:8007/prometheus/api/v1/query_range --data-urlencode 'query=histogram_quantile(0.91, rate(anno_test_a_bucket[1m]))' -d start=$start -d end=$end -d step=60 | jq .infos
```

Change the quantile to get a new cache key.

Rechecked 2026-11-13 (after a 30m backfill with FOLLOW=false):
- Merge across two expressions: `histogram_quantile(0.9, rate(anno_test_a_bucket[1m])) or histogram_quantile(0.9, rate(anno_test_b_bucket[1m]))` gives one info with 2x the count (352 = 11 steps x 32). Do NOT use `histogram_quantile(0.9, rate(a[1m]) or rate(b[1m]))`: after rate() both metrics have the same labels, so `or` drops b before histogram_quantile, and the count is the same as for a alone.
- Cache bug repro: `end=$((now - now%60)); start=$((end-900))`, no headers, run 3 times with a new quantile: 240, 304, 304; with `Cache-Control: no-store`: 240. A 10m range or an 18m range that ends 1 minute earlier did not show the over-count in my runs (not explained yet).

## Results (2026-11-12, HEAD 75d5a709c1)

- Sharded range and instant queries: one merged annotation, count = expected.
- Not sharded, both queriers new: one merged annotation, stable count across runs; both queriers served requests (EvaluateQueryRequest counts on 8005 and 8009).
- Mixed version (querier-2 = merge base 8c8cb389dd): splits from the old querier come back as the old plain string without details, splits from the new querier come back typed and merged. Two infos at most, no errors. As designed.
- BUG FOUND (cache): a range query that ends inside the max cache freshness window (10m) over-counts on the second run (240 -> 288, +48 = 3 fresh steps x 16). A range that ends before the window is stable (128, 128, 128).
  Cause (pkg/streamingpromql/optimize/plan/splitandcache/cache_operator.go): calculateExtents evaluates one extent up to stepAlignedEndT (including the freshness window), but writeCacheEntry stores the annotations of all extents with a cached extent that ends at cacheableRangeEndT. The next query re-evaluates the fresh part, and its annotation is merged with the cached one that already counted it. Pre-existing on main, but invisible there: main's MQE HQ annotation had no details, so identical strings were deduplicated. Stats don't have this problem because they are per step (AddSubRange).

## Case 2 confirmed (2026-11-12 22:10 UTC, stack restarted)

Cached extents give their whole annotation set to any query that uses them, also when the query covers only part of the extent, or when the extent is only joined because it is one step before/after the query (cache_operator.go:943 merges annotations of all extents in inDesiredTimeRange; stats are filtered at :906). The cache key is the split interval start, so queries with different ranges in the same split share extents.

One 10m split (21:50-22:00) fully before the freshness threshold, same query each time, step 60s:

| Query | Range | Cache | Data steps | Info count, time range |
|---|---|---|---|---|
| A (writes cache) | 21:53-21:57 | on | 5 | 80, 21:53->21:57 (correct) |
| B inside A | 21:54-21:55 | on | 2 | 80, 21:53->21:57 (wrong) |
| B | 21:54-21:55 | no-store | 2 | 32, 21:54->21:55 |
| C = A moved 1 step later | 21:54-21:58 | on | 5 | 96, 21:53->21:58 (wrong) |
| C | 21:54-21:58 | no-store | 5 | 80, 21:54->21:58 |
| B again | 21:54-21:55 | on | 2 | 96, 21:53->21:58 (wrong) |
| D, 1 step before A | 21:52 | on | 1 | 112, 21:52->21:58 (wrong) |
| D | 21:52 | no-store | 1 | 16, 21:52->21:52 |

Data is correct in all cases, only annotations are wrong. The counts grow as the cached extent grows (sliding window). Not tested on main (there the strings have no details, so only the "data outside the range" part could show).

Test gotchas:
- Ingesters are only queried when the (split) query end is within query_ingesters_within (20m) of now; store-gateways have no blocks for test data. So pick a split that ends before now-10m (cacheable) but after now-20m: run just after a 10m boundary and use the split [now/600*600-1200, +600).
- After a restart, queriers loaded the old bucket index before the compactor updated it ("bucket index is too old"); `docker compose restart querier querier-2` fixed it.
- In zsh, `${4:+-H "Cache-Control: no-store"}` is one word; use an array for optional curl headers.

## After the WithoutDetails change (2026-11-12 23:21 UTC, uncommitted working tree on top of 4cc2896f2d)

`check-partial-cache-annotations.sh` (queries A-D): every cache hit (A again, B, C, D) gives one plain info without details ("info (1:29)"); every no-store run gives the correct details (B 32, C 80, D 16). A's first run (no hit) gives the correct details (80).
Case 1 (15m range ending at the current minute, 3 runs): 256, plain, plain; no-store 256.

## Old query-frontend + new queriers (2026-11-21, branch HEAD with the uncommitted fixes, later committed as `1a26cf9564`..`9a4c5c3aa4`)

New compose options (in the `dockercompose` fixup): `query_frontend_old_binary: true` runs `./mimir-old` for the query-frontend; `query_frontend_remote_execution: false` adds `-query-frontend.enable-remote-execution=false` plus `use-mimir-query-engine-for-sharding=false` and `...-for-splitting-and-caching-results=false` (the QF config check needs these without remote execution). `mimir-old` built with `build-old-mimir.sh` from merge base `36bf1394bc`. 30m backfill, 15m range ending 2m before the current minute, step 60.

With remote execution (8 EvaluateQueryRequest on querier-1, 0 on querier-2): sharded, not sharded + no-store, `a or b`, cached run 2, instant: each gives one plain info `PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see ...) (1:25)`, status success, 32 series, no QF errors.

Without remote execution (old middlewares, querier HTTP API; 38 and 33 query_range requests on the two queriers): sharded, sharded cached run 2, not sharded + no-store, `a or b` not sharded: each gives one plain info, status success, no QF errors.

So an old query-frontend gives the same single plain info as on main. Settings restored to the defaults afterwards, stack stopped.
