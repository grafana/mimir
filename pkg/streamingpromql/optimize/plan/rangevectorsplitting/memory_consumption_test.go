// SPDX-License-Identifier: AGPL-3.0-only

package rangevectorsplitting_test

import (
	"cmp"
	"context"
	"fmt"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"slices"
	"testing"
	"time"

	"github.com/go-kit/log"
	dskitcache "github.com/grafana/dskit/cache"
	dskitmetrics "github.com/grafana/dskit/metrics"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/caching"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/cache"
	"github.com/grafana/mimir/pkg/streamingpromql/requestoptions"
	"github.com/grafana/mimir/pkg/util/globalerror"
	"github.com/grafana/mimir/pkg/util/limiter"
)

// TestQuerySplitting_MemoryConsumptionEstimate checks that the estimated peak memory consumption of a query that uses
// range vector splitting is close to the peak live heap while it runs.
//
// Series labels do not sort in time order. So when series churn, reading a series from an uncached split buffers the
// series that sort before it. When series do not churn, most of the memory is held by the results waiting to be cached.
func TestQuerySplitting_MemoryConsumptionEstimate(t *testing.T) {
	const splitInterval = 2 * time.Hour

	testCases := map[string]struct {
		function          string
		cacheableRanges   int
		seriesPerRange    int
		newSeriesPerRange int
		newHistogram      func(v float64) *histogram.FloatHistogram
	}{
		"few ranges with many churning series":   {function: "increase", cacheableRanges: 20, seriesPerRange: 1_000, newSeriesPerRange: 500},
		"many ranges with few churning series":   {function: "increase", cacheableRanges: 100, seriesPerRange: 100, newSeriesPerRange: 50},
		"stable series":                          {function: "increase", cacheableRanges: 20, seriesPerRange: 1_000},
		"rate of histograms":                     {function: "rate", cacheableRanges: 20, seriesPerRange: 500, newSeriesPerRange: 250, newHistogram: exponentialHistogram},
		"sum_over_time of histograms":            {function: "sum_over_time", cacheableRanges: 20, seriesPerRange: 500, newSeriesPerRange: 250, newHistogram: exponentialHistogram},
		"rate of histograms with custom buckets": {function: "rate", cacheableRanges: 20, seriesPerRange: 500, newSeriesPerRange: 250, newHistogram: customBucketsHistogram},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			// The query covers (1h, ts]. The aligned 2h ranges from 2h to ts are cacheable, and the head and tail are not.
			ts := timestamp.Time(0).Add(time.Duration(tc.cacheableRanges+1) * splitInterval)
			expr := fmt.Sprintf("sum(%s(test_metric[%dh]))", tc.function, 2*tc.cacheableRanges+1)
			promStorage := storageWithSeries(t, tc.seriesPerRange, tc.newSeriesPerRange, tc.cacheableRanges+1, splitInterval, tc.newHistogram)

			reg := prometheus.NewPedanticRegistry()
			// Cached entries must not count towards the live heap of the query that writes them.
			backend := &readOnlyBackend{InMemoryCache: caching.NewInMemoryCache()}
			engine := createSplittingEngine(t, reg, splitInterval, false, true, cache.NewCacheFactoryWithBackend(backend, streamingpromql.NewStaticQueryLimitsProvider(), createEmptyPrefixCacheKeyGenerator(), reg, log.NewNopLogger()))

			run := func(name string, options requestoptions.Options, expectedHits int) {
				ctx := requestoptions.ContextWithOptions(t.Context(), options)
				hitsBefore := backend.HitCount
				estimateBefore := estimatedPeakMemoryConsumptionSum(t, reg)

				peakHeap := measurePeakLiveHeap(promStorage, tc.cacheableRanges*tc.seriesPerRange/50, func(probed storage.Storage) {
					result, _ := runInstantQueryWithContext(t, ctx, engine, probed, expr, ts)
					require.NoError(t, result.Err)
				})

				require.Equal(t, expectedHits, backend.HitCount-hitsBefore)
				estimate := estimatedPeakMemoryConsumptionSum(t, reg) - estimateBefore

				t.Logf("%-28s peak live heap=%6.1fMB, estimated peak=%6.1fMB, estimate covers %.0f%%", name, peakHeap/1e6, estimate/1e6, 100*estimate/peakHeap)
				// The tolerance allows for unused capacity in allocations and maps.
				require.InEpsilon(t, peakHeap, estimate, 0.25, "%s: estimated peak should be close to the peak live heap", name)
			}

			// Without series churn or caching, splitting holds little memory. Most of the live heap is then chunk metadata held
			// by the storage, which the estimate does not include, whether or not the query is split.
			if tc.newSeriesPerRange > 0 {
				run("caching disabled", requestoptions.Options{CacheDisabled: true}, 0)
			}
			run("nothing cached", requestoptions.Options{}, 0)

			backend.allowWrites = true
			result, _ := runInstantQueryWithContext(t, t.Context(), engine, promStorage, expr, ts)
			require.NoError(t, result.Err)
			require.Len(t, backend.Entries, tc.cacheableRanges)
			backend.allowWrites = false

			run("everything cached", requestoptions.Options{}, tc.cacheableRanges)

			evictEverySecondRange(t, backend.Entries)
			run("every second range missing", requestoptions.Options{}, tc.cacheableRanges/2)
		})
	}
}

// TestQuerySplitting_UncacheableResultsNotRetained checks that the estimate for a query with caching disabled does not
// include the results of every range. The series do not churn, so no results are buffered.
func TestQuerySplitting_UncacheableResultsNotRetained(t *testing.T) {
	const (
		splitInterval = 2 * time.Hour
		splitRanges   = 50
	)

	ts := timestamp.Time(0).Add((splitRanges + 1) * splitInterval)
	expr := fmt.Sprintf("sum(increase(test_metric[%dh]))", 2*splitRanges+1)
	promStorage := storageWithSeries(t, 200, 0, splitRanges+1, splitInterval, exponentialHistogram)

	estimatedPeak := func(cacheDisabled bool) float64 {
		reg := prometheus.NewPedanticRegistry()
		engine, _ := createSplittingEngineWithCache(t, reg, splitInterval, false, true)
		ctx := requestoptions.ContextWithOptions(t.Context(), requestoptions.Options{CacheDisabled: cacheDisabled})
		result, _ := runInstantQueryWithContext(t, ctx, engine, promStorage, expr, ts)
		require.NoError(t, result.Err)
		return estimatedPeakMemoryConsumptionSum(t, reg)
	}

	require.Less(t, estimatedPeak(true), estimatedPeak(false)/2)
}

// TestQuerySplitting_MemoryConsumptionLimit checks that a query is rejected because of memory held by range vector
// splitting itself, whether or not its ranges are cached.
func TestQuerySplitting_MemoryConsumptionLimit(t *testing.T) {
	const (
		splitInterval   = 2 * time.Hour
		cacheableRanges = 50
		seriesPerRange  = 200
	)

	ts := timestamp.Time(0).Add((cacheableRanges + 1) * splitInterval)
	expr := fmt.Sprintf("sum(increase(test_metric[%dh]))", 2*cacheableRanges+1)
	promStorage := storageWithSeries(t, seriesPerRange, seriesPerRange/2, cacheableRanges+1, splitInterval, nil)
	backend := caching.NewInMemoryCache()

	// This limit is lower than the memory needed to buffer series from the uncached split.
	result, _ := runInstantQueryWithContext(t, t.Context(), newSplittingEngineWithLimit(t, backend, 10_000_000), promStorage, expr, ts)
	require.ErrorContains(t, result.Err, globalerror.MaxEstimatedMemoryConsumptionPerQuery.Error())
	require.Empty(t, backend.Entries)

	result, _ = runInstantQueryWithContext(t, t.Context(), newSplittingEngineWithLimit(t, backend, 0), promStorage, expr, ts)
	require.NoError(t, result.Err)
	require.Len(t, backend.Entries, cacheableRanges)

	// The encoded entries alone are larger than this limit.
	encodedBytes := 0
	for _, e := range backend.Entries {
		encodedBytes += len(e.Value)
	}
	result, _ = runInstantQueryWithContext(t, t.Context(), newSplittingEngineWithLimit(t, backend, uint64(encodedBytes)-1), promStorage, expr, ts)
	require.ErrorContains(t, result.Err, globalerror.MaxEstimatedMemoryConsumptionPerQuery.Error())
}

// TestQuerySplitting_MemoryConsumptionLimitAtManyPoints checks that a query can reach the limit at any point without a
// panic. The memory consumption tracker panics if range vector splitting releases more memory than it tracked.
func TestQuerySplitting_MemoryConsumptionLimitAtManyPoints(t *testing.T) {
	promStorage := promqltest.LoadedStorage(t, `
		load 10m
			some_metric{env="1", type="float"} 0+1x60
			some_metric{env="2", type="float"} _x20 0+2x40
			some_metric{env="1", type="histogram"} {{schema:0 sum:1 count:1 buckets:[1]}}+{{schema:0 sum:5 count:4 buckets:[1 2 1]}}x60
			some_metric{env="2", type="histogram"} _x20 {{schema:0 sum:1 count:1 buckets:[1]}}+{{schema:0 sum:5 count:4 buckets:[1 2 1]}}x40
			some_metric{env="1", type="mixed"} 0+1x30 {{schema:0 sum:1 count:1 buckets:[1]}}x30
	`)
	t.Cleanup(func() { require.NoError(t, promStorage.Close()) })
	ts := timestamp.Time(0).Add(9 * time.Hour)

	for _, expr := range []string{
		"rate(some_metric[8h])",
		"sum_over_time(some_metric[8h])",
		"avg_over_time(some_metric[8h])",
		"last_over_time(some_metric[8h])",
		"max_over_time(some_metric[8h])",
		"count_over_time(some_metric[8h])",
		"present_over_time(some_metric[8h])",
		"sum_over_time(some_metric[8h:10m])",
	} {
		t.Run(expr, func(t *testing.T) {
			for _, cached := range []string{"nothing cached", "everything cached", "some ranges cached"} {
				t.Run(cached, func(t *testing.T) {
					backend := &trackerCapturingBackend{readOnlyBackend: readOnlyBackend{InMemoryCache: caching.NewInMemoryCache()}}

					run := func(limit uint64) error {
						ctx := user.InjectOrgID(t.Context(), "test-user")
						q, err := newSplittingEngineWithLimit(t, backend, limit).NewInstantQuery(ctx, promStorage, nil, expr, ts)
						require.NoError(t, err)
						defer q.Close()
						return q.Exec(ctx).Err
					}

					if cached != "nothing cached" {
						backend.allowWrites = true
						require.NoError(t, run(0))
						require.NotEmpty(t, backend.Entries)
						backend.allowWrites = false
					}
					if cached == "some ranges cached" {
						evictEverySecondRange(t, backend.Entries)
					}

					require.NoError(t, run(0))
					peak := backend.tracker.PeakEstimatedMemoryConsumptionBytes()

					const steps = 100
					for step := range uint64(steps) {
						limit := 1 + step*(peak-1)/steps
						require.ErrorContains(t, run(limit), globalerror.MaxEstimatedMemoryConsumptionPerQuery.Error())
					}
					require.NoError(t, run(peak))
				})
			}
		})
	}
}

// TestQuerySplitting_MemoryConsumptionReleasedOnPartialConsumption checks that buffered series that are never read are
// released. The test engine is pedantic, so closing a successful query panics if any tracked memory was not returned.
func TestQuerySplitting_MemoryConsumptionReleasedOnPartialConsumption(t *testing.T) {
	_, engine := setupEngineAndCache(t)
	// Series 3 is the only series in the first range, so reading it from the next split buffers series 1 and 2.
	promStorage := promqltest.LoadedStorage(t, `
		load 10m
			some_metric_total{env="1"} _x12 0+1x48
			some_metric_total{env="2"} _x12 0+2x48
			some_metric_total{env="3"} 0+3x60
			filter_metric{env="3"} 1+0x60
	`)
	t.Cleanup(func() { require.NoError(t, promStorage.Close()) })

	// Without caching, the split operator does not read the series that its parent skips.
	ctx := user.InjectOrgID(requestoptions.ContextWithOptions(t.Context(), requestoptions.Options{CacheDisabled: true}), "test-user")
	ts := timestamp.Time(0).Add(6 * time.Hour)
	q, err := engine.NewInstantQuery(ctx, promStorage, nil, "increase(some_metric_total[5h]) and on(env) filter_metric", ts)
	require.NoError(t, err)
	require.Equal(t, expectedScalarResult(ts, 90, "env", "3"), q.Exec(ctx))
	require.NotPanics(t, q.Close)
}

// TestQuerySplitting_ResultsReleasedAfterStoring checks that the results of each range are released once they are stored in
// the cache, and not only when the query is closed.
func TestQuerySplitting_ResultsReleasedAfterStoring(t *testing.T) {
	promStorage := promqltest.LoadedStorage(t, `
		load 10m
			some_metric{env="1"} {{schema:0 sum:1 count:1 buckets:[1]}}x60
			some_metric{env="2"} {{schema:0 sum:1 count:1 buckets:[1]}}x60
	`)
	t.Cleanup(func() { require.NoError(t, promStorage.Close()) })

	backend := &trackerCapturingBackend{readOnlyBackend: readOnlyBackend{InMemoryCache: caching.NewInMemoryCache()}}
	result, _ := runInstantQueryWithContext(t, t.Context(), newSplittingEngineWithLimit(t, backend, 0), promStorage, "sum_over_time(some_metric[8h])", timestamp.Time(0).Add(9*time.Hour))
	require.NoError(t, result.Err)

	require.Len(t, backend.resultsBytesWhenStoring, 3)
	for i, resultsBytes := range backend.resultsBytesWhenStoring[1:] {
		require.Less(t, resultsBytes, backend.resultsBytesWhenStoring[i], "results of the previous range should be released")
	}
}

func newSplittingEngineWithLimit(t *testing.T, backend caching.Backend, limit uint64) promql.QueryEngine {
	t.Helper()

	opts := defaultSplittingOpts()
	limits := streamingpromql.NewStaticQueryLimitsProvider()
	limits.MaxEstimatedMemoryConsumptionPerQuery = limit
	opts.Limits = limits

	planner, err := streamingpromql.NewQueryPlanner(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)

	cacheFactory := cache.NewCacheFactoryWithBackend(backend, limits, createEmptyPrefixCacheKeyGenerator(), prometheus.NewRegistry(), log.NewNopLogger())
	engine, err := streamingpromql.NewEngineWithCache(opts, stats.NewQueryMetrics(nil), planner, cacheFactory)
	require.NoError(t, err)
	return engine
}

type trackerCapturingBackend struct {
	readOnlyBackend
	tracker                 *limiter.MemoryConsumptionTracker
	resultsBytesWhenStoring []uint64 // Memory consumption tracked for intermediate results at each call to SetAsync.
}

func (b *trackerCapturingBackend) GetMulti(ctx context.Context, keys []string, opts ...dskitcache.Option) (map[string][]byte, error) {
	var err error
	if b.tracker, err = limiter.MemoryConsumptionTrackerFromContext(ctx); err != nil {
		return nil, err
	}
	return b.readOnlyBackend.GetMulti(ctx, keys, opts...)
}

func (b *trackerCapturingBackend) SetAsync(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	b.resultsBytesWhenStoring = append(b.resultsBytesWhenStoring, b.tracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.RangeVectorSplittingIntermediateResults))
	return b.readOnlyBackend.SetAsync(ctx, key, value, ttl)
}

type readOnlyBackend struct {
	*caching.InMemoryCache
	allowWrites bool
}

func (b *readOnlyBackend) SetAsync(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if !b.allowWrites {
		return nil
	}
	return b.InMemoryCache.SetAsync(ctx, key, value, ttl)
}

// storageWithSeries returns storage with seriesPerRange series in each range. Each range replaces newSeriesPerRange of the
// series in the previous range. Samples are floats if newHistogram is nil.
func storageWithSeries(t *testing.T, seriesPerRange, newSeriesPerRange, rangeCount int, rangeLength time.Duration, newHistogram func(v float64) *histogram.FloatHistogram) storage.Storage {
	t.Helper()

	const samplesPerRange = 4

	// Histograms from the same chunk share their custom bucket bounds. The default block duration of the test storage is
	// longer than in Mimir, so series would have chunks that span many ranges.
	promStorage := promqltest.LoadedStorage(t, "", func(opts *tsdb.Options) {
		opts.MinBlockDuration = rangeLength.Milliseconds()
		opts.MaxBlockDuration = rangeLength.Milliseconds()
		// The storage also writes head chunks to disk at this interval, which changes the live heap. On a slow machine, the
		// default interval can end while a test measures the live heap.
		opts.BlockReloadInterval = 24 * time.Hour
	})
	// Compaction runs in the background, so its memory consumption would be included in the measured live heap.
	promStorage.DisableCompactions()
	t.Cleanup(func() { require.NoError(t, promStorage.Close()) })

	for rangeIdx := range rangeCount {
		firstSeries := rangeIdx * newSeriesPerRange
		refs := make([]storage.SeriesRef, seriesPerRange)
		lbls := make([]labels.Labels, seriesPerRange)

		for i := range lbls {
			// Multiplying modulo a prime gives each series a unique ID that does not sort in time order.
			id := (firstSeries + i) * 48_271 % 100_000_007
			lbls[i] = labels.FromStrings(
				"__name__", "test_metric",
				"cluster", "test-cluster",
				"container", "test-container",
				"instance", fmt.Sprintf("10.0.%d.%d:8080", id/250, id%250),
				"job", "test-namespace/test-job",
				"namespace", "test-namespace",
				"pod", fmt.Sprintf("test-deployment-%010d-abcde", id),
				"reason", "test-reason",
				"status", "test-status",
				"type", "test-type",
			)
		}

		app := promStorage.Appender(t.Context())
		for sampleIdx := range samplesPerRange {
			sampleT := timestamp.Time(0).Add(time.Duration(rangeIdx)*rangeLength + time.Duration(sampleIdx)*rangeLength/samplesPerRange)
			v := float64(rangeIdx*samplesPerRange + sampleIdx)
			for i := range lbls {
				var err error
				if newHistogram != nil {
					refs[i], err = app.AppendHistogram(refs[i], lbls[i], timestamp.FromTime(sampleT), nil, newHistogram(v))
				} else {
					refs[i], err = app.Append(refs[i], lbls[i], timestamp.FromTime(sampleT), v)
				}
				require.NoError(t, err)
			}
		}
		require.NoError(t, app.Commit())
	}

	return promStorage
}

func exponentialHistogram(v float64) *histogram.FloatHistogram {
	return &histogram.FloatHistogram{Count: 4 * v, Sum: v, PositiveSpans: []histogram.Span{{Length: 2}, {Offset: 2, Length: 2}}, PositiveBuckets: []float64{v, v, v, v}}
}

func customBucketsHistogram(v float64) *histogram.FloatHistogram {
	bounds := make([]float64, 40)
	for i := range bounds {
		bounds[i] = float64(i + 1)
	}
	return &histogram.FloatHistogram{Schema: histogram.CustomBucketsSchema, Count: 4 * v, Sum: v, CustomValues: bounds, PositiveSpans: []histogram.Span{{Length: 4}}, PositiveBuckets: []float64{v, v, v, v}}
}

// measurePeakLiveHeap returns the largest increase in live heap bytes seen while f queries the storage it is given.
//
// It only collects garbage when the query creates a querier, and for one in every seriesPerProbe series that the query
// reads. The query cannot allocate during these collections, so they do not count its garbage as live.
func measurePeakLiveHeap(promStorage storage.Storage, seriesPerProbe int, f func(storage.Storage)) float64 {
	defer debug.SetGCPercent(debug.SetGCPercent(-1))

	probe := &heapProbe{seriesPerProbe: seriesPerProbe}
	probe.measure()
	probe.peak = 0
	probe.measure()
	before := probe.peak

	f(&heapProbeStorage{promStorage, probe})
	return float64(probe.peak - before)
}

type heapProbe struct {
	seriesPerProbe int
	seriesRead     int
	peak           uint64
}

func (p *heapProbe) measure() {
	runtime.GC()
	sample := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	metrics.Read(sample)
	p.peak = max(p.peak, sample[0].Value.Uint64())
}

type heapProbeStorage struct {
	storage.Storage
	probe *heapProbe
}

func (s *heapProbeStorage) Querier(mint, maxt int64) (storage.Querier, error) {
	s.probe.measure()
	q, err := s.Storage.Querier(mint, maxt)
	return &heapProbeQuerier{q, s.probe}, err
}

type heapProbeQuerier struct {
	storage.Querier
	probe *heapProbe
}

func (q *heapProbeQuerier) Select(ctx context.Context, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	return &heapProbeSeriesSet{q.Querier.Select(ctx, sortSeries, hints, matchers...), q.probe}
}

type heapProbeSeriesSet struct {
	storage.SeriesSet
	probe *heapProbe
}

func (s *heapProbeSeriesSet) At() storage.Series {
	return &heapProbeSeries{s.SeriesSet.At(), s.probe}
}

type heapProbeSeries struct {
	storage.Series
	probe *heapProbe
}

func (s *heapProbeSeries) Iterator(it chunkenc.Iterator) chunkenc.Iterator {
	s.probe.seriesRead++
	if s.probe.seriesRead%s.probe.seriesPerProbe == 0 {
		s.probe.measure()
	}
	return s.Series.Iterator(it)
}

func evictEverySecondRange(t *testing.T, entries map[string]caching.InMemoryCacheEntry) {
	t.Helper()

	startTimes := make(map[string]int64, len(entries))
	keys := make([]string, 0, len(entries))
	for key, entry := range entries {
		var cached cache.CachedSeries
		require.NoError(t, cached.Unmarshal(entry.Value))
		startTimes[key] = cached.Start
		keys = append(keys, key)
	}

	slices.SortFunc(keys, func(a, b string) int { return cmp.Compare(startTimes[a], startTimes[b]) })

	for i := 0; i < len(keys); i += 2 {
		delete(entries, keys[i])
	}
}

func estimatedPeakMemoryConsumptionSum(t *testing.T, reg *prometheus.Registry) float64 {
	t.Helper()

	metricFamilies, err := dskitmetrics.NewMetricFamilyMapFromGatherer(reg)
	require.NoError(t, err)
	h, err := dskitmetrics.FindHistogramWithNameAndLabels(metricFamilies, "cortex_mimir_query_engine_estimated_query_peak_memory_consumption")
	require.NoError(t, err)
	return h.GetSampleSum()
}
