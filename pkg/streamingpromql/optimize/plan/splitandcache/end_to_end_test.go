// SPDX-License-Identifier: AGPL-3.0-only

package splitandcache_test

import (
	"context"
	"testing"
	"time"

	"github.com/grafana/dskit/cache"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache"
)

func TestEndToEnd(t *testing.T) {
	timeZero := timestamp.Time(0)
	millisecondsInHour := time.Hour.Milliseconds()

	data := `
		load 1h
			metric 1+1x48
			nonmonotonic_bucket{le="1"} 2+0x48
			nonmonotonic_bucket{le="+Inf"} 1+0x48
	`
	storage := promqltest.LoadedStorage(t, data)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	testCases := map[string]struct {
		expr  string
		start time.Time
		end   time.Time
		step  time.Duration

		splitDisabled bool

		expectedResult       promql.Result
		expectedCacheEntries int

		// The info annotations expected without and with the results cache. Annotations from the results cache have no
		// details, because a cached extent can cover more than the query.
		expectedInfosNotFromCache []string
		expectedInfosFromCache    []string
	}{
		"simple range query": {
			expr:  "metric",
			start: timeZero,
			end:   timeZero.Add(48 * time.Hour),
			step:  4 * time.Hour,

			expectedResult: promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.FromStrings(model.MetricNameLabel, "metric"),
						Floats: []promql.FPoint{
							{T: 0, F: 1},
							{T: 4 * millisecondsInHour, F: 5},
							{T: 8 * millisecondsInHour, F: 9},
							{T: 12 * millisecondsInHour, F: 13},
							{T: 16 * millisecondsInHour, F: 17},
							{T: 20 * millisecondsInHour, F: 21},
							{T: 24 * millisecondsInHour, F: 25},
							{T: 28 * millisecondsInHour, F: 29},
							{T: 32 * millisecondsInHour, F: 33},
							{T: 36 * millisecondsInHour, F: 37},
							{T: 40 * millisecondsInHour, F: 41},
							{T: 44 * millisecondsInHour, F: 45},
							{T: 48 * millisecondsInHour, F: 49},
						},
					},
				},
			},
			expectedCacheEntries: 3, // 0-20h, 24-44h, 48h (single step)
		},
		"query with step-invariant expression": {
			// This case tests two things:
			// - that "@ end()" is correctly handled across splits
			// - that step invariant expressions are correctly handled (a single materialized node cannot be reused,
			//   so if the step-invariant node was reused, this query would fail or return incorrect results)

			expr:  "metric @ end()",
			start: timeZero,
			end:   timeZero.Add(48 * time.Hour),
			step:  4 * time.Hour,

			expectedResult: promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.FromStrings(model.MetricNameLabel, "metric"),
						Floats: []promql.FPoint{
							{T: 0, F: 49},
							{T: 4 * millisecondsInHour, F: 49},
							{T: 8 * millisecondsInHour, F: 49},
							{T: 12 * millisecondsInHour, F: 49},
							{T: 16 * millisecondsInHour, F: 49},
							{T: 20 * millisecondsInHour, F: 49},
							{T: 24 * millisecondsInHour, F: 49},
							{T: 28 * millisecondsInHour, F: 49},
							{T: 32 * millisecondsInHour, F: 49},
							{T: 36 * millisecondsInHour, F: 49},
							{T: 40 * millisecondsInHour, F: 49},
							{T: 44 * millisecondsInHour, F: 49},
							{T: 48 * millisecondsInHour, F: 49},
						},
					},
				},
			},
			expectedCacheEntries: 3, // 0-20h, 24-44h, 48h (single step)
		},
		"query with step-invariant scalar expression": {
			expr:  "metric / 1024^3",
			start: timeZero,
			end:   timeZero.Add(48 * time.Hour),
			step:  12 * time.Hour,

			expectedResult: promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.EmptyLabels(),
						Floats: []promql.FPoint{
							{T: 0, F: 1.0 / 1073741824},
							{T: 12 * millisecondsInHour, F: 13.0 / 1073741824},
							{T: 24 * millisecondsInHour, F: 25.0 / 1073741824},
							{T: 36 * millisecondsInHour, F: 37.0 / 1073741824},
							{T: 48 * millisecondsInHour, F: 49.0 / 1073741824},
						},
					},
				},
			},
			expectedCacheEntries: 3, // 0-20h, 24-44h, 48h (single step)
		},
		"query with annotation that has details": {
			expr:  "histogram_quantile(0.5, nonmonotonic_bucket)",
			start: timeZero,
			end:   timeZero.Add(48 * time.Hour),
			step:  12 * time.Hour,

			expectedResult:       histogramQuantileResult(0.5, 0, 12, 24, 36, 48),
			expectedCacheEntries: 3, // 0-20h, 24-44h, 48h (single step)
			// Each step is counted once, also across split time ranges.
			expectedInfosNotFromCache: []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile), from buckets +Inf to +Inf, with a max diff of 1, over 5 samples from 1970-01-01T00:00:00Z to 1970-01-03T00:00:00Z (1:25)`},
			expectedInfosFromCache:    []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:25)`},
		},
		"query with step-invariant expression with annotation that has details": {
			// The step-invariant expression is evaluated once, and its result is used by each split time range. Its
			// annotation would be counted once for each split time range, so it has no details.
			expr:  "histogram_quantile(0.5, nonmonotonic_bucket @ end())",
			start: timeZero,
			end:   timeZero.Add(48 * time.Hour),
			step:  12 * time.Hour,

			expectedResult:            histogramQuantileResult(0.5, 0, 12, 24, 36, 48),
			expectedCacheEntries:      3, // 0-20h, 24-44h, 48h (single step)
			expectedInfosNotFromCache: []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:25)`},
			expectedInfosFromCache:    []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:25)`},
		},
		"query with step-invariant expression with annotation that has details, in a single split time range": {
			// The step-invariant expression is evaluated at T=0, so details would have the wrong time range. The query
			// doesn't start at T=0, so that details with T=0 would be visible.
			expr:  "histogram_quantile(0.5, nonmonotonic_bucket @ end())",
			start: timeZero.Add(24 * time.Hour),
			end:   timeZero.Add(36 * time.Hour),
			step:  12 * time.Hour,

			expectedResult:            histogramQuantileResult(0.5, 24, 36),
			expectedCacheEntries:      1,
			expectedInfosNotFromCache: []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:25)`},
			expectedInfosFromCache:    []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:25)`},
		},
		"query with step-invariant expression with annotation that has details, with splitting disabled": {
			// Without splitting, the step-invariant expression is not shared by split time ranges, but it is still
			// evaluated at T=0.
			expr:                      "histogram_quantile(0.5, nonmonotonic_bucket @ end())",
			start:                     timeZero.Add(24 * time.Hour),
			end:                       timeZero.Add(48 * time.Hour),
			step:                      12 * time.Hour,
			splitDisabled:             true,
			expectedCacheEntries:      1,
			expectedResult:            histogramQuantileResult(0.5, 24, 36, 48),
			expectedInfosNotFromCache: []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:25)`},
			expectedInfosFromCache:    []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:25)`},
		},
		"query with the same step-invariant expression twice, in a single split time range": {
			expr:  "histogram_quantile(0.5, nonmonotonic_bucket @ end()) + histogram_quantile(0.5, nonmonotonic_bucket @ end())",
			start: timeZero,
			end:   timeZero.Add(12 * time.Hour),
			step:  12 * time.Hour,

			expectedResult:            histogramQuantileResult(1, 0, 12),
			expectedCacheEntries:      1,
			expectedInfosNotFromCache: []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:25)`},
			expectedInfosFromCache:    []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:25)`},
		},
		"query with step-invariant scalar expression with annotation that has details, in several split time ranges": {
			expr:  "metric * scalar(histogram_quantile(0.5, nonmonotonic_bucket @ end()))",
			start: timeZero,
			end:   timeZero.Add(48 * time.Hour),
			step:  12 * time.Hour,

			expectedResult: promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.EmptyLabels(),
						Floats: []promql.FPoint{
							{T: 0, F: 0.5},
							{T: 12 * millisecondsInHour, F: 6.5},
							{T: 24 * millisecondsInHour, F: 12.5},
							{T: 36 * millisecondsInHour, F: 18.5},
							{T: 48 * millisecondsInHour, F: 24.5},
						},
					},
				},
			},
			expectedCacheEntries:      3, // 0-20h, 24-44h, 48h (single step)
			expectedInfosNotFromCache: []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:41)`},
			expectedInfosFromCache:    []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:41)`},
		},
		"query with step-invariant subquery with annotation that has details, in several split time ranges": {
			// Each split time range uses the same subquery result, so details would be counted once for each split
			// time range.
			expr:  "max_over_time(histogram_quantile(0.5, nonmonotonic_bucket)[24h:12h] @ end())",
			start: timeZero,
			end:   timeZero.Add(48 * time.Hour),
			step:  12 * time.Hour,

			expectedResult:            histogramQuantileResult(0.5, 0, 12, 24, 36, 48),
			expectedCacheEntries:      3, // 0-20h, 24-44h, 48h (single step)
			expectedInfosNotFromCache: []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:39)`},
			expectedInfosFromCache:    []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:39)`},
		},
		"query with the same step-invariant expression twice, in several split time ranges": {
			expr:  "histogram_quantile(0.5, nonmonotonic_bucket @ end()) + histogram_quantile(0.5, nonmonotonic_bucket @ end())",
			start: timeZero,
			end:   timeZero.Add(48 * time.Hour),
			step:  12 * time.Hour,

			expectedResult:            histogramQuantileResult(1, 0, 12, 24, 36, 48),
			expectedCacheEntries:      3, // 0-20h, 24-44h, 48h (single step)
			expectedInfosNotFromCache: []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:25)`},
			expectedInfosFromCache:    []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:25)`},
		},
		"query with the same annotation from a step-invariant expression and from an expression that is not step-invariant, in several split time ranges": {
			// Both annotations have the same message, so they merge, and the merged annotation has no details.
			expr:  "histogram_quantile(0.5, nonmonotonic_bucket) + histogram_quantile(0.5, nonmonotonic_bucket @ end())",
			start: timeZero,
			end:   timeZero.Add(48 * time.Hour),
			step:  12 * time.Hour,

			expectedResult:            histogramQuantileResult(1, 0, 12, 24, 36, 48),
			expectedCacheEntries:      3, // 0-20h, 24-44h, 48h (single step)
			expectedInfosNotFromCache: []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:25)`},
			expectedInfosFromCache:    []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:25)`},
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			opts := streamingpromql.NewTestEngineOpts()
			opts.RangeQuerySplittingAndCaching.SplitEnabled = !testCase.splitDisabled
			opts.RangeQuerySplittingAndCaching.SplitInterval = 24 * time.Hour
			opts.RangeQuerySplittingAndCaching.CacheEnabled = true
			opts.RangeQuerySplittingAndCaching.CacheMetrics = splitandcache.NewResultsCacheMetrics("query_range", opts.CommonOpts.Reg)
			cache := newRequestCountingCache()
			opts.RangeQuerySplittingAndCaching.CacheClient = cache

			planner, err := streamingpromql.NewQueryPlanner(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
			require.NoError(t, err)
			metrics := stats.NewQueryMetrics(opts.CommonOpts.Reg)
			require.NoError(t, err)
			engine, err := streamingpromql.NewEngine(opts, metrics, planner)
			require.NoError(t, err)

			ctx := user.InjectOrgID(context.Background(), "some-user")

			runQuery := func(msg string, expectedInfos []string) {
				q, err := engine.NewRangeQuery(ctx, storage, nil, testCase.expr, testCase.start, testCase.end, testCase.step)
				require.NoError(t, err)
				t.Cleanup(q.Close)

				result := *q.Exec(ctx)
				require.NoError(t, result.Err)
				warnings, infos := result.Warnings.AsStrings(testCase.expr, 0, 0)
				require.Empty(t, warnings, "expected no warnings "+msg)
				if len(expectedInfos) == 0 {
					require.Empty(t, infos, "expected no infos "+msg)
				} else {
					require.Equal(t, expectedInfos, infos, "expected infos "+msg+" to match expected")
				}
				result.Warnings = nil
				require.Equal(t, testCase.expectedResult, result, "expected result "+msg+" to match expected")
			}

			// Run query once with an empty cache, confirm we get the expected result.
			runQuery("not from cache", testCase.expectedInfosNotFromCache)
			require.NotEmpty(t, cache.GetItems(), "expected cache to be populated")
			require.Lenf(t, cache.GetItems(), testCase.expectedCacheEntries, "expected %d cache entries, but got %d", testCase.expectedCacheEntries, len(cache.GetItems()))
			require.Equal(t, 1, cache.getCount, "expected cache to be queried exactly once overall, not once per cache entry")
			cache.ResetCounter()

			// Run it again with a populated cache, confirm we still get the expected result.
			runQuery("from cache", testCase.expectedInfosFromCache)
			require.Equal(t, 1, cache.getCount, "expected cache to be queried exactly once overall, not once per cache entry")
		})
	}
}

// histogramQuantileResult returns a series without labels with the value f at the given hours. After the buckets of
// nonmonotonic_bucket are fixed for monotonicity, all observations are in the le="1" bucket, so
// histogram_quantile(0.5, nonmonotonic_bucket) is 0.5.
func histogramQuantileResult(f float64, hours ...int64) promql.Result {
	points := make([]promql.FPoint, 0, len(hours))
	for _, h := range hours {
		points = append(points, promql.FPoint{T: h * time.Hour.Milliseconds(), F: f})
	}

	return promql.Result{Value: promql.Matrix{{Metric: labels.EmptyLabels(), Floats: points}}}
}

type requestCountingCache struct {
	*cache.MockCache
	getCount int
}

func newRequestCountingCache() *requestCountingCache {
	return &requestCountingCache{MockCache: cache.NewMockCache()}
}

func (r *requestCountingCache) GetMulti(ctx context.Context, keys []string, opts ...cache.Option) map[string][]byte {
	r.getCount++
	return r.MockCache.GetMulti(ctx, keys, opts...)
}

func (r *requestCountingCache) GetMultiWithError(ctx context.Context, keys []string, opts ...cache.Option) (map[string][]byte, error) {
	r.getCount++
	return r.MockCache.GetMultiWithError(ctx, keys, opts...)
}

func (r *requestCountingCache) ResetCounter() {
	r.getCount = 0
}
