// SPDX-License-Identifier: AGPL-3.0-only

package sharding

import (
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/frontend/querymiddleware"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/storage/sharding"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/caching"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/selectors"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/promqlext"
	"github.com/grafana/mimir/pkg/util/spanlogger"
)

func TestSelectorStringWithoutShardingMatcher(t *testing.T) {
	t.Run("sorts matchers and formats like labels.Matcher", func(t *testing.T) {
		matchers := []stats.LabelMatcher{
			{Type: labels.MatchRegexp, Name: "env", Value: "prod"},
			{Type: labels.MatchEqual, Name: "__name__", Value: "foo"},
		}
		formatted, shard := selectorStringWithoutShardingMatcher(matchers)
		require.Equal(t, `__name__="foo",env=~"prod"`, formatted)
		require.Equal(t, "", shard)
	})

	t.Run("excludes the query-shard matcher so all shards map to the same string", func(t *testing.T) {
		withShard := []stats.LabelMatcher{
			{Type: labels.MatchEqual, Name: "__name__", Value: "foo"},
			{Type: labels.MatchEqual, Name: sharding.ShardLabel, Value: "1_of_4"},
		}
		formattedWithShard, shard := selectorStringWithoutShardingMatcher(withShard)
		require.Equal(t, `__name__="foo"`, formattedWithShard)
		require.Equal(t, "1_of_4", shard)

		withoutShard := []stats.LabelMatcher{
			{Type: labels.MatchEqual, Name: "__name__", Value: "foo"},
		}
		formattedWithoutShard, _ := selectorStringWithoutShardingMatcher(withoutShard)
		require.Equal(t, formattedWithShard, formattedWithoutShard)
	})
}

func TestCollectSelectorTimeRanges(t *testing.T) {
	// Use a query time range that starts and ends on clean millisecond boundaries so the expected
	// queried time ranges below can be given as explicit values: start at 2h and end at 3h after the
	// Unix epoch, with a 1m step and a 5m lookback delta.
	startT := (2 * time.Hour).Milliseconds()
	endT := (3 * time.Hour).Milliseconds()

	timeRange := types.NewRangeQueryTimeRange(timestamp.Time(startT), timestamp.Time(endT), time.Minute)
	lookbackDelta := 5 * time.Minute

	t.Run("instant vector selector applies the lookback delta", func(t *testing.T) {
		expr, err := promqlext.NewPromQLParser().ParseExpr("foo")
		require.NoError(t, err)

		ranges := collectSelectorTimeRanges(expr, timeRange, lookbackDelta)
		require.Len(t, ranges, 1)

		// start - 5m lookback + 1ms .. end.
		require.Equal(t, startT-lookbackDelta.Milliseconds()+1, ranges[0].minT)
		require.Equal(t, endT, ranges[0].maxT)
		require.Equal(t, `__name__="foo"`, selectorString(ranges[0].matchers))
	})

	t.Run("matrix selector uses its range", func(t *testing.T) {
		expr, err := promqlext.NewPromQLParser().ParseExpr("rate(bar[10m])")
		require.NoError(t, err)

		ranges := collectSelectorTimeRanges(expr, timeRange, lookbackDelta)
		require.Len(t, ranges, 1)

		// Range vector selectors don't apply the lookback delta: start - 10m range + 1ms .. end.
		require.Equal(t, startT-(10*time.Minute).Milliseconds()+1, ranges[0].minT)
		require.Equal(t, endT, ranges[0].maxT)
		require.Equal(t, `__name__="bar"`, selectorString(ranges[0].matchers))
	})

	t.Run("multiple selectors", func(t *testing.T) {
		expr, err := promqlext.NewPromQLParser().ParseExpr("foo + rate(bar[10m])")
		require.NoError(t, err)

		ranges := collectSelectorTimeRanges(expr, timeRange, lookbackDelta)
		require.Len(t, ranges, 2)

		// foo is an instant vector selector: start - 5m lookback + 1ms .. end.
		require.Equal(t, `__name__="foo"`, selectorString(ranges[0].matchers))
		require.Equal(t, startT-lookbackDelta.Milliseconds()+1, ranges[0].minT)
		require.Equal(t, endT, ranges[0].maxT)

		// bar is a range vector selector and doesn't apply the lookback delta: start - 10m range + 1ms .. end.
		require.Equal(t, `__name__="bar"`, selectorString(ranges[1].matchers))
		require.Equal(t, startT-(10*time.Minute).Milliseconds()+1, ranges[1].minT)
		require.Equal(t, endT, ranges[1].maxT)
	})

	t.Run("smoothed range vector selector", func(t *testing.T) {
		// Build the AST directly so we don't need to enable experimental range modifiers in the parser.
		vs := &parser.VectorSelector{
			Name:          "foo",
			LabelMatchers: []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "foo")},
			Smoothed:      true,
		}
		expr := &parser.MatrixSelector{VectorSelector: vs, Range: 10 * time.Minute}

		ranges := collectSelectorTimeRanges(expr, timeRange, lookbackDelta)
		require.Len(t, ranges, 1)

		// The selector operator sets LookbackDelta for smoothed selectors, so the queried range accounts
		// for the lookback delta: start - 5m lookback - 10m range + 1ms .. end + 5m lookback.
		require.Equal(t, startT-lookbackDelta.Milliseconds()-(10*time.Minute).Milliseconds()+1, ranges[0].minT)
		require.Equal(t, endT+lookbackDelta.Milliseconds(), ranges[0].maxT)
	})

	t.Run("selector inside a subquery uses the subquery's time range", func(t *testing.T) {
		expr, err := promqlext.NewPromQLParser().ParseExpr("max_over_time(rate(foo[7m])[1h:1m])")
		require.NoError(t, err)

		ranges := collectSelectorTimeRanges(expr, timeRange, lookbackDelta)
		require.Len(t, ranges, 1)

		// The inner selector is evaluated over the subquery's expanded, step-aligned range
		// ([3_660_000, 10_800_000]), then the 5m range vector selector widens the start further. This is
		// materially different from the ~6_900_001 start a naive computation against the outer range
		// would produce.
		// Note that the left boundary is open in a subquery.
		require.Equal(t, startT-(time.Hour-time.Minute+7*time.Minute).Milliseconds()+1, ranges[0].minT)
		require.Equal(t, endT, ranges[0].maxT)
	})
}

// TestSubqueryRangeShorterThanStepCanInvertQueriedTimeRange is a regression test for a production
// incident where a tenant had sibling rules evaluating the same metric with a `[10m:X]` subquery for
// several values of X (5m, 30m, 1h, 2h, 6h, 1d, 3d) - a multi-window burn-rate pattern. Every one of
// them evaluated successfully except the longest, [10m:3d], which failed every tick with:
//
//	last bucket must not be before first bucket, but got minT=... and maxT=...
//
// Root cause: SubqueryChildrenTimeRange (pkg/streamingpromql/planning/core/subquery.go) aligns the
// subquery's child time range to the step's epoch-aligned grid. When the step is much larger than the
// range, there may be no grid point inside [end-range, end], so the aligned start ends up *after* the
// parent query's end. types.NewRangeQueryTimeRange documents that a start-after-end range is legitimate
// (it means the subquery selects no points), and selectorCardinalityCacheKeys now handles that case the
// same way: it returns no cache keys (and no error) for an inverted range, so the query proceeds without
// a cardinality estimate for that selector instead of failing outright.
func TestSubqueryRangeShorterThanStepCanInvertQueriedTimeRange(t *testing.T) {
	// Chosen as an exact multiple of 1 day so it also lands exactly on a step boundary for every step
	// below except 3d, isolating the step length as the only variable that determines whether the
	// range inverts - matching what was observed in the incident, where only the 3d-step sibling rule
	// failed.
	instant := types.NewInstantQueryTimeRange(timestamp.Time(20 * 24 * time.Hour.Milliseconds()))
	lookbackDelta := 5 * time.Minute

	testCases := map[string]struct {
		step           string
		expectInverted bool
	}{
		"[10m:5m]":  {step: "5m", expectInverted: false},
		"[10m:30m]": {step: "30m", expectInverted: false},
		"[10m:1h]":  {step: "1h", expectInverted: false},
		"[10m:2h]":  {step: "2h", expectInverted: false},
		"[10m:6h]":  {step: "6h", expectInverted: false},
		"[10m:1d]":  {step: "1d", expectInverted: false},
		"[10m:3d]":  {step: "3d", expectInverted: true}, // The one that caused the incident.
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			queryExpr := fmt.Sprintf("sum_over_time(foo[10m:%s])", testCase.step)
			expr, err := promqlext.NewPromQLParser().ParseExpr(queryExpr)
			require.NoError(t, err)

			ranges := collectSelectorTimeRanges(expr, instant, lookbackDelta)
			require.Len(t, ranges, 1)
			minT, maxT := ranges[0].minT, ranges[0].maxT

			_, cfg := setupCardinalityEstimationTest()
			keys, err := selectorCardinalityCacheKeys(context.Background(), cfg, queryExpr, "foo", minT, maxT, true, newNoOpSpanLogger(t))
			require.NoError(t, err, "an inverted/empty queried time range must not cause an error - it should just mean no cardinality estimate is available")

			if testCase.expectInverted {
				require.Greater(t, minT, maxT, "expected this subquery's step to be large enough relative to its 10m range to produce an inverted time range")
				require.Empty(t, keys, "an inverted time range should yield no cache keys")
			} else {
				require.LessOrEqual(t, minT, maxT, "expected this subquery's step to be small enough relative to its 10m range to produce a valid time range")
				require.NotEmpty(t, keys, "a valid time range should yield at least one cache key")
			}
		})
	}
}

func TestCacheCardinalityEstimator(t *testing.T) {
	start := time.Date(2024, 12, 11, 3, 0, 0, 0, time.UTC)
	end := start.Add(10 * time.Minute)
	timeRange := types.NewRangeQueryTimeRange(start, end, time.Minute)
	lookbackDelta := 5 * time.Minute

	ctx := user.InjectOrgID(context.Background(), "user-1")
	fooMatchers := []stats.LabelMatcher{{Name: "__name__", Value: "foo", Type: labels.MatchEqual}}
	barMatchers := []stats.LabelMatcher{{Name: "__name__", Value: "bar", Type: labels.MatchEqual}}

	t.Run("returns nil when nothing is cached", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		originalExpression := "foo"
		expr, err := promqlext.NewPromQLParser().ParseExpr(originalExpression)
		require.NoError(t, err)

		reg := prometheus.NewPedanticRegistry()
		cfg.Metrics = streamingpromql.NewCardinalityEstimationMetrics(reg)
		estimator := NewCacheCardinalityEstimator(cfg, log.NewNopLogger())
		qs, ctx := stats.ContextWithEmptyStats(ctx)
		result, err := estimator.EstimateSeriesCount(ctx, originalExpression, expr, timeRange, lookbackDelta)
		require.NoError(t, err)
		require.Nil(t, result)
		require.Equal(t, 1, c.GetCount)
		require.Equal(t, 1, c.KeysCount)

		require.Empty(t, qs.LoadEstimatedSelectorCardinalities())
		require.Zero(t, qs.LoadEstimatedSeriesCount())
		requireCardinalityEstimationLookupOutcome(t, reg, "total_miss")
	})

	t.Run("returns the cardinality of a single selector", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		originalExpression := "foo"
		expr, err := promqlext.NewPromQLParser().ParseExpr(originalExpression)
		require.NoError(t, err)

		minT, maxT := selectors.ComputeQueriedTimeRange(timeRange, nil, 0, 0, lookbackDelta, false, false)
		expectedEstimatesInStats := writeSelectorCardinalityToAllBuckets(t, ctx, cfg, originalExpression, fooMatchers, minT, maxT, 1234)

		reg := prometheus.NewPedanticRegistry()
		cfg.Metrics = streamingpromql.NewCardinalityEstimationMetrics(reg)
		estimator := NewCacheCardinalityEstimator(cfg, log.NewNopLogger())
		qs, ctx := stats.ContextWithEmptyStats(ctx)
		result, err := estimator.EstimateSeriesCount(ctx, originalExpression, expr, timeRange, lookbackDelta)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, uint64(1234), result.EstimatedSeriesCount)
		require.Equal(t, 1, c.GetCount)
		require.Equal(t, 1, c.KeysCount)

		require.Equal(t, expectedEstimatesInStats, qs.LoadEstimatedSelectorCardinalities(), "should store estimated cardinality in stats")
		require.Equal(t, result.EstimatedSeriesCount, qs.LoadEstimatedSeriesCount())
		requireCardinalityEstimationLookupOutcome(t, reg, "hit")
	})

	t.Run("returns the total cardinality across selectors", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		originalExpression := "foo + bar"
		expr, err := promqlext.NewPromQLParser().ParseExpr(originalExpression)
		require.NoError(t, err)

		minT, maxT := selectors.ComputeQueriedTimeRange(timeRange, nil, 0, 0, lookbackDelta, false, false)

		expectedEstimatesInStats := []stats.SelectorCardinality{}
		expectedEstimatesInStats = append(expectedEstimatesInStats, writeSelectorCardinalityToAllBuckets(t, ctx, cfg, originalExpression, fooMatchers, minT, maxT, 100)...)
		expectedEstimatesInStats = append(expectedEstimatesInStats, writeSelectorCardinalityToAllBuckets(t, ctx, cfg, originalExpression, barMatchers, minT, maxT, 500)...)

		reg := prometheus.NewPedanticRegistry()
		cfg.Metrics = streamingpromql.NewCardinalityEstimationMetrics(reg)
		estimator := NewCacheCardinalityEstimator(cfg, log.NewNopLogger())
		qs, ctx := stats.ContextWithEmptyStats(ctx)
		result, err := estimator.EstimateSeriesCount(ctx, originalExpression, expr, timeRange, lookbackDelta)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, uint64(600), result.EstimatedSeriesCount)
		require.Equal(t, 1, c.GetCount)
		require.Equal(t, 2, c.KeysCount)

		require.Equal(t, expectedEstimatesInStats, qs.LoadEstimatedSelectorCardinalities(), "should store estimated cardinality in stats")
		require.Equal(t, result.EstimatedSeriesCount, qs.LoadEstimatedSeriesCount())
		requireCardinalityEstimationLookupOutcome(t, reg, "hit")
	})

	t.Run("does not count repeated selectors multiple times", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		originalExpression := "foo + foo"
		expr, err := promqlext.NewPromQLParser().ParseExpr(originalExpression)
		require.NoError(t, err)

		minT, maxT := selectors.ComputeQueriedTimeRange(timeRange, nil, 0, 0, lookbackDelta, false, false)
		expectedEstimatesInStats := writeSelectorCardinalityToAllBuckets(t, ctx, cfg, originalExpression, fooMatchers, minT, maxT, 100)

		reg := prometheus.NewPedanticRegistry()
		cfg.Metrics = streamingpromql.NewCardinalityEstimationMetrics(reg)
		estimator := NewCacheCardinalityEstimator(cfg, log.NewNopLogger())
		qs, ctx := stats.ContextWithEmptyStats(ctx)
		result, err := estimator.EstimateSeriesCount(ctx, originalExpression, expr, timeRange, lookbackDelta)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, uint64(100), result.EstimatedSeriesCount)
		require.Equal(t, 1, c.GetCount)
		require.Equal(t, 1, c.KeysCount)

		require.Equal(t, expectedEstimatesInStats, qs.LoadEstimatedSelectorCardinalities(), "should store estimated cardinality in stats")
		require.Equal(t, result.EstimatedSeriesCount, qs.LoadEstimatedSeriesCount())
		requireCardinalityEstimationLookupOutcome(t, reg, "hit")
	})

	t.Run("returns no estimate when some selectors are not cached", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		originalExpression := "foo + bar"
		expr, err := promqlext.NewPromQLParser().ParseExpr(originalExpression)
		require.NoError(t, err)

		// Only foo has an entry in the cache; bar has none.
		minT, maxT := selectors.ComputeQueriedTimeRange(timeRange, nil, 0, 0, lookbackDelta, false, false)
		expectedEstimatesInStats := writeSelectorCardinalityToAllBuckets(t, ctx, cfg, originalExpression, fooMatchers, minT, maxT, 100)

		reg := prometheus.NewPedanticRegistry()
		cfg.Metrics = streamingpromql.NewCardinalityEstimationMetrics(reg)
		estimator := NewCacheCardinalityEstimator(cfg, log.NewNopLogger())
		qs, ctx := stats.ContextWithEmptyStats(ctx)
		result, err := estimator.EstimateSeriesCount(ctx, originalExpression, expr, timeRange, lookbackDelta)
		require.NoError(t, err)
		require.Nil(t, result)
		require.Equal(t, 1, c.GetCount)
		require.Equal(t, 2, c.KeysCount)

		require.Equal(t, expectedEstimatesInStats, qs.LoadEstimatedSelectorCardinalities(), "should store estimated cardinality in stats")
		require.Zero(t, qs.LoadEstimatedSeriesCount())
		requireCardinalityEstimationLookupOutcome(t, reg, "partial_miss")
	})

	t.Run("returns the maximum cardinality across the buckets of a single selector", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		// A range that spans several buckets.
		wideTimeRange := types.NewRangeQueryTimeRange(start, start.Add(24*time.Hour), time.Minute)
		originalExpression := "foo"
		expr, err := promqlext.NewPromQLParser().ParseExpr(originalExpression)
		require.NoError(t, err)

		canonical := `__name__="foo"`
		minT, maxT := selectors.ComputeQueriedTimeRange(wideTimeRange, nil, 0, 0, lookbackDelta, false, false)
		keys, err := selectorCardinalityCacheKeys(ctx, cfg, originalExpression, canonical, minT, maxT, false, newNoOpSpanLogger(t))
		require.NoError(t, err)
		require.Greater(t, len(keys), 1, "expected the wide range to span multiple buckets")

		// Write a different cardinality to each bucket; the estimate should be the maximum.
		expectedEstimatesInStats := []stats.SelectorCardinality{}
		for i, k := range keys {
			cardinality := uint64((i + 1) * 10)
			if i == 1 {
				cardinality = 9999
			}
			expectedEstimatesInStats = append(expectedEstimatesInStats, writeSelectorCardinalityEntry(t, ctx, cfg, k, cardinality, fooMatchers))
		}

		reg := prometheus.NewPedanticRegistry()
		cfg.Metrics = streamingpromql.NewCardinalityEstimationMetrics(reg)
		estimator := NewCacheCardinalityEstimator(cfg, log.NewNopLogger())
		qs, ctx := stats.ContextWithEmptyStats(ctx)
		result, err := estimator.EstimateSeriesCount(ctx, originalExpression, expr, wideTimeRange, lookbackDelta)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, uint64(9999), result.EstimatedSeriesCount)
		require.Equal(t, 1, c.GetCount)
		require.Equal(t, len(keys), c.KeysCount)

		require.Equal(t, expectedEstimatesInStats, qs.LoadEstimatedSelectorCardinalities(), "should store estimated cardinality in stats")
		require.Equal(t, result.EstimatedSeriesCount, qs.LoadEstimatedSeriesCount())
		requireCardinalityEstimationLookupOutcome(t, reg, "hit")
	})

	t.Run("ignores entries whose stored selector does not match (hash collision)", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		originalExpression := "foo"
		expr, err := promqlext.NewPromQLParser().ParseExpr(originalExpression)
		require.NoError(t, err)

		canonical := `__name__="foo"`
		minT, maxT := selectors.ComputeQueriedTimeRange(timeRange, nil, 0, 0, lookbackDelta, false, false)
		keys, err := selectorCardinalityCacheKeys(ctx, cfg, originalExpression, canonical, minT, maxT, false, newNoOpSpanLogger(t))
		require.NoError(t, err)
		for _, k := range keys {
			// Store an entry with a different selector at the same key.
			k.plain = append(k.plain, []byte("-different")...)
			writeSelectorCardinalityEntry(t, ctx, cfg, k, 4321, fooMatchers)
		}

		reg := prometheus.NewPedanticRegistry()
		cfg.Metrics = streamingpromql.NewCardinalityEstimationMetrics(reg)
		estimator := NewCacheCardinalityEstimator(cfg, log.NewNopLogger())
		qs, ctx := stats.ContextWithEmptyStats(ctx)
		result, err := estimator.EstimateSeriesCount(ctx, originalExpression, expr, timeRange, lookbackDelta)
		require.NoError(t, err)
		require.Nil(t, result)
		require.Equal(t, 1, c.GetCount)
		require.Equal(t, 1, c.KeysCount)

		require.Empty(t, qs.LoadEstimatedSelectorCardinalities())
		require.Zero(t, qs.LoadEstimatedSeriesCount())
		requireCardinalityEstimationLookupOutcome(t, reg, "total_miss")
	})

	t.Run("queries no more than the maximum allowed number of buckets, even if the selector queries a longer time range", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		cfg.MaxBucketsReadPerSelector = 4
		cfg.BucketSize = time.Second

		originalExpression := "foo"
		expr, err := promqlext.NewPromQLParser().ParseExpr(originalExpression)
		require.NoError(t, err)

		reg := prometheus.NewPedanticRegistry()
		cfg.Metrics = streamingpromql.NewCardinalityEstimationMetrics(reg)
		estimator := NewCacheCardinalityEstimator(cfg, log.NewNopLogger())
		qs, ctx := stats.ContextWithEmptyStats(ctx)
		result, err := estimator.EstimateSeriesCount(ctx, originalExpression, expr, timeRange, lookbackDelta)
		require.NoError(t, err)
		require.Nil(t, result)
		require.Equal(t, 1, c.GetCount)
		require.EqualValues(t, cfg.MaxBucketsReadPerSelector, c.KeysCount)

		require.Empty(t, qs.LoadEstimatedSelectorCardinalities())
		require.Zero(t, qs.LoadEstimatedSeriesCount())
		requireCardinalityEstimationLookupOutcome(t, reg, "total_miss")
	})
}

func requireCardinalityEstimationLookupOutcome(t *testing.T, reg *prometheus.Registry, expectedOutcome string) {
	t.Helper()

	const metricName = "cortex_mimir_query_engine_cardinality_estimation_lookups_total"
	expected := fmt.Sprintf("# HELP %[1]s Total number of query requests where an attempt was made to estimate cardinality from the cardinality cache, by outcome.\n# TYPE %[1]s counter\n", metricName)
	for _, outcome := range []string{"hit", "partial_miss", "total_miss"} {
		value := 0
		if outcome == expectedOutcome {
			value = 1
		}
		expected += fmt.Sprintf("%s{outcome=%q} %d\n", metricName, outcome, value)
	}

	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), metricName))
}

func TestSelectorCardinalityCacheKeys(t *testing.T) {
	const bucketSize = 5 * time.Minute
	const maxBuckets = 10

	testCases := map[string]struct {
		minT int64
		maxT int64

		expectedBucketIndices []int64
	}{
		"start and end are the same": {
			minT:                  1,
			maxT:                  1,
			expectedBucketIndices: []int64{0},
		},
		"number of buckets queried is much less than limit": {
			minT:                  0,
			maxT:                  bucketSize.Milliseconds() + 1,
			expectedBucketIndices: []int64{0, 1},
		},
		"number of buckets queried is exactly the limit": {
			minT:                  0,
			maxT:                  bucketSize.Milliseconds() * (maxBuckets - 1),
			expectedBucketIndices: []int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9},
		},
		"number of buckets queried is just beyond the limit, only one needs to be dropped": {
			minT:                  0,
			maxT:                  bucketSize.Milliseconds() * maxBuckets,
			expectedBucketIndices: []int64{0, 1, 2, 3, 4 /* 5 dropped */, 6, 7, 8, 9, 10},
		},
		"number of buckets queried is well beyond the limit, every second bucket needs to be dropped": {
			minT:                  0,
			maxT:                  (bucketSize.Milliseconds() * 19) - 1,
			expectedBucketIndices: []int64{0, 2, 4, 6, 8, 10, 12, 14, 16, 18},
		},
		"number of buckets queried is more than double the limit, three in every four buckets needs to be dropped": {
			minT:                  0,
			maxT:                  (bucketSize.Milliseconds() * 39) - 1,
			expectedBucketIndices: []int64{0, 4, 8, 12, 16, 20, 24, 28, 32, 36},
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			require.LessOrEqual(t, len(testCase.expectedBucketIndices), maxBuckets, "invalid test case: more expected buckets than limit")

			_, cfg := setupCardinalityEstimationTest()
			cfg.BucketSize = bucketSize
			cfg.MaxBucketsReadPerSelector = maxBuckets
			ctx := context.Background()

			expr := "foo + bar"
			selector := "foo"
			actualKeys, err := selectorCardinalityCacheKeys(ctx, cfg, expr, selector, testCase.minT, testCase.maxT, true, newNoOpSpanLogger(t))
			require.NoError(t, err)

			// Clear the time ranges: they're not important for this test, and this makes it easier to construct the expected values below.
			for idx := range actualKeys {
				actualKeys[idx].bucketMinT = 0
				actualKeys[idx].bucketMaxT = 0
			}

			expectedKeys := make([]cacheKey, 0, len(testCase.expectedBucketIndices))
			for _, k := range testCase.expectedBucketIndices {
				key, err := selectorCardinalityCacheKey(ctx, cfg, expr, selector, k, 0, 0)
				require.NoError(t, err)
				expectedKeys = append(expectedKeys, key)
			}

			require.Equal(t, expectedKeys, actualKeys)
		})
	}
}

func TestSelectorCardinalityCacheKey_DifferentOriginalExpressions(t *testing.T) {
	ctx := context.Background()
	cfg := createCardinalityEstimationTestOptions(false)
	keyForFoo, err := selectorCardinalityCacheKey(ctx, cfg, "foo", "foo", 0, 1000, 2000)
	require.NoError(t, err)

	keyForFooBar, err := selectorCardinalityCacheKey(ctx, cfg, "foo+bar", "foo", 0, 1000, 2000)
	require.NoError(t, err)

	require.NotEqual(t, keyForFoo, keyForFooBar, "identical selectors with different expressions should result in different keys")
}

func TestSelectorCardinalityCacheKey_CryptographicHashingEnabled(t *testing.T) {
	ctx := context.Background()
	cfg := createCardinalityEstimationTestOptions(true)

	key, err := selectorCardinalityCacheKey(ctx, cfg, "foo", "foo", 0, 1000, 2000)
	require.NoError(t, err)
	require.Nil(t, key.plain, "plaintext key should not be populated when cryptographic hashing is enabled")
	require.NotEqual(t, "", key.hashed, "hashed key should be populated when cryptographic hashing is enabled")
}

func TestRequestHintsCardinalityEstimator(t *testing.T) {
	estimator := NewRequestHintsCardinalityEstimator()
	expr, err := promqlext.NewPromQLParser().ParseExpr("foo")
	require.NoError(t, err)
	timeRange := types.NewInstantQueryTimeRange(time.Now())

	t.Run("no hints", func(t *testing.T) {
		result, err := estimator.EstimateSeriesCount(context.Background(), "", expr, timeRange, 0)
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("hints with estimate", func(t *testing.T) {
		ctx := querymiddleware.ContextWithRequestHints(context.Background(), &querymiddleware.Hints{CardinalityEstimate: &querymiddleware.EstimatedSeriesCount{EstimatedSeriesCount: 100}})
		result, err := estimator.EstimateSeriesCount(ctx, "", expr, timeRange, 0)
		require.NoError(t, err)
		require.Equal(t, uint64(100), result.EstimatedSeriesCount)
	})
}

func TestCardinalityStoringPostProcessor(t *testing.T) {
	const userID = "user-1"
	start := time.Date(2024, 12, 11, 3, 0, 0, 0, time.UTC)
	end := start.Add(10 * time.Minute)
	timeRange := types.NewRangeQueryTimeRange(start, end, time.Minute)
	lookbackDelta := 5 * time.Minute
	minT, maxT := selectors.ComputeQueriedTimeRange(timeRange, nil, 0, 0, lookbackDelta, false, false)

	fooMatchers := func(extra ...stats.LabelMatcher) []stats.LabelMatcher {
		m := []stats.LabelMatcher{{Type: labels.MatchEqual, Name: "__name__", Value: "foo"}}
		return append(m, extra...)
	}
	shardMatcher := func(value string) stats.LabelMatcher {
		return stats.LabelMatcher{Type: labels.MatchEqual, Name: sharding.ShardLabel, Value: value}
	}

	originalExpression := "foo"

	// estimateFoo runs the cache-backed estimator for the query "foo" against the given cache.
	estimateFoo := func(t *testing.T, cfg streamingpromql.CardinalityEstimationConfig) *querymiddleware.EstimatedSeriesCount {
		t.Helper()
		expr, err := promqlext.NewPromQLParser().ParseExpr(originalExpression)
		require.NoError(t, err)
		ctx := user.InjectOrgID(context.Background(), userID)
		result, err := NewCacheCardinalityEstimator(cfg, log.NewNopLogger()).EstimateSeriesCount(ctx, originalExpression, expr, timeRange, lookbackDelta)
		require.NoError(t, err)
		return result
	}

	newCtxWithStats := func() (context.Context, *stats.SafeStats) {
		ctx := user.InjectOrgID(context.Background(), userID)
		qs, ctx := stats.ContextWithEmptyStats(ctx)
		qs.SetCardinalityEstimationAttempted()
		return ctx, qs
	}

	t.Run("writes nothing when the query did not look up an estimate", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		_, ctx := stats.ContextWithEmptyStats(user.InjectOrgID(context.Background(), userID))
		qs := stats.FromContext(ctx)
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: minT, MaxT: maxT, SeriesCount: 1234})

		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, originalExpression))
		require.Zero(t, c.SetCount)

		require.Nil(t, estimateFoo(t, cfg))
	})

	t.Run("writes after the estimator looked up an estimate in the same query", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		_, ctx := stats.ContextWithEmptyStats(user.InjectOrgID(context.Background(), userID))
		expr, err := promqlext.NewPromQLParser().ParseExpr(originalExpression)
		require.NoError(t, err)

		result, err := NewCacheCardinalityEstimator(cfg, log.NewNopLogger()).EstimateSeriesCount(ctx, originalExpression, expr, timeRange, lookbackDelta)
		require.NoError(t, err)
		require.Nil(t, result)
		require.True(t, stats.FromContext(ctx).LoadCardinalityEstimationAttempted())

		stats.FromContext(ctx).AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: minT, MaxT: maxT, SeriesCount: 1234})
		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, originalExpression))
		require.Equal(t, 1, c.SetCount)

		result = estimateFoo(t, cfg)
		require.NotNil(t, result)
		require.Equal(t, uint64(1234), result.EstimatedSeriesCount)
	})

	t.Run("writes nothing when there are no reported cardinalities", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		ctx, _ := newCtxWithStats()

		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, originalExpression))
		require.Zero(t, c.SetCount)

		require.Nil(t, estimateFoo(t, cfg))
	})

	t.Run("stores a single selector's cardinality", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		ctx, qs := newCtxWithStats()
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: minT, MaxT: maxT, SeriesCount: 1234})

		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, originalExpression))
		require.Equal(t, 1, c.SetCount)

		result := estimateFoo(t, cfg)
		require.NotNil(t, result)
		require.Equal(t, uint64(1234), result.EstimatedSeriesCount)
	})

	t.Run("stores a single selector's cardinality with cryptographic hashing enabled", func(t *testing.T) {
		cfg := createCardinalityEstimationTestOptions(true)
		c := caching.NewInMemoryCache()
		cfg.Backend = c

		ctx, qs := newCtxWithStats()
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: minT, MaxT: maxT, SeriesCount: 1234})

		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, originalExpression))
		require.Equal(t, 1, c.SetCount)

		result := estimateFoo(t, cfg)
		require.NotNil(t, result)
		require.Equal(t, uint64(1234), result.EstimatedSeriesCount)
	})

	t.Run("stores a single selector's cardinality, even if it is 0", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		ctx, qs := newCtxWithStats()
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: minT, MaxT: maxT, SeriesCount: 0})

		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, originalExpression))
		require.Equal(t, 1, c.SetCount)

		result := estimateFoo(t, cfg)
		require.NotNil(t, result)
		require.Equal(t, uint64(0), result.EstimatedSeriesCount)
	})

	t.Run("sums the cardinality across shards of the same selector", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		ctx, qs := newCtxWithStats()
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(shardMatcher("1_of_2")), MinT: minT, MaxT: maxT, SeriesCount: 30})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(shardMatcher("2_of_2")), MinT: minT, MaxT: maxT, SeriesCount: 40})

		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, originalExpression))
		require.Equal(t, 1, c.SetCount)

		result := estimateFoo(t, cfg)
		require.NotNil(t, result)
		require.Equal(t, uint64(70), result.EstimatedSeriesCount)
	})

	t.Run("does not double-count the same selector reported more than once without sharding", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		ctx, qs := newCtxWithStats()
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: minT, MaxT: maxT, SeriesCount: 50})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: minT, MaxT: maxT, SeriesCount: 50})

		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, originalExpression))
		require.Equal(t, 1, c.SetCount)

		result := estimateFoo(t, cfg)
		require.NotNil(t, result)
		require.Equal(t, uint64(50), result.EstimatedSeriesCount)
	})

	t.Run("does not overwrite a cached estimate with a lower observed cardinality", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		cfg.BucketSize = time.Millisecond // Use millisecond buckets to make the tests below clearer (otherwise we need to account for the bucket smearing offsets).
		cfg.MaxBucketsReadPerSelector = math.MaxInt64

		ctx, qs := newCtxWithStats()
		qs.AddEstimatedSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 5, MaxT: 5, SeriesCount: 1001})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 5, MaxT: 5, SeriesCount: 1000})
		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, originalExpression))
		require.Equal(t, 0, c.SetCount)
	})

	t.Run("does not overwrite a cached estimate when both the cached and observed cardinality is 0", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		cfg.BucketSize = time.Millisecond // Use millisecond buckets to make the tests below clearer (otherwise we need to account for the bucket smearing offsets).
		cfg.MaxBucketsReadPerSelector = math.MaxInt64

		ctx, qs := newCtxWithStats()
		qs.AddEstimatedSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 5, MaxT: 5, SeriesCount: 0})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 5, MaxT: 5, SeriesCount: 0})
		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, originalExpression))
		require.Equal(t, 0, c.SetCount)
	})

	t.Run("overwrites the cached estimate when the observed cardinality is above the update threshold", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		cfg.BucketSize = time.Millisecond // Use millisecond buckets to make the tests below clearer (otherwise we need to account for the bucket smearing offsets).
		cfg.MaxBucketsReadPerSelector = math.MaxInt64

		ctx, qs := newCtxWithStats()
		qs.AddEstimatedSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 5, MaxT: 5, SeriesCount: 1000})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 5, MaxT: 5, SeriesCount: 1100})
		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, originalExpression))

		writtenKeys := slices.Collect(maps.Keys(c.Entries))
		expectedKey, err := selectorCardinalityCacheKey(ctx, cfg, originalExpression, `__name__="foo"`, 5, 5, 5)
		require.NoError(t, err)
		require.Equal(t, []string{expectedKey.hashed}, writtenKeys)
		require.Equal(t, 1, c.SetCount)
	})

	t.Run("does not overwrite a cached estimate when the observed cardinality is not higher than the update threshold", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		cfg.BucketSize = time.Millisecond // Use millisecond buckets to make the tests below clearer (otherwise we need to account for the bucket smearing offsets).
		cfg.MaxBucketsReadPerSelector = math.MaxInt64

		ctx, qs := newCtxWithStats()
		qs.AddEstimatedSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 5, MaxT: 5, SeriesCount: 1000})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 5, MaxT: 5, SeriesCount: 1099})
		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, originalExpression))
		require.Equal(t, 0, c.SetCount)
	})

	t.Run("writes cache entries for all unseen and updated estimates", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		cfg.BucketSize = time.Millisecond // Use millisecond buckets to make the tests below clearer (otherwise we need to account for the bucket smearing offsets).
		cfg.MaxBucketsReadPerSelector = math.MaxInt64

		ctx, qs := newCtxWithStats()

		// Seen cardinality is greater: we expect the cache entry to be updated.
		qs.AddEstimatedSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 5, MaxT: 5, SeriesCount: 1000})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 5, MaxT: 5, SeriesCount: 1100})

		// Seen cardinality is lower or the same: we expect the cache entry to be unchanged.
		qs.AddEstimatedSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 7, MaxT: 7, SeriesCount: 910})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 7, MaxT: 7, SeriesCount: 900})

		qs.AddEstimatedSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 9, MaxT: 9, SeriesCount: 915})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 9, MaxT: 9, SeriesCount: 915})

		// Seen cardinality does not match any known estimate: we expect the cache entry to be written.
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 11, MaxT: 11, SeriesCount: 805})

		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, originalExpression))

		writtenKeys := slices.Collect(maps.Keys(c.Entries))
		expectedKeys := []string{}

		for _, ts := range []int64{5, 11} {
			expectedKey, err := selectorCardinalityCacheKey(ctx, cfg, originalExpression, `__name__="foo"`, ts, ts, ts)
			require.NoError(t, err)
			expectedKeys = append(expectedKeys, expectedKey.hashed)
		}

		require.ElementsMatch(t, expectedKeys, writtenKeys)
		require.Equal(t, 2, c.SetCount)
	})

	t.Run("takes the maximum seen cardinality if selectors over different time ranges fall in the same bucket", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		ctx, qs := newCtxWithStats()

		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 5, MaxT: 5, SeriesCount: 1100})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 7, MaxT: 7, SeriesCount: 2200})

		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, originalExpression))

		writtenKeys := slices.Collect(maps.Keys(c.Entries))
		expectedKeys, err := selectorCardinalityCacheKeys(ctx, cfg, originalExpression, `__name__="foo"`, 5, 7, false, newNoOpSpanLogger(t))
		require.NoError(t, err)
		require.Len(t, expectedKeys, 1, "invalid test case: expected both selectors' time range to fall into the same cache bucket")

		expectedKey := expectedKeys[0].hashed
		require.ElementsMatch(t, []string{expectedKey}, writtenKeys)
		require.Equal(t, 1, c.SetCount)

		written := SelectorCardinalityStatistics{}
		require.NoError(t, written.Unmarshal(c.Entries[expectedKey].Value))
		require.Equal(t, uint64(2200), written.Cardinality)
	})

	t.Run("takes the maximum seen cardinality across all different sharding factors, including an unsharded selector", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		ctx, qs := newCtxWithStats()

		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(shardMatcher("1_of_2")), MinT: 5, MaxT: 5, SeriesCount: 1100})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(shardMatcher("2_of_2")), MinT: 5, MaxT: 5, SeriesCount: 1000})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(shardMatcher("1_of_3")), MinT: 5, MaxT: 5, SeriesCount: 1300})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(shardMatcher("2_of_3")), MinT: 5, MaxT: 5, SeriesCount: 100})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(shardMatcher("3_of_3")), MinT: 5, MaxT: 5, SeriesCount: 100})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 5, MaxT: 5, SeriesCount: 1200})

		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, originalExpression))

		writtenKeys := slices.Collect(maps.Keys(c.Entries))
		expectedKeys, err := selectorCardinalityCacheKeys(ctx, cfg, originalExpression, `__name__="foo"`, 5, 5, false, newNoOpSpanLogger(t))
		require.NoError(t, err)
		require.Len(t, expectedKeys, 1, "invalid test case: expected result to fall into a single cache bucket")

		expectedKey := expectedKeys[0].hashed
		require.ElementsMatch(t, []string{expectedKey}, writtenKeys)
		require.Equal(t, 1, c.SetCount)

		written := SelectorCardinalityStatistics{}
		require.NoError(t, written.Unmarshal(c.Entries[expectedKey].Value))
		require.Equal(t, uint64(1100+1000), written.Cardinality)
	})

	t.Run("takes the maximum seen cardinality across all different sharding factors, and the unsharded selector has the highest cardinality", func(t *testing.T) {
		c, cfg := setupCardinalityEstimationTest()
		ctx, qs := newCtxWithStats()

		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(shardMatcher("1_of_2")), MinT: 5, MaxT: 5, SeriesCount: 1100})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(shardMatcher("2_of_2")), MinT: 5, MaxT: 5, SeriesCount: 1000})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(shardMatcher("1_of_3")), MinT: 5, MaxT: 5, SeriesCount: 1300})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(shardMatcher("2_of_3")), MinT: 5, MaxT: 5, SeriesCount: 100})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(shardMatcher("3_of_3")), MinT: 5, MaxT: 5, SeriesCount: 100})
		qs.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: fooMatchers(), MinT: 5, MaxT: 5, SeriesCount: 2200})

		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, originalExpression))

		writtenKeys := slices.Collect(maps.Keys(c.Entries))
		expectedKeys, err := selectorCardinalityCacheKeys(ctx, cfg, originalExpression, `__name__="foo"`, 5, 5, false, newNoOpSpanLogger(t))
		require.NoError(t, err)
		require.Len(t, expectedKeys, 1, "invalid test case: expected result to fall into a single cache bucket")

		expectedKey := expectedKeys[0].hashed
		require.ElementsMatch(t, []string{expectedKey}, writtenKeys)
		require.Equal(t, 1, c.SetCount)

		written := SelectorCardinalityStatistics{}
		require.NoError(t, written.Unmarshal(c.Entries[expectedKey].Value))
		require.Equal(t, uint64(2200), written.Cardinality)
	})
}

func TestCardinalityEstimationCacheKeyMetrics(t *testing.T) {
	const userID = "user-1"
	lookbackDelta := 5 * time.Minute
	start := time.Date(2024, 12, 11, 3, 0, 0, 0, time.UTC)

	setup := func(useCryptographicHash bool) (streamingpromql.CardinalityEstimationConfig, *prometheus.Registry) {
		cfg := createCardinalityEstimationTestOptions(useCryptographicHash)
		cfg.Backend = caching.NewInMemoryCache()
		reg := prometheus.NewPedanticRegistry()
		cfg.Metrics = streamingpromql.NewCardinalityEstimationMetrics(reg)
		return cfg, reg
	}

	// generatedKeys function returns the count of cache keys produced and the sum of their sizes
	generatedKeys := func(t *testing.T, cfg streamingpromql.CardinalityEstimationConfig, expression, selector string, minT, maxT int64, limitBucketCount bool) (int, int) {
		keys, err := selectorCardinalityCacheKeys(context.Background(), cfg, expression, selector, minT, maxT, limitBucketCount, newNoOpSpanLogger(t))
		require.NoError(t, err)
		keyBytes := 0
		for _, k := range keys {
			keyBytes += k.size()
		}
		return len(keys), keyBytes
	}

	type observation struct {
		count, keys, keyBytes int
	}

	expectedMetrics := func(read, seen, write observation) string {
		operations := []struct {
			name string
			observation
		}{{"read", read}, {"seen", seen}, {"write", write}}

		family := func(name, help string, value func(observation) (int, int)) string {
			var b strings.Builder
			fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s histogram\n", name, help, name)
			for _, op := range operations {
				count, sum := value(op.observation)
				fmt.Fprintf(&b, "%s_bucket{operation=%q,le=\"+Inf\"} %d\n", name, op.name, count)
				fmt.Fprintf(&b, "%s_sum{operation=%q} %d\n", name, op.name, sum)
				fmt.Fprintf(&b, "%s_count{operation=%q} %d\n", name, op.name, count)
			}
			return b.String()
		}

		return family("cortex_mimir_query_engine_cardinality_estimation_cache_keys_per_query", "Number of cardinality estimation cache keys held in memory per query to estimate or store cardinality.",
			func(o observation) (int, int) { return o.count, o.keys }) +
			family("cortex_mimir_query_engine_cardinality_estimation_cache_keys_per_query_bytes", "Total bytes of cardinality estimation cache keys held in memory per query to estimate or store cardinality.",
				func(o observation) (int, int) { return o.count, o.keyBytes }) +
			family("cortex_mimir_query_engine_cardinality_estimation_cache_key_size_bytes", "Size in bytes of each cardinality estimation cache key held in memory to estimate or store cardinality.",
				func(o observation) (int, int) { return o.keys, o.keyBytes })
	}

	metricNames := []string{
		"cortex_mimir_query_engine_cardinality_estimation_cache_keys_per_query",
		"cortex_mimir_query_engine_cardinality_estimation_cache_keys_per_query_bytes",
		"cortex_mimir_query_engine_cardinality_estimation_cache_key_size_bytes",
	}

	estimate := func(t *testing.T, cfg streamingpromql.CardinalityEstimationConfig, expression string, timeRange types.QueryTimeRange) {
		expr, err := promqlext.NewPromQLParser().ParseExpr(expression)
		require.NoError(t, err)
		ctx := user.InjectOrgID(context.Background(), userID)
		_, err = NewCacheCardinalityEstimator(cfg, log.NewNopLogger()).EstimateSeriesCount(ctx, expression, expr, timeRange, lookbackDelta)
		require.NoError(t, err)
	}

	t.Run("read path counts the keys generated for every selector", func(t *testing.T) {
		cfg, reg := setup(false)
		const expression = "foo + bar"
		timeRange := types.NewRangeQueryTimeRange(start, start.Add(12*time.Hour), time.Minute)
		minT, maxT := selectors.ComputeQueriedTimeRange(timeRange, nil, 0, 0, lookbackDelta, false, false)

		fooKeys, fooKeyBytes := generatedKeys(t, cfg, expression, `__name__="foo"`, minT, maxT, true)
		barKeys, barKeyBytes := generatedKeys(t, cfg, expression, `__name__="bar"`, minT, maxT, true)
		require.GreaterOrEqual(t, fooKeys, 3, "12h spans at least 3 buckets of 4h")
		require.GreaterOrEqual(t, barKeys, 3, "12h spans at least 3 buckets of 4h")

		estimate(t, cfg, expression, timeRange)

		require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expectedMetrics(observation{count: 1, keys: fooKeys + barKeys, keyBytes: fooKeyBytes + barKeyBytes}, observation{}, observation{})), metricNames...))
	})

	t.Run("read path counts only the sampled keys when the range exceeds the bucket limit", func(t *testing.T) {
		cfg, reg := setup(false)
		const expression = "foo + bar"
		timeRange := types.NewRangeQueryTimeRange(start, start.Add(60*24*time.Hour), time.Hour)
		minT, maxT := selectors.ComputeQueriedTimeRange(timeRange, nil, 0, 0, lookbackDelta, false, false)

		fooKeys, fooKeyBytes := generatedKeys(t, cfg, expression, `__name__="foo"`, minT, maxT, true)
		_, barKeyBytes := generatedKeys(t, cfg, expression, `__name__="bar"`, minT, maxT, true)
		require.Equal(t, fooKeys, int(cfg.MaxBucketsReadPerSelector), "Buckets are capped by config")

		estimate(t, cfg, expression, timeRange)

		require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expectedMetrics(observation{count: 1, keys: 2 * int(cfg.MaxBucketsReadPerSelector), keyBytes: fooKeyBytes + barKeyBytes}, observation{}, observation{})), metricNames...))
	})

	t.Run("read path records nothing for an expression without selectors", func(t *testing.T) {
		cfg, reg := setup(false)
		estimate(t, cfg, "vector(1)", types.NewInstantQueryTimeRange(start))

		require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expectedMetrics(observation{}, observation{}, observation{})), metricNames...))
	})

	postProcess := func(t *testing.T, cfg streamingpromql.CardinalityEstimationConfig, expression string, minT, maxT int64, existingEstimates []stats.SelectorCardinality) {
		ctx := user.InjectOrgID(context.Background(), userID)
		qs, ctx := stats.ContextWithEmptyStats(ctx)
		qs.SetCardinalityEstimationAttempted()
		for _, shard := range []string{"1_of_2", "2_of_2"} {
			qs.AddSeenSelectorCardinality(stats.SelectorCardinality{
				Matchers: []stats.LabelMatcher{
					{Type: labels.MatchEqual, Name: "__name__", Value: "foo"},
					{Type: labels.MatchEqual, Name: sharding.ShardLabel, Value: shard},
				},
				MinT:        minT,
				MaxT:        maxT,
				SeriesCount: 10,
			})
		}
		for _, e := range existingEstimates {
			qs.AddEstimatedSelectorCardinality(e)
		}

		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, expression))
	}

	t.Run("write path counts each unique key once across reported shards", func(t *testing.T) {
		cfg, reg := setup(false)
		const expression = "foo"
		timeRange := types.NewRangeQueryTimeRange(start, start.Add(12*time.Hour), time.Minute)
		minT, maxT := selectors.ComputeQueriedTimeRange(timeRange, nil, 0, 0, lookbackDelta, false, false)

		bucketKeys, bucketKeyBytes := generatedKeys(t, cfg, expression, `__name__="foo"`, minT, maxT, false)
		require.GreaterOrEqual(t, bucketKeys, 3, "12h spans at least 3 buckets of 4h")

		postProcess(t, cfg, expression, minT, maxT, nil)

		unique := observation{count: 1, keys: bucketKeys, keyBytes: bucketKeyBytes}
		require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expectedMetrics(observation{}, unique, unique)), metricNames...))
	})

	t.Run("write path counts only the keys written to the cache", func(t *testing.T) {
		cfg, reg := setup(false)
		const expression = "foo"
		timeRange := types.NewRangeQueryTimeRange(start, start.Add(12*time.Hour), time.Minute)
		minT, maxT := selectors.ComputeQueriedTimeRange(timeRange, nil, 0, 0, lookbackDelta, false, false)

		keys, err := selectorCardinalityCacheKeys(context.Background(), cfg, expression, `__name__="foo"`, minT, maxT, false, newNoOpSpanLogger(t))
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(keys), 3, "12h spans at least 3 buckets of 4h")
		bucketKeyBytes := 0
		for _, k := range keys {
			bucketKeyBytes += k.size()
		}

		// The existing estimate for the first bucket equals the seen cardinality, so the first bucket is not written.
		skipped := keys[0]
		postProcess(t, cfg, expression, minT, maxT, []stats.SelectorCardinality{{
			Matchers:    []stats.LabelMatcher{{Type: labels.MatchEqual, Name: "__name__", Value: "foo"}},
			MinT:        skipped.bucketMinT,
			MaxT:        skipped.bucketMaxT,
			SeriesCount: 20,
		}})

		seen := observation{count: 1, keys: len(keys), keyBytes: bucketKeyBytes}
		written := observation{count: 1, keys: len(keys) - 1, keyBytes: bucketKeyBytes - skipped.size()}
		require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expectedMetrics(observation{}, seen, written)), metricNames...))
	})

	t.Run("hashed key bytes are counted when the plain key is not stored", func(t *testing.T) {
		cfg, reg := setup(true)
		const expression = "foo"
		timeRange := types.NewRangeQueryTimeRange(start, start.Add(12*time.Hour), time.Minute)
		minT, maxT := selectors.ComputeQueriedTimeRange(timeRange, nil, 0, 0, lookbackDelta, false, false)

		keys, err := selectorCardinalityCacheKeys(context.Background(), cfg, expression, `__name__="foo"`, minT, maxT, false, newNoOpSpanLogger(t))
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(keys), 3, "12h spans at least 3 buckets of 4h")
		bucketKeyBytes := 0
		for _, k := range keys {
			require.Nil(t, k.plain, "the plain key is not stored when a cryptographic hash is used")
			bucketKeyBytes += len(k.hashed)
		}
		require.Positive(t, bucketKeyBytes)

		estimate(t, cfg, expression, timeRange)
		postProcess(t, cfg, expression, minT, maxT, nil)

		all := observation{count: 1, keys: len(keys), keyBytes: bucketKeyBytes}
		require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expectedMetrics(all, all, all)), metricNames...))
	})

	t.Run("write path records nothing when there are no reported cardinalities", func(t *testing.T) {
		cfg, reg := setup(false)
		_, ctx := stats.ContextWithEmptyStats(user.InjectOrgID(context.Background(), userID))

		require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, "foo"))

		require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expectedMetrics(observation{}, observation{}, observation{})), metricNames...))
	})
}

func setupCardinalityEstimationTest() (*caching.InMemoryCache, streamingpromql.CardinalityEstimationConfig) {
	cfg := createCardinalityEstimationTestOptions(false)
	backend := caching.NewInMemoryCache()
	cfg.Backend = backend

	return backend, cfg
}

func createCardinalityEstimationTestOptions(useCryptographicHash bool) streamingpromql.CardinalityEstimationConfig {
	cfg := streamingpromql.CardinalityEstimationConfig{}
	flagext.DefaultValues(&cfg)
	cfg.UseCryptographicHash = useCryptographicHash
	cfg.CacheKeyGenerator = caching.NewCacheKeyGenerator(caching.StaticPrefixGenerator("non-hashable-prefix:"), caching.StaticPrefixGenerator("hashable-prefix:"), useCryptographicHash)
	cfg.Metrics = streamingpromql.NewCardinalityEstimationMetrics(prometheus.NewPedanticRegistry())

	return cfg
}

func writeSelectorCardinalityEntry(t *testing.T, ctx context.Context, cfg streamingpromql.CardinalityEstimationConfig, key cacheKey, cardinality uint64, matchers []stats.LabelMatcher) stats.SelectorCardinality {
	t.Helper()
	entry := &SelectorCardinalityStatistics{Key: key.plain, Cardinality: cardinality}
	data, err := entry.Marshal()
	require.NoError(t, err)
	require.NoError(t, cfg.Backend.SetMultiAsync(ctx, map[string][]byte{key.hashed: data}, cfg.TTL))

	return stats.SelectorCardinality{
		Matchers:    matchers,
		MinT:        key.bucketMinT,
		MaxT:        key.bucketMaxT,
		SeriesCount: cardinality,
	}
}

func writeSelectorCardinalityToAllBuckets(t *testing.T, ctx context.Context, cfg streamingpromql.CardinalityEstimationConfig, originalExpression string, matchers []stats.LabelMatcher, minT, maxT int64, cardinality uint64) []stats.SelectorCardinality {
	t.Helper()
	canonical, _ := selectorStringWithoutShardingMatcher(matchers)
	keys, err := selectorCardinalityCacheKeys(ctx, cfg, originalExpression, canonical, minT, maxT, false, newNoOpSpanLogger(t))
	require.NoError(t, err)

	statsCardinalities := make([]stats.SelectorCardinality, 0, len(keys))

	for _, k := range keys {
		statsCardinalities = append(statsCardinalities, writeSelectorCardinalityEntry(t, ctx, cfg, k, cardinality, matchers))
	}

	return statsCardinalities
}

func newNoOpSpanLogger(t *testing.T) *spanlogger.SpanLogger {
	logger, _ := spanlogger.New(t.Context(), log.NewNopLogger(), tracer, "newNoOpSpanLogger")
	t.Cleanup(logger.Finish)
	return logger
}
