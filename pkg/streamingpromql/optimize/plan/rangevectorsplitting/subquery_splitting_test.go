// SPDX-License-Identifier: AGPL-3.0-only

package rangevectorsplitting_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/testutils"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
)

// TestQuerySplitting_SubqueryNestedAnnotations checks that nested annotations are returned, but combined ranges that produced them are not cached.
func TestQuerySplitting_SubqueryNestedAnnotations(t *testing.T) {
	const mixedTypesWarning = "mix of histograms and floats"
	const mixedTypesLoad = `
		load 1h
			warn_metric{env="prod"} 1 2 3 4 5 {{schema:0 sum:100 count:10 buckets:[10]}} 7 8 9 {{schema:0 sum:100 count:10 buckets:[10]}} 11 12 13 14 15
	`
	testCases := map[string]string{
		"subquery":             `count_over_time(sum_over_time(warn_metric[2h])[14h:2h])`,
		"subquery of subquery": `count_over_time(sum_over_time(avg_over_time(warn_metric[1h])[2h:1h])[14h:2h])`,
		"subquery with CSE":    `count_over_time(sum_over_time(warn_metric[2h])[14h:2h]) + stddev_over_time(sum_over_time(warn_metric[2h])[14h:2h])`,
	}

	for name, expr := range testCases {
		t.Run(name, func(t *testing.T) {
			testCache, mimirEngine := setupEngineAndCache(t)

			promStorage := promqltest.LoadedStorage(t, mixedTypesLoad)
			t.Cleanup(func() { require.NoError(t, promStorage.Close()) })

			baseT := timestamp.Time(0)
			ts := baseT.Add(14 * time.Hour)

			result, _, _ := executeQuery(t, mimirEngine, promStorage, expr, ts)
			require.NoError(t, result.Err)
			require.Len(t, result.Warnings.AsErrors(), 1)
			require.Contains(t, result.Warnings.AsErrors()[0].Error(), mixedTypesWarning)
			verifyCacheStats(t, testCache, 6, 0, 0)
			require.Empty(t, testCache.Entries)

			// Repeating the query must preserve the result and warning without any cache hits or writes.
			repeatedResult, _, _ := executeQuery(t, mimirEngine, promStorage, expr, ts)
			require.NoError(t, repeatedResult.Err)
			require.Equal(t, result.Value, repeatedResult.Value)
			require.Len(t, repeatedResult.Warnings.AsErrors(), 1)
			require.Contains(t, repeatedResult.Warnings.AsErrors()[0].Error(), mixedTypesWarning)
			verifyCacheStats(t, testCache, 12, 0, 0)
			require.Empty(t, testCache.Entries)
		})
	}
}

// TestQuerySplitting_SubqueryNestedAnnotationsWithDetails checks that details of nested annotations, such as sample
// counts, add up across cached and evaluated ranges, and that the annotation keeps its position although cache entries
// don't store positions.
func TestQuerySplitting_SubqueryNestedAnnotationsWithDetails(t *testing.T) {
	testCache, mimirEngine := setupEngineAndCache(t)

	promStorage := promqltest.LoadedStorage(t, `
		load 1h
			nonmonotonic_bucket{le="1"} 2+0x10
			nonmonotonic_bucket{le="+Inf"} 1+0x10
	`)
	t.Cleanup(func() { require.NoError(t, promStorage.Close()) })

	// Ranges with nested annotations are only cached if they are not combined with other ranges, so the query has a
	// head range: split boundaries are 1ms before multiples of the split interval (2h).
	const expr = `max_over_time(histogram_quantile(0.5, nonmonotonic_bucket)[3h:1h])`
	const info = `PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile), from buckets +Inf to +Inf, with a max diff of 1, over 3 samples from %s to %s (1:39)`
	baseT := timestamp.Time(0).Add(-time.Millisecond)

	// Head (1h-1ms, 2h-1ms] and range (2h-1ms, 4h-1ms], which is cached.
	result, _, _ := executeQuery(t, mimirEngine, promStorage, expr, baseT.Add(4*time.Hour))
	require.NoError(t, result.Err)
	warnings, infos := result.Warnings.AsStrings(expr, 0, 0)
	require.Empty(t, warnings)
	require.Equal(t, []string{fmt.Sprintf(info, "1970-01-01T01:00:00Z", "1970-01-01T03:00:00Z")}, infos)
	verifyCacheStats(t, testCache, 1, 0, 1)

	// Range (2h-1ms, 4h-1ms] from the cache, and tail (4h-1ms, 5h-1ms].
	result, _, _ = executeQuery(t, mimirEngine, promStorage, expr, baseT.Add(5*time.Hour))
	require.NoError(t, result.Err)
	warnings, infos = result.Warnings.AsStrings(expr, 0, 0)
	require.Empty(t, warnings)
	require.Equal(t, []string{fmt.Sprintf(info, "1970-01-01T02:00:00Z", "1970-01-01T04:00:00Z")}, infos)
	verifyCacheStats(t, testCache, 2, 1, 1)
}

func TestQuerySplitting_SubqueryEvaluationRoot_SkipsSplitting(t *testing.T) {
	planner, err := streamingpromql.NewQueryPlanner(defaultSplittingOpts(), streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)

	testCases := map[string]struct {
		expr          string
		expectedSplit bool
	}{
		"ordinary subquery is split": {
			expr:          `avg_over_time(sum(metric)[5h:1m])`,
			expectedSplit: true,
		},
		"spun-off subquery is not split": {
			expr: `avg_over_time(__vector_evaluation_root__(sum(metric))[5h:1m])`,
		},
		"evaluation root nested in an expression prevents splitting": {
			expr: `avg_over_time((metric + __vector_evaluation_root__(sum(metric)))[5h:1m])`,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			plan, err := planner.NewQueryPlan(t.Context(), tc.expr, types.NewInstantQueryTimeRange(timestamp.Time(0).Add(6*time.Hour)),
				streamingpromql.DefaultLookbackDelta, false, nil, streamingpromql.NoopPlanningObserver{})
			require.NoError(t, err)

			if tc.expectedSplit {
				require.Contains(t, plan.String(), "SplitFunctionCall")
			} else {
				require.NotContains(t, plan.String(), "SplitFunctionCall")
			}
		})
	}
}

// TestQuerySplitting_InsertDuplicatesAcrossSplitBlocks checks that insertDuplicatesAcrossSplitBlocks (see commonsubexpressionelimination/optimization_pass.go)
// wraps exactly the nodes it needs to in a Duplicate node. core.Subquery or core.StepInvariantExpression nested
// below a split target's own child, at any depth.
func TestQuerySplitting_InsertDuplicatesAcrossSplitBlocks(t *testing.T) {
	planner, err := streamingpromql.NewQueryPlanner(defaultSplittingOpts(), streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)

	testCases := map[string]struct {
		expr         string
		expectedPlan string
	}{
		"no nested subquery or step-invariant expression": {
			expr: `sum_over_time(max_over_time(test_metric[10m])[5h:1h])`,
			expectedPlan: `
				- SplitFunctionCall
					- FunctionCall: sum_over_time(...)
						- Subquery: [5h0m0s:1h0m0s]
							- Duplicate
								- FunctionCall: max_over_time(...)
									- MatrixSelector: {__name__="test_metric"}[10m0s]
			`,
		},
		"subquery nested one level below the split target": {
			expr: `count_over_time(sum_over_time(min_over_time(test_metric[2h])[20h:2h])[5h:12h])`,
			expectedPlan: `
				- SplitFunctionCall
					- FunctionCall: count_over_time(...)
						- Subquery: [5h0m0s:12h0m0s]
							- Duplicate
								- FunctionCall: sum_over_time(...)
									- Subquery: [20h0m0s:2h0m0s]
										- Duplicate
											- FunctionCall: min_over_time(...)
												- MatrixSelector: {__name__="test_metric"}[2h0m0s]
			`,
		},
		"binary expression with a constant nested below the split target": {
			expr: `count_over_time(sum_over_time((test_metric / 2)[3h:1h])[5h:12h])`,
			expectedPlan: `
				- SplitFunctionCall
					- FunctionCall: count_over_time(...)
						- Subquery: [5h0m0s:12h0m0s]
							- Duplicate
								- FunctionCall: sum_over_time(...)
									- Subquery: [3h0m0s:1h0m0s]
										- Duplicate
											- DeduplicateAndMerge
												- BinaryExpression: LHS / RHS
													- LHS: VectorSelector: {__name__="test_metric"}
													- RHS: NumberLiteral: 2
			`,
		},
		"subquery nested two levels below the split target: every level's own child is wrapped": {
			expr: `count_over_time(sum_over_time(avg_over_time(min_over_time(test_metric[1h])[3h:30m])[10h:1h])[5h:12h])`,
			expectedPlan: `
				- SplitFunctionCall
					- FunctionCall: count_over_time(...)
						- Subquery: [5h0m0s:12h0m0s]
							- Duplicate
								- FunctionCall: sum_over_time(...)
									- Subquery: [10h0m0s:1h0m0s]
										- Duplicate
											- FunctionCall: avg_over_time(...)
												- Subquery: [3h0m0s:30m0s]
													- Duplicate
														- FunctionCall: min_over_time(...)
															- MatrixSelector: {__name__="test_metric"}[1h0m0s]
			`,
		},
		"step-invariant expression nested below the split target": {
			expr: `count_over_time(vector(1)[5h:3h])`,
			expectedPlan: `
				- DeduplicateAndMerge
					- SplitFunctionCall
						- FunctionCall: count_over_time(...)
							- Subquery: [5h0m0s:3h0m0s]
								- Duplicate
									- StepInvariantExpression
										- Duplicate
											- FunctionCall: vector(...)
												- NumberLiteral: 1
			`,
		},
		"step-invariant expression (vector(1)) as one operand of a binary expression": {
			expr: `sum_over_time((vector(1) + on() test_metric)[5h:1h])`,
			expectedPlan: `
				- SplitFunctionCall
					- FunctionCall: sum_over_time(...)
						- Subquery: [5h0m0s:1h0m0s]
							- Duplicate
								- BinaryExpression: LHS + on () RHS
									- LHS: StepInvariantExpression
										- Duplicate
											- FunctionCall: vector(...)
												- NumberLiteral: 1
									- RHS: VectorSelector: {__name__="test_metric"}
			`,
		},
		"nested subquery shared by subset selector elimination: its child is still wrapped exactly once": {
			expr: `count_over_time((sum_over_time(max_over_time(dedupe_filter_metric{a="1"}[1h])[5h:1h]) / ignoring(a) min_over_time(max_over_time(dedupe_filter_metric[1h])[5h:1h]))[10h:12h])`,
			expectedPlan: `
				- SplitFunctionCall
					- FunctionCall: count_over_time(...)
						- Subquery: [10h0m0s:12h0m0s]
							- Duplicate
								- BinaryExpression: LHS / ignoring (a) RHS, hints exclude (a)
									- LHS: FunctionCall: sum_over_time(...)
										- DuplicateFilter: {a="1"}, subset index: 0
											- ref#1 Duplicate
												- Subquery: [5h0m0s:1h0m0s]
													- Duplicate
														- FunctionCall: max_over_time(...)
															- MatrixSelector: {__name__="dedupe_filter_metric"}[1h0m0s], subsets: {a="1"} ({__name__="dedupe_filter_metric", a="1"})
									- RHS: FunctionCall: min_over_time(...)
										- ref#1 Duplicate ...
			`,
		},
		"subquery is shared with another": {
			expr: `sum_over_time(max_over_time(test_metric[10m])[5h:1h]) + stddev_over_time(max_over_time(test_metric[10m])[5h:1h])`,
			expectedPlan: `
				- BinaryExpression: LHS + RHS, hints exclude ()
					- LHS: SplitFunctionCall
						- FunctionCall: sum_over_time(...)
							- ref#1 Duplicate
								- Subquery: [5h0m0s:1h0m0s]
									- Duplicate
										- FunctionCall: max_over_time(...)
											- MatrixSelector: {__name__="test_metric"}[10m0s]
					- RHS: FunctionCall: stddev_over_time(...)
						- ref#1 Duplicate ...
			`,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			plan, err := planner.NewQueryPlan(t.Context(), tc.expr, types.NewInstantQueryTimeRange(timestamp.Time(0).Add(24*time.Hour)),
				streamingpromql.DefaultLookbackDelta, false, nil, &streamingpromql.NoopPlanningObserver{})
			require.NoError(t, err)

			require.Equal(t, testutils.TrimIndent(tc.expectedPlan), plan.String())
		})
	}
}

// TestQuerySplitting_MinimumRequiredPlanVersion verifies that a SplitFunctionCall reports QueryPlanV18 when it
// wraps a plain selector and QueryPlanV21 when it wraps a subquery, in each case regardless of whether CSE has
// inserted a Duplicate node between the SplitFunctionCall and what it wraps.
func TestQuerySplitting_MinimumRequiredPlanVersion(t *testing.T) {
	planner, err := streamingpromql.NewQueryPlanner(defaultSplittingOpts(), streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)

	testCases := map[string]struct {
		expr            string
		expectedPlan    string
		expectedVersion planning.QueryPlanVersion
	}{
		"selector, no CSE duplication": {
			expr: `sum_over_time(test_metric[5h])`,
			expectedPlan: `
				- SplitFunctionCall
					- FunctionCall: sum_over_time(...)
						- MatrixSelector: {__name__="test_metric"}[5h0m0s]
			`,
			expectedVersion: planning.QueryPlanV18,
		},
		"selector, CSE inserts Duplicate below SplitFunctionCall": {
			expr: `sum_over_time(test_metric[5h]) / count_over_time(test_metric[5h])`,
			expectedPlan: `
				- BinaryExpression: LHS / RHS, hints exclude ()
					- LHS: SplitFunctionCall
						- FunctionCall: sum_over_time(...)
							- ref#1 Duplicate
								- MatrixSelector: {__name__="test_metric"}[5h0m0s]
					- RHS: SplitFunctionCall
						- FunctionCall: count_over_time(...)
							- ref#1 Duplicate ...
			`,
			expectedVersion: planning.QueryPlanV18,
		},
		"subquery, no CSE duplication": {
			expr: `sum_over_time(max_over_time(test_metric[10m])[5h:1h])`,
			expectedPlan: `
				- SplitFunctionCall
					- FunctionCall: sum_over_time(...)
						- Subquery: [5h0m0s:1h0m0s]
							- Duplicate
								- FunctionCall: max_over_time(...)
									- MatrixSelector: {__name__="test_metric"}[10m0s]
			`,
			expectedVersion: planning.QueryPlanV21,
		},
		"subquery, CSE inserts Duplicate below SplitFunctionCall": {
			expr: `sum_over_time(max_over_time(test_metric[10m])[5h:1h]) / count_over_time(max_over_time(test_metric[10m])[5h:1h])`,
			expectedPlan: `
				- BinaryExpression: LHS / RHS, hints exclude ()
					- LHS: SplitFunctionCall
						- FunctionCall: sum_over_time(...)
							- ref#1 Duplicate
								- Subquery: [5h0m0s:1h0m0s]
									- Duplicate
										- FunctionCall: max_over_time(...)
											- MatrixSelector: {__name__="test_metric"}[10m0s]
					- RHS: SplitFunctionCall
						- FunctionCall: count_over_time(...)
							- ref#1 Duplicate ...
			`,
			expectedVersion: planning.QueryPlanV21,
		},
		"subquery, CSE inserts Duplicate above SplitFunctionCall": {
			expr: `sum_over_time(max_over_time(test_metric[10m])[5h:1h]) + sum_over_time(max_over_time(test_metric[10m])[5h:1h])`,
			expectedPlan: `
				- BinaryExpression: LHS + RHS, hints exclude ()
					- LHS: ref#1 Duplicate
						- SplitFunctionCall
							- FunctionCall: sum_over_time(...)
								- Subquery: [5h0m0s:1h0m0s]
									- Duplicate
										- FunctionCall: max_over_time(...)
											- MatrixSelector: {__name__="test_metric"}[10m0s]
					- RHS: ref#1 Duplicate ...
			`,
			expectedVersion: planning.QueryPlanV21,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			plan, err := planner.NewQueryPlan(t.Context(), tc.expr, types.NewInstantQueryTimeRange(timestamp.Time(0).Add(6*time.Hour)),
				streamingpromql.DefaultLookbackDelta, false, nil, &streamingpromql.NoopPlanningObserver{})
			require.NoError(t, err)

			require.Equal(t, testutils.TrimIndent(tc.expectedPlan), plan.String())
			require.Equal(t, tc.expectedVersion, plan.Version)
		})
	}
}

// TestQuerySplitting_ConflictingDropNameAcrossSplits checks that FunctionOverRangeVectorSplit#mergeSplitsMetadata doesn't error
// when subquery splitting and delayed name removal combine to produce different DropName values for the same series across splits.
func TestQuerySplitting_ConflictingDropNameAcrossSplits(t *testing.T) {
	testCases := map[string]struct {
		expr                string
		expectedPlainMetric labels.Labels
		expectedSplitMetric labels.Labels
	}{
		"count_over_time: DropSeriesName overwrites the conflict, split matches unsplit": {
			expr:                `count_over_time((rate(drop_name_foo[1h]) or label_replace(drop_name_bar, "__name__", "drop_name_foo", "", ""))[10h:1h])`,
			expectedPlainMetric: labels.FromStrings("env", "prod"),
			expectedSplitMetric: labels.FromStrings("env", "prod"),
		},
		"last_over_time: metadata passes through unchanged, split's __name__ diverges from unsplit": {
			expr:                `last_over_time((rate(drop_name_foo[1h]) or label_replace(drop_name_bar, "__name__", "drop_name_foo", "", ""))[10h:1h])`,
			expectedPlainMetric: labels.FromStrings("env", "prod"),
			expectedSplitMetric: labels.FromStrings("__name__", "drop_name_foo", "env", "prod"),
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			opts := defaultSplittingOpts()
			limits := streamingpromql.NewStaticQueryLimitsProvider()
			limits.EnableDelayedNameRemoval = true
			opts.Limits = limits

			_, splitEngine := setupEngineAndCacheWithOpts(t, opts)

			storage := promqltest.LoadedStorage(t, `
				load 1h
					drop_name_foo{env="prod"} _ _ _ _ _ 1 1 1 1 1 1
					drop_name_bar{env="prod"} 1 1 1 1 1 1 1 1 1 1 1
			`)
			t.Cleanup(func() { require.NoError(t, storage.Close()) })

			ts := timestamp.Time(0).Add(10 * time.Hour)

			splitResult, _ := runInstantQuery(t, splitEngine, storage, tc.expr, ts)
			require.NoError(t, splitResult.Err)

			plainOpts := streamingpromql.NewTestEngineOpts()
			plainOpts.Limits = limits
			plainPlanner, err := streamingpromql.NewQueryPlanner(plainOpts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
			require.NoError(t, err)
			plainEngine, err := streamingpromql.NewEngine(plainOpts, stats.NewQueryMetrics(plainOpts.CommonOpts.Reg), plainPlanner)
			require.NoError(t, err)

			plainResult, _ := runInstantQuery(t, plainEngine, storage, tc.expr, ts)
			require.NoError(t, plainResult.Err)

			require.Equal(t, tc.expectedPlainMetric, plainResult.Value.(promql.Vector)[0].Metric)
			require.Equal(t, tc.expectedSplitMetric, splitResult.Value.(promql.Vector)[0].Metric)
		})
	}
}
