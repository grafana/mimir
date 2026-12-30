// SPDX-License-Identifier: AGPL-3.0-only

package sharding

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/frontend/querymiddleware"
	"github.com/grafana/mimir/pkg/frontend/querymiddleware/astmapper"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/requestoptions"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/promqlext"
)

func TestPlannerCanonicalExpressionIsIndependentOfSharding(t *testing.T) {
	opts := streamingpromql.NewTestEngineOpts()
	opts.RangeQuerySplittingAndCaching.CaptureCanonicalExpression = true
	planner, err := streamingpromql.NewQueryPlanner(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	planner.RegisterASTOptimizationPass(NewOptimizationPass(&mockLimits{totalShards: 8}, 0, nil, opts.CommonOpts.Reg, opts.Logger))

	timeRange := types.NewRangeQueryTimeRange(time.Unix(0, 0), time.Unix(3600, 0), time.Minute)
	for _, tc := range []struct {
		options      requestoptions.Options
		shardMatcher string
	}{
		{options: requestoptions.Options{ShardingDisabled: true}},
		{options: requestoptions.Options{TotalShards: 2}, shardMatcher: `__query_shard__="1_of_2"`},
		{options: requestoptions.Options{TotalShards: 4}, shardMatcher: `__query_shard__="1_of_4"`},
	} {
		ctx := requestoptions.ContextWithOptions(user.InjectOrgID(t.Context(), "test-user"), tc.options)
		plan, err := planner.NewQueryPlan(ctx, "sum(foo)", timeRange, streamingpromql.DefaultLookbackDelta, false, nil, streamingpromql.NoopPlanningObserver{})
		require.NoError(t, err)
		if tc.shardMatcher == "" {
			require.NotContains(t, plan.String(), "__query_shard__")
		} else {
			require.Contains(t, plan.String(), tc.shardMatcher)
		}
		require.Equal(t, "sum(foo)", plan.Parameters.CanonicalExpression)
	}
}

func TestShardedSumPlanVersion(t *testing.T) {
	ctx := user.InjectOrgID(t.Context(), "test-user")
	for _, version := range []planning.QueryPlanVersion{planning.QueryPlanV21, planning.QueryPlanV22} {
		for _, expr := range []string{"sum(foo)", "avg(foo)", "count(foo)"} {
			t.Run(version.String()+"/"+expr, func(t *testing.T) {
				opts := streamingpromql.NewTestEngineOpts()
				planner, err := streamingpromql.NewQueryPlanner(opts, streamingpromql.NewStaticQueryPlanVersionProvider(version))
				require.NoError(t, err)
				planner.RegisterASTOptimizationPass(NewOptimizationPass(&mockLimits{totalShards: 2}, 0, nil, opts.CommonOpts.Reg, opts.Logger))
				timeRange := types.NewInstantQueryTimeRange(time.Unix(0, 0))
				plan, err := planner.NewQueryPlan(ctx, expr, timeRange, streamingpromql.DefaultLookbackDelta, false, nil, streamingpromql.NoopPlanningObserver{})
				require.NoError(t, err)

				// The sum in avg may be part of a multi-aggregation. Both forms
				// must retain the partial sum flag when sent to a querier.
				encoded, indices, err := plan.ToEncodedPlan(planning.DefaultQueryPlanEncodingOptions())
				require.NoError(t, err)
				nodes, err := encoded.DecodeNodes(indices...)
				require.NoError(t, err)
				required, err := planning.MinimumRequiredPlanVersion(nodes[0], timeRange)
				require.NoError(t, err)
				require.Equal(t, plan.Version, required)
				if version < planning.QueryPlanV22 && expr != "count(foo)" {
					require.NotContains(t, plan.String(), "__query_shard__")
				} else {
					require.Contains(t, plan.String(), "__query_shard__")
				}
				if version >= planning.QueryPlanV22 && expr != "count(foo)" {
					require.Equal(t, planning.QueryPlanV22, required)
				} else {
					require.Less(t, required, planning.QueryPlanV22)
				}
			})
		}
	}
}

func TestOptimizationPass(t *testing.T) {
	// Most of the sharding logic is already tested in the query-frontend package, so we don't need to repeat this here.
	const seriesPerShard = 1000

	testCases := map[string]struct {
		input          string
		options        requestoptions.Options
		hints          *querymiddleware.Hints
		expectedOutput string
	}{
		"unshardable expression": {
			input:          `foo`,
			expectedOutput: `foo`,
		},
		"shardable expression": {
			input:          `sum(foo)`,
			expectedOutput: `sum(__sharded_concat__(sum(foo{__query_shard__="1_of_4"}), sum(foo{__query_shard__="2_of_4"}), sum(foo{__query_shard__="3_of_4"}), sum(foo{__query_shard__="4_of_4"})))`,
		},
		"shardable expression with sharding disabled": {
			input: `sum(foo)`,
			options: requestoptions.Options{
				ShardingDisabled: true,
			},
			expectedOutput: `sum(foo)`,
		},
		"shardable expression with specific requested shard count": {
			input: `sum(foo)`,
			options: requestoptions.Options{
				TotalShards: 3,
			},
			// The requested shard count is rounded up to the next power of two.
			expectedOutput: `sum(__sharded_concat__(sum(foo{__query_shard__="1_of_4"}), sum(foo{__query_shard__="2_of_4"}), sum(foo{__query_shard__="3_of_4"}), sum(foo{__query_shard__="4_of_4"})))`,
		},
		"shardable expression with estimated series count available": {
			input: `sum(foo)`,
			hints: &querymiddleware.Hints{
				CardinalityEstimate: &querymiddleware.EstimatedSeriesCount{
					EstimatedSeriesCount: seriesPerShard * 1.5,
				},
			},
			expectedOutput: `sum(__sharded_concat__(sum(foo{__query_shard__="1_of_2"}), sum(foo{__query_shard__="2_of_2"})))`,
		},
		"shardable expression with total query count available": {
			input: `sum(foo)`,
			hints: &querymiddleware.Hints{
				TotalQueries: 3,
			},
			expectedOutput: `sum(__sharded_concat__(sum(foo{__query_shard__="1_of_2"}), sum(foo{__query_shard__="2_of_2"})))`,
		},
		"shardable expression eligible for subquery spin-off": {
			input: `sum(sum_over_time(sum(foo)[5h:30s]))`,
			// We should not rewrite the expression, because it's not valid to try to shard the __subquery_spinoff__ selector.
			expectedOutput: `sum(sum_over_time(__subquery_spinoff__{__query__="sum(foo)",__range__="5h0m0s",__step__="30s"}[5h]))`,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			logger := log.NewNopLogger()
			limits := &mockLimits{
				totalShards:         4,
				maxShardedQueries:   6,
				splitAndMergeShards: 1,
			}
			pass := NewOptimizationPass(limits, seriesPerShard, querymiddleware.NewRequestHintsCardinalityEstimator(), reg, logger)

			ctx := user.InjectOrgID(context.Background(), "tenant-1")
			afterRewrite, err := rewriteForSubquerySpinoff(ctx, testCase.input)
			require.NoError(t, err)

			ctx = querymiddleware.ContextWithRequestHints(ctx, testCase.hints)
			ctx = requestoptions.ContextWithOptions(ctx, testCase.options)
			output, err := pass.Apply(ctx, afterRewrite, &planning.QueryParameters{})
			require.NoError(t, err)
			require.Equal(t, testCase.expectedOutput, output.String())
		})
	}
}

// TestOptimizationPass_EvaluationRoots confirms that, when a query has been rewritten to spin off
// subqueries, each __vector_evaluation_root__/__scalar_evaluation_root__ subtree is sharded independently and everything outside the
// markers is left unchanged.
func TestOptimizationPass_EvaluationRoots(t *testing.T) {
	const seriesPerShard = 1000

	testCases := map[string]struct {
		input          string
		options        requestoptions.Options
		expectedOutput string
	}{
		"single shardable vector evaluation root": {
			input:          `__vector_evaluation_root__(sum(foo))`,
			expectedOutput: `__vector_evaluation_root__(sum(__sharded_concat__(sum(foo{__query_shard__="1_of_4"}), sum(foo{__query_shard__="2_of_4"}), sum(foo{__query_shard__="3_of_4"}), sum(foo{__query_shard__="4_of_4"}))))`,
		},
		"single shardable scalar evaluation root": {
			input:          `__scalar_evaluation_root__(scalar(sum(foo)))`,
			expectedOutput: `__scalar_evaluation_root__(scalar(sum(__sharded_concat__(sum(foo{__query_shard__="1_of_4"}), sum(foo{__query_shard__="2_of_4"}), sum(foo{__query_shard__="3_of_4"}), sum(foo{__query_shard__="4_of_4"})))))`,
		},
		"single unshardable evaluation root": {
			input:          `__vector_evaluation_root__(foo)`,
			expectedOutput: `__vector_evaluation_root__(foo)`,
		},
		"multiple evaluation roots, some shardable and some not": {
			// Emulates the shape produced when spinning off a subquery alongside a downstream query:
			// the shardable subtree is sharded, the unshardable one is left as-is.
			input:          `__vector_evaluation_root__(sum(foo)) + __vector_evaluation_root__(bar)`,
			expectedOutput: `__vector_evaluation_root__(sum(__sharded_concat__(sum(foo{__query_shard__="1_of_4"}), sum(foo{__query_shard__="2_of_4"}), sum(foo{__query_shard__="3_of_4"}), sum(foo{__query_shard__="4_of_4"})))) + __vector_evaluation_root__(bar)`,
		},
		"evaluation root inside a spun-off subquery": {
			// Only the marker's subtree is sharded; the surrounding subquery and outer function are left
			// to run on the query-frontend.
			input:          `max_over_time((__vector_evaluation_root__(sum(foo)))[2h:1m])`,
			expectedOutput: `max_over_time((__vector_evaluation_root__(sum(__sharded_concat__(sum(foo{__query_shard__="1_of_4"}), sum(foo{__query_shard__="2_of_4"}), sum(foo{__query_shard__="3_of_4"}), sum(foo{__query_shard__="4_of_4"})))))[2h:1m])`,
		},
		"sharding disabled": {
			input:          `__vector_evaluation_root__(sum(foo))`,
			options:        requestoptions.Options{ShardingDisabled: true},
			expectedOutput: `__vector_evaluation_root__(sum(foo))`,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			logger := log.NewNopLogger()
			limits := &mockLimits{
				totalShards:         4,
				maxShardedQueries:   6,
				splitAndMergeShards: 1,
			}
			pass := NewOptimizationPass(limits, seriesPerShard, querymiddleware.NewRequestHintsCardinalityEstimator(), reg, logger)

			input, err := promqlext.NewPromQLParser().ParseExpr(testCase.input)
			require.NoError(t, err)

			ctx := user.InjectOrgID(context.Background(), "tenant-1")
			ctx = requestoptions.ContextWithOptions(ctx, testCase.options)
			output, err := pass.Apply(ctx, input, &planning.QueryParameters{TimeRange: types.NewInstantQueryTimeRange(time.Now())})
			require.NoError(t, err)
			require.Equal(t, testCase.expectedOutput, output.String())
		})
	}
}

func TestOptimizationPass_EstimatesCardinalityOnlyForShardableExpressions(t *testing.T) {
	testCases := map[string]struct {
		input               string
		totalShards         int
		regexpSizeBytes     int
		maxShardedQueries   int
		requestedShardCount int32
		expectEstimate      bool
	}{
		"unshardable vector selector": {
			input:          `foo{instance=~"(?i:a|b)"}`,
			totalShards:    4,
			expectEstimate: false,
		},
		"unshardable range vector function": {
			input:          `quantile_over_time(0.95, foo[1d])`,
			totalShards:    4,
			expectEstimate: false,
		},
		"unshardable binary operation with one shardable side": {
			input:          `sum(foo) or bar`,
			totalShards:    4,
			expectEstimate: false,
		},
		"shardable expression with sharding disabled for the tenant": {
			input:          `sum(foo)`,
			totalShards:    1,
			expectEstimate: false,
		},
		"shardable expression with a regexp longer than the limit": {
			input:           `sum(foo{bar=~"aaaaaaaaaa"})`,
			totalShards:     4,
			regexpSizeBytes: 5,
			expectEstimate:  false,
		},
		"shardable expression with a requested shard count of 1": {
			input:               `sum(foo)`,
			totalShards:         4,
			requestedShardCount: 1,
			expectEstimate:      false,
		},
		"shardable expression with a requested shard count of 2": {
			input:               `sum(foo)`,
			totalShards:         4,
			requestedShardCount: 2,
			expectEstimate:      true,
		},
		"shardable expression with a max sharded queries limit of 1": {
			input:             `sum(foo)`,
			totalShards:       4,
			maxShardedQueries: 1,
			expectEstimate:    true,
		},
		"shardable expression with a max sharded queries limit of 2": {
			input:             `sum(foo)`,
			totalShards:       4,
			maxShardedQueries: 2,
			expectEstimate:    true,
		},
		"shardable expression": {
			input:          `sum(foo)`,
			totalShards:    4,
			expectEstimate: true,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			limits := &mockLimits{totalShards: testCase.totalShards, regexpSizeBytes: testCase.regexpSizeBytes, maxShardedQueries: testCase.maxShardedQueries}
			estimator := &countingCardinalityEstimator{}
			pass := NewOptimizationPass(limits, 1000, estimator, prometheus.NewPedanticRegistry(), log.NewNopLogger())

			expr, err := promqlext.NewPromQLParser().ParseExpr(testCase.input)
			require.NoError(t, err)

			ctx := user.InjectOrgID(context.Background(), "tenant-1")
			ctx = requestoptions.ContextWithOptions(ctx, requestoptions.Options{TotalShards: testCase.requestedShardCount})
			timeRange := types.NewInstantQueryTimeRange(time.Now())
			lookbackDelta := 7 * time.Minute
			_, err = pass.Apply(ctx, expr, &planning.QueryParameters{OriginalExpression: testCase.input, TimeRange: timeRange, LookbackDelta: lookbackDelta})
			require.NoError(t, err)

			if !testCase.expectEstimate {
				require.Zero(t, estimator.calls)
				return
			}

			require.Equal(t, 1, estimator.calls)
			require.Equal(t, testCase.input, estimator.lastOriginalExpression)
			require.Equal(t, timeRange, estimator.lastTimeRange)
			require.Equal(t, lookbackDelta, estimator.lastLookbackDelta)
		})
	}
}

func TestOptimizationPass_ReturnsCardinalityEstimationError(t *testing.T) {
	estimationErr := errors.New("cache lookup failed")

	testCases := map[string]struct {
		input       string
		expectedErr error
	}{
		"shardable expression returns the error": {
			input:       `sum(foo)`,
			expectedErr: estimationErr,
		},
		"unshardable expression does not look up the estimate": {
			input:       `foo`,
			expectedErr: nil,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			estimator := &countingCardinalityEstimator{err: estimationErr}
			pass := NewOptimizationPass(&mockLimits{totalShards: 4}, 1000, estimator, prometheus.NewPedanticRegistry(), log.NewNopLogger())

			expr, err := promqlext.NewPromQLParser().ParseExpr(testCase.input)
			require.NoError(t, err)

			ctx := user.InjectOrgID(context.Background(), "tenant-1")
			_, err = pass.Apply(ctx, expr, &planning.QueryParameters{OriginalExpression: testCase.input, TimeRange: types.NewInstantQueryTimeRange(time.Now())})
			require.ErrorIs(t, err, testCase.expectedErr)
		})
	}
}

type countingCardinalityEstimator struct {
	calls int
	err   error

	lastOriginalExpression string
	lastTimeRange          types.QueryTimeRange
	lastLookbackDelta      time.Duration
}

func (e *countingCardinalityEstimator) EstimateSeriesCount(_ context.Context, originalExpression string, _ parser.Expr, timeRange types.QueryTimeRange, lookbackDelta time.Duration) (*querymiddleware.EstimatedSeriesCount, error) {
	e.calls++
	e.lastOriginalExpression = originalExpression
	e.lastTimeRange = timeRange
	e.lastLookbackDelta = lookbackDelta
	return nil, e.err
}

type mockLimits struct {
	totalShards         int
	regexpSizeBytes     int
	maxShardedQueries   int
	splitAndMergeShards int
}

func (m *mockLimits) QueryShardingTotalShards(userID string) int {
	return m.totalShards
}

func (m *mockLimits) QueryShardingMaxRegexpSizeBytes(userID string) int {
	return m.regexpSizeBytes
}

func (m *mockLimits) QueryShardingMaxShardedQueries(userID string) int {
	return m.maxShardedQueries
}

func (m *mockLimits) CompactorSplitAndMergeShards(userID string) int {
	return m.splitAndMergeShards
}

func rewriteForSubquerySpinoff(ctx context.Context, expr string) (parser.Expr, error) {
	stats := astmapper.NewSubquerySpinOffMapperStats()
	defaultStepFunc := func(rangeMillis int64) int64 { return 1000 }
	mapper := astmapper.NewSubquerySpinOffMapper(astmapper.NewSelectorSubquerySpinOffWrapper(), defaultStepFunc, log.NewNopLogger(), stats, false)
	ast, err := promqlext.NewPromQLParser().ParseExpr(expr)
	if err != nil {
		return nil, err
	}

	rewrittenQuery, err := mapper.Map(ctx, ast)
	if err != nil {
		return nil, err
	}

	if stats.SpunOffSubqueries() == 0 {
		return ast, nil
	}

	return rewrittenQuery, nil
}
