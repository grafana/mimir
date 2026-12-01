// SPDX-License-Identifier: AGPL-3.0-only

package rangevectorsplitting_test

import (
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/testutils"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
)

func TestOptimizationPass_StartTimestamps(t *testing.T) {
	enabled, disabled := true, false

	testCases := map[string]struct {
		expr                             string
		useStartTimestamps               *bool
		maximumSupportedQueryPlanVersion planning.QueryPlanVersion
		expectSplit                      bool
	}{
		"rate with start timestamps": {
			expr:                             `rate(some_metric[5h])`,
			useStartTimestamps:               &enabled,
			maximumSupportedQueryPlanVersion: planning.QueryPlanV22,
			expectSplit:                      false,
		},
		"increase with start timestamps": {
			expr:                             `increase(some_metric[5h])`,
			useStartTimestamps:               &enabled,
			maximumSupportedQueryPlanVersion: planning.QueryPlanV22,
			expectSplit:                      false,
		},
		"rate without a start timestamps setting": {
			expr:                             `rate(some_metric[5h])`,
			useStartTimestamps:               nil,
			maximumSupportedQueryPlanVersion: planning.QueryPlanV22,
			expectSplit:                      true,
		},
		"rate with start timestamps disabled": {
			expr:                             `rate(some_metric[5h])`,
			useStartTimestamps:               &disabled,
			maximumSupportedQueryPlanVersion: planning.QueryPlanV22,
			expectSplit:                      true,
		},
		"rate with start timestamps, but queriers don't support them": {
			expr:                             `rate(some_metric[5h])`,
			useStartTimestamps:               &enabled,
			maximumSupportedQueryPlanVersion: planning.QueryPlanV21,
			expectSplit:                      true,
		},
		"function that doesn't read start timestamps": {
			expr:                             `sum_over_time(some_metric[5h])`,
			useStartTimestamps:               &enabled,
			maximumSupportedQueryPlanVersion: planning.QueryPlanV22,
			expectSplit:                      true,
		},
		"rate over a subquery": {
			// Subquery output has no start timestamps, so there are none to lose by splitting.
			expr:                             `rate(some_metric[5h:1m])`,
			useStartTimestamps:               &enabled,
			maximumSupportedQueryPlanVersion: planning.QueryPlanV22,
			expectSplit:                      true,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			planner, err := streamingpromql.NewQueryPlannerWithoutOptimizationPasses(streamingpromql.NewTestEngineOpts(), streamingpromql.NewStaticQueryPlanVersionProvider(testCase.maximumSupportedQueryPlanVersion))
			require.NoError(t, err)
			planner.RegisterQueryPlanOptimizationPass(rangevectorsplitting.NewOptimizationPass(2*time.Hour, true, reg, log.NewNopLogger()))

			timeRange := types.NewInstantQueryTimeRange(timestamp.Time(0).Add(6 * time.Hour))
			p, err := planner.NewQueryPlan(t.Context(), testCase.expr, timeRange, streamingpromql.DefaultLookbackDelta, testCase.useStartTimestamps, false, nil, &streamingpromql.NoopPlanningObserver{})
			require.NoError(t, err)
			require.Equal(t, testCase.expectSplit, containsSplitFunctionCall(p.Root))

			expectedMetrics := ""
			if !testCase.expectSplit {
				expectedMetrics = `
					# HELP cortex_mimir_query_engine_range_vector_splitting_function_nodes_unsplit_total Total number of function nodes inspected by range vector splitting but not split.
					# TYPE cortex_mimir_query_engine_range_vector_splitting_function_nodes_unsplit_total counter
					cortex_mimir_query_engine_range_vector_splitting_function_nodes_unsplit_total{reason="start_timestamps"} 1
				`
			}
			require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expectedMetrics), "cortex_mimir_query_engine_range_vector_splitting_function_nodes_unsplit_total"))
		})
	}
}

// TestQuerySplitting_StartTimestampsLeaveRateUnsplit checks that the planner runs range vector splitting and the start
// timestamps optimization pass in an order that agrees. It is TestQuerySplitting_SkipHistogramBucketsNotApplied with
// start timestamps enabled.
func TestQuerySplitting_StartTimestampsLeaveRateUnsplit(t *testing.T) {
	planner, err := streamingpromql.NewQueryPlanner(defaultSplittingOpts(), streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)

	useStartTimestamps := true
	timeRange := types.NewInstantQueryTimeRange(timestamp.Time(0).Add(6 * time.Hour))
	p, err := planner.NewQueryPlan(t.Context(), `histogram_count(rate(some_metric[5h]))`, timeRange, streamingpromql.DefaultLookbackDelta, &useStartTimestamps, false, nil, &streamingpromql.NoopPlanningObserver{})
	require.NoError(t, err)

	require.Equal(t, testutils.TrimIndent(`
		- FunctionCall: histogram_count(...)
			- FunctionCall: rate(...)
				- MatrixSelector: {__name__="some_metric"}[5h0m0s], skip histogram buckets, return start timestamps
	`), p.String())
	require.Equal(t, planning.QueryPlanV22, p.Version)
}

func containsSplitFunctionCall(node planning.Node) bool {
	if _, ok := node.(*rangevectorsplitting.SplitFunctionCall); ok {
		return true
	}

	for child := range planning.ChildrenIter(node) {
		if containsSplitFunctionCall(child) {
			return true
		}
	}

	return false
}
