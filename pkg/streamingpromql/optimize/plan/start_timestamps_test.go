// SPDX-License-Identifier: AGPL-3.0-only

// Different test package name to break import cycle
package plan_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/compat"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/ast"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/commonsubexpressionelimination"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/planning/core"
	"github.com/grafana/mimir/pkg/streamingpromql/testutils"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
)

const startTimestampsMarker = " (start timestamps)"

func TestStartTimestampsOptimizationPass(t *testing.T) {
	testCases := map[string]struct {
		expr       string
		rangeQuery bool

		// expectedSelectors lists the matrix selectors in the plan by metric name, in plan order, followed by
		// startTimestampsMarker when the selector is marked to collect start timestamps.
		expectedSelectors []string
	}{
		"rate": {
			expr:              `rate(foo[5m])`,
			expectedSelectors: []string{"foo" + startTimestampsMarker},
		},
		"increase": {
			expr:              `increase(foo[5m])`,
			expectedSelectors: []string{"foo" + startTimestampsMarker},
		},
		"irate": {
			expr:              `irate(foo[5m])`,
			expectedSelectors: []string{"foo" + startTimestampsMarker},
		},
		"resets": {
			expr:              `resets(foo[5m])`,
			expectedSelectors: []string{"foo" + startTimestampsMarker},
		},
		"rate in a range query": {
			expr:              `rate(foo[5m])`,
			rangeQuery:        true,
			expectedSelectors: []string{"foo" + startTimestampsMarker},
		},
		"rate below an aggregation": {
			expr:              `sum(rate(foo[5m]))`,
			expectedSelectors: []string{"foo" + startTimestampsMarker},
		},
		"functions that don't read start timestamps": {
			expr:              `avg_over_time(foo[5m]) + delta(bar[5m])`,
			expectedSelectors: []string{"foo", "bar"},
		},
		"rate and a function that doesn't read start timestamps": {
			expr:              `rate(foo[5m]) / avg_over_time(foo[5m])`,
			expectedSelectors: []string{"foo" + startTimestampsMarker, "foo"},
		},
		"rate over a subquery that contains rate": {
			// The outer rate reads a subquery, whose output has no start timestamps, so only the inner selector is marked.
			expr:              `rate(rate(foo[5m])[1h:1m])`,
			expectedSelectors: []string{"foo" + startTimestampsMarker},
		},
		"anchored rate": {
			expr:              `rate(foo[5m] anchored)`,
			expectedSelectors: []string{"foo"},
		},
		"smoothed rate": {
			expr:              `rate(foo[5m] smoothed)`,
			expectedSelectors: []string{"foo"},
		},
		"anchored resets": {
			expr:              `resets(foo[5m] anchored)`,
			expectedSelectors: []string{"foo"},
		},
		"selector created by subquery spin-off": {
			expr:              `rate(__subquery_spinoff__{__query__="foo",__range__="5m0s",__step__="1m0s"}[5m])`,
			expectedSelectors: []string{"__subquery_spinoff__"},
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			planner := newStartTimestampsTestPlanner(t, reg, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())

			timeRange := types.NewInstantQueryTimeRange(time.Now())
			if testCase.rangeQuery {
				timeRange = types.NewRangeQueryTimeRange(time.Now().Add(-time.Hour), time.Now(), time.Minute)
			}

			useStartTimestamps := true
			p, err := planner.NewQueryPlan(t.Context(), testCase.expr, timeRange, streamingpromql.DefaultLookbackDelta, &useStartTimestamps, false, nil, streamingpromql.NoopPlanningObserver{})
			require.NoError(t, err)
			require.Equal(t, testCase.expectedSelectors, describeMatrixSelectors(p.Root))

			marked := 0
			for _, s := range testCase.expectedSelectors {
				if strings.HasSuffix(s, startTimestampsMarker) {
					marked++
				}
			}

			if marked > 0 {
				require.Equal(t, planning.QueryPlanV22, p.Version)
			} else {
				require.Less(t, p.Version, planning.QueryPlanV22)
			}

			expectedMetrics := fmt.Sprintf(`
				# HELP cortex_mimir_query_engine_start_timestamps_selectors_marked_total Total number of range vector selectors marked to collect sample start timestamps.
				# TYPE cortex_mimir_query_engine_start_timestamps_selectors_marked_total counter
				cortex_mimir_query_engine_start_timestamps_selectors_marked_total %d
			`, marked)
			require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expectedMetrics), "cortex_mimir_query_engine_start_timestamps_selectors_marked_total", "cortex_mimir_query_engine_start_timestamps_not_applied_total"))
		})
	}
}

func TestStartTimestampsOptimizationPass_NotApplied(t *testing.T) {
	enabled, disabled := true, false

	testCases := map[string]struct {
		useStartTimestamps               *bool
		maximumSupportedQueryPlanVersion planning.QueryPlanVersion
		expectedNotAppliedMetric         string
	}{
		"query doesn't ask for start timestamps": {
			useStartTimestamps:               nil,
			maximumSupportedQueryPlanVersion: planning.MaximumSupportedQueryPlanVersion,
		},
		"query disables start timestamps": {
			useStartTimestamps:               &disabled,
			maximumSupportedQueryPlanVersion: planning.MaximumSupportedQueryPlanVersion,
		},
		"queriers don't support the plan version": {
			useStartTimestamps:               &enabled,
			maximumSupportedQueryPlanVersion: planning.QueryPlanV21,
			expectedNotAppliedMetric: `
				# HELP cortex_mimir_query_engine_start_timestamps_not_applied_total Total number of queries that asked for sample start timestamps but were planned without them.
				# TYPE cortex_mimir_query_engine_start_timestamps_not_applied_total counter
				cortex_mimir_query_engine_start_timestamps_not_applied_total{reason="plan_version"} 1
			`,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			planner := newStartTimestampsTestPlanner(t, reg, streamingpromql.NewStaticQueryPlanVersionProvider(testCase.maximumSupportedQueryPlanVersion))

			p, err := planner.NewQueryPlan(t.Context(), `rate(foo[5m])`, types.NewInstantQueryTimeRange(time.Now()), streamingpromql.DefaultLookbackDelta, testCase.useStartTimestamps, false, nil, streamingpromql.NoopPlanningObserver{})
			require.NoError(t, err)
			require.Equal(t, []string{"foo"}, describeMatrixSelectors(p.Root))
			require.Less(t, p.Version, planning.QueryPlanV22)

			expectedMetrics := `
				# HELP cortex_mimir_query_engine_start_timestamps_selectors_marked_total Total number of range vector selectors marked to collect sample start timestamps.
				# TYPE cortex_mimir_query_engine_start_timestamps_selectors_marked_total counter
				cortex_mimir_query_engine_start_timestamps_selectors_marked_total 0
			` + testCase.expectedNotAppliedMetric
			require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expectedMetrics), "cortex_mimir_query_engine_start_timestamps_selectors_marked_total", "cortex_mimir_query_engine_start_timestamps_not_applied_total"))
		})
	}
}

func TestStartTimestampsOptimizationPass_StartTimestampFunction(t *testing.T) {
	enabled, disabled := true, false

	testCases := map[string]struct {
		expr               string
		rangeQuery         bool
		useStartTimestamps *bool
		expectedPlan       string
		expectedVersion    planning.QueryPlanVersion
	}{
		"vector selector": {
			expr:               `start_timestamp(foo)`,
			useStartTimestamps: &enabled,
			expectedVersion:    planning.QueryPlanV23,
			expectedPlan: `
				- DeduplicateAndMerge
					- FunctionCall: start_timestamp(...)
						- VectorSelector: {__name__="foo"}, return start timestamps
			`,
		},
		"vector selector with the @ modifier": {
			expr:               `start_timestamp(foo @ 10)`,
			rangeQuery:         true,
			useStartTimestamps: &enabled,
			expectedVersion:    planning.QueryPlanV23,
			expectedPlan: `
				- StepInvariantExpression
					- DeduplicateAndMerge
						- FunctionCall: start_timestamp(...)
							- VectorSelector: {__name__="foo"} @ 10000 (1970-01-01T00:00:10Z), return start timestamps
			`,
		},
		"expression": {
			expr:               `start_timestamp(foo * 1)`,
			useStartTimestamps: &enabled,
			// The replaced call needs no start timestamps, so it can run on any querier that supports no-ops.
			expectedVersion: planning.QueryPlanV10,
			expectedPlan: `
				- DeduplicateAndMerge
					- NoOp
			`,
		},
		"query doesn't ask for start timestamps": {
			expr:               `start_timestamp(foo)`,
			useStartTimestamps: nil,
			// The replaced call needs no start timestamps, so it can run on any querier that supports no-ops.
			expectedVersion: planning.QueryPlanV10,
			expectedPlan: `
				- DeduplicateAndMerge
					- NoOp
			`,
		},
		"query disables start timestamps": {
			expr:               `start_timestamp(foo)`,
			useStartTimestamps: &disabled,
			// The replaced call needs no start timestamps, so it can run on any querier that supports no-ops.
			expectedVersion: planning.QueryPlanV10,
			expectedPlan: `
				- DeduplicateAndMerge
					- NoOp
			`,
		},
		"below an aggregation": {
			expr:               `sum(start_timestamp(foo))`,
			useStartTimestamps: &enabled,
			expectedVersion:    planning.QueryPlanV23,
			expectedPlan: `
				- AggregateExpression: sum
					- DeduplicateAndMerge
						- FunctionCall: start_timestamp(...)
							- VectorSelector: {__name__="foo"}, return start timestamps
			`,
		},
		"vector selector with the smoothed modifier": {
			// The Prometheus engine ignores the smoothed modifier, so the selector must not interpolate between samples.
			expr:               `start_timestamp(foo smoothed)`,
			useStartTimestamps: &enabled,
			expectedVersion:    planning.QueryPlanV23,
			expectedPlan: `
				- DeduplicateAndMerge
					- FunctionCall: start_timestamp(...)
						- VectorSelector: {__name__="foo"}, return start timestamps
			`,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			planner := newStartTimestampsTestPlanner(t, prometheus.NewPedanticRegistry(), streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())

			timeRange := types.NewInstantQueryTimeRange(time.Unix(10, 0))
			if testCase.rangeQuery {
				timeRange = types.NewRangeQueryTimeRange(time.Unix(0, 0), time.Unix(20, 0), 10*time.Second)
			}

			p, err := planner.NewQueryPlan(t.Context(), testCase.expr, timeRange, streamingpromql.DefaultLookbackDelta, testCase.useStartTimestamps, false, nil, streamingpromql.NoopPlanningObserver{})
			require.NoError(t, err)
			require.Equal(t, testutils.TrimIndent(testCase.expectedPlan), p.String())
			require.Equal(t, testCase.expectedVersion, p.Version)
		})
	}
}

func TestStartTimestampsOptimizationPass_StartTimestampFunctionWithOlderQueriers(t *testing.T) {
	enabled, disabled := true, false

	testCases := map[string]struct {
		useStartTimestamps               *bool
		maximumSupportedQueryPlanVersion planning.QueryPlanVersion
		expectNotSupported               bool
	}{
		"query asks for start timestamps, queriers support start timestamps on range vector selectors only": {
			useStartTimestamps:               &enabled,
			maximumSupportedQueryPlanVersion: planning.QueryPlanV22,
			expectNotSupported:               true,
		},
		"query asks for start timestamps, queriers don't support start timestamps": {
			useStartTimestamps:               &enabled,
			maximumSupportedQueryPlanVersion: planning.QueryPlanV21,
			expectNotSupported:               true,
		},
		"query doesn't ask for start timestamps": {
			useStartTimestamps:               nil,
			maximumSupportedQueryPlanVersion: planning.QueryPlanV21,
		},
		"query disables start timestamps": {
			useStartTimestamps:               &disabled,
			maximumSupportedQueryPlanVersion: planning.QueryPlanV21,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			planner := newStartTimestampsTestPlanner(t, prometheus.NewPedanticRegistry(), streamingpromql.NewStaticQueryPlanVersionProvider(testCase.maximumSupportedQueryPlanVersion))

			p, err := planner.NewQueryPlan(t.Context(), `start_timestamp(foo)`, types.NewInstantQueryTimeRange(time.Unix(10, 0)), streamingpromql.DefaultLookbackDelta, testCase.useStartTimestamps, false, nil, streamingpromql.NoopPlanningObserver{})

			if testCase.expectNotSupported {
				// Returning an empty result would be wrong, so the query must fall back to Prometheus' engine,
				// which supports start timestamps.
				require.ErrorIs(t, err, compat.NotSupportedError{})
				return
			}

			require.NoError(t, err)
			require.Equal(t, testutils.TrimIndent(`
				- DeduplicateAndMerge
					- NoOp
			`), p.String())
		})
	}
}

func TestStartTimestampsOptimizationPass_CommonSubexpressionElimination(t *testing.T) {
	opts := streamingpromql.NewTestEngineOpts()
	planner, err := streamingpromql.NewQueryPlannerWithoutOptimizationPasses(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	planner.RegisterASTOptimizationPass(&ast.SortLabelsAndMatchers{})
	planner.RegisterQueryPlanOptimizationPass(plan.NewSkipHistogramDecodingOptimizationPass())
	planner.RegisterQueryPlanOptimizationPass(plan.NewStartTimestampsOptimizationPass(nil))
	planner.RegisterQueryPlanOptimizationPass(commonsubexpressionelimination.NewOptimizationPass(true, true, nil, opts.Logger))

	useStartTimestamps := true
	timeRange := types.NewInstantQueryTimeRange(time.Now())

	t.Run("selector shared by functions that read start timestamps", func(t *testing.T) {
		p, err := planner.NewQueryPlan(t.Context(), `rate(foo[5m]) + increase(foo[5m]) + rate(foo[5m])`, timeRange, streamingpromql.DefaultLookbackDelta, &useStartTimestamps, false, nil, streamingpromql.NoopPlanningObserver{})
		require.NoError(t, err)

		expectedPlan := `
			- BinaryExpression: LHS + RHS
				- LHS: BinaryExpression: LHS + RHS
					- LHS: ref#2 Duplicate
						- DeduplicateAndMerge
							- FunctionCall: rate(...)
								- ref#1 Duplicate
									- MatrixSelector: {__name__="foo"}[5m0s], return start timestamps
					- RHS: DeduplicateAndMerge
						- FunctionCall: increase(...)
							- ref#1 Duplicate ...
				- RHS: ref#2 Duplicate ...
		`
		require.Equal(t, testutils.TrimIndent(expectedPlan), p.String())
	})

	t.Run("selector shared with a function that doesn't read start timestamps", func(t *testing.T) {
		// The shared selector collects start timestamps once for both consumers.
		p, err := planner.NewQueryPlan(t.Context(), `rate(foo[5m]) / avg_over_time(foo[5m])`, timeRange, streamingpromql.DefaultLookbackDelta, &useStartTimestamps, false, nil, streamingpromql.NoopPlanningObserver{})
		require.NoError(t, err)
		require.Equal(t, []string{"foo" + startTimestampsMarker}, describeMatrixSelectors(p.Root))
	})
}

func newStartTimestampsTestPlanner(t *testing.T, reg prometheus.Registerer, versionProvider streamingpromql.QueryPlanVersionProvider) *streamingpromql.QueryPlanner {
	planner, err := streamingpromql.NewQueryPlannerWithoutOptimizationPasses(streamingpromql.NewTestEngineOpts(), versionProvider)
	require.NoError(t, err)
	planner.RegisterQueryPlanOptimizationPass(plan.NewStartTimestampsOptimizationPass(reg))
	return planner
}

// describeMatrixSelectors returns the metric name of each distinct matrix selector in the plan below root, in plan
// order, followed by startTimestampsMarker if the selector is marked to collect start timestamps.
func describeMatrixSelectors(root planning.Node) []string {
	var seen []*core.MatrixSelector
	var descriptions []string

	var visit func(node planning.Node)
	visit = func(node planning.Node) {
		if ms, ok := node.(*core.MatrixSelector); ok {
			if slices.Contains(seen, ms) {
				// Common subexpression elimination shares one selector between several consumers.
				return
			}
			seen = append(seen, ms)

			description := ""
			for _, m := range ms.Matchers {
				if m.Name == model.MetricNameLabel {
					description = m.Value
				}
			}
			if ms.ReturnStartTimestamps {
				description += startTimestampsMarker
			}
			descriptions = append(descriptions, description)
			return
		}

		for child := range planning.ChildrenIter(node) {
			visit(child)
		}
	}

	visit(root)
	return descriptions
}
