// SPDX-License-Identifier: AGPL-3.0-only

package remoteexec_test

import (
	"context"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/user"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/frontend/querymiddleware/astmapper"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/functions"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/commonsubexpressionelimination"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/remoteexec"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/planning/core"
	"github.com/grafana/mimir/pkg/streamingpromql/testutils"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/promqlext"
)

func TestOptimizationPass(t *testing.T) {
	testCases := map[string]struct {
		expr                                         string
		useInstantQuery                              bool
		expectedPlan                                 string
		expectedPlanWithMultiNodeRemoteExec          string
		expectedPlanWithMiddlewareSharding           string
		expectedPlanWithSplittingAndCachingInsideMQE string
	}{
		"string expression": {
			expr:            `"the string"`,
			useInstantQuery: true,
			expectedPlan: `
				- StringLiteral: "the string"
			`,
		},
		"scalar expression without selectors": {
			expr: `123`,
			expectedPlan: `
				- NumberLiteral: 123
			`,
		},
		"scalar expression with selector": {
			expr: `scalar(my_metric)`,
			expectedPlan: `
				- RemoteExecutionConsumer: node 0
					- RemoteExecutionGroup
						- node 0: FunctionCall: scalar(...)
							- VectorSelector: {__name__="my_metric"}
			`,
		},
		"range vector expression": {
			expr:            `my_metric[5m]`,
			useInstantQuery: true,
			expectedPlan: `
				- RemoteExecutionConsumer: node 0
					- RemoteExecutionGroup
						- node 0: MatrixSelector: {__name__="my_metric"}[5m0s]
			`,
		},
		"unshardable instant vector expression run as range query": {
			expr: "my_metric",
			expectedPlan: `
				- RemoteExecutionConsumer: node 0
					- RemoteExecutionGroup
						- node 0: VectorSelector: {__name__="my_metric"}
			`,
			expectedPlanWithSplittingAndCachingInsideMQE: `
				- TimeRangeSplit: interval 24h0m0s
					- Cache: split interval 24h0m0s
						- RemoteExecutionConsumer: node 0
							- RemoteExecutionGroup: eager load
								- node 0: VectorSelector: {__name__="my_metric"}
			`,
		},
		"unshardable instant vector expression run as instant query": {
			expr:            "my_metric",
			useInstantQuery: true,
			expectedPlan: `
				- RemoteExecutionConsumer: node 0
					- RemoteExecutionGroup
						- node 0: VectorSelector: {__name__="my_metric"}
			`,
		},
		"unshardable instant vector expression with a function call with multiple arguments": {
			expr: "clamp(my_metric, 0, 1)",
			expectedPlan: `
				- RemoteExecutionConsumer: node 0
					- RemoteExecutionGroup
						- node 0: DeduplicateAndMerge
							- FunctionCall: clamp(...)
								- param 0: VectorSelector: {__name__="my_metric"}
								- param 1: NumberLiteral: 0
								- param 2: NumberLiteral: 1
			`,
			expectedPlanWithSplittingAndCachingInsideMQE: `
				- TimeRangeSplit: interval 24h0m0s
					- Cache: split interval 24h0m0s
						- RemoteExecutionConsumer: node 0
							- RemoteExecutionGroup: eager load
								- node 0: DeduplicateAndMerge
									- FunctionCall: clamp(...)
										- param 0: VectorSelector: {__name__="my_metric"}
										- param 1: NumberLiteral: 0
										- param 2: NumberLiteral: 1
			`,
		},
		"unshardable instant vector expression with an aggregation with multiple arguments": {
			expr: "quantile(0.5, my_metric)",
			expectedPlan: `
				- RemoteExecutionConsumer: node 0
					- RemoteExecutionGroup
						- node 0: AggregateExpression: quantile
							- expression: VectorSelector: {__name__="my_metric"}
							- parameter: NumberLiteral: 0.5
			`,
			expectedPlanWithSplittingAndCachingInsideMQE: `
				- TimeRangeSplit: interval 24h0m0s
					- Cache: split interval 24h0m0s
						- RemoteExecutionConsumer: node 0
							- RemoteExecutionGroup: eager load
								- node 0: AggregateExpression: quantile
									- expression: VectorSelector: {__name__="my_metric"}
									- parameter: NumberLiteral: 0.5
			`,
		},
		// Use count for sharding tests across plan versions. Sharded sum and
		// avg require V22, while these cases exercise V2 and V3 placement.
		"shardable instant vector expression": {
			expr: `count(my_metric)`,
			expectedPlan: `
				- AggregateExpression: sum
					- FunctionCall: __sharded_concat__(...)
						- param 0: RemoteExecutionConsumer: node 0
							- RemoteExecutionGroup: eager load
								- node 0: AggregateExpression: count
									- VectorSelector: {__query_shard__="1_of_2", __name__="my_metric"}
						- param 1: RemoteExecutionConsumer: node 0
							- RemoteExecutionGroup: eager load
								- node 0: AggregateExpression: count
									- VectorSelector: {__query_shard__="2_of_2", __name__="my_metric"}
			`,

			// Query-frontends use a query engine instance when evaluating sharded queries, and again when evaluating the individual legs.
			// If we're using middleware sharding, we don't want to apply remote execution to the sharded queries, only to the individual legs.
			// So we need to leave the query plan unchanged and allow it to fall through to the special
			// sharding Queryable used in the query-frontend, which will then make the requests to queriers itself.
			expectedPlanWithMiddlewareSharding: `
				- AggregateExpression: sum
					- VectorSelector: {__queries__="{\"Concat\":[{\"Expr\":\"count(my_metric{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"count(my_metric{__query_shard__=\\\"2_of_2\\\"})\"}]}", __name__="__embedded_queries__"}
			`,

			expectedPlanWithSplittingAndCachingInsideMQE: `
				- TimeRangeSplit: interval 24h0m0s
					- Cache: split interval 24h0m0s
						- AggregateExpression: sum
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: count
											- VectorSelector: {__query_shard__="1_of_2", __name__="my_metric"}
								- param 1: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: count
											- VectorSelector: {__query_shard__="2_of_2", __name__="my_metric"}
					`,
		},
		"multiple shardable expressions": {
			expr: `count(my_metric) + count(my_other_metric)`,
			expectedPlan: `
				- BinaryExpression: LHS + RHS
					- LHS: AggregateExpression: sum
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: count
										- VectorSelector: {__query_shard__="1_of_2", __name__="my_metric"}
							- param 1: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: count
										- VectorSelector: {__query_shard__="2_of_2", __name__="my_metric"}
					- RHS: AggregateExpression: sum
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: count
										- VectorSelector: {__query_shard__="1_of_2", __name__="my_other_metric"}
							- param 1: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: count
										- VectorSelector: {__query_shard__="2_of_2", __name__="my_other_metric"}
			`,

			expectedPlanWithMiddlewareSharding: `
				- BinaryExpression: LHS + RHS
					- LHS: AggregateExpression: sum
						- VectorSelector: {__queries__="{\"Concat\":[{\"Expr\":\"count(my_metric{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"count(my_metric{__query_shard__=\\\"2_of_2\\\"})\"}]}", __name__="__embedded_queries__"}
					- RHS: AggregateExpression: sum
						- VectorSelector: {__queries__="{\"Concat\":[{\"Expr\":\"count(my_other_metric{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"count(my_other_metric{__query_shard__=\\\"2_of_2\\\"})\"}]}", __name__="__embedded_queries__"}
			`,

			expectedPlanWithSplittingAndCachingInsideMQE: `
				- TimeRangeSplit: interval 24h0m0s
					- Cache: split interval 24h0m0s
						- BinaryExpression: LHS + RHS
							- LHS: AggregateExpression: sum
								- FunctionCall: __sharded_concat__(...)
									- param 0: RemoteExecutionConsumer: node 0
										- RemoteExecutionGroup: eager load
											- node 0: AggregateExpression: count
												- VectorSelector: {__query_shard__="1_of_2", __name__="my_metric"}
									- param 1: RemoteExecutionConsumer: node 0
										- RemoteExecutionGroup: eager load
											- node 0: AggregateExpression: count
												- VectorSelector: {__query_shard__="2_of_2", __name__="my_metric"}
							- RHS: AggregateExpression: sum
								- FunctionCall: __sharded_concat__(...)
									- param 0: RemoteExecutionConsumer: node 0
										- RemoteExecutionGroup: eager load
											- node 0: AggregateExpression: count
												- VectorSelector: {__query_shard__="1_of_2", __name__="my_other_metric"}
									- param 1: RemoteExecutionConsumer: node 0
										- RemoteExecutionGroup: eager load
											- node 0: AggregateExpression: count
												- VectorSelector: {__query_shard__="2_of_2", __name__="my_other_metric"}
			`,
		},
		"subquery with spin-off": {
			expr: `sum_over_time(sum(my_metric)[6h:5m])`,
			// Similar to the sharding case above, we only want to apply remote execution to the individual legs, not the
			// overall query containing a subquery.
			expectedPlan: `
				- DeduplicateAndMerge
					- FunctionCall: sum_over_time(...)
						- MatrixSelector: {__query__="sum(my_metric)", __range__="6h0m0s", __step__="5m0s", __name__="__subquery_spinoff__"}[6h0m0s]
			`,

			expectedPlanWithSplittingAndCachingInsideMQE: `
				- TimeRangeSplit: interval 24h0m0s
					- Cache: split interval 24h0m0s
						- DeduplicateAndMerge
							- FunctionCall: sum_over_time(...)
								- MatrixSelector: {__query__="sum(my_metric)", __range__="6h0m0s", __step__="5m0s", __name__="__subquery_spinoff__"}[6h0m0s]
			`,
		},
		"expression with common sharded subexpression": {
			expr: `count(foo) + count(foo)`,
			expectedPlan: `
				- BinaryExpression: LHS + RHS
					- LHS: ref#1 Duplicate
						- AggregateExpression: sum
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: count
											- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
								- param 1: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: count
											- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
					- RHS: ref#1 Duplicate ...
			`,
			expectedPlanWithMiddlewareSharding: `
				- BinaryExpression: LHS + RHS
					- LHS: ref#1 Duplicate
						- AggregateExpression: sum
							- VectorSelector: {__queries__="{\"Concat\":[{\"Expr\":\"count(foo{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"count(foo{__query_shard__=\\\"2_of_2\\\"})\"}]}", __name__="__embedded_queries__"}
					- RHS: ref#1 Duplicate ...
			`,

			expectedPlanWithSplittingAndCachingInsideMQE: `
				- TimeRangeSplit: interval 24h0m0s
					- Cache: split interval 24h0m0s
						- BinaryExpression: LHS + RHS
							- LHS: ref#1 Duplicate
								- AggregateExpression: sum
									- FunctionCall: __sharded_concat__(...)
										- param 0: RemoteExecutionConsumer: node 0
											- RemoteExecutionGroup: eager load
												- node 0: AggregateExpression: count
													- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
										- param 1: RemoteExecutionConsumer: node 0
											- RemoteExecutionGroup: eager load
												- node 0: AggregateExpression: count
													- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
							- RHS: ref#1 Duplicate ...
			`,
		},
		"expression with common subexpression that is not sharded": {
			expr: `foo + foo`,
			expectedPlan: `
				- RemoteExecutionConsumer: node 0
					- RemoteExecutionGroup
						- node 0: BinaryExpression: LHS + RHS
							- LHS: ref#1 Duplicate
								- VectorSelector: {__name__="foo"}
							- RHS: ref#1 Duplicate ...
			`,

			expectedPlanWithSplittingAndCachingInsideMQE: `
				- TimeRangeSplit: interval 24h0m0s
					- Cache: split interval 24h0m0s
						- RemoteExecutionConsumer: node 0
							- RemoteExecutionGroup: eager load
								- node 0: BinaryExpression: LHS + RHS
									- LHS: ref#1 Duplicate
										- VectorSelector: {__name__="foo"}
									- RHS: ref#1 Duplicate ...
			`,
		},
		"expression with common instant vector selector but aggregation is different": {
			expr: `count(foo) + max(foo)`,
			expectedPlan: `
				- BinaryExpression: LHS + RHS
					- LHS: AggregateExpression: sum
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: count
										- ref#1 Duplicate
											- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
							- param 1: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: count
										- ref#2 Duplicate
											- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
					- RHS: AggregateExpression: max
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: max
										- ref#1 Duplicate ...
							- param 1: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: max
										- ref#2 Duplicate ...
			`,
			expectedPlanWithMultiNodeRemoteExec: `
				- BinaryExpression: LHS + RHS
					- LHS: AggregateExpression: sum
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 0
								- ref#3 RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: count
										- ref#1 Duplicate
											- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
									- node 1: AggregateExpression: max
										- ref#1 Duplicate ...
							- param 1: RemoteExecutionConsumer: node 0
								- ref#4 RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: count
										- ref#2 Duplicate
											- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
									- node 1: AggregateExpression: max
										- ref#2 Duplicate ...
					- RHS: AggregateExpression: max
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 1
								- ref#3 RemoteExecutionGroup ...
							- param 1: RemoteExecutionConsumer: node 1
								- ref#4 RemoteExecutionGroup ...
			`,
			expectedPlanWithMiddlewareSharding: `
				- BinaryExpression: LHS + RHS
					- LHS: AggregateExpression: sum
						- VectorSelector: {__queries__="{\"Concat\":[{\"Expr\":\"count(foo{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"count(foo{__query_shard__=\\\"2_of_2\\\"})\"}]}", __name__="__embedded_queries__"}
					- RHS: AggregateExpression: max
						- VectorSelector: {__queries__="{\"Concat\":[{\"Expr\":\"max(foo{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"max(foo{__query_shard__=\\\"2_of_2\\\"})\"}]}", __name__="__embedded_queries__"}
			`,
			expectedPlanWithSplittingAndCachingInsideMQE: `
				- TimeRangeSplit: interval 24h0m0s
					- Cache: split interval 24h0m0s
						- BinaryExpression: LHS + RHS
							- LHS: AggregateExpression: sum
								- FunctionCall: __sharded_concat__(...)
									- param 0: RemoteExecutionConsumer: node 0
										- ref#3 RemoteExecutionGroup: eager load
											- node 0: AggregateExpression: count
												- ref#1 Duplicate
													- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
											- node 1: AggregateExpression: max
												- ref#1 Duplicate ...
									- param 1: RemoteExecutionConsumer: node 0
										- ref#4 RemoteExecutionGroup: eager load
											- node 0: AggregateExpression: count
												- ref#2 Duplicate
													- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
											- node 1: AggregateExpression: max
												- ref#2 Duplicate ...
							- RHS: AggregateExpression: max
								- FunctionCall: __sharded_concat__(...)
									- param 0: RemoteExecutionConsumer: node 1
										- ref#3 RemoteExecutionGroup ...
									- param 1: RemoteExecutionConsumer: node 1
										- ref#4 RemoteExecutionGroup ...
			`,
		},
		"expression with common instant vector selectors and some common aggregations": {
			expr: `count(foo) + max(foo) + count(foo)`,
			expectedPlan: `
				- BinaryExpression: LHS + RHS
					- LHS: BinaryExpression: LHS + RHS
						- LHS: ref#3 Duplicate
							- AggregateExpression: sum
								- FunctionCall: __sharded_concat__(...)
									- param 0: RemoteExecutionConsumer: node 0
										- RemoteExecutionGroup: eager load
											- node 0: AggregateExpression: count
												- ref#1 Duplicate
													- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
									- param 1: RemoteExecutionConsumer: node 0
										- RemoteExecutionGroup: eager load
											- node 0: AggregateExpression: count
												- ref#2 Duplicate
													- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
						- RHS: AggregateExpression: max
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: max
											- ref#1 Duplicate ...
								- param 1: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: max
											- ref#2 Duplicate ...
					- RHS: ref#3 Duplicate ...
			`,
			expectedPlanWithMultiNodeRemoteExec: `
				- BinaryExpression: LHS + RHS
					- LHS: BinaryExpression: LHS + RHS
						- LHS: ref#5 Duplicate
							- AggregateExpression: sum
								- FunctionCall: __sharded_concat__(...)
									- param 0: RemoteExecutionConsumer: node 0
										- ref#3 RemoteExecutionGroup: eager load
											- node 0: AggregateExpression: count
												- ref#1 Duplicate
													- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
											- node 1: AggregateExpression: max
												- ref#1 Duplicate ...
									- param 1: RemoteExecutionConsumer: node 0
										- ref#4 RemoteExecutionGroup: eager load
											- node 0: AggregateExpression: count
												- ref#2 Duplicate
													- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
											- node 1: AggregateExpression: max
												- ref#2 Duplicate ...
						- RHS: AggregateExpression: max
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 1
									- ref#3 RemoteExecutionGroup ...
								- param 1: RemoteExecutionConsumer: node 1
									- ref#4 RemoteExecutionGroup ...
					- RHS: ref#5 Duplicate ...
			`,
			expectedPlanWithMiddlewareSharding: `
				- BinaryExpression: LHS + RHS
					- LHS: BinaryExpression: LHS + RHS
						- LHS: ref#1 Duplicate
							- AggregateExpression: sum
								- VectorSelector: {__queries__="{\"Concat\":[{\"Expr\":\"count(foo{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"count(foo{__query_shard__=\\\"2_of_2\\\"})\"}]}", __name__="__embedded_queries__"}
						- RHS: AggregateExpression: max
							- VectorSelector: {__queries__="{\"Concat\":[{\"Expr\":\"max(foo{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"max(foo{__query_shard__=\\\"2_of_2\\\"})\"}]}", __name__="__embedded_queries__"}
					- RHS: ref#1 Duplicate ...
			`,
			expectedPlanWithSplittingAndCachingInsideMQE: `
				- TimeRangeSplit: interval 24h0m0s
					- Cache: split interval 24h0m0s
						- BinaryExpression: LHS + RHS
							- LHS: BinaryExpression: LHS + RHS
								- LHS: ref#5 Duplicate
									- AggregateExpression: sum
										- FunctionCall: __sharded_concat__(...)
											- param 0: RemoteExecutionConsumer: node 0
												- ref#3 RemoteExecutionGroup: eager load
													- node 0: AggregateExpression: count
														- ref#1 Duplicate
															- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
													- node 1: AggregateExpression: max
														- ref#1 Duplicate ...
											- param 1: RemoteExecutionConsumer: node 0
												- ref#4 RemoteExecutionGroup: eager load
													- node 0: AggregateExpression: count
														- ref#2 Duplicate
															- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
													- node 1: AggregateExpression: max
														- ref#2 Duplicate ...
								- RHS: AggregateExpression: max
									- FunctionCall: __sharded_concat__(...)
										- param 0: RemoteExecutionConsumer: node 1
											- ref#3 RemoteExecutionGroup ...
										- param 1: RemoteExecutionConsumer: node 1
											- ref#4 RemoteExecutionGroup ...
							- RHS: ref#5 Duplicate ...
				`,
		},
		"expression with multiple common instant vector selectors": {
			expr: `(count(foo) + max(foo)) * (count(bar) - min(bar))`,
			expectedPlan: `
				- BinaryExpression: LHS * RHS
					- LHS: BinaryExpression: LHS + RHS
						- LHS: AggregateExpression: sum
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: count
											- ref#1 Duplicate
												- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
								- param 1: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: count
											- ref#2 Duplicate
												- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
						- RHS: AggregateExpression: max
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: max
											- ref#1 Duplicate ...
								- param 1: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: max
											- ref#2 Duplicate ...
					- RHS: BinaryExpression: LHS - RHS
						- LHS: AggregateExpression: sum
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: count
											- ref#3 Duplicate
												- VectorSelector: {__query_shard__="1_of_2", __name__="bar"}
								- param 1: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: count
											- ref#4 Duplicate
												- VectorSelector: {__query_shard__="2_of_2", __name__="bar"}
						- RHS: AggregateExpression: min
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: min
											- ref#3 Duplicate ...
								- param 1: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: min
											- ref#4 Duplicate ...
			`,
			expectedPlanWithMultiNodeRemoteExec: `
				- BinaryExpression: LHS * RHS
					- LHS: BinaryExpression: LHS + RHS
						- LHS: AggregateExpression: sum
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 0
									- ref#3 RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: count
											- ref#1 Duplicate
												- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
										- node 1: AggregateExpression: max
											- ref#1 Duplicate ...
								- param 1: RemoteExecutionConsumer: node 0
									- ref#4 RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: count
											- ref#2 Duplicate
												- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
										- node 1: AggregateExpression: max
											- ref#2 Duplicate ...
						- RHS: AggregateExpression: max
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 1
									- ref#3 RemoteExecutionGroup ...
								- param 1: RemoteExecutionConsumer: node 1
									- ref#4 RemoteExecutionGroup ...
					- RHS: BinaryExpression: LHS - RHS
						- LHS: AggregateExpression: sum
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 0
									- ref#7 RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: count
											- ref#5 Duplicate
												- VectorSelector: {__query_shard__="1_of_2", __name__="bar"}
										- node 1: AggregateExpression: min
											- ref#5 Duplicate ...
								- param 1: RemoteExecutionConsumer: node 0
									- ref#8 RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: count
											- ref#6 Duplicate
												- VectorSelector: {__query_shard__="2_of_2", __name__="bar"}
										- node 1: AggregateExpression: min
											- ref#6 Duplicate ...
						- RHS: AggregateExpression: min
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 1
									- ref#7 RemoteExecutionGroup ...
								- param 1: RemoteExecutionConsumer: node 1
									- ref#8 RemoteExecutionGroup ...
			`,
			expectedPlanWithMiddlewareSharding: `
				- BinaryExpression: LHS * RHS
					- LHS: BinaryExpression: LHS + RHS
						- LHS: AggregateExpression: sum
							- VectorSelector: {__queries__="{\"Concat\":[{\"Expr\":\"count(foo{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"count(foo{__query_shard__=\\\"2_of_2\\\"})\"}]}", __name__="__embedded_queries__"}
						- RHS: AggregateExpression: max
							- VectorSelector: {__queries__="{\"Concat\":[{\"Expr\":\"max(foo{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"max(foo{__query_shard__=\\\"2_of_2\\\"})\"}]}", __name__="__embedded_queries__"}
					- RHS: BinaryExpression: LHS - RHS
						- LHS: AggregateExpression: sum
							- VectorSelector: {__queries__="{\"Concat\":[{\"Expr\":\"count(bar{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"count(bar{__query_shard__=\\\"2_of_2\\\"})\"}]}", __name__="__embedded_queries__"}
						- RHS: AggregateExpression: min
							- VectorSelector: {__queries__="{\"Concat\":[{\"Expr\":\"min(bar{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"min(bar{__query_shard__=\\\"2_of_2\\\"})\"}]}", __name__="__embedded_queries__"}
			`,
			expectedPlanWithSplittingAndCachingInsideMQE: `
				- TimeRangeSplit: interval 24h0m0s
					- Cache: split interval 24h0m0s
						- BinaryExpression: LHS * RHS
							- LHS: BinaryExpression: LHS + RHS
								- LHS: AggregateExpression: sum
									- FunctionCall: __sharded_concat__(...)
										- param 0: RemoteExecutionConsumer: node 0
											- ref#3 RemoteExecutionGroup: eager load
												- node 0: AggregateExpression: count
													- ref#1 Duplicate
														- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
												- node 1: AggregateExpression: max
													- ref#1 Duplicate ...
										- param 1: RemoteExecutionConsumer: node 0
											- ref#4 RemoteExecutionGroup: eager load
												- node 0: AggregateExpression: count
													- ref#2 Duplicate
														- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
												- node 1: AggregateExpression: max
													- ref#2 Duplicate ...
								- RHS: AggregateExpression: max
									- FunctionCall: __sharded_concat__(...)
										- param 0: RemoteExecutionConsumer: node 1
											- ref#3 RemoteExecutionGroup ...
										- param 1: RemoteExecutionConsumer: node 1
											- ref#4 RemoteExecutionGroup ...
							- RHS: BinaryExpression: LHS - RHS
								- LHS: AggregateExpression: sum
									- FunctionCall: __sharded_concat__(...)
										- param 0: RemoteExecutionConsumer: node 0
											- ref#7 RemoteExecutionGroup: eager load
												- node 0: AggregateExpression: count
													- ref#5 Duplicate
														- VectorSelector: {__query_shard__="1_of_2", __name__="bar"}
												- node 1: AggregateExpression: min
													- ref#5 Duplicate ...
										- param 1: RemoteExecutionConsumer: node 0
											- ref#8 RemoteExecutionGroup: eager load
												- node 0: AggregateExpression: count
													- ref#6 Duplicate
														- VectorSelector: {__query_shard__="2_of_2", __name__="bar"}
												- node 1: AggregateExpression: min
													- ref#6 Duplicate ...
								- RHS: AggregateExpression: min
									- FunctionCall: __sharded_concat__(...)
										- param 0: RemoteExecutionConsumer: node 1
											- ref#7 RemoteExecutionGroup ...
										- param 1: RemoteExecutionConsumer: node 1
											- ref#8 RemoteExecutionGroup ...
			`,
		},
		"expression with common range vector selector but aggregation is different": {
			expr: `count(rate(foo[5m])) + max(rate(foo[5m]))`,
			expectedPlan: `
				- BinaryExpression: LHS + RHS
					- LHS: AggregateExpression: sum
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: count
										- ref#1 Duplicate
											- DeduplicateAndMerge
												- FunctionCall: rate(...)
													- MatrixSelector: {__query_shard__="1_of_2", __name__="foo"}[5m0s]
							- param 1: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: count
										- ref#2 Duplicate
											- DeduplicateAndMerge
												- FunctionCall: rate(...)
													- MatrixSelector: {__query_shard__="2_of_2", __name__="foo"}[5m0s]
					- RHS: AggregateExpression: max
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: max
										- ref#1 Duplicate ...
							- param 1: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: max
										- ref#2 Duplicate ...
			`,
			expectedPlanWithMultiNodeRemoteExec: `
				- BinaryExpression: LHS + RHS
					- LHS: AggregateExpression: sum
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 0
								- ref#3 RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: count
										- ref#1 Duplicate
											- DeduplicateAndMerge
												- FunctionCall: rate(...)
													- MatrixSelector: {__query_shard__="1_of_2", __name__="foo"}[5m0s]
									- node 1: AggregateExpression: max
										- ref#1 Duplicate ...
							- param 1: RemoteExecutionConsumer: node 0
								- ref#4 RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: count
										- ref#2 Duplicate
											- DeduplicateAndMerge
												- FunctionCall: rate(...)
													- MatrixSelector: {__query_shard__="2_of_2", __name__="foo"}[5m0s]
									- node 1: AggregateExpression: max
										- ref#2 Duplicate ...
					- RHS: AggregateExpression: max
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 1
								- ref#3 RemoteExecutionGroup ...
							- param 1: RemoteExecutionConsumer: node 1
								- ref#4 RemoteExecutionGroup ...
			`,
			expectedPlanWithMiddlewareSharding: `
				- BinaryExpression: LHS + RHS
					- LHS: AggregateExpression: sum
						- VectorSelector: {__queries__="{\"Concat\":[{\"Expr\":\"count(rate(foo{__query_shard__=\\\"1_of_2\\\"}[5m]))\"},{\"Expr\":\"count(rate(foo{__query_shard__=\\\"2_of_2\\\"}[5m]))\"}]}", __name__="__embedded_queries__"}
					- RHS: AggregateExpression: max
						- VectorSelector: {__queries__="{\"Concat\":[{\"Expr\":\"max(rate(foo{__query_shard__=\\\"1_of_2\\\"}[5m]))\"},{\"Expr\":\"max(rate(foo{__query_shard__=\\\"2_of_2\\\"}[5m]))\"}]}", __name__="__embedded_queries__"}
			`,
			expectedPlanWithSplittingAndCachingInsideMQE: `
				- TimeRangeSplit: interval 24h0m0s
					- Cache: split interval 24h0m0s
						- BinaryExpression: LHS + RHS
							- LHS: AggregateExpression: sum
								- FunctionCall: __sharded_concat__(...)
									- param 0: RemoteExecutionConsumer: node 0
										- ref#3 RemoteExecutionGroup: eager load
											- node 0: AggregateExpression: count
												- ref#1 Duplicate
													- DeduplicateAndMerge
														- FunctionCall: rate(...)
															- MatrixSelector: {__query_shard__="1_of_2", __name__="foo"}[5m0s]
											- node 1: AggregateExpression: max
												- ref#1 Duplicate ...
									- param 1: RemoteExecutionConsumer: node 0
										- ref#4 RemoteExecutionGroup: eager load
											- node 0: AggregateExpression: count
												- ref#2 Duplicate
													- DeduplicateAndMerge
														- FunctionCall: rate(...)
															- MatrixSelector: {__query_shard__="2_of_2", __name__="foo"}[5m0s]
											- node 1: AggregateExpression: max
												- ref#2 Duplicate ...
							- RHS: AggregateExpression: max
								- FunctionCall: __sharded_concat__(...)
									- param 0: RemoteExecutionConsumer: node 1
										- ref#3 RemoteExecutionGroup ...
									- param 1: RemoteExecutionConsumer: node 1
										- ref#4 RemoteExecutionGroup ...
			`,
		},
		"instant vector expression not eligible for caching": {
			expr: "my_metric offset -5m", // Expressions with negative offsets are not eligible for caching, so the plan will only have a split node and no cache node.
			expectedPlan: `
				- RemoteExecutionConsumer: node 0
					- RemoteExecutionGroup
						- node 0: VectorSelector: {__name__="my_metric"} offset -5m0s
			`,
			expectedPlanWithSplittingAndCachingInsideMQE: `
				- TimeRangeSplit: interval 24h0m0s
					- RemoteExecutionConsumer: node 0
						- RemoteExecutionGroup: eager load
							- node 0: VectorSelector: {__name__="my_metric"} offset -5m0s
			`,
		},
	}

	ctx := user.InjectOrgID(context.Background(), "tenant-1")
	observer := streamingpromql.NoopPlanningObserver{}

	runTestCase := func(t *testing.T, expr string, useInstantQuery bool, expected string, enableMiddlewareSharding bool, enableSplittingAndCachingInsideMQE bool, supportedQueryPlanVersion planning.QueryPlanVersion) {
		opts := streamingpromql.NewTestEngineOpts()
		planner, err := streamingpromql.NewQueryPlannerWithoutOptimizationPasses(opts, streamingpromql.NewStaticQueryPlanVersionProvider(supportedQueryPlanVersion))
		require.NoError(t, err)

		if enableMiddlewareSharding {
			// Rewrite the query in a shardable form.
			expr, err = rewriteForQuerySharding(ctx, expr)
			require.NoError(t, err)
		} else {
			planner.RegisterASTOptimizationPass(sharding.NewOptimizationPass(&mockLimits{}, 0, nil, nil, opts.Logger))
		}

		// And do the same for queries eligible for subquery spin-off.
		expr, err = rewriteForSubquerySpinoff(ctx, expr)
		require.NoError(t, err)

		planner.RegisterQueryPlanOptimizationPass(commonsubexpressionelimination.NewOptimizationPass(true, true, opts.CommonOpts.Reg, opts.Logger))

		if enableSplittingAndCachingInsideMQE {
			planner.RegisterQueryPlanOptimizationPass(splitandcache.NewOptimizationPass(true, 24*time.Hour, true, opts.Limits, opts.CommonOpts.Reg, opts.Logger))
		}

		planner.RegisterQueryPlanOptimizationPass(remoteexec.NewOptimizationPass())

		var timeRange types.QueryTimeRange

		if useInstantQuery {
			timeRange = types.NewInstantQueryTimeRange(time.Now())
		} else {
			timeNow := time.Now().Truncate(time.Minute)
			timeRange = types.NewRangeQueryTimeRange(timeNow.Add(-48*time.Hour), timeNow.Add(-time.Hour), time.Minute)
		}

		p, err := planner.NewQueryPlan(ctx, expr, timeRange, streamingpromql.DefaultLookbackDelta, false, nil, observer)
		require.NoError(t, err)
		actual := p.String()
		require.Equal(t, testutils.TrimIndent(expected), actual)
	}

	for name, testCase := range testCases {
		if testCase.expectedPlanWithMultiNodeRemoteExec == "" {
			testCase.expectedPlanWithMultiNodeRemoteExec = testCase.expectedPlan
		}

		if testCase.expectedPlanWithMiddlewareSharding == "" {
			testCase.expectedPlanWithMiddlewareSharding = testCase.expectedPlan
		}

		if testCase.expectedPlanWithSplittingAndCachingInsideMQE == "" {
			testCase.expectedPlanWithSplittingAndCachingInsideMQE = testCase.expectedPlan
		}

		t.Run(name, func(t *testing.T) {
			t.Run("MQE sharding: multi-node remote execution not supported by querier", func(t *testing.T) {
				runTestCase(t, testCase.expr, testCase.useInstantQuery, testCase.expectedPlan, false, false, planning.QueryPlanV2)
			})

			t.Run("MQE sharding: multi-node remote execution supported by querier", func(t *testing.T) {
				runTestCase(t, testCase.expr, testCase.useInstantQuery, testCase.expectedPlanWithMultiNodeRemoteExec, false, false, planning.QueryPlanV3)
			})

			t.Run("middleware sharding", func(t *testing.T) {
				runTestCase(t, testCase.expr, testCase.useInstantQuery, testCase.expectedPlanWithMiddlewareSharding, true, false, planning.MaximumSupportedQueryPlanVersion)
			})

			t.Run("splitting and caching running inside MQE", func(t *testing.T) {
				runTestCase(t, testCase.expr, testCase.useInstantQuery, testCase.expectedPlanWithSplittingAndCachingInsideMQE, false, true, planning.MaximumSupportedQueryPlanVersion)
			})
		})
	}
}

func TestOptimizationPass_KeepsUnsupportedNodesLocal(t *testing.T) {
	ctx := user.InjectOrgID(t.Context(), "tenant-1")
	testCases := map[string]struct {
		version  planning.QueryPlanVersion
		expected string
	}{
		"V19 queriers": {
			version: planning.QueryPlanV19,
			expected: `
				- BinaryExpression: LHS + fill_right (0) RHS
					- LHS: RemoteExecutionConsumer: node 0
						- RemoteExecutionGroup
							- node 0: VectorSelector: {__name__="left_metric"}
					- RHS: RemoteExecutionConsumer: node 0
						- RemoteExecutionGroup
							- node 0: VectorSelector: {__name__="right_metric"}
			`,
		},
		"V20 queriers": {
			version: planning.QueryPlanV20,
			expected: `
				- RemoteExecutionConsumer: node 0
					- RemoteExecutionGroup
						- node 0: BinaryExpression: LHS + fill_right (0) RHS
							- LHS: VectorSelector: {__name__="left_metric"}
							- RHS: VectorSelector: {__name__="right_metric"}
			`,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			opts := streamingpromql.NewTestEngineOpts()
			planner, err := streamingpromql.NewQueryPlannerWithoutOptimizationPasses(opts, streamingpromql.NewStaticQueryPlanVersionProvider(testCase.version))
			require.NoError(t, err)
			planner.RegisterQueryPlanOptimizationPass(remoteexec.NewOptimizationPass())

			plan, err := planner.NewQueryPlan(
				ctx,
				"left_metric + fill_right(0) right_metric",
				types.NewInstantQueryTimeRange(time.Now()),
				streamingpromql.DefaultLookbackDelta,
				false,
				nil,
				streamingpromql.NoopPlanningObserver{},
			)
			require.NoError(t, err)
			require.Equal(t, testutils.TrimIndent(testCase.expected), plan.String())
		})
	}
}

func TestOptimizationPass_EagerLoadsCompatibleDescendantsInUnsupportedShardedLegs(t *testing.T) {
	ctx := user.InjectOrgID(t.Context(), "tenant-1")
	opts := streamingpromql.NewTestEngineOpts()
	planner, err := streamingpromql.NewQueryPlannerWithoutOptimizationPasses(opts, streamingpromql.NewStaticQueryPlanVersionProvider(planning.QueryPlanV19))
	require.NoError(t, err)
	planner.RegisterASTOptimizationPass(sharding.NewOptimizationPass(&mockLimits{}, 0, nil, nil, opts.Logger))

	plan, err := planner.NewQueryPlan(
		ctx,
		"count(source_metric)",
		types.NewInstantQueryTimeRange(time.Now()),
		streamingpromql.DefaultLookbackDelta,
		false,
		nil,
		streamingpromql.NoopPlanningObserver{},
	)
	require.NoError(t, err)

	var shardingConcat *core.FunctionCall
	err = optimize.Walk(plan.Root, optimize.VisitorFunc(func(node planning.Node, _ []planning.Node) (bool, error) {
		if functionCall, ok := node.(*core.FunctionCall); ok && functionCall.Function == functions.FUNCTION_SHARDING_CONCAT {
			shardingConcat = functionCall
			return false, nil
		}
		return true, nil
	}))
	require.NoError(t, err)
	require.NotNil(t, shardingConcat)

	for idx, shardedLeg := range shardingConcat.Args {
		fillOpts := streamingpromql.NewTestEngineOpts()
		fillPlanner, err := streamingpromql.NewQueryPlannerWithoutOptimizationPasses(fillOpts, streamingpromql.NewStaticQueryPlanVersionProvider(planning.QueryPlanV19))
		require.NoError(t, err)
		fillPlan, err := fillPlanner.NewQueryPlan(
			ctx,
			"left_metric + fill_right(0) right_metric",
			plan.Parameters.TimeRange,
			streamingpromql.DefaultLookbackDelta,
			false,
			nil,
			streamingpromql.NoopPlanningObserver{},
		)
		require.NoError(t, err)
		fillExpression, ok := fillPlan.Root.(*core.BinaryExpression)
		require.True(t, ok)
		fillExpression.LHS = shardedLeg
		require.NoError(t, shardingConcat.ReplaceChild(idx, fillExpression))
	}

	plan, err = remoteexec.NewOptimizationPass().Apply(ctx, plan, planning.QueryPlanV19)
	require.NoError(t, err)

	remoteConsumers := 0
	localFillExpressions := 0
	err = optimize.Walk(plan.Root, optimize.VisitorFunc(func(node planning.Node, _ []planning.Node) (bool, error) {
		switch n := node.(type) {
		case *remoteexec.RemoteExecutionConsumer:
			remoteConsumers++
			require.True(t, n.Group.EagerLoad)
			remoteNode := n.Group.Nodes[n.NodeIndex]
			version, err := planning.MinimumRequiredPlanVersion(remoteNode, plan.Parameters.TimeRange)
			require.NoError(t, err)
			require.LessOrEqual(t, version, planning.QueryPlanV19)
			return false, nil
		case *core.BinaryExpression:
			if n.VectorMatching != nil && n.VectorMatching.FillValues.RhsSet {
				localFillExpressions++
			}
		}

		return true, nil
	}))
	require.NoError(t, err)
	require.Positive(t, remoteConsumers)
	require.Positive(t, localFillExpressions)
}

func TestOptimizationPass_UsesAdjustedRangeForEvaluationRoots(t *testing.T) {
	ctx := user.InjectOrgID(t.Context(), "tenant-1")
	opts := streamingpromql.NewTestEngineOpts()
	planner, err := streamingpromql.NewQueryPlannerWithoutOptimizationPasses(opts, streamingpromql.NewStaticQueryPlanVersionProvider(planning.QueryPlanV10))
	require.NoError(t, err)
	plan, err := planner.NewQueryPlan(
		ctx,
		"max_over_time((__vector_evaluation_root__(source_metric))[2h:1m])",
		types.NewInstantQueryTimeRange(time.Now()),
		streamingpromql.DefaultLookbackDelta,
		false,
		nil,
		streamingpromql.NoopPlanningObserver{},
	)
	require.NoError(t, err)

	var evaluationRoot *core.EvaluationRoot
	err = optimize.Walk(plan.Root, optimize.VisitorFunc(func(node planning.Node, _ []planning.Node) (bool, error) {
		if root, ok := node.(*core.EvaluationRoot); ok {
			evaluationRoot = root
			return false, nil
		}
		return true, nil
	}))
	require.NoError(t, err)
	require.NotNil(t, evaluationRoot)

	matrixOpts := streamingpromql.NewTestEngineOpts()
	matrixPlanner, err := streamingpromql.NewQueryPlannerWithoutOptimizationPasses(matrixOpts, streamingpromql.NewStaticQueryPlanVersionProvider(planning.QueryPlanV10))
	require.NoError(t, err)
	matrixPlan, err := matrixPlanner.NewQueryPlan(
		ctx,
		"source_metric[5m]",
		plan.Parameters.TimeRange,
		streamingpromql.DefaultLookbackDelta,
		false,
		nil,
		streamingpromql.NoopPlanningObserver{},
	)
	require.NoError(t, err)

	duplicate := &commonsubexpressionelimination.Duplicate{
		DuplicateDetails: &commonsubexpressionelimination.DuplicateDetails{},
		Inner:            matrixPlan.Root,
	}
	evaluationRoot.Inner = duplicate

	_, err = remoteexec.NewOptimizationPass().Apply(ctx, plan, planning.QueryPlanV10)
	require.NoError(t, err)
	require.Same(t, duplicate, evaluationRoot.Inner)
	remoteConsumer, ok := duplicate.Inner.(*remoteexec.RemoteExecutionConsumer)
	require.True(t, ok)
	require.Same(t, matrixPlan.Root, remoteConsumer.Group.Nodes[remoteConsumer.NodeIndex])
}

// TestOptimizationPass_EvaluationRoots confirms that, when a query has been rewritten to spin off
// subqueries, remote execution is applied to each __vector_evaluation_root__ subtree independently: sharded
// subtrees have each leg wrapped, unsharded subtrees are wrapped whole (beneath any splitting and
// caching nodes), and the outer instant query is left to run on the query-frontend.
func TestOptimizationPass_EvaluationRoots(t *testing.T) {
	ctx := user.InjectOrgID(context.Background(), "tenant-1")

	// An instant query far enough in the past that the spun-off subqueries are cacheable.
	instantQueryTimeRange := types.NewInstantQueryTimeRange(time.Unix(0, 0).Add(30 * time.Hour))

	testCases := map[string]struct {
		expr                 string
		expectedPlan         string
		disableSharding      bool
		supportedPlanVersion planning.QueryPlanVersion

		removeStaticallyEmptyExpressions bool
	}{
		"spun-off subquery keeps unsupported fill local": {
			expr:                 `max_over_time((__vector_evaluation_root__(left_metric + fill_right(0) right_metric))[2h:1m])`,
			disableSharding:      true,
			supportedPlanVersion: planning.QueryPlanV19,
			expectedPlan: `
				- DeduplicateAndMerge
					- FunctionCall: max_over_time(...)
						- Subquery: [2h0m0s:1m0s]
							- EvaluationRoot
								- TimeRangeSplit: interval 24h0m0s
									- Cache: split interval 24h0m0s
										- BinaryExpression: LHS + fill_right (0) RHS
											- LHS: RemoteExecutionConsumer: node 0
												- RemoteExecutionGroup: eager load
													- node 0: VectorSelector: {__name__="left_metric"}
											- RHS: RemoteExecutionConsumer: node 0
												- RemoteExecutionGroup: eager load
													- node 0: VectorSelector: {__name__="right_metric"}
			`,
		},
		"spun-off subquery with shardable subtree": {
			expr: `max_over_time((__vector_evaluation_root__(sum(foo)))[2h:1m])`,
			expectedPlan: `
				- DeduplicateAndMerge
					- FunctionCall: max_over_time(...)
						- Subquery: [2h0m0s:1m0s]
							- EvaluationRoot
								- TimeRangeSplit: interval 24h0m0s
									- Cache: split interval 24h0m0s
										- AggregateExpression: sum
											- FunctionCall: __sharded_concat__(...)
												- param 0: RemoteExecutionConsumer: node 0
													- RemoteExecutionGroup: eager load
														- node 0: AggregateExpression: sum
															- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
												- param 1: RemoteExecutionConsumer: node 0
													- RemoteExecutionGroup: eager load
														- node 0: AggregateExpression: sum
															- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
			`,
		},
		"spun-off subquery with unshardable subtree, plus a downstream query": {
			expr: `max_over_time((__vector_evaluation_root__(foo))[2h:1m]) + __vector_evaluation_root__(bar)`,
			expectedPlan: `
				- BinaryExpression: LHS + RHS
					- LHS: DeduplicateAndMerge
						- FunctionCall: max_over_time(...)
							- Subquery: [2h0m0s:1m0s]
								- EvaluationRoot
									- TimeRangeSplit: interval 24h0m0s
										- Cache: split interval 24h0m0s
											- RemoteExecutionConsumer: node 0
												- RemoteExecutionGroup: eager load
													- node 0: VectorSelector: {__name__="foo"}
					- RHS: EvaluationRoot
						- RemoteExecutionConsumer: node 0
							- RemoteExecutionGroup: eager load
								- node 0: VectorSelector: {__name__="bar"}
			`,
		},
		"evaluation root left without selectors by an earlier pass, plus another evaluation root": {
			expr:                             `__vector_evaluation_root__(foo{a="1",a="2"} or vector(0)) / __vector_evaluation_root__(bar)`,
			removeStaticallyEmptyExpressions: true,
			expectedPlan: `
				- BinaryExpression: LHS / RHS
					- LHS: EvaluationRoot
						- FunctionCall: vector(...)
							- NumberLiteral: 0
					- RHS: EvaluationRoot
						- RemoteExecutionConsumer: node 0
							- RemoteExecutionGroup
								- node 0: VectorSelector: {__name__="bar"}
			`,
		},
		"instant query EvaluationRoot with shardable subtree": {
			expr: `__vector_evaluation_root__(sum(foo))`,
			expectedPlan: `
				- EvaluationRoot
					- AggregateExpression: sum
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: sum
										- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
							- param 1: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: sum
										- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
			`,
		},
		"duplicated evaluation root with sharding": {
			expr: `  
				avg_over_time(__vector_evaluation_root__((sum(foo)))[3d:5m])
				/
  				stddev_over_time(__vector_evaluation_root__((sum(foo)))[3d:5m])
			`,
			expectedPlan: `
				- BinaryExpression: LHS / RHS
					- LHS: DeduplicateAndMerge
						- FunctionCall: avg_over_time(...)
							- ref#1 Duplicate
								- Subquery: [72h0m0s:5m0s]
									- EvaluationRoot
										- TimeRangeSplit: interval 24h0m0s
											- Cache: split interval 24h0m0s
												- AggregateExpression: sum
													- FunctionCall: __sharded_concat__(...)
														- param 0: RemoteExecutionConsumer: node 0
															- RemoteExecutionGroup: eager load
																- node 0: AggregateExpression: sum
																	- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
														- param 1: RemoteExecutionConsumer: node 0
															- RemoteExecutionGroup: eager load
																- node 0: AggregateExpression: sum
																	- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
					- RHS: DeduplicateAndMerge
						- FunctionCall: stddev_over_time(...)
							- ref#1 Duplicate ...
			`,
		},
		"duplicated evaluation root without sharding": {
			expr: `  
				avg_over_time(__vector_evaluation_root__((sum(foo)))[3d:5m])
				/
  				stddev_over_time(__vector_evaluation_root__((sum(foo)))[3d:5m])
			`,
			disableSharding: true,
			expectedPlan: `
				- BinaryExpression: LHS / RHS
					- LHS: DeduplicateAndMerge
						- FunctionCall: avg_over_time(...)
							- ref#1 Duplicate
								- Subquery: [72h0m0s:5m0s]
									- EvaluationRoot
										- TimeRangeSplit: interval 24h0m0s
											- Cache: split interval 24h0m0s
												- RemoteExecutionConsumer: node 0
													- RemoteExecutionGroup: eager load
														- node 0: AggregateExpression: sum
															- VectorSelector: {__name__="foo"}
					- RHS: DeduplicateAndMerge
						- FunctionCall: stddev_over_time(...)
							- ref#1 Duplicate ...
			`,
		},
		"evaluation roots with common expressions": {
			expr: `max_over_time(__vector_evaluation_root__(foo + 2)[1d:5m]) / min_over_time(__vector_evaluation_root__(foo - 2)[1d:5m])`,
			expectedPlan: `
				- BinaryExpression: LHS / RHS
					- LHS: DeduplicateAndMerge
						- FunctionCall: max_over_time(...)
							- Subquery: [24h0m0s:5m0s]
								- EvaluationRoot
									- TimeRangeSplit: interval 24h0m0s
										- Cache: split interval 24h0m0s
											- RemoteExecutionConsumer: node 0
												- ref#2 RemoteExecutionGroup: eager load
													- node 0: DeduplicateAndMerge
														- BinaryExpression: LHS + RHS
															- LHS: ref#1 Duplicate
																- VectorSelector: {__name__="foo"}
															- RHS: NumberLiteral: 2
													- node 1: DeduplicateAndMerge
														- BinaryExpression: LHS - RHS
															- LHS: ref#1 Duplicate ...
															- RHS: NumberLiteral: 2
					- RHS: DeduplicateAndMerge
						- FunctionCall: min_over_time(...)
							- Subquery: [24h0m0s:5m0s]
								- EvaluationRoot
									- TimeRangeSplit: interval 24h0m0s
										- Cache: split interval 24h0m0s
											- RemoteExecutionConsumer: node 1
												- ref#2 RemoteExecutionGroup ...
			`,
		},
		"common evaluation roots": {
			expr: `max_over_time(__vector_evaluation_root__(foo + 2)[1d:5m]) / min_over_time(__vector_evaluation_root__(foo + 2)[1d:5m])`,
			expectedPlan: `
				- BinaryExpression: LHS / RHS
					- LHS: DeduplicateAndMerge
						- FunctionCall: max_over_time(...)
							- ref#1 Duplicate
								- Subquery: [24h0m0s:5m0s]
									- EvaluationRoot
										- TimeRangeSplit: interval 24h0m0s
											- Cache: split interval 24h0m0s
												- RemoteExecutionConsumer: node 0
													- RemoteExecutionGroup: eager load
														- node 0: DeduplicateAndMerge
															- BinaryExpression: LHS + RHS
																- LHS: VectorSelector: {__name__="foo"}
																- RHS: NumberLiteral: 2
					- RHS: DeduplicateAndMerge
						- FunctionCall: min_over_time(...)
							- ref#1 Duplicate ...
			`,
		},
		"evaluation roots with common expressions but different steps": {
			expr: `max_over_time(__vector_evaluation_root__(foo + 2)[1d:5m]) / min_over_time(__vector_evaluation_root__(foo - 2)[1d:10m])`,
			expectedPlan: `
				- BinaryExpression: LHS / RHS
					- LHS: DeduplicateAndMerge
						- FunctionCall: max_over_time(...)
							- Subquery: [24h0m0s:5m0s]
								- EvaluationRoot
									- TimeRangeSplit: interval 24h0m0s
										- Cache: split interval 24h0m0s
											- RemoteExecutionConsumer: node 0
												- RemoteExecutionGroup: eager load
													- node 0: DeduplicateAndMerge
														- BinaryExpression: LHS + RHS
															- LHS: VectorSelector: {__name__="foo"}
															- RHS: NumberLiteral: 2
					- RHS: DeduplicateAndMerge
						- FunctionCall: min_over_time(...)
							- Subquery: [24h0m0s:10m0s]
								- EvaluationRoot
									- TimeRangeSplit: interval 24h0m0s
										- Cache: split interval 24h0m0s
											- RemoteExecutionConsumer: node 0
												- RemoteExecutionGroup: eager load
													- node 0: DeduplicateAndMerge
														- BinaryExpression: LHS - RHS
															- LHS: VectorSelector: {__name__="foo"}
															- RHS: NumberLiteral: 2
			`,
		},
		"evaluation roots with common expressions but different ranges": {
			expr: `max_over_time(__vector_evaluation_root__(foo + 2)[1d:5m]) / min_over_time(__vector_evaluation_root__(foo - 2)[2d:5m])`,
			expectedPlan: `
				- BinaryExpression: LHS / RHS
					- LHS: DeduplicateAndMerge
						- FunctionCall: max_over_time(...)
							- Subquery: [24h0m0s:5m0s]
								- EvaluationRoot
									- TimeRangeSplit: interval 24h0m0s
										- Cache: split interval 24h0m0s
											- RemoteExecutionConsumer: node 0
												- RemoteExecutionGroup: eager load
													- node 0: DeduplicateAndMerge
														- BinaryExpression: LHS + RHS
															- LHS: VectorSelector: {__name__="foo"}
															- RHS: NumberLiteral: 2
					- RHS: DeduplicateAndMerge
						- FunctionCall: min_over_time(...)
							- Subquery: [48h0m0s:5m0s]
								- EvaluationRoot
									- TimeRangeSplit: interval 24h0m0s
										- Cache: split interval 24h0m0s
											- RemoteExecutionConsumer: node 0
												- RemoteExecutionGroup: eager load
													- node 0: DeduplicateAndMerge
														- BinaryExpression: LHS - RHS
															- LHS: VectorSelector: {__name__="foo"}
															- RHS: NumberLiteral: 2
			`,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			opts := streamingpromql.NewTestEngineOpts()
			supportedPlanVersion := testCase.supportedPlanVersion
			if supportedPlanVersion == planning.QueryPlanVersionZero {
				supportedPlanVersion = planning.MaximumSupportedQueryPlanVersion
			}
			planner, err := streamingpromql.NewQueryPlannerWithoutOptimizationPasses(opts, streamingpromql.NewStaticQueryPlanVersionProvider(supportedPlanVersion))
			require.NoError(t, err)

			if !testCase.disableSharding {
				planner.RegisterASTOptimizationPass(sharding.NewOptimizationPass(&mockLimits{}, 0, nil, nil, opts.Logger))
			}

			if testCase.removeStaticallyEmptyExpressions {
				planner.RegisterQueryPlanOptimizationPass(plan.NewRemoveStaticallyEmptyExpressionsOptimizationPass(opts.CommonOpts.Reg, opts.Logger))
			}

			planner.RegisterQueryPlanOptimizationPass(commonsubexpressionelimination.NewOptimizationPass(true, true, opts.CommonOpts.Reg, opts.Logger))
			planner.RegisterQueryPlanOptimizationPass(splitandcache.NewOptimizationPass(true, 24*time.Hour, true, opts.Limits, opts.CommonOpts.Reg, opts.Logger))
			planner.RegisterQueryPlanOptimizationPass(remoteexec.NewOptimizationPass())

			p, err := planner.NewQueryPlan(ctx, testCase.expr, instantQueryTimeRange, streamingpromql.DefaultLookbackDelta, false, nil, streamingpromql.NoopPlanningObserver{})
			require.NoError(t, err)
			require.Equal(t, testutils.TrimIndent(testCase.expectedPlan), p.String())
		})
	}
}

func rewriteForQuerySharding(ctx context.Context, expr string) (string, error) {
	const maxShards = 2
	stats := astmapper.NewMapperStats()
	squasher := astmapper.EmbeddedQueriesSquasher
	summer := astmapper.NewQueryShardSummer(maxShards, squasher, log.NewNopLogger(), stats)
	ast, err := promqlext.NewPromQLParser().ParseExpr(expr)
	if err != nil {
		return "", err
	}

	shardedQuery, err := summer.Map(ctx, ast)
	if err != nil {
		return "", err
	}

	return shardedQuery.String(), nil
}

func rewriteForSubquerySpinoff(ctx context.Context, expr string) (string, error) {
	stats := astmapper.NewSubquerySpinOffMapperStats()
	defaultStepFunc := func(rangeMillis int64) int64 { return 1000 }
	mapper := astmapper.NewSubquerySpinOffMapper(astmapper.NewSelectorSubquerySpinOffWrapper(), defaultStepFunc, log.NewNopLogger(), stats, false)
	ast, err := promqlext.NewPromQLParser().ParseExpr(expr)
	if err != nil {
		return "", err
	}

	rewrittenQuery, err := mapper.Map(ctx, ast)
	if err != nil {
		return "", err
	}

	if stats.SpunOffSubqueries() == 0 {
		return expr, nil
	}

	return rewrittenQuery.String(), nil
}

type mockLimits struct{}

func (m *mockLimits) QueryShardingTotalShards(userID string) int        { return 2 }
func (m *mockLimits) QueryShardingMaxRegexpSizeBytes(userID string) int { return 0 }
func (m *mockLimits) QueryShardingMaxShardedQueries(userID string) int  { return 0 }
func (m *mockLimits) CompactorSplitAndMergeShards(userID string) int    { return 0 }
