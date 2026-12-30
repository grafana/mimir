// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/prometheus/prometheus/blob/main/promql/functions.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Prometheus Authors

package streamingpromql

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"

	apierror "github.com/grafana/mimir/pkg/api/error"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/streamingpromql/compat"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/functions"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/ast"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/commonsubexpressionelimination"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/multiaggregation"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/planning/core"
	planningmetrics "github.com/grafana/mimir/pkg/streamingpromql/planning/metrics"
	"github.com/grafana/mimir/pkg/streamingpromql/requestoptions"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/promqlext"
	"github.com/grafana/mimir/pkg/util/spanlogger"
)

var (
	anchoredIncompatibleFunctionPrefix = fmt.Sprintf("anchored modifier can only be used with: %s - not with ", sortImplode(promql.AnchoredSafeFunctions))
	smoothedIncompatibleFunctionPrefix = fmt.Sprintf("smoothed modifier can only be used with: %s - not with ", sortImplode(promql.SmoothedSafeFunctions))
)

type ErrAnchoredIncompatibleFunction struct {
	functionName string
}

func (e ErrAnchoredIncompatibleFunction) Error() string {
	return anchoredIncompatibleFunctionPrefix + e.functionName
}

type ErrSmoothedIncompatibleFunction struct {
	functionName string
}

func (e ErrSmoothedIncompatibleFunction) Error() string {
	return smoothedIncompatibleFunctionPrefix + e.functionName
}

type QueryPlanner struct {
	activeQueryTracker         QueryTracker
	noStepSubqueryIntervalFn   func(rangeMillis int64) int64
	astOptimizationPasses      []optimize.ASTOptimizationPass
	planOptimizationPasses     []optimize.QueryPlanOptimizationPass
	planStageLatency           *prometheus.HistogramVec
	generatedPlans             *prometheus.CounterVec
	versionProvider            QueryPlanVersionProvider
	planningMetricsTracker     *planningmetrics.MetricsTracker
	logger                     log.Logger
	parser                     parser.Parser
	captureCanonicalExpression bool

	// Replaced during testing to ensure timing produces consistent results.
	TimeSince func(time.Time) time.Duration
}

func NewQueryPlanner(opts EngineOpts, versionProvider QueryPlanVersionProvider) (*QueryPlanner, error) {
	planner, err := NewQueryPlannerWithoutOptimizationPasses(opts, versionProvider)
	if err != nil {
		return nil, err
	}

	planner.RegisterASTOptimizationPass(&ast.InsertOmittedTargetInfoSelector{}) // We apply this first so that all other optimization passes can safely assume that info functions have exactly 2 arguments.
	planner.RegisterASTOptimizationPass(&ast.CollapseConstants{})               // We expect this to be applied early to simplify the logic for the rest of the optimization passes.

	if opts.EnablePropagateMatchers {
		planner.RegisterASTOptimizationPass(ast.NewPropagateMatchers(opts.CommonOpts.Reg)) // Propagate matchers before reducing them.
	}

	// NOTE: This optimization pass MUST run before SortLabelsAndMatchers since it does not preserve the order of matchers.
	if opts.EnableReduceMatchers {
		planner.RegisterASTOptimizationPass(ast.NewReduceMatchers(opts.CommonOpts.Reg, opts.Logger))
	}

	planner.RegisterASTOptimizationPass(&ast.SortLabelsAndMatchers{}) // This is a prerequisite for other optimization passes such as common subexpression elimination.
	// After query sharding is moved here, we want to move reorder histogram aggregation here as well before query sharding.

	// This optimization pass is registered before CSE to keep the query plan as a simple tree structure.
	// After CSE, the query plan may no longer be a tree due to multiple paths culminating in the same Duplicate node,
	// which would make the elimination logic more complex.
	if opts.EnableEliminateDeduplicateAndMerge {
		planner.RegisterQueryPlanOptimizationPass(plan.NewEliminateDeduplicateAndMergeOptimizationPass(opts.CommonOpts.Reg, opts.Logger))
	}

	if opts.EnableRemoveStaticallyEmptyExpressions {
		planner.RegisterQueryPlanOptimizationPass(plan.NewRemoveStaticallyEmptyExpressionsOptimizationPass(opts.CommonOpts.Reg, opts.Logger))
	}

	// Selector narrowing runs before range vector splitting, common subexpression elimination and
	// multi-aggregation, so it doesn't need to know the nodes that these passes add.
	if opts.EnableNarrowBinarySelectors {
		planner.RegisterQueryPlanOptimizationPass(plan.NewNarrowSelectorsOptimizationPass(opts.CommonOpts.Reg, opts.Logger))
	}

	// Range vector splitting must run before projection pushdown and skip histogram decoding, if those are enabled.
	if opts.RangeVectorSplitting.Enabled {
		splitInterval := opts.RangeVectorSplitting.SplitInterval
		if splitInterval <= 0 {
			return nil, errors.New("range vector splitting is enabled but split interval is not greater than 0")
		}

		if opts.EnableCommonSubexpressionElimination && !opts.EnableRangeQueryRangeVectorCommonSubexpressionElimination {
			return nil, errors.New("range vector splitting and common subexpression elimination are enabled but range query range vector common subexpression elimination is not enabled")
		}

		if opts.RangeVectorSplitting.EnableSubquerySplitting && !opts.EnableCommonSubexpressionElimination {
			return nil, errors.New("cannot enable subquery splitting in range vector splitting without common subexpression elimination")
		}

		planner.RegisterQueryPlanOptimizationPass(rangevectorsplitting.NewOptimizationPass(splitInterval, opts.RangeVectorSplitting.EnableSubquerySplitting, opts.CommonOpts.Reg, opts.Logger))
	}

	// This optimization pass must be registered before common subexpression elimination, if that is enabled.
	planner.RegisterQueryPlanOptimizationPass(plan.NewSkipHistogramDecodingOptimizationPass())

	if opts.EnableSubsetSelectorElimination && !opts.EnableCommonSubexpressionElimination {
		return nil, errors.New("cannot enable subset selector elimination without common subexpression elimination")
	}

	if opts.EnableRangeQueryRangeVectorCommonSubexpressionElimination && !opts.EnableCommonSubexpressionElimination {
		return nil, errors.New("cannot enable range query range vector common subexpression elimination without common subexpression elimination")
	}

	if opts.EnableCommonSubexpressionElimination {
		planner.RegisterQueryPlanOptimizationPass(commonsubexpressionelimination.NewOptimizationPass(opts.EnableSubsetSelectorElimination, opts.EnableRangeQueryRangeVectorCommonSubexpressionElimination, opts.CommonOpts.Reg, opts.Logger))
	}

	if opts.EnableMultiAggregation {
		if !opts.EnableCommonSubexpressionElimination {
			return nil, errors.New("cannot enable multi-aggregation without common subexpression elimination")
		}

		planner.RegisterQueryPlanOptimizationPass(multiaggregation.NewOptimizationPass(opts.CommonOpts.Reg))
	}

	if opts.RangeQuerySplittingAndCaching.SplitEnabled || opts.RangeQuerySplittingAndCaching.CacheEnabled {
		planner.RegisterQueryPlanOptimizationPass(splitandcache.NewOptimizationPass(
			opts.RangeQuerySplittingAndCaching.SplitEnabled,
			opts.RangeQuerySplittingAndCaching.SplitInterval,
			opts.RangeQuerySplittingAndCaching.CacheEnabled,
			opts.Limits,
			opts.CommonOpts.Reg,
			opts.Logger,
		))
	}

	return planner, nil
}

// NewQueryPlannerWithoutOptimizationPasses creates a new query planner without any optimization passes registered.
//
// This is intended for use in tests only.
func NewQueryPlannerWithoutOptimizationPasses(opts EngineOpts, versionProvider QueryPlanVersionProvider) (*QueryPlanner, error) {
	activeQueryTracker := opts.ActiveQueryTracker
	if activeQueryTracker == nil {
		if opts.CommonOpts.ActiveQueryTracker != nil {
			return nil, errors.New("no MQE-style active query tracker provided, but one conforming to Prometheus' interface was provided, this is likely a bug")
		}

		activeQueryTracker = &NoopQueryTracker{}
	}

	promqlParser := opts.CommonOpts.Parser
	if promqlParser == nil {
		promqlParser = promqlext.NewPromQLParser()
	}

	return &QueryPlanner{
		activeQueryTracker:       activeQueryTracker,
		noStepSubqueryIntervalFn: opts.CommonOpts.NoStepSubqueryIntervalFn,
		planStageLatency: promauto.With(opts.CommonOpts.Reg).NewHistogramVec(prometheus.HistogramOpts{
			Name:                        "cortex_mimir_query_engine_plan_stage_latency_seconds",
			Help:                        "Latency of each stage of the query planning process.",
			NativeHistogramBucketFactor: 1.1,
		}, []string{"stage_type", "stage"}),
		generatedPlans: promauto.With(opts.CommonOpts.Reg).NewCounterVec(prometheus.CounterOpts{
			Name: "cortex_mimir_query_engine_plans_generated_total",
			Help: "Total number of query plans generated.",
		}, []string{"version"}),
		planningMetricsTracker:     planningmetrics.NewMetricsTracker(opts.CommonOpts.Reg),
		versionProvider:            versionProvider,
		parser:                     promqlParser,
		captureCanonicalExpression: opts.RangeQuerySplittingAndCaching.CaptureCanonicalExpression,

		logger:    opts.Logger,
		TimeSince: time.Since,
	}, nil
}

// RegisterASTOptimizationPass registers an AST optimization pass used with this engine.
//
// This method is not thread-safe and must not be called concurrently with any other method on this type.
func (p *QueryPlanner) RegisterASTOptimizationPass(o optimize.ASTOptimizationPass) {
	p.astOptimizationPasses = append(p.astOptimizationPasses, o)
}

// RegisterQueryPlanOptimizationPass registers a query plan optimization pass used with this engine.
//
// This method is not thread-safe and must not be called concurrently with any other method on this type.
func (p *QueryPlanner) RegisterQueryPlanOptimizationPass(o optimize.QueryPlanOptimizationPass) {
	p.planOptimizationPasses = append(p.planOptimizationPasses, o)
}

type PlanningObserver interface {
	OnASTStageComplete(stageName string, updatedExpr parser.Expr, duration time.Duration) error
	OnAllASTStagesComplete(finalExpr parser.Expr) error
	OnPlanningStageComplete(stageName string, updatedPlan *planning.QueryPlan, duration time.Duration) error
	OnAllPlanningStagesComplete(finalPlan *planning.QueryPlan) error
}

// ParseAndApplyASTOptimizationPasses runs the AST optimization passes on the input string and outputs
// an expression and any error encountered. This is separated into its own method to allow testing of
// AST optimization passes.
func (p *QueryPlanner) ParseAndApplyASTOptimizationPasses(ctx context.Context, params *planning.QueryParameters, observer PlanningObserver) (parser.Expr, error) {
	expr, err := p.runASTStage("Parsing", observer, func() (parser.Expr, error) { return p.parser.ParseExpr(params.OriginalExpression) })
	if err != nil {
		return nil, err
	}

	if !params.TimeRange.IsInstant {
		if expr.Type() != parser.ValueTypeVector && expr.Type() != parser.ValueTypeScalar {
			return nil, apierror.Newf(apierror.TypeBadData, "query expression produces a %s, but expression for range queries must produce an instant vector or scalar", parser.DocumentedType(expr.Type()))
		}
	}

	expr, err = p.runASTStage("Pre-processing", observer, func() (parser.Expr, error) {
		step := time.Duration(params.TimeRange.IntervalMilliseconds) * time.Millisecond

		if params.TimeRange.IsInstant {
			// params.TimeRange.IntervalMilliseconds is 1 for instant queries, but we need to pass 0 for instant queries to PreprocessExpr.
			step = 0
		}

		p.ensureSubqueryStepsPopulated(expr)

		return promql.PreprocessExpr(expr, timestamp.Time(params.TimeRange.StartT), timestamp.Time(params.TimeRange.EndT), step)
	})

	if err != nil {
		return nil, err
	}

	params.CanonicalExpression = ""
	if p.captureCanonicalExpression && !params.TimeRange.IsInstant && expr.Type() == parser.ValueTypeVector &&
		!params.CacheDisabled && !slices.Contains(params.Explain, types.EXPLAIN_VALUE_COST) {
		// Capture after preprocessing resolves time-dependent syntax, but before
		// sharding or other optimizations rewrite the expression. If it cannot
		// be represented faithfully, leave it empty and continue planning.
		params.CanonicalExpression, _ = canonicalExpression(expr)
	}

	for _, o := range p.astOptimizationPasses {
		expr, err = p.runASTStage(o.Name(), observer, func() (parser.Expr, error) { return o.Apply(ctx, expr, params) })

		if err != nil {
			return nil, err
		}
	}

	if err := observer.OnAllASTStagesComplete(expr); err != nil {
		return nil, err
	}

	return expr, nil
}

// ensureSubqueryStepsPopulated ensures that all subquery expressions have a populated step,
// including those that use the default step.
func (p *QueryPlanner) ensureSubqueryStepsPopulated(expr parser.Expr) {
	parser.Inspect(expr, func(node parser.Node, _ []parser.Node) error {
		if node, ok := node.(*parser.SubqueryExpr); ok {
			if node.Step == 0 {
				node.Step = time.Duration(p.noStepSubqueryIntervalFn(node.Range.Milliseconds())) * time.Millisecond
			}
		}

		return nil
	})
}

func (p *QueryPlanner) NewQueryPlan(ctx context.Context, qs string, timeRange types.QueryTimeRange, lookbackDelta time.Duration, enableDelayedNameRemoval bool, explain []types.ExplainValue, observer PlanningObserver) (*planning.QueryPlan, error) {
	spanLogger, ctx := spanlogger.New(ctx, p.logger, tracer, "QueryPlanner.NewQueryPlan")
	defer spanLogger.Finish()
	spanLogger.SetTag("query", qs)

	queryID, err := p.activeQueryTracker.InsertWithDetails(ctx, qs, "planning", true, timeRange)
	if err != nil {
		return nil, err
	}

	defer p.activeQueryTracker.Delete(queryID)

	maximumSupportedQueryPlanVersion, err := p.versionProvider.GetMaximumSupportedQueryPlanVersion(ctx)
	if err != nil {
		return nil, fmt.Errorf("could not determine maximum supported query plan version: %w", err)
	}

	spanLogger.DebugLog("msg", "starting planning", "expression", qs, "maximum_supported_query_plan_version", maximumSupportedQueryPlanVersion)
	params := &planning.QueryParameters{
		TimeRange:                timeRange,
		OriginalExpression:       qs,
		EnableDelayedNameRemoval: enableDelayedNameRemoval,
		LookbackDelta:            lookbackDelta,
		CacheDisabled:            requestoptions.OptionsFromContext(ctx).CacheDisabled,
		DisablePartialSums:       maximumSupportedQueryPlanVersion < planning.QueryPlanV22,
		Explain:                  explain,
	}

	expr, err := p.ParseAndApplyASTOptimizationPasses(ctx, params, observer)
	if err != nil {
		return nil, err
	}

	spanLogger.DebugLog("msg", "AST optimisation passes completed", "expression", expr)

	plan, err := p.runPlanningStage("Original plan", observer, func() (*planning.QueryPlan, error) {
		root, err := p.nodeFromExpr(expr, timeRange)
		if err != nil {
			return nil, err
		}

		if enableDelayedNameRemoval {
			var err error
			root, err = p.insertDropNameOperator(root)
			if err != nil {
				return nil, err
			}
		}

		plan := &planning.QueryPlan{
			Root:       root,
			Parameters: params,
		}

		return plan, nil
	})

	if err != nil {
		return nil, err
	}

	spanLogger.DebugLog("msg", "original plan completed", "plan", plan)

	for _, o := range p.planOptimizationPasses {
		plan, err = p.runPlanningStage(o.Name(), observer, func() (*planning.QueryPlan, error) { return o.Apply(ctx, plan, maximumSupportedQueryPlanVersion) })

		if err != nil {
			return nil, err
		}
	}

	if err := plan.DeterminePlanVersion(); err != nil {
		return nil, err
	}

	if plan.Version > maximumSupportedQueryPlanVersion {
		level.Warn(spanLogger).Log(
			"msg", "generated query plan has version higher than maximum version supported by queriers - this may be OK if the affected nodes will only be evaluated by this query-frontend",
			"generated_plan_version", plan.Version,
			"maximum_supported_query_plan_version", maximumSupportedQueryPlanVersion,
		)
	}

	p.generatedPlans.WithLabelValues(plan.Version.String()).Inc()

	plan = p.assignNodeIdentifiers(plan)

	if err := observer.OnAllPlanningStagesComplete(plan); err != nil {
		return nil, err
	}

	spanLogger.DebugLog("msg", "planning completed", "plan", plan, "version", plan.Version)

	return plan, err
}

func (p *QueryPlanner) insertDropNameOperator(root planning.Node) (planning.Node, error) {
	if dedupAndMerge, ok := root.(*core.DeduplicateAndMerge); ok {
		// If root is already DeduplicateAndMerge, insert DropName between it and its inner node
		return &core.DeduplicateAndMerge{
			Inner: &core.DropName{
				Inner:           dedupAndMerge.Inner,
				DropNameDetails: &core.DropNameDetails{},
			},
			DeduplicateAndMergeDetails: dedupAndMerge.DeduplicateAndMergeDetails,
		}, nil
	}

	// A range vector result (e.g. a top-level subquery) cannot be wrapped in DeduplicateAndMerge,
	// which only operates on instant vectors, so drop names directly on the range vector. DropName
	// is a no-op for series not flagged for name removal, so this is safe even when no name is
	// removed.
	//
	// Series that collide after name removal are merged afterwards by Query.Exec, matching
	// Prometheus (cleanupMetricLabels -> mergeSeriesWithSameLabelset).
	resultType, err := root.ResultType()
	if err != nil {
		return nil, err
	}
	if resultType == parser.ValueTypeMatrix {
		if _, ok := root.(*core.MatrixSelector); ok {
			// A raw matrix selector never has names to drop.
			return root, nil
		}
		return &core.DropName{
			Inner:           root,
			DropNameDetails: &core.DropNameDetails{},
		}, nil
	}

	// Don't run delayed name removal or deduplicate and merge where there are no
	// vector selectors.
	shouldWrap, err := shouldWrapInDedupAndMerge(root)
	if err != nil {
		return nil, err
	}
	if shouldWrap {
		return &core.DeduplicateAndMerge{
			Inner: &core.DropName{
				Inner:           root,
				DropNameDetails: &core.DropNameDetails{},
			},
			DeduplicateAndMergeDetails: &core.DeduplicateAndMergeDetails{},
		}, nil
	}

	return root, nil
}

func shouldWrapInDedupAndMerge(root planning.Node) (bool, error) {
	switch node := root.(type) {
	case *core.NumberLiteral, *core.StringLiteral, *core.MatrixSelector:
		return false, nil
	case *core.BinaryExpression:
		resL, err := node.LHS.ResultType()
		if err != nil {
			return false, err
		}
		if resL != parser.ValueTypeScalar {
			break
		}
		resR, err := node.RHS.ResultType()
		if err != nil {
			return false, err
		}
		if resR == parser.ValueTypeScalar {
			return false, nil
		}
	case *core.FunctionCall:
		res, err := root.ResultType()
		if err == nil && res == parser.ValueTypeScalar {
			return false, nil
		}
	case *core.StepInvariantExpression:
		return shouldWrapInDedupAndMerge(node.Inner)
	}
	return true, nil
}

func (p *QueryPlanner) runASTStage(stageName string, observer PlanningObserver, stage func() (parser.Expr, error)) (parser.Expr, error) {
	start := time.Now()
	expr, err := stage()
	if err != nil {
		return nil, err
	}

	duration := p.TimeSince(start)
	p.planStageLatency.WithLabelValues("AST", stageName).Observe(duration.Seconds())

	if err := observer.OnASTStageComplete(stageName, expr, duration); err != nil {
		return nil, err
	}

	return expr, nil
}

func (p *QueryPlanner) runPlanningStage(stageName string, observer PlanningObserver, stage func() (*planning.QueryPlan, error)) (*planning.QueryPlan, error) {
	start := time.Now()
	plan, err := stage()
	if err != nil {
		return nil, err
	}

	duration := p.TimeSince(start)
	p.planStageLatency.WithLabelValues("Plan", stageName).Observe(duration.Seconds())

	if err := observer.OnPlanningStageComplete(stageName, plan, duration); err != nil {
		return nil, err
	}

	return plan, nil
}

// assignNodeIdentifiers assigns a unique ID to each node in a query plan in a deterministic order
// (depth first). The same IDs will be generated for the same nodes given the same query plan. This
// must be run after all optimization passes have run and made all modifications to the plan that
// they will make.
func (p *QueryPlanner) assignNodeIdentifiers(plan *planning.QueryPlan) *planning.QueryPlan {
	id := int64(1)

	_ = optimize.Walk(plan.Root, optimize.VisitorFunc(func(node planning.Node, path []planning.Node) (bool, error) {
		if node.GetNodeId() == 0 {
			node.SetNodeId(id)
			id++
		}

		return true, nil
	}))

	return plan
}

func (p *QueryPlanner) nodeFromExpr(expr parser.Expr, timeRange types.QueryTimeRange) (planning.Node, error) {
	switch expr := expr.(type) {
	case *parser.VectorSelector:
		return &core.VectorSelector{
			VectorSelectorDetails: &core.VectorSelectorDetails{
				Matchers:           core.LabelMatchersFromPrometheusType(expr.LabelMatchers),
				Timestamp:          core.TimeFromTimestamp(expr.Timestamp),
				Offset:             expr.OriginalOffset,
				ExpressionPosition: core.PositionRangeFrom(expr.PositionRange()),
				Smoothed:           expr.Smoothed,
				// Note that we deliberately do not propagate SkipHistogramBuckets from the expression here.
				// This is done in the skip histogram buckets optimization pass, after common subexpression elimination is applied,
				// to simplify the logic in the common subexpression elimination optimization pass. Otherwise it would have to deal
				// with merging selectors that can and can't skip histogram buckets.
			},
		}, nil

	case *parser.MatrixSelector:
		vs, ok := expr.VectorSelector.(*parser.VectorSelector)
		if !ok {
			return nil, fmt.Errorf("expected expression for MatrixSelector to be of type VectorSelector, got %T", expr.VectorSelector)
		}

		return &core.MatrixSelector{
			MatrixSelectorDetails: &core.MatrixSelectorDetails{
				Matchers:           core.LabelMatchersFromPrometheusType(vs.LabelMatchers),
				Timestamp:          core.TimeFromTimestamp(vs.Timestamp),
				Offset:             vs.OriginalOffset,
				Range:              expr.Range,
				ExpressionPosition: core.PositionRangeFrom(expr.PositionRange()),
				Anchored:           vs.Anchored,
				Smoothed:           vs.Smoothed,
				// Note that we deliberately do not propagate SkipHistogramBuckets from the expression here. See the explanation above.
			},
		}, nil

	case *parser.AggregateExpr:
		inner, err := p.nodeFromExpr(expr.Expr, timeRange)
		if err != nil {
			return nil, err
		}

		var param planning.Node

		if expr.Param != nil {
			param, err = p.nodeFromExpr(expr.Param, timeRange)
			if err != nil {
				return nil, err
			}
		}

		op, err := core.AggregationOperationFrom(expr.Op)
		if err != nil {
			return nil, err
		}

		// Sharding rewrites both sum and the numerator of avg as sum(concat(sum(...), ...)).
		// Only the final sum can decide whether a group is valid at a given step.
		if concat, ok := inner.(*core.FunctionCall); ok && concat.Function == functions.FUNCTION_SHARDING_CONCAT && op == core.AGGREGATION_SUM {
			for _, arg := range concat.Args {
				if sum, ok := arg.(*core.AggregateExpression); ok && sum.Op == core.AGGREGATION_SUM {
					sum.PartialSum = true
					// The final sum reports warnings at its input's position.
					pos, err := sum.Inner.ExpressionPosition()
					if err != nil {
						return nil, err
					}
					sum.AggregateExpressionDetails.ExpressionPosition = core.PositionRangeFrom(pos)
				}
			}
		}

		return &core.AggregateExpression{
			Inner: inner,
			Param: param,
			AggregateExpressionDetails: &core.AggregateExpressionDetails{
				Op:                 op,
				Grouping:           expr.Grouping,
				Without:            expr.Without,
				ExpressionPosition: core.PositionRangeFrom(expr.PositionRange()),
			},
		}, nil

	case *parser.BinaryExpr:
		if expr.VectorMatching != nil && (expr.VectorMatching.FillValues.RHS != nil || expr.VectorMatching.FillValues.LHS != nil) {
			// Only one-to-one matching supports the 'fill' modifier so far.
			// Grouped (group_left/group_right) fills remain unsupported.
			// The parser rejects a fill on a set operator before the query reaches here.
			if expr.VectorMatching.Card != parser.CardOneToOne {
				return nil, compat.NewNotSupportedError("'fill' modifier with many-to-one/one-to-many matching (group_left/group_right)")
			}

			// The match group key keeps __name__ when the query lists it in on(...), but the output
			// labels of a filled series always drop __name__. So two match groups that differ only
			// by __name__ produce the same output labels. The engine then needs one output series
			// that draws from several match groups. MQE does not support that yet.
			if expr.VectorMatching.On && slices.Contains(expr.VectorMatching.MatchingLabels, model.MetricNameLabel) {
				return nil, compat.NewNotSupportedError("'fill' modifier with __name__ in the 'on' clause")
			}
		}

		lhs, err := p.nodeFromExpr(expr.LHS, timeRange)
		if err != nil {
			return nil, err
		}

		rhs, err := p.nodeFromExpr(expr.RHS, timeRange)
		if err != nil {
			return nil, err
		}

		op, err := core.BinaryOperationFrom(expr.Op)
		if err != nil {
			return nil, err
		}

		binExpr := &core.BinaryExpression{
			LHS: lhs,
			RHS: rhs,
			BinaryExpressionDetails: &core.BinaryExpressionDetails{
				Op:                 op,
				VectorMatching:     core.VectorMatchingFrom(expr.VectorMatching),
				ReturnBool:         expr.ReturnBool,
				ExpressionPosition: core.PositionRangeFrom(expr.PositionRange()),
			},
		}
		// Only 'or' and scalar/vector expressions need deduplication.
		// All other variations either can't produce duplicate series (e.g., 'and' and 'unless')
		// or deduplication is handled by the operator (e.g., vector/vector expressions).
		if expr.Op == parser.LOR {
			return &core.DeduplicateAndMerge{
				Inner:                      binExpr,
				DeduplicateAndMergeDetails: &core.DeduplicateAndMergeDetails{},
			}, nil
		}

		lhsType := expr.LHS.Type()
		rhsType := expr.RHS.Type()
		isVectorScalar := (lhsType == parser.ValueTypeVector && rhsType == parser.ValueTypeScalar) ||
			(lhsType == parser.ValueTypeScalar && rhsType == parser.ValueTypeVector)

		if isVectorScalar {
			// Vector-scalar operations that retain the __name__ label (comparison filters and trim operators)
			// don't need to be wrapped in DeduplicateAndMerge.
			if promqlext.RetainsMetricName(expr.Op, expr.ReturnBool) {
				return binExpr, nil
			}

			return &core.DeduplicateAndMerge{
				Inner:                      binExpr,
				DeduplicateAndMergeDetails: &core.DeduplicateAndMergeDetails{},
			}, nil
		}

		return binExpr, nil

	case *parser.Call:
		if core.IsEvaluationRootFunctionCall(expr) {
			if len(expr.Args) != 1 {
				return nil, fmt.Errorf("%s expects exactly one argument, but got %d", expr.Func.Name, len(expr.Args))
			}

			inner, err := p.nodeFromExpr(expr.Args[0], timeRange)
			if err != nil {
				return nil, err
			}

			return &core.EvaluationRoot{
				Inner:                 inner,
				EvaluationRootDetails: &core.EvaluationRootDetails{},
			}, nil
		}

		fnc, ok := findFunction(expr.Func.Name)
		if !ok {
			return nil, compat.NewNotSupportedError(fmt.Sprintf("'%s' function", expr.Func.Name))
		}

		args := make([]planning.Node, 0, len(expr.Args))

		for i, arg := range expr.Args {
			node, err := p.funcArgFromExpr(fnc, i, arg, timeRange)
			if err != nil {
				return nil, err
			}
			matrixSelector, ok := node.(*core.MatrixSelector)
			if ok && matrixSelector.Anchored {
				_, supported := promql.AnchoredSafeFunctions[expr.Func.Name]
				if !supported {
					return nil, ErrAnchoredIncompatibleFunction{functionName: expr.Func.Name}
				}
				// resets and changes select the anchor across both floats and histograms and count
				// transitions through the in-range samples; they do not need synthetic float boundary values.
				// Flag this so the range vector selector skips the float boundary mutation for these functions.
				matrixSelector.AnchoredResetsChanges = expr.Func.Name == "resets" || expr.Func.Name == "changes"
			}
			if ok && matrixSelector.Smoothed {
				_, supported := promql.SmoothedSafeFunctions[expr.Func.Name]
				if !supported {
					return nil, ErrSmoothedIncompatibleFunction{functionName: expr.Func.Name}
				}
				// We only need to calculate the counter-aware interpolated smoothed points if the outer function is rate or increase.
				// The delta function does not require the counter adjusted points.
				// See Prometheus function.go - funcDelta(), funcRate(), funcIncrease() - only rate and increase set isCounter=true
				matrixSelector.CounterAware = expr.Func.Name == "rate" || expr.Func.Name == "increase"
			}

			args = append(args, node)
		}

		f := &core.FunctionCall{
			Args: args,
			FunctionCallDetails: &core.FunctionCallDetails{
				Function:           fnc,
				ExpressionPosition: core.PositionRangeFrom(expr.PositionRange()),
			},
		}

		switch fnc {
		case functions.FUNCTION_ABSENT, functions.FUNCTION_ABSENT_OVER_TIME:
			f.AbsentLabels = mimirpb.FromLabelsToLabelAdapters(functions.CreateLabelsForAbsentFunction(expr.Args[0]))
		case functions.FUNCTION_TIMESTAMP:

			// A special case to re-order when we have a timestamp(StepInvariantExpression(VectorSelector)).
			// The StepInvariantExpression is moved up to encase the entire function call.
			// Note that the DeduplicateAndMerge still wraps the function call as the timestamp function returns true under functionNeedsDeduplication().
			// This can be removed once https://github.com/prometheus/prometheus/pull/17313 is vendored into mimir
			stepInvariantExpression, ok := args[0].(*core.StepInvariantExpression)
			if ok {
				vectorSelector, ok := stepInvariantExpression.Inner.(*core.VectorSelector)
				if ok {
					vectorSelector.ReturnSampleTimestamps = true
					f.Args[0] = stepInvariantExpression.Inner

					// Note - we do not update the step invariant metrics tracker as this will already have been updated when the
					// argument expression was created.

					return &core.StepInvariantExpression{
						Inner: &core.DeduplicateAndMerge{
							Inner:                      f,
							DeduplicateAndMergeDetails: &core.DeduplicateAndMergeDetails{}},
						StepInvariantExpressionDetails: &core.StepInvariantExpressionDetails{},
					}, nil
				}
			}

			vectorSelector, ok := args[0].(*core.VectorSelector)
			if ok {
				vectorSelector.ReturnSampleTimestamps = true
			}
		}

		if functionNeedsDeduplication(fnc) {
			return &core.DeduplicateAndMerge{
				Inner:                      f,
				DeduplicateAndMergeDetails: &core.DeduplicateAndMergeDetails{},
			}, nil
		}

		return f, nil

	case *parser.SubqueryExpr:
		// Construct the Subquery in 2 phases.
		// The first step initializes the SubqueryDetails, which allows us to determine the children time range.
		// The second step then creates the inner expression, passing in this child time range.
		// This is needed by the step invariant expression handler which will require this child time range to
		// accurately calculate the number of steps saved.
		subquery := &core.Subquery{
			SubqueryDetails: &core.SubqueryDetails{
				Timestamp:          core.TimeFromTimestamp(expr.Timestamp),
				Offset:             expr.OriginalOffset,
				Range:              expr.Range,
				Step:               expr.Step,
				ExpressionPosition: core.PositionRangeFrom(expr.PositionRange()),
			},
		}

		childTimeRange := subquery.ChildrenTimeRange(timeRange)

		inner, err := p.nodeFromExpr(expr.Expr, childTimeRange)
		if err != nil {
			return nil, err
		}

		subquery.Inner = inner
		return subquery, nil

	case *parser.UnaryExpr:
		inner, err := p.nodeFromExpr(expr.Expr, timeRange)
		if err != nil {
			return nil, err
		}

		if expr.Op == parser.ADD {
			// +(anything) is the same as (anything), so don't bother creating a unary expression node.
			return inner, nil
		}

		op, err := core.UnaryOperationFrom(expr.Op)
		if err != nil {
			return nil, err
		}

		unaryExpr := &core.UnaryExpression{
			Inner: inner,
			UnaryExpressionDetails: &core.UnaryExpressionDetails{
				Op:                 op,
				ExpressionPosition: core.PositionRangeFrom(expr.PositionRange()),
			},
		}

		// Unary negation of vectors drops the __name__ label, so wrap in DeduplicateAndMerge.
		if expr.Op == parser.SUB && expr.Expr.Type() == parser.ValueTypeVector {
			return &core.DeduplicateAndMerge{
				Inner:                      unaryExpr,
				DeduplicateAndMergeDetails: &core.DeduplicateAndMergeDetails{},
			}, nil
		}

		return unaryExpr, nil

	case *parser.NumberLiteral:
		return &core.NumberLiteral{
			NumberLiteralDetails: &core.NumberLiteralDetails{
				Value:              expr.Val,
				ExpressionPosition: core.PositionRangeFrom(expr.PositionRange()),
			},
		}, nil

	case *parser.StringLiteral:
		return &core.StringLiteral{
			StringLiteralDetails: &core.StringLiteralDetails{
				Value:              expr.Val,
				ExpressionPosition: core.PositionRangeFrom(expr.PositionRange()),
			},
		}, nil

	case *parser.ParenExpr:
		return p.nodeFromExpr(expr.Expr, timeRange)

	case *parser.StepInvariantExpr:
		inner, err := p.nodeFromExpr(expr.Expr, timeRange)
		if err != nil {
			return nil, err
		}

		// There is no advantage to wrapping a query in a step invariant when the evaluation collapses
		// to zero or one timestamps (instant queries, range queries whose start == end, or empty
		// subquery ranges with start > end).
		// For range queries spanning multiple timestamps, preserve the wrapper even when the step count
		// is 1 (i.e. the step is larger than the range), as it still affects query semantics — for example,
		// whether warnings like "sort is ineffective for range queries" should be emitted by functions
		// nested inside the step-invariant subtree.
		if timeRange.StartT >= timeRange.EndT {
			return inner, nil
		}

		if resultType, err := inner.ResultType(); err != nil {
			return nil, err
		} else if resultType != parser.ValueTypeVector && resultType != parser.ValueTypeScalar {
			// If the query was wrapped in a step-invariant expression and this branch is reached, the inner expression must be a
			// subquery or range vector selector that returns a range vector at a fixed evaluation timestamp. For example:
			// metric[3m:1m] @ 100, metric[3m] @ 100, or the range vector selector in
			// quantile_over_time(scalar(arg), metric[3m] @ 100).
			//
			// Both the range vector selector and subquery operators handle this scenario themselves, and we don't need to
			// wrap them in a step-invariant expression operator, so we don't bother wrapping them in a step-invariant node
			// either.
			return inner, nil
		}

		p.planningMetricsTracker.StepInvariantTracker.OnStepInvariantExpressionAdded(timeRange.StepCount)

		return &core.StepInvariantExpression{
			Inner:                          inner,
			StepInvariantExpressionDetails: &core.StepInvariantExpressionDetails{},
		}, nil

	default:
		return nil, fmt.Errorf("unknown expression type: %T", expr)
	}
}

func (p *QueryPlanner) funcArgFromExpr(fn functions.Function, idx int, expr parser.Expr, timeRange types.QueryTimeRange) (planning.Node, error) {
	if fn == functions.FUNCTION_INFO && idx == 1 {
		return p.dataLabelSelectorFromExpr(expr)
	}

	return p.nodeFromExpr(expr, timeRange)
}

func (p *QueryPlanner) dataLabelSelectorFromExpr(expr parser.Expr) (planning.Node, error) {
	v, ok := expr.(*parser.VectorSelector)
	if !ok {
		return nil, fmt.Errorf("expected second argument of info() to be a VectorSelector, got %T", expr)
	}

	return &core.DataLabelSelector{
		DataLabelSelectorDetails: &core.DataLabelSelectorDetails{
			Matchers:           core.LabelMatchersFromPrometheusType(v.LabelMatchers),
			ExpressionPosition: core.PositionRangeFrom(v.PosRange),
		},
	}, nil
}

func findFunction(name string) (functions.Function, bool) {
	f, ok := functions.FromPromQLName(name)
	if !ok {
		return functions.FUNCTION_UNKNOWN, false
	}

	if _, ok := functions.RegisteredFunctions[f]; ok {
		return f, true
	}

	return functions.FUNCTION_UNKNOWN, false
}

// functionNeedsDeduplication checks if a function needs deduplication and merge operator.
// This is determined by whether the function drops the __name__ label or otherwise manipulates it.
func functionNeedsDeduplication(fnc functions.Function) bool {
	switch fnc {
	// Functions that need deduplication (manipulate labels)
	case
		// Time transformation functions
		functions.FUNCTION_DAY_OF_MONTH,
		functions.FUNCTION_DAY_OF_WEEK,
		functions.FUNCTION_DAY_OF_YEAR,
		functions.FUNCTION_DAYS_IN_MONTH,
		functions.FUNCTION_HOUR,
		functions.FUNCTION_MINUTE,
		functions.FUNCTION_MONTH,
		functions.FUNCTION_YEAR,
		// Range vector functions
		functions.FUNCTION_AVG_OVER_TIME,
		functions.FUNCTION_CHANGES,
		functions.FUNCTION_COUNT_OVER_TIME,
		functions.FUNCTION_DELTA,
		functions.FUNCTION_DERIV,
		functions.FUNCTION_IDELTA,
		functions.FUNCTION_INCREASE,
		functions.FUNCTION_IRATE,
		functions.FUNCTION_MAD_OVER_TIME,
		functions.FUNCTION_MAX_OVER_TIME,
		functions.FUNCTION_MIN_OVER_TIME,
		functions.FUNCTION_PRESENT_OVER_TIME,
		functions.FUNCTION_QUANTILE_OVER_TIME,
		functions.FUNCTION_RATE,
		functions.FUNCTION_RESETS,
		functions.FUNCTION_STDDEV_OVER_TIME,
		functions.FUNCTION_STDVAR_OVER_TIME,
		functions.FUNCTION_SUM_OVER_TIME,
		functions.FUNCTION_TS_OF_FIRST_OVER_TIME,
		functions.FUNCTION_TS_OF_LAST_OVER_TIME,
		functions.FUNCTION_TS_OF_MAX_OVER_TIME,
		functions.FUNCTION_TS_OF_MIN_OVER_TIME,
		// Instant vector transformations
		functions.FUNCTION_ABS,
		functions.FUNCTION_ACOS,
		functions.FUNCTION_ACOSH,
		functions.FUNCTION_ASIN,
		functions.FUNCTION_ASINH,
		functions.FUNCTION_ATAN,
		functions.FUNCTION_ATANH,
		functions.FUNCTION_CEIL,
		functions.FUNCTION_COS,
		functions.FUNCTION_COSH,
		functions.FUNCTION_DEG,
		functions.FUNCTION_EXP,
		functions.FUNCTION_FLOOR,
		functions.FUNCTION_LN,
		functions.FUNCTION_LOG10,
		functions.FUNCTION_LOG2,
		functions.FUNCTION_RAD,
		functions.FUNCTION_SGN,
		functions.FUNCTION_SIN,
		functions.FUNCTION_SINH,
		functions.FUNCTION_SQRT,
		functions.FUNCTION_TAN,
		functions.FUNCTION_TANH,
		functions.FUNCTION_CLAMP,
		functions.FUNCTION_CLAMP_MAX,
		functions.FUNCTION_CLAMP_MIN,
		functions.FUNCTION_ROUND,
		functions.FUNCTION_PREDICT_LINEAR,
		functions.FUNCTION_TIMESTAMP,
		functions.FUNCTION_DOUBLE_EXPONENTIAL_SMOOTHING,
		// Histogram functions
		functions.FUNCTION_HISTOGRAM_AVG,
		functions.FUNCTION_HISTOGRAM_COUNT,
		functions.FUNCTION_HISTOGRAM_FRACTION,
		functions.FUNCTION_HISTOGRAM_QUANTILE,
		functions.FUNCTION_HISTOGRAM_QUANTILES,
		functions.FUNCTION_HISTOGRAM_STDDEV,
		functions.FUNCTION_HISTOGRAM_STDVAR,
		functions.FUNCTION_HISTOGRAM_SUM,
		// Label manipulation functions
		functions.FUNCTION_LABEL_JOIN,
		functions.FUNCTION_LABEL_REPLACE,
		// Adaptive metrics reserved functions
		functions.FUNCTION_ADAPTIVE_METRICS_RESERVED_1,
		functions.FUNCTION_ADAPTIVE_METRICS_RESERVED_2:
		return true

	// Functions that do NOT need deduplication (don't manipulate labels or are guaranteed to return only one series)
	case
		functions.FUNCTION_ABSENT,
		functions.FUNCTION_ABSENT_OVER_TIME,
		functions.FUNCTION_FIRST_OVER_TIME,
		functions.FUNCTION_INFO,
		functions.FUNCTION_LAST_OVER_TIME,
		functions.FUNCTION_MAX_OF,
		functions.FUNCTION_MIN_OF,
		functions.FUNCTION_PI,
		functions.FUNCTION_SCALAR,
		functions.FUNCTION_SHARDING_AVG,    // Passes through the result of sum()/count() unchanged.
		functions.FUNCTION_SHARDING_CONCAT, // Might return duplicate series, but this is OK and desired, and aggregation operators will handle this correctly.
		functions.FUNCTION_SORT,
		functions.FUNCTION_SORT_BY_LABEL,
		functions.FUNCTION_SORT_BY_LABEL_DESC,
		functions.FUNCTION_SORT_DESC,
		functions.FUNCTION_TIME,
		functions.FUNCTION_VECTOR:
		return false

	case functions.FUNCTION_UNKNOWN:
		return false

	default:
		panic(fmt.Sprintf("functionNeedsDeduplication: unexpected function %v", fnc))
	}
}

type NoopPlanningObserver struct{}

func (n NoopPlanningObserver) OnASTStageComplete(string, parser.Expr, time.Duration) error {
	// Nothing to do.
	return nil
}

func (n NoopPlanningObserver) OnAllASTStagesComplete(parser.Expr) error {
	// Nothing to do.
	return nil
}

func (n NoopPlanningObserver) OnPlanningStageComplete(string, *planning.QueryPlan, time.Duration) error {
	// Nothing to do.
	return nil
}

func (n NoopPlanningObserver) OnAllPlanningStagesComplete(*planning.QueryPlan) error {
	// Nothing to do.
	return nil
}

type QueryPlanVersionProvider interface {
	GetMaximumSupportedQueryPlanVersion(ctx context.Context) (planning.QueryPlanVersion, error)
}

// NewStaticQueryPlanVersionProvider returns a QueryPlanVersionProvider that always returns the given version.
// This is intended to be used only in tests.
func NewStaticQueryPlanVersionProvider(version planning.QueryPlanVersion) QueryPlanVersionProvider {
	return &staticQueryPlanVersionProvider{
		version: version,
	}
}

// NewMaximumSupportedVersionQueryPlanVersionProvider returns a QueryPlanVersionProvider that always returns the maximum supported query plan version.
// This is intended to be used only in tests.
func NewMaximumSupportedVersionQueryPlanVersionProvider() QueryPlanVersionProvider {
	return NewStaticQueryPlanVersionProvider(planning.MaximumSupportedQueryPlanVersion)
}

type staticQueryPlanVersionProvider struct {
	version planning.QueryPlanVersion
}

func (s *staticQueryPlanVersionProvider) GetMaximumSupportedQueryPlanVersion(ctx context.Context) (planning.QueryPlanVersion, error) {
	return s.version, nil
}

func sortImplode(m map[string]struct{}) string {
	tmp := slices.Sorted(maps.Keys(m))
	return strings.Join(tmp, ", ")
}
