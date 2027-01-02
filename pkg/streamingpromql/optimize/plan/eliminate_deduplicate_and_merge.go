// SPDX-License-Identifier: AGPL-3.0-only

package plan

import (
	"context"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"

	"github.com/grafana/mimir/pkg/streamingpromql/operators/functions"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/planning/core"
	"github.com/grafana/mimir/pkg/util/spanlogger"
)

// EliminateDeduplicateAndMergeOptimizationPass removes redundant DeduplicateAndMerge nodes from the plan.
// DeduplicateAndMerge by default are wrapped around operations which manipulate labels (name-dropping functions, some binary operations, etc) and therefore could produce duplicate series.
// These nodes are unnecessary if it can be proven that each input series produces a unique output series.
// For example, the expression `rate(foo{__type__="gauge", __unit__="bytes"}[5m])` produces only unique series because
// each input series has the same metric name `foo`, type and unit, and each such series must have a unique set of labels.
// Thus, when rate() function drops the name label, the output is still guaranteed to be unique.
// Primary goal of this optimization is to unlock "labels projection" - ability to load only needed labels into memory.
type EliminateDeduplicateAndMergeOptimizationPass struct {
	attempts prometheus.Counter
	modified prometheus.Counter
	logger   log.Logger
}

func NewEliminateDeduplicateAndMergeOptimizationPass(reg prometheus.Registerer, logger log.Logger) *EliminateDeduplicateAndMergeOptimizationPass {
	return &EliminateDeduplicateAndMergeOptimizationPass{
		attempts: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "cortex_mimir_query_engine_eliminate_dedupe_attempted_total",
			Help: "Total number of queries that the optimization pass has attempted to eliminate DeduplicateAndMerge nodes for.",
		}),
		modified: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "cortex_mimir_query_engine_eliminate_dedupe_modified_total",
			Help: "Total number of queries where the optimization pass has been able to eliminate DeduplicateAndMerge nodes for.",
		}),
		logger: logger,
	}
}

func (e *EliminateDeduplicateAndMergeOptimizationPass) Name() string {
	return "Eliminate DeduplicateAndMerge"
}

func (e *EliminateDeduplicateAndMergeOptimizationPass) Apply(ctx context.Context, plan *planning.QueryPlan, _ planning.QueryPlanVersion) (*planning.QueryPlan, error) {
	spanlog := spanlogger.FromContext(ctx, e.logger)
	e.attempts.Inc()

	newRoot, eliminated, err := e.apply(plan.Root, plan.Parameters.EnableDelayedNameRemoval)

	if err != nil {
		return nil, err
	}

	if newRoot != nil {
		plan.Root = newRoot
	}

	if eliminated > 0 {
		spanlog.DebugLog("msg", "eliminated DeduplicateAndMerge node(s)", "eliminated", eliminated)
		e.modified.Inc()
	}

	return plan, nil
}

func (e *EliminateDeduplicateAndMergeOptimizationPass) apply(node planning.Node, delayedNameRemoval bool) (planning.Node, int, error) {
	// Try to eliminate DeduplicateAndMerge nodes in children first.
	var eliminated int

	for idx := range node.ChildCount() {
		replacement, eliminatedInChild, err := e.apply(node.Child(idx), delayedNameRemoval)
		if err != nil {
			return nil, 0, err
		}

		eliminated += eliminatedInChild

		if replacement != nil {
			if err := node.ReplaceChild(idx, replacement); err != nil {
				return nil, 0, err
			}
		}
	}

	deduplicateAndMerge, isDeduplicateAndMerge := node.(*core.DeduplicateAndMerge)
	if !isDeduplicateAndMerge {
		return nil, eliminated, nil
	}

	var (
		ok  bool
		err error
	)

	if delayedNameRemoval {
		ok = canEliminateDeduplicateAndMergeDelayedNameRemoval(deduplicateAndMerge.Inner)
	} else {
		ok, err = canEliminateDeduplicateAndMerge(deduplicateAndMerge.Inner)
	}

	if err != nil {
		return nil, 0, err
	} else if ok {
		eliminated++
		return deduplicateAndMerge.Inner, eliminated, nil
	}

	return nil, eliminated, nil
}

func canEliminateDeduplicateAndMergeDelayedNameRemoval(node planning.Node) bool {
	switch node := node.(type) {
	case *core.BinaryExpression:
		return node.Op != core.BINARY_LOR
	case *core.DropName:
		return areSeriesUniqueDropName(node)
	case *core.FunctionCall:
		if isLabelModifyingFunction(node) {
			return false
		}

		for _, child := range node.Args {
			if !canEliminateDeduplicateAndMergeDelayedNameRemoval(child) {
				return false
			}
		}

		return true
	default:
		return true
	}
}

func canEliminateDeduplicateAndMerge(node planning.Node) (bool, error) {
	switch node := node.(type) {
	case *core.VectorSelector:
		return hasExactNameTypeAndUnitMatchers(node.Matchers), nil
	case *core.MatrixSelector:
		return hasExactNameTypeAndUnitMatchers(node.Matchers), nil
	case *core.FunctionCall:
		if isLabelModifyingFunction(node) {
			return false, nil
		}

		for _, child := range node.Args {
			if ok, err := canEliminateDeduplicateAndMerge(child); err != nil {
				return false, err
			} else if !ok {
				return false, nil
			}
		}

		return areSeriesUniqueFunctionCall(node), nil
	case *core.Subquery:
		return canEliminateDeduplicateAndMerge(node.Inner)
	case *core.UnaryExpression:
		return canEliminateDeduplicateAndMerge(node.Inner)
	case *core.DeduplicateAndMerge, *core.AggregateExpression:
		return true, nil
	case *core.BinaryExpression:
		if node.Op == core.BINARY_LOR {
			return false, nil
		}

		lhsType, err := node.LHS.ResultType()
		if err != nil {
			return false, err
		}

		rhsType, err := node.RHS.ResultType()
		if err != nil {
			return false, err
		}

		isVectorScalar := lhsType != rhsType && (lhsType == parser.ValueTypeScalar || rhsType == parser.ValueTypeScalar)
		if isVectorScalar {
			return false, nil
		}

		return true, nil
	default:
		return false, nil
	}
}

// areSeriesUniqueFunctionCall returns true if the operations between the provided function
// call and any contained selectors are guaranteed to be unique and hence don't need any
// additional DeduplicateAndMerge nodes, false otherwise.
func areSeriesUniqueFunctionCall(node *core.FunctionCall) bool {
	return walkToSelectors(node, func(dedupeNeeded int, path []planning.Node) bool {
		for i := len(path) - 1; i >= 0; i-- {
			switch e := path[i].(type) {
			case *core.FunctionCall:
				if isLabelModifyingFunction(e) {
					// If series are currently unique and we see a call to a label-modifying
					// function (label_replace, label_join or histogram_quantiles), we need
					// _two_ subsequent DeduplicateAndMerge nodes in the query plan. One that
					// ensures that results from the function are unique since it modifies labels
					// and one that ensures results are unique after the __name__ label is dropped.
					if dedupeNeeded == 0 {
						dedupeNeeded += 2
					} else {
						dedupeNeeded++
					}
				}
			case *core.BinaryExpression:
				if e.Op == core.BINARY_LOR {
					dedupeNeeded++
				}
			case *core.DeduplicateAndMerge:
				dedupeNeeded--
			}
		}

		return dedupeNeeded <= 0
	})
}

// areSeriesUniqueDropName returns true if the operations between the DropName operator and any
// contained selectors are guaranteed to be unique and hence don't need any additional
// DeduplicateAndMerge nodes, false otherwise.
func areSeriesUniqueDropName(node *core.DropName) bool {
	return walkToSelectors(node, func(dedupeNeeded int, path []planning.Node) bool {
		for i := len(path) - 1; i >= 0; i-- {
			switch e := path[i].(type) {
			case *core.FunctionCall:
				if isLabelModifyingFunction(e) {
					dedupeNeeded++
				}
			case *core.BinaryExpression:
				dedupeNeeded++
			case *core.DeduplicateAndMerge:
				dedupeNeeded--
			}
		}

		return dedupeNeeded <= 0
	})
}

func walkToSelectors(n planning.Node, examine func(dedupeNeeded int, path []planning.Node) bool) bool {
	unique := true
	sawSelector := false
	sawOr := false

	_ = optimize.Walk(n, optimize.VisitorFunc(func(node planning.Node, path []planning.Node) (bool, error) {
		switch e := node.(type) {
		case *core.VectorSelector:
			sawSelector = true

			var dedupeNeeded int
			if !hasExactNameTypeAndUnitMatchers(e.Matchers) {
				dedupeNeeded = 1
			}

			unique = unique && examine(dedupeNeeded, path)
		case *core.MatrixSelector:
			sawSelector = true

			var dedupeNeeded int
			if !hasExactNameTypeAndUnitMatchers(e.Matchers) {
				dedupeNeeded = 1
			}

			unique = unique && examine(dedupeNeeded, path)
		case *core.BinaryExpression:
			if e.Op == core.BINARY_LOR {
				sawOr = true
			}
		}

		return true, nil
	}))

	// If there are no selectors, examine is never called, so nothing above has checked whether series are unique.
	// Expressions without selectors (such as day_of_week() or vector(time())) produce at most one series with no labels,
	// so they're unique unless combined with `or`, which can emit one series with the same (empty) labels from each side.
	if !sawSelector && sawOr {
		return false
	}

	return unique
}

// isLabelModifyingFunction reports whether the function call sets or rewrites a label based on its
// arguments, and therefore can produce duplicate series. This covers label_replace and label_join,
// as well as histogram_quantiles, which sets a configurable quantile label (its second argument)
// that may collide with an existing label or with another quantile in the same call.
func isLabelModifyingFunction(node planning.Node) bool {
	if funcNode, isFunctionCall := node.(*core.FunctionCall); isFunctionCall {
		fn := funcNode.Function
		return fn == functions.FUNCTION_LABEL_REPLACE || fn == functions.FUNCTION_LABEL_JOIN || fn == functions.FUNCTION_HISTOGRAM_QUANTILES
	}
	return false
}

// hasExactNameTypeAndUnitMatchers returns true if matchers pin the metric name, type and unit labels with exact matchers.
//
// Prometheus' engine drops __type__ and __unit__ together with __name__, so series with the same name that differ
// only in their type or unit become identical. Only pinning all three labels proves that the remaining labels
// distinguish the series.
func hasExactNameTypeAndUnitMatchers(matchers []core.LabelMatcher) bool {
	var hasName, hasType, hasUnit bool

	for _, matcher := range matchers {
		if matcher.Type != labels.MatchEqual {
			continue
		}

		switch matcher.Name {
		case model.MetricNameLabel:
			hasName = true
		case model.MetricTypeLabel:
			hasType = true
		case model.MetricUnitLabel:
			hasUnit = true
		}
	}

	return hasName && hasType && hasUnit
}
