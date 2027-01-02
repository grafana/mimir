// SPDX-License-Identifier: AGPL-3.0-only

package ast

import (
	"context"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/schema"

	"github.com/grafana/mimir/pkg/frontend/querymiddleware/astmapper"
)

// NewReorderHistogramAggregationMapper optimizes queries by reordering histogram functions and aggregations
// for more efficient execution.
//
// Known limitation: if series with the same metric name differ only in __type__ or __unit__, the reordered query can
// fail with a duplicate series error where the original does not, because Prometheus' engine drops both together with
// __name__, and MQE is meant to match it. The mapper can't know which values exist in the data, so exact matchers on __name__
// alone are not enough to rule this out. It does skip queries that group by these labels or use non-exact matchers on them.
func NewReorderHistogramAggregationMapper() *astmapper.ASTExprMapperWithState {
	mapper := &reorderHistogramAggregation{}
	return astmapper.NewASTExprMapperWithState(mapper)
}

type reorderHistogramAggregation struct {
	changed bool
}

func (mapper *reorderHistogramAggregation) HasChanged() bool {
	return mapper.changed
}

func (mapper *reorderHistogramAggregation) MapExpr(ctx context.Context, expr parser.Expr) (mapped parser.Expr, finished bool, err error) {
	call, ok := expr.(*parser.Call)
	if !ok || !mapper.isSwitchableCall(call.Func) {
		return expr, false, nil
	}

	if len(call.Args) != 1 {
		return expr, false, nil
	}

	agg, ok := call.Args[0].(*parser.AggregateExpr)
	if !ok || !mapper.isSwitchableAgg(agg.Op) {
		return expr, false, nil
	}

	for _, label := range agg.Grouping {
		if schema.IsMetadataLabel(label) {
			// Do not reorder if __name__, __type__ or __unit__ is used in grouping, as it can lead to incorrect aggregations.
			return expr, false, nil
		}
	}

	if vectorSelectorContainsNonExactMetadataLabelMatcher(agg.Expr) {
		// Do not reorder if any vector selector has a non-exact matcher on __name__, __type__ or __unit__,
		// as it can lead to errors due to duplicate label sets.
		return expr, false, nil
	}

	newExpr := &parser.AggregateExpr{
		Op: agg.Op,
		Expr: &parser.Call{
			Func:     call.Func,
			Args:     []parser.Expr{agg.Expr},
			PosRange: call.PosRange,
		},
		Param:    agg.Param,
		Grouping: agg.Grouping,
		Without:  agg.Without,
		PosRange: agg.PosRange,
	}

	mapper.changed = true

	return newExpr, false, nil
}

func (*reorderHistogramAggregation) isSwitchableCall(callFunc *parser.Function) bool {
	return callFunc.Name == "histogram_sum" || callFunc.Name == "histogram_count"
}

func (*reorderHistogramAggregation) isSwitchableAgg(op parser.ItemType) bool {
	return op == parser.SUM || op == parser.AVG
}

func vectorSelectorContainsNonExactMetadataLabelMatcher(expr parser.Expr) bool {
	switch e := expr.(type) {
	case *parser.VectorSelector:
		for _, matcher := range e.LabelMatchers {
			if schema.IsMetadataLabel(matcher.Name) && matcher.Type != labels.MatchEqual {
				return true
			}
		}
		return false
	case *parser.MatrixSelector:
		return vectorSelectorContainsNonExactMetadataLabelMatcher(e.VectorSelector)
	case *parser.StepInvariantExpr:
		return vectorSelectorContainsNonExactMetadataLabelMatcher(e.Expr)
	case *parser.ParenExpr:
		return vectorSelectorContainsNonExactMetadataLabelMatcher(e.Expr)
	case *parser.UnaryExpr:
		return vectorSelectorContainsNonExactMetadataLabelMatcher(e.Expr)
	case *parser.Call:
		// TODO: Handle more cases in this function and check if we need a separate one for this pass.
		if i, _ := VectorSelectorArgumentIndex(e.Func.Name); i >= 0 {
			if len(e.Args) <= i {
				return false
			}
			return vectorSelectorContainsNonExactMetadataLabelMatcher(e.Args[i])
		}
		// If unsure, don't reorder.
		return true
	case *parser.AggregateExpr:
		return vectorSelectorContainsNonExactMetadataLabelMatcher(e.Expr)
	case *parser.BinaryExpr:
		if vectorSelectorContainsNonExactMetadataLabelMatcher(e.LHS) {
			return true
		}
		return vectorSelectorContainsNonExactMetadataLabelMatcher(e.RHS)
	default:
		// If unsure, don't reorder.
		return true
	}
}
