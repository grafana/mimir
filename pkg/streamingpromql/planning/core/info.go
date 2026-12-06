// SPDX-License-Identifier: AGPL-3.0-only

package core

import (
	"context"
	"slices"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/parser/posrange"

	"github.com/grafana/mimir/pkg/streamingpromql/operators/functions"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/selectors"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
)

//node:generate
type DataLabelSelector struct {
	NodeIdentifier
	*DataLabelSelectorDetails
}

// infoSelectTimestampAndOffset returns the @ timestamp and offset the info data label selector
// should use, taken from the first vector or matrix selector in a pre-order traversal of the info
// function's first argument (mirroring Prometheus's infoSelectHints; enclosing subqueries compose
// their offsets until an @ timestamp anchors the reference). uniform is false when the vector paths
// don't all share one reference (mixed references, selector-free vectors, or only scalar selectors),
// in which case the caller must not pin the lookup so enrichment stays step-dependent.
func infoSelectTimestampAndOffset(node planning.Node) (ts *time.Time, offset time.Duration, uniform bool) {
	w := infoReferenceWalk{uniform: true}
	w.inspect(node, nil)
	if !w.found {
		return nil, 0, false
	}
	return w.first.timestamp, w.first.offset, w.uniform && !w.referenceFree
}

type infoSeriesReference struct {
	timestamp *time.Time
	offset    time.Duration
}

func (r infoSeriesReference) equal(other infoSeriesReference) bool {
	if r.timestamp == nil || other.timestamp == nil {
		return r.timestamp == nil && other.timestamp == nil && r.offset == other.offset
	}
	return r.timestamp.Add(-r.offset).Equal(other.timestamp.Add(-other.offset))
}

type infoReferenceWalk struct {
	first         infoSeriesReference
	found         bool
	referenceFree bool
	uniform       bool
}

// inspect records the effective reference of each selector in a vector-producing subtree and
// returns whether it contains any. enclosingSubqueries are those it's nested within, outermost first.
func (w *infoReferenceWalk) inspect(node planning.Node, enclosingSubqueries []*Subquery) bool {
	if valueType, err := node.ResultType(); err != nil || (valueType != parser.ValueTypeVector && valueType != parser.ValueTypeMatrix) {
		// Not a vector-producing data source for enrichment.
		return false
	}

	switch n := node.(type) {
	case *VectorSelector:
		w.addSelector(n.Timestamp, n.Offset, enclosingSubqueries)
		return true
	case *MatrixSelector:
		w.addSelector(n.Timestamp, n.Offset, enclosingSubqueries)
		return true
	case *DataLabelSelector:
		// A nested info's data label selector is selector syntax, not an evaluated vector.
		return false
	}

	if sq, ok := node.(*Subquery); ok {
		enclosingSubqueries = append(enclosingSubqueries, sq)
	}

	hasSelector := false
	for child := range planning.ChildrenIter(node) {
		if w.inspect(child, enclosingSubqueries) {
			hasSelector = true
		}
	}
	if !hasSelector {
		// A selector-free vector follows evaluation time; it can't be pinned by another path.
		w.referenceFree = true
	}
	return hasSelector
}

// addSelector records a selector's reference, composing its enclosing subqueries' offsets and
// innermost @ timestamp.
func (w *infoReferenceWalk) addSelector(ts *time.Time, offset time.Duration, enclosingSubqueries []*Subquery) {
	ref := infoSeriesReference{timestamp: ts, offset: offset}
	for i := len(enclosingSubqueries) - 1; ref.timestamp == nil && i >= 0; i-- {
		ref.offset += enclosingSubqueries[i].Offset
		ref.timestamp = enclosingSubqueries[i].Timestamp
	}

	if !w.found {
		w.first = ref
		w.found = true
	} else if !w.first.equal(ref) {
		w.uniform = false
	}
}

func (t *DataLabelSelector) Details() proto.Message {
	return t.DataLabelSelectorDetails
}

func (t *DataLabelSelector) NodeType() planning.NodeType {
	return planning.NODE_TYPE_DATA_LABEL_SELECTOR
}

func (t *DataLabelSelector) MergeHints(other planning.Node) error {
	return nil
}

func (t *DataLabelSelector) Describe() string {
	return describeSelector(t.Matchers, nil, 0, nil, false, false, false, false, nil)
}

func (t *DataLabelSelector) ChildrenTimeRange(timeRange types.QueryTimeRange) types.QueryTimeRange {
	return timeRange
}

func (t *DataLabelSelector) ResultType() (parser.ValueType, error) {
	return parser.ValueTypeVector, nil
}

func (t *DataLabelSelector) QueriedTimeRange(queryTimeRange types.QueryTimeRange, lookbackDelta time.Duration) (planning.QueriedTimeRange, error) {
	// The data label selector for info functions is evaluated using a vector selector
	// at query time so we need to use the same logic as a vector selector when determining
	// the time range here.
	minT, maxT := selectors.ComputeQueriedTimeRange(queryTimeRange, nil, 0, 0, lookbackDelta, false, false)
	return planning.NewQueriedTimeRange(timestamp.Time(minT), timestamp.Time(maxT)), nil
}

func (t *DataLabelSelector) ExpressionPosition() (posrange.PositionRange, error) {
	return t.DataLabelSelectorDetails.ExpressionPosition.ToPrometheusType(), nil
}

func (t *DataLabelSelector) MinimumRequiredPlanVersion(types.QueryTimeRange) (planning.QueryPlanVersion, error) {
	return planning.QueryPlanV12, nil
}

func MaterializeDataLabelSelector(_ context.Context, t *DataLabelSelector, _ *planning.Materializer, timeRange types.QueryTimeRange, params *planning.OperatorParameters) (planning.OperatorFactory, error) {
	selector := &selectors.Selector{
		Queryable:                params.Queryable,
		TimeRange:                timeRange,
		LookbackDelta:            params.QueryParameters.LookbackDelta,
		Matchers:                 LabelMatchersToOperatorType(t.Matchers),
		EagerLoad:                params.EagerLoadSelectors,
		ExpressionPosition:       t.GetExpressionPosition().ToPrometheusType(),
		MemoryConsumptionTracker: params.MemoryConsumptionTracker,
	}

	// Only collect per-node stats if we've been asked to explain the cost of the query,
	// otherwise pass a node ID of 0 which disables collecting per-node stats.
	var planningNodeId int64
	if slices.Contains(params.QueryParameters.Explain, types.EXPLAIN_VALUE_COST) {
		planningNodeId = t.GetNodeId()
	}

	vectorSelector := selectors.NewInstantVectorSelector(
		selector,
		params.MemoryConsumptionTracker,
		false, // returnSampleTimestamps
		true,  // returnSampleTimestampsPreserveHistograms
		planningNodeId,
	)

	return planning.NewSingleUseOperatorFactory(&functions.DataLabelSelector{InstantVectorSelector: vectorSelector}), nil

}

// infoFilterPushdownPlan checks whether an info() call with innerNode and dataSel is eligible
// for speculative info-first filter pushdown, returning the inner selector's existing identifying
// matchers and whether job or instance is already exact-matched.
func infoFilterPushdownPlan(innerNode planning.Node, dataSel *DataLabelSelector, enableDelayedNameRemoval bool) (innerIdentifyingMatchers types.Matchers, exactJob, exactInstance, eligible bool) {
	var infoNameMatchers []*labels.Matcher
	hasNonEmptyDataLabelMatcher := false

	for _, m := range LabelMatchersToOperatorType(dataSel.Matchers) {
		pm, err := m.ToPrometheusType()
		if err != nil {
			return nil, false, false, false
		}
		if m.Name == model.MetricNameLabel {
			infoNameMatchers = append(infoNameMatchers, pm)
		} else if !pm.Matches("") {
			hasNonEmptyDataLabelMatcher = true
		}
	}

	// Require at least one __name__ matcher on the info selector (so the speculative fetch stays
	// scoped to info metrics) and at least one non-empty data label matcher (otherwise inner
	// series without matching info series are still emitted unchanged).
	if len(infoNameMatchers) == 0 || !hasNonEmptyDataLabelMatcher {
		return nil, false, false, false
	}

	effectiveNameMatchers := functions.EffectiveInfoNameMatchers(infoNameMatchers)

	// Unwrap transparent operators that preserve labels and forward pushed matchers directly to
	// the inner selector.
	sawInnerDropName := false
	node := innerNode
unwrap:
	for {
		switch n := node.(type) {
		case *DeduplicateAndMerge:
			node = n.Inner
		case *StepInvariantExpression:
			node = n.Inner
		case *DropName:
			sawInnerDropName = true
			node = n.Inner
		default:
			break unwrap
		}
	}

	var selectorMatchers types.Matchers
	dropsNameBeforeInfo := false

	switch n := node.(type) {
	case *VectorSelector:
		if len(n.Subsets) > 0 {
			return nil, false, false, false
		}
		selectorMatchers = LabelMatchersToOperatorType(n.Matchers)
	case *FunctionCall:
		ms, funcDropsName, ok := eligibleRangeVectorFunctionMatrixSelector(n)
		if !ok || len(ms.Subsets) > 0 {
			return nil, false, false, false
		}
		// Under delayed name removal, FunctionOverRangeVector leaves __name__ intact on
		// SeriesMetadata.Labels and sets DropName=true unless an explicit DropName node sits
		// between it and info().
		dropsNameBeforeInfo = funcDropsName && (!enableDelayedNameRemoval || sawInnerDropName)
		selectorMatchers = LabelMatchersToOperatorType(ms.Matchers)
	default:
		return nil, false, false, false
	}

	// Ensure no inner series could be ignored by InfoFunction.identifyIgnoreSeries (which passes
	// ignored info series through unchanged regardless of data label matchers).
	if dropsNameBeforeInfo {
		if infoNameMatchersMatch(effectiveNameMatchers, "") {
			return nil, false, false, false
		}
	} else {
		hasSafeExactName := false
		for _, m := range selectorMatchers {
			if m.Name == model.MetricNameLabel && m.Type == labels.MatchEqual {
				if infoNameMatchersMatch(effectiveNameMatchers, m.Value) {
					return nil, false, false, false
				}
				hasSafeExactName = true
			}
		}
		if !hasSafeExactName {
			return nil, false, false, false
		}
	}

	for _, m := range selectorMatchers {
		switch m.Name {
		case "job":
			innerIdentifyingMatchers = append(innerIdentifyingMatchers, m)
			if m.Type == labels.MatchEqual {
				exactJob = true
			}
		case "instance":
			innerIdentifyingMatchers = append(innerIdentifyingMatchers, m)
			if m.Type == labels.MatchEqual {
				exactInstance = true
			}
		}
	}

	if exactJob && exactInstance {
		// Both identifying labels are already exact-matched on the inner selector, so pushing
		// down from info series cannot narrow it further.
		return nil, false, false, false
	}

	return innerIdentifyingMatchers, exactJob, exactInstance, true
}

// eligibleRangeVectorFunctionMatrixSelector returns the MatrixSelector argument of a
// label-preserving range-vector function call (and whether that function drops __name__),
// or ok=false if fc is not eligible for info() filter pushdown.
func eligibleRangeVectorFunctionMatrixSelector(fc *FunctionCall) (ms *MatrixSelector, dropsName, ok bool) {
	var matrixArg planning.Node

	switch fc.Function {
	case functions.FUNCTION_FIRST_OVER_TIME, functions.FUNCTION_LAST_OVER_TIME:
		if len(fc.Args) != 1 {
			return nil, false, false
		}
		matrixArg = fc.Args[0]
		dropsName = false

	case functions.FUNCTION_AVG_OVER_TIME,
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
		functions.FUNCTION_RATE,
		functions.FUNCTION_RESETS,
		functions.FUNCTION_STDDEV_OVER_TIME,
		functions.FUNCTION_STDVAR_OVER_TIME,
		functions.FUNCTION_SUM_OVER_TIME,
		functions.FUNCTION_TS_OF_FIRST_OVER_TIME,
		functions.FUNCTION_TS_OF_LAST_OVER_TIME,
		functions.FUNCTION_TS_OF_MAX_OVER_TIME,
		functions.FUNCTION_TS_OF_MIN_OVER_TIME:
		if len(fc.Args) != 1 {
			return nil, false, false
		}
		matrixArg = fc.Args[0]
		dropsName = true

	case functions.FUNCTION_QUANTILE_OVER_TIME:
		// Require the scalar quantile argument to be a NumberLiteral so short-circuiting the
		// inner subtree cannot skip evaluating a dynamic scalar expression.
		if len(fc.Args) != 2 {
			return nil, false, false
		}
		if _, isLiteral := fc.Args[0].(*NumberLiteral); !isLiteral {
			return nil, false, false
		}
		matrixArg = fc.Args[1]
		dropsName = true

	case functions.FUNCTION_PREDICT_LINEAR:
		if len(fc.Args) != 2 {
			return nil, false, false
		}
		if _, isLiteral := fc.Args[1].(*NumberLiteral); !isLiteral {
			return nil, false, false
		}
		matrixArg = fc.Args[0]
		dropsName = true

	case functions.FUNCTION_DOUBLE_EXPONENTIAL_SMOOTHING:
		if len(fc.Args) != 3 {
			return nil, false, false
		}
		if _, isLiteral := fc.Args[1].(*NumberLiteral); !isLiteral {
			return nil, false, false
		}
		if _, isLiteral := fc.Args[2].(*NumberLiteral); !isLiteral {
			return nil, false, false
		}
		matrixArg = fc.Args[0]
		dropsName = true

	default:
		// Explicitly excludes absent_over_time (synthesizes a series when input is empty) and
		// all non-range-vector functions.
		return nil, false, false
	}

	ms, ok = matrixArg.(*MatrixSelector)
	if !ok {
		return nil, false, false
	}
	return ms, dropsName, true
}

func infoNameMatchersMatch(matchers []*labels.Matcher, value string) bool {
	for _, m := range matchers {
		if !m.Matches(value) {
			return false
		}
	}
	return true
}
