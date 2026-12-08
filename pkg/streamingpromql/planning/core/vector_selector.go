// SPDX-License-Identifier: AGPL-3.0-only

package core

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/parser/posrange"

	"github.com/grafana/mimir/pkg/streamingpromql/operators/selectors"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
)

//node:generate
type VectorSelector struct {
	NodeIdentifier
	*VectorSelectorDetails `node:"hints=SkipHistogramBuckets"`
}

func (v *VectorSelector) Describe() string {
	d := describeSelector(describeSelectorOptions{
		Matchers:             v.Matchers,
		Timestamp:            v.Timestamp,
		Offset:               v.Offset,
		SkipHistogramBuckets: v.SkipHistogramBuckets,
		Smoothed:             v.Smoothed,
		Subsets:              v.Subsets,
	})

	if v.ReturnSampleTimestamps {
		d = d + ", return sample timestamps"
	}

	if v.ReturnSampleTimestampsPreserveHistograms {
		d = d + ", return sample timestamps preserving histograms"
	}

	if v.ReturnStartTimestamps {
		d = d + ", return start timestamps"
	}

	return d
}

func (v *VectorSelector) ChildrenTimeRange(timeRange types.QueryTimeRange) types.QueryTimeRange {
	return timeRange
}

func (v *VectorSelector) Details() proto.Message {
	return v.VectorSelectorDetails
}

func (v *VectorSelector) NodeType() planning.NodeType {
	return planning.NODE_TYPE_VECTOR_SELECTOR
}

func (v *VectorSelector) EquivalentToIgnoringMatchersAndHints(other planning.Node) bool {
	otherVectorSelector, ok := other.(*VectorSelector)

	return ok &&
		((v.Timestamp == nil && otherVectorSelector.Timestamp == nil) || (v.Timestamp != nil && otherVectorSelector.Timestamp != nil && v.Timestamp.Equal(*otherVectorSelector.Timestamp))) &&
		v.Offset == otherVectorSelector.Offset &&
		v.ReturnSampleTimestamps == otherVectorSelector.ReturnSampleTimestamps &&
		v.ReturnSampleTimestampsPreserveHistograms == otherVectorSelector.ReturnSampleTimestampsPreserveHistograms &&
		v.ReturnStartTimestamps == otherVectorSelector.ReturnStartTimestamps &&
		v.Smoothed == otherVectorSelector.Smoothed
}

func (v *VectorSelector) GetMatchers() []LabelMatcher {
	return v.Matchers
}

func (v *VectorSelector) MergeHints(other planning.Node) error {
	otherVectorSelector, ok := other.(*VectorSelector)
	if !ok {
		return fmt.Errorf("cannot merge hints from %T into %T", other, v)
	}

	v.SkipHistogramBuckets = v.SkipHistogramBuckets && otherVectorSelector.SkipHistogramBuckets
	return nil
}

func MaterializeVectorSelector(_ context.Context, v *VectorSelector, _ *planning.Materializer, timeRange types.QueryTimeRange, params *planning.OperatorParameters) (planning.OperatorFactory, error) {
	subsets, err := SubsetsToSelectorType(v.Subsets)
	if err != nil {
		return nil, err
	}

	selector := &selectors.Selector{
		Queryable:                params.Queryable,
		TimeRange:                timeRange,
		Timestamp:                TimestampFromTime(v.Timestamp),
		Offset:                   v.Offset.Milliseconds(),
		LookbackDelta:            params.QueryParameters.LookbackDelta,
		Matchers:                 LabelMatchersToOperatorType(v.Matchers),
		EagerLoad:                params.EagerLoadSelectors,
		SkipHistogramBuckets:     v.SkipHistogramBuckets,
		ExpressionPosition:       v.GetExpressionPosition().ToPrometheusType(),
		MemoryConsumptionTracker: params.MemoryConsumptionTracker,
		Smoothed:                 v.Smoothed,
		Subsets:                  subsets,
		ReturnStartTimestamps:    v.ReturnStartTimestamps,
	}

	// Only collect per-node stats if we've been asked to explain the cost of the query,
	// otherwise pass a node ID of 0 which disables collecting per-node stats.
	var planningNodeId int64
	if slices.Contains(params.QueryParameters.Explain, types.EXPLAIN_VALUE_COST) {
		planningNodeId = v.GetNodeId()
	}

	return planning.NewSingleUseOperatorFactory(selectors.NewInstantVectorSelector(
		selector,
		params.MemoryConsumptionTracker,
		v.ReturnSampleTimestamps,
		v.ReturnSampleTimestampsPreserveHistograms,
		planningNodeId,
	)), nil
}

func (v *VectorSelector) ResultType() (parser.ValueType, error) {
	return parser.ValueTypeVector, nil
}

func (v *VectorSelector) QueriedTimeRange(queryTimeRange types.QueryTimeRange, lookbackDelta time.Duration) (planning.QueriedTimeRange, error) {
	minT, maxT := selectors.ComputeQueriedTimeRange(queryTimeRange, TimestampFromTime(v.Timestamp), 0, v.Offset.Milliseconds(), lookbackDelta, false, v.Smoothed)
	return planning.NewQueriedTimeRange(timestamp.Time(minT), timestamp.Time(maxT)), nil
}

func (v *VectorSelector) ExpressionPosition() (posrange.PositionRange, error) {
	return v.GetExpressionPosition().ToPrometheusType(), nil
}

func (v *VectorSelector) MinimumRequiredPlanVersion(types.QueryTimeRange) (planning.QueryPlanVersion, error) {
	if v.ReturnStartTimestamps {
		return planning.QueryPlanV23, nil
	}
	if v.Smoothed {
		return planning.QueryPlanV4, nil
	}
	return planning.QueryPlanVersionZero, nil
}
