// SPDX-License-Identifier: AGPL-3.0-only

package core

import (
	"context"
	"fmt"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/parser/posrange"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/streamingpromql/compat"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/functions"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/selectors"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
)

//node:generate
type FunctionCall struct {
	NodeIdentifier
	*FunctionCallDetails
	Args []planning.Node `json:"-" node:"children,labelfmt=param %d"`
}

func (f *FunctionCall) Describe() string {
	if len(f.AbsentLabels) == 0 {
		return fmt.Sprintf("%v(...)", f.Function.PromQLName())
	}

	lbls := mimirpb.FromLabelAdaptersToString(f.AbsentLabels)

	return fmt.Sprintf("%v(...) with labels %v", f.Function.PromQLName(), lbls)
}

func (f *FunctionCall) ChildrenTimeRange(timeRange types.QueryTimeRange) types.QueryTimeRange {
	return timeRange
}

func (f *FunctionCall) Details() proto.Message {
	return f.FunctionCallDetails
}

func (f *FunctionCall) NodeType() planning.NodeType {
	return planning.NODE_TYPE_FUNCTION_CALL
}

func (f *FunctionCall) MergeHints(_ planning.Node) error {
	// Nothing to do.
	return nil
}

func MaterializeFunctionCall(ctx context.Context, f *FunctionCall, materializer *planning.Materializer, timeRange types.QueryTimeRange, params *planning.OperatorParameters) (planning.OperatorFactory, error) {
	fnc, ok := functions.RegisteredFunctions[f.Function]
	if !ok {
		return nil, compat.NewNotSupportedError(fmt.Sprintf("'%v' function", f.Function.PromQLName()))
	}

	children := make([]types.Operator, 0, len(f.Args))
	for _, arg := range f.Args {
		o, err := materializer.ConvertNodeToOperator(ctx, arg, timeRange)
		if err != nil {
			return nil, err
		}

		children = append(children, o)
	}

	var absentLabels labels.Labels

	if f.Function == functions.FUNCTION_ABSENT || f.Function == functions.FUNCTION_ABSENT_OVER_TIME {
		absentLabels = mimirpb.FromLabelAdaptersToLabels(f.AbsentLabels)
	}

	if f.Function == functions.FUNCTION_INFO && len(f.Args) == 2 {
		// Pin the data label selector to the first argument's @/offset (mirroring Prometheus's
		// infoSelectHints), but only when the vector paths share one reference; otherwise leave the
		// per-step default. Done here, not in the operator factory, where nested selectors aren't
		// reachable.
		if dataLabelSelector, ok := children[1].(*functions.DataLabelSelector); ok {
			if ts, offset, uniform := infoSelectTimestampAndOffset(f.Args[0]); uniform {
				dataLabelSelector.Selector.Timestamp = TimestampFromTime(ts)
				dataLabelSelector.Selector.Offset = offset.Milliseconds()
			}
		}
	}

	o, err := fnc.OperatorFactory(children, absentLabels, params, f.GetExpressionPosition().ToPrometheusType(), timeRange)
	if err != nil {
		return nil, err
	}

	return planning.NewSingleUseOperatorFactory(o), nil
}

func (f *FunctionCall) ResultType() (parser.ValueType, error) {
	if fnc, ok := functions.RegisteredFunctions[f.Function]; ok {
		return fnc.ReturnType, nil
	}

	return parser.ValueTypeNone, compat.NewNotSupportedError(fmt.Sprintf("'%v' function", f.Function.PromQLName()))
}

func (f *FunctionCall) QueriedTimeRange(queryTimeRange types.QueryTimeRange, lookbackDelta time.Duration) (planning.QueriedTimeRange, error) {
	timeRange := planning.NoDataQueried()

	for i, arg := range f.Args {
		if f.Function == functions.FUNCTION_INFO && i == 1 {
			// The info data label selector is evaluated as a vector selector at the @ timestamp and
			// offset derived from the first argument (which MaterializeFunctionCall applies to the
			// operator). Reflect that here so the queried range covers the info series' lookback
			// window at the pinned time. A range-selector first argument does not contribute that
			// window itself, so using the selector's own evaluation-time range would miss the info
			// series when routing remote-execution requests.
			timeRange = timeRange.Union(f.infoSeriesQueriedTimeRange(queryTimeRange, lookbackDelta))
			continue
		}

		argTimeRange, err := arg.QueriedTimeRange(queryTimeRange, lookbackDelta)
		if err != nil {
			return planning.NoDataQueried(), err
		}

		timeRange = timeRange.Union(argTimeRange)
	}

	return timeRange, nil
}

// infoSeriesQueriedTimeRange returns the time range over which the info function selects its info
// series. Like MaterializeFunctionCall, it pins to the first argument's @/offset only when the
// vector paths share one reference, so the advertised range matches the operator's fetch.
func (f *FunctionCall) infoSeriesQueriedTimeRange(queryTimeRange types.QueryTimeRange, lookbackDelta time.Duration) planning.QueriedTimeRange {
	ts, offset, uniform := infoSelectTimestampAndOffset(f.Args[0])
	if !uniform {
		ts, offset = nil, 0
	}
	minT, maxT := selectors.ComputeQueriedTimeRange(queryTimeRange, TimestampFromTime(ts), 0, offset.Milliseconds(), lookbackDelta, false, false)
	return planning.NewQueriedTimeRange(timestamp.Time(minT), timestamp.Time(maxT))
}

func (f *FunctionCall) ExpressionPosition() (posrange.PositionRange, error) {
	return f.GetExpressionPosition().ToPrometheusType(), nil
}

func (f *FunctionCall) MinimumRequiredPlanVersion(types.QueryTimeRange) (planning.QueryPlanVersion, error) {
	if f.Function == functions.FUNCTION_START_TIMESTAMP {
		return planning.QueryPlanV23, nil
	}

	return planning.QueryPlanVersionZero, nil
}

// ReadsStartTimestamps returns true if f reads the sample start timestamps of a range vector selector passed
// directly to it, when the query uses start timestamps.
//
// These are the functions for which the Prometheus engine collects start timestamps.
func ReadsStartTimestamps(f functions.Function) bool {
	switch f {
	case functions.FUNCTION_RATE, functions.FUNCTION_INCREASE, functions.FUNCTION_IRATE, functions.FUNCTION_RESETS:
		return true
	default:
		return false
	}
}
