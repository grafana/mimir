// SPDX-License-Identifier: AGPL-3.0-only

package plan

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/grafana/mimir/pkg/streamingpromql/compat"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/functions"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/planning/core"
)

// StartTimestampsOptimizationPass marks the selectors whose sample start timestamps are read by the
// function that consumes them, so that only those selectors collect start timestamps.
//
// It follows the Prometheus engine: a matrix selector collects start timestamps only when it is the direct argument
// of rate, increase, irate or resets. Selectors inside subqueries are marked too, but a subquery's own output carries
// no start timestamps.
//
// A vector selector collects start timestamps only when it is the direct argument of start_timestamp.
// Any other start_timestamp call, or any call when the query doesn't use start timestamps, returns an empty result,
// so the pass replaces it with a no-op.
//
// It must run after range vector splitting, which leaves rate and increase unsplit while start timestamps are
// enabled, and before common subexpression elimination, which merges the hint when it shares a selector.
type StartTimestampsOptimizationPass struct {
	selectorsMarked prometheus.Counter
	notApplied      *prometheus.CounterVec
}

func NewStartTimestampsOptimizationPass(reg prometheus.Registerer) *StartTimestampsOptimizationPass {
	return &StartTimestampsOptimizationPass{
		selectorsMarked: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "cortex_mimir_query_engine_start_timestamps_selectors_marked_total",
			Help: "Total number of range vector selectors marked to collect sample start timestamps.",
		}),
		notApplied: promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
			Name: "cortex_mimir_query_engine_start_timestamps_not_applied_total",
			Help: "Total number of queries that asked for sample start timestamps but were planned without them.",
		}, []string{"reason"}),
	}
}

func (s *StartTimestampsOptimizationPass) Name() string {
	return "Mark selectors that collect start timestamps"
}

func (s *StartTimestampsOptimizationPass) Apply(_ context.Context, plan *planning.QueryPlan, maximumSupportedQueryPlanVersion planning.QueryPlanVersion) (*planning.QueryPlan, error) {
	enabled := plan.Parameters.StartTimestampsEnabled(maximumSupportedQueryPlanVersion)

	if plan.Parameters.StartTimestampsRequested() && !enabled {
		// Queriers that don't support the hint would ignore it, so don't set it.
		s.notApplied.WithLabelValues("plan_version").Inc()
	}

	settings := startTimestampsSettings{
		requested: plan.Parameters.StartTimestampsRequested(),
		enabled:   enabled,
		// start_timestamp and the hint on vector selectors need a later plan version than the hint on matrix selectors.
		startTimestampFunctionSupported: maximumSupportedQueryPlanVersion >= planning.QueryPlanV23,
	}

	replacement, err := s.applyToNode(plan.Root, settings)
	if err != nil {
		return nil, err
	}

	if replacement != nil {
		plan.Root = replacement
	}

	return plan, nil
}

type startTimestampsSettings struct {
	// requested is whether the query asked for functions to use start timestamps.
	requested bool
	// enabled is whether the query asked for start timestamps and queriers support them on matrix selectors.
	enabled bool
	// startTimestampFunctionSupported is whether queriers support start_timestamp.
	startTimestampFunctionSupported bool
}

// applyToNode marks the selectors below node, and returns a replacement for node if node must be replaced.
func (s *StartTimestampsOptimizationPass) applyToNode(node planning.Node, settings startTimestampsSettings) (planning.Node, error) {
	for idx := range node.ChildCount() {
		replacement, err := s.applyToNode(node.Child(idx), settings)
		if err != nil {
			return nil, err
		}

		if replacement != nil {
			if err := node.ReplaceChild(idx, replacement); err != nil {
				return nil, err
			}
		}
	}

	f, isFunctionCall := node.(*core.FunctionCall)
	if !isFunctionCall {
		return nil, nil
	}

	if f.Function == functions.FUNCTION_START_TIMESTAMP {
		if !settings.requested {
			return &core.NoOp{NoOpDetails: &core.NoOpDetails{}}, nil
		}

		if !settings.startTimestampFunctionSupported {
			// Returning an empty result would be wrong, as the Prometheus engine returns start timestamps.
			return nil, compat.NewNotSupportedError("'start_timestamp' function while queriers don't support it")
		}

		vs, ok := f.Args[0].(*core.VectorSelector)
		if !ok {
			return &core.NoOp{NoOpDetails: &core.NoOpDetails{}}, nil
		}

		vs.ReturnStartTimestamps = true
		// The Prometheus engine ignores the smoothed modifier here. Interpolating would also lose stale markers.
		vs.Smoothed = false
		s.selectorsMarked.Inc()

		return nil, nil
	}

	if settings.enabled && core.ReadsStartTimestamps(f.Function) {
		// The anchored and smoothed modifiers aren't supported yet: the Prometheus engine ignores start timestamps
		// in anchored and smoothed rate and increase, and anchored resets needs its own support.
		// Selectors created by subquery spin-off stand in for a subquery, whose output has no start timestamps.
		if ms, ok := f.Args[0].(*core.MatrixSelector); ok && !ms.Anchored && !ms.Smoothed && !optimize.IsSpunOff(ms) {
			ms.ReturnStartTimestamps = true
			s.selectorsMarked.Inc()
		}
	}

	return nil, nil
}
