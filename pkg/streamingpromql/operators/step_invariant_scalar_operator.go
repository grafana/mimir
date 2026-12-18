// SPDX-License-Identifier: AGPL-3.0-only

package operators

import (
	"context"
	"fmt"

	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
)

type StepInvariantScalarOperator struct {
	inner                    types.ScalarOperator
	originalTimeRange        types.QueryTimeRange
	memoryConsumptionTracker *limiter.MemoryConsumptionTracker
}

func NewStepInvariantScalarOperator(op types.ScalarOperator, originalTimeRange types.QueryTimeRange, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *StepInvariantScalarOperator {
	return &StepInvariantScalarOperator{
		inner:                    op,
		originalTimeRange:        originalTimeRange,
		memoryConsumptionTracker: memoryConsumptionTracker,
	}
}

func (s *StepInvariantScalarOperator) ExpressionPosition() posrange.PositionRange {
	return s.inner.ExpressionPosition()
}

func (s *StepInvariantScalarOperator) Close() {
	s.inner.Close()
}

func (s *StepInvariantScalarOperator) Prepare(ctx context.Context, params *types.PrepareParams) error {
	return s.inner.Prepare(ctx, params)
}

func (s *StepInvariantScalarOperator) AfterPrepare(ctx context.Context) error {
	return s.inner.AfterPrepare(ctx)
}

func (s *StepInvariantScalarOperator) FinishedReading(ctx context.Context) error {
	return s.inner.FinishedReading(ctx)
}

func (s *StepInvariantScalarOperator) GetValues(ctx context.Context) (types.ScalarData, error) {
	data, err := s.inner.GetValues(ctx)
	if err != nil {
		return types.ScalarData{}, err
	}

	if s.originalTimeRange.IsInstant || s.originalTimeRange.StepCount <= 1 {
		// The inner operator will be evaluated at T=0, so we still need to set the correct timestamp for any output samples.
		for i := range data.Samples {
			data.Samples[i].T = s.originalTimeRange.StartT
		}

		return data, nil
	}

	// The inner query should be pinned to a single point in time with a single step. We don't expect to have multiple values per series here
	if len(data.Samples) > 1 {
		return types.ScalarData{}, fmt.Errorf("expected a single value series. samples=%d", len(data.Samples))
	}

	if len(data.Samples) == 1 {
		floats, err := types.FPointSlicePool.Get(s.originalTimeRange.StepCount, s.memoryConsumptionTracker)
		if err != nil {
			return types.ScalarData{}, err
		}

		for ts := s.originalTimeRange.StartT; ts <= s.originalTimeRange.EndT; ts += s.originalTimeRange.IntervalMilliseconds {
			floats = append(floats, promql.FPoint{
				T: ts,
				F: data.Samples[0].F,
			})
		}

		types.FPointSlicePool.Put(&data.Samples, s.memoryConsumptionTracker)
		data.Samples = floats
	}

	return data, nil
}

func (s *StepInvariantScalarOperator) Finalize(ctx context.Context) (*types.OperatorEvaluationStats, annotations.Annotations, error) {
	inner, annos, err := s.inner.Finalize(ctx)
	if err != nil {
		return nil, nil, err
	}

	defer inner.Close()
	stats, err := inner.ExtendStepInvariantToFullRange(s.originalTimeRange)
	return stats, annos.WithoutDetails(), err // See StepInvariantInstantVectorOperator.Finalize.
}
