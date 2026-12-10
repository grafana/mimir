// SPDX-License-Identifier: AGPL-3.0-only

package functions

import (
	"context"
	"sort"

	"github.com/facette/natsort"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
)

type SortByLabel struct {
	inner                    types.InstantVectorOperator
	descending               bool
	labels                   []string
	memoryConsumptionTracker *limiter.MemoryConsumptionTracker
	expressionPosition       posrange.PositionRange

	allData        []types.InstantVectorSeriesData // Series data, in the order to be returned
	seriesReturned int                             // Number of series already returned by NextSeries
}

var _ types.InstantVectorOperator = &SortByLabel{}

func NewSortByLabel(
	inner types.InstantVectorOperator,
	descending bool,
	labels []string,
	memoryConsumptionTracker *limiter.MemoryConsumptionTracker,
	expressionPosition posrange.PositionRange,

) *SortByLabel {
	return &SortByLabel{
		inner:                    inner,
		descending:               descending,
		labels:                   labels,
		memoryConsumptionTracker: memoryConsumptionTracker,
		expressionPosition:       expressionPosition,
	}
}

func (s *SortByLabel) SeriesMetadata(ctx context.Context, matchers types.Matchers) ([]types.SeriesMetadata, error) {
	innerMetadata, err := s.inner.SeriesMetadata(ctx, matchers)
	if err != nil {
		return nil, err
	}

	// Read the data of every series, so that we can remove series with no points before sorting. A series with
	// no points isn't in the result, but it can still change the order of the result: with delayed name removal,
	// it can have the same labels as another series once the name is dropped, and then DeduplicateAndMerge can
	// move the merged series to the position of this series.
	s.allData = make([]types.InstantVectorSeriesData, 0, len(innerMetadata))
	nextOutputSeriesIndex := 0

	for idx := range innerMetadata {
		d, err := s.inner.NextSeries(ctx)
		if err != nil {
			return nil, err
		}

		if len(d.Floats) == 0 && len(d.Histograms) == 0 {
			types.PutInstantVectorSeriesData(d, s.memoryConsumptionTracker)
			s.memoryConsumptionTracker.DecreaseMemoryConsumptionForLabels(innerMetadata[idx].Labels)
			continue
		}

		innerMetadata[nextOutputSeriesIndex] = innerMetadata[idx]
		s.allData = append(s.allData, d)
		nextOutputSeriesIndex++
	}

	clear(innerMetadata[nextOutputSeriesIndex:])
	innerMetadata = innerMetadata[:nextOutputSeriesIndex]

	sort.Sort(sortSeriesAndData{
		data:   s.allData,
		series: innerMetadata,
		less:   s.less,
	})

	return innerMetadata, nil
}

func (s *SortByLabel) less(series []types.SeriesMetadata, _ []types.InstantVectorSeriesData, i, j int) bool {
	res := s.lessInner(series[i].Labels, series[j].Labels)
	if s.descending {
		return !res
	}
	return res
}

func (s *SortByLabel) lessInner(a, b labels.Labels) bool {
	for _, lbl := range s.labels {
		val1 := a.Get(lbl)
		val2 := b.Get(lbl)
		if val1 == val2 {
			continue
		}

		if natsort.Compare(val1, val2) {
			return true
		}

		return false
	}

	// If all labels provided as arguments were equal, sort by the full label set. This ensures a
	// consistent ordering and matches the behavior of the Prometheus engine.
	return labels.Compare(a, b) < 0
}

func (s *SortByLabel) NextSeries(_ context.Context) (types.InstantVectorSeriesData, error) {
	if s.seriesReturned >= len(s.allData) {
		return types.InstantVectorSeriesData{}, types.EOS
	}

	data := s.allData[s.seriesReturned]
	s.allData[s.seriesReturned] = types.InstantVectorSeriesData{} // Clear our reference to the data, so it can be garbage collected.
	s.seriesReturned++

	return data, nil
}

func (s *SortByLabel) ExpressionPosition() posrange.PositionRange {
	return s.expressionPosition
}

func (s *SortByLabel) Prepare(ctx context.Context, params *types.PrepareParams) error {
	return s.inner.Prepare(ctx, params)
}

func (s *SortByLabel) AfterPrepare(ctx context.Context) error {
	return s.inner.AfterPrepare(ctx)
}

func (s *SortByLabel) FinishedReading(ctx context.Context) error {
	// Return any remaining data to the pool.
	// Any data in allData that was previously passed to the calling operator by NextSeries does not need to be returned to the pool,
	// as the calling operator is responsible for returning it to the pool.
	for s.seriesReturned < len(s.allData) {
		types.PutInstantVectorSeriesData(s.allData[s.seriesReturned], s.memoryConsumptionTracker)
		s.seriesReturned++
	}

	s.allData = nil

	return s.inner.FinishedReading(ctx)
}

func (s *SortByLabel) Finalize(ctx context.Context) (*types.OperatorEvaluationStats, annotations.Annotations, error) {
	return s.inner.Finalize(ctx)
}

func (s *SortByLabel) Close() {
	s.inner.Close()
}
