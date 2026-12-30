// SPDX-License-Identifier: AGPL-3.0-only

package rangevectorsplitting

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/util/annotations"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/querier/querierpb"
	"github.com/grafana/mimir/pkg/streamingpromql/operators"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/cache"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
)

func TestResultGetter_OutOfOrderAccess(t *testing.T) {
	const totalSeries = 3
	callCount := 0

	nextSeriesFunc := func(ctx context.Context) ([]string, error) {
		callCount++
		if callCount > totalSeries {
			return nil, types.EOS
		}
		return []string{string(rune('A' + callCount - 1))}, nil
	}

	getter := NewResultGetter(nextSeriesFunc)

	result, err := getter.GetResultsAtIdx(context.Background(), 2)
	require.NoError(t, err)
	require.Equal(t, []string{"C"}, result)

	require.Equal(t, 3, callCount)

	result, err = getter.GetResultsAtIdx(context.Background(), 0)
	require.NoError(t, err)
	require.Equal(t, []string{"A"}, result)

	result, err = getter.GetResultsAtIdx(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, []string{"B"}, result)
}

func TestResultGetter_SequentialAccess(t *testing.T) {
	callCount := 0

	nextSeriesFunc := func(ctx context.Context) ([]string, error) {
		callCount++
		if callCount > 3 {
			return nil, types.EOS
		}
		return []string{string(rune('A' + callCount - 1))}, nil
	}

	getter := NewResultGetter(nextSeriesFunc)

	result0, err := getter.GetResultsAtIdx(context.Background(), 0)
	require.NoError(t, err)
	require.Equal(t, []string{"A"}, result0)
	require.Equal(t, 1, callCount)

	result1, err := getter.GetResultsAtIdx(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, []string{"B"}, result1)
	require.Equal(t, 2, callCount)

	result2, err := getter.GetResultsAtIdx(context.Background(), 2)
	require.NoError(t, err)
	require.Equal(t, []string{"C"}, result2)
	require.Equal(t, 3, callCount)
}

func TestCachedSplit_AnnotationsMemoryConsumption(t *testing.T) {
	ctx := t.Context()
	tracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
	parent := &FunctionOverRangeVectorSplit[int]{MemoryConsumptionTracker: tracker}
	steps := []int64{0}

	split, err := NewCachedSplit(ctx, cache.GetResult[int]{
		Annotations: querierpb.Annotations{Warnings: []string{"warning"}, Infos: []string{"info 1", "info 2"}},
		Stats: types.EncodedOperatorEvaluationStats{
			TimeRange: types.EncodedQueryTimeRange{IntervalMilliseconds: 1},
			AllSeries: types.EncodedSubsetStats{SamplesProcessedPerStep: steps, SamplesReadIfSubsequentStep: steps, SamplesReadIfFirstStep: steps},
		},
	}, parent)
	require.NoError(t, err)

	// 16 bytes for each of the 3 strings, and 19 bytes for their contents.
	const annotationsSize = 3*16 + 19
	require.Equal(t, uint64(annotationsSize), tracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.RangeVectorSplittingIntermediateResults))

	// Finalize reads the annotations after FinishedReading.
	require.NoError(t, split.FinishedReading(ctx))
	require.Equal(t, uint64(annotationsSize), tracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.RangeVectorSplittingIntermediateResults))

	split.Close()
	require.Zero(t, tracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestUncachedSplit_SeriesMetadataMemoryConsumption(t *testing.T) {
	series := []labels.Labels{labels.FromStrings("series", "1"), labels.FromStrings("series", "2", "env", "test")}

	// 8 bytes for each series index.
	const indexSize = 2 * 8
	// 32 bytes for each of the 2 SeriesMetadata, and 32 bytes for each of the 3 labels.
	encodedMetadataSize := 2*32 + 3*32 + series[0].ByteSize() + series[1].ByteSize()

	testCases := map[string]struct {
		ranges               []Range
		expectedMetadata     []querierpb.SeriesMetadata
		expectedTrackedBytes uint64
	}{
		"no cacheable ranges": {
			ranges:               []Range{{Start: 0, End: 1}, {Start: 1, End: 2}},
			expectedTrackedBytes: indexSize,
		},
		"some cacheable ranges": {
			ranges: []Range{{Start: 0, End: 1}, {Start: 1, End: 2, Cacheable: true}},
			expectedMetadata: []querierpb.SeriesMetadata{
				{Labels: mimirpb.FromLabelsToLabelAdapters(series[0])},
				{Labels: mimirpb.FromLabelsToLabelAdapters(series[1])},
			},
			expectedTrackedBytes: indexSize + encodedMetadataSize,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			tracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
			split := &UncachedSplit[int]{
				ranges:   tc.ranges,
				operator: operators.NewTestRangeOperator(series, nil, nil, time.Millisecond, tracker),
				parent:   &FunctionOverRangeVectorSplit[int]{MemoryConsumptionTracker: tracker},
			}

			metadata, err := split.SeriesMetadata(ctx, nil)
			require.NoError(t, err)
			require.Len(t, metadata, len(series))
			types.SeriesMetadataSlicePool.Put(&metadata, tracker)

			require.Equal(t, tc.expectedMetadata, split.seriesMetadata)
			require.Equal(t, tc.expectedTrackedBytes, tracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.RangeVectorSplittingSeriesMetadata))

			split.Close()
			require.Zero(t, tracker.CurrentEstimatedMemoryConsumptionBytes())
		})
	}
}

func TestFunctionOverRangeVectorSplit_ResultsMemoryConsumption(t *testing.T) {
	ctx := t.Context()
	tracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
	trackedBytes := func() uint64 {
		return tracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.RangeVectorSplittingIntermediateResults)
	}

	parent := &FunctionOverRangeVectorSplit[SumOverTimeIntermediate]{
		MemoryConsumptionTracker: tracker,
		codec:                    SumOverTimeCodec,
		generateFunc:             sumOverTimeGenerate,
		splitRanges:              []Range{{Start: 0, End: 1}, {Start: 1, End: 2, Cacheable: true}, {Start: 2, End: 3}},
	}

	series := []labels.Labels{labels.FromStrings("series", "1"), labels.FromStrings("series", "2")}
	h := &histogram.FloatHistogram{Count: 1, Sum: 1, PositiveSpans: []histogram.Span{{Length: 1}}, PositiveBuckets: []float64{1}}
	data := []types.InstantVectorSeriesData{{Histograms: []promql.HPoint{{T: 1, H: h}}}, {Histograms: []promql.HPoint{{T: 1, H: h}}}}
	for _, r := range parent.splitRanges {
		parent.splits = append(parent.splits, &UncachedSplit[SumOverTimeIntermediate]{
			ranges:              []Range{r},
			operator:            operators.NewTestRangeOperator(series, nil, data, time.Millisecond, tracker),
			parent:              parent,
			rangeResults:        make([][]SumOverTimeIntermediate, 1),
			rangeAnnotations:    []*annotations.Annotations{annotations.New()},
			rangeSeriesMetadata: make([][]int, 1),
			rangeBytes:          make([]uint64, 1),
		})
	}
	// The cacheable range keeps its results after the parent reads them.
	cacheableBytes := func() uint64 { return parent.splits[1].(*UncachedSplit[SumOverTimeIntermediate]).rangeBytes[0] }

	parent.combineFunc = func(pieces []SumOverTimeIntermediate, _, _ int64, _ types.EmitAnnotationFunc, _ *limiter.MemoryConsumptionTracker) (float64, bool, *histogram.FloatHistogram, error) {
		require.Len(t, pieces, 3)
		uncacheableBytes := SumOverTimeCodec.EstimateReferencedMemory(&pieces[0]) + SumOverTimeCodec.EstimateReferencedMemory(&pieces[2])
		require.NotZero(t, uncacheableBytes)
		require.Equal(t, types.SliceSize(pieces)+cacheableBytes()+uncacheableBytes, trackedBytes(), "results should be tracked while they are combined")
		return 0, false, nil, nil
	}

	metadata, err := parent.SeriesMetadata(ctx, nil)
	require.NoError(t, err)
	types.SeriesMetadataSlicePool.Put(&metadata, tracker)

	for range series {
		_, err := parent.NextSeries(ctx)
		require.NoError(t, err)
		require.Equal(t, types.SliceSize(parent.pieces)+cacheableBytes(), trackedBytes(), "results of ranges that are not cacheable should be released after each series")
	}

	require.NoError(t, parent.FinishedReading(ctx))
	parent.Close()
	require.Zero(t, tracker.CurrentEstimatedMemoryConsumptionBytes())
}
