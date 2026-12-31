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

func TestCachedSplit_MemoryConsumption(t *testing.T) {
	ctx := t.Context()
	tracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
	parent := &FunctionOverRangeVectorSplit[int]{MemoryConsumptionTracker: tracker}
	steps := []int64{0}

	// The cache tracks the results when it decodes them, and the split releases them.
	const resultsSize = 2 * 8
	require.NoError(t, tracker.IncreaseMemoryConsumption(resultsSize, limiter.RangeVectorSplittingIntermediateResults))

	split, err := NewCachedSplit(ctx, cache.GetResult[int]{
		Results:            []int{1, 2},
		ResultsMemoryBytes: resultsSize,
		Annotations:        querierpb.Annotations{Warnings: []string{"warning"}, Infos: []string{"info 1", "info 2"}},
		Stats: types.EncodedOperatorEvaluationStats{
			TimeRange: types.EncodedQueryTimeRange{IntervalMilliseconds: 1},
			AllSeries: types.EncodedSubsetStats{SamplesProcessedPerStep: steps, SamplesReadIfSubsequentStep: steps, SamplesReadIfFirstStep: steps},
		},
	}, parent)
	require.NoError(t, err)

	// 16 bytes for each of the 3 strings, and 19 bytes for their contents.
	const annotationsSize = 3*16 + 19
	require.Equal(t, uint64(resultsSize+annotationsSize), tracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.RangeVectorSplittingIntermediateResults))

	// Finalize reads the annotations after FinishedReading.
	require.NoError(t, split.FinishedReading(ctx))
	require.Nil(t, split.results)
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

func TestUncachedSplit_UnreadResultsMemoryConsumption(t *testing.T) {
	ctx := t.Context()
	tracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
	trackedBytes := func() uint64 {
		return tracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.RangeVectorSplittingIntermediateResults)
	}

	parent := &FunctionOverRangeVectorSplit[SumOverTimeIntermediate]{
		MemoryConsumptionTracker: tracker,
		codec:                    SumOverTimeCodec,
		generateFunc:             sumOverTimeGenerate,
	}
	split := newTestUncachedSplit(parent, Range{Start: 0, End: 1})

	metadata, err := split.SeriesMetadata(ctx, nil)
	require.NoError(t, err)
	types.SeriesMetadataSlicePool.Put(&metadata, tracker)

	// The split buffers the first series, because the parent reads the second series first.
	results, referencedBytes, err := split.AppendResultsAt(ctx, 1, nil)
	require.NoError(t, err)
	require.Len(t, results, 1)
	tracker.DecreaseMemoryConsumption(referencedBytes, limiter.RangeVectorSplittingIntermediateResults)
	require.Equal(t, split.resultsBytesPerSeries()+SumOverTimeCodec.EstimateReferencedMemory(&results[0]), trackedBytes())

	require.NoError(t, split.FinishedReading(ctx))
	require.Zero(t, trackedBytes(), "results that the parent did not read should be released")

	split.Close()
	require.Zero(t, tracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestFunctionOverRangeVectorSplit_SeriesMetadataMemoryConsumption(t *testing.T) {
	ctx := t.Context()
	tracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
	trackedBytes := func() uint64 {
		return tracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.RangeVectorSplittingSeriesMetadata)
	}

	parent := &FunctionOverRangeVectorSplit[int]{MemoryConsumptionTracker: tracker}
	newSplit := func(series ...labels.Labels) *UncachedSplit[int] {
		return &UncachedSplit[int]{
			ranges:   []Range{{Start: 0, End: 1}},
			operator: operators.NewTestRangeOperator(series, nil, nil, time.Millisecond, tracker),
			parent:   parent,
		}
	}

	series := []labels.Labels{labels.FromStrings("series", "1"), labels.FromStrings("series", "2"), labels.FromStrings("series", "3", "env", "test")}
	// The last split has no series, so it only observes the memory consumption after the other splits are merged.
	lastSplit := &metadataObservingSplit{Split: newSplit(), trackedBytes: trackedBytes}
	parent.splits = []Split[int]{newSplit(series[0], series[1]), newSplit(series[1], series[2]), lastSplit}

	metadata, err := parent.SeriesMetadata(ctx, nil)
	require.NoError(t, err)
	require.Len(t, metadata, len(series))
	types.SeriesMetadataSlicePool.Put(&metadata, tracker)

	require.Equal(t, [][]SplitSeries{{{0, 0}}, {{0, 1}, {1, 0}}, {{1, 1}}}, parent.seriesToSplits)
	// 8 bytes for each series index of the first two splits.
	expectedBytes := 4*8 + types.SliceSize(parent.seriesToSplits)
	for _, splits := range parent.seriesToSplits {
		expectedBytes += types.SliceSize(splits)
	}
	require.Equal(t, expectedBytes, trackedBytes())

	// The map of merged series is only needed during the merge. It has a 16 byte key header, the key and an 8 byte value for
	// each series.
	expectedMapBytes := uint64(0)
	for _, s := range series {
		expectedMapBytes += 16 + 8 + uint64(len(s.Bytes(nil)))
	}
	require.Equal(t, expectedBytes+expectedMapBytes, lastSplit.trackedBytesBefore)

	parent.Close()
	require.Zero(t, tracker.CurrentEstimatedMemoryConsumptionBytes())
}

// metadataObservingSplit records the tracked memory consumption when SeriesMetadata is called.
type metadataObservingSplit struct {
	Split[int]
	trackedBytes       func() uint64
	trackedBytesBefore uint64
}

func (s *metadataObservingSplit) SeriesMetadata(ctx context.Context, matchers types.Matchers) ([]types.SeriesMetadata, error) {
	s.trackedBytesBefore = s.trackedBytes()
	return s.Split.SeriesMetadata(ctx, matchers)
}

// newTestUncachedSplit returns a split for one range and two series. Each series has one histogram.
func newTestUncachedSplit(parent *FunctionOverRangeVectorSplit[SumOverTimeIntermediate], r Range) *UncachedSplit[SumOverTimeIntermediate] {
	series := []labels.Labels{labels.FromStrings("series", "1"), labels.FromStrings("series", "2")}
	h := &histogram.FloatHistogram{Count: 1, Sum: 1, PositiveSpans: []histogram.Span{{Length: 1}}, PositiveBuckets: []float64{1}}
	data := []types.InstantVectorSeriesData{{Histograms: []promql.HPoint{{T: 1, H: h}}}, {Histograms: []promql.HPoint{{T: 1, H: h}}}}

	return &UncachedSplit[SumOverTimeIntermediate]{
		ranges:              []Range{r},
		operator:            operators.NewTestRangeOperator(series, nil, data, time.Millisecond, parent.MemoryConsumptionTracker),
		parent:              parent,
		rangeResults:        make([][]SumOverTimeIntermediate, 1),
		rangeAnnotations:    []*annotations.Annotations{annotations.New()},
		rangeSeriesMetadata: make([][]int, 1),
		rangeBytes:          make([]uint64, 1),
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

	for _, r := range parent.splitRanges {
		parent.splits = append(parent.splits, newTestUncachedSplit(parent, r))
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
	seriesCount := len(metadata)
	require.Equal(t, 2, seriesCount)
	types.SeriesMetadataSlicePool.Put(&metadata, tracker)

	for range seriesCount {
		_, err := parent.NextSeries(ctx)
		require.NoError(t, err)
		require.Equal(t, types.SliceSize(parent.piecesBuffer)+cacheableBytes(), trackedBytes(), "results of ranges that are not cacheable should be released after each series")
		require.Equal(t, make([]SumOverTimeIntermediate, 3), parent.piecesBuffer[:cap(parent.piecesBuffer)], "released results should not be kept in memory")
		require.Empty(t, parent.splits[0].(*UncachedSplit[SumOverTimeIntermediate]).rangeResults[0], "results of ranges that are not cacheable should not be kept in memory")
	}

	require.NoError(t, parent.FinishedReading(ctx))
	parent.Close()
	require.Zero(t, tracker.CurrentEstimatedMemoryConsumptionBytes())
}
