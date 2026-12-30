// SPDX-License-Identifier: AGPL-3.0-only

package rangevectorsplitting

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/querier/querierpb"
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
