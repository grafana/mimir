// SPDX-License-Identifier: AGPL-3.0-only

package rangevectorsplitting

import (
	"testing"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
)

func TestEstimateReferencedMemory(t *testing.T) {
	newHistogram := func() *mimirpb.Histogram {
		h := mimirpb.FromFloatHistogramToHistogramProto(0, &histogram.FloatHistogram{
			PositiveSpans:   []histogram.Span{{Length: 3}},
			PositiveBuckets: []float64{1, 2, 3},
			NegativeSpans:   []histogram.Span{{Length: 1}, {Offset: 1, Length: 1}},
			NegativeBuckets: []float64{1, 2},
			CustomValues:    []float64{1},
		})
		return &h
	}

	const (
		sampleSize = 16
		// 248 bytes for the Histogram, 8 for each of the two counts, 8 for each of the 3 spans, and 8 for each of the 6 values.
		histogramSize = 248 + 2*8 + 3*8 + 6*8
	)
	shared := newHistogram()

	require.Zero(t, RateCodec.EstimateReferencedMemory(&RateIntermediate{}))
	require.Equal(t, uint64(2*sampleSize), RateCodec.EstimateReferencedMemory(&RateIntermediate{FirstSample: &mimirpb.FloatSample{}, LastSample: &mimirpb.FloatSample{}}))
	require.Equal(t, uint64(3*histogramSize), RateCodec.EstimateReferencedMemory(&RateIntermediate{FirstHistogram: newHistogram(), LastHistogram: newHistogram(), DeltaHistogram: newHistogram()}))
	require.Equal(t, uint64(histogramSize), RateCodec.EstimateReferencedMemory(&RateIntermediate{FirstHistogram: shared, LastHistogram: shared}), "a shared histogram should be counted once")

	sharedBounds := newHistogram()
	sharedBounds.CustomValues = shared.CustomValues
	require.Equal(t, uint64(2*histogramSize-8), RateCodec.EstimateReferencedMemory(&RateIntermediate{LastHistogram: shared, DeltaHistogram: sharedBounds}), "shared custom bucket bounds should be counted once")
	require.Equal(t, uint64(2*histogramSize-8), SumOverTimeCodec.EstimateReferencedMemory(&SumOverTimeIntermediate{SumH: shared, CompH: sharedBounds}), "shared custom bucket bounds should be counted once")
	require.Equal(t, uint64(2*histogramSize-8), AvgOverTimeCodec.EstimateReferencedMemory(&AvgOverTimeIntermediate{AvgH: shared, CompH: sharedBounds}), "shared custom bucket bounds should be counted once")

	require.Zero(t, SumOverTimeCodec.EstimateReferencedMemory(&SumOverTimeIntermediate{HasFloat: true}))
	require.Equal(t, uint64(2*histogramSize), SumOverTimeCodec.EstimateReferencedMemory(&SumOverTimeIntermediate{SumH: newHistogram(), CompH: newHistogram()}))
	require.Equal(t, uint64(2*histogramSize), AvgOverTimeCodec.EstimateReferencedMemory(&AvgOverTimeIntermediate{AvgH: newHistogram(), CompH: newHistogram()}))
	require.Equal(t, uint64(histogramSize), FirstLastOverTimeCodec.EstimateReferencedMemory(&FirstLastOverTimeIntermediate{H: newHistogram()}))

	require.Zero(t, CountOverTimeCodec.EstimateReferencedMemory(&CountOverTimeIntermediate{HasFloat: true}))
	require.Zero(t, MinMaxOverTimeCodec.EstimateReferencedMemory(&MinMaxOverTimeIntermediate{HasFloat: true}))
	require.Zero(t, PresentOverTimeCodec.EstimateReferencedMemory(&PresentOverTimeIntermediate{Present: true}))
}
