// SPDX-License-Identifier: AGPL-3.0-only

package rangevectorsplitting

import (
	"unsafe"

	"github.com/pkg/errors"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/functions"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
)

var SplitRate = NewSplitOperatorFactory[RateIntermediate](rateGenerate, rateCombine(true), RateCodec, functions.Rate, functions.FUNCTION_RATE)

var SplitIncrease = NewSplitOperatorFactory[RateIntermediate](rateGenerate, rateCombine(false), RateCodec, functions.Increase, functions.FUNCTION_INCREASE)

func rateGenerate(step *types.RangeVectorStepData, emitAnnotation types.EmitAnnotationFunc, _ *limiter.MemoryConsumptionTracker) (RateIntermediate, bool, error) {
	fHead, fTail := step.Floats.UnsafePoints()
	fCount := len(fHead) + len(fTail)

	hHead, hTail := step.Histograms.UnsafePoints()
	hCount := len(hHead) + len(hTail)

	if fCount > 0 && hCount > 0 {
		emitAnnotation(annotations.NewMixedFloatsHistogramsWarning)
		return RateIntermediate{
			SampleCount:      0,
			ForceEmptyResult: true,
		}, true, nil
	}

	if fCount > 0 {
		result, err := rateGenerateFloat(fHead, fTail, fCount)
		return result, true, err
	}

	if hCount > 0 {
		result, err := rateGenerateHistogram(hHead, hTail, hCount, emitAnnotation)
		return result, true, err
	}

	return RateIntermediate{
		SampleCount: 0,
	}, false, nil
}

func rateGenerateFloat(fHead, fTail []promql.FPoint, fCount int) (RateIntermediate, error) {
	firstPoint := fHead[0]

	if fCount == 1 {
		return RateIntermediate{
			FirstSample: &mimirpb.FloatSample{
				TimestampMs: firstPoint.T,
				Value:       firstPoint.F,
			},
			LastSample: &mimirpb.FloatSample{
				TimestampMs: firstPoint.T,
				Value:       firstPoint.F,
			},
			Delta:       0,
			SampleCount: 1,
			IsHistogram: false,
		}, nil
	}

	firstPoint, lastPoint, delta := functions.CalculateFloatDelta(fHead, fTail)

	return RateIntermediate{
		FirstSample: &mimirpb.FloatSample{
			TimestampMs: firstPoint.T,
			Value:       firstPoint.F,
		},
		LastSample: &mimirpb.FloatSample{
			TimestampMs: lastPoint.T,
			Value:       lastPoint.F,
		},
		Delta:       delta,
		SampleCount: int64(fCount),
		IsHistogram: false,
	}, nil
}

func rateGenerateHistogram(hHead, hTail []promql.HPoint, hCount int, emitAnnotation types.EmitAnnotationFunc) (RateIntermediate, error) {
	firstPoint := hHead[0]

	if hCount == 1 {
		if firstPoint.H.CounterResetHint == histogram.GaugeType {
			emitAnnotation(annotations.NewNativeHistogramNotCounterWarning)
		}
		// Copy to avoid sharing memory with ring buffer that may be reused across series
		firstHistProto := mimirpb.FromFloatHistogramToHistogramProto(0, firstPoint.H.Copy())
		return RateIntermediate{
			FirstHistogram:          &firstHistProto,
			LastHistogram:           &firstHistProto,
			FirstHistogramTimestamp: firstPoint.T,
			LastHistogramTimestamp:  firstPoint.T,
			SampleCount:             1,
			IsHistogram:             true,
		}, nil
	}

	originalFirstHistProto := mimirpb.FromFloatHistogramToHistogramProto(0, firstPoint.H.Copy())

	// firstPoint and fpHistCount returned from CalculateHistogramDelta() are ignored and instead use the original
	// first point. CalculateHistogramDelta() will return a first point that could be empty if the second point is a
	// counter reset. This makes sense in the non-split case, but in the split case, in combine, we need to take the
	// delta between the original first sample of a split range and the last sample of the previous range. Using the
	// empty updated firstPoint would result in an incorrect delta calculation.
	_, lastPoint, delta, _, err := functions.CalculateHistogramDelta(hHead, hTail, emitAnnotation)
	if err != nil {
		err = functions.NativeHistogramErrorToAnnotation(err, emitAnnotation)
		if err == nil {
			// Error was converted to annotation (e.g., mixed exponential/custom buckets)
			return RateIntermediate{
				SampleCount:      0,
				ForceEmptyResult: true,
			}, nil
		}
		// Other errors still need to be returned
		return RateIntermediate{}, err
	}

	// Copy to avoid sharing memory with ring buffer that may be reused across series
	lastHistProto := mimirpb.FromFloatHistogramToHistogramProto(0, lastPoint.H.Copy())
	deltaHistProto := mimirpb.FromFloatHistogramToHistogramProto(0, delta)

	return RateIntermediate{
		FirstHistogram:          &originalFirstHistProto,
		LastHistogram:           &lastHistProto,
		FirstHistogramTimestamp: firstPoint.T,
		LastHistogramTimestamp:  lastPoint.T,
		DeltaHistogram:          &deltaHistProto,
		SampleCount:             int64(hCount),
		IsHistogram:             true,
	}, nil
}

func rateCombine(isRate bool) SplitCombineFunc[RateIntermediate] {
	return func(
		pieces []RateIntermediate,
		rangeStart int64,
		rangeEnd int64,
		emitAnnotation types.EmitAnnotationFunc,
		_ *limiter.MemoryConsumptionTracker,
	) (float64, bool, *histogram.FloatHistogram, error) {
		if len(pieces) == 0 {
			return 0, false, nil, nil
		}

		// Check if any split encountered an error condition that should force an empty result
		for _, p := range pieces {
			if p.ForceEmptyResult {
				return 0, false, nil, nil
			}
		}

		var fCount, hCount int64
		// The generate function ensures intermediate results only either have floats or histograms
		for _, p := range pieces {
			if p.SampleCount > 0 {
				if p.IsHistogram {
					hCount += p.SampleCount
				} else {
					fCount += p.SampleCount
				}
			}
		}

		if fCount > 0 && hCount > 0 {
			emitAnnotation(annotations.NewMixedFloatsHistogramsWarning)
			return 0, false, nil, nil
		}

		if hCount > 0 {
			h, err := rateCombineHistogram(pieces, rangeStart, rangeEnd, isRate, emitAnnotation)
			if err != nil {
				err = functions.NativeHistogramErrorToAnnotation(err, emitAnnotation)
				if err == nil {
					return 0, false, nil, nil
				}
			}
			return 0, false, h, err
		}

		if fCount > 0 {
			f, hasFloat, err := rateCombineFloat(pieces, rangeStart, rangeEnd, isRate)
			return f, hasFloat, nil, err
		}

		return 0, false, nil, nil
	}
}

func rateCombineFloat(splits []RateIntermediate, rangeStart int64, rangeEnd int64, isRate bool) (float64, bool, error) {
	startIdx := -1

	for i, split := range splits {
		if split.SampleCount > 0 {
			startIdx = i
			break
		}
	}

	if startIdx == -1 {
		return 0, false, nil // No data
	}

	firstPiece := splits[startIdx]
	firstPoint := promql.FPoint{
		T: firstPiece.FirstSample.TimestampMs,
		F: firstPiece.FirstSample.Value,
	}
	lastPoint := promql.FPoint{
		T: firstPiece.LastSample.TimestampMs,
		F: firstPiece.LastSample.Value,
	}

	totalDelta := firstPiece.Delta
	totalCount := int(firstPiece.SampleCount)

	lastSplitIdx := startIdx
	for i := startIdx + 1; i < len(splits); i++ {
		split := splits[i]
		if split.SampleCount == 0 {
			continue
		}

		if split.FirstSample.Value < splits[lastSplitIdx].LastSample.Value { // Counter reset
			totalDelta += split.FirstSample.Value
		} else {
			interSplitDelta := split.FirstSample.Value - splits[lastSplitIdx].LastSample.Value
			totalDelta += interSplitDelta
		}

		totalDelta += split.Delta
		totalCount += int(split.SampleCount)

		lastPoint = promql.FPoint{
			T: split.LastSample.TimestampMs,
			F: split.LastSample.Value,
		}
		lastSplitIdx = i
	}

	// Need at least 2 samples total to calculate rate
	if totalCount < 2 {
		return 0, false, nil
	}

	rangeSeconds := float64(rangeEnd-rangeStart) / 1000

	result := functions.CalculateFloatRate(
		true,
		isRate,
		rangeStart,
		rangeEnd,
		rangeSeconds,
		firstPoint,
		lastPoint,
		totalDelta,
		totalCount,
		false,
	)

	return result, true, nil
}

func rateCombineHistogram(splits []RateIntermediate, rangeStart int64, rangeEnd int64, isRate bool, emitAnnotation types.EmitAnnotationFunc) (*histogram.FloatHistogram, error) {
	startIdx := -1

	for i, split := range splits {
		if split.SampleCount > 0 && split.IsHistogram {
			startIdx = i
			break
		}
	}

	if startIdx == -1 {
		return nil, nil
	}

	firstPiece := splits[startIdx]

	firstHist := mimirpb.FromFloatHistogramProtoToFloatHistogram(firstPiece.FirstHistogram)
	fpHistCountBeforeReset := firstHist.Count
	totalCount := int(firstPiece.SampleCount)

	var totalDelta *histogram.FloatHistogram
	firstDelta := mimirpb.FromFloatHistogramProtoToFloatHistogram(firstPiece.DeltaHistogram)
	if firstDelta != nil {
		totalDelta = firstDelta.Copy()
	}

	firstPoint := promql.HPoint{
		T: firstPiece.FirstHistogramTimestamp,
		H: firstHist,
	}

	lastPoint := promql.HPoint{
		T: firstPiece.LastHistogramTimestamp,
		H: mimirpb.FromFloatHistogramProtoToFloatHistogram(firstPiece.LastHistogram),
	}

	for i := startIdx + 1; i < len(splits); i++ {
		split := splits[i]
		if split.SampleCount == 0 {
			continue
		}

		// Calculate and add delta between previous and current split
		newFirstHist := mimirpb.FromFloatHistogramProtoToFloatHistogram(split.FirstHistogram)
		if newFirstHist.DetectReset(lastPoint.H) {
			if totalDelta == nil {
				// First histogram we're seeing, copy it to create the accumulator
				totalDelta = newFirstHist.Copy()
			} else {
				_, _, nhcbBoundsReconciled, err := totalDelta.Add(newFirstHist)
				if err != nil {
					return nil, err
				}
				if nhcbBoundsReconciled {
					emitAnnotation(functions.NewAddMismatchedCustomBucketsHistogramInfo)
				}
			}
		} else {
			interSplitDelta := newFirstHist.Copy()
			_, _, nhcbBoundsReconciled, err := interSplitDelta.Sub(lastPoint.H)
			if err != nil {
				return nil, err
			}
			if nhcbBoundsReconciled {
				emitAnnotation(functions.NewSubMismatchedCustomBucketsHistogramInfo)
			}

			if totalDelta == nil {
				totalDelta = interSplitDelta
			} else {
				_, _, nhcbBoundsReconciled, err = totalDelta.Add(interSplitDelta)
				if err != nil {
					return nil, err
				}
				if nhcbBoundsReconciled {
					emitAnnotation(functions.NewAddMismatchedCustomBucketsHistogramInfo)
				}
			}
		}

		// Calculate and add delta within current split
		intraSplitDelta := mimirpb.FromFloatHistogramProtoToFloatHistogram(split.DeltaHistogram)
		if intraSplitDelta != nil {
			if totalDelta == nil {
				totalDelta = intraSplitDelta.Copy()
			} else {
				_, _, nhcbBoundsReconciled, err := totalDelta.Add(intraSplitDelta)
				if err != nil {
					return nil, err
				}
				if nhcbBoundsReconciled {
					emitAnnotation(functions.NewAddMismatchedCustomBucketsHistogramInfo)
				}
			}
		}
		totalCount += int(split.SampleCount)

		lastPoint = promql.HPoint{
			T: split.LastHistogramTimestamp,
			H: mimirpb.FromFloatHistogramProtoToFloatHistogram(split.LastHistogram),
		}
	}

	if totalCount < 2 {
		return nil, nil
	}

	rangeSeconds := float64(rangeEnd-rangeStart) / 1000
	result := functions.CalculateHistogramRate(
		true,
		isRate,
		rangeStart,
		rangeEnd,
		rangeSeconds,
		firstPoint,
		lastPoint,
		totalDelta,
		totalCount,
		fpHistCountBeforeReset,
	)

	return result, nil
}

type rateCodec struct{}

func (c rateCodec) EstimateReferencedMemory(result *RateIntermediate) uint64 {
	size := uint64(0)
	if result.FirstSample != nil {
		size += uint64(unsafe.Sizeof(*result.FirstSample)) // #nosec G103 -- nosemgrep: use-of-unsafe-block
	}
	if result.LastSample != nil {
		size += uint64(unsafe.Sizeof(*result.LastSample)) // #nosec G103 -- nosemgrep: use-of-unsafe-block
	}

	size += estimateHistogramSize(result.FirstHistogram) + estimateHistogramSize(result.DeltaHistogram)
	// rateGenerateHistogram uses the same histogram for both when there is only one sample.
	if result.LastHistogram != result.FirstHistogram {
		size += estimateHistogramSize(result.LastHistogram)
	}
	return size
}

func (c rateCodec) Marshal(results []RateIntermediate) ([]byte, error) {
	listProto := &RateIntermediateList{Results: results}
	listBytes, err := listProto.Marshal()
	if err != nil {
		return nil, errors.Wrap(err, "marshaling rate list")
	}
	return listBytes, nil
}

func (c rateCodec) Unmarshal(bytes []byte) ([]RateIntermediate, error) {
	var listProto RateIntermediateList
	if err := listProto.Unmarshal(bytes); err != nil {
		return nil, errors.Wrap(err, "unmarshaling rate list")
	}
	return listProto.Results, nil
}

var RateCodec = rateCodec{}
