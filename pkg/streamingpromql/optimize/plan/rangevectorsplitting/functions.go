// SPDX-License-Identifier: AGPL-3.0-only

package rangevectorsplitting

import (
	"math"
	"slices"
	"unsafe"

	"github.com/pkg/errors"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/streamingpromql/floats"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/functions"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
)

// SplitSumOverTime configures the range vector splitting version of sum_over_time().
// In Prometheus, sum_over_time() emits a warning when processing histograms with a mix of CounterReset and
// NotCounterReset hints. This split implementation does not emit these warnings if the mix is between split ranges
// (e.g.  one split range has only histograms with CounterReset hints, the other only NotCounterReset, when combining
// the intermediate results, the implementation unable to detect there is a mix of hints across the split ranges).
// This is because of the additional complexity to do the detection. The counter reset hint is sometimes calculated
// dynamically by comparing the current histogram value to the previous histogram value, rather than just using the hint
// values from storage. In order to properly detect counter resets across split boundaries, we would need to store the
// first and last histogram in each split range within the intermediate result so we can calculate hints at the
// boundaries (similar to how we store raw samples for rate()).
// Additionally, currently counter reset detection logic changes if there's a histogram_count() function wrapping the
// sum_over_time() or not. To support this we would need to propagate this information to the split operator.
// This annotation is only expected to be emitted in rare cases (sum_over_time() is generally expected to be used for
// gauge histograms rather than counter histograms) and counter reset detection is still evolving
// (see https://github.com/prometheus/prometheus/issues/15346), so we choose to be slightly inconsistent with the
// Prometheus for now. The returned result is correct, it's just the warning annotation may occasionally be missing.
var SplitSumOverTime = NewSplitOperatorFactory[SumOverTimeIntermediate](sumOverTimeGenerate, sumOverTimeCombine, SumOverTimeCodec, functions.SumOverTime, functions.FUNCTION_SUM_OVER_TIME)

func sumOverTimeGenerate(
	step *types.RangeVectorStepData,
	emitAnnotation types.EmitAnnotationFunc,
	_ *limiter.MemoryConsumptionTracker,
) (SumOverTimeIntermediate, bool, error) {
	fHead, fTail := step.Floats.UnsafePoints()
	hHead, hTail := step.Histograms.UnsafePoints()

	haveFloats := len(fHead) > 0 || len(fTail) > 0
	haveHistograms := len(hHead) > 0 || len(hTail) > 0

	if !haveFloats && !haveHistograms {
		return SumOverTimeIntermediate{}, false, nil
	}

	// Skip checking if both floats and histograms exist in generate.
	// If we did the check now and returned an empty result for this split range, when combining the ranges we won't
	// know there was a problem with this range and could end up incorrectly adding the empty result to non-empty
	// results from the other ranges.
	// Instead add up both the float and histogram samples and rely on the combine function to handle mixed samples.

	result := SumOverTimeIntermediate{}

	if haveFloats {
		sum, c := 0.0, 0.0
		for _, p := range fHead {
			sum, c = floats.KahanSumInc(p.F, sum, c)
		}
		for _, p := range fTail {
			sum, c = floats.KahanSumInc(p.F, sum, c)
		}

		result.SumF = sum
		// Store compensation separately - compensation could be a lot smaller than sum so adding it to sum now
		// could lose precision. Instead, when combining all the splits we will add both sum and compensation using
		// Kahan summation. As floating-point arithmetic is lossy and we don't perform the exact same operations in
		// split and non-split sum_over_time(), results may not always be exactly identical.
		result.SumC = c
		result.HasFloat = true
	}

	if haveHistograms {
		h, comp, err := functions.KahanSumHistograms(hHead, hTail, emitAnnotation)
		if err != nil {
			if errors.Is(err, histogram.ErrHistogramsIncompatibleSchema) {
				emitAnnotation(annotations.NewMixedExponentialCustomHistogramsWarning)
				return SumOverTimeIntermediate{ForceEmptyResult: true}, true, nil
			}
			return SumOverTimeIntermediate{}, false, err
		}
		histProto := mimirpb.FromFloatHistogramToHistogramProto(0, h)
		result.SumH = &histProto

		if comp != nil {
			compProto := mimirpb.FromFloatHistogramToHistogramProto(0, comp)
			result.CompH = &compProto
		}
	}

	return result, true, nil
}

func sumOverTimeCombine(
	pieces []SumOverTimeIntermediate,
	_ int64,
	_ int64,
	emitAnnotation types.EmitAnnotationFunc,
	_ *limiter.MemoryConsumptionTracker,
) (float64, bool, *histogram.FloatHistogram, error) {
	haveFloats := false
	sumF, c := 0.0, 0.0
	var sumH, compH *histogram.FloatHistogram
	nhcbBoundsReconciledSeen := false

	// addToSumH adds h to the running histogram sum using Kahan summation, so the compensation is retained across pieces
	addToSumH := func(h *histogram.FloatHistogram) error {
		if sumH == nil {
			// First histogram we're seeing, copy it to create the accumulator.
			sumH = h.Copy()
			return nil
		}

		newCompH, _, nhcbBoundsReconciled, err := sumH.KahanAdd(h, compH)
		if err != nil {
			return err
		}

		compH = newCompH
		if nhcbBoundsReconciled {
			nhcbBoundsReconciledSeen = true
		}

		return nil
	}

	for _, p := range pieces {
		if p.ForceEmptyResult {
			return 0, false, nil, nil
		}
		if p.HasFloat {
			haveFloats = true
			sumF, c = floats.KahanSumInc(p.SumF, sumF, c)
			sumF, c = floats.KahanSumInc(p.SumC, sumF, c)
		}
		if p.SumH != nil {
			if err := addToSumH(mimirpb.FromFloatHistogramProtoToFloatHistogram(p.SumH)); err != nil {
				err = functions.NativeHistogramErrorToAnnotation(err, emitAnnotation)
				return 0, false, nil, err
			}

			// CompH is nil for pieces written before compensations were stored, and for pieces with a single sample.
			if p.CompH != nil {
				if err := addToSumH(mimirpb.FromFloatHistogramProtoToFloatHistogram(p.CompH)); err != nil {
					err = functions.NativeHistogramErrorToAnnotation(err, emitAnnotation)
					return 0, false, nil, err
				}
			}
		}
	}

	if haveFloats && sumH != nil {
		emitAnnotation(annotations.NewMixedFloatsHistogramsWarning)
		return 0, false, nil, nil
	}

	if nhcbBoundsReconciledSeen {
		emitAnnotation(functions.NewAggregationMismatchedCustomBucketsHistogramInfo)
	}

	if compH != nil {
		// Use regular Add (not KahanAdd) to apply the final compensation.
		if _, _, _, err := sumH.Add(compH); err != nil {
			err = functions.NativeHistogramErrorToAnnotation(err, emitAnnotation)
			return 0, false, nil, err
		}
	}

	return sumF + c, haveFloats, sumH, nil
}

type sumOverTimeCodec struct{}

func (c sumOverTimeCodec) EstimateReferencedMemory(result *SumOverTimeIntermediate) uint64 {
	return estimateHistogramsSize(result.SumH, result.CompH)
}

func (c sumOverTimeCodec) Marshal(results []SumOverTimeIntermediate) ([]byte, error) {
	listProto := &SumOverTimeIntermediateList{Results: results}
	listBytes, err := listProto.Marshal()
	if err != nil {
		return nil, errors.Wrap(err, "marshaling sum_over_time list")
	}
	return listBytes, nil
}

func (c sumOverTimeCodec) Unmarshal(bytes []byte) ([]SumOverTimeIntermediate, error) {
	var listProto SumOverTimeIntermediateList
	if err := listProto.Unmarshal(bytes); err != nil {
		return nil, errors.Wrap(err, "unmarshaling sum_over_time list")
	}
	return listProto.Results, nil
}

var SumOverTimeCodec = sumOverTimeCodec{}

var SplitCountOverTime = NewSplitOperatorFactory[CountOverTimeIntermediate](
	countOverTimeGenerate,
	countOverTimeCombine,
	CountOverTimeCodec,
	functions.CountOverTime,
	functions.FUNCTION_COUNT_OVER_TIME,
)

func countOverTimeGenerate(step *types.RangeVectorStepData, emitAnnotation types.EmitAnnotationFunc, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) (CountOverTimeIntermediate, bool, error) {
	count, hasValue, _, err := functions.CountOverTime.StepFunc(step, nil, types.QueryTimeRange{}, emitAnnotation, memoryConsumptionTracker)
	if err != nil {
		return CountOverTimeIntermediate{}, false, err
	}
	return CountOverTimeIntermediate{F: count, HasFloat: hasValue}, hasValue, nil
}

func countOverTimeCombine(pieces []CountOverTimeIntermediate, _ int64, _ int64, _ types.EmitAnnotationFunc, _ *limiter.MemoryConsumptionTracker) (float64, bool, *histogram.FloatHistogram, error) {
	totalCount := 0.0
	hasValue := false

	for _, p := range pieces {
		if p.HasFloat {
			hasValue = true
			totalCount += p.F
		}
	}

	return totalCount, hasValue, nil, nil
}

type countOverTimeCodec struct{}

func (c countOverTimeCodec) EstimateReferencedMemory(_ *CountOverTimeIntermediate) uint64 {
	return 0
}

func (c countOverTimeCodec) Marshal(results []CountOverTimeIntermediate) ([]byte, error) {
	listProto := &CountOverTimeIntermediateList{Results: results}
	listBytes, err := listProto.Marshal()
	if err != nil {
		return nil, errors.Wrap(err, "marshaling count_over_time list")
	}
	return listBytes, nil
}

func (c countOverTimeCodec) Unmarshal(bytes []byte) ([]CountOverTimeIntermediate, error) {
	var listProto CountOverTimeIntermediateList
	if err := listProto.Unmarshal(bytes); err != nil {
		return nil, errors.Wrap(err, "unmarshaling count_over_time list")
	}
	return listProto.Results, nil
}

var CountOverTimeCodec = countOverTimeCodec{}

var SplitMinOverTime = NewSplitOperatorFactory[MinMaxOverTimeIntermediate](
	minOverTimeGenerate,
	minOverTimeCombine,
	MinMaxOverTimeCodec,
	functions.MinOverTime,
	functions.FUNCTION_MIN_OVER_TIME,
)

func minOverTimeGenerate(
	step *types.RangeVectorStepData,
	_ types.EmitAnnotationFunc,
	memoryConsumptionTracker *limiter.MemoryConsumptionTracker,
) (MinMaxOverTimeIntermediate, bool, error) {
	// Pass a no-op emitAnnotation: the combine step will handle emitting the mixed float+histogram annotations so we
	// can ignore the annotations emitted in minOverTime().
	f, hasFloat, _, err := functions.MinOverTime.StepFunc(step, nil, types.QueryTimeRange{}, emitAnnotationNoop, memoryConsumptionTracker)
	if err != nil {
		return MinMaxOverTimeIntermediate{}, false, err
	}

	result := MinMaxOverTimeIntermediate{
		F:        f,
		HasFloat: hasFloat,
		// minOverTime() always returns nil histogram, but we need to track if histograms were present so we can emit
		// the proper annotation during combine. If this range only had histograms and the other ranges only had floats,
		// if we didn't track the presence of histograms we can't emit the histogram ignored annotation.
		HasHistogram: step.Histograms.Any(),
	}

	return result, result.HasFloat || result.HasHistogram, nil
}

func minOverTimeCombine(pieces []MinMaxOverTimeIntermediate, _ int64, _ int64, emitAnnotation types.EmitAnnotationFunc, _ *limiter.MemoryConsumptionTracker) (float64, bool, *histogram.FloatHistogram, error) {
	minF := math.NaN()
	hasFloat := false
	hasHistogram := false

	for _, p := range pieces {
		if p.HasFloat {
			hasFloat = true
			if p.F < minF || math.IsNaN(minF) {
				minF = p.F
			}
		}
		if p.HasHistogram {
			hasHistogram = true
		}
	}

	if hasFloat && hasHistogram {
		emitAnnotation(annotations.NewHistogramIgnoredInMixedRangeInfo)
	}

	return minF, hasFloat, nil, nil
}

var SplitMaxOverTime = NewSplitOperatorFactory[MinMaxOverTimeIntermediate](
	maxOverTimeGenerate,
	maxOverTimeCombine,
	MinMaxOverTimeCodec,
	functions.MaxOverTime,
	functions.FUNCTION_MAX_OVER_TIME,
)

func maxOverTimeGenerate(step *types.RangeVectorStepData, _ types.EmitAnnotationFunc, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) (MinMaxOverTimeIntermediate, bool, error) {
	// Pass a no-op emitAnnotation: the combine step will handle emitting the mixed float+histogram annotations so we
	// can ignore the annotations emitted in maxOverTime().
	f, hasFloat, _, err := functions.MaxOverTime.StepFunc(step, nil, types.QueryTimeRange{}, emitAnnotationNoop, memoryConsumptionTracker)
	if err != nil {
		return MinMaxOverTimeIntermediate{}, false, err
	}

	result := MinMaxOverTimeIntermediate{
		F:        f,
		HasFloat: hasFloat,
		// maxOverTime() always returns nil histogram, but we need to track if histograms were present so we can emit
		// the proper annotation during combine. If this range only had histograms and the other ranges only had floats,
		// if we didn't track the presence of histograms we can't emit the histogram ignored annotation.
		HasHistogram: step.Histograms.Any(),
	}

	return result, result.HasFloat || result.HasHistogram, nil
}

func maxOverTimeCombine(pieces []MinMaxOverTimeIntermediate, _ int64, _ int64, emitAnnotation types.EmitAnnotationFunc, _ *limiter.MemoryConsumptionTracker) (float64, bool, *histogram.FloatHistogram, error) {
	hasFloat := false
	hasHistogram := false
	maxF := math.NaN()

	for _, p := range pieces {
		if p.HasFloat {
			hasFloat = true
			if p.F > maxF || math.IsNaN(maxF) {
				maxF = p.F
			}
		}
		if p.HasHistogram {
			hasHistogram = true
		}
	}

	// Emit the same annotation that the non-split version emits when there are both floats and histograms
	if hasFloat && hasHistogram {
		emitAnnotation(annotations.NewHistogramIgnoredInMixedRangeInfo)
	}

	return maxF, hasFloat, nil, nil
}

type minMaxOverTimeCodec struct{}

func (c minMaxOverTimeCodec) EstimateReferencedMemory(_ *MinMaxOverTimeIntermediate) uint64 {
	return 0
}

func (c minMaxOverTimeCodec) Marshal(results []MinMaxOverTimeIntermediate) ([]byte, error) {
	listProto := &MinMaxOverTimeIntermediateList{Results: results}
	listBytes, err := listProto.Marshal()
	if err != nil {
		return nil, errors.Wrap(err, "marshaling min/max_over_time list")
	}
	return listBytes, nil
}

func (c minMaxOverTimeCodec) Unmarshal(bytes []byte) ([]MinMaxOverTimeIntermediate, error) {
	var listProto MinMaxOverTimeIntermediateList
	if err := listProto.Unmarshal(bytes); err != nil {
		return nil, errors.Wrap(err, "unmarshaling min/max_over_time list")
	}
	return listProto.Results, nil
}

var MinMaxOverTimeCodec = minMaxOverTimeCodec{}

var SplitFirstOverTime = NewSplitOperatorFactory[FirstLastOverTimeIntermediate](
	firstOverTimeGenerate,
	firstOverTimeCombine,
	FirstLastOverTimeCodec,
	functions.FirstOverTime,
	functions.FUNCTION_FIRST_OVER_TIME,
)

func firstOverTimeGenerate(step *types.RangeVectorStepData, _ types.EmitAnnotationFunc, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) (FirstLastOverTimeIntermediate, bool, error) {
	f, hasFloat, h, err := functions.FirstOverTime.StepFunc(step, nil, types.QueryTimeRange{}, emitAnnotationNoop, memoryConsumptionTracker)
	if err != nil {
		return FirstLastOverTimeIntermediate{}, false, err
	}

	result := FirstLastOverTimeIntermediate{
		F:        f,
		HasFloat: hasFloat,
	}

	if !hasFloat && h != nil {
		histProto := mimirpb.FromFloatHistogramToHistogramProto(0, h)
		result.H = &histProto
	}

	return result, hasFloat || h != nil, nil
}

func firstOverTimeCombine(pieces []FirstLastOverTimeIntermediate, _ int64, _ int64, _ types.EmitAnnotationFunc, _ *limiter.MemoryConsumptionTracker) (float64, bool, *histogram.FloatHistogram, error) {
	for _, p := range pieces {
		if p.HasFloat {
			return p.F, true, nil, nil
		}
		if p.H != nil {
			return 0, false, mimirpb.FromFloatHistogramProtoToFloatHistogram(p.H).Copy(), nil
		}
	}

	return 0, false, nil, nil
}

var SplitLastOverTime = NewSplitOperatorFactory[FirstLastOverTimeIntermediate](
	lastOverTimeGenerate,
	lastOverTimeCombine,
	FirstLastOverTimeCodec,
	functions.LastOverTime,
	functions.FUNCTION_LAST_OVER_TIME,
)

func lastOverTimeGenerate(step *types.RangeVectorStepData, _ types.EmitAnnotationFunc, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) (FirstLastOverTimeIntermediate, bool, error) {
	f, hasFloat, h, err := functions.LastOverTime.StepFunc(step, nil, types.QueryTimeRange{}, emitAnnotationNoop, memoryConsumptionTracker)
	if err != nil {
		return FirstLastOverTimeIntermediate{}, false, err
	}

	result := FirstLastOverTimeIntermediate{
		F:        f,
		HasFloat: hasFloat,
	}

	if !hasFloat && h != nil {
		histProto := mimirpb.FromFloatHistogramToHistogramProto(0, h)
		result.H = &histProto
	}

	return result, hasFloat || h != nil, nil
}

func lastOverTimeCombine(pieces []FirstLastOverTimeIntermediate, _ int64, _ int64, _ types.EmitAnnotationFunc, _ *limiter.MemoryConsumptionTracker) (float64, bool, *histogram.FloatHistogram, error) {
	for i := len(pieces) - 1; i >= 0; i-- {
		p := pieces[i]
		if p.HasFloat {
			return p.F, true, nil, nil
		}
		if p.H != nil {
			return 0, false, mimirpb.FromFloatHistogramProtoToFloatHistogram(p.H).Copy(), nil
		}
	}

	return 0, false, nil, nil
}

type firstLastOverTimeCodec struct{}

func (c firstLastOverTimeCodec) EstimateReferencedMemory(result *FirstLastOverTimeIntermediate) uint64 {
	return estimateHistogramsSize(result.H)
}

func (c firstLastOverTimeCodec) Marshal(results []FirstLastOverTimeIntermediate) ([]byte, error) {
	listProto := &FirstLastOverTimeIntermediateList{Results: results}
	listBytes, err := listProto.Marshal()
	if err != nil {
		return nil, errors.Wrap(err, "marshaling first/last_over_time list")
	}
	return listBytes, nil
}

func (c firstLastOverTimeCodec) Unmarshal(bytes []byte) ([]FirstLastOverTimeIntermediate, error) {
	var listProto FirstLastOverTimeIntermediateList
	if err := listProto.Unmarshal(bytes); err != nil {
		return nil, errors.Wrap(err, "unmarshaling first/last_over_time list")
	}
	return listProto.Results, nil
}

var FirstLastOverTimeCodec = firstLastOverTimeCodec{}

var SplitPresentOverTime = NewSplitOperatorFactory[PresentOverTimeIntermediate](
	presentOverTimeGenerate,
	presentOverTimeCombine,
	PresentOverTimeCodec,
	functions.PresentOverTime,
	functions.FUNCTION_PRESENT_OVER_TIME,
)

func presentOverTimeGenerate(
	step *types.RangeVectorStepData,
	_ types.EmitAnnotationFunc,
	_ *limiter.MemoryConsumptionTracker,
) (PresentOverTimeIntermediate, bool, error) {
	if step.Floats.Any() || step.Histograms.Any() {
		return PresentOverTimeIntermediate{Present: true}, true, nil
	}

	return PresentOverTimeIntermediate{Present: false}, false, nil
}

func presentOverTimeCombine(
	pieces []PresentOverTimeIntermediate,
	_ int64,
	_ int64,
	_ types.EmitAnnotationFunc,
	_ *limiter.MemoryConsumptionTracker,
) (float64, bool, *histogram.FloatHistogram, error) {
	for _, p := range pieces {
		if p.Present {
			return 1, true, nil, nil
		}
	}
	return 0, false, nil, nil
}

type presentOverTimeCodec struct{}

func (c presentOverTimeCodec) EstimateReferencedMemory(_ *PresentOverTimeIntermediate) uint64 {
	return 0
}

func (c presentOverTimeCodec) Marshal(results []PresentOverTimeIntermediate) ([]byte, error) {
	listProto := &PresentOverTimeIntermediateList{
		Results: results,
	}
	listBytes, err := listProto.Marshal()
	if err != nil {
		return nil, errors.Wrap(err, "marshaling present_over_time list")
	}
	return listBytes, nil
}

func (c presentOverTimeCodec) Unmarshal(bytes []byte) ([]PresentOverTimeIntermediate, error) {
	var listProto PresentOverTimeIntermediateList
	if err := listProto.Unmarshal(bytes); err != nil {
		return nil, errors.Wrap(err, "unmarshaling present_over_time list")
	}
	return listProto.Results, nil
}

var PresentOverTimeCodec = presentOverTimeCodec{}

func emitAnnotationNoop(_ types.AnnotationGenerator) {}

// estimateHistogramsSize returns the estimated size in bytes of the histograms of one result and the slices they reference.
// Any histogram can be nil.
//
// It counts a repeated histogram once, because rate uses the same first and last histogram when there is only one sample.
// It also counts shared custom bucket bounds once, because histograms from the same chunk share them.
func estimateHistogramsSize(histograms ...*mimirpb.Histogram) uint64 {
	size := uint64(0)
	for i, h := range histograms {
		if h == nil || slices.Contains(histograms[:i], h) {
			continue
		}

		size += uint64(unsafe.Sizeof(*h) + unsafe.Sizeof(mimirpb.Histogram_CountFloat{}) + unsafe.Sizeof(mimirpb.Histogram_ZeroCountFloat{})) // #nosec G103 -- nosemgrep: use-of-unsafe-block
		size += types.SliceSize(h.NegativeSpans) + types.SliceSize(h.PositiveSpans)
		size += types.SliceSize(h.NegativeCounts) + types.SliceSize(h.PositiveCounts)

		sharesBounds := func(other *mimirpb.Histogram) bool {
			return other != nil && len(other.CustomValues) > 0 && len(h.CustomValues) > 0 && &other.CustomValues[0] == &h.CustomValues[0]
		}
		if !slices.ContainsFunc(histograms[:i], sharesBounds) {
			size += types.SliceSize(h.CustomValues)
		}
	}
	return size
}
