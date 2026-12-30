// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/prometheus/prometheus/blob/main/promql/functions.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Prometheus Authors

package functions

import (
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
)

var Rate = FunctionOverRangeVectorDefinition{
	StepFunc:                       rate(true),
	SeriesValidationFuncFactory:    rateSeriesValidator,
	SeriesMetadataFunction:         DropSeriesName,
	NeedsSeriesNamesForAnnotations: true,
}

var Increase = FunctionOverRangeVectorDefinition{
	StepFunc:                       rate(false),
	SeriesValidationFuncFactory:    rateSeriesValidator,
	SeriesMetadataFunction:         DropSeriesName,
	NeedsSeriesNamesForAnnotations: true,
}

var Delta = FunctionOverRangeVectorDefinition{
	StepFunc:                       delta,
	SeriesMetadataFunction:         DropSeriesName,
	NeedsSeriesNamesForAnnotations: true,
}

// isRate is true for `rate` function, or false for `instant` function
func rate(isRate bool) RangeVectorStepFunction {
	return func(step *types.RangeVectorStepData, _ []types.ScalarData, _ types.QueryTimeRange, emitAnnotation types.EmitAnnotationFunc, _ *limiter.MemoryConsumptionTracker) (float64, bool, *histogram.FloatHistogram, error) {
		fHead, fTail := step.Floats.UnsafePoints()
		fCount := len(fHead) + len(fTail)

		hHead, hTail := step.Histograms.UnsafePoints()
		hCount := len(hHead) + len(hTail)

		// Under the anchored/smoothed modifier, a float and a histogram anywhere in the extended
		// look-back/look-ahead window count as mixed because either side may be touched by
		// boundary interpolation. This mirrors Prometheus's extendedRate / extendedHistogramRate
		// dispatch which inspects the full extended range matrix.
		if step.MixedInExtendedRange || (fCount > 0 && hCount > 0) {
			emitAnnotation(annotations.NewMixedFloatsHistogramsWarning)
			return 0, false, nil, nil
		}

		rangeSeconds := float64(step.RangeEnd-step.RangeStart) / 1000
		smoothedOrAnchored := step.Smoothed || step.Anchored

		// After the mixed-type guard above, at most one of floats/histograms is present, so the order
		// of the float and histogram branches does not matter.

		// If the selector returned start timestamps for these points, use them to detect counter resets and to avoid
		// extrapolating past the start of the series. This can produce a result from a single float or histogram,
		// as long as its start timestamp is inside the range.
		if fCount > 0 && !smoothedOrAnchored && step.Floats.HasStartTimestamps() {
			stHead, stTail := step.Floats.UnsafeStartTimestamps()
			val, ok := floatRateWithStartTimestamps(isRate, fCount, fHead, fTail, stHead, stTail, step.RangeStart, step.RangeEnd, rangeSeconds, emitAnnotation)
			return val, ok, nil, nil
		}

		if hCount > 0 && !smoothedOrAnchored && step.Histograms.HasStartTimestamps() {
			stHead, stTail := step.Histograms.UnsafeStartTimestamps()
			val, err := histogramRateWithStartTimestamps(isRate, hCount, hHead, hTail, stHead, stTail, step.RangeStart, step.RangeEnd, rangeSeconds, emitAnnotation)
			if err != nil {
				err = NativeHistogramErrorToAnnotation(err, emitAnnotation)
				return 0, false, nil, err
			}
			return 0, false, val, nil
		}

		if fCount >= 2 {
			val := floatRate(isRate, fCount, fHead, fTail, step.RangeStart, step.RangeEnd, rangeSeconds, smoothedOrAnchored)
			return val, true, nil, nil
		}

		if hCount >= minHistogramPoints(smoothedOrAnchored) {
			val, err := histogramRate(isRate, hCount, step.Histograms, step.RangeStart, step.RangeEnd, rangeSeconds, step.Smoothed, step.Anchored, emitAnnotation)
			if err != nil {
				err = NativeHistogramErrorToAnnotation(err, emitAnnotation)
				return 0, false, nil, err
			}
			return 0, false, val, nil
		}

		return 0, false, nil, nil
	}
}

// minHistogramPoints returns the minimum number of histogram samples the rate/increase/delta family
// requires to produce a point. Two samples are needed normally, but only one under the
// smoothed/anchored modifier: a single in-range sample plus its neighbours in the extended
// look-back/look-ahead window are enough to interpolate or anchor both range boundaries.
func minHistogramPoints(smoothedOrAnchored bool) int {
	if smoothedOrAnchored {
		return 1
	}
	return 2
}

func histogramRate(isRate bool, hCount int, hView *types.HPointRingBufferView, rangeStart int64, rangeEnd int64, rangeSeconds float64, smoothed, anchored bool, emitAnnotation types.EmitAnnotationFunc) (*histogram.FloatHistogram, error) {
	if smoothed || anchored {
		// extendedHistogramRate reads the extended window directly through the ring buffer view's
		// random access, so there is no need to materialise a joined slice.
		return extendedHistogramRate(hView, rangeStart, rangeEnd, rangeSeconds, true, isRate, smoothed, emitAnnotation)
	}

	hHead, hTail := hView.UnsafePoints()
	firstPoint, lastPoint, delta, firstCountBeforeReset, err := CalculateHistogramDelta(hHead, hTail, nil, nil, emitAnnotation)
	if err != nil {
		return nil, err
	}

	val := CalculateHistogramRate(true, isRate, rangeStart, rangeEnd, rangeSeconds, firstPoint, lastPoint, delta, hCount, firstCountBeforeReset)
	return val, err
}

// CalculateHistogramDelta calculates the delta for histogram samples, handling counter resets.
// hHead must not be empty, and hHead and hTail must contain at least two points between them, as returned by
// HPointRingBufferView.UnsafePoints.
//
// If there is a counter reset between the first and second points, the returned firstPoint has its histogram replaced
// with an empty one, so that the delta doesn't subtract the first point. firstCountBeforeReset is always the count of
// the original first histogram, for use in CalculateHistogramRate. The histograms in hHead and hTail aren't modified.
//
// If stHead is not nil, it also uses the start timestamps in stHead and stTail to detect counter resets, and emits
// a warning (at most once) if a point's start timestamp overlaps the previous point. stHead and stTail must
// match hHead and hTail, as returned by HPointRingBufferView.UnsafeStartTimestamps. Pass nil for both to ignore
// start timestamps.
func CalculateHistogramDelta(hHead, hTail []promql.HPoint, stHead, stTail []int64, emitAnnotation types.EmitAnnotationFunc) (firstPoint, lastPoint promql.HPoint, delta *histogram.FloatHistogram, firstCountBeforeReset float64, err error) {
	useStartTimestamps := stHead != nil

	firstPoint = hHead[0]
	hHead = hHead[1:]

	var firstStartTimestamp int64
	if useStartTimestamps {
		firstStartTimestamp = stHead[0]
		stHead = stHead[1:]
	}

	if firstPoint.H.CounterResetHint == histogram.GaugeType {
		emitAnnotation(annotations.NewNativeHistogramNotCounterWarning)
	}

	var secondPoint promql.HPoint
	var secondStartTimestamp int64
	if len(hHead) > 0 {
		secondPoint = hHead[0]
		if useStartTimestamps {
			secondStartTimestamp = stHead[0]
		}
	} else {
		secondPoint = hTail[0]
		if useStartTimestamps {
			secondStartTimestamp = stTail[0]
		}
	}

	// Store the original first point count before potential reset.
	// It's needed to calculate the rate correctly later.
	firstCountBeforeReset = firstPoint.H.Count

	// Ignore the first point if there is a counter reset between the first and second point.
	// This means we'll ignore any incompatibility between the layout of the first and second point,
	// which doesn't matter because we're not going to use the first point any way.
	// See https://github.com/prometheus/prometheus/pull/15902 for more explanation.
	if (useStartTimestamps && isStartTimestampReset(firstStartTimestamp, firstPoint.T, secondStartTimestamp, secondPoint.T)) || secondPoint.H.DetectReset(firstPoint.H) {
		firstPoint.H = &histogram.FloatHistogram{
			Schema:       secondPoint.H.Schema,
			CustomValues: secondPoint.H.CustomValues,
		}
	}

	if len(hTail) > 0 {
		lastPoint = hTail[len(hTail)-1]
	} else {
		lastPoint = hHead[len(hHead)-1]
	}

	if lastPoint.H.CounterResetHint == histogram.GaugeType {
		emitAnnotation(annotations.NewNativeHistogramNotCounterWarning)
	}

	desiredSchema := firstPoint.H.Schema
	if lastPoint.H.Schema < desiredSchema {
		desiredSchema = lastPoint.H.Schema
	}

	usingCustomBuckets := firstPoint.H.UsesCustomBuckets()
	if lastPoint.H.UsesCustomBuckets() != usingCustomBuckets {
		return promql.HPoint{}, promql.HPoint{}, nil, 0, histogram.ErrHistogramsIncompatibleSchema
	}

	delta, err = lastPoint.H.CopyToSchema(desiredSchema)
	if err != nil {
		return promql.HPoint{}, promql.HPoint{}, nil, 0, err
	}
	_, _, nhcbBoundsReconciled, err := delta.Sub(firstPoint.H)
	if err != nil {
		return promql.HPoint{}, promql.HPoint{}, nil, 0, err
	}
	if nhcbBoundsReconciled {
		emitAnnotation(NewSubMismatchedCustomBucketsHistogramInfo)
	}
	previousValue := firstPoint.H
	previousT := firstPoint.T
	previousStartTimestamp := firstStartTimestamp
	overlapDetected := false

	accumulate := func(points []promql.HPoint, startTimestamps []int64) error {
		for i, p := range points {
			startTimestampReset := false
			if useStartTimestamps {
				startTimestamp := startTimestamps[i]

				if !overlapDetected && checkStartTimeOverlap(previousStartTimestamp, previousT, startTimestamp) {
					emitAnnotation(annotations.NewStartTimeOverlapWarning)
					overlapDetected = true
				}

				startTimestampReset = isStartTimestampReset(previousStartTimestamp, previousT, startTimestamp, p.T)
				previousStartTimestamp = startTimestamp
			}

			if startTimestampReset || p.H.DetectReset(previousValue) {
				// Counter reset.
				_, _, nhcbBoundsReconciled, err := delta.Add(previousValue)
				if err != nil {
					return err
				}
				if nhcbBoundsReconciled {
					emitAnnotation(NewAddMismatchedCustomBucketsHistogramInfo)
				}
			}

			if p.H.UsesCustomBuckets() != usingCustomBuckets {
				return histogram.ErrHistogramsIncompatibleSchema
			}

			if p.H.Schema < desiredSchema {
				desiredSchema = p.H.Schema
			}

			if p.H.CounterResetHint == histogram.GaugeType {
				emitAnnotation(annotations.NewNativeHistogramNotCounterWarning)
			}

			previousValue = p.H
			previousT = p.T
		}
		return nil
	}

	err = accumulate(hHead, stHead)
	if err != nil {
		return promql.HPoint{}, promql.HPoint{}, nil, 0, err

	}
	err = accumulate(hTail, stTail)
	if err != nil {
		return promql.HPoint{}, promql.HPoint{}, nil, 0, err

	}

	if delta.Schema != desiredSchema {
		delta, err = delta.CopyToSchema(desiredSchema)
		if err != nil {
			return promql.HPoint{}, promql.HPoint{}, nil, 0, err
		}
	}
	return firstPoint, lastPoint, delta, firstCountBeforeReset, nil
}

// calculateFloatDelta calculates the delta for float samples, handling counter resets.
// Returns firstPoint, lastPoint, and delta.
func CalculateFloatDelta(fHead []promql.FPoint, fTail []promql.FPoint) (promql.FPoint, promql.FPoint, float64) {
	firstPoint := fHead[0]
	fHead = fHead[1:]

	var lastPoint promql.FPoint
	if len(fTail) > 0 {
		lastPoint = fTail[len(fTail)-1]
	} else {
		lastPoint = fHead[len(fHead)-1]
	}

	delta := lastPoint.F - firstPoint.F
	previousValue := firstPoint.F

	accumulate := func(points []promql.FPoint) {
		for _, p := range points {
			if p.F < previousValue {
				// Counter reset.
				delta += previousValue
			}

			previousValue = p.F
		}
	}

	accumulate(fHead)
	accumulate(fTail)

	return firstPoint, lastPoint, delta
}

func floatRate(isRate bool, fCount int, fHead []promql.FPoint, fTail []promql.FPoint, rangeStart int64, rangeEnd int64, rangeSeconds float64, smoothedOrAnchored bool) float64 {
	firstPoint, lastPoint, delta := CalculateFloatDelta(fHead, fTail)
	val := CalculateFloatRate(true, isRate, rangeStart, rangeEnd, rangeSeconds, firstPoint, lastPoint, delta, fCount, smoothedOrAnchored)
	return val
}

// This is based on extrapolatedRate from promql/functions.go.
// https://github.com/prometheus/prometheus/pull/13725 has a good explanation of the intended behaviour here.
func CalculateHistogramRate(isCounter, isRate bool, rangeStart, rangeEnd int64, rangeSeconds float64, firstPoint, lastPoint promql.HPoint, delta *histogram.FloatHistogram, count int, firstCountBeforeReset float64) *histogram.FloatHistogram {
	durationToStart := float64(firstPoint.T-rangeStart) / 1000
	durationToEnd := float64(rangeEnd-lastPoint.T) / 1000

	sampledInterval := float64(lastPoint.T-firstPoint.T) / 1000
	averageDurationBetweenSamples := sampledInterval / float64(count-1)

	extrapolationThreshold := averageDurationBetweenSamples * 1.1

	if durationToStart >= extrapolationThreshold {
		durationToStart = averageDurationBetweenSamples / 2
	}

	if isCounter && delta.Count > 0 && firstCountBeforeReset >= 0 {
		// Counters cannot be negative. If we have any slope at all
		// (i.e. delta went up), we can extrapolate the zero point
		// of the counter. If the duration to the zero point is shorter
		// than the durationToStart, we take the zero point as the start
		// of the series, thereby avoiding extrapolation to negative
		// counter values.
		// Use the original count before any reset handling.
		durationToZero := sampledInterval * (firstCountBeforeReset / delta.Count)
		if durationToZero < durationToStart {
			durationToStart = durationToZero
		}
	}

	if durationToEnd >= extrapolationThreshold {
		durationToEnd = averageDurationBetweenSamples / 2
	}

	factor := (sampledInterval + durationToStart + durationToEnd) / sampledInterval
	if isRate {
		factor /= rangeSeconds
	}
	delta.CounterResetHint = histogram.GaugeType
	delta.Compact(0)
	return delta.Mul(factor)
}

// This is based on extrapolatedRate from promql/functions.go.
// https://github.com/prometheus/prometheus/pull/13725 has a good explanation of the intended behaviour here.
func CalculateFloatRate(isCounter, isRate bool, rangeStart, rangeEnd int64, rangeSeconds float64, firstPoint, lastPoint promql.FPoint, delta float64, count int, smoothedOrAnchored bool) float64 {

	if smoothedOrAnchored {
		// This is a special case where the points have already been aligned and interpolated (smoothed) to the range boundaries.
		// Combined with the delta calculations in floatRate(), this is functionally equivalent to extendedRate() in promql/functions.go
		if isRate {
			return delta / rangeSeconds
		}
		return delta
	}

	durationToStart := float64(firstPoint.T-rangeStart) / 1000
	durationToEnd := float64(rangeEnd-lastPoint.T) / 1000

	sampledInterval := float64(lastPoint.T-firstPoint.T) / 1000
	averageDurationBetweenSamples := sampledInterval / float64(count-1)

	extrapolationThreshold := averageDurationBetweenSamples * 1.1

	if durationToStart >= extrapolationThreshold {
		durationToStart = averageDurationBetweenSamples / 2
	}

	if isCounter && delta > 0 && firstPoint.F >= 0 {
		// Counters cannot be negative. If we have any slope at all
		// (i.e. delta went up), we can extrapolate the zero point
		// of the counter. If the duration to the zero point is shorter
		// than the durationToStart, we take the zero point as the start
		// of the series, thereby avoiding extrapolation to negative
		// counter values.
		durationToZero := sampledInterval * (firstPoint.F / delta)
		if durationToZero < durationToStart {
			durationToStart = durationToZero
		}
	}

	if durationToEnd >= extrapolationThreshold {
		durationToEnd = averageDurationBetweenSamples / 2
	}

	factor := (sampledInterval + durationToStart + durationToEnd) / sampledInterval
	if isRate {
		factor /= rangeSeconds
	}
	return delta * factor
}

func rateSeriesValidator() RangeVectorSeriesValidationFunction {
	// Most of the time, rate() is performed over many series with the same metric name, so we can save some time
	// by only checking a name we haven't already checked.
	lastCheckedMetricName := ""

	return func(data types.InstantVectorSeriesData, metricName string, emitAnnotation types.EmitAnnotationFunc) {
		if len(data.Floats) == 0 {
			return
		}

		if metricName == "" || metricName == lastCheckedMetricName {
			return
		}

		if !strings.HasSuffix(metricName, "_total") && !strings.HasSuffix(metricName, "_count") && !strings.HasSuffix(metricName, "_sum") && !strings.HasSuffix(metricName, "_bucket") {
			emitAnnotation(annotations.NewPossibleNonCounterInfo)
		}

		lastCheckedMetricName = metricName
	}
}

func delta(step *types.RangeVectorStepData, _ []types.ScalarData, _ types.QueryTimeRange, emitAnnotation types.EmitAnnotationFunc, _ *limiter.MemoryConsumptionTracker) (float64, bool, *histogram.FloatHistogram, error) {
	fHead, fTail := step.Floats.UnsafePoints()
	fCount := len(fHead) + len(fTail)

	hHead, hTail := step.Histograms.UnsafePoints()
	hCount := len(hHead) + len(hTail)

	if step.MixedInExtendedRange || (fCount > 0 && hCount > 0) {
		emitAnnotation(annotations.NewMixedFloatsHistogramsWarning)
		return 0, false, nil, nil
	}

	rangeSeconds := float64(step.RangeEnd-step.RangeStart) / 1000
	smoothedOrAnchored := step.Smoothed || step.Anchored

	// After the mixed-type guard above, at most one of floats/histograms is present, so the order
	// of the float and histogram branches does not matter.
	if fCount >= 2 {
		val := floatDelta(fCount, fHead, fTail, step.RangeStart, step.RangeEnd, rangeSeconds, smoothedOrAnchored)
		return val, true, nil, nil
	}

	if hCount >= minHistogramPoints(smoothedOrAnchored) {
		val, err := histogramDelta(hCount, step.Histograms, step.RangeStart, step.RangeEnd, rangeSeconds, step.Smoothed, step.Anchored, emitAnnotation)
		if err != nil {
			err = NativeHistogramErrorToAnnotation(err, emitAnnotation)
			return 0, false, nil, err
		}
		return 0, false, val, nil
	}

	return 0, false, nil, nil
}

func floatDelta(fCount int, fHead []promql.FPoint, fTail []promql.FPoint, rangeStart int64, rangeEnd int64, rangeSeconds float64, anchoredOrSmoothed bool) float64 {
	firstPoint := fHead[0]

	var lastPoint promql.FPoint
	if len(fTail) > 0 {
		lastPoint = fTail[len(fTail)-1]
	} else {
		lastPoint = fHead[len(fHead)-1]
	}

	delta := lastPoint.F - firstPoint.F
	return CalculateFloatRate(false, false, rangeStart, rangeEnd, rangeSeconds, firstPoint, lastPoint, delta, fCount, anchoredOrSmoothed)
}

func histogramDelta(hCount int, hView *types.HPointRingBufferView, rangeStart int64, rangeEnd int64, rangeSeconds float64, smoothed, anchored bool, emitAnnotation types.EmitAnnotationFunc) (*histogram.FloatHistogram, error) {
	if smoothed || anchored {
		// extendedHistogramRate reads the extended window directly through the ring buffer view's
		// random access, so there is no need to materialise a joined slice.
		return extendedHistogramRate(hView, rangeStart, rangeEnd, rangeSeconds, false, false, smoothed, emitAnnotation)
	}

	hHead, hTail := hView.UnsafePoints()
	firstPoint := hHead[0]

	var lastPoint promql.HPoint
	if len(hTail) > 0 {
		lastPoint = hTail[len(hTail)-1]
	} else {
		lastPoint = hHead[len(hHead)-1]
	}

	if firstPoint.H.UsesCustomBuckets() != lastPoint.H.UsesCustomBuckets() {
		return nil, histogram.ErrHistogramsIncompatibleSchema
	}

	delta, _, nhcbBoundsReconciled, err := lastPoint.H.Copy().Sub(firstPoint.H)
	if err != nil {
		return nil, err
	}
	if firstPoint.H.CounterResetHint != histogram.GaugeType || lastPoint.H.CounterResetHint != histogram.GaugeType {
		emitAnnotation(annotations.NewNativeHistogramNotGaugeWarning)
	}
	if nhcbBoundsReconciled {
		emitAnnotation(NewSubMismatchedCustomBucketsHistogramInfo)
	}

	val := CalculateHistogramRate(false, false, rangeStart, rangeEnd, rangeSeconds, firstPoint, lastPoint, delta, hCount, firstPoint.H.Count)
	return val, nil
}

func NewAddMismatchedCustomBucketsHistogramInfo(_ string, expressionPosition posrange.PositionRange) error {
	return annotations.NewMismatchedCustomBucketsHistogramsInfo(expressionPosition, annotations.HistogramAdd)
}

func NewSubMismatchedCustomBucketsHistogramInfo(_ string, expressionPosition posrange.PositionRange) error {
	return annotations.NewMismatchedCustomBucketsHistogramsInfo(expressionPosition, annotations.HistogramSub)
}
