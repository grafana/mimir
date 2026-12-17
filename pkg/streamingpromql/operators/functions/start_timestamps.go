// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/prometheus/prometheus/blob/main/promql/functions.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Prometheus Authors

package functions

import (
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/grafana/mimir/pkg/streamingpromql/types"
)

// isStartTimestampReset tells whether there was a counter reset by checking the start timestamp value.
//
// A start timestamp of 0 means "unknown".
//
// This is a copy of isStartTimestampReset in Prometheus' promql/functions.go, and must be kept in sync with it.
func isStartTimestampReset(prevStartTimestamp, prevTimestamp, currStartTimestamp, currTimestamp int64) bool {
	if prevStartTimestamp == currStartTimestamp || currStartTimestamp == 0 || currStartTimestamp >= currTimestamp {
		// No reset if start timestamp hasn't changed, if it is not set (value is 0), if it is clearly invalid
		// (ST > T), or if it is OTel's unknown start time (ST == T).
		return false
	}

	if currStartTimestamp < prevTimestamp {
		return false
	}

	if currStartTimestamp > prevTimestamp {
		return true
	}

	// If this place is reached, then it means that the current datapoint start timestamp is pointing
	// to a previous datapoint. In OTel, this should only happen in two cases:
	// * this is a delta series,
	// * or this is a cumulative series with unknown start timestamp.
	//
	// This should be treated as a reset for deltas, but it is not a reset for cumulative series
	// with unknown start timestamp. Thus we have to check whether the start timestamp
	// of the previous datapoint is known.
	//
	// A previous start timestamp greater than the previous sample timestamp is invalid; treat it
	// as unknown to avoid a spurious reset.
	if prevStartTimestamp > prevTimestamp {
		return false
	}
	return prevStartTimestamp != 0 && prevStartTimestamp != prevTimestamp
}

// checkStartTimeOverlap detects when a sample's start timestamp overlaps with a
// previous sample's timestamp, indicating potential data quality issues.
// Works for both delta and cumulative counter metrics.
//
// Returns true when: currST != 0 && currST < prevT && currST != prevST
//
// This is a copy of checkStartTimeOverlap in Prometheus' promql/functions.go, and must be kept in sync with it.
func checkStartTimeOverlap(prevStartTimestamp, prevTimestamp, currStartTimestamp int64) bool {
	return currStartTimestamp != 0 && currStartTimestamp < prevTimestamp && currStartTimestamp != prevStartTimestamp
}

// floatRateWithStartTimestamps calculates rate() or increase() for the float points in fHead and fTail,
// taking the corresponding start timestamps in stHead and stTail into account.
//
// count is the number of points in fHead and fTail. fHead must not be empty, and the points must not be from an
// anchored or smoothed selector. stHead and stTail must match fHead and fTail, as returned by
// FPointRingBufferView.UnsafeStartTimestamps.
//
// It returns false if there is no result for this step.
//
// This is based on the float handling in extrapolatedRate from Prometheus' promql/functions.go:
//   - A start timestamp that moves forward between two points is treated as a counter reset, just like a value decrease.
//   - If the start timestamp of the first point is inside the range, we assume there was a zero-valued sample at the
//     start timestamp, and use that rather than extrapolating towards the start of the range. This means a single
//     point is enough to produce a result.
//
// Otherwise, the result is extrapolated in the same way as for points without start timestamps.
func floatRateWithStartTimestamps(
	isRate bool,
	count int,
	fHead, fTail []promql.FPoint,
	stHead, stTail []int64,
	rangeStart, rangeEnd int64,
	rangeSeconds float64,
	emitAnnotation types.EmitAnnotationFunc,
) (float64, bool) {
	firstPoint, lastPoint, delta := calculateFloatDeltaWithStartTimestamps(fHead, fTail, stHead, stTail, emitAnnotation)

	// Note that rangeStart is exclusive, so a start timestamp equal to rangeStart is outside the range.
	if firstStartTimestamp := stHead[0]; firstStartTimestamp != 0 && firstStartTimestamp > rangeStart && firstStartTimestamp < firstPoint.T {
		// The increase from the zero-valued sample at the start timestamp to the first point is the first point's value.
		factor := startTimestampExtrapolationFactor(isRate, firstPoint.T, lastPoint.T, firstStartTimestamp, count, rangeEnd, rangeSeconds)
		return (delta + firstPoint.F) * factor, true
	}

	if count < 2 {
		// There's a single point, and it doesn't have a start timestamp we can use to calculate the increase.
		return 0, false
	}

	return CalculateFloatRate(true, isRate, rangeStart, rangeEnd, rangeSeconds, firstPoint, lastPoint, delta, count, false), true
}

// calculateFloatDeltaWithStartTimestamps is like CalculateFloatDelta, but also treats a start timestamp that
// indicates a counter reset as a reset, and emits a warning (at most once) if a point's start timestamp overlaps
// the previous point. It can accept a single point.
func calculateFloatDeltaWithStartTimestamps(fHead, fTail []promql.FPoint, stHead, stTail []int64, emitAnnotation types.EmitAnnotationFunc) (promql.FPoint, promql.FPoint, float64) {
	firstPoint := fHead[0]

	var lastPoint promql.FPoint
	if len(fTail) > 0 {
		lastPoint = fTail[len(fTail)-1]
	} else {
		lastPoint = fHead[len(fHead)-1]
	}

	delta := lastPoint.F - firstPoint.F
	previousPoint := firstPoint
	previousStartTimestamp := stHead[0]
	overlapDetected := false

	accumulate := func(points []promql.FPoint, startTimestamps []int64) {
		for i, p := range points {
			startTimestamp := startTimestamps[i]

			if !overlapDetected && checkStartTimeOverlap(previousStartTimestamp, previousPoint.T, startTimestamp) {
				emitAnnotation(annotations.NewStartTimeOverlapWarning)
				overlapDetected = true
			}

			if p.F < previousPoint.F || isStartTimestampReset(previousStartTimestamp, previousPoint.T, startTimestamp, p.T) {
				delta += previousPoint.F
			}

			previousPoint = p
			previousStartTimestamp = startTimestamp
		}
	}

	accumulate(fHead[1:], stHead[1:])
	accumulate(fTail, stTail)

	return firstPoint, lastPoint, delta
}

// startTimestampExtrapolationFactor returns the factor to multiply the increase by when the first point has a start
// timestamp inside the range, and so there is assumed to be a zero-valued sample at that start timestamp. The increase
// must already include the increase from that zero-valued sample to the first point.
//
// It doesn't extrapolate towards the start of the range, as the series starts at the start timestamp. It extrapolates
// towards the end of the range in the same way as CalculateFloatRate and CalculateHistogramRate, using the average
// duration between the points themselves. With a single point there's no average duration, so there's no
// extrapolation towards the end either.
//
// This is the start timestamp case of extrapolatedRate in Prometheus' promql/functions.go.
func startTimestampExtrapolationFactor(isRate bool, firstT, lastT, firstStartTimestamp int64, count int, rangeEnd int64, rangeSeconds float64) float64 {
	var averageDurationBetweenSamples float64
	if count > 1 {
		averageDurationBetweenSamples = float64(lastT-firstT) / 1000 / float64(count-1)
	}

	durationToEnd := float64(rangeEnd-lastT) / 1000
	if durationToEnd >= averageDurationBetweenSamples*1.1 {
		durationToEnd = averageDurationBetweenSamples / 2
	}

	// firstStartTimestamp is before the first point, so sampledInterval is never zero.
	sampledInterval := float64(lastT-firstStartTimestamp) / 1000
	factor := (sampledInterval + durationToEnd) / sampledInterval
	if isRate {
		factor /= rangeSeconds
	}

	return factor
}

// histogramRateWithStartTimestamps calculates rate() or increase() for the histogram points in hHead and hTail,
// taking the corresponding start timestamps in stHead and stTail into account. It's the histogram equivalent of
// floatRateWithStartTimestamps.
//
// count is the number of points in hHead and hTail. hHead must not be empty, and the points must not be from an
// anchored or smoothed selector. stHead and stTail must match hHead and hTail, as returned by
// HPointRingBufferView.UnsafeStartTimestamps.
//
// It returns nil if there is no result for this step.
//
// This is based on the histogram handling in extrapolatedRate and histogramRate from Prometheus' promql/functions.go.
func histogramRateWithStartTimestamps(
	isRate bool,
	count int,
	hHead, hTail []promql.HPoint,
	stHead, stTail []int64,
	rangeStart, rangeEnd int64,
	rangeSeconds float64,
	emitAnnotation types.EmitAnnotationFunc,
) (*histogram.FloatHistogram, error) {
	// CalculateHistogramDelta replaces the first histogram with an empty one if there's a counter reset after it,
	// so keep the original: the start timestamp case below needs it.
	originalFirstPoint := hHead[0]
	firstStartTimestamp := stHead[0]

	// Note that rangeStart is exclusive, so a start timestamp equal to rangeStart is outside the range.
	firstStartTimestampInRange := firstStartTimestamp != 0 && firstStartTimestamp > rangeStart && firstStartTimestamp < originalFirstPoint.T

	if count < 2 {
		if !firstStartTimestampInRange {
			// There's a single point, and it doesn't have a start timestamp we can use to calculate the increase.
			return nil, nil
		}

		// The increase from the zero-valued sample at the start timestamp to the point is the point itself.
		// This keeps the point's counter reset hint and doesn't compact it.
		delta := originalFirstPoint.H.Copy()
		factor := startTimestampExtrapolationFactor(isRate, originalFirstPoint.T, originalFirstPoint.T, firstStartTimestamp, count, rangeEnd, rangeSeconds)
		return delta.Mul(factor), nil
	}

	firstPoint, lastPoint, delta, firstCountBeforeReset, err := CalculateHistogramDelta(hHead, hTail, stHead, stTail, emitAnnotation)
	if err != nil {
		return nil, err
	}

	if !firstStartTimestampInRange {
		return CalculateHistogramRate(true, isRate, rangeStart, rangeEnd, rangeSeconds, firstPoint, lastPoint, delta, count, firstCountBeforeReset), nil
	}

	delta.CounterResetHint = histogram.GaugeType
	delta.Compact(0)

	// The increase from the zero-valued sample at the start timestamp to the first point is the first point itself.
	if ok, err := addHistogramWithAnnotations(delta, originalFirstPoint.H, emitAnnotation); !ok {
		return nil, err
	}

	factor := startTimestampExtrapolationFactor(isRate, firstPoint.T, lastPoint.T, firstStartTimestamp, count, rangeEnd, rangeSeconds)
	return delta.Mul(factor), nil
}
