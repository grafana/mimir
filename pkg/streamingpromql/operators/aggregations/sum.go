// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/prometheus/prometheus/blob/main/promql/engine.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Prometheus Authors

package aggregations

import (
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/promql"

	"github.com/grafana/mimir/pkg/streamingpromql/floats"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/functions"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
)

type SumAggregationGroup struct {
	partial bool

	// Sum, presence, and histograms for each step.
	floatSums                    []float64
	floatCompensatingValues      []float64 // Compensation value for Kahan summation.
	floatPresent                 []bool
	histogramSums                []*histogram.FloatHistogram
	histogramCompensatingValues  []*histogram.FloatHistogram // Compensation histograms for Kahan summation.
	histogramPointCount          int
	histogramCounterResetTracker *histogramCounterResetTracker
}

func (g *SumAggregationGroup) AccumulateSeries(data types.InstantVectorSeriesData, timeRange types.QueryTimeRange, memoryConsumptionTracker *limiter.MemoryConsumptionTracker, emitAnnotation types.EmitAnnotationFunc, _ uint, mutatingDataAllowed bool) error {
	if len(data.Floats) == 0 && len(data.Histograms) == 0 {
		// Nothing to do
		return nil
	}

	err := g.accumulateFloats(data, timeRange, memoryConsumptionTracker)
	if err != nil {
		return err
	}
	err = g.accumulateHistograms(data, timeRange, memoryConsumptionTracker, emitAnnotation, mutatingDataAllowed)
	if err != nil {
		return err
	}

	return nil
}

func (g *SumAggregationGroup) accumulateFloats(data types.InstantVectorSeriesData, timeRange types.QueryTimeRange, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) error {
	var err error

	if len(data.Floats) > 0 && g.floatSums == nil {
		// First series with float values for this group, populate it.
		g.floatSums, err = types.Float64SlicePool.Get(timeRange.StepCount, memoryConsumptionTracker)
		if err != nil {
			return err
		}

		g.floatCompensatingValues, err = types.Float64SlicePool.Get(timeRange.StepCount, memoryConsumptionTracker)
		if err != nil {
			return err
		}

		g.floatPresent, err = types.BoolSlicePool.Get(timeRange.StepCount, memoryConsumptionTracker)
		if err != nil {
			return err
		}
		g.floatSums = g.floatSums[:timeRange.StepCount]
		g.floatCompensatingValues = g.floatCompensatingValues[:timeRange.StepCount]
		g.floatPresent = g.floatPresent[:timeRange.StepCount]
	}

	for _, p := range data.Floats {
		idx := timeRange.PointIndex(p.T)
		g.floatSums[idx], g.floatCompensatingValues[idx] = floats.KahanSumInc(p.F, g.floatSums[idx], g.floatCompensatingValues[idx])
		g.floatPresent[idx] = true
	}

	return nil
}

func (g *SumAggregationGroup) accumulateHistograms(data types.InstantVectorSeriesData, timeRange types.QueryTimeRange, memoryConsumptionTracker *limiter.MemoryConsumptionTracker, emitAnnotation types.EmitAnnotationFunc, mutatingDataAllowed bool) error {
	var err error

	if len(data.Histograms) > 0 && g.histogramSums == nil {
		// First series with histogram values for this group, populate it.
		g.histogramSums, err = types.HistogramSlicePool.Get(timeRange.StepCount, memoryConsumptionTracker)
		if err != nil {
			return err
		}
		g.histogramSums = g.histogramSums[:timeRange.StepCount]
		g.histogramCompensatingValues, err = types.HistogramSlicePool.Get(timeRange.StepCount, memoryConsumptionTracker)
		if err != nil {
			return err
		}
		g.histogramCompensatingValues = g.histogramCompensatingValues[:timeRange.StepCount]
		g.histogramCounterResetTracker, err = newHistogramCounterResetTracker(timeRange.StepCount, memoryConsumptionTracker)
		if err != nil {
			return err
		}
	}

	for inputIdx, p := range data.Histograms {
		outputIdx := timeRange.PointIndex(p.T)

		if g.histogramSums[outputIdx] == invalidCombinationOfHistograms {
			// We've already seen an invalid combination of histograms at this timestamp. Ignore this point.
			continue
		}

		if p.H == nil {
			// A partial sum already reported incompatible schemas. Keep the
			// step invalid even if other shards contribute valid samples.
			g.invalidateHistogram(outputIdx)
			continue
		}

		if g.histogramSums[outputIdx] == nil {
			// First sample for this output point, retain the histogram as-is if we can.
			if mutatingDataAllowed {
				g.histogramSums[outputIdx] = p.H

				// Ensure the FloatHistogram instance is not reused when the HPoint slice data.Histograms is reused.
				data.Histograms[inputIdx].H = nil
			} else {
				g.histogramSums[outputIdx] = p.H.Copy()
			}

			g.histogramPointCount++
			g.histogramCounterResetTracker.init(outputIdx, p.H.CounterResetHint)

			continue
		}

		if g.histogramCounterResetTracker.checkCounterResetConflicts(outputIdx, p.H.CounterResetHint) {
			emitAnnotation(newAggregationCounterResetCollisionWarning)
		}

		var nhcbBoundsReconciled bool
		g.histogramCompensatingValues[outputIdx], _, nhcbBoundsReconciled, err = g.histogramSums[outputIdx].KahanAdd(p.H, g.histogramCompensatingValues[outputIdx])
		if err != nil {
			g.invalidateHistogram(outputIdx)

			if err := functions.NativeHistogramErrorToAnnotation(err, emitAnnotation); err != nil {
				// Unknown error: we couldn't convert the error to an annotation. Give up.
				return err
			}
		}

		if nhcbBoundsReconciled {
			emitAnnotation(newAggregationMismatchedCustomBucketsHistogramInfo)
		}
	}

	return nil
}

func (g *SumAggregationGroup) invalidateHistogram(idx int64) {
	if g.histogramSums[idx] != nil {
		g.histogramPointCount--
	}
	g.histogramSums[idx] = invalidCombinationOfHistograms
	if g.partial {
		// Only partial sums emit a point for an invalid step.
		g.histogramPointCount++
	}
}

// Only the final sum removes conflicting floats and histograms. Partial sums
// keep both types so a mixed group cannot be mistaken for an empty shard.
func (g *SumAggregationGroup) reconcileAndCountFloatPoints() (int, bool) {
	// It would be possible to calculate the number of points when constructing
	// the series groups. However, it requires checking each point at each input
	// series which is more costly than looping again here and just checking each
	// point of the already grouped series.
	// See: https://github.com/grafana/mimir/pull/8442
	// We also take two different approaches here: One with extra checks if we
	// have both Floats and Histograms present, and one without these checks
	// so we don't have to do it at every point.
	floatPointCount := 0
	haveMixedFloatsAndHistograms := false
	if !g.partial && len(g.floatPresent) > 0 && len(g.histogramSums) > 0 {
		for idx, present := range g.floatPresent {
			if present {
				if g.histogramSums[idx] == invalidCombinationOfHistograms {
					// The histogram point at this index was already discarded and histogramPointCount
					// decremented because it was an invalid combination of histograms. Remove the
					// conflicting float from the output too, but don't decrement histogramPointCount again.
					g.floatPresent[idx] = false
					g.histogramSums[idx] = nil

					haveMixedFloatsAndHistograms = true
				} else if g.histogramSums[idx] != nil {
					// If a mix of histogram samples and float samples, the corresponding vector element is removed from the output vector entirely
					// and a warning annotation is emitted.
					g.floatPresent[idx] = false
					g.histogramSums[idx] = nil
					g.histogramPointCount--

					haveMixedFloatsAndHistograms = true
				} else {
					floatPointCount++
				}
			}
		}
	} else {
		for _, p := range g.floatPresent {
			if p {
				floatPointCount++
			}
		}
	}
	return floatPointCount, haveMixedFloatsAndHistograms
}

func (g *SumAggregationGroup) ComputeOutputSeries(_ types.ScalarData, timeRange types.QueryTimeRange, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) (types.InstantVectorSeriesData, bool, error) {
	floatPointCount, hasMixedData := g.reconcileAndCountFloatPoints()
	var floatPoints []promql.FPoint
	var err error
	if floatPointCount > 0 {
		floatPoints, err = types.FPointSlicePool.Get(floatPointCount, memoryConsumptionTracker)
		if err != nil {
			return types.InstantVectorSeriesData{}, hasMixedData, err
		}

		for i, havePoint := range g.floatPresent {
			if havePoint {
				t := timeRange.StartT + int64(i)*timeRange.IntervalMilliseconds
				f := g.floatSums[i] + g.floatCompensatingValues[i]
				floatPoints = append(floatPoints, promql.FPoint{T: t, F: f})
			}
		}
	}

	var histogramPoints []promql.HPoint
	if g.histogramPointCount > 0 {
		histogramPoints, err = types.HPointSlicePool.Get(g.histogramPointCount, memoryConsumptionTracker)
		if err != nil {
			return types.InstantVectorSeriesData{}, hasMixedData, err
		}

		for i, h := range g.histogramSums {
			if h != nil {
				t := timeRange.StartT + int64(i)*timeRange.IntervalMilliseconds
				if h == invalidCombinationOfHistograms {
					if g.partial {
						// A timestamp without a histogram survives remote execution
						// and identifies the conflict without inventing a float.
						histogramPoints = append(histogramPoints, promql.HPoint{T: t})
					}
					continue
				}

				// Apply Kahan compensation to get the final accurate result
				if g.histogramCompensatingValues[i] != nil {
					// Use regular Add (not KahanAdd) to apply the final compensation
					h, _, _, err = h.Add(g.histogramCompensatingValues[i])
					if err != nil {
						return types.InstantVectorSeriesData{}, hasMixedData, err
					}
				}

				histogramPoints = append(histogramPoints, promql.HPoint{T: t, H: h.Compact(0)})

				// Remove histogram from slice to ensure it's not mutated when the slice is reused.
				g.histogramSums[i] = nil
			}
		}
	}

	return types.InstantVectorSeriesData{Floats: floatPoints, Histograms: histogramPoints}, hasMixedData, nil
}

func (g *SumAggregationGroup) Close(memoryConsumptionTracker *limiter.MemoryConsumptionTracker) {
	// Remove sentinel histograms from slice to ensure it's not mutated when the slice is reused.
	removeSentinelValue(g.histogramSums)

	types.Float64SlicePool.Put(&g.floatSums, memoryConsumptionTracker)
	types.Float64SlicePool.Put(&g.floatCompensatingValues, memoryConsumptionTracker)
	types.BoolSlicePool.Put(&g.floatPresent, memoryConsumptionTracker)
	types.HistogramSlicePool.Put(&g.histogramSums, memoryConsumptionTracker)
	types.HistogramSlicePool.Put(&g.histogramCompensatingValues, memoryConsumptionTracker)
	if g.histogramCounterResetTracker != nil {
		g.histogramCounterResetTracker.close()
		g.histogramCounterResetTracker = nil
	}
}
