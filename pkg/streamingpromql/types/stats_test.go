// SPDX-License-Identifier: AGPL-3.0-only

package types

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/util/annotations"
	promstats "github.com/prometheus/prometheus/util/stats"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/util/limiter"
)

func TestOperatorEvaluationStats_TrackSampleForInstantVectorSelector(t *testing.T) {
	start := timestamp.Time(0)
	step := time.Minute
	end := start.Add(2 * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)

	queryStats, ctx := stats.ContextWithEmptyStats(context.Background())
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stats, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
	require.NoError(t, err)

	samplesProcessedPerStep := newPerStepTracker("samples processed", timeRange.StepCount)
	samplesReadIfSubsequentStep := newPerStepTracker("samples read if subsequent step", timeRange.StepCount)
	samplesReadIfFirstStep := newPerStepTracker("samples read if first step", timeRange.StepCount)

	require.NoError(t, stats.TrackSampleForInstantVectorSelector(timestamp.FromTime(start), 1, nil, 0))
	samplesProcessedPerStep.requireChange(t, stats.allSeries.samplesProcessedPerStep, 1, 0, 0)
	samplesReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 1, 0, 0)
	samplesReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 1, 0, 0)

	require.NoError(t, stats.TrackSampleForInstantVectorSelector(timestamp.FromTime(start), 2, nil, 0))
	samplesProcessedPerStep.requireChange(t, stats.allSeries.samplesProcessedPerStep, 2, 0, 0)
	samplesReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 2, 0, 0)
	samplesReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 2, 0, 0)

	require.NoError(t, stats.TrackSampleForInstantVectorSelector(timestamp.FromTime(start.Add(step)), 1, nil, 0))
	samplesProcessedPerStep.requireChange(t, stats.allSeries.samplesProcessedPerStep, 0, 1, 0)
	samplesReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 0, 1, 0)
	samplesReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 0, 1, 0)

	require.NoError(t, stats.TrackSampleForInstantVectorSelector(timestamp.FromTime(start.Add(2*step)), 4, nil, 0))
	samplesProcessedPerStep.requireChange(t, stats.allSeries.samplesProcessedPerStep, 0, 0, 4)
	samplesReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 0, 0, 4)
	samplesReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 0, 0, 4)

	stats.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())

	require.Equal(t, uint64(1+2+1+4), queryStats.LoadPhysicalSamplesRead())
}

func TestOperatorEvaluationStats_TrackSamplesForRangeVectorSelector(t *testing.T) {
	testCases := map[string]struct {
		append          func(ts int64, floats *FPointRingBuffer, histograms *HPointRingBuffer) error
		samplesPerPoint int64
	}{
		"floats": {
			append: func(ts int64, floats *FPointRingBuffer, histograms *HPointRingBuffer) error {
				return floats.Append(promql.FPoint{T: ts})
			},
			samplesPerPoint: 1,
		},
		"histograms": {
			append: func(ts int64, floatsf *FPointRingBuffer, histograms *HPointRingBuffer) error {
				return histograms.Append(promql.HPoint{T: ts, H: &histogram.FloatHistogram{}})
			},
			samplesPerPoint: EquivalentFloatSampleCount(&histogram.FloatHistogram{}),
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			start := timestamp.Time(0)
			step := time.Minute
			end := start.Add(2 * step)
			timeRange := NewRangeQueryTimeRange(start, end, step)

			queryStats, ctx := stats.ContextWithEmptyStats(context.Background())
			memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

			stats, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
			require.NoError(t, err)

			samplesProcessedPerStep := newPerStepTracker("samples processed", timeRange.StepCount)
			samplesReadIfSubsequentStep := newPerStepTracker("samples read if subsequent step", timeRange.StepCount)
			samplesReadIfFirstStep := newPerStepTracker("samples read if first step", timeRange.StepCount)
			floats := NewFPointRingBuffer(memoryConsumptionTracker)
			histograms := NewHPointRingBuffer(memoryConsumptionTracker)

			appendPoint := func(ts time.Time) {
				require.NoError(t, testCase.append(timestamp.FromTime(ts), floats, histograms))
			}
			clearPoints := func() {
				floats.Release()
				histograms.Release()
			}

			appendPoint(start.Add(-3 * time.Second))
			appendPoint(start.Add(-2 * time.Second))
			appendPoint(start.Add(-time.Second))
			appendPoint(start)

			// Samples from rangeStart up to and including rangeEnd should be included.
			require.NoError(t, stats.TrackSamplesForRangeVectorSelector(timestamp.FromTime(start), floats, histograms, timestamp.FromTime(start.Add(-4*time.Second)), timestamp.FromTime(start), false, nil, 0))
			samplesProcessedPerStep.requireChange(t, stats.allSeries.samplesProcessedPerStep, 4*testCase.samplesPerPoint, 0, 0)
			samplesReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 4*testCase.samplesPerPoint, 0, 0)
			samplesReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 4*testCase.samplesPerPoint, 0, 0)

			// Samples after rangeEnd should not be included.
			require.NoError(t, stats.TrackSamplesForRangeVectorSelector(timestamp.FromTime(start), floats, histograms, timestamp.FromTime(start.Add(-4*time.Second)), timestamp.FromTime(start.Add(-1*time.Second)), false, nil, 0))
			samplesProcessedPerStep.requireChange(t, stats.allSeries.samplesProcessedPerStep, 3*testCase.samplesPerPoint, 0, 0)
			samplesReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 3*testCase.samplesPerPoint, 0, 0)
			samplesReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 3*testCase.samplesPerPoint, 0, 0)

			// Should behave the same way for subsequent steps as well.
			require.NoError(t, stats.TrackSamplesForRangeVectorSelector(timestamp.FromTime(start.Add(step)), floats, histograms, timestamp.FromTime(start.Add(-4*time.Second)), timestamp.FromTime(start), false, nil, 0))
			samplesProcessedPerStep.requireChange(t, stats.allSeries.samplesProcessedPerStep, 0, 4*testCase.samplesPerPoint, 0)
			samplesReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 0, 4*testCase.samplesPerPoint, 0)
			samplesReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 0, 4*testCase.samplesPerPoint, 0)

			// If the range is greater than the step, then only samples since the previous step should be counted as new.
			clearPoints()
			appendPoint(start.Add(-2 * step).Add(-time.Millisecond))
			appendPoint(start.Add(-2 * step))
			appendPoint(start.Add(-3 * time.Second))
			appendPoint(start.Add(-2 * time.Second))
			appendPoint(start.Add(-time.Second))
			appendPoint(start)
			require.NoError(t, stats.TrackSamplesForRangeVectorSelector(timestamp.FromTime(start), floats, histograms, timestamp.FromTime(start.Add(-3*step)), timestamp.FromTime(start), false, nil, 0))
			samplesProcessedPerStep.requireChange(t, stats.allSeries.samplesProcessedPerStep, 6*testCase.samplesPerPoint, 0, 0)
			samplesReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 4*testCase.samplesPerPoint, 0, 0)
			samplesReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 6*testCase.samplesPerPoint, 0, 0)

			require.NoError(t, stats.TrackSamplesForRangeVectorSelector(timestamp.FromTime(start.Add(step)), floats, histograms, timestamp.FromTime(start.Add(-3*step)), timestamp.FromTime(start), false, nil, 0))
			samplesProcessedPerStep.requireChange(t, stats.allSeries.samplesProcessedPerStep, 0, 6*testCase.samplesPerPoint, 0)
			samplesReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 0, 4*testCase.samplesPerPoint, 0)
			samplesReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 0, 6*testCase.samplesPerPoint, 0)

			// Using empty buffers should not change anything.
			clearPoints()
			require.NoError(t, stats.TrackSamplesForRangeVectorSelector(timestamp.FromTime(start), floats, histograms, timestamp.FromTime(start.Add(-4*time.Second)), timestamp.FromTime(start), false, nil, 0))
			samplesProcessedPerStep.requireNoChange(t, stats.allSeries.samplesProcessedPerStep)
			samplesReadIfSubsequentStep.requireNoChange(t, stats.allSeries.samplesReadIfSubsequentStep)

			stats.Close()
			floats.Close()
			histograms.Close()
			require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())

			require.Equal(t, uint64((4+3+4+6+4)*testCase.samplesPerPoint), queryStats.LoadPhysicalSamplesRead())
		})
	}
}

func TestOperatorEvaluationStats_TrackSamplesForRangeVectorSelector_FloatsAndHistograms(t *testing.T) {
	start := timestamp.Time(0)
	step := time.Minute
	end := start.Add(2 * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)

	queryStats, ctx := stats.ContextWithEmptyStats(context.Background())
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stats, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
	require.NoError(t, err)

	samplesProcessedPerStep := newPerStepTracker("samples processed", timeRange.StepCount)
	samplesReadIfSubsequentStep := newPerStepTracker("samples read if subsequent step", timeRange.StepCount)
	samplesReadIfFirstStep := newPerStepTracker("samples read if first step", timeRange.StepCount)

	floats := NewFPointRingBuffer(memoryConsumptionTracker)
	histograms := NewHPointRingBuffer(memoryConsumptionTracker)

	h := &histogram.FloatHistogram{}
	require.NoError(t, floats.Append(promql.FPoint{T: timestamp.FromTime(start.Add(-3 * time.Second))}))
	require.NoError(t, histograms.Append(promql.HPoint{T: timestamp.FromTime(start.Add(-2 * time.Second)), H: h}))
	require.NoError(t, floats.Append(promql.FPoint{T: timestamp.FromTime(start.Add(-time.Second))}))

	require.NoError(t, stats.TrackSamplesForRangeVectorSelector(timestamp.FromTime(start), floats, histograms, timestamp.FromTime(start.Add(-4*time.Second)), timestamp.FromTime(start), false, nil, 0))
	samplesProcessedPerStep.requireChange(t, stats.allSeries.samplesProcessedPerStep, 2+EquivalentFloatSampleCount(h), 0, 0)
	samplesReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 2+EquivalentFloatSampleCount(h), 0, 0)
	samplesReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 2+EquivalentFloatSampleCount(h), 0, 0)

	stats.Close()
	floats.Close()
	histograms.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())

	require.Equal(t, uint64(2+EquivalentFloatSampleCount(h)), queryStats.LoadPhysicalSamplesRead())
}

func TestOperatorEvaluationStats_TrackSamplesForRangeVectorSelector_FixedTimestamp(t *testing.T) {
	start := timestamp.Time(0)
	step := time.Minute
	end := start.Add(2 * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)

	queryStats, ctx := stats.ContextWithEmptyStats(context.Background())
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stats, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
	require.NoError(t, err)

	samplesProcessedPerStep := newPerStepTracker("samples processed", timeRange.StepCount)
	samplesReadIfSubsequentStep := newPerStepTracker("samples read if subsequent step", timeRange.StepCount)
	samplesReadIfFirstStep := newPerStepTracker("samples read if first step", timeRange.StepCount)

	floats := NewFPointRingBuffer(memoryConsumptionTracker)
	histograms := NewHPointRingBuffer(memoryConsumptionTracker)

	require.NoError(t, floats.Append(promql.FPoint{T: timestamp.FromTime(start.Add(-2 * time.Second))}))
	require.NoError(t, floats.Append(promql.FPoint{T: timestamp.FromTime(start.Add(-time.Second))}))

	haveTimestamp := true
	require.NoError(t, stats.TrackSamplesForRangeVectorSelector(timestamp.FromTime(start), floats, histograms, timestamp.FromTime(start.Add(-4*time.Second)), timestamp.FromTime(start), haveTimestamp, nil, 0))

	// If the range vector selector was evaluated at a fixed timestamp, then no samples would be read if the step is a subsequent step.
	samplesProcessedPerStep.requireChange(t, stats.allSeries.samplesProcessedPerStep, 2, 0, 0)
	samplesReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 0, 0, 0)
	samplesReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 2, 0, 0)

	// Same applies when the second step is evaluated.
	require.NoError(t, stats.TrackSamplesForRangeVectorSelector(timestamp.FromTime(start.Add(step)), floats, histograms, timestamp.FromTime(start.Add(-4*time.Second)), timestamp.FromTime(start), haveTimestamp, nil, 0))
	samplesProcessedPerStep.requireChange(t, stats.allSeries.samplesProcessedPerStep, 0, 2, 0)
	samplesReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 0, 0, 0)
	samplesReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 0, 2, 0)

	stats.Close()
	floats.Close()
	histograms.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())

	require.Equal(t, uint64(2), queryStats.LoadPhysicalSamplesRead())
}

func TestOperatorEvaluationStats_Subsets_TrackSampleForInstantVectorSelector(t *testing.T) {
	start := timestamp.Time(0)
	step := time.Minute
	end := start.Add(2 * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)

	queryStats, ctx := stats.ContextWithEmptyStats(context.Background())
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stats, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 2)
	require.NoError(t, err)
	require.Len(t, stats.subsets, 2)

	overallProcessed := newPerStepTracker("overall samples processed", timeRange.StepCount)
	overallReadIfSubsequentStep := newPerStepTracker("overall samples read if subsequent step", timeRange.StepCount)
	overallReadIfFirstStep := newPerStepTracker("overall samples read if first step", timeRange.StepCount)
	subset0Processed := newPerStepTracker("subset[0] samples processed", timeRange.StepCount)
	subset0ReadIfSubsequentStep := newPerStepTracker("subset[0] samples read if subsequent step", timeRange.StepCount)
	subset0ReadIfFirstStep := newPerStepTracker("subset[0] samples read if first step", timeRange.StepCount)
	subset1Processed := newPerStepTracker("subset[1] samples processed", timeRange.StepCount)
	subset1ReadIfSubsequentStep := newPerStepTracker("subset[1] samples read if subsequent step", timeRange.StepCount)
	subset1ReadIfFirstStep := newPerStepTracker("subset[1] samples read if first step", timeRange.StepCount)

	// Test series that matches first subset only.
	require.NoError(t, stats.TrackSampleForInstantVectorSelector(timestamp.FromTime(start), 3, []bool{true, false}, 0))
	overallProcessed.requireChange(t, stats.allSeries.samplesProcessedPerStep, 3, 0, 0)
	overallReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 3, 0, 0)
	overallReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 3, 0, 0)
	subset0Processed.requireChange(t, stats.subsets[0].samplesProcessedPerStep, 3, 0, 0)
	subset0ReadIfSubsequentStep.requireChange(t, stats.subsets[0].samplesReadIfSubsequentStep, 3, 0, 0)
	subset0ReadIfFirstStep.requireChange(t, stats.subsets[0].samplesReadIfFirstStep, 3, 0, 0)
	subset1Processed.requireNoChange(t, stats.subsets[1].samplesProcessedPerStep)
	subset1ReadIfSubsequentStep.requireNoChange(t, stats.subsets[1].samplesReadIfSubsequentStep)
	subset1ReadIfFirstStep.requireNoChange(t, stats.subsets[1].samplesReadIfFirstStep)

	// Test series that matches second subset only.
	require.NoError(t, stats.TrackSampleForInstantVectorSelector(timestamp.FromTime(start.Add(step)), 2, []bool{false, true}, 0))
	overallProcessed.requireChange(t, stats.allSeries.samplesProcessedPerStep, 0, 2, 0)
	overallReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 0, 2, 0)
	overallReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 0, 2, 0)
	subset0Processed.requireNoChange(t, stats.subsets[0].samplesProcessedPerStep)
	subset0ReadIfSubsequentStep.requireNoChange(t, stats.subsets[0].samplesReadIfSubsequentStep)
	subset0ReadIfFirstStep.requireNoChange(t, stats.subsets[0].samplesReadIfFirstStep)
	subset1Processed.requireChange(t, stats.subsets[1].samplesProcessedPerStep, 0, 2, 0)
	subset1ReadIfSubsequentStep.requireChange(t, stats.subsets[1].samplesReadIfSubsequentStep, 0, 2, 0)
	subset1ReadIfFirstStep.requireChange(t, stats.subsets[1].samplesReadIfFirstStep, 0, 2, 0)

	// Test series that matches neither subset.
	require.NoError(t, stats.TrackSampleForInstantVectorSelector(timestamp.FromTime(start.Add(2*step)), 1, []bool{false, false}, 0))
	overallProcessed.requireChange(t, stats.allSeries.samplesProcessedPerStep, 0, 0, 1)
	overallReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 0, 0, 1)
	overallReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 0, 0, 1)
	subset0Processed.requireNoChange(t, stats.subsets[0].samplesProcessedPerStep)
	subset0ReadIfSubsequentStep.requireNoChange(t, stats.subsets[0].samplesReadIfSubsequentStep)
	subset0ReadIfFirstStep.requireNoChange(t, stats.subsets[0].samplesReadIfFirstStep)
	subset1Processed.requireNoChange(t, stats.subsets[1].samplesProcessedPerStep)
	subset1ReadIfSubsequentStep.requireNoChange(t, stats.subsets[1].samplesReadIfSubsequentStep)
	subset1ReadIfFirstStep.requireNoChange(t, stats.subsets[1].samplesReadIfFirstStep)

	stats.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())

	require.Equal(t, uint64(3+2+1), queryStats.LoadPhysicalSamplesRead())
}

func TestOperatorEvaluationStats_Subsets_TrackSamplesForRangeVectorSelector(t *testing.T) {
	start := timestamp.Time(0)
	step := time.Minute
	end := start.Add(2 * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)

	queryStats, ctx := stats.ContextWithEmptyStats(context.Background())
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stats, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 1)
	require.NoError(t, err)

	floats := NewFPointRingBuffer(memoryConsumptionTracker)
	histograms := NewHPointRingBuffer(memoryConsumptionTracker)
	require.NoError(t, floats.Append(promql.FPoint{T: timestamp.FromTime(start.Add(-3 * time.Second))}))
	require.NoError(t, floats.Append(promql.FPoint{T: timestamp.FromTime(start.Add(-2 * time.Second))}))
	require.NoError(t, floats.Append(promql.FPoint{T: timestamp.FromTime(start.Add(-time.Second))}))
	require.NoError(t, floats.Append(promql.FPoint{T: timestamp.FromTime(start)}))

	overallProcessed := newPerStepTracker("overall samples processed", timeRange.StepCount)
	overallReadIfSubsequentStep := newPerStepTracker("overall samples read if subsequent step", timeRange.StepCount)
	overallReadIfFirstStep := newPerStepTracker("overall samples read if first step", timeRange.StepCount)
	subsetProcessed := newPerStepTracker("subset samples processed", timeRange.StepCount)
	subsetReadIfSubsequentStep := newPerStepTracker("subset samples read if subsequent step", timeRange.StepCount)
	subsetReadIfFirstStep := newPerStepTracker("subset samples read if first step", timeRange.StepCount)

	// Matching series: both overall and subset should be updated.
	require.NoError(t, stats.TrackSamplesForRangeVectorSelector(timestamp.FromTime(start), floats, histograms, timestamp.FromTime(start.Add(-4*time.Second)), timestamp.FromTime(start), false, []bool{true}, 0))
	overallProcessed.requireChange(t, stats.allSeries.samplesProcessedPerStep, 4, 0, 0)
	overallReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 4, 0, 0)
	overallReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 4, 0, 0)
	subsetProcessed.requireChange(t, stats.subsets[0].samplesProcessedPerStep, 4, 0, 0)
	subsetReadIfSubsequentStep.requireChange(t, stats.subsets[0].samplesReadIfSubsequentStep, 4, 0, 0)
	subsetReadIfFirstStep.requireChange(t, stats.subsets[0].samplesReadIfFirstStep, 4, 0, 0)

	// Non-matching series: only overall should be updated.
	require.NoError(t, stats.TrackSamplesForRangeVectorSelector(timestamp.FromTime(start.Add(step)), floats, histograms, timestamp.FromTime(start.Add(-4*time.Second)), timestamp.FromTime(start), false, []bool{false}, 0))
	overallProcessed.requireChange(t, stats.allSeries.samplesProcessedPerStep, 0, 4, 0)
	overallReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 0, 4, 0)
	overallReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 0, 4, 0)
	subsetProcessed.requireNoChange(t, stats.subsets[0].samplesProcessedPerStep)
	subsetReadIfSubsequentStep.requireNoChange(t, stats.subsets[0].samplesReadIfSubsequentStep)
	subsetReadIfFirstStep.requireNoChange(t, stats.subsets[0].samplesReadIfFirstStep)

	stats.Close()
	floats.Close()
	histograms.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())

	require.Equal(t, uint64(4+4), queryStats.LoadPhysicalSamplesRead())
}

func TestOperatorEvaluationStats_MultiNode_TrackSampleForInstantVectorSelector(t *testing.T) {
	start := timestamp.Time(0)
	step := time.Minute
	end := start.Add(2 * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)

	queryStats, ctx := stats.ContextWithEmptyStats(context.Background())
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stats, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
	require.NoError(t, err)

	overallProcessed := newPerStepTracker("overall samples processed", timeRange.StepCount)
	overallReadIfSubsequentStep := newPerStepTracker("overall samples read if subsequent step", timeRange.StepCount)
	overallReadIfFirstStep := newPerStepTracker("overall samples read if first step", timeRange.StepCount)
	nodeId1Processed := newPerStepTracker("nodeId=1 samples processed", timeRange.StepCount)
	nodeId1ReadIfSubsequentStep := newPerStepTracker("nodeId=1 samples read if subsequent step", timeRange.StepCount)
	nodeId1ReadIfFirstStep := newPerStepTracker("nodeId=1 samples read if first step", timeRange.StepCount)
	nodeId2Processed := newPerStepTracker("nodeId=2 samples processed", timeRange.StepCount)
	nodeId2ReadIfSubsequentStep := newPerStepTracker("nodeId=2 samples read if subsequent step", timeRange.StepCount)
	nodeId2ReadIfFirstStep := newPerStepTracker("nodeId=2 samples read if first step", timeRange.StepCount)

	// Samples from selector node 1 should increase samples read overall and for that specific node.
	require.NoError(t, stats.TrackSampleForInstantVectorSelector(timestamp.FromTime(start), 3, nil, 1))
	overallProcessed.requireChange(t, stats.allSeries.samplesProcessedPerStep, 3, 0, 0)
	overallReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 3, 0, 0)
	overallReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 3, 0, 0)
	nodeId1Processed.requireChange(t, stats.allSeries.samplesPerNode[1].samplesProcessedPerStep, 3, 0, 0)
	nodeId1ReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesPerNode[1].samplesReadIfSubsequentStep, 3, 0, 0)
	nodeId1ReadIfFirstStep.requireChange(t, stats.allSeries.samplesPerNode[1].samplesReadIfFirstStep, 3, 0, 0)
	// Not asserting anything about node 2 samples because per-node stats are created on-demand.

	// Samples from selector node 2 should increase samples read overall and for that specific node while leaving node 1 samples unchanged.
	require.NoError(t, stats.TrackSampleForInstantVectorSelector(timestamp.FromTime(start.Add(step)), 2, nil, 2))
	overallProcessed.requireChange(t, stats.allSeries.samplesProcessedPerStep, 0, 2, 0)
	overallReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 0, 2, 0)
	overallReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 0, 2, 0)
	nodeId1Processed.requireNoChange(t, stats.allSeries.samplesPerNode[1].samplesProcessedPerStep)
	nodeId1ReadIfSubsequentStep.requireNoChange(t, stats.allSeries.samplesPerNode[1].samplesReadIfSubsequentStep)
	nodeId1ReadIfFirstStep.requireNoChange(t, stats.allSeries.samplesPerNode[1].samplesReadIfFirstStep)
	nodeId2Processed.requireChange(t, stats.allSeries.samplesPerNode[2].samplesProcessedPerStep, 0, 2, 0)
	nodeId2ReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesPerNode[2].samplesReadIfSubsequentStep, 0, 2, 0)
	nodeId2ReadIfFirstStep.requireChange(t, stats.allSeries.samplesPerNode[2].samplesReadIfFirstStep, 0, 2, 0)

	stats.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())

	require.Equal(t, uint64(3+2), queryStats.LoadPhysicalSamplesRead())
}

func TestOperatorEvaluationStats_MultiNode_TrackSamplesForRangeVectorSelector(t *testing.T) {
	start := timestamp.Time(0)
	step := time.Minute
	end := start.Add(2 * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)

	queryStats, ctx := stats.ContextWithEmptyStats(context.Background())
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stats, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
	require.NoError(t, err)

	floats := NewFPointRingBuffer(memoryConsumptionTracker)
	histograms := NewHPointRingBuffer(memoryConsumptionTracker)
	require.NoError(t, floats.Append(promql.FPoint{T: timestamp.FromTime(start.Add(-3 * time.Second))}))
	require.NoError(t, floats.Append(promql.FPoint{T: timestamp.FromTime(start.Add(-2 * time.Second))}))
	require.NoError(t, floats.Append(promql.FPoint{T: timestamp.FromTime(start.Add(-time.Second))}))
	require.NoError(t, floats.Append(promql.FPoint{T: timestamp.FromTime(start)}))

	overallProcessed := newPerStepTracker("overall samples processed", timeRange.StepCount)
	overallReadIfSubsequentStep := newPerStepTracker("overall samples read if subsequent step", timeRange.StepCount)
	overallReadIfFirstStep := newPerStepTracker("overall samples read if first step", timeRange.StepCount)
	nodeId1Processed := newPerStepTracker("nodeId=1 samples processed", timeRange.StepCount)
	nodeId1ReadIfSubsequentStep := newPerStepTracker("nodeId=1 samples read if subsequent step", timeRange.StepCount)
	nodeId1ReadIfFirstStep := newPerStepTracker("nodeId=1 samples read if first step", timeRange.StepCount)
	nodeId2Processed := newPerStepTracker("nodeId=2 samples processed", timeRange.StepCount)
	nodeId2ReadIfSubsequentStep := newPerStepTracker("nodeId=2 samples read if subsequent step", timeRange.StepCount)
	nodeId2ReadIfFirstStep := newPerStepTracker("nodeId=2 samples read if first step", timeRange.StepCount)

	// Samples from selector node 1 should increase samples read overall and for that specific node.
	require.NoError(t, stats.TrackSamplesForRangeVectorSelector(timestamp.FromTime(start), floats, histograms, timestamp.FromTime(start.Add(-4*time.Second)), timestamp.FromTime(start), false, nil, 1))
	overallProcessed.requireChange(t, stats.allSeries.samplesProcessedPerStep, 4, 0, 0)
	overallReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 4, 0, 0)
	overallReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 4, 0, 0)
	nodeId1Processed.requireChange(t, stats.allSeries.samplesPerNode[1].samplesProcessedPerStep, 4, 0, 0)
	nodeId1ReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesPerNode[1].samplesReadIfSubsequentStep, 4, 0, 0)
	nodeId1ReadIfFirstStep.requireChange(t, stats.allSeries.samplesPerNode[1].samplesReadIfFirstStep, 4, 0, 0)
	// Not asserting anything about node 2 samples because per-node stats are created on-demand.

	// Samples from selector node 2 should increase samples read overall and for that specific node while leaving node 1 samples unchanged.
	require.NoError(t, stats.TrackSamplesForRangeVectorSelector(timestamp.FromTime(start.Add(step)), floats, histograms, timestamp.FromTime(start.Add(-4*time.Second)), timestamp.FromTime(start), false, nil, 2))
	overallProcessed.requireChange(t, stats.allSeries.samplesProcessedPerStep, 0, 4, 0)
	overallReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesReadIfSubsequentStep, 0, 4, 0)
	overallReadIfFirstStep.requireChange(t, stats.allSeries.samplesReadIfFirstStep, 0, 4, 0)
	nodeId1Processed.requireNoChange(t, stats.allSeries.samplesPerNode[1].samplesProcessedPerStep)
	nodeId1ReadIfSubsequentStep.requireNoChange(t, stats.allSeries.samplesPerNode[1].samplesReadIfSubsequentStep)
	nodeId1ReadIfFirstStep.requireNoChange(t, stats.allSeries.samplesPerNode[1].samplesReadIfFirstStep)
	nodeId2Processed.requireChange(t, stats.allSeries.samplesPerNode[2].samplesProcessedPerStep, 0, 4, 0)
	nodeId2ReadIfSubsequentStep.requireChange(t, stats.allSeries.samplesPerNode[2].samplesReadIfSubsequentStep, 0, 4, 0)
	nodeId2ReadIfFirstStep.requireChange(t, stats.allSeries.samplesPerNode[2].samplesReadIfFirstStep, 0, 4, 0)

	stats.Close()
	floats.Close()
	histograms.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())

	require.Equal(t, uint64(4+4), queryStats.LoadPhysicalSamplesRead())
}

type perStepTracker struct {
	name    string
	current []int64
}

func newPerStepTracker(name string, steps int) *perStepTracker {
	return &perStepTracker{
		name:    name,
		current: make([]int64, steps),
	}
}

func (p *perStepTracker) requireChange(t *testing.T, actual []int64, delta ...int64) {
	require.Len(t, delta, len(p.current), "invalid requireChange call, delta does not contain expected number of steps")
	for i := range delta {
		p.current[i] += delta[i]
	}

	require.Equalf(t, p.current, actual, "unexpected value for %s, expected change of %v", p.name, delta)
}

func (p *perStepTracker) requireNoChange(t *testing.T, actual []int64) {
	require.Equal(t, p.current, actual)
}

func TestOperatorEvaluationStats_Add(t *testing.T) {
	start := timestamp.Time(0)
	step := time.Minute
	end := start.Add(2 * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)

	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	s1, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
	require.NoError(t, err)
	s2, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
	require.NoError(t, err)

	s1.allSeries.samplesProcessedPerStep[0] = 10
	s1.allSeries.samplesProcessedPerStep[1] = 20
	s1.allSeries.samplesProcessedPerStep[2] = 30
	s1.allSeries.samplesReadIfSubsequentStep[0] = 1
	s1.allSeries.samplesReadIfSubsequentStep[1] = 2
	s1.allSeries.samplesReadIfSubsequentStep[2] = 3
	s1.allSeries.samplesReadIfFirstStep[0] = 100
	s1.allSeries.samplesReadIfFirstStep[1] = 200
	s1.allSeries.samplesReadIfFirstStep[2] = 300

	s2.allSeries.samplesProcessedPerStep[0] = 40
	s2.allSeries.samplesProcessedPerStep[1] = 50
	s2.allSeries.samplesProcessedPerStep[2] = 60
	s2.allSeries.samplesReadIfSubsequentStep[0] = 4
	s2.allSeries.samplesReadIfSubsequentStep[1] = 5
	s2.allSeries.samplesReadIfSubsequentStep[2] = 6
	s2.allSeries.samplesReadIfFirstStep[0] = 400
	s2.allSeries.samplesReadIfFirstStep[1] = 500
	s2.allSeries.samplesReadIfFirstStep[2] = 600

	require.NoError(t, s1.Add(s2))
	require.Equal(t, []int64{50, 70, 90}, s1.allSeries.samplesProcessedPerStep)
	require.Equal(t, []int64{5, 7, 9}, s1.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, []int64{500, 700, 900}, s1.allSeries.samplesReadIfFirstStep)

	// s2 should be unchanged.
	require.Equal(t, []int64{40, 50, 60}, s2.allSeries.samplesProcessedPerStep)
	require.Equal(t, []int64{4, 5, 6}, s2.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, []int64{400, 500, 600}, s2.allSeries.samplesReadIfFirstStep)

	s1.Close()
	s2.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestOperatorEvaluationStats_Add_DifferentTimeRanges(t *testing.T) {
	start := timestamp.Time(0)
	step := time.Minute

	timeRange1 := NewRangeQueryTimeRange(start, start.Add(2*step), step)
	timeRange2 := NewRangeQueryTimeRange(start, start.Add(3*step), step)

	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	s1, err := NewOperatorEvaluationStats(ctx, timeRange1, memoryConsumptionTracker, 0)
	require.NoError(t, err)
	s2, err := NewOperatorEvaluationStats(ctx, timeRange2, memoryConsumptionTracker, 0)
	require.NoError(t, err)

	require.EqualError(t, s1.Add(s2), "cannot add OperatorEvaluationStats with different time ranges")

	s1.Close()
	s2.Close()
}

func TestOperatorEvaluationStats_Add_WithSubsets(t *testing.T) {
	start := timestamp.Time(0)
	step := time.Minute
	end := start.Add(2 * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)

	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	t.Run("receiver has subsets, other does not", func(t *testing.T) {
		withSubsets, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 1)
		require.NoError(t, err)
		withoutSubsets, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
		require.NoError(t, err)

		withSubsets.allSeries.samplesProcessedPerStep[0] = 10
		withSubsets.allSeries.samplesProcessedPerStep[1] = 20
		withSubsets.allSeries.samplesReadIfSubsequentStep[0] = 1
		withSubsets.allSeries.samplesReadIfSubsequentStep[1] = 2
		withSubsets.allSeries.samplesReadIfFirstStep[0] = 100
		withSubsets.allSeries.samplesReadIfFirstStep[1] = 200
		withSubsets.subsets[0].samplesProcessedPerStep[0] = 5
		withSubsets.subsets[0].samplesReadIfSubsequentStep[0] = 3
		withSubsets.subsets[0].samplesReadIfFirstStep[0] = 300

		withoutSubsets.allSeries.samplesProcessedPerStep[0] = 40
		withoutSubsets.allSeries.samplesProcessedPerStep[1] = 50
		withoutSubsets.allSeries.samplesReadIfSubsequentStep[0] = 4
		withoutSubsets.allSeries.samplesReadIfSubsequentStep[1] = 5
		withoutSubsets.allSeries.samplesReadIfFirstStep[0] = 400
		withoutSubsets.allSeries.samplesReadIfFirstStep[1] = 500

		require.NoError(t, withSubsets.Add(withoutSubsets))

		// Overall stats should be summed.
		require.Equal(t, []int64{50, 70, 0}, withSubsets.allSeries.samplesProcessedPerStep)
		require.Equal(t, []int64{5, 7, 0}, withSubsets.allSeries.samplesReadIfSubsequentStep)
		require.Equal(t, []int64{500, 700, 0}, withSubsets.allSeries.samplesReadIfFirstStep)

		// other's overall should be added to each subset.
		require.Equal(t, []int64{45, 50, 0}, withSubsets.subsets[0].samplesProcessedPerStep)
		require.Equal(t, []int64{7, 5, 0}, withSubsets.subsets[0].samplesReadIfSubsequentStep)
		require.Equal(t, []int64{700, 500, 0}, withSubsets.subsets[0].samplesReadIfFirstStep)

		// Other instance should be unchanged.
		require.Equal(t, []int64{40, 50, 0}, withoutSubsets.allSeries.samplesProcessedPerStep)
		require.Equal(t, []int64{4, 5, 0}, withoutSubsets.allSeries.samplesReadIfSubsequentStep)
		require.Equal(t, []int64{400, 500, 0}, withoutSubsets.allSeries.samplesReadIfFirstStep)

		withSubsets.Close()
		withoutSubsets.Close()
	})

	t.Run("receiver has no subsets, other does: returns error", func(t *testing.T) {
		withoutSubsets, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
		require.NoError(t, err)
		withSubsets, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 1)
		require.NoError(t, err)

		require.EqualError(t, withoutSubsets.Add(withSubsets), "cannot add an OperatorEvaluationStats instance that has subsets")

		withoutSubsets.Close()
		withSubsets.Close()
	})

	t.Run("both have subsets: returns error", func(t *testing.T) {
		s1, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 1)
		require.NoError(t, err)
		s2, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 1)
		require.NoError(t, err)

		require.EqualError(t, s1.Add(s2), "cannot add an OperatorEvaluationStats instance that has subsets")

		s1.Close()
		s2.Close()
	})

	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestOperatorEvaluationStats_Add_WithMultiNode(t *testing.T) {
	start := timestamp.Time(0)
	timeRange := NewInstantQueryTimeRange(start)

	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	s1, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
	require.NoError(t, err)
	s2, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
	require.NoError(t, err)

	require.NoError(t, s1.TrackSampleForInstantVectorSelector(0, 1, nil, 1))
	require.NoError(t, s1.TrackSampleForInstantVectorSelector(0, 2, nil, 2))

	require.NoError(t, s2.TrackSampleForInstantVectorSelector(0, 3, nil, 1))
	require.NoError(t, s2.TrackSampleForInstantVectorSelector(0, 4, nil, 2))

	require.NoError(t, s1.Add(s2))

	// Overall stats should be summed.
	require.Equal(t, []int64{10}, s1.allSeries.samplesProcessedPerStep)
	require.Equal(t, []int64{10}, s1.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, []int64{10}, s1.allSeries.samplesReadIfFirstStep)

	// Each node should be included in s1 and summed.
	require.Equal(t, []int64{4}, s1.allSeries.samplesPerNode[1].samplesProcessedPerStep)
	require.Equal(t, []int64{4}, s1.allSeries.samplesPerNode[1].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{4}, s1.allSeries.samplesPerNode[1].samplesReadIfFirstStep)
	require.Equal(t, []int64{6}, s1.allSeries.samplesPerNode[2].samplesProcessedPerStep)
	require.Equal(t, []int64{6}, s1.allSeries.samplesPerNode[2].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{6}, s1.allSeries.samplesPerNode[2].samplesReadIfFirstStep)

	// Per-node stats in s2 should be unchanged.
	require.Equal(t, []int64{3}, s2.allSeries.samplesPerNode[1].samplesProcessedPerStep)
	require.Equal(t, []int64{3}, s2.allSeries.samplesPerNode[1].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{3}, s2.allSeries.samplesPerNode[1].samplesReadIfFirstStep)
	require.Equal(t, []int64{4}, s2.allSeries.samplesPerNode[2].samplesProcessedPerStep)
	require.Equal(t, []int64{4}, s2.allSeries.samplesPerNode[2].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{4}, s2.allSeries.samplesPerNode[2].samplesReadIfFirstStep)

	s1.Close()
	s2.Close()

	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestOperatorEvaluationStats_AddSingleStep(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	source, err := NewOperatorEvaluationStats(ctx, NewInstantQueryTimeRange(timestamp.Time(1234)), memoryConsumptionTracker, 1)
	require.NoError(t, err)

	source.allSeries.samplesProcessedPerStep[0] = 10
	source.allSeries.samplesReadIfSubsequentStep[0] = 1
	source.allSeries.samplesReadIfFirstStep[0] = 100
	source.subsets[0].samplesProcessedPerStep[0] = 5
	source.subsets[0].samplesReadIfSubsequentStep[0] = 3
	source.subsets[0].samplesReadIfFirstStep[0] = 300

	destination, err := NewOperatorEvaluationStats(ctx, NewInstantQueryTimeRange(timestamp.Time(5678)), memoryConsumptionTracker, 1)
	require.NoError(t, err)

	destination.allSeries.samplesProcessedPerStep[0] = 20
	destination.allSeries.samplesReadIfSubsequentStep[0] = 4
	destination.allSeries.samplesReadIfFirstStep[0] = 200
	destination.subsets[0].samplesProcessedPerStep[0] = 9
	destination.subsets[0].samplesReadIfSubsequentStep[0] = 7
	destination.subsets[0].samplesReadIfFirstStep[0] = 700

	require.NoError(t, destination.AddSingleStep(source))

	// The destination should be updated.
	require.Equal(t, int64(10+20), destination.allSeries.samplesProcessedPerStep[0])
	require.Equal(t, int64(1+4), destination.allSeries.samplesReadIfSubsequentStep[0])
	require.Equal(t, int64(100+200), destination.allSeries.samplesReadIfFirstStep[0])
	require.Equal(t, int64(5+9), destination.subsets[0].samplesProcessedPerStep[0])
	require.Equal(t, int64(3+7), destination.subsets[0].samplesReadIfSubsequentStep[0])
	require.Equal(t, int64(300+700), destination.subsets[0].samplesReadIfFirstStep[0])

	// The source should be unchanged.
	require.Equal(t, int64(10), source.allSeries.samplesProcessedPerStep[0])
	require.Equal(t, int64(1), source.allSeries.samplesReadIfSubsequentStep[0])
	require.Equal(t, int64(100), source.allSeries.samplesReadIfFirstStep[0])
	require.Equal(t, int64(5), source.subsets[0].samplesProcessedPerStep[0])
	require.Equal(t, int64(3), source.subsets[0].samplesReadIfSubsequentStep[0])
	require.Equal(t, int64(300), source.subsets[0].samplesReadIfFirstStep[0])

	source.Close()
	destination.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestOperationEvaluationStats_AddSingleStep_WithMultiNode(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	source, err := NewOperatorEvaluationStats(ctx, NewInstantQueryTimeRange(timestamp.Time(1234)), memoryConsumptionTracker, 0)
	require.NoError(t, err)

	destination, err := NewOperatorEvaluationStats(ctx, NewInstantQueryTimeRange(timestamp.Time(5678)), memoryConsumptionTracker, 0)
	require.NoError(t, err)

	require.NoError(t, source.TrackSampleForInstantVectorSelector(timestamp.Time(1234).UnixMilli(), 111, nil, 1))
	require.NoError(t, destination.TrackSampleForInstantVectorSelector(timestamp.Time(5678).UnixMilli(), 222, nil, 1))
	require.NoError(t, destination.AddSingleStep(source))

	// The destination should be updated.
	require.Equal(t, int64(333), destination.allSeries.samplesProcessedPerStep[0])
	require.Equal(t, int64(333), destination.allSeries.samplesReadIfSubsequentStep[0])
	require.Equal(t, int64(333), destination.allSeries.samplesReadIfFirstStep[0])
	require.Equal(t, int64(333), destination.allSeries.samplesPerNode[1].samplesProcessedPerStep[0])
	require.Equal(t, int64(333), destination.allSeries.samplesPerNode[1].samplesReadIfSubsequentStep[0])
	require.Equal(t, int64(333), destination.allSeries.samplesPerNode[1].samplesReadIfFirstStep[0])

	// The source should be unchanged.
	require.Equal(t, int64(111), source.allSeries.samplesProcessedPerStep[0])
	require.Equal(t, int64(111), source.allSeries.samplesReadIfSubsequentStep[0])
	require.Equal(t, int64(111), source.allSeries.samplesReadIfFirstStep[0])
	require.Equal(t, int64(111), source.allSeries.samplesPerNode[1].samplesProcessedPerStep[0])
	require.Equal(t, int64(111), source.allSeries.samplesPerNode[1].samplesReadIfSubsequentStep[0])
	require.Equal(t, int64(111), source.allSeries.samplesPerNode[1].samplesReadIfFirstStep[0])

	source.Close()
	destination.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestOperatorEvaluationStats_AddSingleStep_MultipleSteps(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	oneStep, err := NewOperatorEvaluationStats(ctx, NewInstantQueryTimeRange(timestamp.Time(0)), memoryConsumptionTracker, 0)
	require.NoError(t, err)

	multipleSteps, err := NewOperatorEvaluationStats(ctx, NewRangeQueryTimeRange(timestamp.Time(0), timestamp.Time(0).Add(5*time.Minute), time.Minute), memoryConsumptionTracker, 0)
	require.NoError(t, err)

	require.EqualError(t, oneStep.AddSingleStep(multipleSteps), "cannot add a single step to a OperatorEvaluationStats instance from another instance with 6 steps")
	require.EqualError(t, multipleSteps.AddSingleStep(oneStep), "cannot add a single step to a OperatorEvaluationStats instance with 6 steps")
}

func TestOperatorEvaluationStats_AddSubRange(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	startT := timestamp.Time(0)
	destination, err := NewOperatorEvaluationStats(ctx, NewRangeQueryTimeRange(startT, startT.Add(5*time.Minute), time.Minute), memoryConsumptionTracker, 0)
	require.NoError(t, err)

	multiStepSource, err := NewOperatorEvaluationStats(ctx, NewRangeQueryTimeRange(startT.Add(time.Minute), startT.Add(3*time.Minute), time.Minute), memoryConsumptionTracker, 0)
	require.NoError(t, err)
	multiStepSource.allSeries.samplesProcessedPerStep[0] = 1
	multiStepSource.allSeries.samplesProcessedPerStep[1] = 2
	multiStepSource.allSeries.samplesProcessedPerStep[2] = 3
	multiStepSource.allSeries.samplesReadIfSubsequentStep[0] = 11
	multiStepSource.allSeries.samplesReadIfSubsequentStep[1] = 12
	multiStepSource.allSeries.samplesReadIfSubsequentStep[2] = 13
	multiStepSource.allSeries.samplesReadIfFirstStep[0] = 101
	multiStepSource.allSeries.samplesReadIfFirstStep[1] = 102
	multiStepSource.allSeries.samplesReadIfFirstStep[2] = 103

	require.NoError(t, destination.AddSubRange(multiStepSource))
	require.Equal(t, []int64{0, 1, 2, 3, 0, 0}, destination.allSeries.samplesProcessedPerStep)
	require.Equal(t, []int64{0, 11, 12, 13, 0, 0}, destination.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, []int64{0, 101, 102, 103, 0, 0}, destination.allSeries.samplesReadIfFirstStep)

	// Even if the step isn't the same, adding a single step range should still work.
	singleStepSource, err := NewOperatorEvaluationStats(ctx, NewRangeQueryTimeRange(startT.Add(4*time.Minute), startT.Add(4*time.Minute), time.Millisecond), memoryConsumptionTracker, 0)
	require.NoError(t, err)
	singleStepSource.allSeries.samplesProcessedPerStep[0] = 4
	singleStepSource.allSeries.samplesReadIfSubsequentStep[0] = 14
	singleStepSource.allSeries.samplesReadIfFirstStep[0] = 104

	require.NoError(t, destination.AddSubRange(singleStepSource))
	require.Equal(t, []int64{0, 1, 2, 3, 0 + 4, 0}, destination.allSeries.samplesProcessedPerStep)
	require.Equal(t, []int64{0, 11, 12, 13, 0 + 14, 0}, destination.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, []int64{0, 101, 102, 103, 0 + 104, 0}, destination.allSeries.samplesReadIfFirstStep)

	wideSource, err := NewOperatorEvaluationStats(ctx, NewRangeQueryTimeRange(startT.Add(-2*time.Minute), startT.Add(7*time.Minute), time.Minute), memoryConsumptionTracker, 0)
	require.NoError(t, err)
	wideSource.allSeries.samplesProcessedPerStep[0] = 1
	wideSource.allSeries.samplesProcessedPerStep[1] = 2
	wideSource.allSeries.samplesProcessedPerStep[2] = 3
	wideSource.allSeries.samplesProcessedPerStep[3] = 4
	wideSource.allSeries.samplesProcessedPerStep[4] = 5
	wideSource.allSeries.samplesProcessedPerStep[5] = 6
	wideSource.allSeries.samplesProcessedPerStep[6] = 7
	wideSource.allSeries.samplesProcessedPerStep[7] = 8
	wideSource.allSeries.samplesProcessedPerStep[8] = 9
	wideSource.allSeries.samplesProcessedPerStep[9] = 10
	wideSource.allSeries.samplesReadIfSubsequentStep[0] = 11
	wideSource.allSeries.samplesReadIfSubsequentStep[1] = 12
	wideSource.allSeries.samplesReadIfSubsequentStep[2] = 13
	wideSource.allSeries.samplesReadIfSubsequentStep[3] = 14
	wideSource.allSeries.samplesReadIfSubsequentStep[4] = 15
	wideSource.allSeries.samplesReadIfSubsequentStep[5] = 16
	wideSource.allSeries.samplesReadIfSubsequentStep[6] = 17
	wideSource.allSeries.samplesReadIfSubsequentStep[7] = 18
	wideSource.allSeries.samplesReadIfSubsequentStep[8] = 19
	wideSource.allSeries.samplesReadIfSubsequentStep[9] = 20
	wideSource.allSeries.samplesReadIfFirstStep[0] = 101
	wideSource.allSeries.samplesReadIfFirstStep[1] = 102
	wideSource.allSeries.samplesReadIfFirstStep[2] = 103
	wideSource.allSeries.samplesReadIfFirstStep[3] = 104
	wideSource.allSeries.samplesReadIfFirstStep[4] = 105
	wideSource.allSeries.samplesReadIfFirstStep[5] = 106
	wideSource.allSeries.samplesReadIfFirstStep[6] = 107
	wideSource.allSeries.samplesReadIfFirstStep[7] = 108
	wideSource.allSeries.samplesReadIfFirstStep[8] = 109
	wideSource.allSeries.samplesReadIfFirstStep[9] = 110

	require.NoError(t, destination.AddSubRange(wideSource))
	require.Equal(t, []int64{0 + 3, 1 + 4, 2 + 5, 3 + 6, 4 + 7, 0 + 8}, destination.allSeries.samplesProcessedPerStep)
	require.Equal(t, []int64{0 + 13, 11 + 14, 12 + 15, 13 + 16, 14 + 17, 0 + 18}, destination.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, []int64{0 + 103, 101 + 104, 102 + 105, 103 + 106, 104 + 107, 0 + 108}, destination.allSeries.samplesReadIfFirstStep)
}

func TestOperatorEvaluationStats_AddSubRange_Subsets(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	startT := timestamp.Time(0)
	destination, err := NewOperatorEvaluationStats(ctx, NewRangeQueryTimeRange(startT, startT.Add(3*time.Minute), time.Minute), memoryConsumptionTracker, 1)
	require.NoError(t, err)

	source, err := NewOperatorEvaluationStats(ctx, NewInstantQueryTimeRange(startT.Add(2*time.Minute)), memoryConsumptionTracker, 1)
	require.NoError(t, err)
	source.allSeries.samplesProcessedPerStep[0] = 1
	source.allSeries.samplesReadIfSubsequentStep[0] = 11
	source.allSeries.samplesReadIfFirstStep[0] = 111
	source.subsets[0].samplesProcessedPerStep[0] = 2
	source.subsets[0].samplesReadIfSubsequentStep[0] = 22
	source.subsets[0].samplesReadIfFirstStep[0] = 222

	require.NoError(t, destination.AddSubRange(source))
	require.Equal(t, []int64{0, 0, 1, 0}, destination.allSeries.samplesProcessedPerStep)
	require.Equal(t, []int64{0, 0, 11, 0}, destination.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, []int64{0, 0, 111, 0}, destination.allSeries.samplesReadIfFirstStep)
	require.Equal(t, []int64{0, 0, 2, 0}, destination.subsets[0].samplesProcessedPerStep)
	require.Equal(t, []int64{0, 0, 22, 0}, destination.subsets[0].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{0, 0, 222, 0}, destination.subsets[0].samplesReadIfFirstStep)
}

func TestOperatorEvaluationStats_AddSubRange_MultiNode(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	startT := timestamp.Time(0)
	destination, err := NewOperatorEvaluationStats(ctx, NewRangeQueryTimeRange(startT, startT.Add(3*time.Minute), time.Minute), memoryConsumptionTracker, 0)
	require.NoError(t, err)

	source, err := NewOperatorEvaluationStats(ctx, NewInstantQueryTimeRange(startT.Add(2*time.Minute)), memoryConsumptionTracker, 0)
	require.NoError(t, err)

	require.NoError(t, source.TrackSampleForInstantVectorSelector(startT.Add(2*time.Minute).UnixMilli(), 1, nil, 1))
	require.NoError(t, source.TrackSampleForInstantVectorSelector(startT.Add(2*time.Minute).UnixMilli(), 2, nil, 2))
	require.NoError(t, destination.AddSubRange(source))

	require.Equal(t, []int64{0, 0, 3, 0}, destination.allSeries.samplesProcessedPerStep)
	require.Equal(t, []int64{0, 0, 3, 0}, destination.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, []int64{0, 0, 3, 0}, destination.allSeries.samplesReadIfFirstStep)
	require.Equal(t, []int64{0, 0, 1, 0}, destination.allSeries.samplesPerNode[1].samplesProcessedPerStep)
	require.Equal(t, []int64{0, 0, 1, 0}, destination.allSeries.samplesPerNode[1].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{0, 0, 1, 0}, destination.allSeries.samplesPerNode[1].samplesReadIfFirstStep)
	require.Equal(t, []int64{0, 0, 2, 0}, destination.allSeries.samplesPerNode[2].samplesProcessedPerStep)
	require.Equal(t, []int64{0, 0, 2, 0}, destination.allSeries.samplesPerNode[2].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{0, 0, 2, 0}, destination.allSeries.samplesPerNode[2].samplesReadIfFirstStep)

	source.Close()
	destination.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestOperatorEvaluationStats_AddSubRange_SingleStepDestination(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	startT := timestamp.Time(0).Add(2 * time.Minute)
	destination, err := NewOperatorEvaluationStats(ctx, NewInstantQueryTimeRange(startT), memoryConsumptionTracker, 0)
	require.NoError(t, err)

	source, err := NewOperatorEvaluationStats(ctx, NewRangeQueryTimeRange(startT.Add(-2*time.Minute), startT.Add(2*time.Minute), time.Minute), memoryConsumptionTracker, 0)
	require.NoError(t, err)
	source.allSeries.samplesProcessedPerStep[0] = 1
	source.allSeries.samplesProcessedPerStep[1] = 2
	source.allSeries.samplesProcessedPerStep[2] = 3
	source.allSeries.samplesProcessedPerStep[3] = 4
	source.allSeries.samplesProcessedPerStep[4] = 5
	source.allSeries.samplesReadIfSubsequentStep[0] = 11
	source.allSeries.samplesReadIfSubsequentStep[1] = 12
	source.allSeries.samplesReadIfSubsequentStep[2] = 13
	source.allSeries.samplesReadIfSubsequentStep[3] = 14
	source.allSeries.samplesReadIfSubsequentStep[4] = 15
	source.allSeries.samplesReadIfFirstStep[0] = 101
	source.allSeries.samplesReadIfFirstStep[1] = 102
	source.allSeries.samplesReadIfFirstStep[2] = 103
	source.allSeries.samplesReadIfFirstStep[3] = 104
	source.allSeries.samplesReadIfFirstStep[4] = 105

	require.NoError(t, destination.AddSubRange(source))
	require.Equal(t, []int64{3}, destination.allSeries.samplesProcessedPerStep)
	require.Equal(t, []int64{13}, destination.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, []int64{103}, destination.allSeries.samplesReadIfFirstStep)
}

func TestOperatorEvaluationStats_AddSubRange_ErrorCases(t *testing.T) {
	create := func(timeRange QueryTimeRange, subsetCount int) *OperatorEvaluationStats {
		ctx := context.Background()
		stats, err := NewOperatorEvaluationStats(ctx, timeRange, limiter.NewUnlimitedMemoryConsumptionTracker(ctx), subsetCount)
		require.NoError(t, err)
		return stats
	}

	testCases := map[string]struct {
		receiver      *OperatorEvaluationStats
		other         *OperatorEvaluationStats
		expectedError string
	}{
		"receiver has no subsets, other does": {
			receiver:      create(NewInstantQueryTimeRange(time.Now()), 0),
			other:         create(NewInstantQueryTimeRange(time.Now()), 1),
			expectedError: "cannot add a sub-range with 1 subset(s) to an OperatorEvaluationStats instance with 0 subset(s)",
		},
		"receiver has subsets, other does not": {
			receiver:      create(NewInstantQueryTimeRange(time.Now()), 1),
			other:         create(NewInstantQueryTimeRange(time.Now()), 0),
			expectedError: "cannot add a sub-range with 0 subset(s) to an OperatorEvaluationStats instance with 1 subset(s)",
		},
		"both have multiple steps and a different interval": {
			receiver:      create(NewRangeQueryTimeRange(timestamp.Time(1), timestamp.Time(50), time.Millisecond), 0),
			other:         create(NewRangeQueryTimeRange(timestamp.Time(3), timestamp.Time(7), 2*time.Millisecond), 0),
			expectedError: "cannot add a sub-range from an OperatorEvaluationStats instance with multiple steps and interval 2 ms to another instance with multiple steps and interval 1 ms",
		},
		"both have the same step, but other instance is entirely after receiver": {
			receiver:      create(NewRangeQueryTimeRange(timestamp.Time(100), timestamp.Time(500), 10*time.Millisecond), 0),
			other:         create(NewRangeQueryTimeRange(timestamp.Time(1000), timestamp.Time(1500), 10*time.Millisecond), 0),
			expectedError: "cannot add a sub-range from an OperatorEvaluationStats instance with time range [1000, 1500] and interval 10 ms to another instance with time range [100, 500] and interval 10 ms",
		},
		"both have the same step, but other instance is entirely before receiver": {
			receiver:      create(NewRangeQueryTimeRange(timestamp.Time(100), timestamp.Time(500), 10*time.Millisecond), 0),
			other:         create(NewRangeQueryTimeRange(timestamp.Time(50), timestamp.Time(80), 10*time.Millisecond), 0),
			expectedError: "cannot add a sub-range from an OperatorEvaluationStats instance with time range [50, 80] and interval 10 ms to another instance with time range [100, 500] and interval 10 ms",
		},
		"both have the same step and other instance is within receiver, but steps do not align": {
			receiver:      create(NewRangeQueryTimeRange(timestamp.Time(100), timestamp.Time(500), 10*time.Millisecond), 0),
			other:         create(NewRangeQueryTimeRange(timestamp.Time(151), timestamp.Time(351), 10*time.Millisecond), 0),
			expectedError: "cannot add a sub-range from an OperatorEvaluationStats instance with time range [151, 351] and interval 10 ms to another instance with time range [100, 500] and interval 10 ms",
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			err := testCase.receiver.AddSubRange(testCase.other)
			require.EqualError(t, err, testCase.expectedError)
		})
	}
}

func TestOperatorEvaluationStats_Clone(t *testing.T) {
	start := timestamp.Time(0)
	step := time.Minute
	end := start.Add(2 * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)

	stats, ctx := stats.ContextWithEmptyStats(context.Background())
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	original, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
	require.NoError(t, err)

	original.allSeries.samplesProcessedPerStep[0] = 10
	original.allSeries.samplesProcessedPerStep[1] = 20
	original.allSeries.samplesProcessedPerStep[2] = 30
	original.allSeries.samplesReadIfSubsequentStep[0] = 1
	original.allSeries.samplesReadIfSubsequentStep[1] = 2
	original.allSeries.samplesReadIfSubsequentStep[2] = 3
	original.allSeries.samplesReadIfFirstStep[0] = 100
	original.allSeries.samplesReadIfFirstStep[1] = 200
	original.allSeries.samplesReadIfFirstStep[2] = 300

	clone, err := original.Clone()
	require.NoError(t, err)

	// Clone should have the same values.
	require.Equal(t, original.allSeries.samplesProcessedPerStep, clone.allSeries.samplesProcessedPerStep)
	require.Equal(t, original.allSeries.samplesReadIfSubsequentStep, clone.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, original.allSeries.samplesReadIfFirstStep, clone.allSeries.samplesReadIfFirstStep)
	require.Equal(t, original.timeRange, clone.timeRange)
	require.Equal(t, stats, clone.queryStats)

	// Modifying the clone should not affect the original.
	clone.allSeries.samplesProcessedPerStep[0] = 99
	clone.allSeries.samplesReadIfSubsequentStep[0] = 99
	clone.allSeries.samplesReadIfFirstStep[0] = 99
	require.Equal(t, int64(10), original.allSeries.samplesProcessedPerStep[0])
	require.Equal(t, int64(1), original.allSeries.samplesReadIfSubsequentStep[0])
	require.Equal(t, int64(100), original.allSeries.samplesReadIfFirstStep[0])

	original.Close()
	clone.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestOperatorEvaluationStats_Clone_WithSubsets(t *testing.T) {
	start := timestamp.Time(0)
	step := time.Minute
	end := start.Add(2 * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)

	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	original, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 1)
	require.NoError(t, err)

	original.allSeries.samplesProcessedPerStep[0] = 10
	original.allSeries.samplesReadIfSubsequentStep[0] = 1
	original.allSeries.samplesReadIfFirstStep[0] = 100
	original.subsets[0].samplesProcessedPerStep[0] = 7
	original.subsets[0].samplesReadIfSubsequentStep[0] = 4
	original.subsets[0].samplesReadIfFirstStep[0] = 400

	clone, err := original.Clone()
	require.NoError(t, err)

	// Clone should have the same values including subsets.
	require.Equal(t, original.allSeries.samplesProcessedPerStep, clone.allSeries.samplesProcessedPerStep)
	require.Equal(t, original.allSeries.samplesReadIfSubsequentStep, clone.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, original.allSeries.samplesReadIfFirstStep, clone.allSeries.samplesReadIfFirstStep)
	require.Len(t, clone.subsets, 1)
	require.Equal(t, original.subsets[0].samplesProcessedPerStep, clone.subsets[0].samplesProcessedPerStep)
	require.Equal(t, original.subsets[0].samplesReadIfSubsequentStep, clone.subsets[0].samplesReadIfSubsequentStep)
	require.Equal(t, original.subsets[0].samplesReadIfFirstStep, clone.subsets[0].samplesReadIfFirstStep)

	// Modifying the clone's subset should not affect the original.
	clone.subsets[0].samplesProcessedPerStep[0] = 99
	clone.subsets[0].samplesReadIfSubsequentStep[0] = 99
	clone.subsets[0].samplesReadIfFirstStep[0] = 99
	require.Equal(t, int64(7), original.subsets[0].samplesProcessedPerStep[0])
	require.Equal(t, int64(4), original.subsets[0].samplesReadIfSubsequentStep[0])
	require.Equal(t, int64(400), original.subsets[0].samplesReadIfFirstStep[0])

	original.Close()
	clone.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestOperatorEvaluationStats_Clone_MultiNode(t *testing.T) {
	start := timestamp.Time(0)
	timeRange := NewInstantQueryTimeRange(start)

	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	original, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
	require.NoError(t, err)

	require.NoError(t, original.TrackSampleForInstantVectorSelector(start.UnixMilli(), 1, nil, 1))
	require.NoError(t, original.TrackSampleForInstantVectorSelector(start.UnixMilli(), 2, nil, 2))

	clone, err := original.Clone()
	require.NoError(t, err)

	// Clone should have the same values including per node stats.
	require.Equal(t, original.allSeries.samplesProcessedPerStep, clone.allSeries.samplesProcessedPerStep)
	require.Equal(t, original.allSeries.samplesReadIfSubsequentStep, clone.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, original.allSeries.samplesReadIfFirstStep, clone.allSeries.samplesReadIfFirstStep)

	require.Equal(t, original.allSeries.samplesPerNode[1].samplesProcessedPerStep, clone.allSeries.samplesPerNode[1].samplesProcessedPerStep)
	require.Equal(t, original.allSeries.samplesPerNode[1].samplesReadIfSubsequentStep, clone.allSeries.samplesPerNode[1].samplesReadIfSubsequentStep)
	require.Equal(t, original.allSeries.samplesPerNode[1].samplesReadIfFirstStep, clone.allSeries.samplesPerNode[1].samplesReadIfFirstStep)

	require.Equal(t, original.allSeries.samplesPerNode[2].samplesProcessedPerStep, clone.allSeries.samplesPerNode[2].samplesProcessedPerStep)
	require.Equal(t, original.allSeries.samplesPerNode[2].samplesReadIfSubsequentStep, clone.allSeries.samplesPerNode[2].samplesReadIfSubsequentStep)
	require.Equal(t, original.allSeries.samplesPerNode[2].samplesReadIfFirstStep, clone.allSeries.samplesPerNode[2].samplesReadIfFirstStep)

	// Modifying the original after the .Clone() call should not affect the clone.
	require.NoError(t, original.TrackSampleForInstantVectorSelector(start.UnixMilli(), 1, nil, 1))
	require.Equal(t, []int64{2}, original.allSeries.samplesPerNode[1].samplesProcessedPerStep)
	require.Equal(t, []int64{2}, original.allSeries.samplesPerNode[1].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{2}, original.allSeries.samplesPerNode[1].samplesReadIfFirstStep)
	require.Equal(t, []int64{1}, clone.allSeries.samplesPerNode[1].samplesProcessedPerStep)
	require.Equal(t, []int64{1}, clone.allSeries.samplesPerNode[1].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{1}, clone.allSeries.samplesPerNode[1].samplesReadIfFirstStep)

	original.Close()
	clone.Close()

	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestOperatorEvaluationStats_CloneSingleStep(t *testing.T) {
	start := timestamp.Time(0)
	step := time.Minute
	end := start.Add(2 * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)

	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	original, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 1)
	require.NoError(t, err)

	original.allSeries.samplesProcessedPerStep[0] = 10
	original.allSeries.samplesProcessedPerStep[1] = 20
	original.allSeries.samplesProcessedPerStep[2] = 30
	original.allSeries.samplesReadIfSubsequentStep[0] = 1
	original.allSeries.samplesReadIfSubsequentStep[1] = 2
	original.allSeries.samplesReadIfSubsequentStep[2] = 3
	original.allSeries.samplesReadIfFirstStep[0] = 100
	original.allSeries.samplesReadIfFirstStep[1] = 200
	original.allSeries.samplesReadIfFirstStep[2] = 300

	original.subsets[0].samplesProcessedPerStep[0] = 7
	original.subsets[0].samplesProcessedPerStep[1] = 8
	original.subsets[0].samplesProcessedPerStep[2] = 9
	original.subsets[0].samplesReadIfSubsequentStep[0] = 4
	original.subsets[0].samplesReadIfSubsequentStep[1] = 5
	original.subsets[0].samplesReadIfSubsequentStep[2] = 6
	original.subsets[0].samplesReadIfFirstStep[0] = 400
	original.subsets[0].samplesReadIfFirstStep[1] = 500
	original.subsets[0].samplesReadIfFirstStep[2] = 600

	singleStepTimeRange := NewInstantQueryTimeRange(start.Add(step))
	clone, err := original.CloneSingleStep(singleStepTimeRange)
	require.NoError(t, err)

	require.Equal(t, []int64{20}, clone.allSeries.samplesProcessedPerStep)
	require.Equal(t, []int64{2}, clone.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, []int64{200}, clone.allSeries.samplesReadIfFirstStep)
	require.Len(t, clone.subsets, 1)
	require.Equal(t, []int64{8}, clone.subsets[0].samplesProcessedPerStep)
	require.Equal(t, []int64{5}, clone.subsets[0].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{500}, clone.subsets[0].samplesReadIfFirstStep)

	// Modifying the clone should not affect the original.
	clone.allSeries.samplesProcessedPerStep[0] = 99
	clone.allSeries.samplesReadIfSubsequentStep[0] = 99
	clone.allSeries.samplesReadIfFirstStep[0] = 99
	clone.subsets[0].samplesProcessedPerStep[0] = 99
	clone.subsets[0].samplesReadIfSubsequentStep[0] = 99
	clone.subsets[0].samplesReadIfFirstStep[0] = 99
	require.Equal(t, int64(20), original.allSeries.samplesProcessedPerStep[1])
	require.Equal(t, int64(2), original.allSeries.samplesReadIfSubsequentStep[1])
	require.Equal(t, int64(200), original.allSeries.samplesReadIfFirstStep[1])
	require.Equal(t, int64(8), original.subsets[0].samplesProcessedPerStep[1])
	require.Equal(t, int64(5), original.subsets[0].samplesReadIfSubsequentStep[1])
	require.Equal(t, int64(500), original.subsets[0].samplesReadIfFirstStep[1])

	original.Close()
	clone.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestOperatorEvaluationStats_Clone_InvalidTimeRanges(t *testing.T) {
	start := timestamp.Time(0)
	step := time.Minute
	end := start.Add(2 * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)

	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	original, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
	require.NoError(t, err)

	testCases := map[string]struct {
		timeRange QueryTimeRange
		err       string
	}{
		"multiple steps": {
			timeRange: NewRangeQueryTimeRange(start, start.Add(3*step), step),
			err:       `cannot clone single step of OperatorEvaluationStats for time range with 4 steps`,
		},
		"not aligned to source time range": {
			timeRange: NewInstantQueryTimeRange(start.Add(30 * time.Second)),
			err:       `cannot clone single step of OperatorEvaluationStats because the desired time 30000 is not aligned with the steps of the source (start time 0, step 60000)`,
		},
		"after source time range": {
			timeRange: NewInstantQueryTimeRange(start.Add(5 * step)),
			err:       `cannot clone single step of OperatorEvaluationStats because the desired time 300000 is outside the source time range (start time 0, end time 120000)`,
		},
		"before source time range": {
			timeRange: NewInstantQueryTimeRange(start.Add(-step)),
			err:       `cannot clone single step of OperatorEvaluationStats because the desired time -60000 is outside the source time range (start time 0, end time 120000)`,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			_, err := original.CloneSingleStep(testCase.timeRange)
			require.EqualError(t, err, testCase.err)

		})
	}
}

func TestOperatorEvaluationStats_CloneSingleStep_MultiNode(t *testing.T) {
	start := timestamp.Time(0)
	step := time.Minute
	end := start.Add(2 * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)

	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	original, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 1)
	require.NoError(t, err)

	require.NoError(t, original.TrackSampleForInstantVectorSelector(start.UnixMilli(), 111, []bool{true}, 1))
	require.NoError(t, original.TrackSampleForInstantVectorSelector(start.Add(step).UnixMilli(), 222, []bool{true}, 1))
	require.NoError(t, original.TrackSampleForInstantVectorSelector(start.Add(step).UnixMilli(), 333, []bool{false}, 2))
	require.NoError(t, original.TrackSampleForInstantVectorSelector(start.Add(2*step).UnixMilli(), 444, []bool{false}, 2))

	singleStepTimeRange := NewInstantQueryTimeRange(start.Add(step))
	clone, err := original.CloneSingleStep(singleStepTimeRange)
	require.NoError(t, err)

	require.Equal(t, []int64{555}, clone.allSeries.samplesProcessedPerStep)
	require.Equal(t, []int64{555}, clone.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, []int64{555}, clone.allSeries.samplesReadIfFirstStep)
	require.Equal(t, []int64{222}, clone.allSeries.samplesPerNode[1].samplesProcessedPerStep)
	require.Equal(t, []int64{222}, clone.allSeries.samplesPerNode[1].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{222}, clone.allSeries.samplesPerNode[1].samplesReadIfFirstStep)
	require.Equal(t, []int64{333}, clone.allSeries.samplesPerNode[2].samplesProcessedPerStep)
	require.Equal(t, []int64{333}, clone.allSeries.samplesPerNode[2].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{333}, clone.allSeries.samplesPerNode[2].samplesReadIfFirstStep)

	require.Len(t, clone.subsets, 1)
	require.Equal(t, []int64{222}, clone.subsets[0].samplesProcessedPerStep)
	require.Equal(t, []int64{222}, clone.subsets[0].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{222}, clone.subsets[0].samplesReadIfFirstStep)
	require.Equal(t, []int64{222}, clone.subsets[0].samplesPerNode[1].samplesProcessedPerStep)
	require.Equal(t, []int64{222}, clone.subsets[0].samplesPerNode[1].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{222}, clone.subsets[0].samplesPerNode[1].samplesReadIfFirstStep)
	require.Nil(t, clone.subsets[0].samplesPerNode[2])

	//// Modifying the clone should not affect the original.
	require.NoError(t, clone.TrackSampleForInstantVectorSelector(start.Add(step).UnixMilli(), 666, []bool{true}, 1))
	require.Equal(t, int64(555), original.allSeries.samplesProcessedPerStep[1])
	require.Equal(t, int64(555), original.allSeries.samplesReadIfSubsequentStep[1])
	require.Equal(t, int64(555), original.allSeries.samplesReadIfFirstStep[1])
	require.Equal(t, int64(222), original.allSeries.samplesPerNode[1].samplesProcessedPerStep[1])
	require.Equal(t, int64(222), original.allSeries.samplesPerNode[1].samplesReadIfSubsequentStep[1])
	require.Equal(t, int64(222), original.allSeries.samplesPerNode[1].samplesReadIfFirstStep[1])
	require.Equal(t, int64(333), original.allSeries.samplesPerNode[2].samplesProcessedPerStep[1])
	require.Equal(t, int64(333), original.allSeries.samplesPerNode[2].samplesReadIfSubsequentStep[1])
	require.Equal(t, int64(333), original.allSeries.samplesPerNode[2].samplesReadIfFirstStep[1])

	original.Close()
	clone.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestOperatorEvaluationStats_ComputeForSubquery(t *testing.T) {
	// Inner time range: steps at 0, 2, 4, 6, 8, 10 minutes (6 steps with 2 minute interval).
	innerStep := 2 * time.Minute
	innerStart := timestamp.Time(0)
	innerEnd := innerStart.Add(5 * innerStep)
	innerTimeRange := NewRangeQueryTimeRange(innerStart, innerEnd, innerStep)

	ctx := context.Background()

	samplesProcessedAt := func(t int) int64 { return int64(10 + t*10) }
	samplesReadIfSubsequentStepAt := func(t int) int64 { return int64(5 + t*10) }
	samplesReadIfFirstStepAt := func(t int) int64 { return int64(7 + t*10) }

	createInnerStats := func(t *testing.T, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *OperatorEvaluationStats {
		inner, err := NewOperatorEvaluationStats(ctx, innerTimeRange, memoryConsumptionTracker, 0)
		require.NoError(t, err)

		for i := range innerTimeRange.StepCount {
			inner.allSeries.samplesProcessedPerStep[i] = samplesProcessedAt(i)
			inner.allSeries.samplesReadIfSubsequentStep[i] = samplesReadIfSubsequentStepAt(i)
			inner.allSeries.samplesReadIfFirstStep[i] = samplesReadIfFirstStepAt(i)
		}

		return inner
	}

	t.Run("range query, outer ranges overlap", func(t *testing.T) {
		memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
		parentStep := 4 * time.Minute
		parentStart := innerStart.Add(6 * time.Minute)
		parentEnd := parentStart.Add(parentStep)
		parentTimeRange := NewRangeQueryTimeRange(parentStart, parentEnd, parentStep)

		inner := createInnerStats(t, memoryConsumptionTracker)
		subqueryRange := 6 * time.Minute
		result, err := inner.ComputeForSubquery(parentTimeRange, subqueryRange.Milliseconds(), nil, 0)
		require.NoError(t, err)

		// At t=6min: inner steps in (0m, 6m] = {2m, 4m, 6m} (idx 1, 2, 3)
		// new samples start after 0m, inner steps in (0m, 6m] = {2m, 4m, 6m} (idx 1, 2, 3)
		//
		// At t=10min: inner steps in (4m, 10m] = {6m, 8m, 10m} (idx 3, 4, 5)
		// new samples start after 6m, inner steps in (6m, 10m] = {8m, 10m} (idx 4, 5)
		require.Equal(t, []int64{samplesProcessedAt(1) + samplesProcessedAt(2) + samplesProcessedAt(3), samplesProcessedAt(3) + samplesProcessedAt(4) + samplesProcessedAt(5)}, result.allSeries.samplesProcessedPerStep)
		require.Equal(t, []int64{samplesReadIfSubsequentStepAt(1) + samplesReadIfSubsequentStepAt(2) + samplesReadIfSubsequentStepAt(3), samplesReadIfSubsequentStepAt(4) + samplesReadIfSubsequentStepAt(5)}, result.allSeries.samplesReadIfSubsequentStep)
		require.Equal(t, []int64{samplesReadIfFirstStepAt(1) + samplesReadIfSubsequentStepAt(2) + samplesReadIfSubsequentStepAt(3), samplesReadIfFirstStepAt(3) + samplesReadIfSubsequentStepAt(4) + samplesReadIfSubsequentStepAt(5)}, result.allSeries.samplesReadIfFirstStep)

		inner.Close()
		result.Close()
		require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	})

	t.Run("range query, outer ranges correspond 1:1 with inner steps", func(t *testing.T) {
		memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
		parentStep := 2 * time.Minute
		parentStart := innerStart.Add(6 * time.Minute)
		parentEnd := parentStart.Add(parentStep)
		parentTimeRange := NewRangeQueryTimeRange(parentStart, parentEnd, parentStep)

		inner := createInnerStats(t, memoryConsumptionTracker)
		subqueryRange := parentStep
		result, err := inner.ComputeForSubquery(parentTimeRange, subqueryRange.Milliseconds(), nil, 0)
		require.NoError(t, err)

		// At t=6min: inner steps in (4m, 6m] = {6m} (idx 3)
		// new samples start after 4m, inner steps in (4m, 6m] = {6m} (same)
		//
		// At t=8min: inner steps in (6m, 8m] = {8m} (idx 4)
		// new samples start after 6m, inner steps in (6m, 8m] = {8m} (same)
		require.Equal(t, []int64{samplesProcessedAt(3), samplesProcessedAt(4)}, result.allSeries.samplesProcessedPerStep)
		require.Equal(t, []int64{samplesReadIfSubsequentStepAt(3), samplesReadIfSubsequentStepAt(4)}, result.allSeries.samplesReadIfSubsequentStep)
		require.Equal(t, []int64{samplesReadIfFirstStepAt(3), samplesReadIfFirstStepAt(4)}, result.allSeries.samplesReadIfFirstStep)

		inner.Close()
		result.Close()
		require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	})

	t.Run("range query, outer ranges don't use all inner steps", func(t *testing.T) {
		memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
		parentStep := 6 * time.Minute
		parentStart := innerStart.Add(4 * time.Minute)
		parentEnd := parentStart.Add(parentStep)
		parentTimeRange := NewRangeQueryTimeRange(parentStart, parentEnd, parentStep)

		inner := createInnerStats(t, memoryConsumptionTracker)
		subqueryRange := 3 * time.Minute
		result, err := inner.ComputeForSubquery(parentTimeRange, subqueryRange.Milliseconds(), nil, 0)
		require.NoError(t, err)

		// At t=4min: inner steps in (1m, 4m] = {2m, 4m} (idx 1, 2)
		// new samples start after 1m, inner steps in (1m, 4m] = {2m, 4m} (same)
		//
		// At t=10min: inner steps in (7m, 10m] = {8m, 10m} (idx 4, 5)
		// new samples start after 7m, inner steps in (7m, 10m] = {8m, 10m} (same)
		require.Equal(t, []int64{samplesProcessedAt(1) + samplesProcessedAt(2), samplesProcessedAt(4) + samplesProcessedAt(5)}, result.allSeries.samplesProcessedPerStep)
		require.Equal(t, []int64{samplesReadIfSubsequentStepAt(1) + samplesReadIfSubsequentStepAt(2), samplesReadIfSubsequentStepAt(4) + samplesReadIfSubsequentStepAt(5)}, result.allSeries.samplesReadIfSubsequentStep)
		require.Equal(t, []int64{samplesReadIfFirstStepAt(1) + samplesReadIfSubsequentStepAt(2), samplesReadIfFirstStepAt(4) + samplesReadIfSubsequentStepAt(5)}, result.allSeries.samplesReadIfFirstStep)

		inner.Close()
		result.Close()
		require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	})

	t.Run("range query with @", func(t *testing.T) {
		memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
		parentStep := 4 * time.Minute
		parentStart := innerStart.Add(6 * time.Minute)
		parentEnd := parentStart.Add(parentStep)
		parentTimeRange := NewRangeQueryTimeRange(parentStart, parentEnd, parentStep)

		inner := createInnerStats(t, memoryConsumptionTracker)
		subqueryRange := 6 * time.Minute
		fixedTimestampMs := (8 * time.Minute).Milliseconds()
		result, err := inner.ComputeForSubquery(parentTimeRange, subqueryRange.Milliseconds(), &fixedTimestampMs, 0)
		require.NoError(t, err)

		// For all steps, the inner steps are (2m, 8m] = {4m, 6m, 8m} (idx 2, 3, 4)
		samplesProcessed := samplesProcessedAt(2) + samplesProcessedAt(3) + samplesProcessedAt(4)
		require.Equal(t, []int64{samplesProcessed, samplesProcessed}, result.allSeries.samplesProcessedPerStep)
		require.Equal(t, []int64{0, 0}, result.allSeries.samplesReadIfSubsequentStep) // No new samples are read for subsequent steps.
		samplesReadIfFirstStep := samplesReadIfFirstStepAt(2) + samplesReadIfSubsequentStepAt(3) + samplesReadIfSubsequentStepAt(4)
		require.Equal(t, []int64{samplesReadIfFirstStep, samplesReadIfFirstStep}, result.allSeries.samplesReadIfFirstStep)

		inner.Close()
		result.Close()
		require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	})

	t.Run("range query with offset", func(t *testing.T) {
		memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
		parentStep := 4 * time.Minute
		parentStart := innerStart.Add(10 * time.Minute)
		parentEnd := parentStart.Add(parentStep)
		parentTimeRange := NewRangeQueryTimeRange(parentStart, parentEnd, parentStep)

		inner := createInnerStats(t, memoryConsumptionTracker)
		subqueryRange := 6 * time.Minute
		offset := 4 * time.Minute
		result, err := inner.ComputeForSubquery(parentTimeRange, subqueryRange.Milliseconds(), nil, offset.Milliseconds())
		require.NoError(t, err)

		// At t=10min: inner steps in (0m, 6m] = {2m, 4m, 6m} (idx 1, 2, 3)
		// At t=14min: inner steps in (4m, 10m] = {6m, 8m, 10m} (idx 3, 4, 5)
		require.Equal(t, []int64{samplesProcessedAt(1) + samplesProcessedAt(2) + samplesProcessedAt(3), samplesProcessedAt(3) + samplesProcessedAt(4) + samplesProcessedAt(5)}, result.allSeries.samplesProcessedPerStep)
		require.Equal(t, []int64{samplesReadIfSubsequentStepAt(1) + samplesReadIfSubsequentStepAt(2) + samplesReadIfSubsequentStepAt(3), samplesReadIfSubsequentStepAt(4) + samplesReadIfSubsequentStepAt(5)}, result.allSeries.samplesReadIfSubsequentStep)
		require.Equal(t, []int64{samplesReadIfFirstStepAt(1) + samplesReadIfSubsequentStepAt(2) + samplesReadIfSubsequentStepAt(3), samplesReadIfFirstStepAt(3) + samplesReadIfSubsequentStepAt(4) + samplesReadIfSubsequentStepAt(5)}, result.allSeries.samplesReadIfFirstStep)

		inner.Close()
		result.Close()
		require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	})

	t.Run("range query with @ and offset", func(t *testing.T) {
		memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
		parentStep := 4 * time.Minute
		parentStart := innerStart.Add(10 * time.Minute)
		parentEnd := parentStart.Add(parentStep)
		parentTimeRange := NewRangeQueryTimeRange(parentStart, parentEnd, parentStep)

		inner := createInnerStats(t, memoryConsumptionTracker)
		subqueryRange := 6 * time.Minute
		offset := 2 * time.Minute
		fixedTimestampMs := (8 * time.Minute).Milliseconds()
		result, err := inner.ComputeForSubquery(parentTimeRange, subqueryRange.Milliseconds(), &fixedTimestampMs, offset.Milliseconds())
		require.NoError(t, err)

		// For all steps, the inner steps are (0m, 6m] = {2m, 4m, 6m} (idx 1, 2, 3)
		samplesProcessed := samplesProcessedAt(1) + samplesProcessedAt(2) + samplesProcessedAt(3)
		require.Equal(t, []int64{samplesProcessed, samplesProcessed}, result.allSeries.samplesProcessedPerStep)
		require.Equal(t, []int64{0, 0}, result.allSeries.samplesReadIfSubsequentStep) // No new samples are read for subsequent steps.
		samplesReadIfFirstStep := samplesReadIfFirstStepAt(1) + samplesReadIfSubsequentStepAt(2) + samplesReadIfSubsequentStepAt(3)
		require.Equal(t, []int64{samplesReadIfFirstStep, samplesReadIfFirstStep}, result.allSeries.samplesReadIfFirstStep)

		inner.Close()
		result.Close()
		require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	})

	t.Run("no inner steps in range", func(t *testing.T) {
		memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
		parentStep := 4 * time.Minute
		parentStart := innerStart.Add(20 * time.Minute)
		parentEnd := parentStart.Add(parentStep)
		parentTimeRange := NewRangeQueryTimeRange(parentStart, parentEnd, parentStep)

		inner := createInnerStats(t, memoryConsumptionTracker)
		subqueryRange := 2 * time.Minute
		result, err := inner.ComputeForSubquery(parentTimeRange, subqueryRange.Milliseconds(), nil, 0)
		require.NoError(t, err)

		require.Equal(t, []int64{0, 0}, result.allSeries.samplesProcessedPerStep)
		require.Equal(t, []int64{0, 0}, result.allSeries.samplesReadIfSubsequentStep)
		require.Equal(t, []int64{0, 0}, result.allSeries.samplesReadIfFirstStep)

		inner.Close()
		result.Close()
		require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	})

	t.Run("instant query", func(t *testing.T) {
		memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
		parentTimeRange := NewInstantQueryTimeRange(innerStart.Add(10 * time.Minute))

		inner := createInnerStats(t, memoryConsumptionTracker)
		subqueryRange := 6 * time.Minute
		result, err := inner.ComputeForSubquery(parentTimeRange, subqueryRange.Milliseconds(), nil, 0)
		require.NoError(t, err)

		// At t=10m: inner steps in (4m, 10m] = {6m, 8m, 10m} (idx 3, 4, 5)
		require.Equal(t, []int64{samplesProcessedAt(3) + samplesProcessedAt(4) + samplesProcessedAt(5)}, result.allSeries.samplesProcessedPerStep)
		require.Equal(t, []int64{samplesReadIfSubsequentStepAt(3) + samplesReadIfSubsequentStepAt(4) + samplesReadIfSubsequentStepAt(5)}, result.allSeries.samplesReadIfSubsequentStep)
		require.Equal(t, []int64{samplesReadIfFirstStepAt(3) + samplesReadIfSubsequentStepAt(4) + samplesReadIfSubsequentStepAt(5)}, result.allSeries.samplesReadIfFirstStep)

		inner.Close()
		result.Close()
		require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	})

	t.Run("instant query with @", func(t *testing.T) {
		memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
		parentTimeRange := NewInstantQueryTimeRange(innerStart.Add(10 * time.Minute))

		inner := createInnerStats(t, memoryConsumptionTracker)
		subqueryRange := 6 * time.Minute
		fixedTimestampMs := (8 * time.Minute).Milliseconds()
		result, err := inner.ComputeForSubquery(parentTimeRange, subqueryRange.Milliseconds(), &fixedTimestampMs, 0)
		require.NoError(t, err)

		// At t=10m, subquery timestamp is 8m: inner steps in (2m, 8m] = {4m, 6m, 8m} (idx 2, 3, 4)
		require.Equal(t, []int64{samplesProcessedAt(2) + samplesProcessedAt(3) + samplesProcessedAt(4)}, result.allSeries.samplesProcessedPerStep)
		require.Equal(t, []int64{0}, result.allSeries.samplesReadIfSubsequentStep) // No new samples are read for subsequent steps.
		require.Equal(t, []int64{samplesReadIfFirstStepAt(2) + samplesReadIfSubsequentStepAt(3) + samplesReadIfSubsequentStepAt(4)}, result.allSeries.samplesReadIfFirstStep)

		inner.Close()
		result.Close()
		require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	})

	t.Run("instant query with offset", func(t *testing.T) {
		memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
		parentTimeRange := NewInstantQueryTimeRange(innerStart.Add(12 * time.Minute))

		inner := createInnerStats(t, memoryConsumptionTracker)
		subqueryRange := 6 * time.Minute
		offset := 2 * time.Minute
		result, err := inner.ComputeForSubquery(parentTimeRange, subqueryRange.Milliseconds(), nil, offset.Milliseconds())
		require.NoError(t, err)

		// At t=12m: inner steps in (4m, 10m] = {6m, 8m, 10m} (idx 3, 4, 5)
		require.Equal(t, []int64{samplesProcessedAt(3) + samplesProcessedAt(4) + samplesProcessedAt(5)}, result.allSeries.samplesProcessedPerStep)
		require.Equal(t, []int64{samplesReadIfSubsequentStepAt(3) + samplesReadIfSubsequentStepAt(4) + samplesReadIfSubsequentStepAt(5)}, result.allSeries.samplesReadIfSubsequentStep)
		require.Equal(t, []int64{samplesReadIfFirstStepAt(3) + samplesReadIfSubsequentStepAt(4) + samplesReadIfSubsequentStepAt(5)}, result.allSeries.samplesReadIfFirstStep)

		inner.Close()
		result.Close()
		require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	})

	t.Run("instant query with @ and offset", func(t *testing.T) {
		memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
		parentTimeRange := NewInstantQueryTimeRange(innerStart.Add(20 * time.Minute))

		inner := createInnerStats(t, memoryConsumptionTracker)
		subqueryRange := 6 * time.Minute
		fixedTimestampMs := (10 * time.Minute).Milliseconds()
		offset := 2 * time.Minute
		result, err := inner.ComputeForSubquery(parentTimeRange, subqueryRange.Milliseconds(), &fixedTimestampMs, offset.Milliseconds())
		require.NoError(t, err)

		// At t=12m, subquery timestamp is 10m-2m=8m: inner steps in (2m, 8m] = {4m, 6m, 8m} (idx 2, 3, 4)
		require.Equal(t, []int64{samplesProcessedAt(2) + samplesProcessedAt(3) + samplesProcessedAt(4)}, result.allSeries.samplesProcessedPerStep)
		require.Equal(t, []int64{0}, result.allSeries.samplesReadIfSubsequentStep) // No new samples are read for subsequent steps.
		require.Equal(t, []int64{samplesReadIfFirstStepAt(2) + samplesReadIfSubsequentStepAt(3) + samplesReadIfSubsequentStepAt(4)}, result.allSeries.samplesReadIfFirstStep)

		inner.Close()
		result.Close()
		require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	})
}

func TestOperatorEvaluationStats_ComputeForSubquery_WithSubsets(t *testing.T) {
	// Inner time range: steps at 0, 2, 4, 6, 8, 10 minutes (6 steps with 2 minute interval).
	innerStep := 2 * time.Minute
	innerStart := timestamp.Time(0)
	innerEnd := innerStart.Add(5 * innerStep)
	innerTimeRange := NewRangeQueryTimeRange(innerStart, innerEnd, innerStep)

	ctx := context.Background()

	samplesProcessedAt := func(t int) int64 { return int64(10 + t*10) }
	samplesReadIfSubsequentStepAt := func(t int) int64 { return int64(5 + t*10) }
	samplesReadIfFirstStepAt := func(t int) int64 { return int64(7 + t*10) }
	subsetSamplesProcessedAt := func(t int) int64 { return int64(2 + t*100) }
	subsetSamplesReadIfSubsequentStepAt := func(t int) int64 { return int64(1 + t*100) }
	subsetSamplesReadIfFirstStepAt := func(t int) int64 { return int64(3 + t*100) }

	createInnerStats := func(t *testing.T, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *OperatorEvaluationStats {
		inner, err := NewOperatorEvaluationStats(ctx, innerTimeRange, memoryConsumptionTracker, 1)
		require.NoError(t, err)

		for i := range innerTimeRange.StepCount {
			inner.allSeries.samplesProcessedPerStep[i] = samplesProcessedAt(i)
			inner.allSeries.samplesReadIfSubsequentStep[i] = samplesReadIfSubsequentStepAt(i)
			inner.allSeries.samplesReadIfFirstStep[i] = samplesReadIfFirstStepAt(i)
			inner.subsets[0].samplesProcessedPerStep[i] = subsetSamplesProcessedAt(i)
			inner.subsets[0].samplesReadIfSubsequentStep[i] = subsetSamplesReadIfSubsequentStepAt(i)
			inner.subsets[0].samplesReadIfFirstStep[i] = subsetSamplesReadIfFirstStepAt(i)
		}

		return inner
	}

	t.Run("range query, outer ranges overlap", func(t *testing.T) {
		memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
		parentStep := 4 * time.Minute
		parentStart := innerStart.Add(6 * time.Minute)
		parentEnd := parentStart.Add(parentStep)
		parentTimeRange := NewRangeQueryTimeRange(parentStart, parentEnd, parentStep)

		inner := createInnerStats(t, memoryConsumptionTracker)
		subqueryRange := 6 * time.Minute
		result, err := inner.ComputeForSubquery(parentTimeRange, subqueryRange.Milliseconds(), nil, 0)
		require.NoError(t, err)

		// At t=6min: inner steps in (0m, 6m] = {2m, 4m, 6m} (idx 1, 2, 3)
		// new samples start after 0m, inner steps in (0m, 6m] = {2m, 4m, 6m} (idx 1, 2, 3)
		//
		// At t=10min: inner steps in (4m, 10m] = {6m, 8m, 10m} (idx 3, 4, 5)
		// new samples start after 6m, inner steps in (6m, 10m] = {8m, 10m} (idx 4, 5)
		require.Equal(t, []int64{samplesProcessedAt(1) + samplesProcessedAt(2) + samplesProcessedAt(3), samplesProcessedAt(3) + samplesProcessedAt(4) + samplesProcessedAt(5)}, result.allSeries.samplesProcessedPerStep)
		require.Equal(t, []int64{samplesReadIfSubsequentStepAt(1) + samplesReadIfSubsequentStepAt(2) + samplesReadIfSubsequentStepAt(3), samplesReadIfSubsequentStepAt(4) + samplesReadIfSubsequentStepAt(5)}, result.allSeries.samplesReadIfSubsequentStep)
		require.Equal(t, []int64{samplesReadIfFirstStepAt(1) + samplesReadIfSubsequentStepAt(2) + samplesReadIfSubsequentStepAt(3), samplesReadIfFirstStepAt(3) + samplesReadIfSubsequentStepAt(4) + samplesReadIfSubsequentStepAt(5)}, result.allSeries.samplesReadIfFirstStep)

		// Subset should be computed using the same time-range logic as allSeries.
		require.Len(t, result.subsets, 1)
		require.Equal(t, []int64{subsetSamplesProcessedAt(1) + subsetSamplesProcessedAt(2) + subsetSamplesProcessedAt(3), subsetSamplesProcessedAt(3) + subsetSamplesProcessedAt(4) + subsetSamplesProcessedAt(5)}, result.subsets[0].samplesProcessedPerStep)
		require.Equal(t, []int64{subsetSamplesReadIfSubsequentStepAt(1) + subsetSamplesReadIfSubsequentStepAt(2) + subsetSamplesReadIfSubsequentStepAt(3), subsetSamplesReadIfSubsequentStepAt(4) + subsetSamplesReadIfSubsequentStepAt(5)}, result.subsets[0].samplesReadIfSubsequentStep)
		require.Equal(t, []int64{subsetSamplesReadIfFirstStepAt(1) + subsetSamplesReadIfSubsequentStepAt(2) + subsetSamplesReadIfSubsequentStepAt(3), subsetSamplesReadIfFirstStepAt(3) + subsetSamplesReadIfSubsequentStepAt(4) + subsetSamplesReadIfSubsequentStepAt(5)}, result.subsets[0].samplesReadIfFirstStep)

		inner.Close()
		result.Close()
		require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	})

	t.Run("instant query", func(t *testing.T) {
		memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
		parentTimeRange := NewInstantQueryTimeRange(innerStart.Add(10 * time.Minute))

		inner := createInnerStats(t, memoryConsumptionTracker)
		subqueryRange := 6 * time.Minute
		result, err := inner.ComputeForSubquery(parentTimeRange, subqueryRange.Milliseconds(), nil, 0)
		require.NoError(t, err)

		// At t=10m: inner steps in (4m, 10m] = {6m, 8m, 10m} (idx 3, 4, 5)
		require.Equal(t, []int64{samplesProcessedAt(3) + samplesProcessedAt(4) + samplesProcessedAt(5)}, result.allSeries.samplesProcessedPerStep)
		require.Equal(t, []int64{samplesReadIfSubsequentStepAt(3) + samplesReadIfSubsequentStepAt(4) + samplesReadIfSubsequentStepAt(5)}, result.allSeries.samplesReadIfSubsequentStep)
		require.Equal(t, []int64{samplesReadIfFirstStepAt(3) + samplesReadIfSubsequentStepAt(4) + samplesReadIfSubsequentStepAt(5)}, result.allSeries.samplesReadIfFirstStep)

		// Subset should be computed using the same time-range logic as allSeries.
		require.Len(t, result.subsets, 1)
		require.Equal(t, []int64{subsetSamplesProcessedAt(3) + subsetSamplesProcessedAt(4) + subsetSamplesProcessedAt(5)}, result.subsets[0].samplesProcessedPerStep)
		require.Equal(t, []int64{subsetSamplesReadIfSubsequentStepAt(3) + subsetSamplesReadIfSubsequentStepAt(4) + subsetSamplesReadIfSubsequentStepAt(5)}, result.subsets[0].samplesReadIfSubsequentStep)
		require.Equal(t, []int64{subsetSamplesReadIfFirstStepAt(3) + subsetSamplesReadIfSubsequentStepAt(4) + subsetSamplesReadIfSubsequentStepAt(5)}, result.subsets[0].samplesReadIfFirstStep)

		inner.Close()
		result.Close()
		require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	})
}

func TestOperatorEvaluationStats_ComputeForSubquery_MultiNode(t *testing.T) {
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(t.Context())

	// Inner time range: steps at 0, 2, 4, 6, 8, 10 minutes (6 steps with 2 minute interval).
	innerStep := 2 * time.Minute
	innerStart := timestamp.Time(0)
	innerEnd := innerStart.Add(5 * innerStep)
	innerTimeRange := NewRangeQueryTimeRange(innerStart, innerEnd, innerStep)

	inner, err := NewOperatorEvaluationStats(t.Context(), innerTimeRange, memoryConsumptionTracker, 0)
	require.NoError(t, err)

	for i := range innerTimeRange.StepCount {
		require.NoError(t, inner.TrackSampleForInstantVectorSelector(int64(i)*innerStep.Milliseconds(), int64(i)*11, nil, 5))
	}

	parentTimeRange := NewInstantQueryTimeRange(innerStart.Add(10 * time.Minute))
	subqueryRange := 6 * time.Minute

	subquery, err := inner.ComputeForSubquery(parentTimeRange, subqueryRange.Milliseconds(), nil, 0)
	require.NoError(t, err)

	// At t=10m: inner steps in (4m, 10m] = {6m, 8m, 10m} (idx 3, 4, 5)
	require.Equal(t, []int64{inner.allSeries.samplesProcessedPerStep[3] + inner.allSeries.samplesProcessedPerStep[4] + inner.allSeries.samplesProcessedPerStep[5]}, subquery.allSeries.samplesProcessedPerStep)
	require.Equal(t, []int64{inner.allSeries.samplesReadIfSubsequentStep[3] + inner.allSeries.samplesReadIfSubsequentStep[4] + inner.allSeries.samplesReadIfSubsequentStep[5]}, subquery.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, []int64{inner.allSeries.samplesReadIfFirstStep[3] + inner.allSeries.samplesReadIfFirstStep[4] + inner.allSeries.samplesReadIfFirstStep[5]}, subquery.allSeries.samplesReadIfFirstStep)

	// The multi-node counts should be computed using the same time-range logic as the overall count.
	require.Len(t, subquery.allSeries.samplesPerNode, 1)
	require.Equal(t, []int64{inner.allSeries.samplesPerNode[5].samplesProcessedPerStep[3] + inner.allSeries.samplesPerNode[5].samplesProcessedPerStep[4] + inner.allSeries.samplesPerNode[5].samplesProcessedPerStep[5]}, subquery.allSeries.samplesPerNode[5].samplesProcessedPerStep)
	require.Equal(t, []int64{inner.allSeries.samplesPerNode[5].samplesReadIfSubsequentStep[3] + inner.allSeries.samplesPerNode[5].samplesReadIfSubsequentStep[4] + inner.allSeries.samplesPerNode[5].samplesReadIfSubsequentStep[5]}, subquery.allSeries.samplesPerNode[5].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{inner.allSeries.samplesPerNode[5].samplesReadIfFirstStep[3] + inner.allSeries.samplesPerNode[5].samplesReadIfFirstStep[4] + inner.allSeries.samplesPerNode[5].samplesReadIfFirstStep[5]}, subquery.allSeries.samplesPerNode[5].samplesReadIfFirstStep)

	inner.Close()
	subquery.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())

}

func TestOperatorEvaluationStats_ExtendStepInvariant(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	// Create a set of stats corresponding to the single evaluated step.
	stepInvariant, err := NewOperatorEvaluationStats(ctx, NewInstantQueryTimeRange(timestamp.Time(10000)), memoryConsumptionTracker, 0)
	require.NoError(t, err)

	stepInvariant.allSeries.samplesProcessedPerStep[0] = 100
	stepInvariant.allSeries.samplesReadIfSubsequentStep[0] = 40
	stepInvariant.allSeries.samplesReadIfFirstStep[0] = 90

	// Extend it to the full time range.
	start := timestamp.Time(20000)
	step := time.Minute
	end := start.Add(2 * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)
	extended, err := stepInvariant.ExtendStepInvariantToFullRange(timeRange)
	require.NoError(t, err)

	require.Equal(t, []int64{100, 100, 100}, extended.allSeries.samplesProcessedPerStep)
	require.Equal(t, []int64{40, 40, 40}, extended.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, []int64{90, 90, 90}, extended.allSeries.samplesReadIfFirstStep)

	// Make sure everything was returned to the pool.
	extended.Close()
	stepInvariant.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestOperatorEvaluationStats_ExtendStepInvariant_WithSubsets(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stepInvariant, err := NewOperatorEvaluationStats(ctx, NewInstantQueryTimeRange(timestamp.Time(10000)), memoryConsumptionTracker, 1)
	require.NoError(t, err)

	stepInvariant.allSeries.samplesProcessedPerStep[0] = 100
	stepInvariant.allSeries.samplesReadIfSubsequentStep[0] = 40
	stepInvariant.allSeries.samplesReadIfFirstStep[0] = 90
	stepInvariant.subsets[0].samplesProcessedPerStep[0] = 60
	stepInvariant.subsets[0].samplesReadIfSubsequentStep[0] = 25
	stepInvariant.subsets[0].samplesReadIfFirstStep[0] = 50

	start := timestamp.Time(20000)
	step := time.Minute
	end := start.Add(2 * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)
	extended, err := stepInvariant.ExtendStepInvariantToFullRange(timeRange)
	require.NoError(t, err)

	// Overall stats should be expanded.
	require.Equal(t, []int64{100, 100, 100}, extended.allSeries.samplesProcessedPerStep)
	require.Equal(t, []int64{40, 40, 40}, extended.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, []int64{90, 90, 90}, extended.allSeries.samplesReadIfFirstStep)

	// Subset stats should be expanded the same way.
	require.Len(t, extended.subsets, 1)
	require.Equal(t, []int64{60, 60, 60}, extended.subsets[0].samplesProcessedPerStep)
	require.Equal(t, []int64{25, 25, 25}, extended.subsets[0].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{50, 50, 50}, extended.subsets[0].samplesReadIfFirstStep)

	extended.Close()
	stepInvariant.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestOperatorEvaluationStats_ExtendStepInvariant_MultiNode(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stepInvariant, err := NewOperatorEvaluationStats(ctx, NewInstantQueryTimeRange(timestamp.Time(10000)), memoryConsumptionTracker, 0)
	require.NoError(t, err)

	require.NoError(t, stepInvariant.TrackSampleForInstantVectorSelector(timestamp.Time(10000).UnixMilli(), 123, nil, 1))
	require.NoError(t, stepInvariant.TrackSampleForInstantVectorSelector(timestamp.Time(10000).UnixMilli(), 456, nil, 2))

	start := timestamp.Time(20000)
	step := time.Minute
	end := start.Add(2 * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)
	extended, err := stepInvariant.ExtendStepInvariantToFullRange(timeRange)
	require.NoError(t, err)

	// Overall stats should be expanded.
	require.Equal(t, []int64{123 + 456, 123 + 456, 123 + 456}, extended.allSeries.samplesProcessedPerStep)
	require.Equal(t, []int64{123 + 456, 123 + 456, 123 + 456}, extended.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, []int64{123 + 456, 123 + 456, 123 + 456}, extended.allSeries.samplesReadIfFirstStep)

	require.Equal(t, []int64{123, 123, 123}, extended.allSeries.samplesPerNode[1].samplesProcessedPerStep)
	require.Equal(t, []int64{123, 123, 123}, extended.allSeries.samplesPerNode[1].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{123, 123, 123}, extended.allSeries.samplesPerNode[1].samplesReadIfFirstStep)
	require.Equal(t, []int64{456, 456, 456}, extended.allSeries.samplesPerNode[2].samplesProcessedPerStep)
	require.Equal(t, []int64{456, 456, 456}, extended.allSeries.samplesPerNode[2].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{456, 456, 456}, extended.allSeries.samplesPerNode[2].samplesReadIfFirstStep)

	extended.Close()
	stepInvariant.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestOperatorEvaluationStats_EncodingAndDecoding(t *testing.T) {
	testCases := map[string]func(t *testing.T, ctx context.Context, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *OperatorEvaluationStats{
		"instant query, no subsets": func(t *testing.T, ctx context.Context, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *OperatorEvaluationStats {
			timeRange := NewInstantQueryTimeRange(timestamp.Time(1000))
			stats, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
			require.NoError(t, err)

			stats.allSeries.samplesProcessedPerStep[0] = 100
			stats.allSeries.samplesReadIfSubsequentStep[0] = 200
			stats.allSeries.samplesReadIfFirstStep[0] = 300
			require.Empty(t, stats.subsets)

			return stats
		},
		"instant query, with subsets": func(t *testing.T, ctx context.Context, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *OperatorEvaluationStats {
			timeRange := NewInstantQueryTimeRange(timestamp.Time(1000))
			stats, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 2)
			require.NoError(t, err)

			stats.allSeries.samplesProcessedPerStep[0] = 100
			stats.allSeries.samplesReadIfSubsequentStep[0] = 200
			stats.allSeries.samplesReadIfFirstStep[0] = 300

			stats.subsets[0].samplesProcessedPerStep[0] = 400
			stats.subsets[0].samplesReadIfSubsequentStep[0] = 500
			stats.subsets[0].samplesReadIfFirstStep[0] = 600
			stats.subsets[1].samplesProcessedPerStep[0] = 700
			stats.subsets[1].samplesReadIfSubsequentStep[0] = 800
			stats.subsets[1].samplesReadIfFirstStep[0] = 900

			return stats
		},
		"range query, no subsets": func(t *testing.T, ctx context.Context, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *OperatorEvaluationStats {
			startT := timestamp.Time(1000)
			timeRange := NewRangeQueryTimeRange(startT, startT.Add(2*time.Second), time.Second)
			stats, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
			require.NoError(t, err)

			stats.allSeries.samplesProcessedPerStep[0] = 100
			stats.allSeries.samplesProcessedPerStep[1] = 101
			stats.allSeries.samplesProcessedPerStep[2] = 102
			stats.allSeries.samplesReadIfSubsequentStep[0] = 200
			stats.allSeries.samplesReadIfSubsequentStep[1] = 201
			stats.allSeries.samplesReadIfSubsequentStep[2] = 202
			stats.allSeries.samplesReadIfFirstStep[0] = 300
			stats.allSeries.samplesReadIfFirstStep[1] = 301
			stats.allSeries.samplesReadIfFirstStep[2] = 302
			require.Empty(t, stats.subsets)

			return stats
		},
		"range query, with subsets": func(t *testing.T, ctx context.Context, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *OperatorEvaluationStats {
			startT := timestamp.Time(1000)
			timeRange := NewRangeQueryTimeRange(startT, startT.Add(2*time.Second), time.Second)
			stats, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 2)
			require.NoError(t, err)

			stats.allSeries.samplesProcessedPerStep[0] = 100
			stats.allSeries.samplesProcessedPerStep[1] = 101
			stats.allSeries.samplesProcessedPerStep[2] = 102
			stats.allSeries.samplesReadIfSubsequentStep[0] = 200
			stats.allSeries.samplesReadIfSubsequentStep[1] = 201
			stats.allSeries.samplesReadIfSubsequentStep[2] = 202
			stats.allSeries.samplesReadIfFirstStep[0] = 300
			stats.allSeries.samplesReadIfFirstStep[1] = 301
			stats.allSeries.samplesReadIfFirstStep[2] = 302

			stats.subsets[0].samplesProcessedPerStep[0] = 400
			stats.subsets[0].samplesProcessedPerStep[1] = 401
			stats.subsets[0].samplesProcessedPerStep[2] = 402
			stats.subsets[0].samplesReadIfSubsequentStep[0] = 500
			stats.subsets[0].samplesReadIfSubsequentStep[1] = 501
			stats.subsets[0].samplesReadIfSubsequentStep[2] = 502
			stats.subsets[0].samplesReadIfFirstStep[0] = 600
			stats.subsets[0].samplesReadIfFirstStep[1] = 601
			stats.subsets[0].samplesReadIfFirstStep[2] = 602

			stats.subsets[1].samplesProcessedPerStep[0] = 700
			stats.subsets[1].samplesProcessedPerStep[1] = 701
			stats.subsets[1].samplesProcessedPerStep[2] = 702
			stats.subsets[1].samplesReadIfSubsequentStep[0] = 800
			stats.subsets[1].samplesReadIfSubsequentStep[1] = 801
			stats.subsets[1].samplesReadIfSubsequentStep[2] = 802
			stats.subsets[1].samplesReadIfFirstStep[0] = 900
			stats.subsets[1].samplesReadIfFirstStep[1] = 901
			stats.subsets[1].samplesReadIfFirstStep[2] = 902

			return stats
		},
		"instant query with per-node stats": func(t *testing.T, ctx context.Context, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *OperatorEvaluationStats {
			timeRange := NewInstantQueryTimeRange(timestamp.Time(1000))
			stats, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
			require.NoError(t, err)

			require.NoError(t, stats.TrackSampleForInstantVectorSelector(timestamp.Time(1000).UnixMilli(), 111, nil, 1))
			require.NoError(t, stats.TrackSampleForInstantVectorSelector(timestamp.Time(1000).UnixMilli(), 222, nil, 2))
			require.Len(t, stats.allSeries.samplesPerNode, 2)

			return stats
		},
	}

	for name, factory := range testCases {
		t.Run(name, func(t *testing.T) {
			stats, ctx := stats.ContextWithEmptyStats(context.Background())
			memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
			original := factory(t, ctx, memoryConsumptionTracker)

			encodedOriginal := original.Encode()
			encodedBytes, err := encodedOriginal.Marshal()
			require.NoError(t, err)
			encoded := &EncodedOperatorEvaluationStats{}
			require.NoError(t, encoded.Unmarshal(encodedBytes))

			memoryConsumptionBeforeDecoding := memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes()
			decoded, err := encoded.Decode(ctx, memoryConsumptionTracker)
			require.NoError(t, err)
			require.Equal(t, original, decoded)
			require.Equal(t, stats, decoded.queryStats)

			require.Greater(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes(), memoryConsumptionBeforeDecoding, "decoding a stats instance should increase the memory consumption estimate")

			decoded.Close()
			original.Close()
			require.Zerof(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes(), "expected all instances to be returned to pool, current memory consumption is:\n%v", memoryConsumptionTracker.DescribeCurrentMemoryConsumption())
		})
	}
}

func TestOperatorEvaluationStats_DecodingInvalidValues(t *testing.T) {
	startT := timestamp.Time(1000)
	timeRange := NewRangeQueryTimeRange(startT, startT.Add(2*time.Second), time.Second) // 3 steps

	testCases := map[string]struct {
		encoded       *EncodedOperatorEvaluationStats
		expectedError string
	}{
		"unfiltered set has different number of samples processed steps": {
			encoded: &EncodedOperatorEvaluationStats{
				TimeRange: timeRange.Encode(),
				AllSeries: EncodedSubsetStats{
					SamplesProcessedPerStep:     PackInt64s(1, 2),
					SamplesReadIfSubsequentStep: PackInt64s(4, 5, 6),
					SamplesReadIfFirstStep:      PackInt64s(7, 8, 9),
				},
			},
			expectedError: "number of 'samples processed' steps in encoded form (2) does not match expected (3)",
		},
		"unfiltered set has different number of new samples read steps": {
			encoded: &EncodedOperatorEvaluationStats{
				TimeRange: timeRange.Encode(),
				AllSeries: EncodedSubsetStats{
					SamplesProcessedPerStep:     PackInt64s(1, 2, 3),
					SamplesReadIfSubsequentStep: PackInt64s(4, 5),
					SamplesReadIfFirstStep:      PackInt64s(7, 8, 9),
				},
			},
			expectedError: "number of 'samples read if subsequent step' steps in encoded form (2) does not match expected (3)",
		},
		"unfiltered set has different number of samples read if first step steps": {
			encoded: &EncodedOperatorEvaluationStats{
				TimeRange: timeRange.Encode(),
				AllSeries: EncodedSubsetStats{
					SamplesProcessedPerStep:     PackInt64s(1, 2, 3),
					SamplesReadIfSubsequentStep: PackInt64s(4, 5, 6),
					SamplesReadIfFirstStep:      PackInt64s(7, 8),
				},
			},
			expectedError: "number of 'samples read if first step' steps in encoded form (2) does not match expected (3)",
		},
		"subset has different number of samples processed steps": {
			encoded: &EncodedOperatorEvaluationStats{
				TimeRange: timeRange.Encode(),
				AllSeries: EncodedSubsetStats{
					SamplesProcessedPerStep:     PackInt64s(1, 2, 3),
					SamplesReadIfSubsequentStep: PackInt64s(4, 5, 6),
					SamplesReadIfFirstStep:      PackInt64s(7, 8, 9),
				},
				Subsets: []EncodedSubsetStats{
					{
						SamplesProcessedPerStep:     PackInt64s(7, 8),
						SamplesReadIfSubsequentStep: PackInt64s(10, 11, 12),
						SamplesReadIfFirstStep:      PackInt64s(13, 14, 15),
					},
				},
			},
			expectedError: "number of 'samples processed' steps in encoded form (2) does not match expected (3)",
		},
		"subset has different number of new samples read steps": {
			encoded: &EncodedOperatorEvaluationStats{
				TimeRange: timeRange.Encode(),
				AllSeries: EncodedSubsetStats{
					SamplesProcessedPerStep:     PackInt64s(1, 2, 3),
					SamplesReadIfSubsequentStep: PackInt64s(4, 5, 6),
					SamplesReadIfFirstStep:      PackInt64s(7, 8, 9),
				},
				Subsets: []EncodedSubsetStats{
					{
						SamplesProcessedPerStep:     PackInt64s(7, 8, 9),
						SamplesReadIfSubsequentStep: PackInt64s(10, 11),
						SamplesReadIfFirstStep:      PackInt64s(13, 14, 15),
					},
				},
			},
			expectedError: "number of 'samples read if subsequent step' steps in encoded form (2) does not match expected (3)",
		},
		"subset has different number of samples read if first step steps": {
			encoded: &EncodedOperatorEvaluationStats{
				TimeRange: timeRange.Encode(),
				AllSeries: EncodedSubsetStats{
					SamplesProcessedPerStep:     PackInt64s(1, 2, 3),
					SamplesReadIfSubsequentStep: PackInt64s(4, 5, 6),
					SamplesReadIfFirstStep:      PackInt64s(7, 8, 9),
				},
				Subsets: []EncodedSubsetStats{
					{
						SamplesProcessedPerStep:     PackInt64s(7, 8, 9),
						SamplesReadIfSubsequentStep: PackInt64s(10, 11, 12),
						SamplesReadIfFirstStep:      PackInt64s(13, 14),
					},
				},
			},
			expectedError: "number of 'samples read if first step' steps in encoded form (2) does not match expected (3)",
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

			_, err := testCase.encoded.Decode(ctx, memoryConsumptionTracker)
			require.EqualError(t, err, testCase.expectedError)
			require.Zerof(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes(), "expected all instances to be returned to pool, current memory consumption is:\n%v", memoryConsumptionTracker.DescribeCurrentMemoryConsumption())
		})
	}
}

func TestOperatorEvaluationStats_FinalizeAndComputePrometheusStats(t *testing.T) {
	startT := timestamp.Time(1000)
	timeRange := NewRangeQueryTimeRange(startT, startT.Add(2*time.Second), time.Second)
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
	stats, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 2)
	require.NoError(t, err)

	stats.allSeries.samplesProcessedPerStep[0] = 100
	stats.allSeries.samplesProcessedPerStep[1] = 101
	stats.allSeries.samplesProcessedPerStep[2] = 102
	stats.allSeries.samplesReadIfSubsequentStep[0] = 200
	stats.allSeries.samplesReadIfSubsequentStep[1] = 201
	stats.allSeries.samplesReadIfSubsequentStep[2] = 202
	stats.allSeries.samplesReadIfFirstStep[0] = 300
	stats.allSeries.samplesReadIfFirstStep[1] = 301
	stats.allSeries.samplesReadIfFirstStep[2] = 302

	actual, perNode, err := stats.FinalizeAndComputePrometheusStats()
	require.NoError(t, err)

	expected := &promstats.QuerySamples{
		TotalSamples:        100 + 101 + 102,
		TotalSamplesPerStep: []int64{100, 101, 102},
		SamplesRead:         300 + 201 + 202,
		SamplesReadPerStep:  []int64{300, 201, 202},
		EnablePerStepStats:  true,
		Interval:            time.Second.Milliseconds(),
		StartTimestamp:      timestamp.FromTime(startT),
	}
	require.Equal(t, expected, actual)

	// We didn't record any per-node stats, this should be nil.
	require.Nil(t, perNode)

	stats.Close()
	require.Zerof(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes(), "expected all instances to be returned to pool, current memory consumption is:\n%v", memoryConsumptionTracker.DescribeCurrentMemoryConsumption())
}

func TestOperatorEvaluationStats_FinalizeAndComputePrometheusStats_MultiNode(t *testing.T) {
	startT := timestamp.Time(1000)
	timeRange := NewRangeQueryTimeRange(startT, startT.Add(2*time.Second), time.Second)
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
	stats, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
	require.NoError(t, err)

	floats := NewFPointRingBuffer(memoryConsumptionTracker)
	histograms := NewHPointRingBuffer(memoryConsumptionTracker)
	require.NoError(t, floats.Append(promql.FPoint{T: timestamp.FromTime(startT.Add(-3 * time.Second))}))
	require.NoError(t, floats.Append(promql.FPoint{T: timestamp.FromTime(startT.Add(-2 * time.Second))}))
	require.NoError(t, floats.Append(promql.FPoint{T: timestamp.FromTime(startT.Add(-time.Second))}))
	require.NoError(t, floats.Append(promql.FPoint{T: timestamp.FromTime(startT)}))

	require.NoError(t, stats.TrackSamplesForRangeVectorSelector(startT.UnixMilli(), floats, histograms, timestamp.FromTime(startT.Add(-4*time.Second)), timestamp.FromTime(startT), false, nil, 5))
	require.NoError(t, stats.TrackSamplesForRangeVectorSelector(startT.UnixMilli(), floats, histograms, timestamp.FromTime(startT.Add(-4*time.Second)), timestamp.FromTime(startT), false, nil, 6))
	require.NoError(t, stats.TrackSamplesForRangeVectorSelector(startT.Add(time.Second).UnixMilli(), floats, histograms, timestamp.FromTime(startT.Add(-2*time.Second)), timestamp.FromTime(startT.Add(-time.Second)), false, nil, 5))
	require.NoError(t, stats.TrackSamplesForRangeVectorSelector(startT.Add(2*time.Second).UnixMilli(), floats, histograms, timestamp.FromTime(startT.Add(-1*time.Second)), timestamp.FromTime(startT), false, nil, 6))

	actualProm, actualPerNode, err := stats.FinalizeAndComputePrometheusStats()
	require.NoError(t, err)

	expectedProm := &promstats.QuerySamples{
		TotalSamples:        8 + 3 + 4,
		TotalSamplesPerStep: []int64{8, 3, 4},
		SamplesRead:         8 + 1 + 1,
		SamplesReadPerStep:  []int64{8, 1, 1},
		EnablePerStepStats:  true,
		Interval:            time.Second.Milliseconds(),
		StartTimestamp:      timestamp.FromTime(startT),
	}
	require.Equal(t, expectedProm, actualProm)

	expectedPerNode := []NodeQueryCost{
		{
			NodeId:      5,
			SamplesRead: 4 + 1 + 0,
		},
		{
			NodeId:      6,
			SamplesRead: 4 + 0 + 1,
		},
	}
	require.Equal(t, expectedPerNode, actualPerNode)

	floats.Close()
	histograms.Close()
	stats.Close()
	require.Zerof(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes(), "expected all instances to be returned to pool, current memory consumption is:\n%v", memoryConsumptionTracker.DescribeCurrentMemoryConsumption())
}

func TestOperatorEvaluationStats_GetTotalSamplesProcessed(t *testing.T) {
	startT := timestamp.Time(1000)
	timeRange := NewRangeQueryTimeRange(startT, startT.Add(2*time.Second), time.Second)
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
	stats, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 2)
	require.NoError(t, err)

	stats.allSeries.samplesProcessedPerStep[0] = 100
	stats.allSeries.samplesProcessedPerStep[1] = 101
	stats.allSeries.samplesProcessedPerStep[2] = 102
	stats.allSeries.samplesReadIfSubsequentStep[0] = 200
	stats.allSeries.samplesReadIfSubsequentStep[1] = 201
	stats.allSeries.samplesReadIfSubsequentStep[2] = 202
	stats.allSeries.samplesReadIfFirstStep[0] = 300
	stats.allSeries.samplesReadIfFirstStep[1] = 301
	stats.allSeries.samplesReadIfFirstStep[2] = 302

	require.Equal(t, int64(100+101+102), stats.GetTotalSamplesProcessed())

	stats.Close()
	require.Zerof(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes(), "expected all instances to be returned to pool, current memory consumption is:\n%v", memoryConsumptionTracker.DescribeCurrentMemoryConsumption())
}

// statsAndAnnotationsProvider is a minimal Finalizer used by FinalizeAndCombine tests.
type statsAndAnnotationsProvider struct {
	stats *OperatorEvaluationStats
	annos annotations.Annotations
	err   error
}

func (p *statsAndAnnotationsProvider) Finalize(_ context.Context) (*OperatorEvaluationStats, annotations.Annotations, error) {
	return p.stats, p.annos, p.err
}

func makeAnnotations(errs ...error) annotations.Annotations {
	var a annotations.Annotations

	for _, err := range errs {
		a.Add(err)
	}

	return a
}

func TestFinalizeAndCombine_AnnotationHandling(t *testing.T) {
	ctx := context.Background()
	tracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
	timeRange := NewInstantQueryTimeRange(timestamp.Time(0))

	warning1 := annotations.NewBadBucketLabelWarning("a", "1", posrange.PositionRange{Start: 1, End: 2})
	warning2 := annotations.NewBadBucketLabelWarning("b", "2", posrange.PositionRange{Start: 3, End: 4})
	info1 := annotations.NewMixedFloatsHistogramsAggWarning(posrange.PositionRange{Start: 5, End: 6})

	newStats := func(t *testing.T) *OperatorEvaluationStats {
		stats, err := NewOperatorEvaluationStats(ctx, timeRange, tracker, 0)
		require.NoError(t, err)
		return stats
	}

	t.Run("single operator with no annotations", func(t *testing.T) {
		_, combinedAnnos, err := FinalizeAndCombine(ctx, &statsAndAnnotationsProvider{stats: newStats(t)})
		require.NoError(t, err)
		require.Nil(t, combinedAnnos)
	})

	t.Run("single operator with annotations", func(t *testing.T) {
		_, combinedAnnos, err := FinalizeAndCombine(ctx, &statsAndAnnotationsProvider{
			stats: newStats(t),
			annos: makeAnnotations(warning1),
		})
		require.NoError(t, err)
		require.ElementsMatch(t, []error{warning1}, combinedAnnos.AsErrors())
	})

	t.Run("multiple operators with mixed annotations", func(t *testing.T) {
		_, combinedAnnos, err := FinalizeAndCombine(ctx,
			&statsAndAnnotationsProvider{stats: newStats(t), annos: makeAnnotations(warning1)},
			&statsAndAnnotationsProvider{stats: newStats(t)},
			&statsAndAnnotationsProvider{stats: newStats(t), annos: makeAnnotations(warning2, info1)},
		)
		require.NoError(t, err)
		require.ElementsMatch(t, []error{warning1, warning2, info1}, combinedAnnos.AsErrors())
	})
}

func TestOperatorEvaluationStats_HalveCounts(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	start := timestamp.Time(0)
	step := time.Minute
	end := start.Add(step)
	timeRange := NewRangeQueryTimeRange(start, end, step)

	s, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 2)
	require.NoError(t, err)

	s.allSeries.samplesProcessedPerStep[0] = 100
	s.allSeries.samplesProcessedPerStep[1] = 200
	s.allSeries.samplesReadIfSubsequentStep[0] = 10
	s.allSeries.samplesReadIfSubsequentStep[1] = 20
	s.allSeries.samplesReadIfFirstStep[0] = 12
	s.allSeries.samplesReadIfFirstStep[1] = 22

	s.subsets[0].samplesProcessedPerStep[0] = 60
	s.subsets[0].samplesProcessedPerStep[1] = 80
	s.subsets[0].samplesReadIfSubsequentStep[0] = 6
	s.subsets[0].samplesReadIfSubsequentStep[1] = 8
	s.subsets[0].samplesReadIfFirstStep[0] = 4
	s.subsets[0].samplesReadIfFirstStep[1] = 18

	s.subsets[1].samplesProcessedPerStep[0] = 40
	s.subsets[1].samplesProcessedPerStep[1] = 120
	s.subsets[1].samplesReadIfSubsequentStep[0] = 4
	s.subsets[1].samplesReadIfSubsequentStep[1] = 12
	s.subsets[1].samplesReadIfFirstStep[0] = 2
	s.subsets[1].samplesReadIfFirstStep[1] = 28

	s.HalveCounts()

	require.Equal(t, []int64{50, 100}, s.allSeries.samplesProcessedPerStep)
	require.Equal(t, []int64{5, 10}, s.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, []int64{6, 11}, s.allSeries.samplesReadIfFirstStep)

	require.Equal(t, []int64{30, 40}, s.subsets[0].samplesProcessedPerStep)
	require.Equal(t, []int64{3, 4}, s.subsets[0].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{2, 9}, s.subsets[0].samplesReadIfFirstStep)

	require.Equal(t, []int64{20, 60}, s.subsets[1].samplesProcessedPerStep)
	require.Equal(t, []int64{2, 6}, s.subsets[1].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{1, 14}, s.subsets[1].samplesReadIfFirstStep)

	s.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestOperatorEvaluationStats_HalveCounts_MultiNode(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	start := timestamp.Time(0)
	step := time.Minute
	end := start.Add(step)
	timeRange := NewRangeQueryTimeRange(start, end, step)

	s, err := NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 2)
	require.NoError(t, err)

	require.NoError(t, s.TrackSampleForInstantVectorSelector(start.UnixMilli(), 100, []bool{true, false}, 1))
	require.NoError(t, s.TrackSampleForInstantVectorSelector(start.Add(step).UnixMilli(), 200, []bool{false, true}, 1))
	require.NoError(t, s.TrackSampleForInstantVectorSelector(start.Add(step).UnixMilli(), 300, []bool{true, true}, 2))

	s.HalveCounts()

	require.Equal(t, []int64{50, 250}, s.allSeries.samplesProcessedPerStep)
	require.Equal(t, []int64{50, 250}, s.allSeries.samplesReadIfSubsequentStep)
	require.Equal(t, []int64{50, 250}, s.allSeries.samplesReadIfFirstStep)
	require.Equal(t, []int64{50, 100}, s.allSeries.samplesPerNode[1].samplesProcessedPerStep)
	require.Equal(t, []int64{50, 100}, s.allSeries.samplesPerNode[1].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{50, 100}, s.allSeries.samplesPerNode[1].samplesReadIfFirstStep)
	require.Equal(t, []int64{0, 150}, s.allSeries.samplesPerNode[2].samplesProcessedPerStep)
	require.Equal(t, []int64{0, 150}, s.allSeries.samplesPerNode[2].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{0, 150}, s.allSeries.samplesPerNode[2].samplesReadIfFirstStep)

	require.Equal(t, []int64{50, 150}, s.subsets[0].samplesProcessedPerStep)
	require.Equal(t, []int64{50, 150}, s.subsets[0].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{50, 150}, s.subsets[0].samplesReadIfFirstStep)
	require.Equal(t, []int64{50, 0}, s.subsets[0].samplesPerNode[1].samplesProcessedPerStep)
	require.Equal(t, []int64{50, 0}, s.subsets[0].samplesPerNode[1].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{50, 0}, s.subsets[0].samplesPerNode[1].samplesReadIfFirstStep)
	require.Equal(t, []int64{0, 150}, s.subsets[0].samplesPerNode[2].samplesProcessedPerStep)
	require.Equal(t, []int64{0, 150}, s.subsets[0].samplesPerNode[2].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{0, 150}, s.subsets[0].samplesPerNode[2].samplesReadIfFirstStep)

	require.Equal(t, []int64{0, 250}, s.subsets[1].samplesProcessedPerStep)
	require.Equal(t, []int64{0, 250}, s.subsets[1].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{0, 250}, s.subsets[1].samplesReadIfFirstStep)
	require.Equal(t, []int64{0, 100}, s.subsets[1].samplesPerNode[1].samplesProcessedPerStep)
	require.Equal(t, []int64{0, 100}, s.subsets[1].samplesPerNode[1].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{0, 100}, s.subsets[1].samplesPerNode[1].samplesReadIfFirstStep)
	require.Equal(t, []int64{0, 150}, s.subsets[1].samplesPerNode[2].samplesProcessedPerStep)
	require.Equal(t, []int64{0, 150}, s.subsets[1].samplesPerNode[2].samplesReadIfSubsequentStep)
	require.Equal(t, []int64{0, 150}, s.subsets[1].samplesPerNode[2].samplesReadIfFirstStep)

	s.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())

}

func BenchmarkOperatorEvaluationStats_TrackSampleForInstantVectorSelector(b *testing.B) {
	const numSteps = 360
	start := timestamp.Time(0)
	step := time.Minute
	end := start.Add(numSteps * step)
	timeRange := NewRangeQueryTimeRange(start, end, step)

	runBenchmark := func(b *testing.B, nodeIdGenFn func(i int) int64) {
		memory := limiter.NewUnlimitedMemoryConsumptionTracker(b.Context())
		s, err := NewOperatorEvaluationStats(context.Background(), timeRange, memory, 0)
		require.NoError(b, err)

		for b.Loop() {
			for i := range numSteps {
				nodeId := nodeIdGenFn(i)
				_ = s.TrackSampleForInstantVectorSelector(timestamp.FromTime(start.Add(time.Duration(i)*step)), 1, []bool{}, nodeId)
				_ = s.TrackSampleForInstantVectorSelector(timestamp.FromTime(start.Add(time.Duration(i)*step)), 2, []bool{}, nodeId)
				_ = s.TrackSampleForInstantVectorSelector(timestamp.FromTime(start.Add(time.Duration(i)*step)), 3, []bool{}, nodeId)
				_ = s.TrackSampleForInstantVectorSelector(timestamp.FromTime(start.Add(time.Duration(i)*step)), 4, []bool{}, nodeId)
				_ = s.TrackSampleForInstantVectorSelector(timestamp.FromTime(start.Add(time.Duration(i)*step)), 5, []bool{}, nodeId)
			}
		}

		s.Close()
		require.Zero(b, memory.CurrentEstimatedMemoryConsumptionBytes())
	}

	b.Run("per-node stats enabled", func(b *testing.B) {
		runBenchmark(b, func(i int) int64 {
			return int64(i%4 + 1)
		})
	})

	b.Run("per-node stats disabled", func(b *testing.B) {
		runBenchmark(b, func(i int) int64 {
			return 0
		})
	})
}

func TestEncodedOperatorEvaluationStats_DecodePackedWireForm(t *testing.T) {
	testCases := map[string]struct {
		timeRange     QueryTimeRange
		allSeries     encodedSubsetStatsWire
		subsets       []encodedSubsetStatsWire
		expectedError string
	}{
		"empty arrays": {
			timeRange:     NewInstantQueryTimeRange(timestamp.Time(1000)),
			expectedError: "number of 'samples processed' steps in encoded form (0) does not match expected (1)",
		},
		"1 step": {
			timeRange: NewInstantQueryTimeRange(timestamp.Time(1000)),
			allSeries: encodedSubsetStatsWire{
				samplesProcessedPerStep:     []int64{1},
				samplesReadIfSubsequentStep: []int64{2},
				samplesReadIfFirstStep:      []int64{3},
			},
		},
		"1,440 steps": {
			timeRange: testStepsTimeRange(1440),
			allSeries: encodedSubsetStatsWire{
				samplesProcessedPerStep:     testStepValues(1440, 0),
				samplesReadIfSubsequentStep: testStepValues(1440, 100),
				samplesReadIfFirstStep:      testStepValues(1440, 200),
			},
		},
		"10,080 steps": {
			timeRange: testStepsTimeRange(10080),
			allSeries: encodedSubsetStatsWire{
				samplesProcessedPerStep:     testStepValues(10080, 0),
				samplesReadIfSubsequentStep: testStepValues(10080, 100),
				samplesReadIfFirstStep:      testStepValues(10080, 200),
			},
		},
		"values up to 1<<62": {
			timeRange: testStepsTimeRange(3),
			allSeries: encodedSubsetStatsWire{
				samplesProcessedPerStep:     []int64{0, 1 << 31, 1 << 62},
				samplesReadIfSubsequentStep: []int64{127, 128, 1<<62 - 1},
				samplesReadIfFirstStep:      []int64{1 << 62, 16383, 16384},
			},
		},
		"negative values": {
			timeRange: testStepsTimeRange(3),
			allSeries: encodedSubsetStatsWire{
				samplesProcessedPerStep:     []int64{-1, -128, math.MinInt64},
				samplesReadIfSubsequentStep: []int64{-2, 0, 2},
				samplesReadIfFirstStep:      []int64{math.MinInt64, 1, -1},
			},
		},
		"per-node entries": {
			timeRange: testStepsTimeRange(3),
			allSeries: encodedSubsetStatsWire{
				samplesProcessedPerStep:     []int64{1, 2, 3},
				samplesReadIfSubsequentStep: []int64{4, 5, 6},
				samplesReadIfFirstStep:      []int64{7, 8, 9},
				nodes: []encodedSamplesPerNodeWire{
					{nodeID: 1, samplesProcessedPerStep: []int64{10, 11, 12}, samplesReadIfSubsequentStep: []int64{13, 14, 15}, samplesReadIfFirstStep: []int64{16, 17, 18}},
					{nodeID: 2, samplesProcessedPerStep: []int64{19, 20, 21}, samplesReadIfSubsequentStep: []int64{22, 23, 24}, samplesReadIfFirstStep: []int64{25, 26, 27}},
				},
			},
		},
		"subsets": {
			timeRange: testStepsTimeRange(3),
			allSeries: encodedSubsetStatsWire{
				samplesProcessedPerStep:     []int64{1, 2, 3},
				samplesReadIfSubsequentStep: []int64{4, 5, 6},
				samplesReadIfFirstStep:      []int64{7, 8, 9},
			},
			subsets: []encodedSubsetStatsWire{
				{samplesProcessedPerStep: []int64{10, 11, 12}, samplesReadIfSubsequentStep: []int64{13, 14, 15}, samplesReadIfFirstStep: []int64{16, 17, 18}},
				{samplesProcessedPerStep: []int64{19, 20, 21}, samplesReadIfSubsequentStep: []int64{22, 23, 24}, samplesReadIfFirstStep: []int64{25, 26, 27}},
			},
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
			msg := appendEncodedOperatorEvaluationStatsWire(nil, testCase.timeRange, testCase.allSeries, testCase.subsets...)

			var encoded EncodedOperatorEvaluationStats
			require.NoError(t, encoded.Unmarshal(msg))
			decoded, err := encoded.Decode(ctx, memoryConsumptionTracker)

			if testCase.expectedError != "" {
				require.EqualError(t, err, testCase.expectedError)
			} else {
				require.NoError(t, err)
				requireSubsetStatsValues(t, testCase.allSeries, decoded.allSeries)
				require.Len(t, decoded.subsets, len(testCase.subsets))
				for i, subset := range testCase.subsets {
					requireSubsetStatsValues(t, subset, decoded.subsets[i])
				}

				decoded.Close()
			}

			require.Zerof(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes(), "expected all instances to be returned to pool, current memory consumption is:\n%v", memoryConsumptionTracker.DescribeCurrentMemoryConsumption())
		})
	}
}

func TestOperatorEvaluationStats_EncodePackedWireForm(t *testing.T) {
	testCases := map[string]struct {
		timeRange QueryTimeRange
		allSeries encodedSubsetStatsWire
		subsets   []encodedSubsetStatsWire
	}{
		"1 step": {
			timeRange: NewInstantQueryTimeRange(timestamp.Time(1000)),
			allSeries: encodedSubsetStatsWire{
				samplesProcessedPerStep:     []int64{1},
				samplesReadIfSubsequentStep: []int64{2},
				samplesReadIfFirstStep:      []int64{3},
			},
		},
		"1,440 steps with per-node entries": {
			timeRange: testStepsTimeRange(1440),
			allSeries: encodedSubsetStatsWire{
				samplesProcessedPerStep:     testStepValues(1440, 0),
				samplesReadIfSubsequentStep: testStepValues(1440, 100),
				samplesReadIfFirstStep:      testStepValues(1440, 200),
				nodes: []encodedSamplesPerNodeWire{
					{nodeID: 1, samplesProcessedPerStep: testStepValues(1440, 300), samplesReadIfSubsequentStep: testStepValues(1440, 400), samplesReadIfFirstStep: testStepValues(1440, 500)},
					{nodeID: 2, samplesProcessedPerStep: testStepValues(1440, 600), samplesReadIfSubsequentStep: testStepValues(1440, 700), samplesReadIfFirstStep: testStepValues(1440, 800)},
				},
			},
		},
		"values up to 1<<62 and negative values": {
			timeRange: testStepsTimeRange(3),
			allSeries: encodedSubsetStatsWire{
				samplesProcessedPerStep:     []int64{0, 1 << 31, 1 << 62},
				samplesReadIfSubsequentStep: []int64{127, 128, 1<<62 - 1},
				samplesReadIfFirstStep:      []int64{-1, -128, math.MinInt64},
			},
		},
		"subsets": {
			timeRange: testStepsTimeRange(3),
			allSeries: encodedSubsetStatsWire{
				samplesProcessedPerStep:     []int64{1, 2, 3},
				samplesReadIfSubsequentStep: []int64{4, 5, 6},
				samplesReadIfFirstStep:      []int64{7, 8, 9},
			},
			subsets: []encodedSubsetStatsWire{
				{samplesProcessedPerStep: []int64{10, 11, 12}, samplesReadIfSubsequentStep: []int64{13, 14, 15}, samplesReadIfFirstStep: []int64{16, 17, 18}},
			},
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
			original, err := NewOperatorEvaluationStats(ctx, testCase.timeRange, memoryConsumptionTracker, len(testCase.subsets))
			require.NoError(t, err)

			setSubsetStatsValues(t, original.allSeries, testCase.allSeries)
			for i, subset := range testCase.subsets {
				setSubsetStatsValues(t, original.subsets[i], subset)
			}

			encoded := original.Encode()
			msg, err := encoded.Marshal()
			require.NoError(t, err)

			allSeries, subsets := parseEncodedOperatorEvaluationStatsWire(t, msg)
			requireEncodedSubsetStatsWire(t, testCase.allSeries, allSeries)
			require.Len(t, subsets, len(testCase.subsets))
			for i, subset := range testCase.subsets {
				requireEncodedSubsetStatsWire(t, subset, subsets[i])
			}

			original.Close()
			require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
		})
	}
}

func TestEncodedOperatorEvaluationStats_UnmarshalUnpackedArrays(t *testing.T) {
	// Every Mimir version writes the arrays as packed varints (wire type 2).
	// Unmarshal returns an error for an array that is not packed (wire type 0).
	var allSeries []byte
	for _, v := range []int64{1, 2, 3} {
		allSeries = protowire.AppendTag(allSeries, 1, protowire.VarintType)
		allSeries = protowire.AppendVarint(allSeries, uint64(v))
	}

	msg := appendQueryTimeRangeField(appendBytesField(nil, 1, allSeries), testStepsTimeRange(3))

	var encoded EncodedOperatorEvaluationStats
	require.EqualError(t, encoded.Unmarshal(msg), "proto: wrong wireType = 0 for field SamplesProcessedPerStep")
}

func TestEncodedOperatorEvaluationStats_DecodeMalformedWireForm(t *testing.T) {
	timeRange := testStepsTimeRange(3)
	valid := []int64{1, 2, 3}

	// subset returns the wire form of an EncodedSubsetStats message. It writes field 1 from samplesProcessedPerStep
	// with no change, fields 2 and 3 with valid values, and a field 4 for each node.
	subset := func(samplesProcessedPerStep []byte, nodes ...[]byte) []byte {
		b := append([]byte(nil), samplesProcessedPerStep...)
		b = appendPackedInt64sField(b, 2, valid)
		b = appendPackedInt64sField(b, 3, valid)
		for _, node := range nodes {
			b = appendBytesField(b, 4, node)
		}
		return b
	}

	node := func(samplesProcessedPerStep []byte) []byte {
		b := appendVarintField(nil, 1, 1)
		b = append(b, samplesProcessedPerStep...)
		b = appendPackedInt64sField(b, 3, valid)
		return appendPackedInt64sField(b, 4, valid)
	}

	message := func(subsets ...[]byte) []byte {
		b := appendBytesField(nil, 1, subsets[0])
		for _, s := range subsets[1:] {
			b = appendBytesField(b, 2, s)
		}
		return appendQueryTimeRangeField(b, timeRange)
	}

	lengthPastEnd := protowire.AppendTag(nil, 1, protowire.BytesType)
	lengthPastEnd = protowire.AppendVarint(lengthPastEnd, 10)
	lengthPastEnd = append(lengthPastEnd, 1, 2, 3)

	testCases := map[string]struct {
		msg                    []byte
		expectedUnmarshalError string
		expectedDecodeError    string
	}{
		"truncated varint": {
			msg:                 message(subset(appendBytesField(nil, 1, []byte{1, 2, 3, 0x80}))),
			expectedDecodeError: "could not read 'samples processed' steps in encoded form: unexpected EOF",
		},
		"truncated varint for a node": {
			msg:                 message(subset(appendPackedInt64sField(nil, 1, valid), node(appendBytesField(nil, 2, []byte{1, 2, 3, 0x80})))),
			expectedDecodeError: "could not read 'samples processed' steps in encoded form: unexpected EOF",
		},
		"length past the end": {
			msg:                    message(lengthPastEnd),
			expectedUnmarshalError: "unexpected EOF",
		},
		"too few steps": {
			msg:                 message(subset(appendPackedInt64sField(nil, 1, []int64{1, 2}))),
			expectedDecodeError: "number of 'samples processed' steps in encoded form (2) does not match expected (3)",
		},
		"too few steps for a node": {
			msg:                 message(subset(appendPackedInt64sField(nil, 1, valid), node(appendPackedInt64sField(nil, 2, []int64{1, 2})))),
			expectedDecodeError: "number of 'samples processed' steps in encoded form (2) does not match expected (3)",
		},
		"too many steps": {
			msg:                 message(subset(appendPackedInt64sField(nil, 1, []int64{1, 2, 3, 4}))),
			expectedDecodeError: "number of 'samples processed' steps in encoded form (4) does not match expected (3)",
		},
		"too many steps for a node": {
			msg:                 message(subset(appendPackedInt64sField(nil, 1, valid), node(appendPackedInt64sField(nil, 2, []int64{1, 2, 3, 4})))),
			expectedDecodeError: "number of 'samples processed' steps in encoded form (4) does not match expected (3)",
		},
		"too few steps in a subset": {
			msg:                 message(subset(appendPackedInt64sField(nil, 1, valid)), subset(appendPackedInt64sField(nil, 1, []int64{1, 2}))),
			expectedDecodeError: "number of 'samples processed' steps in encoded form (2) does not match expected (3)",
		},
		"varint overflow": {
			msg:                 message(subset(appendBytesField(nil, 1, []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02, 1, 2}))),
			expectedDecodeError: "could not read 'samples processed' steps in encoded form: varint overflows 64 bits",
		},
		"too few steps in the last array": {
			msg:                 message(appendPackedInt64sField(appendPackedInt64sField(appendPackedInt64sField(nil, 1, valid), 2, valid), 3, []int64{1, 2})),
			expectedDecodeError: "number of 'samples read if first step' steps in encoded form (2) does not match expected (3)",
		},
		"too few steps in the last array for a node": {
			msg:                 message(subset(appendPackedInt64sField(nil, 1, valid), appendPackedInt64sField(appendPackedInt64sField(appendPackedInt64sField(appendVarintField(nil, 1, 1), 2, valid), 3, valid), 4, []int64{1, 2}))),
			expectedDecodeError: "number of 'samples read if first step' steps in encoded form (2) does not match expected (3)",
		},
		"duplicate node ID": {
			msg:                 message(subset(appendPackedInt64sField(nil, 1, valid), node(appendPackedInt64sField(nil, 2, valid)), node(appendPackedInt64sField(nil, 2, valid)))),
			expectedDecodeError: "duplicate entry for per-node stats in encoded form for node ID 1",
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

			var encoded EncodedOperatorEvaluationStats
			err := encoded.Unmarshal(testCase.msg)
			if testCase.expectedUnmarshalError != "" {
				require.EqualError(t, err, testCase.expectedUnmarshalError)
				return
			}
			require.NoError(t, err)

			_, err = encoded.Decode(ctx, memoryConsumptionTracker)
			require.EqualError(t, err, testCase.expectedDecodeError)
			require.Zerof(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes(), "expected all instances to be returned to pool, current memory consumption is:\n%v", memoryConsumptionTracker.DescribeCurrentMemoryConsumption())
		})
	}
}

func TestEncodedOperatorEvaluationStats_UnmarshalCopiesInput(t *testing.T) {
	// The query-frontend holds the unmarshalled stats after it returns the message buffer to its pool.
	ctx := t.Context()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
	allSeries := encodedSubsetStatsWire{
		samplesProcessedPerStep:     []int64{1, 2, 3},
		samplesReadIfSubsequentStep: []int64{4, 5, 6},
		samplesReadIfFirstStep:      []int64{7, 8, 9},
	}
	msg := appendEncodedOperatorEvaluationStatsWire(nil, testStepsTimeRange(3), allSeries)

	var encoded EncodedOperatorEvaluationStats
	require.NoError(t, encoded.Unmarshal(msg))
	clear(msg)

	decoded, err := encoded.Decode(ctx, memoryConsumptionTracker)
	require.NoError(t, err)
	requireSubsetStatsValues(t, allSeries, decoded.allSeries)

	decoded.Close()
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestEncodedOperatorEvaluationStats_UnmarshalHeldMemory(t *testing.T) {
	// The query-frontend holds the unmarshalled stats of each remote request until the end-of-query Finalize loop.
	// The heap measurement is for the whole process. A large message count makes other allocations small per message.
	const messageCount = 10_000
	msg := encodedStatsBenchmarkMessage(1440, 0, smallEncodedStatsValue)
	held := make([]EncodedOperatorEvaluationStats, messageCount)

	before := heapAllocAfterGC()
	for i := range held {
		require.NoError(t, held[i].Unmarshal(msg))
	}
	heldPerMessage := (heapAllocAfterGC() - before) / messageCount
	runtime.KeepAlive(held)

	require.Lessf(t, heldPerMessage, int64(2*len(msg)), "each unmarshalled message holds %d bytes, but its wire form is %d bytes", heldPerMessage, len(msg))
}

func testStepsTimeRange(steps int) QueryTimeRange {
	return NewRangeQueryTimeRangeFromMilliseconds(0, int64(steps-1)*1000, 1000)
}

func testStepValues(steps int, offset int64) []int64 {
	values := make([]int64, steps)
	for i := range values {
		values[i] = offset + int64(i%7)
	}
	return values
}

func requireSubsetStatsValues(t *testing.T, expected encodedSubsetStatsWire, actual *subsetStats) {
	require.Equal(t, expected.samplesProcessedPerStep, actual.samplesProcessedPerStep)
	require.Equal(t, expected.samplesReadIfSubsequentStep, actual.samplesReadIfSubsequentStep)
	require.Equal(t, expected.samplesReadIfFirstStep, actual.samplesReadIfFirstStep)
	require.Len(t, actual.samplesPerNode, len(expected.nodes))

	for _, node := range expected.nodes {
		actualNode, ok := actual.samplesPerNode[node.nodeID]
		require.Truef(t, ok, "no stats for node %d", node.nodeID)
		require.Equal(t, node.samplesProcessedPerStep, actualNode.samplesProcessedPerStep)
		require.Equal(t, node.samplesReadIfSubsequentStep, actualNode.samplesReadIfSubsequentStep)
		require.Equal(t, node.samplesReadIfFirstStep, actualNode.samplesReadIfFirstStep)
	}
}

func setSubsetStatsValues(t *testing.T, s *subsetStats, values encodedSubsetStatsWire) {
	setStepValues(t, s.samplesProcessedPerStep, values.samplesProcessedPerStep)
	setStepValues(t, s.samplesReadIfSubsequentStep, values.samplesReadIfSubsequentStep)
	setStepValues(t, s.samplesReadIfFirstStep, values.samplesReadIfFirstStep)

	for _, node := range values.nodes {
		nodeSamples, err := s.getOrCreateForNode(node.nodeID)
		require.NoError(t, err)
		setStepValues(t, nodeSamples.samplesProcessedPerStep, node.samplesProcessedPerStep)
		setStepValues(t, nodeSamples.samplesReadIfSubsequentStep, node.samplesReadIfSubsequentStep)
		setStepValues(t, nodeSamples.samplesReadIfFirstStep, node.samplesReadIfFirstStep)
	}
}

func setStepValues(t *testing.T, dst, values []int64) {
	require.Len(t, values, len(dst))
	copy(dst, values)
}

func requireEncodedSubsetStatsWire(t *testing.T, expected, actual encodedSubsetStatsWire) {
	require.Equal(t, expected.samplesProcessedPerStep, actual.samplesProcessedPerStep)
	require.Equal(t, expected.samplesReadIfSubsequentStep, actual.samplesReadIfSubsequentStep)
	require.Equal(t, expected.samplesReadIfFirstStep, actual.samplesReadIfFirstStep)
	require.ElementsMatch(t, expected.nodes, actual.nodes)
}

// parseEncodedOperatorEvaluationStatsWire reads the wire form of an EncodedOperatorEvaluationStats message with protowire.
// It fails the test if an array is not packed.
func parseEncodedOperatorEvaluationStatsWire(t *testing.T, b []byte) (allSeries encodedSubsetStatsWire, subsets []encodedSubsetStatsWire) {
	consumeWireFields(t, b, func(num protowire.Number, v []byte) {
		switch num {
		case 1:
			allSeries = parseEncodedSubsetStatsWire(t, v)
		case 2:
			subsets = append(subsets, parseEncodedSubsetStatsWire(t, v))
		}
	}, nil)

	return allSeries, subsets
}

func parseEncodedSubsetStatsWire(t *testing.T, b []byte) encodedSubsetStatsWire {
	var s encodedSubsetStatsWire

	consumeWireFields(t, b, func(num protowire.Number, v []byte) {
		switch num {
		case 1:
			s.samplesProcessedPerStep = unpackInt64sWire(t, v)
		case 2:
			s.samplesReadIfSubsequentStep = unpackInt64sWire(t, v)
		case 3:
			s.samplesReadIfFirstStep = unpackInt64sWire(t, v)
		case 4:
			s.nodes = append(s.nodes, parseEncodedSamplesPerNodeWire(t, v))
		default:
			require.Failf(t, "unexpected field", "field %d in EncodedSubsetStats", num)
		}
	}, nil)

	return s
}

func parseEncodedSamplesPerNodeWire(t *testing.T, b []byte) encodedSamplesPerNodeWire {
	var n encodedSamplesPerNodeWire

	consumeWireFields(t, b, func(num protowire.Number, v []byte) {
		switch num {
		case 2:
			n.samplesProcessedPerStep = unpackInt64sWire(t, v)
		case 3:
			n.samplesReadIfSubsequentStep = unpackInt64sWire(t, v)
		case 4:
			n.samplesReadIfFirstStep = unpackInt64sWire(t, v)
		default:
			require.Failf(t, "unexpected field", "field %d in EncodedSamplesPerNode", num)
		}
	}, func(num protowire.Number, v uint64) {
		require.Equal(t, protowire.Number(1), num, "only the node ID is a varint field in EncodedSamplesPerNode")
		n.nodeID = int64(v)
	})

	return n
}

// consumeWireFields calls onBytes for each length-delimited field and onVarint for each varint field.
// A varint field fails the test if onVarint is nil. So an array that is not packed fails the test.
func consumeWireFields(t *testing.T, b []byte, onBytes func(num protowire.Number, v []byte), onVarint func(num protowire.Number, v uint64)) {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		require.GreaterOrEqual(t, n, 0, "invalid tag")
		b = b[n:]

		switch typ {
		case protowire.BytesType:
			v, n := protowire.ConsumeBytes(b)
			require.GreaterOrEqual(t, n, 0, "invalid length-delimited field")
			onBytes(num, v)
			b = b[n:]
		case protowire.VarintType:
			require.NotNilf(t, onVarint, "field %d is a varint field, expected a length-delimited field", num)
			v, n := protowire.ConsumeVarint(b)
			require.GreaterOrEqual(t, n, 0, "invalid varint field")
			onVarint(num, v)
			b = b[n:]
		default:
			require.Failf(t, "unexpected wire type", "field %d has wire type %d", num, typ)
		}
	}
}

func unpackInt64sWire(t *testing.T, b []byte) []int64 {
	var values []int64
	for len(b) > 0 {
		v, n := protowire.ConsumeVarint(b)
		require.GreaterOrEqual(t, n, 0, "invalid packed varint")
		values = append(values, int64(v))
		b = b[n:]
	}
	return values
}

// encodedSubsetStatsWire holds the values of an EncodedSubsetStats message. Tests use protowire for its wire form.
// The wire form then does not depend on the generated code.
type encodedSubsetStatsWire struct {
	samplesProcessedPerStep     []int64
	samplesReadIfSubsequentStep []int64
	samplesReadIfFirstStep      []int64
	nodes                       []encodedSamplesPerNodeWire
}

type encodedSamplesPerNodeWire struct {
	nodeID                      int64
	samplesProcessedPerStep     []int64
	samplesReadIfSubsequentStep []int64
	samplesReadIfFirstStep      []int64
}

// appendEncodedOperatorEvaluationStatsWire appends the wire form of an EncodedOperatorEvaluationStats message.
// It writes each array as packed varints, which is the form that the generated marshaler writes.
func appendEncodedOperatorEvaluationStatsWire(b []byte, timeRange QueryTimeRange, allSeries encodedSubsetStatsWire, subsets ...encodedSubsetStatsWire) []byte {
	b = appendBytesField(b, 1, appendEncodedSubsetStatsWire(nil, allSeries))

	for _, subset := range subsets {
		b = appendBytesField(b, 2, appendEncodedSubsetStatsWire(nil, subset))
	}

	return appendQueryTimeRangeField(b, timeRange)
}

func appendQueryTimeRangeField(b []byte, timeRange QueryTimeRange) []byte {
	var encodedTimeRange []byte
	encodedTimeRange = appendVarintField(encodedTimeRange, 1, uint64(timeRange.StartT))
	encodedTimeRange = appendVarintField(encodedTimeRange, 2, uint64(timeRange.EndT))
	encodedTimeRange = appendVarintField(encodedTimeRange, 3, uint64(timeRange.IntervalMilliseconds))
	if timeRange.IsInstant {
		encodedTimeRange = appendVarintField(encodedTimeRange, 4, 1)
	}

	return appendBytesField(b, 3, encodedTimeRange)
}

func appendEncodedSubsetStatsWire(b []byte, s encodedSubsetStatsWire) []byte {
	b = appendPackedInt64sField(b, 1, s.samplesProcessedPerStep)
	b = appendPackedInt64sField(b, 2, s.samplesReadIfSubsequentStep)
	b = appendPackedInt64sField(b, 3, s.samplesReadIfFirstStep)

	for _, node := range s.nodes {
		var encodedNode []byte
		encodedNode = appendVarintField(encodedNode, 1, uint64(node.nodeID))
		encodedNode = appendPackedInt64sField(encodedNode, 2, node.samplesProcessedPerStep)
		encodedNode = appendPackedInt64sField(encodedNode, 3, node.samplesReadIfSubsequentStep)
		encodedNode = appendPackedInt64sField(encodedNode, 4, node.samplesReadIfFirstStep)
		b = appendBytesField(b, 4, encodedNode)
	}

	return b
}

func appendPackedInt64sField(b []byte, num protowire.Number, values []int64) []byte {
	if len(values) == 0 {
		return b
	}

	var packed []byte
	for _, v := range values {
		packed = protowire.AppendVarint(packed, uint64(v))
	}

	return appendBytesField(b, num, packed)
}

func appendBytesField(b []byte, num protowire.Number, v []byte) []byte {
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendBytes(b, v)
}

func appendVarintField(b []byte, num protowire.Number, v uint64) []byte {
	if v == 0 {
		return b
	}

	b = protowire.AppendTag(b, num, protowire.VarintType)
	return protowire.AppendVarint(b, v)
}

// smallEncodedStatsValue returns a value for one step of a remote request.
// It returns a value from 0 to 2 with probability 0.9, and a value from 0 to 100 otherwise.
func smallEncodedStatsValue(r *rand.Rand) int64 {
	if r.IntN(10) < 9 {
		return r.Int64N(3)
	}

	return r.Int64N(101)
}

var encodedStatsBenchmarkValues = []struct {
	name  string
	value func(r *rand.Rand) int64
}{
	{name: "small", value: smallEncodedStatsValue},
	{
		name: "large",
		value: func(r *rand.Rand) int64 {
			return r.Int64N(1<<20 + 1)
		},
	},
}

func encodedStatsBenchmarkMessage(steps, nodes int, value func(r *rand.Rand) int64) []byte {
	r := rand.New(rand.NewPCG(1, 2))
	values := func() []int64 {
		v := make([]int64, steps)
		for i := range v {
			v[i] = value(r)
		}
		return v
	}

	allSeries := encodedSubsetStatsWire{
		samplesProcessedPerStep:     values(),
		samplesReadIfSubsequentStep: values(),
		samplesReadIfFirstStep:      values(),
	}

	for i := range nodes {
		allSeries.nodes = append(allSeries.nodes, encodedSamplesPerNodeWire{
			nodeID:                      int64(i + 1),
			samplesProcessedPerStep:     values(),
			samplesReadIfSubsequentStep: values(),
			samplesReadIfFirstStep:      values(),
		})
	}

	const interval = int64(time.Minute / time.Millisecond)
	timeRange := NewRangeQueryTimeRangeFromMilliseconds(0, int64(steps-1)*interval, interval)
	return appendEncodedOperatorEvaluationStatsWire(nil, timeRange, allSeries)
}

func runEncodedStatsBenchmarks(b *testing.B, run func(b *testing.B, msg []byte)) {
	for _, steps := range []int{60, 1440, 10080} {
		for _, nodes := range []int{0, 4} {
			for _, values := range encodedStatsBenchmarkValues {
				msg := encodedStatsBenchmarkMessage(steps, nodes, values.value)

				b.Run(fmt.Sprintf("steps=%d/nodes=%d/values=%s", steps, nodes, values.name), func(b *testing.B) {
					run(b, msg)
					b.ReportMetric(float64(len(msg)), "wire-B/msg")
				})
			}
		}
	}
}

func BenchmarkEncodedStats_Unmarshal(b *testing.B) {
	runEncodedStatsBenchmarks(b, func(b *testing.B, msg []byte) {
		b.ReportAllocs()

		for b.Loop() {
			var encoded EncodedOperatorEvaluationStats
			require.NoError(b, encoded.Unmarshal(msg))
		}
	})
}

func BenchmarkEncodedStats_UnmarshalDecodeClose(b *testing.B) {
	runEncodedStatsBenchmarks(b, func(b *testing.B, msg []byte) {
		memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(b.Context())
		b.ReportAllocs()

		for b.Loop() {
			var encoded EncodedOperatorEvaluationStats
			require.NoError(b, encoded.Unmarshal(msg))

			decoded, err := encoded.Decode(b.Context(), memoryConsumptionTracker)
			require.NoError(b, err)
			decoded.Close()
		}

		require.Zero(b, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	})
}

// BenchmarkEncodedStats_Held reports the heap that unmarshalled messages hold. The query-frontend holds
// the stats of each remote request in this form until the end of the query.
func BenchmarkEncodedStats_Held(b *testing.B) {
	const messageCount = 10_000

	for _, values := range encodedStatsBenchmarkValues {
		msg := encodedStatsBenchmarkMessage(1440, 0, values.value)

		b.Run("steps=1440/nodes=0/values="+values.name, func(b *testing.B) {
			held := make([]EncodedOperatorEvaluationStats, messageCount)
			var heldBytes int64

			for b.Loop() {
				before := heapAllocAfterGC()
				for i := range held {
					require.NoError(b, held[i].Unmarshal(msg))
				}
				heldBytes += heapAllocAfterGC() - before
				clear(held)
			}

			b.ReportMetric(float64(heldBytes)/float64(b.N*messageCount), "held-B/msg")
			b.ReportMetric(float64(len(msg)), "wire-B/msg")
		})
	}
}

func heapAllocAfterGC() int64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// BenchmarkEncodedStats_EncodeMarshal reports the cost to encode and marshal the stats of a remote request on the querier.
func BenchmarkEncodedStats_EncodeMarshal(b *testing.B) {
	for _, steps := range []int{60, 1440, 10080} {
		for _, nodes := range []int{0, 4} {
			for _, values := range encodedStatsBenchmarkValues {
				b.Run(fmt.Sprintf("steps=%d/nodes=%d/values=%s", steps, nodes, values.name), func(b *testing.B) {
					memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(b.Context())
					stats := encodedStatsBenchmarkStats(b, steps, nodes, values.value, memoryConsumptionTracker)
					b.ReportAllocs()

					for b.Loop() {
						encoded := stats.Encode()
						_, err := encoded.Marshal()
						require.NoError(b, err)
					}

					stats.Close()
					require.Zero(b, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
				})
			}
		}
	}
}

func encodedStatsBenchmarkStats(b *testing.B, steps, nodes int, value func(r *rand.Rand) int64, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *OperatorEvaluationStats {
	r := rand.New(rand.NewPCG(1, 2))
	fill := func(values []int64) {
		for i := range values {
			values[i] = value(r)
		}
	}

	const interval = int64(time.Minute / time.Millisecond)
	timeRange := NewRangeQueryTimeRangeFromMilliseconds(0, int64(steps-1)*interval, interval)
	stats, err := NewOperatorEvaluationStats(b.Context(), timeRange, memoryConsumptionTracker, 0)
	require.NoError(b, err)

	fill(stats.allSeries.samplesProcessedPerStep)
	fill(stats.allSeries.samplesReadIfSubsequentStep)
	fill(stats.allSeries.samplesReadIfFirstStep)

	for i := range nodes {
		node, err := stats.allSeries.getOrCreateForNode(int64(i + 1))
		require.NoError(b, err)
		fill(node.samplesProcessedPerStep)
		fill(node.samplesReadIfSubsequentStep)
		fill(node.samplesReadIfFirstStep)
	}

	return stats
}
