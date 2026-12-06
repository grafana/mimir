// SPDX-License-Identifier: AGPL-3.0-only

package limiter

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"
)

// seriesCount returns the total count of unique series tracked by this deduplicator while ensuring to get mutex lock
// beforehand and unlock it after that.
// This method exists for testing purposes only.
func (sd *seriesDeduplicator) seriesCount() int {
	sd.uniqueSeriesMx.Lock()
	defer sd.uniqueSeriesMx.Unlock()

	count := len(sd.uniqueSeries)
	for _, conflicts := range sd.conflictSeries {
		count += len(conflicts)
	}
	return count
}

func TestSeriesDeduplicator_Deduplicate_HashCollision(t *testing.T) {
	// This test uses a custom hash function to force hash collisions and verify the collision handling code.
	const collisionHash = uint64(12345)

	deduplicator := &seriesDeduplicator{
		uniqueSeriesMx: sync.Mutex{},
		uniqueSeries:   make(map[uint64]trackedSeriesLabels),
		metrics:        NewSeriesDeduplicatorMetrics(prometheus.NewPedanticRegistry()),
	}
	memoryTracker := NewUnlimitedMemoryConsumptionTracker(context.Background())

	seriesA := labels.FromMap(map[string]string{
		model.MetricNameLabel: "metric_a",
		"label":               "a",
	})
	seriesB := labels.FromMap(map[string]string{
		model.MetricNameLabel: "metric_b",
		"label":               "b",
	})
	seriesC := labels.FromMap(map[string]string{
		model.MetricNameLabel: "metric_c",
		"label":               "c",
	})

	// Override hash function to force collisions for seriesA and seriesB (but not seriesC)
	deduplicator.hashFunc = func(l labels.Labels) uint64 {
		if labels.Equal(l, seriesA) || labels.Equal(l, seriesB) {
			return collisionHash
		}
		return l.Hash()
	}

	// Add seriesA - should go into uniqueSeries
	returnedA1, err := deduplicator.Deduplicate(seriesA, memoryTracker)
	require.NoError(t, err)
	requireSameLabels(t, returnedA1, seriesA)
	require.Equal(t, 1, len(deduplicator.uniqueSeries))
	require.Nil(t, deduplicator.conflictSeries, "conflictSeries should not be initialized yet")
	require.Equal(t, 1, deduplicator.seriesCount())

	// Add seriesB - should collide with seriesA and go into conflictSeries
	returnedB1, err := deduplicator.Deduplicate(seriesB, memoryTracker)
	require.NoError(t, err)
	requireSameLabels(t, returnedB1, seriesB)
	require.Equal(t, 1, len(deduplicator.uniqueSeries), "uniqueSeries should still have only seriesA")
	require.NotNil(t, deduplicator.conflictSeries, "conflictSeries should now be initialized")
	require.Equal(t, 1, len(deduplicator.conflictSeries[collisionHash]), "should have one collision for this hash")
	require.Equal(t, 2, deduplicator.seriesCount())

	// Add duplicate of seriesA - should deduplicate correctly
	returnedA2, err := deduplicator.Deduplicate(seriesA, memoryTracker)
	require.NoError(t, err)
	requireSameLabels(t, returnedA2, returnedA1)
	require.Equal(t, 2, deduplicator.seriesCount())

	// Add duplicate of seriesB - should deduplicate from conflictSeries
	returnedB2, err := deduplicator.Deduplicate(seriesB, memoryTracker)
	require.NoError(t, err)
	requireSameLabels(t, returnedB2, returnedB1)
	require.Equal(t, 2, deduplicator.seriesCount())

	// Add seriesC (no collision) - should go into uniqueSeries normally
	returnedC1, err := deduplicator.Deduplicate(seriesC, memoryTracker)
	require.NoError(t, err)
	requireSameLabels(t, returnedC1, seriesC)
	require.Equal(t, 2, len(deduplicator.uniqueSeries), "uniqueSeries should now have seriesA and seriesC")
	require.Equal(t, 3, deduplicator.seriesCount())
}

func TestSeriesDeduplicator_Deduplicate_HashCollisionWithThreeCollidingSeries(t *testing.T) {
	// Test that multiple series can collide on the same hash
	const collisionHash = uint64(12345)

	deduplicator := &seriesDeduplicator{
		uniqueSeriesMx: sync.Mutex{},
		uniqueSeries:   make(map[uint64]trackedSeriesLabels),
		metrics:        NewSeriesDeduplicatorMetrics(prometheus.NewPedanticRegistry()),
	}
	memoryTracker := NewUnlimitedMemoryConsumptionTracker(context.Background())

	seriesA := labels.FromMap(map[string]string{
		model.MetricNameLabel: "metric_a",
		"label":               "a",
	})
	seriesB := labels.FromMap(map[string]string{
		model.MetricNameLabel: "metric_b",
		"label":               "b",
	})
	seriesC := labels.FromMap(map[string]string{
		model.MetricNameLabel: "metric_c",
		"label":               "c",
	})

	// Force all three series to collide
	deduplicator.hashFunc = func(l labels.Labels) uint64 {
		return collisionHash
	}

	// Add all three series
	returnedA, err := deduplicator.Deduplicate(seriesA, memoryTracker)
	require.NoError(t, err)
	requireSameLabels(t, returnedA, seriesA)
	require.Equal(t, 1, len(deduplicator.uniqueSeries))
	require.Nil(t, deduplicator.conflictSeries)

	returnedB, err := deduplicator.Deduplicate(seriesB, memoryTracker)
	require.NoError(t, err)
	requireSameLabels(t, returnedB, seriesB)
	require.Equal(t, 1, len(deduplicator.uniqueSeries))
	require.Equal(t, 1, len(deduplicator.conflictSeries[collisionHash]))

	returnedC, err := deduplicator.Deduplicate(seriesC, memoryTracker)
	require.NoError(t, err)
	requireSameLabels(t, returnedC, seriesC)
	require.Equal(t, 1, len(deduplicator.uniqueSeries))
	require.Equal(t, 2, len(deduplicator.conflictSeries[collisionHash]), "both seriesB and seriesC should be in conflictSeries")
	require.Equal(t, 3, deduplicator.seriesCount())

	// Verify deduplication works for all three
	returnedA2, err := deduplicator.Deduplicate(seriesA, memoryTracker)
	require.NoError(t, err)
	requireSameLabels(t, returnedA2, returnedA)

	returnedB2, err := deduplicator.Deduplicate(seriesB, memoryTracker)
	require.NoError(t, err)
	requireSameLabels(t, returnedB2, returnedB)

	returnedC2, err := deduplicator.Deduplicate(seriesC, memoryTracker)
	require.NoError(t, err)
	requireSameLabels(t, returnedC2, returnedC)

	require.Equal(t, 3, deduplicator.seriesCount())
}

func TestSeriesDeduplicator_Deduplicate_MemoryTrackingWithDuplicates(t *testing.T) {
	// Test that memory tracking correctly avoids double-counting for duplicate series
	metrics := NewSeriesDeduplicatorMetrics(prometheus.NewPedanticRegistry())
	deduplicator := NewSeriesLabelsDeduplicator(metrics)

	ctx := context.Background()
	memoryTracker := NewMemoryConsumptionTracker(ctx, 1000000, nil, "test")

	seriesA := labels.FromMap(map[string]string{
		model.MetricNameLabel: "metric_a",
		"label":               "value_a",
	})
	seriesB := labels.FromMap(map[string]string{
		model.MetricNameLabel: "metric_b",
		"label":               "value_b",
	})

	initialMemory := memoryTracker.CurrentEstimatedMemoryConsumptionBytes()

	// Add seriesA - memory should increase
	_, err := deduplicator.Deduplicate(seriesA, memoryTracker)
	require.NoError(t, err)
	afterFirstAdd := memoryTracker.CurrentEstimatedMemoryConsumptionBytes()
	require.Greater(t, afterFirstAdd, initialMemory, "Memory should increase after adding first series")

	// Add duplicate of seriesA - memory should NOT increase
	_, err = deduplicator.Deduplicate(seriesA, memoryTracker)
	require.NoError(t, err)
	afterDuplicateA := memoryTracker.CurrentEstimatedMemoryConsumptionBytes()
	require.Equal(t, afterFirstAdd, afterDuplicateA, "Memory should not increase for duplicate series")

	// Add seriesB - memory should increase
	_, err = deduplicator.Deduplicate(seriesB, memoryTracker)
	require.NoError(t, err)
	afterSecondAdd := memoryTracker.CurrentEstimatedMemoryConsumptionBytes()
	require.Greater(t, afterSecondAdd, afterDuplicateA, "Memory should increase after adding second series")

	// Add duplicate of seriesB - memory should NOT increase
	_, err = deduplicator.Deduplicate(seriesB, memoryTracker)
	require.NoError(t, err)
	afterDuplicateB := memoryTracker.CurrentEstimatedMemoryConsumptionBytes()
	require.Equal(t, afterSecondAdd, afterDuplicateB, "Memory should not increase for duplicate series")
}

func TestSeriesDeduplicator_MarkReleasedAndRelease(t *testing.T) {
	seriesA := labels.FromStrings(model.MetricNameLabel, "metric_a", "label", "value_a")
	seriesB := labels.FromStrings(model.MetricNameLabel, "metric_b", "label", "value_b")
	seriesC := labels.FromStrings(model.MetricNameLabel, "metric_c", "label", "value_c")

	t.Run("partial consumption releases remaining bytes on Release", func(t *testing.T) {
		dedup := NewSeriesLabelsDeduplicator(NewSeriesDeduplicatorMetrics(prometheus.NewPedanticRegistry()))
		tracker := NewMemoryConsumptionTracker(t.Context(), 1<<20, nil, "test")

		for _, s := range []labels.Labels{seriesA, seriesB, seriesA, seriesC} {
			_, err := dedup.Deduplicate(s, tracker)
			require.NoError(t, err)
		}
		require.Equal(t, seriesA.ByteSize()+seriesB.ByteSize()+seriesC.ByteSize(), tracker.CurrentEstimatedMemoryConsumptionBytes())

		// Simulate consuming only seriesA before stopping iteration early.
		require.True(t, dedup.MarkReleased(seriesA))
		tracker.DecreaseMemoryConsumptionForLabels(seriesA)
		require.Equal(t, seriesB.ByteSize()+seriesC.ByteSize(), tracker.CurrentEstimatedMemoryConsumptionBytes())

		// Release frees the unconsumed seriesB and seriesC bytes; a second call is a no-op.
		dedup.Release(tracker)
		require.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytes())
		dedup.Release(tracker)
		require.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytes())

		// Late MarkReleased after Release must return false so callers do not double-decrease.
		require.False(t, dedup.MarkReleased(seriesB))
	})

	t.Run("zero consumed releases all bytes and ignores subsequent Deduplicate", func(t *testing.T) {
		dedup := NewSeriesLabelsDeduplicator(NewSeriesDeduplicatorMetrics(prometheus.NewPedanticRegistry()))
		tracker := NewMemoryConsumptionTracker(t.Context(), 1<<20, nil, "test")

		_, err := dedup.Deduplicate(seriesA, tracker)
		require.NoError(t, err)
		_, err = dedup.Deduplicate(seriesB, tracker)
		require.NoError(t, err)

		dedup.Release(tracker)
		require.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytes())

		// Deduplicating after Release must not charge the tracker again, and MarkReleased must
		// return false because the deduplicator never charged seriesC.
		_, err = dedup.Deduplicate(seriesC, tracker)
		require.NoError(t, err)
		require.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytes())
		require.False(t, dedup.MarkReleased(seriesC))
	})

	t.Run("manual labels do not reduce deduplicator balance and stay releasable after Release", func(t *testing.T) {
		dedup := NewSeriesLabelsDeduplicator(NewSeriesDeduplicatorMetrics(prometheus.NewPedanticRegistry()))
		tracker := NewMemoryConsumptionTracker(t.Context(), 1<<20, nil, "test")

		manualBefore := labels.FromStrings(model.MetricNameLabel, "manual_before", "label", "m1")
		manualAfter := labels.FromStrings(model.MetricNameLabel, "manual_after", "label", "m2")

		// Charge manual labels directly on tracker, and deduplicated labels via dedup.
		require.NoError(t, tracker.IncreaseMemoryConsumptionForLabels(manualBefore))
		require.NoError(t, tracker.IncreaseMemoryConsumptionForLabels(manualAfter))
		_, err := dedup.Deduplicate(seriesA, tracker)
		require.NoError(t, err)
		_, err = dedup.Deduplicate(seriesB, tracker)
		require.NoError(t, err)

		// Consuming manualBefore must not reduce dedup's unreleasedBytes for seriesA/seriesB.
		require.True(t, dedup.MarkReleased(manualBefore))
		tracker.DecreaseMemoryConsumptionForLabels(manualBefore)

		// Release must free both unconsumed deduplicated series, leaving only manualAfter.
		dedup.Release(tracker)
		require.Equal(t, manualAfter.ByteSize(), tracker.CurrentEstimatedMemoryConsumptionBytes())

		// After Release, manualAfter must still be allowed to decrease tracker, whereas seriesA must not.
		require.False(t, dedup.MarkReleased(seriesA))
		require.True(t, dedup.MarkReleased(manualAfter))
		tracker.DecreaseMemoryConsumptionForLabels(manualAfter)
		require.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytes())
	})

	t.Run("duplicate MarkReleased and hash collision tracking", func(t *testing.T) {
		const collisionHash = uint64(42)
		dedup := &seriesDeduplicator{
			uniqueSeriesMx: sync.Mutex{},
			uniqueSeries:   make(map[uint64]trackedSeriesLabels),
			hashFunc:       func(labels.Labels) uint64 { return collisionHash },
			metrics:        NewSeriesDeduplicatorMetrics(prometheus.NewPedanticRegistry()),
		}
		tracker := NewMemoryConsumptionTracker(t.Context(), 1<<20, nil, "test")

		// Force seriesA into uniqueSeries and seriesB into conflictSeries on the same hash,
		// while seriesC collides on the same hash but is charged manually.
		_, err := dedup.Deduplicate(seriesA, tracker)
		require.NoError(t, err)
		_, err = dedup.Deduplicate(seriesB, tracker)
		require.NoError(t, err)
		require.NoError(t, tracker.IncreaseMemoryConsumptionForLabels(seriesC))

		// Releasing the colliding manual label must not affect uniqueSeries/conflictSeries balances.
		require.True(t, dedup.MarkReleased(seriesC))
		tracker.DecreaseMemoryConsumptionForLabels(seriesC)

		// Releasing the conflictSeries entry works once; a duplicate MarkReleased returns false
		// without eating into seriesA's balance.
		require.True(t, dedup.MarkReleased(seriesB))
		tracker.DecreaseMemoryConsumptionForLabels(seriesB)
		require.False(t, dedup.MarkReleased(seriesB))

		// Release must still free seriesA's full byte size.
		dedup.Release(tracker)
		require.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytes())
	})

	t.Run("failed Deduplicate does not cache entry or affect Release", func(t *testing.T) {
		dedup := NewSeriesLabelsDeduplicator(NewSeriesDeduplicatorMetrics(prometheus.NewPedanticRegistry()))
		// Cap tracker right at seriesA's size so charging seriesB fails with a memory limit error.
		tracker := NewMemoryConsumptionTracker(t.Context(), seriesA.ByteSize(), promauto.With(nil).NewCounter(prometheus.CounterOpts{}), "test")

		_, err := dedup.Deduplicate(seriesA, tracker)
		require.NoError(t, err)
		_, err = dedup.Deduplicate(seriesB, tracker)
		require.Error(t, err)

		// A retry of seriesB while still at the limit must also fail rather than deduplicating
		// against a failed entry.
		_, err = dedup.Deduplicate(seriesB, tracker)
		require.Error(t, err)

		dedup.Release(tracker)
		require.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytes())
	})
}

func BenchmarkSeriesDeduplicator_Deduplicate_WithCallerDedup_NoDuplicates(b *testing.B) {
	const (
		metricName  = "test_metric"
		totalSeries = 1000
	)

	// Create all unique series
	series := make([]labels.Labels, 0, totalSeries)
	for i := 0; i < totalSeries; i++ {
		series = append(series, labels.FromMap(map[string]string{
			model.MetricNameLabel: metricName,
			"series":              fmt.Sprint(i),
		}))
	}

	b.ResetTimer()
	b.ReportAllocs()

	metrics := NewSeriesDeduplicatorMetrics(prometheus.NewPedanticRegistry())
	deduplicator := NewSeriesLabelsDeduplicator(metrics)
	memoryTracker := NewUnlimitedMemoryConsumptionTracker(context.Background())

	for b.Loop() {
		for _, s := range series {
			_, _ = deduplicator.Deduplicate(s, memoryTracker)
		}
	}
}

func BenchmarkSeriesDeduplicator_Deduplicate_WithCallerDedup_90pct(b *testing.B) {
	const (
		metricName   = "test_metric"
		uniqueSeries = 100
		totalSeries  = 1000 // 90% duplicates
	)

	// Create few unique series
	uniqueSet := make([]labels.Labels, 0, uniqueSeries)
	for i := 0; i < uniqueSeries; i++ {
		uniqueSet = append(uniqueSet, labels.FromMap(map[string]string{
			model.MetricNameLabel: metricName,
			"series":              fmt.Sprint(i),
		}))
	}

	// Build series with many duplicates
	series := make([]labels.Labels, 0, totalSeries)
	for i := 0; i < totalSeries; i++ {
		series = append(series, uniqueSet[i%uniqueSeries])
	}

	b.ResetTimer()
	b.ReportAllocs()

	metrics := NewSeriesDeduplicatorMetrics(prometheus.NewPedanticRegistry())
	deduplicator := NewSeriesLabelsDeduplicator(metrics)
	memoryTracker := NewUnlimitedMemoryConsumptionTracker(context.Background())

	for b.Loop() {
		for _, s := range series {
			_, _ = deduplicator.Deduplicate(s, memoryTracker)
		}
	}
}

func BenchmarkSeriesDeduplicator_Deduplicate_WithCallerDedup_50pct(b *testing.B) {
	const (
		metricName   = "test_metric"
		uniqueSeries = 500
		totalSeries  = 1000 // 50% duplicates
	)

	// Create unique series
	uniqueSet := make([]labels.Labels, 0, uniqueSeries)
	for i := 0; i < uniqueSeries; i++ {
		uniqueSet = append(uniqueSet, labels.FromMap(map[string]string{
			model.MetricNameLabel: metricName,
			"series":              fmt.Sprint(i),
		}))
	}

	// Create series array with duplicates
	series := make([]labels.Labels, 0, totalSeries)
	for i := 0; i < totalSeries; i++ {
		series = append(series, uniqueSet[i%uniqueSeries])
	}

	b.ReportAllocs()

	metrics := NewSeriesDeduplicatorMetrics(prometheus.NewPedanticRegistry())
	deduplicator := NewSeriesLabelsDeduplicator(metrics)
	memoryTracker := NewUnlimitedMemoryConsumptionTracker(context.Background())

	for b.Loop() {
		for _, s := range series {
			_, _ = deduplicator.Deduplicate(s, memoryTracker)
		}
	}
}

func TestSeriesDeduplicator_Metrics(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	metrics := NewSeriesDeduplicatorMetrics(reg)
	deduplicator := NewSeriesLabelsDeduplicator(metrics)
	memoryTracker := NewUnlimitedMemoryConsumptionTracker(context.Background())

	// Create test series
	seriesA := labels.FromMap(map[string]string{
		model.MetricNameLabel: "metric_a",
		"label":               "value_a",
	})
	seriesB := labels.FromMap(map[string]string{
		model.MetricNameLabel: "metric_b",
		"label":               "value_b",
	})

	_, err := deduplicator.Deduplicate(seriesA, memoryTracker)
	require.NoError(t, err)

	_, err = deduplicator.Deduplicate(seriesA, memoryTracker)
	require.NoError(t, err)

	_, err = deduplicator.Deduplicate(seriesB, memoryTracker)
	require.NoError(t, err)

	_, err = deduplicator.Deduplicate(seriesB, memoryTracker)
	require.NoError(t, err)

	_, err = deduplicator.Deduplicate(seriesA, memoryTracker)
	require.NoError(t, err)

	// Verify metrics: 5 total calls, 3 deduplicated
	expectedMetrics := `
		# HELP cortex_querier_labels_deduplicator_processed_total Total number of series labels processed by the deduplicator, including both unique and duplicate series.
		# TYPE cortex_querier_labels_deduplicator_processed_total counter
		cortex_querier_labels_deduplicator_processed_total 5

		# HELP cortex_querier_labels_deduplicator_deduplicated_total Number of series labels that were deduplicated by reusing existing labels instead of creating new ones.
		# TYPE cortex_querier_labels_deduplicator_deduplicated_total counter
		cortex_querier_labels_deduplicator_deduplicated_total 3
	`

	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expectedMetrics),
		"cortex_querier_labels_deduplicator_processed_total",
		"cortex_querier_labels_deduplicator_deduplicated_total",
	))
}
