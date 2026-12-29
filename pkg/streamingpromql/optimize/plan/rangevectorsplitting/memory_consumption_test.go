// SPDX-License-Identifier: AGPL-3.0-only

package rangevectorsplitting_test

import (
	"cmp"
	"fmt"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/streamingpromql/caching"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/cache"
)

// TestQuerySplitting_MemoryConsumptionEstimate compares the estimated peak memory consumption of a query that uses
// range vector splitting with the peak live heap while it runs. It reports both and does not assert on the gap.
//
// Half of the series are replaced in each split range, so each series is present in two consecutive cache entries.
//
// The in-memory cache keeps the entries that a query writes, so the live heap also includes the encoded size of any
// ranges that were not cached before the query.
func TestQuerySplitting_MemoryConsumptionEstimate(t *testing.T) {
	const (
		splitInterval   = 2 * time.Hour
		cacheableRanges = 20
		expr            = "sum(increase(test_metric[41h]))"
	)

	// The query covers (1h, 42h]. The 20 aligned 2h ranges from 2h to 42h are cacheable, and the head and tail are not.
	ts := timestamp.Time(0).Add(42 * time.Hour)

	for _, seriesPerRange := range []int{5_000, 20_000} {
		t.Run(fmt.Sprintf("seriesPerRange=%d", seriesPerRange), func(t *testing.T) {
			promStorage := storageWithChurningSeries(t, seriesPerRange, cacheableRanges+1, splitInterval)

			reg := prometheus.NewPedanticRegistry()
			engine, testCache := createSplittingEngineWithCache(t, reg, splitInterval, false, true)

			run := func(name string, expectedHits int) {
				hitsBefore := testCache.HitCount
				estimateBefore := estimatedPeakMemoryConsumptionSum(t, reg)

				peakHeap := measurePeakLiveHeap(func() {
					result, _ := runInstantQuery(t, engine, promStorage, expr, ts)
					require.NoError(t, result.Err)
				})

				require.Equal(t, expectedHits, testCache.HitCount-hitsBefore)
				estimate := estimatedPeakMemoryConsumptionSum(t, reg) - estimateBefore
				seriesEntries := float64(seriesPerRange * cacheableRanges)

				t.Logf("%-28s peak live heap=%6.1fMB (%5.0f B per series per range), estimated peak=%6.1fMB (%4.0f B), estimate covers %.0f%%",
					name, peakHeap/1e6, peakHeap/seriesEntries, estimate/1e6, estimate/seriesEntries, 100*estimate/peakHeap)
			}

			run("nothing cached", 0)
			require.Len(t, testCache.Entries, cacheableRanges)

			encodedBytes := 0
			for _, e := range testCache.Entries {
				encodedBytes += len(e.Value)
			}
			t.Logf("encoded cache entries: %.0f B per series per range", float64(encodedBytes)/float64(seriesPerRange*cacheableRanges))

			run("everything cached", cacheableRanges)

			evictEverySecondRange(t, testCache.Entries)
			run("every second range missing", cacheableRanges/2)
		})
	}
}

func storageWithChurningSeries(t *testing.T, seriesPerRange, rangeCount int, rangeLength time.Duration) storage.Storage {
	t.Helper()

	const samplesPerRange = 4

	promStorage := promqltest.LoadedStorage(t, "")
	t.Cleanup(func() { require.NoError(t, promStorage.Close()) })

	for rangeIdx := range rangeCount {
		firstSeries := rangeIdx * seriesPerRange / 2
		refs := make([]storage.SeriesRef, seriesPerRange)
		lbls := make([]labels.Labels, seriesPerRange)

		for i := range lbls {
			id := firstSeries + i
			lbls[i] = labels.FromStrings(
				"__name__", "test_metric",
				"cluster", "test-cluster",
				"container", "test-container",
				"instance", fmt.Sprintf("10.0.%d.%d:8080", id/250, id%250),
				"job", "test-namespace/test-job",
				"namespace", "test-namespace",
				"pod", fmt.Sprintf("test-deployment-%010d-abcde", id),
				"reason", "test-reason",
				"status", "test-status",
				"type", "test-type",
			)
		}

		app := promStorage.Appender(t.Context())
		for sampleIdx := range samplesPerRange {
			sampleT := timestamp.Time(0).Add(time.Duration(rangeIdx)*rangeLength + time.Duration(sampleIdx)*rangeLength/samplesPerRange)
			for i := range lbls {
				var err error
				refs[i], err = app.Append(refs[i], lbls[i], timestamp.FromTime(sampleT), float64(rangeIdx*samplesPerRange+sampleIdx))
				require.NoError(t, err)
			}
		}
		require.NoError(t, app.Commit())
	}

	return promStorage
}

// measurePeakLiveHeap returns the largest increase in live heap bytes seen while f runs.
// It uses the live heap as marked by the garbage collector, so garbage that has not been collected yet is not included.
func measurePeakLiveHeap(f func()) float64 {
	// Collect often, so that short peaks are seen.
	defer debug.SetGCPercent(debug.SetGCPercent(5))

	liveHeap := func() uint64 {
		sample := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
		metrics.Read(sample)
		return sample[0].Value.Uint64()
	}

	runtime.GC()
	runtime.GC()
	before := liveHeap()
	peak := before

	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()

		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				peak = max(peak, liveHeap())
			}
		}
	}()

	f()
	close(stop)
	<-done

	return float64(peak - before)
}

func evictEverySecondRange(t *testing.T, entries map[string]caching.InMemoryCacheEntry) {
	t.Helper()

	startTimes := make(map[string]int64, len(entries))
	keys := make([]string, 0, len(entries))
	for key, entry := range entries {
		var cached cache.CachedSeries
		require.NoError(t, cached.Unmarshal(entry.Value))
		startTimes[key] = cached.Start
		keys = append(keys, key)
	}

	slices.SortFunc(keys, func(a, b string) int { return cmp.Compare(startTimes[a], startTimes[b]) })

	for i := 0; i < len(keys); i += 2 {
		delete(entries, keys[i])
	}
}

func estimatedPeakMemoryConsumptionSum(t *testing.T, reg *prometheus.Registry) float64 {
	t.Helper()

	metricFamilies, err := reg.Gather()
	require.NoError(t, err)

	for _, mf := range metricFamilies {
		if mf.GetName() == "cortex_mimir_query_engine_estimated_query_peak_memory_consumption" {
			return mf.GetMetric()[0].GetHistogram().GetSampleSum()
		}
	}

	return 0
}
