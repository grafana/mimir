// SPDX-License-Identifier: AGPL-3.0-only

package limiter

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/atomic"
	"golang.org/x/sync/errgroup"
)

const rejectedQueriesMetricName = "rejected_queries"

func TestMemoryConsumptionTrackerFromContext(t *testing.T) {
	t.Run("does not exist", func(t *testing.T) {
		ctx := context.Background()
		tracker, err := MemoryConsumptionTrackerFromContext(ctx)
		require.Nil(t, tracker)
		require.ErrorIs(t, err, errNoMemoryConsumptionTrackerInContext)
	})

	t.Run("exists", func(t *testing.T) {
		ctx := context.Background()
		existing := NewUnlimitedMemoryConsumptionTracker(ctx)
		require.NoError(t, existing.IncreaseMemoryConsumption(uint64(512), IngesterChunks))

		ctx = context.WithValue(ctx, memoryConsumptionTracker, existing)
		stored, err := MemoryConsumptionTrackerFromContext(ctx)
		require.NoError(t, err)
		require.Equal(t, existing, stored)
		require.Equal(t, uint64(512), stored.CurrentEstimatedMemoryConsumptionBytes())
		require.Equal(t, uint64(512), stored.CurrentEstimatedMemoryConsumptionBytesBySource(IngesterChunks))
	})
}

func TestAddToContext(t *testing.T) {
	ctx := context.Background()
	existing := NewUnlimitedMemoryConsumptionTracker(ctx)
	require.NoError(t, existing.IncreaseMemoryConsumption(uint64(512), IngesterChunks))

	ctx = AddMemoryTrackerToContext(ctx, existing)
	stored := ctx.Value(memoryConsumptionTracker).(*MemoryConsumptionTracker)
	require.Equal(t, existing, stored)
	require.Equal(t, uint64(512), stored.CurrentEstimatedMemoryConsumptionBytes())
	require.Equal(t, uint64(512), stored.CurrentEstimatedMemoryConsumptionBytesBySource(IngesterChunks))
}

func TestMemoryConsumptionTracker_Unlimited(t *testing.T) {
	reg, metric := createRejectedMetric()
	tracker := NewMemoryConsumptionTracker(context.Background(), 0, metric, "foo + bar")

	require.NoError(t, tracker.IncreaseMemoryConsumption(128, IngesterChunks))
	require.Equal(t, uint64(128), tracker.CurrentEstimatedMemoryConsumptionBytes())
	require.Equal(t, uint64(128), tracker.CurrentEstimatedMemoryConsumptionBytesBySource(IngesterChunks))
	require.Equal(t, uint64(128), tracker.PeakEstimatedMemoryConsumptionBytes())

	// Add some more memory consumption. The current and peak stats should be updated.
	require.NoError(t, tracker.IncreaseMemoryConsumption(2, StoreGatewayChunks))
	require.Equal(t, uint64(130), tracker.CurrentEstimatedMemoryConsumptionBytes())
	require.Equal(t, uint64(2), tracker.CurrentEstimatedMemoryConsumptionBytesBySource(StoreGatewayChunks))
	require.Equal(t, uint64(130), tracker.PeakEstimatedMemoryConsumptionBytes())

	// Reduce memory consumption. The current consumption should be updated, but the peak should be unchanged.
	tracker.DecreaseMemoryConsumption(128, IngesterChunks)
	require.Equal(t, uint64(2), tracker.CurrentEstimatedMemoryConsumptionBytes())
	require.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytesBySource(IngesterChunks))
	require.Equal(t, uint64(130), tracker.PeakEstimatedMemoryConsumptionBytes())

	// Add some more memory consumption that doesn't take us over the previous peak.
	require.NoError(t, tracker.IncreaseMemoryConsumption(8, FPointSlices))
	require.Equal(t, uint64(10), tracker.CurrentEstimatedMemoryConsumptionBytes())
	require.Equal(t, uint64(8), tracker.CurrentEstimatedMemoryConsumptionBytesBySource(FPointSlices))
	require.Equal(t, uint64(130), tracker.PeakEstimatedMemoryConsumptionBytes())

	// Add some more memory consumption that takes us over the previous peak.
	require.NoError(t, tracker.IncreaseMemoryConsumption(121, HPointSlices))
	require.Equal(t, uint64(131), tracker.CurrentEstimatedMemoryConsumptionBytes())
	require.Equal(t, uint64(121), tracker.CurrentEstimatedMemoryConsumptionBytesBySource(HPointSlices))
	require.Equal(t, uint64(131), tracker.PeakEstimatedMemoryConsumptionBytes())

	assertRejectedQueriesCount(t, reg, 0)

	// Test reducing memory consumption to a negative value panics
	require.PanicsWithValue(t, `Estimated memory consumption of all instances of []promql.FPoint in this query is 8 bytes when trying to return 9 bytes. This indicates something has been returned to a pool more than once, which is a bug. The affected query is: foo + bar`, func() { tracker.DecreaseMemoryConsumption(9, FPointSlices) })
	require.PanicsWithValue(t, `Estimated memory consumption of all instances of []promql.HPoint in this query is 121 bytes when trying to return 130 bytes. This indicates something has been returned to a pool more than once, which is a bug. The affected query is: foo + bar`, func() { tracker.DecreaseMemoryConsumption(130, HPointSlices) })
}

func TestMemoryConsumptionTracker_Limited(t *testing.T) {
	reg, metric := createRejectedMetric()
	tracker := NewMemoryConsumptionTracker(context.Background(), 11, metric, "foo + bar")

	// Add some memory consumption beneath the limit.
	require.NoError(t, tracker.IncreaseMemoryConsumption(8, IngesterChunks))
	require.Equal(t, uint64(8), tracker.CurrentEstimatedMemoryConsumptionBytes())
	require.Equal(t, uint64(8), tracker.PeakEstimatedMemoryConsumptionBytes())
	assertRejectedQueriesCount(t, reg, 0)

	// Add some more memory consumption beneath the limit.
	require.NoError(t, tracker.IncreaseMemoryConsumption(1, StoreGatewayChunks))
	require.Equal(t, uint64(9), tracker.CurrentEstimatedMemoryConsumptionBytes())
	require.Equal(t, uint64(9), tracker.PeakEstimatedMemoryConsumptionBytes())
	assertRejectedQueriesCount(t, reg, 0)

	// Reduce memory consumption.
	tracker.DecreaseMemoryConsumption(1, StoreGatewayChunks)
	require.Equal(t, uint64(8), tracker.CurrentEstimatedMemoryConsumptionBytes())
	require.Equal(t, uint64(9), tracker.PeakEstimatedMemoryConsumptionBytes())
	assertRejectedQueriesCount(t, reg, 0)

	// Try to add some more memory consumption where we would go over the limit.
	const expectedError = "the query exceeded the maximum allowed estimated amount of memory consumed by a single query (limit: 11 bytes) (err-mimir-max-estimated-memory-consumption-per-query)"
	require.ErrorContains(t, tracker.IncreaseMemoryConsumption(4, StoreGatewayChunks), expectedError)
	require.Equal(t, uint64(8), tracker.CurrentEstimatedMemoryConsumptionBytes())
	require.Equal(t, uint64(9), tracker.PeakEstimatedMemoryConsumptionBytes())
	assertRejectedQueriesCount(t, reg, 1)

	// Make sure we don't increment the rejection count a second time for the same query.
	require.ErrorContains(t, tracker.IncreaseMemoryConsumption(4, IngesterChunks), expectedError)
	require.Equal(t, uint64(8), tracker.CurrentEstimatedMemoryConsumptionBytes())
	require.Equal(t, uint64(9), tracker.PeakEstimatedMemoryConsumptionBytes())
	assertRejectedQueriesCount(t, reg, 1)

	// Keep adding more memory consumption up to the limit to make sure the failed increases weren't counted.
	for i := 0; i < 3; i++ {
		require.NoError(t, tracker.IncreaseMemoryConsumption(1, FPointSlices))
		require.Equal(t, uint64(9+i), tracker.CurrentEstimatedMemoryConsumptionBytes())
		require.Equal(t, uint64(9+i), tracker.PeakEstimatedMemoryConsumptionBytes())
	}

	// Try to add some more memory consumption when we're already at the limit.
	require.ErrorContains(t, tracker.IncreaseMemoryConsumption(1, FPointSlices), expectedError)
	require.Equal(t, uint64(11), tracker.CurrentEstimatedMemoryConsumptionBytes())
	require.Equal(t, uint64(11), tracker.PeakEstimatedMemoryConsumptionBytes())
	assertRejectedQueriesCount(t, reg, 1)

	// Test reducing memory consumption to a negative value panics
	require.PanicsWithValue(t, `Estimated memory consumption of all instances of []promql.FPoint in this query is 3 bytes when trying to return 150 bytes. This indicates something has been returned to a pool more than once, which is a bug. The affected query is: foo + bar`, func() { tracker.DecreaseMemoryConsumption(150, FPointSlices) })
	require.PanicsWithValue(t, `Estimated memory consumption of all instances of []promql.HPoint in this query is 0 bytes when trying to return 150 bytes. This indicates something has been returned to a pool more than once, which is a bug. The affected query is: foo + bar`, func() { tracker.DecreaseMemoryConsumption(150, HPointSlices) })
}

func assertRejectedQueriesCount(t *testing.T, reg *prometheus.Registry, expectedRejectionCount int) {
	expected := fmt.Sprintf(`
		# TYPE %s counter
		%s %v
	`, rejectedQueriesMetricName, rejectedQueriesMetricName, expectedRejectionCount)
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), rejectedQueriesMetricName))
}

func createRejectedMetric() (*prometheus.Registry, prometheus.Counter) {
	reg := prometheus.NewPedanticRegistry()
	metric := promauto.With(reg).NewCounter(prometheus.CounterOpts{
		Name: rejectedQueriesMetricName,
	})

	return reg, metric
}

func BenchmarkMemoryConsumptionTracker(b *testing.B) {
	// Set to a very high limit since we don't want to benchmark actually hitting the
	// limit since this should be rare. Instead, we want to benchmark having to check the
	// limit.
	const memoryLimit = 1024 * 1024 * 1024
	const source = IngesterChunks

	b.Run("no limits single threaded", func(b *testing.B) {
		l := NewUnlimitedMemoryConsumptionTracker(context.Background())
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = l.IncreaseMemoryConsumption(uint64(b.N), source)
			l.DecreaseMemoryConsumption(uint64(b.N), source)
		}

		require.Equal(b, uint64(0), l.CurrentEstimatedMemoryConsumptionBytes())
	})

	b.Run("with limits single threaded", func(b *testing.B) {
		counter := promauto.With(nil).NewCounter(prometheus.CounterOpts{
			Name: "cortex_test_rejections_total",
		})

		l := NewMemoryConsumptionTracker(context.Background(), memoryLimit, counter, "")
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := l.IncreaseMemoryConsumption(uint64(b.N), source); err == nil {
				l.DecreaseMemoryConsumption(uint64(b.N), source)
			}
		}

		require.Equal(b, uint64(0), l.CurrentEstimatedMemoryConsumptionBytes())
	})

	b.Run("no limits multiple threads", func(b *testing.B) {
		l := NewUnlimitedMemoryConsumptionTracker(context.Background())
		wg := sync.WaitGroup{}
		run := atomic.NewBool(true)

		wg.Add(1)
		go func() {
			defer wg.Done()

			for run.Load() {
				_ = l.IncreaseMemoryConsumption(1024, source)
				l.DecreaseMemoryConsumption(1024, source)
			}
		}()

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = l.IncreaseMemoryConsumption(uint64(b.N), source)
			l.DecreaseMemoryConsumption(uint64(b.N), source)
		}

		run.Store(false)
		wg.Wait()

		require.Equal(b, uint64(0), l.CurrentEstimatedMemoryConsumptionBytes())
	})

	b.Run("with limits multiple threads", func(b *testing.B) {
		counter := promauto.With(nil).NewCounter(prometheus.CounterOpts{
			Name: "cortex_test_rejections_total",
		})

		l := NewMemoryConsumptionTracker(context.Background(), memoryLimit, counter, "")
		wg := sync.WaitGroup{}
		run := atomic.NewBool(true)

		wg.Add(1)
		go func() {
			defer wg.Done()

			for run.Load() {
				if err := l.IncreaseMemoryConsumption(1024, source); err == nil {
					l.DecreaseMemoryConsumption(1024, source)
				}
			}
		}()

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := l.IncreaseMemoryConsumption(uint64(b.N), source); err == nil {
				l.DecreaseMemoryConsumption(uint64(b.N), source)
			}
		}

		run.Store(false)
		wg.Wait()

		require.Equal(b, uint64(0), l.CurrentEstimatedMemoryConsumptionBytes())
	})
}

func TestMemoryConsumptionTrackerTracker_Aggregation(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	tt := NewInflightMemoryConsumptionTracker(reg, nil)

	tracker1Limit := 100
	tracker2Limit := 200
	tracker1 := tt.NewMemoryConsumptionTracker(context.Background(), uint64(tracker1Limit), "query1")
	tracker2 := tt.NewMemoryConsumptionTracker(context.Background(), uint64(tracker2Limit), "query2")

	// tracker1: add 30 ingester + 20 store-gateway = 50, remove 10 ingester -> current=40, peak=50
	tracker1Ingester := 30
	tracker1StoreGateway := 20
	tracker1Decrease := 10
	tracker1Current := tracker1Ingester + tracker1StoreGateway - tracker1Decrease // 40
	tracker1Peak := tracker1Ingester + tracker1StoreGateway                       // 50
	require.NoError(t, tracker1.IncreaseMemoryConsumption(uint64(tracker1Ingester), IngesterChunks))
	require.NoError(t, tracker1.IncreaseMemoryConsumption(uint64(tracker1StoreGateway), StoreGatewayChunks))
	tracker1.DecreaseMemoryConsumption(uint64(tracker1Decrease), IngesterChunks)

	// tracker2: add 60 ingester -> current=60, peak=60
	tracker2Ingester := 60
	tracker2Current := tracker2Ingester // 60
	tracker2Peak := tracker2Ingester    // 60
	require.NoError(t, tracker2.IncreaseMemoryConsumption(uint64(tracker2Ingester), IngesterChunks))

	assertTrackerTrackerMetrics(t, reg, float64(tracker1Limit+tracker2Limit), float64(tracker1Current+tracker2Current), float64(tracker1Peak+tracker2Peak), 2)

	tt.Deregister(tracker1)
	assertTrackerTrackerMetrics(t, reg, float64(tracker2Limit), float64(tracker2Current), float64(tracker2Peak), 1)

	tt.Deregister(tracker2)
	assertTrackerTrackerMetrics(t, reg, 0, 0, 0, 0)

	// idempotent
	tt.Deregister(tracker2)
	assertTrackerTrackerMetrics(t, reg, 0, 0, 0, 0)
}

func TestMemoryConsumptionTrackerTracker_DeregisterNonManagedTracker(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	tt := NewInflightMemoryConsumptionTracker(reg, nil)
	nonManagedTracker := NewMemoryConsumptionTracker(context.Background(), 100, nil, "query3")
	require.False(t, tt.IsTracking(nonManagedTracker))
	tt.Deregister(nonManagedTracker)
	require.False(t, tt.IsTracking(nonManagedTracker))
}

func assertTrackerTrackerMetrics(t *testing.T, reg prometheus.Gatherer, maxBytes, currentBytes, peakBytes float64, sampled int) {
	t.Helper()
	expected := fmt.Sprintf(`
		# HELP cortex_querier_inflight_query_current_estimated_memory_consumption_bytes Total current estimated memory consumption across all in-flight queries.
		# TYPE cortex_querier_inflight_query_current_estimated_memory_consumption_bytes gauge
		cortex_querier_inflight_query_current_estimated_memory_consumption_bytes %v
		# HELP cortex_querier_inflight_query_max_estimated_memory_consumption_limit_bytes Total of the max estimated memory consumption limit across all in-flight queries.
		# TYPE cortex_querier_inflight_query_max_estimated_memory_consumption_limit_bytes gauge
		cortex_querier_inflight_query_max_estimated_memory_consumption_limit_bytes %v
		# HELP cortex_querier_inflight_query_peak_estimated_memory_consumption_bytes Total peak estimated memory consumption across all in-flight queries.
		# TYPE cortex_querier_inflight_query_peak_estimated_memory_consumption_bytes gauge
		cortex_querier_inflight_query_peak_estimated_memory_consumption_bytes %v
		# HELP cortex_querier_inflight_query_sampled_count Number of in-flight memory consumption trackers accumulated during the last metrics collection.
		# TYPE cortex_querier_inflight_query_sampled_count gauge
		cortex_querier_inflight_query_sampled_count %v
	`, currentBytes, maxBytes, peakBytes, sampled)
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected),
		"cortex_querier_inflight_query_max_estimated_memory_consumption_limit_bytes",
		"cortex_querier_inflight_query_current_estimated_memory_consumption_bytes",
		"cortex_querier_inflight_query_peak_estimated_memory_consumption_bytes",
		"cortex_querier_inflight_query_sampled_count",
	))
}

func TestMemoryConsumptionSourceNames(t *testing.T) {
	for i := range memoryConsumptionSourceCount {
		require.NotEqual(t, unknownMemorySource, i.String(), "source %d should have a String() representation", i)
	}
}

func TestMemoryConsumptionTracker_NegativeMemoryConsumptionPanicWithTracing(t *testing.T) {
	traceID, err := trace.TraceIDFromHex("00000000000000010000000000000002")
	require.NoError(t, err)
	spanID, err := trace.SpanIDFromHex("0000000000000003")
	require.NoError(t, err)

	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})

	ctx := trace.ContextWithSpanContext(context.Background(), sc)

	tracker := NewMemoryConsumptionTracker(ctx, 0, nil, "foo + bar")

	require.PanicsWithValue(t, `Estimated memory consumption of all instances of ingester chunks in this query is 0 bytes when trying to return 10 bytes. This indicates something has been returned to a pool more than once, which is a bug. The affected query is: foo + bar (trace ID: 00000000000000010000000000000002)`, func() {
		tracker.DecreaseMemoryConsumption(10, IngesterChunks)
	})
}

func TestNewUnlimintedInflightMemoryConsumptionTracker(t *testing.T) {
	reg := prometheus.NewRegistry()
	factory := NewUnlimintedInflightMemoryConsumptionTracker(reg)
	tracker := factory.NewMemoryConsumptionTracker(context.Background(), 1000, "foo + bar")
	err := tracker.IncreaseMemoryConsumption(5000, IngesterChunks)
	require.NoError(t, err)
}

func TestMemoryTrackerNestedTrackers(t *testing.T) {
	reg := prometheus.NewRegistry()
	rejectCounter := promauto.With(reg).NewCounter(prometheus.CounterOpts{Name: rejectedQueriesMetricName})
	factory := NewInflightMemoryConsumptionTracker(reg, rejectCounter)

	t.Run("simple managed tracker is deregistered", func(t *testing.T) {
		tracker := factory.NewMemoryConsumptionTracker(context.Background(), 1000, "foo + bar")
		require.True(t, factory.IsTracking(tracker))
		factory.Deregister(tracker)
		require.False(t, factory.IsTracking(tracker))
		// idempotent
		factory.Deregister(tracker)
		require.False(t, factory.IsTracking(tracker))
	})

	// This case simulates the split_and_cache usage of a parent tracker passed to multiple child goroutines
	t.Run("nested managed trackers - no memory limits exceeded", func(t *testing.T) {
		parent := factory.NewMemoryConsumptionTracker(context.Background(), 1000, "foo + bar")
		require.True(t, factory.IsTracking(parent))

		routines := 5
		g, _ := errgroup.WithContext(t.Context())
		for i := range routines {
			g.Go(func() error {
				childTracker := parent.NewNestedMemoryConsumptionTracker(context.Background(), fmt.Sprintf("child %d", i))
				require.Equal(t, parent.maxEstimatedMemoryConsumptionBytes, childTracker.maxEstimatedMemoryConsumptionBytes)
				require.True(t, factory.IsTracking(parent))
				require.False(t, factory.IsTracking(childTracker))
				// do some work

				// child reports just our memory allocation
				require.NoError(t, childTracker.IncreaseMemoryConsumption(10, IngesterChunks))
				childTracker.DecreaseMemoryConsumption(1, IngesterChunks)
				require.Equal(t, uint64(9), childTracker.CurrentEstimatedMemoryConsumptionBytes())
				require.Equal(t, fmt.Sprintf("child %d", i), childTracker.queryDescription)
				require.GreaterOrEqual(t, parent.CurrentEstimatedMemoryConsumptionBytes(), uint64(9))

				// This is safe to call but has no effect - as the parent is still being tracked
				factory.Deregister(childTracker)
				require.True(t, factory.IsTracking(parent))
				require.False(t, factory.IsTracking(childTracker))

				// Idempotent
				factory.Deregister(childTracker)
				require.True(t, factory.IsTracking(parent))
				require.False(t, factory.IsTracking(childTracker))
				return nil
			})
		}
		require.NoError(t, g.Wait())

		require.Equal(t, uint64(routines*9), parent.CurrentEstimatedMemoryConsumptionBytes())
		require.Equal(t, "foo + bar", parent.queryDescription)
		require.True(t, factory.IsTracking(parent))

		factory.Deregister(parent)
		require.False(t, factory.IsTracking(parent))

		// idempotent
		factory.Deregister(parent)
		require.False(t, factory.IsTracking(parent))
	})

	t.Run("nested managed trackers with label increases - no memory limits exceeded", func(t *testing.T) {
		parent := factory.NewMemoryConsumptionTracker(context.Background(), 1000, "foo + bar")
		require.True(t, factory.IsTracking(parent))

		sizeAllLabels := labels.FromStrings("key", "value", "key2", "value2").ByteSize()
		sizeSomeLabels := labels.FromStrings("key", "value").ByteSize()

		routines := 5
		g, _ := errgroup.WithContext(t.Context())
		children := make([]*MemoryConsumptionTracker, routines)
		for i := range routines {
			g.Go(func() error {
				childTracker := parent.NewNestedMemoryConsumptionTracker(context.Background(), fmt.Sprintf("child %d", i))
				children[i] = childTracker
				// do some work
				require.NoError(t, childTracker.IncreaseMemoryConsumptionForLabels(labels.FromStrings("key", "value", "key2", "value2")))
				require.Equal(t, sizeAllLabels, childTracker.CurrentEstimatedMemoryConsumptionBytes())
				require.GreaterOrEqual(t, parent.CurrentEstimatedMemoryConsumptionBytes(), uint64(22))
				return nil
			})
		}
		require.NoError(t, g.Wait())
		require.Equal(t, uint64(routines)*sizeAllLabels, parent.CurrentEstimatedMemoryConsumptionBytes())

		for _, child := range children {
			child.DecreaseMemoryConsumptionForLabels(labels.FromStrings("key", "value"))
			require.Equal(t, sizeAllLabels-sizeSomeLabels, child.CurrentEstimatedMemoryConsumptionBytes())
			require.GreaterOrEqual(t, parent.CurrentEstimatedMemoryConsumptionBytes(), uint64(22))
		}

		require.Equal(t, uint64(routines)*(sizeAllLabels-sizeSomeLabels), parent.CurrentEstimatedMemoryConsumptionBytes())
		require.Equal(t, uint64(routines)*sizeAllLabels, parent.PeakEstimatedMemoryConsumptionBytes())

		factory.Deregister(parent)
		require.False(t, factory.IsTracking(parent))
	})

	// As above, but this case simulates the goroutines exceeding the memory consumption
	t.Run("nested managed trackers - with memory exceeded", func(t *testing.T) {
		parent := factory.NewMemoryConsumptionTracker(context.Background(), 5, "foo + bar")
		require.True(t, factory.IsTracking(parent))

		routines := 5
		g, _ := errgroup.WithContext(t.Context())
		for range routines {
			g.Go(func() error {
				childTracker := parent.NewNestedMemoryConsumptionTracker(context.Background(), "child")
				// do some work
				require.Error(t, childTracker.IncreaseMemoryConsumption(10, IngesterChunks)) // this will exceed the allow memory consumption
				factory.Deregister(childTracker)
				require.True(t, factory.IsTracking(parent))
				require.False(t, factory.IsTracking(childTracker))
				return nil
			})
		}
		require.NoError(t, g.Wait())

		require.Equal(t, uint64(0), parent.CurrentEstimatedMemoryConsumptionBytes())
		require.True(t, factory.IsTracking(parent))

		factory.Deregister(parent)
		require.False(t, factory.IsTracking(parent))
	})

	t.Run("panic when attempting to wrap a non manager tracker", func(t *testing.T) {
		tracker := NewMemoryConsumptionTracker(context.Background(), 5, nil, "foo + bar")
		require.False(t, factory.IsTracking(tracker))
		require.PanicsWithValue(t, "cannot nest a tracker not created via a InflightMemoryConsumptionTracker", func() { tracker.NewNestedMemoryConsumptionTracker(context.Background(), "child") })
	})

	t.Run("panic when attempting to wrap a nested tracker", func(t *testing.T) {
		tracker := factory.NewMemoryConsumptionTracker(context.Background(), 5, "foo + bar")
		require.True(t, factory.IsTracking(tracker))
		childTracker := tracker.NewNestedMemoryConsumptionTracker(context.Background(), "child")

		require.PanicsWithValue(t, "cannot nest a tracker not created via a InflightMemoryConsumptionTracker", func() { childTracker.NewNestedMemoryConsumptionTracker(context.Background(), "child") })
	})
}

func TestInflightMemoryConsumptionTracker_MaxAge(t *testing.T) {
	const maxAgeMetric = "cortex_querier_inflight_query_max_age_seconds"

	// fakeClock returns a controllable time source. Reading it never advances it; tests
	// mutate the underlying time directly to simulate the passage of time.
	type fakeClock struct {
		t time.Time
	}

	newTracker := func(c *fakeClock) *InflightMemoryConsumptionTracker {
		reg := prometheus.NewPedanticRegistry()
		tt := NewInflightMemoryConsumptionTracker(reg, nil)
		tt.now = func() time.Time { return c.t }
		return tt
	}

	t.Run("no in-flight queries emits zero", func(t *testing.T) {
		clock := &fakeClock{t: time.Unix(1_000_000, 0)}
		tt := newTracker(clock)

		reg := prometheus.NewPedanticRegistry()
		reg.MustRegister(tt)

		expected := `
			# HELP cortex_querier_inflight_query_max_age_seconds Age in seconds of the oldest in-flight query memory consumption tracker. Zero when there are no in-flight queries.
			# TYPE cortex_querier_inflight_query_max_age_seconds gauge
			cortex_querier_inflight_query_max_age_seconds 0
		`
		require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), maxAgeMetric))
	})

	t.Run("single in-flight query reports its age", func(t *testing.T) {
		clock := &fakeClock{t: time.Unix(1_000_000, 0)}
		tt := newTracker(clock)

		reg := prometheus.NewPedanticRegistry()
		reg.MustRegister(tt)

		// Tracker is stamped with the clock's current time at registration.
		_ = tt.NewMemoryConsumptionTracker(context.Background(), 0, "query1")
		// Advance the clock by 30 seconds before collecting.
		clock.t = clock.t.Add(30 * time.Second)

		expected := `
			# HELP cortex_querier_inflight_query_max_age_seconds Age in seconds of the oldest in-flight query memory consumption tracker. Zero when there are no in-flight queries.
			# TYPE cortex_querier_inflight_query_max_age_seconds gauge
			cortex_querier_inflight_query_max_age_seconds 30
		`
		require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), maxAgeMetric))
	})

	t.Run("multiple in-flight queries report the oldest age", func(t *testing.T) {
		clock := &fakeClock{t: time.Unix(1_000_000, 0)}
		tt := newTracker(clock)

		reg := prometheus.NewPedanticRegistry()
		reg.MustRegister(tt)

		// Register three trackers at different points in time so the oldest is 90s old at collection.
		oldest := tt.NewMemoryConsumptionTracker(context.Background(), 0, "oldest")
		clock.t = clock.t.Add(30 * time.Second)
		_ = tt.NewMemoryConsumptionTracker(context.Background(), 0, "middle")
		clock.t = clock.t.Add(30 * time.Second)
		_ = tt.NewMemoryConsumptionTracker(context.Background(), 0, "newest")
		// Advance to the collection time: oldest is now 90s old, newest is 30s old.
		clock.t = clock.t.Add(30 * time.Second)

		expected := `
			# HELP cortex_querier_inflight_query_max_age_seconds Age in seconds of the oldest in-flight query memory consumption tracker. Zero when there are no in-flight queries.
			# TYPE cortex_querier_inflight_query_max_age_seconds gauge
			cortex_querier_inflight_query_max_age_seconds 90
		`
		require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), maxAgeMetric))

		// After deregistering the oldest, the next oldest (middle, 60s) should take over.
		tt.Deregister(oldest)
		expected = `
			# HELP cortex_querier_inflight_query_max_age_seconds Age in seconds of the oldest in-flight query memory consumption tracker. Zero when there are no in-flight queries.
			# TYPE cortex_querier_inflight_query_max_age_seconds gauge
			cortex_querier_inflight_query_max_age_seconds 60
		`
		require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), maxAgeMetric))
	})
}

func TestMemoryConsumptionTracker_NewSpeculativeTracker(t *testing.T) {
	t.Run("nil receiver returns nil", func(t *testing.T) {
		var tracker *MemoryConsumptionTracker
		require.Nil(t, tracker.NewSpeculativeTracker())
	})

	t.Run("shares accounting without recording rejections or latching state", func(t *testing.T) {
		reg, rejected := createRejectedMetric()
		tracker := NewMemoryConsumptionTracker(t.Context(), 100, rejected, "test query")
		spec := tracker.NewSpeculativeTracker()
		// Calling NewSpeculativeTracker on an already-speculative tracker returns itself.
		require.Same(t, spec, spec.NewSpeculativeTracker())

		require.NoError(t, spec.IncreaseMemoryConsumption(60, Labels))
		require.Equal(t, uint64(60), tracker.CurrentEstimatedMemoryConsumptionBytes())
		require.Equal(t, uint64(60), spec.CurrentEstimatedMemoryConsumptionBytes())
		require.Equal(t, uint64(60), spec.CurrentEstimatedMemoryConsumptionBytesBySource(Labels))

		// Exceeding the limit via the speculative view returns the limit error without
		// incrementing rejected_queries or latching haveRecordedRejection.
		require.Error(t, spec.IncreaseMemoryConsumption(50, Labels))
		assertRejectedQueriesCount(t, reg, 0)

		// Decreasing on the underlying tracker balances charges made through spec.
		tracker.DecreaseMemoryConsumption(60, Labels)
		require.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytes())
		require.Equal(t, uint64(60), spec.PeakEstimatedMemoryConsumptionBytes())

		// A subsequent real limit breach on the underlying tracker must still record the rejection once.
		require.Error(t, tracker.IncreaseMemoryConsumption(101, Labels))
		assertRejectedQueriesCount(t, reg, 1)
	})

	t.Run("nested tracker suppresses parent rejection metric too", func(t *testing.T) {
		reg, rejected := createRejectedMetric()
		factory := NewInflightMemoryConsumptionTracker(prometheus.NewPedanticRegistry(), rejected)
		parent := factory.NewMemoryConsumptionTracker(t.Context(), 100, "parent")
		defer factory.Deregister(parent)
		nested := parent.NewNestedMemoryConsumptionTracker(t.Context(), "nested")
		spec := nested.NewSpeculativeTracker()

		require.NoError(t, parent.IncreaseMemoryConsumption(80, FPointSlices))
		// Exceeding the shared parent budget through nested's speculative view must not increment rejected.
		require.Error(t, spec.IncreaseMemoryConsumption(30, Labels))
		assertRejectedQueriesCount(t, reg, 0)

		// Real breach on nested still records rejection on parent once.
		require.Error(t, nested.IncreaseMemoryConsumption(30, Labels))
		assertRejectedQueriesCount(t, reg, 1)
	})

	t.Run("nested tracker created from speculative parent preserves suppression", func(t *testing.T) {
		reg, rejected := createRejectedMetric()
		factory := NewInflightMemoryConsumptionTracker(prometheus.NewPedanticRegistry(), rejected)
		parent := factory.NewMemoryConsumptionTracker(t.Context(), 100, "parent")
		defer factory.Deregister(parent)

		specParent := parent.NewSpeculativeTracker()
		nestedFromSpec := specParent.NewNestedMemoryConsumptionTracker(t.Context(), "nested")

		require.NoError(t, nestedFromSpec.IncreaseMemoryConsumption(60, Labels))
		require.Equal(t, uint64(60), nestedFromSpec.CurrentEstimatedMemoryConsumptionBytes())
		require.Equal(t, uint64(60), parent.CurrentEstimatedMemoryConsumptionBytes())

		// Exceeding the shared parent budget through a nested tracker derived from a speculative
		// parent must keep rejection metrics suppressed without latching parent.haveRecordedRejection.
		require.Error(t, nestedFromSpec.IncreaseMemoryConsumption(50, Labels))
		assertRejectedQueriesCount(t, reg, 0)

		nestedFromSpec.DecreaseMemoryConsumption(60, Labels)
		require.Equal(t, uint64(0), parent.CurrentEstimatedMemoryConsumptionBytes())

		// A subsequent real breach on the parent must still record the rejection once.
		require.Error(t, parent.IncreaseMemoryConsumption(101, Labels))
		assertRejectedQueriesCount(t, reg, 1)
	})
}
