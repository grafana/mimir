// SPDX-License-Identifier: AGPL-3.0-only

package limiter

import (
	"context"
	"net/http"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	util_log "github.com/grafana/mimir/pkg/util/log"
)

// Supported modes for MemoryTrackerMiddleware.
const (
	// MemoryLimitModeDisabled tracks memory with an unlimited tracker that is not reported in metrics.
	MemoryLimitModeDisabled = "disabled"
	// MemoryLimitModeDryRun tracks memory and reports requests that exceed the limit, but doesn't reject them.
	MemoryLimitModeDryRun = "dry-run"
	// MemoryLimitModeEnabled rejects requests that exceed the limit.
	MemoryLimitModeEnabled = "enabled"
)

// MemoryLimitModes lists all supported modes for MemoryTrackerMiddleware.
var MemoryLimitModes = []string{MemoryLimitModeDisabled, MemoryLimitModeDryRun, MemoryLimitModeEnabled}

// MaxEstimatedMemoryConsumptionPerQueryProvider returns the memory consumption limit for the tenant(s) in the context.
type MaxEstimatedMemoryConsumptionPerQueryProvider interface {
	// GetMaxEstimatedMemoryConsumptionPerQuery returns the maximum estimated memory a request can consume in bytes, or 0 to disable the limit.
	GetMaxEstimatedMemoryConsumptionPerQuery(ctx context.Context) (uint64, error)
}

// MemoryTrackerMiddlewareMetrics holds the metrics shared by all MemoryTrackerMiddleware instances.
type MemoryTrackerMiddlewareMetrics struct {
	estimatedPeakMemoryConsumption *prometheus.HistogramVec
	dryRunLimitExceeded            *prometheus.CounterVec
}

// NewMemoryTrackerMiddlewareMetrics creates and registers the metrics for MemoryTrackerMiddleware.
func NewMemoryTrackerMiddlewareMetrics(reg prometheus.Registerer) *MemoryTrackerMiddlewareMetrics {
	return &MemoryTrackerMiddlewareMetrics{
		estimatedPeakMemoryConsumption: promauto.With(reg).NewHistogramVec(prometheus.HistogramOpts{
			Name: "cortex_querier_request_estimated_peak_memory_consumption_bytes",
			Help: "Estimated peak memory consumption of each request that is not run by Mimir's query engine (in bytes). Only recorded when the memory consumption limit for the route is not disabled. A rejected request records its peak before the allocation that exceeded the limit, so the value can be below the limit.",
			// Classic buckets from 1MiB to 16GiB, so the distribution is usable without native histograms.
			Buckets:                         prometheus.ExponentialBuckets(1<<20, 4, 8),
			NativeHistogramBucketFactor:     1.1,
			NativeHistogramMaxBucketNumber:  100,
			NativeHistogramMinResetDuration: 1 * time.Hour,
		}, []string{"route"}),
		dryRunLimitExceeded: promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
			Name: "cortex_querier_request_dry_run_memory_consumption_limit_exceeded_total",
			Help: "Number of requests that exceeded the memory consumption limit in dry-run mode, and would have been rejected if the limit was enforced.",
		}, []string{"route"}),
	}
}

// MemoryTrackerMiddleware adds a MemoryConsumptionTracker to the request context for endpoints that aren't run by
// Mimir's query engine, such as /api/v1/series and /api/v1/read, so their memory consumption can be limited and observed.
type MemoryTrackerMiddleware struct {
	mode               string
	route              string
	retainSeriesLabels bool
	factory            *InflightMemoryConsumptionTracker
	limits             MaxEstimatedMemoryConsumptionPerQueryProvider
	metrics            *MemoryTrackerMiddlewareMetrics
	logger             log.Logger
}

// NewMemoryTrackerMiddleware creates a MemoryTrackerMiddleware.
// route is used as the metrics label. Set retainSeriesLabels when the handler keeps every series' labels until it writes the response.
func NewMemoryTrackerMiddleware(
	mode string,
	route string,
	retainSeriesLabels bool,
	factory *InflightMemoryConsumptionTracker,
	limits MaxEstimatedMemoryConsumptionPerQueryProvider,
	metrics *MemoryTrackerMiddlewareMetrics,
	logger log.Logger,
) MemoryTrackerMiddleware {
	return MemoryTrackerMiddleware{
		mode:               mode,
		route:              route,
		retainSeriesLabels: retainSeriesLabels,
		factory:            factory,
		limits:             limits,
		metrics:            metrics,
		logger:             logger,
	}
}

// Wrap implements middleware.Interface.
func (m MemoryTrackerMiddleware) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if m.retainSeriesLabels {
			ctx = ContextWithCallerRetainsSeriesLabels(ctx)
		}

		if m.mode == MemoryLimitModeDisabled {
			next.ServeHTTP(w, r.WithContext(ContextWithNewUnlimitedMemoryConsumptionTracker(ctx)))
			return
		}

		limit, err := m.limits.GetMaxEstimatedMemoryConsumptionPerQuery(ctx)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		// In dry-run mode the tracker must not reject anything, so it gets no limit and we compare its peak with the limit afterwards.
		enforcedLimit := uint64(0)
		if m.mode == MemoryLimitModeEnabled {
			enforcedLimit = limit
		}

		// A managed tracker includes this request in the querier's in-flight memory metrics,
		// and increments the shared rejected queries counter when the limit is reached.
		tracker := m.factory.NewMemoryConsumptionTracker(ctx, enforcedLimit, r.Method+" "+r.URL.Path)
		defer m.factory.Deregister(tracker)

		next.ServeHTTP(w, r.WithContext(AddMemoryTrackerToContext(ctx, tracker)))

		peak := tracker.PeakEstimatedMemoryConsumptionBytes()
		m.metrics.estimatedPeakMemoryConsumption.WithLabelValues(m.route).Observe(float64(peak))

		if m.mode == MemoryLimitModeDryRun && limit > 0 && peak > limit {
			m.metrics.dryRunLimitExceeded.WithLabelValues(m.route).Inc()
			level.Warn(util_log.WithContext(ctx, m.logger)).Log(
				"msg", "request exceeded the max estimated memory consumption limit and would have been rejected if the limit was enforced",
				"route", m.route,
				"estimated_peak_memory_consumption_bytes", peak,
				"limit_bytes", limit,
			)
		}
	})
}
