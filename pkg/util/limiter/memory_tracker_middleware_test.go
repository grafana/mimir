// SPDX-License-Identifier: AGPL-3.0-only

package limiter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

type staticMemoryLimitProvider struct {
	limit uint64
	err   error
}

func (p staticMemoryLimitProvider) GetMaxEstimatedMemoryConsumptionPerQuery(context.Context) (uint64, error) {
	return p.limit, p.err
}

func TestMemoryTrackerMiddleware(t *testing.T) {
	const (
		route = "series"
		limit = 100
	)

	errLimits := errors.New("no tenant ID in context")

	tests := map[string]struct {
		mode               string
		limits             staticMemoryLimitProvider
		retainSeriesLabels bool
		consumeBytes       uint64

		expectedStatus          int
		expectedBody            string
		expectHandlerCalled     bool
		expectManagedTracker    bool
		expectedPeakObserved    bool
		expectedPeakBytes       uint64
		expectedRejected        float64
		expectedDryRunExceeded  float64
		expectRetainSeriesLabel bool
	}{
		"disabled: should not limit and should not report the request": {
			mode:                    MemoryLimitModeDisabled,
			limits:                  staticMemoryLimitProvider{limit: limit},
			retainSeriesLabels:      true,
			consumeBytes:            limit * 10,
			expectedStatus:          http.StatusOK,
			expectHandlerCalled:     true,
			expectRetainSeriesLabel: true,
		},
		"dry-run: should observe the peak for a request under the limit": {
			mode:                 MemoryLimitModeDryRun,
			limits:               staticMemoryLimitProvider{limit: limit},
			consumeBytes:         limit / 2,
			expectedStatus:       http.StatusOK,
			expectHandlerCalled:  true,
			expectManagedTracker: true,
			expectedPeakObserved: true,
			expectedPeakBytes:    limit / 2,
		},
		"dry-run: should count but not reject a request over the limit": {
			mode:                   MemoryLimitModeDryRun,
			limits:                 staticMemoryLimitProvider{limit: limit},
			consumeBytes:           limit * 10,
			expectedStatus:         http.StatusOK,
			expectHandlerCalled:    true,
			expectManagedTracker:   true,
			expectedPeakObserved:   true,
			expectedPeakBytes:      limit * 10,
			expectedDryRunExceeded: 1,
		},
		"dry-run: should not count a request when the tenant has no limit": {
			mode:                 MemoryLimitModeDryRun,
			limits:               staticMemoryLimitProvider{limit: 0},
			consumeBytes:         limit * 10,
			expectedStatus:       http.StatusOK,
			expectHandlerCalled:  true,
			expectManagedTracker: true,
			expectedPeakObserved: true,
			expectedPeakBytes:    limit * 10,
		},
		"enabled: should allow a request under the limit": {
			mode:                    MemoryLimitModeEnabled,
			limits:                  staticMemoryLimitProvider{limit: limit},
			retainSeriesLabels:      true,
			consumeBytes:            limit / 2,
			expectedStatus:          http.StatusOK,
			expectHandlerCalled:     true,
			expectManagedTracker:    true,
			expectedPeakObserved:    true,
			expectedPeakBytes:       limit / 2,
			expectRetainSeriesLabel: true,
		},
		"enabled: should reject a request over the limit": {
			mode:                 MemoryLimitModeEnabled,
			limits:               staticMemoryLimitProvider{limit: limit},
			consumeBytes:         limit * 10,
			expectedStatus:       http.StatusUnprocessableEntity,
			expectedBody:         NewMaxEstimatedMemoryConsumptionPerQueryLimitError(limit).Error() + "\n",
			expectHandlerCalled:  true,
			expectManagedTracker: true,
			expectedPeakObserved: true,
			expectedPeakBytes:    0,
			expectedRejected:     1,
		},
		"enabled: should allow any request when the tenant has no limit": {
			mode:                 MemoryLimitModeEnabled,
			limits:               staticMemoryLimitProvider{limit: 0},
			consumeBytes:         limit * 10,
			expectedStatus:       http.StatusOK,
			expectHandlerCalled:  true,
			expectManagedTracker: true,
			expectedPeakObserved: true,
			expectedPeakBytes:    limit * 10,
		},
		"enabled: should fail the request when the limit can't be read": {
			mode:           MemoryLimitModeEnabled,
			limits:         staticMemoryLimitProvider{err: errLimits},
			expectedStatus: http.StatusBadRequest,
			expectedBody:   errLimits.Error() + "\n",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			rejected := promauto.With(reg).NewCounter(prometheus.CounterOpts{Name: "test_rejected_total"})
			factory := NewInflightMemoryConsumptionTracker(nil, rejected)
			metrics := NewMemoryTrackerMiddlewareMetrics(reg)
			middleware := NewMemoryTrackerMiddleware(tc.mode, route, tc.retainSeriesLabels, factory, tc.limits, metrics, log.NewNopLogger())

			var (
				handlerCalled       bool
				tracker             *MemoryConsumptionTracker
				managedDuringServe  bool
				retainSeriesLabels  bool
				handlerTrackerError error
			)
			next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				handlerCalled = true
				tracker, handlerTrackerError = MemoryConsumptionTrackerFromContext(r.Context())
				if handlerTrackerError != nil {
					http.Error(w, handlerTrackerError.Error(), http.StatusInternalServerError)
					return
				}
				managedDuringServe = factory.IsTracking(tracker)
				retainSeriesLabels = CallerRetainsSeriesLabels(r.Context())

				if err := tracker.IncreaseMemoryConsumption(tc.consumeBytes, Labels); err != nil {
					http.Error(w, err.Error(), http.StatusUnprocessableEntity)
					return
				}
				w.WriteHeader(http.StatusOK)
			})

			recorder := httptest.NewRecorder()
			middleware.Wrap(next).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/v1/series", nil))

			require.Equal(t, tc.expectedStatus, recorder.Code)
			if tc.expectedBody != "" {
				require.Equal(t, tc.expectedBody, recorder.Body.String())
			}
			require.Equal(t, tc.expectHandlerCalled, handlerCalled)
			require.NoError(t, handlerTrackerError)

			if tc.expectHandlerCalled {
				require.Equal(t, tc.expectManagedTracker, managedDuringServe)
				require.Equal(t, tc.expectRetainSeriesLabel, retainSeriesLabels)
				require.False(t, factory.IsTracking(tracker), "the tracker must be deregistered when the request completes")
			}

			require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expectedMemoryTrackerMiddlewareMetrics(route, tc.expectedRejected, tc.expectedDryRunExceeded, tc.expectedPeakObserved, tc.expectedPeakBytes))))
		})
	}
}

// expectedMemoryTrackerMiddlewareMetrics returns the metrics exposition expected after a single request.
// The classic buckets are fixed, so all test values fall in every bucket.
func expectedMemoryTrackerMiddlewareMetrics(route string, rejected, dryRunExceeded float64, peakObserved bool, peakBytes uint64) string {
	out := fmt.Sprintf(`
		# HELP test_rejected_total
		# TYPE test_rejected_total counter
		test_rejected_total %v
`, rejected)

	if dryRunExceeded > 0 {
		out += fmt.Sprintf(`
		# HELP cortex_querier_request_dry_run_memory_consumption_limit_exceeded_total Number of requests that exceeded the memory consumption limit in dry-run mode, and would have been rejected if the limit was enforced.
		# TYPE cortex_querier_request_dry_run_memory_consumption_limit_exceeded_total counter
		cortex_querier_request_dry_run_memory_consumption_limit_exceeded_total{route="%s"} %v
`, route, dryRunExceeded)
	}

	if peakObserved {
		out += `
		# HELP cortex_querier_request_estimated_peak_memory_consumption_bytes Estimated peak memory consumption of each request that is not run by Mimir's query engine (in bytes). Only recorded when the memory consumption limit for the route is not disabled. A rejected request records its peak before the allocation that exceeded the limit, so the value can be below the limit.
		# TYPE cortex_querier_request_estimated_peak_memory_consumption_bytes histogram
`
		for _, le := range []string{"1.048576e+06", "4.194304e+06", "1.6777216e+07", "6.7108864e+07", "2.68435456e+08", "1.073741824e+09", "4.294967296e+09", "1.7179869184e+10", "+Inf"} {
			out += fmt.Sprintf("\t\tcortex_querier_request_estimated_peak_memory_consumption_bytes_bucket{route=%q,le=%q} 1\n", route, le)
		}
		out += fmt.Sprintf(`		cortex_querier_request_estimated_peak_memory_consumption_bytes_sum{route="%s"} %d
		cortex_querier_request_estimated_peak_memory_consumption_bytes_count{route="%s"} 1
`, route, peakBytes, route)
	}

	return out
}
