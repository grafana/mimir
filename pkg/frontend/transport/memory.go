// SPDX-License-Identifier: AGPL-3.0-only

package transport

import (
	"net/http"

	"github.com/grafana/dskit/middleware"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	apierror "github.com/grafana/mimir/pkg/api/error"
	"github.com/grafana/mimir/pkg/util/globalerror"
)

// NewMemoryLimitMiddleware rejects new requests while the process exceeds its memory threshold.
func NewMemoryLimitMiddleware(limiter interface{ LimitingReason() string }, reg prometheus.Registerer) middleware.Interface {
	rejected := promauto.With(reg).NewCounter(prometheus.CounterOpts{
		Name: "cortex_query_frontend_memory_rejected_requests_total",
		Help: "Number of query API requests rejected because the query-frontend exceeded its memory threshold.",
	})
	err := apierror.New(apierror.TypeTooManyRequests, globalerror.QueryFrontendMemoryUtilizationLimited.Message("the query-frontend rejected the request because its memory usage has reached the configured threshold. Please retry the request later"))

	return middleware.Func(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if limiter.LimitingReason() != "" {
				rejected.Inc()
				writeError(w, err)
				return
			}

			next.ServeHTTP(w, r)
		})
	})
}
