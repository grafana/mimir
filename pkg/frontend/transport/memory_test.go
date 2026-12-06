// SPDX-License-Identifier: AGPL-3.0-only

package transport

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
)

type testMemoryLimiter struct {
	reason atomic.String
}

func (l *testMemoryLimiter) LimitingReason() string {
	return l.reason.Load()
}

type unreadRequestBody struct{}

func (unreadRequestBody) Read([]byte) (int, error) {
	panic("rejected requests must not read the body")
}

func TestMemoryLimitedHandler(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	lim := &testMemoryLimiter{}
	called := 0
	h := NewMemoryLimitMiddleware(lim, reg).Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called++
		w.WriteHeader(http.StatusNoContent)
	}))

	r := httptest.NewRequest(http.MethodPost, "/api/v1/query", unreadRequestBody{})
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	require.Equal(t, http.StatusNoContent, w.Code)
	require.Equal(t, 1, called)

	lim.reason.Store("memory")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	require.Equal(t, "application/json", w.Header().Get("Content-Type"))
	require.JSONEq(t, `{"status":"error","errorType":"too_many_requests","error":"the query-frontend rejected the request because its memory usage has reached the configured threshold. Please retry the request later (err-mimir-query-frontend-memory-utilization-limited)"}`, w.Body.String())
	require.Equal(t, 1, called)

	lim.reason.Store("")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	require.Equal(t, http.StatusNoContent, w.Code)
	require.Equal(t, 2, called)
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP cortex_query_frontend_memory_rejected_requests_total Number of query API requests rejected because the query-frontend exceeded its memory threshold.
# TYPE cortex_query_frontend_memory_rejected_requests_total counter
cortex_query_frontend_memory_rejected_requests_total 1
`), "cortex_query_frontend_memory_rejected_requests_total"))
}

func TestMemoryLimitedHandler_PreservesInflightRequests(t *testing.T) {
	lim := &testMemoryLimiter{}
	started := make(chan struct{})
	finish := make(chan struct{})
	var finishOnce sync.Once
	release := func() { finishOnce.Do(func() { close(finish) }) }
	var wg sync.WaitGroup
	h := NewMemoryLimitMiddleware(lim, prometheus.NewPedanticRegistry()).Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-finish
		if r.Context().Err() != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))

	accepted := httptest.NewRecorder()
	wg.Go(func() {
		h.ServeHTTP(accepted, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/query", nil))
	})
	t.Cleanup(func() {
		release()
		wg.Wait()
	})
	<-started
	lim.reason.Store("memory")

	var rejected sync.WaitGroup
	for range 20 {
		rejected.Go(func() {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/query", nil))
			if w.Code != http.StatusTooManyRequests {
				t.Errorf("expected 429, got %d", w.Code)
			}
		})
	}
	rejected.Wait()
	release()
	wg.Wait()
	require.Equal(t, http.StatusNoContent, accepted.Code)
}
