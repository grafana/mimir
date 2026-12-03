// SPDX-License-Identifier: AGPL-3.0-only

package transport

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

func TestHandler_MemoryTracking(t *testing.T) {
	for _, tc := range []struct {
		name            string
		downstreamErr   error
		responseReadErr error
		status          int
	}{
		{name: "successful query", status: http.StatusOK},
		{name: "downstream error response", status: http.StatusBadRequest},
		{name: "canceled query", downstreamErr: context.Canceled, status: StatusClientClosedRequest},
		{name: "timed out query", downstreamErr: context.DeadlineExceeded, status: http.StatusGatewayTimeout},
		{name: "response write failure", responseReadErr: io.ErrUnexpectedEOF, status: http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger := &testLogger{}
			reg := prometheus.NewPedanticRegistry()
			var events []string
			rt := roundTripperFunc(func(*http.Request) (*http.Response, error) {
				events = append(events, "execute")
				if tc.downstreamErr != nil {
					return nil, tc.downstreamErr
				}

				var responseBody io.Reader = strings.NewReader("{}")
				if tc.responseReadErr != nil {
					responseBody = &errorReader{err: tc.responseReadErr}
				}

				return &http.Response{
					StatusCode: tc.status,
					Body: &memoryStatsTestBody{
						Reader:  responseBody,
						onRead:  func() { events = append(events, "write response") },
						onClose: func() { events = append(events, "close response") },
					},
				}, nil
			})

			h := NewHandler(HandlerConfig{QueryStatsEnabled: true, QueryStatsMemoryTrackingEnabled: true}, rt, logger, reg)
			defer h.Stop()

			// Use distinct snapshots to verify both their order and the values in logs and metrics.
			snapshots := []processMemorySnapshot{{heapBytes: 123, runtimeBytes: 456}, {heapBytes: 789, runtimeBytes: 1024}}
			h.readMemorySnapshot = func() processMemorySnapshot {
				events = append(events, "sample")
				require.NotEmpty(t, snapshots)
				snapshot := snapshots[0]
				snapshots = snapshots[1:]
				return snapshot
			}

			req := httptest.NewRequestWithContext(user.InjectOrgID(t.Context(), "test-tenant"), http.MethodPost, "/api/v1/query", &memoryStatsTestBody{
				Reader: strings.NewReader("query=vector(1)"),
				onRead: func() { events = append(events, "parse request") },
			})
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			w := httptest.NewRecorder()

			if tc.responseReadErr != nil {
				require.PanicsWithValue(t, http.ErrAbortHandler, func() { h.ServeHTTP(w, req) })
			} else {
				h.ServeHTTP(w, req)
			}

			require.Equal(t, tc.status, w.Code)
			require.Empty(t, snapshots)
			wantEvents := []string{"sample", "parse request", "execute"}
			if tc.downstreamErr == nil {
				wantEvents = append(wantEvents, "write response", "sample", "close response")
			} else {
				wantEvents = append(wantEvents, "sample")
			}
			require.Equal(t, wantEvents, events)

			fields := logger.logMessages[0]
			require.Equal(t, "query stats", fields["msg"])
			require.Equal(t, uint64(123), fields["process_go_heap_bytes_before"])
			require.Equal(t, uint64(789), fields["process_go_heap_bytes_after"])
			require.Equal(t, uint64(456), fields["process_go_runtime_bytes_before"])
			require.Equal(t, uint64(1024), fields["process_go_runtime_bytes_after"])

			for _, tc := range []struct {
				histogram prometheus.Observer
				wantSum   float64
			}{
				{h.processHeapBytes.WithLabelValues("before"), 123},
				{h.processHeapBytes.WithLabelValues("after"), 789},
				{h.processRuntimeBytes.WithLabelValues("before"), 456},
				{h.processRuntimeBytes.WithLabelValues("after"), 1024},
			} {
				metric := &dto.Metric{}
				require.NoError(t, tc.histogram.(prometheus.Metric).Write(metric))
				require.Equal(t, uint64(1), metric.GetHistogram().GetSampleCount())
				require.Equal(t, tc.wantSum, metric.GetHistogram().GetSampleSum())
			}
		})
	}
}

// Record only the first read, since parsers and encoders may call Read repeatedly.
type memoryStatsTestBody struct {
	io.Reader
	onRead  func()
	onClose func()
}

func (b *memoryStatsTestBody) Read(p []byte) (int, error) {
	if b.onRead != nil {
		b.onRead()
		b.onRead = nil
	}
	return b.Reader.Read(p)
}

func (b *memoryStatsTestBody) Close() error {
	if b.onClose != nil {
		b.onClose()
	}
	return nil
}

func TestHandler_MemoryTrackingDisabledByDefault(t *testing.T) {
	var cfg HandlerConfig
	flagext.DefaultValues(&cfg)
	require.False(t, cfg.QueryStatsMemoryTrackingEnabled)

	logger := &testLogger{}
	reg := prometheus.NewPedanticRegistry()
	h := NewHandler(cfg, roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	}), logger, reg)
	defer h.Stop()
	require.Nil(t, h.readMemorySnapshot)

	req := httptest.NewRequestWithContext(user.InjectOrgID(t.Context(), "test-tenant"), http.MethodGet, "/api/v1/query?query=vector(1)", nil)
	h.ServeHTTP(httptest.NewRecorder(), req)
	for key := range logger.logMessages[0] {
		require.NotContains(t, key, "process_go_")
	}

	families, err := reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		require.NotContains(t, family.GetName(), "process_go_")
	}
}

func TestHandler_MemoryTrackingRequiresQueryStats(t *testing.T) {
	cfg := HandlerConfig{QueryStatsMemoryTrackingEnabled: true}
	require.EqualError(t, cfg.Validate(), "-query-frontend.query-stats-memory-tracking-enabled requires -query-frontend.query-stats-enabled")

	cfg.QueryStatsEnabled = true
	require.NoError(t, cfg.Validate())
}

func TestHandler_MemoryTrackingConcurrentQueries(t *testing.T) {
	const requests = 16
	reg := prometheus.NewPedanticRegistry()
	rt := &blockingRoundTripper{started: make(chan struct{}, requests), release: make(chan struct{})}
	logger := &testLogger{}
	h := NewHandler(HandlerConfig{QueryStatsEnabled: true, QueryStatsMemoryTrackingEnabled: true}, rt, log.NewSyncLogger(logger), reg)
	defer h.Stop()
	var release sync.Once
	defer release.Do(func() { close(rt.release) })

	wait := startConcurrentQueries(t, h, rt, "test-tenant", requests)

	// Requests still in flight contribute a before sample even without a completion log.
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if strings.HasPrefix(family.GetName(), "cortex_query_frontend_process_go_") {
			require.Len(t, family.Metric, 1)
			require.Equal(t, "before", family.Metric[0].Label[0].GetValue())
			require.Equal(t, uint64(requests), family.Metric[0].GetHistogram().GetSampleCount())
		}
	}

	release.Do(func() { close(rt.release) })
	wait()

	// Exercise the real runtime sampler concurrently. Every completed request gets both snapshots.
	require.Len(t, logger.logMessages, requests)
	for _, fields := range logger.logMessages {
		for _, phase := range []string{"before", "after"} {
			heap := fields["process_go_heap_bytes_"+phase].(uint64)
			runtime := fields["process_go_runtime_bytes_"+phase].(uint64)
			require.Positive(t, heap)
			require.GreaterOrEqual(t, runtime, heap)
		}
	}

	families, err = reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if !strings.HasPrefix(family.GetName(), "cortex_query_frontend_process_go_") {
			continue
		}
		require.Len(t, family.Metric, 2)
		for _, metric := range family.Metric {
			require.Len(t, metric.Label, 1, "process memory must not have tenant or query labels")
			require.Equal(t, "phase", metric.Label[0].GetName())
			require.Equal(t, uint64(requests), metric.GetHistogram().GetSampleCount())
		}
	}
}

func BenchmarkReadProcessMemorySnapshot(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		readProcessMemorySnapshot()
	}
}
