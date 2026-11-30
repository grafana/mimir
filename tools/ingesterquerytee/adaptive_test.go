// SPDX-License-Identifier: AGPL-3.0-only

package ingesterquerytee

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/ingester/client"
)

func TestNextReplayRate(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		current, cpu, target float64
		check                func(t *testing.T, next float64)
	}{
		{"below target grows", 100, 1, 2, func(t *testing.T, next float64) { require.Greater(t, next, 100.0) }},
		{"above target shrinks", 100, 3, 2, func(t *testing.T, next float64) { require.Less(t, next, 100.0) }},
		{"at target holds", 100, 2, 2, func(t *testing.T, next float64) { require.Equal(t, 100.0, next) }},
		{"idle at most doubles", 100, 0, 2, func(t *testing.T, next float64) { require.LessOrEqual(t, next, 200.0) }},
		{"overloaded at least halves", 100, 100, 2, func(t *testing.T, next float64) { require.GreaterOrEqual(t, next, 50.0) }},
		{"grows from nothing", 0, 0, 2, func(t *testing.T, next float64) { require.Greater(t, next, 1.0) }},
		{"never above the max", 900, 0, 2, func(t *testing.T, next float64) { require.Equal(t, 1000.0, next) }},
		{"never below the min", 1, 100, 2, func(t *testing.T, next float64) { require.Equal(t, 1.0, next) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.check(t, nextReplayRate(tc.current, tc.cpu, tc.target, 1, 1000))
		})
	}
}

func TestReadSamplerKeepsTheLatestReadsOfTheWindow(t *testing.T) {
	s := newReadSampler(2, time.Minute)
	now := time.Now()
	s.record(sampledRead{method: "old", at: now.Add(-time.Hour)})
	for range 10 {
		_, ok := s.sample(now)
		require.False(t, ok)
	}
	s.record(sampledRead{method: "a", at: now})
	s.record(sampledRead{method: "b", at: now})
	seen := map[string]bool{}
	for range 100 {
		read, ok := s.sample(now)
		require.True(t, ok)
		seen[read.method] = true
	}
	require.Equal(t, map[string]bool{"a": true, "b": true}, seen)
	require.Equal(t, 3, s.takeRecorded())
	require.Zero(t, s.takeRecorded())
}

func TestParseCPUSeconds(t *testing.T) {
	text := strings.Join([]string{
		"# HELP process_cpu_seconds_total Total user and system CPU time spent in seconds.",
		"# TYPE process_cpu_seconds_total counter",
		`process_cpu_seconds_total_other{a="b"} 1`,
		"process_cpu_seconds_total 1234.5 1700000000000",
		"process_cpu_seconds_total 1",
	}, "\n")
	seconds, err := parseCPUSeconds(bufio.NewScanner(strings.NewReader(text)))
	require.NoError(t, err)
	require.Equal(t, 1234.5, seconds)
	_, err = parseCPUSeconds(bufio.NewScanner(strings.NewReader("go_goroutines 1\n")))
	require.EqualError(t, err, "process_cpu_seconds_total not found")
}

func TestAdaptiveReplayLoadsBackendsBelowTheTarget(t *testing.T) {
	var cpuSeconds atomic.Int64
	metrics := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// An idle primary: its CPU stays far below the target.
		_, err := fmt.Fprintf(w, "process_cpu_seconds_total %d\n", cpuSeconds.Add(1))
		// Not require: the handler runs outside the test's goroutine.
		assert.NoError(t, err)
	}))
	t.Cleanup(metrics.Close)

	var primaryCalls, shadowCalls atomic.Int64
	primary := &testIngester{labelNames: func(_ context.Context, _ *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
		primaryCalls.Add(1)
		return &client.LabelNamesResponse{LabelNames: []string{"a"}}, nil
	}}
	shadow := &testIngester{labelNames: func(_ context.Context, _ *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
		shadowCalls.Add(1)
		return &client.LabelNamesResponse{LabelNames: []string{"a"}}, nil
	}}
	cfg := testConfig()
	cfg.SampleRate = 0
	cfg.AdaptiveTargetCPU = 1000
	cfg.PrimaryMetricsURL = metrics.URL
	cfg.AdaptiveInterval = 20 * time.Millisecond
	cfg.AdaptiveWindow = time.Minute
	cfg.AdaptiveSamples = 16
	cfg.AdaptiveMaxRate = 1000
	cfg.AdaptiveMaxInFlight = 16
	p, cli := testProxyWithLogger(t, primary, shadow, cfg, log.NewNopLogger())
	_, err := cli.LabelNames(t.Context(), &client.LabelNamesRequest{})
	require.NoError(t, err)

	// Replays reach both backends equally, on top of the read and its mirror.
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(p.copies.WithLabelValues("LabelNames", "primary", "success")) >= 10 &&
			testutil.ToFloat64(p.copies.WithLabelValues("LabelNames", "shadow", "success")) >= 10
	}, 10*time.Second, 10*time.Millisecond)
	require.Greater(t, primaryCalls.Load(), int64(10))
	require.Greater(t, shadowCalls.Load(), int64(10))
	require.Greater(t, testutil.ToFloat64(p.adaptive.rate), 1.0)
}

func TestAdaptiveReplayConfig(t *testing.T) {
	cfg := testConfig()
	cfg.AdaptiveTargetCPU = 2
	require.EqualError(t, cfg.Validate(), "amplification-target-cpu requires primary-metrics-url")
	cfg.PrimaryMetricsURL = "http://primary/metrics"
	cfg.Amplification = 2
	require.EqualError(t, cfg.Validate(), "amplification-target-cpu replaces amplification, which must be 1")
}
