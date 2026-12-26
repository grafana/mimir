// SPDX-License-Identifier: AGPL-3.0-only

package ingesterquerytee

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
	synctest.Test(t, func(t *testing.T) {
		const capacity = 4096
		const window = time.Minute
		s := newReadSampler(capacity, window)
		_, ok := s.sample(time.Now())
		require.False(t, ok)

		for range capacity {
			s.record(sampledRead{method: "expired"})
		}
		time.Sleep(window + time.Second)
		_, ok = s.sample(time.Now())
		require.False(t, ok)

		s.record(sampledRead{method: "a"})
		for range 10 {
			read, ok := s.sample(time.Now())
			require.True(t, ok)
			require.Equal(t, "a", read.method)
		}

		time.Sleep(window)
		s.record(sampledRead{method: "b"})
		seen := map[string]bool{}
		for range 100 {
			read, ok := s.sample(time.Now())
			require.True(t, ok)
			seen[read.method] = true
		}
		require.Equal(t, map[string]bool{"a": true, "b": true}, seen)

		time.Sleep(time.Second)
		for range 10 {
			read, ok := s.sample(time.Now())
			require.True(t, ok)
			require.Equal(t, "b", read.method)
		}
		require.Equal(t, capacity+2, s.takeRecorded())
		require.Zero(t, s.takeRecorded())
	})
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
	for _, value := range []string{"NaN", "+Inf", "-1"} {
		_, err = parseCPUSeconds(bufio.NewScanner(strings.NewReader("process_cpu_seconds_total " + value)))
		require.EqualError(t, err, "process_cpu_seconds_total must be finite and nonnegative")
	}
}

type cpuScrapeTransport func(*http.Request) (*http.Response, error)

func (f cpuScrapeTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestAdaptiveReplayStartsFromTheMeasuredReadRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = time.Second
		cfg := testConfig()
		cfg.AdaptiveTargetCPU = 2
		cfg.AdaptiveInterval = interval
		cfg.AdaptiveWindow = 10 * interval
		cfg.AdaptiveSamples = 16
		cfg.AdaptiveMaxRate = 1000
		cfg.PrimaryMetricsURL = "http://primary/metrics"

		replay, _ := newAdaptiveReplay(&Proxy{cfg: cfg, logger: log.NewNopLogger()})
		scrapes := []struct {
			status int
			body   string
		}{
			{http.StatusServiceUnavailable, ""},
			{http.StatusOK, "process_cpu_seconds_total 100"},
			{http.StatusOK, "process_cpu_seconds_total 2"},
			{http.StatusServiceUnavailable, ""},
			{http.StatusOK, "process_cpu_seconds_total 6"},
		}
		replay.scraper.client.Transport = cpuScrapeTransport(func(_ *http.Request) (*http.Response, error) {
			next := scrapes[0]
			scrapes = scrapes[1:]
			return &http.Response{
				StatusCode: next.status,
				Status:     http.StatusText(next.status),
				Body:       io.NopCloser(strings.NewReader(next.body)),
			}, nil
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go replay.control(ctx)
		synctest.Wait()

		for _, reads := range []int{100, 100, 100, 12, 8} {
			for range reads {
				replay.sampler.record(sampledRead{})
			}
			time.Sleep(interval)
			synctest.Wait()
		}
		require.Equal(t, float64(2), testutil.ToFloat64(replay.cpu))
		require.Equal(t, float64(10), testutil.ToFloat64(replay.rate))
	})
}

func TestAdaptiveReplayReseedsAfterIdleWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = time.Second
		cfg := testConfig()
		cfg.AdaptiveTargetCPU = 2
		cfg.AdaptiveInterval = interval
		cfg.AdaptiveWindow = 2 * interval
		cfg.AdaptiveSamples = 16
		cfg.AdaptiveMaxRate = 1000
		cfg.PrimaryMetricsURL = "http://primary/metrics"

		replay, _ := newAdaptiveReplay(&Proxy{cfg: cfg, logger: log.NewNopLogger()})
		replay.scraper.client.Transport = cpuScrapeTransport(func(_ *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader("process_cpu_seconds_total 0")),
			}, nil
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go replay.control(ctx)
		synctest.Wait()

		time.Sleep(interval)
		synctest.Wait()
		for range 100 {
			replay.sampler.record(sampledRead{})
		}
		time.Sleep(interval)
		synctest.Wait()
		require.Greater(t, testutil.ToFloat64(replay.rate), float64(100))

		time.Sleep(10 * interval)
		synctest.Wait()
		require.Zero(t, testutil.ToFloat64(replay.rate))
		require.Zero(t, replay.limiter.Limit())
		require.Zero(t, replay.limiter.Burst())

		replay.sampler.record(sampledRead{})
		time.Sleep(interval)
		synctest.Wait()
		require.InDelta(t, nextReplayRate(1, 0, cfg.AdaptiveTargetCPU, 1, cfg.AdaptiveMaxRate), testutil.ToFloat64(replay.rate), 1e-9)
	})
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
