// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/ingester/client"
)

func TestComparisonFraction(t *testing.T) {
	cfg := config{compareFraction: -1}
	require.Equal(t, 1.0, cfg.comparisonFraction())
	cfg.external = "/shared"
	require.Equal(t, 0.1, cfg.comparisonFraction())
	cfg.readCases = "all"
	require.Equal(t, 1.0, cfg.comparisonFraction())
	cfg.compareFraction = 0.25
	require.Equal(t, 0.25, cfg.comparisonFraction())
	cfg.compareFraction = 0
	require.Zero(t, cfg.comparisonFraction())
}

func TestSelectCases(t *testing.T) {
	cfg := config{caseDuration: time.Second, queryScale: 1}
	mixed, err := selectCases(cfg)
	require.NoError(t, err)
	require.Nil(t, mixed)
	cfg.readCases = "all"
	all, err := selectCases(cfg)
	require.NoError(t, err)
	require.Equal(t, readCases, all)
	cfg.readCases = "QueryStream/small,ActiveSeries,ActiveSeries/metric"
	got, err := selectCases(cfg)
	require.NoError(t, err)
	require.Equal(t, []string{"QueryStream/small", "ActiveSeries/metric", "ActiveSeries/cross-metric"}, got)
	cfg.readCases = "LabelNames,Query"
	_, err = selectCases(cfg)
	require.EqualError(t, err, `unknown read case "Query" (see -list-read-cases)`)
	cfg.readCases = "LabelValues"
	cfg.caseDuration = 0
	_, err = selectCases(cfg)
	require.EqualError(t, err, "-case-duration must be positive")
	cfg.caseDuration = time.Minute
	cfg.readScales = "LabelNames=1"
	_, err = selectCases(cfg)
	require.EqualError(t, err, "-read-cases cannot be combined with -read-scales or -query-scale")
}

func TestCaseRequests(t *testing.T) {
	p := defaultProfile()
	w := newWorld(p.Series, 20_000, 1)
	g := newQueryGen(w, p.Queries, 13*hour, func() int64 { return 0 }, func() int64 { return 15 * hour })
	for _, name := range readCases {
		req := g.caseRequest(name, 0)
		require.Equal(t, name, req.api)
		require.Equal(t, w.tenants[0].id, req.tenant)
		require.Equal(t, req, g.caseRequest(name, 0))
	}
	recent := g.caseRequest("LabelNames/unfiltered-recent", 0).labelNames
	require.Empty(t, recent.Matchers.Matchers)
	require.Equal(t, int64(5*minute), recent.EndTimestampMs-recent.StartTimestampMs)
	history := g.caseRequest("LabelNames/unfiltered-history", 0).labelNames
	require.Equal(t, int64(2*hour), history.StartTimestampMs)
	require.Equal(t, int64(15*hour), history.EndTimestampMs)
	oldest := g.caseRequest("QueryStream/oldest", 0).query
	require.Equal(t, int64(2*hour+5*minute), oldest.EndTimestampMs)
	require.Equal(t, "__name__", g.caseRequest("LabelValues/metric-names", 0).labelValues.LabelName)
	require.Len(t, g.caseRequest("LabelValues/filtered", 0).labelValues.Matchers.Matchers, 2)
	cross := g.caseRequest("QueryStream/cross-metric", 0).query
	require.Len(t, cross.Matchers, 1)
	require.NotEqual(t, "__name__", cross.Matchers[0].Name)
	require.Equal(t, "4_of_8", g.caseRequest("QueryStream/sharded", 3).query.Matchers[1].Value)
	require.Equal(t, client.ACTIVE, g.caseRequest("LabelNamesAndValues/active", 0).namesAndValues.CountMethod)
	require.Equal(t, client.IN_MEMORY, g.caseRequest("LabelValuesCardinality/in-memory", 0).cardinality.CountMethod)
}

func TestSelectiveAndShardedReads(t *testing.T) {
	p := defaultProfile()
	w := newWorld(p.Series, 20_000, 1)
	g := newQueryGen(w, p.Queries, 13*hour, func() int64 { return 0 }, func() int64 { return 15 * hour })
	metrics := g.bySize[w.tenants[0]]
	m := metrics[len(metrics)-1]
	m.labels = []labelDef{{name: "wide", values: []string{"a", "b"}}, {name: "shared", values: []string{"c"}}}
	instant := g.caseRequest("QueryStream/sharded-instant", 0).query
	require.Equal(t, instant.StartTimestampMs, instant.EndTimestampMs)
	require.Equal(t, m.scrapeOffsetMs(0), instant.EndTimestampMs%m.intervalMs)
	require.Equal(t, "1_of_2", instant.Matchers[1].Value)
	require.Equal(t, "2_of_2", g.caseRequest("QueryStream/sharded-instant", 1).query.Matchers[1].Value)
	history := g.caseRequest("QueryStream/sharded-history", 0).query
	require.Equal(t, int64(4*hour), history.EndTimestampMs-history.StartTimestampMs)
	short := g.caseRequest("QueryStream/exclusions", 0).query
	require.Equal(t, int64(15*minute), short.EndTimestampMs-short.StartTimestampMs)
	require.Equal(t, "shared", short.Matchers[1].Name)
	require.Equal(t, client.NOT_EQUAL, short.Matchers[2].Type)
	require.Equal(t, client.REGEX_NO_MATCH, short.Matchers[3].Type)
	long := g.caseRequest("QueryStream/history-exclusions", 0).query
	require.Equal(t, int64(2*hour), long.StartTimestampMs)
	require.Equal(t, client.REGEX_NO_MATCH, long.Matchers[2].Type)
	names := g.caseRequest("LabelValues/filtered-metric-names", 0).labelValues
	require.Equal(t, "__name__", names.LabelName)
	require.Equal(t, client.REGEX_MATCH, names.Matchers.Matchers[0].Type)
	require.Positive(t, names.Limit)
	recent := g.caseRequest("LabelValues/recent-limited", 0).labelValues
	require.Equal(t, int64(2*minute), recent.EndTimestampMs-recent.StartTimestampMs)
	require.Empty(t, recent.Matchers.Matchers)
	require.Positive(t, recent.Limit)
	series := g.caseRequest("MetricsForLabelMatchers/history-present", 0).metricsFor
	require.Positive(t, series.Limit)
	for _, matcher := range []*client.LabelMatcher{
		g.caseRequest("LabelNames/present", 0).labelNames.Matchers.Matchers[0],
		g.caseRequest("QueryStream/present", 0).query.Matchers[1],
		g.caseRequest("QueryStream/cross-metric-present", 0).query.Matchers[1],
		series.MatchersSet[0].Matchers[1],
	} {
		require.Equal(t, client.NOT_EQUAL, matcher.Type)
		require.Empty(t, matcher.Value)
		require.Equal(t, m.churnLabel, matcher.Name)
	}
	m.labels = nil
	require.Len(t, g.caseRequest("QueryStream/cross-metric-present", 0).query.Matchers, 1)
}

func TestRunCases(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if _, err := fmt.Fprintln(w, "process_cpu_seconds_total 1\ngo_memstats_alloc_bytes_total 2"); err != nil {
			t.Errorf("write metrics: %v", err)
		}
	}))
	defer server.Close()
	port := server.Listener.Addr().(*net.TCPAddr).Port
	p := defaultProfile()
	g := newQueryGen(newWorld(p.Series, 1000, 1), p.Queries, hour, func() int64 { return 0 }, func() int64 { return hour })
	d := newDriver(g, &feed{}, []*ingesterProcess{
		{name: "A", httpPort: port, client: userStatsIngester{series: 1}},
		{name: "B", httpPort: port, client: userStatsIngester{series: 2}},
	}, 1, 0)
	d.recorder = newRecorder(2, time.Second, time.Second)
	d.retryGate = make(chan struct{})
	d.measuring.Store(true)
	reports, err := d.runCases(t.Context(), config{caseDuration: time.Nanosecond}, []string{"UserStats"})
	require.NoError(t, err)
	require.Len(t, reports, 2)
	require.Equal(t, "ingest-only", reports[0].Name)
	require.Equal(t, "UserStats", reports[1].Name)
	require.Len(t, reports[1].CPUCores, 2)
	require.Empty(t, reports[1].CPUProfiles)
	require.Zero(t, d.apiReports()["UserStats"].Mismatch)
	close(d.retryGate)
	d.pending.Wait()
	stats := d.apiReports()
	require.Len(t, stats, 1)
	require.Equal(t, 1, stats["UserStats"].Sent)
	require.Equal(t, 1, stats["UserStats"].Mismatch)
	require.Equal(t, 1, stats["UserStats"].LatencyMs[0].Count)
	require.Zero(t, stats["UserStats"].Dropped)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = d.runCases(ctx, config{}, nil)
	require.ErrorIs(t, err, context.Canceled)
}

func TestCaseMetricsFailure(t *testing.T) {
	var scrapes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		switch scrapes.Add(1) {
		case 1, 2, 4:
			// Lose the baseline's start and recover the next case's start on retry.
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		default:
			if _, err := fmt.Fprintln(w, "process_cpu_seconds_total 1"); err != nil {
				t.Errorf("write metrics: %v", err)
			}
		}
	}))
	defer server.Close()
	p := defaultProfile()
	g := newQueryGen(newWorld(p.Series, 1000, 1), p.Queries, hour, func() int64 { return 0 }, func() int64 { return hour })
	d := newDriver(g, &feed{}, []*ingesterProcess{{name: "A", httpPort: server.Listener.Addr().(*net.TCPAddr).Port, client: userStatsIngester{series: 1}}}, 1, 0)
	d.recorder = newRecorder(1, time.Second, time.Second)
	reports, err := d.runCases(t.Context(), config{caseDuration: time.Nanosecond}, []string{"UserStats"})
	require.NoError(t, err)
	require.Len(t, reports, 2)
	require.Nil(t, reports[0].CPUCores[0])
	require.Equal(t, new(0.0), reports[1].CPUCores[0])
	require.Nil(t, reports[1].AllocBytesPerS[0])
	require.Equal(t, int32(6), scrapes.Load())
	require.Equal(t, 1, d.apiReports()["UserStats"].Sent)
}

func TestResourceRatesRequireValidCounters(t *testing.T) {
	s := newSampler([]*ingesterProcess{{}}, &feed{})
	now := time.Now()
	s.start = []metricSnapshot{{at: now, values: map[string]float64{
		"process_cpu_seconds_total":     2,
		"go_memstats_alloc_bytes_total": 10,
		"go_memstats_mallocs_total":     100,
		"go_gc_duration_seconds_count":  1,
	}}}
	s.end = []metricSnapshot{{at: now.Add(2 * time.Second), values: map[string]float64{
		"process_cpu_seconds_total":                 4,
		"go_memstats_alloc_bytes_total":             1,
		"go_cpu_classes_gc_total_cpu_seconds_total": 100,
		"go_gc_duration_seconds_count":              3,
	}}}
	r := s.resources(0)
	require.Equal(t, new(1.0), r.CPUCores)
	require.Equal(t, new(60.0), r.GCCyclesPerMin)
	require.Nil(t, r.AllocBytesPerS)
	require.Nil(t, r.AllocsPerS)
	require.Nil(t, r.GCCPUCores)
	s.end[0].values = nil
	require.Nil(t, s.resources(0).CPUCores)
}

func TestDiagnosticsHonorCancellation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer server.Close()
	ing := &ingesterProcess{httpPort: server.Listener.Addr().(*net.TCPAddr).Port}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err := ing.metrics(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, "unknown", ing.version(ctx))
	require.Positive(t, diagnosticsClient.Timeout)
}
