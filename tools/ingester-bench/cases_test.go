// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/ingester/client"
)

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
