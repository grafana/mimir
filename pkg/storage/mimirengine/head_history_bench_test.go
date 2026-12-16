// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"strconv"
	"sync"
	"testing"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

const (
	headHistorySeries     = 20_000
	headHistoryIntervalMs = 15_000
	headHistoryHours      = 13
	// One metric has many series, more than the selectors' cache keeps for a shard; the others, a few hundred each.
	headHistoryBigMetric = 4_000
)

func headHistoryLabels(n int) promlabels.Labels {
	name := "metric_" + strconv.Itoa(n%80)
	if n < headHistoryBigMetric {
		name = "http_requests_total"
	}
	return promlabels.FromStrings(
		"__name__", name,
		"job", "job-"+strconv.Itoa(n%13),
		"namespace", "ns-"+strconv.Itoa(n%25),
		"pod", "pod-"+strconv.Itoa(n),
	)
}

// headHistoryEngine opens an engine whose series are all in memory with headHistoryHours of 15s scrapes, as an
// ingester's series are through the retention, compacted every half hour like the ingester's head: most of each
// series' completed chunks end before the head's min time. It returns the newest sample's timestamp. The engine is in
// dir, or in memory only without one.
func headHistoryEngine(b *testing.B, dir string) (*Engine, int64) {
	e, err := OpenEngine(dir, "synthetic", EngineOptions{Shards: 4, SecondaryHashFunction: secondaryHash})
	require.NoError(b, err)
	lsets := make([]promlabels.Labels, headHistorySeries)
	for n := range lsets {
		lsets[n] = headHistoryLabels(n)
	}
	refs := make([]storage.SeriesRef, headHistorySeries)
	t0 := int64(realisticStartRaw) - int64(realisticStartRaw)%chunkRangeMs
	rounds := headHistoryHours * realisticHoursMs / headHistoryIntervalMs
	workers := runtime.GOMAXPROCS(0)
	var newest int64
	for round := range rounds {
		var wg sync.WaitGroup
		errs := make([]error, workers)
		for w := range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				app := e.Appender(context.Background())
				for n := w; n < headHistorySeries; n += workers {
					ts, v := realisticSample(n, round, headHistoryIntervalMs)
					ref, err := app.Append(refs[n], lsets[n], 0, t0+ts, v, nil, nil, storage.AppendV2Options{})
					if err != nil {
						errs[w] = err
						_ = app.Rollback()
						return
					}
					refs[n] = ref
				}
				errs[w] = app.Commit()
			}()
		}
		wg.Wait()
		for _, err := range errs {
			require.NoError(b, err)
		}
		if round%(realisticCompact/headHistoryIntervalMs) == 0 {
			require.NoError(b, e.Compact(context.Background()))
		}
		newest = t0 + int64(round)*headHistoryIntervalMs + 25
	}
	return e, newest
}

// BenchmarkEngineSelectHeadHistory streams the series of selectors of one metric over series that keep hours of
// completed chunks in memory: most queries are of the last few minutes, which only need the newest chunks, but also
// of the last hour, of a day and of everything. The series API's lookups of the same ranges only need to find whether
// a series has a chunk in them.
func BenchmarkEngineSelectHeadHistory(b *testing.B) {
	e, now := headHistoryEngine(b, "")
	b.Cleanup(func() { require.NoError(b, e.Close()) })
	windows := []struct {
		name  string
		start int64
	}{
		{"5m", now - 5*60_000},
		{"1h", now - realisticHoursMs},
		{"24h", now - 24*realisticHoursMs},
		{"all", math.MinInt64},
	}
	for _, selector := range []struct {
		name     string
		matchers []*promlabels.Matcher
	}{
		{"metric", []*promlabels.Matcher{eq("__name__", "metric_7")}},
		{"metric_and_job", []*promlabels.Matcher{eq("__name__", "metric_7"), eq("job", "job-7")}},
		{"metric_and_pod_regex", []*promlabels.Matcher{eq("__name__", "metric_7"), re("pod", "pod-1.*")}},
		{"big_metric_and_namespace", []*promlabels.Matcher{eq("__name__", "http_requests_total"), eq("namespace", "ns-3")}},
	} {
		for _, window := range windows {
			b.Run(fmt.Sprintf("%s/%s", selector.name, window.name), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					q, err := e.ChunkQuerier(window.start, now)
					if err != nil {
						b.Fatal(err)
					}
					selected, err := q.(*engineChunkQuerier).SelectStreamed(nil, selector.matchers...)
					if err != nil {
						b.Fatal(err)
					}
					if len(selected) == 0 {
						b.Fatal("no series selected")
					}
					runtime.KeepAlive(selected)
					if err := q.Close(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
	for _, window := range windows {
		b.Run("series/"+window.name, func(b *testing.B) {
			b.ReportAllocs()
			hints := &storage.SelectHints{Start: window.start, End: now, Func: "series"}
			for b.Loop() {
				q, err := e.Querier(window.start, now)
				if err != nil {
					b.Fatal(err)
				}
				set := q.Select(context.Background(), true, hints, eq("__name__", "metric_7"))
				found := 0
				for set.Next() {
					found++
				}
				if err := set.Err(); err != nil {
					b.Fatal(err)
				}
				if found == 0 {
					b.Fatal("no series selected")
				}
				if err := q.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkEngineRestoreHeadHistory opens an engine from the snapshot of series with hours of chunks each, as an
// ingester restarts: each series' chunk list is restored with what reads it back from its end need.
func BenchmarkEngineRestoreHeadHistory(b *testing.B) {
	dir := b.TempDir()
	e, _ := headHistoryEngine(b, dir)
	require.NoError(b, e.Close())
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		e, err := OpenEngine(dir, "synthetic", EngineOptions{Shards: 4, SecondaryHashFunction: secondaryHash})
		if err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		if !e.Restored() || e.NumSeries() != headHistorySeries {
			b.Fatalf("restored %v with %d series", e.Restored(), e.NumSeries())
		}
		if err := e.Close(); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
}

// BenchmarkEngineIngestHeadHistory appends the hours of scrapes of headHistoryEngine, compacting the head every half
// hour of them: every chunk the series cut is pushed to their lists, which the compactions then go over.
func BenchmarkEngineIngestHeadHistory(b *testing.B) {
	for range b.N {
		e, _ := headHistoryEngine(b, "")
		b.StopTimer()
		if err := e.Close(); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
	samples := headHistorySeries * headHistoryHours * realisticHoursMs / headHistoryIntervalMs
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*samples), "ns/sample")
}
