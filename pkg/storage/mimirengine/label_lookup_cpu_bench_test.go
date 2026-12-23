// SPDX-License-Identifier: AGPL-3.0-only

//go:build unix

package mimirengine

import (
	"fmt"
	"syscall"
	"testing"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

// reportCPU reports the CPU time of the process per iteration: spreading a lookup over goroutines can shorten it while
// costing more, which the elapsed time alone hides.
func reportCPU(b *testing.B) (stop func()) {
	cpu := func() int64 {
		var usage syscall.Rusage
		require.NoError(b, syscall.Getrusage(syscall.RUSAGE_SELF, &usage))
		return usage.Utime.Nano() + usage.Stime.Nano()
	}
	before := cpu()
	return func() { b.ReportMetric(float64(cpu()-before)/float64(b.N), "cpu-ns/op") }
}

func appendBenchSeries(b *testing.B, e *Engine, count int, ts int64, lset func(n int) promlabels.Labels) {
	app := e.Appender(b.Context())
	for n := range count {
		if _, err := app.Append(0, lset(n), 0, ts, 1, nil, nil, storage.AppendV2Options{}); err != nil {
			b.Fatal(err)
		}
		if n%4096 == 4095 {
			require.NoError(b, app.Commit())
			app = e.Appender(b.Context())
		}
	}
	require.NoError(b, app.Commit())
}

// Lookups of one metric, from ones of a few series to ones worth a goroutine per shard.
func BenchmarkMetricLabelLookups(b *testing.B) {
	for _, series := range []int{10, 100, 500, 1000, 10_000, 100_000} {
		e, err := OpenEngine(b.TempDir(), "synthetic", EngineOptions{Shards: defaultTenantShards})
		require.NoError(b, err)
		b.Cleanup(func() { require.NoError(b, e.Close()) })
		appendBenchSeries(b, e, series, 1000, func(n int) promlabels.Labels {
			return promlabels.FromStrings("__name__", "metric", "cluster", fmt.Sprintf("cluster-%d", n%5), "job", fmt.Sprintf("job-%d", n%20), "namespace", fmt.Sprintf("namespace-%d", n%50), "pod", fmt.Sprintf("pod-%d", n), "region", "west")
		})
		q, err := e.Querier(0, 2000)
		require.NoError(b, err)
		b.Cleanup(func() { require.NoError(b, q.Close()) })
		matcher := eq("__name__", "metric")
		b.Run(fmt.Sprintf("names/series=%d", series), func(b *testing.B) {
			b.ReportAllocs()
			defer reportCPU(b)()
			for b.Loop() {
				if names, _, err := q.LabelNames(b.Context(), nil, matcher); err != nil || len(names) != 6 {
					b.Fatal(len(names), err)
				}
			}
		})
		b.Run(fmt.Sprintf("values/series=%d", series), func(b *testing.B) {
			b.ReportAllocs()
			defer reportCPU(b)()
			for b.Loop() {
				if values, _, err := q.LabelValues(b.Context(), "job", nil, matcher); err != nil || len(values) != min(20, series) {
					b.Fatal(len(values), err)
				}
			}
		})
	}
}

// Lookups of small metrics over the blocks of past hours, whose series are looked up after the head's.
func BenchmarkMetricLabelLookupsWithHistory(b *testing.B) {
	const hour, metrics = int64(3_600_000), 100
	for _, series := range []int{10, 100, 500} {
		e, err := OpenEngine(b.TempDir(), "synthetic", EngineOptions{Shards: defaultTenantShards, TimelyCompaction: true, IdleEvictionMs: hour / 2})
		require.NoError(b, err)
		b.Cleanup(func() { require.NoError(b, e.Close()) })
		for generation := range int64(12) {
			appendBenchSeries(b, e, series*metrics, generation*hour, func(n int) promlabels.Labels {
				return promlabels.FromStrings("__name__", fmt.Sprintf("metric_%d", n%metrics), "job", fmt.Sprintf("job-%d", n/metrics%20), "namespace", fmt.Sprintf("namespace-%d", n/metrics%50), "pod", fmt.Sprintf("pod-%d-%d", generation, n))
			})
			require.NoError(b, e.Compact(b.Context()))
		}
		for _, window := range []struct {
			name  string
			start int64
		}{{"recent", 11*hour - 300_000}, {"history", 0}} {
			q, err := e.Querier(window.start, 11*hour)
			require.NoError(b, err)
			b.Cleanup(func() { require.NoError(b, q.Close()) })
			for _, label := range []string{"", "job"} {
				kind := "names"
				if label != "" {
					kind = "values"
				}
				b.Run(fmt.Sprintf("%s/%s/series=%d", kind, window.name, series), func(b *testing.B) {
					b.ReportAllocs()
					defer reportCPU(b)()
					n := 0
					for b.Loop() {
						matcher := eq("__name__", fmt.Sprintf("metric_%d", n%metrics))
						n++
						var got []string
						want := 4
						if label == "" {
							got, _, err = q.LabelNames(b.Context(), nil, matcher)
						} else {
							got, _, err = q.LabelValues(b.Context(), label, nil, matcher)
							want = min(20, series)
						}
						if err != nil || len(got) != want {
							b.Fatal(len(got), err)
						}
					}
				})
			}
		}
	}
}

// Limited lookups of a label with a value per series, when a shard has as many as the limit and when it takes several.
func BenchmarkLimitedLabelValues(b *testing.B) {
	const limit = 8192
	for _, series := range []int{4000, 40_000, 200_000} {
		b.Run(fmt.Sprintf("series=%d", series), func(b *testing.B) {
			e, err := OpenEngine(b.TempDir(), "synthetic", EngineOptions{Shards: defaultTenantShards})
			require.NoError(b, err)
			b.Cleanup(func() { require.NoError(b, e.Close()) })
			appendBenchSeries(b, e, series, 1000, func(n int) promlabels.Labels {
				return promlabels.FromStrings("__name__", fmt.Sprintf("metric_%d", n%100), "pod", fmt.Sprintf("pod-%d", n))
			})
			q, err := e.Querier(0, 2000)
			require.NoError(b, err)
			b.Cleanup(func() { require.NoError(b, q.Close()) })
			b.ReportAllocs()
			defer reportCPU(b)()
			for b.Loop() {
				if values, _, err := q.LabelValues(b.Context(), "pod", &storage.LabelHints{Limit: limit}); err != nil || len(values) != min(limit, series) {
					b.Fatal(len(values), err)
				}
			}
		})
	}
}

// Lookups across metrics, by matchers no posting list is short for.
func BenchmarkCrossMetricLookups(b *testing.B) {
	e, err := OpenEngine(b.TempDir(), "synthetic", EngineOptions{Shards: defaultTenantShards})
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, e.Close()) })
	appendBenchSeries(b, e, 200_000, 1000, func(n int) promlabels.Labels {
		pairs := []string{"__name__", fmt.Sprintf("metric_%d", n%1000), "cluster", fmt.Sprintf("cluster-%d", n%5), "job", fmt.Sprintf("job-%d", n%20), "namespace", fmt.Sprintf("namespace-%d", n%50), "region", "west"}
		if n%10 != 0 {
			pairs = append(pairs, "pod", fmt.Sprintf("pod-%d", n))
		}
		return promlabels.FromStrings(pairs...)
	})
	q, err := e.Querier(0, 2000)
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, q.Close()) })
	present := promlabels.MustNewMatcher(promlabels.MatchNotEqual, "pod", "")
	for _, tc := range []struct {
		name, label string
		matchers    []*promlabels.Matcher
		want        int
	}{
		{"names/present", "", []*promlabels.Matcher{present}, 6},
		{"metric-names/filtered", "__name__", []*promlabels.Matcher{
			promlabels.MustNewMatcher(promlabels.MatchRegexp, "__name__", "metric_[0-9]+(_bucket|_sum|_count)?"),
			eq("region", "west"),
			promlabels.MustNewMatcher(promlabels.MatchNotEqual, "pod", "pod-1"),
		}, 1000},
		{"names/equal-and-present", "", []*promlabels.Matcher{eq("cluster", "cluster-1"), present}, 6},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			defer reportCPU(b)()
			for b.Loop() {
				var got []string
				if tc.label == "" {
					got, _, err = q.LabelNames(b.Context(), nil, tc.matchers...)
				} else {
					got, _, err = q.LabelValues(b.Context(), tc.label, nil, tc.matchers...)
				}
				if err != nil || len(got) != tc.want {
					b.Fatal(len(got), err)
				}
			}
		})
	}
}
