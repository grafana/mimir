// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"context"
	"fmt"
	"slices"
	"testing"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

// evictedLookupsEngine is a tenant's head with some of its idle series still in the index after they left the head, as
// idle eviction leaves those that a freeze couldn't remove until the next head compaction: an hour old, with labels and
// metric names of their own and ones the live series share.
func evictedLookupsEngine(tb testing.TB, live, evicted int) (*Engine, int64) {
	engine, err := OpenEngine(tb.TempDir(), "tenant", EngineOptions{Shards: 16, IdleEvictionMs: 1_800_000, SecondaryHashFunction: secondaryHash})
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = engine.Close() })
	const now = 3 * 3_600_000
	app := engine.Appender(context.Background())
	idle := func(n int) promlabels.Labels {
		if n%2 == 0 {
			return promlabels.FromStrings("__name__", fmt.Sprintf("metric_%d", n%50), "job", fmt.Sprintf("job-%d", n%10), "pod", fmt.Sprintf("idle-%d", n))
		}
		return promlabels.FromStrings("__name__", fmt.Sprintf("idle_metric_%d", n%7), "job", "idle-job", "idle_pod", fmt.Sprintf("idle-%d", n))
	}
	for n := range evicted {
		_, err := app.Append(0, idle(n), 0, now-3_600_000, 1, nil, nil, storage.AppendV2Options{})
		require.NoError(tb, err)
	}
	require.NoError(tb, app.Commit())
	for sample := range 4 {
		app := engine.Appender(context.Background())
		for n := range live {
			_, err := app.Append(0, promlabels.FromStrings("__name__", fmt.Sprintf("metric_%d", n%50), "job", fmt.Sprintf("job-%d", n%10), "pod", fmt.Sprintf("pod-%d", n), "instance", fmt.Sprintf("instance-%d", n%500)), 0, now+int64(sample)*benchInterval, 1, nil, nil, storage.AppendV2Options{})
			require.NoError(tb, err)
		}
		require.NoError(tb, app.Commit())
	}
	for _, shard := range engine.store.shards {
		shard.Lock()
		if t := shard.tenant.Load(); t != nil {
			t.series.forEach(func(entry *seriesEntry) {
				if newest, _ := entry.series.maxTime(); newest < now {
					t.series.setHeadEvicted(entry, true)
				}
			})
		}
		shard.Unlock()
	}
	engine.store.evictEpoch.Add(1)
	return engine, now
}

// BenchmarkEngineLabelLookupsWithEvictedSeries looks up label names and values without matchers, as dashboards' label
// browsers do, while shards hold series that left the head: over the last hours, which see them, and over the last
// minutes, which don't.
func BenchmarkEngineLabelLookupsWithEvictedSeries(b *testing.B) {
	for _, evicted := range []int{0, 2_000, 20_000} {
		engine, now := evictedLookupsEngine(b, 200_000, evicted)
		for window, start := range map[string]int64{"hours": now - 6*3_600_000, "minutes": now} {
			for _, lookup := range []string{"names", "__name__", "job", "pod"} {
				b.Run(fmt.Sprintf("evicted=%d/window=%s/lookup=%s", evicted, window, lookup), func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						q, err := engine.Querier(start, now+4*benchInterval)
						if err != nil {
							b.Fatal(err)
						}
						if lookup == "names" {
							_, _, err = q.LabelNames(context.Background(), nil)
						} else {
							_, _, err = q.LabelValues(context.Background(), lookup, nil)
						}
						if err != nil {
							b.Fatal(err)
						}
						_ = q.Close()
					}
				})
			}
		}
	}
}

// BenchmarkEngineMetricNamesWithEvictedSeriesWhileWriting looks up the metric names without matchers while shards hold
// series that left the head and pushes keep their locks busy, as on an ingester: a lookup that visits the series lets
// the pushes waiting on a shard through as it goes, and waits for them.
func BenchmarkEngineMetricNamesWithEvictedSeriesWhileWriting(b *testing.B) {
	engine, now := evictedLookupsEngine(b, 200_000, 2_000)
	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		for at := now + 4*benchInterval; ; at += benchInterval {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			app := engine.Appender(context.Background())
			for n := range 20_000 {
				if _, err := app.Append(0, promlabels.FromStrings("__name__", fmt.Sprintf("metric_%d", n%50), "job", fmt.Sprintf("job-%d", n%10), "pod", fmt.Sprintf("pod-%d", n), "instance", fmt.Sprintf("instance-%d", n%500)), 0, at, 1, nil, nil, storage.AppendV2Options{}); err != nil {
					done <- err
					return
				}
			}
			if err := app.Commit(); err != nil {
				done <- err
				return
			}
		}
	}()
	b.ReportAllocs()
	for b.Loop() {
		q, err := engine.Querier(now-6*3_600_000, now+4*benchInterval)
		if err != nil {
			b.Fatal(err)
		}
		if _, _, err := q.LabelValues(context.Background(), "__name__", nil); err != nil {
			b.Fatal(err)
		}
		_ = q.Close()
	}
	b.StopTimer()
	close(stop)
	require.NoError(b, <-done)
}

// pastWindowEngine is a tenant's head after hours of ingestion with series coming and going, compacted every 15
// minutes as the ingester does: each idle eviction and each head compaction leaves a block of the series it took.
func pastWindowEngine(tb testing.TB, live int, emulation LabelLookupBlockEmulation) (*Engine, int64) {
	engine, err := OpenEngine(tb.TempDir(), "tenant", EngineOptions{Shards: 16, TimelyCompaction: true, IdleEvictionMs: 1_500_000, SecondaryHashFunction: secondaryHash, LabelLookupBlockEmulation: emulation})
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = engine.Close() })
	const step = 15 * 60_000
	now := int64(10 * 3_600_000)
	for at := int64(0); at <= now; at += step {
		app := engine.Appender(context.Background())
		round := int(at / step)
		for n := range live {
			// A tenth of the series are replaced every hour, as pods are.
			generation := (n + round/4*live/10) / live
			_, err := app.Append(0, promlabels.FromStrings("__name__", fmt.Sprintf("metric_%d", n%50), "job", fmt.Sprintf("job-%d", n%10), "pod", fmt.Sprintf("pod-%d-%d", n, generation)), 0, at, 1, nil, nil, storage.AppendV2Options{})
			require.NoError(tb, err)
		}
		require.NoError(tb, app.Commit())
		require.NoError(tb, engine.Compact(context.Background()))
	}
	return engine, now
}

// BenchmarkEngineLabelLookupsOfAPastWindow looks up label names and values without matchers over hours that ended
// before the head's range, as a dashboard of a past time range does: the head's series answer for the blocks they're in.
func BenchmarkEngineLabelLookupsOfAPastWindow(b *testing.B) {
	for _, mode := range []string{"full-walk", "full", "round-window", "off"} {
		b.Run("emulation="+mode, func(b *testing.B) {
			emulation := map[string]LabelLookupBlockEmulation{"full-walk": FullBlockEmulation, "full": FullBlockEmulation, "round-window": RoundWindowBlockEmulation, "off": NoBlockEmulation}[mode]
			engine, now := pastWindowEngine(b, 50_000, emulation)
			engine.store.walkUnfiltered = mode == "full-walk"
			w := engine.store.headView().labelWindow(now-7*3_600_000-1_800_000, now-9_000_000)
			b.Logf("blocks=%d window_blocks=%d head=%v series=%d mint=%d", len(engine.store.headView().blocks), len(w.blocks), w.head, engine.NumSeries(), engine.MinTime())
			for _, lookup := range []string{"names", "__name__", "job"} {
				b.Run("lookup="+lookup, func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						q, err := engine.Querier(now-7*3_600_000-1_800_000, now-9_000_000)
						if err != nil {
							b.Fatal(err)
						}
						if lookup == "names" {
							_, _, err = q.LabelNames(context.Background(), nil)
						} else {
							_, _, err = q.LabelValues(context.Background(), lookup, nil)
						}
						if err != nil {
							b.Fatal(err)
						}
						_ = q.Close()
					}
				})
			}
		})
	}
}

// The head's cached label names and values answer like a visit of every series while shards hold series that left the
// head: with their names and values when the window sees them, and without those only they have when it doesn't. A
// matcher of every series has the lookups visit them, as they did whenever a shard held such a series.
func TestHeadLabelLookupsWithEvictedSeriesAnswerLikeVisitingThem(t *testing.T) {
	engine, now := evictedLookupsEngine(t, 3_000, 600)
	every := []*promlabels.Matcher{promlabels.MustNewMatcher(promlabels.MatchRegexp, "__name__", ".+")}
	for window, start := range map[string]int64{"hours": now - 6*3_600_000, "minutes": now} {
		q, err := engine.Querier(start, now+4*benchInterval)
		require.NoError(t, err)
		names, _, err := q.LabelNames(t.Context(), nil)
		require.NoError(t, err)
		visited, _, err := q.LabelNames(t.Context(), nil, every...)
		require.NoError(t, err)
		require.Equal(t, visited, names, window)
		require.Equal(t, window == "hours", slices.Contains(names, "idle_pod"), window)
		for _, label := range []string{"__name__", "job", "pod", "idle_pod"} {
			values, _, err := q.LabelValues(t.Context(), label, nil)
			require.NoError(t, err)
			visited, _, err := q.LabelValues(t.Context(), label, nil, every...)
			require.NoError(t, err)
			require.Equal(t, visited, values, "%s %s", window, label)
		}
		require.NoError(t, q.Close())
	}
}
