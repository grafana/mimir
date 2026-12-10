// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"fmt"
	"runtime"
	"testing"
	"unsafe"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

// The blocks' labels answer lookups without matchers like looking each series up in the blocks the window sees: over
// windows in the past, the head's, and across both, of a head that series keep leaving, idle and by head compaction.
func TestBlockLabelsAnswerLikeLookingSeriesUp(t *testing.T) {
	engine, now := pastWindowEngine(t, 3_000, FullBlockEmulation)
	lookups := func(start, end int64) (map[string][]string, error) {
		q, err := engine.Querier(start, end)
		if err != nil {
			return nil, err
		}
		defer func() { _ = q.Close() }()
		answers := map[string][]string{}
		names, _, err := q.LabelNames(t.Context(), nil)
		if err != nil {
			return nil, err
		}
		answers[""] = names
		for _, label := range []string{"__name__", "job", "pod", "absent"} {
			values, _, err := q.LabelValues(t.Context(), label, nil)
			if err != nil {
				return nil, err
			}
			answers[label] = values
		}
		return answers, nil
	}
	const hour = 3_600_000
	for _, window := range [][2]int64{{0, now}, {now - 7*hour, now - 2*hour}, {now - 30*60_000, now}, {now - 3*hour, now - 2*hour}, {now - 13*hour, now - 9*hour}, {now - hour, now + hour}, {now - 2*hour - 1, now - 2*hour + 1}} {
		require.Equal(t, FullBlockEmulation, engine.store.headView().labelWindow(window[0], window[1]).emulation)
		fromBlocks, err := lookups(window[0], window[1])
		require.NoError(t, err)
		engine.store.walkUnfiltered = true
		visited, err := lookups(window[0], window[1])
		engine.store.walkUnfiltered = false
		require.NoError(t, err)
		require.Equal(t, visited, fromBlocks, fmt.Sprint(window))
	}
	require.NotEmpty(t, engine.store.blockLabels.built)
}

// Restarted under full emulation, an engine whose blocks were written under another has no hashes to look their series
// up in: the windows that see them round instead, rather than see none of their series.
func TestFullBlockEmulationOfBlocksWrittenWithout(t *testing.T) {
	engine, now := pastWindowEngine(t, 300, RoundWindowBlockEmulation)
	const hour = 3_600_000
	window := [2]int64{now - 7*hour, now - 5*hour}
	lookup := func() []string {
		q, err := engine.Querier(window[0], window[1])
		require.NoError(t, err)
		defer func() { require.NoError(t, q.Close()) }()
		values, _, err := q.LabelValues(t.Context(), "pod", nil)
		require.NoError(t, err)
		return values
	}
	rounded := lookup()
	require.NotEmpty(t, rounded)
	engine.store.blockEmulation = FullBlockEmulation
	require.Equal(t, RoundWindowBlockEmulation, engine.store.headView().labelWindow(window[0], window[1]).emulation)
	require.Equal(t, rounded, lookup())
}

// Only full emulation looks the series of the head compactions' and the out-of-order head's blocks up: the others don't
// keep their hashes, but those the retention and the appends need.
func TestBlockHashesOnlyUnderFullEmulation(t *testing.T) {
	for _, emulation := range []LabelLookupBlockEmulation{FullBlockEmulation, RoundWindowBlockEmulation, NoBlockEmulation} {
		engine, _ := pastWindowEngine(t, 200, emulation)
		kinds := map[byte][2]int{}
		for _, block := range engine.store.headView().blocks {
			counts := kinds[block.kind()]
			counts[map[bool]int{false: 0, true: 1}[len(block.series) > 0]]++
			kinds[block.kind()] = counts
		}
		require.Positive(t, kinds[blockInOrder][0]+kinds[blockInOrder][1], "in-order blocks")
		require.Positive(t, kinds[blockIdleEvicted][1], "idle eviction blocks with hashes")
		require.Zero(t, kinds[blockIdleEvicted][0], "idle eviction blocks without hashes")
		if emulation == FullBlockEmulation {
			// The newest expired in-order block stays recorded without them.
			require.LessOrEqual(t, kinds[blockInOrder][0], 1)
		} else {
			require.Zero(t, kinds[blockInOrder][1])
		}
	}
}

// blockLabelsBytes is what the blocks' labels keep: each distinct string once, as blocks share them, the slices'
// entries, and the maps by name.
func blockLabelsBytes(sets map[blockLabelKey]*blockLabels) (total, strings, entries int) {
	seenStrings := map[*byte]struct{}{}
	seenSets := map[*blockLabels]struct{}{}
	for _, set := range sets {
		if _, ok := seenSets[set]; ok {
			continue
		}
		seenSets[set] = struct{}{}
		// A map's buckets, about 48 bytes an entry with its key and slice header.
		total += 48*len(set.values) + 48
		for name, values := range set.values {
			for _, s := range append([]string{name}, values...) {
				if _, ok := seenStrings[unsafe.StringData(s)]; !ok && len(s) > 0 {
					seenStrings[unsafe.StringData(s)] = struct{}{}
					strings += len(s)
				}
			}
			entries += len(values)
			total += 16 * cap(values)
		}
	}
	return total + strings, strings, entries
}

// BenchmarkBlockLabelsMemory reports, by series in the head, what the blocks' labels keep once a lookup without matchers
// of the hours before the head built those of its blocks, counted and as the heap's growth, and what the blocks' hashes
// keep under each emulation.
func BenchmarkBlockLabelsMemory(b *testing.B) {
	for _, live := range []int{20_000, 100_000} {
		b.Run(fmt.Sprintf("series=%d", live), func(b *testing.B) {
			for b.Loop() {
				for _, emulation := range []LabelLookupBlockEmulation{RoundWindowBlockEmulation, FullBlockEmulation} {
					engine, now := pastWindowEngine(b, live, emulation)
					hashes := 0
					for _, block := range engine.store.headView().blocks {
						hashes += 8 * cap(block.series)
					}
					if emulation == RoundWindowBlockEmulation {
						b.ReportMetric(float64(hashes)/float64(live), "round-window-hashes-B/series")
						require.NoError(b, engine.Close())
						continue
					}
					b.ReportMetric(float64(hashes)/float64(live), "full-hashes-B/series")
					heap := func() uint64 {
						runtime.GC()
						runtime.GC()
						var stats runtime.MemStats
						runtime.ReadMemStats(&stats)
						return stats.HeapAlloc
					}
					before := heap()
					q, err := engine.Querier(0, now-4*3_600_000)
					require.NoError(b, err)
					_, _, err = q.LabelNames(b.Context(), nil)
					require.NoError(b, err)
					require.NoError(b, q.Close())
					after := heap()
					engine.store.blockLabels.mu.Lock()
					counted, strs, entries := blockLabelsBytes(engine.store.blockLabels.built)
					sets := len(engine.store.blockLabels.built)
					engine.store.blockLabels.mu.Unlock()
					b.ReportMetric(float64(counted)/float64(live), "sets-counted-B/series")
					b.ReportMetric(float64(int64(after)-int64(before))/float64(live), "sets-heap-B/series")
					b.ReportMetric(float64(strs)/float64(live), "sets-strings-B/series")
					b.ReportMetric(float64(entries)/float64(live), "sets-entries/series")
					b.ReportMetric(float64(sets), "sets")
					require.NoError(b, engine.Close())
				}
			}
		})
	}
}

// BenchmarkBlockLabelLookups is the label browsers' lookups without matchers, recent and of hours in the past, by the
// TSDB and by the engine under each block emulation: full looking each series up in the blocks, full with the blocks'
// labels, built once, and full building them for every lookup, as the first lookup of a block does.
func BenchmarkBlockLabelLookups(b *testing.B) {
	const hour = int64(3_600_000)
	cases := []labelRequestCase{
		{name: "names_recent", start: 5 * hour, end: 6 * hour},
		{name: "names_past", start: 0, end: 4 * hour},
		{name: "metric_names_recent", label: "__name__", start: 5 * hour, end: 6 * hour},
		{name: "metric_names_past", label: "__name__", start: 0, end: 4 * hour},
		{name: "cluster_past", label: "deployment_cluster", start: 0, end: 4 * hour},
		{name: "pod_past", label: "pod", start: 0, end: 4 * hour},
	}
	for _, backend := range []string{"prometheus", "mimirengine", "mimirengine/full", "mimirengine/full-first", "mimirengine/round-window", "mimirengine/off"} {
		b.Run(backend, func(b *testing.B) {
			first := backend == "mimirengine/full-first"
			if first {
				backend = "mimirengine/full"
			}
			head := labelRequestHead(b, backend, 50_000)
			for _, tc := range cases {
				b.Run(tc.name, func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						if first {
							b.StopTimer()
							sets := &head.(*Engine).store.blockLabels
							sets.mu.Lock()
							sets.built = nil
							sets.mu.Unlock()
							b.StartTimer()
						}
						q, err := head.Querier(tc.start, tc.end)
						if err != nil {
							b.Fatal(err)
						}
						if tc.label == "" {
							_, _, err = q.LabelNames(b.Context(), nil)
						} else {
							_, _, err = q.LabelValues(b.Context(), tc.label, &storage.LabelHints{Limit: 10000})
						}
						if err != nil {
							b.Fatal(err)
						}
						if err = q.Close(); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}

// The blocks' labels are built while series come, go and get compacted into new blocks.
func TestBlockLabelsWhileWriting(t *testing.T) {
	engine, now := pastWindowEngine(t, 500, FullBlockEmulation)
	done := make(chan error, 1)
	go func() {
		for round := range 8 {
			at := now + int64(round+1)*15*60_000
			app := engine.Appender(t.Context())
			for n := range 500 {
				lset := promlabels.FromStrings("__name__", "late", "pod", fmt.Sprintf("pod-%d-%d", n, round))
				if _, err := app.Append(0, lset, 0, at, 1, nil, nil, storage.AppendV2Options{}); err != nil {
					done <- err
					return
				}
			}
			if err := app.Commit(); err != nil {
				done <- err
				return
			}
			if err := engine.Compact(t.Context()); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	for {
		select {
		case err := <-done:
			require.NoError(t, err)
			return
		default:
		}
		q, err := engine.Querier(0, now+3*3_600_000)
		require.NoError(t, err)
		_, _, err = q.LabelValues(t.Context(), "pod", nil)
		require.NoError(t, err)
		_, _, err = q.LabelNames(t.Context(), nil)
		require.NoError(t, err)
		require.NoError(t, q.Close())
	}
}

// The series the engine evicted for being idle are still in the TSDB's head, which every lookup of a window overlapping
// it sees whatever their samples' times: rounding the window to block ranges doesn't bring them all back.
func TestIdleEvictedSeriesUnderEveryEmulation(t *testing.T) {
	values := func(emulation LabelLookupBlockEmulation, start, end int64) []string {
		engine, _ := pastWindowEngine(t, 300, emulation)
		q, err := engine.Querier(start, end)
		require.NoError(t, err)
		defer func() { require.NoError(t, q.Close()) }()
		pods, _, err := q.LabelValues(t.Context(), "pod", nil)
		require.NoError(t, err)
		return pods
	}
	_, now := pastWindowEngine(t, 1, FullBlockEmulation)
	full := values(FullBlockEmulation, now-60_000, now)
	for _, emulation := range []LabelLookupBlockEmulation{RoundWindowBlockEmulation, NoBlockEmulation} {
		require.Equal(t, full, values(emulation, now-60_000, now), "emulation %d", emulation)
	}
}
