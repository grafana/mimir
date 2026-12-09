// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"fmt"
	"runtime"
	"slices"
	"testing"
	"unsafe"

	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

// The blocks' labels answer lookups without matchers like looking each series up in the blocks the window sees: over
// windows in the past, the head's, and across both, of a head that series keep leaving, idle and by head compaction.
func TestBlockLabelsAnswerLikeLookingSeriesUp(t *testing.T) {
	engine, now := pastWindowEngine(t, 3_000, true)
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
	labeledWindows := 0
	for _, window := range [][2]int64{{0, now}, {now - 7*hour, now - 2*hour}, {now - 30*60_000, now}, {now - 3*hour, now - 2*hour}, {now - 13*hour, now - 9*hour}, {now - hour, now + hour}, {now - 2*hour - 1, now - 2*hour + 1}} {
		labeledWindows += map[bool]int{true: 1}[engine.store.headView().labelWindow(window[0], window[1]).labeled()]
		fromBlocks, err := lookups(window[0], window[1])
		require.NoError(t, err)
		engine.store.blockLabelIndex = false
		visited, err := lookups(window[0], window[1])
		engine.store.blockLabelIndex = true
		require.NoError(t, err)
		require.Equal(t, visited, fromBlocks, fmt.Sprint(window))
	}
	require.Positive(t, labeledWindows)
}

// blockLabelsBytes is what the blocks' labels keep: each distinct string once, as blocks share them, the slices'
// entries, and the maps by name.
func blockLabelsBytes(blocks []emulatedBlock) (total, strings, entries int) {
	seenStrings := map[*byte]struct{}{}
	seenSets := map[*blockLabels]struct{}{}
	for index := range blocks {
		set := blocks[index].labels
		if set == nil {
			continue
		}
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

// BenchmarkBlockLabelsMemory reports what the blocks' labels of a head after hours of ingestion keep, by series in the
// head: counted, and as the heap's growth over the same engine without them.
func BenchmarkBlockLabelsMemory(b *testing.B) {
	for _, live := range []int{20_000, 100_000} {
		b.Run(fmt.Sprintf("series=%d", live), func(b *testing.B) {
			heapOf := func(sets bool) (uint64, *Engine) {
				engine, _ := pastWindowEngine(b, live, sets)
				runtime.GC()
				runtime.GC()
				var stats runtime.MemStats
				runtime.ReadMemStats(&stats)
				return stats.HeapAlloc, engine
			}
			for b.Loop() {
				with, engine := heapOf(true)
				blocks := engine.store.headView().blocks
				counted, strs, entries := blockLabelsBytes(blocks)
				// The same engine without them: what they keep alive, whatever else differs between two engines.
				home, t := engine.home()
				home.Lock()
				dropped := slices.Clone(t.blocks)
				for index := range dropped {
					dropped[index].labels = nil
				}
				t.blocks = dropped
				home.Unlock()
				blocks = nil
				runtime.GC()
				runtime.GC()
				var stats runtime.MemStats
				runtime.ReadMemStats(&stats)
				without := stats.HeapAlloc
				blocks = engine.store.headView().blocks
				b.ReportMetric(float64(counted)/float64(live), "counted-B/series")
				b.ReportMetric(float64(int64(with)-int64(without))/float64(live), "heap-B/series")
				b.ReportMetric(float64(strs)/float64(live), "strings-B/series")
				b.ReportMetric(float64(entries)/float64(live), "entries/series")
				b.ReportMetric(float64(len(blocks)), "blocks")
				require.NoError(b, engine.Close())
			}
		})
	}
}

// BenchmarkBlockLabelLookups is the label browsers' lookups without matchers, recent and of hours in the past, by the
// TSDB, by the engine with the blocks' labels, and by the engine looking each series up in the blocks.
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
	for _, backend := range []string{"prometheus", "mimirengine/blocks", "mimirengine/walk"} {
		b.Run(backend, func(b *testing.B) {
			head := labelRequestHead(b, backend, 50_000)
			for _, tc := range cases {
				b.Run(tc.name, func(b *testing.B) {
					if e, ok := head.(*Engine); ok && backend == "mimirengine/blocks" && !e.store.headView().labelWindow(tc.start, tc.end).labeled() {
						b.Fatal("the window's blocks have no labels")
					}
					b.ReportAllocs()
					for b.Loop() {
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

// Without the option, blocks are written without their labels, which lookups then don't look for.
func TestBlockLabelsOnlyWithTheOption(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		engine, _ := pastWindowEngine(t, 200, enabled)
		labeled := 0
		for _, block := range engine.store.headView().blocks {
			if block.labels != nil {
				labeled++
			}
		}
		if enabled {
			require.Positive(t, labeled)
		} else {
			require.Zero(t, labeled)
		}
	}
}
