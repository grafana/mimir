// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"
	"unsafe"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

// everySeries matches every series, which has lookups check each series against the window rather than union the
// ranges' labels: their reference.
var everySeries = []*promlabels.Matcher{promlabels.MustNewMatcher(promlabels.MatchRegexp, "__name__", ".+")}

func unfilteredAndChecked(t testing.TB, head headUnderTest, start, end int64, labels ...string) (unfiltered, checked map[string][]string) {
	unfiltered, checked = map[string][]string{}, map[string][]string{}
	for i, matchers := range [][]*promlabels.Matcher{nil, everySeries} {
		into := []map[string][]string{unfiltered, checked}[i]
		q, err := head.Querier(start, end)
		require.NoError(t, err)
		names, _, err := q.LabelNames(t.Context(), nil, matchers...)
		require.NoError(t, err)
		into[""] = names
		for _, label := range labels {
			values, _, err := q.LabelValues(t.Context(), label, nil, matchers...)
			require.NoError(t, err)
			into[label] = values
		}
		require.NoError(t, q.Close())
	}
	return unfiltered, checked
}

// The ranges' labels answer lookups without matchers like checking each series against the window: over windows in the
// past, the head's, and across both, of a head that series keep leaving, idle and by head compaction.
func TestRangeLabelsAnswerLikeCheckingSeries(t *testing.T) {
	engine, now := pastWindowEngine(t, 3_000)
	const hour = 3_600_000
	for _, window := range [][2]int64{{0, now}, {now - 7*hour, now - 2*hour}, {now - 30*60_000, now}, {now - 3*hour, now - 2*hour}, {now - 13*hour, now - 9*hour}, {now - hour, now + hour}, {now - 2*hour - 1, now - 2*hour + 1}, {now - 60_000, now}, {now - 7*24*hour, now}, {now - 7*24*hour, now - 3*hour}} {
		// Finding the ranges' labels, and from them once found.
		for range 2 {
			unfiltered, checked := unfilteredAndChecked(t, engine, window[0], window[1], "__name__", "job", "pod", "absent")
			require.Equal(t, checked, unfiltered, fmt.Sprint(window))
		}
	}
	require.NotEmpty(t, engine.store.rangeLabels.sets())
}

// An out-of-order compaction into a range whose labels were found has them found again.
func TestRangeLabelsWithOutOfOrderSamples(t *testing.T) {
	engine, err := OpenEngine(t.TempDir(), "tenant", EngineOptions{Shards: 4, TimelyCompaction: true, OutOfOrderTimeWindowMs: 6 * 3_600_000, SecondaryHashFunction: secondaryHash})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	const step = 15 * 60_000
	now := int64(6 * 3_600_000)
	for at := int64(0); at <= now; at += step {
		app := engine.Appender(t.Context())
		_, err := app.Append(0, promlabels.FromStrings("__name__", "up", "pod", "steady"), 0, at, 1, nil, nil, storage.AppendV2Options{})
		require.NoError(t, err)
		require.NoError(t, app.Commit())
		require.NoError(t, engine.Compact(t.Context()))
	}
	window := [2]int64{2 * 3_600_000, 4*3_600_000 - 1}
	pods := func() []string {
		q, err := engine.Querier(window[0], window[1])
		require.NoError(t, err)
		defer func() { require.NoError(t, q.Close()) }()
		values, _, err := q.LabelValues(t.Context(), "pod", nil)
		require.NoError(t, err)
		return values
	}
	require.Equal(t, []string{"steady"}, pods())
	require.Contains(t, engine.store.rangeLabels.sets(), window[0])
	require.Equal(t, []string{"steady"}, pods())
	app := engine.Appender(t.Context())
	_, err = app.Append(0, promlabels.FromStrings("__name__", "up", "pod", "late"), 0, window[0]+60_000, 1, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())
	// Like the TSDB's, which only has it in its out-of-order head until a compaction writes it to a block.
	require.Equal(t, []string{"steady"}, pods())
	require.NoError(t, engine.CompactOOOHead(t.Context()))
	require.Equal(t, []string{"late", "steady"}, pods())
}

// The series the engine evicted for being idle are still in the TSDB's head, which every lookup of a window overlapping
// it sees whatever their samples' times: rounding the window to block ranges doesn't bring them all back.
func TestIdleEvictedSeriesSeenByRecentLookups(t *testing.T) {
	engine, now := pastWindowEngine(t, 300)
	q, err := engine.Querier(now-60_000, now)
	require.NoError(t, err)
	recent, _, err := q.LabelValues(t.Context(), "pod", nil)
	require.NoError(t, err)
	require.NoError(t, q.Close())
	// The pods of the generation replaced an hour before, which no sample of the last hour has.
	require.Contains(t, recent, "pod-30-0")
	unfiltered, checked := unfilteredAndChecked(t, engine, now-60_000, now, "pod")
	require.Equal(t, checked, unfiltered)
}

// The head compactions' and the out-of-order head's blocks keep no series: nothing looks them up. The idle evictions'
// keep theirs, which the appends and the head lookups find evicted series in.
func TestOnlyIdleAndSelectedBlocksKeepTheirSeries(t *testing.T) {
	engine, _ := pastWindowEngine(t, 200)
	kinds := map[byte][2]int{}
	for _, block := range engine.store.headView().blocks {
		counts := kinds[block.kind()]
		counts[map[bool]int{false: 0, true: 1}[len(block.series) > 0]]++
		kinds[block.kind()] = counts
	}
	require.Positive(t, kinds[blockInOrder][0], "in-order blocks")
	require.Zero(t, kinds[blockInOrder][1], "in-order blocks with series")
	require.Positive(t, kinds[blockIdleEvicted][1], "idle eviction blocks with series")
	require.Zero(t, kinds[blockIdleEvicted][0], "idle eviction blocks without series")
}

// The ranges' labels are built while series come, go and get compacted into new blocks.
func TestRangeLabelsWhileWriting(t *testing.T) {
	engine, now := pastWindowEngine(t, 500)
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
		for _, window := range [][2]int64{{0, now - 3*3_600_000}, {0, now + 3*3_600_000}} {
			q, err := engine.Querier(window[0], window[1])
			require.NoError(t, err)
			_, _, err = q.LabelValues(t.Context(), "pod", nil)
			require.NoError(t, err)
			_, _, err = q.LabelNames(t.Context(), nil)
			require.NoError(t, err)
			require.NoError(t, q.Close())
		}
	}
}

// rangeLabelsBytes is what the ranges' labels keep: each distinct string once, as ranges share them, the slices'
// entries, and the maps by name.
func rangeLabelsBytes(sets map[int64]*rangeLabels) (total, strings, entries int) {
	seen := map[*byte]struct{}{}
	for _, set := range sets {
		byID := map[uint32]rangeValues{}
		if values := set.values.Load(); values != nil {
			byID = *values
		}
		total += 48*len(byID) + 48
		var names []string
		if found := set.names.Load(); found != nil {
			names = *found
		}
		total += 16 * cap(names)
		for _, found := range byID {
			values := found.values
			for _, s := range values {
				if _, ok := seen[unsafe.StringData(s)]; !ok && len(s) > 0 {
					seen[unsafe.StringData(s)] = struct{}{}
					strings += len(s)
				}
			}
			entries += len(values)
			total += 16 * cap(values)
		}
	}
	return total + strings, strings, entries
}

// BenchmarkRangeLabelsMemory reports, by series in the head, what the ranges' labels keep once a lookup without
// matchers of the hours before the head built those of its ranges: counted, and as the heap's growth.
func BenchmarkRangeLabelsMemory(b *testing.B) {
	for _, live := range []int{20_000, 100_000} {
		b.Run(fmt.Sprintf("series=%d", live), func(b *testing.B) {
			for b.Loop() {
				engine, now := pastWindowEngine(b, live)
				heap := func() uint64 {
					runtime.GC()
					runtime.GC()
					var stats runtime.MemStats
					runtime.ReadMemStats(&stats)
					return stats.HeapAlloc
				}
				before := heap()
				q, err := engine.Querier(0, now-2*3_600_000)
				require.NoError(b, err)
				_, _, err = q.LabelNames(b.Context(), nil)
				require.NoError(b, err)
				for _, label := range []string{"__name__", "pod", "job"} {
					_, _, err = q.LabelValues(b.Context(), label, nil)
					require.NoError(b, err)
				}
				require.NoError(b, q.Close())
				after := heap()
				built := engine.store.rangeLabels.sets()
				counted, strs, entries := rangeLabelsBytes(built)
				sets := len(built)
				b.ReportMetric(float64(counted)/float64(live), "counted-B/series")
				b.ReportMetric(float64(int64(after)-int64(before))/float64(live), "heap-B/series")
				b.ReportMetric(float64(strs)/float64(live), "strings-B/series")
				b.ReportMetric(float64(entries)/float64(live), "entries/series")
				b.ReportMetric(float64(sets), "ranges")
				require.NoError(b, engine.Close())
			}
		})
	}
}

// BenchmarkRangeLabelLookups is the label browsers' lookups without matchers, recent and of hours in the past, by the
// TSDB and by the engine, with the ranges' labels found once, and found for every lookup, as a range's first lookup
// does.
func BenchmarkRangeLabelLookups(b *testing.B) {
	const hour = int64(3_600_000)
	cases := []labelRequestCase{
		{name: "names_recent", start: 5 * hour, end: 6 * hour},
		{name: "names_past", start: 0, end: 4 * hour},
		{name: "metric_names_recent", label: "__name__", start: 5 * hour, end: 6 * hour},
		{name: "metric_names_past", label: "__name__", start: 0, end: 4 * hour},
		{name: "cluster_past", label: "deployment_cluster", start: 0, end: 4 * hour},
		{name: "pod_past", label: "pod", start: 0, end: 4 * hour},
		{name: "pod_recent", label: "pod", start: 5 * hour, end: 6 * hour},
		// Windows ending before the range the head starts in, as past windows are once the head is truncated on a range
		// boundary, which a compaction truncates it on.
		{name: "names_closed", start: 0, end: 4*hour - 1},
		{name: "metric_names_closed", label: "__name__", start: 0, end: 4*hour - 1},
		{name: "pod_closed", label: "pod", start: 0, end: 4*hour - 1},
		// A week, most of whose ranges are before the retention, as Grafana's metric browser asks.
		{name: "metric_names_week", label: "__name__", start: 6*hour - 7*24*hour, end: 6 * hour},
	}
	// mimirengine-first is a window's first lookup, which finds its ranges' labels, as when a range closes.
	for _, backend := range []string{"prometheus", "mimirengine", "mimirengine-first"} {
		b.Run(backend, func(b *testing.B) {
			first := backend == "mimirengine-first"
			head := labelRequestHead(b, map[bool]string{true: "mimirengine", false: backend}[first], 50_000)
			for _, tc := range cases {
				b.Run(tc.name, func(b *testing.B) {
					b.ReportAllocs()
					lookup := func() {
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
					if backend == "mimirengine" {
						lookup()
					}
					for b.Loop() {
						if first {
							head.(*Engine).store.rangeLabels.publish(nil)
						}
						lookup()
					}
				})
			}
		})
	}
}

func TestMergeSorted(t *testing.T) {
	lists := [][]string{{"a", "c", "e"}, {}, {"b", "c"}, {"a", "d", "f"}, {"c"}, {"g"}}
	require.Equal(t, []string{"a", "b", "c", "d", "e", "f", "g"}, mergeSorted(lists, 0))
	require.Equal(t, []string{"a", "b", "c"}, mergeSorted(lists, 3))
	require.Equal(t, []string{"a"}, mergeSorted([][]string{{"a", "b"}}, 1))
	require.Nil(t, mergeSorted([][]string{{}, nil}, 0))
}

// A lookup's lists: one per shard, cold block and range, mostly of the same values.
func BenchmarkMergeSorted(b *testing.B) {
	for _, count := range []int{8, 64, 256} {
		for _, limit := range []int{0, 10_000} {
			b.Run(fmt.Sprintf("lists=%d/limit=%d", count, limit), func(b *testing.B) {
				lists := make([][]string, count)
				for i := range lists {
					for v := range 12_000 {
						if (v+i)%5 != 0 {
							lists[i] = append(lists[i], fmt.Sprintf("metric_%06d", v))
						}
					}
				}
				b.ReportAllocs()
				for b.Loop() {
					mergeSorted(lists, limit)
				}
			})
		}
	}
}

// A prune drops only the sets of the ranges it may have dropped data from: rebuilding every range of a large tenant
// held its lookups for seconds.
func TestRangeLabelsKeptAfterThePruneCutoff(t *testing.T) {
	engine, now := pastWindowEngine(t, 300)
	const hour = 3_600_000
	start, end := now-13*hour, now-3*hour
	unfilteredAndChecked(t, engine, start, end, "pod")
	c := &engine.store.rangeLabels
	before := maps.Clone(c.sets())
	require.Greater(t, len(before), 2)
	starts := slices.Sorted(maps.Keys(before))
	cutoff := starts[1]
	c.pruned(cutoff)
	unfiltered, checked := unfilteredAndChecked(t, engine, start, end, "pod")
	require.Equal(t, checked, unfiltered)
	for _, rangeStart := range starts {
		if rangeStart < cutoff {
			require.NotSame(t, before[rangeStart], c.sets()[rangeStart], "built again")
		} else {
			require.Same(t, before[rangeStart], c.sets()[rangeStart], "range %d of %v, cutoff %d", rangeStart, starts, cutoff)
		}
	}
}

// BenchmarkRangeLabelFirstLookupsConcurrently is a burst of lookups of a week whose ranges no lookup found the labels
// of yet, as dashboards' variables and metric browsers send: the same label many times at once, and many labels.
func BenchmarkRangeLabelFirstLookupsConcurrently(b *testing.B) {
	const hour = int64(3_600_000)
	head := labelRequestHead(b, "mimirengine", 50_000)
	start, end := 6*hour-7*24*hour, 6*hour
	same := slices.Repeat([]string{"__name__"}, 16)
	// "" is the names.
	many := slices.Repeat([]string{"__name__", "pod", "service_name", "deployment_cluster", "peer_service", ""}, 3)
	for _, tc := range []struct {
		name   string
		labels []string
	}{{"same_label", same}, {"many_labels", many}} {
		b.Run(tc.name, func(b *testing.B) {
			errs := make([]error, len(tc.labels))
			for b.Loop() {
				head.(*Engine).store.rangeLabels.publish(nil)
				var wg sync.WaitGroup
				for i, label := range tc.labels {
					wg.Add(1)
					go func() {
						defer wg.Done()
						q, err := head.Querier(start, end)
						if err != nil {
							errs[i] = err
							return
						}
						if label == "" {
							_, _, err = q.LabelNames(b.Context(), nil)
						} else {
							_, _, err = q.LabelValues(b.Context(), label, &storage.LabelHints{Limit: 10000})
						}
						errs[i] = errors.Join(err, q.Close())
					}()
				}
				wg.Wait()
				for _, err := range errs {
					require.NoError(b, err)
				}
			}
		})
	}
}

// BenchmarkHeadWindowLabelLookups is the label browsers' lookups of the last hour, which the head's index answers with
// the series that left it for being idle, of an engine with as many shards as an ingester's, and metric names a
// limited lookup has to merge many of.
func BenchmarkHeadWindowLabelLookups(b *testing.B) {
	const hour = int64(3_600_000)
	for _, backend := range []string{"prometheus", "mimirengine"} {
		b.Run(backend, func(b *testing.B) {
			head := labelRequestHeadWith(b, backend, 100_000, 64, 12_000)
			for _, label := range []string{"", "__name__", "service_name"} {
				b.Run("label="+map[bool]string{true: "names", false: label}[label == ""], func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						q, err := head.Querier(5*hour, 6*hour)
						if err != nil {
							b.Fatal(err)
						}
						if label == "" {
							_, _, err = q.LabelNames(b.Context(), nil)
						} else {
							_, _, err = q.LabelValues(b.Context(), label, &storage.LabelHints{Limit: 10000})
						}
						if err = errors.Join(err, q.Close()); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}

// The head windows' lookups keep the cold blocks' labels and the shards' merged metric names, which follow the series
// leaving the head for the cold blocks, idle or by head compaction, coming back, and new metric names.
func TestHeadWindowLabelCachesFollowChanges(t *testing.T) {
	engine, now := pastWindowEngine(t, 400)
	const step = 15 * 60_000
	for round := range 12 {
		for _, window := range [][2]int64{{now - 60_000, now}, {now - 3_600_000, now}, {now - 3*3_600_000, now}} {
			// Twice: the first lookup keeps what the second finds.
			for range 2 {
				unfiltered, checked := unfilteredAndChecked(t, engine, window[0], window[1], "__name__", "job", "pod")
				require.Equal(t, checked, unfiltered, "round %d window %v", round, window)
			}
		}
		now += step
		app := engine.Appender(t.Context())
		for n := range 400 {
			// Series stop and come back, under metric names that come and go.
			if (n+round)%3 == 0 {
				continue
			}
			lset := promlabels.FromStrings("__name__", fmt.Sprintf("metric_%d", (n+round*7)%60), "job", fmt.Sprintf("job-%d", n%10), "pod", fmt.Sprintf("pod-%d-%d", n, round/4))
			_, err := app.Append(0, lset, 0, now, 1, nil, nil, storage.AppendV2Options{})
			require.NoError(t, err)
		}
		// A metric name of a sample once, which only the cold blocks have once its series left the head.
		_, err := app.Append(0, promlabels.FromStrings("__name__", fmt.Sprintf("once_%d", round), "job", fmt.Sprintf("once-%d", round)), 0, now, 1, nil, nil, storage.AppendV2Options{})
		require.NoError(t, err)
		require.NoError(t, app.Commit())
		require.NoError(t, engine.Compact(t.Context()))
	}
}

// A series the head compaction takes to the cold blocks is still seen by the window it was seen by from the head, which
// the kept cold labels of the window follow.
func TestHeadWindowColdLabelsFollowTheHeadCompaction(t *testing.T) {
	engine, err := OpenEngine(t.TempDir(), "tenant", EngineOptions{Shards: 4, TimelyCompaction: true, SecondaryHashFunction: secondaryHash})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	const step, hour = 15 * 60_000, 3_600_000
	appendUpTo := func(from, to int64) {
		for at := from; at <= to; at += step {
			app := engine.Appender(t.Context())
			_, err := app.Append(0, promlabels.FromStrings("__name__", "up", "pod", "steady"), 0, at, 1, nil, nil, storage.AppendV2Options{})
			require.NoError(t, err)
			if at <= hour {
				_, err = app.Append(0, promlabels.FromStrings("__name__", "gone", "pod", "leaving"), 0, at, 1, nil, nil, storage.AppendV2Options{})
				require.NoError(t, err)
			}
			require.NoError(t, app.Commit())
			require.NoError(t, engine.Compact(t.Context()))
		}
	}
	lookups := func() {
		for range 2 {
			unfiltered, checked := unfilteredAndChecked(t, engine, 0, 3*hour, "__name__", "pod")
			require.Equal(t, checked, unfiltered)
			require.Contains(t, unfiltered["__name__"], "gone")
		}
	}
	appendUpTo(0, 3*hour)
	lookups()
	appendUpTo(3*hour+step, 4*hour+hour/2)
	require.Equal(t, int64(2*hour), engine.store.headView().truncatedTo-engine.store.headView().truncatedTo%(2*hour))
	lookups()
}

// Exercise IDs beyond the inline bitmap and ensure that callers cannot
// mutate the cached names of a closed range.
func TestLabelNamesWideAcrossRanges(t *testing.T) {
	e, err := OpenEngine(t.TempDir(), "synthetic", EngineOptions{Shards: 4, TimelyCompaction: true})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, e.Close()) })
	const hour = int64(3_600_000)
	want := []string{"__name__"}
	for i := range 1100 {
		want = append(want, fmt.Sprintf("wide_%04d", i))
	}
	for _, ts := range []int64{0, 3 * hour, 6 * hour} {
		app := e.Appender(t.Context())
		for _, name := range want[1:] {
			ls := promlabels.FromStrings("__name__", "wide", name, "a")
			_, err := app.Append(0, ls, 0, ts, 1, nil, nil, storage.AppendV2Options{})
			require.NoError(t, err)
		}
		require.NoError(t, app.Commit())
		require.NoError(t, e.Compact(t.Context()))
	}
	for _, window := range [][2]int64{{0, hour}, {5 * hour, 6 * hour}, {0, 6 * hour}} {
		q, err := e.Querier(window[0], window[1])
		require.NoError(t, err)
		for _, matchers := range [][]*promlabels.Matcher{nil, nil, {eq("__name__", "wide")}} {
			got, _, err := q.LabelNames(t.Context(), nil, matchers...)
			require.NoError(t, err)
			require.Equal(t, want, got)
			got[0] = "changed"
		}
		require.NoError(t, q.Close())
	}
}

func TestMergeSortedScratch(t *testing.T) {
	var lists [][]string
	set := map[string]struct{}{}
	for i := range 17 {
		var list []string
		for j := range 800 {
			if (i+j)%4 == 0 {
				continue
			}
			v := fmt.Sprintf("%05d", j+i)
			list = append(list, v)
			set[v] = struct{}{}
		}
		lists = append(lists, list)
	}
	want := slices.Sorted(maps.Keys(set))
	for _, limit := range []int{0, 1, 129, 256, 511, 800, 900} {
		got := mergeSorted(lists, limit)
		// Further queries reuse the intermediate buffers, never the result.
		mergeSorted(lists[1:], limit)
		require.Equal(t, limited(want, limit), got)
	}
	repeated := [][]string{want, want, want, want}
	got := mergeSorted(repeated, 0)
	got[0] = "modified"
	require.NotEqual(t, got[0], want[0])
}

func TestMergeAny(t *testing.T) {
	disjoint := [][]string{{"a", "e"}, {"b", "f", "g"}, {}, {"c", "h", "i", "j"}, {"d"}}
	same := [][]string{{"a", "b", "c"}, {"a", "b", "c"}, {"a", "b", "d"}, {"e"}}
	for _, lists := range [][][]string{disjoint, same, {{"a", "b"}}, {nil, {}}, {}} {
		all := mergeSorted(lists, 0)
		require.Equal(t, all, mergeAny(lists, 0))
		for limit := 1; limit <= len(all)+1; limit++ {
			before := make([][]string, len(lists))
			for i := range lists {
				before[i] = slices.Clone(lists[i])
			}
			got := mergeAny(lists, limit)
			require.Len(t, got, min(limit, len(all)))
			require.Subset(t, all, got)
			require.True(t, slices.IsSorted(got))
			require.Len(t, slices.Compact(slices.Clone(got)), len(got), "no value twice")
			if len(got) > 0 {
				got[0] = "modified"
			}
			require.Equal(t, before, lists, "the lists may be cached ones")
		}
	}
	require.Equal(t, []string{"c", "h", "i"}, mergeAny(disjoint, 3), "one list has enough")
}

func TestHeadLabelNamesFollowNewNames(t *testing.T) {
	e, err := OpenEngine(t.TempDir(), "synthetic", EngineOptions{Shards: 4})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, e.Close()) })
	want := []string{"__name__"}
	for _, name := range []string{"zone", "cluster", "pod"} {
		app := e.Appender(t.Context())
		_, err := app.Append(0, promlabels.FromStrings("__name__", "metric", name, "value"), 0, 1000, 1, nil, nil, storage.AppendV2Options{})
		require.NoError(t, err)
		require.NoError(t, app.Commit())
		want = append(want, name)
		slices.Sort(want)
		for range 2 {
			q, err := e.Querier(0, 2000)
			require.NoError(t, err)
			got, _, err := q.LabelNames(t.Context(), nil)
			require.NoError(t, err)
			require.NoError(t, q.Close())
			require.Equal(t, want, got)
			got[0] = "modified by the caller"
		}
	}
}

func TestShardWalksVisitEveryShardOnce(t *testing.T) {
	e, err := OpenEngine(t.TempDir(), "synthetic", EngineOptions{Shards: 16})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, e.Close()) })
	app := e.Appender(t.Context())
	for n := range 3000 {
		metric := "large"
		if n%100 == 0 {
			metric = "small"
		}
		_, err := app.Append(0, promlabels.FromStrings("__name__", metric, "pod", fmt.Sprint(n)), 0, 1000, 1, nil, nil, storage.AppendV2Options{})
		require.NoError(t, err)
	}
	require.NoError(t, app.Commit())
	for _, budget := range []time.Duration{0, 1, time.Microsecond, 5 * time.Microsecond, time.Hour} {
		visits := make([]int, 16)
		e.store.perShardWithColdWithin(budget, func(shard int, _ *tenant, _ *shardRead) { visits[shard]++ })
		require.Equal(t, slices.Repeat([]int{1}, 16), visits, "budget %s", budget)
	}
	q, err := e.Querier(0, 2000)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, q.Close()) })
	for metric, count := range map[string]int{"small": 30, "large": 2970, "absent": 0} {
		names, _, err := q.LabelNames(t.Context(), nil, eq("__name__", metric))
		require.NoError(t, err)
		values, _, err := q.LabelValues(t.Context(), "pod", nil, eq("__name__", metric))
		require.NoError(t, err)
		require.Len(t, values, count, metric)
		if count == 0 {
			require.Empty(t, names)
			continue
		}
		require.Equal(t, []string{"__name__", "pod"}, names, metric)
	}
}
