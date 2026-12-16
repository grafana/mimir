// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"fmt"
	"runtime"
	"testing"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/labels"
)

// A tenant's shards as compactions every minute leave them: the head's last compaction and what the merges made of the
// older ones, which have every metric, and blocks of the series idle evictions took out since, which have the metrics of
// the pods that went away. Merges keep a shard at coldTargetBlocks only while they keep up: each compaction adds a block
// before the merges run, the rewrites retention asks for every two hours go first, and the merges of every tenant of an
// ingester run one at a time, paced, so a shard holds from 5 blocks to tens of them.
const (
	tinyNames = 4000
	// The metrics of a pod, which every idle eviction's block has some of.
	tinyPodNames      = 600
	tinyShards        = 4
	tinySelectorCount = 256
	tinyNow           = int64(100 * realisticHoursMs)
	tinyLiveSamples   = 40
)

func tinyName(n int) string { return fmt.Sprintf("tiny_metric_%04d", n) }

// tinyColdSeries is a cold series of the metric, whose chunks of 30 minutes cover [from, to].
func tinyColdSeries(name, pod string, n int, from, to int64, ref uint64, length uint32) frozenSeries {
	pairs := [][2]string{{"__name__", name}, {"job", fmt.Sprintf("job-%d", n%8)}, {"namespace", fmt.Sprintf("ns-%d", n%16)}, {"pod", pod}}
	var metas []ChunkMeta
	for start := from; start <= to; start += churnChunkMs {
		metas = append(metas, ChunkMeta{Ref: ref, MinTime: start, MaxTime: min(start+churnChunkMs-15_000, to), Len: length, Encoding: xorEncoding})
	}
	return frozenSeries{tenant: "synthetic", labels: labels.FromSorted(pairs), chunks: chunkListFromMetas(metas)}
}

// openTinySelects opens an engine with blocks cold blocks in each shard and a few live series of every metric.
func openTinySelects(b testing.TB, blocks int) *Engine {
	e, err := OpenEngine(b.TempDir(), "synthetic", EngineOptions{Shards: tinyShards})
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, e.Close()) })
	for index, shard := range e.store.shards {
		// Every cold chunk is the same one: the selects read their references, not their data.
		chunk := chunkenc.NewXORChunk()
		app, err := chunk.Appender()
		require.NoError(b, err)
		app.Append(0, tinyNow-realisticHoursMs, 1)
		ref, err := shard.disk.Write(chunk.Bytes(), tinyNow)
		require.NoError(b, err)
		length := uint32(len(chunk.Bytes()))
		var rows [][]frozenSeries
		// The merges of the head's compactions over the retention, then the head's last compaction: every metric.
		for at, bounds := range [][2]int64{{tinyNow - 13*realisticHoursMs, tinyNow - 4*realisticHoursMs}, {tinyNow - 4*realisticHoursMs, tinyNow - 2*realisticHoursMs}} {
			var block []frozenSeries
			for name := range tinyNames {
				for n := range 3 {
					block = append(block, tinyColdSeries(tinyName(name), fmt.Sprintf("old-%d-%d-%d", index, at, n), n, bounds[0], bounds[1], uint64(ref), length))
				}
			}
			rows = append(rows, block)
		}
		// Idle evictions: each takes the series of a couple of pods that went away, which stopped 25 minutes before, or
		// more for the older ones, which merges folded together.
		for at := 2; at < blocks; at++ {
			var block []frozenSeries
			pods := 2
			if at == 2 {
				pods = 16
			}
			end := tinyNow - 25*60_000 - int64(blocks-at)*60_000
			for pod := range pods {
				for n := range 150 {
					name := (at*977 + pod*131 + n*7) % tinyPodNames
					block = append(block, tinyColdSeries(tinyName(name), fmt.Sprintf("gone-%d-%d-%d", index, at, pod), n, end-2*realisticHoursMs, end, uint64(ref), length))
				}
			}
			rows = append(rows, block)
		}
		shard.Lock()
		shard.createTenant()
		for id, block := range rows {
			built, err := buildColdBlock(shard.cold.directory, uint64(id), block)
			require.NoError(b, err)
			shard.cold.blocks = append(shard.cold.blocks, built)
		}
		shard.cold.nextID = uint64(len(rows))
		shard.cold.changed()
		layoutChanges.Add(1)
		shard.Unlock()
	}
	app := e.Appender(context.Background())
	for name := range tinyNames {
		for n := range 2 {
			lset := promlabels.FromStrings("__name__", tinyName(name), "job", fmt.Sprintf("job-%d", n%8), "namespace", fmt.Sprintf("ns-%d", (name+n)%16), "pod", fmt.Sprintf("live-%d", n))
			for sample := range tinyLiveSamples {
				_, err := app.Append(0, lset, 0, tinyNow-int64(tinyLiveSamples-sample)*15_000, 1, nil, nil, storage.AppendV2Options{})
				require.NoError(b, err)
			}
		}
	}
	require.NoError(b, app.Commit())
	return e
}

// tinySelectors are what rulers and dashboards send again and again: a metric and a matcher or two, half of them of a
// pod's metrics, which the idle evictions' blocks have.
func tinySelectors() [][]*promlabels.Matcher {
	out := make([][]*promlabels.Matcher, tinySelectorCount)
	for k := range out {
		name := tinyName(tinyPodNames + (k*7919)%(tinyNames-tinyPodNames))
		if k/4%2 == 0 {
			name = tinyName((k * 7919) % tinyPodNames)
		}
		switch k % 4 {
		case 0:
			out[k] = []*promlabels.Matcher{eq("__name__", name)}
		case 3:
			// A label no series has, which a dashboard's variable left out.
			out[k] = []*promlabels.Matcher{eq("__name__", name), promlabels.MustNewMatcher(promlabels.MatchNotEqual, "env", "prod")}
		case 1:
			out[k] = []*promlabels.Matcher{eq("__name__", name), eq("job", fmt.Sprintf("job-%d", k%8))}
		default:
			out[k] = []*promlabels.Matcher{eq("__name__", name), re("namespace", fmt.Sprintf("ns-%d|ns-%d", k%16, (k+5)%16)), eq("job", fmt.Sprintf("job-%d", k%8))}
		}
	}
	return out
}

// BenchmarkColdTinySelects selects like QueryStream the small selectors most queries are, over the last hour, which
// the newest cold blocks reach, from shards with a realistic number of cold blocks.
func BenchmarkColdTinySelects(b *testing.B) {
	selectors := tinySelectors()
	for _, blocks := range []int{5, 16, 48} {
		b.Run(fmt.Sprintf("blocks=%d", blocks), func(b *testing.B) {
			e := openTinySelects(b, blocks)
			start, end := tinyNow-realisticHoursMs, tinyNow
			// Once, so the blocks' lazily made indexes are as they are once the selectors came in.
			for _, matchers := range selectors {
				querier, err := e.ChunkQuerier(start, end)
				require.NoError(b, err)
				_, err = querier.(*engineChunkQuerier).SelectStreamed(nil, matchers...)
				require.NoError(b, err)
				require.NoError(b, querier.Close())
			}
			hits, misses := ColdCandidatesCacheCounts()
			series, at := 0, 0
			b.ReportAllocs()
			for b.Loop() {
				querier, err := e.ChunkQuerier(start, end)
				if err != nil {
					b.Fatal(err)
				}
				got, err := querier.(*engineChunkQuerier).SelectStreamed(nil, selectors[at%len(selectors)]...)
				if err != nil {
					b.Fatal(err)
				}
				series += len(got)
				runtime.KeepAlive(got)
				if err := querier.Close(); err != nil {
					b.Fatal(err)
				}
				at++
			}
			newHits, newMisses := ColdCandidatesCacheCounts()
			b.ReportMetric(float64(series)/float64(at), "series/op")
			if lookups := newHits - hits + newMisses - misses; lookups > 0 {
				b.ReportMetric(float64(lookups)/float64(at), "cold-lookups/op")
			}
		})
	}
}

// BenchmarkColdQueryIndexHeap reports what the cold blocks keep on the heap for their queries once a realistic mix of
// them came in: selects of a metric with matchers that accept the empty value or of names by a regex, and label names
// and values lookups, over the retention.
func BenchmarkColdQueryIndexHeap(b *testing.B) {
	e := openTinySelects(b, 16)
	coldSeries := 0
	for _, shard := range e.store.shards {
		for _, block := range shard.cold.blocks {
			coldSeries += block.seriesTotal()
		}
	}
	start, end := tinyNow-13*realisticHoursMs, tinyNow
	var selects [][]*promlabels.Matcher
	for n := range 64 {
		name := tinyName(n * 61 % tinyNames)
		selects = append(selects,
			[]*promlabels.Matcher{eq("__name__", name), promlabels.MustNewMatcher(promlabels.MatchNotEqual, "namespace", "ns-3")},
			[]*promlabels.Matcher{eq("__name__", name), re("pod", "|old-.*")},
			[]*promlabels.Matcher{re("__name__", fmt.Sprintf("tiny_metric_%03d.", n)), eq("job", "job-1")},
			[]*promlabels.Matcher{re("__name__", fmt.Sprintf("%s|%s", name, tinyName(n))), eq("job", "job-2")},
		)
	}
	selects = append(selects, []*promlabels.Matcher{re("pod", "gone-.*")})
	mix := func() {
		for _, matchers := range selects {
			querier, err := e.ChunkQuerier(start, end)
			require.NoError(b, err)
			_, err = querier.(*engineChunkQuerier).SelectStreamed(nil, matchers...)
			require.NoError(b, err)
			require.NoError(b, querier.Close())
		}
		querier, err := e.Querier(start, end)
		require.NoError(b, err)
		for _, name := range []string{"__name__", "pod", "namespace", "job"} {
			_, _, err := querier.LabelValues(context.Background(), name, nil)
			require.NoError(b, err)
			_, _, err = querier.LabelValues(context.Background(), name, nil, eq("job", "job-3"))
			require.NoError(b, err)
		}
		_, _, err = querier.LabelNames(context.Background(), nil)
		require.NoError(b, err)
		require.NoError(b, querier.Close())
	}
	// Twice, so what the pools of the selects hold is collected too: it is not what the blocks keep.
	var before, after runtime.MemStats
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&before)
	mix()
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&after)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		mix()
	}
	b.ReportMetric(float64(int64(after.HeapAlloc)-int64(before.HeapAlloc))/float64(coldSeries), "heap-B/cold-series")
}
