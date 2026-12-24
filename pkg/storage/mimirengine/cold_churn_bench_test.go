// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"sync"
	"testing"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/chunks"
	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/labels"
)

// A tenant's cold blocks after hours of churn, as the merges leave them: a block whose series left the head long ago,
// and a merged one with the series that left since, of which a few did only minutes ago. The merged block's range
// reaches the present, so a query of the last minutes reads it, and the metric's series in it that ended hours before
// are most of its candidates.
const (
	churnNow         = int64(100 * realisticHoursMs)
	churnRetentionMs = 13 * realisticHoursMs
	// A chunk of 120 samples scraped every 15s.
	churnChunkMs = 30 * 60_000
	// The merged block has the series that left the head since then.
	churnMergedSince = churnNow - 7*realisticHoursMs
)

type churnSeries struct {
	labels     promlabels.Labels
	start, end int64
	// A gap in the series' samples, from the end of its first chunk to the start of its last one, when it left the
	// head and came back.
	gap bool
}

// churnShard is the cold series of a store shard: historical series of churn_metric and of other metrics that ended
// over the retention, a few of churn_metric that ended a minute ago, and recent_metric's, which all did.
func churnShard(shard, historical, recent int) []churnSeries {
	var out []churnSeries
	add := func(name, pod string, n int, start, end int64) {
		lset := promlabels.FromStrings("__name__", name, "job", fmt.Sprintf("job-%d", n%8), "namespace", fmt.Sprintf("ns-%d", n%16), "pod", pod)
		out = append(out, churnSeries{labels: lset, start: start, end: end, gap: n%11 == 0})
	}
	for n := range historical {
		// Ended between 13h and 30m ago, after living from 30m to 4h.
		x := uint64(shard*historical+n) * 0x9E3779B97F4A7C15
		end := churnNow - churnChunkMs - int64(x%uint64(churnRetentionMs-churnChunkMs))
		life := churnChunkMs + int64((x>>32)%uint64(7*churnChunkMs))
		start := max(end-life, churnNow-churnRetentionMs)
		name := "churn_metric"
		if n%2 == 1 {
			name = fmt.Sprintf("other_metric_%d", n%7)
		}
		add(name, fmt.Sprintf("pod-%d-%d", shard, n), n, start, end)
	}
	for n := range recent {
		add("churn_metric", fmt.Sprintf("recent-%d-%d", shard, n), n, churnNow-6*realisticHoursMs, churnNow-60_000)
	}
	for n := range 4 * recent {
		add("recent_metric", fmt.Sprintf("recent-%d-%d", shard, n), n, churnNow-2*realisticHoursMs, churnNow-60_000)
	}
	return out
}

// chunkBounds is a series' chunks' time bounds, one every churnChunkMs from its start.
func (s churnSeries) chunkBounds() [][2]int64 {
	var bounds [][2]int64
	for from := s.start; from <= s.end; from += churnChunkMs {
		bounds = append(bounds, [2]int64{from, min(from+churnChunkMs-15_000, s.end)})
	}
	if s.gap && len(bounds) > 2 {
		bounds = [][2]int64{bounds[0], bounds[len(bounds)-1]}
	}
	return bounds
}

func (s churnSeries) hasDataIn(start, end int64) bool {
	for _, b := range s.chunkBounds() {
		if b[0] <= end && b[1] >= start {
			return true
		}
	}
	return false
}

// churnFrozen is the series as a cold block has them, with chunks written to disk, or with made-up references when
// disk is nil.
func churnFrozen(b testing.TB, series []churnSeries, disk *chunks.DiskMapper) []frozenSeries {
	chunk := chunkenc.NewXORChunk()
	app, err := chunk.Appender()
	require.NoError(b, err)
	app.Append(0, 0, 1)
	data := chunk.Bytes()
	out := make([]frozenSeries, len(series))
	var reference uint64
	for index, s := range series {
		bounds := s.chunkBounds()
		metas := make([]ChunkMeta, len(bounds))
		for at, bound := range bounds {
			ref := reference
			reference += uint64(len(data))
			if disk != nil {
				ref, err = disk.Write(data, bound[1])
				require.NoError(b, err)
			}
			metas[at] = ChunkMeta{Ref: ref, MinTime: bound[0], MaxTime: bound[1], Len: uint32(len(data)), Encoding: xorEncoding}
		}
		var pairs [][2]string
		s.labels.Range(func(l promlabels.Label) { pairs = append(pairs, [2]string{l.Name, l.Value}) })
		out[index] = frozenSeries{tenant: "synthetic", labels: labels.FromSorted(pairs), chunks: chunkListFromMetas(metas)}
	}
	return out
}

// openChurnedCold opens an engine whose shards each have the cold blocks of churnShard, in files, and a few live series
// of churn_metric in memory. It returns the cold series of every shard.
func openChurnedCold(b testing.TB, shards, historical, recent int) (*Engine, []churnSeries) {
	e, err := OpenEngine(b.TempDir(), "synthetic", EngineOptions{Shards: shards})
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, e.Close()) })
	var all []churnSeries
	for index, shard := range e.store.shards {
		series := churnShard(index, historical, recent)
		all = append(all, series...)
		var older, merged []churnSeries
		for _, s := range series {
			if s.end < churnMergedSince {
				older = append(older, s)
			} else {
				merged = append(merged, s)
			}
		}
		shard.Lock()
		shard.createTenant()
		for id, rows := range [][]churnSeries{older, merged} {
			block, err := writeColdBlock(shard.cold.directory, uint64(id), churnFrozen(b, rows, shard.disk))
			require.NoError(b, err)
			shard.cold.blocks = append(shard.cold.blocks, block)
		}
		shard.cold.nextID = 2
		shard.cold.changed()
		layoutChanges.Add(1)
		shard.Unlock()
	}
	app := e.Appender(context.Background())
	for _, lset := range churnLive() {
		for ts := churnNow - 10*60_000; ts <= churnNow; ts += 15_000 {
			_, err := app.Append(0, lset, 0, ts, 1, nil, nil, storage.AppendV2Options{})
			require.NoError(b, err)
		}
	}
	require.NoError(b, app.Commit())
	return e, all
}

// churnLive is the series of churn_metric in memory, with samples in the last ten minutes.
func churnLive() []promlabels.Labels {
	out := make([]promlabels.Labels, 64)
	for n := range out {
		out[n] = promlabels.FromStrings("__name__", "churn_metric", "job", fmt.Sprintf("job-%d", n%8), "namespace", fmt.Sprintf("ns-%d", n%16), "pod", fmt.Sprintf("live-%d", n))
	}
	return out
}

type churnQuery struct {
	name       string
	start, end int64
	matchers   []*promlabels.Matcher
}

func churnQueries() []churnQuery {
	metric := eq("__name__", "churn_metric")
	return []churnQuery{
		// What most queries are: a few series over the last minutes.
		{"metric/5m", churnNow - 5*60_000, churnNow, []*promlabels.Matcher{metric}},
		// The pod regex isn't a finite set: the candidates are the metric's, which the regex is checked against.
		{"metric-pod-regex/5m", churnNow - 5*60_000, churnNow, []*promlabels.Matcher{metric, re("pod", ".+-1.*")}},
		{"metric-job/5m", churnNow - 5*60_000, churnNow, []*promlabels.Matcher{metric, eq("job", "job-3")}},
		{"metric/1h", churnNow - realisticHoursMs, churnNow, []*promlabels.Matcher{metric}},
		// Every series of the metric is in range.
		{"metric/24h", churnNow - 24*realisticHoursMs, churnNow, []*promlabels.Matcher{metric}},
		{"metric-job/24h", churnNow - 24*realisticHoursMs, churnNow, []*promlabels.Matcher{metric, eq("job", "job-3")}},
		// An hour in the past, which ended before the merged block's newest series.
		{"metric/past-1h", churnNow - 8*realisticHoursMs, churnNow - 7*realisticHoursMs, []*promlabels.Matcher{metric}},
		// Every series of the metric has samples in the last minutes.
		{"recent-metric/5m", churnNow - 5*60_000, churnNow, []*promlabels.Matcher{eq("__name__", "recent_metric")}},
	}
}

func selectChurned(tb testing.TB, e *Engine, q churnQuery) []StreamedSeries {
	querier, err := e.ChunkQuerier(q.start, q.end)
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = querier.Close() })
	got, err := querier.(*engineChunkQuerier).SelectStreamed(nil, q.matchers...)
	require.NoError(tb, err)
	return got
}

// BenchmarkColdSelectAfterChurn selects through the engine, like QueryStream, from the cold blocks a tenant's churn
// leaves after merges.
func BenchmarkColdSelectAfterChurn(b *testing.B) {
	e, _ := openChurnedCold(b, 16, 12_000, 4)
	for _, q := range churnQueries() {
		b.Run(q.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				querier, err := e.ChunkQuerier(q.start, q.end)
				if err != nil {
					b.Fatal(err)
				}
				got, err := querier.(*engineChunkQuerier).SelectStreamed(nil, q.matchers...)
				if err != nil {
					b.Fatal(err)
				}
				runtime.KeepAlive(got)
				if err := querier.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkColdSeriesAfterChurn is BenchmarkColdSelectAfterChurn's selects as a series request's, of labels only.
func BenchmarkColdSeriesAfterChurn(b *testing.B) {
	e, _ := openChurnedCold(b, 16, 12_000, 4)
	for _, q := range churnQueries() {
		b.Run(q.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				querier, err := e.Querier(q.start, q.end)
				if err != nil {
					b.Fatal(err)
				}
				set := querier.Select(context.Background(), true, nil, q.matchers...)
				for set.Next() {
				}
				if err := set.Err(); err != nil {
					b.Fatal(err)
				}
				if err := querier.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkColdSelectionAfterChurn is BenchmarkColdSelectAfterChurn's cold selection of one shard only.
func BenchmarkColdSelectionAfterChurn(b *testing.B) {
	cold := churnColdState(b)
	for _, q := range churnQueries() {
		compiled, err := compilePromMatchers(nil, q.matchers)
		require.NoError(b, err)
		b.Run(q.name, func(b *testing.B) {
			selection := takeColdSelection()
			defer selection.give()
			b.ReportAllocs()
			for b.Loop() {
				selection.reset()
				new(Store).selectCold("synthetic", cold, compiled, compiled, nil, selectorID(compiled), nil, q.start, q.end, retainedEverything, 0, selection)
			}
		})
	}
}

// churnColdState is the cold blocks of churnShard's first shard, in files.
func churnColdState(b *testing.B) *coldState {
	series := churnShard(0, 12_000, 4)
	var older, merged []churnSeries
	for _, s := range series {
		if s.end < churnMergedSince {
			older = append(older, s)
		} else {
			merged = append(merged, s)
		}
	}
	directory := b.TempDir()
	cold := &coldState{logger: slog.Default(), directory: directory}
	for id, rows := range [][]churnSeries{older, merged} {
		block, err := writeColdBlock(directory, uint64(id), churnFrozen(b, rows, nil))
		require.NoError(b, err)
		cold.blocks = append(cold.blocks, block)
	}
	cold.changed()
	b.Cleanup(func() { require.NoError(b, cold.close()) })
	return cold
}

// The selects of the churned blocks find the series with chunks in their range, which the series' chunks say.
func TestColdSelectAfterChurn(t *testing.T) {
	e, all := openChurnedCold(t, 4, 600, 3)
	for _, q := range churnQueries() {
		t.Run(q.name, func(t *testing.T) {
			var want []string
			for _, s := range all {
				if s.hasDataIn(q.start, q.end) && churnMatches(s.labels, q.matchers) {
					want = append(want, s.labels.String())
				}
			}
			if q.end >= churnNow-10*60_000 {
				for _, lset := range churnLive() {
					if churnMatches(lset, q.matchers) {
						want = append(want, lset.String())
					}
				}
			}
			require.NotEmpty(t, want)
			slices.Sort(want)
			// Twice: the first select of a series finds out what the second knows.
			for range 2 {
				var got []string
				for _, series := range selectChurned(t, e, q) {
					require.Positive(t, series.ChunkCount())
					for _, chunk := range series.Chunks(nil) {
						require.True(t, chunk.MinTime <= q.end && chunk.MaxTime >= q.start)
					}
					got = append(got, mimirpb.FromLabelAdaptersToLabels(series.AppendLabels(nil)).String())
				}
				slices.Sort(got)
				require.Equal(t, want, got)
				// And the series of a series request.
				querier, err := e.Querier(q.start, q.end)
				require.NoError(t, err)
				set := querier.Select(t.Context(), true, nil, q.matchers...)
				got = got[:0]
				for set.Next() {
					got = append(got, set.At().Labels().String())
				}
				require.NoError(t, set.Err())
				require.NoError(t, querier.Close())
				slices.Sort(got)
				require.Equal(t, want, got)
			}
		})
	}
}

// Selects that find out the same series' spans at once agree on them.
func TestColdSelectAfterChurnConcurrently(t *testing.T) {
	e, all := openChurnedCold(t, 2, 400, 3)
	queries := churnQueries()
	want := make([]int, len(queries))
	for at, q := range queries {
		for _, s := range all {
			if s.hasDataIn(q.start, q.end) && churnMatches(s.labels, q.matchers) {
				want[at]++
			}
		}
		if q.end >= churnNow-10*60_000 {
			for _, lset := range churnLive() {
				if churnMatches(lset, q.matchers) {
					want[at]++
				}
			}
		}
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for worker := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := range len(queries) * 2 {
				at := (worker + round) % len(queries)
				q := queries[at]
				querier, err := e.ChunkQuerier(q.start, q.end)
				if err != nil {
					errs <- err
					return
				}
				got, err := querier.(*engineChunkQuerier).SelectStreamed(nil, q.matchers...)
				if err == nil && len(got) != want[at] {
					err = fmt.Errorf("%s: %d series, want %d", q.name, len(got), want[at])
				}
				if closeErr := querier.Close(); err == nil {
					err = closeErr
				}
				if err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

func churnMatches(lset promlabels.Labels, matchers []*promlabels.Matcher) bool {
	for _, matcher := range matchers {
		if !matcher.Matches(lset.Get(matcher.Name)) {
			return false
		}
	}
	return true
}
