// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/prometheus/prometheus/model/histogram"
	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/ingest"
)

// BenchmarkEngineAppendParallel is BenchmarkEngineAppend with appenders committing at once, each its own series, like
// the ingester's concurrent requests of a tenant: what appenders share is what they wait on.
func BenchmarkEngineAppendParallel(b *testing.B) {
	const perRequest = 500
	head := benchHeads(b, 1, "mimirengine")["mimirengine"]
	refs := make([]storage.SeriesRef, benchSeries)
	lsets := make([]promlabels.Labels, benchSeries)
	app := head.Appender(context.Background())
	for n := range benchSeries {
		lsets[n] = benchLabels(n)
		refs[n], _ = app.GetRef(lsets[n], lsets[n].Hash())
	}
	require.NoError(b, app.Rollback())
	var workers, timestamps atomic.Int64
	timestamps.Store(benchInterval)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		// Each worker of a run owns a slice of the series; the timestamps grow across the runs, whose workers take
		// other slices.
		worker := int(workers.Add(1) - 1)
		from := (worker * perRequest) % benchSeries
		for pb.Next() {
			ts := timestamps.Add(benchInterval)
			app := head.Appender(context.Background())
			for n := from; n < from+perRequest && n < benchSeries; n++ {
				if _, err := app.Append(refs[n], lsets[n], 0, ts, 1, nil, nil, storage.AppendV2Options{}); err != nil {
					b.Error(err)
					return
				}
			}
			if err := app.Commit(); err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*perRequest), "ns/sample")
}

// BenchmarkEngineRecreateIdleEvicted re-creates series the engine evicted for being idle, with a sample each, as
// churning targets that come back do: their cold copies are within the appendable window. Every 40 iterations evict
// them again, untimed but slower as the cold blocks pile up: run it with a fixed count, such as -benchtime=120x.
func BenchmarkEngineRecreateIdleEvicted(b *testing.B) {
	const (
		minute     = int64(60_000)
		series     = 20_000
		perRequest = 500
	)
	engine, err := OpenEngine(b.TempDir(), "tenant", EngineOptions{Shards: 4, IdleEvictionMs: 25 * minute, SecondaryHashFunction: secondaryHash})
	require.NoError(b, err)
	b.Cleanup(func() { _ = engine.Close() })
	lsets := make([]promlabels.Labels, series)
	for n := range lsets {
		lsets[n] = benchLabels(n)
	}
	current := promlabels.FromStrings("__name__", "current", "pod", "x")
	appendAll := func(ts int64, from, to int) {
		app := engine.Appender(context.Background())
		for n := from; n < to; n++ {
			if _, err := app.Append(0, lsets[n], 0, ts, 1, nil, nil, storage.AppendV2Options{}); err != nil {
				b.Fatal(err)
			}
		}
		require.NoError(b, app.Commit())
	}
	// evict moves the head on past the idle timeout of the series last appended at ts, and evicts them.
	evict := func(ts int64) {
		app := engine.Appender(context.Background())
		_, err := app.Append(0, current, 0, ts+35*minute, 1, nil, nil, storage.AppendV2Options{})
		require.NoError(b, err)
		require.NoError(b, app.Commit())
		require.NoError(b, engine.Compact(context.Background()))
		require.Equal(b, uint64(1), engine.NumSeries(), "the idle series were evicted")
	}
	cycle := int64(1)
	appendAll(cycle*40*minute, 0, series)
	evict(cycle * 40 * minute)
	cycle++
	at := 0
	b.ResetTimer()
	for range b.N {
		if at == series {
			b.StopTimer()
			evict(cycle * 40 * minute)
			cycle, at = cycle+1, 0
			b.StartTimer()
		}
		appendAll(cycle*40*minute, at, at+perRequest)
		at += perRequest
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*perRequest), "ns/series")
}

// BenchmarkIngestRecordMixed appends records in which every fourth series has a native histogram, which the record's
// float path leaves to the caller, of series the engine has.
func BenchmarkIngestRecordMixed(b *testing.B) {
	const series, batch = 200_000, 2000
	withoutRefLeaksInstrumentation(b)
	engine := rw2Engine(b, series)
	h := &histogram.Histogram{Count: 3, Sum: 3, Schema: 0, PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []int64{3}}
	records := func(ts int64) [][]byte {
		var out [][]byte
		serializer := ingest.RecordSerializerFromVersion(2)
		for at := 0; at < series; at += batch {
			req := &mimirpb.WriteRequest{}
			for n := at; n < at+batch; n++ {
				entry := &mimirpb.TimeSeries{Labels: mimirpb.FromLabelsToLabelAdapters(rw2Labels(n))}
				if n%4 == 0 {
					entry.Histograms = []mimirpb.Histogram{mimirpb.FromHistogramToHistogramProto(ts, h)}
				} else {
					entry.Samples = []mimirpb.Sample{{TimestampMs: ts, Value: float64(n)}}
				}
				req.Timeseries = append(req.Timeseries, mimirpb.PreallocTimeseries{TimeSeries: entry})
			}
			recs, _, err := serializer.ToRecords("ingest", 0, "tenant", req, 64<<20)
			require.NoError(b, err)
			for _, rec := range recs {
				out = append(out, rec.Value)
			}
		}
		return out
	}
	var prepared [][][]byte
	for step := range 4 {
		prepared = append(prepared, records(int64(step+1)*15_000))
	}
	sink := &rw2Sink{}
	b.ReportAllocs()
	b.ResetTimer()
	step, at := 0, 0
	for range b.N {
		if left, _ := appendRW2(b, engine, prepared[step%len(prepared)][at], sink); len(left) != batch/4 {
			b.Fatal(fmt.Sprintf("%d left over", len(left)))
		}
		if at++; at == len(prepared[0]) {
			at, step = 0, step+1
			if step%len(prepared) == 0 {
				b.StopTimer()
				prepared = prepared[:0]
				for next := range 4 {
					prepared = append(prepared, records(int64(step+next+1)*15_000))
				}
				b.StartTimer()
			}
		}
	}
}
