// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"context"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/grafana/dskit/services"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/mimirengine"
	mimir_tsdb "github.com/grafana/mimir/pkg/storage/tsdb"
)

// BenchmarkIngester_QueryStreamSmallSelects measures the cost of small queries across different shard counts.
func BenchmarkIngester_QueryStreamSmallSelects(b *testing.B) {
	const (
		metrics          = 1000
		seriesPerMetric  = 100
		jobsPerMetric    = 10
		samplesPerSeries = 240
		interval         = 15_000
	)
	for _, engine := range []struct {
		name      string
		engine    string
		maxSeries int
	}{
		{"tsdb", mimir_tsdb.EnginePrometheus, 0},
		{"mimirengine/shards=16", mimir_tsdb.EngineMimirEngine, 0},
		{"mimirengine/shards=64", mimir_tsdb.EngineMimirEngine, 2_000_000},
	} {
		b.Run(engine.name, func(b *testing.B) {
			cfg := defaultIngesterTestConfig(b)
			cfg.BlocksStorageConfig.TSDB.Engine = engine.engine
			limits := defaultLimitsTestConfig()
			limits.MaxGlobalSeriesPerMetric = 0
			limits.MaxGlobalSeriesPerUser = engine.maxSeries
			ingester, r, err := prepareIngesterWithBlocksStorageAndLimits(b, cfg, limits, nil, b.TempDir(), nil)
			require.NoError(b, err)
			startAndWaitHealthy(b, ingester, r)
			b.Cleanup(func() { require.NoError(b, services.StopAndAwaitTerminated(context.Background(), ingester)) })

			ctx := user.InjectOrgID(context.Background(), userID)
			now := time.Now().UnixMilli()
			start := now - samplesPerSeries*interval
			for sample := range samplesPerSeries {
				at := start + int64(sample)*interval
				series := make([]mimirpb.PreallocTimeseries, 0, metrics*seriesPerMetric)
				for metric := range metrics {
					for n := range seriesPerMetric {
						series = append(series, mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
							Labels: []mimirpb.LabelAdapter{
								{Name: model.MetricNameLabel, Value: fmt.Sprintf("metric_%d", metric)},
								{Name: "job", Value: fmt.Sprintf("job-%d", n%jobsPerMetric)},
								{Name: "pod", Value: fmt.Sprintf("pod-%d", n)},
							},
							Samples: []mimirpb.Sample{{TimestampMs: at, Value: float64(sample)}},
						}})
					}
				}
				_, err := ingester.Push(ctx, &mimirpb.WriteRequest{Timeseries: series, Source: mimirpb.API})
				require.NoError(b, err)
			}

			for _, tc := range []struct {
				name string
				span int64
				job  bool
			}{
				{"series=10/range=5m", 5 * 60_000, true},
				{"series=10/range=1h", 60 * 60_000, true},
				{"series=100/range=5m", 5 * 60_000, false},
			} {
				b.Run(tc.name, func(b *testing.B) {
					stream := &mockQueryStreamServer{ctx: ctx}
					n := 0
					b.ReportAllocs()
					for b.Loop() {
						// Another metric each time, as the requests of an ingester are of many.
						matchers := []*client.LabelMatcher{{Type: client.EQUAL, Name: model.MetricNameLabel, Value: fmt.Sprintf("metric_%d", n%metrics)}}
						if tc.job {
							matchers = append(matchers, &client.LabelMatcher{Type: client.EQUAL, Name: "job", Value: fmt.Sprintf("job-%d", n%jobsPerMetric)})
						}
						n++
						if err := ingester.QueryStream(&client.QueryRequest{StartTimestampMs: now - tc.span, EndTimestampMs: now, Matchers: matchers}, stream); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}

// Alternating sample types force a chunk boundary at every sample without a long time range.
func denseStreamEngine(t testing.TB, series, samples int) *mimirengine.Engine {
	t.Helper()
	return denseStreamEngineWithInterval(t, series, samples, 1, 0)
}

func denseStreamEngineWithInterval(t testing.TB, series, samples int, interval, window int64) *mimirengine.Engine {
	t.Helper()
	e, err := mimirengine.OpenEngine(t.TempDir(), "synthetic", mimirengine.EngineOptions{Shards: 4, OutOfOrderTimeWindowMs: window})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, e.Close()) })
	h := streamTestHistogram(1)
	for n := range series {
		lset := labels.FromStrings("__name__", "dense", "id", fmt.Sprint(n))
		app := e.Appender(t.Context())
		var ref storage.SeriesRef
		for i := range samples {
			if i%2 == 0 {
				ref, err = app.Append(ref, lset, 0, int64(i)*interval, float64(i), nil, nil, storage.AppendV2Options{})
			} else {
				ref, err = app.Append(ref, lset, 0, int64(i)*interval, 0, h, nil, storage.AppendV2Options{})
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		require.NoError(t, app.Commit())
	}
	return e
}

func BenchmarkMimirEngineDenseStream(b *testing.B) {
	const series, samples = 128, 8192
	benchmarkDenseStream(b, denseStreamEngine(b, series, samples), series, samples, samples)
}

func BenchmarkMimirEngineDenseStreamOutOfOrder(b *testing.B) {
	const series, samples, late = 128, 8192, 16
	const end = 2 * samples
	e := denseStreamEngineWithInterval(b, series, samples, 2, end)
	addLate := func(first, count int) {
		app := e.Appender(b.Context())
		h := streamTestHistogram(1)
		for n := range series {
			lset := labels.FromStrings("__name__", "dense", "id", fmt.Sprint(n))
			for i := range count {
				ts := int64(first + i*256)
				if i%2 == 0 {
					_, err := app.Append(0, lset, 0, ts, 1, nil, nil, storage.AppendV2Options{})
					require.NoError(b, err)
				} else {
					_, err := app.Append(0, lset, 0, ts, 0, h, nil, storage.AppendV2Options{})
					require.NoError(b, err)
				}
			}
		}
		require.NoError(b, app.Commit())
	}
	// Odd timestamps fit between the original samples without overwriting them.
	addLate(1, late)
	require.NoError(b, e.CompactOOOHead(b.Context()))
	b.Run("compacted", func(b *testing.B) {
		benchmarkDenseStream(b, e, series, samples+late, end)
	})
	addLate(samples+1, 1)
	b.Run("compacted_and_open", func(b *testing.B) {
		benchmarkDenseStream(b, e, series, samples+late+1, end)
	})
}

func benchmarkDenseStream(b *testing.B, e *mimirengine.Engine, series, samples int, end int64) {
	matchers := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "dense")}
	engine := mimirengineEngine{mimirengineHead: &mimirengineHead{Engine: e}}
	hints := initSelectHints(0, end)
	stream := &failingQueryStream{mockQueryStreamServer: mockQueryStreamServer{ctx: b.Context()}}
	run := func(send func(*client.QueryStreamResponse) error) {
		stream.send = send
		stats, err := engine.queryStream(hints, matchers, false, 64, stream)
		if err != nil || stats.Series != series || stats.Chunks != series*samples || stats.Samples != stats.Chunks {
			b.Fatalf("unexpected stream stats %+v, err %v", stats, err)
		}
	}

	// Sample a stalled first chunk send outside the timed loop. Allocation totals alone miss pooled slabs.
	live := func() int64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	before := live()
	var retained int64
	run(func(r *client.QueryStreamResponse) error {
		if retained == 0 && len(r.StreamingSeriesChunks) > 0 {
			retained = live() - before
		}
		return nil
	})
	b.ReportAllocs()
	for b.Loop() {
		run(func(*client.QueryStreamResponse) error { return nil })
	}
	b.ReportMetric(float64(retained), "retained-B/stream")
}

func BenchmarkMimirEngineActiveAppend(b *testing.B) {
	for _, mode := range []string{"float", "histogram", "mixed", "fast"} {
		b.Run(mode, func(b *testing.B) {
			cfg := defaultIngesterTestConfig(b)
			cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
			limits := defaultLimitsTestConfig()
			limits.NativeHistogramsIngestionEnabled = true
			limits.MaxGlobalSeriesPerMetric = 0
			i, r, err := prepareIngesterWithBlocksStorageAndLimits(b, cfg, limits, nil, b.TempDir(), nil)
			require.NoError(b, err)
			startAndWaitHealthy(b, i, r)
			ctx := user.InjectOrgID(b.Context(), userID)
			const size = 2000
			req := &mimirpb.WriteRequest{Timeseries: make([]mimirpb.PreallocTimeseries, size)}
			for n := range req.Timeseries {
				ts := &mimirpb.TimeSeries{Labels: []mimirpb.LabelAdapter{{Name: "__name__", Value: "metric"}, {Name: "pod", Value: fmt.Sprint(n)}}}
				if mode == "histogram" || (mode == "mixed" && n%10 == 0) {
					ts.Histograms = []mimirpb.Histogram{mimirpb.FromHistogramToHistogramProto(1, streamTestHistogram(1))}
				} else {
					ts.Samples = []mimirpb.Sample{{Value: 1}}
				}
				req.Timeseries[n].TimeSeries = ts
			}
			now := time.Now().Add(-time.Hour).UnixMilli()
			push := func() {
				now++
				for _, ts := range req.Timeseries {
					if len(ts.Samples) > 0 {
						ts.Samples[0].TimestampMs = now
						// A creation timestamp equal to the sample timestamp forces the appender without inserting a zero.
						if mode == "float" {
							ts.CreatedTimestamp = now
						}
					} else {
						ts.Histograms[0].Timestamp = now
					}
				}
				if err := i.PushWithCleanup(ctx, req, func() {}); err != nil {
					b.Fatal(err)
				}
			}
			push()
			b.ReportAllocs()
			for b.Loop() {
				push()
			}
			require.Equal(b, uint64(size), i.getTSDB(userID).engine().(mimirengineEngine).ActiveSeries(1).Total)
		})
	}
}
