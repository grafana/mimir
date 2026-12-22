// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/ingest"
	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/labels"
)

// rw2Labels is a series like a Kubernetes scrape's: a dozen labels, most of them of few values.
func rw2Labels(n int) promlabels.Labels {
	return promlabels.FromStrings(
		"__name__", fmt.Sprintf("container_metric_%d", n%300),
		"cluster", "synthetic-west-1",
		"container", fmt.Sprintf("container-%d", n%40),
		"endpoint", "http-metrics",
		"image", fmt.Sprintf("us-docker.pkg.dev/project/image-%d:v1.2.%d", n%40, n%7),
		"instance", fmt.Sprintf("10.132.%d.%d:9100", (n/256)%256, n%256),
		"job", fmt.Sprintf("namespace-%d/job-%d", n%30, n%60),
		"namespace", fmt.Sprintf("namespace-%d", n%30),
		"node", fmt.Sprintf("gke-synthetic-west-1-pool-%d", n%80),
		"pod", fmt.Sprintf("pod-%d-%x", n%2000, n*2654435761%65536),
		"service", fmt.Sprintf("service-%d", n%60),
	)
}

// rw2Records serializes series [from, from+count) of rw2Labels with one sample at ts each into version 2 records of
// batch series each, the way distributors write them.
func rw2Records(t testing.TB, from, count, batch int, ts int64) [][]byte {
	var records [][]byte
	serializer := ingest.RecordSerializerFromVersion(2)
	for at := from; at < from+count; at += batch {
		req := &mimirpb.WriteRequest{}
		for n := at; n < min(at+batch, from+count); n++ {
			req.Timeseries = append(req.Timeseries, mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
				Labels:  mimirpb.FromLabelsToLabelAdapters(rw2Labels(n)),
				Samples: []mimirpb.Sample{{TimestampMs: ts, Value: float64(n)}},
			}})
		}
		recs, _, err := serializer.ToRecords("ingest", 0, "tenant", req, 64<<20)
		require.NoError(t, err)
		for _, rec := range recs {
			records = append(records, rec.Value)
		}
	}
	return records
}

func rw2Engine(t testing.TB, series int) *Engine {
	engine, err := OpenEngine(t.TempDir(), "tenant", EngineOptions{Shards: 16, SecondaryHashFunction: secondaryHash})
	require.NoError(t, err)
	t.Cleanup(func() { _ = engine.Close() })
	app := engine.Appender(context.Background())
	for n := range series {
		_, err := app.Append(0, rw2Labels(n), 0, 0, 0, nil, nil, storage.AppendV2Options{})
		require.NoError(t, err)
	}
	require.NoError(t, app.Commit())
	return engine
}

type rw2Sink struct{ ingested, errors int }

func (*rw2Sink) DiscardedSamples(storage.DiscardedSampleStats)        {}
func (s *rw2Sink) Error(int, error, int64) bool                       { s.errors++; return true }
func (s *rw2Sink) Ingested(int, promlabels.Labels, storage.SeriesRef) { s.ingested++ }
func (s *rw2Sink) NeedsLabels() bool                                  { return false }

// appendDecoded is what the ingester does with a record today: decode it into a request, and append its floats.
func appendDecoded(t testing.TB, engine *Engine, content []byte, sink FloatSink) ([]int, int) {
	req := &mimirpb.PreallocWriteRequest{}
	require.NoError(t, ingest.DeserializeRecordContent(content, req, 2))
	indices := make([]int, len(req.Timeseries))
	for i := range indices {
		indices[i] = i
	}
	leftover, ingested, err := engine.AppendFloats(req.Timeseries, indices, nil, 0, 1<<62, 0, false, sink)
	require.NoError(t, err)
	mimirpb.ReuseSlice(req.Timeseries)
	return leftover, ingested
}

func appendRW2(t testing.TB, engine *Engine, content []byte, sink FloatSink) ([]int, int) {
	record, err := ReadRW2(content, ingest.V2CommonSymbols.GetSlice(), ingest.V2RecordSymbolOffset)
	require.NoError(t, err)
	defer record.Release()
	leftover, ingested, err := engine.AppendRW2(record, 0, 1<<62, 0, false, sink)
	require.NoError(t, err)
	return leftover, ingested
}

func seriesSamples(t *testing.T, engine *Engine) map[string][]float64 {
	q, err := engine.Querier(0, 1<<40)
	require.NoError(t, err)
	defer q.Close()
	out := map[string][]float64{}
	set := q.Select(context.Background(), false, nil, promlabels.MustNewMatcher(promlabels.MatchRegexp, "__name__", ".+"))
	for set.Next() {
		it := set.At().Iterator(nil)
		for it.Next() != 0 {
			_, v := it.At()
			out[set.At().Labels().String()] = append(out[set.At().Labels().String()], v)
		}
	}
	require.NoError(t, set.Err())
	return out
}

// Appending a record without decoding it into a request appends what decoding it does, and leaves the same series
// to the caller: the ones the engine doesn't have.
func TestAppendRW2AppendsWhatDecodingDoes(t *testing.T) {
	const existing, total = 3000, 3500
	decoded, direct := rw2Engine(t, existing), rw2Engine(t, existing)
	for step, ts := range []int64{1000, 2000} {
		records := rw2Records(t, 0, total, 1000, ts)
		for _, content := range records {
			wantSink, gotSink := &rw2Sink{}, &rw2Sink{}
			wantLeft, want := appendDecoded(t, decoded, content, wantSink)
			gotLeft, got := appendRW2(t, direct, content, gotSink)
			require.Equal(t, wantLeft, gotLeft, "step %d", step)
			require.Equal(t, want, got)
			require.Equal(t, *wantSink, *gotSink)
		}
	}
	require.Equal(t, seriesSamples(t, decoded), seriesSamples(t, direct))
	// The series the engine didn't have are left over, a record's last 500 of 1000.
	_, ingested := appendRW2(t, direct, rw2Records(t, existing-500, 1000, 1000, 3000)[0], &rw2Sink{})
	require.Equal(t, 500, ingested)
}

func TestRW2KeyIsTheSeriesEncodedLabels(t *testing.T) {
	known := rw2Labels(1)
	// Interned names survive repeated runs in the same process.
	name := fmt.Sprintf("rw2_key_test_unseen_name_%d", rand.Uint64())
	unseen := promlabels.NewBuilder(known).Set(name, "value").Labels()
	req := &mimirpb.WriteRequest{}
	for _, series := range []promlabels.Labels{known, unseen} {
		req.Timeseries = append(req.Timeseries, mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
			Labels:  mimirpb.FromLabelsToLabelAdapters(series),
			Samples: []mimirpb.Sample{{TimestampMs: 1000, Value: 1}},
		}})
	}
	recs, _, err := ingest.RecordSerializerFromVersion(2).ToRecords("ingest", 0, "tenant", req, 64<<20)
	require.NoError(t, err)
	require.Len(t, recs, 1)
	read := func() *RW2Record {
		record, err := ReadRW2(recs[0].Value, ingest.V2CommonSymbols.GetSlice(), ingest.V2RecordSymbolOffset)
		require.NoError(t, err)
		t.Cleanup(record.Release)
		return record
	}

	record := read()
	pairs, _ := record.source.pairs(0, nil)
	want := labels.FromSorted(pairs)
	key, ok := record.source.key(0, nil)
	require.True(t, ok)
	require.Equal(t, string(want), string(key))
	// No series has a label of a name the engine never saw.
	_, ok = record.source.key(1, nil)
	require.False(t, ok)

	// A record looks its names up again: one may have been added since.
	pairs, _ = record.source.pairs(1, nil)
	want = labels.FromSorted(pairs)
	key, ok = read().source.key(1, nil)
	require.True(t, ok)
	require.Equal(t, string(want), string(key))
}

func TestRW2RecordLabelValue(t *testing.T) {
	// The series references the second "api" by its wire index, after an empty symbol.
	content := []byte{
		0x2a, 4, 0x0a, 2, 1, 4,
		0x22, 3, 'a', 'p', 'i',
		0x22, 0,
		0x22, 3, 'a', 'p', 'i',
	}
	record, err := ReadRW2(content, []string{"", "job"}, 2)
	require.NoError(t, err)
	value := record.LabelValue(0, "job")
	require.Empty(t, record.LabelValue(0, "missing"))
	record.Release()
	clear(content)
	require.Equal(t, "api", value)
}

func TestAppendRW2RejectsMalformedRecords(t *testing.T) {
	content := rw2Records(t, 0, 10, 10, 1000)[0]
	for _, cut := range []int{1, len(content) / 2, len(content) - 1} {
		_, err := ReadRW2(content[:cut], ingest.V2CommonSymbols.GetSlice(), ingest.V2RecordSymbolOffset)
		require.ErrorIs(t, err, errMalformedRW2, "cut at %d", cut)
	}
}

// BenchmarkIngestRecord appends records of series the engine has, one sample each: decoded into a request, as the
// ingester does, or read directly.
func BenchmarkIngestRecord(b *testing.B) {
	const series, batch = 200_000, 2000
	for _, path := range []string{"decoded", "direct"} {
		b.Run(path, func(b *testing.B) {
			withoutRefLeaksInstrumentation(b)
			engine := rw2Engine(b, series)
			var records [][][]byte
			for step := range 4 {
				records = append(records, rw2Records(b, 0, series, batch, int64(step+1)*15_000))
			}
			sink := &rw2Sink{}
			b.ReportAllocs()
			b.ResetTimer()
			step, at := 0, 0
			for range b.N {
				content := records[step%len(records)][at]
				if path == "decoded" {
					appendDecoded(b, engine, content, sink)
				} else {
					appendRW2(b, engine, content, sink)
				}
				if at++; at == len(records[0]) {
					// The next scrape: a timestamp that comes after, once the series have each got one.
					at, step = 0, step+1
					if step%len(records) == 0 {
						b.StopTimer()
						records = records[:0]
						for next := range 4 {
							records = append(records, rw2Records(b, 0, series, batch, int64(step+next+1)*15_000))
						}
						b.StartTimer()
					}
				}
			}
			b.ReportMetric(float64(b.N*batch)/b.Elapsed().Seconds(), "series/s")
		})
	}
}

// BenchmarkIngestRecordOrder appends records of series picked at random from a tenant of an ingester's series, as
// distributors write them, and the same records with their series grouped by metric name, which keeps the series of a
// name together. Each order has an engine of its own: one that already took the other's samples ran faster.
// Grouping them made no difference.
func BenchmarkIngestRecordOrder(b *testing.B) {
	const (
		series   = 2_000_000
		batch    = 2000
		prepared = 200
	)
	withoutRefLeaksInstrumentation(b)
	random := rand.New(rand.NewPCG(1, 2))
	picks := make([][]int, prepared)
	for i := range picks {
		picks[i] = make([]int, batch)
		for n := range picks[i] {
			picks[i][n] = random.IntN(series)
		}
	}
	serializer := ingest.RecordSerializerFromVersion(2)
	// The records of a round, with timestamps after every earlier round's.
	records := func(round int, grouped bool) [][]byte {
		out := make([][]byte, 0, prepared)
		for i, pick := range picks {
			pick = slices.Clone(pick)
			if grouped {
				// rw2Labels' metric name is n%300.
				slices.SortStableFunc(pick, func(a, b int) int { return a%300 - b%300 })
			}
			ts := int64(round*prepared+i+1) * 1000
			req := &mimirpb.WriteRequest{}
			for _, n := range pick {
				req.Timeseries = append(req.Timeseries, mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
					Labels:  mimirpb.FromLabelsToLabelAdapters(rw2Labels(n)),
					Samples: []mimirpb.Sample{{TimestampMs: ts, Value: float64(n)}},
				}})
			}
			recs, _, err := serializer.ToRecords("ingest", 0, "tenant", req, 64<<20)
			require.NoError(b, err)
			for _, rec := range recs {
				out = append(out, rec.Value)
			}
		}
		return out
	}
	round := 0
	for _, order := range []string{"random", "grouped"} {
		b.Run(order, func(b *testing.B) {
			engine := rw2Engine(b, series)
			sink := &rw2Sink{}
			current := records(round, order == "grouped")
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if i > 0 && i%len(current) == 0 {
					b.StopTimer()
					round++
					current = records(round, order == "grouped")
					b.StartTimer()
				}
				appendRW2(b, engine, current[i%len(current)], sink)
			}
			b.StopTimer()
			round++
			require.Zero(b, sink.errors)
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*batch), "ns/series")
		})
	}
}

// withoutRefLeaksInstrumentation decodes as production does: tests otherwise copy every buffer they decode into its own
// mapping, to find references to it that outlive it.
func withoutRefLeaksInstrumentation(b *testing.B) {
	mimirpb.CustomCodecConfig{}.RegisterGlobally(nil)
	b.Cleanup(func() {
		mimirpb.CustomCodecConfig{InstrumentRefLeaksConfig: mimirpb.InstrumentRefLeaksConfig{Percentage: 100}}.RegisterGlobally(prometheus.NewRegistry())
	})
}

// BenchmarkReadRW2 reads records of distinct series, as an ingester's partition carries them, without appending: the
// symbols each record has of its own are what reading one copies.
func BenchmarkReadRW2(b *testing.B) {
	records := rw2Records(b, 0, 200_000, 2000, 15_000)
	b.ReportAllocs()
	at := 0
	for b.Loop() {
		record, err := ReadRW2(records[at], ingest.V2CommonSymbols.GetSlice(), ingest.V2RecordSymbolOffset)
		if err != nil {
			b.Fatal(err)
		}
		record.Release()
		at = (at + 1) % len(records)
	}
}

// steadyLabels is a series of a scrape target's, with ten labels: the target's labels, a metric name of the target's
// job, and a label that tells the metric's series apart. Target labels repeat over the targets with cardinalities
// spanning the value interning limits, so series have both interned and literal values.
func steadyLabels(n int) promlabels.Labels {
	const perTarget = 64
	target, metric := n/perTarget, n%perTarget
	return promlabels.FromStrings(
		"__name__", fmt.Sprintf("app_family_%d_metric_%d_total", target%20, metric/4),
		"cluster", fmt.Sprintf("cluster-%d", target%3),
		"code", fmt.Sprint(200+metric%4),
		"container", fmt.Sprintf("container-%d", target%50),
		"endpoint", "http",
		"instance", fmt.Sprintf("10.%d.%d.%d:8080", target>>16&255, target>>8&255, target&255),
		"job", fmt.Sprintf("namespace-%d/service-%d", target%120, target%400),
		"namespace", fmt.Sprintf("namespace-%d", target%120),
		"node", fmt.Sprintf("node-pool-%d-%04x", target%1500, target%1500*40503&0xffff),
		"pod", fmt.Sprintf("deployment-%d-%08x", target, uint32(target)*2654435761),
	)
}

// BenchmarkIngestRecordSteadyState appends records of series an ingester has, one sample each, as it does in steady
// state: an ingester of a million series, which a partition's records each carry a random few of, as distributors
// split pushes by series. Records share their series' values through symbols, as remote write 2 producers do.
func BenchmarkIngestRecordSteadyState(b *testing.B) {
	const series = 1_000_000
	withoutRefLeaksInstrumentation(b)
	engine, err := OpenEngine(b.TempDir(), "tenant", EngineOptions{Shards: 4, SecondaryHashFunction: secondaryHash})
	require.NoError(b, err)
	b.Cleanup(func() { _ = engine.Close() })
	lsets := make([]promlabels.Labels, series)
	app := engine.Appender(b.Context())
	for n := range lsets {
		lsets[n] = steadyLabels(n)
		_, err := app.Append(0, lsets[n], 0, 0, 0, nil, nil, storage.AppendV2Options{})
		require.NoError(b, err)
	}
	require.NoError(b, app.Commit())
	require.Equal(b, uint64(series), engine.NumSeries())

	serializer := ingest.RecordSerializerFromVersion(2)
	random := rand.New(rand.NewPCG(1, 2))
	order := make([]int, series)
	for n := range order {
		order[n] = n
	}
	round := 0
	// Cold appends each record with nothing of the engine's in the processor's caches, which the queries and other
	// tenants an ingester serves between a tenant's records evict.
	var evict []byte
	for _, caches := range []string{"warm", "cold"} {
		if caches == "cold" {
			evict = make([]byte, 64<<20)
		}
		for _, batch := range []int{100, 2000} {
			b.Run(fmt.Sprintf("caches=%s/series_per_record=%d", caches, batch), func(b *testing.B) {
				// The records of the next part of a round, in which every series gets one sample, later than the round
				// before's.
				const recordsPerPart = 1000
				var records [][]byte
				at := series
				nextPart := func() {
					if at+batch > series {
						random.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
						round, at = round+1, 0
					}
					records = records[:0]
					for ; len(records) < recordsPerPart && at+batch <= series; at += batch {
						req := &mimirpb.WriteRequest{}
						for _, n := range order[at : at+batch] {
							req.Timeseries = append(req.Timeseries, mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
								Labels:  mimirpb.FromLabelsToLabelAdapters(lsets[n]),
								Samples: []mimirpb.Sample{{TimestampMs: int64(round) * 15_000, Value: float64(round)}},
							}})
						}
						recs, _, err := serializer.ToRecords("ingest", 0, "tenant", req, 64<<20)
						require.NoError(b, err)
						require.Len(b, recs, 1)
						records = append(records, recs[0].Value)
					}
				}
				nextPart()
				sink := &rw2Sink{}
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if i > 0 && i%len(records) == 0 {
						b.StopTimer()
						nextPart()
						b.StartTimer()
					}
					if evict != nil {
						b.StopTimer()
						for at := 0; at < len(evict); at += 64 {
							evict[at]++
						}
						b.StartTimer()
					}
					if left, _ := appendRW2(b, engine, records[i%len(records)], sink); len(left) != 0 {
						b.Fatalf("%d series left over", len(left))
					}
				}
				b.StopTimer()
				require.Zero(b, sink.errors)
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*batch), "ns/sample")
			})
		}
	}
}

// BenchmarkReadRW2RecordsOfVaryingSizes reads records whose sizes differ from one to the next, as a partition's
// records from requests of different sizes do.
func BenchmarkReadRW2RecordsOfVaryingSizes(b *testing.B) {
	var records [][]byte
	for _, batch := range []int{200, 2000, 500, 1000, 50} {
		records = append(records, rw2Records(b, 0, batch, batch, 15_000)...)
	}
	b.ReportAllocs()
	at := 0
	for b.Loop() {
		record, err := ReadRW2(records[at%len(records)], ingest.V2CommonSymbols.GetSlice(), ingest.V2RecordSymbolOffset)
		if err != nil {
			b.Fatal(err)
		}
		record.Release()
		at++
	}
}

// Kafka may reuse the content as soon as the record is released.
func TestAppendRW2KeepsNothingOfTheContent(t *testing.T) {
	const existing, total = 3000, 3500
	want, got := rw2Engine(t, existing), rw2Engine(t, existing)
	var gotMetadata []*mimirpb.MetricMetadata
	for _, ts := range []int64{1000, 2000} {
		for _, content := range append(rw2Records(t, 0, total, 1000, ts), rw2MetadataRecord(t, existing-10, 20, ts)) {
			appendDecoded(t, want, slices.Clone(content), &rw2Sink{})

			record, err := ReadRW2(content, ingest.V2CommonSymbols.GetSlice(), ingest.V2RecordSymbolOffset)
			require.NoError(t, err)
			gotMetadata = append(gotMetadata, record.Metadata()...)
			leftover, _, err := got.AppendRW2(record, 0, 1<<62, 0, false, &rw2Sink{})
			require.NoError(t, err)
			if len(leftover) > 0 {
				// The series the engine doesn't have are decoded from a subset, as the ingester does.
				appendDecoded(t, got, record.Subset(leftover, nil), &rw2Sink{})
			}
			record.Release()
			for i := range content {
				content[i] = 0xff
			}
		}
	}
	require.Equal(t, seriesSamples(t, want), seriesSamples(t, got))
	for _, name := range []string{"__name__", "pod", "instance", "image"} {
		require.Equal(t, labelValues(t, want, name), labelValues(t, got, name), name)
	}
	require.Len(t, gotMetadata, 40)
	for _, metadata := range gotMetadata {
		require.NotContains(t, metadata.MetricFamilyName+metadata.Help+metadata.Unit, "\xff")
	}
}

func labelValues(t *testing.T, engine *Engine, name string) []string {
	q, err := engine.Querier(0, 1<<40)
	require.NoError(t, err)
	defer q.Close()
	values, _, err := q.LabelValues(t.Context(), name, nil)
	require.NoError(t, err)
	return values
}

// rw2MetadataRecord is like a record of rw2Records, with metadata for each series.
func rw2MetadataRecord(t *testing.T, from, count int, ts int64) []byte {
	req := &mimirpb.WriteRequest{}
	for n := from; n < from+count; n++ {
		lbls := rw2Labels(n)
		req.Timeseries = append(req.Timeseries, mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
			Labels:  mimirpb.FromLabelsToLabelAdapters(lbls),
			Samples: []mimirpb.Sample{{TimestampMs: ts, Value: float64(n)}},
		}})
		req.Metadata = append(req.Metadata, &mimirpb.MetricMetadata{
			MetricFamilyName: lbls.Get("__name__"), Help: fmt.Sprintf("help %d", n), Unit: "seconds", Type: mimirpb.COUNTER,
		})
	}
	recs, _, err := ingest.RecordSerializerFromVersion(2).ToRecords("ingest", 0, "tenant", req, 64<<20)
	require.NoError(t, err)
	require.Len(t, recs, 1)
	return recs[0].Value
}

// A single string in pooled scratch can pin the entire symbol table.
func TestAppendRW2PoolsNoStringsOfTheRecord(t *testing.T) {
	const existing = 1000
	engine := rw2Engine(t, existing)
	// A sync.Pool may discard a scratch on Put, so inspect the one used by the append directly.
	var buffers floatScratch
	for _, content := range rw2Records(t, 0, existing+100, 500, 1000) {
		record, err := ReadRW2(content, ingest.V2CommonSymbols.GetSlice(), ingest.V2RecordSymbolOffset)
		require.NoError(t, err)
		indices := make([]int, record.Len())
		for i := range indices {
			indices[i] = i
		}
		_, _, err = engine.appendFloatsWithScratch(&buffers, record.source, indices, nil, 0, 1<<62, 0, false, &rw2Sink{})
		record.Release()
		require.NoError(t, err)
		require.NotEmpty(t, buffers.prepared)
	}
	for _, series := range buffers.prepared[:cap(buffers.prepared)] {
		require.Empty(t, series.name)
	}
	for _, pair := range buffers.pairs[:cap(buffers.pairs)] {
		require.Equal(t, [2]string{}, pair)
	}
	for _, pair := range buffers.labelPairs[:cap(buffers.labelPairs)] {
		require.Equal(t, [2]string{}, pair)
	}
}
