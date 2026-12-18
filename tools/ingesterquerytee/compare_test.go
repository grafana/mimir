// SPDX-License-Identifier: AGPL-3.0-only

package ingesterquerytee

import (
	"errors"
	"flag"
	"math"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
)

func wire(t testing.TB, msg proto.Message) frame {
	t.Helper()
	b, err := proto.Marshal(msg)
	require.NoError(t, err)
	return b
}

func floatChunk(t testing.TB, times []int64, values []float64) client.Chunk {
	t.Helper()
	c := chunkenc.NewXORChunk()
	a, err := c.Appender()
	require.NoError(t, err)
	for i, ts := range times {
		a.Append(0, ts, values[i])
	}
	return client.Chunk{Encoding: 4, Data: c.Bytes(), StartTimestampMs: times[0], EndTimestampMs: times[len(times)-1]}
}

func streamFrames(t testing.TB, chunks ...client.Chunk) []frame {
	t.Helper()
	return []frame{
		wire(t, &client.QueryStreamResponse{StreamingSeries: []client.QueryStreamSeries{{Labels: []mimirpb.LabelAdapter{{Name: "__name__", Value: "test"}}, ChunkCount: int64(len(chunks))}}, IsEndOfSeriesStream: true}),
		wire(t, &client.QueryStreamResponse{StreamingSeriesChunks: []client.QueryStreamSeriesChunks{{SeriesIndex: 0, Chunks: chunks}}}),
	}
}

func testConfig() Config {
	return Config{PrimaryAddress: "primary", ShadowAddresses: []string{"shadow"}, ShadowTimeout: time.Second, SampleRate: 1, MaxConcurrent: 2, MaxResponseBytes: 1 << 20, MaxSamples: 1000, Amplification: 1}
}

func TestQueryComparison(t *testing.T) {
	cfg := testConfig()
	req := wire(t, &client.QueryRequest{StartTimestampMs: 100, EndTimestampMs: 300})
	primary := streamFrames(t, floatChunk(t, []int64{100, 200, 300}, []float64{1, 2, 3}))
	t.Run("different chunk boundaries", func(t *testing.T) {
		shadow := streamFrames(t, floatChunk(t, []int64{100}, []float64{1}), floatChunk(t, []int64{200, 300}, []float64{2, 3}))
		require.NoError(t, compareResponses("QueryStream", req, primary, shadow, cfg, time.Now()))
	})
	t.Run("overlapping chunks", func(t *testing.T) {
		shadow := streamFrames(t, floatChunk(t, []int64{100, 200}, []float64{1, 2}), floatChunk(t, []int64{200, 300}, []float64{2, 3}))
		require.NoError(t, compareResponses("QueryStream", req, primary, shadow, cfg, time.Now()))
	})
	t.Run("conflicting duplicate", func(t *testing.T) {
		shadow := streamFrames(t, floatChunk(t, []int64{100, 200}, []float64{1, 2}), floatChunk(t, []int64{200, 300}, []float64{9, 3}))
		require.ErrorIs(t, compareResponses("QueryStream", req, primary, shadow, cfg, time.Now()), errMismatch)
	})
	t.Run("changed value", func(t *testing.T) {
		shadow := streamFrames(t, floatChunk(t, []int64{100, 200, 300}, []float64{1, 9, 3}))
		require.ErrorIs(t, compareResponses("QueryStream", req, primary, shadow, cfg, time.Now()), errMismatch)
	})
	t.Run("missing sample", func(t *testing.T) {
		shadow := streamFrames(t, floatChunk(t, []int64{100, 300}, []float64{1, 3}))
		require.ErrorIs(t, compareResponses("QueryStream", req, primary, shadow, cfg, time.Now()), errMismatch)
	})
	t.Run("recent and out of range samples", func(t *testing.T) {
		shadow := streamFrames(t, floatChunk(t, []int64{50, 100, 200, 300, 400}, []float64{9, 1, 2, 9, 9}))
		cfg := cfg
		cfg.SkipRecentSamples = 100 * time.Millisecond
		require.NoError(t, compareResponses("QueryStream", req, primary, shadow, cfg, time.UnixMilli(350)))
	})
	t.Run("requested range entirely newer than cutoff", func(t *testing.T) {
		cfg := cfg
		cfg.SkipRecentSamples = 100 * time.Millisecond
		now := time.UnixMilli(350)
		req := wire(t, &client.QueryRequest{StartTimestampMs: 251, EndTimestampMs: 300})
		shadow := streamFrames(t, floatChunk(t, []int64{300}, []float64{9}))
		require.ErrorIs(t, compareResponses("QueryStream", req, primary, shadow, cfg, now), errNoComparableSamples)
		reqAtCutoff := wire(t, &client.QueryRequest{StartTimestampMs: 250, EndTimestampMs: 300})
		require.NoError(t, compareResponses("QueryStream", reqAtCutoff, primary, shadow, cfg, now))
	})
	t.Run("samples at the retention edge", func(t *testing.T) {
		cfg := cfg
		cfg.RetentionPeriod = 150 * time.Millisecond
		cfg.RetentionEdge = 100 * time.Millisecond
		// At 400ms, the samples from 150ms to 250ms are at the edge of the retention.
		atEdge := streamFrames(t, floatChunk(t, []int64{100, 300}, []float64{1, 3}))
		require.ErrorIs(t, compareResponses("QueryStream", req, primary, atEdge, cfg, time.UnixMilli(400)), errBeyondRetention)
		require.NoError(t, compareResponses("QueryStream", req, primary, primary, cfg, time.UnixMilli(400)))
		// A series with only samples at the edge is compared apart too.
		edgeOnly := streamFrames(t, floatChunk(t, []int64{200}, []float64{2}))
		require.ErrorIs(t, compareResponses("QueryStream", req, edgeOnly, streamFrames(t), cfg, time.UnixMilli(400)), errBeyondRetention)
		// Samples older than the edge, out-of-order ones, and samples within the retention are compared as usual.
		older := streamFrames(t, floatChunk(t, []int64{200, 300}, []float64{2, 3}))
		require.ErrorIs(t, compareResponses("QueryStream", req, primary, older, cfg, time.UnixMilli(400)), errMismatch)
		changed := streamFrames(t, floatChunk(t, []int64{100, 200, 300}, []float64{1, 2, 9}))
		require.ErrorIs(t, compareResponses("QueryStream", req, primary, changed, cfg, time.UnixMilli(400)), errMismatch)
		// A query that ends before the edge is compared once.
		require.ErrorIs(t, compareResponses("QueryStream", req, primary, atEdge, cfg, time.UnixMilli(800)), errMismatch)
	})
	t.Run("decoded sample limit", func(t *testing.T) {
		cfg := cfg
		cfg.MaxSamples = 2
		require.ErrorIs(t, compareResponses("QueryStream", req, primary, primary, cfg, time.Now()), errResponseLimit)
	})
	t.Run("truncated stream", func(t *testing.T) {
		// The chunk count is only an estimate: missing chunks are missing samples.
		require.ErrorIs(t, compareResponses("QueryStream", req, primary, primary[:1], cfg, time.Now()), errMismatch)
		require.EqualError(t, compareResponses("QueryStream", req, primary, primary[1:], cfg, time.Now()), "invalid series index or missing end marker")
	})
	t.Run("fewer chunks than counted", func(t *testing.T) {
		// The Prometheus TSDB counts a series' chunks before it merges the overlapping ones.
		merged := streamFrames(t, floatChunk(t, []int64{100, 150, 200}, []float64{1, 2, 3}))
		counted := []frame{wire(t, &client.QueryStreamResponse{StreamingSeries: []client.QueryStreamSeries{{Labels: []mimirpb.LabelAdapter{{Name: "__name__", Value: "test"}}, ChunkCount: 2}}, IsEndOfSeriesStream: true}), merged[1]}
		require.NoError(t, compareResponses("QueryStream", req, counted, merged, cfg, time.Now()))
	})
	t.Run("corrupt chunk", func(t *testing.T) {
		bad := streamFrames(t, client.Chunk{Encoding: 4, Data: []byte{1}})
		require.EqualError(t, compareResponses("QueryStream", req, primary, bad, cfg, time.Now()), "invalid query chunk")
	})
	t.Run("invalid series index", func(t *testing.T) {
		bad := []frame{primary[0], wire(t, &client.QueryStreamResponse{StreamingSeriesChunks: []client.QueryStreamSeriesChunks{{SeriesIndex: 5}}})}
		require.EqualError(t, compareResponses("QueryStream", req, primary, bad, cfg, time.Now()), "invalid series index or missing end marker")
	})
}

func TestHistogramComparison(t *testing.T) {
	makeChunk := func(floating bool, count uint64, hint histogram.CounterResetHint, timestamps ...int64) client.Chunk {
		var c chunkenc.Chunk
		var enc int32
		if floating {
			c = chunkenc.NewFloatHistogramChunk()
			enc = 6
		} else {
			c = chunkenc.NewHistogramChunk()
			enc = 5
		}
		a, err := c.Appender()
		require.NoError(t, err)
		h := &histogram.Histogram{Schema: 0, Count: count, Sum: float64(count), ZeroThreshold: 0.001, ZeroCount: count, CounterResetHint: hint}
		if len(timestamps) == 0 {
			timestamps = []int64{100}
		}
		for _, ts := range timestamps {
			var next chunkenc.Chunk
			if floating {
				next, _, a, err = a.AppendFloatHistogram(nil, 0, ts, h.ToFloat(nil), false)
			} else {
				next, _, a, err = a.AppendHistogram(nil, 0, ts, h, false)
			}
			require.NoError(t, err)
			require.Nil(t, next)
		}
		return client.Chunk{Encoding: enc, Data: c.Bytes(), StartTimestampMs: timestamps[0], EndTimestampMs: timestamps[len(timestamps)-1]}
	}
	req := wire(t, &client.QueryRequest{StartTimestampMs: 100, EndTimestampMs: 100})
	a := streamFrames(t, makeChunk(false, 2, histogram.GaugeType))
	b := streamFrames(t, makeChunk(true, 2, histogram.GaugeType))
	require.NoError(t, compareResponses("QueryStream", req, a, b, testConfig(), time.Now()))
	b = streamFrames(t, makeChunk(true, 3, histogram.GaugeType))
	require.ErrorIs(t, compareResponses("QueryStream", req, a, b, testConfig(), time.Now()), errMismatch)
	b = streamFrames(t, makeChunk(true, 2, histogram.UnknownCounterReset))
	require.ErrorIs(t, compareResponses("QueryStream", req, a, b, testConfig(), time.Now()), errMismatch)
	a = streamFrames(t, makeChunk(false, 2, histogram.CounterReset))
	require.NoError(t, compareResponses("QueryStream", req, a, b, testConfig(), time.Now()))
	b = streamFrames(t, makeChunk(true, 2, histogram.NotCounterReset))
	require.NoError(t, compareResponses("QueryStream", req, a, b, testConfig(), time.Now()))
	req = wire(t, &client.QueryRequest{StartTimestampMs: 100, EndTimestampMs: 200})
	a = streamFrames(t, makeChunk(false, 2, histogram.UnknownCounterReset, 100, 200))
	b = streamFrames(t, makeChunk(true, 2, histogram.UnknownCounterReset, 100), makeChunk(true, 2, histogram.UnknownCounterReset, 200))
	require.NoError(t, compareResponses("QueryStream", req, a, b, testConfig(), time.Now()))
}

func TestSpecialFloatComparison(t *testing.T) {
	req := wire(t, &client.QueryRequest{StartTimestampMs: 100, EndTimestampMs: 300})
	a := streamFrames(t, floatChunk(t, []int64{100, 200, 300}, []float64{math.NaN(), math.Inf(1), math.Float64frombits(0x7ff0000000000002)}))
	require.NoError(t, compareResponses("QueryStream", req, a, a, testConfig(), time.Now()))
	b := streamFrames(t, floatChunk(t, []int64{100, 200, 300}, []float64{math.NaN(), math.Inf(1), math.NaN()}))
	require.ErrorIs(t, compareResponses("QueryStream", req, a, b, testConfig(), time.Now()), errMismatch)
}

func TestReadComparisonOrderAndBatches(t *testing.T) {
	tests := []struct {
		method string
		a, b   []proto.Message
	}{
		{"LabelNames", []proto.Message{&client.LabelNamesResponse{LabelNames: []string{"b", "a"}}}, []proto.Message{&client.LabelNamesResponse{LabelNames: []string{"a", "b"}}}},
		{"LabelValues", []proto.Message{&client.LabelValuesResponse{LabelValues: []string{"b", "a"}}}, []proto.Message{&client.LabelValuesResponse{LabelValues: []string{"a", "b"}}}},
		{"MetricsMetadata", []proto.Message{&client.MetricsMetadataResponse{Metadata: []*mimirpb.MetricMetadata{{MetricFamilyName: "a"}, {MetricFamilyName: "b"}}}}, []proto.Message{&client.MetricsMetadataResponse{Metadata: []*mimirpb.MetricMetadata{{MetricFamilyName: "b"}, {MetricFamilyName: "a"}}}}},
		{"LabelNamesAndValues", []proto.Message{&client.LabelNamesAndValuesResponse{Items: []*client.LabelValues{{LabelName: "a", Values: []string{"1", "2"}}}}}, []proto.Message{&client.LabelNamesAndValuesResponse{Items: []*client.LabelValues{{LabelName: "a", Values: []string{"2"}}}}, &client.LabelNamesAndValuesResponse{Items: []*client.LabelValues{{LabelName: "a", Values: []string{"1"}}}}}},
		{"LabelValuesCardinality", []proto.Message{&client.LabelValuesCardinalityResponse{Items: []*client.LabelValueSeriesCount{{LabelName: "a", LabelValueSeries: map[string]uint64{"1": 2, "2": 3}}}}}, []proto.Message{&client.LabelValuesCardinalityResponse{Items: []*client.LabelValueSeriesCount{{LabelName: "a", LabelValueSeries: map[string]uint64{"2": 3}}}}, &client.LabelValuesCardinalityResponse{Items: []*client.LabelValueSeriesCount{{LabelName: "a", LabelValueSeries: map[string]uint64{"1": 2}}}}}},
		{"SearchLabelNames", []proto.Message{&client.SearchResultBatch{Results: []client.SearchResultBatch_Result{{Value: "a", Score: 1}, {Value: "b", Score: 2}}}}, []proto.Message{&client.SearchResultBatch{Results: []client.SearchResultBatch_Result{{Value: "a", Score: 1}}}, &client.SearchResultBatch{Results: []client.SearchResultBatch_Result{{Value: "b", Score: 2}}}}},
	}
	for _, test := range tests {
		t.Run(test.method, func(t *testing.T) {
			var a, b []frame
			for _, msg := range test.a {
				a = append(a, wire(t, msg))
			}
			for _, msg := range test.b {
				b = append(b, wire(t, msg))
			}
			require.NoError(t, compareResponses(test.method, nil, a, b, testConfig(), time.Now()))
			empty := proto.Clone(test.a[0])
			empty.Reset()
			require.ErrorIs(t, compareResponses(test.method, nil, a, []frame{wire(t, empty)}, testConfig(), time.Now()), errMismatch)
		})
	}
}

func TestCaptureLimit(t *testing.T) {
	var r response
	r.add(frame{1, 2}, 130)
	r.add(frame{}, 130)
	require.False(t, r.limited)
	r.add(frame{}, 130)
	require.True(t, r.limited)
	require.Nil(t, r.frames)
}

func TestQuerySeriesAndLabelOrder(t *testing.T) {
	labelsA := []mimirpb.LabelAdapter{{Name: "__name__", Value: "a"}, {Name: "job", Value: "test"}}
	labelsB := []mimirpb.LabelAdapter{{Name: "__name__", Value: "b"}}
	chunkA := floatChunk(t, []int64{100}, []float64{1})
	chunkB := floatChunk(t, []int64{100}, []float64{2})
	a := []frame{
		wire(t, &client.QueryStreamResponse{StreamingSeries: []client.QueryStreamSeries{{Labels: labelsA, ChunkCount: 1}, {Labels: labelsB, ChunkCount: 1}}, IsEndOfSeriesStream: true}),
		wire(t, &client.QueryStreamResponse{StreamingSeriesChunks: []client.QueryStreamSeriesChunks{{SeriesIndex: 0, Chunks: []client.Chunk{chunkA}}, {SeriesIndex: 1, Chunks: []client.Chunk{chunkB}}}}),
	}
	b := []frame{
		wire(t, &client.QueryStreamResponse{StreamingSeries: []client.QueryStreamSeries{{Labels: labelsB, ChunkCount: 1}}}),
		wire(t, &client.QueryStreamResponse{StreamingSeries: []client.QueryStreamSeries{{Labels: []mimirpb.LabelAdapter{labelsA[1], labelsA[0]}, ChunkCount: 1}}, IsEndOfSeriesStream: true}),
		wire(t, &client.QueryStreamResponse{StreamingSeriesChunks: []client.QueryStreamSeriesChunks{{SeriesIndex: 1, Chunks: []client.Chunk{chunkA}}}}),
		wire(t, &client.QueryStreamResponse{StreamingSeriesChunks: []client.QueryStreamSeriesChunks{{SeriesIndex: 0, Chunks: []client.Chunk{chunkB}}}}),
	}
	req := wire(t, &client.QueryRequest{StartTimestampMs: 100, EndTimestampMs: 100})
	require.NoError(t, compareResponses("QueryStream", req, a, b, testConfig(), time.Now()))
	require.ErrorIs(t, compareResponses("QueryStream", req, a, streamFrames(t, chunkA), testConfig(), time.Now()), errMismatch)
}

func TestRemainingReadComparisons(t *testing.T) {
	metric := &mimirpb.Metric{Labels: []mimirpb.LabelAdapter{{Name: "a", Value: "1"}}}
	tests := []struct {
		method   string
		response proto.Message
	}{
		{"MetricsForLabelMatchers", &client.MetricsForLabelMatchersResponse{Metric: []*mimirpb.Metric{metric}}},
		{"ActiveSeries", &client.ActiveSeriesResponse{Metric: []*mimirpb.Metric{metric}, BucketCount: []uint64{3}}},
		{"QueryExemplars", &client.ExemplarQueryResponse{Timeseries: []mimirpb.TimeSeries{{Labels: metric.Labels, Exemplars: []mimirpb.Exemplar{{Labels: metric.Labels, TimestampMs: 100, Value: math.Inf(1)}}}}}},
		{"SearchLabelValues", &client.SearchResultBatch{Results: []client.SearchResultBatch_Result{{Value: "a", Score: 1}}, Warnings: []string{"warning"}}},
	}
	for _, test := range tests {
		t.Run(test.method, func(t *testing.T) {
			a := []frame{wire(t, test.response)}
			require.NoError(t, compareResponses(test.method, nil, a, a, testConfig(), time.Now()))
			empty := proto.Clone(test.response)
			empty.Reset()
			require.ErrorIs(t, compareResponses(test.method, nil, a, []frame{wire(t, empty)}, testConfig(), time.Now()), errMismatch)
		})
	}
}

func TestConfigValidation(t *testing.T) {
	require.NoError(t, testConfig().Validate())
	for _, rate := range []float64{math.NaN(), math.Inf(1), -1, 2} {
		cfg := testConfig()
		cfg.SampleRate = rate
		require.EqualError(t, cfg.Validate(), "sample-rate must be between 0 and 1")
	}
	cfg := testConfig()
	cfg.ShadowTimeout = 0
	require.EqualError(t, cfg.Validate(), "shadow-timeout and comparison limits must be positive")
	cfg = testConfig()
	cfg.SkipRecentSamples = -time.Second
	require.EqualError(t, cfg.Validate(), "skip-recent-samples must be nonnegative")
	cfg = testConfig()
	cfg.RetentionPeriod = -time.Second
	require.EqualError(t, cfg.Validate(), "retention-period and retention-edge must be nonnegative")
}

func TestConfigRejectsNonfiniteReplaySettings(t *testing.T) {
	cfg := testConfig()
	for _, amplification := range []float64{math.Inf(1), math.MaxFloat64} {
		cfg.Amplification = amplification
		require.EqualError(t, cfg.Validate(), "amplification must be finite and fit in an int")
	}

	cfg = testConfig()
	cfg.AdaptiveTargetCPU = math.Inf(1)
	require.EqualError(t, cfg.Validate(), "amplification-target-cpu must be finite and nonnegative")

	cfg.AdaptiveTargetCPU = 1
	cfg.PrimaryMetricsURL = "http://primary/metrics"
	cfg.AdaptiveInterval = time.Second
	cfg.AdaptiveWindow = time.Minute
	cfg.AdaptiveSamples = 10
	cfg.AdaptiveMaxInFlight = 10
	for _, maxRate := range []float64{math.Inf(1), math.NaN(), math.MaxFloat64} {
		cfg.AdaptiveMaxRate = maxRate
		require.EqualError(t, cfg.Validate(), "amplification-max-rate must be finite, at least 1 and fit in an int")
	}
}

func TestConfigShadowAddresses(t *testing.T) {
	var cfg Config
	flags := flag.NewFlagSet("tee", flag.ContinueOnError)
	cfg.RegisterFlags(flags)
	require.NoError(t, flags.Parse([]string{
		"-primary-address=primary:9095",
		"-shadow-address=other:9095",
		"-shadow-address=third:9095",
	}))
	require.Equal(t, []string{"other:9095", "third:9095"}, []string(cfg.ShadowAddresses))
	require.NoError(t, cfg.Validate())

	for _, addresses := range [][]string{{""}, {"primary:9095"}, {"other:9095", "other:9095"}} {
		cfg.ShadowAddresses = addresses
		require.EqualError(t, cfg.Validate(), "primary-address and shadow-address values must be nonempty and distinct")
	}
	cfg.ShadowAddresses = nil
	require.EqualError(t, cfg.Validate(), "primary-address and at least one shadow-address are required")
}

func TestSampleMismatchCounts(t *testing.T) {
	keyA, keyB := labelKey([]mimirpb.LabelAdapter{{Name: "a", Value: "1"}}), labelKey([]mimirpb.LabelAdapter{{Name: "b", Value: "2"}, {Name: "c", Value: "3"}})
	a := samplesBySeries{keyA: {sampleKey{timestamp: 1}: normalizedSample{}, sampleKey{timestamp: 2}: normalizedSample{}}}
	b := samplesBySeries{keyB: {sampleKey{timestamp: 1}: normalizedSample{}}}
	var detail *mismatchError
	err := describeSampleMismatch(a, b)
	require.ErrorIs(t, err, errMismatch)
	require.ErrorAs(t, err, &detail)
	require.Equal(t, []any{"primary_series", 1, "shadow_series", 1, "primary_labels", 1, "shadow_labels", 2, "primary_samples", 2, "shadow_samples", 1, "series_missing_from_shadow", 1, "series_extra_in_shadow", 1, "samples_missing_from_shadow", 2, "samples_extra_in_shadow", 1, "samples_with_different_values", 0}, detail.fields)
}

func TestQueryComparisonEmptyStream(t *testing.T) {
	req := wire(t, &client.QueryRequest{StartTimestampMs: 100, EndTimestampMs: 200})
	marker := []frame{wire(t, &client.QueryStreamResponse{IsEndOfSeriesStream: true})}
	data := streamFrames(t, floatChunk(t, []int64{100}, []float64{1}))
	for _, streams := range [][2][]frame{{nil, nil}, {nil, marker}, {marker, nil}} {
		require.NoError(t, compareResponses("QueryStream", req, streams[0], streams[1], testConfig(), time.Now()))
	}
	for _, streams := range [][2][]frame{{nil, data}, {data, nil}} {
		require.ErrorIs(t, compareResponses("QueryStream", req, streams[0], streams[1], testConfig(), time.Now()), errMismatch)
	}
	// A partial stream still requires its end marker.
	require.EqualError(t, compareResponses("QueryStream", req, data, data[1:], testConfig(), time.Now()), "invalid series index or missing end marker")
	require.EqualError(t, compareResponses("QueryStream", req, data, []frame{wire(t, &client.QueryStreamResponse{StreamingSeries: []client.QueryStreamSeries{{Labels: []mimirpb.LabelAdapter{{Name: "__name__", Value: "test"}}}}})}, testConfig(), time.Now()), "incomplete query stream")
}

func TestLimitedSeriesAndLabelComparisons(t *testing.T) {
	for _, test := range []struct {
		method     string
		request    proto.Message
		a, b, less proto.Message
	}{
		{
			"LabelValues", &client.LabelValuesRequest{LabelName: "job", Limit: 2},
			&client.LabelValuesResponse{LabelValues: []string{"a", "b"}}, &client.LabelValuesResponse{LabelValues: []string{"a", "c"}},
			&client.LabelValuesResponse{LabelValues: []string{"a"}},
		},
		{
			"LabelNames", &client.LabelNamesRequest{Limit: 2},
			&client.LabelNamesResponse{LabelNames: []string{"a", "b"}}, &client.LabelNamesResponse{LabelNames: []string{"a", "c"}},
			&client.LabelNamesResponse{LabelNames: []string{"a"}},
		},
		{
			"MetricsForLabelMatchers", &client.MetricsForLabelMatchersRequest{Limit: 2},
			&client.MetricsForLabelMatchersResponse{Metric: []*mimirpb.Metric{
				{Labels: []mimirpb.LabelAdapter{{Name: "__name__", Value: "a"}}},
				{Labels: []mimirpb.LabelAdapter{{Name: "__name__", Value: "b"}}},
			}},
			&client.MetricsForLabelMatchersResponse{Metric: []*mimirpb.Metric{
				{Labels: []mimirpb.LabelAdapter{{Name: "__name__", Value: "c"}}},
				{Labels: []mimirpb.LabelAdapter{{Name: "__name__", Value: "d"}}},
			}},
			&client.MetricsForLabelMatchersResponse{Metric: []*mimirpb.Metric{
				{Labels: []mimirpb.LabelAdapter{{Name: "__name__", Value: "a"}}},
			}},
		},
	} {
		t.Run(test.method, func(t *testing.T) {
			req := wire(t, test.request)
			require.ErrorIs(t, compareResponses(test.method, req, []frame{wire(t, test.a)}, []frame{wire(t, test.b)}, testConfig(), time.Now()), errResponseLimit)
			require.NoError(t, compareResponses(test.method, req, []frame{wire(t, test.less)}, []frame{wire(t, test.less)}, testConfig(), time.Now()))
			unlimited := proto.Clone(test.request)
			switch r := unlimited.(type) {
			case *client.LabelValuesRequest:
				r.Limit = 0
			case *client.LabelNamesRequest:
				r.Limit = 0
			case *client.MetricsForLabelMatchersRequest:
				r.Limit = 0
			}
			require.ErrorIs(t, compareResponses(test.method, wire(t, unlimited), []frame{wire(t, test.a)}, []frame{wire(t, test.b)}, testConfig(), time.Now()), errMismatch)
		})
	}
}

func TestLimitedMetricsMetadataComparisons(t *testing.T) {
	a := &mimirpb.MetricMetadata{MetricFamilyName: "a", Help: "first"}
	otherA := &mimirpb.MetricMetadata{MetricFamilyName: "a", Help: "second"}
	b := &mimirpb.MetricMetadata{MetricFamilyName: "b"}
	c := &mimirpb.MetricMetadata{MetricFamilyName: "c"}
	for _, tc := range []struct {
		name            string
		request         client.MetricsMetadataRequest
		primary, shadow []*mimirpb.MetricMetadata
		want            error
	}{
		{"family limit on shadow", client.MetricsMetadataRequest{Limit: 2}, []*mimirpb.MetricMetadata{a}, []*mimirpb.MetricMetadata{b, c}, errResponseLimit},
		{"multiple entries in one family below family limit", client.MetricsMetadataRequest{Limit: 2}, []*mimirpb.MetricMetadata{a, otherA}, []*mimirpb.MetricMetadata{b}, errMismatch},
		{"per-family limit", client.MetricsMetadataRequest{Limit: -1, LimitPerMetric: 1}, []*mimirpb.MetricMetadata{a}, []*mimirpb.MetricMetadata{otherA}, errResponseLimit},
		{"repeated requested names count toward family limit", client.MetricsMetadataRequest{Limit: 2, MetricNames: []string{"a", "a", "b"}}, []*mimirpb.MetricMetadata{a, a}, []*mimirpb.MetricMetadata{b}, errResponseLimit},
		{"repeated metadata stays below per-family limit", client.MetricsMetadataRequest{Limit: -1, LimitPerMetric: 2, MetricNames: []string{"a", "a"}}, []*mimirpb.MetricMetadata{a, a}, []*mimirpb.MetricMetadata{otherA, otherA}, errMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := wire(t, &tc.request)
			primary := []frame{wire(t, &client.MetricsMetadataResponse{Metadata: tc.primary})}
			shadow := []frame{wire(t, &client.MetricsMetadataResponse{Metadata: tc.shadow})}
			now := time.Now()
			require.ErrorIs(t, compareResponses("MetricsMetadata", request, primary, shadow, testConfig(), now), tc.want)
			if errors.Is(tc.want, errResponseLimit) {
				_, err := differences("MetricsMetadata", request, primary, shadow, testConfig(), now)
				require.ErrorIs(t, err, errResponseLimit)
			}
		})
	}
}

func TestConflictingOverlapMatchesQuerier(t *testing.T) {
	req := wire(t, &client.QueryRequest{StartTimestampMs: 100, EndTimestampMs: 300})
	cfg := testConfig()
	canonical := streamFrames(t, floatChunk(t, []int64{100, 200, 300}, []float64{1, 6, 3}))
	low := floatChunk(t, []int64{100, 200}, []float64{1, 0})
	high := floatChunk(t, []int64{200, 300}, []float64{6, 3})
	highXOR2 := chunkenc.NewXOR2Chunk()
	app, err := highXOR2.Appender()
	require.NoError(t, err)
	app.Append(0, 200, 6)
	app.Append(0, 300, 3)
	highV2 := client.Chunk{Encoding: 7, Data: highXOR2.Bytes(), StartTimestampMs: 200, EndTimestampMs: 300}
	for _, chunks := range [][]client.Chunk{{low, high}, {high, low}, {low, highV2}, {highV2, low}} {
		overlap := streamFrames(t, chunks...)
		require.NoError(t, compareResponses("QueryStream", req, overlap, canonical, cfg, time.Now()))
		require.NoError(t, compareResponses("QueryStream", req, canonical, overlap, cfg, time.Now()))
		changed := streamFrames(t, floatChunk(t, []int64{100, 200, 300}, []float64{1, 9, 3}))
		require.ErrorIs(t, compareResponses("QueryStream", req, overlap, changed, cfg, time.Now()), errMismatch)
		limited := cfg
		limited.MaxSamples = 3
		require.ErrorIs(t, compareResponses("QueryStream", req, overlap, canonical, limited, time.Now()), errResponseLimit)
	}
}

func TestQueryComparisonStartTimestamps(t *testing.T) {
	req := wire(t, &client.QueryRequest{StartTimestampMs: 100, EndTimestampMs: 200})
	now := time.Now()
	for _, encoding := range []chunkenc.Encoding{chunkenc.EncXOR2, chunkenc.EncHistogramST, chunkenc.EncFloatHistogramST} {
		t.Run(encoding.String(), func(t *testing.T) {
			makeChunk := func(st int64, value uint64) client.Chunk {
				c, err := chunkenc.NewEmptyChunk(encoding)
				require.NoError(t, err)
				app, err := c.Appender()
				require.NoError(t, err)
				h := &histogram.Histogram{Count: value, Sum: float64(value), ZeroCount: value}
				switch encoding {
				case chunkenc.EncXOR2:
					app.Append(st, 100, float64(value))
				case chunkenc.EncHistogramST:
					_, _, _, err = app.AppendHistogram(nil, st, 100, h, true)
					require.NoError(t, err)
				case chunkenc.EncFloatHistogramST:
					_, _, _, err = app.AppendFloatHistogram(nil, st, 100, h.ToFloat(nil), true)
					require.NoError(t, err)
				}
				return client.Chunk{Encoding: int32(encoding) + 3, Data: c.Bytes(), StartTimestampMs: 100, EndTimestampMs: 100}
			}

			primary := streamFrames(t, makeChunk(10, 2))
			shadow := streamFrames(t, makeChunk(20, 2))
			err := compareResponses("QueryStream", req, primary, shadow, testConfig(), now)
			require.ErrorIs(t, err, errMismatch)
			var mismatch *mismatchError
			require.ErrorAs(t, err, &mismatch)
			detail := differenceDiagnostic(mismatch.difference, primary, shadow)
			require.Empty(t, detail.Error)
			require.Equal(t, int64(10), detail.StartTimestamp)
			require.NotNil(t, detail.Primary)
			require.Nil(t, detail.Shadow)

			for _, chunks := range [][]client.Chunk{
				{makeChunk(10, 2), makeChunk(20, 2)},
				{makeChunk(20, 2), makeChunk(10, 2)},
			} {
				require.NoError(t, compareResponses("QueryStream", req, streamFrames(t, chunks...), shadow, testConfig(), now))
			}

			// A discarded sample must not determine the winner's start timestamp or diagnostics.
			overlapping := streamFrames(t, makeChunk(20, 1), makeChunk(10, 2), makeChunk(10, 1))
			require.NoError(t, compareResponses("QueryStream", req, primary, overlapping, testConfig(), now))
			err = compareResponses("QueryStream", req, overlapping, shadow, testConfig(), now)
			require.ErrorAs(t, err, &mismatch)
			require.Equal(t, detail, differenceDiagnostic(mismatch.difference, overlapping, shadow))
		})
	}
}
