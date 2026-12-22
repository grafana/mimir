// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"context"
	"fmt"
	"strconv"
	"testing"

	"github.com/grafana/dskit/user"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/sharding"
	mimir_tsdb "github.com/grafana/mimir/pkg/storage/tsdb"
	util_test "github.com/grafana/mimir/pkg/util/test"
	"github.com/grafana/mimir/pkg/util/validation"
)

func TestIngester_ActiveSeries(t *testing.T) {
	seriesWithLabelsOfSize := func(size, index int) mimirpb.PreallocTimeseries {
		// 24 bytes of static strings and slice overhead, the remaining bytes are used to
		// pad the value of the "lbl" label.
		require.Greater(t, size, 24, "minimum message size is 24 bytes")
		tpl := fmt.Sprintf("%%0%dd", size-24)
		return mimirpb.PreallocTimeseries{
			TimeSeries: &mimirpb.TimeSeries{
				Labels: mimirpb.FromLabelsToLabelAdapters(
					labels.FromStrings(model.MetricNameLabel, "test", "lbl", fmt.Sprintf(tpl, index))),
				// Make a new slice for each series: Push returns the series to a pool that keeps their slices for reuse,
				// so the series must not share a backing array.
				Samples: []mimirpb.Sample{{TimestampMs: 1_000, Value: 1}},
			},
		}
	}

	totalMessageCount := 4
	totalSeriesSize := totalMessageCount * activeSeriesMaxSizeBytes

	writeReq := &mimirpb.WriteRequest{Source: mimirpb.API}
	currentSize := 0
	for i := 0; currentSize < totalSeriesSize; i++ {
		s := seriesWithLabelsOfSize(1024, i)
		writeReq.Timeseries = append(writeReq.Timeseries, s)
		currentSize += s.Size()
	}

	// Write the series.
	ingesterClient := prepareHealthyIngester(t, nil)
	ctx := user.InjectOrgID(context.Background(), userID)
	_, err := ingesterClient.Push(ctx, writeReq)
	require.NoError(t, err)

	testCases := []struct {
		matchers             []*labels.Matcher
		expectedMessageCount int
		expectedSeriesCount  int
	}{
		{ // Match all series by name.
			matchers:             []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, "test")},
			expectedMessageCount: totalMessageCount,
			expectedSeriesCount:  len(writeReq.Timeseries),
		},
		{ // Match all series by blanket regex, but sharded.
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, sharding.ShardLabel, "1_of_4"),
				labels.MustNewMatcher(labels.MatchRegexp, model.MetricNameLabel, ".*"),
			},
			expectedMessageCount: totalMessageCount / 4,
			expectedSeriesCount:  1012, // Note this number should change if the sample data changes.
		},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprint(tc.matchers), func(t *testing.T) {
			// Get active series
			req, err := client.ToActiveSeriesRequest(tc.matchers)
			require.NoError(t, err)

			server := &mockActiveSeriesServer{ctx: ctx}
			err = ingesterClient.ActiveSeries(req, server)
			require.NoError(t, err)

			// Check that all series were returned.
			returnedSeriesCount := 0
			for _, res := range server.responses {
				returnedSeriesCount += len(res.Metric)
				// Check that all series have the expected number of labels.
				for _, m := range res.Metric {
					assert.Equal(t, 2, len(m.Labels))
				}
			}
			assert.Equal(t, tc.expectedSeriesCount, returnedSeriesCount)
			assert.Equal(t, tc.expectedMessageCount, len(server.responses))
		})
	}
}

func TestIngester_ActiveSeriesShardedMatchers(t *testing.T) {
	for _, engine := range []string{mimir_tsdb.EnginePrometheus, mimir_tsdb.EngineMimirEngine} {
		t.Run(engine, func(t *testing.T) {
			cfg := defaultIngesterTestConfig(t)
			cfg.BlocksStorageConfig.TSDB.Engine = engine
			// Active series must include new writes even when queries force caching without invalidation.
			cfg.BlocksStorageConfig.TSDB.HeadPostingsForMatchersCacheForce = true
			cfg.BlocksStorageConfig.TSDB.HeadPostingsForMatchersCacheInvalidation = false
			i := requireActiveIngesterWithBlocksStorage(t, cfg, nil)
			ctx := user.InjectOrgID(t.Context(), userID)
			var want [2][]string
			for batch := range 2 {
				req := &mimirpb.WriteRequest{}
				for n := range 32 {
					pod := fmt.Sprintf("pod-%d-%d", batch, n)
					job := []string{"api", "api-canary", "other"}[n%3]
					zone := strconv.Itoa(n % 2)
					ls := labels.FromStrings("__name__", "requests", "job", job, "pod", pod, "zone", zone)
					req.Timeseries = append(req.Timeseries, mockWriteRequest(t, ls, 1, 1000).Timeseries...)
					if job != "other" && zone != "1" {
						shard := labels.StableHash(ls) % 2
						want[shard] = append(want[shard], pod)
					}
				}
				_, err := i.Push(ctx, req)
				require.NoError(t, err)
				for shard, expected := range want {
					query, err := client.ToActiveSeriesRequest([]*labels.Matcher{
						labels.MustNewMatcher(labels.MatchEqual, "__name__", "requests"),
						labels.MustNewMatcher(labels.MatchRegexp, "job", "api.*"),
						labels.MustNewMatcher(labels.MatchNotEqual, "zone", "1"),
						sharding.ShardSelector{ShardIndex: uint64(shard), ShardCount: 2}.Matcher(),
					})
					require.NoError(t, err)
					srv := &mockActiveSeriesServer{ctx: ctx}
					require.NoError(t, i.ActiveSeries(query, srv))
					var got []string
					for _, resp := range srv.responses {
						for _, metric := range resp.Metric {
							got = append(got, mimirpb.FromLabelAdaptersToLabels(metric.Labels).Get("pod"))
						}
					}
					require.ElementsMatch(t, expected, got)
				}
			}
			invalid, err := client.ToActiveSeriesRequest([]*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, sharding.ShardLabel, "3_of_2")})
			require.NoError(t, err)
			require.ErrorContains(t, i.ActiveSeries(invalid, &mockActiveSeriesServer{ctx: ctx}), "invalid shard ID")
		})
	}
}

func TestIngester_ActiveNativeHistogramSeries(t *testing.T) {
	seriesWithLabelsOfSize := func(size, index int, isHistogram bool) mimirpb.PreallocTimeseries {
		// 24 bytes of static strings and slice overhead, the remaining bytes are used to
		// pad the value of the "lbl" label.
		require.Greater(t, size, 24, "minimum message size is 24 bytes")
		tpl := fmt.Sprintf("%%0%dd", size-24)
		ts := &mimirpb.TimeSeries{
			Labels: mimirpb.FromLabelsToLabelAdapters(labels.FromStrings(model.MetricNameLabel, "test", "lbl", fmt.Sprintf(tpl, index))),
		}
		// Make a new slice for each series: Push returns the series to a pool that keeps their slices for reuse,
		// so the series must not share a backing array.
		if isHistogram {
			ts.Histograms = []mimirpb.Histogram{mimirpb.FromHistogramToHistogramProto(1_000, util_test.GenerateTestHistogram(1))}
		} else {
			ts.Samples = []mimirpb.Sample{{TimestampMs: 1_000, Value: 1}}
		}
		return mimirpb.PreallocTimeseries{TimeSeries: ts}
	}

	expectedMessageCount := 4
	totalSeriesSize := expectedMessageCount * activeSeriesMaxSizeBytes

	writeReq := &mimirpb.WriteRequest{Source: mimirpb.API}
	currentSize := 0
	for i := 0; currentSize < totalSeriesSize; i++ {
		isHistogram := i%2 != 0 // Half of the series will be float and the other half will be native histograms.
		s := seriesWithLabelsOfSize(1024, i, isHistogram)
		writeReq.Timeseries = append(writeReq.Timeseries, s)
		if isHistogram {
			currentSize += s.Size()
		}
	}

	// Write the series.
	ingesterClient := prepareHealthyIngester(t, func(limits *validation.Limits) { limits.NativeHistogramsIngestionEnabled = true })
	ctx := user.InjectOrgID(context.Background(), userID)
	_, err := ingesterClient.Push(ctx, writeReq)
	require.NoError(t, err)

	// Get active series
	req, err := client.ToActiveSeriesRequest([]*labels.Matcher{
		labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, "test"),
	})
	req.Type = client.NATIVE_HISTOGRAM_SERIES
	require.NoError(t, err)

	server := &mockActiveSeriesServer{ctx: ctx}
	err = ingesterClient.ActiveSeries(req, server)
	require.NoError(t, err)

	// Check that all series were returned.
	returnedSeriesCount := 0
	for _, res := range server.responses {
		returnedSeriesCount += len(res.Metric)
		// Check that all series have a corresponding bucket count.
		assert.Equal(t, len(res.Metric), len(res.BucketCount), "All series should have a bucket count.")
		for _, bc := range res.BucketCount {
			assert.Equal(t, uint64(8), bc)
		}
	}
	assert.Equal(t, len(writeReq.Timeseries)/2, returnedSeriesCount)

	// Check that we got the correct number of messages.
	assert.Equal(t, expectedMessageCount, len(server.responses))
}

func BenchmarkIngester_ActiveSeries(b *testing.B) {
	const (
		userID     = "test"
		numSeries  = 2e6
		metricName = "metric_name"
	)

	in := prepareHealthyIngester(b, nil)
	ctx := user.InjectOrgID(context.Background(), userID)

	writeReq := &mimirpb.WriteRequest{Source: mimirpb.API}
	for s := 0; s < numSeries; s++ {
		writeReq.Timeseries = append(writeReq.Timeseries, mimirpb.PreallocTimeseries{
			TimeSeries: &mimirpb.TimeSeries{
				Labels: mimirpb.FromLabelsToLabelAdapters(labels.FromStrings(
					model.MetricNameLabel, metricName,
					// Use mod prime to make label values repeat every n series
					"mod_10", strconv.Itoa(s%(2*5)),
					"mod_4199", strconv.Itoa(s%(13*17*19)))),
				// Make a new slice for each series: Push returns the series to a pool that keeps their slices for reuse,
				// so the series must not share a backing array.
				Samples: []mimirpb.Sample{{TimestampMs: 1_000, Value: 1}},
			},
		})
	}
	_, err := in.Push(ctx, writeReq)
	require.NoError(b, err)

	for _, bc := range []struct {
		name     string
		matchers []*client.LabelMatcher
	}{
		{
			name:     "few series",
			matchers: []*client.LabelMatcher{{Name: "mod_4199", Value: "0", Type: client.EQUAL}},
		},
		{
			name:     "~10% of series",
			matchers: []*client.LabelMatcher{{Name: "mod_10", Value: "0", Type: client.EQUAL}},
		},
	} {
		b.Run(bc.name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				req := &client.ActiveSeriesRequest{Matchers: bc.matchers}
				server := &mockActiveSeriesServer{ctx: ctx, discard: true}
				require.NoError(b, in.ActiveSeries(req, server))
			}
		})
	}
}

type mockActiveSeriesServer struct {
	client.Ingester_ActiveSeriesServer
	discard   bool
	responses []*client.ActiveSeriesResponse
	ctx       context.Context
}

func (s *mockActiveSeriesServer) Send(resp *client.ActiveSeriesResponse) error {
	if s.discard {
		return nil
	}
	// Capture the wire response before the sender reuses its buffers.
	data, err := resp.Marshal()
	if err != nil {
		return err
	}
	var sent client.ActiveSeriesResponse
	if err := sent.Unmarshal(data); err != nil {
		return err
	}
	s.responses = append(s.responses, &sent)
	return nil
}

func (s *mockActiveSeriesServer) Context() context.Context {
	return s.ctx
}

func TestMatchAllSeries(t *testing.T) {
	tests := []struct {
		name     string
		matchers []*labels.Matcher
		expected bool
	}{
		{
			name:     "empty matchers",
			matchers: []*labels.Matcher{},
			expected: false,
		},
		{
			name: "single matcher with regexp .*",
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchRegexp, "foo", ".*"),
			},
			expected: true,
		},
		{
			name: "single matcher on __name__ with regexp .+",
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchRegexp, model.MetricNameLabel, ".+"),
			},
			expected: true,
		},
		{
			name: "single matcher on __name__ with not-equal to empty string",
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchNotEqual, model.MetricNameLabel, ""),
			},
			expected: true,
		},
		{
			name: "single matcher with different regexp pattern",
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchRegexp, "foo", "bar"),
			},
			expected: false,
		},
		{
			name: "multiple matchers with regexp .*",
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchRegexp, "foo", ".*"),
				labels.MustNewMatcher(labels.MatchEqual, "bar", "baz"),
			},
			expected: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			result := matchAllSeries(tc.matchers)
			assert.Equal(t, tc.expected, result)
		})
	}
}

func TestActiveSeriesBatch(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	srv := &mockActiveSeriesServer{ctx: ctx}
	batch := newActiveSeriesBatch(srv, true)
	defer batch.release()

	lbls := []mimirpb.LabelAdapter{{Name: "job", Value: "api"}}
	require.NoError(t, batch.add(lbls, 4))
	lbls[0].Value = "db"
	require.NoError(t, batch.add(lbls, 8))
	require.NoError(t, batch.flush())
	require.NoError(t, batch.flush())
	require.Len(t, srv.responses, 1)
	require.Len(t, srv.responses[0].Metric, 2)
	require.Equal(t, "api", srv.responses[0].Metric[0].Labels[0].Value)
	require.Equal(t, "db", srv.responses[0].Metric[1].Labels[0].Value)
	require.Equal(t, []uint64{4, 8}, srv.responses[0].BucketCount)

	require.NoError(t, batch.add(lbls, 2))
	cancel()
	require.ErrorIs(t, batch.flush(), context.Canceled)
}
