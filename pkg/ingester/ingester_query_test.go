// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"testing"

	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/storage/sharding"
)

func TestIngester_QueryStream_EmptyResponseReason(t *testing.T) {
	const (
		shardCount = 2
		sampleTs   = 1000
	)

	reg := prometheus.NewPedanticRegistry()
	i, r, err := prepareIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), nil, reg)
	require.NoError(t, err)
	startAndWaitHealthy(t, i, r)

	ctx := user.InjectOrgID(t.Context(), userID)
	single := labels.FromStrings(model.MetricNameLabel, "single", "job", "a")
	for _, lbls := range []labels.Labels{
		labels.FromStrings(model.MetricNameLabel, "foo", "job", "a"),
		labels.FromStrings(model.MetricNameLabel, "foo", "job", "b"),
		single,
	} {
		_, err := i.Push(ctx, mockWriteRequest(t, lbls, 1, sampleTs))
		require.NoError(t, err)
	}

	// The head shards series by the stable hash of their labels.
	singleShard := labels.StableHash(single) % shardCount
	shardMatcher := func(shardIndex uint64) *client.LabelMatcher {
		return &client.LabelMatcher{Type: client.EQUAL, Name: sharding.ShardLabel, Value: sharding.ShardSelector{
			ShardIndex: shardIndex,
			ShardCount: shardCount,
		}.LabelValue()}
	}
	nameEq := func(name string) *client.LabelMatcher {
		return &client.LabelMatcher{Type: client.EQUAL, Name: model.MetricNameLabel, Value: name}
	}

	allReasons := []string{
		emptyQueryStreamNoTenantDB,
		emptyQueryStreamNoMetricName,
		emptyQueryStreamNoSeriesMatch,
		emptyQueryStreamNoShardMatch,
		emptyQueryStreamNoSamplesInRange,
		emptyQueryStreamClassificationFailed,
	}

	tests := map[string]struct {
		tenantID       string
		matchers       []*client.LabelMatcher
		start, end     int64
		expectedSeries int
		expectedReason string // Empty when the query returns series.
	}{
		"query with series": {
			matchers:       []*client.LabelMatcher{nameEq("foo")},
			expectedSeries: 2,
		},
		"sharded query with series in the shard": {
			matchers:       []*client.LabelMatcher{nameEq("single"), shardMatcher(singleShard)},
			expectedSeries: 1,
		},
		"tenant without TSDB": {
			tenantID:       "other-tenant",
			matchers:       []*client.LabelMatcher{nameEq("foo")},
			expectedReason: emptyQueryStreamNoTenantDB,
		},
		"metric name not in the head": {
			matchers:       []*client.LabelMatcher{nameEq("missing")},
			expectedReason: emptyQueryStreamNoMetricName,
		},
		"finite metric name regexp not in the head": {
			matchers:       []*client.LabelMatcher{{Type: client.REGEX_MATCH, Name: model.MetricNameLabel, Value: "missing|other"}},
			expectedReason: emptyQueryStreamNoMetricName,
		},
		"metric name in the head, other matcher does not match": {
			matchers:       []*client.LabelMatcher{nameEq("foo"), {Type: client.EQUAL, Name: "job", Value: "missing"}},
			expectedReason: emptyQueryStreamNoSeriesMatch,
		},
		"no metric name matcher, other matcher does not match": {
			matchers:       []*client.LabelMatcher{{Type: client.EQUAL, Name: "job", Value: "missing"}},
			expectedReason: emptyQueryStreamNoSeriesMatch,
		},
		"metric name regexp without a finite set of names": {
			matchers:       []*client.LabelMatcher{{Type: client.REGEX_MATCH, Name: model.MetricNameLabel, Value: "miss.*"}},
			expectedReason: emptyQueryStreamNoSeriesMatch,
		},
		"sharded query without series in the shard": {
			matchers:       []*client.LabelMatcher{nameEq("single"), shardMatcher(1 - singleShard)},
			expectedReason: emptyQueryStreamNoShardMatch,
		},
		"series without samples in the time range": {
			matchers:       []*client.LabelMatcher{nameEq("foo")},
			start:          100 * sampleTs,
			end:            200 * sampleTs,
			expectedReason: emptyQueryStreamNoSamplesInRange,
		},
		"sharded series without samples in the time range": {
			matchers:       []*client.LabelMatcher{nameEq("single"), shardMatcher(singleShard)},
			start:          100 * sampleTs,
			end:            200 * sampleTs,
			expectedReason: emptyQueryStreamNoSamplesInRange,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tenantID := userID
			if tc.tenantID != "" {
				tenantID = tc.tenantID
			}
			start, end := tc.start, tc.end
			if start == 0 && end == 0 {
				start, end = 0, 2*sampleTs
			}

			before := make(map[string]float64, len(allReasons))
			for _, reason := range allReasons {
				before[reason] = testutil.ToFloat64(i.metrics.emptyQueryStreams.WithLabelValues(reason))
			}

			s := stream{ctx: user.InjectOrgID(t.Context(), tenantID)}
			err := i.QueryStream(&client.QueryRequest{
				StartTimestampMs:         start,
				EndTimestampMs:           end,
				Matchers:                 tc.matchers,
				StreamingChunksBatchSize: 64,
			}, &s)
			require.NoError(t, err)

			series := 0
			for _, resp := range s.responses {
				series += len(resp.StreamingSeries)
			}
			require.Equal(t, tc.expectedSeries, series)

			for _, reason := range allReasons {
				expectedDelta := 0.0
				if reason == tc.expectedReason {
					expectedDelta = 1
				}
				actualDelta := testutil.ToFloat64(i.metrics.emptyQueryStreams.WithLabelValues(reason)) - before[reason]
				require.Equal(t, expectedDelta, actualDelta, "reason %q", reason)
			}
		})
	}
}
