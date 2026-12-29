// SPDX-License-Identifier: AGPL-3.0-only

package sharding

import (
	"context"
	"testing"
	"time"

	"github.com/grafana/dskit/user"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/frontend/querymiddleware/shardingtest"
	"github.com/grafana/mimir/pkg/frontend/querymiddleware/testdatagen"
	"github.com/grafana/mimir/pkg/streamingpromql/requestoptions"
	"github.com/grafana/mimir/pkg/streamingpromql/testutils"
)

func TestQuerySharding_SubsetLabelShardingCorrectness(t *testing.T) {
	dataStart := time.Unix(0, 0)
	start := dataStart.Add(5 * time.Minute)
	end := start.Add(time.Minute)
	step := 30 * time.Second
	expr := `histogram_quantile(0.5, sum by (job, zone, le) (rate(request_duration_seconds_bucket[2m])))`

	// Each output group (job, zone) is a histogram whose buckets (le) come from separate series, with
	// contributions from two instances (0 and 1).
	// Instances 0 and 1 have different latencies.
	// Sharding by anything other than (job, zone), like the full label set, would split a histogram
	// across shards and change the quantile.
	//
	//   api/east:    1, 4, 5 (x3)    -> median 1.5
	//   api/west:    2, 5, 6 (x3)    -> median 4/3
	//   worker/east: 3, 6, 7 (x3)    -> median 7/6
	//   worker/west: 4, 7, 8 (x3)    -> median 1
	bucket := func(job, zone, instance, le string, increment float64) storage.Series {
		return testdatagen.NewSeries(labels.FromStrings(
			"__name__", "request_duration_seconds_bucket",
			"job", job, "zone", zone, "instance", instance, "le", le,
		), dataStart, end, step, testdatagen.Factor(increment))
	}
	series := []storage.Series{
		bucket("api", "east", "0", "1", 2), bucket("api", "east", "0", "2", 4), bucket("api", "east", "0", "+Inf", 4),
		bucket("api", "east", "1", "1", 1), bucket("api", "east", "1", "2", 8), bucket("api", "east", "1", "+Inf", 11),
		bucket("api", "west", "0", "1", 3), bucket("api", "west", "0", "2", 5), bucket("api", "west", "0", "+Inf", 5),
		bucket("api", "west", "1", "1", 3), bucket("api", "west", "1", "2", 10), bucket("api", "west", "1", "+Inf", 13),
		bucket("worker", "east", "0", "1", 4), bucket("worker", "east", "0", "2", 6), bucket("worker", "east", "0", "+Inf", 6),
		bucket("worker", "east", "1", "1", 5), bucket("worker", "east", "1", "2", 12), bucket("worker", "east", "1", "+Inf", 15),
		bucket("worker", "west", "0", "1", 5), bucket("worker", "west", "0", "2", 7), bucket("worker", "west", "0", "+Inf", 7),
		bucket("worker", "west", "1", "1", 7), bucket("worker", "west", "1", "2", 14), bucket("worker", "west", "1", "+Inf", 17),
	}

	apiEast := labels.FromStrings("job", "api", "zone", "east")
	apiWest := labels.FromStrings("job", "api", "zone", "west")
	workerEast := labels.FromStrings("job", "worker", "zone", "east")
	workerWest := labels.FromStrings("job", "worker", "zone", "west")

	// Timestamps are in milliseconds: the query evaluates at 5m, 5m30s and 6m.
	expectedInstant := &promql.Result{Value: promql.Vector{
		{Metric: apiEast, T: 360_000, F: 1.5},
		{Metric: apiWest, T: 360_000, F: 4.0 / 3},
		{Metric: workerEast, T: 360_000, F: 7.0 / 6},
		{Metric: workerWest, T: 360_000, F: 1},
	}}
	expectedRange := &promql.Result{Value: promql.Matrix{
		{Metric: apiEast, Floats: []promql.FPoint{{T: 300_000, F: 1.5}, {T: 330_000, F: 1.5}, {T: 360_000, F: 1.5}}},
		{Metric: apiWest, Floats: []promql.FPoint{{T: 300_000, F: 4.0 / 3}, {T: 330_000, F: 4.0 / 3}, {T: 360_000, F: 4.0 / 3}}},
		{Metric: workerEast, Floats: []promql.FPoint{{T: 300_000, F: 7.0 / 6}, {T: 330_000, F: 7.0 / 6}, {T: 360_000, F: 7.0 / 6}}},
		{Metric: workerWest, Floats: []promql.FPoint{{T: 300_000, F: 1}, {T: 330_000, F: 1}, {T: 360_000, F: 1}}},
	}}

	testCases := map[string]struct {
		rangeQuery     bool
		numShards      int
		expectedResult *promql.Result
		// expectedShards are the selectors received by the queryable, in any order.
		expectedShards []string
	}{
		"instant query, 2 shards": {
			rangeQuery:     false,
			numShards:      2,
			expectedResult: expectedInstant,
			expectedShards: []string{"1_of_2_by_job,zone", "2_of_2_by_job,zone"},
		},
		"instant query, 4 shards": {
			rangeQuery:     false,
			numShards:      4,
			expectedResult: expectedInstant,
			expectedShards: []string{"1_of_4_by_job,zone", "2_of_4_by_job,zone", "3_of_4_by_job,zone", "4_of_4_by_job,zone"},
		},
		"instant query, 8 shards": {
			rangeQuery:     false,
			numShards:      8,
			expectedResult: expectedInstant,
			expectedShards: []string{"1_of_8_by_job,zone", "2_of_8_by_job,zone", "3_of_8_by_job,zone", "4_of_8_by_job,zone", "5_of_8_by_job,zone", "6_of_8_by_job,zone", "7_of_8_by_job,zone", "8_of_8_by_job,zone"},
		},
		"range query, 2 shards": {
			rangeQuery:     true,
			numShards:      2,
			expectedResult: expectedRange,
			expectedShards: []string{"1_of_2_by_job,zone", "2_of_2_by_job,zone"},
		},
		"range query, 4 shards": {
			rangeQuery:     true,
			numShards:      4,
			expectedResult: expectedRange,
			expectedShards: []string{"1_of_4_by_job,zone", "2_of_4_by_job,zone", "3_of_4_by_job,zone", "4_of_4_by_job,zone"},
		},
		"range query, 8 shards": {
			rangeQuery:     true,
			numShards:      8,
			expectedResult: expectedRange,
			expectedShards: []string{"1_of_8_by_job,zone", "2_of_8_by_job,zone", "3_of_8_by_job,zone", "4_of_8_by_job,zone", "5_of_8_by_job,zone", "6_of_8_by_job,zone", "7_of_8_by_job,zone", "8_of_8_by_job,zone"},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := user.InjectOrgID(t.Context(), "test-user")
			newQuery := func(ctx context.Context, engine promql.QueryEngine, queryable storage.Queryable) promql.Query {
				var query promql.Query
				var err error
				if tc.rangeQuery {
					query, err = engine.NewRangeQuery(ctx, queryable, nil, expr, start, end, step)
				} else {
					query, err = engine.NewInstantQuery(ctx, queryable, nil, expr, end)
				}
				require.NoError(t, err)
				t.Cleanup(query.Close)
				return query
			}

			// The unsharded result must match the expectation too, otherwise the test data or the expectation is wrong.
			unshardedEngine, _ := createEngine(t, 0)
			unshardedResult := newQuery(ctx, unshardedEngine, testdatagen.StorageSeriesQueryable(series)).Exec(ctx)
			require.NoError(t, unshardedResult.Err)
			require.Empty(t, unshardedResult.Warnings)
			testutils.RequireEqualResults(t, expr, tc.expectedResult, unshardedResult, false)

			querier := &testdatagen.QuerierMock{Series: series}
			queryable := storage.QueryableFunc(func(int64, int64) (storage.Querier, error) { return querier, nil })
			shardedEngine, reg := createEngine(t, tc.numShards)
			shardedCtx := requestoptions.ContextWithOptions(ctx, requestoptions.Options{
				PropagatedHeaders: map[string][]string{"X-Mimir-Subset-Label-Sharding": {"true"}},
			})
			shardedResult := newQuery(shardedCtx, shardedEngine, queryable).Exec(shardedCtx)
			require.NoError(t, shardedResult.Err)
			require.Empty(t, shardedResult.Warnings)
			testutils.RequireEqualResults(t, expr, tc.expectedResult, shardedResult, false)
			shardingtest.AssertShardingMetricsForStrategy(t, reg, 1, tc.numShards, "subset_labels_multiple")

			require.ElementsMatch(t, tc.expectedShards, querier.ShardLabelValues())
		})
	}
}
