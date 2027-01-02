// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/grafana/mimir/pkg/storage/cost"
)

func mustCostSamplingRequest(t *testing.T, mint, maxt int64, skipHistogramBuckets bool, matchers ...*labels.Matcher) *cost.SamplingRequest {
	t.Helper()
	req, err := cost.NewRequest(mint, maxt, skipHistogramBuckets, matchers)
	require.NoError(t, err)
	return req
}

func TestIngesterSampleQueryCost(t *testing.T) {
	i := requireActiveIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	ctx := user.InjectOrgID(t.Context(), "sampling-tenant")
	for n := range 100 {
		ls := labels.FromStrings("__name__", "up", "instance", fmt.Sprint(n))
		for ts := int64(0); ts <= 60000; ts += 15000 {
			_, err := i.Push(ctx, mockWriteRequest(t, ls, 1, ts))
			require.NoError(t, err)
		}
	}
	req := mustCostSamplingRequest(t, 0, 60000, false, labels.MustNewMatcher(labels.MatchEqual, "__name__", "up"))
	res, err := i.SampleQueryCost(ctx, req)
	require.NoError(t, err)
	require.NoError(t, res.Validate())
	require.False(t, res.Unsupported)
	require.Equal(t, uint64(cost.MaxChunks), res.ChunksExamined)
	require.LessOrEqual(t, res.SeriesExamined, uint64(cost.MaxSeries))
	stats, _, err := res.Statistics()
	require.NoError(t, err)
	require.Equal(t, float64(15000), stats.IntervalMilliseconds)
	require.Equal(t, float64(1), stats.AveragePointCost)

	partial := *req
	partial.Start = 30001
	partial.End = 45000
	measured, err := i.SampleQueryCost(ctx, &partial)
	require.NoError(t, err)
	measuredStats, _, err := measured.Statistics()
	require.NoError(t, err)
	require.Equal(t, float64(15000), measuredStats.IntervalMilliseconds)

	empty, err := i.SampleQueryCost(user.InjectOrgID(t.Context(), "other-tenant"), req)
	require.NoError(t, err)
	require.Zero(t, empty.Points)

	for name, invalid := range map[string]*cost.SamplingRequest{
		"reversed range": {Start: 10, End: 0, Matchers: []cost.Matcher{{Name: "__name__", Value: "up"}}},
		"no matchers":    {Start: 0, End: 10},
	} {
		t.Run(name, func(t *testing.T) {
			_, err = i.SampleQueryCost(ctx, invalid)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
		})
	}
}

func TestIngesterSampleQueryCostUnsupportedLayouts(t *testing.T) {
	for _, layout := range []string{"out of order", "head and block"} {
		t.Run(layout, func(t *testing.T) {
			cfg := defaultIngesterTestConfig(t)
			limits := defaultLimitsTestConfig()
			limits.OutOfOrderTimeWindow = model.Duration(time.Hour)
			i, ring, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, "", prometheus.NewRegistry())
			require.NoError(t, err)
			startAndWaitHealthy(t, i, ring)
			ctx := user.InjectOrgID(t.Context(), "tenant")
			ls := labels.FromStrings("__name__", "up")
			_, err = i.Push(ctx, mockWriteRequest(t, ls, 1, 60000))
			require.NoError(t, err)
			if layout == "head and block" {
				i.Flush()
			}
			ts := int64(30000)
			if layout == "head and block" {
				ts = 90000
			}
			_, err = i.Push(ctx, mockWriteRequest(t, ls, 1, ts))
			require.NoError(t, err)
			req := mustCostSamplingRequest(t, 0, 120000, false, labels.MustNewMatcher(labels.MatchEqual, "__name__", "up"))
			res, err := i.SampleQueryCost(ctx, req)
			require.NoError(t, err)
			require.True(t, res.Unsupported)
			require.Zero(t, res.ChunkBytes)
			require.Zero(t, res.ChunksExamined)

			canceled, cancel := context.WithCancel(ctx)
			cancel()
			_, err = i.SampleQueryCost(canceled, req)
			// A canceled request must not become a successful fallback.
			require.Error(t, err)
		})
	}
}

func TestIngesterSampleQueryCostNativeHistogram(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	limits := defaultLimitsTestConfig()
	limits.NativeHistogramsIngestionEnabled = true
	i, ring, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, "", prometheus.NewRegistry())
	require.NoError(t, err)
	startAndWaitHealthy(t, i, ring)

	ctx := user.InjectOrgID(t.Context(), "hist-tenant")
	ls := labels.FromStrings("__name__", "rpc_duration_seconds")
	for ts := int64(0); ts <= 30000; ts += 15000 {
		_, err := i.Push(ctx, mockHistogramWriteRequest(ls, ts, 20, false))
		require.NoError(t, err)
	}

	fullReq := mustCostSamplingRequest(t, 0, 30000, false, labels.MustNewMatcher(labels.MatchEqual, "__name__", "rpc_duration_seconds"))
	fullRes, err := i.SampleQueryCost(ctx, fullReq)
	require.NoError(t, err)
	require.NoError(t, fullRes.Validate())
	fullStats, _, err := fullRes.Statistics()
	require.NoError(t, err)
	require.Equal(t, float64(15000), fullStats.IntervalMilliseconds)
	require.Greater(t, fullStats.AveragePointCost, float64(1))

	skipReq := mustCostSamplingRequest(t, 0, 30000, true, labels.MustNewMatcher(labels.MatchEqual, "__name__", "rpc_duration_seconds"))
	skipRes, err := i.SampleQueryCost(ctx, skipReq)
	require.NoError(t, err)
	require.NoError(t, skipRes.Validate())
	skipStats, _, err := skipRes.Statistics()
	require.NoError(t, err)
	require.Positive(t, skipStats.AveragePointCost)
	require.Less(t, skipStats.AveragePointCost, fullStats.AveragePointCost)
}

func TestIngesterSampleQueryCostUnsupportedEngine(t *testing.T) {
	i := requireActiveIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	const tenantID = "non-prometheus-tenant"
	i.tsdbsMtx.Lock()
	i.tsdbs[tenantID] = &userTSDB{db: nonPrometheusTestEngine{}}
	i.tsdbsMtx.Unlock()
	defer func() {
		i.tsdbsMtx.Lock()
		delete(i.tsdbs, tenantID)
		i.tsdbsMtx.Unlock()
	}()

	ctx := user.InjectOrgID(t.Context(), tenantID)
	req := mustCostSamplingRequest(t, 0, 60000, false, labels.MustNewMatcher(labels.MatchEqual, "__name__", "up"))
	res, err := i.SampleQueryCost(ctx, req)
	require.NoError(t, err)
	require.True(t, res.Unsupported)
	require.Zero(t, res.ChunksExamined)
}
