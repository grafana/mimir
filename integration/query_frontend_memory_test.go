// SPDX-License-Identifier: AGPL-3.0-only

package integration

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/grafana/e2e"
	e2edb "github.com/grafana/e2e/db"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/prompb"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/integration/e2emimir"
)

func TestQueryFrontendMemoryWorkloads(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit uint64
	}{
		{
			name:  "memory limiting disabled",
			limit: 0,
		},
		{
			name:  "memory limiting enabled with heap usage below the limit",
			limit: 1 << 30,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runQueryFrontendTest(t, queryFrontendTestConfig{
				shardedQueries:               true,
				disableResultsCache:          true,
				memoryUtilizationLimit:       tc.limit,
				remoteExecutionEnabled:       true,
				useMQEForSplittingAndCaching: true,
				setup: func(t *testing.T, s *e2e.Scenario) (string, map[string]string) {
					flags := mergeFlags(BlocksStorageFlags(), BlocksStorageS3Flags(), map[string]string{
						"-blocks-storage.tsdb.block-ranges-period":    "48h",
						"-blocks-storage.tsdb.retention-period":       "48h",
						"-query-frontend.query-sharding-total-shards": "4",
					})
					minio := e2edb.NewMinio(9000, flags["-blocks-storage.s3.bucket-name"])
					require.NoError(t, s.StartAndWaitReady(minio))
					return "", flags
				},
				queryWorkload: runSyntheticFrontendMemoryWorkloads,
			})
		})
	}
}

func runSyntheticFrontendMemoryWorkloads(t *testing.T, distributor, frontend *e2emimir.MimirService) {
	// These values are synthetic and deliberately bounded for routine integration tests.
	const seriesCount = 256
	const samplesPerSeries = 128
	now := time.Now().Truncate(time.Second)
	series := make([]prompb.TimeSeries, 0, seriesCount*2)
	for i := range seriesCount {
		samples := make([]prompb.Sample, 0, samplesPerSeries)
		for j := range samplesPerSeries {
			samples = append(samples, prompb.Sample{
				Timestamp: now.Add(time.Duration(j-samplesPerSeries+1) * time.Second).UnixMilli(),
				Value:     float64(j + 1),
			})
		}
		series = append(series, prompb.TimeSeries{
			Labels: []prompb.Label{
				{Name: "__name__", Value: "synthetic_memory_samples"},
				{Name: "replica", Value: strconv.Itoa(i % 2)},
				{Name: "series", Value: strconv.Itoa(i)},
			},
			Samples: samples,
		}, prompb.TimeSeries{
			Labels: []prompb.Label{
				{Name: "__name__", Value: "synthetic_memory_info"},
				{Name: "group", Value: strconv.Itoa(i % 8)},
				{Name: "series", Value: strconv.Itoa(i)},
			},
			Samples: []prompb.Sample{{Timestamp: now.UnixMilli(), Value: 1}},
		})
	}
	for i := range 16 {
		for bucketIndex, le := range []string{"0.1", "0.5", "1", "+Inf"} {
			samples := make([]prompb.Sample, 0, samplesPerSeries)
			for j := range samplesPerSeries {
				samples = append(samples, prompb.Sample{
					Timestamp: now.Add(time.Duration(j-samplesPerSeries+1) * time.Second).UnixMilli(),
					Value:     float64((j + 1) * (bucketIndex + 1)),
				})
			}
			series = append(series, prompb.TimeSeries{
				Labels: []prompb.Label{
					{Name: "__name__", Value: "synthetic_memory_duration_seconds_bucket"},
					{Name: "le", Value: le},
					{Name: "service", Value: strconv.Itoa(i)},
				},
				Samples: samples,
			})
		}
	}

	clients := make([]*e2emimir.Client, 0, 2)
	for _, tenant := range []string{"synthetic-a", "synthetic-b"} {
		c, err := e2emimir.NewClient(distributor.HTTPEndpoint(), frontend.HTTPEndpoint(), "", "", tenant)
		require.NoError(t, err)
		response, err := c.Push(series)
		require.NoError(t, err)
		require.Equal(t, 200, response.StatusCode)
		require.NoError(t, response.Body.Close())
		clients = append(clients, c)
	}

	branches := make([]string, 64)
	for i := range branches {
		branches[i] = fmt.Sprintf(`synthetic_memory_samples{series="%d"}`, i)
	}
	for _, tc := range []struct {
		name       string
		expression string
		rangeQuery bool
		series     int
	}{
		{name: "nested aggregation", expression: "count(count without(replica)(synthetic_memory_samples))", series: 1},
		{name: "wide vector", expression: "synthetic_memory_samples", series: seriesCount},
		{name: "month range vector", expression: "synthetic_memory_samples[30d]", series: seriesCount},
		{name: "label join", expression: "synthetic_memory_samples * on(series) group_left(group) synthetic_memory_info", series: seriesCount},
		{name: "dense subquery", expression: "sum_over_time((sum by(series)(synthetic_memory_samples))[1h:1s])", series: seriesCount},
		{name: "fine step range with empty matcher", expression: `synthetic_memory_samples{host=""}`, rangeQuery: true, series: seriesCount},
		{name: "histogram range", expression: "histogram_quantile(0.9, sum by(le, service)(rate(synthetic_memory_duration_seconds_bucket[1m])))", rangeQuery: true, series: 16},
		{name: "generated expression", expression: strings.Join(branches, " or "), series: len(branches)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var wg sync.WaitGroup
			for _, c := range clients {
				for range 3 {
					wg.Go(func() {
						var value model.Value
						var err error
						if tc.rangeQuery {
							value, _, _, err = c.QueryRange(tc.expression, now.Add(-time.Minute), now, time.Second)
						} else {
							value, _, _, err = c.Query(tc.expression, now)
						}
						if err != nil {
							t.Errorf("query failed: %v", err)
							return
						}
						var count int
						switch result := value.(type) {
						case model.Vector:
							count = len(result)
						case model.Matrix:
							count = len(result)
						default:
							t.Errorf("unexpected result type: %T", value)
							return
						}
						if count != tc.series {
							t.Errorf("expected %d result series, got %d", tc.series, count)
						}
					})
				}
			}
			wg.Wait()
		})
	}
}
