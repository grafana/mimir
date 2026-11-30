// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
)

func prepareBenchmarkHeadStatisticsIngester(b testing.TB) *Ingester {
	cfg := defaultIngesterTestConfig(b)
	cfg.BlocksStorageConfig.TSDB.IndexLookupPlanning.Enabled = true
	cfg.BlocksStorageConfig.TSDB.IndexLookupPlanning.MinSeriesPerBlockForQueryPlanning = 10
	// The benchmarks call the statistics functions directly. The long collection interval and the disabled change check
	// make it unlikely that the background loop runs at the same time.
	cfg.BlocksStorageConfig.TSDB.IndexLookupPlanning.StatisticsCollectionFrequency = 24 * time.Hour
	cfg.BlocksStorageConfig.TSDB.IndexLookupPlanning.StatisticsChangeCheckFrequency = 0

	limits := defaultLimitsTestConfig()
	limits.MaxGlobalSeriesPerUser = 0
	limits.MaxGlobalSeriesPerMetric = 0
	i, r, err := prepareIngesterWithBlocksStorageAndLimits(b, cfg, limits, nil, "", nil)
	require.NoError(b, err)
	startAndWaitHealthy(b, i, r)
	return i
}

func BenchmarkIngester_refreshHeadStatisticsForAllUsers(b *testing.B) {
	const seriesPerTenant = 20

	for _, tenants := range []int{100, 1000} {
		b.Run(fmt.Sprintf("tenants=%d", tenants), func(b *testing.B) {
			i := prepareBenchmarkHeadStatisticsIngester(b)

			for t := 0; t < tenants; t++ {
				userID := fmt.Sprintf("user-%d", t)
				pushHeadStatisticsSeries(b, i, userID, 0, seriesPerTenant)
				db := i.getTSDB(userID)
				require.NotNil(b, db)
				require.NoError(b, db.generateHeadStatistics())
			}

			b.ReportAllocs()
			for b.Loop() {
				i.refreshHeadStatisticsForAllUsers(b.Context(), true)
			}

			require.Equal(b, float64(0), testutil.ToFloat64(i.metrics.headStatisticsChangeRefreshes))
		})
	}
}

func BenchmarkUserTSDB_generateHeadStatistics(b *testing.B) {
	const batchSize = 10_000

	for _, series := range []int{100_000, 1_000_000} {
		b.Run(fmt.Sprintf("series=%d", series), func(b *testing.B) {
			i := prepareBenchmarkHeadStatisticsIngester(b)

			ctx := user.InjectOrgID(b.Context(), "user-1")
			for from := 0; from < series; from += batchSize {
				to := min(from+batchSize, series)
				lbls := make([][]mimirpb.LabelAdapter, 0, to-from)
				samples := make([]mimirpb.Sample, 0, to-from)
				for n := from; n < to; n++ {
					lbls = append(lbls, mimirpb.FromLabelsToLabelAdapters(labels.FromStrings(
						model.MetricNameLabel, "metric_"+strconv.Itoa(n%100),
						"job", "job_"+strconv.Itoa(n%10),
						"instance", "instance_"+strconv.Itoa(n%1000),
						"pod", "pod_"+strconv.Itoa(n),
					)))
					samples = append(samples, mimirpb.Sample{TimestampMs: int64(n), Value: 1})
				}
				_, err := i.Push(ctx, mimirpb.ToWriteRequest(lbls, samples, nil, nil, mimirpb.API))
				require.NoError(b, err)
			}

			db := i.getTSDB("user-1")
			require.NotNil(b, db)
			require.Equal(b, uint64(series), db.Head().NumSeries())

			b.ReportAllocs()
			for b.Loop() {
				require.NoError(b, db.generateHeadStatistics())
			}

			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(series), "ns/series")
		})
	}
}
