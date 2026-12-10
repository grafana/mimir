// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/grafana/dskit/services"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
	mimir_tsdb "github.com/grafana/mimir/pkg/storage/tsdb"
)

// BenchmarkIngester_QueryStreamSmallSelects is the queriers' and rulers' QueryStream requests of a few series each, of
// which an ingester serves tens of thousands a second: what each costs beyond its series' chunks, by the TSDB and by
// the MimirEngine, with as many store shards as a tenant of up to a few hundred thousand series and of over a million.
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
