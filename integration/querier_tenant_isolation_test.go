// SPDX-License-Identifier: AGPL-3.0-only

package integration

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/grafana/e2e"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/prompb"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/integration/e2emimir"
)

func TestQuerierTenantIsolation(t *testing.T) {
	t.Run("ingester", func(t *testing.T) { testQuerierTenantIsolation(t, false) })
	t.Run("store-gateway", func(t *testing.T) { testQuerierTenantIsolation(t, true) })
}

func testQuerierTenantIsolation(t *testing.T, fromBlocks bool) {
	flags := map[string]string{"-auth.multitenancy-enabled": "true"}
	if fromBlocks {
		// Query only shipped blocks, even while the ingester retains a local copy.
		flags["-querier.query-store-after"] = "0"
		flags["-querier.query-ingesters-within"] = "1ms"
		flags["-blocks-storage.bucket-store.ignore-blocks-within"] = "0"
		flags["-blocks-storage.bucket-store.sync-interval"] = "1s"
		flags["-blocks-storage.tsdb.ship-interval"] = "1s"
		flags["-compactor.cleanup-interval"] = "2s"
	}
	s, mimir := newMimirSingleBinaryWithLocalFilesytemBucket(t, "mimir", flags)
	defer s.Close()
	require.NoError(t, s.StartAndWaitReady(mimir))
	// The single-binary readiness endpoint does not check scheduler connections.
	require.NoError(t, mimir.WaitSumMetrics(e2e.Greater(0), "cortex_query_scheduler_connected_frontend_clients"))
	require.NoError(t, mimir.WaitSumMetrics(e2e.Greater(0), "cortex_query_scheduler_connected_querier_clients"))

	const allSeries = `{__name__=~".+"}`
	const step = time.Minute
	end := time.Now().Truncate(time.Second)
	if fromBlocks {
		// Keep both samples in the same TSDB block range so each tenant flushes one block.
		end = end.Truncate(time.Hour).Add(-step)
	}
	start := end.Add(-step)
	sample := func(name string, value model.SampleValue) *model.Sample {
		return &model.Sample{
			Metric:    model.Metric{model.MetricNameLabel: model.LabelValue(name)},
			Timestamp: model.Time(end.UnixMilli()),
			Value:     value,
		}
	}
	privateA, privateB := sample("tenant_a_only", 10), sample("tenant_b_only", 20)
	privateA.Metric["label_a"] = "a"
	privateB.Metric["label_b"] = "b"
	sharedA, sharedB := sample("shared_metric", 100), sample("shared_metric", 200)

	push := func(tenant string, samples ...*model.Sample) *e2emimir.Client {
		t.Helper()
		c, err := e2emimir.NewClient(mimir.HTTPEndpoint(), mimir.HTTPEndpoint(), "", "", tenant)
		require.NoError(t, err)

		req := &prompb.WriteRequest{}
		for _, sample := range samples {
			req.Timeseries = append(req.Timeseries, prompb.TimeSeries{
				Labels: metricToPrompbLabels(sample.Metric),
				Samples: []prompb.Sample{
					{Timestamp: start.UnixMilli(), Value: float64(sample.Value) - 1},
					{Timestamp: end.UnixMilli(), Value: float64(sample.Value)},
				},
			})
			req.Metadata = append(req.Metadata, prompb.MetricMetadata{
				MetricFamilyName: string(sample.Metric[model.MetricNameLabel]),
				Type:             prompb.MetricMetadata_GAUGE,
				Help:             "Help for " + tenant,
			})
		}
		res, err := c.PushRW1(req)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, res.StatusCode)
		return c
	}

	a := push("tenant-a", privateA, sharedA)
	b := push("tenant-b", privateB, sharedB)

	if fromBlocks {
		flushIngesterBlocks(t, mimir)
		require.NoError(t, mimir.WaitSumMetrics(e2e.GreaterOrEqual(2), "cortex_ingester_shipper_uploads_total"))
		require.NoError(t, mimir.WaitSumMetrics(e2e.GreaterOrEqual(2), "cortex_bucket_store_blocks_loaded"))
	} else {
		// Only ingesters serve metric metadata.
		t.Run("metric metadata", func(t *testing.T) {
			check := func(c *e2emimir.Client, private, help string) {
				t.Helper()
				res, err := c.GetPrometheusMetadata("")
				require.NoError(t, err)
				defer res.Body.Close()
				require.Equal(t, http.StatusOK, res.StatusCode)
				var got metadataResponse
				require.NoError(t, json.NewDecoder(res.Body).Decode(&got))
				require.Equal(t, "success", got.Status)
				require.Equal(t, map[string][]metadataResponseItem{
					private:         {{Type: "gauge", Help: help}},
					"shared_metric": {{Type: "gauge", Help: help}},
				}, got.Data)
			}
			check(a, "tenant_a_only", "Help for tenant-a")
			check(b, "tenant_b_only", "Help for tenant-b")
		})
	}

	t.Run("instant queries", func(t *testing.T) {
		check := func(c *e2emimir.Client, query string, expected ...*model.Sample) {
			t.Helper()
			result, warnings, _, err := c.Query(query, end)
			require.NoError(t, err)
			require.Empty(t, warnings)
			require.IsType(t, model.Vector{}, result)
			require.ElementsMatch(t, expected, result.(model.Vector), "query %q", query)
		}
		check(a, "tenant_a_only", privateA)
		check(b, "tenant_b_only", privateB)
		check(a, "tenant_b_only")
		check(b, "tenant_a_only")
		check(a, "shared_metric", sharedA)
		check(b, "shared_metric", sharedB)
		check(a, allSeries, privateA, sharedA)
		check(b, allSeries, privateB, sharedB)
	})

	t.Run("range queries", func(t *testing.T) {
		check := func(c *e2emimir.Client, query string, expected ...*model.Sample) {
			t.Helper()
			result, warnings, _, err := c.QueryRange(query, start, end, step)
			require.NoError(t, err)
			require.Empty(t, warnings)
			require.IsType(t, model.Matrix{}, result)
			var streams model.Matrix
			for _, sample := range expected {
				streams = append(streams, &model.SampleStream{
					Metric: sample.Metric,
					Values: []model.SamplePair{
						{Timestamp: model.Time(start.UnixMilli()), Value: sample.Value - 1},
						{Timestamp: sample.Timestamp, Value: sample.Value},
					},
				})
			}
			require.ElementsMatch(t, streams, result.(model.Matrix), "query %q", query)
		}
		check(a, allSeries, privateA, sharedA)
		check(b, allSeries, privateB, sharedB)
		check(a, "tenant_a_only", privateA)
		check(b, "tenant_b_only", privateB)
		check(a, "tenant_b_only")
		check(b, "tenant_a_only")
	})

	t.Run("series", func(t *testing.T) {
		check := func(c *e2emimir.Client, private, shared *model.Sample) {
			t.Helper()
			got, err := c.Series([]string{allSeries}, start, end)
			require.NoError(t, err)
			require.ElementsMatch(t, []model.LabelSet{model.LabelSet(private.Metric), model.LabelSet(shared.Metric)}, got)
		}
		check(a, privateA, sharedA)
		check(b, privateB, sharedB)
	})

	t.Run("label names", func(t *testing.T) {
		names, err := a.LabelNames(start, end, nil)
		require.NoError(t, err)
		require.ElementsMatch(t, []string{"__name__", "label_a"}, names)
		names, err = b.LabelNames(start, end, nil)
		require.NoError(t, err)
		require.ElementsMatch(t, []string{"__name__", "label_b"}, names)
	})

	t.Run("label values", func(t *testing.T) {
		values, err := a.LabelValues("__name__", start, end, nil)
		require.NoError(t, err)
		require.ElementsMatch(t, model.LabelValues{"tenant_a_only", "shared_metric"}, values)
		values, err = b.LabelValues("__name__", start, end, nil)
		require.NoError(t, err)
		require.ElementsMatch(t, model.LabelValues{"tenant_b_only", "shared_metric"}, values)
	})

	if fromBlocks {
		require.Positive(t, storeGatewaySeriesRequests(t, mimir))
	} else {
		require.Zero(t, storeGatewaySeriesRequests(t, mimir))
	}
}
