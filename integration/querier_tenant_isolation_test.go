// SPDX-License-Identifier: AGPL-3.0-only

package integration

import (
	"net/http"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/prompb"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/integration/e2emimir"
)

func TestQuerierTenantIsolation(t *testing.T) {
	s, mimir := newMimirSingleBinaryWithLocalFilesytemBucket(t, "mimir", map[string]string{
		"-auth.multitenancy-enabled": "true",
	})
	defer s.Close()
	require.NoError(t, s.StartAndWaitReady(mimir))

	const allSeries = `{__name__=~".+"}`
	const step = time.Minute
	end := time.Now().Truncate(time.Second)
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

		series := make([]prompb.TimeSeries, 0, len(samples))
		for _, sample := range samples {
			series = append(series, prompb.TimeSeries{
				Labels: metricToPrompbLabels(sample.Metric),
				Samples: []prompb.Sample{
					{Timestamp: start.UnixMilli(), Value: float64(sample.Value) - 1},
					{Timestamp: end.UnixMilli(), Value: float64(sample.Value)},
				},
			})
		}
		res, err := c.Push(series)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, res.StatusCode)
		return c
	}

	a := push("tenant-a", privateA, sharedA)
	b := push("tenant-b", privateB, sharedB)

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
}
