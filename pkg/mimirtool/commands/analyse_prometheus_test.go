// SPDX-License-Identifier: AGPL-3.0-only

package commands

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/api"
	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirtool/analyze"
)

func TestIdentifyMetricsInPrometheus_MetricUsedMoreThanOnce(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body string
		switch {
		case r.URL.Path == "/api/v1/label/__name__/values":
			body = `{"status":"success","data":["other_metric","up"]}`
		case r.FormValue("query") == `count by (job) (up{__ignore_usage__=""})`:
			body = `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"job":"a"},"value":[1,"10"]}]}}`
		default:
			body = `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"job":"a"},"value":[1,"5"]}]}}`
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)

	client, err := api.NewClient(api.Config{Address: server.URL})
	require.NoError(t, err)

	// A dashboard and a rule both use up.
	metricsUsed := model.LabelValues{"up", "up"}
	res, err := IdentifyMetricsInPrometheus(metricsUsed, v1.NewAPI(client), 1, time.Minute, log.NewNopLogger())
	require.NoError(t, err)

	assert.Equal(t, uint64(10), res.InUseActiveSeries)
	assert.Equal(t, uint64(5), res.AdditionalActiveSeries)
	assert.Equal(t, uint64(15), res.TotalActiveSeries)
	assert.Equal(t, []analyze.MetricCount{{Metric: "up", Count: 10, JobCounts: []analyze.JobCount{{Job: "a", Count: 10}}}}, res.InUseMetricCounts)
	assert.Equal(t, []analyze.MetricCount{{Metric: "other_metric", Count: 5, JobCounts: []analyze.JobCount{{Job: "a", Count: 5}}}}, res.AdditionalMetricCounts)
	assert.Empty(t, res.Errors)
}
