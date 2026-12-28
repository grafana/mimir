// SPDX-License-Identifier: AGPL-3.0-only

package integration

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/grafana/e2e"
	e2edb "github.com/grafana/e2e/db"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/integration/e2emimir"
)

// TestQueryFrontendMemoryTracking checks logs and metrics from the frontend's own
// process while real Mimir services handle successful and failed queries.
func TestQueryFrontendMemoryTracking(t *testing.T) {
	s, err := e2e.NewScenario(networkName)
	require.NoError(t, err)
	defer s.Close()

	flags := mergeFlags(BlocksStorageFlags(), BlocksStorageS3Flags(), map[string]string{
		"-query-frontend.query-stats-enabled":                                      "true",
		"-query-frontend.cache-results":                                            "false",
		"-query-frontend.enable-remote-execution":                                  "true",
		"-query-frontend.use-mimir-query-engine-for-sharding":                      "true",
		"-query-frontend.use-mimir-query-engine-for-splitting-and-caching-results": "true",
	})

	consul := e2edb.NewConsul()
	minio := e2edb.NewMinio(9000, flags["-blocks-storage.s3.bucket-name"])
	require.NoError(t, s.StartAndWaitReady(consul, minio))

	scheduler := e2emimir.NewQueryScheduler("query-scheduler", flags)
	require.NoError(t, s.StartAndWaitReady(scheduler))
	flags["-query-frontend.scheduler-address"] = scheduler.NetworkGRPCEndpoint()
	flags["-querier.scheduler-address"] = scheduler.NetworkGRPCEndpoint()

	ingester := e2emimir.NewIngester("ingester", consul.NetworkHTTPEndpoint(), flags)
	distributor := e2emimir.NewDistributor("distributor", consul.NetworkHTTPEndpoint(), flags)
	querier := e2emimir.NewQuerier("querier", consul.NetworkHTTPEndpoint(), flags)
	require.NoError(t, s.StartAndWaitReady(ingester, distributor, querier))
	for _, service := range []*e2emimir.MimirService{distributor, querier} {
		require.NoError(t, service.WaitSumMetricsWithOptions(e2e.Equals(1), []string{"cortex_ring_members"}, e2e.WithLabelMatchers(
			labels.MustNewMatcher(labels.MatchEqual, "name", "ingester"),
			labels.MustNewMatcher(labels.MatchEqual, "state", "ACTIVE"),
		)))
	}

	now := time.Now().Truncate(time.Second)
	series, wantVector, _ := generateFloatSeries("synthetic_memory_tracking", now)
	writer, err := e2emimir.NewClient(distributor.HTTPEndpoint(), "", "", "", "synthetic-tenant")
	require.NoError(t, err)
	response, err := writer.Push(series)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusOK, response.StatusCode)

	for _, tc := range []struct {
		name    string
		enabled bool
	}{
		{name: "memory tracking disabled"},
		{name: "memory tracking enabled", enabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frontend := e2emimir.NewQueryFrontend("query-frontend", consul.NetworkHTTPEndpoint(), mergeFlags(flags, map[string]string{
				"-query-frontend.query-stats-memory-tracking-enabled": strconv.FormatBool(tc.enabled),
				"-log.level":  "info",
				"-log.format": "json",
			}))
			require.NoError(t, s.StartAndWaitReady(frontend))
			defer func() { require.NoError(t, s.Stop(frontend)) }()

			client, err := e2emimir.NewClient("", frontend.HTTPEndpoint(), "", "", "synthetic-tenant")
			require.NoError(t, err)

			value, _, _, err := client.Query("synthetic_memory_tracking", now)
			require.NoError(t, err)
			require.Equal(t, wantVector, value.(model.Vector))

			value, _, _, err = client.QueryRange("synthetic_memory_tracking", now, now.Add(time.Second), time.Second)
			require.NoError(t, err)
			require.Len(t, value.(model.Matrix), len(wantVector))

			response, body, err := client.QueryRaw("sum(")
			require.NoError(t, err)
			require.Equal(t, http.StatusBadRequest, response.StatusCode, "%s", body)

			// Fetch only this frontend's logs. Every query stats line must agree with the flag.
			var stats []map[string]any
			require.Eventually(t, func() bool {
				output, err := e2e.RunCommandAndGetOutput("docker", "logs", s.NetworkName()+"-"+frontend.Name())
				require.NoError(t, err, "%s", output)
				stats = nil
				for _, line := range strings.Split(strings.TrimSpace(string(output)), "\n") {
					var fields map[string]any
					require.NoError(t, json.Unmarshal([]byte(line), &fields), "%s", line)
					if fields["msg"] == "query stats" {
						stats = append(stats, fields)
					}
				}
				return len(stats) == 3
			}, 5*time.Second, 100*time.Millisecond)

			for _, phase := range []string{"before", "after"} {
				for _, fields := range stats {
					field := "inflight_requests_" + phase
					if tc.enabled {
						count, ok := fields[field].(float64)
						require.True(t, ok)
						// A previous request may still be completing its deferred cleanup.
						require.GreaterOrEqual(t, count, float64(1))
						require.LessOrEqual(t, count, float64(len(stats)))
					} else {
						require.NotContains(t, fields, field)
					}
				}

				for _, memory := range []string{"heap", "runtime"} {
					field := "process_go_" + memory + "_bytes_" + phase
					metric := "cortex_query_frontend_process_go_" + memory + "_bytes"
					var sum float64
					for _, fields := range stats {
						if !tc.enabled {
							require.NotContains(t, fields, field)
							continue
						}
						require.Contains(t, fields, field)
						value, ok := fields[field].(float64)
						require.True(t, ok)
						require.Positive(t, value)
						sum += value
					}

					if !tc.enabled {
						require.NoError(t, frontend.WaitRemovedMetric(metric))
						continue
					}

					// Each histogram observes the same values recorded in the 3 query logs.
					matcher := e2e.WithLabelMatchers(labels.MustNewMatcher(labels.MatchEqual, "phase", phase))
					require.NoError(t, frontend.WaitSumMetricsWithOptions(e2e.Equals(3), []string{metric}, matcher, e2e.WithMetricCount))
					require.NoError(t, frontend.WaitSumMetricsWithOptions(e2e.Equals(sum), []string{metric}, matcher))
				}
			}
		})
	}
}
