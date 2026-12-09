// SPDX-License-Identifier: AGPL-3.0-only

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/grafana/e2e"
	e2edb "github.com/grafana/e2e/db"
	jsoniter "github.com/json-iterator/go"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/integration/e2emimir"
	"github.com/grafana/mimir/pkg/util/globalerror"
)

type memoryProtectionQuery struct {
	name                 string
	expression           string
	rangeQuery           bool
	wantSeries           int
	wantSamplesPerSeries int
}

// TestQueryFrontendMemoryProtection runs the frontend, scheduler, querier,
// distributor and ingester in separate Docker containers, using synthetic data.
// Each query shape is tested with memory admission enabled and disabled:
//  1. Admit the selected shape and 2 heavy range queries below the threshold.
//     Pause the querier until all 3 requests have entered the frontend.
//  2. Leave response bodies unread so the heavy results remain in the frontend.
//     Small results may finish sending. After GC in the frontend, check its heap
//     and submit the selected shape and vector(1) from each of 2 tenants. These
//     4 requests must return 429 with admission enabled, or 200 when disabled.
//  3. Consume the original responses and check their results. After GC and a
//     heap sample below the threshold, require a new vector(1) to succeed.
//
// This tests admission and recovery under pressure from retained results. It does
// not measure peak memory during computation or establish a production threshold.
func TestQueryFrontendMemoryProtection(t *testing.T) {
	s, err := e2e.NewScenario(networkName)
	require.NoError(t, err)
	defer s.Close()

	flags := mergeFlags(BlocksStorageFlags(), BlocksStorageS3Flags(), map[string]string{
		"-blocks-storage.tsdb.block-ranges-period":                                 "48h",
		"-blocks-storage.tsdb.retention-period":                                    "48h",
		"-querier.query-store-after":                                               "48h",
		"-querier.query-ingesters-within":                                          "0",
		"-querier.max-partial-query-length":                                        "31d",
		"-querier.timeout":                                                         "3m",
		"-server.http-write-timeout":                                               "3m",
		"-distributor.ingestion-rate-limit":                                        "10000000",
		"-distributor.ingestion-burst-size":                                        "10000000",
		"-query-frontend.cache-results":                                            "false",
		"-query-frontend.parallelize-shardable-queries":                            "true",
		"-query-frontend.query-sharding-total-shards":                              "4",
		"-query-frontend.split-queries-by-interval":                                "30m",
		"-query-frontend.enable-remote-execution":                                  "true",
		"-query-frontend.use-mimir-query-engine-for-sharding":                      "true",
		"-query-frontend.use-mimir-query-engine-for-splitting-and-caching-results": "true",
		"-query-frontend.max-inflight-metrics-enabled":                             "true",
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
	require.NoError(t, s.StartAndWaitReady(ingester, distributor))
	require.NoError(t, distributor.WaitSumMetricsWithOptions(e2e.Equals(1), []string{"cortex_ring_members"}, e2e.WithLabelMatchers(
		labels.MustNewMatcher(labels.MatchEqual, "name", "ingester"),
		labels.MustNewMatcher(labels.MatchEqual, "state", "ACTIVE"),
	)))

	now := time.Now().Truncate(time.Minute)
	pushMemoryProtectionSeries(t, distributor, now)

	branches := make([]string, 64)
	for i := range branches {
		branches[i] = fmt.Sprintf(`synthetic_memory_samples{series="%d"}`, i)
	}

	for _, queryShape := range []memoryProtectionQuery{
		{
			name:       "nested aggregation",
			expression: "count(count without(replica)(synthetic_memory_samples))",
			wantSeries: 1,
		},
		{
			name:       "wide vector",
			expression: "synthetic_memory_samples",
			wantSeries: 256,
		},
		{
			name:                 "month range vector",
			expression:           "synthetic_memory_samples[30d]",
			wantSeries:           256,
			wantSamplesPerSeries: 3601,
		},
		{
			name:       "label join",
			expression: "synthetic_memory_samples * on(series) group_left(group) synthetic_memory_info",
			wantSeries: 256,
		},
		{
			name:       "dense subquery",
			expression: "sum_over_time((sum by(series)(synthetic_memory_samples))[1h:1s])",
			wantSeries: 256,
		},
		{
			name:                 "fine step range with empty matcher",
			expression:           `synthetic_memory_samples{host=""}`,
			rangeQuery:           true,
			wantSeries:           256,
			wantSamplesPerSeries: 3601,
		},
		{
			name:                 "histogram range",
			expression:           "histogram_quantile(0.9, sum by(le, service)(rate(synthetic_memory_duration_seconds_bucket[1m])))",
			rangeQuery:           true,
			wantSeries:           16,
			wantSamplesPerSeries: 3600,
		},
		{
			name:       "generated expression",
			expression: strings.Join(branches, " or "),
			wantSeries: 64,
		},
	} {
		t.Run(queryShape.name, func(t *testing.T) {
			for _, enabled := range []bool{false, true} {
				name := "memory limiting disabled"
				if enabled {
					name = "reject new queries while admitted queries retain results"
				}

				t.Run(name, func(t *testing.T) {
					runQueryFrontendWithMemoryProtection(t, s, consul, flags, queryShape, enabled, now)
				})
			}
		})
	}
}

func runQueryFrontendWithMemoryProtection(t *testing.T, s *e2e.Scenario, consul *e2e.HTTPService, flags map[string]string, queryShape memoryProtectionQuery, enabled bool, now time.Time) {
	t.Helper()

	// A fresh frontend isolates each case from earlier queries and their pools.
	const threshold = 96 << 20
	limit := 0
	if enabled {
		limit = threshold
	}

	querier := e2emimir.NewQuerier("querier", consul.NetworkHTTPEndpoint(), flags)
	require.NoError(t, s.StartAndWaitReady(querier))
	defer func() {
		require.NoError(t, s.Stop(querier))
	}()

	require.NoError(t, querier.WaitSumMetricsWithOptions(e2e.Equals(1), []string{"cortex_ring_members"}, e2e.WithLabelMatchers(
		labels.MustNewMatcher(labels.MatchEqual, "name", "ingester"),
		labels.MustNewMatcher(labels.MatchEqual, "state", "ACTIVE"),
	)))

	frontend := e2emimir.NewQueryFrontend("query-frontend", consul.NetworkHTTPEndpoint(), mergeFlags(flags, map[string]string{
		"-query-frontend.memory-utilization-limit": strconv.Itoa(limit),
	}))
	require.NoError(t, s.StartAndWaitReady(frontend))
	defer func() {
		require.NoError(t, s.Stop(frontend))
	}()

	require.NoError(t, frontend.WaitSumMetricsWithOptions(e2e.Equals(1), []string{"cortex_ring_members"}, e2e.WithLabelMatchers(
		labels.MustNewMatcher(labels.MatchEqual, "name", "querier"),
		labels.MustNewMatcher(labels.MatchEqual, "state", "ACTIVE"),
	)))

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	// Uncompressed responses are larger than TCP buffers, so unread heavy results
	// block the frontend's response encoder instead of fitting in socket buffers.
	transport := &http.Transport{DisableCompression: true}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 2 * time.Minute}

	request := func(q memoryProtectionQuery, tenant string) (*http.Response, error) {
		values := url.Values{"query": {q.expression}, "time": {strconv.FormatInt(now.Unix(), 10)}}
		path := "/prometheus/api/v1/query"
		if q.rangeQuery {
			path = "/prometheus/api/v1/query_range"
			values.Set("start", strconv.FormatInt(now.Add(-time.Hour).Unix(), 10))
			values.Set("end", strconv.FormatInt(now.Unix(), 10))
			values.Set("step", "1")
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+frontend.HTTPEndpoint()+path+"?"+values.Encode(), nil)
		if err != nil {
			return nil, err
		}

		req.Header.Set("X-Scope-OrgID", tenant)
		return client.Do(req)
	}

	// This probe completes before the 3 workload requests are submitted.
	cheap := memoryProtectionQuery{
		expression: "vector(1)",
		wantSeries: 1,
	}

	healthy, err := request(cheap, "synthetic-a")
	require.NoError(t, err)
	checkMemoryProtectionResponse(t, healthy, cheap)

	collectFrontendGarbage(t, ctx, client, frontend)
	baseline, err := frontend.SumMetrics([]string{"go_memstats_heap_alloc_bytes"})
	require.NoError(t, err)
	require.Less(t, baseline[0], float64(threshold))
	if enabled {
		require.NoError(t, frontend.WaitSumMetrics(e2e.Less(float64(threshold)), "cortex_query_frontend_utilization_limiter_current_memory_usage_bytes"))
	}

	// Stage 1: admit the selected query shape and 2 heavy range queries.
	containerName := s.NetworkName() + "-" + querier.Name()
	output, err := e2e.RunCommandAndGetOutput("docker", "pause", containerName)
	require.NoError(t, err, "%s", output)

	resume := sync.OnceFunc(func() {
		output, err := e2e.RunCommandAndGetOutput("docker", "unpause", containerName)
		require.NoError(t, err, "%s", output)
	})
	defer resume()

	background := memoryProtectionQuery{
		expression:           "synthetic_memory_background",
		rangeQuery:           true,
		wantSeries:           512,
		wantSamplesPerSeries: 3601,
	}
	workloads := []struct {
		query  memoryProtectionQuery
		tenant string
	}{
		{query: queryShape, tenant: "synthetic-a"},
		{query: background, tenant: "synthetic-b"},
		{query: background, tenant: "synthetic-b"},
	}
	type result struct {
		response *http.Response
		query    memoryProtectionQuery
		err      error
	}
	results := make(chan result, len(workloads))
	for _, workload := range workloads {
		go func() {
			response, err := request(workload.query, workload.tenant)
			results <- result{
				response: response,
				query:    workload.query,
				err:      err,
			}
		}()
	}

	// The health probe accounts for the first entry. The paused querier keeps all
	// 3 workload requests in flight before execution can allocate their results.
	require.NoError(t, frontend.WaitSumMetrics(e2e.Equals(4), "cortex_query_frontend_queries_total"))
	require.NoError(t, frontend.WaitSumMetricsWithOptions(e2e.Equals(3), []string{"cortex_query_frontend_max_inflight_requests"}, e2e.WithLabelMatchers(
		labels.MustNewMatcher(labels.MatchEqual, "type", "http"),
	)))
	require.NoError(t, frontend.WaitSumMetrics(e2e.Less(float64(threshold)), "go_memstats_heap_alloc_bytes"))

	// Stage 2: retain the heavy responses and reject 4 new requests under pressure.
	resume()
	held := make([]result, 0, len(workloads))
	for range workloads {
		select {
		case result := <-results:
			require.NoError(t, result.err)
			defer func() {
				require.NoError(t, result.response.Body.Close())
			}()
			require.Equal(t, http.StatusOK, result.response.StatusCode)
			held = append(held, result)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	// Remote execution must finish before measuring retained frontend results.
	require.NoError(t, frontend.WaitSumMetrics(e2e.Equals(0), "cortex_query_frontend_queries_in_progress"))
	collectFrontendGarbage(t, ctx, client, frontend)
	retained, err := frontend.SumMetrics([]string{"go_memstats_heap_alloc_bytes"})
	require.NoError(t, err)
	require.Greater(t, retained[0], float64(threshold), "retained frontend results must exceed the threshold")
	if enabled {
		require.NoError(t, frontend.WaitSumMetrics(e2e.GreaterOrEqual(float64(threshold)), "cortex_query_frontend_utilization_limiter_current_memory_usage_bytes"))
	}

	// This gauge reports a peak since the previous scrape. Checking twice proves
	// both heavy requests are still in flight, rather than observing an earlier peak.
	for range 2 {
		require.NoError(t, frontend.WaitSumMetricsWithOptions(e2e.Equals(2), []string{"cortex_query_frontend_max_inflight_requests"}, e2e.WithLabelMatchers(
			labels.MustNewMatcher(labels.MatchEqual, "type", "http"),
			labels.MustNewMatcher(labels.MatchEqual, "user", "synthetic-b"),
		)))
	}

	// Even vector(1) is rejected: the memory limit is process-wide
	// and checked before query execution.
	for _, tenant := range []string{"synthetic-a", "synthetic-b"} {
		for _, incoming := range []memoryProtectionQuery{queryShape, cheap} {
			response, err := request(incoming, tenant)
			require.NoError(t, err)

			if enabled {
				body, err := io.ReadAll(response.Body)
				require.NoError(t, response.Body.Close())
				require.NoError(t, err)
				require.Equal(t, http.StatusTooManyRequests, response.StatusCode, "%s", body)
				require.Contains(t, string(body), string(globalerror.QueryFrontendMemoryUtilizationLimited))
			} else {
				checkMemoryProtectionResponse(t, response, incoming)
			}
		}
	}

	if enabled {
		require.NoError(t, frontend.WaitSumMetrics(e2e.Equals(4), "cortex_query_frontend_memory_rejected_requests_total"))
		require.NoError(t, frontend.WaitSumMetrics(e2e.Equals(4), "cortex_query_frontend_queries_total"))
	} else {
		require.NoError(t, frontend.WaitSumMetrics(e2e.Equals(8), "cortex_query_frontend_queries_total"))
	}

	// Stage 3: drain the original responses and verify admission recovers.
	for _, result := range held {
		checkMemoryProtectionResponse(t, result.response, result.query)
	}

	collectFrontendGarbage(t, ctx, client, frontend)
	require.NoError(t, frontend.WaitSumMetrics(e2e.Less(float64(threshold)), "go_memstats_heap_alloc_bytes"))
	if enabled {
		require.NoError(t, frontend.WaitSumMetrics(e2e.Less(float64(threshold)), "cortex_query_frontend_utilization_limiter_current_memory_usage_bytes"))
	}

	recovered, err := request(cheap, "synthetic-a")
	require.NoError(t, err)
	checkMemoryProtectionResponse(t, recovered, cheap)
	t.Logf("frontend heap: baseline=%.0f retained=%.0f threshold=%d admission=%t", baseline[0], retained[0], threshold, enabled)
}

func collectFrontendGarbage(t *testing.T, ctx context.Context, client *http.Client, frontend *e2emimir.MimirService) {
	t.Helper()

	// The public pprof endpoint runs GC inside the frontend, not in the test driver.
	// Two collections clear buffers that have only remained reachable via sync.Pool.
	for range 2 {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+frontend.HTTPEndpoint()+"/debug/pprof/heap?gc=1", nil)
		require.NoError(t, err)
		response, err := client.Do(req)
		require.NoError(t, err)
		_, err = io.Copy(io.Discard, response.Body)
		require.NoError(t, response.Body.Close())
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, response.StatusCode)
	}
}

func checkMemoryProtectionResponse(t *testing.T, response *http.Response, query memoryProtectionQuery) {
	t.Helper()

	defer func() {
		require.NoError(t, response.Body.Close())
	}()

	var decoded struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric model.Metric     `json:"metric"`
				Value  model.SamplePair `json:"value"`
				// Count matrix samples without parsing millions of timestamps and values.
				Values []json.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
		Error string `json:"error"`
	}
	require.NoError(t, jsoniter.ConfigCompatibleWithStandardLibrary.NewDecoder(response.Body).Decode(&decoded))
	require.Equal(t, http.StatusOK, response.StatusCode, "%s", decoded.Error)
	require.Equal(t, "success", decoded.Status, "%s", decoded.Error)
	require.Len(t, decoded.Data.Result, query.wantSeries)

	switch decoded.Data.ResultType {
	case "vector":
	case "matrix":
		for _, series := range decoded.Data.Result {
			require.Len(t, series.Values, query.wantSamplesPerSeries, "%s", series.Metric)
		}
	default:
		t.Fatalf("unexpected result type: %s", decoded.Data.ResultType)
	}
}

func pushMemoryProtectionSeries(t *testing.T, distributor *e2emimir.MimirService, now time.Time) {
	t.Helper()

	samples := func(step time.Duration, factor float64) []prompb.Sample {
		values := make([]prompb.Sample, 0, int(time.Hour/step)+1)
		for at := now.Add(-time.Hour); !at.After(now); at = at.Add(step) {
			values = append(values, prompb.Sample{
				Timestamp: at.UnixMilli(),
				Value:     float64(len(values)+1) * factor,
			})
		}
		return values
	}

	infoSamples := samples(time.Minute, 0)
	for i := range infoSamples {
		infoSamples[i].Value = 1
	}

	var series []prompb.TimeSeries
	for i := range 256 {
		series = append(series, prompb.TimeSeries{
			Labels: []prompb.Label{
				{Name: "__name__", Value: "synthetic_memory_samples"},
				{Name: "replica", Value: strconv.Itoa(i % 2)},
				{Name: "series", Value: strconv.Itoa(i)},
			},
			Samples: samples(time.Second, 1),
		}, prompb.TimeSeries{
			Labels: []prompb.Label{
				{Name: "__name__", Value: "synthetic_memory_info"},
				{Name: "group", Value: strconv.Itoa(i % 8)},
				{Name: "series", Value: strconv.Itoa(i)},
			},
			Samples: infoSamples,
		})
	}

	for i := range 16 {
		for bucketIndex, le := range []string{"0.1", "0.5", "1", "+Inf"} {
			series = append(series, prompb.TimeSeries{
				Labels: []prompb.Label{
					{Name: "__name__", Value: "synthetic_memory_duration_seconds_bucket"},
					{Name: "le", Value: le},
					{Name: "service", Value: strconv.Itoa(i)},
				},
				Samples: samples(time.Second, float64(bucketIndex+1)),
			})
		}
	}

	// Sparse input still produces large one-hour results with a one-second query step.
	for i := range 512 {
		series = append(series, prompb.TimeSeries{
			Labels: []prompb.Label{
				{Name: "__name__", Value: "synthetic_memory_background"},
				{Name: "series", Value: strconv.Itoa(i)},
			},
			Samples: samples(time.Minute, 1),
		})
	}

	for _, tenant := range []string{"synthetic-a", "synthetic-b"} {
		client, err := e2emimir.NewClient(distributor.HTTPEndpoint(), "", "", "", tenant)
		require.NoError(t, err)

		// Bound each remote-write payload while sending data through the real write path.
		for offset := 0; offset < len(series); offset += 32 {
			response, err := client.Push(series[offset:min(offset+32, len(series))])
			require.NoError(t, err)
			body, err := io.ReadAll(response.Body)
			require.NoError(t, response.Body.Close())
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, response.StatusCode, "%s", body)
		}
	}
}
