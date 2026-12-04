// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/querier/queryrange/roundtrip_test.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package querymiddleware

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/cache"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/httpgrpc"
	"github.com/grafana/dskit/middleware"
	"github.com/grafana/dskit/services"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/api"
	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/prompb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	apierror "github.com/grafana/mimir/pkg/api/error"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/querier"
	querierapi "github.com/grafana/mimir/pkg/querier/api"
	"github.com/grafana/mimir/pkg/storage/ingest"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/util"
	"github.com/grafana/mimir/pkg/util/limiter"
	"github.com/grafana/mimir/pkg/util/testkafka"
	"github.com/grafana/mimir/pkg/util/validation"
)

func TestTripperware_RangeQuery(t *testing.T) {
	var (
		query        = "/api/v1/query_range?end=1536716880&lookback_delta=180&query=sum+by+%28namespace%29+%28container_memory_rss%29&start=1536673680&step=120"
		responseBody = `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"foo":"bar"},"values":[[1536673680,"137"],[1536673780,"137"]]}]}}`
	)

	s := httptest.NewServer(
		middleware.AuthenticateUser.Wrap(
			http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var err error
				if r.RequestURI == query {
					w.Header().Set("Content-Type", jsonMimeType)
					_, err = w.Write([]byte(responseBody))
				} else {
					_, err = w.Write([]byte("got request for non-query URL"))
				}
				if err != nil {
					t.Fatal(err)
				}
			}),
		),
	)
	defer s.Close()

	u, err := url.Parse(s.URL)
	require.NoError(t, err)

	downstream := singleHostRoundTripper{
		host: u.Host,
		next: http.DefaultTransport,
	}

	engineOpts, engine := newEngineForTesting(t, querier.PrometheusEngine)
	codec := newTestCodec()
	codec.lookbackDelta = 3 * time.Minute
	limits := mockLimits{}
	tw, err := NewTripperware(
		Config{},
		log.NewNopLogger(),
		limits,
		newMockQueryLimitsProvider(&limits),
		codec,
		nil,
		nil,
		engine,
		engineOpts,
		nil,
		false,
		false,
		nil,
		nil,
		limiter.NewInflightMemoryConsumptionTracker(nil, nil),
	)
	if err != nil {
		t.Fatal(err)
	}

	for i, tc := range []struct {
		path, expectedBody string
	}{
		{"/foo", "got request for non-query URL"},
		{query, responseBody + "\n"},
	} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			req, err := http.NewRequest("GET", tc.path, http.NoBody)
			require.NoError(t, err)

			ctx := user.InjectOrgID(context.Background(), "user-1")
			req = req.WithContext(ctx)
			require.NoError(t, user.InjectOrgIDIntoHTTPRequest(ctx, req))

			resp, err := tw(downstream).RoundTrip(req)
			require.NoError(t, err)
			require.Equal(t, 200, resp.StatusCode)

			bs, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, tc.expectedBody, string(bs))
		})
	}
}

func TestTripperware_InstantQuery(t *testing.T) {
	const totalShards = 8

	ctx := user.InjectOrgID(context.Background(), "user-1")
	codec := newTestCodec()
	limits := mockLimits{totalShards: totalShards}

	engineOpts, engine := newEngineForTesting(t, querier.PrometheusEngine)
	tw, err := NewTripperware(
		makeTestConfig(func(cfg *Config) {
			cfg.ShardedQueries = true
			cfg.UseMQEForSharding = false
		}),
		log.NewNopLogger(),
		limits,
		newMockQueryLimitsProvider(&limits),
		codec,
		nil,
		nil,
		engine,
		engineOpts,
		nil,
		false,
		false,
		nil,
		nil,
		limiter.NewInflightMemoryConsumptionTracker(nil, nil),
	)
	require.NoError(t, err)

	rt := RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		// We will provide a sample exactly for the requested time,
		// this way we'll also be able to tell which time was requested.
		reqTime, err := strconv.ParseFloat(r.URL.Query().Get("time"), 64)
		if err != nil {
			return nil, err
		}

		return codec.EncodeMetricsQueryResponse(r.Context(), r, &PrometheusResponse{
			Status: "success",
			Data: &PrometheusData{
				ResultType: "vector",
				Result: []SampleStream{
					{
						Labels: []mimirpb.LabelAdapter{{Name: "foo", Value: "bar"}},
						Samples: []mimirpb.FloatSample{
							{TimestampMs: int64(reqTime * 1000), Value: 1},
						},
					},
				},
			},
		})
	})

	tripper := tw(rt)

	t.Run("specific time happy case", func(t *testing.T) {
		queryClient, err := api.NewClient(api.Config{Address: "http://localhost", RoundTripper: tripper})
		require.NoError(t, err)
		api := v1.NewAPI(queryClient)

		ts := time.Date(2021, 1, 2, 3, 4, 5, 0, time.UTC)
		res, _, _, err := api.Query(ctx, `sum(increase(we_dont_care_about_this[1h])) by (foo)`, ts)
		require.NoError(t, err)
		require.Equal(t, model.Vector{
			{Metric: model.Metric{"foo": "bar"}, Timestamp: model.TimeFromUnixNano(ts.UnixNano()), Value: totalShards},
		}, res)
	})

	t.Run("default time param happy case", func(t *testing.T) {
		queryClient, err := api.NewClient(api.Config{Address: "http://localhost", RoundTripper: tripper})
		require.NoError(t, err)
		api := v1.NewAPI(queryClient)

		res, _, _, err := api.Query(ctx, `sum(increase(we_dont_care_about_this[1h])) by (foo)`, time.Time{})
		require.NoError(t, err)
		require.IsType(t, model.Vector{}, res)
		require.NotEmpty(t, res.(model.Vector))

		resultTime := res.(model.Vector)[0].Timestamp.Time()
		require.InDelta(t, time.Now().Unix(), resultTime.Unix(), 1)
	})

	t.Run("post form time param takes precedence over query time param ", func(t *testing.T) {
		postFormTimeParam := time.Date(2021, 1, 2, 3, 4, 5, 0, time.UTC)

		addQueryTimeParam := RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			query := r.URL.Query()
			// Set query's "time" param to something wrong, so that it would fail to be parsed if it's used.
			query.Set("time", "query-time-param-should-not-be-used")
			r.URL.RawQuery = query.Encode()
			return tripper.RoundTrip(r)
		})
		queryClient, err := api.NewClient(api.Config{Address: "http://localhost", RoundTripper: addQueryTimeParam})
		require.NoError(t, err)
		api := v1.NewAPI(queryClient)

		res, _, _, err := api.Query(ctx, `sum(increase(we_dont_care_about_this[1h])) by (foo)`, postFormTimeParam)
		require.NoError(t, err)
		require.IsType(t, model.Vector{}, res)
		require.NotEmpty(t, res.(model.Vector))

		resultTime := res.(model.Vector)[0].Timestamp.Time()
		require.Equal(t, postFormTimeParam.Unix(), resultTime.Unix())
	})
}

func TestTripperware_LegacyCardinalityEstimationUsesDedicatedCache(t *testing.T) {
	ctx := user.InjectOrgID(context.Background(), "user-1")
	codec := newTestCodec()
	limits := mockLimits{totalShards: 8}
	resultsCache := cache.NewMockCache()
	cardinalityCache := cache.NewMockCache()

	engineOpts, engine := newEngineForTesting(t, querier.PrometheusEngine)
	tw, err := NewTripperware(
		makeTestConfig(func(cfg *Config) {
			cfg.UseMQEForSplittingAndCachingResults = false
			cfg.ShardedQueries = true
			cfg.UseMQEForSharding = false
			cfg.TargetSeriesPerShard = 1000
			cfg.CardinalityEstimationCacheClient = cardinalityCache
		}),
		log.NewNopLogger(),
		limits,
		newMockQueryLimitsProvider(&limits),
		codec,
		resultsCache,
		nil,
		engine,
		engineOpts,
		nil,
		false,
		false,
		nil,
		nil,
		limiter.NewInflightMemoryConsumptionTracker(nil, nil),
	)
	require.NoError(t, err)

	rt := RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		return codec.EncodeMetricsQueryResponse(r.Context(), r, &PrometheusResponse{
			Status: "success",
			Data:   &PrometheusData{ResultType: "vector"},
		})
	})

	queryClient, err := api.NewClient(api.Config{Address: "http://localhost", RoundTripper: tw(rt)})
	require.NoError(t, err)
	_, _, _, err = v1.NewAPI(queryClient).Query(ctx, `sum(increase(we_dont_care_about_this[1h])) by (foo)`, time.Date(2021, 1, 2, 3, 4, 5, 0, time.UTC))
	require.NoError(t, err)

	// The version prefix keeps the keys the same as when the results cache held the estimates.
	expectedPrefix := fmt.Sprintf("%d@QS:", resultsCacheVersion)
	hasCardinalityKey := func(items map[string]cache.Item) bool {
		for k := range items {
			if strings.HasPrefix(k, expectedPrefix) {
				return true
			}
		}
		return false
	}
	require.True(t, hasCardinalityKey(cardinalityCache.GetItems()), "cardinality cache should hold the estimate")
	require.False(t, hasCardinalityKey(resultsCache.GetItems()), "results cache should not hold the estimate")
}

func TestTripperware_Metrics(t *testing.T) {
	tests := map[string]struct {
		request          *http.Request
		stepAlignEnabled bool
		expectedMetrics  string
	}{
		"range query, start/end is aligned to step": {
			request: httptest.NewRequest("GET", "/api/v1/query_range?query=up&start=1536673680&end=1536716880&step=120", http.NoBody),
			expectedMetrics: `
				# HELP cortex_query_frontend_non_step_aligned_queries_total Total queries sent that are not step aligned.
				# TYPE cortex_query_frontend_non_step_aligned_queries_total counter
				cortex_query_frontend_non_step_aligned_queries_total 0

				# HELP cortex_query_frontend_queries_total Total queries sent per tenant.
				# TYPE cortex_query_frontend_queries_total counter
				cortex_query_frontend_queries_total{op="query_range",user="user-1"} 1
			`,
		},
		"range query, start/end is not aligned to step, aligning disabled": {
			request: httptest.NewRequest("GET", "/api/v1/query_range?query=up&start=1536673680&end=1536716880&step=7", http.NoBody),
			expectedMetrics: `
				# HELP cortex_query_frontend_non_step_aligned_queries_total Total queries sent that are not step aligned.
				# TYPE cortex_query_frontend_non_step_aligned_queries_total counter
				cortex_query_frontend_non_step_aligned_queries_total 1

				# HELP cortex_query_frontend_queries_total Total queries sent per tenant.
				# TYPE cortex_query_frontend_queries_total counter
				cortex_query_frontend_queries_total{op="query_range",user="user-1"} 1
			`,
		},
		"range query, start/end is not aligned to step, aligning enabled": {
			request:          httptest.NewRequest("GET", "/api/v1/query_range?query=up&start=1536673680&end=1536716880&step=7", http.NoBody),
			stepAlignEnabled: true,
			expectedMetrics: `
				# HELP cortex_query_frontend_non_step_aligned_queries_total Total queries sent that are not step aligned.
				# TYPE cortex_query_frontend_non_step_aligned_queries_total counter
				cortex_query_frontend_non_step_aligned_queries_total 1

				# HELP cortex_query_frontend_queries_total Total queries sent per tenant.
				# TYPE cortex_query_frontend_queries_total counter
				cortex_query_frontend_queries_total{op="query_range",user="user-1"} 1
			`,
		},
		"instant query": {
			request: httptest.NewRequest("GET", "/api/v1/query?query=up&time=1536673680", http.NoBody),
			expectedMetrics: `
				# HELP cortex_query_frontend_non_step_aligned_queries_total Total queries sent that are not step aligned.
				# TYPE cortex_query_frontend_non_step_aligned_queries_total counter
				cortex_query_frontend_non_step_aligned_queries_total 0

				# HELP cortex_query_frontend_queries_total Total queries sent per tenant.
				# TYPE cortex_query_frontend_queries_total counter
				cortex_query_frontend_queries_total{op="query",user="user-1"} 1
			`,
		},
		"instant query cost": {
			request: httptest.NewRequest("GET", "/api/v1/query_cost?query=up&time=1536673680", http.NoBody),
			expectedMetrics: `
				# HELP cortex_query_frontend_non_step_aligned_queries_total Total queries sent that are not step aligned.
				# TYPE cortex_query_frontend_non_step_aligned_queries_total counter
				cortex_query_frontend_non_step_aligned_queries_total 0

				# HELP cortex_query_frontend_queries_total Total queries sent per tenant.
				# TYPE cortex_query_frontend_queries_total counter
				cortex_query_frontend_queries_total{op="query_cost",user="user-1"} 1
			`,
		},
		"range query cost": {
			request: httptest.NewRequest("GET", "/api/v1/query_range_cost?query=up&start=1536673680&end=1536716880&step=120", http.NoBody),
			expectedMetrics: `
				# HELP cortex_query_frontend_non_step_aligned_queries_total Total queries sent that are not step aligned.
				# TYPE cortex_query_frontend_non_step_aligned_queries_total counter
				cortex_query_frontend_non_step_aligned_queries_total 0

				# HELP cortex_query_frontend_queries_total Total queries sent per tenant.
				# TYPE cortex_query_frontend_queries_total counter
				cortex_query_frontend_queries_total{op="query_cost",user="user-1"} 1
			`,
		},
		"cardinality estimate": {
			request: httptest.NewRequest("GET", "/prometheus/api/v1/cardinality/estimate?start=0&end=3600", http.NoBody),
			expectedMetrics: `
				# HELP cortex_query_frontend_non_step_aligned_queries_total Total queries sent that are not step aligned.
				# TYPE cortex_query_frontend_non_step_aligned_queries_total counter
				cortex_query_frontend_non_step_aligned_queries_total 0

				# HELP cortex_query_frontend_queries_total Total queries sent per tenant.
				# TYPE cortex_query_frontend_queries_total counter
				cortex_query_frontend_queries_total{op="cardinality_estimate",user="user-1"} 1
			`,
		},
		"remote read, start/end is aligned to step": {
			request: func() *http.Request {
				return makeTestHTTPRequestFromRemoteRead(&prompb.ReadRequest{
					Queries: []*prompb.Query{
						{
							Matchers:         []*prompb.LabelMatcher{{Name: "__name__", Type: prompb.LabelMatcher_EQ, Value: "some_metric"}},
							StartTimestampMs: 1536673680,
							EndTimestampMs:   1536716880,
							Hints: &prompb.ReadHints{
								StepMs:  120,
								StartMs: 1536673680,
								EndMs:   1536716880,
							},
						},
					},
				})
			}(),
			expectedMetrics: `
				# HELP cortex_query_frontend_non_step_aligned_queries_total Total queries sent that are not step aligned.
				# TYPE cortex_query_frontend_non_step_aligned_queries_total counter
				cortex_query_frontend_non_step_aligned_queries_total 0

				# HELP cortex_query_frontend_queries_total Total queries sent per tenant.
				# TYPE cortex_query_frontend_queries_total counter
				cortex_query_frontend_queries_total{op="remote_read",user="user-1"} 1
			`,
		},
		"remote read, start/end is not aligned to step, aligning disabled": {
			request: func() *http.Request {
				return makeTestHTTPRequestFromRemoteRead(&prompb.ReadRequest{
					Queries: []*prompb.Query{
						{
							Matchers:         []*prompb.LabelMatcher{{Name: "__name__", Type: prompb.LabelMatcher_EQ, Value: "some_metric"}},
							StartTimestampMs: 1536673680,
							EndTimestampMs:   1536716880,
							Hints: &prompb.ReadHints{
								StepMs:  7,
								StartMs: 1536673680,
								EndMs:   1536716880,
							},
						},
					},
				})
			}(),
			expectedMetrics: `
				# HELP cortex_query_frontend_non_step_aligned_queries_total Total queries sent that are not step aligned.
				# TYPE cortex_query_frontend_non_step_aligned_queries_total counter
				cortex_query_frontend_non_step_aligned_queries_total 0

				# HELP cortex_query_frontend_queries_total Total queries sent per tenant.
				# TYPE cortex_query_frontend_queries_total counter
				cortex_query_frontend_queries_total{op="remote_read",user="user-1"} 1
			`,
		},
		"remote read, start/end is not aligned to step, aligning enabled": {
			request: func() *http.Request {
				return makeTestHTTPRequestFromRemoteRead(&prompb.ReadRequest{
					Queries: []*prompb.Query{
						{
							Matchers:         []*prompb.LabelMatcher{{Name: "__name__", Type: prompb.LabelMatcher_EQ, Value: "some_metric"}},
							StartTimestampMs: 1536673680,
							EndTimestampMs:   1536716880,
							Hints: &prompb.ReadHints{
								StepMs:  7,
								StartMs: 1536673680,
								EndMs:   1536716880,
							},
						},
					},
				})
			}(),
			stepAlignEnabled: true,
			// Even if forced aligning is enabled, the step will not be aligned because in Mimir we don't take
			// in account the step when processing remote read requests.
			expectedMetrics: `
				# HELP cortex_query_frontend_non_step_aligned_queries_total Total queries sent that are not step aligned.
				# TYPE cortex_query_frontend_non_step_aligned_queries_total counter
				cortex_query_frontend_non_step_aligned_queries_total 0

				# HELP cortex_query_frontend_queries_total Total queries sent per tenant.
				# TYPE cortex_query_frontend_queries_total counter
				cortex_query_frontend_queries_total{op="remote_read",user="user-1"} 1
			`,
		},
		"label names": {
			request: httptest.NewRequest("GET", "/api/v1/labels?start=1536673680&end=1536716880", http.NoBody),
			expectedMetrics: `
				# HELP cortex_query_frontend_non_step_aligned_queries_total Total queries sent that are not step aligned.
				# TYPE cortex_query_frontend_non_step_aligned_queries_total counter
				cortex_query_frontend_non_step_aligned_queries_total 0

				# HELP cortex_query_frontend_queries_total Total queries sent per tenant.
				# TYPE cortex_query_frontend_queries_total counter
				cortex_query_frontend_queries_total{op="label_names_and_values",user="user-1"} 1
			`,
		},
		"label values": {
			request: httptest.NewRequest("GET", "/api/v1/label/test/values?start=1536673680&end=1536716880", http.NoBody),
			expectedMetrics: `
				# HELP cortex_query_frontend_non_step_aligned_queries_total Total queries sent that are not step aligned.
				# TYPE cortex_query_frontend_non_step_aligned_queries_total counter
				cortex_query_frontend_non_step_aligned_queries_total 0

				# HELP cortex_query_frontend_queries_total Total queries sent per tenant.
				# TYPE cortex_query_frontend_queries_total counter
				cortex_query_frontend_queries_total{op="label_names_and_values",user="user-1"} 1
			`,
		},
		"cardinality label names": {
			request: httptest.NewRequest("GET", "/api/v1/cardinality/label_names?selector=%7Bjob%3D%22test%22%7D", http.NoBody),
			expectedMetrics: `
				# HELP cortex_query_frontend_non_step_aligned_queries_total Total queries sent that are not step aligned.
				# TYPE cortex_query_frontend_non_step_aligned_queries_total counter
				cortex_query_frontend_non_step_aligned_queries_total 0

				# HELP cortex_query_frontend_queries_total Total queries sent per tenant.
				# TYPE cortex_query_frontend_queries_total counter
				cortex_query_frontend_queries_total{op="cardinality",user="user-1"} 1
			`,
		},
		"cardinality active series": {
			request: httptest.NewRequest("GET", "/api/v1/cardinality/active_series?selector=%7Bjob%3D%22test%22%7D", http.NoBody),
			expectedMetrics: `
				# HELP cortex_query_frontend_non_step_aligned_queries_total Total queries sent that are not step aligned.
				# TYPE cortex_query_frontend_non_step_aligned_queries_total counter
				cortex_query_frontend_non_step_aligned_queries_total 0

				# HELP cortex_query_frontend_queries_total Total queries sent per tenant.
				# TYPE cortex_query_frontend_queries_total counter
				cortex_query_frontend_queries_total{op="active_series",user="user-1"} 1
			`,
		},
		"cardinality active native histogram metrics": {
			request: httptest.NewRequest("GET", "/api/v1/cardinality/active_native_histogram_metrics?selector=%7Bjob%3D%22test%22%7D", http.NoBody),
			expectedMetrics: `
			# HELP cortex_query_frontend_non_step_aligned_queries_total Total queries sent that are not step aligned.
			# TYPE cortex_query_frontend_non_step_aligned_queries_total counter
			cortex_query_frontend_non_step_aligned_queries_total 0

			# HELP cortex_query_frontend_queries_total Total queries sent per tenant.
			# TYPE cortex_query_frontend_queries_total counter
			cortex_query_frontend_queries_total{op="active_native_histogram_metrics",user="user-1"} 1
			`,
		},
		"unknown query type": {
			request: httptest.NewRequest("GET", "/api/v1/unknown", http.NoBody),
			expectedMetrics: `
				# HELP cortex_query_frontend_non_step_aligned_queries_total Total queries sent that are not step aligned.
				# TYPE cortex_query_frontend_non_step_aligned_queries_total counter
				cortex_query_frontend_non_step_aligned_queries_total 0

				# HELP cortex_query_frontend_queries_total Total queries sent per tenant.
				# TYPE cortex_query_frontend_queries_total counter
				cortex_query_frontend_queries_total{op="other",user="user-1"} 1
			`,
		},
	}

	s := httptest.NewServer(
		middleware.AuthenticateUser.Wrap(
			http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", jsonMimeType)
				_, err := w.Write([]byte("{}"))
				require.NoError(t, err)
			}),
		),
	)
	defer s.Close()

	u, err := url.Parse(s.URL)
	require.NoError(t, err)

	downstream := singleHostRoundTripper{
		host: u.Host,
		next: http.DefaultTransport,
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			engineOpts, engine := newEngineForTesting(t, querier.PrometheusEngine)
			reg := prometheus.NewPedanticRegistry()
			limits := mockLimits{alignQueriesWithStep: testData.stepAlignEnabled}
			tw, err := NewTripperware(
				Config{},
				log.NewNopLogger(),
				limits,
				newMockQueryLimitsProvider(&limits),
				newTestCodec(),
				nil,
				nil,
				engine,
				engineOpts,
				nil,
				false,
				false,
				nil,
				reg,
				limiter.NewInflightMemoryConsumptionTracker(reg, nil),
			)
			require.NoError(t, err)

			ctx := user.InjectOrgID(context.Background(), "user-1")
			req := testData.request.WithContext(ctx)
			require.NoError(t, user.InjectOrgIDIntoHTTPRequest(ctx, req))

			resp, err := tw(downstream).RoundTrip(req)
			require.NoError(t, err)
			require.Equal(t, 200, resp.StatusCode)

			assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(testData.expectedMetrics),
				"cortex_query_frontend_non_step_aligned_queries_total",
				"cortex_query_frontend_queries_total",
			))
		})
	}
}

func TestTripperware_BlockedRequests(t *testing.T) {
	s := httptest.NewServer(
		middleware.AuthenticateUser.Wrap(
			http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, err := w.Write([]byte("bar"))
				require.NoError(t, err)
			}),
		),
	)
	defer s.Close()

	u, err := url.Parse(s.URL)
	require.NoError(t, err)

	downstream := singleHostRoundTripper{
		host: u.Host,
		next: http.DefaultTransport,
	}

	engineOpts, engine := newEngineForTesting(t, querier.PrometheusEngine)
	tw, err := NewTripperware(
		Config{},
		log.NewNopLogger(),
		multiTenantMockLimits{
			byTenant: map[string]mockLimits{
				"user-1": {
					blockedRequests: []validation.BlockedRequest{
						{
							Path: "/api/v1/series",
							QueryParams: map[string]validation.BlockedRequestQueryParam{
								"match[]": {Value: ".*\"production\".*", IsRegexp: true},
							},
						},
					},
				},
			},
		},
		streamingpromql.NewStaticQueryLimitsProvider(),
		newTestCodec(),
		nil,
		nil,
		engine,
		engineOpts,
		nil,
		false,
		false,
		nil,
		nil,
		limiter.NewInflightMemoryConsumptionTracker(nil, nil),
	)
	if err != nil {
		t.Fatal(err)
	}

	badQuery := url.Values{
		"match[]": []string{"{my_env=\"production\"}"},
	}

	for i, tc := range []struct {
		path, expectedBody string
		expectError        error
	}{
		{"/api/v1/series", "bar", nil},
		// Block due to match[] param
		{"/api/v1/series?" + badQuery.Encode(), "", newRequestBlockedError()},
	} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			req, err := http.NewRequest("GET", tc.path, http.NoBody)
			require.NoError(t, err)

			ctx := user.InjectOrgID(context.Background(), "user-1")
			req = req.WithContext(ctx)
			require.NoError(t, user.InjectOrgIDIntoHTTPRequest(ctx, req))

			resp, err := tw(downstream).RoundTrip(req)
			if tc.expectError != nil {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, 200, resp.StatusCode)

			bs, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, tc.expectedBody, string(bs))
		})
	}
}

func TestTripperware_ShouldRetryFailedRequestsUpToMaxRetries(t *testing.T) {
	const maxRetries = 5

	tests := map[string]string{
		"cardinality label names": cardinalityLabelNamesPathSuffix,
		"active series":           cardinalityActiveSeriesPathSuffix + "?selector=%7Bjob%3D%22test%22%7D",
		"label names":             labelNamesPathSuffix,
		"series":                  seriesPathSuffix,
	}

	for testName, path := range tests {
		t.Run(testName, func(t *testing.T) {
			downstreamErr := errors.New("downstream failed")
			downstreamCalls := 0
			downstream := RoundTripFunc(func(*http.Request) (*http.Response, error) {
				downstreamCalls++
				return nil, downstreamErr
			})

			engineOpts, engine := newEngineForTesting(t, querier.PrometheusEngine)
			reg := prometheus.NewPedanticRegistry()
			limits := mockLimits{}
			tw, err := NewTripperware(
				Config{MaxRetries: maxRetries},
				log.NewNopLogger(),
				limits,
				newMockQueryLimitsProvider(&limits),
				newTestCodec(),
				nil,
				nil,
				engine,
				engineOpts,
				nil,
				false,
				false,
				nil,
				reg,
				limiter.NewInflightMemoryConsumptionTracker(reg, nil),
			)
			require.NoError(t, err)

			ctx := user.InjectOrgID(t.Context(), "user-1")
			req := httptest.NewRequest("GET", path, http.NoBody).WithContext(ctx)
			require.NoError(t, user.InjectOrgIDIntoHTTPRequest(ctx, req))

			resp, err := tw(downstream).RoundTrip(req)
			require.ErrorIs(t, err, downstreamErr)
			require.Nil(t, resp)
			require.Equal(t, maxRetries, downstreamCalls)
		})
	}
}

func TestTripperware_RetriesKeepPostParameters(t *testing.T) {
	const maxRetries = 3

	for testName, path := range map[string]string{
		"label names":  labelNamesPathSuffix,
		"label values": "/api/v1/label/job/values",
		"series":       seriesPathSuffix,
	} {
		t.Run(testName, func(t *testing.T) {
			downstreamErr := errors.New("downstream failed")
			downstreamCalls := 0
			downstream := RoundTripFunc(func(r *http.Request) (*http.Response, error) {
				downstreamCalls++
				// Forwarding the request to the querier reads its body, so do the same.
				body, err := io.ReadAll(r.Body)
				require.NoError(t, err)
				values, err := url.ParseQuery(string(body))
				require.NoError(t, err)
				require.Equal(t, []string{"up"}, values["match[]"], "try %d", downstreamCalls)
				return nil, downstreamErr
			})

			engineOpts, engine := newEngineForTesting(t, querier.PrometheusEngine)
			reg := prometheus.NewPedanticRegistry()
			limits := mockLimits{}
			tw, err := NewTripperware(Config{MaxRetries: maxRetries}, log.NewNopLogger(), limits,
				newMockQueryLimitsProvider(&limits), newTestCodec(), nil, nil, engine, engineOpts, nil,
				false, false, nil, reg, limiter.NewInflightMemoryConsumptionTracker(reg, nil))
			require.NoError(t, err)

			ctx := user.InjectOrgID(t.Context(), "user-1")
			req := httptest.NewRequest(http.MethodPost, path, strings.NewReader("match[]=up")).WithContext(ctx)
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			require.NoError(t, user.InjectOrgIDIntoHTTPRequest(ctx, req))

			resp, err := tw(downstream).RoundTrip(req)
			require.ErrorIs(t, err, downstreamErr)
			require.Nil(t, resp)
			require.Equal(t, maxRetries, downstreamCalls)
		})
	}
}

// TestTripperware_MetadataDefaultTimeRange checks that no middleware adds a start or end to a request without them,
// because then the querier does not apply the metadata default time range.
func TestTripperware_MetadataDefaultTimeRange(t *testing.T) {
	for testName, path := range map[string]string{
		"label names":  labelNamesPathSuffix,
		"label values": "/api/v1/label/job/values",
		"series":       seriesPathSuffix,
	} {
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			for _, limit := range []time.Duration{0, time.Hour} {
				t.Run(fmt.Sprintf("%s %s, limit %s", method, testName, limit), func(t *testing.T) {
					downstreamCalls := 0
					downstream := RoundTripFunc(func(r *http.Request) (*http.Response, error) {
						downstreamCalls++
						params, err := util.ParseRequestFormWithoutConsumingBody(r)
						require.NoError(t, err)
						require.Empty(t, params.Get("start"))
						require.Empty(t, params.Get("end"))
						return &http.Response{
							StatusCode: http.StatusOK,
							Body:       io.NopCloser(strings.NewReader(`{"status":"success","data":[]}`)),
							Header:     http.Header{"Content-Type": []string{"application/json"}},
						}, nil
					})

					engineOpts, engine := newEngineForTesting(t, querier.PrometheusEngine)
					reg := prometheus.NewPedanticRegistry()
					limits := mockLimits{
						metadataDefaultTimeRange:      limit,
						resultsCacheTTLForLabelsQuery: time.Minute,
						labelsQueryOptimizerEnabled:   true,
					}
					tw, err := NewTripperware(Config{CacheResults: true, MaxRetries: 1}, log.NewNopLogger(), limits,
						newMockQueryLimitsProvider(&limits), newTestCodec(), cache.NewInstrumentedMockCache(), nil, engine, engineOpts, nil,
						false, false, nil, reg, limiter.NewInflightMemoryConsumptionTracker(reg, nil))
					require.NoError(t, err)
					rt := tw(downstream)

					// The labels query optimizer changes this matcher, so it encodes the request again.
					params := url.Values{"match[]": {`{__name__!="", job="test"}`}}
					ctx := user.InjectOrgID(t.Context(), "user-1")
					for range 2 {
						var req *http.Request
						if method == http.MethodPost {
							req = httptest.NewRequest(method, path, strings.NewReader(params.Encode()))
							req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
						} else {
							req = httptest.NewRequest(method, path+"?"+params.Encode(), nil)
						}
						req = req.WithContext(ctx)
						require.NoError(t, user.InjectOrgIDIntoHTTPRequest(ctx, req))

						resp, err := rt.RoundTrip(req)
						require.NoError(t, err)
						require.Equal(t, http.StatusOK, resp.StatusCode)
						require.NoError(t, resp.Body.Close())
					}

					// The labels cache is not used for the series endpoint, or when the querier applies the default.
					expectedCalls := 2
					if limit == 0 && path != seriesPathSuffix {
						expectedCalls = 1
					}
					require.Equal(t, expectedCalls, downstreamCalls)
				})
			}
		}
	}
}

// TestMiddlewaresConsistency ensures that we don't forget to add a middleware to a given type of request
// (e.g. range query, remote read, ...) when a new middleware is added. By default, it expects that a middleware
// is added to each type of request, and then it allows to define exceptions when we intentionally don't
// want a given middleware to be used for a specific request.
func TestMiddlewaresConsistency(t *testing.T) {
	cfg := makeTestConfig()
	cfg.CacheResults = true
	cfg.ShardedQueries = true
	cfg.UseMQEForSharding = false
	cfg.UseMQEForSplittingAndCachingResults = false
	cfg.RewriteQueriesHistogram = true

	// Ensure all features are enabled, so that we assert on all middlewares.
	require.NotZero(t, cfg.CacheResults)
	require.NotZero(t, cfg.ShardedQueries)
	require.NotZero(t, cfg.RewriteQueriesHistogram)
	require.NotZero(t, cfg.SplitQueriesByInterval)
	require.NotZero(t, cfg.MaxRetries)

	limits := mockLimits{alignQueriesWithStep: true}
	engineOpts, engine := newEngineForTesting(t, querier.PrometheusEngine)
	queryRangeMiddlewares, queryInstantMiddlewares, remoteReadMiddlewares, _ := newQueryMiddlewares(
		cfg,
		log.NewNopLogger(),
		limits,
		newMockQueryLimitsProvider(&limits),
		newTestCodec(),
		nil,
		nil,
		nil,
		nil,
		engine,
		engineOpts,
		nil,
		nil,
		limiter.NewInflightMemoryConsumptionTracker(nil, nil),
	)

	middlewaresByRequestType := map[string]struct {
		instances  []MetricsQueryMiddleware
		exceptions []string
	}{
		"instant query": {
			instances:  queryInstantMiddlewares,
			exceptions: []string{"splitAndCacheMiddleware", "stepAlignMiddleware"},
		},
		"range query": {
			instances: queryRangeMiddlewares,
			exceptions: []string{
				"spinOffSubqueriesMiddleware", // This middleware is only for instant queries.
			},
		},
		"remote read": {
			instances: remoteReadMiddlewares,
			exceptions: []string{
				"querySharding",                    // No query sharding support.
				"splitAndCacheMiddleware",          // No time splitting and results cache support.
				"stepAlignMiddleware",              // Not applicable because remote read requests don't take step in account when running in Mimir.
				"rewriteMiddleware",                // No query rewriting support.
				"experimentalFeaturesMiddleware",   // Not applicable because remote read requests don't evaluate PromQL expressions.
				"durationsMiddleware",              // No duration expressions support.
				"prom2RangeCompatHandler",          // No rewriting Prometheus 2 subqueries to Prometheus 3
				"spinOffSubqueriesMiddleware",      // This middleware is only for instant queries.
				"queryLimiterMiddleware",           // This middleware is only for instant queries.
				"blockInternalFunctionsMiddleware", // Not relevant for remote read requests.
			},
		},
	}

	// Utility to get the name of the struct.
	getName := func(i interface{}) string {
		t := reflect.TypeOf(i)
		if t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		return t.Name()
	}

	// Utility to get the names of middlewares.
	getMiddlewareNames := func(middlewares []MetricsQueryMiddleware) (names []string) {
		for _, middleware := range middlewares {
			handler := middleware.Wrap(&mockHandler{})
			name := getName(handler)

			names = append(names, name)
		}

		// Unique names.
		slices.Sort(names)
		names = slices.Compact(names)

		return
	}

	// Get the (unique) names of all middlewares.
	var allNames []string
	for _, middlewares := range middlewaresByRequestType {
		allNames = append(allNames, getMiddlewareNames(middlewares.instances)...)
		allNames = append(allNames, middlewares.exceptions...)
	}
	slices.Sort(allNames)
	allNames = slices.Compact(allNames)

	// Ensure that all request types implements all middlewares, except exclusions.
	for requestType, middlewares := range middlewaresByRequestType {
		t.Run(requestType, func(t *testing.T) {
			actualNames := getMiddlewareNames(middlewares.instances)
			expectedNames := slices.DeleteFunc(slices.Clone(allNames), func(s string) bool {
				return slices.Contains(middlewares.exceptions, s)
			})

			assert.ElementsMatch(t, expectedNames, actualNames)
		})
	}
}

func TestConfig_Validate(t *testing.T) {
	tests := map[string]struct {
		config        Config
		expectedError error
	}{
		"happy path": {
			config:        Config{QueryResultResponseFormat: formatJSON},
			expectedError: nil,
		},
		"unknown query result payload format": {
			config:        Config{QueryResultResponseFormat: "something-else"},
			expectedError: errors.New("unknown query result response format 'something-else'. Supported values: json, protobuf"),
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			err := test.config.Validate()
			require.Equal(t, test.expectedError, err)
		})
	}
}

func TestIsLabelsQuery(t *testing.T) {
	tests := []struct {
		path     string
		expected bool
	}{
		{
			path:     "/api/v1/labels/unknown",
			expected: false,
		}, {
			path:     "/api/v1/",
			expected: false,
		}, {
			path:     "/api/v1/labels",
			expected: true,
		}, {
			path:     "/labels",
			expected: false,
		}, {
			path:     "/prometheus/api/v1/labels",
			expected: true,
		}, {
			path:     "/api/v1/label/test/values",
			expected: true,
		}, {
			path:     "/values",
			expected: false,
		}, {
			path:     "/prometheus/api/v1/label/test/values",
			expected: true,
		}, {
			path:     "/prometheus/api/v1/label/test/values/unknown",
			expected: false,
		}, {
			path:     "/prometheus/api/v1/label/test/unknown/values",
			expected: false,
		},
	}

	for _, testData := range tests {
		t.Run(testData.path, func(t *testing.T) {
			assert.Equal(t, testData.expected, IsLabelsQuery(testData.path))
		})
	}
}

func TestTripperware_RemoteRead(t *testing.T) {
	testCases := map[string]struct {
		makeRequest         func() *http.Request
		limits              mockLimits
		expectError         bool
		expectAPIError      bool
		expectErrorContains string
	}{
		"request without matchers": {
			makeRequest: func() *http.Request {
				return makeTestHTTPRequestFromRemoteRead(&prompb.ReadRequest{
					Queries: []*prompb.Query{
						{
							Matchers:         nil,
							StartTimestampMs: 0,
							EndTimestampMs:   42,
						},
					},
				})
			},
			limits: mockLimits{},
		},
		"request with matchers": {
			makeRequest: func() *http.Request {
				return makeTestHTTPRequestFromRemoteRead(makeTestRemoteReadRequest())
			},
			limits: mockLimits{},
		},
		"max total query length limit exceeded": {
			makeRequest: func() *http.Request {
				return makeTestHTTPRequestFromRemoteRead(&prompb.ReadRequest{
					Queries: []*prompb.Query{
						{
							Matchers:         []*prompb.LabelMatcher{{Name: "__name__", Type: prompb.LabelMatcher_EQ, Value: "some_metric"}},
							StartTimestampMs: time.Now().Add(-60 * 24 * time.Hour).UnixMilli(),
							EndTimestampMs:   time.Now().UnixMilli(),
						},
					},
				})
			},
			limits: mockLimits{
				maxTotalQueryLength: 30 * 24 * time.Hour,
			},
			expectError:         true,
			expectAPIError:      true,
			expectErrorContains: "the total query time range exceeds the limit",
		},
	}

	s := httptest.NewServer(
		middleware.AuthenticateUser.Wrap(
			http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", jsonMimeType)
				_, err := w.Write([]byte("{}"))
				require.NoError(t, err)
			}),
		),
	)
	defer s.Close()

	u, err := url.Parse(s.URL)
	require.NoError(t, err)

	downstream := singleHostRoundTripper{
		host: u.Host,
		next: http.DefaultTransport,
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			engineOpts, engine := newEngineForTesting(t, querier.PrometheusEngine)
			reg := prometheus.NewPedanticRegistry()

			tw, err := NewTripperware(
				makeTestConfig(),
				log.NewNopLogger(),
				tc.limits,
				newMockQueryLimitsProvider(&tc.limits),
				newTestCodec(),
				nil,
				nil,
				engine,
				engineOpts,
				nil,
				false,
				false,
				nil,
				reg,
				limiter.NewInflightMemoryConsumptionTracker(reg, nil),
			)

			require.NoError(t, err)

			req := tc.makeRequest()
			require.NoError(t, err)

			ctx := user.InjectOrgID(context.Background(), "user-1")
			req = req.WithContext(ctx)
			require.NoError(t, user.InjectOrgIDIntoHTTPRequest(ctx, req))

			resp, err := tw(downstream).RoundTrip(req)
			if tc.expectError {
				require.Error(t, err)
				if tc.expectAPIError {
					require.True(t, apierror.IsAPIError(err))
				}
				if tc.expectErrorContains != "" {
					require.Contains(t, err.Error(), tc.expectErrorContains)
				}
			} else {
				require.NoError(t, err)
				_, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
			}
		})
	}
}

func TestTripperware_ShouldSupportReadConsistencyOffsetsInjection(t *testing.T) {
	const (
		topic         = "test"
		numPartitions = 10
		tenantID      = "user-1"
	)

	tests := map[string]struct {
		makeRequest func() *http.Request
	}{
		"range query": {
			makeRequest: func() *http.Request {
				return httptest.NewRequest("GET", queryRangePathSuffix+"?start=1536673680&end=1536716880&step=120&query=up", nil)
			},
		},
		"instant query": {
			makeRequest: func() *http.Request {
				return httptest.NewRequest("GET", instantQueryPathSuffix+"?time=1536673680&query=up", nil)
			},
		},
		"cardinality label names": {
			makeRequest: func() *http.Request {
				return httptest.NewRequest("GET", cardinalityLabelNamesPathSuffix, nil)
			},
		},
		"cardinality label values": {
			makeRequest: func() *http.Request {
				return httptest.NewRequest("GET", cardinalityLabelValuesPathSuffix+"?label_names[]=foo", nil)
			},
		},
		"cardinality active series": {
			makeRequest: func() *http.Request {
				return httptest.NewRequest("GET", cardinalityActiveSeriesPathSuffix, nil)
			},
		},
		"cardinality active native histograms": {
			makeRequest: func() *http.Request {
				return httptest.NewRequest("GET", cardinalityActiveNativeHistogramMetricsPathSuffix, nil)
			},
		},
		"label names": {
			makeRequest: func() *http.Request {
				return httptest.NewRequest("GET", labelNamesPathSuffix, nil)
			},
		},
		"remote read": {
			makeRequest: func() *http.Request {
				return makeTestHTTPRequestFromRemoteRead(&prompb.ReadRequest{
					Queries: []*prompb.Query{
						{
							Matchers:         []*prompb.LabelMatcher{{Name: "__name__", Type: prompb.LabelMatcher_EQ, Value: "some_metric"}},
							StartTimestampMs: time.Now().Add(-60 * 24 * time.Hour).UnixMilli(),
							EndTimestampMs:   time.Now().UnixMilli(),
						},
					},
				})
			},
		},
	}

	promOpts, promEngine := newEngineForTesting(t, querier.PrometheusEngine)
	ctx := context.Background()
	logger := log.NewNopLogger()

	// Setup a fake Kafka cluster.
	_, clusterAddr := testkafka.CreateCluster(t, numPartitions, topic)

	// Write some records to different partitions.
	expectedOffsets := produceKafkaRecords(t, clusterAddr, topic,
		&kgo.Record{Partition: 0},
		&kgo.Record{Partition: 0},
		&kgo.Record{Partition: 0},
		&kgo.Record{Partition: 1},
		&kgo.Record{Partition: 1},
		&kgo.Record{Partition: 2},
	)

	// Create the topic offsets reader.
	kafkaCfg := createKafkaConfig(clusterAddr, topic)
	kafkaCfg.LastProducedOffsetPollInterval = 100 * time.Millisecond
	offsetsReader, err := ingest.NewSingleClusterTopicOffsetsReader(kafkaCfg, topic, allTopicPartitionIDs(numPartitions), "query-frontend", prometheus.NewPedanticRegistry(), logger)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(ctx, offsetsReader))
	t.Cleanup(func() {
		require.NoError(t, services.StopAndAwaitTerminated(ctx, offsetsReader))
	})

	limits := mockLimits{}

	// Create the tripperware.
	tw, err := NewTripperware(
		makeTestConfig(func(cfg *Config) {
			cfg.ShardedQueries = false
			cfg.SplitQueriesByInterval = 0
			cfg.CacheResults = false
		}),
		log.NewNopLogger(),
		limits,
		newMockQueryLimitsProvider(&limits),
		newTestCodec(),
		nil,
		nil,
		promEngine,
		promOpts,
		NewSingleClusterReadConsistencyOffsetsReader(offsetsReader),
		false,
		false,
		nil,
		nil,
		limiter.NewInflightMemoryConsumptionTracker(nil, nil),
	)
	require.NoError(t, err)

	// Test it against all routes.
	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			t.Parallel()

			for _, consistencyLevel := range []string{querierapi.ReadConsistencyEventual, querierapi.ReadConsistencyStrong} {
				t.Run(fmt.Sprintf("consistency level: %s", consistencyLevel), func(t *testing.T) {
					t.Parallel()

					// Create a roundtripper that captures the downstream HTTP request.
					var downstreamReq *http.Request

					tripper := tw(RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						downstreamReq = req

						return &http.Response{
							StatusCode: 200,
							Body:       io.NopCloser(strings.NewReader("{}")),
							Header:     http.Header{"Content-Type": []string{"application/json"}},
						}, nil
					}))

					// Send an HTTP request through the roundtripper.
					req := testData.makeRequest()
					req = req.WithContext(user.InjectOrgID(req.Context(), tenantID))
					req = req.WithContext(querierapi.ContextWithReadConsistencyLevel(req.Context(), consistencyLevel))

					res, err := tripper.RoundTrip(req)
					require.NoError(t, err)
					require.NotNil(t, res)
					require.NotNil(t, downstreamReq)

					if consistencyLevel == querierapi.ReadConsistencyStrong {
						offsets := querierapi.EncodedOffsets(downstreamReq.Header.Get(querierapi.ReadConsistencyOffsetsHeader))

						for partitionID, expectedOffset := range expectedOffsets {
							actual, ok := offsets.Lookup(0, partitionID)
							assert.True(t, ok)
							assert.Equal(t, expectedOffset, actual.ForKafkaCluster(0))
						}
					} else {
						assert.Empty(t, downstreamReq.Header.Get(querierapi.ReadConsistencyOffsetsHeader))
					}
				})
			}
		})
	}
}

type singleHostRoundTripper struct {
	host string
	next http.RoundTripper
}

func (s singleHostRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	r.URL.Scheme = "http"
	r.URL.Host = s.host
	return s.next.RoundTrip(r)
}

func makeTestConfig(overrides ...func(*Config)) Config {
	cfg := Config{}
	flagext.DefaultValues(&cfg)

	for _, override := range overrides {
		override(&cfg)
	}

	return cfg
}

func TestTripperware_QueryCostPassThrough(t *testing.T) {
	for _, remoteExecution := range []bool{false, true} {
		for _, endpoint := range []string{"query_cost", "query_range_cost"} {
			for _, method := range []string{http.MethodGet, http.MethodPost} {
				t.Run(fmt.Sprintf("%s/%s/remoteExecution=%v", method, endpoint, remoteExecution), func(t *testing.T) {
					engineOpts, engine := newEngineForTesting(t, querier.PrometheusEngine)
					limits := mockLimits{}
					tw, err := NewTripperware(Config{CacheResults: true, SplitQueriesByInterval: time.Hour}, log.NewNopLogger(), limits,
						newMockQueryLimitsProvider(&limits), newTestCodec(), nil, nil, engine, engineOpts, nil,
						remoteExecution, false, nil, prometheus.NewRegistry(), limiter.NewInflightMemoryConsumptionTracker(nil, nil))
					require.NoError(t, err)
					params := "query=up&start=0&end=86400&step=60"
					target := "/prometheus/api/v1/" + endpoint
					var body io.Reader
					if method == http.MethodGet {
						target += "?" + params
					} else {
						body = strings.NewReader(params)
					}
					req := httptest.NewRequest(method, target, body).WithContext(user.InjectOrgID(t.Context(), "user-1"))
					if method == http.MethodPost {
						req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
					}
					calls := 0
					responseBody := `{"status":"success","data":{"estimate":{"seriesTouched":2,"samplesRead":100}},"warnings":["estimate warning"]}`
					next := RoundTripFunc(func(r *http.Request) (*http.Response, error) {
						calls++
						require.Equal(t, req.URL, r.URL)
						require.Equal(t, method, r.Method)
						if method == http.MethodPost {
							data, err := io.ReadAll(r.Body)
							require.NoError(t, err)
							require.Equal(t, params, string(data))
						}
						return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(responseBody))}, nil
					})
					resp, err := tw(next).RoundTrip(req)
					require.NoError(t, err)
					data, err := io.ReadAll(resp.Body)
					require.NoError(t, err)
					require.NoError(t, resp.Body.Close())
					require.Equal(t, responseBody, string(data))
					require.Equal(t, 1, calls)
				})
			}
		}
	}
}

func TestTripperware_QueryCostLimits(t *testing.T) {
	const (
		rangeParams   = "query=up&start=0&end=86400&step=60"
		instantParams = "query=up[1d]&time=86400"
	)
	for _, tc := range []struct {
		name      string
		limits    mockLimits
		expectErr map[string]string
		params    map[string]string
	}{
		{
			name:   "blocked query",
			limits: mockLimits{blockedQueries: []validation.BlockedQuery{{Pattern: "up.*", Regex: true, Reason: "blocked for test"}}},
			expectErr: map[string]string{
				"query_cost":       "the request has been blocked by the cluster administrator blocked for test (err-mimir-query-blocked)",
				"query_range_cost": "the request has been blocked by the cluster administrator blocked for test (err-mimir-query-blocked)",
			},
		},
		{
			name:   "max total query length",
			limits: mockLimits{maxTotalQueryLength: time.Hour},
			expectErr: map[string]string{
				"query_cost":       "the total query time range exceeds the limit (query length: 23h59m59.999s, limit: 1h0m0s) (err-mimir-max-total-query-length). To adjust the related per-tenant limit, configure -query-frontend.max-total-query-length, or contact your service administrator.",
				"query_range_cost": "the total query time range exceeds the limit (query length: 24h0m0s, limit: 1h0m0s) (err-mimir-max-total-query-length). To adjust the related per-tenant limit, configure -query-frontend.max-total-query-length, or contact your service administrator.",
			},
		},
		{
			name:   "max query expression size",
			limits: mockLimits{maxQueryExpressionSizeBytes: 1},
			expectErr: map[string]string{
				"query_cost":       "the raw query size in bytes exceeds the limit (query size: 6, limit: 1) (err-mimir-max-query-expression-size-bytes). To adjust the related per-tenant limit, configure -query-frontend.max-query-expression-size-bytes, or contact your service administrator.",
				"query_range_cost": "the raw query size in bytes exceeds the limit (query size: 2, limit: 1) (err-mimir-max-query-expression-size-bytes). To adjust the related per-tenant limit, configure -query-frontend.max-query-expression-size-bytes, or contact your service administrator.",
			},
		},
		{
			name: "invalid parameters",
			params: map[string]string{
				"query_cost":       "query=sum(",
				"query_range_cost": "query=up&start=0&end=86400",
			},
			expectErr: map[string]string{
				"query_cost":       "invalid parameter \"query\": 1:5: parse error: unclosed left parenthesis",
				"query_range_cost": "missing required parameter \"step\"",
			},
		},
		{
			name: "experimental function not enabled",
			params: map[string]string{
				"query_cost":       "query=mad_over_time(up[5m])&time=86400",
				"query_range_cost": "query=mad_over_time(up[5m])&start=0&end=86400&step=60",
			},
			expectErr: map[string]string{
				"query_cost":       "invalid parameter \"query\": experimental function \"mad_over_time\" is not enabled for tenant",
				"query_range_cost": "invalid parameter \"query\": experimental function \"mad_over_time\" is not enabled for tenant",
			},
		},
	} {
		for _, endpoint := range []string{"query_cost", "query_range_cost"} {
			t.Run(tc.name+"/"+endpoint, func(t *testing.T) {
				engineOpts, engine := newEngineForTesting(t, querier.PrometheusEngine)
				limits := tc.limits
				tw, err := NewTripperware(Config{CacheResults: true, SplitQueriesByInterval: time.Hour}, log.NewNopLogger(), limits,
					newMockQueryLimitsProvider(&limits), newTestCodec(), nil, nil, engine, engineOpts, nil,
					false, false, nil, prometheus.NewRegistry(), limiter.NewInflightMemoryConsumptionTracker(nil, nil))
				require.NoError(t, err)
				params, ok := tc.params[endpoint]
				if !ok {
					params = rangeParams
					if endpoint == "query_cost" {
						// The range selector spans the same time range as the range request.
						params = instantParams
					}
				}
				req := httptest.NewRequest(http.MethodGet, "/prometheus/api/v1/"+endpoint+"?"+params, nil).WithContext(user.InjectOrgID(t.Context(), "user-1"))
				next := RoundTripFunc(func(*http.Request) (*http.Response, error) {
					t.Fatal("a rejected request must not reach the querier")
					return nil, nil
				})
				_, err = tw(next).RoundTrip(req)
				require.EqualError(t, err, tc.expectErr[endpoint])
			})
		}
	}
}

func TestTripperware_QueryCostLookback(t *testing.T) {
	newTripperware := func(t *testing.T) Tripperware {
		engineOpts, engine := newEngineForTesting(t, querier.PrometheusEngine)
		limits := mockLimits{maxQueryLookback: time.Hour}
		tw, err := NewTripperware(Config{CacheResults: true, SplitQueriesByInterval: time.Hour}, log.NewNopLogger(), limits,
			newMockQueryLimitsProvider(&limits), newTestCodec(), nil, nil, engine, engineOpts, nil,
			false, false, nil, prometheus.NewRegistry(), limiter.NewInflightMemoryConsumptionTracker(nil, nil))
		require.NoError(t, err)
		return tw
	}
	newRequest := func(t *testing.T, method, endpoint, params string) *http.Request {
		target := "/prometheus/api/v1/" + endpoint
		var body io.Reader
		if method == http.MethodGet {
			target += "?" + params
		} else {
			body = strings.NewReader(params)
		}
		req := httptest.NewRequest(method, target, body).WithContext(user.InjectOrgID(t.Context(), "user-1"))
		if method == http.MethodPost {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
		return req
	}

	for _, method := range []string{http.MethodGet, http.MethodPost} {
		for _, endpoint := range []string{"query_cost", "query_range_cost"} {
			t.Run("outside the lookback/"+method+"/"+endpoint, func(t *testing.T) {
				next := RoundTripFunc(func(*http.Request) (*http.Response, error) {
					t.Fatal("a skipped estimate must not reach the querier")
					return nil, nil
				})
				req := newRequest(t, method, endpoint, "query=up&time=3600&start=0&end=3600&step=60")
				resp, err := newTripperware(t)(next).RoundTrip(req)
				require.NoError(t, err)
				require.Equal(t, http.StatusOK, resp.StatusCode)
				data, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
				require.JSONEq(t, `{"status":"success","data":{"estimate":{"seriesTouched":0,"samplesRead":0}}}`, string(data))
			})
		}

		t.Run("clamped to the lookback/"+method, func(t *testing.T) {
			end := time.Now()
			var forwarded url.Values
			next := RoundTripFunc(func(r *http.Request) (*http.Response, error) {
				require.Equal(t, r.URL.RequestURI(), r.RequestURI)
				var err error
				forwarded, err = util.ParseRequestFormWithoutConsumingBody(r)
				require.NoError(t, err)
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
			})
			params := fmt.Sprintf("query=up&start=%d&end=%d&step=60&timeout=10s", end.Add(-3*time.Hour).Unix(), end.Unix())
			resp, err := newTripperware(t)(next).RoundTrip(newRequest(t, method, "query_range_cost", params))
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			start, err := strconv.ParseFloat(forwarded.Get("start"), 64)
			require.NoError(t, err)
			require.InDelta(t, float64(end.Add(-time.Hour).Unix()), start, 60)
			require.Equal(t, "up", forwarded.Get("query"))
			require.Equal(t, strconv.FormatInt(end.Unix(), 10), forwarded.Get("end"))
			require.Equal(t, "60", forwarded.Get("step"))
			require.Equal(t, "10s", forwarded.Get("timeout"))
		})
	}

	t.Run("clamped to the lookback/POST with URL parameters", func(t *testing.T) {
		end := time.Now()
		var forwarded url.Values
		next := RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			var err error
			forwarded, err = util.ParseRequestFormWithoutConsumingBody(r)
			require.NoError(t, err)
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
		})
		params := fmt.Sprintf("query=up&start=%d&end=%d&step=60", end.Add(-3*time.Hour).Unix(), end.Unix())
		req := httptest.NewRequest(http.MethodPost, "/prometheus/api/v1/query_range_cost?"+params, http.NoBody).WithContext(user.InjectOrgID(t.Context(), "user-1"))
		resp, err := newTripperware(t)(next).RoundTrip(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())

		start, err := strconv.ParseFloat(forwarded.Get("start"), 64)
		require.NoError(t, err)
		require.InDelta(t, float64(end.Add(-time.Hour).Unix()), start, 60)
		require.Equal(t, "up", forwarded.Get("query"))
		require.Equal(t, strconv.FormatInt(end.Unix(), 10), forwarded.Get("end"))
	})
}

func TestTripperware_QueryCostRetries(t *testing.T) {
	const maxRetries = 3
	end := time.Now()
	params := fmt.Sprintf("query=up&start=%d&end=%d&step=60", end.Add(-time.Hour).Unix(), end.Unix())

	for _, tc := range []struct {
		name   string
		method string
		// clamp sets a lookback that moves the start, so the request body is rewritten.
		clamp bool
	}{
		{name: "GET", method: http.MethodGet},
		{name: "POST", method: http.MethodPost},
		{name: "POST clamped", method: http.MethodPost, clamp: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			downstreamErr := errors.New("downstream failed")
			var calls int
			next := RoundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				// httpgrpc.FromHTTPRequest reads the body, so do the same.
				forwarded, err := httpgrpc.FromHTTPRequest(r)
				require.NoError(t, err)
				httpReq, err := httpgrpc.ToHTTPRequest(t.Context(), forwarded)
				require.NoError(t, err)
				values, err := util.ParseRequestFormWithoutConsumingBody(httpReq)
				require.NoError(t, err)
				require.Equal(t, "up", values.Get("query"), "try %d", calls)
				return nil, downstreamErr
			})

			engineOpts, engine := newEngineForTesting(t, querier.PrometheusEngine)
			limits := mockLimits{}
			if tc.clamp {
				limits.maxQueryLookback = 30 * time.Minute
			}
			tw, err := NewTripperware(Config{MaxRetries: maxRetries}, log.NewNopLogger(), limits,
				newMockQueryLimitsProvider(&limits), newTestCodec(), nil, nil, engine, engineOpts, nil,
				false, false, nil, prometheus.NewRegistry(), limiter.NewInflightMemoryConsumptionTracker(nil, nil))
			require.NoError(t, err)

			target := "/prometheus/api/v1/query_range_cost"
			var body io.Reader = http.NoBody
			if tc.method == http.MethodGet {
				target += "?" + params
			} else {
				body = strings.NewReader(params)
			}
			req := httptest.NewRequest(tc.method, target, body).WithContext(user.InjectOrgID(t.Context(), "user-1"))
			if tc.method == http.MethodPost {
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			}

			resp, err := tw(next).RoundTrip(req)
			require.ErrorIs(t, err, downstreamErr)
			require.Nil(t, resp)
			require.Equal(t, maxRetries, calls)
		})
	}
}
