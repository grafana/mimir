// SPDX-License-Identifier: AGPL-3.0-only

package querymiddleware

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/cancellation"
	"github.com/grafana/dskit/user"
	"github.com/klauspost/compress/s2"
	"github.com/pkg/errors"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	apierror "github.com/grafana/mimir/pkg/api/error"
	"github.com/grafana/mimir/pkg/cardinality"
	querierapi "github.com/grafana/mimir/pkg/querier/api"
	"github.com/grafana/mimir/pkg/storage/sharding"
	"github.com/grafana/mimir/pkg/streamingpromql/requestoptions"
)

func Test_shardActiveSeriesMiddleware_RoundTrip(t *testing.T) {
	const tenantShardCount = 4
	const tenantMaxShardCount = 128

	validReq := func() *http.Request {
		r := httptest.NewRequest("POST", "/active_series", strings.NewReader(`selector={__name__="metric"}`))
		r.Header.Add("X-Scope-OrgID", "test")
		r.Header.Add("Content-Type", "application/x-www-form-urlencoded")
		return r
	}

	validReqWithShardHeader := func(shardCount int) func() *http.Request {
		return func() *http.Request {
			r := validReq()
			r.Header.Add(requestoptions.TotalShardsControlHeader, strconv.Itoa(shardCount))
			return r
		}
	}

	noError := func(t *testing.T, err error) bool {
		return assert.NoError(t, err)
	}

	apiErrorOfType := func(typ apierror.Type, msg string) func(t *testing.T, err error) bool {
		return func(t *testing.T, err error) bool {
			var apiErr *apierror.APIError
			require.ErrorAs(t, err, &apiErr)
			assert.Equal(t, typ, apiErr.Type)
			assert.Contains(t, apiErr.Message, msg)
			return false
		}
	}

	errorIs := func(target error) func(t *testing.T, err error) bool {
		return func(t *testing.T, err error) bool {
			require.ErrorIs(t, err, target)
			return false
		}
	}

	errTooManyOutstandingRequests := apierror.New(apierror.TypeTooManyRequests, "too many outstanding requests")

	tests := []struct {
		// Request parameters
		name    string
		request func() *http.Request

		// Possible responses from upstream
		validResponses [][]labels.Labels
		responseStatus int
		responseBody   string
		errorResponse  error

		// Error expectations
		checkResponseErr func(t *testing.T, err error) (continueTest bool)

		// Expected result
		expect                result
		expectedShardCount    int
		expectContentEncoding string
	}{
		{
			name: "no selector",

			request: func() *http.Request {
				request := httptest.NewRequest("GET", "/active_series", nil)
				return request
			},
			checkResponseErr: func(t *testing.T, err error) (cont bool) {
				assert.False(t, apierror.IsRetryableAPIError(err))
				return false
			},
		},
		{
			name: "invalid selector",

			request: func() *http.Request {
				v := &url.Values{}
				v.Set("selector", "{invalid}")
				r := httptest.NewRequest("GET", "/active_series", nil)
				r.URL.RawQuery = v.Encode()
				return r
			},
			checkResponseErr: func(t *testing.T, err error) (cont bool) {
				assert.False(t, apierror.IsRetryableAPIError(err))
				return false
			},
		},
		{
			name:    "shard count bounded by limits",
			request: validReqWithShardHeader(tenantMaxShardCount + 1),
			checkResponseErr: func(t *testing.T, err error) (continueTest bool) {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), fmt.Sprintf("shard count %d exceeds allowed maximum (%d)", tenantMaxShardCount+1, tenantMaxShardCount))
				return false
			},
		},
		{
			name:           "upstream response: invalid type for data field",
			request:        validReq,
			responseStatus: http.StatusOK,
			responseBody:   `{"data": "unexpected"}`,

			// We don't expect an error here because it only occurs later as the response is
			// being streamed.
			checkResponseErr: func(t *testing.T, err error) (continueTest bool) {
				return assert.NoError(t, err)
			},
			expectedShardCount: tenantShardCount,
			expect:             result{Status: "error", Error: "expected data field to contain an array"},
		},
		{
			name:           "upstream response: no data field",
			request:        validReq,
			responseStatus: http.StatusOK,
			responseBody:   `{unexpected: "response"}`,

			// We don't expect an error here because it only occurs later as the response is
			// being streamed.
			checkResponseErr: func(t *testing.T, err error) (continueTest bool) {
				return assert.NoError(t, err)
			},
			expectedShardCount: tenantShardCount,
			expect:             result{Status: "error", Error: "expected data field at top level"},
		},
		{
			name:           "upstream response: response too large",
			request:        validReq,
			responseStatus: http.StatusRequestEntityTooLarge,
			responseBody:   "",

			checkResponseErr: apiErrorOfType(apierror.TypeTooLargeEntry, errShardCountTooLow.Error()),
		},
		{
			name:           "upstream response: too many requests",
			request:        validReq,
			responseStatus: http.StatusTooManyRequests,
			responseBody:   "too many outstanding requests",

			checkResponseErr: apiErrorOfType(apierror.TypeTooManyRequests, "status 429, body: too many outstanding requests"),
		},
		{
			name:           "upstream response: bad request",
			request:        validReq,
			responseStatus: http.StatusBadRequest,
			responseBody:   "bad request",

			checkResponseErr: apiErrorOfType(apierror.TypeBadData, "status 400, body: bad request"),
		},
		{
			name:           "upstream response: service unavailable",
			request:        validReq,
			responseStatus: http.StatusServiceUnavailable,
			responseBody:   "unavailable",

			checkResponseErr: apiErrorOfType(apierror.TypeUnavailable, "status 503, body: unavailable"),
		},
		{
			name:           "upstream response: internal server error",
			request:        validReq,
			responseStatus: http.StatusInternalServerError,
			responseBody:   "internal error",

			checkResponseErr: apiErrorOfType(apierror.TypeInternal, "status 500, body: internal error"),
		},
		{
			name:    "upstream response: error",
			request: validReq,

			errorResponse:    errors.New("upstream error"),
			checkResponseErr: apiErrorOfType(apierror.TypeInternal, "upstream error"),
		},
		{
			name:    "upstream response: API error",
			request: validReq,

			errorResponse: errTooManyOutstandingRequests,
			checkResponseErr: func(t *testing.T, err error) (continueTest bool) {
				require.Same(t, errTooManyOutstandingRequests, err)
				return false
			},
		},
		{
			name:    "upstream response: context canceled",
			request: validReq,

			errorResponse:    context.Canceled,
			checkResponseErr: errorIs(context.Canceled),
		},
		{
			name:    "upstream response: context deadline exceeded",
			request: validReq,

			errorResponse:    context.DeadlineExceeded,
			checkResponseErr: errorIs(context.DeadlineExceeded),
		},
		{
			name:    "honours shard count from request header",
			request: validReqWithShardHeader(3),

			validResponses: [][]labels.Labels{
				{labels.FromStrings(model.MetricNameLabel, "metric", "shard", "1")},
				{labels.FromStrings(model.MetricNameLabel, "metric", "shard", "2")},
				{labels.FromStrings(model.MetricNameLabel, "metric", "shard", "3")},
			},
			checkResponseErr: noError,
			expect: result{
				Data: []labels.Labels{
					labels.FromStrings(model.MetricNameLabel, "metric", "shard", "1"),
					labels.FromStrings(model.MetricNameLabel, "metric", "shard", "2"),
					labels.FromStrings(model.MetricNameLabel, "metric", "shard", "3"),
				},
			},
		},
		{
			name:    "uses tenant's default shard count if none is specified in the request header",
			request: validReq,
			validResponses: [][]labels.Labels{
				{labels.FromStrings(model.MetricNameLabel, "metric", "shard", "1")},
				{labels.FromStrings(model.MetricNameLabel, "metric", "shard", "2")},
				{labels.FromStrings(model.MetricNameLabel, "metric", "shard", "3")},
				{labels.FromStrings(model.MetricNameLabel, "metric", "shard", "4")},
			},
			checkResponseErr: noError,
			expect: result{
				Data: []labels.Labels{
					labels.FromStrings(model.MetricNameLabel, "metric", "shard", "1"),
					labels.FromStrings(model.MetricNameLabel, "metric", "shard", "2"),
					labels.FromStrings(model.MetricNameLabel, "metric", "shard", "3"),
					labels.FromStrings(model.MetricNameLabel, "metric", "shard", "4"),
				},
			},
			expectedShardCount: tenantShardCount,
		},
		{
			name:    "no sharding, request passed through",
			request: validReqWithShardHeader(1),

			validResponses:   [][]labels.Labels{{labels.FromStrings(model.MetricNameLabel, "metric")}},
			checkResponseErr: noError,
			expect:           result{Data: []labels.Labels{labels.FromStrings(model.MetricNameLabel, "metric")}},
		},
		{
			name:    "handles empty shards",
			request: validReqWithShardHeader(6),
			validResponses: [][]labels.Labels{
				{labels.FromStrings(model.MetricNameLabel, "metric", "shard", "1")},
				{},
				{},
				{},
				{},
				{},
			},
			checkResponseErr: noError,
			expect: result{
				Data: []labels.Labels{
					labels.FromStrings(model.MetricNameLabel, "metric", "shard", "1"),
				},
			},
			expectedShardCount: 6,
		},
		{
			name: "honours Accept-Encoding header",
			request: func() *http.Request {
				r := validReq()
				r.Header.Add("Accept-Encoding", encodingTypeSnappyFramed)
				r.Header.Add(requestoptions.TotalShardsControlHeader, "2")
				return r
			},
			validResponses: [][]labels.Labels{
				{labels.FromStrings(model.MetricNameLabel, "metric", "shard", "1")},
				{labels.FromStrings(model.MetricNameLabel, "metric", "shard", "2")},
			},
			checkResponseErr: noError,
			expect: result{
				Data: []labels.Labels{
					labels.FromStrings(model.MetricNameLabel, "metric", "shard", "1"),
					labels.FromStrings(model.MetricNameLabel, "metric", "shard", "2"),
				},
			},
			expectContentEncoding: encodingTypeSnappyFramed,
		},
		{
			name: "builds correct request shards for GET requests",
			request: func() *http.Request {
				q := url.Values{}
				q.Set("selector", "metric")
				req, _ := http.NewRequest(http.MethodGet, "/active_series", nil)
				req.URL.RawQuery = q.Encode()
				req.Header.Add(requestoptions.TotalShardsControlHeader, "2")
				return req
			},
			validResponses: [][]labels.Labels{
				{labels.FromStrings(model.MetricNameLabel, "metric", "shard", "1")},
				{labels.FromStrings(model.MetricNameLabel, "metric", "shard", "2")},
			},
			checkResponseErr: noError,
			expect: result{
				Data: []labels.Labels{
					labels.FromStrings(model.MetricNameLabel, "metric", "shard", "1"),
					labels.FromStrings(model.MetricNameLabel, "metric", "shard", "2"),
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Stub upstream with valid or invalid responses.
			var requestCount atomic.Int32
			upstream := RoundTripFunc(func(r *http.Request) (*http.Response, error) {
				if _, _, err := user.ExtractOrgIDFromHTTPRequest(r); !assert.NoError(t, err) {
					return nil, err
				}
				if _, err := user.ExtractOrgID(r.Context()); !assert.NoError(t, err) {
					return nil, err
				}

				requestCount.Inc()

				if tt.errorResponse != nil {
					return nil, tt.errorResponse
				}

				if tt.validResponses == nil {
					return &http.Response{StatusCode: tt.responseStatus, Body: io.NopCloser(strings.NewReader(tt.responseBody))}, nil
				}

				// Return requested shard.
				shard, err := requestedShard(r)
				if !assert.NoError(t, err) {
					return nil, err
				}
				// If no shard is requested, return the first response element
				if shard == nil {
					shard = &sharding.ShardSelector{ShardIndex: 0}
				}
				if !assert.Greater(t, len(tt.validResponses), int(shard.ShardIndex)) {
					return nil, errors.New("no response for the requested shard")
				}

				resp, err := json.Marshal(result{Data: tt.validResponses[shard.ShardIndex]})
				if !assert.NoError(t, err) {
					return nil, err
				}

				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(resp))}, nil
			})

			// Run the request through the middleware.
			s := newShardActiveSeriesMiddleware(
				upstream,
				0,
				false,
				mockLimits{maxShardedQueries: tenantMaxShardCount, totalShards: tenantShardCount},
				log.NewNopLogger(),
			)
			resp, err := s.RoundTrip(tt.request().WithContext(user.InjectOrgID(tt.request().Context(), "test")))
			if !tt.checkResponseErr(t, err) {
				return
			}

			assert.GreaterOrEqual(t, 200, resp.StatusCode)

			defer func(Body io.ReadCloser) {
				_ = Body.Close()
			}(resp.Body)

			var br io.Reader = resp.Body
			assert.Equal(t, tt.expectContentEncoding, resp.Header.Get("Content-Encoding"))
			if resp.Header.Get("Content-Encoding") == encodingTypeSnappyFramed {
				br = s2.NewReader(br)
			}
			body, err := io.ReadAll(br)
			assert.NoError(t, err)

			var res result
			err = json.Unmarshal(body, &res)
			require.NoError(t, err)

			// Check that the response contains the expected data.
			assert.ElementsMatch(t, tt.expect.Data, res.Data)
			assert.Equal(t, tt.expect.Status, res.Status)
			assert.Contains(t, res.Error, tt.expect.Error)

			// Check that the request was split into the expected number of shards.
			var expectedCount int
			if tt.expectedShardCount > 0 {
				expectedCount = tt.expectedShardCount
			} else {
				expectedCount = len(tt.expect.Data)
			}
			assert.Equal(t, int32(expectedCount), requestCount.Load())
		})
	}
}

func Test_shardActiveSeriesMiddleware_RoundTrip_ShardFailureOrder(t *testing.T) {
	shard0Series := labels.FromStrings(model.MetricNameLabel, "metric", "shard", "1")

	okBody, err := json.Marshal(result{Data: []labels.Labels{shard0Series}})
	require.NoError(t, err)

	okResponse := func(r *http.Request) (*http.Response, error) {
		if err := r.Context().Err(); err != nil {
			return nil, err
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(okBody))}, nil
	}
	// okAfterCancelResponse returns 200 OK only after another shard has failed
	// and cancelled the request context.
	okAfterCancelResponse := func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done()
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(okBody))}, nil
	}
	malformedResponse := func(r *http.Request) (*http.Response, error) {
		if err := r.Context().Err(); err != nil {
			return nil, err
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"data": "unexpected"}`))}, nil
	}
	tooManyRequestsResponse := func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusTooManyRequests, Body: io.NopCloser(strings.NewReader("too many outstanding requests"))}, nil
	}

	tests := map[string]struct {
		// A concurrency of 1 dispatches the shards one at a time, in shard order.
		maxConcurrency int
		shardResponses []func(r *http.Request) (*http.Response, error)

		expectedErr     string
		expectedData    []labels.Labels
		expectedBodyErr string
	}{
		"shard fails before any shard returns 200 OK": {
			maxConcurrency: 1,
			shardResponses: []func(r *http.Request) (*http.Response, error){tooManyRequestsResponse, okResponse},
			expectedErr:    "status 429, body: too many outstanding requests",
		},
		"shard returns 200 OK after another shard fails": {
			maxConcurrency: 2,
			shardResponses: []func(r *http.Request) (*http.Response, error){tooManyRequestsResponse, okAfterCancelResponse},
			expectedErr:    "status 429, body: too many outstanding requests",
		},
		"shard fails after a shard returns 200 OK": {
			maxConcurrency:  1,
			shardResponses:  []func(r *http.Request) (*http.Response, error){okResponse, tooManyRequestsResponse},
			expectedData:    []labels.Labels{shard0Series},
			expectedBodyErr: "status 429, body: too many outstanding requests",
		},
		"shard returns a malformed 200 OK response": {
			maxConcurrency:  1,
			shardResponses:  []func(r *http.Request) (*http.Response, error){malformedResponse, okResponse},
			expectedBodyErr: "expected data field to contain an array",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			upstream := RoundTripFunc(func(r *http.Request) (*http.Response, error) {
				shard, err := requestedShard(r)
				if !assert.NoError(t, err) {
					return nil, err
				}
				if !assert.NotNil(t, shard) {
					return nil, errors.New("request is not sharded")
				}

				return tt.shardResponses[shard.ShardIndex](r)
			})

			s := newShardActiveSeriesMiddleware(upstream, tt.maxConcurrency, false, mockLimits{totalShards: len(tt.shardResponses)}, log.NewNopLogger())

			r := httptest.NewRequest("GET", "/active_series?selector=metric", nil)
			resp, err := s.RoundTrip(r.WithContext(user.InjectOrgID(t.Context(), "test")))

			if tt.expectedErr != "" {
				require.Nil(t, resp)
				var apiErr *apierror.APIError
				require.ErrorAs(t, err, &apiErr)
				assert.Equal(t, apierror.TypeTooManyRequests, apiErr.Type)
				assert.Contains(t, apiErr.Message, tt.expectedErr)
				return
			}

			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.StatusCode)
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			var res result
			require.NoError(t, json.Unmarshal(body, &res))
			assert.ElementsMatch(t, tt.expectedData, res.Data)
			assert.Equal(t, "error", res.Status)
			assert.Contains(t, res.Error, tt.expectedBodyErr)
		})
	}
}

func Test_shardActiveSeriesMiddleware_RoundTrip_ContextCause(t *testing.T) {
	upstream := RoundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"data":[]}`))}, nil
	})
	s := newShardActiveSeriesMiddleware(upstream, 0, false, mockLimits{totalShards: 2}, log.NewNopLogger())

	// This is the cause that transport.Handler sets for the active series write timeout.
	// It matches context.Canceled, but the error of the expired context is context.DeadlineExceeded.
	cause := cancellation.NewErrorf("write deadline exceeded")
	ctx, cancel := context.WithDeadlineCause(user.InjectOrgID(t.Context(), "test"), time.Now().Add(-time.Second), cause)
	defer cancel()

	r := httptest.NewRequest("GET", "/active_series?selector=metric", nil)
	resp, err := s.RoundTrip(r.WithContext(ctx))
	require.Nil(t, resp)
	require.ErrorIs(t, err, cause)
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, context.DeadlineExceeded)
}

func Test_shardBySeriesBase_tooManyRequestsRetryHint(t *testing.T) {
	middlewares := map[string]func(upstream http.RoundTripper) http.RoundTripper{
		"active series": func(upstream http.RoundTripper) http.RoundTripper {
			return newShardActiveSeriesMiddleware(upstream, 0, false, mockLimits{totalShards: 2}, log.NewNopLogger())
		},
		"active native histogram metrics": func(upstream http.RoundTripper) http.RoundTripper {
			return newShardActiveNativeHistogramMetricsMiddleware(upstream, 0, mockLimits{totalShards: 2}, log.NewNopLogger())
		},
	}

	tests := map[string]struct {
		statusCode     int
		contentType    string
		expectedHint   apierror.RetryHint
		expectedTarget apierror.RetryTarget
	}{
		"429 with no Content-Type": {statusCode: http.StatusTooManyRequests, expectedHint: apierror.RetryAfterFromConfig{}, expectedTarget: apierror.RetryTargetZone},
		"429 with a Content-Type":  {statusCode: http.StatusTooManyRequests, contentType: "application/json"},
		"503 with no Content-Type": {statusCode: http.StatusServiceUnavailable},
	}

	for middlewareName, newMiddleware := range middlewares {
		for name, tt := range tests {
			t.Run(middlewareName+"/"+name, func(t *testing.T) {
				upstream := RoundTripFunc(func(*http.Request) (*http.Response, error) {
					header := http.Header{}
					if tt.contentType != "" {
						header.Set("Content-Type", tt.contentType)
					}
					return &http.Response{StatusCode: tt.statusCode, Header: header, Body: io.NopCloser(strings.NewReader("shard error"))}, nil
				})

				r := httptest.NewRequest("GET", "/active_series?selector=metric", nil)
				_, err := newMiddleware(upstream).RoundTrip(r.WithContext(user.InjectOrgID(t.Context(), "test")))
				require.Error(t, err)
				require.Equal(t, tt.expectedHint, apierror.RetryHintFromError(err))
				require.Equal(t, tt.expectedTarget, apierror.RetryTargetFromError(err))
			})
		}
	}
}

func Test_shardBySeriesBase_cardinalityShardingMaxShardedQueries(t *testing.T) {
	makeReq := func(shardCount int) *http.Request {
		r := httptest.NewRequest("POST", "/active_series", strings.NewReader(`selector={__name__="metric"}`))
		r.Header.Add("X-Scope-OrgID", "test")
		r.Header.Add("Content-Type", "application/x-www-form-urlencoded")
		r.Header.Add(requestoptions.TotalShardsControlHeader, strconv.Itoa(shardCount))
		return r.WithContext(user.InjectOrgID(r.Context(), "test"))
	}

	// return an empty but valid response for any requested shard.
	upstream := RoundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"data":[]}`))}, nil
	})

	middlewares := []struct {
		name       string
		middleware func(http.RoundTripper, int, Limits, log.Logger) http.RoundTripper
	}{
		{"active series", func(upstream http.RoundTripper, maxConcurrency int, limits Limits, logger log.Logger) http.RoundTripper {
			return newShardActiveSeriesMiddleware(upstream, maxConcurrency, false, limits, logger)
		}},
		{"active native histogram metrics", newShardActiveNativeHistogramMetricsMiddleware},
	}

	tests := []struct {
		name                         string
		maxShardedQueries            int
		cardinalityMaxShardedQueries int
		requestedShards              int
		expectedErr                  string
	}{
		{
			name:                         "falls back to QueryShardingMaxShardedQueries when cardinality limit is unset",
			maxShardedQueries:            4,
			cardinalityMaxShardedQueries: -1,
			requestedShards:              8,
			expectedErr:                  "shard count 8 exceeds allowed maximum (4)",
		},
		{
			name:                         "cardinality limit overrides QueryShardingMaxShardedQueries when set",
			maxShardedQueries:            128,
			cardinalityMaxShardedQueries: 4,
			requestedShards:              8,
			expectedErr:                  "shard count 8 exceeds allowed maximum (4)",
		},
		{
			name:                         "cardinality limit allows more shards than QueryShardingMaxShardedQueries",
			maxShardedQueries:            4,
			cardinalityMaxShardedQueries: 16,
			requestedShards:              8,
			expectedErr:                  "",
		},
	}

	for _, mw := range middlewares {
		for _, tt := range tests {
			t.Run(mw.name+": "+tt.name, func(t *testing.T) {
				s := mw.middleware(upstream, 0 /* max concurrency */, mockLimits{
					totalShards:                  tt.requestedShards,
					maxShardedQueries:            tt.maxShardedQueries,
					cardinalityMaxShardedQueries: tt.cardinalityMaxShardedQueries,
				}, log.NewNopLogger())

				resp, err := s.RoundTrip(makeReq(tt.requestedShards))
				if tt.expectedErr != "" {
					require.Error(t, err)
					assert.Equal(t, err.Error(), tt.expectedErr)
					return
				}

				require.NoError(t, err)
				require.NotNil(t, resp)
				_, err = io.ReadAll(resp.Body)
				assert.NoError(t, err)
				assert.NoError(t, resp.Body.Close())
			})
		}
	}
}

func Test_shardActiveSeriesMiddleware_RoundTrip_concurrent(t *testing.T) {
	const shardCount = 4

	upstream := RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		require.NoError(t, r.ParseForm())
		req, err := cardinality.DecodeActiveSeriesRequestFromValues(r.Form)
		require.NoError(t, err)
		shard, _, err := sharding.ShardFromMatchers(req.Matchers)
		require.NoError(t, err)
		require.NotNil(t, shard)

		resp := fmt.Sprintf(`{"data": [{"__name__": "metric-%d"}]}`, shard.ShardIndex)

		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(resp))}, nil
	})

	s := newShardActiveSeriesMiddleware(
		upstream,
		0,
		false,
		mockLimits{maxShardedQueries: shardCount, totalShards: shardCount},
		log.NewNopLogger(),
	)

	assertRoundTrip := func(t *testing.T, trip http.RoundTripper, req *http.Request) {
		resp, err := trip.RoundTrip(req)
		require.NoError(t, err)
		defer resp.Body.Close()

		assert.Equal(t, http.StatusOK, resp.StatusCode)

		var body io.Reader = resp.Body
		if resp.Header.Get("Content-Encoding") == encodingTypeSnappyFramed {
			body = s2.NewReader(resp.Body)
		}

		// For this test, if we can decode the response, it is enough to guaranty it worked. We proof actual validity
		// of all kinds of responses in the tests above.
		var res result
		err = json.NewDecoder(body).Decode(&res)
		require.NoError(t, err)
		require.Len(t, res.Data, shardCount)
	}

	const reqCount = 20

	var wg sync.WaitGroup
	defer wg.Wait()

	wg.Add(reqCount)

	for n := reqCount; n > 0; n-- {
		go func(n int) {
			defer wg.Done()

			req := httptest.NewRequest("POST", "/active_series", strings.NewReader(`selector={__name__=~"metric-.*"}`))
			req.Header.Add("Content-Type", "application/x-www-form-urlencoded")

			// Send every other request as snappy to proof the middleware doesn't mess up body encoders
			if n%2 == 0 {
				req.Header.Add("Accept-Encoding", encodingTypeSnappyFramed)
			}

			req = req.WithContext(user.InjectOrgID(req.Context(), "test"))

			assertRoundTrip(t, s, req)
		}(n)
	}
}

func Test_shardActiveSeriesMiddleware_RoundTrip_maxConcurrency(t *testing.T) {
	const shardCount = 32
	const maxConcurrency = 2

	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		var inFlight atomic.Int32
		upstream := RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			inFlight.Inc()
			defer inFlight.Dec()
			<-gate

			require.NoError(t, r.ParseForm())
			req, err := cardinality.DecodeActiveSeriesRequestFromValues(r.Form)
			require.NoError(t, err)
			shard, _, err := sharding.ShardFromMatchers(req.Matchers)
			require.NoError(t, err)
			require.NotNil(t, shard)

			resp := fmt.Sprintf(`{"data": [{"__name__": "metric-%d"}]}`, shard.ShardIndex)
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(resp))}, nil
		})

		s := newShardActiveSeriesMiddleware(
			upstream,
			maxConcurrency,
			false,
			mockLimits{maxShardedQueries: shardCount, totalShards: shardCount},
			log.NewNopLogger(),
		)

		req := httptest.NewRequest("POST", "/active_series", strings.NewReader(`selector={__name__=~"metric-.*"}`))
		req.Header.Add("Content-Type", "application/x-www-form-urlencoded")
		req = req.WithContext(user.InjectOrgID(t.Context(), "test"))

		var res result
		var roundTripErr error
		done := make(chan struct{})
		go func() {
			defer close(done)
			resp, err := s.RoundTrip(req)
			if err != nil {
				roundTripErr = err
				return
			}
			defer resp.Body.Close()
			roundTripErr = json.NewDecoder(resp.Body).Decode(&res)
		}()

		for remaining := shardCount; remaining > 0; remaining -= maxConcurrency {
			synctest.Wait()

			want := min(maxConcurrency, remaining)
			require.Equal(t, int32(want), inFlight.Load(), "limiter admitted the wrong number of concurrent sub-requests")

			for range want {
				gate <- struct{}{}
			}
		}

		<-done
		require.NoError(t, roundTripErr)
		require.Len(t, res.Data, shardCount)
	})
}

func encodeFramedActiveSeries(t *testing.T, series []labels.Labels) []byte {
	t.Helper()
	var buf bytes.Buffer
	var lenBuf [binary.MaxVarintLen64]byte
	for i := range series {
		obj, err := series[i].MarshalJSON()
		require.NoError(t, err)
		n := binary.PutUvarint(lenBuf[:], uint64(len(obj)))
		buf.Write(lenBuf[:n])
		buf.Write(obj)
	}
	return buf.Bytes()
}

func Test_shardActiveSeriesMiddleware_RoundTrip_framed(t *testing.T) {
	const shardCount = 4

	shardSeries := [][]labels.Labels{
		{labels.FromStrings(model.MetricNameLabel, "metric", "shard", "0", "extra", "a")},
		{labels.FromStrings(model.MetricNameLabel, "metric", "shard", "1", "extra", "b")},
		{labels.FromStrings(model.MetricNameLabel, "metric", "shard", "2", "extra", "c")},
		{labels.FromStrings(model.MetricNameLabel, "metric", "shard", "3", "extra", "d")},
	}
	var expected []labels.Labels
	for _, s := range shardSeries {
		expected = append(expected, s...)
	}

	for name, framedShards := range map[string]map[int]bool{
		"all shards framed":                   {0: true, 1: true, 2: true, 3: true},
		"mixed framed and json (rollout)":     {0: true, 1: false, 2: true, 3: false},
		"no shards framed (querier fallback)": {0: false, 1: false, 2: false, 3: false},
	} {
		t.Run(name, func(t *testing.T) {
			var sawAcceptFramed atomic.Bool
			upstream := RoundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.Header.Get("Accept") == querierapi.ContentTypeActiveSeriesFramed {
					sawAcceptFramed.Store(true)
				}
				require.NoError(t, r.ParseForm())
				req, err := cardinality.DecodeActiveSeriesRequestFromValues(r.Form)
				require.NoError(t, err)
				shard, _, err := sharding.ShardFromMatchers(req.Matchers)
				require.NoError(t, err)
				require.NotNil(t, shard)
				series := shardSeries[shard.ShardIndex]

				resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}}
				if framedShards[int(shard.ShardIndex)] {
					resp.Header.Set("Content-Type", querierapi.ContentTypeActiveSeriesFramed)
					resp.Body = io.NopCloser(bytes.NewReader(encodeFramedActiveSeries(t, series)))
				} else {
					body, err := json.Marshal(result{Data: series})
					require.NoError(t, err)
					resp.Header.Set("Content-Type", "application/json")
					resp.Body = io.NopCloser(bytes.NewReader(body))
				}
				return resp, nil
			})

			s := newShardActiveSeriesMiddleware(upstream, 0, true, mockLimits{maxShardedQueries: shardCount, totalShards: shardCount}, log.NewNopLogger())

			req := httptest.NewRequest("POST", "/active_series", strings.NewReader(`selector={__name__="metric"}`))
			req.Header.Add("Content-Type", "application/x-www-form-urlencoded")
			req = req.WithContext(user.InjectOrgID(t.Context(), "test"))

			resp, err := s.RoundTrip(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			require.Equal(t, http.StatusOK, resp.StatusCode)

			var res result
			require.NoError(t, json.NewDecoder(resp.Body).Decode(&res))
			require.ElementsMatch(t, expected, res.Data)

			// Assert after draining: sub-requests are dispatched lazily as the response streams.
			require.True(t, sawAcceptFramed.Load(), "expected upstream to receive Accept: framed header")
		})
	}
}

func Test_shardActiveSeriesMiddleware_framed_matches_json(t *testing.T) {
	const shardCount = 4

	shardSeries := make([][]labels.Labels, shardCount)
	for shard := 0; shard < shardCount; shard++ {
		for k := 0; k < 5; k++ {
			shardSeries[shard] = append(shardSeries[shard], labels.FromStrings(
				model.MetricNameLabel, fmt.Sprintf("metric_%d", shard),
				"instance", fmt.Sprintf("instance_%d", k),
				"job", "prometheus",
			))
		}
	}

	run := func(framed bool) []byte {
		upstream := RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			require.NoError(t, r.ParseForm())
			req, err := cardinality.DecodeActiveSeriesRequestFromValues(r.Form)
			require.NoError(t, err)
			shard, _, err := sharding.ShardFromMatchers(req.Matchers)
			require.NoError(t, err)
			require.NotNil(t, shard)
			series := shardSeries[shard.ShardIndex]

			resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}}
			if framed {
				resp.Header.Set("Content-Type", querierapi.ContentTypeActiveSeriesFramed)
				resp.Body = io.NopCloser(bytes.NewReader(encodeFramedActiveSeries(t, series)))
			} else {
				body, err := json.Marshal(result{Data: series})
				require.NoError(t, err)
				resp.Body = io.NopCloser(bytes.NewReader(body))
			}
			return resp, nil
		})

		s := newShardActiveSeriesMiddleware(upstream, 0, framed, mockLimits{maxShardedQueries: shardCount, totalShards: shardCount}, log.NewNopLogger())
		req := httptest.NewRequest("POST", "/active_series", strings.NewReader(`selector={__name__=~"metric.*"}`))
		req.Header.Add("Content-Type", "application/x-www-form-urlencoded")
		req = req.WithContext(user.InjectOrgID(t.Context(), "test"))
		resp, err := s.RoundTrip(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return body
	}

	// Series order across shards isn't deterministic, so compare the decoded sets.
	var jsonRes, framedRes result
	require.NoError(t, json.Unmarshal(run(false), &jsonRes))
	require.NoError(t, json.Unmarshal(run(true), &framedRes))
	require.ElementsMatch(t, jsonRes.Data, framedRes.Data)
}

func Test_shardActiveSeriesMiddleware_mergeResponse_contextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(fmt.Errorf("test ran to completion"))

	body, err := json.Marshal(&activeSeriesResponse{Data: []labels.Labels{
		// Make this large enough to ensure the whole response isn't buffered.
		labels.FromStrings("lbl1", strings.Repeat("a", os.Getpagesize())),
		labels.FromStrings("lbl2", "val2"),
		labels.FromStrings("lbl3", "val3"),
	}})
	require.NoError(t, err)

	responses := []*http.Response{
		{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body))},
		{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body))},
	}
	s := newShardActiveSeriesMiddleware(upstreamServingResponses(responses), 0, false, mockLimits{}, log.NewNopLogger()).(*shardActiveSeriesMiddleware)

	resp, err := s.mergeResponses(ctx, shardRequests(ctx, len(responses)), "")
	require.NoError(t, err)

	var buf bytes.Buffer
	_, err = io.CopyN(&buf, resp.Body, int64(os.Getpagesize()))
	require.NoError(t, err)

	cancelCause := "request canceled while streaming response"
	cancel(errors.New(cancelCause))

	_, err = io.Copy(&buf, resp.Body)
	require.NoError(t, err)
	assert.Contains(t, buf.String(), cancelCause)
}

func BenchmarkActiveSeriesMiddlewareMergeResponses(b *testing.B) {
	b.Run("encoding=none", func(b *testing.B) {
		benchmarkActiveSeriesMiddlewareMergeResponses(b, "", 1, false)
	})

	b.Run("encoding=snappy", func(b *testing.B) {
		benchmarkActiveSeriesMiddlewareMergeResponses(b, encodingTypeSnappyFramed, 1, false)
	})

	b.Run("seriesCount=1_000", func(b *testing.B) {
		benchmarkActiveSeriesMiddlewareMergeResponses(b, "", 1_000, false)
	})

	b.Run("seriesCount=10_000", func(b *testing.B) {
		benchmarkActiveSeriesMiddlewareMergeResponses(b, "", 10_000, false)
	})

	b.Run("format=framed/seriesCount=1_000", func(b *testing.B) {
		benchmarkActiveSeriesMiddlewareMergeResponses(b, "", 1_000, true)
	})

	b.Run("format=framed/seriesCount=10_000", func(b *testing.B) {
		benchmarkActiveSeriesMiddlewareMergeResponses(b, "", 10_000, true)
	})
}

type activeSeriesResponse struct {
	Data []labels.Labels `json:"data"`
}

func benchmarkActiveSeriesMiddlewareMergeResponses(b *testing.B, encoding string, numSeries int, framed bool) {

	bcs := []int{4, 16, 64, 128}

	for _, numResponses := range bcs {
		b.Run(fmt.Sprintf("num-responses-%d", numResponses), func(b *testing.B) {
			// Flatten every iteration's responses into one upstream so the timed
			// loop needs no per-iteration setup; each iteration consumes numResponses.
			allResponses := make([]*http.Response, 0, b.N*numResponses)
			benchRequests := make([][]*http.Request, b.N)

			for i := 0; i < b.N; i++ {
				for responseIdx := 0; responseIdx < numResponses; responseIdx++ {
					var apiResp activeSeriesResponse
					for seriesIdx := 0; seriesIdx < numSeries; seriesIdx++ {
						apiResp.Data = append(apiResp.Data, labels.FromStrings(
							"__name__", "m_"+fmt.Sprint(responseIdx),
							"job", "prometheus"+fmt.Sprint(responseIdx),
							"instance", "instance"+fmt.Sprint(responseIdx),
							"series", fmt.Sprintf("series_%d", seriesIdx),
						))
					}

					resp := &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{},
					}
					if framed {
						resp.Header.Set("Content-Type", querierapi.ContentTypeActiveSeriesFramed)
						resp.Body = io.NopCloser(bytes.NewReader(encodeFramedActiveSeriesBench(apiResp.Data)))
					} else {
						body, _ := json.Marshal(&apiResp)
						resp.Body = io.NopCloser(bytes.NewReader(body))
					}
					allResponses = append(allResponses, resp)
				}
				benchRequests[i] = shardRequests(context.Background(), numResponses)
			}

			s := newShardActiveSeriesMiddleware(upstreamServingResponses(allResponses), 0, framed, mockLimits{}, log.NewNopLogger()).(*shardActiveSeriesMiddleware)

			b.ResetTimer()
			b.ReportAllocs()

			for i := 0; i < b.N; i++ {
				resp, err := s.mergeResponses(context.Background(), benchRequests[i], encoding)
				require.NoError(b, err)

				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
		})
	}
}

func encodeFramedActiveSeriesBench(series []labels.Labels) []byte {
	var buf bytes.Buffer
	var lenBuf [binary.MaxVarintLen64]byte
	for i := range series {
		obj, _ := series[i].MarshalJSON()
		n := binary.PutUvarint(lenBuf[:], uint64(len(obj)))
		buf.Write(lenBuf[:n])
		buf.Write(obj)
	}
	return buf.Bytes()
}

// requestedShard returns nil when the request has no shard selector.
// It returns an error and does not fail the test, because upstream stubs run on
// the shard goroutines, where t.FailNow must not be called.
func requestedShard(r *http.Request) (*sharding.ShardSelector, error) {
	if err := r.ParseForm(); err != nil {
		return nil, err
	}
	req, err := cardinality.DecodeActiveSeriesRequestFromValues(r.Form)
	if err != nil {
		return nil, err
	}
	shard, _, err := sharding.ShardFromMatchers(req.Matchers)
	return shard, err
}

type result struct {
	Data   []labels.Labels `json:"data"`
	Status string          `json:"status,omitempty"`
	Error  string          `json:"error,omitempty"`
}

// upstreamServingResponses returns a RoundTripper that hands out the given
// responses, one per request in arbitrary order, letting mergeResponses tests
// drive the merge from pre-built shard responses.
func upstreamServingResponses(responses []*http.Response) http.RoundTripper {
	var idx atomic.Int64
	return RoundTripFunc(func(*http.Request) (*http.Response, error) {
		return responses[idx.Inc()-1], nil
	})
}

func shardRequests(ctx context.Context, n int) []*http.Request {
	reqs := make([]*http.Request, n)
	for i := range reqs {
		reqs[i], _ = http.NewRequestWithContext(ctx, http.MethodGet, "/", http.NoBody)
	}
	return reqs
}
