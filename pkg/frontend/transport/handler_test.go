// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/frontend/transport/handler_test.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package transport

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/gogo/protobuf/proto"
	"github.com/golang/snappy"
	"github.com/grafana/dskit/concurrency"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/httpgrpc"
	dskitlog "github.com/grafana/dskit/log"
	"github.com/grafana/dskit/middleware"
	"github.com/grafana/dskit/test"
	"github.com/grafana/dskit/user"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/prompb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	mimirapi "github.com/grafana/mimir/pkg/api"
	apierror "github.com/grafana/mimir/pkg/api/error"
	"github.com/grafana/mimir/pkg/frontend/querymiddleware/querydetails"
	"github.com/grafana/mimir/pkg/querier/api"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/util/activitytracker"
	"github.com/grafana/mimir/pkg/util/promqlext"
	"github.com/grafana/mimir/pkg/util/retryafter"
	"github.com/grafana/mimir/pkg/util/rootqueryid"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestWriteError(t *testing.T) {
	for _, test := range []struct {
		status int
		err    error
	}{
		{http.StatusInternalServerError, errors.New("unknown")},
		{http.StatusGatewayTimeout, context.DeadlineExceeded},
		{http.StatusGatewayTimeout, errors.Wrap(context.DeadlineExceeded, "an error occurred")},
		{StatusClientClosedRequest, context.Canceled},
		{StatusClientClosedRequest, errors.Wrap(context.Canceled, "an error occurred")},
		{http.StatusBadRequest, httpgrpc.Errorf(http.StatusBadRequest, "")},
		{http.StatusBadRequest, errors.Wrap(httpgrpc.Errorf(http.StatusBadRequest, ""), "an error occurred")},
		{http.StatusBadRequest, apierror.New(apierror.TypeBadData, "")},
		{http.StatusBadRequest, errors.Wrap(apierror.New(apierror.TypeBadData, "invalid request"), "an error occurred")},
		{http.StatusNotFound, apierror.New(apierror.TypeNotFound, "")},
		{http.StatusNotFound, errors.Wrap(apierror.New(apierror.TypeNotFound, "invalid request"), "an error occurred")},
	} {
		t.Run(test.err.Error(), func(t *testing.T) {
			w := httptest.NewRecorder()
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			require.Equal(t, test.status, writeError(w, r, test.err, retryafter.Config{}))
			require.Equal(t, test.status, w.Result().StatusCode)
		})
	}
}

func TestWriteError_RetryAfterHeader(t *testing.T) {
	// MinBackoff is equal to MaxBackoff, so the backoff value has no jitter.
	retryCfg := retryafter.Config{Enabled: true, MinBackoff: 3 * time.Second, MaxBackoff: 3 * time.Second}

	for _, test := range []struct {
		name               string
		err                error
		retryCfg           retryafter.Config
		expectedRetryAfter string
	}{
		{
			name:               "429 marked for retry with header enabled sets Retry-After",
			err:                apierror.New(apierror.TypeTooManyRequests, "too many requests").WithRetryAfterFromConfig(),
			retryCfg:           retryCfg,
			expectedRetryAfter: "3",
		},
		{
			name:               "429 marked for retry with header disabled omits Retry-After",
			err:                apierror.New(apierror.TypeTooManyRequests, "too many requests").WithRetryAfterFromConfig(),
			retryCfg:           retryafter.Config{},
			expectedRetryAfter: "",
		},
		{
			name:               "429 marked with an exact wait with header disabled omits Retry-After",
			err:                apierror.New(apierror.TypeTooManyRequests, "query limited").WithRetryAfter(90 * time.Second),
			retryCfg:           retryafter.Config{},
			expectedRetryAfter: "",
		},
		{
			name:               "429 marked with an exact wait sets Retry-After to that wait rounded up",
			err:                apierror.New(apierror.TypeTooManyRequests, "query limited").WithRetryAfter(90*time.Second + 500*time.Millisecond),
			retryCfg:           retryCfg,
			expectedRetryAfter: "91",
		},
		{
			name:               "429 marked with a sub-second wait sets Retry-After to 1",
			err:                apierror.New(apierror.TypeTooManyRequests, "query limited").WithRetryAfter(400 * time.Millisecond),
			retryCfg:           retryCfg,
			expectedRetryAfter: "1",
		},
		{
			name:               "429 not marked for retry with header enabled omits Retry-After",
			err:                apierror.New(apierror.TypeTooManyRequests, "too many requests"),
			retryCfg:           retryCfg,
			expectedRetryAfter: "",
		},
		{
			name:               "503 not marked for retry with header enabled omits Retry-After",
			err:                apierror.New(apierror.TypeUnavailable, "unavailable"),
			retryCfg:           retryCfg,
			expectedRetryAfter: "",
		},
		{
			name:               "unknown error (500) with header enabled omits Retry-After",
			err:                errors.New("unknown"),
			retryCfg:           retryCfg,
			expectedRetryAfter: "",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			// The exact wait does not depend on the retry attempt.
			r.Header.Set("Retry-Attempt", "3")
			writeError(w, r, test.err, test.retryCfg)

			require.Equal(t, test.expectedRetryAfter, w.Result().Header.Get("Retry-After"))
		})
	}
}

func withRetryTarget(cfg retryafter.Config, enabled bool) retryafter.Config {
	cfg.RetryTargetHeaderEnabled = enabled
	return cfg
}

func TestWriteError_RetryTargetHeader(t *testing.T) {
	const rootQueryID = "5d2b1f0a-6a40-4c7e-9a64-1f2f0f0f0f0f"

	retryCfg := retryafter.Config{Enabled: true, MinBackoff: 3 * time.Second, MaxBackoff: 3 * time.Second}
	tooManyRequests := apierror.New(apierror.TypeTooManyRequests, "too many requests")
	withTarget := tooManyRequests.WithRetryTarget(apierror.RetryTargetZone)
	withHintAndTarget := tooManyRequests.WithRetryAfterFromConfig().WithRetryTarget(apierror.RetryTargetZone)

	for _, test := range []struct {
		name               string
		err                error
		retryCfg           retryafter.Config
		retryTargetEnabled bool
		noRootQueryID      bool
		expectedTarget     string
		expectedRejectedID string
		expectedRetryAfter string
		expectedStatusCode int
	}{
		{
			name:               "429 with a target and the feature on sets both headers",
			err:                withTarget,
			retryTargetEnabled: true,
			expectedTarget:     "zone",
			expectedRejectedID: rootQueryID,
			expectedStatusCode: http.StatusTooManyRequests,
		},
		{
			name:               "429 with a target and the feature off sets no header",
			err:                withTarget,
			expectedStatusCode: http.StatusTooManyRequests,
		},
		{
			name:               "429 from WithRetryAfter without a target sets no header",
			err:                tooManyRequests.WithRetryAfter(time.Minute),
			retryCfg:           retryCfg,
			retryTargetEnabled: true,
			expectedRetryAfter: "60",
			expectedStatusCode: http.StatusTooManyRequests,
		},
		{
			name:               "wrapped 429 with a target sets both headers",
			err:                errors.Wrap(withTarget, "an error occurred"),
			retryTargetEnabled: true,
			expectedTarget:     "zone",
			expectedRejectedID: rootQueryID,
			expectedStatusCode: http.StatusTooManyRequests,
		},
		{
			name:               "context.Canceled that wraps an error with a target sets no header",
			err:                fmt.Errorf("%w: %w", context.Canceled, withTarget),
			retryTargetEnabled: true,
			expectedStatusCode: StatusClientClosedRequest,
		},
		{
			name:               "context.DeadlineExceeded that wraps an error with a target sets no header",
			err:                fmt.Errorf("%w: %w", context.DeadlineExceeded, withTarget),
			retryTargetEnabled: true,
			expectedStatusCode: http.StatusGatewayTimeout,
		},
		{
			name:               "target and Retry-After both on, both are set",
			err:                withHintAndTarget,
			retryCfg:           retryCfg,
			retryTargetEnabled: true,
			expectedTarget:     "zone",
			expectedRejectedID: rootQueryID,
			expectedRetryAfter: "3",
			expectedStatusCode: http.StatusTooManyRequests,
		},
		{
			name:               "only Retry-After on, the target headers are omitted",
			err:                withHintAndTarget,
			retryCfg:           retryCfg,
			expectedRetryAfter: "3",
			expectedStatusCode: http.StatusTooManyRequests,
		},
		{
			name:               "only the target on, Retry-After is omitted",
			err:                withHintAndTarget,
			retryTargetEnabled: true,
			expectedTarget:     "zone",
			expectedRejectedID: rootQueryID,
			expectedStatusCode: http.StatusTooManyRequests,
		},
		{
			name:               "a context without a root query ID omits the ID header",
			err:                withTarget,
			retryTargetEnabled: true,
			noRootQueryID:      true,
			expectedTarget:     "zone",
			expectedStatusCode: http.StatusTooManyRequests,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			if !test.noRootQueryID {
				r = r.WithContext(rootqueryid.ContextWithID(r.Context(), rootQueryID))
			}

			status := writeError(w, r, test.err, withRetryTarget(test.retryCfg, test.retryTargetEnabled))

			require.Equal(t, test.expectedStatusCode, status)
			header := w.Result().Header
			require.Equal(t, test.expectedStatusCode, w.Result().StatusCode)
			require.Equal(t, test.expectedTarget, header.Get(retryTargetHeaderName))
			require.Equal(t, test.expectedRejectedID, header.Get(rejectedQueryIDHeaderName))
			require.Equal(t, test.expectedRetryAfter, header.Get("Retry-After"))
		})
	}
}

func TestHandler_RetryTargetHeader(t *testing.T) {
	const previousID = "previous-id"

	jsonTooManyRequests := func() *http.Response {
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"status":"error","errorType":"too_many_requests","error":"limit reached"}`)),
		}
	}
	rawTooManyRequests := func() *http.Response {
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Body:       io.NopCloser(strings.NewReader("too many outstanding requests")),
		}
	}

	for _, tt := range []struct {
		name               string
		retryTargetEnabled bool
		downstreamResponse func() *http.Response
		downstreamErr      error
		expectedStatusCode int
		expectHeaders      bool
		expectedRetryAfter string
		expectedBody       string
	}{
		{
			name:               "APIError with a target",
			retryTargetEnabled: true,
			downstreamErr:      apierror.New(apierror.TypeTooManyRequests, "too many requests").WithRetryAfterFromConfig().WithRetryTarget(apierror.RetryTargetZone),
			expectedStatusCode: http.StatusTooManyRequests,
			expectHeaders:      true,
			expectedRetryAfter: "3",
		},
		{
			name:               "raw 429 with no Content-Type",
			retryTargetEnabled: true,
			downstreamResponse: rawTooManyRequests,
			expectedStatusCode: http.StatusTooManyRequests,
			expectHeaders:      true,
			expectedRetryAfter: "3",
			expectedBody:       "too many outstanding requests",
		},
		{
			name:               "APIError with a target and the flag off",
			downstreamErr:      apierror.New(apierror.TypeTooManyRequests, "too many requests").WithRetryTarget(apierror.RetryTargetZone),
			expectedStatusCode: http.StatusTooManyRequests,
		},
		{
			name:               "raw 429 with no Content-Type and the flag off",
			downstreamResponse: rawTooManyRequests,
			expectedStatusCode: http.StatusTooManyRequests,
			expectedRetryAfter: "3",
			expectedBody:       "too many outstanding requests",
		},
		{
			name:               "raw JSON 429",
			retryTargetEnabled: true,
			downstreamResponse: jsonTooManyRequests,
			expectedStatusCode: http.StatusTooManyRequests,
			expectedBody:       `{"status":"error","errorType":"too_many_requests","error":"limit reached"}`,
		},
		{
			name:               "raw 503 with no Content-Type",
			retryTargetEnabled: true,
			downstreamResponse: func() *http.Response {
				return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader("unavailable"))}
			},
			expectedStatusCode: http.StatusServiceUnavailable,
			expectedBody:       "unavailable",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			roundTripper := roundTripperFunc(func(*http.Request) (*http.Response, error) {
				if tt.downstreamResponse != nil {
					return tt.downstreamResponse(), nil
				}
				return nil, tt.downstreamErr
			})

			logger := &testLogger{}
			handler := NewHandler(HandlerConfig{
				QueryStatsEnabled:      true,
				RetryAfterHeader:       retryafter.Config{Enabled: true, MinBackoff: 3 * time.Second, MaxBackoff: 3 * time.Second, RetryTargetHeaderEnabled: tt.retryTargetEnabled},
				LogQueryRequestHeaders: flagext.StringSliceCSV{rejectedQueryIDHeaderName},
			}, roundTripper, logger, prometheus.NewPedanticRegistry())

			req := httptest.NewRequest(http.MethodGet, "/api/v1/query?query=some_metric&time=42", nil)
			req.Header.Set(rejectedQueryIDHeaderName, previousID)
			req = req.WithContext(user.InjectOrgID(req.Context(), "12345"))
			resp := httptest.NewRecorder()

			handler.ServeHTTP(resp, req)

			require.Equal(t, tt.expectedStatusCode, resp.Code)
			// The feature never changes the Retry-After value or the body.
			require.Equal(t, tt.expectedRetryAfter, resp.Header().Get("Retry-After"))
			if tt.expectedBody != "" {
				require.Equal(t, tt.expectedBody, resp.Body.String())
			}
			require.Len(t, logger.logMessages, 1)
			msg := logger.logMessages[0]
			require.Equal(t, "query stats", msg["msg"])

			// The incoming ID is only logged. It never becomes this attempt's ID.
			require.Equal(t, previousID, msg["header_x_mimir_rejected_query_id"])
			require.NotEmpty(t, msg["root_query_id"])
			require.NotEqual(t, previousID, msg["root_query_id"])

			headers := resp.Result().Header
			if tt.expectHeaders {
				require.Equal(t, "zone", headers.Get(retryTargetHeaderName))
				require.Equal(t, msg["root_query_id"], headers.Get(rejectedQueryIDHeaderName))
			} else {
				require.NotContains(t, headers, retryTargetHeaderName)
				require.NotContains(t, headers, http.CanonicalHeaderKey(rejectedQueryIDHeaderName))
			}
		})
	}
}

func TestHandler_ServeHTTP(t *testing.T) {
	const testRouteName = "the_test_route"

	makeSuccessfulDownstreamResponse := func() *http.Response {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader("{}")),
		}
	}

	// Attempt 5 gives 16s with 50% jitter.
	// Attempt 1 gives 1s.
	assertRetryAfterForAttempt5 := func(t *testing.T, headers http.Header) {
		seconds, err := strconv.Atoi(headers.Get("Retry-After"))
		require.NoError(t, err)
		assert.GreaterOrEqual(t, seconds, 8)
		assert.LessOrEqual(t, seconds, 24)
	}

	for _, tt := range []struct {
		name                            string
		cfg                             HandlerConfig
		request                         func() *http.Request
		downstreamResponse              *http.Response
		downstreamErr                   error
		expectedStatusCode              int
		expectedParams                  url.Values
		expectedMetrics                 int
		expectedActivity                string
		expectedReadConsistencyLevel    string
		expectedReadConsistencyMaxDelay time.Duration
		assertHeaders                   func(t *testing.T, headers http.Header)
	}{
		{
			name: "handler with stats enabled, POST request with params",
			cfg:  HandlerConfig{QueryStatsEnabled: true, MaxBodySize: 1024},
			request: func() *http.Request {
				form := url.Values{
					"query":          []string{"some_metric"},
					"time":           []string{"42"},
					"lookback_delta": []string{"600"},
				}
				r := httptest.NewRequest("POST", "/api/v1/query", strings.NewReader(form.Encode()))
				r.Header.Add("Content-Type", "application/x-www-form-urlencoded")
				r.Header.Add("User-Agent", "test-user-agent")
				return r
			},
			downstreamResponse: makeSuccessfulDownstreamResponse(),
			expectedStatusCode: 200,
			expectedParams: url.Values{
				"query":          []string{"some_metric"},
				"time":           []string{"42"},
				"lookback_delta": []string{"600"},
			},
			expectedMetrics:              8,
			expectedActivity:             "user:12345 UA:test-user-agent req:POST /api/v1/query lookback_delta=600&query=some_metric&time=42",
			expectedReadConsistencyLevel: "",
		},
		{
			name: "handler with stats enabled, GET request with params",
			cfg:  HandlerConfig{QueryStatsEnabled: true},
			request: func() *http.Request {
				r := httptest.NewRequest("GET", "/api/v1/query?query=some_metric&time=42&lookback_delta=600", nil)
				r.Header.Add("User-Agent", "test-user-agent")
				return r
			},
			downstreamResponse: makeSuccessfulDownstreamResponse(),
			expectedStatusCode: 200,
			expectedParams: url.Values{
				"query":          []string{"some_metric"},
				"time":           []string{"42"},
				"lookback_delta": []string{"600"},
			},
			expectedMetrics:              8,
			expectedActivity:             "user:12345 UA:test-user-agent req:GET /api/v1/query lookback_delta=600&query=some_metric&time=42",
			expectedReadConsistencyLevel: "",
		},
		{
			name: "handler with stats enabled, GET request with params and read consistency level specified",
			cfg:  HandlerConfig{QueryStatsEnabled: true},
			request: func() *http.Request {
				r := httptest.NewRequest("GET", "/api/v1/query?query=some_metric&time=42", nil)
				r.Header.Add("User-Agent", "test-user-agent")
				return r.WithContext(api.ContextWithReadConsistencyLevel(context.Background(), api.ReadConsistencyStrong))
			},
			downstreamResponse: makeSuccessfulDownstreamResponse(),
			expectedStatusCode: 200,
			expectedParams: url.Values{
				"query": []string{"some_metric"},
				"time":  []string{"42"},
			},
			expectedMetrics:              8,
			expectedActivity:             "user:12345 UA:test-user-agent req:GET /api/v1/query query=some_metric&time=42",
			expectedReadConsistencyLevel: api.ReadConsistencyStrong,
		},
		{
			name: "handler with stats enabled, GET request with params and read consistency level and max delay specified",
			cfg:  HandlerConfig{QueryStatsEnabled: true},
			request: func() *http.Request {
				r := httptest.NewRequest("GET", "/api/v1/query?query=some_metric&time=42", nil)
				r.Header.Add("User-Agent", "test-user-agent")
				return r.WithContext(
					api.ContextWithReadConsistencyMaxDelay(
						api.ContextWithReadConsistencyLevel(context.Background(), api.ReadConsistencyEventual),
						time.Minute),
				)
			},
			downstreamResponse: makeSuccessfulDownstreamResponse(),
			expectedStatusCode: 200,
			expectedParams: url.Values{
				"query": []string{"some_metric"},
				"time":  []string{"42"},
			},
			expectedMetrics:                 8,
			expectedActivity:                "user:12345 UA:test-user-agent req:GET /api/v1/query query=some_metric&time=42",
			expectedReadConsistencyLevel:    api.ReadConsistencyEventual,
			expectedReadConsistencyMaxDelay: time.Minute,
		},
		{
			name: "handler with stats enabled, GET request without params",
			cfg:  HandlerConfig{QueryStatsEnabled: true},
			request: func() *http.Request {
				r := httptest.NewRequest("GET", "/api/v1/query", nil)
				r.Header.Add("User-Agent", "test-user-agent")
				return r
			},
			downstreamResponse:           makeSuccessfulDownstreamResponse(),
			expectedStatusCode:           200,
			expectedParams:               url.Values{},
			expectedMetrics:              8,
			expectedActivity:             "user:12345 UA:test-user-agent req:GET /api/v1/query (no params)",
			expectedReadConsistencyLevel: "",
		},
		{
			name: "handler with stats disabled, GET request with params",
			cfg:  HandlerConfig{QueryStatsEnabled: false},
			request: func() *http.Request {
				r := httptest.NewRequest("GET", "/api/v1/query?query=some_metric&time=42", nil)
				r.Header.Add("User-Agent", "test-user-agent")
				return r
			},
			downstreamResponse: makeSuccessfulDownstreamResponse(),
			expectedStatusCode: 200,
			expectedParams: url.Values{
				"query": []string{"some_metric"},
				"time":  []string{"42"},
			},
			expectedMetrics:              0,
			expectedActivity:             "user:12345 UA:test-user-agent req:GET /api/v1/query query=some_metric&time=42",
			expectedReadConsistencyLevel: "",
		},
		{
			name: "handler with stats enabled, serving remote read query with snappy compression",
			cfg:  HandlerConfig{QueryStatsEnabled: true, MaxBodySize: 1024},
			request: func() *http.Request {
				r := httptest.NewRequest("GET", "/api/v1/read", nil)
				r.Header.Add("User-Agent", "test-user-agent")
				r.Header.Add("Content-Type", "application/x-protobuf")
				remoteReadRequest := &prompb.ReadRequest{
					Queries: []*prompb.Query{
						{
							Matchers: []*prompb.LabelMatcher{
								{Name: "__name__", Type: prompb.LabelMatcher_EQ, Value: "some_metric"},
								{Name: "foo", Type: prompb.LabelMatcher_RE, Value: ".*bar.*"},
							},
							StartTimestampMs: 0,
							EndTimestampMs:   42,
						},
						{
							Matchers: []*prompb.LabelMatcher{
								{Name: "__name__", Type: prompb.LabelMatcher_EQ, Value: "up"},
							},
							StartTimestampMs: 10,
							EndTimestampMs:   20,
							Hints: &prompb.ReadHints{
								StepMs: 1000,
							},
						},
					},
				}
				data, _ := proto.Marshal(remoteReadRequest) // Ignore error, if this fails, the test will fail.
				r.Header.Add("Content-Encoding", "snappy")
				compressed := snappy.Encode(nil, data)
				r.Body = io.NopCloser(bytes.NewReader(compressed))
				return r
			},
			downstreamResponse: makeSuccessfulDownstreamResponse(),
			expectedActivity:   "user:12345 UA:test-user-agent req:GET /api/v1/read end_0=42&end_1=20&hints_1=%7B%22step_ms%22%3A1000%7D&matchers_0=%7B__name__%3D%22some_metric%22%2Cfoo%3D~%22.%2Abar.%2A%22%7D&matchers_1=%7B__name__%3D%22up%22%7D&start_0=0&start_1=10",
			expectedMetrics:    8,
			expectedStatusCode: 200,
			expectedParams: url.Values{
				"matchers_0": []string{"{__name__=\"some_metric\",foo=~\".*bar.*\"}"},
				"start_0":    []string{"0"},
				"end_0":      []string{"42"},
				"matchers_1": []string{"{__name__=\"up\"}"},
				"start_1":    []string{"10"},
				"end_1":      []string{"20"},
				"hints_1":    []string{"{\"step_ms\":1000}"},
			},
		},
		{
			name: "downstream returns an apierror with 4xx status code",
			cfg:  HandlerConfig{QueryStatsEnabled: true},
			request: func() *http.Request {
				return httptest.NewRequest("GET", "/api/v1/query?query=some_metric&time=42", nil)
			},
			downstreamErr:      apierror.New(apierror.TypeBadData, "invalid request"),
			expectedStatusCode: 400,
			expectedParams: url.Values{
				"query": []string{"some_metric"},
				"time":  []string{"42"},
			},
			expectedMetrics:              8,
			expectedActivity:             "user:12345 UA: req:GET /api/v1/query query=some_metric&time=42",
			expectedReadConsistencyLevel: "",
		},
		{
			name: "downstream returns a gRPC error with 4xx status code",
			cfg:  HandlerConfig{QueryStatsEnabled: true},
			request: func() *http.Request {
				return httptest.NewRequest("GET", "/api/v1/query?query=some_metric&time=42", nil)
			},
			downstreamErr:      httpgrpc.Errorf(http.StatusBadRequest, "invalid request"),
			expectedStatusCode: 400,
			expectedParams: url.Values{
				"query": []string{"some_metric"},
				"time":  []string{"42"},
			},
			expectedMetrics:              8,
			expectedActivity:             "user:12345 UA: req:GET /api/v1/query query=some_metric&time=42",
			expectedReadConsistencyLevel: "",
		},
		{
			name: "downstream returns a generic error",
			cfg:  HandlerConfig{QueryStatsEnabled: true},
			request: func() *http.Request {
				return httptest.NewRequest("GET", "/api/v1/query?query=some_metric&time=42", nil)
			},
			downstreamErr:      errors.New("something unexpected happened"),
			expectedStatusCode: 500,
			expectedParams: url.Values{
				"query": []string{"some_metric"},
				"time":  []string{"42"},
			},
			expectedMetrics:              8,
			expectedActivity:             "user:12345 UA: req:GET /api/v1/query query=some_metric&time=42",
			expectedReadConsistencyLevel: "",
		},
		{
			name: "downstream returns a too-many-requests apierror marked for retry, Retry-After header grows with the Retry-Attempt header",
			cfg: HandlerConfig{
				QueryStatsEnabled: true,
				RetryAfterHeader:  retryafter.Config{Enabled: true, MinBackoff: time.Second, MaxBackoff: 100 * time.Second},
			},
			request: func() *http.Request {
				req := httptest.NewRequest("GET", "/api/v1/query?query=some_metric&time=42", nil)
				req.Header.Set("Retry-Attempt", "5")
				return req
			},
			downstreamErr:      apierror.New(apierror.TypeTooManyRequests, "too many requests").WithRetryAfterFromConfig(),
			expectedStatusCode: 429,
			expectedParams: url.Values{
				"query": []string{"some_metric"},
				"time":  []string{"42"},
			},
			expectedMetrics:              8,
			expectedActivity:             "user:12345 UA: req:GET /api/v1/query query=some_metric&time=42",
			expectedReadConsistencyLevel: "",
			assertHeaders:                assertRetryAfterForAttempt5,
		},
		{
			// This exercises the success-path branch of ServeHTTP.
			// The mock RoundTripper returns the query-scheduler queue-full case as a successful
			// *http.Response with a 429 status code.
			// In production, a request on a path that the query middlewares pass through gets this
			// raw response.
			// For /api/v1/query, the codec makes the 429 into an APIError.
			// That error goes through writeError.
			name: "downstream returns a successful response with a 429 status code, Retry-After header grows with the Retry-Attempt header",
			cfg: HandlerConfig{
				QueryStatsEnabled: true,
				RetryAfterHeader:  retryafter.Config{Enabled: true, MinBackoff: time.Second, MaxBackoff: 100 * time.Second},
			},
			request: func() *http.Request {
				req := httptest.NewRequest("GET", "/api/v1/query?query=some_metric&time=42", nil)
				req.Header.Set("Retry-Attempt", "5")
				return req
			},
			downstreamResponse: &http.Response{
				StatusCode: http.StatusTooManyRequests,
				Body:       io.NopCloser(strings.NewReader("too many outstanding requests")),
			},
			expectedStatusCode: 429,
			expectedParams: url.Values{
				"query": []string{"some_metric"},
				"time":  []string{"42"},
			},
			expectedMetrics:              8,
			expectedActivity:             "user:12345 UA: req:GET /api/v1/query query=some_metric&time=42",
			expectedReadConsistencyLevel: "",
			assertHeaders:                assertRetryAfterForAttempt5,
		},
		{
			name: "downstream returns a successful response with a 429 status code and the header disabled, no Retry-After header",
			cfg: HandlerConfig{
				QueryStatsEnabled: true,
				RetryAfterHeader:  retryafter.Config{Enabled: false, MinBackoff: time.Second, MaxBackoff: 100 * time.Second},
			},
			request: func() *http.Request {
				return httptest.NewRequest("GET", "/api/v1/query?query=some_metric&time=42", nil)
			},
			downstreamResponse: &http.Response{
				StatusCode: http.StatusTooManyRequests,
				Body:       io.NopCloser(strings.NewReader("too many outstanding requests")),
			},
			expectedStatusCode: 429,
			expectedParams: url.Values{
				"query": []string{"some_metric"},
				"time":  []string{"42"},
			},
			expectedMetrics:              8,
			expectedActivity:             "user:12345 UA: req:GET /api/v1/query query=some_metric&time=42",
			expectedReadConsistencyLevel: "",
			assertHeaders: func(t *testing.T, headers http.Header) {
				assert.Empty(t, headers.Get("Retry-After"))
			},
		},
		{
			name: "downstream returns a successful response with a JSON 429, no Retry-After header",
			cfg: HandlerConfig{
				QueryStatsEnabled: true,
				RetryAfterHeader:  retryafter.Config{Enabled: true, MinBackoff: 3 * time.Second, MaxBackoff: 8 * time.Second},
			},
			request: func() *http.Request {
				return httptest.NewRequest("GET", "/api/v1/query?query=some_metric&time=42", nil)
			},
			downstreamResponse: &http.Response{
				StatusCode: http.StatusTooManyRequests,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"status":"error","errorType":"too_many_requests","error":"limit reached"}`)),
			},
			expectedStatusCode: 429,
			expectedParams: url.Values{
				"query": []string{"some_metric"},
				"time":  []string{"42"},
			},
			expectedMetrics:              8,
			expectedActivity:             "user:12345 UA: req:GET /api/v1/query query=some_metric&time=42",
			expectedReadConsistencyLevel: "",
			assertHeaders: func(t *testing.T, headers http.Header) {
				assert.Empty(t, headers.Get("Retry-After"))
			},
		},
		{
			name: "downstream returns a successful response with a 503 status code, no Retry-After header",
			cfg: HandlerConfig{
				QueryStatsEnabled: true,
				RetryAfterHeader:  retryafter.Config{Enabled: true, MinBackoff: 3 * time.Second, MaxBackoff: 8 * time.Second},
			},
			request: func() *http.Request {
				return httptest.NewRequest("GET", "/api/v1/query?query=some_metric&time=42", nil)
			},
			downstreamResponse: &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Body:       io.NopCloser(strings.NewReader("unavailable")),
			},
			expectedStatusCode: 503,
			expectedParams: url.Values{
				"query": []string{"some_metric"},
				"time":  []string{"42"},
			},
			expectedMetrics:              8,
			expectedActivity:             "user:12345 UA: req:GET /api/v1/query query=some_metric&time=42",
			expectedReadConsistencyLevel: "",
			assertHeaders: func(t *testing.T, headers http.Header) {
				assert.Empty(t, headers.Get("Retry-After"))
			},
		},
		{
			name: "downstream returns a successful response with a 400 status code, no Retry-After header",
			cfg: HandlerConfig{
				QueryStatsEnabled: true,
				RetryAfterHeader:  retryafter.Config{Enabled: true, MinBackoff: 3 * time.Second, MaxBackoff: 8 * time.Second},
			},
			request: func() *http.Request {
				return httptest.NewRequest("GET", "/api/v1/query?query=some_metric&time=42", nil)
			},
			downstreamResponse: &http.Response{
				StatusCode: http.StatusBadRequest,
				Body:       io.NopCloser(strings.NewReader("bad request")),
			},
			expectedStatusCode: 400,
			expectedParams: url.Values{
				"query": []string{"some_metric"},
				"time":  []string{"42"},
			},
			expectedMetrics:              8,
			expectedActivity:             "user:12345 UA: req:GET /api/v1/query query=some_metric&time=42",
			expectedReadConsistencyLevel: "",
			assertHeaders: func(t *testing.T, headers http.Header) {
				assert.Empty(t, headers.Get("Retry-After"))
			},
		},
		{
			name: "handler with stats enabled, check ServiceTimingHeader",
			cfg:  HandlerConfig{QueryStatsEnabled: true, MaxBodySize: 1024},
			request: func() *http.Request {
				req := httptest.NewRequest(http.MethodPost, "/api/v1/query", strings.NewReader("query=some_metric&time=42"))
				req.Header.Add("Content-Type", "application/x-www-form-urlencoded")
				return req
			},
			downstreamResponse: makeSuccessfulDownstreamResponse(),
			expectedStatusCode: 200,
			expectedParams: url.Values{
				"query": []string{"some_metric"},
				"time":  []string{"42"},
			},
			expectedMetrics:              8,
			expectedActivity:             "user:12345 UA: req:POST /api/v1/query query=some_metric&time=42",
			expectedReadConsistencyLevel: "",
			assertHeaders: func(t *testing.T, headers http.Header) {
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "querier_wall_time;dur=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "response_time;dur=")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "bytes_processed;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "samples_processed;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "equivalent_samples_read;val=0")
				assert.NotContains(t, headers.Get(ServiceTimingHeaderName), "physical_samples_read")
				// root_query_id belongs to the opt-in response stats set only.
				assert.NotContains(t, headers.Get(ServiceTimingHeaderName), "root_query_id")
			},
		},
		{
			name: "handler with QueryStatsEnabled and X-Mimir-Response-Query-Stats in true, check ServiceTimingHeader",
			cfg:  HandlerConfig{QueryStatsEnabled: true, MaxBodySize: 1024},
			request: func() *http.Request {
				req := httptest.NewRequest(http.MethodPost, "/api/v1/query", strings.NewReader("query=some_metric&time=42"))
				req.Header.Add("Content-Type", "application/x-www-form-urlencoded")
				req.Header.Add(responseQueryStatsHeaderName, strconv.FormatBool(true))
				return req
			},
			downstreamResponse: makeSuccessfulDownstreamResponse(),
			expectedStatusCode: 200,
			expectedParams: url.Values{
				"query": []string{"some_metric"},
				"time":  []string{"42"},
			},
			expectedMetrics:              8,
			expectedActivity:             "user:12345 UA: req:POST /api/v1/query query=some_metric&time=42",
			expectedReadConsistencyLevel: "",
			assertHeaders: func(t *testing.T, headers http.Header) {
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "querier_wall_time;dur=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "response_time;dur=")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "bytes_processed;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "samples_processed;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "encode_time_seconds;dur=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "estimated_series_count;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "fetched_chunk_bytes;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "fetched_chunks_count;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "fetched_index_bytes;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "fetched_series_count;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "query_wall_time_seconds;dur=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "queue_time_seconds;dur=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "response_size_bytes;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "response_time;dur=")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "results_cache_hit_bytes;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "results_cache_miss_bytes;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "sharded_queries;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "split_queries;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "remote_execution_request_count;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "equivalent_samples_read;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "physical_samples_read;val=0")
				assert.Regexp(t, `root_query_id;val=[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`, headers.Get(ServiceTimingHeaderName))
			},
		},
		{
			name: "handler with X-Mimir-Response-Query-Stats in true, check ServiceTimingHeader",
			cfg:  HandlerConfig{QueryStatsEnabled: false, MaxBodySize: 1024},
			request: func() *http.Request {
				req := httptest.NewRequest(http.MethodPost, "/api/v1/query", strings.NewReader("query=some_metric&time=42"))
				req.Header.Add("Content-Type", "application/x-www-form-urlencoded")
				req.Header.Add(responseQueryStatsHeaderName, strconv.FormatBool(true))
				return req
			},
			downstreamResponse: makeSuccessfulDownstreamResponse(),
			expectedStatusCode: 200,
			expectedParams: url.Values{
				"query": []string{"some_metric"},
				"time":  []string{"42"},
			},
			expectedMetrics:              0,
			expectedActivity:             "user:12345 UA: req:POST /api/v1/query query=some_metric&time=42",
			expectedReadConsistencyLevel: "",
			assertHeaders: func(t *testing.T, headers http.Header) {
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "encode_time_seconds;dur=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "estimated_series_count;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "fetched_chunk_bytes;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "fetched_chunks_count;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "fetched_index_bytes;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "fetched_series_count;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "query_wall_time_seconds;dur=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "queue_time_seconds;dur=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "response_size_bytes;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "response_time;dur=")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "results_cache_hit_bytes;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "results_cache_miss_bytes;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "sharded_queries;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "split_queries;val=0")
				assert.Contains(t, headers.Get(ServiceTimingHeaderName), "remote_execution_request_count;val=0")
				assert.Regexp(t, `root_query_id;val=[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`, headers.Get(ServiceTimingHeaderName))
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			activityFile := filepath.Join(t.TempDir(), "activity-tracker")

			roundTripper := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				activities, err := activitytracker.LoadUnfinishedEntries(activityFile)
				assert.NoError(t, err)
				assert.Len(t, activities, 1)
				assert.Equal(t, tt.expectedActivity, activities[0].Activity)

				if req.Header.Get("Content-Type") != "application/x-protobuf" {
					assert.NoError(t, req.ParseForm())
					assert.Equal(t, tt.expectedParams, req.Form)
				}

				return tt.downstreamResponse, tt.downstreamErr
			})

			reg := prometheus.NewPedanticRegistry()

			at, err := activitytracker.NewActivityTracker(activitytracker.Config{Filepath: activityFile, MaxEntries: 1024}, reg)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, at.Close()) })

			logger := &testLogger{}
			h := NewHandler(tt.cfg, roundTripper, logger, reg)
			handler := mimirapi.NewActivityTrackingMiddleware(at, logger, h)

			req := tt.request()
			req.Header.Add(user.OrgIDHeaderName, "12345")
			req = req.WithContext(user.InjectOrgID(req.Context(), "12345"))
			req = middleware.WithRouteName(req, testRouteName)
			resp := httptest.NewRecorder()

			handler.ServeHTTP(resp, req)
			responseData, _ := io.ReadAll(resp.Body)
			require.Equal(t, tt.expectedStatusCode, resp.Code)

			count, err := promtest.GatherAndCount(
				reg,
				"cortex_query_seconds_total",
				"cortex_query_fetched_series_total",
				"cortex_query_fetched_chunk_bytes_total",
				"cortex_query_fetched_chunks_total",
				"cortex_query_fetched_index_bytes_total",
				"cortex_query_samples_processed_total",
				"cortex_query_physical_samples_read_total",
				"cortex_query_equivalent_samples_read_total",
			)

			assert.NoError(t, err)
			assert.Equal(t, tt.expectedMetrics, count)

			activities, err := activitytracker.LoadUnfinishedEntries(activityFile)
			require.NoError(t, err)
			require.Empty(t, activities)

			if tt.assertHeaders != nil {
				tt.assertHeaders(t, resp.Result().Header)
			}
			if tt.cfg.QueryStatsEnabled {
				require.Len(t, logger.logMessages, 1)

				msg := logger.logMessages[0]
				require.Equal(t, level.InfoValue(), msg["level"])
				require.Equal(t, "query stats", msg["msg"])
				require.Equal(t, "query-frontend", msg["component"])
				require.EqualValues(t, tt.expectedStatusCode, msg["status_code"])
				require.Equal(t, "12345", msg["user"])
				require.Equal(t, dskitlog.DropUnsafeChars(req.Method), msg["method"])
				require.Equal(t, dskitlog.DropUnsafeChars(req.URL.Path), msg["path"])
				require.Equal(t, testRouteName, msg["route_name"])
				require.Equal(t, dskitlog.DropUnsafeChars(req.UserAgent()), msg["user_agent"])
				require.Contains(t, msg, "response_time")
				require.Contains(t, msg, "query_wall_time_seconds")
				require.EqualValues(t, 0, msg["fetched_series_count"])
				require.EqualValues(t, 0, msg["fetched_chunk_bytes"])
				require.EqualValues(t, 0, msg["fetched_chunks_count"])
				require.EqualValues(t, 0, msg["fetched_index_bytes"])
				require.EqualValues(t, 0, msg["queue_time_seconds"])
				require.NotZero(t, msg["root_query_id"])
				require.EqualValues(t, 0, msg["retries"])
				require.EqualValues(t, 0, msg["equivalent_samples_read"])
				require.EqualValues(t, 0, msg["physical_samples_read"])

				metricsQueryOnlyFields := []string{"sharded_queries", "split_queries", "estimated_series_count", "remote_execution_request_count", "response_series_count", "response_samples_count"}
				for _, field := range metricsQueryOnlyFields {
					if req.URL.Path == "/api/v1/read" {
						require.NotContains(t, msg, field)
					} else {
						require.EqualValues(t, 0, msg[field], field)
					}
				}

				if tt.expectedStatusCode >= 200 && tt.expectedStatusCode < 300 {
					require.Equal(t, "success", msg["status"])
				} else {
					require.Equal(t, "failed", msg["status"])
				}

				// The response size is tracked only for successful requests.
				if tt.expectedStatusCode >= 200 && tt.expectedStatusCode < 300 {
					require.Equal(t, int64(len(responseData)), msg["response_size_bytes"])
				}

				// Check that the HTTP or Protobuf request parameters are logged.
				paramsLogged := 0
				for key := range msg {
					if strings.HasPrefix(key, "param_") {
						paramsLogged++
					}
				}
				require.Equal(t, len(tt.expectedParams), paramsLogged)
				for key, value := range tt.expectedParams {
					require.Equal(t, dskitlog.DropUnsafeChars(value[0]), msg["param_"+key])
				}

				if tt.expectedReadConsistencyLevel != "" {
					require.Equal(t, tt.expectedReadConsistencyLevel, msg["read_consistency"])
				} else {
					_, ok := msg["read_consistency"]
					require.False(t, ok)
				}

				if tt.expectedReadConsistencyMaxDelay > 0 {
					require.Equal(t, tt.expectedReadConsistencyMaxDelay, msg["read_consistency_max_delay"])
				} else {
					_, ok := msg["read_consistency_max_delay"]
					require.False(t, ok)
				}
			} else {
				require.Empty(t, logger.logMessages)
			}
		})
	}
}

func TestHandler_FailedRoundTrip(t *testing.T) {
	for _, test := range []struct {
		name                string
		cfg                 HandlerConfig
		path                string
		queryResponseFunc   roundTripperFunc
		expectedStatusCode  int
		expectedMetrics     int
		expectedStatusLog   string
		expectQueryParamLog bool
	}{
		{
			name: "Failed round trip with context cancelled",
			cfg:  HandlerConfig{QueryStatsEnabled: false},
			path: "/api/v1/query?query=up&time=2015-07-01T20:10:51.781Z",
			queryResponseFunc: func(*http.Request) (*http.Response, error) {
				return nil, context.Canceled
			},
			expectedStatusCode:  StatusClientClosedRequest,
			expectedMetrics:     0,
			expectedStatusLog:   "canceled",
			expectQueryParamLog: true,
		},
		{
			name: "Failed round trip with no query params",
			cfg:  HandlerConfig{QueryStatsEnabled: true},
			path: "/api/v1/query",
			queryResponseFunc: func(*http.Request) (*http.Response, error) {
				return nil, context.Canceled
			},
			expectedStatusCode:  StatusClientClosedRequest,
			expectedMetrics:     8,
			expectedStatusLog:   "canceled",
			expectQueryParamLog: false,
		},
		{
			name: "Failed round trip with HTTP response",
			cfg:  HandlerConfig{QueryStatsEnabled: true},
			path: "/api/v1/query",
			queryResponseFunc: func(*http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusInternalServerError,
					Body:       io.NopCloser(strings.NewReader("{}")),
				}, nil
			},
			expectedStatusCode:  http.StatusInternalServerError,
			expectedMetrics:     8,
			expectedStatusLog:   "failed",
			expectQueryParamLog: false,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			logs := &concurrency.SyncBuffer{}
			logger := log.NewLogfmtLogger(logs)
			handler := NewHandler(test.cfg, test.queryResponseFunc, logger, reg)

			ctx := user.InjectOrgID(context.Background(), "12345")
			req := httptest.NewRequest("GET", test.path, nil)
			req = req.WithContext(ctx)
			resp := httptest.NewRecorder()

			handler.ServeHTTP(resp, req)
			require.Equal(t, test.expectedStatusCode, resp.Code)

			count, err := promtest.GatherAndCount(
				reg,
				"cortex_query_seconds_total",
				"cortex_query_fetched_series_total",
				"cortex_query_fetched_chunk_bytes_total",
				"cortex_query_fetched_chunks_total",
				"cortex_query_fetched_index_bytes_total",
				"cortex_query_samples_processed_total",
				"cortex_query_physical_samples_read_total",
				"cortex_query_equivalent_samples_read_total",
			)
			require.NoError(t, err)

			assert.Contains(t, strings.TrimSpace(logs.String()), "sharded_queries")
			assert.Contains(t, strings.TrimSpace(logs.String()), fmt.Sprintf("status=%s", test.expectedStatusLog))
			if test.expectQueryParamLog {
				assert.Contains(t, strings.TrimSpace(logs.String()), "param_query")
			}
			assert.Equal(t, test.expectedMetrics, count)
		})
	}
}

// Test Handler.Stop.
func TestHandler_Stop(t *testing.T) {
	const (
		// We want to verify that the Stop method will wait on 10 in-flight requests.
		inflightRequestCountBeforeStopping = 10
	)
	inProgress := make(chan int32)
	var requestCount atomic.Int32
	roundTripper := roundTripperFunc(func(*http.Request) (*http.Response, error) {
		id := requestCount.Inc()
		t.Logf("request %d sending its ID", id)
		inProgress <- id
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader("{}")),
		}, nil
	})

	reg := prometheus.NewPedanticRegistry()
	cfg := HandlerConfig{MaxBodySize: 1024}
	logger := &testLogger{}
	handler := NewHandler(cfg, roundTripper, logger, reg)

	makeRequest := func() (body []byte, statusCode int) {
		form := url.Values{
			"query": []string{"some_metric"},
			"time":  []string{"42"},
		}
		req := httptest.NewRequest(http.MethodPost, "/api/v1/query", strings.NewReader(form.Encode()))
		req.Header.Add("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Add("User-Agent", "test-user-agent")
		req = req.WithContext(user.InjectOrgID(context.Background(), "12345"))
		resp := httptest.NewRecorder()

		handler.ServeHTTP(resp, req)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return body, resp.Code
	}

	var wg sync.WaitGroup
	for i := 0; i < inflightRequestCountBeforeStopping; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			_, statusCode := makeRequest()
			require.Equal(t, http.StatusOK, statusCode)
		}()
	}

	// Wait for all requests to be in flight
	test.Poll(t, 1*time.Second, inflightRequestCountBeforeStopping, func() interface{} {
		return int(requestCount.Load())
	})
	t.Log("all requests in flight")

	var stopped atomic.Bool
	go func() {
		t.Log("waiting on handler to stop")
		handler.Stop()
		t.Log("done waiting on handler to stop")
		stopped.Store(true)
	}()

	// Wait for handler to enter stopping mode
	test.Poll(t, 1*time.Second, true, func() interface{} {
		handler.mtx.Lock()
		defer handler.mtx.Unlock()
		return handler.stopped
	})

	t.Log("handler has entered stopping mode, making another request")

	// Make another request, make sure it immediately fails.
	body, statusCode := makeRequest()
	require.Equal(t, http.StatusServiceUnavailable, statusCode)
	require.Contains(t, string(body), "frontend stopped")

	// Complete the requests, by consuming their messages
	for i := 0; i < inflightRequestCountBeforeStopping; i++ {
		require.False(t, stopped.Load(), "handler stopped too early")

		ri := <-inProgress
		t.Logf("received message from request %d", ri)
	}

	wg.Wait()
	t.Log("waiting on handler to stop")
	test.Poll(t, 1*time.Second, true, func() interface{} {
		return stopped.Load()
	})
}

func TestHandler_LogsRemoteResponseStats(t *testing.T) {
	var rootQueryID string
	roundTripper := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		rootQueryID = rootqueryid.IDFromContext(req.Context())
		queryStats := stats.FromContext(req.Context())
		for _, remoteStats := range []stats.Stats{
			{
				RemoteResponseSeriesCount:  1,
				RemoteResponseSamplesCount: 2,
				RemoteResponseSeriesBytes:  3,
				RemoteResponseSamplesBytes: 4,
			},
			{
				RemoteResponseSeriesCount:  10,
				RemoteResponseSamplesCount: 20,
				RemoteResponseSeriesBytes:  30,
				RemoteResponseSamplesBytes: 40,
			},
		} {
			queryStats.Merge(&stats.SafeStats{Stats: remoteStats})
		}
		details := querydetails.QueryDetailsFromContext(req.Context())
		details.ResponseSeriesCount = 1
		details.ResponseSamplesCount = 5

		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})
	logger := &testLogger{}
	handler := NewHandler(HandlerConfig{QueryStatsEnabled: true}, roundTripper, logger, prometheus.NewPedanticRegistry())
	req := httptest.NewRequest(http.MethodGet, "/prometheus/api/v1/query", nil)
	req = req.WithContext(user.InjectOrgID(t.Context(), "test"))
	handler.ServeHTTP(httptest.NewRecorder(), req)

	require.Len(t, logger.logMessages, 1)
	msg := logger.logMessages[0]
	require.Equal(t, "query stats", msg["msg"])
	require.NotEmpty(t, rootQueryID)
	require.Equal(t, rootQueryID, msg["root_query_id"])
	for field, expected := range map[string]string{
		"remote_response_series_count":  "11",
		"remote_response_samples_count": "22",
		"remote_response_series_bytes":  "33",
		"remote_response_samples_bytes": "44",
		"response_series_count":         "1",
		"response_samples_count":        "5",
	} {
		require.Equal(t, expected, fmt.Sprint(msg[field]), field)
	}
}

func TestHandler_LogsFormattedQueryDetails(t *testing.T) {
	t1 := time.UnixMilli(1698421429219)
	t2 := t1.Add(time.Hour)

	for _, tt := range []struct {
		name                         string
		requestFormFields            []string
		requestAdditionalHeaders     map[string]string
		logQueryRequestHeaders       []string
		setQueryDetails              func(*querydetails.QueryDetails)
		expectedLoggedFields         map[string]string
		expectedMissingFields        []string
		expectedApproximateDurations map[string]time.Duration
	}{
		{
			name:              "query_range",
			requestFormFields: []string{"start", "end", "step"},
			setQueryDetails: func(d *querydetails.QueryDetails) {
				d.Start, d.MinT = t1, t1.Add(-time.Minute)
				d.End, d.MaxT = t2, t2
				d.Step = time.Minute
			},
			expectedLoggedFields: map[string]string{
				"param_start": t1.Format(time.RFC3339Nano),
				"param_end":   t2.Format(time.RFC3339Nano),
				"param_step":  fmt.Sprint(time.Minute.Milliseconds()),
				"length":      "1h1m0s",
			},
			expectedApproximateDurations: map[string]time.Duration{},
		},
		{
			name:              "instant",
			requestFormFields: []string{"time"},
			setQueryDetails: func(d *querydetails.QueryDetails) {
				d.Start = t1
				d.End = t1
			},
			expectedLoggedFields: map[string]string{
				"param_time": t1.Format(time.RFC3339Nano),
			},
			expectedApproximateDurations: map[string]time.Duration{},
		},
		{
			// the details are used to figure out the length regardless of the user setting explicit or implicit time
			name:              "instant, missing time from request",
			requestFormFields: []string{},
			setQueryDetails: func(d *querydetails.QueryDetails) {
				d.Start = t1
				d.End = t1
			},
			expectedLoggedFields:         map[string]string{},
			expectedApproximateDurations: map[string]time.Duration{},
			expectedMissingFields:        []string{"param_time"},
		},
		{
			// the details aren't set by the query stats middleware if the request isn't a query
			name:                         "not a query request",
			requestFormFields:            []string{},
			setQueryDetails:              func(*querydetails.QueryDetails) {},
			expectedLoggedFields:         map[string]string{},
			expectedApproximateDurations: map[string]time.Duration{},
			expectedMissingFields:        []string{"length", "param_time", "time_since_param_start", "time_since_param_end"},
		},
		{
			name:              "results cache statistics",
			requestFormFields: []string{},
			setQueryDetails: func(d *querydetails.QueryDetails) {
				d.ResultsCacheMissBytes = 10
				d.ResultsCacheMissCount = 1
				d.ResultsCacheHitBytes = 200
				d.ResultsCacheHitCount = 2
				d.ResultsCacheSetCount = 3
			},
			expectedLoggedFields: map[string]string{
				"results_cache_miss_bytes": "10",
				"results_cache_hit_bytes":  "200",
				"results_cache_miss_count": "1",
				"results_cache_hit_count":  "2",
				"results_cache_set_count":  "3",
				"header_cache_control":     "",
			},
		},
		{
			name:              "response series and samples count",
			requestFormFields: []string{},
			setQueryDetails: func(d *querydetails.QueryDetails) {
				d.ResponseSeriesCount = 42
				d.ResponseSamplesCount = 1234
			},
			expectedLoggedFields: map[string]string{
				"response_series_count":  "42",
				"response_samples_count": "1234",
			},
		},
		{
			name:              "results cache turned off on request",
			requestFormFields: []string{},
			requestAdditionalHeaders: map[string]string{
				"Cache-Control": "no-store",
			},
			setQueryDetails: func(d *querydetails.QueryDetails) {
				d.ResultsCacheMissBytes = 200
				d.ResultsCacheHitBytes = 0
			},
			expectedLoggedFields: map[string]string{
				"results_cache_miss_bytes": "200",
				"results_cache_hit_bytes":  "0",
				"header_cache_control":     "no-store",
			},
		},
		{
			name:              "header logging cache control header not logged twice upper case",
			requestFormFields: []string{},
			requestAdditionalHeaders: map[string]string{
				"Cache-Control": "no-store",
				"X-Form-ID":     "12345",
			},
			logQueryRequestHeaders: []string{"Cache-Control", "X-Form-ID"},
			setQueryDetails: func(d *querydetails.QueryDetails) {
				d.ResultsCacheMissBytes = 200
				d.ResultsCacheHitBytes = 0
			},
			expectedLoggedFields: map[string]string{
				"results_cache_miss_bytes": "200",
				"results_cache_hit_bytes":  "0",
				"header_cache_control":     "no-store",
				"header_x_form_id":         "12345",
			},
		},
		{
			name:              "header logging cache control header not logged twice - lower case",
			requestFormFields: []string{},
			requestAdditionalHeaders: map[string]string{
				"Cache-Control": "no-store",
				"x-form-id":     "12345",
			},
			logQueryRequestHeaders: []string{"cache-control", "X-Form-ID"},
			setQueryDetails: func(d *querydetails.QueryDetails) {
				d.ResultsCacheMissBytes = 200
				d.ResultsCacheHitBytes = 0
			},
			expectedLoggedFields: map[string]string{
				"results_cache_miss_bytes": "200",
				"results_cache_hit_bytes":  "0",
				"header_cache_control":     "no-store",
				"header_x_form_id":         "12345",
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			roundTripper := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				tt.setQueryDetails(querydetails.QueryDetailsFromContext(req.Context()))
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader("{}")),
				}, nil
			})

			reg := prometheus.NewPedanticRegistry()

			logger := &testLogger{}
			handler := NewHandler(HandlerConfig{QueryStatsEnabled: true, MaxBodySize: 1024, LogQueryRequestHeaders: tt.logQueryRequestHeaders}, roundTripper, logger, reg)

			req := httptest.NewRequest(http.MethodPost, "/api/v1/query", nil)
			for header, value := range tt.requestAdditionalHeaders {
				req.Header.Add(header, value)
			}
			req = req.WithContext(user.InjectOrgID(context.Background(), "12345"))
			req.Form = map[string][]string{}
			for _, field := range tt.requestFormFields {
				req.Form.Set(field, "1") // this value doesn't matter because our assertions should run against what's in the query details
			}

			resp := httptest.NewRecorder()

			handler.ServeHTTP(resp, req)
			responseData, _ := io.ReadAll(resp.Body)
			require.Equal(t, resp.Code, http.StatusOK)
			require.Equal(t, []byte("{}"), responseData)

			require.Len(t, logger.logMessages, 1)
			require.Empty(t, logger.duplicates)

			msg := logger.logMessages[0]
			for field, expectedVal := range tt.expectedLoggedFields {
				assert.EqualValues(t, expectedVal, fmt.Sprint(msg[field]))
			}
			for _, expectedMissingVal := range tt.expectedMissingFields {
				assert.NotContains(t, msg, expectedMissingVal)
			}
			for field, expectedDuration := range tt.expectedApproximateDurations {
				actualDuration, err := time.ParseDuration(msg[field].(string))
				assert.NoError(t, err)
				assert.InDelta(t, expectedDuration, actualDuration, float64(time.Second))
			}
		})
	}
}

func TestHandler_ActiveSeriesWriteTimeout(t *testing.T) {
	const serverWriteTimeout = 50 * time.Millisecond
	const activeSeriesWriteTimeout = 150 * time.Millisecond

	for _, tt := range []struct {
		name            string
		path            string
		requestDuration time.Duration
		wantError       bool
		wantCtxCancel   bool
		ignoreCtxCancel bool
	}{
		{
			name:            "deadline exceeded for non-streaming endpoint",
			path:            "/api/v1/query",
			requestDuration: 100 * time.Millisecond,
			wantError:       true,
		},
		{
			name:            "deadline not exceeded for active series endpoint",
			path:            "/api/v1/cardinality/active_series",
			requestDuration: 100 * time.Millisecond,
		},
		{
			name:            "deadline exceeded for active series endpoint",
			path:            "/api/v1/cardinality/active_series",
			requestDuration: 200 * time.Millisecond,
			wantError:       true,
			wantCtxCancel:   true,
		},
		{
			// The request ignores the context cancellation and its response is written after the deadline, so only the
			// write deadline can make the request fail. This checks the write deadline itself, which the case above can't
			// do, because there the handler can write its error response before the write deadline takes effect.
			name:            "write deadline exceeded for active series endpoint when the request ignores the context cancellation",
			path:            "/api/v1/cardinality/active_series",
			requestDuration: 200 * time.Millisecond,
			wantError:       true,
			ignoreCtxCancel: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {

			roundTripper := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				if tt.ignoreCtxCancel {
					time.Sleep(tt.requestDuration)
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
				}

				// Simulate a request that takes longer than the server write timeout.
				select {
				case <-req.Context().Done():
					assert.EqualError(t, context.Cause(req.Context()),
						fmt.Sprintf("context canceled: write deadline exceeded (timeout: %v)", activeSeriesWriteTimeout))
					return nil, req.Context().Err()
				case <-time.After(tt.requestDuration):
					if tt.wantCtxCancel {
						assert.Fail(t, "request context should have been cancelled")
					}
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
				}
			})

			handler := NewHandler(
				HandlerConfig{ActiveSeriesWriteTimeout: activeSeriesWriteTimeout},
				roundTripper, log.NewNopLogger(), nil,
			)

			server := httptest.NewUnstartedServer(handler)
			server.Config.WriteTimeout = serverWriteTimeout
			server.Start()
			defer server.Close()

			req, err := http.NewRequest(http.MethodGet, fmt.Sprintf("%s%s", server.URL, tt.path), nil)
			require.NoError(t, err)
			resp, err := http.DefaultClient.Do(req)
			if tt.wantError {
				if err == nil && tt.wantCtxCancel {
					// The request context and the response write deadline expire at the same time. The handler can
					// write its error response before the write deadline takes effect, so the client can get that
					// response instead of a connection error.
					defer func() { _ = resp.Body.Close() }()
					require.Equal(t, http.StatusGatewayTimeout, resp.StatusCode)
					return
				}
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			defer func() {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}()
		})
	}
}

type testLogger struct {
	logMessages []map[string]interface{}
	duplicates  []string
}

func (t *testLogger) Log(keyvals ...interface{}) error {
	if len(keyvals)%2 != 0 {
		panic("received uneven number of key/value pairs for log line")
	}

	entryCount := len(keyvals) / 2
	msg := make(map[string]interface{}, entryCount)

	for i := 0; i < entryCount; i++ {
		name := keyvals[2*i].(string)
		value := keyvals[2*i+1]
		if _, ok := msg[name]; ok {
			t.duplicates = append(t.duplicates, name)
		}
		msg[name] = value
	}

	t.logMessages = append(t.logMessages, msg)
	return nil
}

func TestQueryStatsLogFieldsDocumentedInRunbook(t *testing.T) {
	// This test ensures that every field emitted in the "query stats" log line is documented in the
	// runbook. If you add a new field to reportQueryStats() in handler.go, either add it to the
	// runbook or (for purely infrastructural fields that need no explanation) add it to
	// undocumentedFields below.

	roundTripper := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		// Populate all conditional QueryDetails fields so the log line includes every field.
		details := querydetails.QueryDetailsFromContext(req.Context())
		now := time.Now()
		details.MinT = now.Add(-time.Hour)
		details.MaxT = now
		details.ResultsCacheHitBytes = 100
		details.ResultsCacheMissBytes = 200
		details.ResponseSeriesCount = 5
		details.ResponseSamplesCount = 50
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader("{}")),
		}, nil
	})

	ctx := context.Background()
	ctx = user.InjectOrgID(ctx, "test-org")
	ctx = api.ContextWithReadConsistencyLevel(ctx, "strong")
	ctx = api.ContextWithReadConsistencyMaxDelay(ctx, time.Minute)

	logger := &testLogger{}
	handler := NewHandler(HandlerConfig{QueryStatsEnabled: true, QueryStatsMemoryTrackingEnabled: true, MaxBodySize: 1024}, roundTripper, logger, prometheus.NewRegistry())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/query?query=up&start=1&end=2&step=1", nil)
	req = req.WithContext(ctx)

	handler.ServeHTTP(httptest.NewRecorder(), req)

	var queryStatsMsg map[string]interface{}
	for _, msg := range logger.logMessages {
		if msg["msg"] == "query stats" {
			queryStatsMsg = msg
			break
		}
	}
	require.NotNil(t, queryStatsMsg, "expected a 'query stats' log message")

	runbookPath := filepath.Join("..", "..", "..", "docs", "sources", "mimir", "manage", "mimir-runbooks", "_index.md")
	runbookBytes, err := os.ReadFile(runbookPath)
	require.NoError(t, err, "could not read runbook file")

	// Narrow the check to the "query stats" section of the runbook only.
	runbookStr := string(runbookBytes)
	sectionStart := strings.Index(runbookStr, "When looking at `msg=\"query stats\"` consider the following attributes;")
	require.NotEqual(t, -1, sectionStart, "could not find 'query stats' section in runbook")
	sectionEnd := strings.Index(runbookStr[sectionStart:], "When looking at `msg=\"evaluation stats\"` consider the following attributes;")
	require.NotEqual(t, -1, sectionEnd, "could not find end of 'query stats' section in runbook")
	queryStatsSection := runbookStr[sectionStart : sectionStart+sectionEnd]

	// These fields are standard HTTP / logger-infrastructure fields that don't need runbook documentation.
	undocumentedFields := map[string]struct{}{
		"msg":        {},
		"component":  {},
		"method":     {},
		"path":       {},
		"route_name": {},
		"level":      {},
	}

	for field := range queryStatsMsg {
		if _, excluded := undocumentedFields[field]; excluded {
			continue
		}
		assert.Contains(t, queryStatsSection, "- "+field, "field %q logged in 'query stats' is not documented in the runbook", field)
	}
}

func TestHandler_QueryStatsLogFieldsPerEndpoint(t *testing.T) {
	alwaysLoggedFields := []string{responseTime, responseSizeBytes, queryWallTimeSeconds, queueTimeSeconds, "retries"}

	fetchedSeries := []string{fetchedSeriesCount}
	fetchedIndex := []string{fetchedIndexBytes}
	fetchedChunks := []string{fetchedChunkBytes, fetchedChunksCount}
	samplesRead := []string{"equivalent_samples_read", "physical_samples_read"}
	sharded := []string{shardedQueries}
	resultsCacheBytes := []string{resultsCacheHitBytes, resultsCacheMissBytes}
	metricsQueryOnly := []string{
		splitQueries, "spun_off_subqueries", "split_range_vectors", estimatedSeriesCount, encodeTimeSeconds,
		remoteExecutionRequestCount, "samples_processed", "results_cache_hit_count", "results_cache_miss_count",
		"results_cache_set_count", "response_series_count", "response_samples_count",
		"remote_response_series_count", "remote_response_samples_count", "remote_response_series_bytes", "remote_response_samples_bytes",
	}
	allOptionalFields := slices.Concat(fetchedSeries, fetchedIndex, fetchedChunks, samplesRead, sharded, resultsCacheBytes, metricsQueryOnly)

	for _, tc := range []struct {
		path           string
		expectedFields []string
	}{
		{path: "/prometheus/api/v1/query_range", expectedFields: allOptionalFields},
		{path: "/prometheus/api/v1/query", expectedFields: allOptionalFields},
		{path: "/prometheus/api/v1/read", expectedFields: slices.Concat(fetchedSeries, fetchedIndex, fetchedChunks, samplesRead)},
		{path: "/prometheus/api/v1/series", expectedFields: slices.Concat(fetchedSeries, fetchedIndex)},
		{path: "/prometheus/api/v1/cardinality/active_series", expectedFields: slices.Concat(fetchedSeries, sharded)},
		{path: "/prometheus/api/v1/cardinality/active_native_histogram_metrics", expectedFields: slices.Concat(fetchedSeries, sharded)},
		{path: "/prometheus/api/v1/cardinality/label_names", expectedFields: resultsCacheBytes},
		{path: "/prometheus/api/v1/cardinality/label_values", expectedFields: resultsCacheBytes},
		{path: "/prometheus/api/v1/labels", expectedFields: resultsCacheBytes},
		{path: "/prometheus/api/v1/label/__name__/values", expectedFields: resultsCacheBytes},
		// A path that queryStatsFieldsForPath does not know keeps every field.
		{path: "/prometheus/api/v1/metadata", expectedFields: allOptionalFields},
	} {
		t.Run(tc.path, func(t *testing.T) {
			roundTripper := roundTripperFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
			})
			logger := &testLogger{}
			handler := NewHandler(HandlerConfig{QueryStatsEnabled: true}, roundTripper, logger, prometheus.NewPedanticRegistry())

			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			req = req.WithContext(user.InjectOrgID(req.Context(), "12345"))
			handler.ServeHTTP(httptest.NewRecorder(), req)

			require.Len(t, logger.logMessages, 1)
			msg := logger.logMessages[0]
			require.Equal(t, "query stats", msg["msg"])
			require.Empty(t, logger.duplicates)

			for _, field := range alwaysLoggedFields {
				require.Contains(t, msg, field)
			}
			for _, field := range allOptionalFields {
				if slices.Contains(tc.expectedFields, field) {
					require.Contains(t, msg, field)
				} else {
					require.NotContains(t, msg, field)
				}
			}
		})
	}
}

func TestHandler_QueryStatsLogFieldsOnFailedRoundTripWithoutDetails(t *testing.T) {
	// With query stats disabled, a failed request is still logged, but has no QueryDetails.
	for _, tc := range []struct {
		path            string
		expectedPresent []string
		expectedAbsent  []string
	}{
		{
			path:            "/prometheus/api/v1/query_range",
			expectedPresent: []string{fetchedSeriesCount, shardedQueries, splitQueries, "samples_processed"},
			expectedAbsent:  []string{resultsCacheHitBytes, "response_series_count"},
		},
		{
			path:           "/prometheus/api/v1/label/__name__/values",
			expectedAbsent: []string{fetchedSeriesCount, shardedQueries, splitQueries, "samples_processed", resultsCacheHitBytes, "response_series_count"},
		},
	} {
		t.Run(tc.path, func(t *testing.T) {
			roundTripper := roundTripperFunc(func(*http.Request) (*http.Response, error) {
				return nil, httpgrpc.Errorf(http.StatusInternalServerError, "downstream failure")
			})
			logger := &testLogger{}
			handler := NewHandler(HandlerConfig{QueryStatsEnabled: false}, roundTripper, logger, prometheus.NewPedanticRegistry())

			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			req = req.WithContext(user.InjectOrgID(req.Context(), "12345"))
			handler.ServeHTTP(httptest.NewRecorder(), req)

			require.Len(t, logger.logMessages, 1)
			msg := logger.logMessages[0]
			require.Equal(t, "query stats", msg["msg"])
			require.Equal(t, "failed", msg["status"])
			for _, field := range []string{responseTime, queryWallTimeSeconds, queueTimeSeconds, "retries"} {
				require.Contains(t, msg, field)
			}
			for _, field := range tc.expectedPresent {
				require.Contains(t, msg, field)
			}
			for _, field := range tc.expectedAbsent {
				require.NotContains(t, msg, field)
			}
		})
	}
}

func TestHandler_RootQueryID(t *testing.T) {
	const queries = 3

	for name, testCase := range map[string]struct {
		queryStatsEnabled bool
		// downstreamErr forces the error path, on which the stats line is logged unconditionally.
		downstreamErr      error
		expectStatsLogLine bool
	}{
		"query stats enabled": {
			queryStatsEnabled:  true,
			expectStatsLogLine: true,
		},
		// The ID is allocated for every request, not only when query stats are enabled, because the
		// query-scheduler and the queriers report it even when the query-frontend logs nothing.
		"query stats disabled, successful query": {
			queryStatsEnabled:  false,
			expectStatsLogLine: false,
		},
		"query stats disabled, failed query": {
			queryStatsEnabled:  false,
			downstreamErr:      errors.New("something went wrong"),
			expectStatsLogLine: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			// The ID must reach the request context, so that the query-frontend can pass it on to
			// the query-scheduler and the queriers.
			var contextRootQueryIDs []string
			roundTripper := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				contextRootQueryIDs = append(contextRootQueryIDs, rootqueryid.IDFromContext(req.Context()))

				if testCase.downstreamErr != nil {
					return nil, testCase.downstreamErr
				}

				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
			})

			logger := &testLogger{}
			cfg := HandlerConfig{QueryStatsEnabled: testCase.queryStatsEnabled, MaxBodySize: 1024}
			handler := NewHandler(cfg, roundTripper, logger, prometheus.NewPedanticRegistry())

			for range queries {
				req := httptest.NewRequest(http.MethodGet, "/api/v1/query?query=up", nil)
				req = req.WithContext(user.InjectOrgID(t.Context(), "12345"))
				handler.ServeHTTP(httptest.NewRecorder(), req)
			}

			require.Len(t, contextRootQueryIDs, queries)
			distinctRootQueryIDs := make(map[string]struct{}, queries)
			for _, rootQueryID := range contextRootQueryIDs {
				require.NotEmpty(t, rootQueryID)
				distinctRootQueryIDs[rootQueryID] = struct{}{}
			}
			require.Len(t, distinctRootQueryIDs, queries, "each query should get a distinct root query ID")

			if !testCase.expectStatsLogLine {
				require.Empty(t, logger.logMessages)
				return
			}

			require.Len(t, logger.logMessages, queries)
			for i, msg := range logger.logMessages {
				require.Equal(t, "query stats", msg["msg"])

				loggedRootQueryID, ok := msg["root_query_id"].(string)
				require.True(t, ok, "root_query_id should be logged as a string")
				require.Equal(t, contextRootQueryIDs[i], loggedRootQueryID)
			}
		})
	}
}
func TestHandler_SlowQueryLogReportsRootQueryID(t *testing.T) {
	// The slow query line is gated on its own threshold rather than on query stats, so it needs the
	// ID independently.
	roundTripper := roundTripperFunc(func(*http.Request) (*http.Response, error) {
		time.Sleep(50 * time.Nanosecond)

		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})

	logger := &testLogger{}
	cfg := HandlerConfig{QueryStatsEnabled: false, DeprecatedLogQueriesLongerThan: time.Nanosecond, MaxBodySize: 1024}
	handler := NewHandler(cfg, roundTripper, logger, prometheus.NewPedanticRegistry())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/query?query=up", nil)
	req = req.WithContext(user.InjectOrgID(t.Context(), "12345"))
	handler.ServeHTTP(httptest.NewRecorder(), req)

	require.Len(t, logger.logMessages, 1)
	require.Equal(t, "slow query detected", logger.logMessages[0]["msg"])
	require.NotZero(t, logger.logMessages[0]["root_query_id"])
}

func TestHandler_QueryStringLoggedLast(t *testing.T) {
	roundTripper := roundTripperFunc(func(*http.Request) (*http.Response, error) {
		time.Sleep(50 * time.Nanosecond)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})

	logs := &concurrency.SyncBuffer{}
	cfg := HandlerConfig{
		QueryStatsEnabled:              true,
		DeprecatedLogQueriesLongerThan: time.Nanosecond,
	}
	handler := NewHandler(cfg, roundTripper, log.NewLogfmtLogger(logs), prometheus.NewPedanticRegistry())

	req := httptest.NewRequest(http.MethodGet, "/api/v1/query?query=some_metric", nil)
	req = req.WithContext(user.InjectOrgID(context.Background(), "12345"))

	handler.ServeHTTP(httptest.NewRecorder(), req)

	var sawSlowQuery, sawQueryStats bool
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		switch {
		case strings.Contains(line, `msg="slow query detected"`):
			sawSlowQuery = true
			assert.True(t, strings.HasSuffix(line, "param_query=some_metric"))
		case strings.Contains(line, `msg="query stats"`):
			sawQueryStats = true
			assert.True(t, strings.HasSuffix(line, "param_query=some_metric"))
		}
	}
	require.True(t, sawSlowQuery)
	require.True(t, sawQueryStats)
}

func TestHandler_FormatRequestHeaders(t *testing.T) {
	h := http.Header{}
	h.Add("X-Header-To-Log", "i should be logged!")
	h.Add("X-Header-To-Not-Log", "i shouldn't be logged!")
	h.Add("Authorization", "Bearer super-secret-token")
	h.Add("X-Api-Key", "secret-api-key")

	roundTripper := roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK}, nil
	})

	reg := prometheus.NewPedanticRegistry()
	cfg := HandlerConfig{LogQueryRequestHeaders: []string{"X-Header-To-Log", "X-Header-Not-Present", "Authorization", "X-Api-Key"}}
	logger := &testLogger{}
	handler := NewHandler(cfg, roundTripper, logger, reg)

	fields := handler.formatRequestHeaders(&h)

	// We don't expect to see "Authorization" nor "X-Api-Key".
	expected := []interface{}{
		"header_cache_control",
		"",
		"header_x_header_to_log",
		"i should be logged!",
	}

	assert.Equal(t, expected, fields)
}

func TestSafeHeadersToLog(t *testing.T) {
	t.Run("remove Cache-Control if it is present", func(t *testing.T) {
		got := safeHeadersToLog([]string{
			"X-Header-To-Log",
			"Cache-Control",
			"Authorization",
			"X-Api-Key",
			"X-Trace-Id",
		})
		assert.Equal(t, []safeHeader{"X-Header-To-Log", "X-Trace-Id"}, got)
	})

	t.Run("don't add Cache-Control if it is not present", func(t *testing.T) {
		got := safeHeadersToLog([]string{
			"X-Header-To-Log",
			"Authorization",
			"X-Api-Key",
			"X-Trace-Id",
		})
		assert.Equal(t, []safeHeader{"X-Header-To-Log", "X-Trace-Id"}, got)
	})
}

func TestNewSafeHeader(t *testing.T) {
	t.Run("for non-sensitive headers should return a new safeHeader", func(t *testing.T) {
		sH, ok := newSafeHeader("X-Custom-Header")
		assert.True(t, ok)
		assert.Equal(t, "X-Custom-Header", sH.String())
		assert.Equal(t, "header_x_custom_header", sH.log())
	})

	t.Run("for sensitive headers should not return a new safeHeader", func(t *testing.T) {
		for _, name := range sensitiveHeaderNames {
			_, ok := newSafeHeader(name)
			assert.False(t, ok)
		}
	})
}

func TestSanitizeHeaderValue(t *testing.T) {
	type testCase struct {
		headerName     string
		value          string
		acceptEmpty    bool
		expectedValue  string
		expectedStatus bool
	}

	testCases := map[string]testCase{
		"non-sensitive header passes through": {
			headerName:     "X-Custom-Header",
			value:          "some-value",
			expectedValue:  "some-value",
			expectedStatus: true,
		},
		"empty value returns empty if accepted": {
			headerName:     "X-Custom-Header",
			value:          "",
			acceptEmpty:    true,
			expectedValue:  "",
			expectedStatus: true,
		},
		"empty value rejected if not accepted": {
			headerName:     "X-Custom-Header",
			value:          "",
			acceptEmpty:    false,
			expectedValue:  "",
			expectedStatus: false,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			header := &http.Header{tc.headerName: {tc.value}}
			sH, ok := newSafeHeader(tc.headerName)
			assert.True(t, ok)
			val, ok := sanitizeHeaderValue(header, sH, tc.acceptEmpty)
			assert.Equal(t, tc.expectedStatus, ok)
			assert.Equal(t, tc.expectedValue, val)
		})
	}
}

func TestHandlerConfig_Validate(t *testing.T) {
	testCases := map[string]struct {
		headers       []string
		expectErr     bool
		expectErrSubs []string
	}{
		"empty allow-list is valid": {
			headers:   nil,
			expectErr: false,
		},
		"benign headers are valid": {
			headers:   []string{"User-Agent", "X-Trace-Id", "X-Custom-Tenant"},
			expectErr: false,
		},
		"single sensitive header is rejected": {
			headers:       []string{"Authorization"},
			expectErr:     true,
			expectErrSubs: []string{"Authorization"},
		},
		"multiple sensitive headers are reported together": {
			headers:       []string{"User-Agent", "Authorization", "X-Api-Key", "X-Trace-Id"},
			expectErr:     true,
			expectErrSubs: []string{"Authorization", "X-Api-Key"},
		},
		"matching is case-insensitive": {
			headers:       []string{"AUTHORIZATION"},
			expectErr:     true,
			expectErrSubs: []string{"AUTHORIZATION"},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			cfg := HandlerConfig{
				LogQueryRequestHeaders: flagext.StringSliceCSV(tc.headers),
				RetryAfterHeader:       retryafter.Config{MinBackoff: time.Second, MaxBackoff: time.Second},
			}
			err := cfg.Validate()
			if !tc.expectErr {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			for _, sub := range tc.expectErrSubs {
				assert.Contains(t, err.Error(), sub)
			}
		})
	}

	t.Run("invalid Retry-After config is rejected", func(t *testing.T) {
		cfg := HandlerConfig{RetryAfterHeader: retryafter.Config{MinBackoff: 2 * time.Second, MaxBackoff: time.Second}}
		require.ErrorIs(t, cfg.Validate(), retryafter.ErrMinBackoffAboveMaxBackoff)
	})
}

func TestFormatQueryString_KeepsQueriesWithLineBreaksParseable(t *testing.T) {
	// Dropping the line breaks would fuse the tokens either side of them into "orsum",
	// leaving a logged query that no longer parses.
	for name, query := range map[string]string{
		"LF":   "sum(up)\nor\nsum(down)",
		"CRLF": "sum(up)\r\nor\r\nsum(down)",
	} {
		t.Run(name, func(t *testing.T) {
			fields := formatQueryString(nil, url.Values{"query": []string{query}})

			require.Len(t, fields, 2)
			require.Equal(t, "param_query", fields[0])

			logged := fmt.Sprint(fields[1])
			_, err := promqlext.NewPromQLParser().ParseExpr(logged)
			require.NoError(t, err, "logged query should still parse: %q", logged)
			require.Equal(t, []string{"sum(up)", "or", "sum(down)"}, strings.Fields(logged))
		})
	}
}

// errorReader fails every read with the given error.
type errorReader struct {
	err error
}

func (r *errorReader) Read(_ []byte) (int, error) {
	return 0, r.err
}

func TestRemoteRead_StreamingIncomplete(t *testing.T) {
	// Create a buffer large enough such that the http.ResponseWriter will flush
	// the data before hitting the `ErrUnexpectedEOF`
	responseData := [8192]byte{}

	downstream := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(bytes.NewBuffer(responseData[:])),
		}, nil
	})

	testCases := map[string]struct {
		limit       int
		readerErr   error
		expectedErr error
	}{
		"no limit should succeed": {
			limit: -1,
		},
		"early out should fail with ErrUnexpectedEOF": {
			limit:       len(responseData) - 10,
			readerErr:   io.ErrUnexpectedEOF,
			expectedErr: io.ErrUnexpectedEOF,
		},
		"all err should be 'ErrUnexpectedEOF' with a server": {
			limit:       len(responseData) - 10,
			readerErr:   io.ErrClosedPipe,
			expectedErr: io.ErrUnexpectedEOF,
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			roundTripper := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				resp, err := downstream(r)
				if err != nil {
					return nil, err
				}

				if 0 < tc.limit {
					reader := io.MultiReader(
						io.LimitReader(resp.Body, int64(tc.limit)),
						&errorReader{err: tc.readerErr},
					)
					resp.Body = io.NopCloser(reader)
				}

				return resp, nil
			})

			reg := prometheus.NewPedanticRegistry()
			logs := &concurrency.SyncBuffer{}
			logger := log.NewLogfmtLogger(logs)
			cfg := HandlerConfig{QueryStatsEnabled: true}
			frontendHandler := NewHandler(cfg, roundTripper, logger, reg)

			server := httptest.NewServer(frontendHandler)
			defer server.Close()

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/api/v1/query", nil)
			require.NoError(t, err)

			resp, err := server.Client().Do(req)
			require.NoError(t, err)

			defer resp.Body.Close()
			require.Equal(t, 200, resp.StatusCode)

			_, err = io.ReadAll(resp.Body)
			require.ErrorIs(t, err, tc.expectedErr)
		})
	}

}

const (
	maxInflightRequestsMetric   = "cortex_query_frontend_max_inflight_requests"
	maxInflightRequestAgeMetric = "cortex_query_frontend_max_inflight_request_age_seconds"
)

func maxInflightRequestsExpected(series string) string {
	return `
		# HELP cortex_query_frontend_max_inflight_requests Peak number of concurrent in-flight requests for a tenant since the last metric collection (reset on each scrape). The type label is "http" for requests entering the query-frontend, or "dispatched" for the sub-requests sent on to query-schedulers.
		# TYPE cortex_query_frontend_max_inflight_requests gauge
	` + series
}

// blockingRoundTripper holds every request until release is closed, so a test can hold a
// known number of requests in flight at once.
type blockingRoundTripper struct {
	started chan struct{}
	release chan struct{}
}

func (rt *blockingRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	rt.started <- struct{}{}
	<-rt.release
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
}

// startConcurrentQueries sends concurrency requests for tenantID through handler and waits
// until all of them are in flight. The returned function waits for them to finish, which
// only happens once the caller closes rt.release.
func startConcurrentQueries(t *testing.T, handler http.Handler, rt *blockingRoundTripper, tenantID string, concurrency int) func() {
	t.Helper()

	var wg sync.WaitGroup
	for range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()

			req := httptest.NewRequest(http.MethodGet, "/api/v1/query?query=up", nil)
			req = req.WithContext(user.InjectOrgID(req.Context(), tenantID))
			handler.ServeHTTP(httptest.NewRecorder(), req)
		}()
	}

	for range concurrency {
		<-rt.started
	}

	return wg.Wait
}

func TestHandlerMaxInflightMetricsDisabledByDefault(t *testing.T) {
	cfg := HandlerConfig{MaxBodySize: 1024}
	flagext.DefaultValues(&cfg)
	require.False(t, cfg.MaxInflightMetricsEnabled)

	reg := prometheus.NewPedanticRegistry()
	roundTripper := roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})
	handler := NewHandler(cfg, roundTripper, log.NewNopLogger(), reg)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/query?query=up", nil)
	req = req.WithContext(user.InjectOrgID(req.Context(), "12345"))
	handler.ServeHTTP(httptest.NewRecorder(), req)

	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(""),
		maxInflightRequestsMetric, maxInflightRequestAgeMetric))
}

func TestHandlerMaxInflightMetrics(t *testing.T) {
	for _, queryStatsEnabled := range []bool{true, false} {
		// The metrics must not depend on query stats: they are gated by their own flag, and
		// query stats own the only other per-tenant metrics in this handler.
		t.Run(fmt.Sprintf("query stats enabled: %v", queryStatsEnabled), func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			rt := &blockingRoundTripper{started: make(chan struct{}, 3), release: make(chan struct{})}
			handler := NewHandler(HandlerConfig{
				MaxBodySize:               1024,
				QueryStatsEnabled:         queryStatsEnabled,
				MaxInflightMetricsEnabled: true,
			}, rt, log.NewNopLogger(), reg)

			wait := startConcurrentQueries(t, handler, rt, "12345", 3)

			// All three are in flight, so the peak is three.
			require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(maxInflightRequestsExpected(
				maxInflightRequestsMetric+`{type="http",user="12345"} 3`+"\n",
			)), maxInflightRequestsMetric))

			// The age is reported for the same tenant. Its value depends on wall clock time,
			// so the exact figure is asserted in the collector's own tests.
			count, err := promtest.GatherAndCount(reg, maxInflightRequestAgeMetric)
			require.NoError(t, err)
			require.Equal(t, 1, count)

			close(rt.release)
			wait()

			// The requests have finished, but the window they spanned still reports the peak.
			require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(maxInflightRequestsExpected(
				maxInflightRequestsMetric+`{type="http",user="12345"} 3`+"\n",
			)), maxInflightRequestsMetric))

			// With nothing in flight the tenant is dropped.
			require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(""),
				maxInflightRequestsMetric, maxInflightRequestAgeMetric))
		})
	}
}

func TestHandlerMaxInflightMetricsSkipRequestsWithoutTenant(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	roundTripper := roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})
	handler := NewHandler(HandlerConfig{
		MaxBodySize:               1024,
		MaxInflightMetricsEnabled: true,
	}, roundTripper, log.NewNopLogger(), reg)

	// No org ID in the context. Such requests are rejected further down the chain, and must
	// not be attributed to an empty tenant.
	req := httptest.NewRequest(http.MethodGet, "/api/v1/query?query=up", nil)
	handler.ServeHTTP(httptest.NewRecorder(), req)

	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(""),
		maxInflightRequestsMetric, maxInflightRequestAgeMetric))
}

func TestHandlerMaxInflightMetricsPerTenant(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	rt := &blockingRoundTripper{started: make(chan struct{}, 3), release: make(chan struct{})}
	handler := NewHandler(HandlerConfig{
		MaxBodySize:               1024,
		MaxInflightMetricsEnabled: true,
	}, rt, log.NewNopLogger(), reg)

	waitA := startConcurrentQueries(t, handler, rt, "tenant-a", 2)
	waitB := startConcurrentQueries(t, handler, rt, "tenant-b", 1)

	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(maxInflightRequestsExpected(
		maxInflightRequestsMetric+`{type="http",user="tenant-a"} 2`+"\n"+
			maxInflightRequestsMetric+`{type="http",user="tenant-b"} 1`+"\n",
	)), maxInflightRequestsMetric))

	close(rt.release)
	waitA()
	waitB()
}

// A query that fails must not leak its in-flight entry. The second gather is the real
// assertion: a tenant is only dropped once its in-flight count is back to zero, which in
// turn only happens if every tracked request was untracked.
func TestHandlerMaxInflightMetricsNoLeakWhenQueryFails(t *testing.T) {
	tests := map[string]struct {
		roundTripper  roundTripperFunc
		expectedPanic bool
	}{
		"downstream returns an error": {
			roundTripper: func(*http.Request) (*http.Response, error) {
				return nil, errors.New("downstream failed")
			},
		},
		"downstream returns a server error": {
			roundTripper: func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusInternalServerError, Body: io.NopCloser(strings.NewReader("nope"))}, nil
			},
		},
		"downstream panics": {
			roundTripper: func(*http.Request) (*http.Response, error) {
				panic("downstream panicked")
			},
			expectedPanic: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			handler := NewHandler(HandlerConfig{
				MaxBodySize:               1024,
				MaxInflightMetricsEnabled: true,
			}, tt.roundTripper, log.NewNopLogger(), reg)

			req := httptest.NewRequest(http.MethodGet, "/api/v1/query?query=up", nil)
			req = req.WithContext(user.InjectOrgID(req.Context(), "12345"))

			serve := func() {
				defer func() {
					r := recover()
					if tt.expectedPanic {
						require.NotNil(t, r, "expected the downstream panic to propagate")
					} else {
						require.Nil(t, r)
					}
				}()
				handler.ServeHTTP(httptest.NewRecorder(), req)
			}
			serve()

			require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(maxInflightRequestsExpected(
				maxInflightRequestsMetric+`{type="http",user="12345"} 1`+"\n",
			)), maxInflightRequestsMetric))
			require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(""),
				maxInflightRequestsMetric, maxInflightRequestAgeMetric))
		})
	}
}

func TestHandlerMaxInflightMetricsNoLeakWhenClientCancels(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()

	cancelled := make(chan struct{})
	roundTripper := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		close(cancelled)
		<-r.Context().Done()
		return nil, r.Context().Err()
	})
	handler := NewHandler(HandlerConfig{
		MaxBodySize:               1024,
		MaxInflightMetricsEnabled: true,
	}, roundTripper, log.NewNopLogger(), reg)

	ctx, cancel := context.WithCancel(user.InjectOrgID(context.Background(), "12345"))
	done := make(chan struct{})
	go func() {
		defer close(done)

		req := httptest.NewRequest(http.MethodGet, "/api/v1/query?query=up", nil).WithContext(ctx)
		handler.ServeHTTP(httptest.NewRecorder(), req)
	}()

	<-cancelled
	cancel()
	<-done

	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(maxInflightRequestsExpected(
		maxInflightRequestsMetric+`{type="http",user="12345"} 1`+"\n",
	)), maxInflightRequestsMetric))
	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(""),
		maxInflightRequestsMetric, maxInflightRequestAgeMetric))
}

// Stop() waits for in-flight requests to drain while holding Handler.mtx, and the collector
// takes its own lock. A scrape concurrent with that drain must not deadlock.
func TestHandlerMaxInflightMetricsScrapeDuringStop(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	rt := &blockingRoundTripper{started: make(chan struct{}, 1), release: make(chan struct{})}
	handler := NewHandler(HandlerConfig{
		MaxBodySize:               1024,
		MaxInflightMetricsEnabled: true,
	}, rt, log.NewNopLogger(), reg)

	wait := startConcurrentQueries(t, handler, rt, "12345", 1)

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		handler.Stop()
	}()

	// Stop() is now blocked on the drain. Scraping must still work.
	require.Eventually(t, func() bool {
		count, err := promtest.GatherAndCount(reg, maxInflightRequestsMetric)
		return err == nil && count == 1
	}, time.Second, 10*time.Millisecond)

	close(rt.release)
	wait()
	<-stopped
}
