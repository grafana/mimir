// SPDX-License-Identifier: AGPL-3.0-only

package commands

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/api"
	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/stretchr/testify/require"
)

func TestWithBackoff_ServerResponses(t *testing.T) {
	const (
		success  = `{"status":"success","data":{"resultType":"vector","result":[]}}`
		badQuery = `{"status":"error","errorType":"bad_data","error":"parse error"}`
	)

	tests := map[string]struct {
		responses     []stubResponse
		expectedErr   string
		expectedCalls int
		// The backoff can add to the wait, so this is a lower bound.
		minElapsed time.Duration
	}{
		"429 with Retry-After in seconds": {
			responses:     []stubResponse{{status: 429, retryAfter: "7"}, {status: 200, body: success}},
			expectedCalls: 2,
			minElapsed:    7 * time.Second,
		},
		"503 with Retry-After as a date": {
			// synctest starts its clock at midnight UTC 2000-01-01.
			responses:     []stubResponse{{status: 503, retryAfter: "Sat, 01 Jan 2000 00:00:09 GMT"}, {status: 200, body: success}},
			expectedCalls: 2,
			minElapsed:    9 * time.Second,
		},
		"429 without Retry-After": {
			responses:     []stubResponse{{status: 429}, {status: 200, body: success}},
			expectedCalls: 2,
		},
		"Retry-After is longer than the read timeout": {
			responses:     []stubResponse{{status: 429, retryAfter: "120"}},
			expectedErr:   "server returned HTTP status 429 Too Many Requests",
			expectedCalls: 1,
			minElapsed:    30 * time.Second,
		},
		"408 is retried": {
			responses:     []stubResponse{{status: 408}, {status: 200, body: success}},
			expectedCalls: 2,
		},
		"400 isn't retried": {
			responses:     []stubResponse{{status: 400, body: badQuery}},
			expectedErr:   "bad_data: parse error",
			expectedCalls: 1,
		},
		"401 isn't retried": {
			responses:     []stubResponse{{status: 401}},
			expectedErr:   "client_error: client error: 401",
			expectedCalls: 1,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				transport := &stubTransport{responses: tc.responses}
				client, err := api.NewClient(api.Config{Address: "http://prometheus", RoundTripper: transport})
				require.NoError(t, err)
				prom := v1.NewAPI(retryAfterClient{client})

				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()

				start := time.Now()
				err = withBackoff(ctx, func() error {
					_, _, _, err := prom.Query(ctx, "up", time.Now())
					return err
				})

				if tc.expectedErr == "" {
					require.NoError(t, err)
				} else {
					require.EqualError(t, err, tc.expectedErr)
				}
				require.Equal(t, tc.expectedCalls, transport.calls)
				require.GreaterOrEqual(t, time.Since(start), tc.minElapsed)
			})
		})
	}
}

// AnalyzePrometheus is exported, so it can get an API without retryAfterClient.
func TestWithBackoff_RetriesTooManyRequestsWithoutRetryAfterClient(t *testing.T) {
	transport := &stubTransport{responses: []stubResponse{{status: 429}, {status: 200, body: `{"status":"success","data":{"resultType":"vector","result":[]}}`}}}
	client, err := api.NewClient(api.Config{Address: "http://prometheus", RoundTripper: transport})
	require.NoError(t, err)
	prom := v1.NewAPI(client)

	require.NoError(t, withBackoff(t.Context(), func() error {
		_, _, _, err := prom.Query(t.Context(), "up", time.Now())
		return err
	}))
	require.Equal(t, 2, transport.calls)
}

func TestPrometheusAnalyzeCommand_NewAPIKeepsRetryAfter(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()

	prom, err := (&PrometheusAnalyzeCommand{address: server.URL}).newAPI()
	require.NoError(t, err)

	_, _, _, err = prom.Query(t.Context(), "up", time.Now())
	var retryAfter retryAfterError
	require.ErrorAs(t, err, &retryAfter)
	require.Equal(t, 7*time.Second, retryAfter.wait)
}

type stubResponse struct {
	status     int
	retryAfter string
	body       string
}

type stubTransport struct {
	responses []stubResponse
	calls     int
}

func (s *stubTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// The last response repeats.
	r := s.responses[min(s.calls, len(s.responses)-1)]
	s.calls++

	resp := &http.Response{
		StatusCode: r.status,
		Status:     strconv.Itoa(r.status) + " " + http.StatusText(r.status),
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader(r.body)),
		Request:    req,
	}
	if r.retryAfter != "" {
		resp.Header.Set("Retry-After", r.retryAfter)
	}
	return resp, nil
}
