// SPDX-License-Identifier: AGPL-3.0-only

package querymiddleware

import (
	"context"
	"net/http"
	"testing"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/util/validation"
)

func TestRequestBlocker_IsBlocked(t *testing.T) {
	const userID = "user-1"
	// Mock the limits.
	limits := multiTenantMockLimits{
		byTenant: map[string]mockLimits{
			userID: {
				blockedRequests: []validation.BlockedRequest{
					{Path: "/blocked-by-path"},
					{Method: "POST"},
					{
						QueryParams: map[string]validation.BlockedRequestQueryParam{"foo": {Value: "bar"}},
					},
					{
						Path: "/blocked-by-path2", Method: "GET",
						QueryParams: map[string]validation.BlockedRequestQueryParam{"foo": {Value: "bar2"}},
					},
					{
						Path: "/block-by-query-regexp", Method: "GET",
						QueryParams: map[string]validation.BlockedRequestQueryParam{"foo": {Value: ".*hello.*", IsRegexp: true}},
					},
					// Invalid regexp should not block anything.
					{
						QueryParams: map[string]validation.BlockedRequestQueryParam{"foo": {Value: "\bar", IsRegexp: true}},
					},
				},
			},
		},
	}

	tests := []struct {
		name     string
		request  func() *http.Request
		expected error
	}{
		{
			name: "request is not blocked",
			request: func() *http.Request {
				req, err := http.NewRequest(http.MethodGet, "/not-blocked", nil)
				require.NoError(t, err)
				return req
			},
			expected: nil,
		},
		{
			name: "request is blocked by path",
			request: func() *http.Request {
				req, err := http.NewRequest(http.MethodGet, "/blocked-by-path", nil)
				require.NoError(t, err)
				return req
			},
			expected: newRequestBlockedError(),
		},
		{
			name: "request is blocked by method",
			request: func() *http.Request {
				req, err := http.NewRequest(http.MethodPost, "/not-blocked", nil)
				require.NoError(t, err)
				return req
			},
			expected: newRequestBlockedError(),
		},
		{
			name: "request is blocked by query params",
			request: func() *http.Request {
				req, err := http.NewRequest(http.MethodGet, "/not-blocked?foo=bar", nil)
				require.NoError(t, err)
				return req
			},
			expected: newRequestBlockedError(),
		},
		{
			name: "request is blocked by path, method and query params",
			request: func() *http.Request {
				req, err := http.NewRequest(http.MethodGet, "/blocked-by-path2?foo=bar2", nil)
				require.NoError(t, err)
				return req
			},
			expected: newRequestBlockedError(),
		},
		{
			name: "request does not fully match blocked request (different method)",
			request: func() *http.Request {
				req, err := http.NewRequest(http.MethodDelete, "/blocked-by-path2?foo=bar2", nil)
				require.NoError(t, err)
				return req
			},
			expected: nil,
		},
		{
			name: "request does not fully match blocked request (different query params)",
			request: func() *http.Request {
				req, err := http.NewRequest(http.MethodGet, "/blocked-by-path2?foo=bar3", nil)
				require.NoError(t, err)
				return req
			},
			expected: nil,
		},
		{
			name: "request does not fully match blocked request (different path)",
			request: func() *http.Request {
				req, err := http.NewRequest(http.MethodGet, "/blocked-by-path3?foo=bar2", nil)
				require.NoError(t, err)
				return req
			},
			expected: nil,
		},
		{
			name: "regexp does not match",
			request: func() *http.Request {
				req, err := http.NewRequest(http.MethodGet, "/block-by-query-regexp?foo=test", nil)
				require.NoError(t, err)
				return req
			},
			expected: nil,
		},
		{
			name: "regexp matches",
			request: func() *http.Request {
				req, err := http.NewRequest(http.MethodGet, "/block-by-query-regexp?foo=my-value-hello-test", nil)
				require.NoError(t, err)
				return req
			},
			expected: newRequestBlockedError(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			blocker := newRequestBlocker(limits, log.NewNopLogger(), prometheus.NewRegistry())

			req := tt.request()
			ctx := user.InjectOrgID(context.Background(), userID)
			req = req.WithContext(ctx)

			err := blocker.isBlocked(req)
			assert.Equal(t, err, tt.expected)
		})
	}
}

func TestRequestBlocker_IsBlocked_MultipleQueryParams(t *testing.T) {
	const userID = "user-1"

	limits := multiTenantMockLimits{
		byTenant: map[string]mockLimits{
			userID: {
				blockedRequests: []validation.BlockedRequest{
					{
						Path: "/multi",
						QueryParams: map[string]validation.BlockedRequestQueryParam{
							"foo": {Value: "bar"},
							"baz": {Value: "^qux.*", IsRegexp: true},
						},
					},
					{
						Path: "/multi-invalid-regexp",
						QueryParams: map[string]validation.BlockedRequestQueryParam{
							"foo": {Value: "bar"},
							"baz": {Value: "[invalid", IsRegexp: true},
						},
					},
				},
			},
		},
	}

	tests := map[string]struct {
		url      string
		expected error
	}{
		"all query params match": {
			url:      "/multi?foo=bar&baz=quxx",
			expected: newRequestBlockedError(),
		},
		"only the literal query param matches": {
			url:      "/multi?foo=bar&baz=other",
			expected: nil,
		},
		"only the regexp query param matches": {
			url:      "/multi?foo=other&baz=quxx",
			expected: nil,
		},
		"one of the query params is missing": {
			url:      "/multi?foo=bar",
			expected: nil,
		},
		"no query param matches": {
			url:      "/multi?foo=other&baz=other",
			expected: nil,
		},
		"an invalid regexp does not block, even if the other query params match": {
			url:      "/multi-invalid-regexp?foo=bar&baz=anything",
			expected: nil,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			blocker := newRequestBlocker(limits, log.NewNopLogger(), prometheus.NewRegistry())

			req, err := http.NewRequest(http.MethodGet, tt.url, nil)
			require.NoError(t, err)
			req = req.WithContext(user.InjectOrgID(context.Background(), userID))

			assert.Equal(t, tt.expected, blocker.isBlocked(req))
		})
	}
}
