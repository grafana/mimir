// SPDX-License-Identifier: AGPL-3.0-only

package querymiddleware

import (
	"testing"

	"github.com/grafana/dskit/user"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// TestStartTimestampsMiddleware checks that a query without an override uses start timestamps only if all of its
// tenants enable them by default, and that an explicit override always wins.
func TestStartTimestampsMiddleware(t *testing.T) {
	limits := multiTenantMockLimits{byTenant: map[string]mockLimits{
		"enabled-1": {useStartTimestamps: true},
		"enabled-2": {useStartTimestamps: true},
		"disabled":  {},
	}}

	testCases := map[string]struct {
		tenantID string
		override *bool
		expected *bool
	}{
		"tenant default disabled, no override":           {tenantID: "disabled"},
		"tenant default disabled, override enabled":      {tenantID: "disabled", override: new(true), expected: new(true)},
		"tenant default disabled, override disabled":     {tenantID: "disabled", override: new(false), expected: new(false)},
		"tenant default enabled, no override":            {tenantID: "enabled-1", expected: new(true)},
		"tenant default enabled, override disabled":      {tenantID: "enabled-1", override: new(false), expected: new(false)},
		"multiple tenants, all enabled, no override":     {tenantID: "enabled-1|enabled-2", expected: new(true)},
		"multiple tenants, some disabled, no override":   {tenantID: "enabled-1|disabled"},
		"multiple tenants, some disabled, with override": {tenantID: "enabled-1|disabled", override: new(true), expected: new(true)},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			reqs := map[string]MetricsQueryRequest{
				"range query":   &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "rate(foo[5m])"), useStartTimestamps: testCase.override},
				"instant query": &PrometheusInstantQueryRequest{queryExpr: parseQuery(t, "rate(foo[5m])"), useStartTimestamps: testCase.override},
			}

			for reqType, req := range reqs {
				t.Run(reqType, func(t *testing.T) {
					innerRes := NewEmptyPrometheusResponse()
					inner := &mockHandler{}
					inner.On("Do", mock.Anything, mock.Anything).Return(innerRes, nil)

					ctx := user.InjectOrgID(t.Context(), testCase.tenantID)
					res, err := newStartTimestampsMiddleware(limits).Wrap(inner).Do(ctx, req)
					require.NoError(t, err)
					require.Same(t, innerRes, res)

					require.Len(t, inner.Calls, 1)
					require.Equal(t, testCase.expected, inner.Calls[0].Arguments.Get(1).(MetricsQueryRequest).GetUseStartTimestamps())
					// The middleware must not modify the original request.
					require.Equal(t, testCase.override, req.GetUseStartTimestamps())
				})
			}
		})
	}

	t.Run("missing tenant ID", func(t *testing.T) {
		inner := &mockHandler{}
		_, err := newStartTimestampsMiddleware(limits).Wrap(inner).Do(t.Context(), &PrometheusRangeQueryRequest{})
		require.ErrorContains(t, err, user.ErrNoOrgID.Error())
		require.Empty(t, inner.Calls)
	})
}
