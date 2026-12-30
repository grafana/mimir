// SPDX-License-Identifier: AGPL-3.0-only

package querymiddleware

import (
	"context"

	"github.com/grafana/dskit/tenant"

	apierror "github.com/grafana/mimir/pkg/api/error"
	"github.com/grafana/mimir/pkg/util/validation"
)

// newStartTimestampsMiddleware returns a MetricsQueryMiddleware that applies the per-tenant default for using
// start timestamps to queries without the X-Prometheus-Use-Start-Timestamps header. Setting the override on
// the request makes the results cache key, the requests sent to queriers and query plans agree on it.
// A query spanning multiple tenants only uses start timestamps by default if all of them enable it.
func newStartTimestampsMiddleware(limits Limits) MetricsQueryMiddleware {
	return MetricsQueryMiddlewareFunc(func(next MetricsQueryHandler) MetricsQueryHandler {
		return &startTimestampsMiddleware{
			next:   next,
			limits: limits,
		}
	})
}

type startTimestampsMiddleware struct {
	next   MetricsQueryHandler
	limits Limits
}

func (m *startTimestampsMiddleware) Do(ctx context.Context, r MetricsQueryRequest) (Response, error) {
	if r.GetUseStartTimestamps() != nil {
		return m.next.Do(ctx, r)
	}

	tenantIDs, err := tenant.TenantIDs(ctx)
	if err != nil {
		return nil, apierror.New(apierror.TypeBadData, err.Error())
	}
	if !validation.AllTrueBooleansPerTenant(tenantIDs, m.limits.UseStartTimestamps) {
		return m.next.Do(ctx, r)
	}

	r, err = r.WithUseStartTimestamps(new(true))
	if err != nil {
		return nil, apierror.New(apierror.TypeInternal, err.Error())
	}
	return m.next.Do(ctx, r)
}
