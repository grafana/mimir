// SPDX-License-Identifier: AGPL-3.0-only

package querymiddleware

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	apierror "github.com/grafana/mimir/pkg/api/error"
	"github.com/grafana/mimir/pkg/querier"
	querierapi "github.com/grafana/mimir/pkg/querier/api"
	"github.com/grafana/mimir/pkg/util/limiter"
)

func TestTripperware_CardinalityAPIReadCompartment(t *testing.T) {
	const maxRetries = 3

	for name, tc := range map[string]struct {
		query                   string
		clientHeader            string
		echoed                  string
		expectedReadCompartment string
		expectedCalls           int
		expectedErr             error
	}{
		"the header sent by the client is removed": {
			clientHeader:  "1",
			expectedCalls: 1,
		},
		"read_compartment is passed in the header": {
			query:                   "&read_compartment=1",
			clientHeader:            "2",
			echoed:                  "1",
			expectedReadCompartment: "1",
			expectedCalls:           1,
		},
		"a querier that doesn't echo the header is retried and rejected": {
			query:                   "&read_compartment=1",
			expectedReadCompartment: "1",
			expectedCalls:           maxRetries,
			expectedErr:             apierror.New(apierror.TypeInternal, "the querier didn't apply the requested read compartment 1"),
		},
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			downstream := RoundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				assert.Equal(t, tc.expectedReadCompartment, r.Header.Get(querierapi.ReadCompartmentIDHeader))
				header := http.Header{}
				if tc.echoed != "" {
					header.Set(querierapi.ReadCompartmentIDHeader, tc.echoed)
				}
				return &http.Response{StatusCode: http.StatusOK, Header: header, Body: io.NopCloser(strings.NewReader("{}"))}, nil
			})

			engineOpts, engine := newEngineForTesting(t, querier.PrometheusEngine)
			reg := prometheus.NewPedanticRegistry()
			limits := mockLimits{}
			tw, err := NewTripperware(Config{MaxRetries: maxRetries}, log.NewNopLogger(), limits,
				newMockQueryLimitsProvider(&limits), newTestCodec(), nil, nil, engine, engineOpts, nil,
				false, false, nil, reg, limiter.NewInflightMemoryConsumptionTracker(reg, nil))
			require.NoError(t, err)

			ctx := user.InjectOrgID(t.Context(), "user-1")
			req := httptest.NewRequest(http.MethodGet, cardinalityLabelValuesPathSuffix+"?label_names[]=foo"+tc.query, nil).WithContext(ctx)
			require.NoError(t, user.InjectOrgIDIntoHTTPRequest(ctx, req))
			if tc.clientHeader != "" {
				req.Header.Set(querierapi.ReadCompartmentIDHeader, tc.clientHeader)
			}

			res, err := tw(downstream).RoundTrip(req)
			if tc.expectedErr != nil {
				require.Equal(t, tc.expectedErr, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, http.StatusOK, res.StatusCode)
			}
			require.Equal(t, tc.expectedCalls, calls)
		})
	}
}
