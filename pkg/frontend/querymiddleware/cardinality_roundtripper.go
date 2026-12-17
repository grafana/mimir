// SPDX-License-Identifier: AGPL-3.0-only

package querymiddleware

import (
	"net/http"

	apierror "github.com/grafana/mimir/pkg/api/error"
	querierapi "github.com/grafana/mimir/pkg/querier/api"
	"github.com/grafana/mimir/pkg/util"
)

// newCardinalityAPIRoundTripper returns an http.RoundTripper that ensures
// queriers "understand" the per-read-compartment cardinality query by sending
// the requested compartment in the querierapi.ReadCompartmentIDHeader and
// expecting a matching echo on successful responses. On mismatch, the
// RoundTripper replies with a retryable internal error. Error responses are
// returned as is.
func newCardinalityAPIRoundTripper(next http.RoundTripper) http.RoundTripper {
	return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		values, err := util.ParseRequestFormWithoutConsumingBody(r)
		if err != nil {
			return nil, apierror.New(apierror.TypeBadData, err.Error())
		}
		r.Header.Del(querierapi.ReadCompartmentIDHeader)
		readCompartment := values.Get("read_compartment")
		if readCompartment == "" {
			return next.RoundTrip(r)
		}
		r.Header.Set(querierapi.ReadCompartmentIDHeader, readCompartment)
		res, err := next.RoundTrip(r)
		if err != nil || res.StatusCode/100 != 2 || res.Header.Get(querierapi.ReadCompartmentIDHeader) == readCompartment {
			return res, err
		}
		_ = res.Body.Close()
		return nil, apierror.Newf(apierror.TypeInternal, "the querier didn't apply the requested read compartment %s", readCompartment)
	})
}
