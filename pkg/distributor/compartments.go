// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	stderrors "errors"

	"github.com/pkg/errors"

	"github.com/grafana/mimir/pkg/compartments"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/util/extract"
)

// indexesByReadCompartment returns the indexes of the series and the metadata of req in each read
// compartment, in the index space of mimirpb.WriteRequest.ForIndexes: the series first, then the
// metadata from initialMetadataIndex. A read compartment without series and metadata has no indexes.
func indexesByReadCompartment(router *compartments.TopicRouter, userID string, req *mimirpb.WriteRequest) (indexes [][]int, initialMetadataIndex int) {
	initialMetadataIndex = len(req.Timeseries)
	indexes = make([][]int, router.NumCompartments())

	for i, ts := range req.Timeseries {
		// UnsafeMetricNameFromLabelAdapters returns a reference into the pooled request buffer. It is
		// safe here because CompartmentForSeries only hashes the string and never retains it. A missing
		// __name__ yields an empty metric name, which deterministically maps to a compartment.
		metricName, _ := extract.UnsafeMetricNameFromLabelAdapters(ts.Labels)
		compartment := router.CompartmentForSeries(userID, metricName, ts.Labels)
		indexes[compartment] = append(indexes[compartment], i)
	}

	for i, m := range req.Metadata {
		compartment := router.CompartmentForMetric(userID, m.MetricFamilyName)
		indexes[compartment] = append(indexes[compartment], initialMetadataIndex+i)
	}

	return indexes, initialMetadataIndex
}

// isReadCompartmentWriteFailure returns whether err, returned for the request of one read compartment,
// makes the client retry the whole request. Then the writes of the other read compartments are not
// necessary. The rejections of the max series limit and the client errors don't make the client retry.
func isReadCompartmentWriteFailure(err error) bool {
	var limitErr activeSeriesLimitedError
	return err != nil && !errors.As(err, &limitErr) && !isIngestionClientError(err)
}

// readCompartmentRequestsError returns the error of a request that was split into one request for each
// read compartment, from the errors of these requests that are not write failures. As for a request
// that is not split, the errors of the writes take precedence over the rejections of the max series
// limit. The rejections of the max series limit of all the read compartments are added up, relative to
// the totalSeries of the request.
func readCompartmentRequestsError(errs []error, totalSeries int) error {
	var (
		writeErrs []error
		limited   bool
		limitErr  activeSeriesLimitedError
	)
	for _, err := range errs {
		var compartmentLimitErr activeSeriesLimitedError
		switch {
		case err == nil:
		case errors.As(err, &compartmentLimitErr):
			limited = true
			limitErr.rejectedSeriesFromThisRequest += compartmentLimitErr.rejectedSeriesFromThisRequest
			limitErr.rejectedDataPoints += compartmentLimitErr.rejectedDataPoints
			limitErr.httpStatusCode = compartmentLimitErr.httpStatusCode
		default:
			writeErrs = append(writeErrs, err)
		}
	}

	switch {
	case len(writeErrs) == 1:
		return writeErrs[0]
	case len(writeErrs) > 1:
		return stderrors.Join(writeErrs...)
	case limited:
		return newActiveSeriesLimitedInReadCompartmentsError(totalSeries, limitErr.rejectedSeriesFromThisRequest, limitErr.httpStatusCode, limitErr.rejectedDataPoints)
	}
	return nil
}
