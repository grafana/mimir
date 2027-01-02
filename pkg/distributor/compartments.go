// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	stderrors "errors"
	"math"
	"slices"
	"time"

	"github.com/pkg/errors"

	"github.com/grafana/mimir/pkg/compartments"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/util/extract"
)

// removeSeriesWithoutTimestamps removes the series without samples, histograms and exemplars from req.
// Such a series has no timestamp, so it is in no compartment epoch, and it has nothing to write.
func removeSeriesWithoutTimestamps(req *mimirpb.WriteRequest) {
	req.Timeseries = slices.DeleteFunc(req.Timeseries, func(ts mimirpb.PreallocTimeseries) bool {
		if _, ok := seriesTimestamp(ts.TimeSeries); ok {
			return false
		}
		mimirpb.ReusePreallocTimeseries(&ts)
		return true
	})
}

// splitSeriesByReadCompartment splits each series of req that has samples, histograms or exemplars
// with timestamps in compartment epochs that route the series to different read compartments.
// The additional parts of a series are directly after the original series in req.Timeseries. It returns
// the number of series that it split.
func splitSeriesByReadCompartment(routers *compartments.EpochRouters, userID string, req *mimirpb.WriteRequest) int {
	// With one compartment epoch, all the timestamps route a series to the same read compartment.
	if routers.NumEpochs() <= 1 {
		return 0
	}

	// timeseries is the new req.Timeseries, in which the additional parts of a split series are directly
	// after that series. next is the index of the first series of req.Timeseries that is not in timeseries
	// yet. Inserting the parts into req.Timeseries instead would move all the later series again for each
	// split series. additionalParts has the additional parts of the current series, and is reused for each
	// series.
	var (
		timeseries      []mimirpb.PreallocTimeseries
		next            int
		additionalParts []mimirpb.PreallocTimeseries
		numSplitSeries  int
	)

	// Loop over the series that have timestamps in more than one compartment epochs.
	// In the vast majority of cases, all the timestamps of a request are in one compartment epoch, so
	// this loop has zero iterations.
	crossingSeries := seriesInMoreThanOneCompartmentEpoch(routers, req)
	for _, i := range crossingSeries {
		additionalParts = splitSeries(additionalParts[:0], routers, userID, &req.Timeseries[i])
		if len(additionalParts) == 0 {
			continue
		}
		numSplitSeries++
		if timeseries == nil {
			// A split series usually has one additional part.
			timeseries = make([]mimirpb.PreallocTimeseries, 0, len(req.Timeseries)+len(crossingSeries))
		}

		// Put the parts directly after the original series. It would be simpler to append them to the end of
		// the request, but that can lose samples. The request can have a later series with the same labels
		// and newer samples, for example after a restart of an OTLP counter, and the parts would then be
		// behind it. The ingesters append the samples in the order of the request. With the default
		// out-of-order time window of 0, TSDB silently drops a sample that is older than a previous sample of
		// the same series, so it would drop the samples of the parts.
		// See TestSplitSeriesByReadCompartment_KeepsSampleOrderOfSeriesWithSameLabels.
		timeseries = append(timeseries, req.Timeseries[next:i+1]...)
		timeseries = append(timeseries, additionalParts...)
		next = i + 1
	}
	if numSplitSeries > 0 {
		req.Timeseries = append(timeseries, req.Timeseries[next:]...)
	}
	return numSplitSeries
}

// splitSeries splits series into one part for each read compartment that its samples, histograms and
// exemplars belong to. The original series is one of the parts. splitSeries appends the additional parts to
// additionalParts, and returns it. It appends nothing and does not change series when all the items belong
// to one read compartment. series must have timestamps in more than one compartment epoch.
// The original series keeps its created timestamp and the items of the read compartment that uses the
// created timestamp, see firstTimestampAfterCreated. For each other read compartment, a copy of the
// series without the created timestamp and the start timestamps gets the items of that read compartment.
func splitSeries(additionalParts []mimirpb.PreallocTimeseries, routers *compartments.EpochRouters, userID string, series *mimirpb.PreallocTimeseries) []mimirpb.PreallocTimeseries {
	// Hashing the labels is the most expensive step, so route the series once for each compartment epoch of
	// its time range, instead of for each item. The capacity is sufficient for almost all time ranges, so
	// that epochCompartments stays on the stack.
	metricName, _ := extract.UnsafeMetricNameFromLabelAdapters(series.Labels)
	minT, maxT, _ := seriesTimeRange(series.TimeSeries)
	firstEpoch, lastEpoch := routers.EpochAt(minT), routers.EpochAt(maxT)
	epochCompartments := routers.CompartmentsForSeries(make([]int, 0, 8), firstEpoch, lastEpoch, userID, metricName, series.Labels)

	// All the compartment epochs can route the series to the same read compartment, because a migration
	// moves only some of the series. Then there is nothing to split.
	if slices.Min(epochCompartments) == slices.Max(epochCompartments) {
		return additionalParts
	}

	// compartmentAt returns the read compartment of the series at the timestamp t.
	compartmentAt := func(t int64) int {
		return epochCompartments[routers.EpochAt(t)-firstEpoch]
	}

	// Find the read compartments of all the items of the series.
	var readCompartments []int
	addCompartmentAt := func(t int64) {
		if c := compartmentAt(t); !slices.Contains(readCompartments, c) {
			readCompartments = append(readCompartments, c)
		}
	}
	for _, s := range series.Samples {
		addCompartmentAt(s.TimestampMs)
	}
	for _, h := range series.Histograms {
		addCompartmentAt(h.Timestamp)
	}
	for _, e := range series.Exemplars {
		addCompartmentAt(e.TimestampMs)
	}

	// createdTimestampCompartment is the only read compartment that gets the created timestamp. The
	// original series keeps the items of this read compartment. When no sample or histogram can use the
	// created timestamp, it does not matter which part keeps it.
	createdTimestampCompartment := readCompartments[0]
	if t, ok := firstTimestampAfterCreated(series.TimeSeries); ok {
		createdTimestampCompartment = compartmentAt(t)
	}

	// For each other read compartment, make a copy of the series with only the items of that read
	// compartment. Only the original series keeps the created timestamp and the start timestamps, so
	// only one read compartment gets them. The start timestamp of a sample or histogram is usually the
	// created timestamp of the series.
	for _, c := range readCompartments {
		if c == createdTimestampCompartment {
			continue
		}
		part := mimirpb.DeepCopyTimeseries(mimirpb.PreallocTimeseries{}, *series, true, true)
		part.CreatedTimestamp = 0
		keepItemsOfReadCompartment(part.TimeSeries, c, compartmentAt)
		for i := range part.Samples {
			part.Samples[i].StartTimestamp = 0
		}
		for i := range part.Histograms {
			part.Histograms[i].StartTimestamp = 0
		}
		additionalParts = append(additionalParts, part)
	}
	// Keep only the items of createdTimestampCompartment in the original series.
	// The removed items make the cached wire bytes of the original series incorrect, so clear them.
	keepItemsOfReadCompartment(series.TimeSeries, createdTimestampCompartment, compartmentAt)
	series.SamplesUpdated()
	series.HistogramsUpdated()
	return additionalParts
}

// firstTimestampAfterCreated returns the timestamp of the earliest sample or histogram of series that is
// not older than the created timestamp of series. The ingesters and the block-builders use the created
// timestamp only with this sample or histogram, never with an exemplar. It returns false when series has
// no such sample or histogram.
func firstTimestampAfterCreated(series *mimirpb.TimeSeries) (first int64, ok bool) {
	first = math.MaxInt64
	for _, s := range series.Samples {
		if s.TimestampMs >= series.CreatedTimestamp && s.TimestampMs <= first {
			first, ok = s.TimestampMs, true
		}
	}
	for _, h := range series.Histograms {
		if h.Timestamp >= series.CreatedTimestamp && h.Timestamp <= first {
			first, ok = h.Timestamp, true
		}
	}
	return first, ok
}

// seriesInMoreThanOneCompartmentEpoch returns the indexes of the series of req that have samples,
// histograms or exemplars in more than one compartment epoch. It returns nil when there are none.
func seriesInMoreThanOneCompartmentEpoch(routers *compartments.EpochRouters, req *mimirpb.WriteRequest) []int {
	var indexes []int
	// epochMinT and epochMaxT are the time range of the last compartment epoch that was looked up.
	// The initial time range is empty, so the first series with timestamps looks up its compartment
	// epoch. Usually all the timestamps of a request are in one compartment epoch, so one lookup for
	// the request is sufficient.
	epochMinT, epochMaxT := int64(math.MaxInt64), int64(math.MinInt64)
	for i, ts := range req.Timeseries {
		minT, maxT, ok := seriesTimeRange(ts.TimeSeries)
		// A series in the time range of the last compartment epoch is in one compartment epoch.
		if !ok || (minT >= epochMinT && maxT <= epochMaxT) {
			continue
		}
		// The series is in more than one compartment epoch when its latest timestamp is after the end
		// of the compartment epoch of its earliest timestamp.
		epochMinT, epochMaxT = routers.EpochTimeRangeAt(minT)
		if maxT > epochMaxT {
			indexes = append(indexes, i)
		}
	}
	return indexes
}

// seriesTimeRange returns the earliest and the latest timestamp of the samples, histograms and
// exemplars of series. It returns false when series has no samples, histograms and exemplars.
func seriesTimeRange(series *mimirpb.TimeSeries) (minT, maxT int64, ok bool) {
	minT, maxT = math.MaxInt64, math.MinInt64
	for _, s := range series.Samples {
		minT, maxT = min(minT, s.TimestampMs), max(maxT, s.TimestampMs)
	}
	for _, h := range series.Histograms {
		minT, maxT = min(minT, h.Timestamp), max(maxT, h.Timestamp)
	}
	for _, e := range series.Exemplars {
		minT, maxT = min(minT, e.TimestampMs), max(maxT, e.TimestampMs)
	}
	return minT, maxT, minT <= maxT
}

// keepItemsOfReadCompartment removes the samples, histograms and exemplars of series that compartmentAt
// does not route to the read compartment.
func keepItemsOfReadCompartment(series *mimirpb.TimeSeries, compartment int, compartmentAt func(t int64) int) {
	series.Samples = slices.DeleteFunc(series.Samples, func(s mimirpb.Sample) bool {
		return compartmentAt(s.TimestampMs) != compartment
	})
	series.Histograms = slices.DeleteFunc(series.Histograms, func(h mimirpb.Histogram) bool {
		return compartmentAt(h.Timestamp) != compartment
	})
	series.Exemplars = slices.DeleteFunc(series.Exemplars, func(e mimirpb.Exemplar) bool {
		return compartmentAt(e.TimestampMs) != compartment
	})
}

// seriesTimestamp returns the timestamp of the first sample, histogram or exemplar of series. After
// splitSeriesByReadCompartment, all the timestamps of a series route it to the same read compartment, so
// the first timestamp is sufficient. It returns false when series has no samples, histograms and
// exemplars.
func seriesTimestamp(series *mimirpb.TimeSeries) (int64, bool) {
	switch {
	case len(series.Samples) > 0:
		return series.Samples[0].TimestampMs, true
	case len(series.Histograms) > 0:
		return series.Histograms[0].Timestamp, true
	case len(series.Exemplars) > 0:
		return series.Exemplars[0].TimestampMs, true
	}
	return 0, false
}

// indexesByReadCompartment returns the indexes of the series and the metadata of req in each read
// compartment, in the index space of mimirpb.WriteRequest.ForIndexes: the series first, then the
// metadata from initialMetadataIndex. A read compartment without series and metadata has no indexes.
// The series must have been prepared by removeSeriesWithoutTimestamps and splitSeriesByReadCompartment.
// Metadata has no timestamp, so it uses the compartment epoch of the current time.
func indexesByReadCompartment(routers *compartments.EpochRouters, userID string, req *mimirpb.WriteRequest) (indexes [][]int, initialMetadataIndex int) {
	initialMetadataIndex = len(req.Timeseries)
	indexes = make([][]int, routers.MaxNumCompartments())

	for i, ts := range req.Timeseries {
		// UnsafeMetricNameFromLabelAdapters returns a reference into the pooled request buffer. It is
		// safe here because CompartmentForSeries only hashes the string and never retains it. A missing
		// __name__ yields an empty metric name, which deterministically maps to a compartment.
		metricName, _ := extract.UnsafeMetricNameFromLabelAdapters(ts.Labels)
		timestamp, _ := seriesTimestamp(ts.TimeSeries)
		compartment := routers.RouterAt(timestamp).CompartmentForSeries(userID, metricName, ts.Labels)
		indexes[compartment] = append(indexes[compartment], i)
	}

	metadataRouter := routers.RouterAt(time.Now().UnixMilli())
	for i, m := range req.Metadata {
		compartment := metadataRouter.CompartmentForMetric(userID, m.MetricFamilyName)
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
			limitErr.rejectedSamples += compartmentLimitErr.rejectedSamples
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
		return newActiveSeriesLimitedInReadCompartmentsError(totalSeries, limitErr.rejectedSeriesFromThisRequest, limitErr.httpStatusCode, limitErr.rejectedSamples)
	}
	return nil
}
