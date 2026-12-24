// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"math"
	"slices"
	"sync"
	"time"

	"github.com/grafana/dskit/tenant"

	"github.com/grafana/mimir/pkg/compartments"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/usagetracker/usagetrackerclient"
	"github.com/grafana/mimir/pkg/util/extract"
)

// compartmentTokens holds the partition-ring tokens for all series and metadata items of a write
// request that belong to a single read compartment.
type compartmentTokens struct {
	compartmentID int      // Read compartment ID; selects the per-compartment partition ring.
	topic         string   // Kafka topic for this compartment.
	indexes       []int    // Indexes into the combined series+metadata of the WriteRequest.
	tokens        []uint32 // Parallel to indexes: partition-ring tokens.
}

// writeRequestIndexes maps token-level indexes (as returned by the per-partition grouping) back to
// the original WriteRequest indexes.
func (ct *compartmentTokens) writeRequestIndexes(tokenIndexes []int) []int {
	result := make([]int, len(tokenIndexes))
	for i, ti := range tokenIndexes {
		result[i] = ct.indexes[ti]
	}
	return result
}

// splitSeriesByReadCompartment splits each series of req that has samples, histograms or exemplars
// with timestamps in compartment epochs that route the series to different read compartments.
// The original series keeps its created timestamp. The ingesters and the block-builders use the created
// timestamp only with the first sample or histogram after it, never with an exemplar. So the original
// series keeps the items of the read compartment of its earliest sample or histogram that is not older
// than the created timestamp.
// For each other read compartment, a copy of the series without the created timestamp gets the items
// of that read compartment. The copies are directly after the original series in req.Timeseries. It
// returns the number of series that it split.
//
// TODO: A later optimization could route each series to its read compartment only once per request.
// With compartments enabled, three steps currently route each series separately:
// groupSeriesHashesByReadCompartment, getCompartmentTokensForWriteRequest, and
// filterOutRejectedSeriesInReadCompartments when the max series limit rejects series. Each step scans
// the labels for the metric name, finds the compartment epoch with a binary search, and hashes the
// tenant and the metric name. In a migration compartment epoch, it also hashes all the labels of a
// series that moves.
//
// With the optimization, prePushSplitSeriesByReadCompartmentMiddleware could take one routers
// snapshot. It would keep a pooled slice of read compartments on the Request, with one entry for the
// read compartment of each entry of req.Timeseries. The three steps would then read the slice of read
// compartments instead of routing the series. The Kafka grouping could also use the series count of
// each read compartment to allocate its slices with the exact size. The optimization would remove the
// repeated label scans, hashes and binary searches. All the steps would use the same routers snapshot.
func splitSeriesByReadCompartment(routers *compartments.EpochRouters, userID string, req *mimirpb.WriteRequest) int {
	// With one compartment epoch, all the timestamps route a series to the same read compartment.
	if routers.NumEpochs() <= 1 {
		return 0
	}

	// readCompartments and readCompartmentsFound together form a set of the read compartments of a series.
	var (
		readCompartments      []int
		readCompartmentsFound [compartments.MaxReadCompartments]bool
		numSplitSeries        int
	)

	// timeseries is the new req.Timeseries, in which the parts of a split series are directly after that
	// series. next is the index of the first series of req.Timeseries that is not in timeseries yet. parts
	// has the parts of the current series. Inserting the parts into req.Timeseries instead would move all
	// the later series again for each split series.
	var (
		timeseries []mimirpb.PreallocTimeseries
		parts      []mimirpb.PreallocTimeseries
		next       int
	)

	// Loop over the series that have timestamps in more than one compartment epochs.
	// In the vast majority of cases, all the timestamps of a request are in one compartment epoch, so
	// this loop has zero iterations.
	for _, i := range seriesInMoreThanOneCompartmentEpoch(routers, req) {
		// Remove the read compartments of the previous series.
		for _, c := range readCompartments {
			readCompartmentsFound[c] = false
		}
		readCompartments = readCompartments[:0]

		series := req.Timeseries[i].TimeSeries
		metricName, _ := extract.UnsafeMetricNameFromLabelAdapters(series.Labels)

		// compartmentAt returns the read compartment of the series at the timestamp t. Each compartment
		// epoch has a different Router. Consecutive items are usually in the same compartment epoch, so
		// compartmentAt routes the series again only when the Router changes.
		var (
			lastRouter      *compartments.Router
			lastCompartment int
		)
		compartmentAt := func(t int64) int {
			if router := routers.RouterAt(t); router != lastRouter {
				lastRouter = router
				lastCompartment = router.CompartmentForSeries(userID, metricName, series.Labels)
			}
			return lastCompartment
		}

		// seriesCompartment is the read compartment of the original series, which keeps the created
		// timestamp. It is the read compartment of the earliest sample or histogram that is not older than
		// the created timestamp.
		var (
			minT              = int64(math.MaxInt64)
			seriesCompartment = -1
		)
		// addCompartmentAt adds the read compartment of the timestamp t to readCompartments, if it is not
		// there yet. It also keeps the read compartment of the earliest timestamp for which
		// canKeepCreatedTimestamp is true in seriesCompartment.
		addCompartmentAt := func(t int64, canKeepCreatedTimestamp bool) {
			c := compartmentAt(t)
			if canKeepCreatedTimestamp && t < minT {
				minT, seriesCompartment = t, c
			}
			if !readCompartmentsFound[c] {
				readCompartmentsFound[c] = true
				readCompartments = append(readCompartments, c)
			}
		}
		// Find the read compartments of all the items of the series.
		for _, s := range series.Samples {
			addCompartmentAt(s.TimestampMs, s.TimestampMs >= series.CreatedTimestamp)
		}
		for _, h := range series.Histograms {
			addCompartmentAt(h.Timestamp, h.Timestamp >= series.CreatedTimestamp)
		}
		for _, e := range series.Exemplars {
			addCompartmentAt(e.TimestampMs, false)
		}
		// Neighbouring compartment epochs can route the series to the same read compartment.
		if len(readCompartments) <= 1 {
			continue
		}
		numSplitSeries++
		// No sample or histogram can use the created timestamp, so it does not matter which part keeps it.
		if seriesCompartment < 0 {
			seriesCompartment = readCompartments[0]
		}

		// For each other read compartment, make a copy of the series with only the items of that read
		// compartment. Only the original series keeps the created timestamp, so only one read compartment
		// gets it.
		parts = parts[:0]
		for _, c := range readCompartments {
			if c == seriesCompartment {
				continue
			}
			part := mimirpb.DeepCopyTimeseries(mimirpb.PreallocTimeseries{}, req.Timeseries[i], true, true)
			part.CreatedTimestamp = 0
			keepItemsOfReadCompartment(part.TimeSeries, c, compartmentAt)
			parts = append(parts, part)
		}
		// Keep only the items of seriesCompartment in the original series.
		// The removed items make the cached wire bytes of the original series incorrect, so clear them.
		keepItemsOfReadCompartment(series, seriesCompartment, compartmentAt)
		req.Timeseries[i].SamplesUpdated()
		req.Timeseries[i].HistogramsUpdated()

		// Put the parts directly after the original series. It would be simpler to append them to the end of
		// the request, but that can lose samples. The request can have a later series with the same labels
		// and newer samples, for example after a restart of an OTLP counter, and the parts would then be
		// behind it. The ingesters append the samples in the order of the request. With the default
		// out-of-order time window of 0, TSDB silently drops a sample that is older than a previous sample of
		// the same series, so it would drop the samples of the parts.
		// See TestSplitSeriesByReadCompartment_KeepsSampleOrderOfSeriesWithSameLabels.
		timeseries = append(timeseries, req.Timeseries[next:i+1]...)
		timeseries = append(timeseries, parts...)
		next = i + 1
	}
	if numSplitSeries > 0 {
		req.Timeseries = append(timeseries, req.Timeseries[next:]...)
	}
	return numSplitSeries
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

// seriesReadCompartment returns the read compartment of the series with the labels seriesLabels at the
// timestamp t.
func seriesReadCompartment(routers *compartments.EpochRouters, userID string, seriesLabels []mimirpb.LabelAdapter, t int64) int {
	// UnsafeMetricNameFromLabelAdapters returns a reference into the pooled request buffer. It is
	// safe here because CompartmentForSeries only hashes the string and never retains it. A missing
	// __name__ yields an empty metric name, which deterministically maps to a compartment.
	metricName, _ := extract.UnsafeMetricNameFromLabelAdapters(seriesLabels)
	return routers.RouterAt(t).CompartmentForSeries(userID, metricName, seriesLabels)
}

// getCompartmentTokensForWriteRequest groups the request's series and metadata by read compartment,
// computing the partition-ring token of each item. It is only called when compartments are enabled
// (topicRouter is never nil). The series must have been split by splitSeriesByReadCompartment. A series
// without samples, histograms and exemplars has nothing to write, so it is in no group. Metadata has no
// timestamp, so it uses the compartment epoch of the current time.
//
// It returns the grouped tokens and the index at which metadata starts in the combined series+metadata
// index space (i.e. len(req.Timeseries)).
func getCompartmentTokensForWriteRequest(topicRouter *compartments.TopicRouter, routers *compartments.EpochRouters, userID string, req *mimirpb.WriteRequest) ([]compartmentTokens, int) {
	initialMetadataIndex := len(req.Timeseries)
	now := time.Now().UnixMilli()

	numCompartments := topicRouter.NumCompartments()
	byCompartment := make([]compartmentTokens, numCompartments)
	for c := range byCompartment {
		byCompartment[c].compartmentID = c
		byCompartment[c].topic = topicRouter.TopicForCompartment(c)
	}

	for i, ts := range req.Timeseries {
		t, ok := seriesTimestamp(ts.TimeSeries)
		if !ok {
			continue
		}
		ct := &byCompartment[seriesReadCompartment(routers, userID, ts.Labels, t)]
		ct.indexes = append(ct.indexes, i)
		ct.tokens = append(ct.tokens, tokenForLabels(userID, ts.Labels))
	}

	metadataRouter := routers.RouterAt(now)
	for i, m := range req.Metadata {
		ct := &byCompartment[metadataRouter.CompartmentForMetric(userID, m.MetricFamilyName)]
		ct.indexes = append(ct.indexes, initialMetadataIndex+i)
		ct.tokens = append(ct.tokens, tokenForMetadata(userID, m.MetricFamilyName))
	}

	// Drop empty compartments, keeping the original compartment IDs on the remaining entries.
	filtered := byCompartment[:0]
	for i := range byCompartment {
		if len(byCompartment[i].indexes) > 0 {
			filtered = append(filtered, byCompartment[i])
		}
	}
	return filtered, initialMetadataIndex
}

// groupSeriesHashesScratch holds the scratch buffers of groupSeriesHashesByReadCompartment.
type groupSeriesHashesScratch struct {
	offsets []int
	// seriesCompartments is a uint8 because compartments.Config.Validate caps the number of read
	// compartments at compartments.MaxReadCompartments.
	seriesCompartments []uint8
}

var groupSeriesHashesScratchPool = sync.Pool{
	New: func() any { return &groupSeriesHashesScratch{} },
}

// groupSeriesHashesByReadCompartment groups seriesHashes by the read compartment of each series in
// timeseries. The series must have been split by splitSeriesByReadCompartment. A series without
// samples, histograms and exemplars is in no group, because the ingesters do not create it. Each group
// is treated by the usage-tracker client as a separate user. The groups are ordered by ascending
// compartment ID and share one backing array for the hashes. It also returns the read compartment of
// each group.
func groupSeriesHashesByReadCompartment(routers *compartments.EpochRouters, compartmentsCfg compartments.Config, userID string, metadata tenant.Metadata, timeseries []mimirpb.PreallocTimeseries, seriesHashes []uint64) (seriesHashesByReadCompartment []usagetrackerclient.UserSeries, readCompartments []int) {
	numCompartments := compartmentsCfg.Read.NumCompartments

	scratch := groupSeriesHashesScratchPool.Get().(*groupSeriesHashesScratch)
	defer groupSeriesHashesScratchPool.Put(scratch)
	scratch.offsets = slices.Grow(scratch.offsets[:0], numCompartments)[:numCompartments]
	scratch.seriesCompartments = slices.Grow(scratch.seriesCompartments[:0], len(timeseries))[:len(timeseries)]
	offsets, seriesCompartments := scratch.offsets, scratch.seriesCompartments

	// Find the read compartment of each series. At first, offsets holds the number of series of each
	// compartment.
	clear(offsets)
	for i, ts := range timeseries {
		t, ok := seriesTimestamp(ts.TimeSeries)
		if !ok {
			continue
		}
		compartment := seriesReadCompartment(routers, userID, ts.Labels, t)
		seriesCompartments[i] = uint8(compartment)
		offsets[compartment]++
	}

	// Reserve one contiguous slice of the shared hashes array for each non-empty compartment, in
	// ascending compartment order. Then offsets[compartment] is the first free slot of that slice.
	hashes := make([]uint64, len(seriesHashes))
	seriesHashesByReadCompartment = make([]usagetrackerclient.UserSeries, 0, numCompartments)
	readCompartments = make([]int, 0, numCompartments)
	start := 0
	for compartment, count := range offsets {
		offsets[compartment] = start
		if count > 0 {
			end := start + count
			seriesHashesByReadCompartment = append(seriesHashesByReadCompartment, usagetrackerclient.UserSeries{
				UserID: compartmentsCfg.ReadCompartmentTenantID(userID, metadata, compartment),
				Series: hashes[start:end:end],
			})
			readCompartments = append(readCompartments, compartment)
			start = end
		}
	}

	// Write each series hash into the next free slot of its compartment. Within a compartment the
	// hashes keep the order of the original request.
	for i, hash := range seriesHashes {
		if _, ok := seriesTimestamp(timeseries[i].TimeSeries); !ok {
			continue
		}
		compartment := seriesCompartments[i]
		hashes[offsets[compartment]] = hash
		offsets[compartment]++
	}

	return seriesHashesByReadCompartment, readCompartments
}

// readCompartmentSeriesHash is the hash of a series in a read compartment.
type readCompartmentSeriesHash struct {
	readCompartment int
	seriesHash      uint64
}

// filterOutRejectedSeriesInReadCompartments is like filterOutRejectedSeries, but it filters out a series
// only when its hash is rejected in the read compartment of the series, because the parts of a split
// series have the same hash in different read compartments. rejectedHashesByReadCompartment[i] holds the
// hashes rejected in the read compartment readCompartments[i]. routers must be the routers that grouped
// the series hashes by read compartment, so that each series is in the same read compartment. A series
// without samples, histograms and exemplars is not tracked, so it is never filtered out.
func filterOutRejectedSeriesInReadCompartments(req *mimirpb.WriteRequest, seriesHashes []uint64, readCompartments []int, rejectedHashesByReadCompartment [][]uint64, routers *compartments.EpochRouters, userID string) int {
	rejectedSeriesHashes := make(map[readCompartmentSeriesHash]struct{})
	for i, hashes := range rejectedHashesByReadCompartment {
		for _, hash := range hashes {
			rejectedSeriesHashes[readCompartmentSeriesHash{readCompartment: readCompartments[i], seriesHash: hash}] = struct{}{}
		}
	}

	discardedSamples := 0
	o := 0
	for i := range req.Timeseries {
		isRejected := false
		if t, ok := seriesTimestamp(req.Timeseries[i].TimeSeries); ok {
			compartment := seriesReadCompartment(routers, userID, req.Timeseries[i].Labels, t)
			_, isRejected = rejectedSeriesHashes[readCompartmentSeriesHash{readCompartment: compartment, seriesHash: seriesHashes[i]}]
		}
		if !isRejected {
			req.Timeseries[o] = req.Timeseries[i]
			o++
			continue
		}

		discardedSamples += len(req.Timeseries[i].Samples) + len(req.Timeseries[i].Histograms)
		mimirpb.ReusePreallocTimeseries(&req.Timeseries[i])
	}

	req.Timeseries = req.Timeseries[:o]
	return discardedSamples
}
