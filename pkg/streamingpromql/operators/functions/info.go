// SPDX-License-Identifier: AGPL-3.0-only

package functions

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/grafana/regexp"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	model_timestamp "github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/schema"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/grafana/mimir/pkg/streamingpromql/operators/selectors"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
)

type DataLabelSelector struct {
	*selectors.InstantVectorSelector
}

// identifyingLabels are the labels we consider as identifying for info metrics.
// Currently hard coded, so we don't need knowledge of individual info metrics.
var identifyingLabels = []string{"instance", "job"}

// innerSeriesKey is the sentinel label sets hash used to represent the original, un-enriched
// inner series (i.e. no matching info series contributes any labels).
const innerSeriesKey = "inner"

// labelSetsHashID identifies an interned group hash, so that samples can be routed to output series by comparing
// integers rather than strings.
type labelSetsHashID uint32

const innerSeriesHashID labelSetsHashID = 0

// infoMetricIndex numbers the distinct info metric names of the info series, in the order that they are first seen.
type infoMetricIndex int

// infoSeriesIndex is the position of an info series in infoSignature.series.
type infoSeriesIndex int

// noInfoSeries means that no info series is chosen.
const noInfoSeries infoSeriesIndex = -1

// infoSeries is an info series whose samples are kept until all info series with its signature have been read.
type infoSeries struct {
	labels labels.Labels
	// metricIndex identifies the info metric of the series. At each timestamp, only one series per info metric is used.
	metricIndex infoMetricIndex
	floats      []promql.FPoint
}

// infoSignatureKey is the signature of a series: its encoded identifying labels, without the metric name. Inner series
// are enriched with the info series that have the same signature.
type infoSignatureKey string

// infoSignature holds what is known about the info series that have the same infoSignatureKey.
type infoSignature struct {
	// series holds the info series read so far, in the order that the info selector returned them. The
	// samples are only needed until the last of them has been read, when the transitions can be found.
	series []infoSeries
	// remainingSeries is the number of info series with this signature that have not been read yet.
	remainingSeries int

	// labelSetsByHash holds the distinct groups of info series: label sets hash:info series labels.
	// It is nil if no info series with this signature has a sample, and once SeriesMetadata has returned.
	labelSetsByHash map[string][]labels.Labels
	// transitions records the timestamps where the group of info series changes. From each transition's
	// timestamp until the next transition, inner series with this signature are enriched with that group.
	// This is much smaller than the samples, as the group usually only changes a few times in a query.
	transitions []infoGroupTransition
}

func (s *infoSignature) returnSamplesToPool(memoryConsumptionTracker *limiter.MemoryConsumptionTracker) {
	for i := range s.series {
		types.FPointSlicePool.Put(&s.series[i].floats, memoryConsumptionTracker)
	}
}

// infoGroupTransition records that, from timestamp t until the next transition, inner series with a signature are
// enriched with the group of info series identified by hashID. innerSeriesHashID means they are not enriched.
type infoGroupTransition struct {
	t      int64
	hashID labelSetsHashID
}

// infoOutputIndex maps a group of info series to the output series it produces for one inner series. Each inner
// series only has a few groups, so looking them up in a slice is cheaper than in a map.
type infoOutputIndex struct {
	hashID labelSetsHashID
	index  int
}

// infoOutputMapping describes how one inner series's samples are routed to its output series.
type infoOutputMapping struct {
	// indexes maps each active group hashID to an index in [0, count). Multiple hashIDs can share
	// an index when distinct groups project to the same final labelset for this inner series.
	indexes []infoOutputIndex
	// count is the number of distinct output series emitted by SeriesMetadata for this inner series.
	count int
}

// infoGroupWalker walks the samples of the info series of one signature in timestamp order. At each timestamp where
// at least one of the series has a sample, it finds the group of info series that enriches inner series at that
// timestamp: for each info metric, the series with the newest original sample timestamp.
type infoGroupWalker struct {
	signature *infoSignature

	// requestedDataLabels are the sorted unique non-metadata label names requested by the data-label
	// selector, or empty when no data labels are requested (e.g. an omitted or metadata-only selector).
	requestedDataLabels []string
	// hashBuf is a reusable buffer for makeLabelSetsHash.
	hashBuf []byte

	// nextSamples is indexed by infoSeriesIndex: the index of the next sample to read from each info series.
	nextSamples []int

	// winners and previousWinners are indexed by infoMetricIndex: the series of each info metric in the group at
	// the current and the previous timestamp.
	winners         []infoMetricWinner
	previousWinners []infoSeriesIndex
	started         bool

	// labelSets and hash describe the group at the timestamp that next last returned.
	labelSets []labels.Labels
	hash      string
}

// infoMetricWinner is the series of one info metric in the group at a timestamp.
type infoMetricWinner struct {
	series infoSeriesIndex // noInfoSeries if no series of the info metric has a sample at the timestamp.
	// originalT is the original timestamp of the series' sample at the timestamp, used to choose the newest series
	// when several series of the info metric have a sample at the timestamp.
	originalT int64
}

func (w *infoGroupWalker) reset(signature *infoSignature, metricCount int) {
	w.signature = signature
	w.nextSamples = resizeAndClear(w.nextSamples, len(signature.series))
	w.winners = resizeAndClear(w.winners, metricCount)
	w.previousWinners = resizeAndClear(w.previousWinners, metricCount)
	w.started = false
	w.hash = ""
}

func resizeAndClear[T any](s []T, size int) []T {
	if cap(s) < size {
		return make([]T, size)
	}

	s = s[:size]
	clear(s)
	return s
}

// next advances to the next timestamp at which at least one of the info series has a sample, and returns it.
// ok is false once all samples have been read. changed reports whether the group at the timestamp is different
// to the group at the previous timestamp, in which case labelSets and hash have been updated.
func (w *infoGroupWalker) next() (ts int64, changed bool, ok bool, err error) {
	ts = math.MaxInt64
	for seriesIndex, series := range w.signature.series {
		if sampleIndex := w.nextSamples[seriesIndex]; sampleIndex < len(series.floats) && series.floats[sampleIndex].T < ts {
			ts = series.floats[sampleIndex].T
			ok = true
		}
	}

	if !ok {
		return 0, false, false, nil
	}

	for metricIndex := range w.winners {
		w.previousWinners[metricIndex] = w.winners[metricIndex].series
		w.winners[metricIndex] = infoMetricWinner{series: noInfoSeries}
	}

	for seriesIndex := range w.signature.series {
		series := &w.signature.series[seriesIndex]
		sampleIndex := w.nextSamples[seriesIndex]
		if sampleIndex >= len(series.floats) || series.floats[sampleIndex].T != ts {
			continue
		}

		w.nextSamples[seriesIndex]++
		// The info selector returns the original sample timestamp, in seconds, as the sample value.
		originalT := int64(series.floats[sampleIndex].F * 1000)
		winner := &w.winners[series.metricIndex]

		// If a series of the same info metric has a sample at this timestamp too, keep the one with the newest
		// original timestamp. Error out if the original timestamps are the same, unless the selector requested
		// specific data labels and both series agree on all of them.
		if winner.series != noInfoSeries {
			if winner.originalT == originalT {
				agree := len(w.requestedDataLabels) > 0
				for _, name := range w.requestedDataLabels {
					if w.signature.series[winner.series].labels.Get(name) != series.labels.Get(name) {
						agree = false
						break
					}
				}
				if agree {
					continue
				}
				return 0, false, false, fmt.Errorf("found duplicate series for info metric: existing %s, new %s, @ %d (%s)", w.signature.series[winner.series].labels.String(), series.labels.String(), ts, model_timestamp.Time(ts).Format(time.RFC3339Nano))
			} else if winner.originalT > originalT {
				continue
			}
		}

		*winner = infoMetricWinner{series: infoSeriesIndex(seriesIndex), originalT: originalT}
	}

	// The group only depends on which series are chosen (and, when data labels are constrained,
	// their values for those labels), not on their original timestamps.
	winnersChanged := !w.started
	for metricIndex, winner := range w.winners {
		if winner.series != w.previousWinners[metricIndex] {
			winnersChanged = true
			break
		}
	}

	if winnersChanged {
		w.labelSets = w.labelSets[:0]
		for _, winner := range w.winners {
			if winner.series != noInfoSeries {
				w.labelSets = append(w.labelSets, w.signature.series[winner.series].labels)
			}
		}
		var newHash string
		newHash, w.hashBuf = makeLabelSetsHash(w.labelSets, w.requestedDataLabels, w.hashBuf)
		changed = !w.started || newHash != w.hash
		w.hash = newHash
	}
	w.started = true

	return ts, changed, true, nil
}

// infoGroupLookup returns the label sets hash ID of the group of info series of one signature, for each of an
// increasing sequence of timestamps.
type infoGroupLookup struct {
	transitions []infoGroupTransition
	next        int
	hashID      labelSetsHashID
}

// reset prepares to look up the groups of signature, which is nil if no info series can enrich the inner series.
func (l *infoGroupLookup) reset(signature *infoSignature) {
	l.transitions = nil
	if signature != nil {
		l.transitions = signature.transitions
	}
	l.next = 0
	l.hashID = innerSeriesHashID
}

// at returns the label sets hash ID of the group at t, or innerSeriesHashID if no info series has a sample at t.
// t must not be less than t in the previous call.
func (l *infoGroupLookup) at(t int64) labelSetsHashID {
	for l.next < len(l.transitions) && l.transitions[l.next].t <= t {
		l.hashID = l.transitions[l.next].hashID
		l.next++
	}

	return l.hashID
}

type InfoFunction struct {
	Inner                    types.InstantVectorOperator
	Info                     *DataLabelSelector
	MemoryConsumptionTracker *limiter.MemoryConsumptionTracker

	timeRange          types.QueryTimeRange
	expressionPosition posrange.PositionRange

	// dedicated buffer for signatureKey
	sigBuf []byte
	// signature key:index in signatures, for the signatures of inner series that can be enriched; nil once
	// SeriesMetadata has returned
	signatureIndexes map[infoSignatureKey]int
	signatures       []infoSignature
	// number of distinct info metric names among the info series
	infoMetricCount int
	// looks up the group of info series for each sample of the current inner series
	groups infoGroupLookup
	// inner series index - output series mapping for each group of info series, in the order returned by SeriesMetadata
	outputMappings []infoOutputMapping
	// inner series index - signature of the inner series, or nil if it can't be enriched
	innerSignatures []*infoSignature
	// stored series results for current inner series, by output series index
	storedSeriesResults []types.InstantVectorSeriesData
	// number of float and histogram samples of each output series for current inner series, by output series index
	storedFloatCounts     []int
	storedHistogramCounts []int

	nextInnerSeriesIndex  int
	nextStoredSeriesIndex int
}

func NewInfoFunction(
	inner types.InstantVectorOperator,
	info *DataLabelSelector,
	memoryConsumptionTracker *limiter.MemoryConsumptionTracker,
	timeRange types.QueryTimeRange,
	expressionPosition posrange.PositionRange,
) *InfoFunction {
	return &InfoFunction{
		Inner:                    inner,
		Info:                     info,
		MemoryConsumptionTracker: memoryConsumptionTracker,

		timeRange:          timeRange,
		expressionPosition: expressionPosition,
	}
}

func (f *InfoFunction) SeriesMetadata(ctx context.Context, matchers types.Matchers) ([]types.SeriesMetadata, error) {
	innerMetadata, err := f.Inner.SeriesMetadata(ctx, filterInfoInnerMatchers(matchers, f.Info.Selector.Matchers))
	if err != nil {
		return nil, err
	}
	defer types.SeriesMetadataSlicePool.Put(&innerMetadata, f.MemoryConsumptionTracker)

	// Info series among the inner series are not enriched, so they must not contribute their
	// identifying labels to the info fetch matchers.
	ignoreSeries, err := f.identifyIgnoreSeries(innerMetadata, f.Info.Selector.Matchers)
	if err != nil {
		return nil, err
	}

	infoMatchers, skipQueryingInfo := f.generateInfoMatchers(innerMetadata, ignoreSeries)
	if !skipQueryingInfo {
		// If the info selector contains only negative __name__ matchers, add a synthetic
		// positive __name__=~".+_info" matcher to prevent non-info metrics from being fetched.
		// This mirrors upstream Prometheus' effectiveInfoNameMatchers logic applied at query time.
		if syntheticMatcher := syntheticInfoNameMatcher(f.Info.Selector.Matchers); syntheticMatcher != nil {
			infoMatchers = append(infoMatchers, *syntheticMatcher)
		}
	}
	var infoMetadata []types.SeriesMetadata
	if skipQueryingInfo {
		infoMetadata = []types.SeriesMetadata{}
	} else {
		infoMetadata, err = f.Info.SeriesMetadata(ctx, infoMatchers)
		if err != nil {
			return nil, err
		}
		defer types.SeriesMetadataSlicePool.Put(&infoMetadata, f.MemoryConsumptionTracker)
	}

	hashIDs, err := f.processSamplesFromInfoSeries(ctx, infoMetadata, innerMetadata, ignoreSeries)
	if err != nil {
		return nil, err
	}
	return f.combineSeriesMetadata(innerMetadata, ignoreSeries, f.Info.Selector.Matchers, hashIDs)
}

// filterInfoInnerMatchers removes matchers for labels that info() can add.
func filterInfoInnerMatchers(matchers, dataLabelMatchers types.Matchers) types.Matchers {
	dataLabelNames := make(map[string]struct{}, len(dataLabelMatchers))
	for _, matcher := range dataLabelMatchers {
		if matcher.Name != model.MetricNameLabel {
			dataLabelNames[matcher.Name] = struct{}{}
		}
	}

	// An unconstrained data selector can add any label from an info series.
	if len(dataLabelNames) == 0 {
		return nil
	}

	innerMatchers := make(types.Matchers, 0, len(matchers))
	for _, matcher := range matchers {
		if _, addedByInfo := dataLabelNames[matcher.Name]; !addedByInfo {
			innerMatchers = append(innerMatchers, matcher)
		}
	}

	return innerMatchers
}

// requestedDataLabels returns the sorted unique non-metadata label names requested by the
// data-label selector, or nil when no data labels are requested (e.g. an omitted or
// metadata-only selector).
func requestedDataLabels(dataLabelMatchers types.Matchers) []string {
	var names []string
	for _, m := range dataLabelMatchers {
		if !schema.IsMetadataLabel(m.Name) {
			names = append(names, m.Name)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// generateInfoMatchers creates matchers based on job and instance labels from inner series
// to avoid selecting all info series unnecessarily.
func (f *InfoFunction) generateInfoMatchers(innerMetadata []types.SeriesMetadata, ignoreSeries map[int]struct{}) (types.Matchers, bool) {
	total := len(innerMetadata) - len(ignoreSeries)
	if total == 0 {
		return nil, true
	}

	identifyingLabelValues := make(map[string]map[string]struct{})
	identifyingLabelPresent := make(map[string]int)
	for _, labelName := range identifyingLabels {
		identifyingLabelValues[labelName] = make(map[string]struct{})
	}

	for i, metadata := range innerMetadata {
		if _, ignore := ignoreSeries[i]; ignore {
			continue
		}
		for _, labelName := range identifyingLabels {
			if value := metadata.Labels.Get(labelName); value != "" {
				identifyingLabelValues[labelName][value] = struct{}{}
				identifyingLabelPresent[labelName]++
			}
		}
	}

	var matchers types.Matchers

	for _, labelName := range identifyingLabels {
		values := identifyingLabelValues[labelName]
		if len(values) == 0 {
			// No inner series have this identifying label; skip generating a matcher
			// for it but continue processing other labels. Only skip querying info
			// entirely if no identifying labels have any values at all.
			continue
		}

		// When a label is present on only some inner series, info series that lack it (matching an
		// inner series on the other identifying label) must still be fetched, so the matcher also
		// accepts the empty value. Extra cross-pairs are removed by the signature join below.
		mixed := identifyingLabelPresent[labelName] < total

		if len(values) == 1 && !mixed {
			for value := range values {
				matchers = append(matchers, types.Matcher{
					Type:  labels.MatchEqual,
					Name:  labelName,
					Value: value,
				})
				break
			}
			continue
		}

		valueSlice := make([]string, 0, len(values)+1)
		for value := range values {
			valueSlice = append(valueSlice, regexp.QuoteMeta(value))
		}
		if mixed {
			// Empty alternative: also select info series without this label.
			valueSlice = append(valueSlice, "")
		}
		regexPattern := "(" + strings.Join(valueSlice, "|") + ")"
		matchers = append(matchers, types.Matcher{
			Type:  labels.MatchRegexp,
			Name:  labelName,
			Value: regexPattern,
		})
	}

	if len(matchers) == 0 {
		return nil, true
	}

	return matchers, false
}

// hasAnyIdentifyingLabel reports whether lset carries at least one identifying label.
func hasAnyIdentifyingLabel(lset labels.Labels) bool {
	return slices.ContainsFunc(identifyingLabels, lset.Has)
}

// signatureKey returns the infoSignatureKey of lset, as bytes that are only valid until the next call. Callers convert
// the bytes to infoSignatureKey in the map index expression, where the conversion does not allocate.
// Ensure this is only called after initializing f.sigBuf.
func (f *InfoFunction) signatureKey(lset labels.Labels) []byte {
	// BytesWithLabels requires the names to be sorted, which identifyingLabels is.
	return lset.BytesWithLabels(f.sigBuf, identifyingLabels...)
}

// processSamplesFromInfoSeries reads the info series and finds their groups for each signature. It returns the
// interned label sets hash IDs, by label sets hash.
func (f *InfoFunction) processSamplesFromInfoSeries(ctx context.Context, infoMetadata, innerMetadata []types.SeriesMetadata, ignoreSeries map[int]struct{}) (map[string]labelSetsHashID, error) {
	// Initialize dedicated buffer for signatureKey,
	// since this is also called later when a local buffer would be out of scope.
	f.sigBuf = make([]byte, 0, types.LabelBytesBufferSize)

	// Signatures of inner series that can be enriched: not ignored, with at least one identifying
	// label. An info series whose signature is absent here enriches nothing, so it is dropped below,
	// matching Prometheus (which fetches info series per inner-series presence pattern). This avoids
	// both enriching label-less series and spurious "duplicate series for info metric" errors from
	// over-fetched cross-signature series.
	f.signatureIndexes = make(map[infoSignatureKey]int, len(innerMetadata))
	for i, metadata := range innerMetadata {
		if _, ignore := ignoreSeries[i]; ignore {
			continue
		}
		if !hasAnyIdentifyingLabel(metadata.Labels) {
			continue
		}

		key := f.signatureKey(metadata.Labels)
		if _, exists := f.signatureIndexes[infoSignatureKey(key)]; !exists {
			f.signatureIndexes[infoSignatureKey(key)] = len(f.signatureIndexes)
		}
	}
	f.signatures = make([]infoSignature, len(f.signatureIndexes))

	// Find the signature and info metric of each info series before reading any samples, so that the samples of
	// a signature's info series can be returned to the pool as soon as the last of them has been read.
	type infoSeriesRef struct {
		signatureIndex int // -1 if the info series can't enrich any inner series.
		metricIndex    infoMetricIndex
	}
	// refs is indexed by the position of each info series in infoMetadata.
	refs := make([]infoSeriesRef, len(infoMetadata))
	metricIndexes := make(map[string]infoMetricIndex)
	enrichingSeriesCount := 0

	for i, metadata := range infoMetadata {
		signatureIndex, exists := f.signatureIndexes[infoSignatureKey(f.signatureKey(metadata.Labels))]
		if !exists {
			refs[i].signatureIndex = -1
			continue
		}

		metricName := metadata.Labels.Get(model.MetricNameLabel)
		metricIndex, exists := metricIndexes[metricName]
		if !exists {
			metricIndex = infoMetricIndex(len(metricIndexes))
			metricIndexes[metricName] = metricIndex
		}

		refs[i] = infoSeriesRef{signatureIndex: signatureIndex, metricIndex: metricIndex}
		f.signatures[signatureIndex].remainingSeries++
		enrichingSeriesCount++
	}

	f.infoMetricCount = len(metricIndexes)

	// Share one allocation between the series of all signatures.
	allSeries := make([]infoSeries, enrichingSeriesCount)
	for i := range f.signatures {
		signature := &f.signatures[i]
		signature.series = allSeries[:0:signature.remainingSeries]
		allSeries = allSeries[signature.remainingSeries:]
	}

	hashIDs := map[string]labelSetsHashID{innerSeriesKey: innerSeriesHashID}
	walker := infoGroupWalker{requestedDataLabels: requestedDataLabels(f.Info.Selector.Matchers)}

	for i, metadata := range infoMetadata {
		// Read all samples for this info series.
		d, err := f.Info.NextSeries(ctx)
		if err != nil {
			return nil, err
		}

		// Drop info series that match no enrichable inner series. Samples were read above to keep
		// the info series stream aligned with infoMetadata.
		ref := refs[i]
		if ref.signatureIndex < 0 {
			types.PutInstantVectorSeriesData(d, f.MemoryConsumptionTracker)
			continue
		}

		// Error out if we get histograms for an info metric.
		if len(d.Histograms) > 0 {
			types.PutInstantVectorSeriesData(d, f.MemoryConsumptionTracker)
			return nil, fmt.Errorf("info(): expected an info metric with float samples, but got %d float samples and %d histogram samples in series %s", len(d.Floats), len(d.Histograms), metadata.Labels)
		}

		types.HPointSlicePool.Put(&d.Histograms, f.MemoryConsumptionTracker)
		signature := &f.signatures[ref.signatureIndex]
		if len(d.Floats) == 0 {
			types.FPointSlicePool.Put(&d.Floats, f.MemoryConsumptionTracker)
		} else {
			signature.series = append(signature.series, infoSeries{labels: metadata.Labels, metricIndex: ref.metricIndex, floats: d.Floats})
		}

		signature.remainingSeries--
		if signature.remainingSeries == 0 {
			if err := signature.complete(&walker, f.infoMetricCount, f.timeRange.IntervalMilliseconds, hashIDs, f.MemoryConsumptionTracker); err != nil {
				return nil, err
			}
		}
	}

	return hashIDs, nil
}

// complete finds the groups of the info series of s once all of them have been read, records where the group
// changes in s.transitions, and returns the samples of the info series to the pool. hashIDs interns the label sets
// hashes of the groups, and is shared by all signatures of the query. interval is the step of the query.
func (s *infoSignature) complete(walker *infoGroupWalker, metricCount int, interval int64, hashIDs map[string]labelSetsHashID, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) error {
	if len(s.series) == 0 {
		return nil
	}

	walker.reset(s, metricCount)
	s.labelSetsByHash = make(map[string][]labels.Labels)
	// Most signatures have one transition where the info series start and one after they end.
	s.transitions = make([]infoGroupTransition, 0, 2)
	hashID := innerSeriesHashID
	previousT := int64(0)
	started := false

	for {
		t, changed, ok, err := walker.next()
		if err != nil {
			return err
		}
		if !ok {
			break
		}

		// Info series samples are at steps of the query, so there is a gap if the previous sample was not at the
		// previous step. Inner series samples in the gap are not enriched.
		gap := started && t > previousT+interval
		if gap {
			s.transitions = append(s.transitions, infoGroupTransition{t: previousT + interval, hashID: innerSeriesHashID})
		}

		if changed {
			var exists bool
			if hashID, exists = hashIDs[walker.hash]; !exists {
				hashID = labelSetsHashID(len(hashIDs))
				hashIDs[walker.hash] = hashID
			}
			if _, exists := s.labelSetsByHash[walker.hash]; !exists {
				s.labelSetsByHash[walker.hash] = slices.Clone(walker.labelSets)
			}
		}

		if changed || gap {
			s.transitions = append(s.transitions, infoGroupTransition{t: t, hashID: hashID})
		}

		previousT = t
		started = true
	}

	if started {
		// Inner series samples after the last info series sample are not enriched.
		s.transitions = append(s.transitions, infoGroupTransition{t: previousT + interval, hashID: innerSeriesHashID})
	}

	s.returnSamplesToPool(memoryConsumptionTracker)
	s.series = nil

	return nil
}

// makeLabelSetsHash creates a hash string to identify a unique set of label sets.
// When requestedDataLabels is non-empty (sorted ascending), only those labels are hashed so
// info series that differ solely on unrequested labels share one group rather than splitting
// output series with identical projected labels. When requestedDataLabels is empty, all
// non-metadata labels are hashed (excluding __name__, __type__, and __unit__) to match what
// combineLabels projects. The result is independent of the order of labelSets.
func makeLabelSetsHash(labelSets []labels.Labels, requestedDataLabels []string, buf []byte) (string, []byte) {
	length := len(labelSets)
	if length == 0 {
		return innerSeriesKey, buf
	}

	if length == 1 {
		// Common case: a single info series contributes labels. Avoid the slice allocation and
		// sort of the general path.
		var h uint64
		if len(requestedDataLabels) == 0 {
			// HashWithoutLabels always excludes __name__; pass __type__ and __unit__ (sorted)
			// to exclude all schema.IsMetadataLabel labels.
			h, buf = labelSets[0].HashWithoutLabels(buf, model.MetricTypeLabel, model.MetricUnitLabel)
		} else {
			h, buf = labelSets[0].HashForLabels(buf, requestedDataLabels...)
		}
		return strconv.FormatUint(h, 16), buf
	}

	hashArr := make([]uint64, length)
	for i, ls := range labelSets {
		if len(requestedDataLabels) == 0 {
			hashArr[i], buf = ls.HashWithoutLabels(buf, model.MetricTypeLabel, model.MetricUnitLabel)
		} else {
			hashArr[i], buf = ls.HashForLabels(buf, requestedDataLabels...)
		}
	}

	slices.Sort(hashArr)

	b := make([]byte, 0, length*17-1)
	for idx, h := range hashArr {
		if idx > 0 {
			b = append(b, ',')
		}
		b = strconv.AppendUint(b, h, 16)
	}

	return string(b), buf
}

// identifyIgnoreSeries marks inner series that are info metrics and are to be ignored.
func (f *InfoFunction) identifyIgnoreSeries(innerMetadata []types.SeriesMetadata, dataLabelMatchers types.Matchers) (map[int]struct{}, error) {
	ignoreSeries := make(map[int]struct{})

	var infoNameMatchers []*labels.Matcher
	for _, m := range dataLabelMatchers {
		if m.Name == model.MetricNameLabel {
			matcher, err := m.ToPrometheusType()
			if err != nil {
				return nil, err
			}
			infoNameMatchers = append(infoNameMatchers, matcher)
		}
	}
	if len(infoNameMatchers) == 0 {
		return nil, nil
	}

	effectiveMatchers := effectiveInfoNameMatchers(infoNameMatchers)
	for i, s := range innerMetadata {
		name := s.Labels.Get(model.MetricNameLabel)
		if matchersMatch(effectiveMatchers, name) {
			ignoreSeries[i] = struct{}{}
		}
	}

	return ignoreSeries, nil
}

func matchersMatch(matchers []*labels.Matcher, value string) bool {
	for _, m := range matchers {
		if !m.Matches(value) {
			return false
		}
	}
	return true
}

// effectiveInfoNameMatchers mirrors upstream Prometheus logic for determining
// which __name__ matchers to use when identifying info series to ignore.
// When only negative matchers exist, a synthetic .+_info positive matcher is
// prepended, ensuring non-info metrics are never treated as info metrics.
// InsertOmittedTargetInfoSelector takes care of the case where the original
// has no __name__ matchers at all.
func effectiveInfoNameMatchers(matchers []*labels.Matcher) []*labels.Matcher {
	for _, m := range matchers {
		if m.Type == labels.MatchEqual || m.Type == labels.MatchRegexp {
			return matchers
		}
	}
	// Only negative matchers: prepend .+_info to create a contradiction for non-info names.
	return append([]*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, model.MetricNameLabel, ".+_info")}, matchers...)
}

// syntheticInfoNameMatcher returns a synthetic __name__=~".+_info" matcher if selectorMatchers
// contains only negative __name__ matchers, or nil otherwise.
// This is used to augment the info fetch query so that non-info metrics are not selected,
// mirroring upstream Prometheus' effectiveInfoNameMatchers logic applied at fetch time.
func syntheticInfoNameMatcher(selectorMatchers types.Matchers) *types.Matcher {
	var hasPositive, hasNegative bool
	for _, m := range selectorMatchers {
		if m.Name != model.MetricNameLabel {
			continue
		}
		if m.Type == labels.MatchEqual || m.Type == labels.MatchRegexp {
			hasPositive = true
			break
		}
		hasNegative = true
	}
	if !hasPositive && hasNegative {
		return &types.Matcher{
			Type:  labels.MatchRegexp,
			Name:  model.MetricNameLabel,
			Value: ".+_info",
		}
	}
	return nil
}

// combineSeriesMetadata combines inner series metadata with info series labels.
func (f *InfoFunction) combineSeriesMetadata(innerMetadata []types.SeriesMetadata, ignoreSeries map[int]struct{}, dataLabelMatchers types.Matchers, hashIDs map[string]labelSetsHashID) ([]types.SeriesMetadata, error) {
	// Store user-specified label matchers in a map for easy retrieval.
	// Multiple matchers may target the same label name (e.g. {data=~".+", data=~".*"}),
	// so we store all of them per name to match upstream Prometheus behaviour.
	dataLabelMatchersMap := make(map[string][]*labels.Matcher)
	for _, m := range dataLabelMatchers {
		if m.Name == model.MetricNameLabel {
			continue
		}
		matcher, err := m.ToPrometheusType()
		if err != nil {
			return nil, err
		}
		dataLabelMatchersMap[m.Name] = append(dataLabelMatchersMap[m.Name], matcher)
	}

	// Check if any data label matcher doesn't match the empty string (e.g. {cluster=~".+"}).
	// If so, inner series without a matching info series should be suppressed.
	hasNonEmptyDataLabelMatcher := false
	for _, ms := range dataLabelMatchersMap {
		for _, m := range ms {
			if !m.Matches("") {
				hasNonEmptyDataLabelMatcher = true
				break
			}
		}
		if hasNonEmptyDataLabelMatcher {
			break
		}
	}

	lb := labels.NewBuilder(labels.EmptyLabels())

	f.outputMappings = make([]infoOutputMapping, len(innerMetadata))
	f.innerSignatures = make([]*infoSignature, len(innerMetadata))

	// Shared by all inner series that are passed along unchanged.
	unchanged := infoOutputMapping{
		indexes: []infoOutputIndex{{hashID: innerSeriesHashID, index: 0}},
		count:   1,
	}

	// The output has at least one series per inner series in the common case, so seed the result
	// slice at that size and grow it from the pool as needed. This lets us produce the final
	// metadata in a single pass instead of first computing every combined label set into an
	// intermediate map to size an exact allocation.
	result, err := types.SeriesMetadataSlicePool.Get(len(innerMetadata), f.MemoryConsumptionTracker)
	if err != nil {
		return nil, err
	}

	type outputSeriesRef struct {
		innerIndex  int
		outputIndex int
	}
	labelSetsHashes := make(map[uint64]outputSeriesRef) // hash -> owning inner series & its output index

	// appendSeries ensures an output series exists for inner series i with the given metadata,
	// returning its output index within inner series i and whether a new output series was appended.
	// It errors if a different input series has already produced the same labelset, and reuses the
	// existing output index when distinct groups for the same inner series project to identical labels.
	appendSeries := func(i, nextOutputIndex int, metadata types.SeriesMetadata) (int, bool, error) {
		hash := metadata.Labels.Hash()
		if existing, exists := labelSetsHashes[hash]; exists {
			if existing.innerIndex != i {
				return 0, false, fmt.Errorf("vector cannot contain metrics with the same labelset")
			}
			return existing.outputIndex, false, nil
		}
		labelSetsHashes[hash] = outputSeriesRef{innerIndex: i, outputIndex: nextOutputIndex}
		if err := f.MemoryConsumptionTracker.IncreaseMemoryConsumptionForLabels(metadata.Labels); err != nil {
			return 0, false, err
		}
		result, err = types.SeriesMetadataSlicePool.AppendToSlice(result, f.MemoryConsumptionTracker, metadata)
		return nextOutputIndex, true, err
	}

	for i, innerSeries := range innerMetadata {
		// If this inner series is an info series, pass the original series metadata along unchanged.
		if _, shouldIgnore := ignoreSeries[i]; shouldIgnore {
			f.outputMappings[i] = unchanged
			if _, _, err := appendSeries(i, 0, innerSeries); err != nil {
				return nil, err
			}
			continue
		}

		var labelSetsMap map[string][]labels.Labels
		if signatureIndex, exists := f.signatureIndexes[infoSignatureKey(f.signatureKey(innerSeries.Labels))]; exists {
			f.innerSignatures[i] = &f.signatures[signatureIndex]
			labelSetsMap = f.signatures[signatureIndex].labelSetsByHash
		}
		// If this inner series doesn't match the identifying labels of any info series, pass
		// the original series metadata along unchanged, unless a data label matcher doesn't
		// match the empty string (e.g. {data=~".+"}), in which case we skip the series.
		if labelSetsMap == nil {
			if hasNonEmptyDataLabelMatcher {
				continue
			}
			f.outputMappings[i] = unchanged
			if _, _, err := appendSeries(i, 0, innerSeries); err != nil {
				return nil, err
			}
			continue
		}

		// Get all possible combinations of info series labels with this inner series.
		newLabelSets, labelSetsOrder, err := combineLabels(lb, innerSeries, labelSetsMap, dataLabelMatchersMap)
		if err != nil {
			return nil, err
		}

		// If user specified label matchers but no labels from info series matched, skip this series.
		if len(dataLabelMatchersMap) > 0 && len(newLabelSets) == 0 {
			continue
		}

		outputIndexes := make([]infoOutputIndex, 0, len(labelSetsOrder)+1)
		outputCount := 0

		// Only emit the original (un-enriched) series for timestamps without a matching
		// info series when all data label matchers match empty string.
		if !hasNonEmptyDataLabelMatcher {
			idx, added, err := appendSeries(i, outputCount, innerSeries)
			if err != nil {
				return nil, err
			}
			if added {
				outputCount++
			}
			outputIndexes = append(outputIndexes, infoOutputIndex{hashID: innerSeriesHashID, index: idx})
		}

		for j, labelSetsHash := range labelSetsOrder {
			idx, added, err := appendSeries(i, outputCount, types.SeriesMetadata{
				Labels:   newLabelSets[j],
				DropName: innerSeries.DropName,
			})
			if err != nil {
				return nil, err
			}
			if added {
				outputCount++
			}
			outputIndexes = append(outputIndexes, infoOutputIndex{hashID: hashIDs[labelSetsHash], index: idx})
		}
		f.outputMappings[i] = infoOutputMapping{indexes: outputIndexes, count: outputCount}
	}

	// These are only needed to build the series metadata, so don't keep them for the rest of the query.
	f.signatureIndexes = nil
	for i := range f.signatures {
		f.signatures[i].labelSetsByHash = nil
	}

	return result, nil
}

// combineLabels combines inner series labels with info series label sets.
func combineLabels(lb *labels.Builder, innerSeries types.SeriesMetadata, labelSetsMap map[string][]labels.Labels, dataLabelMatchersMap map[string][]*labels.Matcher) ([]labels.Labels, []string, error) {
	newLabelSets := make([]labels.Labels, 0, len(labelSetsMap))
	labelSetsOrder := make([]string, 0, len(labelSetsMap))
	savedLabels := make(map[string]struct{})
	for labelSetsHash, labelSets := range labelSetsMap {
		// Reset the builder at the start of each iteration to avoid labels bleeding over.
		lb.Reset(innerSeries.Labels)
		clear(savedLabels)

		var conflictErr error
		for _, infoLabels := range labelSets {
			// Add requested labels to inner series.
			infoLabels.Range(func(l labels.Label) {
				if conflictErr != nil {
					return
				}

				// Ignore metadata labels (__name__, __type__, __unit__) so info series metadata
				// never leaks onto enriched output series. Record non-__name__ metadata labels
				// in savedLabels so non-empty metadata matchers (e.g. {__unit__=~".+"}) do not
				// cause shouldSkip below to drop matching series.
				if schema.IsMetadataLabel(l.Name) {
					if l.Name != model.MetricNameLabel {
						savedLabels[l.Name] = struct{}{}
					}
					return
				}

				// Ignore labels already on the inner metric.
				if innerSeries.Labels.Has(l.Name) {
					savedLabels[l.Name] = struct{}{}
					return
				}

				// If user specified certain label matchers, only include labels
				// whose name is among the specified data label matchers.
				// Value filtering is not needed here as info series were already
				// pre-filtered by the selector during fetching.
				if len(dataLabelMatchersMap) > 0 {
					if _, ok := dataLabelMatchersMap[l.Name]; !ok {
						return
					}
				}

				// Detect conflicting labels from different info metrics.
				if v := lb.Get(l.Name); v != "" && v != l.Value {
					conflictErr = fmt.Errorf("conflicting label: %s", l.Name)
					return
				}

				lb.Set(l.Name, l.Value)
				savedLabels[l.Name] = struct{}{}
			})
			if conflictErr != nil {
				return nil, nil, conflictErr
			}
		}

		shouldSkip := false
		// If user specified certain label matchers but no labels matched, skip this series.
		for _, ms := range dataLabelMatchersMap {
			for _, m := range ms {
				if _, saved := savedLabels[m.Name]; !saved && !m.Matches("") {
					shouldSkip = true
					break
				}
			}
			if shouldSkip {
				break
			}
		}
		if shouldSkip {
			continue
		}

		newLabelSets = append(newLabelSets, lb.Labels())
		// labelSetsHash is the map key, which is exactly makeLabelSetsHash(labelSets) computed
		// when f.labelSets was built; recomputing it here would be redundant.
		labelSetsOrder = append(labelSetsOrder, labelSetsHash)
	}

	return newLabelSets, labelSetsOrder, nil
}

func (f *InfoFunction) NextSeries(ctx context.Context) (types.InstantVectorSeriesData, error) {
	// If we still have stored series results for the current inner series, return them first.
	// Don't load the next inner series until all stored split series have been returned.
	if f.nextStoredSeriesIndex < len(f.storedSeriesResults) {
		result := f.storedSeriesResults[f.nextStoredSeriesIndex]
		f.nextStoredSeriesIndex++
		return result, nil
	}

	for {
		// Retrieve the next inner series.
		result, err := f.Inner.NextSeries(ctx)
		if err != nil {
			return types.InstantVectorSeriesData{}, err
		}

		mapping := f.outputMappings[f.nextInnerSeriesIndex]
		signature := f.innerSignatures[f.nextInnerSeriesIndex]

		// Cache the results for subsequent calls to NextSeries for this inner series, in the order of SeriesMetadata.
		// All results for the previous inner series have been returned, so the slices can be reused.
		f.storedSeriesResults = resizeAndClear(f.storedSeriesResults, mapping.count)

		// The samples of the inner series are split between its output series, so count the samples of each output
		// series first. This lets each output series get slices of the size it needs, rather than of the size of
		// the whole inner series, which would count the same samples against the memory limit several times.
		f.storedFloatCounts = resizeAndClear(f.storedFloatCounts, mapping.count)
		f.storedHistogramCounts = resizeAndClear(f.storedHistogramCounts, mapping.count)

		f.groups.reset(signature)
		for _, point := range result.Floats {
			if i := storedSeriesIndex(f.groups.at(point.T), mapping.indexes); i >= 0 {
				f.storedFloatCounts[i]++
			}
		}

		// Histogram samples are read separately from float samples, so start again from the earliest timestamp.
		f.groups.reset(signature)
		for _, point := range result.Histograms {
			if i := storedSeriesIndex(f.groups.at(point.T), mapping.indexes); i >= 0 {
				f.storedHistogramCounts[i]++
			}
		}

		for i := range f.storedSeriesResults {
			if f.storedFloatCounts[i] > 0 {
				if f.storedSeriesResults[i].Floats, err = types.FPointSlicePool.Get(f.storedFloatCounts[i], f.MemoryConsumptionTracker); err != nil {
					return types.InstantVectorSeriesData{}, err
				}
			}
			if f.storedHistogramCounts[i] > 0 {
				if f.storedSeriesResults[i].Histograms, err = types.HPointSlicePool.Get(f.storedHistogramCounts[i], f.MemoryConsumptionTracker); err != nil {
					return types.InstantVectorSeriesData{}, err
				}
			}
		}

		// Go timestamp by timestamp and sort samples into the correct split series by copying.
		f.groups.reset(signature)
		for _, point := range result.Floats {
			if i := storedSeriesIndex(f.groups.at(point.T), mapping.indexes); i >= 0 {
				f.storedSeriesResults[i].Floats = append(f.storedSeriesResults[i].Floats, promql.FPoint{T: point.T, F: point.F})
			}
		}

		f.groups.reset(signature)
		for _, point := range result.Histograms {
			if i := storedSeriesIndex(f.groups.at(point.T), mapping.indexes); i >= 0 {
				f.storedSeriesResults[i].Histograms = append(f.storedSeriesResults[i].Histograms, promql.HPoint{T: point.T, H: point.H.Copy()})
			}
		}

		// Return the inner series data to the pool now that we've copied all needed data.
		types.PutInstantVectorSeriesData(result, f.MemoryConsumptionTracker)

		// Go to the next inner series when we're ready.
		f.nextInnerSeriesIndex++

		if mapping.count == 0 {
			continue
		}

		// Queue the next series result, and return the first one now.
		f.nextStoredSeriesIndex = 1
		return f.storedSeriesResults[0], nil
	}
}

// storedSeriesIndex returns the index in storedSeriesResults of the output series for the group of info series with
// hashID, or -1 if the group produces no output series.
func storedSeriesIndex(hashID labelSetsHashID, outputIndexes []infoOutputIndex) int {
	for _, o := range outputIndexes {
		if o.hashID == hashID {
			return o.index
		}
	}

	return -1
}

func (f *InfoFunction) ExpressionPosition() posrange.PositionRange {
	return f.expressionPosition
}

func (f *InfoFunction) Prepare(ctx context.Context, params *types.PrepareParams) error {
	if err := f.Inner.Prepare(ctx, params); err != nil {
		return err
	}

	return f.Info.Prepare(ctx, params)
}

func (f *InfoFunction) AfterPrepare(ctx context.Context) error {
	if err := f.Inner.AfterPrepare(ctx); err != nil {
		return err
	}

	return f.Info.AfterPrepare(ctx)
}

func (f *InfoFunction) FinishedReading(ctx context.Context) error {
	if err := f.Inner.FinishedReading(ctx); err != nil {
		return err
	}

	return f.Info.FinishedReading(ctx)
}

func (f *InfoFunction) Finalize(ctx context.Context) (*types.OperatorEvaluationStats, annotations.Annotations, error) {
	return types.FinalizeAndCombine[types.Finalizer](ctx, f.Inner, f.Info)
}

func (f *InfoFunction) Close() {
	// Return the samples of info series of signatures that were not completed, e.g. if reading the info series failed.
	for i := range f.signatures {
		f.signatures[i].returnSamplesToPool(f.MemoryConsumptionTracker)
	}
	f.signatures = nil

	if f.Inner != nil {
		f.Inner.Close()
	}
	if f.Info != nil {
		f.Info.Close()
	}
}
