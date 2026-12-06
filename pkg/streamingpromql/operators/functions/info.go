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

// infoMaxNarrowSeries caps the number of info series accepted during speculative info-first
// filter pushdown. If more than this many info series match, pushdown aborts and falls back
// to the default inner-first evaluation order.
const infoMaxNarrowSeries = 255

// errInfoSeriesFetchFinished wraps context.Canceled so streaming chunk readers treat early
// cancellation after reading needed info series as expected cancellation rather than an error.
var errInfoSeriesFetchFinished = fmt.Errorf("info series fetch finished: %w", context.Canceled)

// infoFilterPushdown holds planner-verified metadata needed to attempt speculative info-first
// filter pushdown on an InfoFunction.
type infoFilterPushdown struct {
	// innerIdentifyingMatchers are the job/instance matchers already present on the inner
	// selector, forwarded to the speculative info lookup so it stays scoped to the inner slice.
	innerIdentifyingMatchers types.Matchers
	exactJob                 bool
	exactInstance            bool
}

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

// infoGroupWalker walks the samples of the info series of one signature in timestamp order. At each timestamp where
// at least one of the series has a sample, it finds the group of info series that enriches inner series at that
// timestamp: for each info metric, the series with the newest original sample timestamp.
type infoGroupWalker struct {
	signature *infoSignature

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
		// original timestamp. Error out if the original timestamps are the same.
		if winner.series != noInfoSeries {
			if winner.originalT == originalT {
				return 0, false, false, fmt.Errorf("found duplicate series for info metric: existing %s, new %s, @ %d (%s)", w.signature.series[winner.series].labels.String(), series.labels.String(), ts, model_timestamp.Time(ts).Format(time.RFC3339Nano))
			} else if winner.originalT > originalT {
				continue
			}
		}

		*winner = infoMetricWinner{series: infoSeriesIndex(seriesIndex), originalT: originalT}
	}

	// The group only depends on which series are chosen, not on their original timestamps.
	changed = !w.started
	for metricIndex, winner := range w.winners {
		if winner.series != w.previousWinners[metricIndex] {
			changed = true
			break
		}
	}
	w.started = true

	if changed {
		w.labelSets = w.labelSets[:0]
		for _, winner := range w.winners {
			if winner.series != noInfoSeries {
				w.labelSets = append(w.labelSets, w.signature.series[winner.series].labels)
			}
		}
		w.hash = makeLabelSetsHash(w.labelSets)
	}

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
	// inner series index - output series for each group of info series, in the order returned by SeriesMetadata
	outputIndexes [][]infoOutputIndex
	// inner series index - signature of the inner series, or nil if it can't be enriched
	innerSignatures []*infoSignature
	// stored series results for current inner series, by output series index
	storedSeriesResults []types.InstantVectorSeriesData
	// number of float and histogram samples of each output series for current inner series, by output series index
	storedFloatCounts     []int
	storedHistogramCounts []int

	nextInnerSeriesIndex  int
	nextStoredSeriesIndex int

	filterPushdown *infoFilterPushdown
	infoCancel     context.CancelCauseFunc
}

func (f *InfoFunction) cancelInfoFetch() {
	if f.infoCancel != nil {
		f.infoCancel(errInfoSeriesFetchFinished)
		f.infoCancel = nil
	}
}

// EnableFilterPushdown enables speculative info-first filter pushdown for this info() operator.
// Callers must verify eligibility (non-empty data label matcher, ignore-series soundness, and
// transparent forwarding of pushed job/instance matchers to the inner selector).
func (f *InfoFunction) EnableFilterPushdown(innerIdentifyingMatchers types.Matchers, exactJob, exactInstance bool) {
	f.filterPushdown = &infoFilterPushdown{
		innerIdentifyingMatchers: innerIdentifyingMatchers,
		exactJob:                 exactJob,
		exactInstance:            exactInstance,
	}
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
	innerOuterMatchers := filterInfoInnerMatchers(matchers, f.Info.Selector.Matchers)

	if f.filterPushdown != nil {
		result, handled, err := f.seriesMetadataWithPushdown(ctx, innerOuterMatchers)
		if err != nil || handled {
			return result, err
		}
	}

	innerMetadata, err := f.Inner.SeriesMetadata(ctx, innerOuterMatchers)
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

	hashIDs, err := f.fetchAndProcessInfoSeries(ctx, innerMetadata, ignoreSeries)
	if err != nil {
		return nil, err
	}
	return f.combineSeriesMetadata(innerMetadata, ignoreSeries, f.Info.Selector.Matchers, hashIDs)
}

// fetchAndProcessInfoSeries selects info series narrowed by innerMetadata's identifying labels
// (non-speculatively) and processes their samples. Used by the default inner-first path and as
// the narrowed fallback when speculative info sample streaming hits a deferred limit error.
func (f *InfoFunction) fetchAndProcessInfoSeries(ctx context.Context, innerMetadata []types.SeriesMetadata, ignoreSeries map[int]struct{}) (map[string]labelSetsHashID, error) {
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
	var cancelInfo context.CancelCauseFunc
	if skipQueryingInfo {
		infoMetadata = []types.SeriesMetadata{}
	} else {
		infoCtx := ctx
		if !f.Info.Selector.EagerLoad {
			// Derive a cancellable child context so early exits in processSamplesFromInfoSeries
			// cancel unread streaming chunk producers before f.Info.FinishedReading closes buffers.
			infoCtx, cancelInfo = context.WithCancelCause(ctx)
			defer cancelInfo(errInfoSeriesFetchFinished)
		}
		var err error
		infoMetadata, err = f.Info.SeriesMetadata(infoCtx, infoMatchers)
		if err != nil {
			f.cancelInfoFetch()
			return nil, err
		}
		defer types.SeriesMetadataSlicePool.Put(&infoMetadata, f.MemoryConsumptionTracker)
	}

	hashIDs, err := f.processSamplesFromInfoSeries(ctx, infoMetadata, innerMetadata, ignoreSeries)
	if err != nil {
		f.cancelInfoFetch()
		return nil, err
	}
	if cancelInfo != nil {
		cancelInfo(errInfoSeriesFetchFinished)
	}
	f.cancelInfoFetch()
	if !skipQueryingInfo {
		if err := f.Info.FinishedReading(ctx); err != nil {
			return nil, err
		}
	}
	return hashIDs, nil
}

// seriesMetadataWithPushdown attempts speculative info-first evaluation: it fetches at most
// infoMaxNarrowSeries matching info series, derives job/instance narrowing matchers from them,
// and pushes those matchers into f.Inner.SeriesMetadata. If the info lookup overflows (or both
// identifying labels are already exact-matched), it returns handled=false so the caller falls
// back to the default inner-first path.
func (f *InfoFunction) seriesMetadataWithPushdown(ctx context.Context, innerOuterMatchers types.Matchers) ([]types.SeriesMetadata, bool, error) {
	exactJob := f.filterPushdown.exactJob
	exactInstance := f.filterPushdown.exactInstance

	lookupMatchers := make(types.Matchers, 0, len(f.filterPushdown.innerIdentifyingMatchers)+len(innerOuterMatchers)+1)
	lookupMatchers = append(lookupMatchers, f.filterPushdown.innerIdentifyingMatchers...)
	for _, m := range innerOuterMatchers {
		switch m.Name {
		case "job":
			lookupMatchers = append(lookupMatchers, m)
			if m.Type == labels.MatchEqual {
				exactJob = true
			}
		case "instance":
			lookupMatchers = append(lookupMatchers, m)
			if m.Type == labels.MatchEqual {
				exactInstance = true
			}
		}
	}

	if exactJob && exactInstance {
		// Both identifying labels are already exact-matched on the inner selector, so pushing
		// down from info series cannot narrow it further.
		return nil, false, nil
	}

	if syntheticMatcher := syntheticInfoNameMatcher(f.Info.Selector.Matchers); syntheticMatcher != nil {
		lookupMatchers = append(lookupMatchers, *syntheticMatcher)
	}

	infoMetadata, overflow, err := f.Info.SeriesMetadataWithLimit(ctx, lookupMatchers, infoMaxNarrowSeries)
	if err != nil {
		return nil, false, err
	}
	if overflow {
		return nil, false, nil
	}
	defer types.SeriesMetadataSlicePool.Put(&infoMetadata, f.MemoryConsumptionTracker)

	pushedMatchers, hasJoinable := buildInfoPushdownMatchers(infoMetadata, exactJob, exactInstance)
	if !hasJoinable {
		// No info series can join with any inner series; skip selecting f.Inner entirely.
		if err := f.FinishedReading(ctx); err != nil {
			return nil, false, err
		}
		return nil, true, nil
	}

	innerMetadata, err := f.Inner.SeriesMetadata(ctx, slices.Concat(innerOuterMatchers, pushedMatchers))
	if err != nil {
		return nil, false, err
	}
	defer types.SeriesMetadataSlicePool.Put(&innerMetadata, f.MemoryConsumptionTracker)

	if len(innerMetadata) == 0 {
		// No inner series matched after narrowing; skip reading info series samples so
		// over-fetched info series cannot trigger errors or wasted work.
		if err := f.FinishedReading(ctx); err != nil {
			return nil, false, err
		}
		return nil, true, nil
	}

	ignoreSeries, err := f.identifyIgnoreSeries(innerMetadata, f.Info.Selector.Matchers)
	if err != nil {
		return nil, false, err
	}

	hashIDs, err := f.processSamplesFromInfoSeries(ctx, infoMetadata, innerMetadata, ignoreSeries)
	if err != nil {
		if ctx.Err() == nil && selectors.IsStorageLimitError(err) {
			// Streaming the speculative info series hit a deferred chunk or memory limit (for
			// example, from non-joining targets). Reset f.Info and retry non-speculatively
			// narrowed to innerMetadata's actual identifying labels, reusing innerMetadata.
			// If the narrowed fetch still exceeds limits, its non-speculative limiters record
			// the query rejection metric once.
			for i := range f.signatures {
				f.signatures[i].returnSamplesToPool(f.MemoryConsumptionTracker)
			}
			f.signatures = nil
			f.signatureIndexes = nil
			f.infoMetricCount = 0
			f.Info.ResetAfterAbortedLoad()
			types.SeriesMetadataSlicePool.Put(&infoMetadata, f.MemoryConsumptionTracker)

			hashIDs, err = f.fetchAndProcessInfoSeries(ctx, innerMetadata, ignoreSeries)
			if err != nil {
				return nil, false, err
			}
		} else {
			return nil, false, err
		}
	} else {
		// Release speculative metadata and close f.Info's querier/stream (cancelling any unread
		// trailing non-joining series) before building the combined output metadata.
		types.SeriesMetadataSlicePool.Put(&infoMetadata, f.MemoryConsumptionTracker)
		if err := f.Info.FinishedReading(ctx); err != nil {
			return nil, false, err
		}
	}
	result, err := f.combineSeriesMetadata(innerMetadata, ignoreSeries, f.Info.Selector.Matchers, hashIDs)
	if err != nil {
		return nil, false, err
	}
	return result, true, nil
}

// buildInfoPushdownMatchers derives identifying label matchers from the matched info series to
// narrow the inner selector. A matcher for an identifying label is emitted only when that label
// is not already exact-matched on the inner selector and is present on every joinable info series;
// omitting partially-present labels avoids excluding inner series that lack them.
// hasJoinable is false when no info series carries any identifying label.
func buildInfoPushdownMatchers(infoMetadata []types.SeriesMetadata, exactJob, exactInstance bool) (pushed types.Matchers, hasJoinable bool) {
	total := 0
	valuesByLabel := make([]map[string]struct{}, len(identifyingLabels))
	presentByLabel := make([]int, len(identifyingLabels))

	for _, meta := range infoMetadata {
		if !hasAnyIdentifyingLabel(meta.Labels) {
			continue
		}
		total++
		for idx, labelName := range identifyingLabels {
			if val := meta.Labels.Get(labelName); val != "" {
				if valuesByLabel[idx] == nil {
					valuesByLabel[idx] = make(map[string]struct{})
				}
				valuesByLabel[idx][val] = struct{}{}
				presentByLabel[idx]++
			}
		}
	}

	if total == 0 {
		return nil, false
	}

	for idx, labelName := range identifyingLabels {
		if (labelName == "job" && exactJob) || (labelName == "instance" && exactInstance) {
			continue
		}
		// Only push a matcher when every joinable info series carries this label.
		if presentByLabel[idx] != total || len(valuesByLabel[idx]) == 0 {
			continue
		}

		values := valuesByLabel[idx]
		if len(values) == 1 {
			for v := range values {
				pushed = append(pushed, types.Matcher{
					Type:  labels.MatchEqual,
					Name:  labelName,
					Value: v,
				})
			}
			continue
		}

		escaped := make([]string, 0, len(values))
		for v := range values {
			escaped = append(escaped, regexp.QuoteMeta(v))
		}
		slices.Sort(escaped)
		pushed = append(pushed, types.Matcher{
			Type:  labels.MatchRegexp,
			Name:  labelName,
			Value: strings.Join(escaped, "|"),
		})
	}

	return pushed, true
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
	if enrichingSeriesCount == 0 {
		// No fetched info series can enrich any inner series; skip reading info samples entirely.
		return hashIDs, nil
	}
	var walker infoGroupWalker
	remainingEnriching := enrichingSeriesCount

	for i, metadata := range infoMetadata {
		// Read all samples for this info series.
		d, err := f.Info.NextSeries(ctx)
		if err != nil {
			return nil, err
		}

		// Drop info series that match no enrichable inner series. Samples were read above to keep
		// the info series stream aligned with infoMetadata for any later enriching series.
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

		remainingEnriching--
		if remainingEnriching == 0 {
			// All enriching info series have been read; stop before consuming trailing non-joining series.
			break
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
// The result is independent of the order of labelSets.
func makeLabelSetsHash(labelSets []labels.Labels) string {
	length := len(labelSets)
	if length == 0 {
		return innerSeriesKey
	}

	if length == 1 {
		// Common case: a single info series contributes labels. Avoid the slice allocation and
		// sort of the general path.
		return strconv.FormatUint(labelSets[0].Hash(), 16)
	}

	hashArr := make([]uint64, length)
	for i, labels := range labelSets {
		hashArr[i] = labels.Hash()
	}

	slices.Sort(hashArr)

	b := make([]byte, 0, length*17-1)
	for idx, h := range hashArr {
		if idx > 0 {
			b = append(b, ',')
		}
		b = strconv.AppendUint(b, h, 16)
	}

	return string(b)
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

	effectiveMatchers := EffectiveInfoNameMatchers(infoNameMatchers)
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

// EffectiveInfoNameMatchers mirrors upstream Prometheus logic for determining
// which __name__ matchers to use when identifying info series to ignore.
// When only negative matchers exist, a synthetic .+_info positive matcher is
// prepended, ensuring non-info metrics are never treated as info metrics.
// InsertOmittedTargetInfoSelector takes care of the case where the original
// has no __name__ matchers at all.
func EffectiveInfoNameMatchers(matchers []*labels.Matcher) []*labels.Matcher {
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

	f.outputIndexes = make([][]infoOutputIndex, len(innerMetadata))
	f.innerSignatures = make([]*infoSignature, len(innerMetadata))

	// Shared by all inner series that are passed along unchanged.
	unchanged := []infoOutputIndex{{hashID: innerSeriesHashID, index: 0}}

	// The output has at least one series per inner series in the common case, so seed the result
	// slice at that size and grow it from the pool as needed. This lets us produce the final
	// metadata in a single pass instead of first computing every combined label set into an
	// intermediate map to size an exact allocation.
	result, err := types.SeriesMetadataSlicePool.Get(len(innerMetadata), f.MemoryConsumptionTracker)
	if err != nil {
		return nil, err
	}

	labelSetsHashes := make(map[uint64]int) // hash -> input series index

	// appendSeries adds one output series for inner series i, erroring if a different input
	// series has already produced the same labelset.
	appendSeries := func(i int, metadata types.SeriesMetadata) error {
		hash := metadata.Labels.Hash()
		if existingSeriesIndex, exists := labelSetsHashes[hash]; exists && existingSeriesIndex != i {
			return fmt.Errorf("vector cannot contain metrics with the same labelset")
		}
		labelSetsHashes[hash] = i
		if err := f.MemoryConsumptionTracker.IncreaseMemoryConsumptionForLabels(metadata.Labels); err != nil {
			return err
		}
		result, err = types.SeriesMetadataSlicePool.AppendToSlice(result, f.MemoryConsumptionTracker, metadata)
		return err
	}

	for i, innerSeries := range innerMetadata {
		// If this inner series is an info series, pass the original series metadata along unchanged.
		if _, shouldIgnore := ignoreSeries[i]; shouldIgnore {
			f.outputIndexes[i] = unchanged
			if err := appendSeries(i, innerSeries); err != nil {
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
			f.outputIndexes[i] = unchanged
			if err := appendSeries(i, innerSeries); err != nil {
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

		// Only emit the original (un-enriched) series for timestamps without a matching
		// info series when all data label matchers match empty string.
		offset := 0
		if !hasNonEmptyDataLabelMatcher {
			outputIndexes = append(outputIndexes, infoOutputIndex{hashID: innerSeriesHashID, index: 0})
			offset = 1
			if err := appendSeries(i, innerSeries); err != nil {
				return nil, err
			}
		}

		for j, labelSetsHash := range labelSetsOrder {
			outputIndexes = append(outputIndexes, infoOutputIndex{hashID: hashIDs[labelSetsHash], index: j + offset})
		}
		f.outputIndexes[i] = outputIndexes
		for _, newLabels := range newLabelSets {
			if err := appendSeries(i, types.SeriesMetadata{
				Labels:   newLabels,
				DropName: innerSeries.DropName,
			}); err != nil {
				return nil, err
			}
		}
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

				// Ignore metric name.
				if l.Name == model.MetricNameLabel {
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

		outputIndexes := f.outputIndexes[f.nextInnerSeriesIndex]
		signature := f.innerSignatures[f.nextInnerSeriesIndex]

		// Cache the results for subsequent calls to NextSeries for this inner series, in the order of SeriesMetadata.
		// All results for the previous inner series have been returned, so the slices can be reused.
		f.storedSeriesResults = resizeAndClear(f.storedSeriesResults, len(outputIndexes))

		// The samples of the inner series are split between its output series, so count the samples of each output
		// series first. This lets each output series get slices of the size it needs, rather than of the size of
		// the whole inner series, which would count the same samples against the memory limit several times.
		f.storedFloatCounts = resizeAndClear(f.storedFloatCounts, len(outputIndexes))
		f.storedHistogramCounts = resizeAndClear(f.storedHistogramCounts, len(outputIndexes))

		f.groups.reset(signature)
		for _, point := range result.Floats {
			if i := storedSeriesIndex(f.groups.at(point.T), outputIndexes); i >= 0 {
				f.storedFloatCounts[i]++
			}
		}

		// Histogram samples are read separately from float samples, so start again from the earliest timestamp.
		f.groups.reset(signature)
		for _, point := range result.Histograms {
			if i := storedSeriesIndex(f.groups.at(point.T), outputIndexes); i >= 0 {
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
			if i := storedSeriesIndex(f.groups.at(point.T), outputIndexes); i >= 0 {
				f.storedSeriesResults[i].Floats = append(f.storedSeriesResults[i].Floats, promql.FPoint{T: point.T, F: point.F})
			}
		}

		f.groups.reset(signature)
		for _, point := range result.Histograms {
			if i := storedSeriesIndex(f.groups.at(point.T), outputIndexes); i >= 0 {
				f.storedSeriesResults[i].Histograms = append(f.storedSeriesResults[i].Histograms, promql.HPoint{T: point.T, H: point.H.Copy()})
			}
		}

		// Return the inner series data to the pool now that we've copied all needed data.
		types.PutInstantVectorSeriesData(result, f.MemoryConsumptionTracker)

		// Go to the next inner series when we're ready.
		f.nextInnerSeriesIndex++

		if len(outputIndexes) == 0 {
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

	infoCtx := ctx
	if f.Info.Selector.EagerLoad {
		// Derive a cancellable child context for eager-loaded info selectors so early exits or
		// skipped info reads cancel unread streaming producers before closing the selector.
		infoCtx, f.infoCancel = context.WithCancelCause(ctx)
	}
	if err := f.Info.Prepare(infoCtx, params); err != nil {
		f.cancelInfoFetch()
		return err
	}
	return nil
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

	f.cancelInfoFetch()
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
	f.cancelInfoFetch()
	if f.Info != nil {
		f.Info.Close()
	}
}
