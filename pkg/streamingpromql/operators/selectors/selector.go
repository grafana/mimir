// SPDX-License-Identifier: AGPL-3.0-only

package selectors

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/grafana/dskit/grpcutil"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
	"github.com/grafana/mimir/pkg/util/validation"
)

var errSpeculativeProbeCanceled = fmt.Errorf("speculative selector probe finished: %w", context.Canceled)

type Selector struct {
	Queryable            storage.Queryable
	TimeRange            types.QueryTimeRange
	Timestamp            *int64 // Milliseconds since Unix epoch, only set if selector uses @ modifier (eg. metric{...} @ 123)
	Offset               int64  // In milliseconds
	Matchers             types.Matchers
	EagerLoad            bool // If true, Select() call is made when Prepare() is called. This is used by query-frontends when evaluating shardable queries so that all selectors are evaluated in parallel.
	SkipHistogramBuckets bool

	ExpressionPosition posrange.PositionRange

	// Set for instant vector selectors, otherwise 0.
	LookbackDelta time.Duration

	// Set for range vector selectors, otherwise 0.
	Range time.Duration

	// When these range selector modifiers are used the start/end timestamps are adjusted to query for a larger range of points.
	// It's the responsibility of the caller to apply any modifications to the returned samples for these modifiers.
	Anchored bool
	Smoothed bool

	// When the Smoothed range modifier is used this flag can be set to request that interpolated boundary values compensate for counter resets.
	// For instance this is used for rate and increase functions wrapping a smoothed selector.
	// This flag has no effect unless Smoothed is set to true.
	CounterAware bool

	// When the Anchored range modifier wraps resets() or changes() this flag is set.
	AnchoredResetsChanges bool

	// Subsets to report in operator stats.
	Subsets []Subset

	MemoryConsumptionTracker *limiter.MemoryConsumptionTracker
	activeTracker            *limiter.MemoryConsumptionTracker

	querier    storage.Querier
	seriesSet  storage.SeriesSet
	series     *seriesList
	specCancel context.CancelCauseFunc

	seriesSubsetBitmap []bool // One entry per subset in Subsets. Reused for each call to Next().

	seriesIdx int

	haveReportedCardinality bool
}

type Subset struct {
	Filter      []*labels.Matcher
	AllMatchers types.Matchers

	matchingSeries      []bool // One entry per series. True means the corresponding series matches this subset.
	matchingSeriesCount uint64 // The number of series that match this subset.
}

func (s *Selector) Prepare(ctx context.Context, _ *types.PrepareParams) error {
	if s.EagerLoad {
		return s.loadSeriesSet(ctx, s.Matchers)
	}

	return nil
}

func (s *Selector) SeriesMetadata(ctx context.Context, matchers types.Matchers) ([]types.SeriesMetadata, error) {
	defer func() {
		// Release our reference to the series set so it can be garbage collected as soon as possible.
		s.seriesSet = nil
	}()

	if s.series != nil {
		return nil, errors.New("should not call Selector.SeriesMetadata() multiple times")
	}

	if !s.EagerLoad {
		if err := s.loadSeriesSet(ctx, s.mergeMatchers(s.Matchers, matchers)); err != nil {
			return nil, err
		}
	}

	s.series = newSeriesList(s.MemoryConsumptionTracker)

	for s.seriesSet.Next() {
		series := s.seriesSet.At()

		if s.SkipHistogramBuckets {
			series = &skipHistogramBucketsSeries{series}
		}

		s.series.Add(series)
	}

	if s.seriesSet.Err() != nil {
		return nil, s.seriesSet.Err()
	}

	metadata, err := s.series.ToSeriesMetadata()
	if err != nil {
		return nil, err
	}

	if err := s.computeSubsetBitmaps(metadata); err != nil {
		return nil, err
	}

	s.reportCardinality(ctx, len(metadata))

	return metadata, nil
}

// SeriesMetadataWithLimit selects at most maxSeries series using a bounded storage Select (Limit = maxSeries + 1).
// If more than maxSeries series match, or if storage or memory tracking rejects the speculative select with a
// per-query limit error while ctx is still live, the selector is reset so a subsequent SeriesMetadata call can
// fall back cleanly and overflow is returned as true.
//
// Rejection metrics are suppressed during the speculative select so recoverable probes do not inflate
// cortex_querier_queries_rejected_total; the non-speculative fallback records rejections if it also hits a limit.
func (s *Selector) SeriesMetadataWithLimit(ctx context.Context, matchers types.Matchers, maxSeries int) ([]types.SeriesMetadata, bool, error) {
	defer func() {
		// Release our reference to the series set so it can be garbage collected as soon as possible.
		s.seriesSet = nil
	}()

	if s.series != nil {
		return nil, false, errors.New("should not call Selector.SeriesMetadataWithLimit() multiple times")
	}
	if s.EagerLoad {
		return nil, false, errors.New("cannot call Selector.SeriesMetadataWithLimit() when EagerLoad is enabled")
	}
	if maxSeries < 0 {
		return nil, false, errors.New("maxSeries must be non-negative")
	}

	// Derive a cancellable child context so aborting or early-stopping the speculative probe
	// immediately cancels in-flight ingester/store-gateway chunk streams instead of keeping them
	// open until the parent query ends.
	specCtx, specCancel := context.WithCancelCause(ctx)
	specCtx = limiter.ContextWithSuppressedRejectionMetrics(specCtx)
	if ctxTracker, err := limiter.MemoryConsumptionTrackerFromContext(ctx); err == nil {
		specCtx = limiter.AddMemoryTrackerToContext(specCtx, ctxTracker.NewSpeculativeTracker())
	}
	s.specCancel = specCancel
	s.activeTracker = s.MemoryConsumptionTracker.NewSpeculativeTracker()

	if err := s.loadSeriesSetWithLimit(specCtx, s.mergeMatchers(s.Matchers, matchers), maxSeries+1); err != nil {
		if ctx.Err() == nil && IsStorageLimitError(err) {
			s.ResetAfterAbortedLoad()
			return nil, true, nil
		}
		return nil, false, err
	}

	s.series = newSeriesList(s.memoryTracker())

	for s.seriesSet.Next() {
		if s.series.Len() >= maxSeries {
			s.ResetAfterAbortedLoad()
			return nil, true, nil
		}

		series := s.seriesSet.At()

		if s.SkipHistogramBuckets {
			series = &skipHistogramBucketsSeries{series}
		}

		s.series.Add(series)
	}

	if err := s.seriesSet.Err(); err != nil {
		if ctx.Err() == nil && IsStorageLimitError(err) {
			s.ResetAfterAbortedLoad()
			return nil, true, nil
		}
		return nil, false, err
	}

	metadata, err := s.series.ToSeriesMetadata()
	if err != nil {
		if ctx.Err() == nil && IsStorageLimitError(err) {
			s.ResetAfterAbortedLoad()
			return nil, true, nil
		}
		return nil, false, err
	}

	if err := s.computeSubsetBitmaps(metadata); err != nil {
		types.SeriesMetadataSlicePool.Put(&metadata, s.memoryTracker())
		if ctx.Err() == nil && IsStorageLimitError(err) {
			s.ResetAfterAbortedLoad()
			return nil, true, nil
		}
		return nil, false, err
	}

	s.reportCardinality(ctx, len(metadata))

	return metadata, false, nil
}

func (s *Selector) memoryTracker() *limiter.MemoryConsumptionTracker {
	if s.activeTracker != nil {
		return s.activeTracker
	}
	return s.MemoryConsumptionTracker
}

// ResetAfterAbortedLoad cleans up an aborted speculative load (or partial speculative sample read)
// so a subsequent SeriesMetadata call can perform a fresh non-speculative select without leaking
// querier, stream, or pool resources.
func (s *Selector) ResetAfterAbortedLoad() {
	if s.specCancel != nil {
		s.specCancel(errSpeculativeProbeCanceled)
		s.specCancel = nil
	}

	if s.series != nil {
		s.series.Close()
		s.series = nil
	}

	if s.querier != nil {
		_ = s.querier.Close()
		s.querier = nil
	}

	s.seriesSet = nil
	s.seriesIdx = 0

	for idx := range s.Subsets {
		types.BoolSlicePool.Put(&s.Subsets[idx].matchingSeries, s.MemoryConsumptionTracker)
		s.Subsets[idx].matchingSeriesCount = 0
	}
	types.BoolSlicePool.Put(&s.seriesSubsetBitmap, s.MemoryConsumptionTracker)
	s.activeTracker = nil
}

// IsStorageLimitError reports whether err is a per-query storage or memory limit rejection.
func IsStorageLimitError(err error) bool {
	if validation.IsLimitError(err) {
		return true
	}
	if st, ok := grpcutil.ErrorToStatus(err); ok && st.Code() == http.StatusUnprocessableEntity {
		return true
	}
	return false
}

// reportCardinality records the number of series selected by this selector (and each of its subsets)
// in the query stats, keyed by the selector's matchers and queried time range.
//
// The matchers are taken from the original expression (Selector.Matchers / Subset.AllMatchers),
// ignoring any additional matchers pushed down by callers of SeriesMetadata.
func (s *Selector) reportCardinality(ctx context.Context, seriesCount int) {
	if s.haveReportedCardinality {
		return
	}
	s.haveReportedCardinality = true

	queryStats := stats.FromContext(ctx)
	if queryStats == nil {
		return
	}

	minT, maxT := s.getQueriedTimeRange()

	queryStats.AddSeenSelectorCardinality(stats.SelectorCardinality{
		Matchers:    labelMatchersFromMatchers(s.Matchers),
		MinT:        minT,
		MaxT:        maxT,
		SeriesCount: uint64(seriesCount),
	})

	for _, subset := range s.Subsets {
		queryStats.AddSeenSelectorCardinality(stats.SelectorCardinality{
			Matchers:    labelMatchersFromMatchers(subset.AllMatchers),
			MinT:        minT,
			MaxT:        maxT,
			SeriesCount: subset.matchingSeriesCount,
		})
	}
}

// labelMatchersFromMatchers converts the given matchers to their stats.LabelMatcher representation.
func labelMatchersFromMatchers(matchers types.Matchers) []stats.LabelMatcher {
	out := make([]stats.LabelMatcher, 0, len(matchers))

	for _, m := range matchers {
		out = append(out, stats.LabelMatcher{
			Type:  m.Type,
			Name:  m.Name,
			Value: m.Value,
		})
	}

	return out
}

func (s *Selector) mergeMatchers(m1, m2 types.Matchers) types.Matchers {
	if m1 == nil {
		return m2
	}

	if m2 == nil {
		return m1
	}

	unique := make(map[types.Matcher]struct{})
	for _, m := range m1 {
		unique[m] = struct{}{}
	}
	for _, m := range m2 {
		unique[m] = struct{}{}
	}

	out := make([]types.Matcher, 0, len(unique))
	for m := range unique {
		out = append(out, m)
	}

	return out
}

func (s *Selector) computeSubsetBitmaps(metadata []types.SeriesMetadata) error {
	if len(s.Subsets) == 0 {
		return nil
	}

	for idx, subset := range s.Subsets {
		bitmap, err := types.BoolSlicePool.Get(len(metadata), s.memoryTracker())
		if err != nil {
			return err
		}

		matchCount := uint64(0)

		for _, series := range metadata {
			matches := types.MatchersMatch(subset.Filter, series.Labels)

			if matches {
				matchCount++
			}

			bitmap = append(bitmap, matches)
		}

		s.Subsets[idx].matchingSeries = bitmap
		s.Subsets[idx].matchingSeriesCount = matchCount
	}

	return nil
}

func (s *Selector) loadSeriesSet(ctx context.Context, matchers types.Matchers) error {
	return s.loadSeriesSetWithLimit(ctx, matchers, 0)
}

func (s *Selector) loadSeriesSetWithLimit(ctx context.Context, matchers types.Matchers, limit int) error {
	if s.seriesSet != nil {
		return errors.New("should not call Selector.loadSeriesSet() multiple times")
	}

	startTimestamp, endTimestamp := s.getQueriedTimeRange()

	hints := &storage.SelectHints{
		Start: startTimestamp,
		End:   endTimestamp,
		Step:  s.TimeRange.IntervalMilliseconds,
		Range: s.Range.Milliseconds(),
		Limit: limit,

		// Mimir doesn't use Grouping or By, so there's no need to include them here.
		//
		// Mimir does use Func to determine if it's a /series request, but this doesn't go
		// through the PromQL engine, so we don't need to include it here either.
		//
		// Mimir does use ShardCount, ShardIndex and DisableTrimming, but not at this level:
		// ShardCount and ShardIndex are set by ingesters and store-gateways when a sharding
		// label matcher is present, and ingesters set DisableTrimming to true.
	}

	// Convert our operator type matchers to Prometheus matchers. This parses any regular
	// expressions contained in the matchers but this should never fail because they are
	// parsed when the query is initially parsed.
	promMatchers, err := matchers.ToPrometheusType()
	if err != nil {
		return err
	}

	s.querier, err = s.Queryable.Querier(startTimestamp, endTimestamp)
	if err != nil {
		return err
	}

	s.seriesSet = s.querier.Select(ctx, true, hints, promMatchers...)

	if len(s.Subsets) > 0 {
		s.seriesSubsetBitmap, err = types.BoolSlicePool.Get(len(s.Subsets), s.memoryTracker())
		if err != nil {
			return err
		}

		s.seriesSubsetBitmap = s.seriesSubsetBitmap[:len(s.Subsets)]
	}

	return nil
}

func (s *Selector) getQueriedTimeRange() (int64, int64) {
	return ComputeQueriedTimeRange(s.TimeRange, s.Timestamp, s.Range, s.Offset, s.LookbackDelta, s.Anchored, s.Smoothed)
}

func ComputeQueriedTimeRange(timeRange types.QueryTimeRange, timestamp *int64, selectorRange time.Duration, offset int64, lookbackDelta time.Duration, anchored bool, smoothed bool) (int64, int64) {
	startTimestamp := timeRange.StartT
	endTimestamp := timeRange.EndT

	if timestamp != nil {
		// Timestamp from @ modifier takes precedence over query evaluation timestamp.
		startTimestamp = *timestamp
		endTimestamp = *timestamp
	}

	// Apply lookback delta, range and offset after adjusting for timestamp from @ modifier.
	rangeMilliseconds := selectorRange.Milliseconds()
	startTimestamp = startTimestamp - lookbackDelta.Milliseconds() - rangeMilliseconds - offset + 1 // +1 to exclude samples on the lower boundary of the range (queriers work with closed intervals, we use left-open).
	endTimestamp = endTimestamp - offset

	if smoothed {
		endTimestamp += lookbackDelta.Milliseconds()
	}

	return startTimestamp, endTimestamp
}

// Next returns the iterator and subset bitmap for the next series in this selector.
//
// Each entry in the subset bitmap corresponds to an entry in Subsets. True means this series matches the subset.
// The subset bitmap is only valid until the next call to Next or Close.
// This Selector instance is responsible for returning it to the pool on Close.
func (s *Selector) Next(ctx context.Context, existing chunkenc.Iterator) (chunkenc.Iterator, []bool, error) {
	if s.series.Len() == 0 {
		return nil, nil, types.EOS
	}

	// Only check for cancellation every 128 series. This avoids a (relatively) expensive check on every iteration, but aborts
	// queries quickly enough when cancelled. Note that we purposefully check for cancellation before incrementing the series
	// index so that we check for cancellation at least once for all selectors.
	// See https://github.com/prometheus/prometheus/pull/14118 for more explanation of why we use 128 (rather than say 100).
	if s.seriesIdx%128 == 0 && ctx.Err() != nil {
		return nil, nil, context.Cause(ctx)
	}

	s.updateSeriesSubsetBitmap()
	s.seriesIdx++

	return s.series.Pop().Iterator(existing), s.seriesSubsetBitmap, nil
}

func (s *Selector) updateSeriesSubsetBitmap() {
	for subsetIdx, subset := range s.Subsets {
		s.seriesSubsetBitmap[subsetIdx] = subset.matchingSeries[s.seriesIdx]
	}
}

func (s *Selector) FinishedReading(ctx context.Context) {
	if !s.haveReportedCardinality {
		// If SeriesMetadata was never called, but FinishedReading was called, this means the query succeeded
		// without needing to read this selector (eg. because a binary operation meant no series from this selector were needed).
		// Report cardinality 0 so that cardinality estimates are more accurate.
		// This also ensures a cardinality estimate can be generated next time this expression is evaluated (no estimate can be
		// generated if any selector's cardinality is not cached).
		s.reportCardinality(ctx, 0)
	}
}

func (s *Selector) Close() {
	if s.specCancel != nil {
		s.specCancel(errSpeculativeProbeCanceled)
		s.specCancel = nil
	}

	if s.series != nil {
		s.series.Close()
		s.series = nil
	}

	if s.querier != nil {
		_ = s.querier.Close()
		s.querier = nil
	}

	s.seriesSet = nil

	for idx := range s.Subsets {
		types.BoolSlicePool.Put(&s.Subsets[idx].matchingSeries, s.MemoryConsumptionTracker)
	}

	s.Subsets = nil
	types.BoolSlicePool.Put(&s.seriesSubsetBitmap, s.MemoryConsumptionTracker)
	s.activeTracker = nil
}

// seriesList is a FIFO queue of storage.Series.
//
// It is implemented as a linked list of slices of storage.Series, to allow O(1) insertion
// without the memory overhead of a linked list node per storage.Series.
type seriesList struct {
	currentSeriesBatch        *seriesBatch
	seriesIndexInCurrentBatch int

	lastSeriesBatch *seriesBatch

	length                   int
	memoryConsumptionTracker *limiter.MemoryConsumptionTracker
}

func newSeriesList(memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *seriesList {
	firstBatch := getSeriesBatch()

	return &seriesList{
		currentSeriesBatch:       firstBatch,
		lastSeriesBatch:          firstBatch,
		memoryConsumptionTracker: memoryConsumptionTracker,
	}
}

// Add adds s to the end of this seriesList.
func (l *seriesList) Add(s storage.Series) {
	if len(l.lastSeriesBatch.series) == cap(l.lastSeriesBatch.series) {
		nextBatch := getSeriesBatch()
		l.lastSeriesBatch.next = nextBatch
		l.lastSeriesBatch = nextBatch
	}

	l.lastSeriesBatch.series = append(l.lastSeriesBatch.series, s)
	l.length++
}

// Len returns the total number of series ever added to this seriesList.
func (l *seriesList) Len() int {
	return l.length
}

// ToSeriesMetadata returns a SeriesMetadata value for each series added to this seriesList.
//
// Calling ToSeriesMetadata after calling Pop may return an incomplete list.
func (l *seriesList) ToSeriesMetadata() ([]types.SeriesMetadata, error) {
	metadata, err := types.SeriesMetadataSlicePool.Get(l.length, l.memoryConsumptionTracker)
	if err != nil {
		return nil, err
	}

	batch := l.currentSeriesBatch

	for batch != nil {
		for _, s := range batch.series {
			// Assign to a temporary before updating metadata because AppendSeriesMetadata returns
			// (nil, err) on failure; keeping metadata intact lets us return already-charged labels
			// and the pooled slice cleanly.
			next, err := types.AppendSeriesMetadata(l.memoryConsumptionTracker, metadata, types.SeriesMetadata{Labels: s.Labels()})
			if err != nil {
				types.SeriesMetadataSlicePool.Put(&metadata, l.memoryConsumptionTracker)
				return nil, err
			}
			metadata = next
		}

		batch = batch.next
	}

	return metadata, nil
}

// Pop returns the next series from the head of this seriesList, and advances
// to the next item in this seriesList.
func (l *seriesList) Pop() storage.Series {
	if l.currentSeriesBatch == nil || len(l.currentSeriesBatch.series) == 0 {
		panic("no more series to pop")
	}

	s := l.currentSeriesBatch.series[l.seriesIndexInCurrentBatch]
	l.seriesIndexInCurrentBatch++

	if l.seriesIndexInCurrentBatch == len(l.currentSeriesBatch.series) {
		b := l.currentSeriesBatch
		l.currentSeriesBatch = l.currentSeriesBatch.next
		putSeriesBatch(b)
		l.seriesIndexInCurrentBatch = 0
	}

	return s
}

// Close releases resources associated with this seriesList.
func (l *seriesList) Close() {
	for l.currentSeriesBatch != nil {
		b := l.currentSeriesBatch
		l.currentSeriesBatch = l.currentSeriesBatch.next
		putSeriesBatch(b)
	}

	l.lastSeriesBatch = nil // Should have been put back in the pool as part of the loop above.
}

type seriesBatch struct {
	series []storage.Series
	next   *seriesBatch
}

// There's not too much science behind this number: this is based on the batch size used for chunks streaming.
const seriesBatchSize = 256

var seriesBatchPool = sync.Pool{New: func() any {
	return &seriesBatch{
		series: make([]storage.Series, 0, seriesBatchSize),
		next:   nil,
	}
}}

func getSeriesBatch() *seriesBatch {
	return seriesBatchPool.Get().(*seriesBatch)
}

func putSeriesBatch(b *seriesBatch) {
	b.series = b.series[:0]
	b.next = nil
	seriesBatchPool.Put(b)
}

type skipHistogramBucketsSeries struct {
	series storage.Series
}

func (s *skipHistogramBucketsSeries) Labels() labels.Labels {
	return s.series.Labels()
}

func (s *skipHistogramBucketsSeries) Iterator(iterator chunkenc.Iterator) chunkenc.Iterator {
	// Try to reuse the iterator if we can.
	if statsIterator, ok := iterator.(*promql.HistogramStatsIterator); ok {
		statsIterator.Reset(s.series.Iterator(statsIterator.Iterator))
		return statsIterator
	}

	return promql.NewHistogramStatsIterator(s.series.Iterator(iterator))
}
