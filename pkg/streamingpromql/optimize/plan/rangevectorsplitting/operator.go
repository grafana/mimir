// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/prometheus/prometheus/blob/main/promql/engine.go
// Provenance-includes-location: https://github.com/prometheus/prometheus/blob/main/promql/functions.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Prometheus Authors

package rangevectorsplitting

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
	"unsafe"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	promts "github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/querier/querierpb"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql/operators"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/functions"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/cache"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
	"github.com/grafana/mimir/pkg/util/spanlogger"
)

// FunctionOverRangeVectorSplit performs range vector function calculation with range splitting and intermediate result
// caching.
// T is the type of intermediate result produced by the function's generate step.
// TODO: consider if we should fallback to the non-split operator if the split version fails for some reason (e.g. too
// much memory used - the non-split version could use less memory as it wouldn't have duplicate series metadata the
// same way the split version does, if multiple splits have the same series).
type FunctionOverRangeVectorSplit[T any] struct {
	MemoryConsumptionTracker *limiter.MemoryConsumptionTracker
	FuncId                   functions.Function
	FuncDef                  functions.FunctionOverRangeVectorDefinition
	Annotations              annotations.Annotations

	metricNames                 *operators.MetricNames
	enableDelayedNameRemoval    bool
	expressionPosition          posrange.PositionRange
	innerNodeExpressionPosition posrange.PositionRange

	emitAnnotationFunc   types.EmitAnnotationFunc
	seriesValidationFunc functions.RangeVectorSeriesValidationFunction

	cache *cache.Cache[T]
	codec cache.SplitCodec[T]

	innerNode      planning.Node
	materializer   *planning.Materializer
	queryTimeRange types.QueryTimeRange
	innerCacheKey  []byte
	splitRanges    []Range

	generateFunc SplitGenerateFunc[T]
	combineFunc  SplitCombineFunc[T]

	splits []Split[T]
	// seriesToSplits is ordered the same way as SeriesMetadata
	seriesToSplits      [][]SplitSeries
	seriesToSplitsBytes uint64 // Memory consumption tracked for seriesToSplits.
	currentSeriesIdx    int
	// piecesBuffer is reused by NextSeries to collect the intermediate results.
	piecesBuffer []T

	metadataConsumed      bool
	finishedReadingCalled bool
	storedInCache         bool

	hasRangesToCache     bool
	unconsumedSeriesRead int

	logger     log.Logger
	cacheStats *cache.CacheStats

	prepareStart             time.Time
	prepareEnd               time.Time
	seriesMetadataStart      time.Time
	seriesMetadataEnd        time.Time
	finishedReadingStart     time.Time
	finishedReadingEnd       time.Time
	storeResultsInCacheStart time.Time
	storeResultsInCacheEnd   time.Time
}

var _ types.InstantVectorOperator = (*FunctionOverRangeVectorSplit[any])(nil)

func NewSplittingFunctionOverRangeVector[T any](
	innerNode planning.Node,
	materializer *planning.Materializer,
	timeRange types.QueryTimeRange,
	ranges []Range,
	innerCacheKey []byte,
	cacheFactory *cache.CacheFactory,
	funcId functions.Function,
	funcDef functions.FunctionOverRangeVectorDefinition,
	generateFunc SplitGenerateFunc[T],
	combineFunc SplitCombineFunc[T],
	codec cache.SplitCodec[T],
	expressionPosition posrange.PositionRange,
	memoryConsumptionTracker *limiter.MemoryConsumptionTracker,
	enableDelayedNameRemoval bool,
	logger log.Logger,
) (*FunctionOverRangeVectorSplit[T], error) {
	if !timeRange.IsInstant {
		return nil, fmt.Errorf("FunctionOverRangeVectorSplit only supports instant queries")
	}

	innerNodeExpressionPosition, err := innerNode.ExpressionPosition()
	if err != nil {
		return nil, fmt.Errorf("failed to get inner node expression position: %w", err)
	}

	o := &FunctionOverRangeVectorSplit[T]{
		innerNode:                   innerNode,
		materializer:                materializer,
		queryTimeRange:              timeRange,
		splitRanges:                 ranges,
		innerCacheKey:               innerCacheKey,
		cache:                       cache.NewCache(cacheFactory, codec),
		codec:                       codec,
		FuncId:                      funcId,
		FuncDef:                     funcDef,
		generateFunc:                generateFunc,
		combineFunc:                 combineFunc,
		MemoryConsumptionTracker:    memoryConsumptionTracker,
		expressionPosition:          expressionPosition,
		innerNodeExpressionPosition: innerNodeExpressionPosition,
		enableDelayedNameRemoval:    enableDelayedNameRemoval,
		logger:                      logger,
		cacheStats:                  &cache.CacheStats{},
	}

	if funcDef.SeriesValidationFuncFactory != nil {
		o.seriesValidationFunc = funcDef.SeriesValidationFuncFactory()
	}

	if funcDef.NeedsSeriesNamesForAnnotations {
		o.metricNames = &operators.MetricNames{}
	}

	o.emitAnnotationFunc = o.emitAnnotation // This is an optimisation to avoid creating the EmitAnnotationFunc instance on every usage.

	return o, nil
}

func (m *FunctionOverRangeVectorSplit[T]) ExpressionPosition() posrange.PositionRange {
	return m.expressionPosition
}

func (m *FunctionOverRangeVectorSplit[T]) Prepare(ctx context.Context, params *types.PrepareParams) error {
	m.prepareStart = time.Now()
	defer func() {
		m.prepareEnd = time.Now()
	}()

	stats.FromContext(ctx).AddSplitRangeVectors(1)

	if err := m.createSplits(ctx); err != nil {
		return err
	}
	for _, split := range m.splits {
		if err := split.Prepare(ctx, params); err != nil {
			return err
		}
	}
	return nil
}

func (m *FunctionOverRangeVectorSplit[T]) AfterPrepare(ctx context.Context) error {
	for _, split := range m.splits {
		if err := split.AfterPrepare(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (m *FunctionOverRangeVectorSplit[T]) createSplits(ctx context.Context) error {
	cachedEntries, err := m.getCachedEntries(ctx)
	if err != nil {
		return err
	}
	defer cachedEntries.Close()
	nextCachedEntry := 0

	var currentUncachedRanges []Range
	var currentRangeLength int64

	flushCurrentUncachedRanges := func() error {
		if len(currentUncachedRanges) == 0 {
			return nil
		}

		split, err := NewUncachedSplit(ctx, currentUncachedRanges, currentRangeLength, m)
		if err != nil {
			return err
		}

		m.splits = append(m.splits, split)
		currentUncachedRanges = nil
		return nil
	}

	for _, splitRange := range m.splitRanges {
		if splitRange.Cacheable {
			cached, err := cachedEntries.Decode(nextCachedEntry)
			if err != nil {
				return err
			}
			nextCachedEntry++

			if cached.Start != splitRange.Start || cached.End != splitRange.End {
				panic(fmt.Sprintf("cached result time range (%d, %d] does not match split range (%d, %d]",
					cached.Start, cached.End, splitRange.Start, splitRange.End))
			}

			if cached.Found {
				if err := flushCurrentUncachedRanges(); err != nil {
					return err
				}

				cachedSplit, err := NewCachedSplit(ctx, cached, m)
				if err != nil {
					return err
				}
				m.splits = append(m.splits, cachedSplit)
				continue
			}
			m.hasRangesToCache = true
		}

		thisRangeLength := splitRange.End - splitRange.Start

		if len(currentUncachedRanges) > 0 && thisRangeLength == currentRangeLength {
			currentUncachedRanges = append(currentUncachedRanges, splitRange)
		} else {
			if err := flushCurrentUncachedRanges(); err != nil {
				return err
			}

			currentUncachedRanges = append(currentUncachedRanges, splitRange)
			currentRangeLength = thisRangeLength
		}
	}

	// Create split from final uncached ranges if they exist.
	return flushCurrentUncachedRanges()
}

// getCachedEntries looks up the cache entries for all cacheable split ranges using a single cache request.
// The returned entries are in the same order as the cacheable ranges in m.splitRanges.
func (m *FunctionOverRangeVectorSplit[T]) getCachedEntries(ctx context.Context) (*cache.CachedEntries[T], error) {
	var cacheableRanges []cache.GetRange

	for _, splitRange := range m.splitRanges {
		if splitRange.Cacheable {
			cacheableRanges = append(cacheableRanges, cache.GetRange{Start: splitRange.Start, End: splitRange.End})
		}
	}

	return m.cache.GetMulti(ctx, m.FuncId, m.innerCacheKey, cacheableRanges, m.cacheStats, m.MemoryConsumptionTracker)
}

func (m *FunctionOverRangeVectorSplit[T]) materializeOperatorForTimeRange(ctx context.Context, start int64, end int64, step int64) (types.RangeVectorOperator, error) {
	splitTimeRange, overrideTimeParams := queryTimeRangeForSplit(start, end, step)

	op, err := m.materializer.ConvertNodeToOperatorWithSubRange(ctx, m.innerNode, splitTimeRange, overrideTimeParams)
	if err != nil {
		return nil, err
	}

	innerOperator, ok := op.(types.RangeVectorOperator)
	if !ok {
		return nil, fmt.Errorf("error materializing subnode: expected RangeVectorOperator, got %T", op)
	}

	return innerOperator, nil
}

func (m *FunctionOverRangeVectorSplit[T]) SeriesMetadata(ctx context.Context, matchers types.Matchers) ([]types.SeriesMetadata, error) {
	if m.metadataConsumed {
		return nil, fmt.Errorf("SeriesMetadata() called multiple times on FunctionOverRangeVectorSplit")
	}

	m.seriesMetadataStart = time.Now()
	defer func() {
		m.seriesMetadataEnd = time.Now()
	}()

	var err error
	var metadata []types.SeriesMetadata
	metadata, m.seriesToSplits, err = m.mergeSplitsMetadata(ctx, matchers)
	if err != nil {
		return nil, err
	}

	if m.metricNames != nil {
		m.metricNames.CaptureMetricNames(metadata)
	}

	m.metadataConsumed = true

	if m.FuncDef.SeriesMetadataFunction.Func != nil {
		return m.FuncDef.SeriesMetadataFunction.Func(metadata, m.MemoryConsumptionTracker, m.enableDelayedNameRemoval)
	}
	return metadata, nil
}

func (m *FunctionOverRangeVectorSplit[T]) mergeSplitsMetadata(ctx context.Context, matchers types.Matchers) ([]types.SeriesMetadata, [][]SplitSeries, error) {
	if len(m.splits) == 0 {
		return nil, nil, nil
	}

	seriesMap := make(map[string]int)
	seriesMapBytes := uint64(0)
	defer func() {
		m.MemoryConsumptionTracker.DecreaseMemoryConsumption(seriesMapBytes, limiter.RangeVectorSplittingSeriesMetadata)
	}()

	var seriesToSplits [][]SplitSeries

	// addToMergedSeries tracks key, the series' key in seriesMap, only for the first split that has the series.
	addToMergedSeries := func(mergedIdx int, splitSeries SplitSeries, key string) error {
		newMapBytes := uint64(0)
		oldSliceBytes := types.SliceSize(seriesToSplits)
		if mergedIdx == len(seriesToSplits) {
			newMapBytes = seriesMapEntrySize + uint64(len(key))
			seriesToSplits = append(seriesToSplits, nil)
		}
		oldSliceBytes += types.SliceSize(seriesToSplits[mergedIdx])
		seriesToSplits[mergedIdx] = append(seriesToSplits[mergedIdx], splitSeries)

		newSliceBytes := types.SliceSize(seriesToSplits) + types.SliceSize(seriesToSplits[mergedIdx]) - oldSliceBytes
		if err := m.MemoryConsumptionTracker.IncreaseMemoryConsumption(newMapBytes+newSliceBytes, limiter.RangeVectorSplittingSeriesMetadata); err != nil {
			return err
		}
		seriesMapBytes += newMapBytes
		m.seriesToSplitsBytes += newSliceBytes
		return nil
	}

	labelBytes := make([]byte, 0, types.LabelBytesBufferSize)

	// Reuse split 0's metadata as base instead of copying.
	mergedMetadata, err := m.splits[0].SeriesMetadata(ctx, matchers)
	if err != nil {
		return nil, nil, err
	}
	for splitLocalIdx, serieMetadata := range mergedMetadata {
		labelBytes = serieMetadata.Labels.Bytes(labelBytes)
		key := string(labelBytes)

		// Storage guarantees unique series, so each label set appears only once.
		// TODO: this may not hold after https://github.com/grafana/mimir/issues/13863
		seriesMap[key] = splitLocalIdx
		if err := addToMergedSeries(splitLocalIdx, SplitSeries{0, splitLocalIdx}, key); err != nil {
			return nil, nil, err
		}
		m.splits[0].AppendMergedSeriesIndex(splitLocalIdx, splitLocalIdx)
	}

	for splitIdx := 1; splitIdx < len(m.splits); splitIdx++ {
		split := m.splits[splitIdx]
		splitMetadata, err := split.SeriesMetadata(ctx, matchers)
		if err != nil {
			return nil, nil, err
		}

		for splitLocalIdx, seriesMetadata := range splitMetadata {
			labelBytes = seriesMetadata.Labels.Bytes(labelBytes)
			key := string(labelBytes)

			mergedIdx, exists := seriesMap[key]
			if !exists {
				mergedIdx = len(mergedMetadata)
				seriesMap[key] = mergedIdx
				mergedMetadata, err = types.SeriesMetadataSlicePool.AppendToSlice(mergedMetadata, m.MemoryConsumptionTracker, seriesMetadata)
				if err != nil {
					return nil, nil, err
				}
			} else {
				// There is an edge case if subquery splitting and delayed name removal are enabled:
				//  rate(foo[1d]) or label_replace(bar{}, "__name__", "foo", "", "")
				//  Left: {__name__="foo"} + DropName=true (from rate)
				//  Right: {__name__="foo"} + DropName=false (no functions to set DropName=true)
				//  If the left is missing from some splits, we get inconsistent DropNames.
				//  DeduplicateAndMerge will take the DropName value from the LHS, if results exist for the LHS at
				//  any point. Otherwise the RHS DropName is used.
				//  In the split case, if there are splits that don't have the LHS, we can get inconsistent
				//  DropNames across splits. The splits don't know whether there were samples from the LHS or not so
				//  cannot always reproduce the non-split behaviour.
				// We handle this by keeping the DropName value from whichever split first introduced the series,
				// rather than erroring, even though this can differ from the non-split behaviour.
				m.MemoryConsumptionTracker.DecreaseMemoryConsumptionForLabels(seriesMetadata.Labels)
			}
			if err := addToMergedSeries(mergedIdx, SplitSeries{
				SplitIdx:            splitIdx,
				SplitLocalSeriesIdx: splitLocalIdx,
			}, key); err != nil {
				return nil, nil, err
			}
			m.splits[splitIdx].AppendMergedSeriesIndex(splitLocalIdx, mergedIdx)

			labelBytes = labelBytes[:0]
		}

		// Clear elements in metadata before putting back in pool, since element decrease is already accounted for.
		clear(splitMetadata)
		types.SeriesMetadataSlicePool.Put(&splitMetadata, m.MemoryConsumptionTracker)
	}

	return mergedMetadata, seriesToSplits, nil
}

func (m *FunctionOverRangeVectorSplit[T]) NextSeries(ctx context.Context) (types.InstantVectorSeriesData, error) {
	if m.currentSeriesIdx >= len(m.seriesToSplits) {
		return types.InstantVectorSeriesData{}, types.EOS
	}

	splitSeriesList := m.seriesToSplits[m.currentSeriesIdx]

	if m.piecesBuffer == nil {
		// A series has at most one intermediate result for each range.
		pieces := make([]T, 0, len(m.splitRanges))
		if err := m.MemoryConsumptionTracker.IncreaseMemoryConsumption(types.SliceSize(pieces), limiter.RangeVectorSplittingIntermediateResults); err != nil {
			return types.InstantVectorSeriesData{}, err
		}
		m.piecesBuffer = pieces
	}

	pieces := m.piecesBuffer
	piecesReferencedBytes := uint64(0)
	defer func() {
		// Do not clear all of m.piecesBuffer, because a series can have results for only a few of many ranges.
		clear(pieces)
		m.MemoryConsumptionTracker.DecreaseMemoryConsumption(piecesReferencedBytes, limiter.RangeVectorSplittingIntermediateResults)
	}()
	for _, splitSeries := range splitSeriesList {
		var referencedBytes uint64
		var err error
		pieces, referencedBytes, err = m.splits[splitSeries.SplitIdx].AppendResultsAt(ctx, splitSeries.SplitLocalSeriesIdx, pieces)
		if err != nil {
			return types.InstantVectorSeriesData{}, err
		}
		piecesReferencedBytes += referencedBytes
	}

	rangeStart := m.splitRanges[0].Start
	rangeEnd := m.splitRanges[len(m.splitRanges)-1].End

	f, hasFloat, h, err := m.combineFunc(pieces, rangeStart, rangeEnd, m.emitAnnotationFunc, m.MemoryConsumptionTracker)
	if err != nil {
		return types.InstantVectorSeriesData{}, err
	}

	data := types.InstantVectorSeriesData{}

	stepT := m.queryTimeRange.StartT

	if hasFloat {
		data.Floats, err = types.FPointSlicePool.Get(1, m.MemoryConsumptionTracker)
		if err != nil {
			return types.InstantVectorSeriesData{}, err
		}
		data.Floats = append(data.Floats, promql.FPoint{T: stepT, F: f})
	}
	if h != nil {
		data.Histograms, err = types.HPointSlicePool.Get(1, m.MemoryConsumptionTracker)
		if err != nil {
			return types.InstantVectorSeriesData{}, err
		}
		data.Histograms = append(data.Histograms, promql.HPoint{T: stepT, H: h})
	}

	// Validation after single step, won't work for range queries if we supported them for splitting.
	if m.seriesValidationFunc != nil {
		var metricName string
		if m.metricNames != nil {
			metricName = m.metricNames.GetMetricNameForSeries(m.currentSeriesIdx)
		}
		m.seriesValidationFunc(data, metricName, m.emitAnnotationFunc)
	}

	m.currentSeriesIdx++
	return data, nil
}

func (m *FunctionOverRangeVectorSplit[T]) emitAnnotation(generator types.AnnotationGenerator) {
	var metricName string
	if m.metricNames != nil {
		metricName = m.metricNames.GetMetricNameForSeries(m.currentSeriesIdx)
	}
	m.Annotations.Add(generator(metricName, m.innerNodeExpressionPosition))
}

func (m *FunctionOverRangeVectorSplit[T]) FinishedReading(ctx context.Context) error {
	// Don't call FinishedReading again if we have already done so
	if m.finishedReadingCalled {
		return nil
	}

	m.finishedReadingStart = time.Now()

	if err := m.consumeRemainingSeries(ctx); err != nil {
		return err
	}

	for _, split := range m.splits {
		if err := split.FinishedReading(ctx); err != nil {
			return err
		}
	}

	m.finishedReadingEnd = time.Now()
	m.finishedReadingCalled = true
	return nil
}

// consumeRemainingSeries reads any series the parent did not consume, so complete intermediate results can be cached.
func (m *FunctionOverRangeVectorSplit[T]) consumeRemainingSeries(ctx context.Context) error {
	if !m.hasRangesToCache {
		return nil
	}

	if !m.metadataConsumed {
		metadata, err := m.SeriesMetadata(ctx, nil)
		if err != nil {
			return err
		}
		// The parent will not use the returned slice, and returning it to the pool does not modify the retained label data.
		types.SeriesMetadataSlicePool.Put(&metadata, m.MemoryConsumptionTracker)
	}

	m.unconsumedSeriesRead = len(m.seriesToSplits) - m.currentSeriesIdx
	for m.currentSeriesIdx < len(m.seriesToSplits) {
		data, err := m.NextSeries(ctx)
		if err != nil {
			return err
		}
		// NextSeries retains intermediate results for the cache. The parent will not read the final result.
		types.PutInstantVectorSeriesData(data, m.MemoryConsumptionTracker)
	}
	return nil
}

func (m *FunctionOverRangeVectorSplit[T]) storeResultsInCache(ctx context.Context) error {
	logger := spanlogger.FromContext(ctx, m.logger)

	// Don't cache if we have cached already
	if m.storedInCache {
		return errors.New("should not call FunctionOverRangeVectorSplit.storeResultsInCache multiple times")
	}
	if !m.finishedReadingCalled {
		return errors.New("should not call FunctionOverRangeVectorSplit.storeResultsInCache before FinishedReading")
	}

	// These checks are defensive, FinishedReading consumes all remaining data when there are cacheable range misses.
	// Metadata or series may remain unread when there are no cacheable ranges to populate.
	shouldCache := true
	if !m.metadataConsumed {
		level.Debug(logger).Log("msg", "skipping caching as SeriesMetadata() was not called")
		shouldCache = false
	}
	if m.currentSeriesIdx < len(m.seriesToSplits) {
		level.Debug(logger).Log("msg", "skipping caching as not all series processed by NextSeries()")
		shouldCache = false
	}

	m.storeResultsInCacheStart = time.Now()

	var cachedSplitCount, uncachedSplitCount, uncachedRangeCount, cachedRangeCount int
	for _, split := range m.splits {
		if split.IsCached() {
			cachedSplitCount++
			cachedRangeCount += split.RangeCount()
		} else {
			uncachedSplitCount++
			uncachedRangeCount += split.RangeCount()
		}
	}

	if shouldCache {
		for _, split := range m.splits {
			if err := split.StoreResultsInCache(ctx); err != nil {
				return err
			}
		}
	}

	m.storeResultsInCacheEnd = time.Now()

	// Logging stats at info level while feature is experimental and being tested.
	// TODO: reduce log level to debug and remove overly detailed stats when feature is mature.
	level.Info(logger).Log(
		"msg", "range vector splitting stats",
		"function", m.FuncId.PromQLName(),
		"query_start_ms", m.queryTimeRange.StartT,
		"query_end_ms", m.queryTimeRange.EndT,
		"inner_describe", m.innerNode.Describe(),
		"splits_total", len(m.splits),
		"splits_cached", cachedSplitCount,
		"splits_uncached", uncachedSplitCount,
		"ranges_total", uncachedRangeCount+cachedRangeCount,
		"ranges_cached", cachedRangeCount,
		"ranges_uncached", uncachedRangeCount,
		"series_read", m.currentSeriesIdx,
		"unconsumed_series_read", m.unconsumedSeriesRead,
		"eligible_to_store_results_in_cache", shouldCache,
		"cache_entries_read", m.cacheStats.ReadEntries,
		"cache_entries_written", m.cacheStats.WrittenEntries,
		"max_series_per_entry", m.cacheStats.MaxSeries,
		"min_series_per_entry", m.cacheStats.MinSeries,
		"total_series_across_entries", m.cacheStats.TotalSeries,
		"filtered_out_series_across_entries", m.cacheStats.FilteredOutSeries,
		"max_bytes_per_entry", m.cacheStats.MaxBytes,
		"min_bytes_per_entry", m.cacheStats.MinBytes,
		"total_cache_bytes", m.cacheStats.TotalBytes,
		"prepare_duration", m.prepareEnd.Sub(m.prepareStart),
		"series_metadata_duration", m.seriesMetadataEnd.Sub(m.seriesMetadataStart),
		"metadata_end_to_finished_reading_start_duration", m.finishedReadingStart.Sub(m.seriesMetadataEnd),
		"finished_reading_duration", m.finishedReadingEnd.Sub(m.finishedReadingStart),
		"store_results_in_cache_duration", m.storeResultsInCacheEnd.Sub(m.storeResultsInCacheStart),
		"total_duration", m.storeResultsInCacheEnd.Sub(m.prepareStart),
	)

	return nil
}

func (m *FunctionOverRangeVectorSplit[T]) Finalize(ctx context.Context) (*types.OperatorEvaluationStats, annotations.Annotations, error) {
	var finalStats *types.OperatorEvaluationStats

	for _, split := range m.splits {
		rangeStats, rangeAnnos, err := split.Finalize(ctx)
		if err != nil {
			return nil, nil, err
		}

		// Create finalStats once we have at least one set of stats from the splits, so that we know how many subsets
		// are needed.
		if finalStats == nil {
			finalStats, err = types.NewOperatorEvaluationStats(ctx, m.queryTimeRange, m.MemoryConsumptionTracker, rangeStats[0].GetSubsetCount())
			if err != nil {
				return nil, nil, err
			}
		}

		for _, s := range rangeStats {
			if err := finalStats.AddSingleStep(s); err != nil {
				return nil, nil, err
			}
		}

		m.Annotations.Merge(rangeAnnos)
	}

	// Now that we've retrieved stats for all splits, store the results in the cache.
	if err := m.storeResultsInCache(ctx); err != nil {
		return nil, nil, err
	}

	return finalStats, m.Annotations, nil
}

func (m *FunctionOverRangeVectorSplit[T]) Close() {
	for _, split := range m.splits {
		split.Close()
	}

	m.MemoryConsumptionTracker.DecreaseMemoryConsumption(types.SliceSize(m.piecesBuffer), limiter.RangeVectorSplittingIntermediateResults)
	m.piecesBuffer = nil

	m.MemoryConsumptionTracker.DecreaseMemoryConsumption(m.seriesToSplitsBytes, limiter.RangeVectorSplittingSeriesMetadata)
	m.seriesToSplits = nil
	m.seriesToSplitsBytes = 0
}

// seriesMapEntrySize ignores the map's own overhead and unused capacity.
const seriesMapEntrySize = uint64(unsafe.Sizeof("") + unsafe.Sizeof(int(0))) // #nosec G103 -- nosemgrep: use-of-unsafe-block

type Split[T any] interface {
	Prepare(ctx context.Context, params *types.PrepareParams) error
	AfterPrepare(ctx context.Context) error
	// SeriesMetadata returns the metadata for the split. It is expected to only be called once. The caller is expected
	// to put the metadata slice and metadata back in the pool.
	SeriesMetadata(ctx context.Context, matchers types.Matchers) ([]types.SeriesMetadata, error)
	// AppendResultsAt appends the results of the series at idx to dst and returns the extended slice.
	// It must be called at most once for each series, because an uncached split does not keep results for a second read.
	// The split can still hold the histograms that the results reference, so the caller must not modify them.
	//
	// The returned number of bytes is the memory consumption tracked for data that the results reference and the split no
	// longer holds. The caller must release it from RangeVectorSplittingIntermediateResults when it drops the results.
	AppendResultsAt(ctx context.Context, idx int, dst []T) ([]T, uint64, error)
	// AppendMergedSeriesIndex records the mapping from a split-local series index to the parent's merged series index.
	// This is used to make sure annotations emitted when generating the result for an uncached split reference the
	// correct metric name.
	AppendMergedSeriesIndex(splitLocalIdx int, mergedIdx int)
	FinishedReading(ctx context.Context) error
	// Finalize returns the stats and annotations for the split, with one OperatorEvaluationStats instance per range.
	// The caller must not modify the returned slice or the instances within it.
	// The implementation is responsible for closing the returned stats instances when Close() is called.
	Finalize(ctx context.Context) ([]*types.OperatorEvaluationStats, annotations.Annotations, error)
	StoreResultsInCache(ctx context.Context) error
	Close()
	IsCached() bool
	RangeCount() int
}

type SplitSeries struct {
	SplitIdx            int
	SplitLocalSeriesIdx int
}

type CachedSplit[T any] struct {
	seriesMetadata           []types.SeriesMetadata
	annotations              querierpb.Annotations
	results                  []T
	annotationsBytes         uint64 // Memory consumption tracked for annotations.
	resultsBytes             uint64 // Memory consumption tracked for results.
	stats                    *types.OperatorEvaluationStats
	memoryConsumptionTracker *limiter.MemoryConsumptionTracker
}

func (c *CachedSplit[T]) RangeCount() int {
	return 1
}

// NewCachedSplit creates a CachedSplit from a decoded cache entry.
// The CachedSplit releases the memory consumption tracked for cached.Results.
func NewCachedSplit[T any](ctx context.Context, cached cache.GetResult[T], parent *FunctionOverRangeVectorSplit[T]) (*CachedSplit[T], error) {
	seriesMetadata, err := types.SeriesMetadataSlicePool.Get(len(cached.SeriesMetadata), parent.MemoryConsumptionTracker)
	if err != nil {
		return nil, err
	}

	for _, entry := range cached.SeriesMetadata {
		metadata := types.SeriesMetadata{Labels: mimirpb.FromLabelAdaptersToLabelsWithCopy(entry.Labels), DropName: entry.DropName}
		if err := parent.MemoryConsumptionTracker.IncreaseMemoryConsumptionForLabels(metadata.Labels); err != nil {
			return nil, err
		}
		seriesMetadata = append(seriesMetadata, metadata)
	}

	stats, err := cached.Stats.Decode(ctx, parent.MemoryConsumptionTracker)
	if err != nil {
		return nil, err
	}

	annotationsBytes := uint64(0)
	for _, annos := range [][]string{cached.Annotations.Warnings, cached.Annotations.Infos} {
		annotationsBytes += types.SliceSize(annos)
		for _, anno := range annos {
			annotationsBytes += uint64(len(anno))
		}
	}
	if err := parent.MemoryConsumptionTracker.IncreaseMemoryConsumption(annotationsBytes, limiter.RangeVectorSplittingIntermediateResults); err != nil {
		return nil, err
	}

	return &CachedSplit[T]{
		seriesMetadata:           seriesMetadata,
		annotations:              cached.Annotations,
		annotationsBytes:         annotationsBytes,
		results:                  cached.Results,
		resultsBytes:             cached.ResultsMemoryBytes,
		stats:                    stats,
		memoryConsumptionTracker: parent.MemoryConsumptionTracker,
	}, nil
}

func (p *CachedSplit[T]) Prepare(ctx context.Context, params *types.PrepareParams) error {
	return nil
}

func (p *CachedSplit[T]) AfterPrepare(ctx context.Context) error {
	return nil
}

func (c *CachedSplit[T]) SeriesMetadata(ctx context.Context, matchers types.Matchers) ([]types.SeriesMetadata, error) {
	metadata := c.seriesMetadata
	// Set metadata to nil as a defense against double reads (which shouldn't happen)
	c.seriesMetadata = nil
	return metadata, nil
}

func (c *CachedSplit[T]) AppendResultsAt(_ context.Context, idx int, dst []T) ([]T, uint64, error) {
	if idx >= len(c.results) {
		return nil, 0, fmt.Errorf("index %d out of range for %d results", idx, len(c.results))
	}
	return append(dst, c.results[idx]), 0, nil
}

func (c *CachedSplit[T]) FinishedReading(_ context.Context) error {
	c.releaseResults()
	return nil
}

func (c *CachedSplit[T]) releaseResults() {
	c.memoryConsumptionTracker.DecreaseMemoryConsumption(c.resultsBytes, limiter.RangeVectorSplittingIntermediateResults)
	c.results = nil
	c.resultsBytes = 0
}

func (c *CachedSplit[T]) Finalize(ctx context.Context) ([]*types.OperatorEvaluationStats, annotations.Annotations, error) {
	return []*types.OperatorEvaluationStats{c.stats}, c.annotations.Decode(), nil
}

func (c *CachedSplit[T]) StoreResultsInCache(_ context.Context) error {
	return nil
}

func (c *CachedSplit[T]) Close() {
	types.SeriesMetadataSlicePool.Put(&c.seriesMetadata, c.memoryConsumptionTracker)
	c.releaseResults()
	c.memoryConsumptionTracker.DecreaseMemoryConsumption(c.annotationsBytes, limiter.RangeVectorSplittingIntermediateResults)
	c.annotations = querierpb.Annotations{}
	c.annotationsBytes = 0
	c.stats.Close()
}

func (c *CachedSplit[T]) AppendMergedSeriesIndex(_, _ int) {}

func (c *CachedSplit[T]) IsCached() bool {
	return true
}

type UncachedSplit[T any] struct {
	ranges   []Range
	operator types.RangeVectorOperator

	parent *FunctionOverRangeVectorSplit[T]

	// Data to cache
	// rangeResults and rangeSeriesMetadata are empty for ranges that were not cacheable when the series were read.
	// seriesMetadata is nil if none of the ranges were cacheable.
	// Finalize can still make the ranges not cacheable. Their data then stays here until Close.
	rangeResults        [][]T
	rangeAnnotations    []*annotations.Annotations
	seriesMetadata      []querierpb.SeriesMetadata
	rangeSeriesMetadata [][]int // metadata idx per range idx
	stats               []*types.OperatorEvaluationStats

	// rangeBytes is the size of rangeResults, the data they reference and rangeSeriesMetadata, per range idx.
	rangeBytes []uint64
	// resultsBytes is the memory consumption tracked for everything in rangeBytes, and for results that the parent has
	// not read yet. It does not include memory consumption that AppendResultsAt passed to the parent.
	resultsBytes uint64
	// seriesMetadataBytes is the memory consumption tracked for seriesMetadata and localToMergedIdx.
	seriesMetadataBytes uint64

	// operatorAnnotations holds annotations from operator.Finalize(), eg. from a nested function inside a
	// split subquery. Unlike rangeAnnotations, these apply to the whole group, not one range specifically.
	operatorAnnotations annotations.Annotations

	// localToMergedIdx maps split-local series index to the parent's merged series index.
	// Used by emitAndCaptureAnnotation to look up the correct metric name when generating results.
	localToMergedIdx      []int
	currentLocalSeriesIdx int

	finishedReadingCalled bool
	resultGetter          *ResultGetter[T]
}

func (p *UncachedSplit[T]) RangeCount() int {
	return len(p.ranges)
}

func NewUncachedSplit[T any](
	ctx context.Context,
	ranges []Range,
	rangeLength int64,
	parent *FunctionOverRangeVectorSplit[T],
) (*UncachedSplit[T], error) {
	operator, err := parent.materializeOperatorForTimeRange(ctx, ranges[0].Start, ranges[len(ranges)-1].End, rangeLength)
	if err != nil {
		return nil, err
	}

	rangeSeriesMetadata := make([][]int, len(ranges))
	rangeResults := make([][]T, len(ranges))
	rangeAnnotations := make([]*annotations.Annotations, len(ranges))
	for i := range ranges {
		rangeAnnotations[i] = annotations.New()
	}

	return &UncachedSplit[T]{
		ranges:                ranges,
		operator:              operator,
		parent:                parent,
		rangeResults:          rangeResults,
		rangeAnnotations:      rangeAnnotations,
		rangeSeriesMetadata:   rangeSeriesMetadata,
		rangeBytes:            make([]uint64, len(ranges)),
		finishedReadingCalled: false,
	}, nil
}

func (p *UncachedSplit[T]) Prepare(ctx context.Context, params *types.PrepareParams) error {
	return p.operator.Prepare(ctx, params)
}

func (p *UncachedSplit[T]) AfterPrepare(ctx context.Context) error {
	return p.operator.AfterPrepare(ctx)
}

func (p *UncachedSplit[T]) SeriesMetadata(ctx context.Context, _ types.Matchers) ([]types.SeriesMetadata, error) {
	// Ignore optional matchers for now, to ensure we get the same data no matter if narrow selectors is enabled or not.
	// Otherwise we could have cache key collisions between different queries which have different additional matchers.
	// TODO: add additional matchers to cache key so this isn't a problem anymore
	seriesMetadata, err := p.operator.SeriesMetadata(ctx, nil)
	if err != nil {
		return nil, err
	}

	hasCacheableRange := slices.ContainsFunc(p.ranges, func(r Range) bool { return r.Cacheable })
	size := uint64(len(seriesMetadata)) * types.IntSize // For localToMergedIdx.
	if hasCacheableRange {
		// p.seriesMetadata keeps the label names and values in memory after the returned metadata is released, so include
		// their size. Until then, the estimate includes them twice.
		size += uint64(len(seriesMetadata)) * uint64(unsafe.Sizeof(querierpb.SeriesMetadata{})) // #nosec G103 -- nosemgrep: use-of-unsafe-block
		for _, s := range seriesMetadata {
			size += s.Labels.ByteSize() + uint64(s.Labels.Len())*uint64(unsafe.Sizeof(mimirpb.LabelAdapter{})) // #nosec G103 -- nosemgrep: use-of-unsafe-block
		}
	}
	if err := p.parent.MemoryConsumptionTracker.IncreaseMemoryConsumption(size, limiter.RangeVectorSplittingSeriesMetadata); err != nil {
		return nil, err
	}
	p.seriesMetadataBytes = size

	if hasCacheableRange {
		p.seriesMetadata = querierpb.EncodeSeriesMetadataSlice(seriesMetadata)
	}
	p.localToMergedIdx = make([]int, len(seriesMetadata))

	p.resultGetter = NewResultGetter(p.NextSeries)

	return seriesMetadata, nil
}

func (p *UncachedSplit[T]) AppendResultsAt(ctx context.Context, idx int, dst []T) ([]T, uint64, error) {
	results, err := p.resultGetter.GetResultsAtIdx(ctx, idx)
	if err != nil {
		return nil, 0, err
	}

	dst = append(dst, results...)
	p.releaseResults(p.resultsBytesPerSeries())

	// The parent still references this data, so it releases the memory consumption.
	referencedBytes := p.uncacheableReferencedBytes(results)
	p.resultsBytes -= referencedBytes
	return dst, referencedBytes, nil
}

func (p *UncachedSplit[T]) releaseResults(bytes uint64) {
	p.parent.MemoryConsumptionTracker.DecreaseMemoryConsumption(bytes, limiter.RangeVectorSplittingIntermediateResults)
	p.resultsBytes -= bytes
}

// resultsBytesPerSeries returns the size of the slice returned by NextSeries and its entry in the result buffer.
func (p *UncachedSplit[T]) resultsBytesPerSeries() uint64 {
	return uint64(len(p.ranges))*uint64(unsafe.Sizeof(*new(T))) + uint64(unsafe.Sizeof([]T{})) + types.IntSize // #nosec G103 -- nosemgrep: use-of-unsafe-block
}

// uncacheableReferencedBytes returns the size of the data that results of ranges that are not cacheable reference.
// For cacheable ranges, rangeBytes includes the data that the results reference.
func (p *UncachedSplit[T]) uncacheableReferencedBytes(results []T) uint64 {
	size := uint64(0)
	for rangeIdx := range results {
		if !p.ranges[rangeIdx].Cacheable {
			size += p.parent.codec.EstimateReferencedMemory(&results[rangeIdx])
		}
	}
	return size
}

func (p *UncachedSplit[T]) trackResults(bytes uint64) error {
	if err := p.parent.MemoryConsumptionTracker.IncreaseMemoryConsumption(bytes, limiter.RangeVectorSplittingIntermediateResults); err != nil {
		return err
	}
	p.resultsBytes += bytes
	return nil
}

func (p *UncachedSplit[T]) NextSeries(ctx context.Context) ([]T, error) {
	localSeriesIdx := p.currentLocalSeriesIdx
	p.currentLocalSeriesIdx++

	if err := p.operator.NextSeries(ctx); err != nil {
		return nil, err
	}

	if err := p.trackResults(p.resultsBytesPerSeries()); err != nil {
		return nil, err
	}

	results := make([]T, len(p.ranges))
	for rangeIdx := range p.ranges {
		step, err := p.operator.NextStepSamples(ctx)
		if err != nil {
			return nil, err
		}

		capturingEmitAnnotation := func(generator types.AnnotationGenerator) {
			p.emitAndCaptureAnnotation(rangeIdx, localSeriesIdx, generator)
		}

		result, hasValue, err := p.parent.generateFunc(step, capturingEmitAnnotation, p.parent.MemoryConsumptionTracker)
		if err != nil {
			return nil, err
		}
		results[rangeIdx] = result

		if !hasValue {
			continue
		}

		newBytes := p.parent.codec.EstimateReferencedMemory(&results[rangeIdx])
		if p.ranges[rangeIdx].Cacheable {
			oldSize := p.rangeSlicesSize(rangeIdx)
			p.rangeResults[rangeIdx] = append(p.rangeResults[rangeIdx], result)
			p.rangeSeriesMetadata[rangeIdx] = append(p.rangeSeriesMetadata[rangeIdx], localSeriesIdx)
			newBytes += p.rangeSlicesSize(rangeIdx) - oldSize
			p.rangeBytes[rangeIdx] += newBytes
		}

		// A series can have many large histograms, so check the limit after each range.
		if err := p.trackResults(newBytes); err != nil {
			return nil, err
		}
	}

	return results, nil
}

func (p *UncachedSplit[T]) rangeSlicesSize(rangeIdx int) uint64 {
	return types.SliceSize(p.rangeResults[rangeIdx]) + types.SliceSize(p.rangeSeriesMetadata[rangeIdx])
}

func (p *UncachedSplit[T]) emitAndCaptureAnnotation(rangeIdx int, localSeriesIdx int, generator types.AnnotationGenerator) {
	var metricName string
	if p.parent.metricNames != nil {
		mergedIdx := p.localToMergedIdx[localSeriesIdx]
		metricName = p.parent.metricNames.GetMetricNameForSeries(mergedIdx)
	}
	annotationErr := generator(metricName, p.parent.innerNodeExpressionPosition)
	p.rangeAnnotations[rangeIdx].Add(annotationErr)
}

func (p *UncachedSplit[T]) FinishedReading(ctx context.Context) error {
	if p.finishedReadingCalled {
		return nil
	}

	if err := p.operator.FinishedReading(ctx); err != nil {
		return err
	}

	if p.resultGetter != nil {
		unreadBytes := uint64(0)
		for _, results := range p.resultGetter.resultBuffer {
			unreadBytes += p.resultsBytesPerSeries() + p.uncacheableReferencedBytes(results)
		}
		p.releaseResults(unreadBytes)
		p.resultGetter = nil
	}
	p.finishedReadingCalled = true

	return nil
}

func (p *UncachedSplit[T]) Finalize(ctx context.Context) ([]*types.OperatorEvaluationStats, annotations.Annotations, error) {
	combinedStatsForAllRanges, combinedAnnos, err := p.operator.Finalize(ctx)
	if err != nil {
		return nil, nil, err
	}

	defer combinedStatsForAllRanges.Close()

	// Clone before merging rangeAnnotations in below: Annotations.Merge mutates its receiver in place, and we
	// need operatorAnnotations to hold only what operator.Finalize() itself returned.
	p.operatorAnnotations = types.CloneAnnotations(combinedAnnos)

	if len(p.ranges) > 1 && len(p.operatorAnnotations) > 0 {
		// Annotations from the inner operator (for example, a function nested inside a subquery) cannot be
		// attributed to individual ranges. Keep them in the query response, but don't cache any range in
		// this group, doing so could return an annotation for a range that did not produce it.
		for i := range p.ranges {
			p.ranges[i].Cacheable = false
		}
	}

	for _, annos := range p.rangeAnnotations {
		if len(*annos) > 0 {
			combinedAnnos.Merge(*annos)
		}
	}

	p.stats = make([]*types.OperatorEvaluationStats, 0, len(p.ranges))
	for _, rng := range p.ranges {
		rangeStats, err := combinedStatsForAllRanges.CloneSingleStep(types.NewInstantQueryTimeRange(promts.Time(rng.End)))
		if err != nil {
			return nil, nil, err
		}

		p.stats = append(p.stats, rangeStats)
	}

	return p.stats, combinedAnnos, nil
}

func (p *UncachedSplit[T]) StoreResultsInCache(ctx context.Context) error {
	for rangeIdx, splitRange := range p.ranges {
		if !splitRange.Cacheable {
			continue
		}

		seriesMetadata := make([]querierpb.SeriesMetadata, 0, len(p.rangeSeriesMetadata[rangeIdx]))
		for _, seriesMetadataIdx := range p.rangeSeriesMetadata[rangeIdx] {
			seriesMetadata = append(seriesMetadata, p.seriesMetadata[seriesMetadataIdx])
		}

		rangeAnnotations := *p.rangeAnnotations[rangeIdx]
		if len(p.operatorAnnotations) > 0 {
			merged := make(annotations.Annotations, len(rangeAnnotations)+len(p.operatorAnnotations))
			merged.Merge(rangeAnnotations)
			rangeAnnotations = merged.Merge(p.operatorAnnotations)
		}

		if err := p.parent.cache.Set(
			ctx,
			p.parent.FuncId,
			p.parent.innerCacheKey,
			splitRange.Start,
			splitRange.End,
			splitRange.CacheTTL,
			seriesMetadata,
			querierpb.EncodeAnnotations(rangeAnnotations, ""),
			p.rangeResults[rangeIdx],
			p.stats[rangeIdx].Encode(),
			len(p.seriesMetadata),
			p.parent.cacheStats,
		); err != nil {
			return err
		}

		p.releaseResults(p.rangeBytes[rangeIdx])
		p.rangeBytes[rangeIdx] = 0
		p.rangeResults[rangeIdx] = nil
		p.rangeSeriesMetadata[rangeIdx] = nil
	}

	return nil
}

func (p *UncachedSplit[T]) Close() {
	p.operator.Close()

	for _, s := range p.stats {
		s.Close()
	}

	p.releaseResults(p.resultsBytes)
	p.resultGetter = nil
	p.rangeResults = nil
	p.rangeSeriesMetadata = nil

	p.parent.MemoryConsumptionTracker.DecreaseMemoryConsumption(p.seriesMetadataBytes, limiter.RangeVectorSplittingSeriesMetadata)
	p.seriesMetadata = nil
	p.localToMergedIdx = nil
	p.seriesMetadataBytes = 0
}

func (p *UncachedSplit[T]) AppendMergedSeriesIndex(splitLocalIdx int, mergedIdx int) {
	p.localToMergedIdx[splitLocalIdx] = mergedIdx
}

func (p *UncachedSplit[T]) IsCached() bool {
	return false
}

type ResultGetter[T any] struct {
	resultBuffer   map[int][]T
	nextSeriesIdx  int
	nextSeriesFunc func(ctx context.Context) ([]T, error)
}

func NewResultGetter[T any](nextSeriesFunc func(ctx context.Context) ([]T, error)) *ResultGetter[T] {
	return &ResultGetter[T]{
		resultBuffer:   make(map[int][]T),
		nextSeriesIdx:  0,
		nextSeriesFunc: nextSeriesFunc,
	}
}

func (p *ResultGetter[T]) GetResultsAtIdx(ctx context.Context, splitSeriesIdx int) ([]T, error) {
	// if series is buffered
	if splitSeriesIdx < p.nextSeriesIdx {
		result, ok := p.resultBuffer[splitSeriesIdx]
		if !ok {
			return nil, fmt.Errorf("could not find buffered result for index %d, nextSeriesIdx %d", splitSeriesIdx, p.nextSeriesIdx)
		}
		// a series should only be read once
		delete(p.resultBuffer, splitSeriesIdx)
		return result, nil
	}

	// buffer series results before the requested series
	for p.nextSeriesIdx < splitSeriesIdx {
		results, err := p.nextSeriesFunc(ctx)
		if err != nil {
			return nil, err
		}
		p.resultBuffer[p.nextSeriesIdx] = results
		p.nextSeriesIdx++
	}

	result, err := p.nextSeriesFunc(ctx)
	if err != nil {
		return nil, err
	}
	p.nextSeriesIdx++
	return result, nil
}
