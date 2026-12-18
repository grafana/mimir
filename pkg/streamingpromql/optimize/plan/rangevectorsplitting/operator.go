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
	"time"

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

	innerNode      planning.Node
	materializer   *planning.Materializer
	queryTimeRange types.QueryTimeRange
	innerCacheKey  []byte
	splitRanges    []Range

	generateFunc SplitGenerateFunc[T]
	combineFunc  SplitCombineFunc[T]

	splits []Split[T]
	// seriesToSplits is ordered the same way as SeriesMetadata
	seriesToSplits   [][]SplitSeries
	currentSeriesIdx int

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
	cachedResults, err := m.getCachedResults(ctx)
	if err != nil {
		return err
	}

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

	for i, splitRange := range m.splitRanges {
		if splitRange.Cacheable {
			if cached := cachedResults[i]; cached.Found {
				if err := flushCurrentUncachedRanges(); err != nil {
					return err
				}

				cachedSplit, err := NewCachedSplit(ctx, cached.SeriesMetadata, cached.Annotations, cached.Results, cached.Stats, m)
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

// getCachedResults looks up the cache entries for all cacheable split ranges using a single cache request.
// The returned slice is aligned with m.splitRanges. Entries for non-cacheable ranges are always not found.
func (m *FunctionOverRangeVectorSplit[T]) getCachedResults(ctx context.Context) ([]cache.GetResult[T], error) {
	var cacheableRanges []cache.GetRange

	for _, splitRange := range m.splitRanges {
		if splitRange.Cacheable {
			cacheableRanges = append(cacheableRanges, cache.GetRange{Start: splitRange.Start, End: splitRange.End})
		}
	}

	if len(cacheableRanges) == 0 {
		return nil, nil
	}

	cachedResults, err := m.cache.GetMulti(ctx, m.FuncId, m.innerCacheKey, cacheableRanges, m.cacheStats)
	if err != nil {
		return nil, err
	}

	// cachedResults only contains entries for the cacheable ranges, so return them aligned with m.splitRanges.
	results := make([]cache.GetResult[T], len(m.splitRanges))
	nextCachedResult := 0
	for i, splitRange := range m.splitRanges {
		if splitRange.Cacheable {
			result := cachedResults[nextCachedResult]
			if result.Start != splitRange.Start || result.End != splitRange.End {
				panic(fmt.Sprintf("cached result time range (%d, %d] does not match split range (%d, %d]",
					result.Start, result.End, splitRange.Start, splitRange.End))
			}
			results[i] = result
			nextCachedResult++
		}
	}

	return results, nil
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
	var seriesToSplits [][]SplitSeries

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
		seriesToSplits = append(seriesToSplits, []SplitSeries{{0, splitLocalIdx}})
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
				seriesToSplits = append(seriesToSplits, nil)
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
			seriesToSplits[mergedIdx] = append(seriesToSplits[mergedIdx], SplitSeries{
				SplitIdx:            splitIdx,
				SplitLocalSeriesIdx: splitLocalIdx,
			})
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

	pieces := make([]T, 0, len(splitSeriesList))
	for _, splitSeries := range splitSeriesList {
		results, err := m.splits[splitSeries.SplitIdx].GetResultsAt(ctx, splitSeries.SplitLocalSeriesIdx)
		if err != nil {
			return types.InstantVectorSeriesData{}, err
		}
		pieces = append(pieces, results...)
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
}

type Split[T any] interface {
	Prepare(ctx context.Context, params *types.PrepareParams) error
	AfterPrepare(ctx context.Context) error
	// SeriesMetadata returns the metadata for the split. It is expected to only be called once. The caller is expected
	// to put the metadata slice and metadata back in the pool.
	SeriesMetadata(ctx context.Context, matchers types.Matchers) ([]types.SeriesMetadata, error)
	GetResultsAt(ctx context.Context, idx int) ([]T, error)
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
	stats                    *types.OperatorEvaluationStats
	memoryConsumptionTracker *limiter.MemoryConsumptionTracker
	logger                   log.Logger
}

func (c *CachedSplit[T]) RangeCount() int {
	return 1
}

func NewCachedSplit[T any](
	ctx context.Context,
	protoMetadata []querierpb.SeriesMetadata,
	annotations querierpb.Annotations,
	results []T,
	protoStats types.EncodedOperatorEvaluationStats,
	parent *FunctionOverRangeVectorSplit[T],
) (*CachedSplit[T], error) {
	seriesMetadata, err := types.SeriesMetadataSlicePool.Get(len(protoMetadata), parent.MemoryConsumptionTracker)
	if err != nil {
		return nil, err
	}
	seriesMetadata = seriesMetadata[:len(protoMetadata)]

	for i, entry := range protoMetadata {
		seriesMetadata[i].Labels = mimirpb.FromLabelAdaptersToLabels(entry.Labels)
		seriesMetadata[i].DropName = entry.DropName
		if err := parent.MemoryConsumptionTracker.IncreaseMemoryConsumptionForLabels(seriesMetadata[i].Labels); err != nil {
			return nil, err
		}
	}

	stats, err := protoStats.Decode(ctx, parent.MemoryConsumptionTracker)
	if err != nil {
		return nil, err

	}

	return &CachedSplit[T]{
		seriesMetadata:           seriesMetadata,
		annotations:              annotations,
		results:                  results,
		stats:                    stats,
		memoryConsumptionTracker: parent.MemoryConsumptionTracker,
		logger:                   parent.logger,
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

func (c *CachedSplit[T]) GetResultsAt(_ context.Context, idx int) ([]T, error) {
	if idx >= len(c.results) {
		return nil, fmt.Errorf("index %d out of range for %d results", idx, len(c.results))
	}
	return []T{c.results[idx]}, nil
}

func (c *CachedSplit[T]) FinishedReading(_ context.Context) error {
	return nil
}

func (c *CachedSplit[T]) Finalize(ctx context.Context) ([]*types.OperatorEvaluationStats, annotations.Annotations, error) {
	return []*types.OperatorEvaluationStats{c.stats}, c.annotations.Decode(c.logger), nil
}

func (c *CachedSplit[T]) StoreResultsInCache(_ context.Context) error {
	return nil
}

func (c *CachedSplit[T]) Close() {
	types.SeriesMetadataSlicePool.Put(&c.seriesMetadata, c.memoryConsumptionTracker)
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
	// TODO: it's not necessary to retain results for ranges that won't be cached
	rangeResults        [][]T
	rangeAnnotations    []*annotations.Annotations
	seriesMetadata      []querierpb.SeriesMetadata
	rangeSeriesMetadata [][]int // metadata idx per range idx
	stats               []*types.OperatorEvaluationStats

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

	p.seriesMetadata = querierpb.EncodeSeriesMetadataSlice(seriesMetadata)
	p.localToMergedIdx = make([]int, len(seriesMetadata))

	p.resultGetter = NewResultGetter(p.NextSeries)

	return seriesMetadata, nil
}

func (p *UncachedSplit[T]) GetResultsAt(ctx context.Context, idx int) ([]T, error) {
	return p.resultGetter.GetResultsAtIdx(ctx, idx)
}

func (p *UncachedSplit[T]) NextSeries(ctx context.Context) ([]T, error) {
	localSeriesIdx := p.currentLocalSeriesIdx
	p.currentLocalSeriesIdx++

	if err := p.operator.NextSeries(ctx); err != nil {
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

		if hasValue {
			p.rangeResults[rangeIdx] = append(p.rangeResults[rangeIdx], result)
			p.rangeSeriesMetadata[rangeIdx] = append(p.rangeSeriesMetadata[rangeIdx], localSeriesIdx)
		}
	}
	return results, nil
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
			seriesMetadata,
			querierpb.EncodeAnnotations(rangeAnnotations, ""),
			p.rangeResults[rangeIdx],
			p.stats[rangeIdx].Encode(),
			len(p.seriesMetadata),
			p.parent.cacheStats,
		); err != nil {
			return err
		}
	}

	return nil
}

func (p *UncachedSplit[T]) Close() {
	p.operator.Close()

	for _, s := range p.stats {
		s.Close()
	}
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
