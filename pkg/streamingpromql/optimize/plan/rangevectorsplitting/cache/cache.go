// SPDX-License-Identifier: AGPL-3.0-only

package cache

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/cache"
	"github.com/grafana/dskit/tenant"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/grafana/mimir/pkg/querier/querierpb"
	"github.com/grafana/mimir/pkg/streamingpromql/caching"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/functions"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
)

type TTLProvider interface {
	GetMinResultsCacheTTL(ctx context.Context) (time.Duration, error)
}

type CacheFactory struct {
	backend      caching.Backend
	ttlProvider  TTLProvider
	keyGenerator *caching.CacheKeyGenerator
	metrics      *cacheMetrics
	logger       log.Logger
}

type cacheMetrics struct {
	cacheRequests prometheus.Counter
	cacheHits     prometheus.Counter
}

func newCacheMetrics(reg prometheus.Registerer) *cacheMetrics {
	return &cacheMetrics{
		cacheRequests: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "mimir_query_engine_intermediate_result_cache_requests_total",
			Help: "Total number of requests (or partial requests) looked up in the results cache.",
		}),
		cacheHits: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "mimir_query_engine_intermediate_result_cache_hits_total",
			Help: "Total number of requests (or partial requests) fetched from the results cache.",
		}),
	}
}

func NewCacheClient(cfg Config, component string, logger log.Logger, reg prometheus.Registerer) (cache.Cache, error) {
	// Other cache clients (results, chunks, etc.) set a component label so we need to add one as well
	// to prevent trying to register metrics with the same name but different sets of labels (which panics).
	reg = prometheus.WrapRegistererWith(prometheus.Labels{"component": component}, reg)
	client, err := cache.CreateClient("intermediate-result-cache", cfg.BackendConfig, logger, prometheus.WrapRegistererWithPrefix("thanos_", reg))
	if err != nil {
		return nil, err
	} else if client == nil {
		return nil, errUnsupportedResultsCacheBackend(cfg.Backend)
	}

	client = cache.NewSpanlessTracingCache(client, logger, tenant.NewMultiResolver())
	return cache.NewCompression(cfg.Compression, client, logger), nil
}

func NewCacheFactory(cfg Config, ttlProvider TTLProvider, prefixGenerator caching.PrefixGenerator, logger log.Logger, reg prometheus.Registerer) (*CacheFactory, error) {
	// Note that we're relying on this being set on the config struct by the module initialization process.
	backend := caching.NewAdaptor(cfg.CacheClient)
	keyGenerator := caching.NewCacheKeyGenerator(caching.VersioningAndItemTypePrefixGenerator(cacheItemTypePrefix, resultsCacheVersion), prefixGenerator, false)
	return NewCacheFactoryWithBackend(backend, ttlProvider, keyGenerator, reg, logger), nil
}

func NewCacheFactoryWithBackend(backend caching.Backend, ttlProvider TTLProvider, keyGenerator *caching.CacheKeyGenerator, reg prometheus.Registerer, logger log.Logger) *CacheFactory {
	return &CacheFactory{
		backend:      backend,
		ttlProvider:  ttlProvider,
		keyGenerator: keyGenerator,
		metrics:      newCacheMetrics(reg),
		logger:       logger,
	}
}

func generateKeySuffix(function functions.Function, selector []byte, start, end int64) []byte {
	// We don't include the tenant ID here: the cache prefix (which carries the tenant IDs) is prepended in the CacheKeyGenerator before hashing.
	return fmt.Appendf(nil, "%d:%s:%d:%d", function, selector, start, end)
}

// TestGenerateHashedCacheKey generates a hashed cache key using the same logic as the cache internals.
// This should only be used in tests.
func TestGenerateHashedCacheKey(ctx context.Context, cacheKeyGenerator *caching.CacheKeyGenerator, function functions.Function, selector []byte, start, end int64) (string, error) {
	_, hashed, err := cacheKeyGenerator.ComputeCacheKey(ctx, generateKeySuffix(function, selector, start, end))
	if err != nil {
		return "", err
	}
	return hashed, nil
}

// SplitCodec handles serialization of intermediate results for query splitting.
type SplitCodec[T any] interface {
	// Marshal serializes a slice of intermediate results to bytes.
	Marshal(results []T) ([]byte, error)

	// Unmarshal deserializes bytes back to a slice of intermediate results.
	Unmarshal(data []byte) ([]T, error)

	// EstimateReferencedMemory returns the estimated size in bytes of the data that result points to.
	// It does not include the size of T itself, because callers count it as part of the slice that holds the results.
   // It returns 0 if T does not point to any data.
	EstimateReferencedMemory(result *T) uint64
}

type Cache[T any] struct {
	backend      caching.Backend
	ttlProvider  TTLProvider
	keyGenerator *caching.CacheKeyGenerator
	metrics      *cacheMetrics
	logger       log.Logger
	codec        SplitCodec[T]
}

func NewCache[T any](factory *CacheFactory, codec SplitCodec[T]) *Cache[T] {
	return &Cache[T]{
		backend:      factory.backend,
		ttlProvider:  factory.ttlProvider,
		keyGenerator: factory.keyGenerator,
		metrics:      factory.metrics,
		logger:       factory.logger,
		codec:        codec,
	}
}

// cacheKeys generates the cache keys for the given inputs.
// The full key includes the prefixGenerator prefix (the tenant IDs).
// Both the full key and the hashed (backend) key are returned:
//   - the full key should be kept and stored in the cache entry for collision verification;
//   - the hashed key should be used for backend interactions, as caching.HashCacheKey() ensures
//     it stays within the cache's key-size limit.
func (c *Cache[T]) cacheKeys(ctx context.Context, function functions.Function, innerKey []byte, start, end int64) (fullKey []byte, hashedKey string, err error) {
	key := generateKeySuffix(function, innerKey, start, end)

	fullKey, hashed, err := c.keyGenerator.ComputeCacheKey(ctx, key)
	if err != nil {
		return nil, "", err
	}

	return fullKey, hashed, nil
}

// GetRange identifies the time range of a single cache entry to look up.
type GetRange struct {
	Start int64
	End   int64
}

// GetResult holds the outcome of the lookup of a single range. When Found is false, data fields are zero.
type GetResult[T any] struct {
	// SeriesMetadata is no longer tracked after the next call to CachedEntries.Decode or CachedEntries.Close, so the
	// caller must not retain it.
	SeriesMetadata []querierpb.SeriesMetadata
	Annotations    querierpb.Annotations
	Results        []T
	Stats          types.EncodedOperatorEvaluationStats
	Start          int64
	End            int64
	Found          bool

	// ResultsMemoryBytes is the memory consumption tracked for Results, as limiter.RangeVectorSplittingIntermediateResults.
	// The caller must return it to the memory consumption tracker once it no longer needs Results.
	ResultsMemoryBytes uint64
}

// CachedEntries holds the encoded cache entries found by GetMulti. It decodes them one at a time, so that the encoded
// and decoded forms of all entries are not in memory together.
type CachedEntries[T any] struct {
	cache                    *Cache[T]
	tenantID                 string
	function                 functions.Function
	ranges                   []GetRange
	cacheKeys                [][]byte
	hashedKeys               []string
	stats                    *CacheStats
	memoryConsumptionTracker *limiter.MemoryConsumptionTracker

	// encoded is aligned with ranges. An element is nil if the entry was not found or has been decoded.
	encoded [][]byte

	// Memory consumption tracked for the most recently decoded entry.
	currentEncodedBytes  uint64
	currentMetadataBytes uint64
}

// GetMulti looks up the cache entries for all the given ranges using a single backend request.
// Call Decode on the returned CachedEntries to get the outcome for each range, and Close once they are no longer needed.
func (c *Cache[T]) GetMulti(ctx context.Context, function functions.Function, innerKey []byte, ranges []GetRange, stats *CacheStats, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) (*CachedEntries[T], error) {
	if len(ranges) == 0 {
		return &CachedEntries[T]{memoryConsumptionTracker: memoryConsumptionTracker}, nil
	}

	tenantID, err := user.ExtractOrgID(ctx)
	if err != nil {
		return nil, err
	}

	c.metrics.cacheRequests.Add(float64(len(ranges)))

	cacheKeys := make([][]byte, len(ranges))
	hashedKeys := make([]string, len(ranges))
	for i, r := range ranges {
		cacheKeys[i], hashedKeys[i], err = c.cacheKeys(ctx, function, innerKey, r.Start, r.End)
		if err != nil {
			return nil, err
		}
	}

	foundData, err := c.backend.GetMulti(ctx, hashedKeys)
	if err != nil {
		return nil, fmt.Errorf("getting cached results: %w", err)
	}

	encoded := make([][]byte, len(ranges))
	encodedBytes := uint64(0)
	for i, hashedKey := range hashedKeys {
		encoded[i] = foundData[hashedKey]
		encodedBytes += uint64(len(encoded[i]))
	}

	if err := memoryConsumptionTracker.IncreaseMemoryConsumption(encodedBytes, limiter.CachedResponses); err != nil {
		return nil, err
	}

	return &CachedEntries[T]{
		cache:                    c,
		tenantID:                 tenantID,
		function:                 function,
		ranges:                   ranges,
		cacheKeys:                cacheKeys,
		hashedKeys:               hashedKeys,
		stats:                    stats,
		memoryConsumptionTracker: memoryConsumptionTracker,
		encoded:                  encoded,
	}, nil
}

// Decode returns the outcome of the lookup for the range at index i. It must be called at most once for each range.
// It releases the previously decoded entry, apart from that entry's Results.
// An entry that is missing, is not a valid CachedSeries or collides on its hashed key is reported as not found.
// Decode only fails if the codec cannot decode the results or the memory consumption limit is exceeded.
func (e *CachedEntries[T]) Decode(i int) (GetResult[T], error) {
	e.releaseCurrentEntry()

	r := e.ranges[i]
	notFound := GetResult[T]{Start: r.Start, End: r.End}

	data := e.encoded[i]
	e.encoded[i] = nil
	e.currentEncodedBytes = uint64(len(data))

	if len(data) == 0 {
		return notFound, nil
	}

	logger := e.cache.logger
	hashedKey := e.hashedKeys[i]

	var cached CachedSeries
	if err := cached.Unmarshal(data); err != nil {
		level.Warn(logger).Log("msg", "failed to decode cached result", "hashed_cache_key", hashedKey, "err", err)
		return notFound, nil
	}

	if !bytes.Equal(cached.CacheKey, e.cacheKeys[i]) {
		level.Warn(logger).Log("msg", "skipped cached result because a cache key collision has been found", "hashed_cache_key", hashedKey)
		return notFound, nil
	}

	decoded, err := e.cache.codec.Unmarshal(cached.Results)
	if err != nil {
		return GetResult[T]{}, fmt.Errorf("unmarshaling cached results: %w", err)
	}

	// Count the hit before checking the memory consumption limit, because the entry was found even if the query is rejected.
	e.cache.metrics.cacheHits.Inc()
	level.Debug(logger).Log("msg", "cache hit", "tenant", e.tenantID, "function", e.function, "hashed_cache_key", hashedKey, "start", r.Start, "end", r.End)
	e.stats.AddReadEntryStat(len(cached.SeriesMetadata), len(data))

	metadataBytes := estimateDecodedSeriesMetadataSize(cached.SeriesMetadata)
	if err := e.memoryConsumptionTracker.IncreaseMemoryConsumption(metadataBytes, limiter.RangeVectorSplittingSeriesMetadata); err != nil {
		return GetResult[T]{}, err
	}
	e.currentMetadataBytes = metadataBytes

	resultsBytes := types.SliceSize(decoded)
	for i := range decoded {
		resultsBytes += e.cache.codec.EstimateReferencedMemory(&decoded[i])
	}
	if err := e.memoryConsumptionTracker.IncreaseMemoryConsumption(resultsBytes, limiter.RangeVectorSplittingIntermediateResults); err != nil {
		return GetResult[T]{}, err
	}

	return GetResult[T]{
		SeriesMetadata:     cached.SeriesMetadata,
		Annotations:        cached.Annotations,
		Results:            decoded,
		Stats:              cached.Stats,
		Start:              cached.Start,
		End:                cached.End,
		Found:              true,
		ResultsMemoryBytes: resultsBytes,
	}, nil
}

// Close releases all entries, whether or not they have been decoded. It does not release the Results of decoded entries.
func (e *CachedEntries[T]) Close() {
	e.releaseCurrentEntry()

	remainingBytes := uint64(0)
	for _, data := range e.encoded {
		remainingBytes += uint64(len(data))
	}
	e.encoded = nil
	e.memoryConsumptionTracker.DecreaseMemoryConsumption(remainingBytes, limiter.CachedResponses)
}

func (e *CachedEntries[T]) releaseCurrentEntry() {
	e.memoryConsumptionTracker.DecreaseMemoryConsumption(e.currentEncodedBytes, limiter.CachedResponses)
	e.memoryConsumptionTracker.DecreaseMemoryConsumption(e.currentMetadataBytes, limiter.RangeVectorSplittingSeriesMetadata)
	e.currentEncodedBytes = 0
	e.currentMetadataBytes = 0
}

// estimateDecodedSeriesMetadataSize ignores the label names and values because they reference the encoded entry.
func estimateDecodedSeriesMetadataSize(series []querierpb.SeriesMetadata) uint64 {
	size := types.SliceSize(series)
	for _, s := range series {
		size += types.SliceSize(s.Labels)
	}
	return size
}

func (c *Cache[T]) Set(
	ctx context.Context,
	function functions.Function,
	innerKey []byte,
	start, end int64,
	ttl time.Duration,
	seriesMetadata []querierpb.SeriesMetadata,
	annotations querierpb.Annotations,
	results []T,
	operatorStats types.EncodedOperatorEvaluationStats,
	totalSeriesCount int,
	stats *CacheStats,
) error {
	maxTTL, err := c.ttlProvider.GetMinResultsCacheTTL(ctx)
	if err != nil {
		return fmt.Errorf("getting results cache TTL: %w", err)
	}
	// No TTL for this range, use the tenant's.
	if ttl <= 0 {
		ttl = maxTTL
	}
	ttl = min(ttl, maxTTL)

	cacheKey, hashedKey, err := c.cacheKeys(ctx, function, innerKey, start, end)
	if err != nil {
		return err
	}

	resultBytes, err := c.codec.Marshal(results)
	if err != nil {
		return fmt.Errorf("marshaling results: %w", err)
	}

	cached := &CachedSeries{
		CacheKey:       cacheKey,
		Start:          start,
		End:            end,
		SeriesMetadata: seriesMetadata,
		Annotations:    annotations,
		Results:        resultBytes,
		Stats:          operatorStats,
	}

	data, err := cached.Marshal()
	if err != nil {
		return fmt.Errorf("marshalling cached series: %w", err)
	}

	if err := c.backend.SetAsync(ctx, hashedKey, data, ttl); err != nil {
		return fmt.Errorf("storing cached results: %w", err)
	}

	seriesCount := len(seriesMetadata)
	level.Debug(c.logger).Log("msg", "cache entry written", "hashed_cache_key", hashedKey, "series_count", seriesCount, "entry_size", len(data), "ttl", ttl)

	stats.AddWriteEntryStat(seriesCount, totalSeriesCount, len(data))

	return nil
}
