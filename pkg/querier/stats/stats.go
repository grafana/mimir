// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/querier/stats/stats.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package stats

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/grafana/dskit/httpgrpc"
)

type contextKey int

var ctxKey = contextKey(0)

// ContextWithEmptyStats returns a context with empty stats.
func ContextWithEmptyStats(ctx context.Context) (*SafeStats, context.Context) {
	stats := &SafeStats{}
	ctx = context.WithValue(ctx, ctxKey, stats)
	return stats, ctx
}

// FromContext gets the Stats out of the Context. Returns nil if stats have not
// been initialised in the context. Note that Stats methods are safe to call with
// a nil receiver.
func FromContext(ctx context.Context) *SafeStats {
	o := ctx.Value(ctxKey)
	if o == nil {
		return nil
	}
	return o.(*SafeStats)
}

// IsEnabled returns whether stats tracking is enabled in the context.
func IsEnabled(ctx context.Context) bool {
	// When query statistics are enabled, the stats object is already initialised
	// within the context, so we can just check it.
	return FromContext(ctx) != nil
}

// SafeStats is a concurrent safe wrapper around the Stats struct.
type SafeStats struct {
	Stats

	// selectorCardinalitiesMtx guards access to Stats.SeenSelectorCardinalities and Stats.EstimatedSelectorCardinalities, which are slices and
	// therefore cannot be mutated safely with the atomic operations used for the scalar fields.
	selectorCardinalitiesMtx sync.Mutex
}

// AddWallTime adds some time to the counter.
func (s *SafeStats) AddWallTime(t time.Duration) {
	if s == nil {
		return
	}

	atomic.AddInt64((*int64)(&s.WallTime), int64(t))
}

// LoadWallTime returns current wall time.
func (s *SafeStats) LoadWallTime() time.Duration {
	if s == nil {
		return 0
	}

	return time.Duration(atomic.LoadInt64((*int64)(&s.WallTime)))
}

func (s *SafeStats) AddFetchedSeries(series uint64) {
	if s == nil {
		return
	}

	atomic.AddUint64(&s.FetchedSeriesCount, series)
}

func (s *SafeStats) LoadFetchedSeries() uint64 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint64(&s.FetchedSeriesCount)
}

func (s *SafeStats) AddFetchedChunkBytes(bytes uint64) {
	if s == nil {
		return
	}

	atomic.AddUint64(&s.FetchedChunkBytes, bytes)
}

func (s *SafeStats) LoadFetchedChunkBytes() uint64 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint64(&s.FetchedChunkBytes)
}

func (s *SafeStats) AddFetchedChunks(chunks uint64) {
	if s == nil {
		return
	}

	atomic.AddUint64(&s.FetchedChunksCount, chunks)
}

func (s *SafeStats) LoadFetchedChunks() uint64 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint64(&s.FetchedChunksCount)
}

func (s *SafeStats) AddFetchedIndexBytes(indexBytes uint64) {
	if s == nil {
		return
	}

	atomic.AddUint64(&s.FetchedIndexBytes, indexBytes)
}

func (s *SafeStats) LoadFetchedIndexBytes() uint64 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint64(&s.FetchedIndexBytes)
}

func (s *SafeStats) AddShardedQueries(num uint32) {
	if s == nil {
		return
	}

	atomic.AddUint32(&s.ShardedQueries, num)
}

func (s *SafeStats) LoadShardedQueries() uint32 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint32(&s.ShardedQueries)
}

func (s *SafeStats) AddSplitQueries(num uint32) {
	if s == nil {
		return
	}

	atomic.AddUint32(&s.SplitQueries, num)
}

func (s *SafeStats) LoadSplitQueries() uint32 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint32(&s.SplitQueries)
}

func (s *SafeStats) AddEstimatedSeriesCount(c uint64) {
	if s == nil {
		return
	}

	atomic.AddUint64(&s.EstimatedSeriesCount, c)
}

func (s *SafeStats) LoadEstimatedSeriesCount() uint64 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint64(&s.EstimatedSeriesCount)
}

func (s *SafeStats) AddQueueTime(t time.Duration) {
	if s == nil {
		return
	}

	atomic.AddInt64((*int64)(&s.QueueTime), int64(t))
}

func (s *SafeStats) LoadQueueTime() time.Duration {
	if s == nil {
		return 0
	}

	return time.Duration(atomic.LoadInt64((*int64)(&s.QueueTime)))
}

func (s *SafeStats) AddEncodeTime(t time.Duration) {
	if s == nil {
		return
	}

	atomic.AddInt64((*int64)(&s.EncodeTime), int64(t))
}

func (s *SafeStats) LoadEncodeTime() time.Duration {
	if s == nil {
		return 0
	}

	return time.Duration(atomic.LoadInt64((*int64)(&s.EncodeTime)))
}

func (s *SafeStats) AddSamplesProcessed(c uint64) {
	if s == nil {
		return
	}

	atomic.AddUint64(&s.SamplesProcessed, c)
}

func (s *SafeStats) LoadSamplesProcessed() uint64 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint64(&s.SamplesProcessed)
}

func (s *SafeStats) AddSpunOffSubqueries(num uint32) {
	if s == nil {
		return
	}
	atomic.AddUint32(&s.SpunOffSubqueries, num)
}

func (s *SafeStats) LoadSpunOffSubqueries() uint32 {
	if s == nil {
		return 0
	}
	return atomic.LoadUint32(&s.SpunOffSubqueries)
}

func (s *SafeStats) AddRemoteExecutionRequests(count uint32) {
	if s == nil {
		return
	}
	atomic.AddUint32(&s.RemoteExecutionRequestCount, count)
}

func (s *SafeStats) LoadRemoteExecutionRequestCount() uint32 {
	if s == nil {
		return 0
	}
	return atomic.LoadUint32(&s.RemoteExecutionRequestCount)
}

func (s *SafeStats) AddSplitRangeVectors(count uint32) {
	if s == nil {
		return
	}
	atomic.AddUint32(&s.SplitRangeVectors, count)
}

func (s *SafeStats) LoadSplitRangeVectors() uint32 {
	if s == nil {
		return 0
	}
	return atomic.LoadUint32(&s.SplitRangeVectors)
}

func (s *SafeStats) AddEquivalentSamplesRead(c uint64) {
	if s == nil {
		return
	}

	atomic.AddUint64(&s.EquivalentSamplesRead, c)
}

func (s *SafeStats) LoadEquivalentSamplesRead() uint64 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint64(&s.EquivalentSamplesRead)
}

func (s *SafeStats) AddPhysicalSamplesRead(c uint64) {
	if s == nil {
		return
	}

	atomic.AddUint64(&s.PhysicalSamplesRead, c)
}

func (s *SafeStats) LoadPhysicalSamplesRead() uint64 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint64(&s.PhysicalSamplesRead)
}

func (s *SafeStats) AddRetries(count uint32) {
	if s == nil {
		return
	}

	atomic.AddUint32(&s.Retries, count)
}

func (s *SafeStats) LoadRetries() uint32 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint32(&s.Retries)
}

func (s *SafeStats) AddNativeLookupResponseBytes(bytes uint64) {
	if s == nil {
		return
	}

	atomic.AddUint64(&s.NativeLookupResponseBytes, bytes)
}

func (s *SafeStats) LoadNativeLookupResponseBytes() uint64 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint64(&s.NativeLookupResponseBytes)
}

func (s *SafeStats) AddNativeLookupSeriesVisited(series uint64) {
	if s == nil {
		return
	}

	atomic.AddUint64(&s.NativeLookupSeriesVisited, series)
}

func (s *SafeStats) LoadNativeLookupSeriesVisited() uint64 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint64(&s.NativeLookupSeriesVisited)
}

func (s *SafeStats) AddNativeTargetInfoFallbacks(selects uint64) {
	if s == nil {
		return
	}

	atomic.AddUint64(&s.NativeTargetInfoFallbacks, selects)
}

func (s *SafeStats) LoadNativeTargetInfoFallbacks() uint64 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint64(&s.NativeTargetInfoFallbacks)
}

// AddNativeInfoOwnSeries counts inner series that native info()'s own mode enriched from their own native resources.
func (s *SafeStats) AddNativeInfoOwnSeries(series uint64) {
	if s == nil {
		return
	}

	atomic.AddUint64(&s.NativeInfoOwnSeries, series)
}

func (s *SafeStats) LoadNativeInfoOwnSeries() uint64 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint64(&s.NativeInfoOwnSeries)
}

// AddNativeInfoJoinSeries counts inner series that native info()'s own mode enriched by the join instead.
func (s *SafeStats) AddNativeInfoJoinSeries(series uint64) {
	if s == nil {
		return
	}

	atomic.AddUint64(&s.NativeInfoJoinSeries, series)
}

func (s *SafeStats) LoadNativeInfoJoinSeries() uint64 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint64(&s.NativeInfoJoinSeries)
}

// AddNativeLookupValuesFetched counts native resource values that a lookup by reference fetched from the ingesters.
func (s *SafeStats) AddNativeLookupValuesFetched(values uint64) {
	if s == nil {
		return
	}

	atomic.AddUint64(&s.NativeLookupValuesFetched, values)
}

func (s *SafeStats) LoadNativeLookupValuesFetched() uint64 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint64(&s.NativeLookupValuesFetched)
}

// AddNativeLookupValueBytesFetched counts the bytes of the responses that fetched native resource values.
func (s *SafeStats) AddNativeLookupValueBytesFetched(bytes uint64) {
	if s == nil {
		return
	}

	atomic.AddUint64(&s.NativeLookupValueBytesFetched, bytes)
}

func (s *SafeStats) LoadNativeLookupValueBytesFetched() uint64 {
	if s == nil {
		return 0
	}

	return atomic.LoadUint64(&s.NativeLookupValueBytesFetched)
}

// AddSeenSelectorCardinality records the cardinality of a single selector.
//
// The caller must not mutate sc, or any slice or string it references, after calling this method.
// In particular, any strings referenced by sc (including matcher names and values) must not alias
// a reused request buffer, as they may outlive the request: clone them first (see the note on
// unsafe memory tricks in the contributing guide).
func (s *SafeStats) AddSeenSelectorCardinality(sc SelectorCardinality) {
	if s == nil {
		return
	}

	s.selectorCardinalitiesMtx.Lock()
	defer s.selectorCardinalitiesMtx.Unlock()

	s.SeenSelectorCardinalities = append(s.SeenSelectorCardinalities, sc)
}

// LoadSeenSelectorCardinalities returns a copy of the recorded selector cardinalities.
func (s *SafeStats) LoadSeenSelectorCardinalities() []SelectorCardinality {
	if s == nil {
		return nil
	}

	s.selectorCardinalitiesMtx.Lock()
	defer s.selectorCardinalitiesMtx.Unlock()

	if len(s.SeenSelectorCardinalities) == 0 {
		return nil
	}

	return append([]SelectorCardinality(nil), s.SeenSelectorCardinalities...)
}

// AddEstimatedSelectorCardinality records the estimated cardinality of a single selector.
//
// The caller must not mutate sc, or any slice or string it references, after calling this method.
// In particular, any strings referenced by sc (including matcher names and values) must not alias
// a reused request buffer, as they may outlive the request: clone them first (see the note on
// unsafe memory tricks in the contributing guide).
func (s *SafeStats) AddEstimatedSelectorCardinality(sc SelectorCardinality) {
	if s == nil {
		return
	}

	s.selectorCardinalitiesMtx.Lock()
	defer s.selectorCardinalitiesMtx.Unlock()

	s.EstimatedSelectorCardinalities = append(s.EstimatedSelectorCardinalities, sc)
}

// LoadEstimatedSelectorCardinalities returns a copy of the recorded estimated selector cardinalities.
func (s *SafeStats) LoadEstimatedSelectorCardinalities() []SelectorCardinality {
	if s == nil {
		return nil
	}

	s.selectorCardinalitiesMtx.Lock()
	defer s.selectorCardinalitiesMtx.Unlock()

	if len(s.EstimatedSelectorCardinalities) == 0 {
		return nil
	}

	return append([]SelectorCardinality(nil), s.EstimatedSelectorCardinalities...)
}

// Merge the provided Stats into this one.
func (s *SafeStats) Merge(other *SafeStats) {
	if s == nil || other == nil {
		return
	}
	s.AddWallTime(other.LoadWallTime())
	s.AddFetchedSeries(other.LoadFetchedSeries())
	s.AddFetchedChunkBytes(other.LoadFetchedChunkBytes())
	s.AddFetchedChunks(other.LoadFetchedChunks())
	s.AddShardedQueries(other.LoadShardedQueries())
	s.AddSplitQueries(other.LoadSplitQueries())
	s.AddFetchedIndexBytes(other.LoadFetchedIndexBytes())
	s.AddEstimatedSeriesCount(other.LoadEstimatedSeriesCount())
	s.AddQueueTime(other.LoadQueueTime())
	s.AddEncodeTime(other.LoadEncodeTime())
	s.AddSamplesProcessed(other.LoadSamplesProcessed())
	s.AddSpunOffSubqueries(other.LoadSpunOffSubqueries())
	s.AddRemoteExecutionRequests(other.LoadRemoteExecutionRequestCount())
	s.AddSplitRangeVectors(other.LoadSplitRangeVectors())
	s.AddEquivalentSamplesRead(other.LoadEquivalentSamplesRead())
	s.AddPhysicalSamplesRead(other.LoadPhysicalSamplesRead())
	s.AddRetries(other.LoadRetries())
	s.AddNativeLookupResponseBytes(other.LoadNativeLookupResponseBytes())
	s.AddNativeLookupSeriesVisited(other.LoadNativeLookupSeriesVisited())
	s.AddNativeTargetInfoFallbacks(other.LoadNativeTargetInfoFallbacks())
	s.AddNativeInfoOwnSeries(other.LoadNativeInfoOwnSeries())
	s.AddNativeInfoJoinSeries(other.LoadNativeInfoJoinSeries())
	s.AddNativeLookupValuesFetched(other.LoadNativeLookupValuesFetched())
	s.AddNativeLookupValueBytesFetched(other.LoadNativeLookupValueBytesFetched())

	for _, sc := range other.LoadSeenSelectorCardinalities() {
		s.AddSeenSelectorCardinality(sc)
	}

	for _, sc := range other.LoadEstimatedSelectorCardinalities() {
		s.AddEstimatedSelectorCardinality(sc)
	}
}

// Copy returns a copy of the stats. Use this rather than regular struct assignment
// to make sure atomic modifications are observed.
func (s *SafeStats) Copy() *SafeStats {
	if s == nil {
		return nil
	}
	c := &SafeStats{}
	c.Merge(s)
	return c
}

func ShouldTrackHTTPGRPCResponse(r *httpgrpc.HTTPResponse) bool {
	// Do no track statistics for requests failed because of a server error.
	return r.Code < 500
}
