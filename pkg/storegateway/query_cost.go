// SPDX-License-Identifier: AGPL-3.0-only

package storegateway

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"time"

	"github.com/grafana/dskit/grpcutil"
	"github.com/grafana/dskit/runutil"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/grafana/mimir/pkg/storage/cost"
	"github.com/grafana/mimir/pkg/storegateway/storepb"
	"github.com/grafana/mimir/pkg/util/spanlogger"
)

// SampleQueryCost implements the bounded storage sampling RPC.
func (g *StoreGateway) SampleQueryCost(ctx context.Context, req *cost.SamplingRequest) (*cost.SamplingResponse, error) {
	ix := g.tracker.Insert(func() string { return requestActivity(ctx, "StoreGateway/SampleQueryCost", req) })
	defer g.tracker.Delete(ix)
	return g.stores.SampleQueryCost(ctx, req)
}

// SampleQueryCost routes a sampling request to the store of the tenant in the gRPC metadata.
func (u *BucketStores) SampleQueryCost(ctx context.Context, req *cost.SamplingRequest) (*cost.SamplingResponse, error) {
	spanLog, ctx := spanlogger.New(ctx, u.logger, tracer, "BucketStores.SampleQueryCost")
	defer spanLog.Finish()

	userID := getUserIDFromGRPCContext(ctx)
	if userID == "" {
		return nil, fmt.Errorf("no userID")
	}
	store := u.getStore(userID)
	if store == nil {
		// No blocks are available: the caller detects missing blocks from AvailableBlocks.
		return &cost.SamplingResponse{}, nil
	}
	return store.SampleQueryCost(ctx, req)
}

const (
	// maxCostCandidateSeries bounds how many candidate series records a single
	// SampleQueryCost RPC loads from block indexes while searching for up to
	// cost.MaxSeries matching series with in-window chunks.
	maxCostCandidateSeries = 10 * cost.MaxSeries

	// maxChunkHeaderAndTrailer is the maximum overhead around a chunk's encoded
	// data in a TSDB segment file: length varint, encoding byte, and CRC32.
	maxChunkHeaderAndTrailer = binary.MaxVarintLen32 + 1 + crc32.Size
)

// costSampledBlock is a block pinned for sampling by an open index reader.
type costSampledBlock struct {
	block *bucketBlock
	index *bucketIndexReader
}

// compareCostSampledBlocks orders the most recent blocks first.
func compareCostSampledBlocks(a, b costSampledBlock) int {
	return cmp.Or(cmp.Compare(b.block.meta.MaxTime, a.block.meta.MaxTime), b.block.meta.ULID.Compare(a.block.meta.ULID))
}

// SampleQueryCost measures sample density and point size of at most cost.MaxBlocks
// assigned blocks, enforcing the cost package budgets before fetching any chunk payload.
// Without block IDs, every block overlapping the request is eligible, as for Series.
func (s *BucketStore) SampleQueryCost(ctx context.Context, req *cost.SamplingRequest) (res *cost.SamplingResponse, err error) {
	matchers, err := req.Validate()
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	spanLog := spanlogger.FromContext(ctx, s.logger)
	defer func() {
		if err != nil {
			spanLog.SetError()
		}
		err = mapSampleQueryCostError(err)
	}()

	stats := newSafeQueryStats()
	defer s.recordSampleQueryCostCallResult(grpcRoute(ctx), stats)
	defer s.recordRequestAmbientTime(stats, time.Now())
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	res = &cost.SamplingResponse{}
	assigned := make(map[string]struct{}, len(req.BlockIds))
	for _, id := range req.BlockIds {
		assigned[id] = struct{}{}
	}

	// Pin blocks while the block set guarantees they are open. Keep at most
	// MaxBlocks readers, preferring the most recent data in the selector window.
	selected := make([]costSampledBlock, 0, cost.MaxBlocks+1)
	s.blockSet.filter(req.Start, req.End, nil, func(b *bucketBlock) {
		id := b.meta.ULID.String()
		if _, ok := assigned[id]; len(assigned) > 0 && !ok {
			return
		}
		res.AvailableBlocks = append(res.AvailableBlocks, id)
		candidate := costSampledBlock{block: b}
		pos, _ := slices.BinarySearchFunc(selected, candidate, compareCostSampledBlocks)
		if pos >= cost.MaxBlocks {
			return
		}
		candidate.index = b.indexReader(s.postingsStrategy)
		selected = slices.Insert(selected, pos, candidate)
		if len(selected) > cost.MaxBlocks {
			runutil.CloseWithLogOnErr(s.logger, selected[cost.MaxBlocks].index, "close evicted cost sampling block index reader")
			selected = selected[:cost.MaxBlocks]
		}
	})
	defer func() {
		for _, b := range selected {
			runutil.CloseWithLogOnErr(s.logger, b.index, "close cost sampling block index reader")
		}
	}()
	spanLog.DebugLog("msg", "sampling query cost", "available_blocks", len(res.AvailableBlocks), "sampled_blocks", len(selected))
	if len(selected) == 0 {
		return res, ctx.Err()
	}

	// Load index headers before acquiring the query gate, matching BucketStore.Series,
	// so cold lazy loads do not occupy query concurrency slots.
	for _, b := range selected {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		b.block.ensureIndexHeaderLoaded(ctx, stats)
	}

	done, err := s.limitConcurrentQueries(ctx, stats)
	if err != nil {
		return nil, err
	}
	defer done()

	remainingCandidates := maxCostCandidateSeries
	for _, b := range selected {
		if !res.HasBudget() || res.SeriesExamined >= cost.MaxSeries || remainingCandidates <= 0 {
			break
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		stop, err := s.sampleCostBlock(ctx, b, matchers, req, res, &remainingCandidates, stats)
		if err != nil {
			return nil, err
		}
		if stop {
			break
		}
	}
	return res, ctx.Err()
}

// sampleCostBlock samples one pinned block. It returns true when the sampling budget is exhausted.
func (s *BucketStore) sampleCostBlock(ctx context.Context, b costSampledBlock, matchers []*labels.Matcher, req *cost.SamplingRequest, res *cost.SamplingResponse, remainingCandidates *int, stats *safeQueryStats) (bool, error) {
	if res.SeriesExamined >= cost.MaxSeries || *remainingCandidates <= 0 {
		return false, nil
	}
	ctx, span := tracer.Start(ctx, "BucketStore.sampleCostBlock")
	defer span.End()
	span.SetAttributes(attribute.Stringer("blockID", b.block.meta.ULID))

	postings, pendingMatchers, err := b.index.ExpandedPostings(ctx, matchers, stats)
	if err != nil {
		return false, err
	}
	// Cap candidate series loaded from the index while searching for up to cost.MaxSeries
	// matching series with in-window chunks. Batches of cost.MaxSeries avoid loading extra
	// candidates when the first batch already fills the budget.
	postings = postings[:min(len(postings), *remainingCandidates)]
	postingsIt := newPostingsSetsIterator(postings, cost.MaxSeries)

	it := openBlockSeriesChunkRefsSetsIteratorFromPostings(ctx, s.userID, b.index, s.indexCache, b.block.meta, nil, cachedSeriesHasher{nil}, overlapMintMaxt, req.Start, req.End, stats, postingsIt, pendingMatchers, s.logger)
	for res.HasBudget() && res.SeriesExamined < cost.MaxSeries && it.Next() {
		set := it.At()
		stop, err := sampleCostChunkRefs(ctx, b.block, set, req, res)
		set.release()
		if err != nil || stop {
			*remainingCandidates -= min(postingsIt.nextBatchPostingsOffset, len(postings))
			return stop, err
		}
	}
	*remainingCandidates -= min(postingsIt.nextBatchPostingsOffset, len(postings))
	return !res.HasBudget() || res.SeriesExamined >= cost.MaxSeries, it.Err()
}

// sampleCostChunkRefs measures chunks of a series set breadth-first (one chunk per series
// per pass) so multi-chunk series in compacted blocks do not consume the entire chunk budget.
// It returns true when the sampling budget is exhausted.
func sampleCostChunkRefs(ctx context.Context, b *bucketBlock, set seriesChunkRefsSet, req *cost.SamplingRequest, res *cost.SamplingResponse) (bool, error) {
	remainingSeries := cost.MaxSeries - int(res.SeriesExamined)
	if remainingSeries <= 0 {
		return true, nil
	}
	eligible := make([]seriesChunkRefs, 0, min(len(set.series), remainingSeries))
	maxRefs := 0
	for _, series := range set.series {
		if len(series.refs) == 0 {
			continue
		}
		eligible = append(eligible, series)
		maxRefs = max(maxRefs, len(series.refs))
		if len(eligible) == remainingSeries {
			break
		}
	}
	for pass := range maxRefs {
		for _, series := range eligible {
			if pass >= len(series.refs) {
				continue
			}
			if !res.HasBudget() {
				return true, nil
			}
			if pass == 0 {
				res.SeriesExamined++
			}
			ref := series.refs[pass]
			chk, err := readCostSampleChunk(ctx, b, ref, cost.MaxChunkBytes-res.ChunkBytes)
			if err != nil {
				return false, err
			}
			if chk == nil {
				return true, nil
			}
			ok, err := res.Observe(ctx, chunks.Meta{MinTime: ref.minTime, MaxTime: ref.maxTime, Chunk: chk}, req)
			if err != nil || !ok {
				return true, err
			}
		}
	}
	return !res.HasBudget() || res.SeriesExamined >= cost.MaxSeries, nil
}

// readCostSampleChunk reads up to ref.length bytes bounded by the remaining byte budget
// so most chunks complete in a single range read. If a chunk fits the budget but extends
// beyond the initial read, only the remainder is fetched. Oversized chunks return a nil
// chunk without reading the rest of the payload. The checksum is verified before decoding.
func readCostSampleChunk(ctx context.Context, b *bucketBlock, ref seriesChunkRef, remaining uint64) (chunkenc.Chunk, error) {
	initialLen := int64(ref.length)
	if initialLen <= 0 {
		initialLen = binary.MaxVarintLen32
	}
	if remaining < uint64(initialLen) {
		initialLen = min(initialLen, int64(remaining)+maxChunkHeaderAndTrailer)
	}
	if initialLen < binary.MaxVarintLen32 {
		initialLen = binary.MaxVarintLen32
	}

	buf, err := readCostSampleRange(ctx, b, int(ref.segmentFile), int64(ref.segFileOffset), initialLen, false)
	if err != nil {
		return nil, err
	}
	size, n := binary.Uvarint(buf)
	if n <= 0 || size < 1 {
		return nil, fmt.Errorf("invalid chunk length in block %s segment %d offset %d", b.meta.ULID, ref.segmentFile, ref.segFileOffset)
	}
	if size > remaining {
		return nil, nil
	}

	// The payload is the encoding byte, the chunk data, and its checksum.
	payloadLen := int(size) + 1 + crc32.Size
	totalLen := n + payloadLen
	if len(buf) < totalLen {
		rest, err := readCostSampleRange(ctx, b, int(ref.segmentFile), int64(ref.segFileOffset)+int64(len(buf)), int64(totalLen-len(buf)), true)
		if err != nil {
			return nil, err
		}
		buf = append(buf, rest...)
	}
	data := buf[n:totalLen]
	if err := populateChecksummedChunk(&storepb.AggrChunk{}, data); err != nil {
		return nil, fmt.Errorf("block %s: %w", b.meta.ULID, err)
	}
	return chunkenc.FromData(chunkenc.Encoding(data[0]), data[1:len(data)-crc32.Size])
}

// readCostSampleRange copies up to length bytes of a segment file into a new buffer,
// so the returned data does not reference pooled memory. When exact is true, fewer
// than length bytes returns an error.
func readCostSampleRange(ctx context.Context, b *bucketBlock, segment int, offset, length int64, exact bool) (data []byte, err error) {
	reader, err := b.chunkRangeReader(ctx, segment, offset, length)
	if err != nil {
		return nil, fmt.Errorf("open chunk range in block %s segment %d offset %d: %w", b.meta.ULID, segment, offset, err)
	}
	defer func() { err = errors.Join(err, reader.Close()) }()
	data = make([]byte, int(length))
	n, err := io.ReadFull(reader, data)
	if err != nil {
		if !exact && errors.Is(err, io.ErrUnexpectedEOF) {
			return data[:n], nil
		}
		return nil, fmt.Errorf("read chunk range in block %s segment %d offset %d: %w", b.meta.ULID, segment, offset, err)
	}
	return data, nil
}

// recordSampleQueryCostCallResult records the metrics that are labelled by route,
// or shared with label requests, without polluting Series result histograms.
func (s *BucketStore) recordSampleQueryCostCallResult(route string, safeStats *safeQueryStats) {
	stats := safeStats.export()
	s.recordPostingsStats(stats)
	s.recordSeriesStats(stats)
	s.recordCachedPostingStats(stats)
	s.recordStreamingSeriesStats(route, stats)
	s.metrics.streamingSeriesRequestDurationByStage.WithLabelValues(route, "wait_max_concurrent").Observe(stats.streamingSeriesConcurrencyLimitWaitDuration.Seconds())
}

// mapSampleQueryCostError delegates to mapSeriesError while mapping context
// deadlines to codes.DeadlineExceeded instead of codes.Internal.
func mapSampleQueryCostError(err error) error {
	var stGwErr storeGatewayError
	if err != nil && !errors.As(err, &stGwErr) {
		if _, ok := grpcutil.ErrorToStatus(err); !ok && errors.Is(err, context.DeadlineExceeded) {
			return status.Error(codes.DeadlineExceeded, err.Error())
		}
	}
	return mapSeriesError(err)
}
