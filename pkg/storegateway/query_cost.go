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
	var closeErr error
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
			closeErr = errors.Join(closeErr, selected[cost.MaxBlocks].index.Close())
			selected = selected[:cost.MaxBlocks]
		}
	})
	defer func() {
		for _, b := range selected {
			err = errors.Join(err, b.index.Close())
		}
	}()
	if closeErr != nil {
		return nil, closeErr
	}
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

	for _, b := range selected {
		if !res.HasBudget() || res.SeriesExamined >= cost.MaxSeries {
			break
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		stop, err := s.sampleCostBlock(ctx, b, matchers, req, res, stats)
		if err != nil {
			return nil, err
		}
		if stop {
			break
		}
	}
	return res, ctx.Err()
}

// sampleCostBlock samples one pinned block. It returns true when the chunk budget is exhausted.
func (s *BucketStore) sampleCostBlock(ctx context.Context, b costSampledBlock, matchers []*labels.Matcher, req *cost.SamplingRequest, res *cost.SamplingResponse, stats *safeQueryStats) (bool, error) {
	if res.SeriesExamined >= cost.MaxSeries {
		return false, nil
	}
	remainingSeries := cost.MaxSeries - int(res.SeriesExamined)
	ctx, span := tracer.Start(ctx, "BucketStore.sampleCostBlock")
	defer span.End()
	span.SetAttributes(attribute.Stringer("blockID", b.block.meta.ULID))

	postings, pendingMatchers, err := b.index.ExpandedPostings(ctx, matchers, stats)
	if err != nil {
		return false, err
	}
	// Cap candidate series before loading series records or applying lazy matchers.
	// When no candidate in this prefix matches, the caller falls back to configured estimates.
	postings = postings[:min(len(postings), remainingSeries)]
	res.SeriesExamined += uint64(len(postings))

	it := openBlockSeriesChunkRefsSetsIteratorFromPostings(ctx, s.userID, b.index, s.indexCache, b.block.meta, nil, cachedSeriesHasher{nil}, overlapMintMaxt, req.Start, req.End, stats, newPostingsSetsIterator(postings, cost.MaxSeries), pendingMatchers, s.logger)
	for res.HasBudget() && it.Next() {
		set := it.At()
		stop, err := sampleCostChunkRefs(ctx, b.block, set, req, res, stats)
		set.release()
		if err != nil || stop {
			return stop, err
		}
	}
	return !res.HasBudget(), it.Err()
}

// sampleCostChunkRefs measures chunks of a series set. It returns true when the budget is exhausted.
func sampleCostChunkRefs(ctx context.Context, b *bucketBlock, set seriesChunkRefsSet, req *cost.SamplingRequest, res *cost.SamplingResponse, stats *safeQueryStats) (bool, error) {
	for _, series := range set.series {
		for _, ref := range series.refs {
			if !res.HasBudget() {
				return true, nil
			}
			chk, err := readCostSampleChunk(ctx, b, ref, cost.MaxChunkBytes-res.ChunkBytes, stats)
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
	return false, nil
}

// readCostSampleChunk reads the chunk length prefix and fetches the payload only
// when it fits in the remaining byte budget. It returns a nil chunk otherwise.
// The checksum is verified before the chunk is decoded.
func readCostSampleChunk(ctx context.Context, b *bucketBlock, ref seriesChunkRef, remaining uint64, stats *safeQueryStats) (chunkenc.Chunk, error) {
	header, err := readCostSampleRange(ctx, b, int(ref.segmentFile), int64(ref.segFileOffset), binary.MaxVarintLen32)
	if err != nil {
		return nil, err
	}
	size, n := binary.Uvarint(header)
	if n <= 0 || size < 1 {
		return nil, fmt.Errorf("invalid chunk length in block %s segment %d offset %d", b.meta.ULID, ref.segmentFile, ref.segFileOffset)
	}
	if size > remaining {
		return nil, nil
	}
	// The payload is the encoding byte, the chunk data and its checksum.
	data, err := readCostSampleRange(ctx, b, int(ref.segmentFile), int64(ref.segFileOffset)+int64(n), int64(size)+1+crc32.Size)
	if err != nil {
		return nil, err
	}
	if err := populateChecksummedChunk(&storepb.AggrChunk{}, data); err != nil {
		return nil, fmt.Errorf("block %s: %w", b.meta.ULID, err)
	}
	stats.update(func(s *queryStats) {
		s.chunksFetched++
		s.chunksFetchedSizeSum += len(header) + len(data)
	})
	return chunkenc.FromData(chunkenc.Encoding(data[0]), data[1:len(data)-crc32.Size])
}

// readCostSampleRange copies a byte range of a segment file into a new buffer,
// so the returned data does not reference pooled memory.
func readCostSampleRange(ctx context.Context, b *bucketBlock, segment int, offset, length int64) (data []byte, err error) {
	reader, err := b.chunkRangeReader(ctx, segment, offset, length)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, reader.Close()) }()
	data = make([]byte, int(length))
	if _, err := io.ReadFull(reader, data); err != nil {
		return nil, fmt.Errorf("read chunk range: %w", err)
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
