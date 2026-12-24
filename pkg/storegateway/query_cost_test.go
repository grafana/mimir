// SPDX-License-Identifier: AGPL-3.0-only

package storegateway

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/services"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/providers/filesystem"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	mimirfilesystem "github.com/grafana/mimir/pkg/storage/bucket/filesystem"
	"github.com/grafana/mimir/pkg/storage/cost"
	mimir_tsdb "github.com/grafana/mimir/pkg/storage/tsdb"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
	"github.com/grafana/mimir/pkg/util"
)

// costRecordingBucket records chunk range reads, tracks reader close counts, and can corrupt reads.
type costRecordingBucket struct {
	objstore.Bucket

	mtx           sync.Mutex
	reads         []costRangeRead
	openReaders   int
	closedReaders int
	corrupt       bool
}

type costRangeRead struct {
	name           string
	offset, length int64
}

type costCountingReadCloser struct {
	io.ReadCloser
	once    sync.Once
	onClose func()
}

func (r *costCountingReadCloser) Close() error {
	err := r.ReadCloser.Close()
	r.once.Do(r.onClose)
	return err
}

func (b *costRecordingBucket) wrapReader(r io.ReadCloser) io.ReadCloser {
	b.openReaders++
	return &costCountingReadCloser{
		ReadCloser: r,
		onClose: func() {
			b.mtx.Lock()
			b.closedReaders++
			b.mtx.Unlock()
		},
	}
}

func (b *costRecordingBucket) GetRange(ctx context.Context, name string, offset, length int64) (io.ReadCloser, error) {
	r, err := b.Bucket.GetRange(ctx, name, offset, length)
	if err != nil || !strings.Contains(name, "/chunks/") {
		return r, err
	}
	b.mtx.Lock()
	defer b.mtx.Unlock()
	b.reads = append(b.reads, costRangeRead{name: name, offset: offset, length: length})
	if !b.corrupt {
		return b.wrapReader(r), nil
	}
	data, err := io.ReadAll(r)
	if closeErr := r.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return nil, err
	}
	// Corrupt the last byte of the range: the checksum of a full chunk payload read.
	data[len(data)-1] ^= 0xff
	return b.wrapReader(io.NopCloser(bytes.NewReader(data))), nil
}

func (b *costRecordingBucket) requireAllReadersClosed(t *testing.T) {
	t.Helper()
	b.mtx.Lock()
	defer b.mtx.Unlock()
	require.Equal(t, b.openReaders, b.closedReaders, "all opened chunk range readers must be closed")
}

func (b *costRecordingBucket) chunkReads() []costRangeRead {
	b.mtx.Lock()
	defer b.mtx.Unlock()
	return slices.Clone(b.reads)
}

func (b *costRecordingBucket) readBlocks() []string {
	var ids []string
	for _, r := range b.chunkReads() {
		id, _, _ := strings.Cut(r.name, "/")
		if !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

func prepareCostSamplingStore(t *testing.T, opts ...prepareStoreConfigOption) (*BucketStore, *costRecordingBucket) {
	t.Helper()
	var recording *costRecordingBucket
	opts = append(opts, func(cfg *prepareStoreConfig) {
		cfg.wrapBucket = func(_ testing.TB, bkt objstore.Bucket, _ log.Logger, _ prometheus.Registerer) (objstore.Bucket, error) {
			recording = &costRecordingBucket{Bucket: bkt}
			return recording, nil
		}
	})
	return prepareSearchTestStore(t, opts...), recording
}

func storeBlocks(s *BucketStore) []*bucketBlock {
	var blocks []*bucketBlock
	s.blockSet.forEach(func(b *bucketBlock) { blocks = append(blocks, b) })
	return blocks
}

func mustCostRequest(t *testing.T, mint, maxt int64, matchers ...*labels.Matcher) *cost.SamplingRequest {
	t.Helper()
	req, err := cost.NewRequest(mint, maxt, false, matchers)
	require.NoError(t, err)
	return req
}

func TestBucketStoreSampleQueryCost(t *testing.T) {
	store, bkt := prepareCostSamplingStore(t)
	blocks := storeBlocks(store)
	require.Len(t, blocks, 6)
	var allIDs []string
	for _, b := range blocks {
		allIDs = append(allIDs, b.meta.ULID.String())
	}

	t.Run("measures all assigned blocks", func(t *testing.T) {
		req := mustCostRequest(t, 0, math.MaxInt64, labels.MustNewMatcher(labels.MatchRegexp, "a", ".+"))
		req.BlockIds = allIDs
		res, err := store.SampleQueryCost(t.Context(), req)
		require.NoError(t, err)
		require.ElementsMatch(t, allIDs, res.AvailableBlocks)
		// Each 2h block holds 4 series with a single chunk of 10 evenly spaced samples,
		// mixing floats and native histograms.
		require.Equal(t, uint64(24), res.SeriesExamined)
		require.Equal(t, uint64(24), res.ChunksExamined)
		require.Equal(t, uint64(24), res.Points)
		require.Greater(t, res.PointCost, float64(res.Points), "histograms cost more than float samples")
		require.Equal(t, uint64(24*9), res.Intervals)
		require.Equal(t, float64((2*time.Hour).Milliseconds()/11), res.IntervalMilliseconds/float64(res.Intervals))
		require.Positive(t, res.ChunkBytes)
		require.False(t, res.Unsupported)
		// One bounded range read per chunk.
		require.Len(t, bkt.chunkReads(), 24)
		bkt.requireAllReadersClosed(t)
	})

	t.Run("only samples assigned blocks", func(t *testing.T) {
		before := len(bkt.chunkReads())
		req := mustCostRequest(t, 0, math.MaxInt64, labels.MustNewMatcher(labels.MatchRegexp, "a", ".+"))
		req.BlockIds = []string{allIDs[0], ulid.MustNew(1, nil).String()}
		res, err := store.SampleQueryCost(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, []string{allIDs[0]}, res.AvailableBlocks)
		require.Equal(t, uint64(4), res.ChunksExamined)
		for _, r := range bkt.chunkReads()[before:] {
			require.True(t, strings.HasPrefix(r.name, allIDs[0]+"/"), "unexpected read %s", r.name)
		}
	})

	t.Run("reports no blocks outside the time range", func(t *testing.T) {
		req := mustCostRequest(t, 0, 1, labels.MustNewMatcher(labels.MatchRegexp, "a", ".+"))
		req.BlockIds = allIDs
		res, err := store.SampleQueryCost(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, &cost.SamplingResponse{}, res)
	})

	t.Run("skips non-matching series", func(t *testing.T) {
		res, err := store.SampleQueryCost(t.Context(), mustCostRequest(t, 0, math.MaxInt64, labels.MustNewMatcher(labels.MatchEqual, "a", "missing")))
		require.NoError(t, err)
		require.Zero(t, res.ChunksExamined)
		require.Zero(t, res.Points)
		require.Len(t, res.AvailableBlocks, 6)
	})

	t.Run("rejects invalid requests", func(t *testing.T) {
		for name, req := range map[string]*cost.SamplingRequest{
			"reversed time range": {Start: 2, End: 1, Matchers: []cost.Matcher{{Name: "a", Value: "1"}}},
			"no matchers":         {End: math.MaxInt64},
			"invalid regexp":      {End: math.MaxInt64, Matchers: []cost.Matcher{{Type: cost.REGEX_MATCH, Name: "a", Value: "("}}},
		} {
			t.Run(name, func(t *testing.T) {
				_, err := store.SampleQueryCost(t.Context(), req)
				require.Equal(t, codes.InvalidArgument, status.Code(err))
			})
		}
	})

	t.Run("returns cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := store.SampleQueryCost(ctx, mustCostRequest(t, 0, math.MaxInt64, labels.MustNewMatcher(labels.MatchRegexp, "a", ".+")))
		require.Equal(t, codes.Canceled, status.Code(err))
	})

	t.Run("returns deadline exceeded", func(t *testing.T) {
		ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer cancel()
		_, err := store.SampleQueryCost(ctx, mustCostRequest(t, 0, math.MaxInt64, labels.MustNewMatcher(labels.MatchRegexp, "a", ".+")))
		require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	})
}

func TestBucketStoreSampleQueryCostSamplesMostRecentBlocks(t *testing.T) {
	store, bkt := prepareCostSamplingStore(t, func(cfg *prepareStoreConfig) { cfg.numBlocks = 20 })
	blocks := storeBlocks(store)
	require.Len(t, blocks, 20)
	// Compute expected order independently of compareCostSampledBlocks.
	slices.SortFunc(blocks, func(a, b *bucketBlock) int {
		return cmp.Or(cmp.Compare(b.meta.MaxTime, a.meta.MaxTime), b.meta.ULID.Compare(a.meta.ULID))
	})
	var want []string
	minSampledMaxTime := int64(math.MaxInt64)
	for _, b := range blocks[:cost.MaxBlocks] {
		want = append(want, b.meta.ULID.String())
		minSampledMaxTime = min(minSampledMaxTime, b.meta.MaxTime)
	}
	maxUnsampledMaxTime := int64(math.MinInt64)
	for _, b := range blocks[cost.MaxBlocks:] {
		maxUnsampledMaxTime = max(maxUnsampledMaxTime, b.meta.MaxTime)
	}
	require.GreaterOrEqual(t, minSampledMaxTime, maxUnsampledMaxTime)
	slices.Sort(want)

	res, err := store.SampleQueryCost(t.Context(), mustCostRequest(t, 0, math.MaxInt64, labels.MustNewMatcher(labels.MatchRegexp, "a", ".+")))
	require.NoError(t, err)
	require.Len(t, res.AvailableBlocks, 20, "all assigned blocks are available, even when not sampled")
	require.Equal(t, want, bkt.readBlocks())
	require.Equal(t, uint64(4*cost.MaxBlocks), res.ChunksExamined)
	bkt.requireAllReadersClosed(t)
}

func TestBucketStoreSampleQueryCostSeriesBudget(t *testing.T) {
	series := make([]labels.Labels, 0, 2*cost.MaxSeries)
	for i := range 2 * cost.MaxSeries {
		series = append(series, labels.FromStrings("a", "1", "i", fmt.Sprintf("%03d", i)))
	}
	store, bkt := prepareCostSamplingStore(t, func(cfg *prepareStoreConfig) {
		cfg.series = series
		cfg.numBlocks = 2
	})
	res, err := store.SampleQueryCost(t.Context(), mustCostRequest(t, 0, math.MaxInt64, labels.MustNewMatcher(labels.MatchEqual, "a", "1")))
	require.NoError(t, err)
	require.Equal(t, uint64(cost.MaxSeries), res.SeriesExamined)
	require.Equal(t, uint64(cost.MaxChunks), res.ChunksExamined)
	require.Len(t, bkt.chunkReads(), cost.MaxChunks)
	bkt.requireAllReadersClosed(t)
}

func TestBucketStoreSampleQueryCostSamplesChunksBreadthFirst(t *testing.T) {
	storageDir := t.TempDir()
	userDir := filepath.Join(storageDir, "user-1")
	require.NoError(t, os.MkdirAll(userDir, 0750))

	series := []labels.Labels{
		labels.FromStrings(model.MetricNameLabel, "multi_chunk", "i", "0"),
		labels.FromStrings(model.MetricNameLabel, "multi_chunk", "i", "1"),
		labels.FromStrings(model.MetricNameLabel, "multi_chunk", "i", "2"),
		labels.FromStrings(model.MetricNameLabel, "multi_chunk", "i", "3"),
	}
	// 6000 samples per series produces 50 chunks per series (120 samples/chunk), so a
	// depth-first loop would spend the entire MaxChunks budget on the first series alone.
	_, err := block.CreateBlock(t.Context(), userDir, series, 6000, 0, (24 * time.Hour).Milliseconds(), labels.EmptyLabels())
	require.NoError(t, err)

	bucket, err := mimirfilesystem.NewBucketClient(mimirfilesystem.Config{Directory: storageDir})
	require.NoError(t, err)
	cfg := prepareStorageConfig(t)
	var allowedTenants *util.AllowList
	stores, err := NewBucketStores(cfg, "", newNoShardingStrategy(), bucket, allowedTenants, defaultLimitsOverrides(t), log.NewNopLogger(), prometheus.NewPedanticRegistry())
	require.NoError(t, err)
	createBucketIndex(t, bucket, "user-1")
	require.NoError(t, services.StartAndAwaitRunning(t.Context(), stores))
	t.Cleanup(func() {
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), stores))
	})

	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(GrpcContextMetadataTenantID, "user-1"))
	res, err := stores.SampleQueryCost(ctx, mustCostRequest(t, 0, math.MaxInt64, labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, "multi_chunk")))
	require.NoError(t, err)
	require.Equal(t, uint64(len(series)), res.SeriesExamined, "breadth-first sampling must measure all 4 multi-chunk series")
	require.Equal(t, uint64(cost.MaxChunks), res.ChunksExamined)
	require.Equal(t, uint64(cost.MaxChunks), res.Points)
}

func TestBucketStoreSampleQueryCostDeferredMatchers(t *testing.T) {
	t.Run("finds matches past first MaxSeries candidates", func(t *testing.T) {
		series := make([]labels.Labels, 0, 2*cost.MaxSeries)
		for i := range 2 * cost.MaxSeries {
			series = append(series, labels.FromStrings("a", "1", "i", fmt.Sprintf("%03d", i)))
		}
		deferred := labels.MustNewMatcher(labels.MatchRegexp, "i", "09.")
		store, bkt := prepareCostSamplingStore(t, func(cfg *prepareStoreConfig) {
			cfg.series = series
			cfg.numBlocks = 2
			cfg.postingsStrategy = omitMatchersStrategy{m: []*labels.Matcher{deferred}}
		})

		res, err := store.SampleQueryCost(t.Context(), mustCostRequest(t, 0, math.MaxInt64, labels.MustNewMatcher(labels.MatchEqual, "a", "1"), deferred))
		require.NoError(t, err)
		require.Len(t, res.AvailableBlocks, 2)
		require.Equal(t, uint64(10), res.SeriesExamined)
		require.Equal(t, uint64(10), res.ChunksExamined)
		require.Equal(t, uint64(10), res.Points)
		bkt.requireAllReadersClosed(t)
	})

	t.Run("caps candidate series loaded when deferred matcher rejects prefix", func(t *testing.T) {
		total := maxCostCandidateSeries + 20
		series := make([]labels.Labels, 0, total)
		for i := range total {
			series = append(series, labels.FromStrings("a", "1", "i", fmt.Sprintf("%04d", i)))
		}
		deferred := labels.MustNewMatcher(labels.MatchRegexp, "i", fmt.Sprintf("%04d", total-1))
		store, bkt := prepareCostSamplingStore(t, func(cfg *prepareStoreConfig) {
			cfg.series = series
			cfg.numBlocks = 2
			cfg.postingsStrategy = omitMatchersStrategy{m: []*labels.Matcher{deferred}}
		})

		res, err := store.SampleQueryCost(t.Context(), mustCostRequest(t, 0, math.MaxInt64, labels.MustNewMatcher(labels.MatchEqual, "a", "1"), deferred))
		require.NoError(t, err)
		require.Len(t, res.AvailableBlocks, 2)
		require.Zero(t, res.SeriesExamined)
		require.Zero(t, res.ChunksExamined)
		require.Zero(t, res.Points)
		bkt.requireAllReadersClosed(t)

		// Without deferring the matcher, the same selector finds the trailing series.
		store.postingsStrategy = selectAllStrategy{}
		res, err = store.SampleQueryCost(t.Context(), mustCostRequest(t, 0, math.MaxInt64, labels.MustNewMatcher(labels.MatchEqual, "a", "1"), deferred))
		require.NoError(t, err)
		require.Equal(t, uint64(1), res.SeriesExamined)
		require.Equal(t, uint64(1), res.ChunksExamined)
		require.Equal(t, uint64(1), res.Points)
		bkt.requireAllReadersClosed(t)
	})
}

func TestBucketStoreSampleQueryCostChecksumFailureReleasesBlocks(t *testing.T) {
	store, bkt := prepareCostSamplingStore(t)
	bkt.corrupt = true
	_, err := store.SampleQueryCost(t.Context(), mustCostRequest(t, 0, math.MaxInt64, labels.MustNewMatcher(labels.MatchRegexp, "a", ".+")))
	require.Equal(t, codes.Internal, status.Code(err))
	require.ErrorContains(t, err, "crc32 mismatch")
	bkt.requireAllReadersClosed(t)

	// Closing a block waits for its pending readers, so a leaked reader blocks it forever.
	released := make(chan struct{})
	go func() {
		for _, b := range storeBlocks(store) {
			b.pendingReaders.Wait()
		}
		close(released)
	}()
	select {
	case <-released:
	case <-time.After(10 * time.Second):
		t.Fatal("sampled blocks were not released")
	}
}

func TestReadCostSampleChunkBoundsIO(t *testing.T) {
	chunk := chunkenc.NewXORChunk()
	app, err := chunk.Appender()
	require.NoError(t, err)
	app.Append(0, 0, 1)
	app.Append(0, 15000, 2)
	payload := append([]byte{byte(chunk.Encoding())}, chunk.Bytes()...)
	data := binary.AppendUvarint(nil, uint64(len(chunk.Bytes())))
	data = append(data, payload...)
	data = binary.BigEndian.AppendUint32(data, crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli)))
	blockID := ulid.MustNew(42, nil)

	for _, tc := range []struct {
		name         string
		refLen       uint32
		budget       uint64
		trailing     []byte
		truncateTo   int
		corrupt      bool
		reads        int
		wantNil      bool
		wantErrParts []string
	}{
		{name: "exact ref length", refLen: uint32(len(data)), budget: uint64(len(chunk.Bytes())), reads: 1},
		{name: "estimated max length past EOF", refLen: mimir_tsdb.EstimatedMaxChunkSize, budget: uint64(len(chunk.Bytes())), reads: 1},
		{name: "trailing unselected bytes sliced by uvarint", refLen: uint32(len(data) + 64), budget: uint64(len(chunk.Bytes())), trailing: bytes.Repeat([]byte{0xaa}, 64), reads: 1},
		{name: "chunk larger than initial hint fetches remainder", refLen: binary.MaxVarintLen32, budget: uint64(len(chunk.Bytes())), reads: 2},
		{name: "zero ref length falls back to prefix read", refLen: 0, budget: uint64(len(chunk.Bytes())), reads: 2},
		{name: "too large rejects without reading oversized payload", refLen: mimir_tsdb.EstimatedMaxChunkSize, budget: uint64(len(chunk.Bytes()) - 1), reads: 1, wantNil: true},
		{name: "corrupt checksum", refLen: uint32(len(data)), budget: uint64(len(chunk.Bytes())), corrupt: true, reads: 1, wantErrParts: []string{"crc32 mismatch", blockID.String()}},
		{name: "truncated segment includes block segment and offset", refLen: mimir_tsdb.EstimatedMaxChunkSize, budget: uint64(len(chunk.Bytes())), truncateTo: len(data) - 2, reads: 2, wantErrParts: []string{blockID.String(), "segment 0", fmt.Sprintf("offset %d", len(data)-2)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			fs, err := filesystem.NewBucket(dir)
			require.NoError(t, err)
			obj := append(bytes.Clone(data), tc.trailing...)
			if tc.truncateTo > 0 {
				obj = obj[:tc.truncateTo]
			}
			if tc.corrupt {
				obj[len(data)-1] ^= 1
			}
			require.NoError(t, fs.Upload(t.Context(), "block/chunks/000001", bytes.NewReader(obj)))
			bkt := &costRecordingBucket{Bucket: fs}
			b := &bucketBlock{bkt: objstore.WithNoopInstr(bkt), chunkObjs: []string{"block/chunks/000001"}, meta: &block.Meta{}}
			b.meta.ULID = blockID

			got, err := readCostSampleChunk(t.Context(), b, seriesChunkRef{length: tc.refLen}, tc.budget)
			bkt.requireAllReadersClosed(t)
			reads := bkt.chunkReads()
			require.Len(t, reads, tc.reads)
			if len(tc.wantErrParts) > 0 {
				require.Error(t, err)
				for _, part := range tc.wantErrParts {
					require.ErrorContains(t, err, part)
				}
				return
			}
			require.NoError(t, err)
			if tc.wantNil {
				require.Nil(t, got)
				require.LessOrEqual(t, reads[0].length, int64(tc.budget)+maxChunkHeaderAndTrailer)
				return
			}
			require.Equal(t, chunk.Bytes(), got.Bytes())
		})
	}
}

func TestBucketStoresSampleQueryCostTenantIsolation(t *testing.T) {
	const metricName = "series_1"
	storageDir := t.TempDir()
	// Distinct scrape intervals identify which tenant's data was sampled.
	generateStorageBlock(t, storageDir, "user-1", metricName, 0, 10000, 10)
	generateStorageBlock(t, storageDir, "user-2", metricName, 0, 10000, 40)

	bucket, err := mimirfilesystem.NewBucketClient(mimirfilesystem.Config{Directory: storageDir})
	require.NoError(t, err)
	cfg := prepareStorageConfig(t)
	var allowedTenants *util.AllowList
	stores, err := NewBucketStores(cfg, "", newNoShardingStrategy(), bucket, allowedTenants, defaultLimitsOverrides(t), log.NewNopLogger(), prometheus.NewPedanticRegistry())
	require.NoError(t, err)
	createBucketIndex(t, bucket, "user-1")
	createBucketIndex(t, bucket, "user-2")
	require.NoError(t, services.StartAndAwaitRunning(t.Context(), stores))
	t.Cleanup(func() {
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), stores))
	})

	sample := func(ctx context.Context) (*cost.SamplingResponse, error) {
		return stores.SampleQueryCost(ctx, mustCostRequest(t, 0, 10000, labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, metricName)))
	}
	tenantContext := func(userID string) context.Context {
		return metadata.NewIncomingContext(t.Context(), metadata.Pairs(GrpcContextMetadataTenantID, userID))
	}

	for userID, wantInterval := range map[string]float64{"user-1": 10, "user-2": 40} {
		t.Run(userID, func(t *testing.T) {
			res, err := sample(tenantContext(userID))
			require.NoError(t, err)
			require.Len(t, res.AvailableBlocks, 1)
			require.Positive(t, res.Intervals)
			require.InDelta(t, wantInterval, res.IntervalMilliseconds/float64(res.Intervals), 0.01)
		})
	}

	t.Run("unknown tenant", func(t *testing.T) {
		res, err := sample(tenantContext("user-3"))
		require.NoError(t, err)
		require.Equal(t, &cost.SamplingResponse{}, res)
	})

	t.Run("missing tenant", func(t *testing.T) {
		_, err := sample(t.Context())
		require.EqualError(t, err, "no userID")
	})
}

type recordingQueryGate struct {
	mtx      sync.Mutex
	starts   int
	inFlight int
}

func (g *recordingQueryGate) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g.mtx.Lock()
	defer g.mtx.Unlock()
	g.starts++
	g.inFlight++
	return nil
}

func (g *recordingQueryGate) Done() {
	g.mtx.Lock()
	defer g.mtx.Unlock()
	g.inFlight--
}

func (g *recordingQueryGate) state() (starts, inFlight int) {
	g.mtx.Lock()
	defer g.mtx.Unlock()
	return g.starts, g.inFlight
}

func TestBucketStoreSampleQueryCostLoadsIndexHeadersBeforeQueryGate(t *testing.T) {
	store, _ := prepareCostSamplingStore(t, func(cfg *prepareStoreConfig) { cfg.numBlocks = cost.MaxBlocks + 2 })
	gate := &recordingQueryGate{}
	store.queryGate = gate

	var mtx sync.Mutex
	loaded := make(map[ulid.ULID]bool)
	gateHeldDuringLoad := false
	for _, b := range storeBlocks(store) {
		id := b.meta.ULID
		b.indexHeaderReader = &interceptedIndexReader{
			Reader: b.indexHeaderReader,
			onIndexVersionCalled: func() error {
				mtx.Lock()
				defer mtx.Unlock()
				if !loaded[id] {
					loaded[id] = true
					if starts, inFlight := gate.state(); starts > 0 || inFlight > 0 {
						gateHeldDuringLoad = true
					}
				}
				return nil
			},
		}
	}

	_, err := store.SampleQueryCost(t.Context(), mustCostRequest(t, 0, math.MaxInt64, labels.MustNewMatcher(labels.MatchRegexp, "a", ".+")))
	require.NoError(t, err)
	require.False(t, gateHeldDuringLoad, "query gate must not be held during index-header loading")
	require.Len(t, loaded, cost.MaxBlocks, "only selected blocks should have their index headers loaded")
	starts, inFlight := gate.state()
	require.Equal(t, 1, starts)
	require.Equal(t, 0, inFlight)

	// An empty time range selects no blocks and does not occupy the query gate.
	_, err = store.SampleQueryCost(t.Context(), mustCostRequest(t, 0, 1, labels.MustNewMatcher(labels.MatchRegexp, "a", ".+")))
	require.NoError(t, err)
	starts, inFlight = gate.state()
	require.Equal(t, 1, starts)
	require.Equal(t, 0, inFlight)
}
