// SPDX-License-Identifier: AGPL-3.0-only

package storegateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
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
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
	"github.com/grafana/mimir/pkg/util"
)

// costRecordingBucket records chunk range reads and can corrupt them.
type costRecordingBucket struct {
	objstore.Bucket

	mtx     sync.Mutex
	reads   []costRangeRead
	corrupt bool
}

type costRangeRead struct {
	name           string
	offset, length int64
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
		return r, nil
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
	return io.NopCloser(bytes.NewReader(data)), nil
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
		// One length prefix read and one payload read per chunk.
		require.Len(t, bkt.chunkReads(), 48)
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
	slices.SortFunc(blocks, func(a, b *bucketBlock) int {
		return compareCostSampledBlocks(costSampledBlock{block: a}, costSampledBlock{block: b})
	})
	var want []string
	for _, b := range blocks[:cost.MaxBlocks] {
		want = append(want, b.meta.ULID.String())
	}
	slices.Sort(want)

	res, err := store.SampleQueryCost(t.Context(), mustCostRequest(t, 0, math.MaxInt64, labels.MustNewMatcher(labels.MatchRegexp, "a", ".+")))
	require.NoError(t, err)
	require.Len(t, res.AvailableBlocks, 20, "all assigned blocks are available, even when not sampled")
	require.Equal(t, want, bkt.readBlocks())
	require.Equal(t, uint64(4*cost.MaxBlocks), res.ChunksExamined)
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
	require.Len(t, bkt.chunkReads(), 2*cost.MaxChunks)
}

func TestBucketStoreSampleQueryCostChecksumFailureReleasesBlocks(t *testing.T) {
	store, bkt := prepareCostSamplingStore(t)
	bkt.corrupt = true
	_, err := store.SampleQueryCost(t.Context(), mustCostRequest(t, 0, math.MaxInt64, labels.MustNewMatcher(labels.MatchRegexp, "a", ".+")))
	require.Equal(t, codes.Internal, status.Code(err))
	require.ErrorContains(t, err, "crc32 mismatch")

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
	for _, tc := range []struct {
		name    string
		budget  uint64
		corrupt bool
		reads   int
	}{
		{name: "too large", budget: uint64(len(chunk.Bytes()) - 1), reads: 1},
		{name: "exact budget", budget: uint64(len(chunk.Bytes())), reads: 2},
		{name: "corrupt", budget: uint64(len(chunk.Bytes())), corrupt: true, reads: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			fs, err := filesystem.NewBucket(dir)
			require.NoError(t, err)
			obj := bytes.Clone(data)
			if tc.corrupt {
				obj[len(obj)-1] ^= 1
			}
			require.NoError(t, fs.Upload(t.Context(), "block/chunks/000001", bytes.NewReader(obj)))
			bkt := &costRecordingBucket{Bucket: fs}
			b := &bucketBlock{bkt: objstore.WithNoopInstr(bkt), chunkObjs: []string{"block/chunks/000001"}, meta: &block.Meta{}}

			got, err := readCostSampleChunk(t.Context(), b, seriesChunkRef{}, tc.budget, newSafeQueryStats())
			reads := bkt.chunkReads()
			require.Len(t, reads, tc.reads)
			require.Equal(t, costRangeRead{name: "block/chunks/000001", length: binary.MaxVarintLen32}, reads[0])
			if tc.corrupt {
				require.ErrorContains(t, err, "crc32 mismatch")
				return
			}
			require.NoError(t, err)
			if tc.reads == 1 {
				require.Nil(t, got)
				return
			}
			require.Equal(t, int64(len(payload)+crc32.Size), reads[1].length)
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
