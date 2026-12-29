// SPDX-License-Identifier: AGPL-3.0-only

package blockbuilder

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/flagext"
	dskit_metrics "github.com/grafana/dskit/metrics"
	"github.com/grafana/dskit/user"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/common/promslog"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/indexheader"
	streamindex "github.com/grafana/mimir/pkg/storage/indexheader/index"
	mimir_tsdb "github.com/grafana/mimir/pkg/storage/tsdb"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
	"github.com/grafana/mimir/pkg/util/test"
	"github.com/grafana/mimir/pkg/util/validation"
)

func createWriteRequest(suffix string, samples []mimirpb.Sample, histograms []mimirpb.Histogram) mimirpb.WriteRequest {
	var req mimirpb.WriteRequest

	var seriesValue string
	if len(histograms) > 0 {
		seriesValue = "histogram"
	} else {
		seriesValue = "float"
	}
	req.Timeseries = append(req.Timeseries, mimirpb.PreallocTimeseries{
		TimeSeries: &mimirpb.TimeSeries{
			Labels: []mimirpb.LabelAdapter{
				{Name: "foo", Value: fmt.Sprintf("%s%s", seriesValue, suffix)},
			},
			Samples:    samples,
			Histograms: histograms,
		},
	})

	return req
}

func floatSample(ts int64, val float64) []mimirpb.Sample {
	return []mimirpb.Sample{{TimestampMs: ts, Value: val}}
}

func histogramSample(ts int64) []mimirpb.Histogram {
	return []mimirpb.Histogram{
		mimirpb.FromHistogramToHistogramProto(ts, test.GenerateTestHistogram(int(ts))),
	}
}

func TestTSDBBuilder(t *testing.T) {
	ctx := t.Context()

	processingRange := time.Hour.Milliseconds()
	blockRange := 2 * time.Hour.Milliseconds()

	testCases := []struct {
		name                        string
		limits                      *validation.Limits
		samples                     []testSample
		histograms                  []testHistogram
		verifyBlocksAfterCompaction func(blocks []*tsdb.Block)
	}{
		{
			name: "current start is at even hour",
			limits: &validation.Limits{
				OutOfOrderTimeWindow:             model.Duration(30 * time.Minute),
				NativeHistogramsIngestionEnabled: true,
			},
			samples: []testSample{
				{ts: 2*processingRange + 100, val: 1},
				{ts: 3*processingRange + 1, val: 1},
				{ts: 3*processingRange + 2, val: 1},
			},
			histograms: []testHistogram{
				{ts: 2*processingRange + 100},
				{ts: 3*processingRange + 1},
				{ts: 3*processingRange + 2},
			},
			verifyBlocksAfterCompaction: func(blocks []*tsdb.Block) {
				require.Len(t, blocks, 1) // 1 block for main userID

				lastEnd := 2 * processingRange
				// One block for the current range
				require.Equal(t, lastEnd, blocks[0].MinTime())
				require.Equal(t, lastEnd+blockRange, blocks[0].MaxTime())
			},
		},
		{
			name: "current start is at odd hour",
			limits: &validation.Limits{
				OutOfOrderTimeWindow:             model.Duration(30 * time.Minute),
				NativeHistogramsIngestionEnabled: true,
			},
			samples: []testSample{
				{ts: 3*processingRange + 100, val: 1},
				{ts: 4*processingRange + 1, val: 1},
				{ts: 4*processingRange + 2, val: 1},
			},
			histograms: []testHistogram{
				{ts: 3*processingRange + 100},
				{ts: 4*processingRange + 1},
				{ts: 4*processingRange + 2},
			},
			verifyBlocksAfterCompaction: func(blocks []*tsdb.Block) {
				require.Len(t, blocks, 2) // 2 blocks due to spanning across 2 block ranges

				currEnd := 4 * processingRange
				// Two blocks spanning different 2-hour ranges
				require.Equal(t, currEnd-blockRange, blocks[0].MinTime())
				require.Equal(t, currEnd, blocks[0].MaxTime())
				require.Equal(t, currEnd, blocks[1].MinTime())
				require.Equal(t, currEnd+blockRange, blocks[1].MaxTime())
			},
		},
		{
			name: "out-of-order samples within OOO window",
			limits: &validation.Limits{
				OutOfOrderTimeWindow:             model.Duration(30 * time.Minute),
				NativeHistogramsIngestionEnabled: true,
			},
			samples: []testSample{
				{ts: 2*processingRange + 1000, val: 1.0},
				{ts: 2*processingRange + 200, val: 2.0}, // 800ms before the in-order sample
			},
			histograms: []testHistogram{
				{ts: 2*processingRange + 1000},
				{ts: 2*processingRange + 200}, // 800ms before the in-order histogram
			},
			verifyBlocksAfterCompaction: func(blocks []*tsdb.Block) {
				// OOO samples may create multiple blocks (in-order + out-of-order)
				require.GreaterOrEqual(t, len(blocks), 1) // At least 1 block
			},
		},
		{
			name: "out-of-order samples beyond OOO window",
			limits: &validation.Limits{
				OutOfOrderTimeWindow:             model.Duration(30 * time.Minute),
				NativeHistogramsIngestionEnabled: true,
			},
			samples: []testSample{
				{ts: 2*processingRange + 1000, val: 1.0},
				{ts: 2*processingRange + 1000 - 1900000, val: 2.0, shouldDiscard: true}, // More than 30 minutes before
			},
			histograms: []testHistogram{
				{ts: 2*processingRange + 1000},
				{ts: 2*processingRange + 1000 - 1900000, shouldDiscard: true}, // More than 30 minutes before
			},
			verifyBlocksAfterCompaction: func(blocks []*tsdb.Block) {
				require.GreaterOrEqual(t, len(blocks), 1) // At least 1 block
			},
		},
		{
			name: "out-of-order samples for tenant without OOO window",
			limits: &validation.Limits{
				OutOfOrderTimeWindow:             model.Duration(0), // No OOO window
				NativeHistogramsIngestionEnabled: true,
			},
			samples: []testSample{
				{ts: 2*processingRange + 1000, val: 1.0},
				{ts: 2*processingRange + 500, val: 2.0, shouldDiscard: true}, // Before the in-order sample
			},
			histograms: []testHistogram{
				{ts: 2*processingRange + 1000},
				{ts: 2*processingRange + 500, shouldDiscard: true}, // Before the in-order histogram
			},
			verifyBlocksAfterCompaction: func(blocks []*tsdb.Block) {
				require.GreaterOrEqual(t, len(blocks), 1) // At least 1 block
			},
		},
		{
			name: "duplicate samples with different values",
			limits: &validation.Limits{
				OutOfOrderTimeWindow:             model.Duration(30 * time.Minute),
				NativeHistogramsIngestionEnabled: true,
			},
			samples: []testSample{
				{ts: 2*processingRange + 1000, val: 1.0},
				{ts: 2*processingRange + 1000, val: 2.0, shouldDiscard: true}, // Same timestamp, different value
			},
			verifyBlocksAfterCompaction: func(blocks []*tsdb.Block) {
				require.GreaterOrEqual(t, len(blocks), 1) // At least 1 block
			},
		},
		{
			name: "samples too old beyond retention",
			limits: &validation.Limits{
				OutOfOrderTimeWindow:             model.Duration(30 * time.Minute),
				NativeHistogramsIngestionEnabled: true,
			},
			samples: []testSample{
				{ts: 2*processingRange + 1000, val: 1.0},
				{ts: 0, val: 2.0, shouldDiscard: true}, // Very old sample
			},
			verifyBlocksAfterCompaction: func(blocks []*tsdb.Block) {
				require.GreaterOrEqual(t, len(blocks), 1) // At least 1 block
			},
		},
	}

	for _, tc := range testCases {
		for _, genSparseHeaders := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/GenSparseHeaders=%t", tc.name, genSparseHeaders), func(t *testing.T) {
				const partitionID = int32(0)
				userID := "user1"
				limits := map[string]*validation.Limits{
					userID: tc.limits,
				}

				config, overrides := blockBuilderConfig(t, "kafka:9092", validation.NewMockTenantLimits(limits))
				config.GenerateSparseIndexHeaders = genSparseHeaders

				logger := log.NewNopLogger()
				registry := prometheus.NewPedanticRegistry()
				tsdbBuilderMetrics := newTSDBBuilderMetrics(prometheus.NewPedanticRegistry())
				tsdbMetrics := mimir_tsdb.NewTSDBMetrics(registry, logger)
				builder := NewTSDBBuilder(partitionID, config, overrides, logger, tsdbBuilderMetrics, tsdbMetrics)

				ctx := user.InjectOrgID(ctx, userID)

				// Hold samples for all cases and check for the correctness.
				var (
					expSamples    []mimirpb.Sample
					expHistograms []mimirpb.Histogram
				)

				// Add float samples
				for _, s := range tc.samples {
					samples := floatSample(s.ts, s.val)
					if !s.shouldDiscard {
						expSamples = append(expSamples, samples...)
					}
					req := createWriteRequest(userID, samples, nil)
					err := builder.PushToStorageAndReleaseRequest(ctx, &req)
					require.NoError(t, err)
				}

				// Add histogram samples
				for _, h := range tc.histograms {
					histograms := histogramSample(h.ts)
					if !h.shouldDiscard {
						for i := range histograms {
							histograms[i].ResetHint = 0
							expHistograms = append(expHistograms, histograms[i])
						}
					}
					req := createWriteRequest(userID, nil, histograms)
					err := builder.PushToStorageAndReleaseRequest(ctx, &req)
					require.NoError(t, err)
				}

				// Query the TSDB for the expected samples.
				tenant := tsdbTenant{
					partitionID: partitionID,
					tenantID:    userID,
				}
				db, err := builder.getOrCreateTSDB(tenant)
				require.NoError(t, err)

				// Check the samples in the DB.
				compareQuery(t, db.DB, expSamples, expHistograms, labels.MustNewMatcher(labels.MatchRegexp, "foo", ".*"))

				// This should create the appropriate blocks and close the DB.
				shipperDir := t.TempDir()
				_, err = builder.CompactAndUpload(ctx, mockUploaderFunc(t, shipperDir))
				require.NoError(t, err)
				require.Nil(t, builder.tsdbs[tenant])

				newDB, err := tsdb.Open(shipperDir, promslog.NewNopLogger(), nil, nil, nil)
				require.NoError(t, err)

				blocks := newDB.Blocks()
				tc.verifyBlocksAfterCompaction(blocks)

				if builder.cfg.GenerateSparseIndexHeaders {
					blockIDsWithSparseHeader := validateSparseIndexHeadersInDir(t, ctx, shipperDir, config)
					require.Equal(t, len(blocks), len(blockIDsWithSparseHeader))
					for _, b := range blocks {
						require.Contains(t, blockIDsWithSparseHeader, b.Meta().ULID)
					}
				}

				// Check correctness of samples in the blocks.
				compareQuery(t, newDB, expSamples, expHistograms, labels.MustNewMatcher(labels.MatchRegexp, "foo", ".*"))
				require.NoError(t, newDB.Close())
			})
		}

	}
}

type testSample struct {
	ts            int64
	val           float64
	shouldDiscard bool
}

type testHistogram struct {
	ts            int64
	shouldDiscard bool
}

func TestTSDBBuilder_BiggerOOOBlocksForOldSamples(t *testing.T) {
	const (
		partitionID = int32(0)
		userID      = "user1"
	)

	day := 24 * time.Hour.Milliseconds()
	blockRange := 2 * time.Hour.Milliseconds()

	// "now" is day 10 at 03:00.
	now := 10*day + 3*time.Hour.Milliseconds()

	for _, tc := range []struct {
		name           string
		enableFlag     bool
		expBlockRanges []int64 // expected (maxT - minT) for each block, sorted by minT
	}{
		{
			name:       "disabled produces 2h blocks",
			enableFlag: false,
			// All 4 samples each land in their own 2h block.
			expBlockRanges: []int64{blockRange, blockRange, blockRange, blockRange},
		},
		{
			name:       "enabled produces 24h blocks for previous days",
			enableFlag: true,
			// Day 7 and day 8 OOO samples each get a 24h block;
			// day 10 OOO sample (current day) and in-order sample each get a 2h block.
			expBlockRanges: []int64{day, day, blockRange, blockRange},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits := map[string]*validation.Limits{
				userID: {
					OutOfOrderTimeWindow: model.Duration(30 * 24 * time.Hour),
				},
			}
			config, overrides := blockBuilderConfig(t, "kafka:9092", validation.NewMockTenantLimits(limits))
			config.BlocksStorage.TSDB.BiggerOutOfOrderBlocksForOldSamples = tc.enableFlag

			builder := NewTSDBBuilder(
				partitionID, config, overrides, log.NewNopLogger(),
				newTSDBBuilderMetrics(prometheus.NewPedanticRegistry()),
				mimir_tsdb.NewTSDBMetrics(prometheus.NewPedanticRegistry(), log.NewNopLogger()),
			)

			ctx := user.InjectOrgID(t.Context(), userID)

			// Push an in-order sample at "now" first, then OOO samples on previous days.
			for _, ts := range []int64{
				now,                                 // in-order, day 10 03:00
				7*day + 5*time.Hour.Milliseconds(),  // OOO, day 7
				8*day + 11*time.Hour.Milliseconds(), // OOO, day 8
				10*day + 1*time.Hour.Milliseconds(), // OOO, day 10 (current day)
			} {
				req := createWriteRequest(userID, floatSample(ts, float64(ts)), nil)
				require.NoError(t, builder.PushToStorageAndReleaseRequest(ctx, &req))
			}

			shipperDir := t.TempDir()
			_, err := builder.CompactAndUpload(ctx, mockUploaderFunc(t, shipperDir))
			require.NoError(t, err)

			newDB, err := tsdb.Open(shipperDir, promslog.NewNopLogger(), nil, nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, newDB.Close()) })

			blocks := newDB.Blocks()
			slices.SortFunc(blocks, func(a, b *tsdb.Block) int {
				return cmp.Compare(a.Meta().MinTime, b.Meta().MinTime)
			})

			require.Len(t, blocks, len(tc.expBlockRanges), "unexpected number of blocks")
			for i, b := range blocks {
				got := b.Meta().MaxTime - b.Meta().MinTime
				require.Equal(t, got, tc.expBlockRanges[i],
					"block %d: minT=%d maxT=%d range=%d", i, b.Meta().MinTime, b.Meta().MaxTime, got)
			}
		})
	}
}

func TestTSDBBuilder_CompactToReduceInMemorySeries(t *testing.T) {
	const (
		user1       = "user1"
		user2       = "user2"
		user3       = "user3"
		partitionID = int32(0)
	)

	config, overrides := blockBuilderConfig(t, "kafka:9092", nil)
	config.BlocksStorage.TSDB.EarlyHeadCompactionMinInMemorySeries = 8

	logger := log.NewNopLogger()
	registry := prometheus.NewPedanticRegistry()
	tsdbBuilderMetrics := newTSDBBuilderMetrics(prometheus.NewPedanticRegistry())
	tsdbMetrics := mimir_tsdb.NewTSDBMetrics(registry, logger)
	builder := NewTSDBBuilder(partitionID, config, overrides, logger, tsdbBuilderMetrics, tsdbMetrics)
	t.Cleanup(func() { require.NoError(t, builder.Close()) })

	// Push testSeriesPerTenant distinct series for each test tenants (15 total, above the threshold).
	const testSeriesPerTenant = 5
	processingRange := time.Hour.Milliseconds()
	lastEnd := 2 * processingRange
	ts := lastEnd + (processingRange / 2)
	for seriesID := range testSeriesPerTenant {
		for _, userID := range []string{user1, user2, user3} {
			ctx := user.InjectOrgID(t.Context(), userID)
			req := createWriteRequest(strconv.Itoa(seriesID), floatSample(ts, float64(seriesID)), nil)
			require.NoError(t, builder.PushToStorageAndReleaseRequest(ctx, &req))
		}
	}

	for _, userID := range []string{user1, user2, user3} {
		db, err := builder.getOrCreateTSDB(tsdbTenant{partitionID: partitionID, tenantID: userID})
		require.NoError(t, err)
		require.Equal(t, uint64(testSeriesPerTenant), db.Head().NumSeries())
		require.Empty(t, db.Blocks())
	}

	require.NoError(t, builder.CompactToReduceInMemorySeries(t.Context()))

	// Early compaction compacts tenants with the most series first and stops once series count drops below the threshold.
	// At least two tenant must have been compacted.
	var compacted int
	for _, userID := range []string{user1, user2, user3} {
		db, err := builder.getOrCreateTSDB(tsdbTenant{partitionID: partitionID, tenantID: userID})
		require.NoError(t, err)
		if db.Head().NumSeries() == 0 {
			require.NotEmpty(t, db.Blocks())
			compacted++
		}
	}
	require.Equal(t, 2, compacted)
}

func TestTSDBBuilder_CompactAndUpload_fail(t *testing.T) {
	partitionID := int32(0)
	userID := "user1"

	config, overrides := blockBuilderConfig(t, "kafka:9092", nil)
	logger := log.NewNopLogger()
	registry := prometheus.NewPedanticRegistry()
	tsdbBuilderMetrics := newTSDBBuilderMetrics(prometheus.NewPedanticRegistry())
	tsdbMetrics := mimir_tsdb.NewTSDBMetrics(registry, logger)
	builder := NewTSDBBuilder(partitionID, config, overrides, logger, tsdbBuilderMetrics, tsdbMetrics)
	t.Cleanup(func() {
		require.NoError(t, builder.Close())
	})

	tenant := tsdbTenant{
		partitionID: partitionID,
		tenantID:    userID,
	}
	_, err := builder.getOrCreateTSDB(tenant)
	require.NoError(t, err)

	errUploadFailed := fmt.Errorf("upload failed")
	_, err = builder.CompactAndUpload(context.Background(), func(_ context.Context, _, _ string, _ []tsdb.BlockMeta) error {
		return errUploadFailed
	})
	require.ErrorIs(t, err, errUploadFailed)
}

func TestTSDBBuilder_CompactAndUpload_verificationFail(t *testing.T) {
	partitionID := int32(0)
	userID := "user1"

	config, overrides := blockBuilderConfig(t, "kafka:9092", nil)
	config.VerifyBlocksBeforeUpload = true
	logger := log.NewNopLogger()
	registry := prometheus.NewPedanticRegistry()
	tsdbBuilderMetrics := newTSDBBuilderMetrics(registry)
	tsdbMetrics := mimir_tsdb.NewTSDBMetrics(prometheus.NewPedanticRegistry(), logger)
	builder := NewTSDBBuilder(partitionID, config, overrides, logger, tsdbBuilderMetrics, tsdbMetrics)
	t.Cleanup(func() {
		require.NoError(t, builder.Close())
	})

	errVerificationFailed := fmt.Errorf("verification failed")
	builder.verifyBlock = func(_ context.Context, _ log.Logger, _ string, _, _ int64, _ bool) error {
		return errVerificationFailed
	}

	ctx := user.InjectOrgID(context.Background(), userID)
	req := createWriteRequest(userID, floatSample(1000, 1), nil)
	require.NoError(t, builder.PushToStorageAndReleaseRequest(ctx, &req))

	uploaderCalled := false
	_, err := builder.CompactAndUpload(ctx, func(_ context.Context, _, _ string, _ []tsdb.BlockMeta) error {
		uploaderCalled = true
		return nil
	})
	require.ErrorIs(t, err, errVerificationFailed)
	require.False(t, uploaderCalled, "the uploader must not be called when block verification fails")

	require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(`
		# HELP cortex_blockbuilder_tsdb_block_verification_failed_total Total number of blocks that failed verification before upload.
		# TYPE cortex_blockbuilder_tsdb_block_verification_failed_total counter
		cortex_blockbuilder_tsdb_block_verification_failed_total{partition="0"} 1
	`), "cortex_blockbuilder_tsdb_block_verification_failed_total"))
	require.Equal(t, 1, testutil.CollectAndCount(tsdbBuilderMetrics.blockVerificationDuration), "verification duration should still be observed on failure")
}

func TestTSDBBuilder_CompactAndUpload_verificationCanceled(t *testing.T) {
	partitionID := int32(0)
	userID := "user1"

	config, overrides := blockBuilderConfig(t, "kafka:9092", nil)
	config.VerifyBlocksBeforeUpload = true
	logger := log.NewNopLogger()
	registry := prometheus.NewPedanticRegistry()
	tsdbBuilderMetrics := newTSDBBuilderMetrics(registry)
	tsdbMetrics := mimir_tsdb.NewTSDBMetrics(prometheus.NewPedanticRegistry(), logger)
	builder := NewTSDBBuilder(partitionID, config, overrides, logger, tsdbBuilderMetrics, tsdbMetrics)
	t.Cleanup(func() {
		require.NoError(t, builder.Close())
	})

	// The index reader wraps the context error, as happens when a sibling tenant fails and the errgroup cancels the job.
	builder.verifyBlock = func(_ context.Context, _ log.Logger, _ string, _, _ int64, _ bool) error {
		return fmt.Errorf("get postings offset entry: %w", context.Canceled)
	}

	ctx := user.InjectOrgID(context.Background(), userID)
	req := createWriteRequest(userID, floatSample(1000, 1), nil)
	require.NoError(t, builder.PushToStorageAndReleaseRequest(ctx, &req))

	uploaderCalled := false
	_, err := builder.CompactAndUpload(ctx, func(_ context.Context, _, _ string, _ []tsdb.BlockMeta) error {
		uploaderCalled = true
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, uploaderCalled, "the uploader must not be called when block verification is cancelled")

	require.Equal(t, 0, testutil.CollectAndCount(tsdbBuilderMetrics.blockVerificationFailed), "a cancelled verification must not be counted as a corrupt block")
	require.Equal(t, 0, testutil.CollectAndCount(tsdbBuilderMetrics.blockVerificationDuration), "a cancelled verification must not observe a partial duration")
}

func TestTSDBBuilder_CompactAndUpload_verificationDisabled(t *testing.T) {
	partitionID := int32(0)
	userID := "user1"

	config, overrides := blockBuilderConfig(t, "kafka:9092", nil)
	config.VerifyBlocksBeforeUpload = false
	logger := log.NewNopLogger()
	registry := prometheus.NewPedanticRegistry()
	tsdbBuilderMetrics := newTSDBBuilderMetrics(registry)
	tsdbMetrics := mimir_tsdb.NewTSDBMetrics(prometheus.NewPedanticRegistry(), logger)
	builder := NewTSDBBuilder(partitionID, config, overrides, logger, tsdbBuilderMetrics, tsdbMetrics)
	t.Cleanup(func() {
		require.NoError(t, builder.Close())
	})

	builder.verifyBlock = func(_ context.Context, _ log.Logger, _ string, _, _ int64, _ bool) error {
		t.Fatal("verifyBlock must not be called when verification is disabled")
		return nil
	}

	ctx := user.InjectOrgID(context.Background(), userID)
	req := createWriteRequest(userID, floatSample(1000, 1), nil)
	require.NoError(t, builder.PushToStorageAndReleaseRequest(ctx, &req))

	shipperDir := t.TempDir()
	_, err := builder.CompactAndUpload(ctx, mockUploaderFunc(t, shipperDir))
	require.NoError(t, err)

	require.Equal(t, 0, testutil.CollectAndCount(tsdbBuilderMetrics.blockVerificationFailed))
	require.Equal(t, 0, testutil.CollectAndCount(tsdbBuilderMetrics.blockVerificationDuration))
}

func validateSparseIndexHeadersInDir(t *testing.T, ctx context.Context, dbDir string, cfg Config) []ulid.ULID {
	ll := log.NewNopLogger()

	var blockIDs []ulid.ULID
	dbDirItems, _ := os.ReadDir(dbDir)
	for _, dbDirItem := range dbDirItems {
		if blockID, ok := block.IsBlockDir(dbDirItem.Name()); !ok {
			continue
		} else {
			blockIDs = append(blockIDs, blockID)
			sparseHeadersPath := path.Join(blockID.String(), block.SparseIndexHeaderFilename)

			sparseSymbols, sparsePostingsOffsets, err := indexheader.LoadSparseIndexHeaderFromDisk(
				ctx, blockID, dbDir, streamindex.SamplingConfig{Factor: cfg.BlocksStorage.BucketStore.PostingOffsetsInMemSampling}, ll,
			)

			require.NoErrorf(t, err, "expected sparse index headers not found %s", sparseHeadersPath)

			// Different tests will have different number of symbols, but we can check some basic correctness:
			// 1. At least one symbol is sampled
			// 2. The total symbol count recorded for the block is greater than the sampled symbols;
			//   this is always true even with only one symbol written because the block includes the empty string symbol.
			require.NotZero(t, sparseSymbols.NumOffsets())
			require.Greater(t, sparseSymbols.Count(), sparseSymbols.NumOffsets())

			require.NoError(t, err)
			require.NotZero(t, len(sparsePostingsOffsets))
		}
	}

	return blockIDs
}

func compareQueryWithDir(t *testing.T, bucketDir string, expSamples []mimirpb.Sample, expHistograms []mimirpb.Histogram, matchers ...*labels.Matcher) *tsdb.DB {
	db, err := tsdb.Open(bucketDir, promslog.NewNopLogger(), nil, nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	compareQuery(t, db, expSamples, expHistograms, matchers...)

	return db
}

func compareQuery(t *testing.T, db *tsdb.DB, expSamples []mimirpb.Sample, expHistograms []mimirpb.Histogram, matchers ...*labels.Matcher) {
	querier, err := db.Querier(math.MinInt64, math.MaxInt64)
	require.NoError(t, err)
	ss := querier.Select(
		context.Background(), true, nil,
		matchers...,
	)

	var actSamples []mimirpb.Sample
	var actHistograms []mimirpb.Histogram
	for ss.Next() {
		series := ss.At()

		fooVal := series.Labels().Get("foo")
		require.True(t, strings.HasPrefix(fooVal, "float") ||
			strings.HasPrefix(fooVal, "histogram"))

		it := series.Iterator(nil)
		for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
			switch typ {
			case chunkenc.ValFloat:
				ts, val := it.At()
				actSamples = append(actSamples, mimirpb.Sample{TimestampMs: ts, Value: val})
			case chunkenc.ValHistogram:
				ts, h := it.AtHistogram(nil)
				hp := mimirpb.FromHistogramToHistogramProto(ts, h)
				hp.ResetHint = 0
				actHistograms = append(actHistograms, hp)
			default:
				t.Fatalf("unexpected sample type %v", typ)
			}
		}
		require.NoError(t, it.Err())
	}

	require.NoError(t, ss.Err())
	require.NoError(t, querier.Close())

	slices.SortFunc(expSamples, func(a, b mimirpb.Sample) int {
		return cmp.Compare(a.TimestampMs, b.TimestampMs)
	})
	slices.SortFunc(expHistograms, func(a, b mimirpb.Histogram) int {
		return cmp.Compare(a.Timestamp, b.Timestamp)
	})
	require.Equal(t, expSamples, actSamples)
	require.Equal(t, expHistograms, actHistograms)
}

func mockUploaderFunc(t testing.TB, destDir string) blockUploader {
	return func(_ context.Context, _, dbDir string, metas []tsdb.BlockMeta) error {
		for _, meta := range metas {
			blockDir := path.Join(dbDir, meta.ULID.String())
			err := os.Rename(blockDir, path.Join(destDir, path.Base(blockDir)))
			require.NoError(t, err)
		}
		return nil
	}
}

// It is important that processing empty request is a success, as in says all samples were processed,
// so that checkpointing can be done correctly.
func TestProcessingEmptyRequest(t *testing.T) {
	partitionID := int32(0)
	userID := "1"

	config, overrides := blockBuilderConfig(t, "kafka:9092", nil)
	logger := log.NewNopLogger()
	registry := prometheus.NewPedanticRegistry()
	tsdbBuilderMetrics := newTSDBBuilderMetrics(prometheus.NewPedanticRegistry())
	tsdbMetrics := mimir_tsdb.NewTSDBMetrics(registry, logger)
	builder := NewTSDBBuilder(partitionID, config, overrides, logger, tsdbBuilderMetrics, tsdbMetrics)

	ctx := user.InjectOrgID(t.Context(), userID)

	// Has a timeseries with no samples.
	req1 := mimirpb.WriteRequest{}
	req1.Timeseries = append(req1.Timeseries, mimirpb.PreallocTimeseries{
		TimeSeries: &mimirpb.TimeSeries{
			Labels:  []mimirpb.LabelAdapter{{Name: "foo", Value: "bar"}},
			Samples: []mimirpb.Sample{},
		},
	})
	err := builder.PushToStorageAndReleaseRequest(ctx, &req1)
	require.NoError(t, err)

	// Has no timeseries.
	req2 := mimirpb.WriteRequest{}
	req2.Timeseries = make([]mimirpb.PreallocTimeseries, 0)
	err = builder.PushToStorageAndReleaseRequest(ctx, &req2)
	require.NoError(t, err)

	require.NoError(t, builder.tsdbs[tsdbTenant{0, userID}].Close())
}

// TestTSDBBuilderLimits tests the correct enforcements of series limits and also
// that series limit error does not cause the processing to fail (i.e. do not error out).
func TestTSDBBuilderLimits(t *testing.T) {
	var (
		user1       = "user1"
		user2       = "user2"
		partitionID = int32(0)
		// Limits should be applied only if the limits is under 50
		applyMaxGlobalSeriesPerUserBelow = 50
	)

	limits := map[string]*validation.Limits{
		user1: {
			MaxGlobalSeriesPerUser:           30,
			NativeHistogramsIngestionEnabled: true,
		},
		user2: {
			MaxGlobalSeriesPerUser:           150,
			NativeHistogramsIngestionEnabled: true,
		},
	}
	config, overrides := blockBuilderConfig(t, "kafka:9092", validation.NewMockTenantLimits(limits))
	config.ApplyMaxGlobalSeriesPerUserBelow = applyMaxGlobalSeriesPerUserBelow

	logger := log.NewNopLogger()
	registry := prometheus.NewPedanticRegistry()
	tsdbBuilderMetrics := newTSDBBuilderMetrics(prometheus.NewPedanticRegistry())
	tsdbMetrics := mimir_tsdb.NewTSDBMetrics(registry, logger)
	builder := NewTSDBBuilder(partitionID, config, overrides, logger, tsdbBuilderMetrics, tsdbMetrics)
	t.Cleanup(func() {
		require.NoError(t, builder.Close())
	})

	var (
		processingRange = time.Hour.Milliseconds()
		lastEnd         = 2 * processingRange
		ts              = lastEnd + (processingRange / 2)
	)
	createRequest := func(seriesID int) mimirpb.WriteRequest {
		var (
			samples    []mimirpb.Sample
			histograms []mimirpb.Histogram
		)
		if seriesID%2 == 0 {
			samples = floatSample(ts, float64(seriesID))
		} else {
			histograms = histogramSample(ts)
		}
		return createWriteRequest(strconv.Itoa(seriesID), samples, histograms)
	}

	for seriesID := 1; seriesID <= 100; seriesID++ {
		for userID := range limits {
			ctx := user.InjectOrgID(t.Context(), userID)
			req := createRequest(seriesID)
			err := builder.PushToStorageAndReleaseRequest(ctx, &req)
			require.NoError(t, err)
		}
	}

	// user1 had a limit of 30, which is less than applyMaxGlobalSeriesPerUserBelow.
	// So the limit must be applied.
	db, err := builder.getOrCreateTSDB(tsdbTenant{tenantID: user1})
	require.NoError(t, err)
	require.Equal(t, uint64(30), db.Head().NumSeries())

	// user2 had a limit of 100, which is greather than applyMaxGlobalSeriesPerUserBelow.
	// So the limit must not be applied.
	db, err = builder.getOrCreateTSDB(tsdbTenant{tenantID: user2})
	require.NoError(t, err)
	require.Equal(t, uint64(100), db.Head().NumSeries())
}

// TestTSDBBuilderNativeHistogramEnabledError tests that when native histograms are disabled for a tenant,
// the TSDB builder does not error out when trying to ingest native histogram for that tenant.
func TestTSDBBuilderNativeHistogramEnabledError(t *testing.T) {
	var (
		user1       = "user1"
		user2       = "user2"
		partitionID = int32(0)
	)

	limits := map[string]*validation.Limits{
		user1: {
			NativeHistogramsIngestionEnabled: true,
		},
		user2: {
			NativeHistogramsIngestionEnabled: false,
		},
	}
	config, overrides := blockBuilderConfig(t, "kafka:9092", validation.NewMockTenantLimits(limits))

	logger := log.NewNopLogger()
	registry := prometheus.NewPedanticRegistry()
	tsdbBuilderMetrics := newTSDBBuilderMetrics(prometheus.NewPedanticRegistry())
	tsdbMetrics := mimir_tsdb.NewTSDBMetrics(registry, logger)
	builder := NewTSDBBuilder(partitionID, config, overrides, logger, tsdbBuilderMetrics, tsdbMetrics)
	t.Cleanup(func() {
		require.NoError(t, builder.Close())
	})

	var (
		processingRange = time.Hour.Milliseconds()
		lastEnd         = 2 * processingRange
		ts              = lastEnd + (processingRange / 2)
	)
	for seriesID := 1; seriesID <= 100; seriesID++ {
		for userID := range limits {
			ctx := user.InjectOrgID(t.Context(), userID)
			req := createWriteRequest(strconv.Itoa(seriesID), nil, histogramSample(ts))
			err := builder.PushToStorageAndReleaseRequest(ctx, &req)
			require.NoError(t, err)
		}
	}

	// user1 had native histograms enabled. We should see it in the TSDB.
	db, err := builder.getOrCreateTSDB(tsdbTenant{tenantID: user1})
	require.NoError(t, err)
	require.Equal(t, uint64(100), db.Head().NumSeries())

	// user2 had native histograms disabled. Nothing should be in the TSDB.
	db, err = builder.getOrCreateTSDB(tsdbTenant{tenantID: user2})
	require.NoError(t, err)
	require.Equal(t, uint64(0), db.Head().NumSeries())
}

func defaultLimitsTestConfig() validation.Limits {
	limits := validation.Limits{}
	flagext.DefaultValues(&limits)
	return limits
}

// TestBuilderCreatedTimestamp tests the Remote Write protocol Created timestamp field is correctly handled.
// The Created timestamp injects extra zero samples at the specified timestamp - if it's before the next sample.
func TestBuilderCreatedTimestamp(t *testing.T) {
	var (
		user1       = "user_ooo_disabled"
		user2       = "user_all_enabled"
		user3       = "user_st_ignore"
		user4       = "user_st_store"
		partitionID = int32(0)
	)

	limits := map[string]*validation.Limits{
		user1: {
			NativeHistogramsIngestionEnabled:         true,
			OTelCreatedTimestampZeroIngestionEnabled: true,
			OutOfOrderTimeWindow:                     0,
		},
		user2: {
			NativeHistogramsIngestionEnabled:         true,
			OTelCreatedTimestampZeroIngestionEnabled: true,
			OutOfOrderTimeWindow:                     model.Duration(time.Hour),
		},
		user3: {
			NativeHistogramsIngestionEnabled:         true,
			OTelCreatedTimestampZeroIngestionEnabled: true,
			StartTimestampStrategy:                   validation.StartTimestampStrategyIgnore,
		},
		user4: {
			NativeHistogramsIngestionEnabled:         true,
			OTelCreatedTimestampZeroIngestionEnabled: true,
			StartTimestampStrategy:                   validation.StartTimestampStrategyStore,
		},
	}
	// Only the zero_sample strategy appends zero samples for created timestamps.
	zeroSamplesIngested := map[string]bool{user1: true, user2: true}
	config, overrides := blockBuilderConfig(t, "kafka:9092", validation.NewMockTenantLimits(limits))

	processingRange := int64(100000)
	lastEnd := 2 * processingRange
	currEnd := 3 * processingRange

	// testSchema is deliberately not the zero value, so that the expectations below pin the
	// schema of the injected zero samples as well as their timestamps.
	const testSchema = int32(3)

	simpleTestHistogram := func(ts int64, count uint64) mimirpb.Histogram {
		return mimirpb.Histogram{
			Schema:        testSchema,
			Count:         &mimirpb.Histogram_CountInt{CountInt: count},
			ZeroThreshold: 1e-128,
			ZeroCount:     &mimirpb.Histogram_ZeroCountInt{ZeroCountInt: count},
			Timestamp:     ts,
		}
	}
	expectedHistogram := func(ts int64, count uint64) test.Sample {
		return test.Sample{
			TS: ts,
			Hist: &histogram.Histogram{
				Schema:        testSchema,
				Count:         count,
				ZeroThreshold: 1e-128,
				ZeroCount:     count,
			},
		}
	}
	// The injected zero sample has to carry the series' own Schema and ZeroThreshold,
	// otherwise it lands in a chunk of its own and coarsens any query range covering it.
	expectedZeroHistogram := func(ts int64) test.Sample {
		return test.Sample{
			TS: ts,
			Hist: &histogram.Histogram{
				Schema:        testSchema,
				ZeroThreshold: 1e-128,
			},
		}
	}
	expectedZeroFloatHistogram := func(ts int64) test.Sample {
		return test.Sample{
			TS: ts,
			FloatHist: &histogram.FloatHistogram{
				Schema:        testSchema,
				ZeroThreshold: 1e-128,
			},
		}
	}
	simpleTestFloatHistogram := func(ts int64, count float64) mimirpb.Histogram {
		return mimirpb.Histogram{
			Schema:        testSchema,
			Count:         &mimirpb.Histogram_CountFloat{CountFloat: count},
			ZeroThreshold: 1e-128,
			ZeroCount:     &mimirpb.Histogram_ZeroCountFloat{ZeroCountFloat: count},
			Timestamp:     ts,
		}
	}
	expectedFloatHistogram := func(ts int64, count float64) test.Sample {
		return test.Sample{
			TS: ts,
			FloatHist: &histogram.FloatHistogram{
				Schema:        testSchema,
				Count:         count,
				ZeroThreshold: 1e-128,
				ZeroCount:     count,
			},
		}
	}

	histogramWithStartTimestamp := func(h mimirpb.Histogram, st int64) mimirpb.Histogram {
		h.StartTimestamp = st
		return h
	}

	testCases := map[string]struct {
		users           []string             // Defaults to all users.
		input           []mimirpb.TimeSeries // We'll generate the Labels, just set the samples and created timestamp.
		expectSamples   []test.Sample
		expectDiscarded int
	}{
		"float samples": {
			input: []mimirpb.TimeSeries{
				{
					// Samples and Created timestamp (CT) outside the current block.
					Samples: []mimirpb.Sample{
						{TimestampMs: lastEnd - 50000 + 100, Value: 1},
						{TimestampMs: lastEnd - 50000 + 300, Value: 2},
					},
					CreatedTimestamp: lastEnd - 50000 + 200,
				},
				{
					// Sample inside the current block, but CT outside.
					Samples: []mimirpb.Sample{
						{TimestampMs: lastEnd + 100, Value: 3},
					},
					CreatedTimestamp: lastEnd - 50000 + 200,
				},
				{
					// Samples and CT inside the current block.
					Samples: []mimirpb.Sample{
						{TimestampMs: lastEnd + 300, Value: 4},
						{TimestampMs: lastEnd + 400, Value: 5},
					},
					CreatedTimestamp: lastEnd + 200,
				},
				{
					// Repeated CT.
					Samples: []mimirpb.Sample{
						{TimestampMs: lastEnd + 500, Value: 6},
					},
					CreatedTimestamp: lastEnd + 200,
				},
				{
					// Samples and CT mixed in in the current block.
					Samples: []mimirpb.Sample{
						{TimestampMs: lastEnd + 600, Value: 7},
						{TimestampMs: lastEnd + 800, Value: 8},
					},
					CreatedTimestamp: lastEnd + 700,
				},
				{
					// CT alone is ignored.
					Samples:          []mimirpb.Sample{},
					CreatedTimestamp: lastEnd + 1000,
				},
				{
					// CT inside current block but some samples in the next block.
					Samples: []mimirpb.Sample{
						{TimestampMs: currEnd - 200, Value: 9},
						{TimestampMs: currEnd + 200, Value: 10},
					},
					CreatedTimestamp: currEnd - 100,
				},
			},
			expectSamples: []test.Sample{
				{TS: lastEnd - 50000 + 100, Val: 1},
				{TS: lastEnd - 50000 + 200, Val: 0},
				{TS: lastEnd - 50000 + 300, Val: 2},
				{TS: lastEnd + 100, Val: 3},
				{TS: lastEnd + 200, Val: 0},
				{TS: lastEnd + 300, Val: 4},
				{TS: lastEnd + 400, Val: 5},
				{TS: lastEnd + 500, Val: 6},
				{TS: lastEnd + 600, Val: 7},
				{TS: lastEnd + 700, Val: 0},
				{TS: lastEnd + 800, Val: 8},
				{TS: currEnd - 200, Val: 9},
				{TS: currEnd - 100, Val: 0},
				{TS: currEnd + 200, Val: 10},
			},
		},
		"histogram samples": {
			input: []mimirpb.TimeSeries{
				{
					// Samples and Created timestamp (CT) outside the current block.
					Histograms: []mimirpb.Histogram{
						simpleTestHistogram(lastEnd-50000+100, 1),
						simpleTestHistogram(lastEnd-50000+300, 2),
					},
					CreatedTimestamp: lastEnd - 50000 + 200,
				},
				{
					// Sample inside the current block, but CT outside.
					Histograms: []mimirpb.Histogram{
						simpleTestHistogram(lastEnd+100, 3),
					},
					CreatedTimestamp: lastEnd - 50000 + 200,
				},
				{
					// Samples and CT inside the current block.
					Histograms: []mimirpb.Histogram{
						simpleTestHistogram(lastEnd+300, 4),
						simpleTestHistogram(lastEnd+400, 5),
					},
					CreatedTimestamp: lastEnd + 200,
				},
				{
					// Repeated CT.
					Histograms: []mimirpb.Histogram{
						simpleTestHistogram(lastEnd+500, 6),
					},
					CreatedTimestamp: lastEnd + 200,
				},
				{
					// Samples and CT mixed in in the current block.
					Histograms: []mimirpb.Histogram{
						simpleTestHistogram(lastEnd+600, 7),
						simpleTestHistogram(lastEnd+800, 8),
					},
					CreatedTimestamp: lastEnd + 700,
				},
				{
					// CT alone is ignored.
					Histograms:       []mimirpb.Histogram{},
					CreatedTimestamp: lastEnd + 900,
				},
				{
					// Test float histogram produces the correct zero sample.
					Histograms: []mimirpb.Histogram{
						simpleTestFloatHistogram(lastEnd+1100, 8.5),
					},
					CreatedTimestamp: lastEnd + 1000,
				},
				{
					// CT inside current block but some samples in the next block.
					Histograms: []mimirpb.Histogram{
						simpleTestHistogram(currEnd-200, 9),
						simpleTestHistogram(currEnd+200, 10),
					},
					CreatedTimestamp: currEnd - 100,
				},
			},
			expectSamples: []test.Sample{
				expectedHistogram(lastEnd-50000+100, 1),
				expectedZeroHistogram(lastEnd - 50000 + 200),
				expectedHistogram(lastEnd-50000+300, 2),
				expectedHistogram(lastEnd+100, 3),
				expectedZeroHistogram(lastEnd + 200),
				expectedHistogram(lastEnd+300, 4),
				expectedHistogram(lastEnd+400, 5),
				expectedHistogram(lastEnd+500, 6),
				expectedHistogram(lastEnd+600, 7),
				expectedZeroHistogram(lastEnd + 700),
				expectedHistogram(lastEnd+800, 8),
				expectedZeroFloatHistogram(lastEnd + 1000),
				expectedFloatHistogram(lastEnd+1100, 8.5),
				expectedHistogram(currEnd-200, 9),
				expectedZeroHistogram(currEnd - 100),
				expectedHistogram(currEnd+200, 10),
			},
		},
		"float created sample duplicates previous sample": {
			input: []mimirpb.TimeSeries{
				{
					Samples: []mimirpb.Sample{
						{TimestampMs: lastEnd + 100, Value: 7},
					},
				},
				{
					Samples: []mimirpb.Sample{
						{TimestampMs: lastEnd + 200, Value: 8},
					},
					CreatedTimestamp: lastEnd + 100, // Duplicate the previous sample.
				},
			},
			expectSamples: []test.Sample{
				{TS: lastEnd + 100, Val: 7},
				{TS: lastEnd + 200, Val: 8},
			},
		},
		"per-sample start timestamp takes precedence over per-series created timestamp": {
			input: []mimirpb.TimeSeries{
				{
					Samples: []mimirpb.Sample{
						{TimestampMs: lastEnd + 300, Value: 1, StartTimestamp: lastEnd + 200},
					},
					CreatedTimestamp: lastEnd + 100,
				},
			},
			expectSamples: []test.Sample{
				{TS: lastEnd + 200, Val: 0},
				{TS: lastEnd + 300, Val: 1},
			},
		},
		"float samples with multiple per-sample start timestamps": {
			input: []mimirpb.TimeSeries{
				{
					Samples: []mimirpb.Sample{
						{TimestampMs: lastEnd + 300, Value: 1, StartTimestamp: lastEnd + 200},
						{TimestampMs: lastEnd + 500, Value: 2, StartTimestamp: lastEnd + 400},
						// Repeated start timestamp.
						{TimestampMs: lastEnd + 600, Value: 3, StartTimestamp: lastEnd + 400},
						// Start timestamp equal to the previous sample, as with delta temporality.
						{TimestampMs: lastEnd + 700, Value: 4, StartTimestamp: lastEnd + 600},
					},
				},
			},
			expectSamples: []test.Sample{
				{TS: lastEnd + 200, Val: 0},
				{TS: lastEnd + 300, Val: 1},
				{TS: lastEnd + 400, Val: 0},
				{TS: lastEnd + 500, Val: 2},
				{TS: lastEnd + 600, Val: 3},
				{TS: lastEnd + 700, Val: 4},
			},
		},
		"float samples with a start timestamp before an earlier sample with a higher timestamp": {
			// The out-of-order samples are only ingested with the out-of-order window enabled.
			users: []string{user2},
			input: []mimirpb.TimeSeries{
				{
					Samples: []mimirpb.Sample{
						{TimestampMs: lastEnd + 200, Value: 1, StartTimestamp: lastEnd + 100},
						{TimestampMs: lastEnd + 400, Value: 3, StartTimestamp: lastEnd + 100},
						{TimestampMs: lastEnd + 300, Value: 2, StartTimestamp: lastEnd + 100},
						// The zero sample at lastEnd+350 would go to the out-of-order head, because of the sample at lastEnd+400.
						{TimestampMs: lastEnd + 500, Value: 4, StartTimestamp: lastEnd + 350},
					},
				},
			},
			expectSamples: []test.Sample{
				{TS: lastEnd + 100, Val: 0},
				{TS: lastEnd + 200, Val: 1},
				{TS: lastEnd + 300, Val: 2},
				{TS: lastEnd + 400, Val: 3},
				{TS: lastEnd + 500, Val: 4},
			},
		},
		"histogram samples with multiple per-sample start timestamps": {
			input: []mimirpb.TimeSeries{
				{
					Histograms: []mimirpb.Histogram{
						histogramWithStartTimestamp(simpleTestHistogram(lastEnd+300, 1), lastEnd+200),
						histogramWithStartTimestamp(simpleTestHistogram(lastEnd+500, 2), lastEnd+400),
						// Repeated start timestamp.
						histogramWithStartTimestamp(simpleTestHistogram(lastEnd+600, 3), lastEnd+400),
						// Start timestamp equal to the previous sample, as with delta temporality.
						histogramWithStartTimestamp(simpleTestHistogram(lastEnd+700, 4), lastEnd+600),
					},
				},
			},
			expectSamples: []test.Sample{
				expectedZeroHistogram(lastEnd + 200),
				expectedHistogram(lastEnd+300, 1),
				expectedZeroHistogram(lastEnd + 400),
				expectedHistogram(lastEnd+500, 2),
				expectedHistogram(lastEnd+600, 3),
				expectedHistogram(lastEnd+700, 4),
			},
		},
		"histogram created sample duplicates previous sample": {
			input: []mimirpb.TimeSeries{
				{
					Histograms: []mimirpb.Histogram{
						simpleTestHistogram(lastEnd+100, 7),
					},
				},
				{
					Histograms: []mimirpb.Histogram{
						simpleTestHistogram(lastEnd+200, 8),
					},
					CreatedTimestamp: lastEnd + 100, // Duplicate the previous sample.
				},
			},
			expectSamples: []test.Sample{
				expectedHistogram(lastEnd+100, 7),
				expectedHistogram(lastEnd+200, 8),
			},
		},
	}

	logger := log.NewNopLogger()
	registry := prometheus.NewPedanticRegistry()
	tsdbBuilderMetrics := newTSDBBuilderMetrics(prometheus.NewPedanticRegistry())
	tsdbMetrics := mimir_tsdb.NewTSDBMetrics(registry, logger)
	builder := NewTSDBBuilder(partitionID, config, overrides, logger, tsdbBuilderMetrics, tsdbMetrics)
	t.Cleanup(func() {
		require.NoError(t, builder.Close())
	})

	// The start timestamp can be written per series by older distributors, per sample, or both.
	startTimestampModes := []struct {
		name      string
		perSeries bool
		perSample bool
	}{
		{name: "per-series", perSeries: true},
		{name: "per-sample", perSample: true},
		{name: "both", perSeries: true, perSample: true},
	}

	tcNumber := 0
	discarded := 0
	for name, tc := range testCases {
		users := tc.users
		if len(users) == 0 {
			users = []string{user1, user2, user3, user4}
		}
		for _, userID := range users {
			for _, mode := range startTimestampModes {
				tcName := fmt.Sprintf("number=%d tc=%s user=%s start_timestamp=%s", tcNumber, name, userID, mode.name)
				t.Run(tcName, func(t *testing.T) {
					metricName := fmt.Sprintf("test_%s_%d_%s", userID, tcNumber, strings.ReplaceAll(mode.name, "-", "_"))
					// Process the write requests.
					for _, input := range tc.input {
						ts := &mimirpb.TimeSeries{
							Labels:     mimirpb.FromLabelsToLabelAdapters(labels.FromStrings(model.MetricNameLabel, metricName)),
							Samples:    make([]mimirpb.Sample, len(input.Samples)),
							Histograms: make([]mimirpb.Histogram, len(input.Histograms)),
						}
						copy(ts.Samples, input.Samples)
						copy(ts.Histograms, input.Histograms)
						if mode.perSeries {
							ts.CreatedTimestamp = input.CreatedTimestamp
						}
						if mode.perSample {
							for i := range ts.Samples {
								if ts.Samples[i].StartTimestamp == 0 {
									ts.Samples[i].StartTimestamp = input.CreatedTimestamp
								}
							}
							for i := range ts.Histograms {
								if ts.Histograms[i].StartTimestamp == 0 {
									ts.Histograms[i].StartTimestamp = input.CreatedTimestamp
								}
							}
						}
						writeReq := mimirpb.WriteRequest{
							Timeseries: []mimirpb.PreallocTimeseries{
								{
									TimeSeries: ts,
								},
							},
						}

						ctx := user.InjectOrgID(t.Context(), userID)

						err := builder.PushToStorageAndReleaseRequest(ctx, &writeReq)
						require.NoError(t, err)
					}

					// Verify.
					db, err := builder.getOrCreateTSDB(tsdbTenant{partitionID: partitionID, tenantID: userID})
					require.NoError(t, err)

					querier, err := db.Querier(math.MinInt64, math.MaxInt64)
					require.NoError(t, err)
					ss := querier.Select(
						context.Background(), true, nil,
						labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, metricName),
					)

					require.True(t, ss.Next(), "DB has a series matching %s{}", metricName)
					series := ss.At()

					it := series.Iterator(nil)
					actual := []test.Sample{}
					for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
						switch typ {
						case chunkenc.ValFloat:
							ts, val := it.At()
							actual = append(actual, test.Sample{
								TS:  ts,
								Val: val,
							})
						case chunkenc.ValHistogram:
							ts, h := it.AtHistogram(nil)
							h.CounterResetHint = histogram.UnknownCounterReset // Don't care.
							actual = append(actual, test.Sample{
								TS:   ts,
								Hist: h,
							})
						case chunkenc.ValFloatHistogram:
							ts, fh := it.AtFloatHistogram(nil)
							fh.CounterResetHint = histogram.UnknownCounterReset // Don't care.
							actual = append(actual, test.Sample{
								TS:        ts,
								FloatHist: fh,
							})
						default:
							t.Fatalf("unexpected sample type %v", typ)
						}
					}
					require.NoError(t, it.Err())
					expectSamples := tc.expectSamples
					if !zeroSamplesIngested[userID] {
						expectSamples = withoutCreatedTimestampZeroSamples(tc.input, tc.expectSamples)
					}
					require.Equal(t, expectSamples, actual)
					discarded += tc.expectDiscarded
					expectMetrics := ""
					if discarded > 0 {
						expectMetrics = fmt.Sprintf(`# HELP cortex_blockbuilder_tsdb_process_samples_discarded_total The total number of samples that were discarded while processing records in one partition.
						# TYPE cortex_blockbuilder_tsdb_process_samples_discarded_total counter
						cortex_blockbuilder_tsdb_process_samples_discarded_total{partition="0"} %d
					`, discarded)
					}
					require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(expectMetrics), "cortex_blockbuilder_tsdb_process_samples_discarded_total"))
				})
			}
		}
		tcNumber++
	}
}

// TestTSDBBuilderChunkEncoding verifies that the block builder honors the
// per-tenant float_chunk_encoding and histogram_chunk_encoding limits when
// building blocks: "xor2" produces EncXOR2 float chunks and the default ("" or
// "xor") produces EncXOR; "histogram_st" produces EncHistogramST and
// EncFloatHistogramST histogram chunks and the default ("" or "histogram")
// produces EncHistogram and EncFloatHistogram.
// It also checks that created timestamps produce zero samples without storing start timestamps in float chunks,
// which would switch XOR2 to the costlier per-sample start timestamp encoding.
func TestTSDBBuilderChunkEncoding(t *testing.T) {
	const (
		partitionID = int32(0)
		userID      = "user1"
	)

	for _, tc := range []struct {
		name                      string
		floatEncoding             string
		histogramEncoding         string
		withCreatedTimestamp      bool
		perSampleStartTimestamp   bool // Send the created timestamp as the per-sample start timestamp.
		startTimestampStrategy    validation.StartTimestampStrategy
		expectedFloatEnc          chunkenc.Encoding
		expectedHistogramEnc      chunkenc.Encoding
		expectedFloatHistogramEnc chunkenc.Encoding
	}{
		{name: "defaults", expectedFloatEnc: chunkenc.EncXOR, expectedHistogramEnc: chunkenc.EncHistogram, expectedFloatHistogramEnc: chunkenc.EncFloatHistogram},
		{name: "xor", floatEncoding: "xor", expectedFloatEnc: chunkenc.EncXOR, expectedHistogramEnc: chunkenc.EncHistogram, expectedFloatHistogramEnc: chunkenc.EncFloatHistogram},
		{name: "xor2", floatEncoding: "xor2", expectedFloatEnc: chunkenc.EncXOR2, expectedHistogramEnc: chunkenc.EncHistogram, expectedFloatHistogramEnc: chunkenc.EncFloatHistogram},
		{name: "histogram", histogramEncoding: "histogram", expectedFloatEnc: chunkenc.EncXOR, expectedHistogramEnc: chunkenc.EncHistogram, expectedFloatHistogramEnc: chunkenc.EncFloatHistogram},
		{name: "histogram_st", histogramEncoding: "histogram_st", expectedFloatEnc: chunkenc.EncXOR, expectedHistogramEnc: chunkenc.EncHistogramST, expectedFloatHistogramEnc: chunkenc.EncFloatHistogramST},
		// The two limits are independent: both new encodings can be written side by side in one block.
		{name: "xor2 and histogram_st", floatEncoding: "xor2", histogramEncoding: "histogram_st", expectedFloatEnc: chunkenc.EncXOR2, expectedHistogramEnc: chunkenc.EncHistogramST, expectedFloatHistogramEnc: chunkenc.EncFloatHistogramST},
		{name: "xor with created timestamp", floatEncoding: "xor", withCreatedTimestamp: true, expectedFloatEnc: chunkenc.EncXOR, expectedHistogramEnc: chunkenc.EncHistogram, expectedFloatHistogramEnc: chunkenc.EncFloatHistogram},
		{name: "xor2 with created timestamp", floatEncoding: "xor2", withCreatedTimestamp: true, expectedFloatEnc: chunkenc.EncXOR2, expectedHistogramEnc: chunkenc.EncHistogram, expectedFloatHistogramEnc: chunkenc.EncFloatHistogram},
		{name: "xor2 and histogram_st with created timestamp", floatEncoding: "xor2", histogramEncoding: "histogram_st", withCreatedTimestamp: true, expectedFloatEnc: chunkenc.EncXOR2, expectedHistogramEnc: chunkenc.EncHistogramST, expectedFloatHistogramEnc: chunkenc.EncFloatHistogramST},
		{name: "xor2 and histogram_st with created timestamp and ignore strategy", floatEncoding: "xor2", histogramEncoding: "histogram_st", withCreatedTimestamp: true, startTimestampStrategy: validation.StartTimestampStrategyIgnore, expectedFloatEnc: chunkenc.EncXOR2, expectedHistogramEnc: chunkenc.EncHistogramST, expectedFloatHistogramEnc: chunkenc.EncFloatHistogramST},
		{name: "xor2 and histogram_st with created timestamp and store strategy", floatEncoding: "xor2", histogramEncoding: "histogram_st", withCreatedTimestamp: true, startTimestampStrategy: validation.StartTimestampStrategyStore, expectedFloatEnc: chunkenc.EncXOR2, expectedHistogramEnc: chunkenc.EncHistogramST, expectedFloatHistogramEnc: chunkenc.EncFloatHistogramST},
		{name: "xor2 and histogram_st with per-sample start timestamp", floatEncoding: "xor2", histogramEncoding: "histogram_st", withCreatedTimestamp: true, perSampleStartTimestamp: true, expectedFloatEnc: chunkenc.EncXOR2, expectedHistogramEnc: chunkenc.EncHistogramST, expectedFloatHistogramEnc: chunkenc.EncFloatHistogramST},
		{name: "xor2 and histogram_st with per-sample start timestamp and ignore strategy", floatEncoding: "xor2", histogramEncoding: "histogram_st", withCreatedTimestamp: true, perSampleStartTimestamp: true, startTimestampStrategy: validation.StartTimestampStrategyIgnore, expectedFloatEnc: chunkenc.EncXOR2, expectedHistogramEnc: chunkenc.EncHistogramST, expectedFloatHistogramEnc: chunkenc.EncFloatHistogramST},
		{name: "xor2 and histogram_st with per-sample start timestamp and store strategy", floatEncoding: "xor2", histogramEncoding: "histogram_st", withCreatedTimestamp: true, perSampleStartTimestamp: true, startTimestampStrategy: validation.StartTimestampStrategyStore, expectedFloatEnc: chunkenc.EncXOR2, expectedHistogramEnc: chunkenc.EncHistogramST, expectedFloatHistogramEnc: chunkenc.EncFloatHistogramST},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits := map[string]*validation.Limits{
				userID: {
					FloatChunkEncoding:               tc.floatEncoding,
					HistogramChunkEncoding:           tc.histogramEncoding,
					NativeHistogramsIngestionEnabled: true,
					StartTimestampStrategy:           tc.startTimestampStrategy,
				},
			}
			config, overrides := blockBuilderConfig(t, "kafka:9092", validation.NewMockTenantLimits(limits))

			logger := log.NewNopLogger()
			builder := NewTSDBBuilder(partitionID, config, overrides, logger, newTSDBBuilderMetrics(prometheus.NewPedanticRegistry()), mimir_tsdb.NewTSDBMetrics(prometheus.NewPedanticRegistry(), logger))
			t.Cleanup(func() { require.NoError(t, builder.Close()) })

			var (
				processingRange = time.Hour.Milliseconds()
				lastEnd         = 2 * processingRange
				ts              = lastEnd + (processingRange / 2)
				createdTs       = ts - 500
			)
			var (
				expectedSamples      []sample
				expectedHistogramSTs []int64
				expectedST           int64
			)
			if tc.withCreatedTimestamp {
				switch tc.startTimestampStrategy {
				case validation.StartTimestampStrategyZeroSample:
					expectedSamples = append(expectedSamples, sample{t: createdTs, v: 0})
					expectedHistogramSTs = append(expectedHistogramSTs, 0)
				case validation.StartTimestampStrategyStore:
					expectedST = createdTs
				}
			}
			ctx := user.InjectOrgID(t.Context(), userID)
			for i := 0; i < 5; i++ {
				sampleTS := ts + int64(i*1000)
				h := test.GenerateTestHistogram(i)
				cbh := test.GenerateTestCustomBucketsHistogram(i)
				for _, req := range []mimirpb.WriteRequest{
					createWriteRequest("", floatSample(sampleTS, float64(i)), nil),
					createWriteRequest("_int", nil, []mimirpb.Histogram{mimirpb.FromHistogramToHistogramProto(sampleTS, h)}),
					createWriteRequest("_int_custom", nil, []mimirpb.Histogram{mimirpb.FromHistogramToHistogramProto(sampleTS, cbh)}),
					createWriteRequest("_float", nil, []mimirpb.Histogram{mimirpb.FromFloatHistogramToHistogramProto(sampleTS, h.ToFloat(nil))}),
					createWriteRequest("_float_custom", nil, []mimirpb.Histogram{mimirpb.FromFloatHistogramToHistogramProto(sampleTS, cbh.ToFloat(nil))}),
				} {
					switch {
					case tc.perSampleStartTimestamp:
						for i := range req.Timeseries[0].Samples {
							req.Timeseries[0].Samples[i].StartTimestamp = createdTs
						}
						for i := range req.Timeseries[0].Histograms {
							req.Timeseries[0].Histograms[i].StartTimestamp = createdTs
						}
					case tc.withCreatedTimestamp:
						req.Timeseries[0].CreatedTimestamp = createdTs
					}
					require.NoError(t, builder.PushToStorageAndReleaseRequest(ctx, &req))
				}
				expectedSamples = append(expectedSamples, sample{st: expectedST, t: sampleTS, v: float64(i)})
				expectedHistogramSTs = append(expectedHistogramSTs, expectedST)
			}

			shipperDir := t.TempDir()
			_, err := builder.CompactAndUpload(ctx, mockUploaderFunc(t, shipperDir))
			require.NoError(t, err)

			db, err := tsdb.Open(shipperDir, promslog.NewNopLogger(), nil, nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			require.NotEmpty(t, db.Blocks())

			expected := map[string]chunkenc.Encoding{
				"float":                  tc.expectedFloatEnc,
				"histogram_int":          tc.expectedHistogramEnc,
				"histogram_int_custom":   tc.expectedHistogramEnc,
				"histogram_float":        tc.expectedFloatHistogramEnc,
				"histogram_float_custom": tc.expectedFloatHistogramEnc,
			}
			encs, samples, histogramSTs := blockChunks(t, db)
			require.Len(t, encs, len(expected))
			for series, expectedEnc := range expected {
				require.NotEmpty(t, encs[series], "series %s", series)
				for _, e := range encs[series] {
					require.Equal(t, expectedEnc, e, "series %s", series)
				}
				if series != "float" {
					require.Equal(t, expectedHistogramSTs, histogramSTs[series], "series %s", series)
				}
			}
			require.Equal(t, expectedSamples, samples)
		})
	}
}

type sample struct {
	st, t int64
	v     float64
}

// blockChunks returns chunk encodings by series, decoded float samples, and the start timestamps of histogram samples
// by series.
func blockChunks(t *testing.T, db *tsdb.DB) (map[string][]chunkenc.Encoding, []sample, map[string][]int64) {
	t.Helper()
	q, err := db.ChunkQuerier(math.MinInt64, math.MaxInt64)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, q.Close()) })

	ss := q.Select(context.Background(), true, nil, labels.MustNewMatcher(labels.MatchRegexp, "foo", ".*"))
	encs := map[string][]chunkenc.Encoding{}
	histogramSTs := map[string][]int64{}
	var samples []sample
	for ss.Next() {
		series := ss.At().Labels().Get("foo")
		it := ss.At().Iterator(nil)
		for it.Next() {
			chk := it.At().Chunk
			encs[series] = append(encs[series], chk.Encoding())
			sit := chk.Iterator(nil)
			for typ := sit.Next(); typ != chunkenc.ValNone; typ = sit.Next() {
				if typ != chunkenc.ValFloat {
					histogramSTs[series] = append(histogramSTs[series], sit.AtST())
					continue
				}
				ts, v := sit.At()
				samples = append(samples, sample{st: sit.AtST(), t: ts, v: v})
			}
			require.NoError(t, sit.Err())
		}
		require.NoError(t, it.Err())
	}
	require.NoError(t, ss.Err())
	return encs, samples, histogramSTs
}

// withoutCreatedTimestampZeroSamples returns the expected samples without the zero samples appended for the start
// timestamps of the input samples. A start timestamp that coincides with an input sample doesn't append a zero sample.
func withoutCreatedTimestampZeroSamples(input []mimirpb.TimeSeries, expected []test.Sample) []test.Sample {
	inputTimestamps := map[int64]struct{}{}
	for _, ts := range input {
		for _, s := range ts.Samples {
			inputTimestamps[s.TimestampMs] = struct{}{}
		}
		for _, h := range ts.Histograms {
			inputTimestamps[h.Timestamp] = struct{}{}
		}
	}
	zeroSampleTimestamps := map[int64]struct{}{}
	addZeroSampleTimestamp := func(startTimestamp int64) {
		if _, ok := inputTimestamps[startTimestamp]; !ok && startTimestamp > 0 {
			zeroSampleTimestamps[startTimestamp] = struct{}{}
		}
	}
	for _, ts := range input {
		for _, s := range ts.Samples {
			addZeroSampleTimestamp(mimirpb.StartTimestamp(s.StartTimestamp, ts.CreatedTimestamp))
		}
		for _, h := range ts.Histograms {
			addZeroSampleTimestamp(mimirpb.StartTimestamp(h.StartTimestamp, ts.CreatedTimestamp))
		}
	}
	result := make([]test.Sample, 0, len(expected))
	for _, s := range expected {
		if _, ok := zeroSampleTimestamps[s.TS]; !ok {
			result = append(result, s)
		}
	}
	return result
}

// TestBuilderCreatedTimestampCustomBucketsHistogram covers the start timestamp zero sample for
// custom buckets (NHCB) histograms, whose CustomValues have to survive onto the zero sample as
// well. TestBuilderCreatedTimestamp only exercises exponential histograms.
func TestBuilderCreatedTimestampCustomBucketsHistogram(t *testing.T) {
	const (
		userID      = "user_nhcb"
		partitionID = int32(0)
	)

	limits := map[string]*validation.Limits{
		userID: {
			NativeHistogramsIngestionEnabled:         true,
			OTelCreatedTimestampZeroIngestionEnabled: true,
			OutOfOrderTimeWindow:                     model.Duration(time.Hour),
		},
	}
	config, overrides := blockBuilderConfig(t, "kafka:9092", validation.NewMockTenantLimits(limits))

	logger := log.NewNopLogger()
	registry := prometheus.NewPedanticRegistry()
	builder := NewTSDBBuilder(partitionID, config, overrides, logger, newTSDBBuilderMetrics(registry), mimir_tsdb.NewTSDBMetrics(registry, logger))
	t.Cleanup(func() { require.NoError(t, builder.Close()) })

	var (
		customValues = []float64{1, 2, 5}
		sampleTS     = int64(200000)
		createdTS    = sampleTS - 100
		metricName   = "test_nhcb"
	)

	req := mimirpb.WriteRequest{
		Timeseries: []mimirpb.PreallocTimeseries{{
			TimeSeries: &mimirpb.TimeSeries{
				Labels: mimirpb.FromLabelsToLabelAdapters(labels.FromStrings(model.MetricNameLabel, metricName)),
				Histograms: []mimirpb.Histogram{{
					Schema:         histogram.CustomBucketsSchema,
					CustomValues:   customValues,
					Count:          &mimirpb.Histogram_CountInt{CountInt: 3},
					Sum:            6,
					PositiveSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 3}},
					PositiveDeltas: []int64{1, 0, 0},
					Timestamp:      sampleTS,
				}},
				CreatedTimestamp: createdTS,
			},
		}},
	}
	require.NoError(t, builder.PushToStorageAndReleaseRequest(user.InjectOrgID(t.Context(), userID), &req))

	db, err := builder.getOrCreateTSDB(tsdbTenant{partitionID: partitionID, tenantID: userID})
	require.NoError(t, err)
	q, err := db.Querier(math.MinInt64, math.MaxInt64)
	require.NoError(t, err)
	ss := q.Select(context.Background(), true, nil,
		labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, metricName))
	require.True(t, ss.Next(), "DB has a series matching %s{}", metricName)

	it := ss.At().Iterator(nil)
	require.Equal(t, chunkenc.ValHistogram, it.Next())
	gotTS, zero := it.AtHistogram(nil)

	require.Equal(t, createdTS, gotTS, "first sample should be the injected zero sample")
	require.Zero(t, zero.Count, "injected sample should have a zero count")
	require.Equal(t, histogram.CustomBucketsSchema, zero.Schema)
	require.Equal(t, customValues, zero.CustomValues)

	require.Equal(t, chunkenc.ValHistogram, it.Next())
	gotTS, real := it.AtHistogram(nil)
	require.Equal(t, sampleTS, gotTS)
	require.Equal(t, histogram.CustomBucketsSchema, real.Schema)
	require.Equal(t, customValues, real.CustomValues)

	require.Equal(t, chunkenc.ValNone, it.Next())
	require.NoError(t, it.Err())
}

// TestTSDBBuilder_BlockReloadInterval protects the per-tenant TSDB from reloading blocks and m-mapping head chunks
// every second. Some TSDB versions, such as those vendored by Mimir 3.1 and 3.2, raise an unset BlockReloadInterval
// to its 1s minimum instead of the 1m default, which multiplies the CPU spent in its background loop by 60 for every
// tenant in a job.
func TestTSDBBuilder_BlockReloadInterval(t *testing.T) {
	// The fake clock lets the TSDB background loop run for a full minute without the test waiting for it.
	synctest.Test(t, func(t *testing.T) {
		const userID = "user1"

		config, overrides := blockBuilderConfig(t, "kafka:9092", nil)
		logger := log.NewNopLogger()
		reg := prometheus.NewPedanticRegistry()
		builder := NewTSDBBuilder(0, config, overrides, logger, newTSDBBuilderMetrics(prometheus.NewPedanticRegistry()), mimir_tsdb.NewTSDBMetrics(reg, logger))
		// Close inside the bubble, so the TSDB background loop exits before synctest.Test returns.
		t.Cleanup(func() { require.NoError(t, builder.Close()) })

		// The first push for a tenant opens its TSDB.
		req := createWriteRequest("", floatSample(time.Now().UnixMilli(), 1), nil)
		require.NoError(t, builder.PushToStorageAndReleaseRequest(user.InjectOrgID(t.Context(), userID), &req))

		reloads := func() float64 {
			metrics, err := dskit_metrics.NewMetricFamilyMapFromGatherer(reg)
			require.NoError(t, err)
			return metrics.SumCounters("tsdb_reloads_total")
		}
		// Opening the TSDB reloads its blocks, so only count reloads after that.
		initial := reloads()

		time.Sleep(time.Minute - time.Second)
		synctest.Wait()
		require.Equal(t, initial, reloads(), "blocks must not be reloaded before a minute has passed")

		// Make sure the test observes the background loop's reloads, so that the assertion above can't pass vacuously.
		time.Sleep(time.Second)
		synctest.Wait()
		require.Equal(t, initial+1, reloads(), "blocks must be reloaded once a minute has passed")
	})
}

func TestTSDBBuilder_InvalidNativeHistogramsDiscarded(t *testing.T) {
	const userID = "user1"
	const partitionID = int32(0)

	limits := map[string]*validation.Limits{
		userID: {
			NativeHistogramsIngestionEnabled: true,
		},
	}
	config, overrides := blockBuilderConfig(t, "kafka:9092", validation.NewMockTenantLimits(limits))

	logger := log.NewNopLogger()
	registry := prometheus.NewPedanticRegistry()
	bbMetricsReg := prometheus.NewPedanticRegistry()
	tsdbBuilderMetrics := newTSDBBuilderMetrics(bbMetricsReg)
	tsdbMetrics := mimir_tsdb.NewTSDBMetrics(registry, logger)
	builder := NewTSDBBuilder(partitionID, config, overrides, logger, tsdbBuilderMetrics, tsdbMetrics)
	t.Cleanup(func() {
		require.NoError(t, builder.Close())
	})

	ts := time.Now().UnixMilli()
	invalidHistograms := []mimirpb.Histogram{
		// Negative float count.
		{
			Timestamp: ts,
			Schema:    0,
			Count:     &mimirpb.Histogram_CountFloat{CountFloat: -1},
		},
		// NHCB with non-zero zero count.
		{
			Timestamp: ts,
			Schema:    mimirpb.NativeHistogramsWithCustomBucketsSchema,
			Count:     &mimirpb.Histogram_CountInt{CountInt: 1},
			ZeroCount: &mimirpb.Histogram_ZeroCountInt{ZeroCountInt: 1},
		},
		// NHCB with non-zero zero threshold.
		{
			Timestamp:     ts,
			Schema:        mimirpb.NativeHistogramsWithCustomBucketsSchema,
			ZeroThreshold: 0.001,
		},
		// NHCB with negative spans.
		{
			Timestamp:     ts,
			Schema:        mimirpb.NativeHistogramsWithCustomBucketsSchema,
			NegativeSpans: []mimirpb.BucketSpan{{Offset: 0, Length: 1}},
		},
		// NHCB with negative buckets.
		{
			Timestamp:      ts,
			Schema:         mimirpb.NativeHistogramsWithCustomBucketsSchema,
			NegativeDeltas: []int64{1},
		},
		// NHCB with NaN custom bound.
		{
			Timestamp:    ts,
			Schema:       mimirpb.NativeHistogramsWithCustomBucketsSchema,
			CustomValues: []float64{math.NaN()},
		},
		// Exponential schema with custom bounds.
		{
			Timestamp:    ts,
			Schema:       0,
			CustomValues: []float64{1.0},
		},
		// Span index out of int32 range.
		{
			Timestamp:      ts,
			Schema:         0,
			Count:          &mimirpb.Histogram_CountInt{CountInt: 1},
			PositiveSpans:  []mimirpb.BucketSpan{{Offset: math.MinInt32, Length: 1}},
			PositiveDeltas: []int64{1},
		},
	}

	ctx := user.InjectOrgID(t.Context(), userID)
	req := mimirpb.WriteRequest{
		Timeseries: []mimirpb.PreallocTimeseries{
			{
				TimeSeries: &mimirpb.TimeSeries{
					Labels:     []mimirpb.LabelAdapter{{Name: model.MetricNameLabel, Value: "bad_hist"}},
					Histograms: invalidHistograms,
				},
			},
			{
				TimeSeries: &mimirpb.TimeSeries{
					Labels:  []mimirpb.LabelAdapter{{Name: model.MetricNameLabel, Value: "good_float"}},
					Samples: floatSample(ts, 42),
				},
			},
		},
	}

	require.NoError(t, builder.PushToStorageAndReleaseRequest(ctx, &req))

	// Valid sample in the same request must still be ingested, while all invalid histograms are discarded.
	db, err := builder.getOrCreateTSDB(tsdbTenant{partitionID: partitionID, tenantID: userID})
	require.NoError(t, err)
	require.Equal(t, uint64(1), db.Head().NumSeries())

	require.Equal(t, float64(len(invalidHistograms)), testutil.ToFloat64(tsdbBuilderMetrics.processSamplesDiscarded.WithLabelValues("0")))
}
