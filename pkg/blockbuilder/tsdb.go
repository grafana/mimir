// SPDX-License-Identifier: AGPL-3.0-only

package blockbuilder

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/multierror"
	dskittenant "github.com/grafana/dskit/tenant"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"go.uber.org/atomic"
	"golang.org/x/sync/errgroup"

	"github.com/grafana/mimir/pkg/mimirpb"
	mimir_storage "github.com/grafana/mimir/pkg/storage"
	"github.com/grafana/mimir/pkg/storage/indexheader"
	mimir_tsdb "github.com/grafana/mimir/pkg/storage/tsdb"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
	"github.com/grafana/mimir/pkg/util/globalerror"
	util_log "github.com/grafana/mimir/pkg/util/log"
	"github.com/grafana/mimir/pkg/util/validation"
)

type TSDBBuilder struct {
	partitionID int32
	// Map of a tenant in a partition to its TSDB.
	tsdbsMu sync.RWMutex
	tsdbs   map[tsdbTenant]*userTSDB

	cfg    Config
	limits *validation.Overrides

	logger             log.Logger
	tsdbBuilderMetrics tsdbBuilderMetrics
	tsdbMetrics        *mimir_tsdb.TSDBMetrics

	// verifyBlock verifies the integrity of a block before upload. Overridable in tests.
	verifyBlock func(ctx context.Context, logger log.Logger, blockDir string, minTime, maxTime int64, checkChunks bool) error

	// Number of series in memory across all tenants.
	seriesCount atomic.Int64
}

// We use this only to identify the soft errors.
var softErrProcessor = mimir_storage.NewSoftAppendErrorProcessor(
	func() {}, func(int64, []mimirpb.LabelAdapter) {}, func(int64, []mimirpb.LabelAdapter) {},
	func(int64, []mimirpb.LabelAdapter) {}, func(int64, []mimirpb.LabelAdapter) {}, func(string, int64, []mimirpb.LabelAdapter) {},
	func([]mimirpb.LabelAdapter) {}, func([]mimirpb.LabelAdapter) {},
	func(err error, _ int64, _ []mimirpb.LabelAdapter) bool {
		_, ok := globalerror.MapNativeHistogramErr(err)
		return ok
	},
	func([]mimirpb.LabelAdapter) {},
)

type tsdbTenant struct {
	partitionID int32
	tenantID    string
}

func NewTSDBBuilder(
	partitionID int32,
	cfg Config,
	limits *validation.Overrides,
	logger log.Logger,
	tsdbBuilderMetrics tsdbBuilderMetrics,
	tsdbMetrics *mimir_tsdb.TSDBMetrics,
) *TSDBBuilder {
	return &TSDBBuilder{
		partitionID:        partitionID,
		tsdbs:              make(map[tsdbTenant]*userTSDB),
		cfg:                cfg,
		limits:             limits,
		logger:             logger,
		tsdbBuilderMetrics: tsdbBuilderMetrics,
		tsdbMetrics:        tsdbMetrics,
		verifyBlock:        block.VerifyBlock,
	}
}

// PushToStorageAndReleaseRequest implements ingest.Pusher.
// It puts the samples in the TSDB. Some parts taken from (*Ingester).pushSamplesToAppender.
func (b *TSDBBuilder) PushToStorageAndReleaseRequest(ctx context.Context, req *mimirpb.WriteRequest) error {
	defer req.FreeBuffer()
	defer mimirpb.ReuseSlice(req.Timeseries)

	tenantID, err := dskittenant.TenantID(ctx)
	if err != nil {
		return fmt.Errorf("extract tenant id: %w", err)
	}

	if len(req.Timeseries) == 0 {
		return nil
	}

	tenant := tsdbTenant{
		partitionID: b.partitionID,
		tenantID:    tenantID,
	}
	db, err := b.getOrCreateTSDB(tenant)
	if err != nil {
		return fmt.Errorf("get tsdb for tenant %s: %w", tenantID, err)
	}

	app := db.AppenderV2(ctx).(extendedAppender)
	defer func() {
		if err != nil {
			if e := app.Rollback(); e != nil && !errors.Is(e, tsdb.ErrAppenderClosed) {
				level.Warn(b.logger).Log("msg", "failed to rollback appender on error", "tenant", tenantID, "err", e)
			}
			// Always wrap the returned error with tenant.
			err = fmt.Errorf("failed to process record for tenant %s: %w", tenantID, err)
		}
	}()

	nativeHistogramsIngestionEnabled := b.limits.NativeHistogramsIngestionEnabled(tenantID)
	startTimestampStrategy := b.limits.StartTimestampStrategy(tenantID)

	var (
		labelsBuilder   labels.ScratchBuilder
		nonCopiedLabels labels.Labels

		discardedSamples = 0
	)

	appOptions := storage.AppendV2Options{}
	// Zero samples for created timestamps must never go into the out-of-order head.
	zeroSampleOptions := storage.AppendV2Options{RejectOutOfOrder: true}

	for _, ts := range req.Timeseries {
		mimirpb.FromLabelAdaptersOverwriteLabels(&labelsBuilder, ts.Labels, &nonCopiedLabels)
		hash := nonCopiedLabels.Hash()
		// Look up a reference for this series. The hash passed should be the output of Labels.Hash()
		// and NOT the stable hashing because that's what TSDB expects. We don't need stable hashing in block builder.
		ref, copiedLabels := app.GetRef(nonCopiedLabels, hash)

		// A zero sample is only appended if its start timestamp is after all previous samples of the series in
		// this request, otherwise it would duplicate the zero sample of a repeated start timestamp, or conflict
		// with a previous sample.
		// TODO(krajorama): Series mixing float and histogram samples are intentionally not handled, because they
		// are not compliant with the Remote Write 2.0 specification. We are considering rejecting such input.
		// See https://github.com/grafana/mimir/pull/17777.
		var highestPreviousTimestamp int64

		for _, s := range ts.Samples {
			startTimestamp := mimirpb.StartTimestamp(s.StartTimestamp, ts.CreatedTimestamp)
			if startTimestampStrategy == validation.StartTimestampStrategyZeroSample && startTimestamp > highestPreviousTimestamp && startTimestamp < s.TimestampMs {
				if ref != 0 {
					// If the cached reference exists, we try to use it.
					_, err = app.Append(ref, copiedLabels, 0, startTimestamp, 0, nil, nil, zeroSampleOptions)
				} else {
					// Copy the label set because TSDB may retain it.
					copiedLabels = mimirpb.CopyLabels(nonCopiedLabels)
					ref, err = app.Append(0, copiedLabels, 0, startTimestamp, 0, nil, nil, zeroSampleOptions)
				}
				if err != nil && !errors.Is(err, storage.ErrDuplicateSampleForTimestamp) && !errors.Is(err, storage.ErrOutOfOrderSample) {
					// According to OTel spec: https://opentelemetry.io/docs/specs/otel/metrics/data-model/#cumulative-streams-handling-unknown-start-time
					// if the start time is unknown, then it should equal to the timestamp of the first sample,
					// which will mean a created timestamp equal to the timestamp of the first sample for later
					// samples. Thus we ignore if zero sample would cause duplicate.
					// We also ignore out of order sample as created timestamp is out of order most of the time,
					// except when written before the first sample.
					level.Warn(b.logger).Log("msg", "failed to store zero float sample for created timestamp", "tenant", tenantID, "err", err)
					discardedSamples++
				}
			}
			highestPreviousTimestamp = max(highestPreviousTimestamp, s.TimestampMs)
			if startTimestampStrategy != validation.StartTimestampStrategyStore {
				startTimestamp = 0
			}

			if ref != 0 {
				// If the cached reference exists, we try to use it.
				if _, err = app.Append(ref, copiedLabels, startTimestamp, s.TimestampMs, s.Value, nil, nil, appOptions); err == nil {
					continue
				}
			} else {
				// Copy the label set because TSDB may retain it.
				copiedLabels = mimirpb.CopyLabels(nonCopiedLabels)
				// Retain the reference in case there are multiple samples for the series.
				if ref, err = app.Append(0, copiedLabels, startTimestamp, s.TimestampMs, s.Value, nil, nil, appOptions); err == nil {
					continue
				}
			}

			if err != nil {
				// Only abort the processing on a terminal error.
				if !softErrProcessor.ProcessErr(err, 0, nil) && !errors.Is(err, errMaxInMemorySeriesReached) {
					return err
				}
				discardedSamples++
			}
		}

		if !nativeHistogramsIngestionEnabled {
			continue
		}

		for _, h := range ts.Histograms {
			var (
				ih *histogram.Histogram
				fh *histogram.FloatHistogram
			)

			if h.IsFloatHistogram() {
				fh = mimirpb.FromFloatHistogramProtoToFloatHistogram(&h)
			} else {
				ih = mimirpb.FromHistogramProtoToHistogram(&h)
			}

			startTimestamp := mimirpb.StartTimestamp(h.StartTimestamp, ts.CreatedTimestamp)
			if startTimestampStrategy == validation.StartTimestampStrategyZeroSample && startTimestamp > highestPreviousTimestamp && startTimestamp < h.Timestamp {
				zih, zfh := mimir_tsdb.ZeroHistogramFor(ih, fh)
				if ref != 0 {
					_, err = app.Append(ref, copiedLabels, 0, startTimestamp, 0, zih, zfh, zeroSampleOptions)
				} else {
					// Copy the label set because both TSDB and the active series tracker may retain it.
					copiedLabels = mimirpb.CopyLabels(nonCopiedLabels)
					ref, err = app.Append(0, copiedLabels, 0, startTimestamp, 0, zih, zfh, zeroSampleOptions)
				}
				if err != nil && !errors.Is(err, storage.ErrDuplicateSampleForTimestamp) && !errors.Is(err, storage.ErrOutOfOrderSample) {
					// According to OTel spec: https://opentelemetry.io/docs/specs/otel/metrics/data-model/#cumulative-streams-handling-unknown-start-time
					// if the start time is unknown, then it should equal to the timestamp of the first sample,
					// which will mean a created timestamp equal to the timestamp of the first sample for later
					// samples. Thus we ignore if zero sample would cause duplicate.
					// We also ignore out of order sample as created timestamp is out of order most of the time,
					// except when written before the first sample.
					level.Warn(b.logger).Log("msg", "failed to store zero histogram sample for created timestamp", "tenant", tenantID, "err", err)
					discardedSamples++
				}
			}
			highestPreviousTimestamp = max(highestPreviousTimestamp, h.Timestamp)
			if startTimestampStrategy != validation.StartTimestampStrategyStore {
				startTimestamp = 0
			}

			if ref != 0 {
				// If the cached reference exists, we try to use it.
				if _, err = app.Append(ref, copiedLabels, startTimestamp, h.Timestamp, 0, ih, fh, appOptions); err == nil {
					continue
				}
			} else {
				// Copy the label set because both TSDB and the active series tracker may retain it.
				copiedLabels = mimirpb.CopyLabels(nonCopiedLabels)
				// Retain the reference in case there are multiple samples for the series.
				if ref, err = app.Append(0, copiedLabels, startTimestamp, h.Timestamp, 0, ih, fh, appOptions); err == nil {
					continue
				}
			}

			if err != nil {
				// Only abort the processing on a terminal error.
				if !softErrProcessor.ProcessErr(err, 0, nil) && !errors.Is(err, errMaxInMemorySeriesReached) {
					return err
				}
				discardedSamples++
			}
		}

		// Exemplars and metadata are not persisted in the block. So we skip them.
	}

	if discardedSamples > 0 {
		partitionStr := fmt.Sprintf("%d", tenant.partitionID)
		b.tsdbBuilderMetrics.processSamplesDiscarded.WithLabelValues(partitionStr).Add(float64(discardedSamples))
	}

	return app.Commit()
}

func (b *TSDBBuilder) getOrCreateTSDB(tenant tsdbTenant) (*userTSDB, error) {
	b.tsdbsMu.RLock()
	db := b.tsdbs[tenant]
	b.tsdbsMu.RUnlock()
	if db != nil {
		return db, nil
	}

	b.tsdbsMu.Lock()
	defer b.tsdbsMu.Unlock()

	// Check again for DB in the event it was created in-between locks
	var ok bool
	db, ok = b.tsdbs[tenant]
	if ok {
		return db, nil
	}

	db, err := b.newTSDB(tenant)
	if err != nil {
		return nil, err
	}

	b.tsdbs[tenant] = db

	return db, nil
}

func (b *TSDBBuilder) newTSDB(tenant tsdbTenant) (*userTSDB, error) {
	tsdbPromReg := prometheus.NewRegistry()

	udir := filepath.Join(b.cfg.DataDir, strconv.Itoa(int(tenant.partitionID)), tenant.tenantID)
	// Remove any previous TSDB dir. We don't need it.
	if err := os.RemoveAll(udir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(udir, os.ModePerm); err != nil {
		return nil, err
	}

	userID := tenant.tenantID
	userLogger := util_log.WithUserID(userID, b.logger)

	blockRanges := b.cfg.BlocksStorage.TSDB.BlockRanges.ToMilliseconds()

	udb := &userTSDB{
		cfg:    &b.cfg,
		userID: userID,

		// Passed by reference because it counts across all tenants.
		instanceSeriesCount: &b.seriesCount,
	}

	// Until we have a better way to enforce the same limits between ingesters and block builders,
	// as a stop gap, we apply limits when they are under a given value. Reason is that when a tenant
	// has higher limits, the higher usage and increase is expected and capacity is planned accordingly
	// and the tenant is generally more careful. It is the smaller tenants that can create problem
	// if they suddenly send millions of series when they are supposed to be limited to a few thousand.
	userLimit := b.limits.MaxGlobalSeriesPerUser(userID)
	if userLimit <= b.cfg.ApplyMaxGlobalSeriesPerUserBelow {
		udb.maxGlobalSeriesLimit = userLimit
	}

	db, err := tsdb.Open(udir, util_log.SlogFromGoKit(userLogger), tsdbPromReg, &tsdb.Options{
		RetentionDuration:           0,
		MinBlockDuration:            blockRanges[0],
		MaxBlockDuration:            blockRanges[0],
		BlockReloadInterval:         time.Minute, // Set explicitly, since some TSDB versions raise an unset interval to 1s instead of defaulting to 1m.
		NoLockfile:                  true,
		StripeSize:                  b.cfg.BlocksStorage.TSDB.StripeSize,
		HeadChunksWriteBufferSize:   b.cfg.BlocksStorage.TSDB.HeadChunksWriteBufferSize,
		HeadChunksWriteQueueSize:    b.cfg.BlocksStorage.TSDB.HeadChunksWriteQueueSize,
		WALSegmentSize:              -1,                                                                             // No WAL
		BlocksToDelete:              func([]*tsdb.Block) map[ulid.ULID]struct{} { return map[ulid.ULID]struct{}{} }, // Always noop
		IsolationDisabled:           true,
		EnableOverlappingCompaction: false,                                                // Always false since Mimir only uploads lvl 1 compacted blocks
		OutOfOrderTimeWindow:        b.limits.OutOfOrderTimeWindow(userID).Milliseconds(), // The unit must be same as our timestamps.
		FloatChunkEncoding:          b.limits.FloatChunkEncoding(userID),                  // Evaluated once at creation; no dynamic reload unlike the ingester.
		EnableHistogramSTEncoding:   b.limits.HistogramSTEncodingEnabled(userID),
		// TODO: This constraint should be enforced further up
		EnableSTStorage:                      b.limits.StartTimestampStrategy(userID) == validation.StartTimestampStrategyStore && b.limits.FloatChunkEncoding(userID) == chunkenc.EncXOR2, // XOR chunks can't store start timestamps, and TSDB rejects the combination.
		OutOfOrderCapMax:                     int64(b.cfg.BlocksStorage.TSDB.OutOfOrderCapacityMax),
		EnableBiggerOOOBlockForOldSamples:    b.cfg.BlocksStorage.TSDB.BiggerOutOfOrderBlocksForOldSamples,
		SecondaryHashFunction:                nil, // TODO(codesome): May needed when applying limits. Used to determine the owned series by an ingesters
		SeriesLifecycleCallback:              udb,
		HeadPostingsForMatchersCacheMetrics:  tsdb.NewPostingsForMatchersCacheMetrics(nil), // No need for these metrics; no one queries tsdb through block-builder
		BlockPostingsForMatchersCacheMetrics: tsdb.NewPostingsForMatchersCacheMetrics(nil), // No need for these metrics; no one queries tsdb through block-builder
		PostingsClonerFactory:                tsdb.DefaultPostingsClonerFactory{},
	}, nil)
	if err != nil {
		return nil, err
	}

	db.DisableCompactions() // we compact on our own schedule

	udb.DB = db

	b.tsdbMetrics.SetRegistryForTenant(userID, tsdbPromReg)

	return udb, nil
}

func (b *TSDBBuilder) NotifyPreCommit(_ context.Context) error {
	return nil
}

func (b *TSDBBuilder) CompactToReduceInMemorySeries(ctx context.Context) error {
	if b.cfg.BlocksStorage.TSDB.EarlyHeadCompactionMinInMemorySeries <= 0 {
		return nil
	}

	// No need to prematurely compact TSDB heads if total number of in-memory series is below a critical threshold.
	totalSeries := b.seriesCount.Load()
	earlyCompactionThreshold := b.cfg.BlocksStorage.TSDB.EarlyHeadCompactionMinInMemorySeries
	if totalSeries < earlyCompactionThreshold {
		return nil
	}

	b.tsdbsMu.Lock()
	defer b.tsdbsMu.Unlock()

	level.Warn(b.logger).Log(
		"msg", "number of in-memory series is higher than configured early head compaction threshold",
		"num_tsdb", len(b.tsdbs),
		"total_in_memory_series", totalSeries,
		"early_compaction_threshold", earlyCompactionThreshold,
	)

	if len(b.tsdbs) == 0 {
		return nil
	}

	// Sort tenants by series count descending to compact the largest ones first.
	ests := make([]seriesReductionEstimation, 0, len(b.tsdbs))
	for tenant, db := range b.tsdbs {
		numSeries := db.Head().NumSeries()
		if numSeries == 0 {
			continue
		}
		ests = append(ests, seriesReductionEstimation{
			tenant:     tenant,
			estimation: numSeries,
		})
	}
	slices.SortFunc(ests, func(a, b seriesReductionEstimation) int {
		return cmp.Compare(b.estimation, a.estimation)
	})

	blockRange := b.cfg.BlocksStorage.TSDB.BlockRanges[0].Milliseconds()
	for _, est := range ests {
		if err := ctx.Err(); err != nil {
			return err
		}

		totalSeries := b.seriesCount.Load()
		if totalSeries < earlyCompactionThreshold {
			break
		}

		db := b.tsdbs[est.tenant]

		maxTime := max(db.Head().MaxTime(), db.Head().MaxOOOTime())
		if maxTime == math.MinInt64 {
			continue
		}

		b.tsdbBuilderMetrics.earlyCompactionsTriggered.WithLabelValues(strconv.Itoa(int(est.tenant.partitionID))).Inc()

		// Compact up to maxTime; memory truncation will force GC.
		if err := db.compactBlocks(ctx, blockRange, maxTime, true); err != nil {
			return fmt.Errorf("early head compaction: partition %d, user %s: %w", est.tenant.partitionID, est.tenant.tenantID, err)
		}

		level.Info(b.logger).Log(
			"msg", "early head compaction completed",
			"partition", est.tenant.partitionID,
			"user", est.tenant.tenantID,
			"before_in_memory_series", est.estimation,
			"after_in_memory_series", db.Head().NumSeries(),
		)
	}

	return nil
}

type seriesReductionEstimation struct {
	tenant     tsdbTenant
	estimation uint64
}

// Function to upload the blocks.
type blockUploader func(_ context.Context, tenantID, dbDir string, metas []tsdb.BlockMeta) error

// CompactAndUpload compacts the blocks of all the TSDBs and uploads them.
// uploadBlocks is a function that uploads the blocks to the required storage.
// All the DBs are closed and directories cleared irrespective of success or failure of this function.
func (b *TSDBBuilder) CompactAndUpload(ctx context.Context, uploadBlocks blockUploader) (metas []tsdb.BlockMeta, err error) {
	var (
		closedDBsMu, metasMu sync.Mutex

		closedDBs = make(map[*userTSDB]bool)
	)

	b.tsdbsMu.Lock()
	defer func() {
		var merr multierror.MultiError
		merr.Add(err)
		// If some TSDB was not compacted or uploaded, it will be re-tried in the next cycle, so we always remove it here.
		for tenant, db := range b.tsdbs {
			if !closedDBs[db] {
				merr.Add(db.Close())
			}
			merr.Add(os.RemoveAll(db.Dir()))

			// Remove all registered per-tenant TSDB metrics. Their local DBs are wiped out from the block-builder no-matter what.
			b.tsdbMetrics.ForceRemoveRegistryForTenant(tenant.tenantID)
		}

		// Clear the map so that it can be released from the memory. Not setting to nil in case we want to reuse the TSDBBuilder.
		clear(b.tsdbs)
		b.tsdbsMu.Unlock()

		err = merr.Err()
	}()

	level.Info(b.logger).Log("msg", "compacting and uploading blocks", "num_tsdb", len(b.tsdbs))

	if len(b.tsdbs) == 0 {
		return nil, nil
	}

	blockRange := b.cfg.BlocksStorage.TSDB.BlockRanges[0].Milliseconds()

	eg, ctx := errgroup.WithContext(ctx)
	if b.cfg.BlocksStorage.TSDB.ShipConcurrency > 0 {
		eg.SetLimit(b.cfg.BlocksStorage.TSDB.ShipConcurrency)
	}
	for tenant, db := range b.tsdbs {
		eg.Go(func() (err error) {
			partitionStr := strconv.Itoa(int(tenant.partitionID))
			defer func(t time.Time) {
				if errors.Is(err, context.Canceled) {
					// Don't track any metrics if context was cancelled. Otherwise, it might be misleading.
					return
				}
				if err != nil {
					b.tsdbBuilderMetrics.compactAndUploadFailed.WithLabelValues(partitionStr).Inc()
					return
				}
				b.tsdbBuilderMetrics.compactAndUploadDuration.WithLabelValues(partitionStr).Observe(time.Since(t).Seconds())
				b.tsdbBuilderMetrics.lastSuccessfulCompactAndUploadTime.WithLabelValues(partitionStr).SetToCurrentTime()
			}(time.Now())

			// Compact everything but skip truncating memory and the WAL because the whole DB is closed immediately after anyway (see below).
			if err := db.compactBlocks(ctx, blockRange, math.MaxInt64, false); err != nil {
				return err
			}

			dbDir := db.Dir()
			var localMetas []tsdb.BlockMeta
			for _, b := range db.Blocks() {
				localMetas = append(localMetas, b.Meta())
			}

			if b.cfg.VerifyBlocksBeforeUpload {
				if err := b.verifyBlocks(ctx, partitionStr, dbDir, localMetas); err != nil {
					return err
				}
			}

			if b.cfg.GenerateSparseIndexHeaders {
				if err := b.buildSparseIndexHeaders(ctx, dbDir, localMetas); err != nil {
					return err
				}
			}

			metasMu.Lock()
			metas = append(metas, localMetas...)
			metasMu.Unlock()

			if err := db.Close(); err != nil {
				return err
			}

			closedDBsMu.Lock()
			closedDBs[db] = true
			closedDBsMu.Unlock()

			if err := uploadBlocks(ctx, tenant.tenantID, dbDir, localMetas); err != nil {
				return err
			}

			// Clear the DB from the disk. Don't need it anymore.
			return os.RemoveAll(dbDir)
		})
	}
	err = eg.Wait()
	return metas, err
}

// Close closes all DBs and deletes their data directories.
// This functions is useful when block builder has faced some unrecoverable error
// and has to discard the block building for the current cycle.
func (b *TSDBBuilder) Close() error {
	b.tsdbsMu.Lock()
	defer b.tsdbsMu.Unlock()

	var merr multierror.MultiError
	for tenant, db := range b.tsdbs {
		dbDir := db.Dir()
		merr.Add(db.Close())
		merr.Add(os.RemoveAll(dbDir))

		b.tsdbMetrics.ForceRemoveRegistryForTenant(tenant.tenantID)
	}

	// Clear the map so that it can be released from the memory. Not setting to nil in case
	// we want to reuse the TSDBBuilder.
	b.tsdbs = make(map[tsdbTenant]*userTSDB)
	return merr.Err()
}

type extendedAppender interface {
	storage.AppenderV2
	storage.GetRef
}

type userTSDB struct {
	*tsdb.DB

	cfg    *Config
	userID string

	// Shared across all userTSDB instances created by block-builder.
	instanceSeriesCount *atomic.Int64

	// Used as a protective mechanism, to make sure block-builder respects per-tenant max global series limit.
	// The value is inclusive.
	// Note, we may remove it after usage-tracker (pre-kafka limiting) goes stable.
	maxGlobalSeriesLimit int
}

var (
	errMaxInMemorySeriesReached = errors.New("max series for user reached")
)

func (u *userTSDB) PreCreation(labels.Labels) error {
	if u.maxGlobalSeriesLimit > 0 && u.Head().NumSeries() >= uint64(u.maxGlobalSeriesLimit) {
		return fmt.Errorf("limit of %d reached for user %s: %w", u.maxGlobalSeriesLimit, u.userID, errMaxInMemorySeriesReached)
	}

	return nil
}

func (u *userTSDB) PostCreation(labels.Labels) {
	u.instanceSeriesCount.Inc()
}

func (u *userTSDB) PostDeletion(metrics map[chunks.HeadSeriesRef]labels.Labels) {
	u.instanceSeriesCount.Sub(int64(len(metrics)))
}

func (u *userTSDB) compactBlocks(ctx context.Context, blockRange, maxTime int64, truncateMemory bool) error {
	// Compact all in-order data.
	mint, maxt := u.Head().MinTime(), u.Head().MaxTime()
	mint = (mint / blockRange) * blockRange
	for blockMint := mint; blockMint <= maxt; blockMint += blockRange {
		blockMaxt := min(blockMint+blockRange-1, maxTime)
		rh := tsdb.NewRangeHead(u.Head(), blockMint, blockMaxt)
		var err error
		if truncateMemory {
			err = u.CompactHead(rh)
		} else {
			err = u.CompactHeadWithoutTruncation(rh)
		}
		if err != nil {
			return err
		}
	}

	// Compact the out-of-order data.
	if err := u.CompactOOOHead(ctx); err != nil {
		return err
	}

	return nil
}

// verifyBlocks verifies the integrity of each block in the metas list in the directory, before it is uploaded.
// On failure, the block's ULID and error are logged and the failure metric is incremented.
func (b *TSDBBuilder) verifyBlocks(ctx context.Context, partition, dbDir string, metas []tsdb.BlockMeta) (err error) {
	start := time.Now()
	defer func() {
		if errors.Is(err, context.Canceled) {
			// Don't track any metrics if context was cancelled. Otherwise, it might be misleading.
			return
		}
		b.tsdbBuilderMetrics.blockVerificationDuration.WithLabelValues(partition).Observe(time.Since(start).Seconds())
	}()

	for _, m := range metas {
		blockDir := filepath.Join(dbDir, m.ULID.String())
		if err := b.verifyBlock(ctx, b.logger, blockDir, m.MinTime, m.MaxTime, false); err != nil {
			if errors.Is(err, context.Canceled) {
				// The job was cancelled (e.g. another tenant failed), the block isn't corrupt.
				return err
			}
			b.tsdbBuilderMetrics.blockVerificationFailed.WithLabelValues(partition).Inc()
			level.Error(b.logger).Log("msg", "block verification failed", "block", m.ULID.String(), "err", err)
			return fmt.Errorf("verify block %s: %w", m.ULID.String(), err)
		}
	}
	return nil
}

// buildSparseIndexHeaders builds sparse index-headers for all blocks in the metas list in the directory.
func (b *TSDBBuilder) buildSparseIndexHeaders(ctx context.Context, dbDir string, metas []tsdb.BlockMeta) error {
	for _, m := range metas {
		if err := b.buildSparseIndexHeader(ctx, dbDir, m.ULID); err != nil {
			return err
		}
	}
	return nil
}

// buildSparseIndexHeader builds a sparse index-header for a single block.
func (b *TSDBBuilder) buildSparseIndexHeader(ctx context.Context, dbDir string, blockID ulid.ULID) (err error) {
	ll := log.With(b.logger, "id", blockID)
	start := time.Now()

	if err := indexheader.BuildAndWriteSparseHeaderFromTSDBIndex(
		ctx, blockID, dbDir, b.cfg.BlocksStorage.BucketStore.PostingOffsetsInMemSampling, ll); err != nil {
		return fmt.Errorf("failed to build and write to disk in protobuf format: %w", err)
	}

	level.Info(ll).Log("msg", "built and wrote sparse index-header to disk in protobuf format",
		"elapsed", time.Since(start),
	)
	return nil
}
