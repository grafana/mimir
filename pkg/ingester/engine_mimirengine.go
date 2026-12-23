// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/ring"
	"github.com/grafana/dskit/services"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunks"

	"github.com/grafana/mimir/pkg/storage/ingest"
	"github.com/grafana/mimir/pkg/storage/mimirengine"
	mimir_tsdb "github.com/grafana/mimir/pkg/storage/tsdb"
	util_log "github.com/grafana/mimir/pkg/util/log"
)

// mimirengineEngine is pkg/storage/mimirengine as a tenantEngine. It writes no Prometheus blocks:
// series leaving the head go to its own cold blocks, which it queries and expires itself.
type mimirengineEngine struct {
	*mimirengineHead
	// The time range of a block, which a flush compacts the head by.
	blockDuration int64
	// Head compactions that moved the head's min time, which is when Prometheus writes a block.
	compactions prometheus.Counter
}

// mimirengineIdleEvictionMargin is how much longer than the active series' timeout the mimirengine keeps series that
// stopped in memory: they leave the head at a compaction, instead of hours later, with their data still queryable. The
// engine counts active series on the series it holds, so it can't evict one sooner, and it compares the series' newest
// sample time while the active series timeout starts at ingest time.
const mimirengineIdleEvictionMargin = 5 * time.Minute

// testNoIdleEviction makes tests keep the series they expect in memory; it's always false outside tests.
var testNoIdleEviction bool

func idleEvictionMs(activeIdleTimeout time.Duration) int64 {
	if testNoIdleEviction {
		return 0
	}
	return (activeIdleTimeout + mimirengineIdleEvictionMargin).Milliseconds()
}

func (i *Ingester) initMimirEngine() {
	// All tenants share the cutoff even when migration takes several minutes.
	mint := int64(math.MinInt64)
	if lookback := i.cfg.BlocksStorageConfig.TSDB.MimirEngineMigrationLookback; lookback > 0 {
		mint = time.Now().Add(-lookback).UnixMilli()
	}
	i.engineFactory = mimirEngineFactory{committedKafkaOffsets: i.committedKafkaOffsets, migrationMinTime: mint}
	observeMimirEngineLocks(i.metrics)
	// MimirEngine plans its own lookups and doesn't need Prometheus head statistics.
	i.cfg.BlocksStorageConfig.TSDB.IndexLookupPlanning.Enabled = false
	if i.cfg.BlocksStorageConfig.TSDB.MimirEngineSnapshotInterval > 0 {
		svc := services.NewBasicService(nil, i.mimirengineSnapshotsRunning, nil).WithName("ingester-mimirengine-snapshots")
		i.engineServices = append(i.engineServices, svc)
	}
}

type mimirEngineFactory struct {
	migrationMinTime      int64
	committedKafkaOffsets func() ([]byte, error)
}

func (mimirEngineFactory) SupportsDirectIngest() bool { return true }

func (f mimirEngineFactory) open(options tenantEngineOpenOptions) (tenantEngine, error) {
	userDB := options.userDB
	opts := options.tsdb
	reg := options.registry
	checkpoints := userDB.cfg.BlocksStorageConfig.TSDB.MimirEngineSnapshotInterval > 0

	// The ingester's memory series metrics are the TSDB head's, which the engine has to provide.
	callback := &countingSeriesCallback{
		SeriesLifecycleCallback: opts.SeriesLifecycleCallback,
		created: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "prometheus_tsdb_head_series_created_total",
			Help: "Total number of series created in the head",
		}),
		removed: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "prometheus_tsdb_head_series_removed_total",
			Help: "Total number of series removed in the head",
		}),
	}
	engineOpts := mimirengine.EngineOptions{
		Logger:                  util_log.SlogFromGoKit(options.logger),
		Shards:                  mimirengine.ShardsForSeriesLimit(options.limits.MaxGlobalSeriesPerUser(userDB.userID)),
		RetentionMs:             opts.RetentionDuration,
		BlockRangeMs:            opts.MinBlockDuration,
		OutOfOrderTimeWindowMs:  opts.OutOfOrderTimeWindow,
		MaxExemplars:            opts.MaxExemplars,
		TimelyCompaction:        opts.TimelyCompaction,
		IdleEvictionMs:          idleEvictionMs(userDB.cfg.ActiveSeriesMetrics.IdleTimeout),
		Checkpoints:             checkpoints,
		InitialCheckpoint:       f.committedKafkaOffsets,
		SeriesLifecycleCallback: callback,
		SecondaryHashFunction:   opts.SecondaryHashFunction,
	}
	engine, err := mimirengine.OpenEngineWithMigration(options.dir, userDB.userID, engineOpts, *opts, f.migrationMinTime, f.committedKafkaOffsets)
	if err != nil {
		return nil, fmt.Errorf("failed to open MimirEngine: %s: %w", options.dir, err)
	}
	promauto.With(reg).NewGaugeFunc(prometheus.GaugeOpts{
		Name: "prometheus_tsdb_head_series",
		Help: "Total number of series in the head block.",
	}, func() float64 { return float64(engine.NumSeries()) })
	compactions := promauto.With(reg).NewCounter(prometheus.CounterOpts{
		Name: "prometheus_tsdb_compactions_total",
		Help: "Total number of compactions that were executed for the partition.",
	})
	head := &mimirengineHead{Engine: engine, enabled: userDB.cfg.ActiveSeriesMetrics.Enabled, idleTimeout: userDB.cfg.ActiveSeriesMetrics.IdleTimeout}
	tenantEngine := mimirengineEngine{mimirengineHead: head, blockDuration: opts.MinBlockDuration, compactions: compactions}
	// Compact restored data before admitting writes, even if the opening request is canceled.
	if err := tenantEngine.Compact(context.Background()); err != nil {
		return nil, errors.Join(fmt.Errorf("failed to compact MimirEngine: %s: %w", options.dir, err), engine.Abandon())
	}
	head.reloadActiveSeriesConfig(options.limits.ActiveSeriesCustomTrackersConfig(userDB.userID), options.costTracker)
	return tenantEngine, nil
}

// countingSeriesCallback counts the series the engine creates and removes, like the TSDB head's metrics.
type countingSeriesCallback struct {
	tsdb.SeriesLifecycleCallback
	created, removed prometheus.Counter
}

func (c *countingSeriesCallback) PostCreation(lset labels.Labels) {
	c.created.Inc()
	c.SeriesLifecycleCallback.PostCreation(lset)
}

func (c *countingSeriesCallback) PostDeletion(deleted map[chunks.HeadSeriesRef]labels.Labels) {
	c.removed.Add(float64(len(deleted)))
	c.SeriesLifecycleCallback.PostDeletion(deleted)
}

func (e mimirengineEngine) ChunkQuerier(mint, maxt int64, unordered bool) (storage.ChunkQuerier, error) {
	if unordered {
		return e.UnorderedChunkQuerier(mint, maxt)
	}
	return e.Engine.ChunkQuerier(mint, maxt)
}

// MimirEngine persists its own cold blocks, which the Prometheus block shipper cannot upload.
func (e mimirengineEngine) BlockShippingEnabled() bool { return false }

func (e mimirengineEngine) ShipBlocks(context.Context) {}

func (e mimirengineEngine) OldestUnshippedBlockTime() uint64 { return 0 }

func (e mimirengineEngine) RenderDiagnosticsPage(w http.ResponseWriter, r *http.Request, _ string, _ bool) {
	http.NotFound(w, r)
}

func (e mimirengineEngine) Compact(ctx context.Context) error {
	defer e.countCompaction(e.MinTime())
	return e.Engine.Compact(ctx)
}

// Flush compacts the head block by block up to upTo, then the out-of-order head.
func (e mimirengineEngine) Flush(ctx context.Context, upTo int64) error {
	for {
		blockMinTime, blockMaxTime, isValid, isLast := nextForcedHeadCompactionRange(e.blockDuration, e.MinTime(), e.MaxTime(), upTo)
		if !isValid {
			break
		}

		minTimeBefore := e.MinTime()
		err := e.CompactHead(blockMinTime, blockMaxTime)
		e.countCompaction(minTimeBefore)
		if err != nil {
			return err
		}

		// Do not check again if it was the last range.
		if isLast {
			break
		}
	}

	return e.CompactOOOHead(ctx)
}

func (e mimirengineEngine) countCompaction(minTimeBefore int64) {
	if e.MinTime() != minTimeBefore {
		e.compactions.Inc()
	}
}

func (e mimirengineEngine) Configure(settings engineSettings) error {
	e.SetMaxExemplars(settings.MaxExemplars)
	e.SetOutOfOrderTimeWindow(settings.OutOfOrderTimeWindow)
	return nil
}

func (e mimirengineEngine) NewestDataTime() int64 {
	return max(e.MaxTime(), e.MaxOOOTime())
}

func (e mimirengineEngine) Head() engineHead {
	return e.mimirengineHead
}

func (h *mimirengineHead) TimeBounds() timeBounds {
	return timeBounds{MinTime: h.MinTime(), MaxTime: h.MaxTime(), MinOOOTime: h.MinOOOTime(), MaxOOOTime: h.MaxOOOTime()}
}

func (h *mimirengineHead) MinInOrderAppendTime() (int64, bool) {
	return h.AppendableMinValidTime()
}

func (h *mimirengineHead) Ownership(owned ring.TokenRanges, onNonOwned func(storage.SeriesRef)) int {
	count := 0
	h.ForEachSecondaryHash(func(refs []chunks.HeadSeriesRef, secondaryHashes []uint32) {
		for i, hash := range secondaryHashes {
			if owned.IncludesKey(hash) {
				count++
			} else {
				onNonOwned(storage.SeriesRef(refs[i]))
			}
		}
	})
	return count
}

// Sync is the engine's durability point, which is nothing: it has no log, and what a crash loses comes back from Kafka.
func (h *mimirengineHead) Sync() error {
	return h.FsyncWLSegments()
}

// ValidateMimirEngine refuses configurations the MimirEngine can't serve as the
// Prometheus TSDB would. It only runs in ingesters that select the engine.
func ValidateMimirEngine(tsdbCfg mimir_tsdb.TSDBConfig, ingesterCfg Config, ingestCfg ingest.Config) error {
	if tsdbCfg.Engine != mimir_tsdb.EngineMimirEngine {
		return nil
	}
	if !mimirengine.Supported {
		return fmt.Errorf("MimirEngine on this platform: %w", errors.ErrUnsupported)
	}
	var errs []error
	// The engine has no WAL: after an unclean shutdown only Kafka has the data, from the file-stored
	// offset the ingester removes, and a pushed sample would be lost.
	if !ingestCfg.Enabled {
		errs = append(errs, errors.New("requires ingest storage (-ingest-storage.enabled=true)"))
	}
	if ingesterCfg.PushGrpcMethodEnabled {
		errs = append(errs, errors.New("requires the gRPC Push method disabled (-ingester.push-grpc-method-enabled=false)"))
	}
	if !ingestCfg.KafkaConfig.ConsumerGroupOffsetCommitFileEnforced {
		errs = append(errs, errors.New("requires the file-stored Kafka offset (-ingest-storage.kafka.consumer-group-offset-commit-file-enforced=true), which it resets after an unclean shutdown"))
	}
	// It writes no Prometheus blocks.
	if tsdbCfg.IsBlocksShippingEnabled() {
		errs = append(errs, errors.New("doesn't write blocks to ship (-blocks-storage.tsdb.ship-interval=0)"))
	}
	if tsdbCfg.FlushBlocksOnShutdown {
		errs = append(errs, errors.New("doesn't write blocks to flush (-blocks-storage.tsdb.flush-blocks-on-shutdown=false)"))
	}
	if tsdbCfg.OffsetCatalogue.Enabled {
		errs = append(errs, errors.New("has no blocks to catalogue Kafka offsets for (-blocks-storage.tsdb.offset-catalogue.enabled=false)"))
	}
	// It always snapshots its head on shutdown; the Prometheus option would suggest a choice.
	if tsdbCfg.MemorySnapshotOnShutdown {
		errs = append(errs, errors.New("always snapshots its head on shutdown (-blocks-storage.tsdb.memory-snapshot-on-shutdown=false)"))
	}
	if len(errs) > 0 {
		return fmt.Errorf("the %s TSDB engine %w", mimir_tsdb.EngineMimirEngine, errors.Join(errs...))
	}
	return nil
}

// resetKafkaOffsetsAfterUncleanShutdown removes the file-stored Kafka offsets when a mimirengine
// tenant wasn't restored from a snapshot: its head would miss what was consumed since, so the
// ingester replays Kafka from the retention period instead of resuming from the stored offset.
func (i *Ingester) resetKafkaOffsetsAfterUncleanShutdown(unclean []string) error {
	if len(unclean) == 0 {
		return nil
	}
	files, err := filepath.Glob(filepath.Join(i.cfg.BlocksStorageConfig.TSDB.Dir, "kafka-offset*.json"))
	if err != nil {
		return err
	}
	for _, file := range files {
		if err := os.Remove(file); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	level.Warn(i.logger).Log("msg", "tenants weren't restored from a snapshot, replaying Kafka from the retention period", "tenants", len(unclean), "example_tenant", unclean[0], "removed_offset_files", len(files))
	return nil
}

func (mimirEngineFactory) startPartitionReader(ctx context.Context, i *Ingester) error {
	if err := i.startPartitionReader(ctx); err != nil {
		return err
	}
	// Restore consumes a clean shutdown snapshot. Replace it before accepting traffic.
	if i.cfg.BlocksStorageConfig.TSDB.MimirEngineSnapshotInterval > 0 {
		if err := i.snapshotMimirEngineHeads(ctx, 0); err != nil {
			return fmt.Errorf("failed to checkpoint MimirEngine after Kafka replay: %w", err)
		}
	}
	return nil
}

func (f mimirEngineFactory) openExistingTSDBs(ctx context.Context, i *Ingester) error {
	err := i.openExistingTSDB(ctx)
	if err == nil {
		err = f.prepareReplay(i)
	}
	if err != nil {
		f.abandonUnreplayedHeads(i)
	}
	return err
}

func (mimirEngineFactory) prepareReplay(i *Ingester) error {
	var unclean []string
	var checkpoints [][]byte
	for _, userID := range i.getTSDBUsers() {
		engine, ok := i.mimirengineOf(userID)
		if !ok {
			continue
		}
		if !engine.Restored() {
			unclean = append(unclean, userID)
		} else if checkpoint := engine.RestoredCheckpoint(); checkpoint != nil {
			checkpoints = append(checkpoints, checkpoint)
		}
	}
	if len(unclean) > 0 {
		if err := i.resetKafkaOffsetsAfterUncleanShutdown(unclean); err != nil {
			return fmt.Errorf("resetting the Kafka offsets after an unclean shutdown: %w", err)
		}
	} else if err := i.rewindKafkaOffsetsToCheckpoints(checkpoints); err != nil {
		return fmt.Errorf("rewinding the Kafka offsets to the MimirEngine snapshots: %w", err)
	}

	return nil
}

// Closing a partial head before rewinding Kafka offsets would mark it complete on the next start.
func (mimirEngineFactory) abandonUnreplayedHeads(i *Ingester) {
	i.tsdbsMtx.Lock()
	defer i.tsdbsMtx.Unlock()
	for userID, db := range i.tsdbs {
		engine, ok := db.engine().(mimirengineEngine)
		if !ok || (engine.Restored() && engine.RestoredCheckpoint() == nil) {
			continue
		}
		if err := engine.Abandon(); err != nil {
			level.Warn(i.logger).Log("msg", "unable to close TSDB", "err", err, "user", userID)
		}
		delete(i.tsdbs, userID)
		i.metrics.memUsers.Dec()
	}
}

// mimirengineSnapshotDuty is the share of a head snapshot's time it works between its batches of series: it takes ten
// times as long as it could, and leaves the CPU and disk to queries.
const mimirengineSnapshotDuty = 0.1

// mimirengineSnapshotWindow is the share of the snapshot interval a round of snapshots spreads its tenants over. A
// tenant is snapshotted about one interval after its last snapshot whatever the window, as the round goes over them in
// the same order each time, so a crash replays no more than it did; the rest of the interval leaves room for rounds
// that take longer than planned.
const mimirengineSnapshotWindow = 0.5

const (
	snapshotOutcomeSuccess = "success"
	snapshotOutcomeFailure = "failure"
)

// firstSnapshotOffset is a random time in the first interval, from the system's source, which is the only one the
// security scanners accept. If it fails, the first round starts right away, as it did before the offset.
func firstSnapshotOffset(interval time.Duration) time.Duration {
	if interval <= 0 {
		return 1
	}
	n, err := rand.Int(rand.Reader, big.NewInt(int64(interval)))
	if err != nil {
		return 1
	}
	return time.Duration(n.Int64()) + 1
}

// mimirengineSnapshotsRunning snapshots the head of every mimirengine tenant each interval, one tenant at a time. The
// first round starts at a random time in the first interval: ingesters started together, as a rollout does, would
// otherwise snapshot in step, and add up their snapshots' CPU and disk in the same minutes.
func (i *Ingester) mimirengineSnapshotsRunning(ctx context.Context) error {
	interval := i.cfg.BlocksStorageConfig.TSDB.MimirEngineSnapshotInterval
	offset := time.NewTimer(firstSnapshotOffset(interval))
	defer offset.Stop()
	select {
	case <-ctx.Done():
		return nil
	case <-offset.C:
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		// The next round retries failed snapshots without stopping ingestion.
		_ = i.snapshotMimirEngineHeadsPaced(ctx, mimirengineSnapshotDuty, time.Duration(float64(interval)*mimirengineSnapshotWindow))
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// snapshotMimirEngineHeads checkpoints each tenant's head with the Kafka offsets committed before it started: the
// head has every record up to them, and an unclean restart replays from the oldest checkpoint.
func (i *Ingester) snapshotMimirEngineHeads(ctx context.Context, duty float64) error {
	return i.snapshotMimirEngineHeadsPaced(ctx, duty, 0)
}

// snapshotMimirEngineHeadsPaced is snapshotMimirEngineHeads with the tenants' snapshots spread over window by their
// series.
func (i *Ingester) snapshotMimirEngineHeadsPaced(ctx context.Context, duty float64, window time.Duration) error {
	started := time.Now()
	// In the same order each round, so each tenant's snapshots stay an interval apart.
	users := i.getTSDBUsers()
	slices.Sort(users)
	var series uint64
	for _, userID := range users {
		if engine, ok := i.mimirengineOf(userID); ok {
			series += engine.NumSeries()
		}
	}
	pacer := mimirengine.NewSnapshotPacer(duty, window, series)
	snapshots, failures := 0, 0
	var snapshotErr error
	for _, userID := range users {
		if err := pacer.Wait(ctx); err != nil {
			return err
		}
		// Looked up again after the wait, which the tenant may have been closed in.
		engine, ok := i.mimirengineOf(userID)
		if !ok {
			continue
		}
		checkpoint, err := i.committedKafkaOffsets()
		if err == nil {
			err = engine.CheckpointPaced(ctx, checkpoint, pacer)
		}
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			failures++
			i.metrics.mimirengineSnapshots.WithLabelValues(snapshotOutcomeFailure).Inc()
			level.Warn(i.logger).Log("msg", "failed to snapshot the head", "user", userID, "err", err)
			snapshotErr = errors.Join(snapshotErr, fmt.Errorf("snapshot head for tenant %s: %w", userID, err))
			continue
		}
		snapshots++
		i.metrics.mimirengineSnapshots.WithLabelValues(snapshotOutcomeSuccess).Inc()
	}
	i.metrics.mimirengineSnapshotRoundDuration.Observe(time.Since(started).Seconds())
	i.metrics.mimirengineLastSnapshotRound.SetToCurrentTime()
	level.Info(i.logger).Log("msg", "snapshotted the heads", "tenants", snapshots, "failures", failures, "duration", time.Since(started))
	return snapshotErr
}

func (i *Ingester) mimirengineOf(userID string) (mimirengineEngine, bool) {
	db := i.getTSDB(userID)
	if db == nil {
		return mimirengineEngine{}, false
	}
	engine, ok := db.db.(mimirengineEngine)
	return engine, ok
}

// committedKafkaOffsets is the offset in each Kafka offset file, by file name.
func (i *Ingester) committedKafkaOffsets() ([]byte, error) {
	files, err := filepath.Glob(filepath.Join(i.cfg.BlocksStorageConfig.TSDB.Dir, "kafka-offset*.json"))
	if err != nil {
		return nil, err
	}
	offsets := map[string]int64{}
	for _, file := range files {
		if offset, ok := ingest.ReadOffsetFile(file, i.ingestPartitionID, i.logger); ok {
			offsets[filepath.Base(file)] = offset
		}
	}
	return json.Marshal(offsets)
}

// rewindKafkaOffsetsToCheckpoints moves each Kafka offset file back to the oldest offset the checkpoints have for it,
// which every restored head has the records up to. A file a checkpoint has no offset for may have records no head has,
// so it is removed, and the ingester replays that Kafka cluster from the retention period.
func (i *Ingester) rewindKafkaOffsetsToCheckpoints(checkpoints [][]byte) error {
	if len(checkpoints) == 0 {
		return nil
	}
	files, err := filepath.Glob(filepath.Join(i.cfg.BlocksStorageConfig.TSDB.Dir, "kafka-offset*.json"))
	if err != nil {
		return err
	}
	decoded := make([]map[string]int64, len(checkpoints))
	for index, checkpoint := range checkpoints {
		if err := json.Unmarshal(checkpoint, &decoded[index]); err != nil {
			return fmt.Errorf("decode a mimirengine checkpoint: %w", err)
		}
	}
	for _, file := range files {
		current, ok := ingest.ReadOffsetFile(file, i.ingestPartitionID, i.logger)
		if !ok {
			// The reader replays from the retention period without it already.
			continue
		}
		oldest, covered := current, true
		for _, offsets := range decoded {
			offset, ok := offsets[filepath.Base(file)]
			if !ok {
				covered = false
				break
			}
			oldest = min(oldest, offset)
		}
		if !covered {
			if err := os.Remove(file); err != nil && !os.IsNotExist(err) {
				return err
			}
			level.Warn(i.logger).Log("msg", "a mimirengine snapshot has no offset for a Kafka offset file, replaying it from the retention period", "file", file)
			continue
		}
		if oldest == current {
			continue
		}
		if err := ingest.WriteOffsetFile(file, i.ingestPartitionID, oldest, i.logger); err != nil {
			return err
		}
		level.Warn(i.logger).Log("msg", "tenants were restored from snapshots taken while ingesting, replaying Kafka from the oldest", "file", file, "offset", oldest, "committed_offset", current, "snapshots", len(checkpoints))
	}
	return nil
}

type mimirengineLockObserver struct {
	wait, held *prometheus.HistogramVec
}

func (o mimirengineLockObserver) ObserveWrite(phase string, waited, held time.Duration) {
	o.wait.WithLabelValues(phase).Observe(waited.Seconds())
	o.held.WithLabelValues(phase, "write").Observe(held.Seconds())
}

func (o mimirengineLockObserver) ObserveRead(phase string, held time.Duration) {
	o.held.WithLabelValues(phase, "read").Observe(held.Seconds())
}

var (
	mimirengineLockWriteHolds = prometheus.NewDesc("cortex_ingester_mimirengine_shard_lock_write_holds_total",
		"How many times the MimirEngine held a store shard's write lock, by phase.", []string{"phase"}, nil)
	mimirengineLockWriteHeld = prometheus.NewDesc("cortex_ingester_mimirengine_shard_lock_write_held_seconds_total",
		"Total time the MimirEngine held store shards' write locks, by phase.", []string{"phase"}, nil)
	mimirengineLockWriteWait = prometheus.NewDesc("cortex_ingester_mimirengine_shard_lock_write_wait_seconds_total",
		"Total time the MimirEngine's writers waited for store shards' write locks, by what then held them.", []string{"phase"}, nil)
)

// mimirengineLockTotals exports exact write totals because lock histograms sample only some holds.
type mimirengineLockTotals struct{}

func (mimirengineLockTotals) Describe(ch chan<- *prometheus.Desc) {
	ch <- mimirengineLockWriteHolds
	ch <- mimirengineLockWriteHeld
	ch <- mimirengineLockWriteWait
}

func (mimirengineLockTotals) Collect(ch chan<- prometheus.Metric) {
	mimirengine.LockTotals(func(phase string, holds int64, held, waited time.Duration) {
		ch <- prometheus.MustNewConstMetric(mimirengineLockWriteHolds, prometheus.CounterValue, float64(holds), phase)
		ch <- prometheus.MustNewConstMetric(mimirengineLockWriteHeld, prometheus.CounterValue, held.Seconds(), phase)
		ch <- prometheus.MustNewConstMetric(mimirengineLockWriteWait, prometheus.CounterValue, waited.Seconds(), phase)
	})
}

var (
	mimirengineColdCandidatesHits = prometheus.NewDesc("cortex_ingester_mimirengine_cold_candidates_cache_hits_total",
		"How many times a selector's candidate series in a cold block were found kept.", nil, nil)
	mimirengineColdCandidatesMisses = prometheus.NewDesc("cortex_ingester_mimirengine_cold_candidates_cache_misses_total",
		"How many times a selector's candidate series in a cold block were looked up in its postings.", nil, nil)
)

// mimirengineColdCandidates exports how often the cold blocks' kept candidates answer, which the store counts.
type mimirengineColdCandidates struct{}

func (mimirengineColdCandidates) Describe(ch chan<- *prometheus.Desc) {
	ch <- mimirengineColdCandidatesHits
	ch <- mimirengineColdCandidatesMisses
}

func (mimirengineColdCandidates) Collect(ch chan<- prometheus.Metric) {
	hits, misses := mimirengine.ColdCandidatesCacheCounts()
	ch <- prometheus.MustNewConstMetric(mimirengineColdCandidatesHits, prometheus.CounterValue, float64(hits))
	ch <- prometheus.MustNewConstMetric(mimirengineColdCandidatesMisses, prometheus.CounterValue, float64(misses))
}

// observeMimirEngineLocks has the store's shard locks observed by the ingester's metrics: the store's lock observer is
// the process's, as its shards' are.
func observeMimirEngineLocks(m *ingesterMetrics) {
	mimirengine.SetLockObserver(mimirengineLockObserver{wait: m.mimirengineShardLockWait, held: m.mimirengineShardLockHeld})
}
