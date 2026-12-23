// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	tsdbchunks "github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/fileutil"
	"golang.org/x/time/rate"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/chunks"
)

// Only one tenant at a time needs space for two heads and a scratch TSDB.
var migrationMu sync.Mutex

// Share the burst across tenants so opening many small TSDBs cannot bypass pacing.
var migrationLimiter = rate.NewLimiter(32<<20, 1<<20)

// OpenEngineWithMigration publishes a complete checkpoint before the first MimirEngine open.
// An existing engine without a valid snapshot needs Kafka recovery, never the stale TSDB.
func OpenEngineWithMigration(dir, tenantID string, opts EngineOptions, src tsdb.Options, minTime int64, logger *slog.Logger, offsets func() ([]byte, error)) (engine *Engine, err error) {
	// A killed migration may leave its scratch copy behind, including after publishing.
	const stagingName = ".mimirengine-migration.tmp"
	tmp := filepath.Join(dir, stagingName)
	// Keep the marker outside the scratch tree so interrupted cleanup can be retried.
	marker := tmp + ".owned"
	cleanup := func() error {
		if err := os.RemoveAll(tmp); err != nil {
			return err
		}
		return os.Remove(marker)
	}
	if info, err := os.Lstat(marker); err == nil {
		if !info.Mode().IsRegular() || info.Size() != 0 {
			return nil, errors.New("invalid migration marker")
		}
		if err := cleanup(); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return OpenEngine(dir, tenantID, opts)
	}
	if err != nil {
		return nil, err
	}
	var dirs []string
	var engineDir string
	for _, entry := range entries {
		name := entry.Name()
		if name == storeDirName || (name == legacyStoreDirName && engineDir == "") {
			engineDir = name
		}
		if _, err := ulid.ParseStrict(name); err == nil || name == "wal" || name == "wbl" || name == "chunks_head" {
			if !entry.IsDir() {
				return nil, fmt.Errorf("expected TSDB directory %s", name)
			}
			dirs = append(dirs, name)
		}
	}
	if len(dirs) == 0 {
		return OpenEngine(dir, tenantID, opts)
	}
	if engineDir != "" {
		entries, err := os.ReadDir(filepath.Join(dir, engineDir))
		if err != nil {
			return nil, err
		}
		if len(entries) == 0 {
			return nil, errors.New("empty engine directory alongside Prometheus data: cannot determine which state to restore")
		}
		return OpenEngine(dir, tenantID, opts)
	}
	migrationMu.Lock()
	defer migrationMu.Unlock()
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With("component", "mimirengine-migration", "tenant", tenantID)
	start := time.Now()
	defer func() {
		if err != nil {
			logger.Error("TSDB migration failed", "duration", time.Since(start), "err", err)
		} else {
			logger.Info("TSDB migration finished", "duration", time.Since(start))
		}
	}()
	var source int64
	for _, name := range dirs {
		size, err := fileutil.DirSize(filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		source += size
	}
	available, capacity, err := migrationSpace(dir)
	if err != nil {
		return nil, err
	}
	logger.Info("Checking migration space", "min_time_ms", minTime, "write_bytes_per_second", migrationLimiter.Limit(), "source_bytes", source, "available_bytes", available, "capacity_bytes", capacity)
	if err := checkMigrationSpace(available, capacity, uint64(source)); err != nil {
		return nil, err
	}
	if _, err := os.Lstat(tmp); !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("cannot use migration scratch directory %s", tmp)
	}
	if err := os.WriteFile(marker, nil, 0600); err != nil {
		return nil, err
	}
	defer func() {
		err = errors.Join(err, cleanup())
		if err != nil && engine != nil {
			err = errors.Join(err, engine.Abandon())
			engine = nil
		}
	}()
	if err := os.Mkdir(tmp, 0700); err != nil {
		return nil, err
	}
	budget := &migrationIO{dir: dir, logger: logger, lastLog: time.Now()}
	phase := time.Now()
	for _, name := range dirs {
		logger.Info("Staging TSDB directory", "directory", name)
		if err := budget.stage(tmp, name); err != nil {
			return nil, err
		}
	}
	logger.Info("Replaying Prometheus WAL", "elapsed", time.Since(start), "previous_phase", time.Since(phase), "limiter_wait", budget.waited)
	phase = time.Now()
	// The ingester's query hooks use the tenant head, which isn't installed until open returns.
	src.BlockChunkQuerierFunc = nil
	src.IndexLookupPlannerFunc = nil
	// The temporary TSDB needs its own cache metrics and postings cloner.
	src.HeadPostingsForMatchersCacheFactory = tsdb.DefaultPostingsForMatchersCacheFactory
	src.BlockPostingsForMatchersCacheFactory = tsdb.DefaultPostingsForMatchersCacheFactory
	src.SeriesLifecycleCallback = nil
	src.BlocksToDelete = func([]*tsdb.Block) map[ulid.ULID]struct{} { return nil }
	reg := prometheus.NewRegistry()
	db, err := tsdb.Open(tmp, logger, reg, &src, nil)
	if err != nil {
		return nil, err
	}
	db.DisableCompactions()
	logger.Info("Importing recovered TSDB", "head_series", db.Head().NumSeries(), "blocks", len(db.Blocks()), "elapsed", time.Since(start), "previous_phase", time.Since(phase), "limiter_wait", budget.waited)
	phase = time.Now()
	finalOpts := opts
	opts.SeriesLifecycleCallback = nil
	opts.InitialCheckpoint = nil
	dst, err := OpenEngine(tmp, tenantID, opts)
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	check := migrationCheck{names: map[string]struct{}{}, metrics: map[string]struct{}{}}
	if err := errors.Join(dst.importTSDB(db, reg, budget, minTime, &check), db.Close()); err != nil {
		return nil, errors.Join(err, dst.Abandon())
	}
	logger.Info("Compacting imported series", "series", dst.NumSeries(), "elapsed", time.Since(start), "previous_phase", time.Since(phase), "limiter_wait", budget.waited)
	phase = time.Now()
	// Compaction can log a failed chunk write and continue. Never publish after a failed reservation.
	compactErr := dst.Compact(context.Background())
	if err := errors.Join(compactErr, budget.chunkErr); err != nil {
		return nil, errors.Join(err, dst.Abandon())
	}
	checkpoint, err := offsets()
	if err != nil {
		return nil, errors.Join(err, dst.Abandon())
	}
	available, capacity, err = migrationSpace(dir)
	if err != nil {
		return nil, errors.Join(err, dst.Abandon())
	}
	logger.Info("Writing migration checkpoint", "available_bytes", available, "elapsed", time.Since(start), "previous_phase", time.Since(phase), "limiter_wait", budget.waited)
	phase = time.Now()
	if err := checkMigrationSpace(available, capacity, 0); err != nil {
		return nil, errors.Join(err, dst.Abandon())
	}
	dst.compactionLock.Lock()
	err = dst.store.writeSnapshot(snapshotPlan{checkpoint: checkpoint, engineState: dst.encodeState(), migration: budget})
	dst.compactionLock.Unlock()
	if err := errors.Join(err, dst.Abandon()); err != nil {
		return nil, err
	}
	// Keep the checkpoint available for the real open even when periodic snapshots are disabled.
	opts.Checkpoints = true
	logger.Info("Checking migration checkpoint", "elapsed", time.Since(start), "previous_phase", time.Since(phase), "limiter_wait", budget.waited)
	phase = time.Now()
	if finalOpts.Checkpoints {
		opts.SeriesLifecycleCallback = finalOpts.SeriesLifecycleCallback
	}
	restored, err := OpenEngine(tmp, tenantID, opts)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, restored.Abandon())
		}
	}()
	if err := check.verify(restored); err != nil {
		return nil, fmt.Errorf("verify migration checkpoint: %w", err)
	}
	logger.Info("Publishing migration checkpoint", "label_names", len(check.names), "metric_names", len(check.metrics), "elapsed", time.Since(start), "paced_bytes", budget.bytes, "previous_phase", time.Since(phase), "limiter_wait", budget.waited)
	if err = os.Rename(filepath.Join(tmp, storeDirName), filepath.Join(dir, storeDirName)); err != nil {
		return nil, err
	}
	if err := syncDirectory(dir); err != nil {
		return nil, err
	}
	if !finalOpts.Checkpoints {
		// A one-shot snapshot must be consumed with normal open semantics.
		if err := restored.Abandon(); err != nil {
			return nil, err
		}
		return OpenEngine(dir, tenantID, finalOpts)
	}
	// No compaction or reader can hold the verified engine before it is handed to the ingester.
	restored.relocate(dir)
	return restored, nil
}

func (e *Engine) relocate(dir string) {
	tmp := e.dir
	e.dir = dir
	for i, path := range e.store.pendingRemovals {
		e.store.pendingRemovals[i] = dir + strings.TrimPrefix(path, tmp)
	}
	root := filepath.Join(dir, storeDirName)
	for i, shard := range e.store.shards {
		shard.disk.Relocate(shardDir(root, i))
		cold := shard.cold
		cold.directory = coldDir(root, i)
		for _, b := range cold.blocks {
			b.path = coldBlockPath(cold.directory, b.id)
		}
	}
}

func (e *Engine) importTSDB(db *tsdb.DB, reg *prometheus.Registry, budget *migrationIO, minTime int64, check *migrationCheck) (err error) {
	// TSDB can repair a corrupt WAL and still return success. Advancing Kafka offsets would lose the repaired tail.
	metrics, err := reg.Gather()
	if err != nil {
		return err
	}
	for _, m := range metrics {
		switch m.GetName() {
		case "prometheus_tsdb_wal_corruptions_total", "prometheus_tsdb_mmap_chunk_corruptions_total":
			for _, v := range m.Metric {
				if v.GetCounter().GetValue() > 0 {
					return fmt.Errorf("refusing to migrate repaired TSDB: %s", m.GetName())
				}
			}
		}
	}
	ctx := context.Background()
	// Prometheus trims boundary chunks, applies tombstones and merges overlapping chunks.
	q, err := db.ChunkQuerier(minTime, math.MaxInt64)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, q.Close()) }()
	all := labels.MustNewMatcher(labels.MatchEqual, "", "")
	set := q.Select(ctx, true, nil, all)
	var pairs [][2]string
	var it chunkenc.Iterator
	// Reserve in batches so small chunks don't need a filesystem call each.
	var credit, written int
	beforeWrite := func(n int) error {
		if budget.chunkErr != nil {
			return budget.chunkErr
		}
		if n > credit {
			reserve := max(n-credit, 256<<10)
			if err := budget.wait(uint64(reserve)); err != nil {
				budget.chunkErr = err
				return err
			}
			credit += reserve
		}
		credit -= n
		written += n
		return nil
	}
	for _, shard := range e.store.shards {
		shard.disk.BeforeWrite = beforeWrite
	}
	// Keep the active range appendable so the first write doesn't need to decode every series' last chunk.
	directBefore := int64(math.MaxInt64)
	if maxt := db.Head().MaxTime(); maxt != math.MinInt64 {
		directBefore = rangeStart(maxt, e.store.blockRangeMs)
	}
	var iter tsdbchunks.Iterator
	for set.Next() {
		s := set.At()
		iter = s.Iterator(iter)
		if !iter.Next() {
			if err := iter.Err(); err != nil {
				return err
			}
			continue
		}
		first := iter.At()
		it = first.Chunk.Iterator(it)
		typ := it.Next()
		if typ == chunkenc.ValNone {
			if err := it.Err(); err != nil {
				return err
			}
			return errors.New("empty TSDB chunk")
		}
		ls := s.Labels()
		check.observe(ls, typ, it)
		ref, created := e.create(ls, ls.Hash(), &pairs, math.MinInt64, false)
		if !created {
			return errors.New("duplicate series during TSDB migration")
		}
		// The staging engine is private until the checkpoint is published.
		shard := e.store.shards[refShard(ref)]
		t := e.tenant(refShard(ref))
		t.unpin(ref)
		entry, ok := e.lookupLocked(t, ref)
		if !ok {
			return fmt.Errorf("missing imported series %d", ref)
		}

		mint := first.MinTime
		var maxt int64
		for {
			meta := iter.At()
			maxt = meta.MaxTime
			wire := chunks.WireEncoding(meta.Chunk.Encoding())
			if wire != 0 && maxt < directBefore && maxt < rangeEnd(meta.MinTime, e.store.blockRangeMs) {
				if err := cutFloatHead(&entry.series, shard.disk); err != nil {
					return err
				}
				if err := cutHistogramHead(&entry.series, shard.disk); err != nil {
					return err
				}
				if err := writeChunk(&entry.series, shard.disk, wire, meta.Chunk.Bytes(), meta.MinTime, maxt, false); err != nil {
					return err
				}
				n := uint64(meta.Chunk.NumSamples())
				budget.directChunks++
				budget.directSamples += n
				budget.samples += n
			} else {
				// Split chunks spanning engine block boundaries and transcode unsupported encodings.
				it = meta.Chunk.Iterator(it)
				for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
					budget.samples++
					maxt = it.AtT()
					switch typ {
					case chunkenc.ValFloat:
						_, v := it.At()
						_, err = appendFloatInOrder(&entry.series, shard.disk, maxt, v, true, e.store.blockRangeMs)
					case chunkenc.ValHistogram, chunkenc.ValFloatHistogram:
						var h mimirpb.Histogram
						if typ == chunkenc.ValHistogram {
							_, v := it.AtHistogram(nil)
							h = mimirpb.FromHistogramToHistogramProto(maxt, v)
						} else {
							_, v := it.AtFloatHistogram(nil)
							h = mimirpb.FromFloatHistogramToHistogramProto(maxt, v)
						}
						_, err = appendHistogramInOrder(&entry.series, shard.disk, &h, true, e.store.blockRangeMs)
					default:
						return fmt.Errorf("unsupported sample type %v", typ)
					}
					if err != nil {
						return err
					}
				}
				if err := it.Err(); err != nil {
					return err
				}
			}
			if !iter.Next() {
				break
			}
		}
		if err := iter.Err(); err != nil {
			return err
		}
		e.commitTimes(mint, maxt)
		if budget.series == 0 {
			check.minTime, check.maxTime = mint, maxt
		} else {
			check.minTime = min(check.minTime, mint)
			check.maxTime = max(check.maxTime, maxt)
		}
		budget.series++
	}
	if err := set.Err(); err != nil {
		return err
	}
	budget.logger.Info("Imported TSDB samples", "series", budget.series, "samples", budget.samples, "chunk_bytes", written, "direct_chunks", budget.directChunks, "direct_samples", budget.directSamples)
	if e.opts.MaxExemplars <= 0 {
		return nil
	}
	eq, err := db.ExemplarQuerier(ctx)
	if err != nil {
		return err
	}
	results, err := eq.Select(minTime, math.MaxInt64, []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".*")})
	if err != nil {
		return err
	}
	a := e.Appender(ctx)
	for _, r := range results {
		// A recent exemplar can refer to a series whose last sample predates the cutoff.
		if minTime != math.MinInt64 {
			if _, ok := e.refOf(r.SeriesLabels, r.SeriesLabels.Hash(), &pairs); !ok {
				continue
			}
		}
		if _, err := a.AppendExemplars(0, r.SeriesLabels, r.Exemplars); err != nil {
			return errors.Join(err, a.Rollback())
		}
	}
	return a.Commit()
}

// Leave room for ongoing ingestion and filesystem overhead even if the imported data expands.
func checkMigrationSpace(available, capacity, needed uint64) error {
	reserve := capacity / 10
	if available <= reserve || available-reserve < needed {
		return fmt.Errorf("insufficient migration space: %d available, %d required, %d reserved", available, needed, reserve)
	}
	return nil
}

type migrationIO struct {
	chunkErr                    error
	dir                         string
	logger                      *slog.Logger
	lastLog                     time.Time
	series, samples, bytes      uint64
	directChunks, directSamples uint64
	waited                      time.Duration
}

func (m *migrationIO) wait(n uint64) error {
	available, capacity, err := migrationSpace(m.dir)
	if err != nil {
		return err
	}
	if err := checkMigrationSpace(available, capacity, n); err != nil {
		return err
	}
	for n > 0 {
		batch := min(n, uint64(migrationLimiter.Burst()))
		start := time.Now()
		if err := migrationLimiter.WaitN(context.Background(), int(batch)); err != nil {
			return err
		}
		m.waited += time.Since(start)
		n -= batch
		m.bytes += batch
	}
	if time.Since(m.lastLog) >= 10*time.Second {
		m.logger.Info("TSDB migration progress", "series", m.series, "samples", m.samples, "paced_bytes", m.bytes, "available_bytes", available)
		m.lastLog = time.Now()
	}
	return nil
}

type migrationWriter struct {
	out    io.Writer
	budget *migrationIO
}

func (w migrationWriter) Write(p []byte) (int, error) {
	if err := w.budget.wait(uint64(len(p))); err != nil {
		return 0, err
	}
	return w.out.Write(p)
}

func (m *migrationIO) stage(tmp, name string) error {
	dir := m.dir
	_, blockErr := ulid.ParseStrict(name)
	return filepath.WalkDir(filepath.Join(dir, name), func(path string, d os.DirEntry, err error) (retErr error) {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		dst := filepath.Join(tmp, rel)
		if d.IsDir() {
			return os.Mkdir(dst, 0700)
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("unexpected file in TSDB: %s", rel)
		}
		// Prometheus appends to new WAL, WBL and head chunk segments. Repair replaces
		// or unlinks entries in the staging directory without modifying existing segments.
		_, segmentErr := strconv.ParseUint(d.Name(), 10, 64)
		if segmentErr == nil || (blockErr == nil && d.Name() == "index") {
			return os.Link(path, dst)
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		defer func() { retErr = errors.Join(retErr, out.Close()) }()
		_, err = io.Copy(migrationWriter{out, m}, in)
		return err
	})
}
