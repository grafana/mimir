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
	"sync"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/fileutil"
	"golang.org/x/time/rate"

	"github.com/grafana/mimir/pkg/mimirpb"
)

// Only one tenant at a time needs space for two heads and a scratch TSDB.
var migrationMu sync.Mutex

// Share the burst across tenants so opening many small TSDBs cannot bypass pacing.
var migrationLimiter = rate.NewLimiter(16<<20, 1<<20)

// MigratePrometheus publishes a complete checkpoint before the first MimirEngine open.
// An existing engine without a valid snapshot needs Kafka recovery, never the stale TSDB.
func MigratePrometheus(dir, tenantID string, opts EngineOptions, src tsdb.Options, logger *slog.Logger, offsets func() ([]byte, error)) (err error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	// A killed migration may leave its scratch copy behind, including after publishing.
	const stagingName = ".mimirengine-migration.tmp"
	tmp := filepath.Join(dir, stagingName)
	var dirs []string
	for _, entry := range entries {
		name := entry.Name()
		if name == stagingName {
			if !entry.IsDir() {
				return fmt.Errorf("expected migration directory %s", name)
			}
			if _, err := os.Stat(filepath.Join(tmp, ".migration-owned")); err != nil {
				return fmt.Errorf("unrecognized migration directory: %w", err)
			}
			if err := os.RemoveAll(tmp); err != nil {
				return err
			}
			continue
		}
		if name == storeDirName || name == legacyStoreDirName {
			return nil
		}
		if _, err := ulid.Parse(name); err == nil || name == "wal" || name == "wbl" || name == "chunks_head" {
			if !entry.IsDir() {
				return fmt.Errorf("expected TSDB directory %s", name)
			}
			dirs = append(dirs, name)
		}
	}
	if len(dirs) == 0 {
		return nil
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
	var source, scratch int64
	for _, name := range dirs {
		size, err := fileutil.DirSize(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		source += size
		if _, err := ulid.Parse(name); err != nil {
			scratch += size
		}
	}
	available, capacity, err := migrationSpace(dir)
	if err != nil {
		return err
	}
	logger.Info("Checking migration space", "write_bytes_per_second", migrationLimiter.Limit(), "source_bytes", source, "scratch_bytes", scratch, "available_bytes", available, "capacity_bytes", capacity)
	if err := checkMigrationSpace(available, capacity, uint64(source+scratch)); err != nil {
		return err
	}
	if err := os.Mkdir(tmp, 0700); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(tmp)) }()
	if err := os.WriteFile(filepath.Join(tmp, ".migration-owned"), nil, 0600); err != nil {
		return err
	}
	// Normal recovery can repair WAL and head files. Only immutable block contents can share storage.
	budget := &migrationIO{dir: dir, logger: logger, lastLog: time.Now()}
	buf := make([]byte, migrationLimiter.Burst())
	for _, name := range dirs {
		logger.Info("Staging TSDB directory", "directory", name)
		if err := budget.stage(tmp, name, buf); err != nil {
			return err
		}
	}
	logger.Info("Replaying Prometheus WAL", "elapsed", time.Since(start))
	src.SeriesLifecycleCallback = nil
	src.BlocksToDelete = func([]*tsdb.Block) map[ulid.ULID]struct{} { return nil }
	reg := prometheus.NewRegistry()
	db, err := tsdb.Open(tmp, logger, reg, &src, nil)
	if err != nil {
		return err
	}
	db.DisableCompactions()
	logger.Info("Importing recovered TSDB", "head_series", db.Head().NumSeries(), "blocks", len(db.Blocks()), "elapsed", time.Since(start))
	opts.SeriesLifecycleCallback = nil
	opts.InitialCheckpoint = nil
	dst, err := OpenEngine(tmp, tenantID, opts)
	if err != nil {
		return errors.Join(err, db.Close())
	}
	if err := errors.Join(dst.importTSDB(db, reg, budget), db.Close()); err != nil {
		return errors.Join(err, dst.Abandon())
	}
	logger.Info("Compacting imported series", "series", dst.NumSeries(), "elapsed", time.Since(start))
	if err := dst.Compact(context.Background()); err != nil {
		return errors.Join(err, dst.Abandon())
	}
	checkpoint, err := offsets()
	if err != nil {
		return errors.Join(err, dst.Abandon())
	}
	available, capacity, err = migrationSpace(dir)
	if err != nil {
		return errors.Join(err, dst.Abandon())
	}
	logger.Info("Writing migration checkpoint", "available_bytes", available, "elapsed", time.Since(start))
	if err := checkMigrationSpace(available, capacity, 0); err != nil {
		return errors.Join(err, dst.Abandon())
	}
	dst.compactionLock.Lock()
	err = dst.store.writeSnapshot(snapshotPlan{checkpoint: checkpoint, engineState: dst.encodeState(), migration: budget})
	dst.compactionLock.Unlock()
	if err := errors.Join(err, dst.Abandon()); err != nil {
		return err
	}
	logger.Info("Publishing migration checkpoint", "elapsed", time.Since(start), "paced_bytes", budget.bytes)
	if err = os.Rename(filepath.Join(tmp, storeDirName), filepath.Join(dir, storeDirName)); err != nil {
		return err
	}
	return syncDirectory(dir)
}

func (e *Engine) importTSDB(db *tsdb.DB, reg *prometheus.Registry, budget *migrationIO) (err error) {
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
	q, err := db.Querier(math.MinInt64, math.MaxInt64)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, q.Close()) }()
	all := labels.MustNewMatcher(labels.MatchEqual, "", "")
	set := q.Select(ctx, true, nil, all)
	var pairs [][2]string
	var it chunkenc.Iterator
	var written uint64
	paceChunks := func() error {
		var total uint64
		for _, shard := range e.store.shards {
			files, _ := shard.disk.State()
			for _, f := range files {
				total += f.Written
			}
		}
		err := budget.wait(total - written)
		written = total
		return err
	}
	for set.Next() {
		s := set.At()
		it = s.Iterator(it)
		typ := it.Next()
		if typ == chunkenc.ValNone {
			if err := it.Err(); err != nil {
				return err
			}
			continue
		}
		// The merged query yields each series in timestamp order, including samples outside the live append window.
		ls := s.Labels()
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
		mint, maxt := it.AtT(), it.AtT()
		for ; typ != chunkenc.ValNone; typ = it.Next() {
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
		e.commitTimes(mint, maxt)
		budget.series++
		if budget.series%1024 == 0 {
			if err := paceChunks(); err != nil {
				return err
			}
		}
	}
	if err := set.Err(); err != nil {
		return err
	}
	if err := paceChunks(); err != nil {
		return err
	}
	budget.logger.Info("Imported TSDB samples", "series", budget.series, "samples", budget.samples, "chunk_bytes", written)
	if e.opts.MaxExemplars <= 0 {
		return nil
	}
	eq, err := db.ExemplarQuerier(ctx)
	if err != nil {
		return err
	}
	results, err := eq.Select(math.MinInt64, math.MaxInt64, []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".*")})
	if err != nil {
		return err
	}
	a := e.Appender(ctx)
	for _, r := range results {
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
	dir                    string
	logger                 *slog.Logger
	lastLog                time.Time
	series, samples, bytes uint64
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
		if err := migrationLimiter.WaitN(context.Background(), int(batch)); err != nil {
			return err
		}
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

func (m *migrationIO) stage(tmp, name string, buf []byte) error {
	dir := m.dir
	_, blockErr := ulid.Parse(name)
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
		if blockErr == nil && (d.Name() == "index" || filepath.Base(filepath.Dir(path)) == "chunks") {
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
		_, err = io.CopyBuffer(migrationWriter{out, m}, struct{ io.Reader }{in}, buf)
		return err
	})
}
