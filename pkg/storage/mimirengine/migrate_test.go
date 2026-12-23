// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/exemplar"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/stretchr/testify/require"
)

func TestMigrationSpace(t *testing.T) {
	require.NoError(t, checkMigrationSpace(60, 100, 50))
	require.Error(t, checkMigrationSpace(59, 100, 50))
	require.Error(t, checkMigrationSpace(9, 100, 0))
}

func TestMigratePrometheus(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()
	p := openPrometheus(t, dir, differentialOptions{oooWindowMs: 10000, maxExemplars: 10}, nil)
	ls := labels.FromStrings("__name__", "up")
	a := p.Appender(ctx)
	_, err := a.Append(0, ls, 0, 1000, 1, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	require.NoError(t, a.Commit())
	require.NoError(t, p.db.CompactHead(tsdb.NewRangeHead(p.db.Head(), 0, chunkRangeMs-1)))
	a = p.Appender(ctx)
	ref, err := a.Append(0, ls, 0, 2*chunkRangeMs+5000, 2, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	ex := exemplar.Exemplar{Labels: labels.FromStrings("trace_id", "abc"), Ts: 2*chunkRangeMs + 5000, HasTs: true, Value: 2}
	_, err = a.AppendExemplars(ref, ls, []exemplar.Exemplar{ex})
	require.NoError(t, err)
	_, err = a.Append(0, labels.FromStrings("__name__", "hist"), 0, 2*chunkRangeMs+5000, 0, &histogram.Histogram{Count: 1, ZeroCount: 1}, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	_, err = a.Append(0, labels.FromStrings("__name__", "float_hist"), 0, 2*chunkRangeMs+5000, 0, nil, &histogram.FloatHistogram{Count: 1.5, ZeroCount: 1.5}, storage.AppendV2Options{})
	require.NoError(t, err)
	require.NoError(t, a.Commit())
	a = p.Appender(ctx)
	_, err = a.Append(0, ls, 0, 2*chunkRangeMs+1000, 3, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	require.NoError(t, a.Commit())
	m := labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".+")
	want := querySamples(t, p, 0, 3*chunkRangeMs, nil, m)
	require.Len(t, want, 3)
	require.NoError(t, p.Close())
	src := tsdb.DefaultOptions()
	src.EnableExemplarStorage = true
	src.MaxExemplars = 10
	src.OutOfOrderTimeWindow = 10000
	opts := EngineOptions{Checkpoints: true, MaxExemplars: 10, OutOfOrderTimeWindowMs: 10000}
	stale := filepath.Join(dir, ".mimirengine-migration.tmp")
	require.NoError(t, os.Mkdir(stale, 0700))
	require.NoError(t, os.WriteFile(stale+".owned", nil, 0600))
	fail := func() ([]byte, error) { return nil, os.ErrPermission }
	_, err = OpenEngineWithMigration(dir, "tenant", opts, *src, math.MinInt64, nil, fail)
	require.ErrorIs(t, err, os.ErrPermission)
	require.NoDirExists(t, stale)
	require.NoDirExists(t, filepath.Join(dir, storeDirName))
	checkpoint := []byte(`{"kafka-offset.json":42}`)
	e, err := OpenEngineWithMigration(dir, "tenant", opts, *src, math.MinInt64, nil, func() ([]byte, error) { return checkpoint, nil })
	require.NoError(t, err)
	require.Equal(t, dir, e.Dir())
	require.Equal(t, want, querySamples(t, e, 0, 3*chunkRangeMs, nil, m))
	require.NoError(t, e.Checkpoint(ctx, checkpoint, 0))
	require.NoError(t, e.Abandon())
	require.DirExists(t, filepath.Join(dir, "wal"))
	e, err = OpenEngineWithMigration(dir, "tenant", opts, *src, math.MinInt64, nil, fail)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, e.Abandon()) })
	require.Equal(t, checkpoint, e.RestoredCheckpoint())
	require.Equal(t, want, querySamples(t, e, 0, 3*chunkRangeMs, nil, m))
	eq, err := e.ExemplarQuerier(ctx)
	require.NoError(t, err)
	got, err := eq.Select(0, 3*chunkRangeMs, []*labels.Matcher{m})
	require.NoError(t, err)
	require.Equal(t, []exemplar.QueryResult{{SeriesLabels: ls, Exemplars: []exemplar.Exemplar{ex}}}, got)
}

func TestMigrationStagesSegmentsWithoutCopying(t *testing.T) {
	dir := t.TempDir()
	tmp := t.TempDir()
	budget := migrationIO{dir: dir, lastLog: time.Now()}
	for _, name := range []string{"wal", "wbl", "chunks_head"} {
		paths := []string{filepath.Join(name, "00000001")}
		if name == "wal" {
			paths = append(paths, filepath.Join(name, "checkpoint.00000000", "00000000"))
		}
		for _, path := range paths {
			require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(dir, path)), 0700))
			require.NoError(t, os.WriteFile(filepath.Join(dir, path), []byte("segment"), 0600))
		}
		require.NoError(t, budget.stage(tmp, name))
		for _, path := range paths {
			src, err := os.Stat(filepath.Join(dir, path))
			require.NoError(t, err)
			dst, err := os.Stat(filepath.Join(tmp, path))
			require.NoError(t, err)
			require.True(t, os.SameFile(src, dst))
		}
	}
	require.Zero(t, budget.bytes)
}

func TestMigratePrometheusCorruptWAL(t *testing.T) {
	dir := t.TempDir()
	p := openPrometheus(t, dir, differentialOptions{}, nil)
	a := p.Appender(t.Context())
	_, err := a.Append(0, labels.FromStrings("__name__", "up"), 0, 1, 1, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	require.NoError(t, a.Commit())
	require.NoError(t, p.Close())
	segment := filepath.Join(dir, "wal", "00000000")
	data, err := os.ReadFile(segment)
	require.NoError(t, err)
	// Repair deletes subsequent segments and replaces the damaged segment.
	next := filepath.Join(dir, "wal", "00000001")
	require.NoError(t, os.WriteFile(next, data, 0600))
	data[7] ^= 1
	require.NoError(t, os.WriteFile(segment, data, 0600))
	_, openErr := OpenEngineWithMigration(dir, "tenant", EngineOptions{}, *tsdb.DefaultOptions(), math.MinInt64, nil, func() ([]byte, error) { return []byte("{}"), nil })
	require.ErrorContains(t, openErr, "refusing to migrate repaired TSDB")
	require.NoDirExists(t, filepath.Join(dir, storeDirName))
	unchanged, err := os.ReadFile(segment)
	require.NoError(t, err)
	require.Equal(t, data, unchanged)
	data[7] ^= 1
	unchanged, err = os.ReadFile(next)
	require.NoError(t, err)
	require.Equal(t, data, unchanged)
}

func TestMigratePrometheusLookback(t *testing.T) {
	for _, compact := range []bool{false, true} {
		t.Run(fmt.Sprintf("compact=%t", compact), func(t *testing.T) {
			dir := t.TempDir()
			p := openPrometheus(t, dir, differentialOptions{maxExemplars: 10}, nil)
			ls := labels.FromStrings("__name__", "up", "job", "test")
			a := p.Appender(t.Context())
			for _, ts := range []int64{999, 1000, 1001} {
				ref, err := a.Append(0, ls, 0, ts, float64(ts), nil, nil, storage.AppendV2Options{})
				require.NoError(t, err)
				_, err = a.AppendExemplars(ref, ls, []exemplar.Exemplar{{Labels: labels.FromStrings("trace_id", "abc"), Ts: ts, HasTs: true, Value: float64(ts)}})
				require.NoError(t, err)
			}
			_, err := a.Append(0, labels.FromStrings("__name__", "expired", "old", "only"), 0, 999, 1, nil, nil, storage.AppendV2Options{})
			require.NoError(t, err)
			require.NoError(t, a.Commit())
			if compact {
				require.NoError(t, p.db.CompactHead(tsdb.NewRangeHead(p.db.Head(), 0, 1000)))
			}
			m := labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".+")
			want := querySamples(t, p, 1000, 2000, nil, m)
			require.Len(t, want, 1)
			require.NoError(t, p.Close())
			src := tsdb.DefaultOptions()
			src.EnableExemplarStorage = true
			src.MaxExemplars = 10
			opts := EngineOptions{MaxExemplars: 10, Checkpoints: true}
			e, err := OpenEngineWithMigration(dir, "tenant", opts, *src, 1000, nil, func() ([]byte, error) { return []byte("{}"), nil })
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, e.Abandon()) })
			require.Equal(t, want, querySamples(t, e, 0, 2000, nil, m))
			eq, err := e.ExemplarQuerier(t.Context())
			require.NoError(t, err)
			got, err := eq.Select(0, 2000, []*labels.Matcher{m})
			require.NoError(t, err)
			require.Len(t, got, 1)
			if compact {
				// Prometheus skips exemplars below the WAL replay cutoff.
				require.Len(t, got[0].Exemplars, 1)
				require.Equal(t, int64(1001), got[0].Exemplars[0].Ts)
			} else {
				require.Len(t, got[0].Exemplars, 2)
				require.Equal(t, int64(1000), got[0].Exemplars[0].Ts)
			}
			check := migrationCheck{names: map[string]struct{}{metricNameLabel: {}, "job": {}}, metrics: map[string]struct{}{"up": {}}, series: ls, timestamp: 1000, minTime: 1000, maxTime: 1001, typ: chunkenc.ValFloat, f: 999}
			require.ErrorContains(t, check.verify(e), "sample mismatch")
			check.metrics = map[string]struct{}{"wrong": {}}
			require.ErrorContains(t, check.verify(e), "metric names differ")
			delete(check.names, "job")
			require.ErrorContains(t, check.verify(e), "label names differ")
		})
	}
}

func TestMigratePrometheusEmptyWindow(t *testing.T) {
	dir := t.TempDir()
	p := openPrometheus(t, dir, differentialOptions{}, nil)
	a := p.Appender(t.Context())
	_, err := a.Append(0, labels.FromStrings("__name__", "expired"), 0, 999, 1, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	require.NoError(t, a.Commit())
	require.NoError(t, p.Close())
	segment := filepath.Join(dir, "wal", "00000000")
	original, err := os.ReadFile(segment)
	require.NoError(t, err)
	opts := EngineOptions{}
	e, err := OpenEngineWithMigration(dir, "tenant", opts, *tsdb.DefaultOptions(), 1000, nil, func() ([]byte, error) { return []byte("{}"), nil })
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, e.Abandon()) })
	require.Zero(t, e.NumSeries())
	require.True(t, e.Restored())
	unchanged, err := os.ReadFile(segment)
	require.NoError(t, err)
	require.Equal(t, original, unchanged)
	require.NoFileExists(t, filepath.Join(dir, "wal", "00000001"))
}

func TestMigratePrometheusAmbiguousDirectory(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "wal"), 0700))
	require.NoError(t, os.Mkdir(filepath.Join(dir, storeDirName), 0700))
	_, openErr := OpenEngineWithMigration(dir, "tenant", EngineOptions{}, *tsdb.DefaultOptions(), 0, nil, nil)
	require.ErrorContains(t, openErr, "empty engine directory")
}

func TestMigrationXOR2(t *testing.T) {
	dir := t.TempDir()
	src := tsdb.DefaultOptions()
	src.FloatChunkEncoding = chunkenc.EncXOR2
	db, err := tsdb.Open(dir, nil, nil, src, nil)
	require.NoError(t, err)
	db.DisableCompactions()
	ls := labels.FromStrings("__name__", "up")
	for _, ts := range []int64{100, 200, 300, chunkRangeMs + 1} {
		a := db.Appender(t.Context())
		_, err = a.Append(0, ls, ts, float64(ts))
		require.NoError(t, err)
		require.NoError(t, a.Commit())
		if ts == 300 {
			require.NoError(t, db.CompactHead(tsdb.NewRangeHead(db.Head(), 0, chunkRangeMs-1)))
		}
	}
	require.NoError(t, db.Close())
	opts := EngineOptions{Checkpoints: true}
	e, err := OpenEngineWithMigration(dir, "tenant", opts, *src, 200, nil, func() ([]byte, error) { return []byte("{}"), nil })
	require.NoError(t, err)
	m := labels.MustNewMatcher(labels.MatchEqual, "__name__", "up")
	q, err := e.ChunkQuerier(0, math.MaxInt64)
	require.NoError(t, err)
	set := q.Select(t.Context(), true, nil, m)
	require.True(t, set.Next())
	it := set.At().Iterator(nil)
	require.True(t, it.Next())
	require.Equal(t, chunkenc.EncXOR2, it.At().Chunk.Encoding())
	require.True(t, it.Next())
	require.Equal(t, chunkenc.EncXOR, it.At().Chunk.Encoding())
	require.False(t, it.Next())
	require.NoError(t, it.Err())
	require.NoError(t, set.Err())
	require.NoError(t, q.Close())
	a := e.Appender(t.Context())
	_, err = a.Append(0, ls, 0, chunkRangeMs+2, 2, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	require.NoError(t, a.Commit())
	require.NoError(t, e.Checkpoint(t.Context(), []byte("{}"), 0))
	require.NoError(t, e.Abandon())
	e, err = OpenEngine(dir, "tenant", opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, e.Abandon()) })
	got := querySamples(t, e, 0, math.MaxInt64, nil, m)
	require.Len(t, got, 1)
	require.Len(t, got[0].samples, 4)
	require.Equal(t, int64(200), got[0].samples[0].t)
}
