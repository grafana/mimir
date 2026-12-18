// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/prometheus/prometheus/model/exemplar"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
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
	require.NoError(t, os.WriteFile(filepath.Join(stale, ".migration-owned"), nil, 0600))
	fail := func() ([]byte, error) { return nil, os.ErrPermission }
	require.ErrorIs(t, MigratePrometheus(dir, "tenant", opts, *src, nil, fail), os.ErrPermission)
	require.NoDirExists(t, stale)
	require.NoDirExists(t, filepath.Join(dir, storeDirName))
	checkpoint := []byte(`{"kafka-offset.json":42}`)
	require.NoError(t, MigratePrometheus(dir, "tenant", opts, *src, nil, func() ([]byte, error) { return checkpoint, nil }))
	require.NoError(t, MigratePrometheus(dir, "tenant", opts, *src, nil, fail))
	require.DirExists(t, filepath.Join(dir, "wal"))
	e, err := OpenEngine(dir, "tenant", opts)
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
	data[7] ^= 1
	require.NoError(t, os.WriteFile(segment, data, 0600))
	require.Error(t, MigratePrometheus(dir, "tenant", EngineOptions{}, *tsdb.DefaultOptions(), nil, func() ([]byte, error) { return []byte("{}"), nil }))
	require.NoDirExists(t, filepath.Join(dir, storeDirName))
	unchanged, err := os.ReadFile(segment)
	require.NoError(t, err)
	require.Equal(t, data, unchanged)
}
