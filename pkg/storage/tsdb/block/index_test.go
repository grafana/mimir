// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/thanos-io/thanos/blob/main/pkg/block/index_test.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Thanos Authors.

package block

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/encoding"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/stretchr/testify/require"
)

func TestHealthStats_AnyErr(t *testing.T) {
	testCases := []struct {
		name          string
		stats         HealthStats
		expectSuccess bool
	}{
		{
			name: "critical error",
			stats: HealthStats{
				IndexFormat:           index.FormatV2,
				OutsideChunks:         1,
				CompleteOutsideChunks: 1,
			},
			expectSuccess: false,
		},
		{
			name: "invalid index version",
			stats: HealthStats{
				IndexFormat: index.FormatV1,
			},
			expectSuccess: false,
		},
		{
			name: "issue 347 outside chunks",
			stats: HealthStats{
				IndexFormat:           index.FormatV2,
				OutsideChunks:         1,
				Issue347OutsideChunks: 1,
			},
			expectSuccess: false,
		},
		{
			name: "out of order labels",
			stats: HealthStats{
				IndexFormat:      index.FormatV2,
				OutOfOrderLabels: 1,
			},
			expectSuccess: false,
		},

		{
			name: "out of order chunks",
			stats: HealthStats{
				IndexFormat:      index.FormatV2,
				TotalSeries:      100,
				OutOfOrderSeries: 50,
				OutOfOrderChunks: 10,
			},
			expectSuccess: false,
		},
		{
			name: "success",
			stats: HealthStats{
				IndexFormat: index.FormatV2,
			},
			expectSuccess: true,
		},
		{
			name:          "V4 index",
			stats:         HealthStats{IndexFormat: index.FormatV4},
			expectSuccess: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.stats.AnyErr()
			if tc.expectSuccess {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestRewrite(t *testing.T) {
	const excludeTime int64 = 600

	ctx := context.Background()

	tmpDir := t.TempDir()

	b, err := CreateBlock(ctx, tmpDir, []labels.Labels{
		labels.FromStrings("a", "1"),
		labels.FromStrings("a", "2"),
		labels.FromStrings("a", "3"),
		labels.FromStrings("a", "4"),
		labels.FromStrings("a", "1", "b", "1"),
	}, 150, 0, 1000, labels.EmptyLabels())
	require.NoError(t, err)

	ir, err := index.NewFileReader(filepath.Join(tmpDir, b.String(), IndexFilename), index.DecodePostingsRaw)
	require.NoError(t, err)

	defer func() { require.NoError(t, ir.Close()) }()

	cr, err := chunks.NewDirReader(filepath.Join(tmpDir, b.String(), "chunks"), nil)
	require.NoError(t, err)

	defer func() { require.NoError(t, cr.Close()) }()

	m := &Meta{
		BlockMeta: tsdb.BlockMeta{ULID: ULID(1)},
		Thanos:    ThanosMeta{},
	}

	require.NoError(t, os.MkdirAll(filepath.Join(tmpDir, m.ULID.String()), os.ModePerm))
	iw, err := index.NewWriter(ctx, filepath.Join(tmpDir, m.ULID.String(), IndexFilename))
	require.NoError(t, err)
	defer iw.Close()

	cw, err := chunks.NewWriter(filepath.Join(tmpDir, m.ULID.String()))
	require.NoError(t, err)

	defer cw.Close()

	totalChunks := 0
	ignoredChunks := 0
	require.NoError(t, rewrite(ctx, log.NewNopLogger(), ir, cr, iw, cw, m, false, []ignoreFnType{func(_, _ int64, _ *chunks.Meta, curr *chunks.Meta) (bool, error) {
		totalChunks++
		if curr.OverlapsClosedInterval(excludeTime, excludeTime) {
			// Ignores all chunks that overlap with the excludeTime. excludeTime was randomly selected inside the block.
			ignoredChunks++
			return true, nil
		}
		return false, nil
	}}))
	require.Equal(t, uint64(5), m.Stats.NumSeries)
	require.Equal(t, uint64(269), m.Stats.NumSamples)
	require.Equal(t, uint64(66), m.Stats.NumFloatSamples)
	require.Equal(t, uint64(203), m.Stats.NumHistogramSamples)
	require.Greater(t, ignoredChunks, 0)           // Sanity check.
	require.Greater(t, totalChunks, ignoredChunks) // Sanity check.

	require.NoError(t, iw.Close())
	require.NoError(t, cw.Close())

	ir2, err := index.NewFileReader(filepath.Join(tmpDir, m.ULID.String(), IndexFilename), index.DecodePostingsRaw)
	require.NoError(t, err)

	defer func() { require.NoError(t, ir2.Close()) }()

	n, v := index.AllPostingsKey()
	all, err := ir2.Postings(ctx, n, v)
	require.NoError(t, err)

	resultChunks := 0
	for p := ir2.SortedPostings(ctx, all); p.Next(); {
		var builder labels.ScratchBuilder
		var chks []chunks.Meta

		require.NoError(t, ir2.Series(p.At(), &builder, &chks))
		for _, chkMeta := range chks {
			require.NoError(t, err)
			require.True(t, chkMeta.MinTime > excludeTime || chkMeta.MaxTime < excludeTime)
		}
		resultChunks += len(chks)
	}
	require.Equal(t, totalChunks-ignoredChunks, resultChunks)
}

func ULID(i int) ulid.ULID { return ulid.MustNew(uint64(i), nil) }

func TestUpdateStatsCountsSamplesByEncoding(t *testing.T) {
	xorChunk := chunkenc.NewXORChunk()
	xor2Chunk := chunkenc.NewXOR2Chunk()
	histChunk := chunkenc.NewHistogramChunk()
	floatHistChunk := chunkenc.NewFloatHistogramChunk()
	histSTChunk := chunkenc.NewHistogramSTChunk()
	floatHistSTChunk := chunkenc.NewFloatHistogramSTChunk()

	app, err := xorChunk.Appender()
	require.NoError(t, err)
	app.Append(0, 1000, 1.0)
	app.Append(0, 2000, 2.0)

	app2, err := xor2Chunk.Appender()
	require.NoError(t, err)
	app2.Append(0, 3000, 3.0)

	histApp, err := histChunk.Appender()
	require.NoError(t, err)
	_, _, _, err = histApp.AppendHistogram(nil, 0, 4000, &histogram.Histogram{Count: 5, Sum: 10}, false)
	require.NoError(t, err)

	floatHistApp, err := floatHistChunk.Appender()
	require.NoError(t, err)
	_, _, _, err = floatHistApp.AppendFloatHistogram(nil, 0, 5000, &histogram.FloatHistogram{Count: 5, Sum: 10}, true)
	require.NoError(t, err)

	histSTApp, err := histSTChunk.Appender()
	require.NoError(t, err)
	_, _, _, err = histSTApp.AppendHistogram(nil, 5000, 6000, &histogram.Histogram{Count: 5, Sum: 10}, false)
	require.NoError(t, err)

	floatHistSTApp, err := floatHistSTChunk.Appender()
	require.NoError(t, err)
	_, _, _, err = floatHistSTApp.AppendFloatHistogram(nil, 6000, 7000, &histogram.FloatHistogram{Count: 5, Sum: 10}, true)
	require.NoError(t, err)

	chks := []chunks.Meta{
		{Chunk: xorChunk},
		{Chunk: xor2Chunk},
		{Chunk: histChunk},
		{Chunk: floatHistChunk},
		{Chunk: histSTChunk},
		{Chunk: floatHistSTChunk},
	}

	var stats tsdb.BlockStats
	updateStats(&stats, 1, chks)

	require.Equal(t, uint64(6), stats.NumChunks)
	require.Equal(t, uint64(7), stats.NumSamples)
	require.Equal(t, uint64(3), stats.NumFloatSamples)
	require.Equal(t, uint64(4), stats.NumHistogramSamples)
}

func TestGatherBlockHealthStats_IndexV4(t *testing.T) {
	dir := t.TempDir()
	w, err := index.NewWriterWithOptions(t.Context(), filepath.Join(dir, IndexFilename), index.WriterOptions{FormatVersion: index.FormatV4})
	require.NoError(t, err)
	require.NoError(t, w.AddSymbol("job"))
	require.NoError(t, w.AddSymbol("test"))
	require.NoError(t, w.AddSeries(0, labels.FromStrings("job", "test"), chunks.Meta{Ref: 0, MinTime: 0, MaxTime: 9}))
	require.NoError(t, w.Close())
	stats, err := GatherBlockHealthStats(t.Context(), log.NewNopLogger(), dir, 0, 10, false)
	require.NoError(t, err)
	require.NoError(t, stats.AnyErr())
	require.Equal(t, index.FormatV4, stats.IndexFormat)
	require.Equal(t, int64(1), stats.TotalSeries)
	// The 25-byte symbol table is followed by a 13-byte sampled directory.
	require.Equal(t, uint64(38), stats.SymbolTableSize)
}

func TestVerifyBlock_V4CorruptLabelPage(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()

	cw, err := chunks.NewWriter(filepath.Join(dir, ChunksDirname))
	require.NoError(t, err)
	c := chunkenc.NewXORChunk()
	app, err := c.Appender()
	require.NoError(t, err)
	app.Append(0, 0, 1)
	app.Append(0, 9, 2)
	metas := []chunks.Meta{{Chunk: c, MinTime: 0, MaxTime: 9}}
	require.NoError(t, cw.WriteChunks(metas...))
	require.NoError(t, cw.Close())

	indexPath := filepath.Join(dir, IndexFilename)
	w, err := index.NewWriterWithOptions(ctx, indexPath, index.WriterOptions{FormatVersion: index.FormatV4})
	require.NoError(t, err)
	require.NoError(t, w.AddSymbol("job"))
	require.NoError(t, w.AddSymbol("test"))
	require.NoError(t, w.AddSeries(0, labels.FromStrings("job", "test"), metas...))
	require.NoError(t, w.Close())
	require.NoError(t, VerifyBlock(ctx, log.NewNopLogger(), dir, 0, 10, true))

	raw, err := os.ReadFile(indexPath)
	require.NoError(t, err)
	toc, err := index.NewTOCFromByteSlice(realByteSlice(raw))
	require.NoError(t, err)
	root := binary.BigEndian.Uint64(raw[toc.PostingsTable+8:])
	// The last page before the directory belongs to job, after the all-postings page.
	raw[root-1] ^= 1
	require.NoError(t, os.WriteFile(indexPath, raw, 0600))

	r, err := index.NewFileReader(indexPath, index.DecodePostingsRaw)
	require.NoError(t, err)
	_, err = r.Postings(ctx, "job", "test")
	require.ErrorIs(t, err, encoding.ErrInvalidChecksum)
	require.NoError(t, r.Close())
	require.ErrorIs(t, VerifyBlock(ctx, log.NewNopLogger(), dir, 0, 10, true), encoding.ErrInvalidChecksum)
}
