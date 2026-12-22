// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"

	"github.com/grafana/mimir/pkg/storage/indexheader"
	streamindex "github.com/grafana/mimir/pkg/storage/indexheader/index"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
)

func TestOpenIndexHeader_V4BinaryFormatV2WithoutLocalIndex(t *testing.T) {
	ctx := t.Context()
	sourceDir := t.TempDir()
	id := ulid.MustNew(1, nil)
	srcBlockDir := filepath.Join(sourceDir, id.String())
	require.NoError(t, os.MkdirAll(srcBlockDir, 0755))

	// Build a real TSDB index v4 block + SparseFormatV2 sidecar.
	indexPath := filepath.Join(srcBlockDir, block.IndexFilename)
	w, err := index.NewWriterWithOptions(ctx, indexPath, index.WriterOptions{FormatVersion: index.FormatV4})
	require.NoError(t, err)
	syms := []string{"job", "pod", "prod"}
	for i := range 100 {
		syms = append(syms, fmt.Sprintf("pod-%04d", i))
	}
	slices.Sort(syms)
	for _, s := range syms {
		require.NoError(t, w.AddSymbol(s))
	}
	for i := range 100 {
		require.NoError(t, w.AddSeries(storage.SeriesRef(i), labels.FromStrings("job", "prod", "pod", fmt.Sprintf("pod-%04d", i))))
	}
	require.NoError(t, w.Close())
	require.NoError(t, indexheader.BuildAndWriteSparseHeaderFromTSDBIndex(ctx, id, sourceDir, 32, log.NewNopLogger()))

	rawIndex, err := os.ReadFile(indexPath)
	require.NoError(t, err)
	rawSparse, err := os.ReadFile(filepath.Join(srcBlockDir, block.SparseIndexHeaderFilename))
	require.NoError(t, err)

	// Populate a local store-gateway-style directory containing ONLY index-header-v2 + sparse-index-header (no index).
	bkt := objstore.NewInMemBucket()
	require.NoError(t, bkt.Upload(ctx, id.String()+"/index", bytes.NewReader(rawIndex)))
	require.NoError(t, bkt.Upload(ctx, id.String()+"/"+block.SparseIndexHeaderFilename, bytes.NewReader(rawSparse)))
	cacheDir := t.TempDir()
	r, err := indexheader.NewStreamBinaryReader(
		ctx, id, objstore.WithNoopInstr(bkt), cacheDir,
		indexheader.Config{Version: indexheader.BinaryFormatV2},
		streamindex.SamplingConfig{Factor: 32},
		log.NewNopLogger(), indexheader.NewStreamBinaryReaderMetrics(nil),
	)
	require.NoError(t, err)
	require.NoError(t, r.Close())

	localBlockDir := filepath.Join(cacheDir, id.String())
	require.NoFileExists(t, filepath.Join(localBlockDir, block.IndexFilename))

	headers, err := indexheader.IndexHeadersOnDisk(localBlockDir)
	require.NoError(t, err)
	require.Len(t, headers, 1)
	require.Equal(t, indexheader.BinaryFormatV2, headers[0].Version)

	analyzer, info, err := openIndexHeader(localBlockDir, headers[0])
	require.NoError(t, err)
	defer analyzer.Close()

	ver, err := analyzer.IndexVersion(ctx)
	require.NoError(t, err)
	require.Equal(t, index.FormatV4, ver)
	require.Equal(t, indexheader.BinaryFormatV2, info.IndexHeaderVersion)
	require.Positive(t, info.SymbolsSize)
	require.Zero(t, info.PostingsTableSize)

	v4Analyzer, ok := analyzer.(*indexHeaderAnalyzer)
	require.True(t, ok)
	v4Stats, ok := v4Analyzer.V4LabelStats()
	require.True(t, ok)
	dirLabelStats := labelStatsFromV4Directory(v4Stats)

	// Compare directory-derived stats directly against full-index analysis on the same V4 block.
	fullAnalyzer, _, err := openFullIndex(indexPath, int64(len(rawIndex)))
	require.NoError(t, err)
	defer fullAnalyzer.Close()
	fullLabelStats := analyzeLabelCardinality(ctx, fullAnalyzer)

	require.False(t, fullLabelStats.EncodedPageBytesOnly)
	require.True(t, dirLabelStats.EncodedPageBytesOnly)
	require.Equal(t, fullLabelStats.TotalLabels, dirLabelStats.TotalLabels)
	require.Equal(t, fullLabelStats.TotalLabelValues, dirLabelStats.TotalLabelValues)
	require.Equal(t, fullLabelStats.CardinalityHist, dirLabelStats.CardinalityHist)
	require.Len(t, dirLabelStats.Labels, len(fullLabelStats.Labels))

	require.Equal(t, "pod", dirLabelStats.Labels[0].Name)
	require.Equal(t, 100, dirLabelStats.Labels[0].Cardinality)
	require.Equal(t, int64(800), fullLabelStats.Labels[0].TotalValueBytes)
	require.Zero(t, dirLabelStats.Labels[0].TotalValueBytes)
	require.Greater(t, dirLabelStats.Labels[0].EncodedPageBytes, fullLabelStats.Labels[0].TotalValueBytes)

	require.Equal(t, "job", dirLabelStats.Labels[1].Name)
	require.Equal(t, 1, dirLabelStats.Labels[1].Cardinality)
	require.Equal(t, int64(4), fullLabelStats.Labels[1].TotalValueBytes)
	require.Zero(t, dirLabelStats.Labels[1].TotalValueBytes)
	require.Greater(t, dirLabelStats.Labels[1].EncodedPageBytes, fullLabelStats.Labels[1].TotalValueBytes)

	// CLI rendering must distinguish encoded page sizes from raw label-value sizes.
	var fullOut, dirOut bytes.Buffer
	printLabelStats(ctx, &fullOut, fullLabelStats)
	printLabelStats(ctx, &dirOut, dirLabelStats)
	require.Contains(t, fullOut.String(), "800 bytes")
	require.NotContains(t, fullOut.String(), "encoded page bytes")
	require.Contains(t, dirOut.String(), fmt.Sprintf("%d encoded page bytes", dirLabelStats.Labels[0].EncodedPageBytes))
	require.NotContains(t, dirOut.String(), "800 bytes")
}

func TestOpenIndexHeader_UnsupportedVersion(t *testing.T) {
	// Exercise the IndexHeadersOnDisk -> openIndexHeader path with a version number
	// whose low byte would truncate to BinaryFormatV1 (257 & 0xff == 1).
	id := ulid.MustNew(2, nil)
	blockDir := filepath.Join(t.TempDir(), id.String())
	require.NoError(t, os.MkdirAll(blockDir, 0755))

	headerPath := filepath.Join(blockDir, "index-header-v257")
	origContent := []byte("unsupported future header")
	require.NoError(t, os.WriteFile(headerPath, origContent, 0644))

	headers, err := indexheader.IndexHeadersOnDisk(blockDir)
	require.NoError(t, err)
	require.Len(t, headers, 1)
	require.Equal(t, 257, headers[0].Version)

	analyzer, info, err := openIndexHeader(blockDir, headers[0])
	require.Error(t, err)
	require.ErrorContains(t, err, "unsupported index-header")
	require.Nil(t, analyzer)
	require.Nil(t, info)

	// Rejecting early must not invoke reader rebuild or modify files on disk.
	gotContent, err := os.ReadFile(headerPath)
	require.NoError(t, err)
	require.Equal(t, origContent, gotContent)
	entries, err := os.ReadDir(blockDir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
}
