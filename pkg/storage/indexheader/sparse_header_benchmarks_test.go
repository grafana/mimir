// SPDX-License-Identifier: AGPL-3.0-only

package indexheader

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/tsdb/encoding"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/stretchr/testify/require"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
	streamindex "github.com/grafana/mimir/pkg/storage/indexheader/index"
	"github.com/grafana/mimir/pkg/storage/indexheader/indexheaderpb"
)

// BenchmarkLoadSparseHeader isolates the sparse index-header load path:
// gzipped proto bytes -> in-memory representation used by index-header readers.
// It also reports the retained (live heap) bytes of the loaded representation as "live-B/op".
func BenchmarkLoadSparseHeader(b *testing.B) {
	const sparseSampleFactor = 32

	for _, shape := range []struct {
		name   string
		labels []benchmarkLabelClass
	}{
		{"few-large-labels", []benchmarkLabelClass{{"high_cardinality", 5, 20_000}, {"medium_cardinality", 45, 500}, {"low_cardinality", 100, 3}}},
		{"many-small-labels", []benchmarkLabelClass{{"high_cardinality", 5, 2_000}, {"medium_cardinality", 45, 50}, {"low_cardinality", 1_700, 3}}},
	} {
		b.Run(shape.name, func(b *testing.B) {
			gzBytes := buildBenchmarkGzippedSparseHeader(b, sparseSampleFactor, shape.labels)
			logger := log.NewNopLogger()

			liveBytes, liveObjects := measureLoadedSparseHeaderLiveMemory(b, gzBytes, sparseSampleFactor, logger)

			b.ReportAllocs()
			for b.Loop() {
				_, err := loadSparseHeader(gzBytes, streamindex.SamplingConfig{Factor: sparseSampleFactor}, logger)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(liveBytes, "live-B/op")
			b.ReportMetric(liveObjects, "live-objects/op")
		})
	}
}

// BenchmarkLoadSparseHeaderV2 isolates the TSDB index v4 SparseFormatV2 load path:
// S2-compressed binary sidecar -> pointer-free SparsePostingsDirectoryV4 + SparseSymbols.
func BenchmarkLoadSparseHeaderV2(b *testing.B) {
	const sparseSampleFactor = 32
	_, _, _, sparseV2Bytes := buildTestV4Block(b, 16_384)
	largeSparseV2Bytes := buildBenchmarkSparseHeaderV2(b, sparseSampleFactor, 4, 1024, 32)
	logger := log.NewNopLogger()

	for _, tc := range []struct {
		name     string
		raw      []byte
		sampling streamindex.SamplingConfig
	}{
		{"uncapped", sparseV2Bytes, streamindex.SamplingConfig{Factor: sparseSampleFactor}},
		{"capped-threshold", sparseV2Bytes, streamindex.SamplingConfig{Factor: sparseSampleFactor, CardinalityThreshold: 1024}},
		{"large-uncapped", largeSparseV2Bytes, streamindex.SamplingConfig{Factor: sparseSampleFactor}},
		{"large-capped-threshold", largeSparseV2Bytes, streamindex.SamplingConfig{Factor: sparseSampleFactor, CardinalityThreshold: 1024}},
		{"large-capped-factor", largeSparseV2Bytes, streamindex.SamplingConfig{Factor: 512}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			liveBytes, liveObjects := measureLoadedSparseHeaderLiveMemoryWithSampling(b, tc.raw, tc.sampling, logger)

			b.ReportAllocs()
			for b.Loop() {
				_, err := loadSparseHeader(tc.raw, tc.sampling, logger)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(liveBytes, "live-B/op")
			b.ReportMetric(liveObjects, "live-objects/op")
			b.ReportMetric(float64(len(tc.raw)), "file-B")
		})
	}
}

type benchmarkLabelClass struct {
	namePrefix     string
	count          int
	sampledOffsets int
}

func measureLoadedSparseHeaderLiveMemory(b *testing.B, rawBytes []byte, sparseSampleFactor int, logger log.Logger) (liveBytes, liveObjects float64) {
	return measureLoadedSparseHeaderLiveMemoryWithSampling(b, rawBytes, streamindex.SamplingConfig{Factor: sparseSampleFactor}, logger)
}

func measureLoadedSparseHeaderLiveMemoryWithSampling(b *testing.B, rawBytes []byte, sampling streamindex.SamplingConfig, logger log.Logger) (liveBytes, liveObjects float64) {
	const replicas = 4

	retained := make([]*LoadedSparseHeader, 0, replicas)
	// Run GC twice before each snapshot so sync.Pool victims (e.g. pooled S2 readers)
	// are drained and do not inflate live-B/op.
	runtime.GC()
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	for i := 0; i < replicas; i++ {
		loaded, err := loadSparseHeader(rawBytes, sampling, logger)
		require.NoError(b, err)
		retained = append(retained, loaded)
	}

	runtime.GC()
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(retained)

	return float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)) / replicas,
		float64(int64(after.HeapObjects)-int64(before.HeapObjects)) / replicas
}

// buildBenchmarkSparseHeaderV2 synthesizes a high-cardinality SparseFormatV2 sidecar directly from a
// synthetic PPOT0002 directory so benchmark setup stays fast even at thousands of spans.
func buildBenchmarkSparseHeaderV2(b *testing.B, sampleFactor, numLabels, pagesPerLabel, entriesPerPage int) []byte {
	b.Helper()

	const (
		postStart     = uint64(64)
		entryPostSize = uint64(16)
		fakePageSize  = uint32(1024)
	)
	totalEntries := uint64(numLabels * pagesPerLabel * entriesPerPage)
	tableOrigin := postStart + totalEntries*entryPostSize

	// Build a minimal V4 symbols section on disk containing the sorted label names.
	names := make([]string, numLabels)
	for i := range numLabels {
		names[i] = fmt.Sprintf("high_card_%02d", i)
	}
	var symBody bytes.Buffer
	var u32 [4]byte
	var u64 [8]byte
	var uv [binary.MaxVarintLen64]byte
	binary.BigEndian.PutUint32(u32[:], uint32(len(names)))
	symBody.Write(u32[:])
	for _, name := range names {
		symBody.Write(uv[:binary.PutUvarint(uv[:], uint64(len(name)))])
		symBody.WriteString(name)
	}
	symPayloadLen := uint64(symBody.Len())
	var symDir bytes.Buffer
	binary.BigEndian.PutUint32(u32[:], sparseV2SymbolSamplingFactor)
	symDir.Write(u32[:])
	symDir.Write(uv[:binary.PutUvarint(uv[:], 12)])

	var symSection bytes.Buffer
	binary.BigEndian.PutUint64(u64[:], symPayloadLen)
	symSection.Write(u64[:])
	symSection.Write(symBody.Bytes())
	binary.BigEndian.PutUint32(u32[:], crc32.Checksum(symBody.Bytes(), castagnoliTable))
	symSection.Write(u32[:])
	binary.BigEndian.PutUint32(u32[:], uint32(symDir.Len()))
	symSection.Write(u32[:])
	symSection.Write(symDir.Bytes())
	binary.BigEndian.PutUint32(u32[:], crc32.Checksum(symDir.Bytes(), castagnoliTable))
	symSection.Write(u32[:])

	symPath := filepath.Join(b.TempDir(), "symbols")
	require.NoError(b, os.WriteFile(symPath, symSection.Bytes(), 0600))
	symFactory := streamencoding.NewFileDecbufFactory(symPath)
	b.Cleanup(func() { require.NoError(b, symFactory.Close()) })

	sparseSymbols, err := streamindex.NewSparseSymbolsWithPayloadEnd(len(names), []int{12}, 8+symPayloadLen)
	require.NoError(b, err)
	symTable, err := streamindex.NewSymbolsTableReader(index.FormatV4, symFactory, 0, sparseSymbols)
	require.NoError(b, err)

	// Build a valid PPOT0002 directory with numLabels x pagesPerLabel page descriptors.
	var dirEnc encoding.Encbuf
	dirEnc.PutBE32(uint32(numLabels))
	curPageAbs := tableOrigin + sparseV2PPOTHeaderLen
	curPost := postStart
	for _, name := range names {
		dirEnc.PutUvarintStr(name)
		dirEnc.PutUvarintStr("pod-")
		dirEnc.PutBE32(uint32(pagesPerLabel))
		for p := range pagesPerLabel {
			dirEnc.PutBE64(curPageAbs)
			dirEnc.PutBE32(fakePageSize)
			dirEnc.PutBE32(uint32(entriesPerPage))
			dirEnc.PutBE64(curPost)
			dirEnc.PutUvarintStr(fmt.Sprintf("%06d-workload-instance-%06d-abcdef", p, p))
			curPageAbs += uint64(fakePageSize)
			curPost += uint64(entriesPerPage) * entryPostSize
		}
	}
	dirEnc.PutHash(crc32.New(castagnoliTable))
	dirBytes := dirEnc.Get()

	headerBase := SparseHeaderV2{
		SparseFormatVersion:     SparseFormatV2,
		TSDBIndexVersion:        index.FormatV4,
		SymbolSamplingFactor:    sparseV2SymbolSamplingFactor,
		TSDBPostingsOffset:      postStart,
		TSDBPostingsEndOffset:   tableOrigin,
		TSDBPostingsTableOffset: tableOrigin,
		SourceBlockID:           ulid.MustNew(1, nil),
	}
	encOpts := streamindex.PostingsV4EncodeOptions{
		DirReader:           bytes.NewReader(dirBytes),
		DirSize:             uint64(len(dirBytes)),
		PostingsStart:       postStart,
		PostingsTableOrigin: tableOrigin,
		DirOffsetInTSDB:     curPageAbs,
		TargetSampleFactor:  sampleFactor,
		SymbolsTable:        symTable,
	}
	var mem memWriteSeeker
	require.NoError(b, writeSparseHeaderV2(b.Context(), &mem, headerBase, sparseSymbols, encOpts))
	return mem.buf
}

func BenchmarkWriteSparseHeaderV2_InMemory(b *testing.B) {
	// Benchmarks in-memory SparseFormatV2 reconstruction across increasing symbol counts
	// to verify linear allocation growth in memWriteSeeker + buffered Section 1 encoding.
	var emptyDir encoding.Encbuf
	emptyDir.PutBE32(0)
	emptyDir.PutHash(crc32.New(castagnoliTable))
	emptyDirBytes := emptyDir.Get()

	const tableOrigin = uint64(64)
	headerBase := SparseHeaderV2{
		SparseFormatVersion:     SparseFormatV2,
		TSDBIndexVersion:        index.FormatV4,
		SymbolSamplingFactor:    sparseV2SymbolSamplingFactor,
		TSDBPostingsOffset:      tableOrigin,
		TSDBPostingsEndOffset:   tableOrigin,
		TSDBPostingsTableOffset: tableOrigin,
		SourceBlockID:           ulid.MustNew(1, nil),
	}
	encOpts := streamindex.PostingsV4EncodeOptions{
		DirReader:           bytes.NewReader(emptyDirBytes),
		DirSize:             uint64(len(emptyDirBytes)),
		PostingsStart:       tableOrigin,
		PostingsTableOrigin: tableOrigin,
		DirOffsetInTSDB:     tableOrigin + sparseV2PPOTHeaderLen,
		TargetSampleFactor:  32,
	}

	for _, symbolCount := range []int{100_000, 200_000, 400_000} {
		b.Run(fmt.Sprintf("symbols-%d", symbolCount), func(b *testing.B) {
			numSamples := streamindex.NumSampledSymbols(symbolCount)
			offsets := make([]int, numSamples)
			off := 12
			for i := range numSamples {
				offsets[i] = off
				off += sparseV2SymbolSamplingFactor * 16
			}
			sparseSymbols, err := streamindex.NewSparseSymbolsWithPayloadEnd(symbolCount, offsets, uint64(off))
			require.NoError(b, err)

			var fileBytes int
			b.ReportAllocs()
			for b.Loop() {
				var mem memWriteSeeker
				if err := writeSparseHeaderV2(b.Context(), &mem, headerBase, sparseSymbols, encOpts); err != nil {
					b.Fatal(err)
				}
				fileBytes = len(mem.buf)
			}
			b.ReportMetric(float64(fileBytes), "file-B")
		})
	}
}

// buildBenchmarkGzippedSparseHeader builds a sparse index-header proto with the given label classes,
// with value strings resembling pod/instance names, and serializes it the same way it is stored on disk.
func buildBenchmarkGzippedSparseHeader(b *testing.B, sparseSampleFactor int, labels []benchmarkLabelClass) []byte {
	random := rand.New(rand.NewSource(42))
	const suffixAlphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
	randomSuffix := func(n int) string {
		s := make([]byte, n)
		for i := range s {
			s[i] = suffixAlphabet[random.Intn(len(suffixAlphabet))]
		}
		return string(s)
	}

	postings := make(map[string]*indexheaderpb.PostingValueOffsets)
	tableOff := int64(8)
	totalSampledEntries := 0
	addLabel := func(name string, sampledOffsets int) {
		offsets := make([]*indexheaderpb.PostingOffset, sampledOffsets)
		for i := range offsets {
			// Fixed-width counter keeps values sorted, like in the real postings offset table.
			value := fmt.Sprintf("%s-%07d-%s", name, i, randomSuffix(8+random.Intn(16)))
			offsets[i] = &indexheaderpb.PostingOffset{Value: value, TableOff: tableOff}
			tableOff += int64(sparseSampleFactor) * int64(len(name)+len(value)+12)
		}
		postings[name] = &indexheaderpb.PostingValueOffsets{Offsets: offsets, LastValOffset: tableOff}
		totalSampledEntries += sampledOffsets
	}

	for _, class := range labels {
		for i := 0; i < class.count; i++ {
			addLabel(fmt.Sprintf("%s_%04d", class.namePrefix, i), class.sampledOffsets)
		}
	}

	symbolsCount := totalSampledEntries * sparseSampleFactor
	numSymbolsOffsets := streamindex.NumSampledSymbols(symbolsCount)
	// Space the offsets like a table of ~30-byte symbols.
	offsetStride := int64(symbolsCount/numSymbolsOffsets) * 30
	symbolsOffsets := make([]int64, 0, numSymbolsOffsets)
	for i := 0; i < numSymbolsOffsets; i++ {
		symbolsOffsets = append(symbolsOffsets, 8+int64(i)*offsetStride)
	}

	sparseHeaderProto := &indexheaderpb.Sparse{
		Symbols: &indexheaderpb.Symbols{
			Offsets:      symbolsOffsets,
			SymbolsCount: int64(symbolsCount),
		},
		PostingsOffsetTable: &indexheaderpb.PostingOffsetTable{
			Postings:                      postings,
			PostingOffsetInMemorySampling: int64(sparseSampleFactor),
		},
	}

	gzipped, err := gzipSparseHeaderProto(sparseHeaderProto)
	require.NoError(b, err)

	b.Logf("sparse header fixture: %d labels, %d sampled entries, gzipped %d bytes",
		len(postings), totalSampledEntries, gzipped.Len())

	return gzipped.Bytes()
}
