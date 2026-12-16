// SPDX-License-Identifier: AGPL-3.0-only

package indexheader

import (
	"fmt"
	"math/rand"
	"runtime"
	"testing"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/require"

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
	logger := log.NewNopLogger()

	for _, tc := range []struct {
		name     string
		sampling streamindex.SamplingConfig
	}{
		{"uncapped", streamindex.SamplingConfig{Factor: sparseSampleFactor}},
		{"capped-threshold", streamindex.SamplingConfig{Factor: sparseSampleFactor, CardinalityThreshold: 1024}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			liveBytes, liveObjects := measureLoadedSparseHeaderLiveMemoryWithSampling(b, sparseV2Bytes, tc.sampling, logger)

			b.ReportAllocs()
			for b.Loop() {
				_, err := loadSparseHeader(sparseV2Bytes, tc.sampling, logger)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(liveBytes, "live-B/op")
			b.ReportMetric(liveObjects, "live-objects/op")
			b.ReportMetric(float64(len(sparseV2Bytes)), "file-B")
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
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	for i := 0; i < replicas; i++ {
		loaded, err := loadSparseHeader(rawBytes, sampling, logger)
		require.NoError(b, err)
		retained = append(retained, loaded)
	}

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(retained)

	return float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)) / replicas,
		float64(int64(after.HeapObjects)-int64(before.HeapObjects)) / replicas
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
