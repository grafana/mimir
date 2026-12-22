// SPDX-License-Identifier: AGPL-3.0-only

package index

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"hash/maphash"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/encoding"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
)

// countingRangeFactory serves raw bytes via ReadRange/ReadRangeInto while counting every read
// so tests can assert exact I/O counts and inject targeted page corruption.
type countingRangeFactory struct {
	streamencoding.DecbufFactory
	data  []byte
	reads atomic.Int64
}

func (f *countingRangeFactory) ReadRange(_ context.Context, off, size int) ([]byte, error) {
	f.reads.Add(1)
	if off < 0 || size < 0 || off+size > len(f.data) {
		return nil, encoding.ErrInvalidSize
	}
	out := make([]byte, size)
	copy(out, f.data[off:off+size])
	return out, nil
}

func (f *countingRangeFactory) ReadRangeInto(_ context.Context, dst []byte, off int) error {
	f.reads.Add(1)
	if off < 0 || off+len(dst) > len(f.data) {
		return encoding.ErrInvalidSize
	}
	copy(dst, f.data[off:off+len(dst)])
	return nil
}

func (f *countingRangeFactory) Close() error { return nil }

// countingGetRangeBucket wraps an objstore.Bucket to count GetRange calls made by BucketDecbufFactory.
type countingGetRangeBucket struct {
	objstore.Bucket
	reads atomic.Int64
}

func (b *countingGetRangeBucket) GetRange(ctx context.Context, name string, off, length int64) (io.ReadCloser, error) {
	b.reads.Add(1)
	return b.Bucket.GetRange(ctx, name, off, length)
}

// encodeRawV4Page builds a valid CRC32C-framed TSDB v4 postings offset page with the given values and postings offsets.
func encodeRawV4Page(values []string, offsets []uint64) []byte {
	n := len(values)
	base := offsets[0]
	maxDelta := offsets[n-1] - base
	width := 1
	switch {
	case maxDelta > math.MaxUint32:
		width = 8
	case maxDelta > math.MaxUint16:
		width = 4
	case maxDelta > math.MaxUint8:
		width = 2
	}
	valBytes := 0
	for _, v := range values {
		valBytes += len(v)
	}
	headerEnd := 20 + 4*(n+1) + width*n
	buf := make([]byte, headerEnd+valBytes+4)
	binary.BigEndian.PutUint32(buf[0:4], uint32(n))
	binary.BigEndian.PutUint32(buf[4:8], uint32(valBytes))
	binary.BigEndian.PutUint64(buf[8:16], base)
	buf[16] = byte(width)

	startsOff := 20
	deltasOff := 20 + 4*(n+1)
	dataOff := headerEnd
	pos := 0
	for i, v := range values {
		binary.BigEndian.PutUint32(buf[startsOff+4*i:], uint32(pos))
		delta := offsets[i] - base
		switch width {
		case 1:
			buf[deltasOff+i] = byte(delta)
		case 2:
			binary.BigEndian.PutUint16(buf[deltasOff+2*i:], uint16(delta))
		case 4:
			binary.BigEndian.PutUint32(buf[deltasOff+4*i:], uint32(delta))
		case 8:
			binary.BigEndian.PutUint64(buf[deltasOff+8*i:], delta)
		}
		copy(buf[dataOff+pos:], v)
		pos += len(v)
	}
	binary.BigEndian.PutUint32(buf[startsOff+4*n:], uint32(pos))
	binary.BigEndian.PutUint32(buf[len(buf)-4:], crc32.Checksum(buf[:len(buf)-4], castagnoliTable))
	return buf
}

type syntheticV4Group struct {
	name         string
	commonPrefix string
	pages        [][]string
	postSize     uint64
}

// buildSyntheticPPOT0002 constructs an in-memory TSDB v4 postings-table image (header + value pages + PPOT0002 directory)
// together with matching postingsStart/tableOrigin/dirOffset/dirSize so unit tests can exercise arbitrary page sizes,
// >64 KiB strings, single-entry Page 0s, and >2.5 MiB coalesced spans without writing giant Prometheus blocks.
func buildSyntheticPPOT0002(groups []syntheticV4Group) (img []byte, postingsStart, tableOrigin, dirOffset, dirSize uint64, entryRanges map[string]map[string]index.Range) {
	const postStart = uint64(64)
	entryRanges = make(map[string]map[string]index.Range, len(groups))

	curPost := postStart
	pageOffsets := make([][][]uint64, len(groups))
	for gi, grp := range groups {
		sz := grp.postSize
		if sz == 0 {
			sz = 16
		}
		entryRanges[grp.name] = make(map[string]index.Range)
		pageOffsets[gi] = make([][]uint64, len(grp.pages))
		for pi, vals := range grp.pages {
			offs := make([]uint64, len(vals))
			for vi, v := range vals {
				offs[vi] = curPost
				entryRanges[grp.name][v] = index.Range{Start: int64(curPost + 4), End: int64(curPost + sz - 4)}
				curPost += sz
			}
			pageOffsets[gi][pi] = offs
		}
	}

	tableOrigin = curPost
	var pagesBuf bytes.Buffer
	type pageDesc struct {
		absOff       uint64
		size         uint32
		count        uint32
		firstPosting uint64
		maxSuffix    string
	}
	allDescs := make([][]pageDesc, len(groups))
	for gi, grp := range groups {
		allDescs[gi] = make([]pageDesc, len(grp.pages))
		for pi, vals := range grp.pages {
			raw := encodeRawV4Page(vals, pageOffsets[gi][pi])
			absOff := tableOrigin + postingsV4HeaderLen + uint64(pagesBuf.Len())
			pagesBuf.Write(raw)
			maxSuffix := ""
			if len(grp.pages) > 1 {
				maxSuffix = vals[len(vals)-1][len(grp.commonPrefix):]
			}
			allDescs[gi][pi] = pageDesc{
				absOff:       absOff,
				size:         uint32(len(raw)),
				count:        uint32(len(vals)),
				firstPosting: pageOffsets[gi][pi][0],
				maxSuffix:    maxSuffix,
			}
		}
	}

	var dirEnc encoding.Encbuf
	dirEnc.PutBE32(uint32(len(groups)))
	for gi, grp := range groups {
		dirEnc.PutUvarintStr(grp.name)
		dirEnc.PutUvarintStr(grp.commonPrefix)
		dirEnc.PutBE32(uint32(len(allDescs[gi])))
		for _, pd := range allDescs[gi] {
			dirEnc.PutBE64(pd.absOff)
			dirEnc.PutBE32(pd.size)
			dirEnc.PutBE32(pd.count)
			dirEnc.PutBE64(pd.firstPosting)
			dirEnc.PutUvarintStr(pd.maxSuffix)
		}
	}
	dirEnc.PutHash(crc32.New(castagnoliTable))
	dirBytes := dirEnc.Get()

	dirOffset = tableOrigin + postingsV4HeaderLen + uint64(pagesBuf.Len())
	dirSize = uint64(len(dirBytes))

	var hdr [postingsV4HeaderLen]byte
	copy(hdr[:8], postingsV4Magic)
	binary.BigEndian.PutUint64(hdr[8:16], dirOffset)
	binary.BigEndian.PutUint64(hdr[16:24], dirSize)
	binary.BigEndian.PutUint32(hdr[24:28], crc32.Checksum(hdr[:24], castagnoliTable))

	img = make([]byte, 0, int(postingsV4HeaderLen)+pagesBuf.Len()+len(dirBytes))
	img = append(img, hdr[:]...)
	img = append(img, pagesBuf.Bytes()...)
	img = append(img, dirBytes...)
	return img, postStart, tableOrigin, dirOffset, dirSize, entryRanges
}

// buildSyntheticV4Symbols constructs a valid TSDB v4 symbols section file and SymbolsTable over it.
func buildSyntheticV4Symbols(t testing.TB, syms []string) ([]byte, *SymbolsTable) {
	t.Helper()
	raw, _ := makeV4SymbolSection(syms)
	path := filepath.Join(t.TempDir(), "symbols")
	require.NoError(t, os.WriteFile(path, raw, 0600))
	factory := streamencoding.NewFileDecbufFactory(path)
	t.Cleanup(func() { require.NoError(t, factory.Close()) })
	count, offsets, payloadEnd, err := SparseValuesFromV4SymbolsTableWithPayloadEnd(t.Context(), factory, 0, len(raw), true)
	require.NoError(t, err)
	sparse, err := NewSparseSymbolsWithPayloadEnd(count, offsets, payloadEnd)
	require.NoError(t, err)
	tbl, err := NewSymbolsTableReader(index.FormatV4, factory, 0, sparse)
	require.NoError(t, err)
	return raw, tbl
}

func TestEncodeDecodeSymbolsDirectory_RoundTripAndValidation(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		sparse, err := NewSparseSymbolsWithPayloadEnd(0, nil, 12)
		require.NoError(t, err)
		var buf bytes.Buffer
		written, err := EncodeSymbolsDirectory(&buf, sparse)
		require.NoError(t, err)
		decoded, n, err := DecodeSymbolsDirectory(bufio.NewReader(&buf), written, 0)
		require.NoError(t, err)
		require.Equal(t, written, n)
		require.True(t, sparse.Equal(decoded))
		require.Equal(t, uint64(12), decoded.PayloadEnd())
	})

	t.Run("wide_offsets_above_4GiB", func(t *testing.T) {
		// Synthetic >4 GiB symbol payload verifies wide []int retention without allocating 4 GiB of memory.
		const (
			count      = 65
			base       = 12
			step1      = (1 << 32) + 64
			step2      = 128
			payloadEnd = uint64(base + step1 + step2 + 64)
		)
		offsets := []int{base, base + step1, base + step1 + step2}
		sparse, err := NewSparseSymbolsWithPayloadEnd(count, offsets, payloadEnd)
		require.NoError(t, err)
		require.NotNil(t, sparse.wide)

		var buf bytes.Buffer
		written, err := EncodeSymbolsDirectory(&buf, sparse)
		require.NoError(t, err)
		decoded, n, err := DecodeSymbolsDirectory(bufio.NewReader(&buf), written, payloadEnd)
		require.NoError(t, err)
		require.Equal(t, written, n)
		require.True(t, sparse.Equal(decoded))
		require.Equal(t, payloadEnd, decoded.PayloadEnd())
		require.NotNil(t, decoded.wide)
	})

	t.Run("validation_errors", func(t *testing.T) {
		makePayload := func(payloadLen uint64, symCount uint32, deltas ...uint64) []byte {
			var b bytes.Buffer
			var hdr [12]byte
			binary.BigEndian.PutUint64(hdr[0:8], payloadLen)
			binary.BigEndian.PutUint32(hdr[8:12], symCount)
			b.Write(hdr[:])
			var tmp [binary.MaxVarintLen64]byte
			for _, d := range deltas {
				b.Write(tmp[:binary.PutUvarint(tmp[:], d)])
			}
			return b.Bytes()
		}

		// Pre-alloc guard: SymbolCount claiming millions of samples against a 13-byte payload must fail without OOM.
		oom := makePayload(1<<34, math.MaxUint32, 12)
		_, _, err := DecodeSymbolsDirectory(bufio.NewReader(bytes.NewReader(oom)), uint64(len(oom)), 0)
		require.ErrorIs(t, err, streamencoding.ErrInvalidSize)

		// Delta < 32 violates the minimum 1-byte varint per symbol across a 32-symbol group.
		smallDelta := makePayload(1000, 33, 12, 31)
		_, _, err = DecodeSymbolsDirectory(bufio.NewReader(bytes.NewReader(smallDelta)), uint64(len(smallDelta)), 0)
		require.ErrorIs(t, err, streamencoding.ErrInvalidSize)

		// Offset landing at or past payloadEnd (8 + 104 = 112) must be rejected.
		pastEnd := makePayload(104, 33, 12, 100)
		_, _, err = DecodeSymbolsDirectory(bufio.NewReader(bytes.NewReader(pastEnd)), uint64(len(pastEnd)), 0)
		require.ErrorIs(t, err, streamencoding.ErrInvalidSize)

		// Trailing byte after all expected deltas must be rejected.
		trailing := append(makePayload(1000, 33, 12, 32), 0x00)
		_, _, err = DecodeSymbolsDirectory(bufio.NewReader(bytes.NewReader(trailing)), uint64(len(trailing)), 0)
		require.ErrorIs(t, err, streamencoding.ErrInvalidSize)
	})
}

func TestSymbolsTableV4_BoundedGroupReadAndOverrun(t *testing.T) {
	// Make the symbols section > 8 KiB so group 2 starts past the first 4 KiB read chunk.
	syms := make([]string, 70)
	for i := range syms {
		syms[i] = fmt.Sprintf("sym-%03d-%s", i, strings.Repeat("a", 150))
	}
	raw, table := buildSyntheticV4Symbols(t, syms)

	// Using a counting bucket verifies that NewBoundedDecbufAt issues 1 GetRange (skipping the 8B length prefix read),
	// whereas a SymbolsTable with payloadEnd == 0 falls back to NewDecbufAt64 and issues 2 GetRanges.
	memBkt := objstore.NewInMemBucket()
	require.NoError(t, memBkt.Upload(t.Context(), "symbols", bytes.NewReader(raw)))
	tracked := &countingGetRangeBucket{Bucket: memBkt}
	bktFactory := streamencoding.NewBucketDecbufFactory(objstore.WithNoopInstr(tracked), "symbols")

	boundedTbl, err := NewSymbolsTableReader(index.FormatV4, bktFactory, 0, table.sparseSymbols)
	require.NoError(t, err)
	tracked.reads.Store(0)
	got, err := boundedTbl.Lookup(65)
	require.NoError(t, err)
	require.Equal(t, syms[65], got)
	require.Equal(t, int64(1), tracked.reads.Load())

	// Legitimate absent key in ReverseLookup returns ErrSymbolNotFound (not ErrInvalidSize).
	_, err = table.ReverseLookup("sym-999")
	require.ErrorIs(t, err, ErrSymbolNotFound)

	// Corrupt a symbol length inside group 0 so it overruns the start of group 1.
	// Lookup, ReverseLookup, and SymbolsTableReaderV2 must all surface ErrInvalidSize rather than swallowing it.
	corrupt := slices.Clone(raw)
	// First symbol starts at byte 12 (8B payloadLen + 4B count); overwrite its uvarint length to >64 KiB.
	corrupt[12] = 0xff
	corrupt[13] = 0xff
	corrupt[14] = 0x03
	corruptPath := filepath.Join(t.TempDir(), "corrupt-symbols")
	require.NoError(t, os.WriteFile(corruptPath, corrupt, 0600))
	corruptFac := streamencoding.NewFileDecbufFactory(corruptPath)
	t.Cleanup(func() { require.NoError(t, corruptFac.Close()) })
	corruptTable, err := NewSymbolsTableReader(index.FormatV4, corruptFac, 0, table.sparseSymbols)
	require.NoError(t, err)

	_, err = corruptTable.Lookup(5)
	require.ErrorIs(t, err, streamencoding.ErrInvalidSize)

	_, err = corruptTable.ReverseLookup(syms[5])
	require.ErrorIs(t, err, streamencoding.ErrInvalidSize)

	reader := corruptTable.Reader()
	defer reader.Close()
	_, err = reader.Read(0)
	require.ErrorIs(t, err, streamencoding.ErrInvalidSize)
}

func TestPostingsV4Paged_EmptySingleEntryAndFencePruning(t *testing.T) {
	t.Run("zero_groups", func(t *testing.T) {
		img, postStart, tableOrigin, dirOff, dirSize, _ := buildSyntheticPPOT0002(nil)
		dirRel := dirOff - tableOrigin
		var sec2 bytes.Buffer
		summary, err := EncodePostingsV4PagedFromPPOT(t.Context(), &sec2, PostingsV4EncodeOptions{
			DirReader:           bytes.NewReader(img[dirRel : dirRel+dirSize]),
			DirSize:             dirSize,
			PostingsStart:       postStart,
			PostingsTableOrigin: tableOrigin,
			DirOffsetInTSDB:     dirOff,
			TargetSampleFactor:  32,
			StrictPage0:         true,
		})
		require.NoError(t, err)
		require.Zero(t, summary.GroupCount)
		require.Zero(t, sec2.Len())

		dir, nameSyms, decoded, err := DecodePostingsV4Paged(bufio.NewReader(&sec2), PostingsV4DecodeParams{
			UncompressedLen:        0,
			PostingsSamplingFactor: summary.PostingsSamplingFactor,
			TSDBPostingsOffset:     postStart,
			TSDBPostingsEndOffset:  tableOrigin,
			GroupCount:             0,
			PagesEndRelOffset:      summary.PagesEndRelOffset,
		}, SamplingConfig{Factor: 32})
		require.NoError(t, err)
		require.Zero(t, decoded)
		require.Empty(t, nameSyms)
		require.Zero(t, dir.GroupCount())
	})

	t.Run("empty_symbols_and_single_empty_name_group", func(t *testing.T) {
		// Mirrors Prometheus index.Writer V4 empty block: SymbolCount == 0, GroupCount == 1 for ("", "").
		// SymbolsTable is empty so encoder must resolve NameSymbolID lazily and never open SymbolsTable.
		_, emptySyms := buildSyntheticV4Symbols(t, nil)
		img, postStart, tableOrigin, dirOff, dirSize, ranges := buildSyntheticPPOT0002([]syntheticV4Group{
			{name: "", commonPrefix: "", pages: [][]string{{""}}},
		})
		dirRel := dirOff - tableOrigin
		var sec2 bytes.Buffer
		summary, err := EncodePostingsV4PagedFromPPOT(t.Context(), &sec2, PostingsV4EncodeOptions{
			DirReader:           bytes.NewReader(img[dirRel : dirRel+dirSize]),
			DirSize:             dirSize,
			PostingsStart:       postStart,
			PostingsTableOrigin: tableOrigin,
			DirOffsetInTSDB:     dirOff,
			TargetSampleFactor:  32,
			PageReader: func(_ context.Context, rel, sz uint64) ([]byte, error) {
				return img[rel : rel+sz], nil
			},
			StrictPage0:  true,
			SymbolsTable: emptySyms,
		})
		require.NoError(t, err)
		require.Equal(t, uint32(1), summary.GroupCount)
		require.Zero(t, summary.TotalSpans)

		dir, nameSyms, _, err := DecodePostingsV4Paged(bufio.NewReader(&sec2), PostingsV4DecodeParams{
			UncompressedLen:          uint64(sec2.Len()),
			PostingsSamplingFactor:   summary.PostingsSamplingFactor,
			TSDBPostingsOffset:       postStart,
			TSDBPostingsEndOffset:    tableOrigin,
			GroupCount:               summary.GroupCount,
			TotalSpans:               summary.TotalSpans,
			TotalUnpackedStringBytes: summary.TotalUnpackedStringBytes,
			PagesEndRelOffset:        summary.PagesEndRelOffset,
		}, SamplingConfig{Factor: 32})
		require.NoError(t, err)
		require.Empty(t, nameSyms)
		require.Empty(t, dir.LabelNames())

		factory := &countingRangeFactory{data: img}
		tbl, err := NewPostingsOffsetsTableV4FromDirectory(factory, 0, tableOrigin, dir)
		require.NoError(t, err)
		got, found, err := tbl.PostingsOffset(t.Context(), "", "")
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, ranges[""][""], got)
		require.Zero(t, factory.reads.Load())
	})

	t.Run("prebuilt_vs_remote_single_entry_and_1page_LCP_and_span0_single_entry", func(t *testing.T) {
		// Group "a": single entry ("a", "only") -> prebuilt SpanCount == 0 (0 reads), remote HasUpperFences == 0 (1 read).
		// Group "b": 1 page with multiple entries ("pod-0000".."pod-1003") -> LCP="pod-", MinKeySuffix="0000", MaxKeySuffix="1003".
		//   Tests prefix < minKeySuffix that still matches ("pod-0" has suffix "0" < "0000" yet matches "pod-0000"!).
		// Group "c": 2 pages where Page 0 has 1 entry ("x") so Span 0 has MaxKeySuffix == MinKeySuffix,
		//   followed by a >64 KiB Page 1 value.
		bigVal := "y" + strings.Repeat("z", 70_000)
		syms := []string{"a", "b", "c"}
		_, symTable := buildSyntheticV4Symbols(t, syms)
		img, postStart, tableOrigin, dirOff, dirSize, ranges := buildSyntheticPPOT0002([]syntheticV4Group{
			{name: "a", commonPrefix: "", pages: [][]string{{"only"}}},
			{name: "b", commonPrefix: "", pages: [][]string{{"pod-0000", "pod-0001", "pod-1002", "pod-1003"}}},
			{name: "c", commonPrefix: "", pages: [][]string{{"x"}, {bigVal}}},
		})
		dirRel := dirOff - tableOrigin

		encodeAndLoad := func(withPage0 bool) (*SparsePostingsDirectoryV4, PostingsOffsetsTable, *countingRangeFactory) {
			var pageReader func(context.Context, uint64, uint64) ([]byte, error)
			if withPage0 {
				pageReader = func(_ context.Context, rel, sz uint64) ([]byte, error) {
					return img[rel : rel+sz], nil
				}
			}
			var sec2 bytes.Buffer
			summary, err := EncodePostingsV4PagedFromPPOT(t.Context(), &sec2, PostingsV4EncodeOptions{
				DirReader:           bytes.NewReader(img[dirRel : dirRel+dirSize]),
				DirSize:             dirSize,
				PostingsStart:       postStart,
				PostingsTableOrigin: tableOrigin,
				DirOffsetInTSDB:     dirOff,
				TargetSampleFactor:  32,
				PageReader:          pageReader,
				StrictPage0:         withPage0,
				SymbolsTable:        symTable,
			})
			require.NoError(t, err)
			dir, _, _, err := DecodePostingsV4Paged(bufio.NewReader(&sec2), PostingsV4DecodeParams{
				UncompressedLen:          uint64(sec2.Len()),
				SymbolCount:              uint32(len(syms)),
				PostingsSamplingFactor:   summary.PostingsSamplingFactor,
				TSDBPostingsOffset:       postStart,
				TSDBPostingsEndOffset:    tableOrigin,
				GroupCount:               summary.GroupCount,
				TotalSpans:               summary.TotalSpans,
				TotalUnpackedStringBytes: summary.TotalUnpackedStringBytes,
				PagesEndRelOffset:        summary.PagesEndRelOffset,
			}, SamplingConfig{Factor: 32})
			require.NoError(t, err)
			factory := &countingRangeFactory{data: img}
			tbl, err := NewPostingsOffsetsTableV4FromDirectory(factory, 0, tableOrigin, dir)
			require.NoError(t, err)
			return dir, tbl, factory
		}

		// Prebuilt mode: Page 0 inspected.
		dirPre, tblPre, facPre := encodeAndLoad(true)
		require.Zero(t, dirPre.groups[0].spanCount)
		require.Equal(t, uint32(1), dirPre.groups[1].spanCount)
		require.True(t, dirPre.groupHasUpperFences(1))
		require.True(t, dirPre.groupHasMinBound(1))
		require.Equal(t, "pod-", dirPre.groupCommonPrefix(1))
		require.Equal(t, "0000", dirPre.groupMinKeySuffix(1))

		// Single-entry group "a": 0 reads for hit, miss, prefix, and duplicate batch values.
		facPre.reads.Store(0)
		rng, found, err := tblPre.PostingsOffset(t.Context(), "a", "only")
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, ranges["a"]["only"], rng)
		_, found, err = tblPre.PostingsOffset(t.Context(), "a", "other")
		require.NoError(t, err)
		require.False(t, found)
		batch, supported, err := tblPre.(PostingsBatchReader).PostingsOffsetsForValues(t.Context(), "a", []string{"only", "only"})
		require.NoError(t, err)
		require.True(t, supported)
		require.Len(t, batch, 1)
		require.Equal(t, ranges["a"]["only"], batch[0].Off)
		est, supported, err := tblPre.(PostingsEstimator).EstimatePostings(t.Context(), "a", "", []string{"only", "only"})
		require.NoError(t, err)
		require.True(t, supported)
		require.Equal(t, uint64(1), est.Pages)
		require.Zero(t, est.OffsetBytes)
		require.Equal(t, uint64(16), est.PostingsBytes)
		require.Zero(t, facPre.reads.Load())

		// 1-page multi-entry group "b": values outside [min, max] or without commonPrefix prune with 0 reads.
		facPre.reads.Store(0)
		_, found, err = tblPre.PostingsOffset(t.Context(), "b", "pod-000")
		require.NoError(t, err)
		require.False(t, found)
		_, found, err = tblPre.PostingsOffset(t.Context(), "b", "pod-1004")
		require.NoError(t, err)
		require.False(t, found)
		_, found, err = tblPre.PostingsOffset(t.Context(), "b", "other")
		require.NoError(t, err)
		require.False(t, found)
		require.Zero(t, facPre.reads.Load())

		// Prefix "pod-0" has suffix "0" < "0000" (minKeySuffix), yet must NOT be pruned.
		vals, err := tblPre.LabelValuesOffsets(t.Context(), "b", "pod-0", nil)
		require.NoError(t, err)
		require.Len(t, vals, 2)
		require.Equal(t, int64(1), facPre.reads.Load())

		// Group "c": Span 0 has 1 entry ("x" == minKeySuffix == maxKeySuffix), Span 1 has >64 KiB value.
		rng, found, err = tblPre.PostingsOffset(t.Context(), "c", "x")
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, ranges["c"]["x"], rng)
		rng, found, err = tblPre.PostingsOffset(t.Context(), "c", bigVal)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, ranges["c"][bigVal], rng)

		// Remote mode: Page 0 NOT inspected -> 1-page groups have HasUpperFences == 0 and read 1 page.
		dirRem, tblRem, facRem := encodeAndLoad(false)
		require.Equal(t, uint32(1), dirRem.groups[0].spanCount)
		require.False(t, dirRem.groupHasUpperFences(0))
		facRem.reads.Store(0)
		rng, found, err = tblRem.PostingsOffset(t.Context(), "a", "only")
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, ranges["a"]["only"], rng)
		require.Equal(t, int64(1), facRem.reads.Load())
	})
}

func TestPostingsV4Paged_LargeStringsFFPrefixAndLazyPageCounts(t *testing.T) {
	// Exercise >64 KiB label names, prefixes, and values (incremental 64 KiB string reads under S2),
	// 0xff-byte prefixes in EstimatePostings, lazy spanPageCounts backfill, and relStart == 0 on later groups.
	longName := "lbl_" + strings.Repeat("n", 100_000)
	longPrefix := "pfx_" + strings.Repeat("p", 100_000)
	longVal0 := longPrefix + "0" + strings.Repeat("v", 100_000)
	longVal1 := longPrefix + "1" + strings.Repeat("v", 100_000)

	bbPages := make([][]string, 8)
	for p := range bbPages {
		vals := make([]string, 32)
		for i := range vals {
			vals[i] = fmt.Sprintf("v-%04d", p*32+i)
		}
		bbPages[p] = vals
	}
	syms := []string{"aa", "bb", "ff", longName}
	_, symTable := buildSyntheticV4Symbols(t, syms)
	// Group 3 (longName) is a 1-page group with ppotPrefix == "" (PPOT0002 caps ppotPrefix at 64 KiB)
	// whose Page 0 LCP is >64 KiB (100,004B), plus >64 KiB label name and values, exercising incremental 64 KiB reads.
	img, postStart, tableOrigin, dirOff, dirSize, ranges := buildSyntheticPPOT0002([]syntheticV4Group{
		{name: "aa", commonPrefix: "", pages: [][]string{{"a0", "a1"}}},
		{name: "bb", commonPrefix: "v-", pages: bbPages},
		{name: "ff", commonPrefix: "", pages: [][]string{{"\xfe0", "\xff0"}, {"\xff1", "\xff\xff"}}},
		{name: longName, commonPrefix: "", pages: [][]string{{longVal0, longVal1}}},
	})
	dirRel := dirOff - tableOrigin

	var sec2 bytes.Buffer
	summary, err := EncodePostingsV4PagedFromPPOT(t.Context(), &sec2, PostingsV4EncodeOptions{
		DirReader:           bytes.NewReader(img[dirRel : dirRel+dirSize]),
		DirSize:             dirSize,
		PostingsStart:       postStart,
		PostingsTableOrigin: tableOrigin,
		DirOffsetInTSDB:     dirOff,
		TargetSampleFactor:  32,
		PageReader: func(_ context.Context, rel, sz uint64) ([]byte, error) {
			return img[rel : rel+sz], nil
		},
		StrictPage0:  true,
		SymbolsTable: symTable,
	})
	require.NoError(t, err)

	// Load with Factor: 128 so "bb" coalesces 8 pages -> 2 spans (triggering lazy spanPageCounts backfill after "aa").
	dir, _, _, err := DecodePostingsV4Paged(bufio.NewReader(&sec2), PostingsV4DecodeParams{
		UncompressedLen:          uint64(sec2.Len()),
		Compressed:               true,
		SymbolCount:              uint32(len(syms)),
		PostingsSamplingFactor:   summary.PostingsSamplingFactor,
		TSDBPostingsOffset:       postStart,
		TSDBPostingsEndOffset:    tableOrigin,
		GroupCount:               summary.GroupCount,
		TotalSpans:               summary.TotalSpans,
		TotalUnpackedStringBytes: summary.TotalUnpackedStringBytes,
		PagesEndRelOffset:        summary.PagesEndRelOffset,
	}, SamplingConfig{Factor: 128})
	require.NoError(t, err)

	require.NotNil(t, dir.spanPageCounts)
	require.Equal(t, uint32(1), dir.spanPageCount(0, 0))
	require.Equal(t, uint32(2), dir.groups[1].spanCount)
	require.Equal(t, uint32(8), dir.spanPageCount(1, 0)+dir.spanPageCount(1, 1))
	startRel, _ := dir.spanPageRange(1, 0)
	require.Equal(t, dir.groups[1].firstPageRelOffset, startRel)

	factory := &countingRangeFactory{data: img}
	tbl, err := NewPostingsOffsetsTableV4FromDirectory(factory, 0, tableOrigin, dir)
	require.NoError(t, err)

	// >64 KiB label name, prefix, and values resolve cleanly.
	got, found, err := tbl.PostingsOffset(t.Context(), longName, longVal1)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, ranges[longName][longVal1], got)

	// 0xff-byte prefix must match both pages containing "\xff*" without wrapping around.
	est, supported, err := tbl.(PostingsEstimator).EstimatePostings(t.Context(), "ff", "\xff", nil)
	require.NoError(t, err)
	require.True(t, supported)
	require.Equal(t, uint64(2), est.Pages)
	ffVals, err := tbl.LabelValuesOffsets(t.Context(), "ff", "\xff", nil)
	require.NoError(t, err)
	require.Len(t, ffVals, 3)
	require.Equal(t, "\xff0", ffVals[0].LabelValue)
	require.Equal(t, "\xff\xff", ffVals[2].LabelValue)
}

func TestPostingsV4Paged_WideOffsetsPromotion(t *testing.T) {
	// Synthesize a valid PostingsV4Paged Section 2 with 64-bit page/postings lengths (>4 GiB)
	// to verify widePageRelEnds and widePostingsRelEnds promotion without allocating 4 GiB of RAM.
	const (
		bigPageBytes = uint64(5) << 30
		bigPostBytes = uint64(6) << 30
		postStart    = uint64(64)
		postEnd      = postStart + bigPostBytes
		pagesEndRel  = postingsV4HeaderLen + bigPageBytes
	)
	var sec2 bytes.Buffer
	var tmp [binary.MaxVarintLen64]byte
	writeUV := func(v uint64) { sec2.Write(tmp[:binary.PutUvarint(tmp[:], v)]) }
	writeStr := func(s string) {
		writeUV(uint64(len(s)))
		sec2.WriteString(s)
	}

	flags := postingsV4FlagHasNameSymbolID | postingsV4FlagHasUpperFences | postingsV4FlagHasMinBound |
		(3 << postingsV4FlagPageWidthShift) | (3 << postingsV4FlagPostWidthShift)
	sec2.WriteByte(flags)
	writeStr("huge")
	var be32 [4]byte
	binary.BigEndian.PutUint32(be32[:], 0) // NameSymbolID
	sec2.Write(be32[:])
	binary.BigEndian.PutUint32(be32[:], 2) // TotalEntries
	sec2.Write(be32[:])
	binary.BigEndian.PutUint32(be32[:], 1) // TotalPages
	sec2.Write(be32[:])
	binary.BigEndian.PutUint32(be32[:], 1) // SpanCount
	sec2.Write(be32[:])
	writeUV(0)            // PageStartGap
	writeUV(bigPageBytes) // GroupPageBytes
	writeUV(0)            // PostingsStartGap
	writeUV(bigPostBytes) // GroupPostingsBytes
	writeStr("")          // CommonPrefix
	writeStr("a")         // MinKeySuffix
	var be64 [8]byte
	binary.BigEndian.PutUint64(be64[:], bigPageBytes)
	sec2.Write(be64[:])
	binary.BigEndian.PutUint64(be64[:], bigPostBytes)
	sec2.Write(be64[:])
	writeUV(0)
	writeStr("z")

	sec2Len := uint64(sec2.Len())
	dir, _, decoded, err := DecodePostingsV4Paged(bufio.NewReader(&sec2), PostingsV4DecodeParams{
		UncompressedLen:          sec2Len,
		SymbolCount:              1,
		PostingsSamplingFactor:   32,
		TSDBPostingsOffset:       postStart,
		TSDBPostingsEndOffset:    postEnd,
		GroupCount:               1,
		TotalSpans:               1,
		TotalUnpackedStringBytes: uint64(len("huge") + len("a") + len("z")),
		PagesEndRelOffset:        pagesEndRel,
	}, SamplingConfig{Factor: 32})
	require.NoError(t, err)
	require.Equal(t, sec2Len, decoded)
	require.NotNil(t, dir.widePageRelEnds)
	require.NotNil(t, dir.widePostingsRelEnds)
	require.Nil(t, dir.spanPageRelEnds)
	require.Nil(t, dir.spanPostingsRelEnds)

	startRel, pageSz := dir.spanPageRange(0, 0)
	require.Equal(t, uint64(postingsV4HeaderLen), startRel)
	require.Equal(t, bigPageBytes, pageSz)
	ps, pe := dir.spanPostingsRange(0, 0)
	require.Equal(t, postStart, ps)
	require.Equal(t, postEnd, pe)

	// Verify wideBlobEnds path reads slices identically to 32-bit blobEnds.
	dir.wideBlobEnds = make([]uint64, len(dir.blobEnds))
	for i, v := range dir.blobEnds {
		dir.wideBlobEnds[i] = uint64(v)
	}
	dir.blobEnds = nil
	require.Equal(t, "huge", dir.groupName(0))
	require.Equal(t, "z", dir.spanFence(0, 0))
}

func TestPostingsV4Paged_CoalescedChunkedScanAndBoundaries(t *testing.T) {
	// Build a single label group with 64 pages of ~44 KiB each (~2.8 MiB total > 2.5 MiB)
	// coalesced into 1 span via CardinalityThreshold so v4SpanScanner must perform 3 sequential <= 1 MiB refills.
	const (
		numPages      = 64
		entriesPerPg  = 32
		valuePadBytes = 1350
	)
	pad := strings.Repeat("x", valuePadBytes)
	pages := make([][]string, numPages)
	allValues := make([]string, 0, numPages*entriesPerPg)
	for p := range numPages {
		vals := make([]string, entriesPerPg)
		for i := range entriesPerPg {
			v := fmt.Sprintf("k-%06d-%s", p*entriesPerPg+i, pad)
			vals[i] = v
			allValues = append(allValues, v)
		}
		pages[p] = vals
	}

	syms := []string{"big"}
	_, symTable := buildSyntheticV4Symbols(t, syms)
	img, postStart, tableOrigin, dirOff, dirSize, ranges := buildSyntheticPPOT0002([]syntheticV4Group{
		{name: "big", commonPrefix: "k-", pages: pages},
	})
	dirRel := dirOff - tableOrigin

	var sec2 bytes.Buffer
	summary, err := EncodePostingsV4PagedFromPPOT(t.Context(), &sec2, PostingsV4EncodeOptions{
		DirReader:           bytes.NewReader(img[dirRel : dirRel+dirSize]),
		DirSize:             dirSize,
		PostingsStart:       postStart,
		PostingsTableOrigin: tableOrigin,
		DirOffsetInTSDB:     dirOff,
		TargetSampleFactor:  32,
		PageReader: func(_ context.Context, rel, sz uint64) ([]byte, error) {
			return img[rel : rel+sz], nil
		},
		StrictPage0:  true,
		SymbolsTable: symTable,
	})
	require.NoError(t, err)

	// Verify CardinalityThreshold caps spans via cardinalityCappedLen (minimum 8 buckets here).
	sec2Bytes := sec2.Bytes()
	cappedDir, _, _, err := DecodePostingsV4Paged(bufio.NewReader(bytes.NewReader(sec2Bytes)), PostingsV4DecodeParams{
		UncompressedLen:          uint64(len(sec2Bytes)),
		SymbolCount:              uint32(len(syms)),
		PostingsSamplingFactor:   summary.PostingsSamplingFactor,
		TSDBPostingsOffset:       postStart,
		TSDBPostingsEndOffset:    tableOrigin,
		GroupCount:               summary.GroupCount,
		TotalSpans:               summary.TotalSpans,
		TotalUnpackedStringBytes: summary.TotalUnpackedStringBytes,
		PagesEndRelOffset:        summary.PagesEndRelOffset,
	}, SamplingConfig{Factor: 32, CardinalityThreshold: 1})
	require.NoError(t, err)
	require.Equal(t, uint32(8), cappedDir.groups[0].spanCount)

	// Coalesce all 64 pages (~2.8 MiB) into 1 single oversized span using Factor: 4096
	// so v4SpanScanner must perform 3 sequential <= 1 MiB refills across the single span.
	dir, _, _, err := DecodePostingsV4Paged(bufio.NewReader(bytes.NewReader(sec2Bytes)), PostingsV4DecodeParams{
		UncompressedLen:          uint64(len(sec2Bytes)),
		SymbolCount:              uint32(len(syms)),
		PostingsSamplingFactor:   summary.PostingsSamplingFactor,
		TSDBPostingsOffset:       postStart,
		TSDBPostingsEndOffset:    tableOrigin,
		GroupCount:               summary.GroupCount,
		TotalSpans:               summary.TotalSpans,
		TotalUnpackedStringBytes: summary.TotalUnpackedStringBytes,
		PagesEndRelOffset:        summary.PagesEndRelOffset,
	}, SamplingConfig{Factor: 4096})
	require.NoError(t, err)
	require.Equal(t, uint32(1), dir.groups[0].spanCount)
	require.Equal(t, uint32(numPages), dir.spanPageCount(0, 0))
	_, totalSpanBytes := dir.spanPageRange(0, 0)
	require.Greater(t, totalSpanBytes, uint64(2*v4TargetBatchBytes+v4TargetBatchBytes/2))

	pageRelStarts := make([]uint64, numPages)
	pageSizes := make([]uint64, numPages)
	curRel := uint64(postingsV4HeaderLen)
	boundaryPage := -1
	for p := range numPages {
		raw := encodeRawV4Page(pages[p], makeDummyOffsets(p, entriesPerPg))
		pageRelStarts[p] = curRel
		pageSizes[p] = uint64(len(raw))
		if boundaryPage < 0 && (curRel+pageSizes[p]-postingsV4HeaderLen) <= v4TargetBatchBytes &&
			(curRel+pageSizes[p]+pageSizes[p]-postingsV4HeaderLen) > v4TargetBatchBytes {
			boundaryPage = p
		}
		curRel += pageSizes[p]
	}
	require.Greater(t, boundaryPage, 0)
	require.Less(t, boundaryPage, numPages-2)

	boundaryLastVal := pages[boundaryPage][entriesPerPg-1]
	nextPageFirstVal := pages[boundaryPage+1][0]

	t.Run("early_stop_on_page0", func(t *testing.T) {
		fac := &countingRangeFactory{data: img}
		tbl, err := NewPostingsOffsetsTableV4FromDirectory(fac, 0, tableOrigin, dir)
		require.NoError(t, err)
		got, found, err := tbl.PostingsOffset(t.Context(), "big", pages[0][0])
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, ranges["big"][pages[0][0]], got)
		require.Equal(t, int64(1), fac.reads.Load())
	})

	t.Run("boundary_entry_across_1MiB_refill", func(t *testing.T) {
		fac := &countingRangeFactory{data: img}
		tbl, err := NewPostingsOffsetsTableV4FromDirectory(fac, 0, tableOrigin, dir)
		require.NoError(t, err)

		got, found, err := tbl.PostingsOffset(t.Context(), "big", boundaryLastVal)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, ranges["big"][boundaryLastVal], got)
		require.Equal(t, int64(2), fac.reads.Load())

		// Batch lookup containing both boundaryPage's last entry and boundaryPage+1's first entry
		// verifies lookupValuesInSpan breaks before reading invalidated lastVal after peekNextPageBase shifts sc.buf.
		fac.reads.Store(0)
		batch, supported, err := tbl.(PostingsBatchReader).PostingsOffsetsForValues(
			t.Context(), "big", []string{pages[0][1], boundaryLastVal, nextPageFirstVal, pages[numPages-1][entriesPerPg-1]},
		)
		require.NoError(t, err)
		require.True(t, supported)
		require.Len(t, batch, 4)
		require.Equal(t, ranges["big"][pages[0][1]], batch[0].Off)
		require.Equal(t, ranges["big"][boundaryLastVal], batch[1].Off)
		require.Equal(t, ranges["big"][nextPageFirstVal], batch[2].Off)
		require.Equal(t, ranges["big"][pages[numPages-1][entriesPerPg-1]], batch[3].Off)
		require.Equal(t, int64(3), fac.reads.Load())
	})

	t.Run("filtered_and_unfiltered_enumeration_chunk_ownership", func(t *testing.T) {
		fac := &countingRangeFactory{data: img}
		tbl, err := NewPostingsOffsetsTableV4FromDirectory(fac, 0, tableOrigin, dir)
		require.NoError(t, err)

		filtered, err := tbl.LabelValuesOffsets(t.Context(), "big", "", func(v string) bool {
			return v == boundaryLastVal || v == nextPageFirstVal
		})
		require.NoError(t, err)
		require.Len(t, filtered, 2)
		require.Equal(t, boundaryLastVal, filtered[0].LabelValue)
		require.Equal(t, ranges["big"][boundaryLastVal], filtered[0].Off)
		require.Equal(t, nextPageFirstVal, filtered[1].LabelValue)
		require.Equal(t, ranges["big"][nextPageFirstVal], filtered[1].Off)

		fac.reads.Store(0)
		all, err := tbl.LabelValuesOffsets(t.Context(), "big", "", nil)
		require.NoError(t, err)
		require.Len(t, all, len(allValues))
		require.Equal(t, int64(3), fac.reads.Load())
		for i, wantVal := range allValues {
			require.Equal(t, wantVal, all[i].LabelValue)
			require.Equal(t, ranges["big"][wantVal], all[i].Off)
		}
	})

	t.Run("bitrot_on_next_page_during_peek_and_intermediate_page", func(t *testing.T) {
		corruptNext := slices.Clone(img)
		corruptNext[pageRelStarts[boundaryPage+1]+pageSizes[boundaryPage+1]-1] ^= 0x01
		tblNext, err := NewPostingsOffsetsTableV4FromDirectory(&countingRangeFactory{data: corruptNext}, 0, tableOrigin, dir)
		require.NoError(t, err)
		_, _, err = tblNext.PostingsOffset(t.Context(), "big", boundaryLastVal)
		require.ErrorIs(t, err, encoding.ErrInvalidChecksum)

		corruptMid := slices.Clone(img)
		corruptMid[pageRelStarts[2]+pageSizes[2]-1] ^= 0x01
		tblMid, err := NewPostingsOffsetsTableV4FromDirectory(&countingRangeFactory{data: corruptMid}, 0, tableOrigin, dir)
		require.NoError(t, err)
		_, _, err = tblMid.PostingsOffset(t.Context(), "big", pages[numPages-1][0])
		require.ErrorIs(t, err, encoding.ErrInvalidChecksum)
	})

	t.Run("cross_refill_monotonicity_violation", func(t *testing.T) {
		badImg := slices.Clone(img)
		badVals := slices.Clone(pages[boundaryPage+1])
		badVals[0] = boundaryLastVal
		badOffs := make([]uint64, entriesPerPg)
		for i := range entriesPerPg {
			badOffs[i] = uint64(ranges["big"][pages[boundaryPage+1][i]].Start) - 4
		}
		badPage := encodeRawV4Page(badVals, badOffs)
		require.Equal(t, int(pageSizes[boundaryPage+1]), len(badPage))
		copy(badImg[pageRelStarts[boundaryPage+1]:pageRelStarts[boundaryPage+1]+pageSizes[boundaryPage+1]], badPage)

		tblBad, err := NewPostingsOffsetsTableV4FromDirectory(&countingRangeFactory{data: badImg}, 0, tableOrigin, dir)
		require.NoError(t, err)
		_, err = tblBad.LabelValuesOffsets(t.Context(), "big", "", nil)
		require.ErrorContains(t, err, "unsorted postings values")
	})
}

func makeDummyOffsets(pageIdx, entriesPerPg int) []uint64 {
	offs := make([]uint64, entriesPerPg)
	base := uint64(64 + pageIdx*entriesPerPg*16)
	for i := range entriesPerPg {
		offs[i] = base + uint64(i*16)
	}
	return offs
}

func FuzzV4ChunkedSpanScan(f *testing.F) {
	img, postStart, tableOrigin, dirOff, dirSize, _ := buildSyntheticPPOT0002([]syntheticV4Group{
		{name: "pod", commonPrefix: "p-", pages: [][]string{{"p-0", "p-1"}, {"p-2", "p-3"}}},
	})
	dirRel := dirOff - tableOrigin
	validPages := img[postingsV4HeaderLen:dirRel]
	f.Add(validPages)
	f.Add(validPages[:len(validPages)/2])
	f.Add([]byte{})

	syms := []string{"pod"}
	_, symTable := buildSyntheticV4Symbols(f, syms)
	ctx := context.Background()

	var sec2 bytes.Buffer
	summary, err := EncodePostingsV4PagedFromPPOT(ctx, &sec2, PostingsV4EncodeOptions{
		DirReader:           bytes.NewReader(img[dirRel : dirRel+dirSize]),
		DirSize:             dirSize,
		PostingsStart:       postStart,
		PostingsTableOrigin: tableOrigin,
		DirOffsetInTSDB:     dirOff,
		TargetSampleFactor:  32,
		PageReader: func(_ context.Context, rel, sz uint64) ([]byte, error) {
			return img[rel : rel+sz], nil
		},
		StrictPage0:  true,
		SymbolsTable: symTable,
	})
	if err != nil {
		f.Fatal(err)
	}
	dir, _, _, err := DecodePostingsV4Paged(bufio.NewReader(&sec2), PostingsV4DecodeParams{
		UncompressedLen:          uint64(sec2.Len()),
		SymbolCount:              uint32(len(syms)),
		PostingsSamplingFactor:   summary.PostingsSamplingFactor,
		TSDBPostingsOffset:       postStart,
		TSDBPostingsEndOffset:    tableOrigin,
		GroupCount:               summary.GroupCount,
		TotalSpans:               summary.TotalSpans,
		TotalUnpackedStringBytes: summary.TotalUnpackedStringBytes,
		PagesEndRelOffset:        summary.PagesEndRelOffset,
	}, SamplingConfig{Factor: 4096})
	if err != nil {
		f.Fatal(err)
	}

	f.Fuzz(func(t *testing.T, pageBlob []byte) {
		buf := make([]byte, postingsV4HeaderLen+len(pageBlob))
		copy(buf[postingsV4HeaderLen:], pageBlob)
		tbl, err := NewPostingsOffsetsTableV4FromDirectory(&countingRangeFactory{data: buf}, 0, tableOrigin, dir)
		if err != nil {
			return
		}
		_, _, _ = tbl.PostingsOffset(t.Context(), "pod", "p-1")
		_, _, _ = tbl.(PostingsBatchReader).PostingsOffsetsForValues(t.Context(), "pod", []string{"p-1", "p-2"})
		_, _ = tbl.LabelValuesOffsets(t.Context(), "pod", "", nil)
		_, _ = tbl.LabelValuesOffsets(t.Context(), "pod", "p-", func(string) bool { return true })
	})
}

func TestPostingsV4Paged_RealPrometheusIndexWriterRoundTrip(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "index")
	w, err := index.NewWriterWithOptions(ctx, path, index.WriterOptions{FormatVersion: index.FormatV4})
	require.NoError(t, err)
	syms := []string{"job", "pod", "prod"}
	for i := range 200 {
		syms = append(syms, fmt.Sprintf("pod-%04d", i))
	}
	slices.Sort(syms)
	for _, s := range syms {
		require.NoError(t, w.AddSymbol(s))
	}
	for i := range 200 {
		require.NoError(t, w.AddSeries(storage.SeriesRef(i), labels.FromStrings("job", "prod", "pod", fmt.Sprintf("pod-%04d", i))))
	}
	require.NoError(t, w.Close())

	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	toc, err := index.NewTOCFromByteSlice(realByteSliceForTest(raw))
	require.NoError(t, err)
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()

	var hdr [postingsV4HeaderLen]byte
	_, err = f.ReadAt(hdr[:], int64(toc.PostingsTable))
	require.NoError(t, err)
	dirOff, dirSize, err := ReadPPOT0002Header(hdr[:], toc.PostingsTable, uint64(len(raw))-52)
	require.NoError(t, err)

	symFac := streamencoding.NewFileDecbufFactory(path)
	defer symFac.Close()
	cnt, offs, pEnd, err := SparseValuesFromV4SymbolsTableWithPayloadEnd(ctx, symFac, int(toc.Symbols), int(toc.Series), true)
	require.NoError(t, err)
	sparseSyms, err := NewSparseSymbolsWithPayloadEnd(cnt, offs, pEnd)
	require.NoError(t, err)
	symTable, err := NewSymbolsTableReader(index.FormatV4, symFac, int(toc.Symbols), sparseSyms)
	require.NoError(t, err)

	var sec2 bytes.Buffer
	summary, err := EncodePostingsV4PagedFromPPOT(ctx, &sec2, PostingsV4EncodeOptions{
		DirReader:           &sectionReaderAt{r: f, base: int64(dirOff)},
		DirSize:             dirSize,
		PostingsStart:       toc.Postings,
		PostingsTableOrigin: toc.PostingsTable,
		DirOffsetInTSDB:     dirOff,
		TargetSampleFactor:  64, // Exercise build-time coalescing + ExplicitPageCounts.
		PageReader: func(_ context.Context, rel, sz uint64) ([]byte, error) {
			b := make([]byte, sz)
			_, err := f.ReadAt(b, int64(toc.PostingsTable+rel))
			return b, err
		},
		StrictPage0:  true,
		SymbolsTable: symTable,
	})
	require.NoError(t, err)
	require.Equal(t, uint32(64), summary.PostingsSamplingFactor)

	sec2Len := uint64(sec2.Len())
	dir, nameSyms, decoded, err := DecodePostingsV4Paged(bufio.NewReader(&sec2), PostingsV4DecodeParams{
		UncompressedLen:          sec2Len,
		SymbolCount:              uint32(cnt),
		PostingsSamplingFactor:   summary.PostingsSamplingFactor,
		TSDBPostingsOffset:       toc.Postings,
		TSDBPostingsEndOffset:    toc.PostingsTable,
		GroupCount:               summary.GroupCount,
		TotalSpans:               summary.TotalSpans,
		TotalUnpackedStringBytes: summary.TotalUnpackedStringBytes,
		PagesEndRelOffset:        summary.PagesEndRelOffset,
	}, SamplingConfig{Factor: 32})
	require.NoError(t, err)
	require.Equal(t, sec2Len, decoded)
	require.Equal(t, []string{"job", "pod"}, dir.LabelNames())
	require.Len(t, nameSyms, 2)

	tbl, err := NewPostingsOffsetsTableV4FromDirectory(symFac, toc.PostingsTable, toc.PostingsTable, dir)
	require.NoError(t, err)
	for i := range 200 {
		v := fmt.Sprintf("pod-%04d", i)
		rng, found, err := tbl.PostingsOffset(ctx, "pod", v)
		require.NoError(t, err)
		require.True(t, found)
		require.Greater(t, rng.End, rng.Start)
	}
}

type sectionReaderAt struct {
	r    *os.File
	base int64
}

func (s *sectionReaderAt) ReadAt(p []byte, off int64) (int, error) {
	return s.r.ReadAt(p, s.base+off)
}

type realByteSliceForTest []byte

func (b realByteSliceForTest) Len() int              { return len(b) }
func (b realByteSliceForTest) Range(s, e int) []byte { return b[s:e] }
func (b realByteSliceForTest) Sub(s, e int) index.ByteSlice {
	return b[s:e]
}

func TestDecodePostingsV4Paged_CoalescingReducesRetainedCapacity(t *testing.T) {
	// High-cardinality fixture with 2 labels x 256 pages (512 spans total, well below
	// postingsV4MaxPreallocSpans) so coalescing must avoid preallocating from uncoalesced counts.
	const (
		numPages     = 256
		entriesPerPg = 32
	)
	pad := strings.Repeat("x", 40)
	makePages := func(prefix string) [][]string {
		pages := make([][]string, numPages)
		for p := range numPages {
			vals := make([]string, entriesPerPg)
			for i := range entriesPerPg {
				vals[i] = fmt.Sprintf("%s%06d-%s", prefix, p*entriesPerPg+i, pad)
			}
			pages[p] = vals
		}
		return pages
	}

	podPages := makePages("pod-")
	reqPages := makePages("req-")
	syms := []string{"env", "pod", "req"}
	_, symTable := buildSyntheticV4Symbols(t, syms)
	img, postStart, tableOrigin, dirOff, dirSize, ranges := buildSyntheticPPOT0002([]syntheticV4Group{
		{name: "env", commonPrefix: "", pages: [][]string{{"prod"}}},
		{name: "pod", commonPrefix: "pod-", pages: podPages},
		{name: "req", commonPrefix: "req-", pages: reqPages},
	})
	dirRel := dirOff - tableOrigin

	var sec2 bytes.Buffer
	summary, err := EncodePostingsV4PagedFromPPOT(t.Context(), &sec2, PostingsV4EncodeOptions{
		DirReader:           bytes.NewReader(img[dirRel : dirRel+dirSize]),
		DirSize:             dirSize,
		PostingsStart:       postStart,
		PostingsTableOrigin: tableOrigin,
		DirOffsetInTSDB:     dirOff,
		TargetSampleFactor:  32,
		PageReader: func(_ context.Context, rel, sz uint64) ([]byte, error) {
			return img[rel : rel+sz], nil
		},
		StrictPage0:  true,
		SymbolsTable: symTable,
	})
	require.NoError(t, err)
	sec2Bytes := sec2.Bytes()

	decodeWith := func(sampling SamplingConfig, compressed bool) *SparsePostingsDirectoryV4 {
		t.Helper()
		dir, _, decoded, err := DecodePostingsV4Paged(bufio.NewReader(bytes.NewReader(sec2Bytes)), PostingsV4DecodeParams{
			UncompressedLen:          uint64(len(sec2Bytes)),
			Compressed:               compressed,
			SymbolCount:              uint32(len(syms)),
			PostingsSamplingFactor:   summary.PostingsSamplingFactor,
			TSDBPostingsOffset:       postStart,
			TSDBPostingsEndOffset:    tableOrigin,
			GroupCount:               summary.GroupCount,
			TotalSpans:               summary.TotalSpans,
			TotalUnpackedStringBytes: summary.TotalUnpackedStringBytes,
			PagesEndRelOffset:        summary.PagesEndRelOffset,
		}, sampling)
		require.NoError(t, err)
		require.Equal(t, uint64(len(sec2Bytes)), decoded)
		return dir
	}

	uncapped := decodeWith(SamplingConfig{Factor: 32}, false)
	require.Nil(t, uncapped.spanPageCounts)
	require.Equal(t, int(summary.TotalSpans), len(uncapped.spanPageRelEnds))

	for _, tc := range []struct {
		name       string
		sampling   SamplingConfig
		compressed bool
	}{
		{name: "factor_increase_uncompressed", sampling: SamplingConfig{Factor: 512}, compressed: false},
		{name: "factor_increase_compressed", sampling: SamplingConfig{Factor: 512}, compressed: true},
		{name: "cardinality_threshold_uncompressed", sampling: SamplingConfig{Factor: 32, CardinalityThreshold: 256}, compressed: false},
		{name: "cardinality_threshold_compressed", sampling: SamplingConfig{Factor: 32, CardinalityThreshold: 256}, compressed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			coalesced := decodeWith(tc.sampling, tc.compressed)
			require.NotNil(t, coalesced.spanPageCounts)
			require.Equal(t, len(coalesced.spanPageRelEnds), len(coalesced.spanPageCounts))

			// Backing-array capacities must shrink substantially rather than retaining uncoalesced capacity.
			require.Less(t, cap(coalesced.stringBlob), cap(uncapped.stringBlob)/2)
			require.Less(t, cap(coalesced.blobEnds), cap(uncapped.blobEnds)/2)
			require.Less(t, cap(coalesced.spanPageRelEnds), cap(uncapped.spanPageRelEnds)/2)
			require.Less(t, cap(coalesced.spanPostingsRelEnds), cap(uncapped.spanPostingsRelEnds)/2)

			// Verify identical lookup, batch lookup, enumeration, and estimation behavior against ground truth.
			tbl, err := NewPostingsOffsetsTableV4FromDirectory(&countingRangeFactory{data: img}, 0, tableOrigin, coalesced)
			require.NoError(t, err)
			uncappedTbl, err := NewPostingsOffsetsTableV4FromDirectory(&countingRangeFactory{data: img}, 0, tableOrigin, uncapped)
			require.NoError(t, err)

			sampleVals := []string{podPages[0][0], podPages[127][15], podPages[255][entriesPerPg-1]}
			for _, v := range sampleVals {
				got, found, err := tbl.PostingsOffset(t.Context(), "pod", v)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, ranges["pod"][v], got)
			}
			_, found, err := tbl.PostingsOffset(t.Context(), "pod", "pod-999999")
			require.NoError(t, err)
			require.False(t, found)

			batch, supported, err := tbl.(PostingsBatchReader).PostingsOffsetsForValues(t.Context(), "pod", sampleVals)
			require.NoError(t, err)
			require.True(t, supported)
			require.Len(t, batch, len(sampleVals))
			for i, v := range sampleVals {
				require.Equal(t, v, batch[i].LabelValue)
				require.Equal(t, ranges["pod"][v], batch[i].Off)
			}

			gotPrefix, err := tbl.LabelValuesOffsets(t.Context(), "req", "req-0001", nil)
			require.NoError(t, err)
			wantPrefix, err := uncappedTbl.LabelValuesOffsets(t.Context(), "req", "req-0001", nil)
			require.NoError(t, err)
			require.Equal(t, wantPrefix, gotPrefix)

			estCoalesced, supported, err := tbl.(PostingsEstimator).EstimatePostings(t.Context(), "pod", "pod-000", nil)
			require.NoError(t, err)
			require.True(t, supported)
			estUncapped, _, err := uncappedTbl.(PostingsEstimator).EstimatePostings(t.Context(), "pod", "pod-000", nil)
			require.NoError(t, err)
			// Coalescing can only widen or match span coverage, never underestimate pages or bytes.
			require.GreaterOrEqual(t, estCoalesced.Pages, estUncapped.Pages)
			require.GreaterOrEqual(t, estCoalesced.PostingsBytes, estUncapped.PostingsBytes)
		})
	}
}

func TestDecodePostingsV4Paged_ExactPreallocWhenCoalescingCannotTrigger(t *testing.T) {
	// Protects small/below-threshold blocks from unnecessary reallocations when CardinalityThreshold
	// is enabled globally or when Factor increases on a 1-span directory.
	buildSec2 := func(t *testing.T, numPages int, targetFactor int) ([]byte, PostingsV4EncodeSummary, int) {
		t.Helper()
		pages := make([][]string, numPages)
		for p := range numPages {
			pages[p] = []string{fmt.Sprintf("v-%04d-a", p), fmt.Sprintf("v-%04d-b", p)}
		}
		syms := []string{"lbl"}
		_, symTable := buildSyntheticV4Symbols(t, syms)
		img, postStart, tableOrigin, dirOff, dirSize, _ := buildSyntheticPPOT0002([]syntheticV4Group{
			{name: "lbl", commonPrefix: "v-", pages: pages},
		})
		dirRel := dirOff - tableOrigin
		var sec2 bytes.Buffer
		summary, err := EncodePostingsV4PagedFromPPOT(t.Context(), &sec2, PostingsV4EncodeOptions{
			DirReader:           bytes.NewReader(img[dirRel : dirRel+dirSize]),
			DirSize:             dirSize,
			PostingsStart:       postStart,
			PostingsTableOrigin: tableOrigin,
			DirOffsetInTSDB:     dirOff,
			TargetSampleFactor:  targetFactor,
			PageReader: func(_ context.Context, rel, sz uint64) ([]byte, error) {
				return img[rel : rel+sz], nil
			},
			StrictPage0:  true,
			SymbolsTable: symTable,
		})
		require.NoError(t, err)
		return sec2.Bytes(), summary, len(syms)
	}

	t.Run("threshold_above_total_spans_keeps_exact_prealloc", func(t *testing.T) {
		sec2Bytes, summary, symCount := buildSec2(t, 16, 32)
		dir, _, _, err := DecodePostingsV4Paged(bufio.NewReader(bytes.NewReader(sec2Bytes)), PostingsV4DecodeParams{
			UncompressedLen:          uint64(len(sec2Bytes)),
			SymbolCount:              uint32(symCount),
			PostingsSamplingFactor:   summary.PostingsSamplingFactor,
			TSDBPostingsOffset:       64,
			TSDBPostingsEndOffset:    64 + 16*2*16,
			GroupCount:               summary.GroupCount,
			TotalSpans:               summary.TotalSpans,
			TotalUnpackedStringBytes: summary.TotalUnpackedStringBytes,
			PagesEndRelOffset:        summary.PagesEndRelOffset,
		}, SamplingConfig{Factor: 32, CardinalityThreshold: 100_000})
		require.NoError(t, err)
		require.Nil(t, dir.spanPageCounts)
		require.Equal(t, len(dir.stringBlob), cap(dir.stringBlob))
		require.Equal(t, len(dir.blobEnds), cap(dir.blobEnds))
		require.Equal(t, len(dir.spanPageRelEnds), cap(dir.spanPageRelEnds))
		require.Equal(t, len(dir.spanPostingsRelEnds), cap(dir.spanPostingsRelEnds))
	})

	t.Run("single_span_build_time_coalesced_backfills_page_counts_exact", func(t *testing.T) {
		// 4 pages (8 entries) build-time coalesced with TargetSampleFactor=64 produces SpanCount=1
		// with ExplicitPageCounts=true and PageCount=4, exercising remGroupSpans == 0 backfill.
		sec2Bytes, summary, symCount := buildSec2(t, 4, 64)
		require.Equal(t, uint32(1), summary.TotalSpans)
		dir, _, _, err := DecodePostingsV4Paged(bufio.NewReader(bytes.NewReader(sec2Bytes)), PostingsV4DecodeParams{
			UncompressedLen:          uint64(len(sec2Bytes)),
			SymbolCount:              uint32(symCount),
			PostingsSamplingFactor:   summary.PostingsSamplingFactor,
			TSDBPostingsOffset:       64,
			TSDBPostingsEndOffset:    64 + 4*2*16,
			GroupCount:               summary.GroupCount,
			TotalSpans:               summary.TotalSpans,
			TotalUnpackedStringBytes: summary.TotalUnpackedStringBytes,
			PagesEndRelOffset:        summary.PagesEndRelOffset,
		}, SamplingConfig{Factor: 256})
		require.NoError(t, err)
		require.Equal(t, []uint32{4}, dir.spanPageCounts)
		require.Equal(t, len(dir.spanPageCounts), cap(dir.spanPageCounts))
		require.Equal(t, len(dir.stringBlob), cap(dir.stringBlob))
		require.Equal(t, len(dir.spanPageRelEnds), cap(dir.spanPageRelEnds))
	})
}

func TestDecodePostingsV4Paged_BoundsGuards(t *testing.T) {
	// Guards against crafted uncompressed headers claiming impossible counts or lengths
	// that would otherwise trigger multi-gigabyte allocations or integer overflows.
	var groupHeaderWithImpossibleSpanBytes bytes.Buffer
	{
		// Single group with pageWidth=4 (code 2), postWidth=4 (code 2), hasUpperFences=true => minSpanBytes=10,
		// spanCount=10 requires 100 bytes, exceeding the 20 trailing bytes in UncompressedLen.
		flags := postingsV4FlagHasUpperFences | (2 << postingsV4FlagPageWidthShift) | (2 << postingsV4FlagPostWidthShift)
		groupHeaderWithImpossibleSpanBytes.WriteByte(flags)
		groupHeaderWithImpossibleSpanBytes.WriteByte(0) // empty name
		var be32 [4]byte
		binary.BigEndian.PutUint32(be32[:], 10) // grpEntries
		groupHeaderWithImpossibleSpanBytes.Write(be32[:])
		binary.BigEndian.PutUint32(be32[:], 10) // grpPages
		groupHeaderWithImpossibleSpanBytes.Write(be32[:])
		binary.BigEndian.PutUint32(be32[:], 10) // spanCount
		groupHeaderWithImpossibleSpanBytes.Write(be32[:])
		var uv [binary.MaxVarintLen64]byte
		groupHeaderWithImpossibleSpanBytes.Write(uv[:binary.PutUvarint(uv[:], 0)])     // pageStartGap
		groupHeaderWithImpossibleSpanBytes.Write(uv[:binary.PutUvarint(uv[:], 10*33)]) // groupPageBytes
		groupHeaderWithImpossibleSpanBytes.Write(uv[:binary.PutUvarint(uv[:], 0)])     // postingsStartGap
		groupHeaderWithImpossibleSpanBytes.Write(uv[:binary.PutUvarint(uv[:], 10*8)])  // groupPostingsBytes
		groupHeaderWithImpossibleSpanBytes.WriteByte(0)                                // empty commonPrefix
		groupHeaderWithImpossibleSpanBytes.Write(make([]byte, 20))                     // fewer than 10*10 bytes
	}

	for _, tc := range []struct {
		name   string
		params PostingsV4DecodeParams
		raw    []byte
	}{
		{
			name: "uncompressed_len_exceeds_max_int",
			params: PostingsV4DecodeParams{
				UncompressedLen:        uint64(math.MaxInt),
				PostingsSamplingFactor: 32,
				GroupCount:             1,
			},
		},
		{
			name: "total_spans_exceeds_uncompressed_len",
			params: PostingsV4DecodeParams{
				UncompressedLen:        64,
				PostingsSamplingFactor: 32,
				GroupCount:             1,
				TotalSpans:             10_000_000,
			},
		},
		{
			name: "huge_unpacked_string_bytes_on_small_uncompressed_section",
			params: PostingsV4DecodeParams{
				UncompressedLen:          32,
				PostingsSamplingFactor:   32,
				GroupCount:               1,
				TotalSpans:               1,
				TotalUnpackedStringBytes: math.MaxUint64,
			},
		},
		{
			name: "per_group_span_count_exceeds_remaining_bytes",
			params: PostingsV4DecodeParams{
				UncompressedLen:          uint64(groupHeaderWithImpossibleSpanBytes.Len()),
				PostingsSamplingFactor:   32,
				TSDBPostingsOffset:       64,
				TSDBPostingsEndOffset:    64 + 10*8,
				GroupCount:               1,
				TotalSpans:               10,
				TotalUnpackedStringBytes: 0,
				PagesEndRelOffset:        postingsV4HeaderLen + 10*33,
			},
			raw: groupHeaderWithImpossibleSpanBytes.Bytes(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, err := DecodePostingsV4Paged(bufio.NewReader(bytes.NewReader(tc.raw)), tc.params, SamplingConfig{Factor: 32})
			require.ErrorIs(t, err, streamencoding.ErrInvalidSize)
		})
	}
}

func makeSyntheticSparseSymbols(tb testing.TB, totalSymbols int) SparseSymbols {
	tb.Helper()
	numSamples := NumSampledSymbols(totalSymbols)
	offsets := make([]int, numSamples)
	off := 12
	for i := range numSamples {
		offsets[i] = off
		off += symbolFactor * 16
	}
	sparse, err := NewSparseSymbolsWithPayloadEnd(totalSymbols, offsets, uint64(off))
	require.NoError(tb, err)
	return sparse
}

type benchCountingDiscard struct {
	writes int64
}

func (w *benchCountingDiscard) Write(p []byte) (int, error) {
	w.writes++
	return len(p), nil
}

func BenchmarkEncodeSymbolsDirectory(b *testing.B) {
	for _, symbolCount := range []int{10_000, 100_000, 400_000} {
		b.Run(fmt.Sprintf("symbols-%d", symbolCount), func(b *testing.B) {
			sparse := makeSyntheticSparseSymbols(b, symbolCount)
			dst := &benchCountingDiscard{}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := EncodeSymbolsDirectory(dst, sparse); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(dst.writes)/float64(b.N), "writes/op")
		})
	}
}

type countingBufferWriter struct {
	buf      bytes.Buffer
	writes   int
	failOn   int // 1-indexed write call to fail on; 0 disables failure
	writeErr error
}

func (w *countingBufferWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.failOn > 0 && w.writes == w.failOn {
		return 0, w.writeErr
	}
	return w.buf.Write(p)
}

func TestEncodeSymbolsDirectory_BufferingAndFlushErrors(t *testing.T) {
	referenceEncode := func(s SparseSymbols) []byte {
		var out bytes.Buffer
		var hdr [12]byte
		binary.BigEndian.PutUint64(hdr[0:8], s.PayloadEnd()-8)
		binary.BigEndian.PutUint32(hdr[8:12], uint32(s.Count()))
		out.Write(hdr[:])
		var uv [binary.MaxVarintLen64]byte
		var prev uint64
		for i := range s.NumOffsets() {
			off := uint64(s.tableOffset(i))
			out.Write(uv[:binary.PutUvarint(uv[:], off-prev)])
			prev = off
		}
		return out.Bytes()
	}

	t.Run("multi_buffer_batching_and_byte_equivalence", func(t *testing.T) {
		// 1,000,000 symbols => 31,250 samples (~62.5 KiB encoded), requiring multiple 32 KiB flushes
		// rather than 31,251 individual writes.
		sparse := makeSyntheticSparseSymbols(t, 1_000_000)
		dst := &countingBufferWriter{}
		written, err := EncodeSymbolsDirectory(dst, sparse)
		require.NoError(t, err)
		want := referenceEncode(sparse)
		require.Equal(t, uint64(len(want)), written)
		require.Equal(t, want, dst.buf.Bytes())

		expectedWrites := (len(want) + 32*1024 - 1) / (32 * 1024)
		require.LessOrEqual(t, dst.writes, expectedWrites+1)
		require.Less(t, dst.writes, 10)

		decoded, n, err := DecodeSymbolsDirectory(bufio.NewReader(&dst.buf), written, sparse.PayloadEnd())
		require.NoError(t, err)
		require.Equal(t, written, n)
		require.True(t, sparse.Equal(decoded))
	})

	t.Run("empty_directory_writes_header_in_single_write", func(t *testing.T) {
		sparse, err := NewSparseSymbolsWithPayloadEnd(0, nil, 12)
		require.NoError(t, err)
		dst := &countingBufferWriter{}
		written, err := EncodeSymbolsDirectory(dst, sparse)
		require.NoError(t, err)
		require.Equal(t, uint64(12), written)
		require.Equal(t, 1, dst.writes)
		require.Equal(t, referenceEncode(sparse), dst.buf.Bytes())
	})

	t.Run("flush_error_propagates_and_returns_zero_written", func(t *testing.T) {
		// Small directory fits entirely in the buffer so the error only occurs on explicit Flush().
		sparse := makeSyntheticSparseSymbols(t, 1_000)
		wantErr := io.ErrShortWrite
		dst := &countingBufferWriter{failOn: 1, writeErr: wantErr}
		written, err := EncodeSymbolsDirectory(dst, sparse)
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, written)
		require.Equal(t, 1, dst.writes)
	})

	t.Run("caller_owned_bufio_writer_not_flushed_prematurely", func(t *testing.T) {
		sparse := makeSyntheticSparseSymbols(t, 500)
		dst := &countingBufferWriter{}
		callerBW := bufio.NewWriterSize(dst, 64*1024)
		_, err := callerBW.WriteString("prefix")
		require.NoError(t, err)

		written, err := EncodeSymbolsDirectory(callerBW, sparse)
		require.NoError(t, err)
		require.Equal(t, uint64(len(referenceEncode(sparse))), written)
		require.Zero(t, dst.writes, "EncodeSymbolsDirectory must not flush caller-owned bufio.Writer")

		require.NoError(t, callerBW.Flush())
		require.Equal(t, 1, dst.writes)
		require.Equal(t, append([]byte("prefix"), referenceEncode(sparse)...), dst.buf.Bytes())
	})
}

func TestSparsePostingsDirectoryV4_BuildGroupHash_RandomizedSeed(t *testing.T) {
	newDir := func(names []string) *SparsePostingsDirectoryV4 {
		d := &SparsePostingsDirectoryV4{
			groups: make([]labelGroupV4, len(names)),
		}
		for _, name := range names {
			// Each group occupies 3 base string slots (Name, CommonPrefix, MinKeySuffix) with 0 spans.
			d.stringBlob = append(d.stringBlob, name...)
			end := uint32(len(d.stringBlob))
			d.blobEnds = append(d.blobEnds, end, end, end)
		}
		d.buildGroupHash()
		return d
	}

	empty := newDir(nil)
	require.Nil(t, empty.groupHash)
	require.Equal(t, -1, empty.lookupGroup("__name__"))

	names := []string{"", "__name__", "cluster", "env", "instance", "job", "namespace", "pod"}
	d1 := newDir(names)
	d2 := newDir(names)

	// Per-directory randomized seeds prevent fixed-hash collision flooding.
	require.NotEqual(t, maphash.Seed{}, d1.groupHashSeed)
	require.NotEqual(t, maphash.Seed{}, d2.groupHashSeed)
	require.NotEqual(t, d1.groupHashSeed, d2.groupHashSeed)

	for _, d := range []*SparsePostingsDirectoryV4{d1, d2} {
		for wantIdx, name := range names {
			require.Equal(t, wantIdx, d.lookupGroup(name))
		}
		require.Equal(t, -1, d.lookupGroup("missing"))
	}
}
