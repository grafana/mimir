// SPDX-License-Identifier: AGPL-3.0-only

package indexheader

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/go-kit/log"
	"github.com/klauspost/compress/s2"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
	streamindex "github.com/grafana/mimir/pkg/storage/indexheader/index"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
)

// buildTestV4Block writes a real Prometheus TSDB index v4 block with numPodValues distinct pod values
// and returns (sourceDir, blockID, rawIndexBytes, sparseV2Bytes).
func buildTestV4Block(t testing.TB, numPodValues int) (string, ulid.ULID, []byte, []byte) {
	t.Helper()
	ctx := t.Context()
	source := t.TempDir()
	id := ulid.MustNew(1, nil)
	dir := filepath.Join(source, id.String())
	require.NoError(t, os.MkdirAll(dir, 0755))
	indexPath := filepath.Join(dir, block.IndexFilename)

	w, err := index.NewWriterWithOptions(ctx, indexPath, index.WriterOptions{FormatVersion: index.FormatV4})
	require.NoError(t, err)

	syms := []string{"job", "pod", "prod"}
	for i := range numPodValues {
		syms = append(syms, fmt.Sprintf("pod-%06d-workload-instance-%06d", i, i))
	}
	slices.Sort(syms)
	for _, s := range syms {
		require.NoError(t, w.AddSymbol(s))
	}
	for i := range numPodValues {
		require.NoError(t, w.AddSeries(storage.SeriesRef(i), labels.FromStrings("job", "prod", "pod", fmt.Sprintf("pod-%06d-workload-instance-%06d", i, i))))
	}
	require.NoError(t, w.Close())

	require.NoError(t, BuildAndWriteSparseHeaderFromTSDBIndex(ctx, id, source, 32, log.NewNopLogger()))
	rawIndex, err := os.ReadFile(indexPath)
	require.NoError(t, err)
	sparseRaw, err := os.ReadFile(filepath.Join(dir, block.SparseIndexHeaderFilename))
	require.NoError(t, err)
	return source, id, rawIndex, sparseRaw
}

func TestMemWriteSeeker_GrowthBackpatchAndBounds(t *testing.T) {
	t.Run("sequential_growth_and_header_backpatching", func(t *testing.T) {
		var m memWriteSeeker
		placeholder := make([]byte, 128)
		n, err := m.Write(placeholder)
		require.NoError(t, err)
		require.Equal(t, 128, n)

		// Append payload across multiple growths.
		payload := bytes.Repeat([]byte("abcdefgh"), 1024)
		for off := 0; off < len(payload); off += 37 {
			end := min(off+37, len(payload))
			n, err := m.Write(payload[off:end])
			require.NoError(t, err)
			require.Equal(t, end-off, n)
		}
		totalLen := 128 + len(payload)
		require.Len(t, m.buf, totalLen)

		// Seek back to offset 0 and patch the header without truncating or corrupting payload.
		pos, err := m.Seek(0, io.SeekStart)
		require.NoError(t, err)
		require.Zero(t, pos)
		header := bytes.Repeat([]byte{0xAB}, 128)
		n, err = m.Write(header)
		require.NoError(t, err)
		require.Equal(t, 128, n)

		require.Len(t, m.buf, totalLen)
		require.Equal(t, header, m.buf[:128])
		require.Equal(t, payload, m.buf[128:])
	})

	t.Run("seek_past_eof_zeroes_dirty_spare_capacity", func(t *testing.T) {
		// Seed a backing array whose spare capacity [4:16] contains non-zero sentinel bytes
		// so extending past EOF proves clear(m.buf[oldLen:m.pos]) zeroes the gap.
		backing := bytes.Repeat([]byte{0xFF}, 16)
		m := memWriteSeeker{buf: backing[:4], pos: 4}

		pos, err := m.Seek(6, io.SeekCurrent)
		require.NoError(t, err)
		require.Equal(t, int64(10), pos)

		n, err := m.Write([]byte{0x01, 0x02})
		require.NoError(t, err)
		require.Equal(t, 2, n)
		require.Equal(t, []byte{0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0, 0, 0, 0x01, 0x02}, m.buf)
	})

	t.Run("empty_writes_and_error_guards", func(t *testing.T) {
		var m memWriteSeeker

		// Empty write at math.MaxInt64 must succeed without growing m.buf.
		pos, err := m.Seek(math.MaxInt64, io.SeekStart)
		require.NoError(t, err)
		require.Equal(t, int64(math.MaxInt64), pos)
		n, err := m.Write(nil)
		require.NoError(t, err)
		require.Zero(t, n)
		require.Empty(t, m.buf)

		// Non-empty write at math.MaxInt64 must reject overflow.
		_, err = m.Write([]byte{1})
		require.ErrorIs(t, err, streamencoding.ErrInvalidSize)

		// SeekCurrent overflow from math.MaxInt64 must reject.
		_, err = m.Seek(1, io.SeekCurrent)
		require.ErrorIs(t, err, streamencoding.ErrInvalidSize)

		// SeekEnd overflow with non-empty buffer must reject.
		m = memWriteSeeker{buf: []byte{1, 2, 3}, pos: 3}
		_, err = m.Seek(math.MaxInt64-1, io.SeekEnd)
		require.ErrorIs(t, err, streamencoding.ErrInvalidSize)

		// Negative seek and invalid whence must fail.
		_, err = m.Seek(-1, io.SeekStart)
		require.EqualError(t, err, "negative seek offset")
		_, err = m.Seek(-4, io.SeekEnd)
		require.EqualError(t, err, "negative seek offset")
		_, err = m.Seek(0, 99)
		require.EqualError(t, err, "invalid seek whence")

		// Negative m.pos must be rejected by both Write (even empty) and SeekCurrent.
		bad := memWriteSeeker{pos: -1}
		_, err = bad.Write(nil)
		require.ErrorIs(t, err, streamencoding.ErrInvalidSize)
		_, err = bad.Seek(math.MinInt64, io.SeekCurrent)
		require.ErrorIs(t, err, streamencoding.ErrInvalidSize)
	})

	t.Run("matches_on_disk_sparse_v2_encoding_byte_for_byte", func(t *testing.T) {
		ctx := t.Context()
		sourceDir, id, _, diskSparse := buildTestV4Block(t, 256)
		indexPath := filepath.Join(sourceDir, id.String(), block.IndexFilename)

		toc, indexSize, err := tocAndSizeFromDiskTSDBIndex(id, sourceDir)
		require.NoError(t, err)
		decFactory := streamencoding.NewFileDecbufFactory(indexPath)
		defer func() { require.NoError(t, decFactory.Close()) }()

		symCount, symOffsets, symPayloadEnd, err := streamindex.SparseValuesFromV4SymbolsTableWithPayloadEnd(
			ctx, decFactory, int(toc.Symbols), int(toc.SymbolsEnd), false,
		)
		require.NoError(t, err)
		sparseSymbols, err := streamindex.NewSparseSymbolsWithPayloadEnd(symCount, symOffsets, symPayloadEnd)
		require.NoError(t, err)
		symTable, err := streamindex.NewSymbolsTableReader(index.FormatV4, decFactory, int(toc.Symbols), sparseSymbols)
		require.NoError(t, err)

		indexFile, err := os.Open(indexPath)
		require.NoError(t, err)
		defer func() { require.NoError(t, indexFile.Close()) }()

		symPayloadCRC, err := readV4SymbolsPayloadCRC32C(ctx, decFactory, toc.Symbols, toc.SymbolsEnd, symPayloadEnd)
		require.NoError(t, err)

		var ppotHdr [sparseV2PPOTHeaderLen]byte
		require.NoError(t, readFullAt(indexFile, ppotHdr[:], int64(toc.PostingsTableOrigin)))
		tableEnd := indexSize - indexTOCLen
		dirOff, dirSize, err := streamindex.ReadPPOT0002Header(ppotHdr[:], toc.PostingsTableOrigin, tableEnd)
		require.NoError(t, err)

		headerBase := SparseHeaderV2{
			SparseFormatVersion:        SparseFormatV2,
			TSDBIndexVersion:           index.FormatV4,
			HeaderFlags:                SparseHeaderV2FlagCompleteTSDBTOC,
			SymbolSamplingFactor:       sparseV2SymbolSamplingFactor,
			TSDBIndexSize:              indexSize,
			TSDBSymbolsOffset:          toc.Symbols,
			TSDBSeriesOffset:           toc.SymbolsEnd,
			TSDBPostingsOffset:         toc.PostingsStart,
			TSDBPostingsEndOffset:      toc.PostingsListEnd,
			TSDBPostingsTableOffset:    toc.PostingsTableOrigin,
			SourceBlockID:              id,
			SourceSymbolsPayloadCRC32C: symPayloadCRC,
		}
		encOpts := streamindex.PostingsV4EncodeOptions{
			DirReader:           io.NewSectionReader(indexFile, int64(dirOff), int64(dirSize)),
			DirSize:             dirSize,
			PostingsStart:       toc.PostingsStart,
			PostingsTableOrigin: toc.PostingsTableOrigin,
			DirOffsetInTSDB:     dirOff,
			TargetSampleFactor:  32,
			StrictPage0:         true,
			SymbolsTable:        symTable,
			PageReader: func(_ context.Context, relOffset, size uint64) ([]byte, error) {
				buf := make([]byte, int(size))
				if err := readFullAt(indexFile, buf, int64(toc.PostingsTableOrigin+relOffset)); err != nil {
					return nil, err
				}
				return buf, nil
			},
		}

		var mem memWriteSeeker
		require.NoError(t, writeSparseHeaderV2(ctx, &mem, headerBase, sparseSymbols, encOpts))
		require.Equal(t, diskSparse, mem.buf)
	})
}

// buildMinimalEmpty121ByteV4Index constructs a synthetic 121-byte TSDB index v4 file with
// 0 symbols, 0 postings, and GroupCount == 0 in PPOT0002 to exercise the absolute minimum V4 layout.
func buildMinimalEmpty121ByteV4Index() []byte {
	var buf bytes.Buffer
	// 5B header: magic + FormatV4.
	var hdr [5]byte
	binary.BigEndian.PutUint32(hdr[0:4], index.MagicIndex)
	hdr[4] = index.FormatV4
	buf.Write(hdr[:])

	symbolsOff := uint64(buf.Len()) // 5
	// 28B empty V4 symbols section: 8B payloadLen(4) + 4B count(0) + 4B bodyCRC + 4B dirLen(4) + 4B factor(32) + 4B dirCRC.
	var symBody [4]byte
	var u64 [8]byte
	var u32 [4]byte
	binary.BigEndian.PutUint64(u64[:], 4)
	buf.Write(u64[:])
	buf.Write(symBody[:])
	binary.BigEndian.PutUint32(u32[:], crc32.Checksum(symBody[:], castagnoliTable))
	buf.Write(u32[:])
	var dirBody [4]byte
	binary.BigEndian.PutUint32(dirBody[:], 32)
	binary.BigEndian.PutUint32(u32[:], 4)
	buf.Write(u32[:])
	buf.Write(dirBody[:])
	binary.BigEndian.PutUint32(u32[:], crc32.Checksum(dirBody[:], castagnoliTable))
	buf.Write(u32[:])

	// Empty series / postings / label indices all collapse to offset 33.
	postingsTableOff := uint64(buf.Len()) // 33
	dirOff := postingsTableOff + 28       // 61
	var ppotHdr [28]byte
	copy(ppotHdr[:8], "PPOT0002")
	binary.BigEndian.PutUint64(ppotHdr[8:16], dirOff)
	binary.BigEndian.PutUint64(ppotHdr[16:24], 8) // 4B groupCount(0) + 4B CRC
	binary.BigEndian.PutUint32(ppotHdr[24:28], crc32.Checksum(ppotHdr[:24], castagnoliTable))
	buf.Write(ppotHdr[:])

	var ppotDir [8]byte
	binary.BigEndian.PutUint32(ppotDir[0:4], 0)
	binary.BigEndian.PutUint32(ppotDir[4:8], crc32.Checksum(ppotDir[:4], castagnoliTable))
	buf.Write(ppotDir[:])

	// 52B TSDB TOC (6 x uint64 + CRC32).
	var tocBuf [52]byte
	binary.BigEndian.PutUint64(tocBuf[0:8], symbolsOff)
	binary.BigEndian.PutUint64(tocBuf[8:16], postingsTableOff)
	binary.BigEndian.PutUint64(tocBuf[16:24], postingsTableOff)
	binary.BigEndian.PutUint64(tocBuf[24:32], postingsTableOff)
	binary.BigEndian.PutUint64(tocBuf[32:40], postingsTableOff)
	binary.BigEndian.PutUint64(tocBuf[40:48], postingsTableOff)
	binary.BigEndian.PutUint32(tocBuf[48:52], crc32.Checksum(tocBuf[:48], castagnoliTable))
	buf.Write(tocBuf[:])
	return buf.Bytes()
}

func TestSparseHeaderV2_CodecThresholdAndFraming(t *testing.T) {
	// Small block (< 4 KiB Section 2) must select CodecNone (0) for both sections.
	_, _, _, smallRaw := buildTestV4Block(t, 100)
	smallHdr, err := DecodeSparseHeaderV2(smallRaw[:SparseHeaderV2FixedLen], uint64(len(smallRaw)))
	require.NoError(t, err)
	require.Equal(t, uint8(SparseFormatV2), smallHdr.SparseFormatVersion)
	require.Equal(t, uint8(index.FormatV4), smallHdr.TSDBIndexVersion)
	require.NotZero(t, smallHdr.HeaderFlags&SparseHeaderV2FlagCompleteTSDBTOC)
	require.Equal(t, SparseCodecNone, smallRaw[smallHdr.SymbolsSectionOffset+1])
	require.Equal(t, SparseCodecNone, smallRaw[smallHdr.PostingsSectionOffset+1])

	// Large block (>= 4 KiB Section 2) must keep Section 1 uncompressed (CodecNone) and compress Section 2 with S2.
	_, _, _, largeRaw := buildTestV4Block(t, 12_000)
	largeHdr, err := DecodeSparseHeaderV2(largeRaw[:SparseHeaderV2FixedLen], uint64(len(largeRaw)))
	require.NoError(t, err)
	require.Equal(t, SparseCodecNone, largeRaw[largeHdr.SymbolsSectionOffset+1])
	require.Equal(t, SparseCodecS2, largeRaw[largeHdr.PostingsSectionOffset+1])

	loaded, err := loadSparseHeader(largeRaw, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger())
	require.NoError(t, err)
	require.Equal(t, SparseFormatV2, loaded.SparseFormatVersion)
	require.Equal(t, []string{"job", "pod"}, loaded.V4Postings.LabelNames())

	recomputeHeaderCRC := func(buf []byte) {
		binary.BigEndian.PutUint32(buf[SparseHeaderV2FixedLen-4:SparseHeaderV2FixedLen], crc32.Checksum(buf[:SparseHeaderV2FixedLen-4], castagnoliTable))
	}

	t.Run("rejects_corrupted_header_and_sections", func(t *testing.T) {
		// Bad magic.
		badMagic := slices.Clone(smallRaw)
		badMagic[0] ^= 0xff
		_, err := loadSparseHeader(badMagic, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger())
		require.Error(t, err)

		// Bad header CRC32C.
		badCRC := slices.Clone(smallRaw)
		badCRC[SparseHeaderV2FixedLen-4] ^= 0x01
		_, err = loadSparseHeader(badCRC, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger())
		require.ErrorIs(t, err, streamencoding.ErrInvalidChecksum)

		// Missing (zero) SourceBlockID with valid CRC must be rejected.
		zeroULID := slices.Clone(smallRaw)
		clear(zeroULID[120:136])
		recomputeHeaderCRC(zeroULID)
		_, err = loadSparseHeader(zeroULID, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger())
		require.ErrorContains(t, err, "missing source block ID")

		// Non-zero byte in 12-byte reserved tail [144:156] with valid CRC must be rejected.
		badReserved := slices.Clone(smallRaw)
		badReserved[155] = 0x01
		recomputeHeaderCRC(badReserved)
		_, err = loadSparseHeader(badReserved, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger())
		require.ErrorContains(t, err, "reserved")

		// Unsupported format version with recomputed header CRC.
		badVer := slices.Clone(smallRaw)
		badVer[4] = 99
		recomputeHeaderCRC(badVer)
		_, err = loadSparseHeader(badVer, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger())
		require.Error(t, err)

		// PostingsSectionOffset + PostingsSectionLength uint64 wraparound must fail bounds check without integer overflow.
		wrap := slices.Clone(smallRaw)
		binary.BigEndian.PutUint64(wrap[88:96], math.MaxUint64-8)
		recomputeHeaderCRC(wrap)
		_, err = loadSparseHeader(wrap, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger())
		require.Error(t, err)

		// Section 1 with CodecS2 must be rejected (Section 1 is strictly CodecNone).
		sec1S2 := slices.Clone(smallRaw)
		sec1S2[smallHdr.SymbolsSectionOffset+1] = SparseCodecS2
		_, err = loadSparseHeader(sec1S2, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger())
		require.Error(t, err)

		// OOM-bomb SymbolCount (math.MaxUint32) inside Section 1 with valid Section 1 CRC must fail fast without allocating.
		oomSyms := slices.Clone(smallRaw)
		sec1Start := smallHdr.SymbolsSectionOffset
		sec1End := sec1Start + smallHdr.SymbolsSectionLength
		binary.BigEndian.PutUint32(oomSyms[sec1Start+4+8:sec1Start+4+12], math.MaxUint32)
		binary.BigEndian.PutUint32(oomSyms[sec1End-4:sec1End], crc32.Checksum(oomSyms[sec1Start+4:sec1End-12], castagnoliTable))
		_, err = loadSparseHeader(oomSyms, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger())
		require.Error(t, err)

		// Forward compatibility: optional future extension sections appended after Section 2 are ignored.
		withExt := append(slices.Clone(smallRaw), 0x03, 0x00, 0x00, 0x00)
		_, err = loadSparseHeader(withExt, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger())
		require.NoError(t, err)

		// Extra uncompressed byte hidden inside an S2 stream (S2 expands to UncompressedLength+1)
		// must be caught by outermost br.Read(extra[:1]) before accepting the section.
		{
			sec2Start := largeHdr.PostingsSectionOffset
			sec2End := sec2Start + largeHdr.PostingsSectionLength
			origS2 := largeRaw[sec2Start+4 : sec2End-12]
			uncompressedLen := binary.BigEndian.Uint64(largeRaw[sec2End-12 : sec2End-4])
			// Decode original Section 2, append 1 extra byte, re-encode with S2, but keep original UncompressedLength.
			decReader := s2.NewReader(bytes.NewReader(origS2))
			var plain bytes.Buffer
			_, copyErr := plain.ReadFrom(decReader)
			require.NoError(t, copyErr)
			require.Equal(t, uncompressedLen, uint64(plain.Len()))
			plain.WriteByte(0x42)

			var extraS2 bytes.Buffer
			sw := s2.NewWriter(&extraS2)
			_, wErr := sw.Write(plain.Bytes())
			require.NoError(t, wErr)
			require.NoError(t, sw.Close())

			var crafted bytes.Buffer
			crafted.Write(largeRaw[:sec2Start])
			secPrefix := largeRaw[sec2Start : sec2Start+4]
			crafted.Write(secPrefix)
			crafted.Write(extraS2.Bytes())
			var trail [12]byte
			binary.BigEndian.PutUint64(trail[0:8], uncompressedLen)
			crcH := crc32.New(castagnoliTable)
			_, _ = crcH.Write(secPrefix)
			_, _ = crcH.Write(extraS2.Bytes())
			_, _ = crcH.Write(trail[0:8])
			binary.BigEndian.PutUint32(trail[8:12], crcH.Sum32())
			crafted.Write(trail[:])

			craftedBytes := crafted.Bytes()
			newSec2Len := uint64(4 + extraS2.Len() + 12)
			binary.BigEndian.PutUint64(craftedBytes[88:96], newSec2Len)
			recomputeHeaderCRC(craftedBytes)
			_, err = loadSparseHeader(craftedBytes, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger())
			require.Error(t, err)
		}

		// Corrupted byte inside S2-compressed Section 2 payload must be rejected.
		corruptS2 := slices.Clone(largeRaw)
		corruptS2[largeHdr.PostingsSectionOffset+20] ^= 0x55
		_, err = loadSparseHeader(corruptS2, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger())
		require.Error(t, err)

		// Corrupted Section 2 CRC32C trailer.
		badSec2CRC := slices.Clone(smallRaw)
		badSec2CRC[len(badSec2CRC)-1] ^= 0x01
		_, err = loadSparseHeader(badSec2CRC, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger())
		require.ErrorIs(t, err, streamencoding.ErrInvalidChecksum)
	})
}

func TestStreamBinaryReader_V4Empty121ByteIndexAndTransitions(t *testing.T) {
	ctx := t.Context()

	t.Run("minimal_121B_zero_group_V4_index", func(t *testing.T) {
		raw := buildMinimalEmpty121ByteV4Index()
		require.Len(t, raw, 121)

		source := t.TempDir()
		id := ulid.MustNew(2, nil)
		blockDir := filepath.Join(source, id.String())
		require.NoError(t, os.MkdirAll(blockDir, 0755))
		require.NoError(t, os.WriteFile(filepath.Join(blockDir, block.IndexFilename), raw, 0600))

		require.NoError(t, BuildAndWriteSparseHeaderFromTSDBIndex(ctx, id, source, 32, log.NewNopLogger()))
		loaded, err := LoadSparseIndexHeaderFromDisk(ctx, id, source, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger())
		require.NoError(t, err)
		require.Equal(t, SparseFormatV2, loaded.SparseFormatVersion)
		require.Zero(t, loaded.Symbols.Count())
		require.Zero(t, loaded.V4Postings.GroupCount())

		bkt := objstore.NewInMemBucket()
		require.NoError(t, bkt.Upload(ctx, id.String()+"/index", bytes.NewReader(raw)))
		sparseRaw, err := os.ReadFile(filepath.Join(blockDir, block.SparseIndexHeaderFilename))
		require.NoError(t, err)
		require.NoError(t, bkt.Upload(ctx, id.String()+"/"+block.SparseIndexHeaderFilename, bytes.NewReader(sparseRaw)))

		for _, ver := range []int{BinaryFormatV1, BinaryFormatV2} {
			local := t.TempDir()
			r, err := NewStreamBinaryReader(ctx, id, objstore.WithNoopInstr(bkt), local, Config{Version: ver, VerifyOnLoad: true}, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger(), NewStreamBinaryReaderMetrics(nil))
			require.NoError(t, err)
			names, err := r.LabelNames(ctx)
			require.NoError(t, err)
			require.Empty(t, names)
			require.NoError(t, r.Close())
		}
	})

	t.Run("V2_to_V1_transition_with_CompleteTSDBTOC_0_and_tampered_local_sidecar", func(t *testing.T) {
		_, id, rawIndex, sparseRaw := buildTestV4Block(t, 200)
		bkt := objstore.NewInMemBucket()
		require.NoError(t, bkt.Upload(ctx, id.String()+"/index", bytes.NewReader(rawIndex)))

		// Step 1: Open in BinaryFormatV2 without bucket sidecar -> persists CompleteTSDBTOC == 1 SparseFormatV2
		// (remote fallback fetched the full TSDB TOC via bkt.Attributes + TOCFromBucketTSDBIndex).
		local := t.TempDir()
		rV2, err := NewStreamBinaryReader(ctx, id, objstore.WithNoopInstr(bkt), local, Config{Version: BinaryFormatV2}, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger(), NewStreamBinaryReaderMetrics(nil))
		require.NoError(t, err)
		require.NoError(t, rV2.Close())

		localSparsePath := filepath.Join(local, id.String(), block.SparseIndexHeaderFilename)
		reconstructed, err := os.ReadFile(localSparsePath)
		require.NoError(t, err)
		hdr, err := DecodeSparseHeaderV2(reconstructed[:SparseHeaderV2FixedLen], uint64(len(reconstructed)))
		require.NoError(t, err)
		require.NotZero(t, hdr.HeaderFlags&SparseHeaderV2FlagCompleteTSDBTOC)

		// Synthesize a CompleteTSDBTOC == 0 SparseFormatV2 (e.g. from a legacy BinaryFormatV1 index-header
		// lacking a trailing TSDB TOC) and verify both BinaryFormatV1 and BinaryFormatV2 accept and use it.
		incomplete := slices.Clone(reconstructed)
		binary.BigEndian.PutUint16(incomplete[6:8], 0)
		clear(incomplete[16:40]) // Zero TSDBIndexSize, TSDBSymbolsOffset, TSDBSeriesOffset.
		binary.BigEndian.PutUint32(incomplete[SparseHeaderV2FixedLen-4:SparseHeaderV2FixedLen], crc32.Checksum(incomplete[:SparseHeaderV2FixedLen-4], castagnoliTable))
		require.NoError(t, os.WriteFile(localSparsePath, incomplete, 0600))

		// Verify BinaryFormatV2 accepts CompleteTSDBTOC == 0 with zero remote reads.
		tracked := &v4PlanningBucket{Bucket: bkt}
		rV2Incomplete, err := NewStreamBinaryReader(ctx, id, objstore.WithNoopInstr(tracked), local, Config{Version: BinaryFormatV2}, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger(), NewStreamBinaryReaderMetrics(nil))
		require.NoError(t, err)
		require.Zero(t, tracked.requests.Load())
		require.NoError(t, rV2Incomplete.Close())

		// Step 2: Transition BinaryFormatV2 -> BinaryFormatV1 reusing the CompleteTSDBTOC == 0 local SparseFormatV2.
		rV1, err := NewStreamBinaryReader(ctx, id, objstore.WithNoopInstr(bkt), local, Config{Version: BinaryFormatV1, VerifyOnLoad: true}, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger(), NewStreamBinaryReaderMetrics(nil))
		require.NoError(t, err)
		rng, err := rV1.PostingsOffset(ctx, "pod", "pod-000100-workload-instance-000100")
		require.NoError(t, err)
		require.Greater(t, rng.End, rng.Start)
		require.NoError(t, rV1.Close())

		// Step 3: Upload a valid prebuilt sidecar, then tamper local sidecar's TSDBPostingsEndOffset
		// (with valid CRC!) so cross-validation rejects it and reloads the valid bucket sidecar.
		require.NoError(t, bkt.Upload(ctx, id.String()+"/"+block.SparseIndexHeaderFilename, bytes.NewReader(sparseRaw)))
		tampered := slices.Clone(sparseRaw)
		binary.BigEndian.PutUint64(tampered[48:56], binary.BigEndian.Uint64(tampered[48:56])+1)
		binary.BigEndian.PutUint32(tampered[SparseHeaderV2FixedLen-4:SparseHeaderV2FixedLen], crc32.Checksum(tampered[:SparseHeaderV2FixedLen-4], castagnoliTable))
		require.NoError(t, os.WriteFile(localSparsePath, tampered, 0600))

		rReload, err := NewStreamBinaryReader(ctx, id, objstore.WithNoopInstr(bkt), local, Config{Version: BinaryFormatV2}, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger(), NewStreamBinaryReaderMetrics(nil))
		require.NoError(t, err)
		rng2, err := rReload.PostingsOffset(ctx, "pod", "pod-000100-workload-instance-000100")
		require.NoError(t, err)
		require.Equal(t, rng, rng2)
		require.NoError(t, rReload.Close())

		// Verify the tampered local sidecar was replaced by the valid bucket sidecar.
		replaced, err := os.ReadFile(localSparsePath)
		require.NoError(t, err)
		require.Equal(t, sparseRaw, replaced)
	})

	t.Run("VerifyOnLoad_detects_corrupt_symbols_even_with_valid_sidecar", func(t *testing.T) {
		_, id, rawIndex, sparseRaw := buildTestV4Block(t, 64)
		bkt := objstore.NewInMemBucket()
		require.NoError(t, bkt.Upload(ctx, id.String()+"/index", bytes.NewReader(rawIndex)))
		require.NoError(t, bkt.Upload(ctx, id.String()+"/"+block.SparseIndexHeaderFilename, bytes.NewReader(sparseRaw)))

		local := t.TempDir()
		r, err := NewStreamBinaryReader(ctx, id, objstore.WithNoopInstr(bkt), local, Config{Version: BinaryFormatV2, VerifyOnLoad: false}, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger(), NewStreamBinaryReaderMetrics(nil))
		require.NoError(t, err)
		toc := r.TOC()
		require.NoError(t, r.Close())

		// Corrupt a symbol payload byte inside local index-header-v2 while keeping header/TOC/prefix intact.
		hdrPath := filepath.Join(local, id.String(), block.IndexHeaderFilenameV2)
		hdrBytes, err := os.ReadFile(hdrPath)
		require.NoError(t, err)
		// Byte at toc.Symbols+14 lies inside the symbol strings (past the 12-byte len+count prefix).
		hdrBytes[toc.Symbols+14] ^= 0x01
		require.NoError(t, os.WriteFile(hdrPath, hdrBytes, 0600))

		// VerifyOnLoad == false trusts the validated sidecar without scanning symbols.
		rNoVerify, err := NewStreamBinaryReader(ctx, id, objstore.WithNoopInstr(bkt), local, Config{Version: BinaryFormatV2, VerifyOnLoad: false}, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger(), NewStreamBinaryReaderMetrics(nil))
		require.NoError(t, err)
		require.NoError(t, rNoVerify.Close())

		// VerifyOnLoad == true must run full V4 symbol validation and reject the corrupted symbols CRC.
		_, err = NewStreamBinaryReader(ctx, id, objstore.WithNoopInstr(bkt), local, Config{Version: BinaryFormatV2, VerifyOnLoad: true}, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger(), NewStreamBinaryReaderMetrics(nil))
		require.ErrorIs(t, err, streamencoding.ErrInvalidChecksum)
	})
}

func FuzzLoadSparseHeaderV2(f *testing.F) {
	// Seed with both a real small CodecNone SparseFormatV2 and a large CodecS2 SparseFormatV2 plus truncated slices.
	_, _, _, smallRaw := buildTestV4Block(f, 80)
	_, _, _, largeRaw := buildTestV4Block(f, 6_000)
	f.Add(smallRaw)
	f.Add(largeRaw)
	f.Add(smallRaw[:SparseHeaderV2FixedLen])
	f.Add([]byte{0x50, 0xd7, 0xaa, 0xba})

	logger := log.NewNopLogger()
	f.Fuzz(func(t *testing.T, data []byte) {
		for _, sampling := range []streamindex.SamplingConfig{
			{Factor: 32},
			{Factor: 64, CardinalityThreshold: 128},
		} {
			loaded, err := loadSparseHeaderV2(bytes.NewReader(data), int64(len(data)), sampling, nil)
			if err != nil {
				continue
			}
			_ = loaded.Symbols.Count()
			_ = loaded.V4Postings.LabelNames()
			_ = loaded.V4Postings.LabelStats()
		}
		// Also exercise magic dispatch path.
		_, _ = loadSparseHeader(data, streamindex.SamplingConfig{Factor: 32}, logger)
	})
}

func buildCustomV4Block(t *testing.T, id ulid.ULID, syms []string, series []labels.Labels) ([]byte, []byte) {
	t.Helper()
	ctx := t.Context()
	src := t.TempDir()
	dir := filepath.Join(src, id.String())
	require.NoError(t, os.MkdirAll(dir, 0755))
	indexPath := filepath.Join(dir, block.IndexFilename)

	w, err := index.NewWriterWithOptions(ctx, indexPath, index.WriterOptions{FormatVersion: index.FormatV4})
	require.NoError(t, err)
	sortedSyms := slices.Clone(syms)
	slices.Sort(sortedSyms)
	for _, s := range sortedSyms {
		require.NoError(t, w.AddSymbol(s))
	}
	for i, lbls := range series {
		require.NoError(t, w.AddSeries(storage.SeriesRef(i), lbls))
	}
	require.NoError(t, w.Close())
	require.NoError(t, BuildAndWriteSparseHeaderFromTSDBIndex(ctx, id, src, 32, log.NewNopLogger()))

	rawIndex, err := os.ReadFile(indexPath)
	require.NoError(t, err)
	rawSparse, err := os.ReadFile(filepath.Join(dir, block.SparseIndexHeaderFilename))
	require.NoError(t, err)
	return rawIndex, rawSparse
}

func TestSparseHeaderV2_SourceIdentityBinding(t *testing.T) {
	ctx := t.Context()
	logger := log.NewNopLogger()
	sampling := streamindex.SamplingConfig{Factor: 32}

	t.Run("same_block_id_same_layout_different_symbol_content_job_one_vs_two", func(t *testing.T) {
		// Both blocks share the exact same ULID, SymbolCount (2), SymbolPayloadLength (12),
		// and TSDB offsets; only the symbol contents ("one" vs "two") differ.
		id := ulid.MustNew(10, nil)
		indexOne, sparseOne := buildCustomV4Block(t, id, []string{"job", "one"}, []labels.Labels{labels.FromStrings("job", "one")})
		_, sparseTwo := buildCustomV4Block(t, id, []string{"job", "two"}, []labels.Labels{labels.FromStrings("job", "two")})

		hdrOne, err := DecodeSparseHeaderV2(sparseOne[:SparseHeaderV2FixedLen], uint64(len(sparseOne)))
		require.NoError(t, err)
		hdrTwo, err := DecodeSparseHeaderV2(sparseTwo[:SparseHeaderV2FixedLen], uint64(len(sparseTwo)))
		require.NoError(t, err)
		require.Equal(t, hdrOne.TSDBIndexSize, hdrTwo.TSDBIndexSize)
		require.Equal(t, hdrOne.TSDBPostingsEndOffset, hdrTwo.TSDBPostingsEndOffset)
		require.NotEqual(t, hdrOne.SourceSymbolsPayloadCRC32C, hdrTwo.SourceSymbolsPayloadCRC32C)

		for _, ver := range []int{BinaryFormatV1, BinaryFormatV2} {
			for _, verify := range []bool{false, true} {
				for _, bucketMode := range []string{"valid_bucket", "mismatched_bucket"} {
					name := fmt.Sprintf("v%d/verify-%t/%s", ver, verify, bucketMode)
					t.Run(name, func(t *testing.T) {
						bkt := objstore.NewInMemBucket()
						require.NoError(t, bkt.Upload(ctx, id.String()+"/index", bytes.NewReader(indexOne)))
						if bucketMode == "valid_bucket" {
							require.NoError(t, bkt.Upload(ctx, id.String()+"/"+block.SparseIndexHeaderFilename, bytes.NewReader(sparseOne)))
						} else {
							require.NoError(t, bkt.Upload(ctx, id.String()+"/"+block.SparseIndexHeaderFilename, bytes.NewReader(sparseTwo)))
						}

						// Seed local directory with valid index-header for job="one" + mismatched job="two" sidecar.
						local := t.TempDir()
						blockDir := filepath.Join(local, id.String())
						require.NoError(t, os.MkdirAll(blockDir, 0755))
						require.NoError(t, WriteBinary(ctx, bkt, id, blockDir, ver))
						localSparsePath := filepath.Join(blockDir, block.SparseIndexHeaderFilename)
						require.NoError(t, os.WriteFile(localSparsePath, sparseTwo, 0600))

						r, err := NewStreamBinaryReader(ctx, id, objstore.WithNoopInstr(bkt), local, Config{Version: ver, VerifyOnLoad: verify}, sampling, logger, NewStreamBinaryReaderMetrics(nil))
						require.NoError(t, err)

						rng, err := r.PostingsOffset(ctx, "job", "one")
						require.NoError(t, err)
						require.Greater(t, rng.End, rng.Start)
						_, err = r.PostingsOffset(ctx, "job", "two")
						require.ErrorIs(t, err, NotFoundRangeErr)
						require.NoError(t, r.Close())

						// Repaired local sidecar must now match block one and support zero-RPC warm reloads.
						repaired, err := os.ReadFile(localSparsePath)
						require.NoError(t, err)
						require.NotEqual(t, sparseTwo, repaired)
						repairedHdr, err := DecodeSparseHeaderV2(repaired[:SparseHeaderV2FixedLen], uint64(len(repaired)))
						require.NoError(t, err)
						require.Equal(t, id, repairedHdr.SourceBlockID)
						require.Equal(t, hdrOne.SourceSymbolsPayloadCRC32C, repairedHdr.SourceSymbolsPayloadCRC32C)

						tracked := &v4PlanningBucket{Bucket: bkt}
						rWarm, err := NewStreamBinaryReader(ctx, id, objstore.WithNoopInstr(tracked), local, Config{Version: ver, VerifyOnLoad: verify}, sampling, logger, NewStreamBinaryReaderMetrics(nil))
						require.NoError(t, err)
						require.Zero(t, tracked.requests.Load())
						require.NoError(t, rWarm.Close())
					})
				}
			}
		}
	})

	t.Run("cross_block_swap_identical_symbols_rejected_across_all_entry_points", func(t *testing.T) {
		idA := ulid.MustNew(11, nil)
		idB := ulid.MustNew(12, nil)
		syms := []string{"job", "prod"}
		series := []labels.Labels{labels.FromStrings("job", "prod")}
		indexA, sparseA := buildCustomV4Block(t, idA, syms, series)
		_, sparseB := buildCustomV4Block(t, idB, syms, series)

		// LoadSparseIndexHeaderFromDisk must reject idB's sidecar placed in idA's directory.
		diskDir := t.TempDir()
		blockADir := filepath.Join(diskDir, idA.String())
		require.NoError(t, os.MkdirAll(blockADir, 0755))
		sparseAPath := filepath.Join(blockADir, block.SparseIndexHeaderFilename)
		require.NoError(t, os.WriteFile(sparseAPath, sparseB, 0600))
		_, err := LoadSparseIndexHeaderFromDisk(ctx, idA, diskDir, sampling, logger)
		require.ErrorContains(t, err, "block ID")

		// downloadSparseHeaderToDisk must reject wrong-block bucket sidecar before persisting.
		badBkt := objstore.NewInMemBucket()
		require.NoError(t, badBkt.Upload(ctx, idA.String()+"/"+block.SparseIndexHeaderFilename, bytes.NewReader(sparseB)))
		freshDir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(freshDir, idA.String()), 0755))
		err = downloadSparseHeaderToDisk(ctx, idA, objstore.WithNoopInstr(badBkt), freshDir, logger)
		require.ErrorContains(t, err, "block ID")
		require.NoFileExists(t, filepath.Join(freshDir, idA.String(), block.SparseIndexHeaderFilename))

		// downloadSparseHeaderToDisk must also replace an existing wrong-block local file when bucket has a valid one.
		goodBkt := objstore.NewInMemBucket()
		require.NoError(t, goodBkt.Upload(ctx, idA.String()+"/index", bytes.NewReader(indexA)))
		require.NoError(t, goodBkt.Upload(ctx, idA.String()+"/"+block.SparseIndexHeaderFilename, bytes.NewReader(sparseA)))
		require.NoError(t, downloadSparseHeaderToDisk(ctx, idA, objstore.WithNoopInstr(goodBkt), diskDir, logger))
		gotBytes, err := os.ReadFile(sparseAPath)
		require.NoError(t, err)
		require.Equal(t, sparseA, gotBytes)

		// DownloadAndLoadSparseHeader must reject a wrong-block local sidecar and recover from bucket.
		require.NoError(t, os.WriteFile(sparseAPath, sparseB, 0600))
		loaded, err := DownloadAndLoadSparseHeader(ctx, idA, objstore.WithNoopInstr(goodBkt), diskDir, sampling, logger)
		require.NoError(t, err)
		require.Equal(t, idA, loaded.HeaderV2.SourceBlockID)

		// In-memory fallback (when temp-file creation fails on missing local dir) must still reject wrong-block bucket sidecar.
		missingLocalDir := filepath.Join(t.TempDir(), "does-not-exist")
		_, err = downloadAndLoadSparseHeaderFromBucket(ctx, idA, objstore.WithNoopInstr(badBkt), missingLocalDir, sampling, 0, validateSparseHeaderV2BlockID(idA), nil, logger)
		require.ErrorContains(t, err, "block ID")

		// NewStreamBinaryReader must reject idB's sidecar in both local and bucket and reconstruct idA's.
		require.NoError(t, badBkt.Upload(ctx, idA.String()+"/index", bytes.NewReader(indexA)))
		sgDir := t.TempDir()
		sgBlockDir := filepath.Join(sgDir, idA.String())
		require.NoError(t, os.MkdirAll(sgBlockDir, 0755))
		require.NoError(t, os.WriteFile(filepath.Join(sgBlockDir, block.SparseIndexHeaderFilename), sparseB, 0600))
		r, err := NewStreamBinaryReader(ctx, idA, objstore.WithNoopInstr(badBkt), sgDir, Config{Version: BinaryFormatV2}, sampling, logger, NewStreamBinaryReaderMetrics(nil))
		require.NoError(t, err)
		require.NoError(t, r.Close())
		reconstructed, err := os.ReadFile(filepath.Join(sgBlockDir, block.SparseIndexHeaderFilename))
		require.NoError(t, err)
		hdr, err := DecodeSparseHeaderV2(reconstructed[:SparseHeaderV2FixedLen], uint64(len(reconstructed)))
		require.NoError(t, err)
		require.Equal(t, idA, hdr.SourceBlockID)
	})

	t.Run("same_block_id_same_symbols_different_postings_detected_on_BinaryFormatV1", func(t *testing.T) {
		// Both indexes share the same block ID, exact same symbol table (and SymbolsPayloadCRC32C),
		// and identical total postings length, but differ in PPOT0002 directory counts/offsets
		// (a has 1 value and b has 2 values vs a has 2 values and b has 1 value).
		id := ulid.MustNew(13, nil)
		syms := []string{"a", "b", "v1", "v2"}
		index1, sparse1 := buildCustomV4Block(t, id, syms, []labels.Labels{
			labels.FromStrings("a", "v1", "b", "v1"),
			labels.FromStrings("a", "v1", "b", "v2"),
		})
		_, sparse2 := buildCustomV4Block(t, id, syms, []labels.Labels{
			labels.FromStrings("a", "v1", "b", "v1"),
			labels.FromStrings("a", "v2", "b", "v1"),
		})

		hdr1, err := DecodeSparseHeaderV2(sparse1[:SparseHeaderV2FixedLen], uint64(len(sparse1)))
		require.NoError(t, err)
		hdr2, err := DecodeSparseHeaderV2(sparse2[:SparseHeaderV2FixedLen], uint64(len(sparse2)))
		require.NoError(t, err)
		require.Equal(t, hdr1.SourceSymbolsPayloadCRC32C, hdr2.SourceSymbolsPayloadCRC32C)
		require.NotEqual(t, hdr1.SourcePostingsDirCRC32C, hdr2.SourcePostingsDirCRC32C)

		bkt := objstore.NewInMemBucket()
		require.NoError(t, bkt.Upload(ctx, id.String()+"/index", bytes.NewReader(index1)))
		require.NoError(t, bkt.Upload(ctx, id.String()+"/"+block.SparseIndexHeaderFilename, bytes.NewReader(sparse2)))

		local := t.TempDir()
		blockDir := filepath.Join(local, id.String())
		require.NoError(t, os.MkdirAll(blockDir, 0755))
		require.NoError(t, os.WriteFile(filepath.Join(blockDir, block.SparseIndexHeaderFilename), sparse2, 0600))

		r, err := NewStreamBinaryReader(ctx, id, objstore.WithNoopInstr(bkt), local, Config{Version: BinaryFormatV1}, sampling, logger, NewStreamBinaryReaderMetrics(nil))
		require.NoError(t, err)
		defer func() { require.NoError(t, r.Close()) }()

		rng, err := r.PostingsOffset(ctx, "a", "v1")
		require.NoError(t, err)
		require.Greater(t, rng.End, rng.Start)
		_, err = r.PostingsOffset(ctx, "a", "v2")
		require.ErrorIs(t, err, NotFoundRangeErr)
		rngB2, err := r.PostingsOffset(ctx, "b", "v2")
		require.NoError(t, err)
		require.Greater(t, rngB2.End, rngB2.Start)
	})

	t.Run("pre_merge_128B_header_rejected_and_reconstructed", func(t *testing.T) {
		id := ulid.MustNew(14, nil)
		rawIndex, rawSparse := buildCustomV4Block(t, id, []string{"job", "prod"}, []labels.Labels{labels.FromStrings("job", "prod")})

		// Craft an earlier experimental 128-byte fixed-header SparseFormatV2 file (SymbolsSectionOffset = 128,
		// reserved [120:124] = 0, CRC32C at [124:128]).
		var legacy bytes.Buffer
		var oldHdr [128]byte
		copy(oldHdr[:120], rawSparse[:120])
		binary.BigEndian.PutUint64(oldHdr[64:72], 128)
		sec1Len := binary.BigEndian.Uint64(rawSparse[72:80])
		binary.BigEndian.PutUint64(oldHdr[80:88], 128+sec1Len)
		binary.BigEndian.PutUint32(oldHdr[124:128], crc32.Checksum(oldHdr[:124], castagnoliTable))
		legacy.Write(oldHdr[:])
		legacy.Write(rawSparse[SparseHeaderV2FixedLen:])
		legacyBytes := legacy.Bytes()

		_, err := loadSparseHeader(legacyBytes, sampling, logger)
		require.Error(t, err)

		bkt := objstore.NewInMemBucket()
		require.NoError(t, bkt.Upload(ctx, id.String()+"/index", bytes.NewReader(rawIndex)))
		require.NoError(t, bkt.Upload(ctx, id.String()+"/"+block.SparseIndexHeaderFilename, bytes.NewReader(legacyBytes)))

		local := t.TempDir()
		blockDir := filepath.Join(local, id.String())
		require.NoError(t, os.MkdirAll(blockDir, 0755))
		require.NoError(t, os.WriteFile(filepath.Join(blockDir, block.SparseIndexHeaderFilename), legacyBytes, 0600))

		r, err := NewStreamBinaryReader(ctx, id, objstore.WithNoopInstr(bkt), local, Config{Version: BinaryFormatV2}, sampling, logger, NewStreamBinaryReaderMetrics(nil))
		require.NoError(t, err)
		require.NoError(t, r.Close())

		rebuilt, err := os.ReadFile(filepath.Join(blockDir, block.SparseIndexHeaderFilename))
		require.NoError(t, err)
		hdr, err := DecodeSparseHeaderV2(rebuilt[:SparseHeaderV2FixedLen], uint64(len(rebuilt)))
		require.NoError(t, err)
		require.Equal(t, id, hdr.SourceBlockID)
	})
}
