// SPDX-License-Identifier: AGPL-3.0-only

package indexheader

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"sync"

	"github.com/klauspost/compress/s2"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/tsdb/index"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
)

const (
	// MagicSparseIndexHeader identifies a SparseFormatV2 sidecar file.
	MagicSparseIndexHeader uint32 = 0xBAAAD750

	// SparseFormatV1 is the legacy gzipped protobuf sparse index-header used for TSDB index v2 blocks.
	SparseFormatV1 = 1
	// SparseFormatV2 is the TSDB index v4-aware binary sparse index-header.
	SparseFormatV2 = 2

	// SparseHeaderV2FixedLen is the size of the uncompressed fixed header.
	SparseHeaderV2FixedLen = 160
	// SparseHeaderV2SectionEnvelopeLen is the 4B prefix + 12B trailer overhead per section.
	SparseHeaderV2SectionEnvelopeLen = 16
	// SparseHeaderV2MinSymbolsSectionLen is 16B framing + 12B empty SymbolsDirectory payload.
	SparseHeaderV2MinSymbolsSectionLen = 28
	// SparseHeaderV2MinFileSize is the minimum valid byte size of a SparseFormatV2 file:
	// 160B fixed header + 28B minimum Section 1 + 16B minimum Section 2.
	SparseHeaderV2MinFileSize = SparseHeaderV2FixedLen + SparseHeaderV2MinSymbolsSectionLen + SparseHeaderV2SectionEnvelopeLen

	// SparseHeaderV2FlagCompleteTSDBTOC indicates TSDBIndexSize, TSDBSymbolsOffset, and TSDBSeriesOffset are populated.
	SparseHeaderV2FlagCompleteTSDBTOC uint16 = 1 << 0

	// Section kinds in SparseFormatV2.
	SparseSectionSymbolsDirectory uint8 = 1
	SparseSectionPostingsV4Paged  uint8 = 2

	// Compression codecs in SparseFormatV2 (1 is reserved).
	SparseCodecNone uint8 = 0
	SparseCodecS2   uint8 = 2

	sparseV2SymbolSamplingFactor    = 32
	sparseV2MinPostingsSampleFactor = 32
	sparseV2S2BlockSize             = 256 << 10
	sparseV2CompressionThreshold    = 4 << 10
	sparseV2MinTSDBIndexSize        = 121 // 5B header + 28B empty V4 symbols+dir + 36B empty PPOT0002 + 52B TSDB TOC
	sparseV2MinV4SymbolsBytes       = 28  // 8B len + 4B count + 4B CRC + 4B dirLen + 4B factor + 4B dirCRC
	sparseV2PPOTHeaderLen           = 28
	sparseV2MinPPOTDirBytes         = 8
	sparseV2MinPageBytes            = 33
)

var (
	sparseV2S2WriterPool = sync.Pool{
		New: func() any {
			return s2.NewWriter(nil, s2.WriterBlockSize(sparseV2S2BlockSize), s2.WriterConcurrency(1))
		},
	}

	sparseV2S2ReaderPool = sync.Pool{
		New: func() any {
			return s2.NewReader(nil, s2.ReaderMaxBlockSize(sparseV2S2BlockSize))
		},
	}

	sparseV2BufioReaderPool = sync.Pool{
		New: func() any {
			return bufio.NewReaderSize(nil, 4096)
		},
	}
)

// SparseHeaderV2 represents the 160-byte fixed file header of a SparseFormatV2 sidecar.
type SparseHeaderV2 struct {
	SparseFormatVersion        uint8
	TSDBIndexVersion           uint8
	HeaderFlags                uint16
	SymbolSamplingFactor       uint32
	PostingsSamplingFactor     uint32
	TSDBIndexSize              uint64
	TSDBSymbolsOffset          uint64
	TSDBSeriesOffset           uint64
	TSDBPostingsOffset         uint64
	TSDBPostingsEndOffset      uint64
	TSDBPostingsTableOffset    uint64
	SymbolsSectionOffset       uint64
	SymbolsSectionLength       uint64
	PostingsSectionOffset      uint64
	PostingsSectionLength      uint64
	GroupCount                 uint32
	TotalSpans                 uint32
	TotalUnpackedStringBytes   uint64
	PagesEndRelOffset          uint64
	SourceBlockID              ulid.ULID
	SourceSymbolsPayloadCRC32C uint32
	SourcePostingsDirCRC32C    uint32
}

// HasCompleteTSDBTOC reports whether TSDBIndexSize, TSDBSymbolsOffset, and TSDBSeriesOffset are populated.
func (h SparseHeaderV2) HasCompleteTSDBTOC() bool {
	return h.HeaderFlags&SparseHeaderV2FlagCompleteTSDBTOC != 0
}

// MarshalBinary encodes the fixed header in big-endian form with a trailing Castagnoli CRC32C.
func (h SparseHeaderV2) MarshalBinary() [SparseHeaderV2FixedLen]byte {
	var b [SparseHeaderV2FixedLen]byte
	binary.BigEndian.PutUint32(b[0:4], MagicSparseIndexHeader)
	b[4] = h.SparseFormatVersion
	b[5] = h.TSDBIndexVersion
	binary.BigEndian.PutUint16(b[6:8], h.HeaderFlags)
	binary.BigEndian.PutUint32(b[8:12], h.SymbolSamplingFactor)
	binary.BigEndian.PutUint32(b[12:16], h.PostingsSamplingFactor)
	binary.BigEndian.PutUint64(b[16:24], h.TSDBIndexSize)
	binary.BigEndian.PutUint64(b[24:32], h.TSDBSymbolsOffset)
	binary.BigEndian.PutUint64(b[32:40], h.TSDBSeriesOffset)
	binary.BigEndian.PutUint64(b[40:48], h.TSDBPostingsOffset)
	binary.BigEndian.PutUint64(b[48:56], h.TSDBPostingsEndOffset)
	binary.BigEndian.PutUint64(b[56:64], h.TSDBPostingsTableOffset)
	binary.BigEndian.PutUint64(b[64:72], h.SymbolsSectionOffset)
	binary.BigEndian.PutUint64(b[72:80], h.SymbolsSectionLength)
	binary.BigEndian.PutUint64(b[80:88], h.PostingsSectionOffset)
	binary.BigEndian.PutUint64(b[88:96], h.PostingsSectionLength)
	binary.BigEndian.PutUint32(b[96:100], h.GroupCount)
	binary.BigEndian.PutUint32(b[100:104], h.TotalSpans)
	binary.BigEndian.PutUint64(b[104:112], h.TotalUnpackedStringBytes)
	binary.BigEndian.PutUint64(b[112:120], h.PagesEndRelOffset)
	copy(b[120:136], h.SourceBlockID[:])
	binary.BigEndian.PutUint32(b[136:140], h.SourceSymbolsPayloadCRC32C)
	binary.BigEndian.PutUint32(b[140:144], h.SourcePostingsDirCRC32C)
	// b[144:156] reserved = 0.
	binary.BigEndian.PutUint32(b[156:160], crc32.Checksum(b[0:156], castagnoliTable))
	return b
}

// DecodeSparseHeaderV2 decodes and validates the 160-byte SparseFormatV2 fixed header against fileSize.
func DecodeSparseHeaderV2(b []byte, fileSize uint64) (SparseHeaderV2, error) {
	if len(b) < SparseHeaderV2FixedLen || fileSize < SparseHeaderV2MinFileSize {
		return SparseHeaderV2{}, streamencoding.ErrInvalidSize
	}
	if binary.BigEndian.Uint32(b[0:4]) != MagicSparseIndexHeader {
		return SparseHeaderV2{}, fmt.Errorf("invalid sparse index-header v2 magic: %#x", binary.BigEndian.Uint32(b[0:4]))
	}
	if crc32.Checksum(b[0:156], castagnoliTable) != binary.BigEndian.Uint32(b[156:160]) {
		return SparseHeaderV2{}, streamencoding.ErrInvalidChecksum
	}

	h := SparseHeaderV2{
		SparseFormatVersion:        b[4],
		TSDBIndexVersion:           b[5],
		HeaderFlags:                binary.BigEndian.Uint16(b[6:8]),
		SymbolSamplingFactor:       binary.BigEndian.Uint32(b[8:12]),
		PostingsSamplingFactor:     binary.BigEndian.Uint32(b[12:16]),
		TSDBIndexSize:              binary.BigEndian.Uint64(b[16:24]),
		TSDBSymbolsOffset:          binary.BigEndian.Uint64(b[24:32]),
		TSDBSeriesOffset:           binary.BigEndian.Uint64(b[32:40]),
		TSDBPostingsOffset:         binary.BigEndian.Uint64(b[40:48]),
		TSDBPostingsEndOffset:      binary.BigEndian.Uint64(b[48:56]),
		TSDBPostingsTableOffset:    binary.BigEndian.Uint64(b[56:64]),
		SymbolsSectionOffset:       binary.BigEndian.Uint64(b[64:72]),
		SymbolsSectionLength:       binary.BigEndian.Uint64(b[72:80]),
		PostingsSectionOffset:      binary.BigEndian.Uint64(b[80:88]),
		PostingsSectionLength:      binary.BigEndian.Uint64(b[88:96]),
		GroupCount:                 binary.BigEndian.Uint32(b[96:100]),
		TotalSpans:                 binary.BigEndian.Uint32(b[100:104]),
		TotalUnpackedStringBytes:   binary.BigEndian.Uint64(b[104:112]),
		PagesEndRelOffset:          binary.BigEndian.Uint64(b[112:120]),
		SourceSymbolsPayloadCRC32C: binary.BigEndian.Uint32(b[136:140]),
		SourcePostingsDirCRC32C:    binary.BigEndian.Uint32(b[140:144]),
	}
	copy(h.SourceBlockID[:], b[120:136])
	for _, v := range b[144:156] {
		if v != 0 {
			return SparseHeaderV2{}, fmt.Errorf("non-zero reserved bytes in sparse index-header v2")
		}
	}
	if h.SourceBlockID == (ulid.ULID{}) {
		return SparseHeaderV2{}, errors.New("missing source block ID in sparse index-header v2")
	}
	if h.SparseFormatVersion != SparseFormatV2 {
		return SparseHeaderV2{}, fmt.Errorf("unsupported sparse index-header version %d", h.SparseFormatVersion)
	}
	if h.TSDBIndexVersion != index.FormatV4 {
		return SparseHeaderV2{}, fmt.Errorf("unsupported TSDB index version %d in sparse index-header v2", h.TSDBIndexVersion)
	}
	if h.HeaderFlags&^SparseHeaderV2FlagCompleteTSDBTOC != 0 {
		return SparseHeaderV2{}, fmt.Errorf("unknown sparse index-header v2 flags %#x", h.HeaderFlags)
	}
	if h.SymbolSamplingFactor != sparseV2SymbolSamplingFactor {
		return SparseHeaderV2{}, fmt.Errorf("unsupported symbol sampling factor %d", h.SymbolSamplingFactor)
	}
	if h.PostingsSamplingFactor < sparseV2MinPostingsSampleFactor || uint64(h.PostingsSamplingFactor) > math.MaxInt32 {
		return SparseHeaderV2{}, fmt.Errorf("invalid postings sampling factor %d", h.PostingsSamplingFactor)
	}

	// Subtraction-form section bounds prevent uint64 overflow/underflow.
	if h.SymbolsSectionOffset < SparseHeaderV2FixedLen ||
		h.SymbolsSectionOffset > fileSize ||
		h.SymbolsSectionLength < SparseHeaderV2MinSymbolsSectionLen ||
		h.SymbolsSectionLength > fileSize-h.SymbolsSectionOffset {
		return SparseHeaderV2{}, fmt.Errorf("invalid symbols section bounds: %w", streamencoding.ErrInvalidSize)
	}
	if h.PostingsSectionOffset < h.SymbolsSectionOffset ||
		h.PostingsSectionOffset-h.SymbolsSectionOffset < h.SymbolsSectionLength ||
		h.PostingsSectionOffset > fileSize ||
		h.PostingsSectionLength < SparseHeaderV2SectionEnvelopeLen ||
		h.PostingsSectionLength > fileSize-h.PostingsSectionOffset {
		return SparseHeaderV2{}, fmt.Errorf("invalid postings section bounds: %w", streamencoding.ErrInvalidSize)
	}

	// Source TSDB postings/page bounds must fit in signed int/int64 for ReadRange and index.Range.
	if h.TSDBPostingsOffset < index.HeaderLen ||
		h.TSDBPostingsOffset > h.TSDBPostingsEndOffset ||
		h.TSDBPostingsEndOffset != h.TSDBPostingsTableOffset ||
		h.PagesEndRelOffset < sparseV2PPOTHeaderLen ||
		h.PagesEndRelOffset > uint64(math.MaxInt) ||
		h.TSDBPostingsTableOffset > uint64(math.MaxInt)-h.PagesEndRelOffset {
		return SparseHeaderV2{}, fmt.Errorf("invalid TSDB postings bounds in sparse index-header v2: %w", streamencoding.ErrInvalidSize)
	}

	if h.HasCompleteTSDBTOC() {
		const minPostingsTail = sparseV2PPOTHeaderLen + sparseV2MinPPOTDirBytes + indexTOCLen // 88
		const minDirAndTOC = sparseV2MinPPOTDirBytes + indexTOCLen                            // 60
		if h.TSDBIndexSize < sparseV2MinTSDBIndexSize ||
			h.TSDBIndexSize > uint64(math.MaxInt) ||
			h.TSDBSymbolsOffset < index.HeaderLen ||
			h.TSDBSymbolsOffset > h.TSDBSeriesOffset ||
			h.TSDBSeriesOffset-h.TSDBSymbolsOffset < sparseV2MinV4SymbolsBytes ||
			h.TSDBSeriesOffset > h.TSDBPostingsOffset ||
			h.TSDBPostingsTableOffset > h.TSDBIndexSize-minPostingsTail ||
			h.PagesEndRelOffset > (h.TSDBIndexSize-minDirAndTOC)-h.TSDBPostingsTableOffset {
			return SparseHeaderV2{}, fmt.Errorf("invalid TSDB TOC bounds in sparse index-header v2: %w", streamencoding.ErrInvalidSize)
		}
	} else {
		if h.TSDBIndexSize != 0 || h.TSDBSymbolsOffset != 0 || h.TSDBSeriesOffset != 0 {
			return SparseHeaderV2{}, fmt.Errorf("unexpected TSDB TOC fields without CompleteTSDBTOC flag: %w", streamencoding.ErrInvalidSize)
		}
	}

	emptyGroups := h.GroupCount == 0
	emptyAggregates := h.TotalSpans == 0 && h.TotalUnpackedStringBytes == 0 && h.PagesEndRelOffset == sparseV2PPOTHeaderLen
	if emptyGroups != emptyAggregates {
		return SparseHeaderV2{}, fmt.Errorf("inconsistent empty postings aggregates in sparse index-header v2: %w", streamencoding.ErrInvalidSize)
	}
	if !emptyGroups && (h.PagesEndRelOffset-sparseV2PPOTHeaderLen)/sparseV2MinPageBytes < uint64(h.GroupCount) {
		return SparseHeaderV2{}, fmt.Errorf("group count exceeds minimum postings page bytes: %w", streamencoding.ErrInvalidSize)
	}

	return h, nil
}

// validateSparseHeaderV2Prefix validates the 160-byte fixed header and SourceBlockID of a candidate SparseFormatV2 file.
func validateSparseHeaderV2Prefix(r io.ReaderAt, fileSize int64, blockID ulid.ULID) error {
	if fileSize < SparseHeaderV2MinFileSize {
		return streamencoding.ErrInvalidSize
	}
	var hdrBuf [SparseHeaderV2FixedLen]byte
	if err := readFullAt(r, hdrBuf[:], 0); err != nil {
		return err
	}
	hdr, err := DecodeSparseHeaderV2(hdrBuf[:], uint64(fileSize))
	if err != nil {
		return err
	}
	if hdr.SourceBlockID != blockID {
		return fmt.Errorf("sparse index-header v2 block ID %s does not match expected %s", hdr.SourceBlockID, blockID)
	}
	return nil
}

func readFullAt(r io.ReaderAt, dst []byte, off int64) error {
	n, err := r.ReadAt(dst, off)
	if n == len(dst) && (err == nil || errors.Is(err, io.EOF)) {
		return nil
	}
	if err == nil || errors.Is(err, io.EOF) {
		return streamencoding.ErrInvalidSize
	}
	return err
}

// hashCountingWriter counts bytes written to w and feeds them into crc.
type hashCountingWriter struct {
	w       io.Writer
	crc     hash.Hash32
	written uint64
}

func (w *hashCountingWriter) Write(p []byte) (int, error) {
	n, err := w.w.Write(p)
	if n > 0 {
		w.written += uint64(n)
		_, _ = w.crc.Write(p[:n])
	}
	return n, err
}

// sparseV2SectionWriter streams one framed SparseFormatV2 section (4B prefix + payload + 12B trailer).
// When allowCompression is true, payloads smaller than 4 KiB automatically bypass S2 via a small lookahead buffer.
type sparseV2SectionWriter struct {
	out              hashCountingWriter
	kind             uint8
	allowCompression bool
	started          bool
	codec            uint8
	uncompressed     uint64
	lookahead        []byte
	s2w              *s2.Writer
	closed           bool
}

func newSparseV2SectionWriter(w io.Writer, kind uint8, allowCompression bool) *sparseV2SectionWriter {
	sw := &sparseV2SectionWriter{
		out: hashCountingWriter{
			w:   w,
			crc: crc32.New(castagnoliTable),
		},
		kind:             kind,
		allowCompression: allowCompression,
	}
	if allowCompression {
		sw.lookahead = make([]byte, 0, sparseV2CompressionThreshold)
	}
	return sw
}

func (w *sparseV2SectionWriter) start(codec uint8) error {
	w.started = true
	w.codec = codec
	var prefix [4]byte
	prefix[0] = w.kind
	prefix[1] = codec
	// prefix[2:4] SectionFlags = 0.
	if _, err := w.out.Write(prefix[:]); err != nil {
		return err
	}
	if codec == SparseCodecS2 {
		s2w := sparseV2S2WriterPool.Get().(*s2.Writer)
		s2w.Reset(&w.out)
		w.s2w = s2w
	}
	return nil
}

func (w *sparseV2SectionWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if w.closed {
		return 0, errors.New("write to closed sparse v2 section writer")
	}
	if uint64(len(p)) > uint64(math.MaxInt-1)-w.uncompressed {
		return 0, streamencoding.ErrInvalidSize
	}

	if !w.started {
		if !w.allowCompression {
			if err := w.start(SparseCodecNone); err != nil {
				return 0, err
			}
		} else if len(w.lookahead)+len(p) < sparseV2CompressionThreshold {
			w.lookahead = append(w.lookahead, p...)
			w.uncompressed += uint64(len(p))
			return len(p), nil
		} else {
			if err := w.start(SparseCodecS2); err != nil {
				return 0, err
			}
			if len(w.lookahead) > 0 {
				if _, err := w.s2w.Write(w.lookahead); err != nil {
					return 0, err
				}
				w.lookahead = w.lookahead[:0]
			}
		}
	}

	var (
		n   int
		err error
	)
	if w.codec == SparseCodecS2 {
		n, err = w.s2w.Write(p)
	} else {
		n, err = w.out.Write(p)
	}
	w.uncompressed += uint64(n)
	return n, err
}

// releaseS2 resets and returns any pooled s2.Writer even if an error occurred before Close.
func (w *sparseV2SectionWriter) releaseS2() {
	if w.s2w != nil {
		w.s2w.Reset(nil)
		sparseV2S2WriterPool.Put(w.s2w)
		w.s2w = nil
	}
}

// Close finalizes the section, writes the 12-byte trailer, and returns total section bytes written on disk.
func (w *sparseV2SectionWriter) Close() (sectionBytes uint64, uncompressedBytes uint64, err error) {
	defer w.releaseS2()
	if w.closed {
		return w.out.written, w.uncompressed, nil
	}
	w.closed = true

	if !w.started {
		if err := w.start(SparseCodecNone); err != nil {
			return 0, 0, err
		}
		if len(w.lookahead) > 0 {
			if _, err := w.out.Write(w.lookahead); err != nil {
				return 0, 0, err
			}
			w.lookahead = w.lookahead[:0]
		}
	} else if w.s2w != nil {
		if err := w.s2w.Close(); err != nil {
			return 0, 0, err
		}
	}

	var trailer [12]byte
	binary.BigEndian.PutUint64(trailer[0:8], w.uncompressed)
	_, _ = w.out.crc.Write(trailer[0:8])
	binary.BigEndian.PutUint32(trailer[8:12], w.out.crc.Sum32())
	if _, err := w.out.w.Write(trailer[:]); err != nil {
		return 0, 0, err
	}
	w.out.written += uint64(len(trailer))
	return w.out.written, w.uncompressed, nil
}

// countingHashReader exposes only io.Reader (never io.Seeker) so s2.Reader cannot seek past unhashed bytes.
type countingHashReader struct {
	r         io.Reader
	crc       hash.Hash32
	remaining uint64
}

func (r *countingHashReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if n > 0 {
		if uint64(n) > r.remaining {
			r.remaining = 0
		} else {
			r.remaining -= uint64(n)
		}
		_, _ = r.crc.Write(p[:n])
	}
	return n, err
}

// sparseV2SectionReader streams and CRC-verifies a single SparseFormatV2 section.
type sparseV2SectionReader struct {
	codec           uint8
	uncompressedLen uint64
	trailerLenBytes [8]byte
	expectedCRC     uint32
	raw             *countingHashReader
	s2r             *s2.Reader
	br              *bufio.Reader
	closed          bool
}

func openSparseV2Section(r io.ReaderAt, offset, length uint64, expectedKind uint8) (*sparseV2SectionReader, error) {
	if length < SparseHeaderV2SectionEnvelopeLen || offset > math.MaxInt64 || length > uint64(math.MaxInt64)-offset {
		return nil, streamencoding.ErrInvalidSize
	}

	var prefix [4]byte
	if err := readFullAt(r, prefix[:], int64(offset)); err != nil {
		return nil, err
	}
	if prefix[0] != expectedKind {
		return nil, fmt.Errorf("unexpected sparse section kind %d (want %d)", prefix[0], expectedKind)
	}
	codec := prefix[1]
	if codec != SparseCodecNone && codec != SparseCodecS2 {
		return nil, fmt.Errorf("unsupported sparse section codec %d", codec)
	}
	if expectedKind == SparseSectionSymbolsDirectory && codec != SparseCodecNone {
		return nil, fmt.Errorf("unexpected codec %d for symbols directory section", codec)
	}
	if binary.BigEndian.Uint16(prefix[2:4]) != 0 {
		return nil, fmt.Errorf("non-zero sparse section flags %#x", binary.BigEndian.Uint16(prefix[2:4]))
	}

	var trailer [12]byte
	if err := readFullAt(r, trailer[:], int64(offset+length-12)); err != nil {
		return nil, err
	}
	payloadLen := length - SparseHeaderV2SectionEnvelopeLen
	uncompressedLen := binary.BigEndian.Uint64(trailer[0:8])
	if uncompressedLen > uint64(math.MaxInt-1) {
		return nil, streamencoding.ErrInvalidSize
	}
	if codec == SparseCodecNone && uncompressedLen != payloadLen {
		return nil, streamencoding.ErrInvalidSize
	}

	crc := crc32.New(castagnoliTable)
	_, _ = crc.Write(prefix[:])
	raw := &countingHashReader{
		r:         io.NewSectionReader(r, int64(offset+4), int64(payloadLen)),
		crc:       crc,
		remaining: payloadLen,
	}

	sr := &sparseV2SectionReader{
		codec:           codec,
		uncompressedLen: uncompressedLen,
		expectedCRC:     binary.BigEndian.Uint32(trailer[8:12]),
		raw:             raw,
	}
	copy(sr.trailerLenBytes[:], trailer[0:8])

	var payloadReader io.Reader = raw
	if codec == SparseCodecS2 {
		s2r := sparseV2S2ReaderPool.Get().(*s2.Reader)
		s2r.Reset(raw)
		sr.s2r = s2r
		// Limit to UncompressedLength+1 so RLE decompression bombs fail immediately without exhausting heap.
		payloadReader = io.LimitReader(s2r, int64(uncompressedLen)+1)
	}

	br := sparseV2BufioReaderPool.Get().(*bufio.Reader)
	br.Reset(payloadReader)
	sr.br = br
	return sr, nil
}

func (s *sparseV2SectionReader) Reader() *bufio.Reader {
	return s.br
}

func (s *sparseV2SectionReader) Codec() uint8 {
	return s.codec
}

func (s *sparseV2SectionReader) UncompressedLength() uint64 {
	return s.uncompressedLen
}

// VerifyEOFAndCRC confirms decodedBytes matches UncompressedLength, no trailing decoded or raw bytes remain,
// and the section CRC32C matches the trailer.
func (s *sparseV2SectionReader) VerifyEOFAndCRC(decodedBytes uint64) error {
	if decodedBytes != s.uncompressedLen {
		return streamencoding.ErrInvalidSize
	}
	// Read through the outermost bufio.Reader so any prefetched byte from LimitReader(sr, UncompressedLength+1)
	// is caught and S2's final framing chunk is consumed before checking raw.remaining == 0.
	var extra [1]byte
	n, err := s.br.Read(extra[:])
	if n != 0 {
		return streamencoding.ErrInvalidSize
	}
	if !errors.Is(err, io.EOF) {
		if err != nil {
			return err
		}
		return streamencoding.ErrInvalidSize
	}
	if s.raw.remaining != 0 {
		return streamencoding.ErrInvalidSize
	}
	_, _ = s.raw.crc.Write(s.trailerLenBytes[:])
	if s.raw.crc.Sum32() != s.expectedCRC {
		return streamencoding.ErrInvalidChecksum
	}
	return nil
}

// Close returns pooled readers. Safe to call multiple times.
func (s *sparseV2SectionReader) Close() {
	if s.closed {
		return
	}
	s.closed = true
	if s.br != nil {
		s.br.Reset(nil)
		sparseV2BufioReaderPool.Put(s.br)
		s.br = nil
	}
	if s.s2r != nil {
		s.s2r.Reset(nil)
		sparseV2S2ReaderPool.Put(s.s2r)
		s.s2r = nil
	}
}
