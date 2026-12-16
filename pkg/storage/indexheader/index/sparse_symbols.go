// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/prometheus/prometheus/blob/main/tsdb/index/index.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Prometheus Authors.

package index

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"

	"github.com/grafana/dskit/runutil"
	"github.com/prometheus/prometheus/tsdb/index"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
	"github.com/grafana/mimir/pkg/storage/indexheader/indexheaderpb"
)

// SparseSymbols is the sampled in-memory representation of the symbols table:
// the total number of symbols plus the encoded table offset of every symbolFactor-th symbol.
// Offsets exceeding uint32 (possible in V4 symbol tables larger than 4 GiB) fall back to wide.
type SparseSymbols struct {
	count      int
	offsets    []uint32
	wide       []int
	payloadEnd uint64
}

// NewSparseSymbols builds a SparseSymbols from absolute table-relative symbol offsets.
func NewSparseSymbols(count int, offsets []int) (SparseSymbols, error) {
	return NewSparseSymbolsWithPayloadEnd(count, offsets, 0)
}

// NewSparseSymbolsWithPayloadEnd builds a SparseSymbols with an optional V4 payloadEnd (8 + SymbolPayloadLength).
func NewSparseSymbolsWithPayloadEnd(count int, offsets []int, payloadEnd uint64) (SparseSymbols, error) {
	if payloadEnd != 0 && (payloadEnd < 12 || payloadEnd > uint64(math.MaxInt)) {
		return SparseSymbols{}, streamencoding.ErrInvalidSize
	}
	s := SparseSymbols{count: count, payloadEnd: payloadEnd, offsets: make([]uint32, 0, len(offsets))}
	for _, off := range offsets {
		if len(s.wide) > 0 {
			if off < 0 {
				return SparseSymbols{}, fmt.Errorf("sparse index-header symbols table offset %d out of bounds", off)
			}
			s.wide = append(s.wide, off)
			continue
		}
		if err := s.appendOffset(int64(off)); err != nil {
			if off < 0 {
				return SparseSymbols{}, err
			}
			s.wide = make([]int, len(s.offsets), len(offsets))
			for i, compact := range s.offsets {
				s.wide[i] = decodeTableOffset(compact)
			}
			s.offsets = nil
			s.wide = append(s.wide, off)
		}
	}
	return s, nil
}

// PayloadEnd returns the V4 symbol payload end offset relative to the symbols section start (8 + SymbolPayloadLength),
// or 0 when unavailable (V2 or synthetic fixtures).
func (s SparseSymbols) PayloadEnd() uint64 {
	return s.payloadEnd
}

// Equal reports whether s and other have the same symbol count and sampled table offsets.
func (s SparseSymbols) Equal(other SparseSymbols) bool {
	if s.count != other.count || s.NumOffsets() != other.NumOffsets() {
		return false
	}
	for i := range s.NumOffsets() {
		if s.tableOffset(i) != other.tableOffset(i) {
			return false
		}
	}
	return true
}

// NumSampledSymbols returns the number of symbols the sparse representation retains in memory
// for a symbols table holding totalSymbols symbols: every symbolFactor-th one.
func NumSampledSymbols(totalSymbols int) int {
	return (totalSymbols + symbolFactor - 1) / symbolFactor
}

// Count returns the total number of symbols in the table.
func (s SparseSymbols) Count() int {
	return s.count
}

// NumOffsets returns the number of sampled symbols.
func (s SparseSymbols) NumOffsets() int {
	if len(s.wide) > 0 {
		return len(s.wide)
	}
	return len(s.offsets)
}

// tableOffset returns the offset of the i-th sampled symbol, relative to the start of the symbols table.
func (s SparseSymbols) tableOffset(i int) int {
	if len(s.wide) > 0 {
		return s.wide[i]
	}
	return decodeTableOffset(s.offsets[i])
}

// appendOffset records a sampled symbol at the given offset relative to the start of the symbols table.
func (s *SparseSymbols) appendOffset(tableOff int64) error {
	if len(s.wide) > 0 {
		if tableOff < 0 {
			return fmt.Errorf("sparse index-header symbols table offset %d out of bounds", tableOff)
		}
		s.wide = append(s.wide, int(tableOff))
		return nil
	}
	off, err := encodeTableOffset(tableOff, "symbols")
	if err != nil {
		return err
	}
	s.offsets = append(s.offsets, off)
	return nil
}

func SparseValuesFromSymbolsTable(
	ctx context.Context,
	decbufFactory streamencoding.DecbufFactory,
	tableOffset int,
	doChecksum bool,
) (sparseSymbols SparseSymbols, err error) {
	return SparseValuesFromSymbolsTableWithVersion(ctx, decbufFactory, tableOffset, doChecksum, index.FormatV2)
}

// SparseValuesFromSymbolsTableWithVersion samples symbols using the selected index framing.
func SparseValuesFromSymbolsTableWithVersion(
	ctx context.Context,
	decbufFactory streamencoding.DecbufFactory,
	tableOffset int,
	doChecksum bool,
	version int,
) (sparseSymbols SparseSymbols, err error) {
	var decbuf streamencoding.Decbuf
	if version == index.FormatV4 {
		var table *crc32.Table
		if doChecksum {
			table = castagnoliTable
		}
		decbuf = streamencoding.NewDecbufAt64(ctx, decbufFactory, tableOffset, table)
	} else if doChecksum {
		decbuf = decbufFactory.NewDecbufAtChecked(ctx, tableOffset, castagnoliTable)
	} else {
		decbuf = decbufFactory.NewDecbufAtUnchecked(ctx, tableOffset)
	}

	defer runutil.CloseWithErrCapture(&err, &decbuf, "decode symbols table")
	if err := decbuf.Err(); err != nil {
		return SparseSymbols{}, fmt.Errorf("init symbol table decoding buffer: %w", decbuf.Err())
	}

	// Symbols table format:
	// ┌────────────────────┬─────────────────────┐
	// │ len <4b>           │ #symbols <4b>       │
	// ├────────────────────┴─────────────────────┤
	// │ ┌──────────────────────┬───────────────┐ │
	// │ │ len(str_1) <uvarint> │ str_1 <bytes> │ │
	// │ ├──────────────────────┴───────────────┤ │
	// │ │                . . .                 │ │
	// │ ├──────────────────────┬───────────────┤ │
	// │ │ len(str_n) <uvarint> │ str_n <bytes> │ │
	// │ └──────────────────────┴───────────────┘ │
	// ├──────────────────────────────────────────┤
	// │ CRC32 <4b>                               │
	// └──────────────────────────────────────────┘

	// Get symbols count; decbuf has already consumed the len field.
	sparseSymbols.count = decbuf.Be32int()
	if decbuf.Err() != nil || sparseSymbols.count < 0 || sparseSymbols.count > decbuf.Len()-crc32.Size {
		return SparseSymbols{}, streamencoding.ErrInvalidSize
	}

	seen := 0
	sparseSymbols.offsets = make([]uint32, 0, NumSampledSymbols(sparseSymbols.count))
	for decbuf.Err() == nil && seen < sparseSymbols.count {
		if seen%symbolFactor == 0 {
			off := int64(decbuf.Offset())
			if err := sparseSymbols.appendOffset(off); err != nil {
				if version != index.FormatV4 || off < 0 {
					return SparseSymbols{}, err
				}
				sparseSymbols.wide = make([]int, len(sparseSymbols.offsets), NumSampledSymbols(sparseSymbols.count))
				for i, compact := range sparseSymbols.offsets {
					sparseSymbols.wide[i] = decodeTableOffset(compact)
				}
				sparseSymbols.offsets = nil
				sparseSymbols.wide = append(sparseSymbols.wide, int(off))
			}
		}
		decbuf.SkipUvarintBytes() // The symbol.
		seen++
	}

	if decbuf.Err() != nil {
		return SparseSymbols{}, decbuf.Err()
	}

	if version == index.FormatV4 {
		if decbuf.Len() != crc32.Size {
			return SparseSymbols{}, streamencoding.ErrInvalidSize
		}
		sparseSymbols.payloadEnd = uint64(decbuf.Offset())
	}
	return sparseSymbols, nil
}

// EncodeSymbolsDirectory encodes V4 SparseSymbols as SparseFormatV2 Section 1 (SymbolsDirectory):
// SymbolPayloadLength <8B> | SymbolCount <4B> | delta-uvarint64 offsets.
func EncodeSymbolsDirectory(w io.Writer, s SparseSymbols) (uint64, error) {
	if s.count < 0 || uint64(s.count) > math.MaxUint32 {
		return 0, streamencoding.ErrInvalidSize
	}
	if s.payloadEnd < 12 || s.payloadEnd > uint64(math.MaxInt)-20 {
		return 0, streamencoding.ErrInvalidSize
	}
	payloadLen := s.payloadEnd - 8
	expectedSamples := NumSampledSymbols(s.count)
	if s.NumOffsets() != expectedSamples {
		return 0, streamencoding.ErrInvalidSize
	}

	var (
		out io.Writer = w
		bw  *bufio.Writer
	)
	if _, ok := w.(*bufio.Writer); !ok && expectedSamples > 0 {
		const (
			minBufSize = 64
			maxBufSize = 32 * 1024
		)
		bufSize := maxBufSize
		if expectedSamples < (maxBufSize-12)/binary.MaxVarintLen64 {
			bufSize = max(minBufSize, 12+expectedSamples*binary.MaxVarintLen64)
		}
		bw = bufio.NewWriterSize(w, bufSize)
		out = bw
	}

	var hdr [12]byte
	binary.BigEndian.PutUint64(hdr[0:8], payloadLen)
	binary.BigEndian.PutUint32(hdr[8:12], uint32(s.count))
	if _, err := out.Write(hdr[:]); err != nil {
		return 0, err
	}
	written := uint64(len(hdr))

	var buf [binary.MaxVarintLen64]byte
	var prev uint64
	for i := range expectedSamples {
		off := uint64(s.tableOffset(i))
		if i == 0 {
			if off != 12 {
				return 0, errInvalidFirstSymbolOffset
			}
		} else if off <= prev || off-prev < symbolFactor {
			return 0, streamencoding.ErrInvalidSize
		}
		if off >= s.payloadEnd {
			return 0, streamencoding.ErrInvalidSize
		}
		n := binary.PutUvarint(buf[:], off-prev)
		if _, err := out.Write(buf[:n]); err != nil {
			return 0, err
		}
		written += uint64(n)
		prev = off
	}
	if bw != nil {
		if err := bw.Flush(); err != nil {
			return 0, err
		}
	}
	return written, nil
}

// DecodeSymbolsDirectory decodes SparseFormatV2 Section 1 (SymbolsDirectory) from br in a single allocation.
// When maxPayloadEnd > 0, it enforces 8 + SymbolPayloadLength <= maxPayloadEnd.
func DecodeSymbolsDirectory(br *bufio.Reader, uncompressedLen uint64, maxPayloadEnd uint64) (SparseSymbols, uint64, error) {
	if uncompressedLen < 12 {
		return SparseSymbols{}, 0, streamencoding.ErrInvalidSize
	}
	var hdr [12]byte
	if err := readFull(br, hdr[:]); err != nil {
		return SparseSymbols{}, 0, err
	}
	decoded := uint64(len(hdr))

	symbolPayloadLen := binary.BigEndian.Uint64(hdr[0:8])
	symbolCount := binary.BigEndian.Uint32(hdr[8:12])
	if symbolPayloadLen < 4 || symbolPayloadLen > uint64(math.MaxInt-28) {
		return SparseSymbols{}, decoded, streamencoding.ErrInvalidSize
	}
	payloadEnd := 8 + symbolPayloadLen
	if maxPayloadEnd > 0 && payloadEnd > maxPayloadEnd {
		return SparseSymbols{}, decoded, streamencoding.ErrInvalidSize
	}

	if symbolCount == 0 {
		if symbolPayloadLen != 4 || uncompressedLen != 12 {
			return SparseSymbols{}, decoded, streamencoding.ErrInvalidSize
		}
		return SparseSymbols{count: 0, payloadEnd: payloadEnd}, decoded, nil
	}

	if uint64(symbolCount) > symbolPayloadLen-4 {
		return SparseSymbols{}, decoded, streamencoding.ErrInvalidSize
	}
	numSamples := (uint64(symbolCount) + symbolFactor - 1) / symbolFactor
	// Every delta takes at least 1 byte on disk; guard allocation size before allocating.
	if numSamples > uncompressedLen-12 {
		return SparseSymbols{}, decoded, streamencoding.ErrInvalidSize
	}

	s := SparseSymbols{
		count:      int(symbolCount),
		payloadEnd: payloadEnd,
	}
	useWide := payloadEnd > uint64(math.MaxUint32)+tableLengthFieldSize
	if useWide {
		s.wide = make([]int, 0, int(numSamples))
	} else {
		s.offsets = make([]uint32, 0, int(numSamples))
	}

	var off uint64
	for i := range numSamples {
		delta, n, err := readUvarint(br)
		if err != nil {
			return SparseSymbols{}, decoded, err
		}
		decoded += uint64(n)
		if decoded > uncompressedLen {
			return SparseSymbols{}, decoded, streamencoding.ErrInvalidSize
		}
		if i == 0 {
			if delta != 12 {
				return SparseSymbols{}, decoded, errInvalidFirstSymbolOffset
			}
			off = 12
		} else {
			if delta < symbolFactor || delta >= payloadEnd-off {
				return SparseSymbols{}, decoded, streamencoding.ErrInvalidSize
			}
			off += delta
		}
		if useWide {
			s.wide = append(s.wide, int(off))
		} else {
			s.offsets = append(s.offsets, uint32(off-tableLengthFieldSize))
		}
	}
	remSymbols := uint64(symbolCount) - (numSamples-1)*symbolFactor
	if payloadEnd-off < remSymbols || decoded != uncompressedLen {
		return SparseSymbols{}, decoded, streamencoding.ErrInvalidSize
	}
	return s, decoded, nil
}

// SparseSymbolsToProto loads the in-memory sparse symbols data into the protobuf format
func SparseSymbolsToProto(sparseSymbols SparseSymbols) *indexheaderpb.Symbols {
	proto := &indexheaderpb.Symbols{}

	offsets := make([]int64, sparseSymbols.NumOffsets())
	for i := range offsets {
		offsets[i] = int64(sparseSymbols.tableOffset(i))
	}

	proto.Offsets = offsets
	proto.SymbolsCount = int64(sparseSymbols.count)

	return proto
}

// SparseSymbolsFromProto loads the protobuf format to in-memory sparse symbols data
func SparseSymbolsFromProto(proto *indexheaderpb.Symbols) (SparseSymbols, error) {
	sparseSymbols := SparseSymbols{
		count:   int(proto.SymbolsCount),
		offsets: make([]uint32, 0, len(proto.Offsets)),
	}

	for _, offset := range proto.Offsets {
		if err := sparseSymbols.appendOffset(offset); err != nil {
			return SparseSymbols{}, err
		}
	}

	return sparseSymbols, nil
}
