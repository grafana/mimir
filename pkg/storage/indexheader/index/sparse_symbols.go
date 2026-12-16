// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/prometheus/prometheus/blob/main/tsdb/index/index.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Prometheus Authors.

package index

import (
	"context"
	"fmt"
	"hash/crc32"

	"github.com/grafana/dskit/runutil"
	"github.com/prometheus/prometheus/tsdb/index"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
	"github.com/grafana/mimir/pkg/storage/indexheader/indexheaderpb"
)

// SparseSymbols is the sampled in-memory representation of the symbols table:
// the total number of symbols plus the encoded table offset of every symbolFactor-th symbol.
// Offsets exceeding uint32 (possible in V4 symbol tables larger than 4 GiB) fall back to wide.
type SparseSymbols struct {
	count   int
	offsets []uint32
	wide    []int
}

// NewSparseSymbols builds a SparseSymbols from absolute table-relative symbol offsets.
func NewSparseSymbols(count int, offsets []int) (SparseSymbols, error) {
	s := SparseSymbols{count: count, offsets: make([]uint32, 0, len(offsets))}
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

	if version == index.FormatV4 && decbuf.Len() != crc32.Size {
		return SparseSymbols{}, streamencoding.ErrInvalidSize
	}
	return sparseSymbols, nil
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
