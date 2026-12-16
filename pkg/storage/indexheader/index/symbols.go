// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/prometheus/prometheus/blob/main/tsdb/index/index.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Prometheus Authors.

package index

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sort"
	"unsafe"

	"github.com/grafana/dskit/runutil"
	"github.com/prometheus/prometheus/tsdb/index"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
)

// The table gets initialized with sync.Once but may still cause a race
// with any other use of the crc32 package anywhere. Thus we initialize it
// before.
var castagnoliTable *crc32.Table

func init() {
	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)
}

type SymbolsTable struct {
	// DecbufFactory method interfaces require context for remote implementations like BucketDecbufFactory.
	// Usage of remote impls is not implemented for Symbols table, so we can pass the same context each time.
	ctx context.Context

	indexVersion  int
	tableOffset   int
	decbufFactory streamencoding.DecbufFactory

	sparseSymbols SparseSymbols
}

const symbolFactor = 32

func NewSymbolsTableReader(
	indexVersion int,
	decbufFactory streamencoding.DecbufFactory,
	tableOffset int,
	sparseSymbols SparseSymbols,
) (s *SymbolsTable, err error) {
	switch indexVersion {
	case index.FormatV2, index.FormatV4:
		return &SymbolsTable{
			// Context for DecbufFactory methods is unused for symbols table and does not need to be tied to request.
			ctx:           context.Background(),
			indexVersion:  indexVersion,
			tableOffset:   tableOffset,
			decbufFactory: decbufFactory,
			sparseSymbols: sparseSymbols,
		}, nil
	}
	return nil, fmt.Errorf("unknown or unsupported index version %v", indexVersion)
}

func (s *SymbolsTable) newDecbuf() streamencoding.Decbuf {
	if s.indexVersion == index.FormatV4 {
		if s.sparseSymbols.payloadEnd >= 12 {
			// Skip reading the 8-byte payload length prefix on every lookup; payloadEnd was validated at open.
			return streamencoding.NewBoundedDecbufAt(s.ctx, s.decbufFactory, s.tableOffset, int(s.sparseSymbols.payloadEnd))
		}
		return streamencoding.NewDecbufAt64(s.ctx, s.decbufFactory, s.tableOffset, nil)
	}
	return s.decbufFactory.NewDecbufAtUnchecked(s.ctx, s.tableOffset)
}

func (s *SymbolsTable) lastGroupEnd(d streamencoding.Decbuf) int {
	if s.indexVersion == index.FormatV4 && s.sparseSymbols.payloadEnd >= 12 {
		return int(s.sparseSymbols.payloadEnd)
	}
	return d.Offset() + d.Len() - crc32.Size
}

func (s *SymbolsTable) groupBounds(groupIdx int, lastGroupEnd int) (groupEnd int, groupLimit int) {
	groupLimit = min((groupIdx+1)*symbolFactor, s.sparseSymbols.Count())
	if groupIdx+1 < s.sparseSymbols.NumOffsets() {
		return s.sparseSymbols.tableOffset(groupIdx + 1), groupLimit
	}
	return lastGroupEnd, groupLimit
}

var ErrSymbolNotFound = errors.New("symbol not found")

// Lookup takes a symbol reference and returns the symbol string.
// For TSDB index v2, the reference is expected to be the sequence number of the symbol (starting at 0).
// If the symbol reference is beyond the last symbol in the symbols table, the return error's cause will be ErrSymbolNotFound.
func (s *SymbolsTable) Lookup(o uint32) (sym string, err error) {
	d := s.newDecbuf()
	defer runutil.CloseWithErrCapture(&err, &d, "lookup symbol")
	if err := d.Err(); err != nil {
		return "", err
	}

	if int(o) >= s.sparseSymbols.Count() {
		return "", fmt.Errorf("%w: symbol offset %d", ErrSymbolNotFound, o)
	}
	groupIdx := int(o / symbolFactor)
	groupEnd, groupLimit := s.groupBounds(groupIdx, s.lastGroupEnd(d))
	d.ResetAt(s.sparseSymbols.tableOffset(groupIdx))
	// Walk until we find the one we want.
	for i := o - (o / symbolFactor * symbolFactor); i > 0; i-- {
		d.SkipUvarintBytes()
	}

	sym = d.UvarintStr()
	if d.Err() != nil {
		return "", d.Err()
	}
	remaining := groupLimit - 1 - int(o)
	if d.Offset() > groupEnd-remaining || (remaining == 0 && d.Offset() != groupEnd) {
		return "", streamencoding.ErrInvalidSize
	}
	return sym, nil
}

// ReverseLookup returns an error with cause ErrSymbolNotFound if the symbol cannot be found.
func (s *SymbolsTable) ReverseLookup(sym string) (o uint32, err error) {
	if s.sparseSymbols.NumOffsets() == 0 {
		return 0, fmt.Errorf("unknown symbol %q - no symbols", sym)
	}

	d := s.newDecbuf()
	defer runutil.CloseWithErrCapture(&err, &d, "reverse lookup symbol")
	if err := d.Err(); err != nil {
		return 0, err
	}

	lastEnd := s.lastGroupEnd(d)
	id, _, err := s.reverseLookupFrom(sym, 0, d, lastEnd)
	return id, err
}

// ForEachSymbol performs a reverse lookup on each syms and passes the symbol and offset to f.
// For TSDB index v1, the symbol reference is the offset of the symbol in the index header file (not the TSDB index file).
// For TSDB index v2, the symbol reference is the sequence number of the symbol (starting at 0).
//
// If the reference of a symbol cannot be looked up, iteration stops immediately and the error is
// returned. If f returns an error, iteration stops immediately and the error is returned.
// ForEachSymbol returns an error with cause ErrSymbolNotFound if any symbol cannot be found.
func (s *SymbolsTable) ForEachSymbol(syms []string, f func(sym string, offset uint32) error) (err error) {
	if len(syms) == 0 {
		return nil
	}
	if s.sparseSymbols.NumOffsets() == 0 {
		return errors.New("no symbols")
	}

	d := s.newDecbuf()
	defer runutil.CloseWithErrCapture(&err, &d, "iterate over symbols")
	if err := d.Err(); err != nil {
		return err
	}

	lastEnd := s.lastGroupEnd(d)
	for _, sym := range syms {
		offset, _, err := s.reverseLookupFrom(sym, 0, d, lastEnd)
		if err != nil {
			return fmt.Errorf("cannot lookup %q: %w", sym, err)
		}

		err = f(sym, offset)
		if err != nil {
			return err
		}
	}

	return nil
}

// reverseLookupFrom searches for sym starting from sample group minSampleIdx and returns the
// matched symbol ID along with its sample group index so sorted callers can advance monotonically.
func (s *SymbolsTable) reverseLookupFrom(sym string, minSampleIdx int, d streamencoding.Decbuf, lastEnd int) (uint32, int, error) {
	numOffsets := s.sparseSymbols.NumOffsets()
	rel := sort.Search(numOffsets-minSampleIdx, func(j int) bool {
		if d.Err() != nil {
			return false
		}
		d.ResetAt(s.sparseSymbols.tableOffset(minSampleIdx + j))
		return yoloString(d.UnsafeUvarintBytes()) > sym
	})
	if err := d.Err(); err != nil {
		return 0, minSampleIdx, err
	}

	i := minSampleIdx + rel
	if i > minSampleIdx {
		i--
	}

	groupEnd, groupLimit := s.groupBounds(i, lastEnd)
	d.ResetAt(s.sparseSymbols.tableOffset(i))
	res := i * symbolFactor
	found := false
	for d.Err() == nil && res < groupLimit {
		lastSymbol := yoloString(d.UnsafeUvarintBytes())
		if d.Err() != nil {
			break
		}
		remaining := groupLimit - 1 - res
		if d.Offset() > groupEnd-remaining || (remaining == 0 && d.Offset() != groupEnd) {
			return 0, i, streamencoding.ErrInvalidSize
		}
		if lastSymbol >= sym {
			found = lastSymbol == sym
			break
		}
		res++
	}
	if err := d.Err(); err != nil {
		return 0, i, err
	}
	if !found {
		return 0, i, fmt.Errorf("%w: %q", ErrSymbolNotFound, sym)
	}

	return uint32(res), i, nil
}

// SymbolsReader sequentially reads symbols from a TSDB block index.
type SymbolsReader interface {
	io.Closer

	// Read should return the string for the requested symbol.
	// Read should be called only with increasing symbols IDs;
	// this also means that it is not valid to call Read with the same symbol ID multiple times.
	Read(uint32) (string, error)
}

func (s *SymbolsTable) Reader() SymbolsReader {
	d := s.newDecbuf()
	var lastEnd int
	if d.Err() == nil {
		lastEnd = s.lastGroupEnd(d)
		if s.sparseSymbols.NumOffsets() > 0 {
			d.ResetAt(s.sparseSymbols.tableOffset(0))
		}
	}

	return &SymbolsTableReaderV2{
		d:             &d,
		sparseSymbols: s.sparseSymbols,
		lastGroupEnd:  lastEnd,
	}
}

var errReverseSymbolsReader = errors.New("trying to read symbol at earlier position")

type SymbolsTableReaderV2 struct {
	d *streamencoding.Decbuf
	// atSymbol is the index the symbol currently pointed by the Decbuf head
	atSymbol      uint32
	sparseSymbols SparseSymbols
	lastGroupEnd  int
}

func (r *SymbolsTableReaderV2) Close() error {
	return r.d.Close()
}

func (r *SymbolsTableReaderV2) Read(o uint32) (string, error) {
	d := r.d
	if err := d.Err(); err != nil {
		return "", err
	}

	if o < r.atSymbol {
		return "", fmt.Errorf("%w: at %d requesting %d", errReverseSymbolsReader, r.atSymbol, o)
	}
	if int(o) >= r.sparseSymbols.Count() {
		return "", fmt.Errorf("%w: %d", ErrSymbolNotFound, o)
	}

	if targetOffsetIdx, currentOffsetIdx := o/symbolFactor, r.atSymbol/symbolFactor; targetOffsetIdx > currentOffsetIdx {
		// Only ResetAt a bigger offset than the current one.
		// We don't want to ResetAt an offset we've gone past: that will reverse the file reader, and we will do unnecessary reads.
		d.ResetAt(r.sparseSymbols.tableOffset(int(targetOffsetIdx)))
		r.atSymbol = targetOffsetIdx * symbolFactor
	}
	// We've offset to the right group of symbolFactor symbols. Now skip until the requested symbol within that group.
	for i := o - r.atSymbol; i > 0; i-- {
		d.SkipUvarintBytes()
		r.atSymbol++
	}
	sym := d.UvarintStr()
	r.atSymbol++

	if err := d.Err(); err != nil {
		return "", err
	}

	groupIdx := int(o / symbolFactor)
	groupLimit := min((groupIdx+1)*symbolFactor, r.sparseSymbols.Count())
	groupEnd := r.lastGroupEnd
	if groupIdx+1 < r.sparseSymbols.NumOffsets() {
		groupEnd = r.sparseSymbols.tableOffset(groupIdx + 1)
	}
	remaining := groupLimit - 1 - int(o)
	if d.Offset() > groupEnd-remaining || (remaining == 0 && d.Offset() != groupEnd) {
		return "", streamencoding.ErrInvalidSize
	}

	return sym, nil
}

func yoloString(b []byte) string {
	return unsafe.String(unsafe.SliceData(b), len(b)) // nolint:gosec
}
