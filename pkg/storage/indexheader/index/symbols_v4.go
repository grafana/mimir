// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/grafana/mimir-prometheus/blob/f551bcd7d863f7926b90ba9a02340d2ae162d145/tsdb/index/symbol_directory.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Prometheus Authors.

package index

import (
	"bytes"
	"context"
	"errors"
	"hash/crc32"
	"math"

	"github.com/grafana/dskit/runutil"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
)

var (
	errInvalidSymbolInterval        = errors.New("invalid symbol sampling interval")
	errInvalidFirstSymbolOffset     = errors.New("invalid first symbol offset")
	errInvalidSymbolDirectoryLength = errors.New("invalid symbol directory length")
	errSymbolSampleOrdinalMismatch  = errors.New("symbol sample does not point to its ordinal")
	errUnsortedSymbols              = errors.New("unsorted symbols")
	errInvalidSymbolCount           = errors.New("invalid symbol count")
)

// IsV4SymbolsFormatError reports whether err indicates malformed or corrupted V4 symbol data,
// as opposed to context cancellation or an underlying I/O failure.
func IsV4SymbolsFormatError(err error) bool {
	return errors.Is(err, streamencoding.ErrInvalidSize) ||
		errors.Is(err, streamencoding.ErrInvalidChecksum) ||
		errors.Is(err, errInvalidSymbolInterval) ||
		errors.Is(err, errInvalidFirstSymbolOffset) ||
		errors.Is(err, errInvalidSymbolDirectoryLength) ||
		errors.Is(err, errSymbolSampleOrdinalMismatch) ||
		errors.Is(err, errUnsortedSymbols) ||
		errors.Is(err, errInvalidSymbolCount)
}

// SparseValuesFromV4SymbolsTable reads the checksummed directory ending at symbolsEnd.
// It verifies that the final group fills the payload. Offsets are relative to tableOffset.
// Set verifyAll for unvalidated input. It checks the payload CRC, strict symbol order and
// the ordinal of every sample in a single pass. Only an already validated local header can skip that walk.
func SparseValuesFromV4SymbolsTable(ctx context.Context, factory streamencoding.DecbufFactory, tableOffset, symbolsEnd int, verifyAll bool) (count int, offsets []int, err error) {
	if tableOffset < 0 || symbolsEnd < tableOffset || symbolsEnd-tableOffset < 28 {
		return 0, nil, streamencoding.ErrInvalidSize
	}
	var (
		symbols    streamencoding.Decbuf
		verifyCRC  func(context.Context) error
		payloadEnd int
	)
	if verifyAll {
		symbols, verifyCRC = streamencoding.NewDecbufAt64Hashing(ctx, factory, tableOffset, castagnoliTable)
		defer runutil.CloseWithErrCapture(&err, &symbols, "read V4 symbols")
		if symbols.Err() != nil {
			return 0, nil, symbols.Err()
		}
		payloadEnd = symbols.Offset() + symbols.Len()
	} else {
		symbols = streamencoding.NewDecbufAt64(ctx, factory, tableOffset, nil)
		defer runutil.CloseWithErrCapture(&err, &symbols, "read V4 symbols")
		if symbols.Err() != nil {
			return 0, nil, symbols.Err()
		}
		payloadEnd = symbols.Offset() + symbols.Len() - crc32.Size
	}
	// Reserve the symbol checksum and the minimum directory framing before adding offsets.
	if payloadEnd < 12 || payloadEnd > symbolsEnd-tableOffset-16 {
		return 0, nil, streamencoding.ErrInvalidSize
	}
	finalizeStructuralErr := func(structuralErr error) error {
		if verifyAll && !errors.Is(structuralErr, streamencoding.ErrInvalidChecksum) {
			if crcErr := verifyCRC(ctx); crcErr != nil {
				return crcErr
			}
		}
		return structuralErr
	}

	count = symbols.Be32int()
	if err := symbols.Err(); err != nil {
		if IsV4SymbolsFormatError(err) {
			return 0, nil, finalizeStructuralErr(err)
		}
		return 0, nil, err
	}
	if count < 0 || count > payloadEnd-12 {
		return 0, nil, finalizeStructuralErr(streamencoding.ErrInvalidSize)
	}

	directoryOffset := tableOffset + payloadEnd + crc32.Size
	header := factory.NewRawDecbuf(ctx)
	defer runutil.CloseWithErrCapture(&err, &header, "read V4 symbol directory framing")
	if header.Err() != nil {
		return 0, nil, header.Err()
	}
	if symbolsEnd > header.Len() {
		return 0, nil, finalizeStructuralErr(streamencoding.ErrInvalidSize)
	}
	header.ResetAt(directoryOffset)
	directorySize := uint64(header.Be32())
	if err := header.Err(); err != nil {
		if IsV4SymbolsFormatError(err) {
			return 0, nil, finalizeStructuralErr(err)
		}
		return 0, nil, err
	}
	if directorySize < 4 || directorySize > uint64(math.MaxInt-8) || directorySize+8 != uint64(symbolsEnd-directoryOffset) {
		return 0, nil, finalizeStructuralErr(streamencoding.ErrInvalidSize)
	}

	directory := factory.NewDecbufAtChecked(ctx, directoryOffset, castagnoliTable)
	defer runutil.CloseWithErrCapture(&err, &directory, "read V4 symbol directory")
	if err := directory.Err(); err != nil {
		if IsV4SymbolsFormatError(err) {
			return 0, nil, finalizeStructuralErr(err)
		}
		return 0, nil, err
	}
	if directory.Be32() != symbolFactor {
		if err := directory.Err(); err != nil && !IsV4SymbolsFormatError(err) {
			return 0, nil, err
		}
		return 0, nil, finalizeStructuralErr(errInvalidSymbolInterval)
	}
	samples := (uint64(count) + symbolFactor - 1) / symbolFactor
	if samples > uint64(directory.Len()-crc32.Size) {
		return 0, nil, finalizeStructuralErr(streamencoding.ErrInvalidSize)
	}
	offsets = make([]int, 0, int(samples))
	var offset uint64
	for i := range samples {
		delta := directory.Uvarint64()
		if err := directory.Err(); err != nil {
			if IsV4SymbolsFormatError(err) {
				return 0, nil, finalizeStructuralErr(err)
			}
			return 0, nil, err
		}
		if directory.Len() < crc32.Size || delta == 0 || offset >= uint64(payloadEnd) || delta >= uint64(payloadEnd)-offset {
			return 0, nil, finalizeStructuralErr(streamencoding.ErrInvalidSize)
		}
		offset += delta
		if i == 0 && offset != 12 {
			return 0, nil, finalizeStructuralErr(errInvalidFirstSymbolOffset)
		}
		offsets = append(offsets, int(offset))
	}
	if err := directory.Err(); err != nil {
		if IsV4SymbolsFormatError(err) {
			return 0, nil, finalizeStructuralErr(err)
		}
		return 0, nil, err
	}
	if directory.Len() != crc32.Size {
		return 0, nil, finalizeStructuralErr(errInvalidSymbolDirectoryLength)
	}
	// Count lives in the payload, outside the directory CRC. Check the final group even
	// on ordinary reloads: changing the count need not change the number of samples.
	first := 0
	if !verifyAll && count > 0 {
		first = (len(offsets) - 1) * symbolFactor
		symbols.ResetAt(offsets[len(offsets)-1])
		if err := symbols.Err(); err != nil {
			return 0, nil, err
		}
	}
	var previous []byte
	groupEnd := payloadEnd
	for ordinal := first; ordinal < count; ordinal++ {
		if ordinal%symbolFactor == 0 {
			if err := ctx.Err(); err != nil {
				return 0, nil, err
			}
			group := ordinal / symbolFactor
			if offsets[group] != symbols.Offset() {
				return 0, nil, finalizeStructuralErr(errSymbolSampleOrdinalMismatch)
			}
			groupEnd = payloadEnd
			if group+1 < len(offsets) {
				groupEnd = offsets[group+1]
			}
		}
		length := symbols.Uvarint64()
		if err := symbols.Err(); err != nil {
			if IsV4SymbolsFormatError(err) {
				return 0, nil, finalizeStructuralErr(err)
			}
			return 0, nil, err
		}
		off := symbols.Offset()
		if off > groupEnd || length > uint64(groupEnd-off) {
			return 0, nil, finalizeStructuralErr(streamencoding.ErrInvalidSize)
		}
		value := symbols.UnsafeBytes(int(length))
		if err := symbols.Err(); err != nil {
			if IsV4SymbolsFormatError(err) {
				return 0, nil, finalizeStructuralErr(err)
			}
			return 0, nil, err
		}
		if ordinal > first && bytes.Compare(value, previous) <= 0 {
			return 0, nil, finalizeStructuralErr(errUnsortedSymbols)
		}
		// The next read can reuse the buffer backing value.
		previous = append(previous[:0], value...)
	}
	if symbols.Offset() != payloadEnd {
		return 0, nil, finalizeStructuralErr(errInvalidSymbolCount)
	}
	if verifyAll {
		if err := verifyCRC(ctx); err != nil {
			return 0, nil, err
		}
	}
	return count, offsets, nil
}
