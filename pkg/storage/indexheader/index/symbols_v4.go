// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/grafana/mimir-prometheus/blob/f551bcd7d863f7926b90ba9a02340d2ae162d145/tsdb/index/symbol_directory.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Prometheus Authors.

package index

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"slices"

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

// ValidateV4Symbols validates a V4 symbols section and its embedded directory
// in a single streaming pass over size bytes read from r.
// It checks the payload CRC, strict symbol order, every sample ordinal, and the directory CRC.
func ValidateV4Symbols(ctx context.Context, r io.Reader, size int64) (int, []int, error) {
	if size < 28 {
		return 0, nil, streamencoding.ErrInvalidSize
	}
	var hdr [8]byte
	if err := readFull(r, hdr[:8]); err != nil {
		return 0, nil, err
	}
	payloadLen := binary.BigEndian.Uint64(hdr[:8])
	if payloadLen < 4 || payloadLen > uint64(math.MaxInt-24) || payloadLen+24 > uint64(size) {
		return 0, nil, streamencoding.ErrInvalidSize
	}
	payloadEnd := int(8 + payloadLen)

	payloadHash := crc32.New(castagnoliTable)
	payloadR := bufio.NewReaderSize(io.TeeReader(io.LimitReader(r, int64(payloadLen)), payloadHash), 32*1024)

	if err := readFull(payloadR, hdr[:4]); err != nil {
		return 0, nil, err
	}
	rawCount := binary.BigEndian.Uint32(hdr[:4])
	if uint64(rawCount) > payloadLen-4 {
		return 0, nil, streamencoding.ErrInvalidSize
	}
	count := int(rawCount)
	samples := (uint64(count) + symbolFactor - 1) / symbolFactor
	offsets := make([]int, 0, min(samples, 1024))

	pos := 12
	var prev, cur []byte
	for ordinal := range count {
		if ordinal%symbolFactor == 0 {
			if err := ctx.Err(); err != nil {
				return 0, nil, err
			}
			offsets = append(offsets, pos)
		}
		symLen, n, err := readUvarint(payloadR)
		if err != nil {
			return 0, nil, err
		}
		pos += n
		if pos > payloadEnd || symLen > uint64(payloadEnd-pos) {
			return 0, nil, streamencoding.ErrInvalidSize
		}
		cur, err = readSymbolBytes(payloadR, cur, int(symLen))
		if err != nil {
			return 0, nil, err
		}
		pos += int(symLen)
		if ordinal > 0 && bytes.Compare(cur, prev) <= 0 {
			return 0, nil, errUnsortedSymbols
		}
		prev, cur = cur, prev
		if cap(cur) > maxReusableSymbolCap {
			cur = nil
		}
	}
	if pos != payloadEnd {
		return 0, nil, errInvalidSymbolCount
	}
	if _, err := payloadR.Read(nil); err != nil && err != io.EOF {
		return 0, nil, err
	}

	if err := readFull(r, hdr[:4]); err != nil {
		return 0, nil, err
	}
	if payloadHash.Sum32() != binary.BigEndian.Uint32(hdr[:4]) {
		return 0, nil, streamencoding.ErrInvalidChecksum
	}

	if err := readFull(r, hdr[:4]); err != nil {
		return 0, nil, err
	}
	dirSize := uint64(binary.BigEndian.Uint32(hdr[:4]))
	if dirSize < 4 || dirSize > uint64(math.MaxInt-8) || uint64(payloadEnd)+12+dirSize != uint64(size) {
		return 0, nil, streamencoding.ErrInvalidSize
	}

	dirHash := crc32.New(castagnoliTable)
	dirR := bufio.NewReaderSize(io.TeeReader(io.LimitReader(r, int64(dirSize)), dirHash), min(int(dirSize), 32*1024))

	var dirErr error
	dirPos := uint64(0)
	if err := readFull(dirR, hdr[:4]); err != nil {
		return 0, nil, err
	}
	dirPos += 4
	if binary.BigEndian.Uint32(hdr[:4]) != symbolFactor {
		dirErr = errInvalidSymbolInterval
	}
	var offset uint64
	for i := 0; dirErr == nil && i < len(offsets); i++ {
		delta, n, err := readUvarint(dirR)
		if err != nil {
			if errors.Is(err, streamencoding.ErrInvalidSize) {
				dirErr = streamencoding.ErrInvalidSize
				break
			}
			return 0, nil, err
		}
		dirPos += uint64(n)
		if delta == 0 || offset >= uint64(payloadEnd) || delta >= uint64(payloadEnd)-offset {
			dirErr = streamencoding.ErrInvalidSize
			break
		}
		offset += delta
		if i == 0 && offset != 12 {
			dirErr = errInvalidFirstSymbolOffset
			break
		}
		if offset != uint64(offsets[i]) {
			dirErr = errSymbolSampleOrdinalMismatch
			break
		}
	}
	if dirErr == nil && dirPos != dirSize {
		dirErr = errInvalidSymbolDirectoryLength
	}
	if dirErr != nil {
		// Drain the remaining directory bytes so CRC corruption takes precedence over
		// structural errors caused by corrupted directory bytes. Hide WriteTo so
		// io.Copy reads through dirR.Read and surfaces any buffered read error.
		if _, err := io.Copy(io.Discard, struct{ io.Reader }{dirR}); err != nil {
			return 0, nil, err
		}
	}
	if _, err := dirR.Read(nil); err != nil && err != io.EOF {
		return 0, nil, err
	}
	if err := readFull(r, hdr[:4]); err != nil {
		return 0, nil, err
	}
	if dirHash.Sum32() != binary.BigEndian.Uint32(hdr[:4]) {
		return 0, nil, streamencoding.ErrInvalidChecksum
	}
	if dirErr != nil {
		return 0, nil, dirErr
	}
	return count, offsets, nil
}

const (
	maxReusableSymbolCap     = 64 * 1024
	maxConsecutiveEmptyReads = 100
)

func readSymbolBytes(r io.Reader, buf []byte, symLen int) ([]byte, error) {
	if symLen <= maxReusableSymbolCap {
		buf = slices.Grow(buf[:0], symLen)[:symLen]
		if err := readFull(r, buf); err != nil {
			return buf, err
		}
		return buf, nil
	}
	// Grow incrementally for large symbols so a corrupt length on a truncated stream
	// cannot force an upfront allocation larger than the bytes actually available.
	buf = buf[:0]
	remaining := symLen
	for remaining > 0 {
		step := min(remaining, maxReusableSymbolCap)
		start := len(buf)
		buf = slices.Grow(buf, step)[:start+step]
		if err := readFull(r, buf[start:start+step]); err != nil {
			return nil, err
		}
		remaining -= step
	}
	return buf, nil
}

// readFull fills dst from r, mapping only bare io.EOF to ErrInvalidSize so
// underlying I/O errors (including bare io.ErrUnexpectedEOF from dropped HTTP streams)
// are preserved untouched.
func readFull(r io.Reader, dst []byte) error {
	emptyReads := 0
	for len(dst) > 0 {
		n, err := r.Read(dst)
		dst = dst[n:]
		if err != nil {
			if len(dst) == 0 && err == io.EOF {
				return nil
			}
			if err == io.EOF {
				return streamencoding.ErrInvalidSize
			}
			return err
		}
		if n == 0 {
			emptyReads++
			if emptyReads >= maxConsecutiveEmptyReads {
				return io.ErrNoProgress
			}
			continue
		}
		emptyReads = 0
	}
	return nil
}

func readUvarint(br *bufio.Reader) (uint64, int, error) {
	var x uint64
	var s uint
	for i := range binary.MaxVarintLen64 {
		b, err := br.ReadByte()
		if err != nil {
			if err == io.EOF {
				return 0, i, streamencoding.ErrInvalidSize
			}
			return 0, i, err
		}
		if b < 0x80 {
			if i == binary.MaxVarintLen64-1 && b > 1 {
				return 0, i + 1, streamencoding.ErrInvalidSize
			}
			return x | uint64(b)<<s, i + 1, nil
		}
		x |= uint64(b&0x7f) << s
		s += 7
	}
	return 0, binary.MaxVarintLen64, streamencoding.ErrInvalidSize
}

type decbufReader struct {
	ctx       context.Context
	d         *streamencoding.Decbuf
	remaining int
}

func (r *decbufReader) Read(p []byte) (int, error) {
	if r.remaining == 0 {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n := min(len(p), r.remaining)
	r.d.ReadInto(p[:n])
	if err := r.d.Err(); err != nil {
		return 0, err
	}
	r.remaining -= n
	return n, nil
}

// SparseValuesFromV4SymbolsTable reads the checksummed directory ending at symbolsEnd.
// It verifies that the final group fills the payload. Offsets are relative to tableOffset.
// Set verifyAll for unvalidated input. It checks the payload CRC, strict symbol order and
// the ordinal of every sample in a single pass. Only an already validated local header can skip that walk.
func SparseValuesFromV4SymbolsTable(ctx context.Context, factory streamencoding.DecbufFactory, tableOffset, symbolsEnd int, verifyAll bool) (count int, offsets []int, err error) {
	if tableOffset < 0 || symbolsEnd < tableOffset || symbolsEnd-tableOffset < 28 {
		return 0, nil, streamencoding.ErrInvalidSize
	}
	if verifyAll {
		return validateV4SymbolsTable(ctx, factory, tableOffset, symbolsEnd)
	}

	symbols := streamencoding.NewDecbufAt64(ctx, factory, tableOffset, nil)
	defer runutil.CloseWithErrCapture(&err, &symbols, "read V4 symbols")
	if symbols.Err() != nil {
		return 0, nil, symbols.Err()
	}
	payloadEnd := symbols.Offset() + symbols.Len() - crc32.Size
	// Reserve the symbol checksum and the minimum directory framing before adding offsets.
	if payloadEnd < 12 || payloadEnd > symbolsEnd-tableOffset-16 {
		return 0, nil, streamencoding.ErrInvalidSize
	}

	count = symbols.Be32int()
	if err := symbols.Err(); err != nil {
		return 0, nil, err
	}
	if count < 0 || count > payloadEnd-12 {
		return 0, nil, streamencoding.ErrInvalidSize
	}

	directoryOffset := tableOffset + payloadEnd + crc32.Size
	header := factory.NewRawDecbuf(ctx)
	defer runutil.CloseWithErrCapture(&err, &header, "read V4 symbol directory framing")
	if header.Err() != nil {
		return 0, nil, header.Err()
	}
	if symbolsEnd > header.Len() {
		return 0, nil, streamencoding.ErrInvalidSize
	}
	header.ResetAt(directoryOffset)
	directorySize := uint64(header.Be32())
	if err := header.Err(); err != nil {
		return 0, nil, err
	}
	if directorySize < 4 || directorySize > uint64(math.MaxInt-8) || directorySize+8 != uint64(symbolsEnd-directoryOffset) {
		return 0, nil, streamencoding.ErrInvalidSize
	}

	directory := factory.NewDecbufAtChecked(ctx, directoryOffset, castagnoliTable)
	defer runutil.CloseWithErrCapture(&err, &directory, "read V4 symbol directory")
	if err := directory.Err(); err != nil {
		return 0, nil, err
	}
	if directory.Be32() != symbolFactor {
		if err := directory.Err(); err != nil {
			return 0, nil, err
		}
		return 0, nil, errInvalidSymbolInterval
	}
	samples := (uint64(count) + symbolFactor - 1) / symbolFactor
	if samples > uint64(directory.Len()-crc32.Size) {
		return 0, nil, streamencoding.ErrInvalidSize
	}
	offsets = make([]int, 0, int(samples))
	var offset uint64
	for i := range samples {
		delta := directory.Uvarint64()
		if err := directory.Err(); err != nil {
			return 0, nil, err
		}
		if directory.Len() < crc32.Size || delta == 0 || offset >= uint64(payloadEnd) || delta >= uint64(payloadEnd)-offset {
			return 0, nil, streamencoding.ErrInvalidSize
		}
		offset += delta
		if i == 0 && offset != 12 {
			return 0, nil, errInvalidFirstSymbolOffset
		}
		offsets = append(offsets, int(offset))
	}
	if err := directory.Err(); err != nil {
		return 0, nil, err
	}
	if directory.Len() != crc32.Size {
		return 0, nil, errInvalidSymbolDirectoryLength
	}
	if count == 0 {
		if payloadEnd != 12 {
			return 0, nil, errInvalidSymbolCount
		}
		return count, offsets, nil
	}

	// Count lives in the payload, outside the directory CRC. Check the final group even
	// on ordinary reloads: changing the count need not change the number of samples.
	first := (len(offsets) - 1) * symbolFactor
	symbols.ResetAt(offsets[len(offsets)-1])
	if err := symbols.Err(); err != nil {
		return 0, nil, err
	}
	var previous []byte
	for ordinal := first; ordinal < count; ordinal++ {
		length := symbols.Uvarint64()
		if err := symbols.Err(); err != nil {
			return 0, nil, err
		}
		off := symbols.Offset()
		if off > payloadEnd || length > uint64(payloadEnd-off) {
			return 0, nil, streamencoding.ErrInvalidSize
		}
		var value []byte
		if length <= maxReusableSymbolCap {
			value = symbols.Bytes(int(length))
			if err := symbols.Err(); err != nil {
				return 0, nil, err
			}
		} else {
			value, err = readSymbolBytes(&decbufReader{ctx: ctx, d: &symbols, remaining: int(length)}, nil, int(length))
			if err != nil {
				return 0, nil, err
			}
		}
		if ordinal > first && bytes.Compare(value, previous) <= 0 {
			return 0, nil, errUnsortedSymbols
		}
		previous = value
	}
	if symbols.Offset() != payloadEnd {
		return 0, nil, errInvalidSymbolCount
	}
	return count, offsets, nil
}

func validateV4SymbolsTable(ctx context.Context, factory streamencoding.DecbufFactory, tableOffset, symbolsEnd int) (count int, offsets []int, err error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	raw := factory.NewRawDecbuf(ctx)
	defer runutil.CloseWithErrCapture(&err, &raw, "validate V4 symbols")
	if err := raw.Err(); err != nil {
		return 0, nil, err
	}
	if symbolsEnd > raw.Len() {
		return 0, nil, streamencoding.ErrInvalidSize
	}
	if tableOffset > 0 {
		raw.ResetAt(tableOffset)
		if err := raw.Err(); err != nil {
			return 0, nil, err
		}
	}
	size := symbolsEnd - tableOffset
	return ValidateV4Symbols(ctx, &decbufReader{ctx: ctx, d: &raw, remaining: size}, int64(size))
}
