// SPDX-License-Identifier: AGPL-3.0-only

package encoding

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
)

// NewDecbufAt64 opens a section framed by an eight-byte payload length and a CRC32 checksum.
// Offsets in the returned buffer are relative to the beginning of the length field.
func NewDecbufAt64(ctx context.Context, factory DecbufFactory, offset int, table *crc32.Table) Decbuf {
	if offset < 0 {
		return Decbuf{E: ErrInvalidSize}
	}
	d, length, ok := openDecbufAt64Header(factory.NewRawDecbuf(ctx), offset)
	if !ok {
		return d
	}
	d.r = &sectionReader{BufReader: d.r, start: offset, size: int(length) + 12}
	if table != nil {
		d.CheckCrc32(table)
		d.ResetAt(8)
	}
	return d
}

func openDecbufAt64Header(d Decbuf, offset int) (Decbuf, uint64, bool) {
	if d.Err() != nil {
		return d, 0, false
	}
	d.ResetAt(offset)
	length := d.Be64()
	if d.Err() != nil {
		return d, 0, false
	}
	if length > uint64(math.MaxInt-12) || d.Len() < crc32.Size || length > uint64(d.Len()-crc32.Size) {
		d.E = ErrInvalidSize
		return d, 0, false
	}
	return d, length, true
}

// NewDecbufAt64Hashing opens a 64-bit length-framed section positioned at offset 8 and
// incrementally hashes every payload byte consumed. While hashing is active, Len and
// reads are clamped to the payload (excluding the trailing CRC32) so decoders cannot
// consume or hash checksum bytes. Call the returned verify function to drain any unread
// payload bytes (respecting ctx) and verify the trailing CRC32 checksum.
func NewDecbufAt64Hashing(ctx context.Context, factory DecbufFactory, offset int, table *crc32.Table) (Decbuf, func(context.Context) error) {
	if offset < 0 {
		return Decbuf{E: ErrInvalidSize}, nil
	}
	if table == nil {
		return Decbuf{E: errors.New("nil crc32 table")}, nil
	}
	var raw Decbuf
	if sf, ok := factory.(*FilePoolDecbufFactory); ok {
		raw = sf.newSequentialRawDecbuf(ctx)
	} else {
		raw = factory.NewRawDecbuf(ctx)
	}
	d, length, ok := openDecbufAt64Header(raw, offset)
	if !ok {
		return d, nil
	}
	fr, _ := d.r.(*FileReader)
	hr := &crcBufReader{
		BufReader:  d.r,
		fr:         fr,
		table:      table,
		start:      offset,
		size:       int(length) + 12,
		off:        8,
		payloadEnd: int(length) + 8,
		bufSize:    d.r.Size(),
		hashing:    true,
	}
	d.r = hr
	return d, hr.verifyCRC
}

type crcBufReader struct {
	BufReader
	fr         *FileReader
	table      *crc32.Table
	crc        uint32
	start      int
	size       int
	off        int
	payloadEnd int
	bufSize    int
	lastPeek   []byte
	hashing    bool
	verified   bool
	verifyErr  error
}

func (r *crcBufReader) Offset() int {
	return r.off
}

func (r *crcBufReader) Size() int {
	return r.bufSize
}

func (r *crcBufReader) Len() int {
	if !r.hashing {
		return max(0, r.size-r.off)
	}
	return max(0, r.payloadEnd-r.off)
}

func (r *crcBufReader) Buffered() int {
	if r.fr != nil {
		return min(r.fr.buf.Buffered(), r.Len())
	}
	return min(r.BufReader.Buffered(), r.Len())
}

func (r *crcBufReader) Reset() error {
	return r.ResetAt(0)
}

func (r *crcBufReader) ResetAt(off int) error {
	if r.hashing {
		if off == r.off {
			return nil
		}
		return errors.New("cannot reset hashing buffer reader")
	}
	if off < 0 || off > r.size {
		return ErrInvalidSize
	}
	r.lastPeek = nil
	if err := r.BufReader.ResetAt(r.start + off); err != nil {
		return err
	}
	r.off = off
	return nil
}

func (r *crcBufReader) Peek(n int) ([]byte, error) {
	if n < 0 {
		return nil, ErrInvalidSize
	}
	want := min(n, r.Len())
	if r.fr != nil {
		b, err := r.fr.buf.Peek(want)
		if err != nil && !errors.Is(err, io.EOF) {
			r.lastPeek = nil
			return nil, err
		}
		if len(b) == 0 {
			r.lastPeek = nil
			return nil, nil
		}
		r.lastPeek = b
		return b, nil
	}
	b, err := r.BufReader.Peek(want)
	if err != nil {
		r.lastPeek = nil
		return nil, err
	}
	r.lastPeek = b
	return b, nil
}

func (r *crcBufReader) skipUnderlying(n int) error {
	if r.fr != nil {
		skipped, err := r.fr.buf.Discard(n)
		r.fr.off += skipped
		r.off += skipped
		return err
	}
	err := r.BufReader.Skip(n)
	r.off = r.BufReader.Offset() - r.start
	return err
}

func (r *crcBufReader) Skip(n int) error {
	if n < 0 || n > r.Len() {
		return ErrInvalidSize
	}
	if !r.hashing {
		r.lastPeek = nil
		return r.skipUnderlying(n)
	}
	if n == 0 {
		r.lastPeek = nil
		return nil
	}
	if n <= len(r.lastPeek) {
		r.crc = crc32.Update(r.crc, r.table, r.lastPeek[:n])
		r.lastPeek = nil
		return r.skipUnderlying(n)
	}
	r.lastPeek = nil
	var scratch [4096]byte
	for remaining := n; remaining > 0; {
		chunk := min(remaining, len(scratch))
		if err := r.BufReader.ReadInto(scratch[:chunk]); err != nil {
			r.off = r.BufReader.Offset() - r.start
			return err
		}
		r.off += chunk
		r.crc = crc32.Update(r.crc, r.table, scratch[:chunk])
		remaining -= chunk
	}
	return nil
}

func (r *crcBufReader) Read(n int) ([]byte, error) {
	r.lastPeek = nil
	if n < 0 || n > r.Len() {
		if !r.hashing {
			_ = r.skipUnderlying(r.Len())
		}
		return nil, ErrInvalidSize
	}
	b, err := r.BufReader.Read(n)
	r.off = r.BufReader.Offset() - r.start
	if err == nil && r.hashing {
		r.crc = crc32.Update(r.crc, r.table, b)
	}
	return b, err
}

func (r *crcBufReader) ReadInto(dst []byte) error {
	r.lastPeek = nil
	if len(dst) > r.Len() {
		if !r.hashing {
			_ = r.skipUnderlying(r.Len())
		}
		return ErrInvalidSize
	}
	err := r.BufReader.ReadInto(dst)
	r.off = r.BufReader.Offset() - r.start
	if err == nil && r.hashing {
		r.crc = crc32.Update(r.crc, r.table, dst)
	}
	return err
}

func (r *crcBufReader) verifyCRC(ctx context.Context) error {
	if r.verified {
		return r.verifyErr
	}
	r.lastPeek = nil
	remaining := r.payloadEnd - r.off
	if remaining < 0 {
		r.hashing = false
		r.verified = true
		r.verifyErr = ErrInvalidSize
		return r.verifyErr
	}
	if remaining > 0 {
		buf := make([]byte, min(remaining, 32*1024))
		for remaining > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			chunk := min(remaining, len(buf))
			if err := r.BufReader.ReadInto(buf[:chunk]); err != nil {
				r.off = r.BufReader.Offset() - r.start
				r.hashing = false
				r.verified = true
				r.verifyErr = err
				return err
			}
			r.off += chunk
			r.crc = crc32.Update(r.crc, r.table, buf[:chunk])
			remaining -= chunk
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r.hashing = false
	var sum [crc32.Size]byte
	if err := r.BufReader.ReadInto(sum[:]); err != nil {
		r.off = r.BufReader.Offset() - r.start
		r.verified = true
		r.verifyErr = err
		return err
	}
	r.off += crc32.Size
	r.verified = true
	if r.crc != binary.BigEndian.Uint32(sum[:]) {
		r.verifyErr = ErrInvalidChecksum
	}
	return r.verifyErr
}

type sectionReader struct {
	BufReader
	start, size int
}

func (r *sectionReader) Offset() int   { return r.BufReader.Offset() - r.start }
func (r *sectionReader) Len() int      { return r.size - r.Offset() }
func (r *sectionReader) Buffered() int { return min(r.BufReader.Buffered(), r.Len()) }
func (r *sectionReader) Reset() error  { return r.ResetAt(0) }
func (r *sectionReader) ResetAt(off int) error {
	if off < 0 || off > r.size {
		return ErrInvalidSize
	}
	return r.BufReader.ResetAt(r.start + off)
}
func (r *sectionReader) Skip(n int) error {
	if n < 0 || n > r.Len() {
		return ErrInvalidSize
	}
	return r.BufReader.Skip(n)
}
func (r *sectionReader) Peek(n int) ([]byte, error) {
	if n < 0 {
		return nil, ErrInvalidSize
	}
	return r.BufReader.Peek(min(n, r.Len()))
}
func (r *sectionReader) Read(n int) ([]byte, error) {
	if n < 0 || n > r.Len() {
		_ = r.BufReader.Skip(r.Len())
		return nil, ErrInvalidSize
	}
	return r.BufReader.Read(n)
}
func (r *sectionReader) ReadInto(dst []byte) error {
	if len(dst) > r.Len() {
		_ = r.BufReader.Skip(r.Len())
		return ErrInvalidSize
	}
	return r.BufReader.ReadInto(dst)
}
