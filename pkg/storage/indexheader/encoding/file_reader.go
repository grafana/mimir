// SPDX-License-Identifier: AGPL-3.0-only

package encoding

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/grafana/mimir/pkg/util/filepool"
)

// readerBufferSize is the size of the buffer used for reading index-header files. This
// value is arbitrary and will likely change in the future based on profiling results.
const (
	readerBufferSize           = 4096
	sequentialReaderBufferSize = 64 * 1024
)

type FileReader struct {
	file   *os.File
	closer filepool.FilePoolCloser
	buf    *bufio.Reader
	pool   *sync.Pool
	base   int
	length int
	off    int
}

var (
	bufferPool = sync.Pool{
		New: func() any {
			return bufio.NewReaderSize(nil, readerBufferSize)
		},
	}
	sequentialBufferPool = sync.Pool{
		New: func() any {
			return bufio.NewReaderSize(nil, sequentialReaderBufferSize)
		},
	}
)

// NewFileReader creates a new FileReader for the segment of file beginning at base bytes,
// extending length bytes, and closing the handle with closer.
func NewFileReader(file *os.File, base, length int, closer filepool.FilePoolCloser) (*FileReader, error) {
	return newFileReaderWithPool(file, base, length, closer, &bufferPool)
}

func newSequentialFileReader(file *os.File, base, length int, closer filepool.FilePoolCloser) (*FileReader, error) {
	return newFileReaderWithPool(file, base, length, closer, &sequentialBufferPool)
}

func newFileReaderWithPool(file *os.File, base, length int, closer filepool.FilePoolCloser, pool *sync.Pool) (*FileReader, error) {
	f := &FileReader{
		file:   file,
		closer: closer,
		buf:    pool.Get().(*bufio.Reader),
		pool:   pool,
		base:   base,
		length: length,
	}

	err := f.Reset()
	if err != nil {
		pool.Put(f.buf)
		return nil, err
	}

	return f, nil
}

func (f *FileReader) Reset() error {
	return f.ResetAt(0)
}

func (f *FileReader) ResetAt(off int) error {
	if off > f.length {
		return ErrInvalidSize
	}

	_, err := f.file.Seek(int64(f.base+off), io.SeekStart)
	if err != nil {
		return err
	}

	f.buf.Reset(f.file)
	f.off = off

	return nil
}

func (f *FileReader) Skip(l int) error {
	if l > f.Len() {
		return ErrInvalidSize
	}

	n, err := f.buf.Discard(l)
	if n > 0 {
		f.off += n
	}

	return err
}

func (f *FileReader) Peek(n int) ([]byte, error) {
	b, err := f.buf.Peek(n)
	// bufio.Reader still returns what it Read when it hits EOF and callers
	// expect to be able to peek past the end of a file.
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}

	if len(b) > 0 {
		return b, nil
	}

	return nil, nil
}

func (f *FileReader) Read(n int) ([]byte, error) {
	b := make([]byte, n)

	err := f.ReadInto(b)
	if err != nil {
		return nil, err
	}

	return b, nil
}

func (f *FileReader) ReadInto(dst []byte) error {
	r, err := io.ReadFull(f.buf, dst)
	if r > 0 {
		f.off += r
	}

	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w reading %d bytes: %s", ErrInvalidSize, len(dst), err)
	} else if err != nil {
		return err
	}

	return nil
}

func (f *FileReader) Offset() int {
	return f.off
}

func (f *FileReader) Len() int {
	return f.length - f.off
}

func (f *FileReader) Size() int {
	return f.buf.Size()
}

func (f *FileReader) Buffered() int {
	return f.buf.Buffered()
}

// Close cleans up the underlying resources used by this FileReader.
func (f *FileReader) Close() error {
	// No need to clean up buffer, we reset when we retrieve it from the pool.
	f.pool.Put(f.buf)
	// File handles are pooled, so we don't actually close the handle here, just return it.
	return f.closer.Put(f.file)
}
