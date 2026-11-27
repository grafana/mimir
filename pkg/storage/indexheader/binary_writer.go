// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/thanos-io/thanos/blob/main/pkg/block/indexheader/binary_reader.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Thanos Authors.

package indexheader

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/runutil"
	"github.com/oklog/ulid/v2"
	"github.com/pkg/errors"
	"github.com/prometheus/prometheus/tsdb/encoding"
	"github.com/prometheus/prometheus/tsdb/fileutil"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/thanos-io/objstore"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
	streamindex "github.com/grafana/mimir/pkg/storage/indexheader/index"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
	"github.com/grafana/mimir/pkg/storage/tsdb/bucketcache"
	"github.com/grafana/mimir/pkg/util/filepool"
)

const (
	// BinaryFormatV1 represents first version of index-header file.
	// It contains copies of the symbols table and the postings offsets table of the TSDB index.
	// The store-gateway reads both tables from the index-header on local disk.
	BinaryFormatV1 = 1

	// BinaryFormatV2 represents the second version of the index-header file,
	// which contains only the symbols table.
	// The store-gateway reads the symbols table from the index-header on local disk,
	// and reads the postings offsets table from the TSDB index in object storage.
	BinaryFormatV2 = 2

	indexTOCLen  = 6*8 + crc32.Size
	BinaryTOCLen = 2*8 + crc32.Size // 16 (2 x uint64) + 4 (CRC32)
	// HeaderLen represents number of bytes reserved of index header for header.
	// At present, it is:
	// - 4 bytes for MagicIndex
	// - 1 byte for index header version
	// - 1 byte for TSDB index version
	// - 8 bytes for an offset in the TSDB index after the last posting list.
	HeaderLen = 4 + 1 + 1 + 8

	// MagicIndex are 4 bytes at the head of an index-header file.
	MagicIndex = 0xBAAAD792
)

// The table gets initialized with sync.Once but may still cause a race
// with any other use of the crc32 package anywhere. Thus we initialize it
// before.
var castagnoliTable *crc32.Table

func init() {
	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)
}

// newCRC32 initializes a CRC32 hash with a preconfigured polynomial, so the
// polynomial may be easily changed in one location at a later time, if necessary.
func newCRC32() hash.Hash32 {
	return crc32.New(castagnoliTable)
}

// BinaryTOC is a table of content for index-header file.
type BinaryTOC struct {
	// Symbols holds start to the same symbols section as index related to this index header.
	Symbols uint64
	// PostingsOffsetTable holds start to the same Postings Offset Table section as index related to this index header.
	PostingsOffsetTable uint64
}

// WriteBinary builds an index-header file of the given format version from the pieces of the index in object storage.
func WriteBinary(ctx context.Context, bkt objstore.BucketReader, id ulid.ULID, blockDir string, version int) error {
	ir, indexVersion, err := newChunkedIndexReader(ctx, bkt, id, version)
	if err != nil {
		return errors.Wrap(err, "new index reader")
	}

	var copyPostingsOffsets sectionCopyFunc
	if version != BinaryFormatV2 {
		copyPostingsOffsets = ir.CopyPostingsOffsets
	}

	// Buffer for copying and encbuffers.
	// This also will control the size of the file writer buffer.
	buf := make([]byte, 32*1024)

	return writeIndexHeaderFile(ctx, blockDir, version, indexVersion, ir.toc.LabelIndicesTable, buf, ir.CopySymbols, copyPostingsOffsets)
}

// sectionCopyFunc copies a section of an index-header (Symbols or Postings Offsets) into w,
// from whatever underlying source (bucket or file on disk) the caller has bound it to.
type sectionCopyFunc func(w io.Writer, buf []byte) error

var errLocalHeaderInvalid = errors.New("invalid local index-header")

// copyExactContext copies exactly n bytes from src to dst using buf, checking ctx.Err()
// between chunks. Source read failures (including early EOF) are returned as readErr;
// destination write failures are returned as writeErr.
func copyExactContext(ctx context.Context, dst io.Writer, src io.Reader, n int64, buf []byte) (readErr, writeErr error) {
	if n < 0 {
		return streamencoding.ErrInvalidSize, nil
	}
	remaining := n
	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			return err, nil
		}
		chunk := buf
		if int64(len(chunk)) > remaining {
			chunk = buf[:remaining]
		}
		nr, rerr := src.Read(chunk)
		if nr > 0 {
			nw, werr := dst.Write(chunk[:nr])
			if werr != nil {
				return nil, werr
			}
			if nw != nr {
				return nil, io.ErrShortWrite
			}
			remaining -= int64(nr)
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				if remaining == 0 {
					return nil, nil
				}
				return io.ErrUnexpectedEOF, nil
			}
			return rerr, nil
		}
		if nr == 0 {
			return io.ErrNoProgress, nil
		}
	}
	return nil, nil
}

// writeIndexHeaderFile writes an index-header of the given version to a temp file in blockDir,
// then atomically renames it into place.
// copySymbols and copyPostingsOffsets supply the content of their respective sections;
// For BinaryFormatV2, copyPostingsOffsets is nil because postings offsets will be read from the bucket.
func writeIndexHeaderFile(
	ctx context.Context,
	blockDir string,
	version int,
	indexVersion int,
	postingsListEnd uint64,
	buf []byte,
	copySymbols sectionCopyFunc,
	copyPostingsOffsets sectionCopyFunc,
) error {
	filename := indexHeaderPath(blockDir, version)
	return publishIndexHeader(filename, func(f *os.File) error {
		bw := &binaryWriter{
			f:     newFileWriter(f, len(buf)),
			buf:   encoding.Encbuf{B: buf[:0]},
			crc32: newCRC32(),
		}
		bw.buf.PutBE32(MagicIndex)
		bw.buf.PutByte(byte(version))
		if err := bw.f.Write(bw.buf.Get()); err != nil {
			return err
		}
		if err := bw.AddIndexMeta(indexVersion, postingsListEnd); err != nil {
			return errors.Wrap(err, "add index meta")
		}
		if err := copySymbols(bw.SymbolsWriter(), buf); err != nil {
			return err
		}
		if indexVersion == index.FormatV4 {
			// Validate symbols on the private copy before downloading V1 postings offsets.
			if err := bw.f.Flush(); err != nil {
				return fmt.Errorf("flush: %w", err)
			}
			if err := validateV4SymbolsRange(ctx, f.Name(), bw.toc.Symbols, bw.f.Pos()); err != nil {
				return fmt.Errorf("validate V4 index-header symbols: %w", err)
			}
		}
		if copyPostingsOffsets != nil {
			if err := copyPostingsOffsets(bw.PostingOffsetsWriter(), buf); err != nil {
				return err
			}
		}
		if err := bw.WriteTOC(); err != nil {
			return errors.Wrap(err, "write index header TOC")
		}
		if err := bw.f.Flush(); err != nil {
			return fmt.Errorf("flush: %w", err)
		}
		return nil
	})
}

// Validate and publish the same private copy that will be installed by rename. Concurrent
// builders cannot overwrite each other's inputs or publish an unvalidated header.
func publishIndexHeader(filename string, write func(*os.File) error) error {
	f, err := os.CreateTemp(filepath.Dir(filename), filepath.Base(filename)+"-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())

	if err := func() (err error) {
		defer runutil.CloseWithErrCapture(&err, f, "close index-header")
		if err := write(f); err != nil {
			return err
		}
		if err := f.Sync(); err != nil {
			return fmt.Errorf("sync: %w", err)
		}
		return nil
	}(); err != nil {
		return err
	}
	if err := fileutil.Rename(f.Name(), filename); err != nil {
		return fmt.Errorf("rename index header into place: %w", err)
	}
	return nil
}

var validationFilePoolMetrics = filepool.NewFilePoolMetrics(nil)

func validateV4SymbolsRange(ctx context.Context, path string, symbolsStart, symbolsEnd uint64) (err error) {
	if symbolsStart > math.MaxInt || symbolsEnd > math.MaxInt {
		return streamencoding.ErrInvalidSize
	}
	factory := streamencoding.NewFilePoolDecbufFactory(path, 0, validationFilePoolMetrics)
	defer runutil.CloseWithErrCapture(&err, factory, "close index-header validation reader")
	_, _, err = streamindex.SparseValuesFromV4SymbolsTable(ctx, factory, int(symbolsStart), int(symbolsEnd), true)
	return err
}

// buildRequiredIndexHeader builds an index-header of requiredVersion at localBlockDir.
// When requiredVersion is BinaryFormatV2, it prefers copying the Symbols section locally from an existing,
// valid BinaryFormatV1 header in headers over re-reading the bucket.
// It falls back to WriteBinary from the bucket if no usable V1 header is found, or if the V1 header is invalid.
func buildRequiredIndexHeader(
	ctx context.Context,
	bkt objstore.BucketReader,
	id ulid.ULID,
	localBlockDir string,
	requiredVersion int,
	headers []OnDiskIndexHeader,
	l log.Logger,
) error {
	if requiredVersion == BinaryFormatV2 {
		for _, h := range headers {
			if h.Version != BinaryFormatV1 {
				continue
			}
			err := buildV2FromV1File(ctx, h.Path, localBlockDir, l)
			if err == nil {
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !errors.Is(err, errLocalHeaderInvalid) {
				return err
			}
			level.Warn(l).Log("msg", "local v1 index-header unusable for v2 conversion; falling back to bucket", "path", h.Path, "err", err)
			break
		}
	}

	return WriteBinary(ctx, bkt, id, localBlockDir, requiredVersion)
}

// buildV2FromV1File opens a BinaryFormatV1 index-header once, validates its TOC on that handle,
// and copies its Symbols section to build a BinaryFormatV2 index-header.
func buildV2FromV1File(ctx context.Context, v1Path, blockDir string, l log.Logger) (err error) {
	v1File, err := os.Open(v1Path)
	if err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("%w: open v1 index-header: %w", errLocalHeaderInvalid, err)
		}
		return fmt.Errorf("open v1 index-header: %w", err)
	}
	defer runutil.CloseWithErrCapture(&err, v1File, "close v1 index-header %s", v1Path)

	stat, err := v1File.Stat()
	if err != nil {
		return fmt.Errorf("stat v1 index-header: %w", err)
	}
	fileSize := stat.Size()
	if fileSize < HeaderLen+BinaryTOCLen {
		return fmt.Errorf("%w: %w", errLocalHeaderInvalid, streamencoding.ErrInvalidSize)
	}

	v1TOC, version, err := tocFromIndexHeaderFile(v1File, fileSize, castagnoliTable, l)
	if err != nil {
		if isIndexHeaderFormatError(err) {
			return fmt.Errorf("%w: %w", errLocalHeaderInvalid, err)
		}
		return err
	}
	if version != BinaryFormatV1 {
		return fmt.Errorf("%w: unexpected v1 index-header version %d", errLocalHeaderInvalid, version)
	}

	symbolsEnd := v1TOC.PostingsOffsetTable
	if v1TOC.IndexVersion == index.FormatV4 {
		symbolsEnd = v1TOC.SymbolsEnd
	}
	if v1TOC.Symbols < HeaderLen || symbolsEnd < v1TOC.Symbols || symbolsEnd > uint64(fileSize-BinaryTOCLen) {
		return fmt.Errorf("%w: %w", errLocalHeaderInvalid, streamencoding.ErrInvalidSize)
	}

	symbolsLen := int64(symbolsEnd - v1TOC.Symbols)
	symbolsReader := io.NewSectionReader(v1File, int64(v1TOC.Symbols), symbolsLen)
	copySymbols := func(w io.Writer, buf []byte) error {
		readErr, writeErr := copyExactContext(ctx, w, symbolsReader, symbolsLen, buf)
		if writeErr != nil {
			return fmt.Errorf("copy symbols from v1 index-header: %w", writeErr)
		}
		if readErr != nil {
			if ctx.Err() == nil && errors.Is(readErr, io.ErrUnexpectedEOF) {
				return fmt.Errorf("%w: copy symbols from v1 index-header: %w", errLocalHeaderInvalid, readErr)
			}
			return fmt.Errorf("copy symbols from v1 index-header: %w", readErr)
		}
		return nil
	}

	// Buffer for copying and encbuffers.
	// This also will control the size of the file writer buffer.
	buf := make([]byte, 32*1024)

	// BinaryFormatV2 has no Postings Offsets section, so copyPostingsOffsets is nil.
	if err := writeIndexHeaderFile(ctx, blockDir, BinaryFormatV2, v1TOC.IndexVersion, v1TOC.PostingsListEnd, buf, copySymbols, nil); err != nil {
		if ctx.Err() == nil && streamindex.IsV4SymbolsFormatError(err) {
			return fmt.Errorf("%w: %w", errLocalHeaderInvalid, err)
		}
		return err
	}
	return nil
}

type chunkedIndexReader struct {
	ctx     context.Context
	path    string
	size    uint64
	bkt     objstore.BucketReader
	toc     *index.TOC
	version int
}

func newChunkedIndexReader(ctx context.Context, bkt objstore.BucketReader, id ulid.ULID, indexHeaderVersion int) (*chunkedIndexReader, int, error) {
	indexFilepath := filepath.Join(id.String(), block.IndexFilename)
	attrs, err := bkt.Attributes(ctx, indexFilepath)
	if err != nil {
		return nil, 0, errors.Wrapf(err, "get object attributes of %s", indexFilepath)
	}

	// With the v2 index-header, the store-gateway reads the Postings Offsets table from the bucket
	// and only downloads the Symbols table to local disk.
	// In that case, the BucketReader implementation passed here is a (wrapped) CachingBucket,
	// which is used to mitigate object storage latency for Postings Offsets table matcher resolution.
	// We do not want to cache the Symbols table download done via GetRange here.
	// It is possible, but not intended, to enable index-header caching for v1 index-header.
	if indexHeaderVersion == BinaryFormatV2 {
		ctx = bucketcache.WithSkipCacheLookup(ctx)
		ctx = bucketcache.WithSkipCacheStore(ctx)
	}

	rc, err := bkt.GetRange(ctx, indexFilepath, 0, index.HeaderLen)
	if err != nil {
		return nil, 0, errors.Wrapf(err, "get TOC from object storage of %s", indexFilepath)
	}

	b, err := io.ReadAll(rc)
	if err != nil {
		runutil.CloseWithErrCapture(&err, rc, "close reader")
		return nil, 0, errors.Wrapf(err, "get header from object storage of %s", indexFilepath)
	}

	if err := rc.Close(); err != nil {
		return nil, 0, errors.Wrap(err, "close reader")
	}

	if m := binary.BigEndian.Uint32(b[0:4]); m != index.MagicIndex {
		return nil, 0, errors.Errorf("invalid magic number %x for %s", m, indexFilepath)
	}

	version := int(b[4:5][0])
	if version != index.FormatV2 && version != index.FormatV4 {
		return nil, 0, errors.Errorf("not supported index file version %d of %s", version, indexFilepath)
	}

	ir := &chunkedIndexReader{
		ctx:     ctx,
		version: version,
		path:    indexFilepath,
		size:    uint64(attrs.Size),
		bkt:     bkt,
	}

	toc, err := ir.readTOC()
	if err != nil {
		return nil, 0, err
	}
	ir.toc = toc

	return ir, version, nil
}

func (r *chunkedIndexReader) readTOC() (*index.TOC, error) {
	rc, err := r.bkt.GetRange(r.ctx, r.path, int64(r.size-indexTOCLen-crc32.Size), indexTOCLen+crc32.Size)
	if err != nil {
		return nil, errors.Wrapf(err, "get TOC from object storage of %s", r.path)
	}

	tocBytes, err := io.ReadAll(rc)
	if err != nil {
		runutil.CloseWithErrCapture(&err, rc, "close toc reader")
		return nil, errors.Wrapf(err, "get TOC from object storage of %s", r.path)
	}

	if err := rc.Close(); err != nil {
		return nil, errors.Wrap(err, "close toc reader")
	}

	toc, err := index.NewTOCFromByteSlice(realByteSlice(tocBytes))
	if err != nil {
		return nil, errors.Wrap(err, "new TOC")
	}
	return toc, nil
}

func (r *chunkedIndexReader) CopySymbols(w io.Writer, buf []byte) (err error) {
	if r.toc.Series < r.toc.Symbols || r.toc.Series > r.size || r.toc.Series-r.toc.Symbols > math.MaxInt64 {
		return fmt.Errorf("invalid symbols section bounds: %w", streamencoding.ErrInvalidSize)
	}
	length := int64(r.toc.Series - r.toc.Symbols)
	rc, err := r.bkt.GetRange(r.ctx, r.path, int64(r.toc.Symbols), length)
	if err != nil {
		return errors.Wrapf(err, "get symbols from object storage of %s", r.path)
	}
	defer runutil.CloseWithErrCapture(&err, rc, "close symbol reader")

	readErr, writeErr := copyExactContext(r.ctx, w, rc, length, buf)
	if writeErr != nil {
		return errors.Wrap(writeErr, "copy symbols")
	}
	if readErr != nil {
		return errors.Wrap(readErr, "copy symbols")
	}

	return nil
}

func (r *chunkedIndexReader) CopyPostingsOffsets(w io.Writer, buf []byte) (err error) {
	if r.toc.PostingsTable > r.size || r.size-r.toc.PostingsTable > math.MaxInt64 {
		return fmt.Errorf("invalid postings offsets section bounds: %w", streamencoding.ErrInvalidSize)
	}
	// V4 page offsets are absolute in the source index. Preserve their origin when copying.
	if r.version == index.FormatV4 {
		var origin [16]byte
		binary.BigEndian.PutUint64(origin[:8], r.toc.PostingsTable)
		binary.BigEndian.PutUint64(origin[8:], r.toc.Postings)
		if _, err := w.Write(origin[:]); err != nil {
			return err
		}
	}
	length := int64(r.size - r.toc.PostingsTable)
	rc, err := r.bkt.GetRange(r.ctx, r.path, int64(r.toc.PostingsTable), length)
	if err != nil {
		return errors.Wrapf(err, "get posting offset table from object storage of %s", r.path)
	}
	defer runutil.CloseWithErrCapture(&err, rc, "close posting offsets reader")

	readErr, writeErr := copyExactContext(r.ctx, w, rc, length, buf)
	if writeErr != nil {
		return errors.Wrap(writeErr, "copy posting offsets")
	}
	if readErr != nil {
		return errors.Wrap(readErr, "copy posting offsets")
	}

	return nil
}

// TODO(bwplotka): Add padding for efficient read.
type binaryWriter struct {
	f *FileWriter

	toc BinaryTOC

	// Reusable memory.
	buf encoding.Encbuf

	crc32 hash.Hash
}

type FileWriter struct {
	f    *os.File
	fbuf *bufio.Writer
	pos  uint64
	name string
}

// TODO(bwplotka): Added size to method, upstream this.
func NewFileWriter(name string, size int) (*FileWriter, error) {
	f, err := os.OpenFile(filepath.Clean(name), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	return newFileWriter(f, size), nil
}

func newFileWriter(f *os.File, size int) *FileWriter {
	return &FileWriter{
		f:    f,
		fbuf: bufio.NewWriterSize(f, size),
		pos:  0,
		name: f.Name(),
	}
}

func (fw *FileWriter) Pos() uint64 {
	return fw.pos
}

func (fw *FileWriter) Write(bufs ...[]byte) error {
	for _, b := range bufs {
		n, err := fw.fbuf.Write(b)
		fw.pos += uint64(n)
		if err != nil {
			return err
		}
		// For now the index file must not grow beyond 64GiB. Some of the fixed-sized
		// offset references in v1 are only 4 bytes large.
		// Once we move to compressed/varint representations in those areas, this limitation
		// can be lifted.
		if fw.pos > 16*math.MaxUint32 {
			return errors.Errorf("%q exceeding max size of 64GiB", fw.name)
		}
	}
	return nil
}

func (fw *FileWriter) Flush() error {
	return fw.fbuf.Flush()
}

func (fw *FileWriter) WriteAt(buf []byte, pos uint64) error {
	if err := fw.Flush(); err != nil {
		return err
	}
	_, err := fw.f.WriteAt(buf, int64(pos))
	return err
}

// AddPadding adds zero byte padding until the file size is a multiple size.
func (fw *FileWriter) AddPadding(size int) error {
	p := fw.pos % uint64(size)
	if p == 0 {
		return nil
	}
	p = uint64(size) - p

	if err := fw.Write(make([]byte, p)); err != nil {
		return errors.Wrap(err, "add padding")
	}
	return nil
}

func (fw *FileWriter) Close() error {
	if err := fw.Flush(); err != nil {
		return err
	}
	if err := fw.f.Sync(); err != nil {
		return err
	}
	return fw.f.Close()
}

func (fw *FileWriter) Remove() error {
	return os.Remove(fw.name)
}

func (w *binaryWriter) AddIndexMeta(indexVersion int, postingsListEnd uint64) error {
	w.buf.Reset()
	w.buf.PutByte(byte(indexVersion))
	// Prometheus block index TOC only contains start offsets for sections, not end offsets,
	// so we use the start offset of the next section as the end bound of the Postings List.
	w.buf.PutBE64(postingsListEnd)
	return w.f.Write(w.buf.Get())
}

func (w *binaryWriter) SymbolsWriter() io.Writer {
	w.toc.Symbols = w.f.Pos()
	return w
}

func (w *binaryWriter) PostingOffsetsWriter() io.Writer {
	w.toc.PostingsOffsetTable = w.f.Pos()
	return w
}

func (w *binaryWriter) WriteTOC() error {
	w.buf.Reset()

	w.buf.PutBE64(w.toc.Symbols)
	w.buf.PutBE64(w.toc.PostingsOffsetTable)

	w.buf.PutHash(w.crc32)

	return w.f.Write(w.buf.Get())
}

func (w *binaryWriter) Write(p []byte) (int, error) {
	n := w.f.Pos()
	err := w.f.Write(p)
	return int(w.f.Pos() - n), err
}

const valueSymbolsCacheSize = 1024

type realByteSlice []byte

func (b realByteSlice) Len() int {
	return len(b)
}

func (b realByteSlice) Range(start, end int) []byte {
	return b[start:end]
}

func (b realByteSlice) Sub(start, end int) index.ByteSlice {
	return b[start:end]
}
