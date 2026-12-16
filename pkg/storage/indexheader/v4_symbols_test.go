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
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/gate"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
	streamindex "github.com/grafana/mimir/pkg/storage/indexheader/index"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
)

func writeV4SymbolFixture(t testing.TB, count int) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), block.IndexFilename)
	w, err := index.NewWriterWithOptions(t.Context(), path, index.WriterOptions{FormatVersion: index.FormatV4})
	require.NoError(t, err)
	for i := range count {
		require.NoError(t, w.AddSymbol(fmt.Sprintf("%064d", i)))
	}
	if count > 0 {
		require.NoError(t, w.AddSeries(0, labels.FromStrings(fmt.Sprintf("%064d", 0), fmt.Sprintf("%064d", count-1))))
	}
	require.NoError(t, w.Close())
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return data
}

// rangeRecordingBucket records GetRange calls for assertions on postings/symbols downloads.
type rangeRecordingBucket struct {
	objstore.Bucket
	mu     sync.Mutex
	ranges [][2]int64
	calls  atomic.Int64
}

func (b *rangeRecordingBucket) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	b.calls.Add(1)
	return b.Bucket.Attributes(ctx, name)
}

func (b *rangeRecordingBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	b.calls.Add(1)
	return b.Bucket.Get(ctx, name)
}

func (b *rangeRecordingBucket) GetRange(ctx context.Context, name string, off, length int64) (io.ReadCloser, error) {
	b.calls.Add(1)
	b.mu.Lock()
	b.ranges = append(b.ranges, [2]int64{off, length})
	b.mu.Unlock()
	return b.Bucket.GetRange(ctx, name, off, length)
}

// shortRangeBucket truncates GetRange responses starting at truncateOffset by 1 byte.
// If trailingErr is non-nil, it returns that error instead of io.EOF when reaching the cutoff.
type shortRangeBucket struct {
	objstore.BucketReader
	truncateOffset int64
	trailingErr    error
}

type trailingErrReader struct {
	r         io.Reader
	remaining int64
	err       error
}

func (r *trailingErrReader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, r.err
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.r.Read(p)
	r.remaining -= int64(n)
	if err != nil {
		return n, err
	}
	return n, nil
}

func (b *shortRangeBucket) GetRange(ctx context.Context, name string, off, length int64) (io.ReadCloser, error) {
	rc, err := b.BucketReader.GetRange(ctx, name, off, length)
	if err != nil || off != b.truncateOffset || length <= 1 {
		return rc, err
	}
	reader := io.LimitReader(rc, length-1)
	if b.trailingErr != nil {
		reader = &trailingErrReader{r: rc, remaining: length - 1, err: b.trailingErr}
	}
	return struct {
		io.Reader
		io.Closer
	}{
		Reader: reader,
		Closer: rc,
	}, nil
}

func shiftSecondSampleOrdinal(t *testing.T, raw []byte, toc *index.TOC) {
	t.Helper()
	payloadEnd := toc.Symbols + 8 + binary.BigEndian.Uint64(raw[toc.Symbols:])
	// Point the second sample at symbol 33 instead of 32, preserving the
	// other offsets, sample ordering and both checksums.
	d := raw[payloadEnd+8 : toc.Series-4]
	_, n := binary.Uvarint(d[4:])
	next := d[4+n:]
	for _, shift := range []int{65, -65} {
		delta, width := binary.Uvarint(next)
		require.Positive(t, width)
		require.Equal(t, width, binary.PutUvarint(next, uint64(int(delta)+shift)))
		next = next[width:]
	}
	binary.BigEndian.PutUint32(raw[toc.Series-4:], crc32.Checksum(d, castagnoliTable))
}

func TestWriteBinary_V4SymbolValidationBeforePublication(t *testing.T) {
	ctx := t.Context()
	id := ulid.MustNew(1, nil)
	raw := writeV4SymbolFixture(t, 97)
	toc, err := index.NewTOCFromByteSlice(realByteSlice(raw))
	require.NoError(t, err)
	payloadEnd := toc.Symbols + 8 + binary.BigEndian.Uint64(raw[toc.Symbols:])
	for _, tc := range []struct {
		name    string
		damage  func([]byte)
		wantErr error
		wantMsg string
	}{
		{"payload checksum", func(b []byte) { b[payloadEnd] ^= 1 }, streamencoding.ErrInvalidChecksum, ""},
		{"wrong sample ordinal", func(b []byte) { shiftSecondSampleOrdinal(t, b, toc) }, nil, "symbol sample does not point to its ordinal"},
	} {
		damaged := slices.Clone(raw)
		tc.damage(damaged)
		for _, version := range []int{BinaryFormatV1, BinaryFormatV2} {
			t.Run(fmt.Sprintf("%s/header-%d", tc.name, version), func(t *testing.T) {
				bkt := objstore.NewInMemBucket()
				blockDir := t.TempDir()
				object := id.String() + "/index"
				require.NoError(t, bkt.Upload(ctx, object, bytes.NewReader(raw)))
				require.NoError(t, WriteBinary(ctx, bkt, id, blockDir, version))
				path := indexHeaderPath(blockDir, version)
				admitted, err := os.ReadFile(path)
				require.NoError(t, err)
				require.EqualValues(t, MagicIndex, binary.BigEndian.Uint32(admitted))
				require.NoError(t, bkt.Upload(ctx, object, bytes.NewReader(damaged)))
				recorded := &rangeRecordingBucket{Bucket: bkt}
				err = WriteBinary(ctx, recorded, id, blockDir, version)
				if tc.wantErr != nil {
					require.ErrorIs(t, err, tc.wantErr)
				} else {
					require.ErrorContains(t, err, tc.wantMsg)
				}
				// Corrupt symbols must fail before downloading V1 postings offsets.
				for _, rng := range recorded.ranges {
					require.NotEqual(t, int64(toc.PostingsTable), rng[0])
				}
				require.NoFileExists(t, path+".tmp")
				onDisk, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, admitted, onDisk)
			})
		}
	}

	t.Run("short symbols copy fails before publication", func(t *testing.T) {
		bkt := objstore.NewInMemBucket()
		require.NoError(t, bkt.Upload(ctx, id.String()+"/index", bytes.NewReader(raw)))
		blockDir := t.TempDir()
		shortBkt := &shortRangeBucket{BucketReader: bkt, truncateOffset: int64(toc.Symbols)}
		err := WriteBinary(ctx, shortBkt, id, blockDir, BinaryFormatV1)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.NoFileExists(t, indexHeaderPath(blockDir, BinaryFormatV1))
		require.NoFileExists(t, indexHeaderPath(blockDir, BinaryFormatV1)+".tmp")
	})

	t.Run("dropped symbols stream returning bare io.ErrUnexpectedEOF is preserved", func(t *testing.T) {
		bkt := objstore.NewInMemBucket()
		require.NoError(t, bkt.Upload(ctx, id.String()+"/index", bytes.NewReader(raw)))
		blockDir := t.TempDir()
		shortBkt := &shortRangeBucket{BucketReader: bkt, truncateOffset: int64(toc.Symbols), trailingErr: io.ErrUnexpectedEOF}
		err := WriteBinary(ctx, shortBkt, id, blockDir, BinaryFormatV1)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.NoFileExists(t, indexHeaderPath(blockDir, BinaryFormatV1))
		require.NoFileExists(t, indexHeaderPath(blockDir, BinaryFormatV1)+".tmp")
	})

	t.Run("short postings copy fails before publication", func(t *testing.T) {
		bkt := objstore.NewInMemBucket()
		require.NoError(t, bkt.Upload(ctx, id.String()+"/index", bytes.NewReader(raw)))
		blockDir := t.TempDir()
		shortBkt := &shortRangeBucket{BucketReader: bkt, truncateOffset: int64(toc.PostingsTable)}
		err := WriteBinary(ctx, shortBkt, id, blockDir, BinaryFormatV1)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.NoFileExists(t, indexHeaderPath(blockDir, BinaryFormatV1))
		require.NoFileExists(t, indexHeaderPath(blockDir, BinaryFormatV1)+".tmp")
	})

	t.Run("empty symbol table builds and reloads", func(t *testing.T) {
		emptyRaw := writeV4SymbolFixture(t, 0)
		emptyBkt := objstore.WithNoopInstr(objstore.NewInMemBucket())
		require.NoError(t, emptyBkt.Upload(ctx, id.String()+"/index", bytes.NewReader(emptyRaw)))
		for _, version := range []int{BinaryFormatV1, BinaryFormatV2} {
			t.Run(fmt.Sprintf("header-%d", version), func(t *testing.T) {
				local := t.TempDir()
				blockDir := filepath.Join(local, id.String())
				require.NoError(t, os.Mkdir(blockDir, 0700))
				require.NoError(t, WriteBinary(ctx, emptyBkt, id, blockDir, version))

				for _, verifyOnLoad := range []bool{false, true} {
					r, err := NewStreamBinaryReader(ctx, id, emptyBkt, local, Config{Version: version, VerifyOnLoad: verifyOnLoad}, streamindex.SamplingConfig{Factor: 32}, log.NewNopLogger(), NewStreamBinaryReaderMetrics(nil))
					require.NoError(t, err)
					require.NoError(t, r.Close())
				}
			})
		}
	})
}

func TestLazyBinaryReader_V4SymbolValidationSurvivesReload(t *testing.T) {
	ctx := t.Context()
	id := ulid.MustNew(1, nil)
	raw := writeV4SymbolFixture(t, 129)
	bkt := objstore.WithNoopInstr(objstore.NewInMemBucket())
	require.NoError(t, bkt.Upload(ctx, id.String()+"/index", bytes.NewReader(raw)))
	for _, version := range []int{BinaryFormatV1, BinaryFormatV2} {
		t.Run(fmt.Sprintf("header-%d", version), func(t *testing.T) {
			dir := t.TempDir()
			blockDir := filepath.Join(dir, id.String())
			require.NoError(t, os.Mkdir(blockDir, 0700))
			require.NoError(t, WriteBinary(ctx, bkt, id, blockDir, version))
			path := indexHeaderPath(blockDir, version)
			cfg := Config{Version: version}
			logger := log.NewNopLogger()
			metrics := NewStreamBinaryReaderMetrics(nil)
			factory := func(ctx context.Context) (Reader, error) {
				return NewStreamBinaryReader(ctx, id, bkt, dir, cfg, streamindex.SamplingConfig{Factor: 32}, logger, metrics)
			}
			r, err := NewLazyBinaryReader(ctx, cfg, factory, logger, bkt, dir, id, NewLazyBinaryReaderMetrics(nil), nil, gate.NewNoop())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, r.Close()) })
			got, err := r.LookupSymbol(ctx, 0)
			require.NoError(t, err)
			require.Equal(t, fmt.Sprintf("%064d", 0), got)
			require.NoError(t, r.unloadIfIdleSince(0))

			data, err := os.ReadFile(path)
			require.NoError(t, err)
			// Break the order of an intermediate sample outside the label-name
			// lookup path. A repeated sampled-symbol walk would fail here.
			sample := bytes.Index(data, []byte(fmt.Sprintf("%064d", 96)))
			require.Positive(t, sample)
			data[sample] = 'z'
			require.NoError(t, os.WriteFile(path, data, 0600))
			got, err = r.LookupSymbol(ctx, 1)
			require.NoError(t, err)
			require.Equal(t, fmt.Sprintf("%064d", 1), got)
			require.NoError(t, r.Close())

			// A fresh reader reloads without walking intermediate symbols unless VerifyOnLoad is set.
			fresh, err := factory(ctx)
			require.NoError(t, err)
			require.NoError(t, fresh.Close())
			cfg.VerifyOnLoad = true
			_, err = factory(ctx)
			require.ErrorContains(t, err, "unsorted symbols")

			// Restore symbol 96 and corrupt only the payload checksum to confirm VerifyOnLoad checks CRC too.
			data[sample] = '0'
			payloadCRC := HeaderLen + 8 + binary.BigEndian.Uint64(data[HeaderLen:])
			data[payloadCRC] ^= 1
			require.NoError(t, os.WriteFile(path, data, 0600))
			_, err = factory(ctx)
			require.ErrorIs(t, err, streamencoding.ErrInvalidChecksum)
		})
	}
}

func TestBuildRequiredIndexHeader_V4V1ToV2(t *testing.T) {
	ctx := t.Context()
	id := ulid.MustNew(1, nil)
	raw := writeV4SymbolFixture(t, 97)
	bkt := objstore.NewInMemBucket()
	require.NoError(t, bkt.Upload(ctx, id.String()+"/index", bytes.NewReader(raw)))

	t.Run("valid v1 converts locally without bucket reads", func(t *testing.T) {
		blockDir := t.TempDir()
		require.NoError(t, WriteBinary(ctx, bkt, id, blockDir, BinaryFormatV1))

		headers, err := IndexHeadersOnDisk(blockDir)
		require.NoError(t, err)
		recorded := &rangeRecordingBucket{Bucket: bkt}
		require.NoError(t, buildRequiredIndexHeader(ctx, recorded, id, blockDir, BinaryFormatV2, headers, log.NewNopLogger()))
		require.Zero(t, recorded.calls.Load())

		v2Data, err := os.ReadFile(indexHeaderPath(blockDir, BinaryFormatV2))
		require.NoError(t, err)
		require.EqualValues(t, MagicIndex, binary.BigEndian.Uint32(v2Data))
	})

	t.Run("corrupt v1 symbols fall back to bucket", func(t *testing.T) {
		blockDir := t.TempDir()
		require.NoError(t, WriteBinary(ctx, bkt, id, blockDir, BinaryFormatV1))
		v1Path := indexHeaderPath(blockDir, BinaryFormatV1)
		data, err := os.ReadFile(v1Path)
		require.NoError(t, err)
		sample := bytes.Index(data, []byte(fmt.Sprintf("%064d", 64)))
		require.Positive(t, sample)
		data[sample] = 'z'
		require.NoError(t, os.WriteFile(v1Path, data, 0600))

		headers, err := IndexHeadersOnDisk(blockDir)
		require.NoError(t, err)
		recorded := &rangeRecordingBucket{Bucket: bkt}
		require.NoError(t, buildRequiredIndexHeader(ctx, recorded, id, blockDir, BinaryFormatV2, headers, log.NewNopLogger()))
		require.Positive(t, recorded.calls.Load())

		v2Data, err := os.ReadFile(indexHeaderPath(blockDir, BinaryFormatV2))
		require.NoError(t, err)
		require.EqualValues(t, MagicIndex, binary.BigEndian.Uint32(v2Data))
	})

	t.Run("canceled context does not fall back to bucket", func(t *testing.T) {
		blockDir := t.TempDir()
		require.NoError(t, WriteBinary(ctx, bkt, id, blockDir, BinaryFormatV1))
		headers, err := IndexHeadersOnDisk(blockDir)
		require.NoError(t, err)

		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()

		recorded := &rangeRecordingBucket{Bucket: bkt}
		err = buildRequiredIndexHeader(canceledCtx, recorded, id, blockDir, BinaryFormatV2, headers, log.NewNopLogger())
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, recorded.calls.Load())
		require.NoFileExists(t, indexHeaderPath(blockDir, BinaryFormatV2))
	})

	t.Run("missing v1 file falls back to bucket", func(t *testing.T) {
		blockDir := t.TempDir()
		require.NoError(t, WriteBinary(ctx, bkt, id, blockDir, BinaryFormatV1))
		headers, err := IndexHeadersOnDisk(blockDir)
		require.NoError(t, err)
		require.NoError(t, os.Remove(indexHeaderPath(blockDir, BinaryFormatV1)))

		recorded := &rangeRecordingBucket{Bucket: bkt}
		require.NoError(t, buildRequiredIndexHeader(ctx, recorded, id, blockDir, BinaryFormatV2, headers, log.NewNopLogger()))
		require.Positive(t, recorded.calls.Load())

		v2Data, err := os.ReadFile(indexHeaderPath(blockDir, BinaryFormatV2))
		require.NoError(t, err)
		require.EqualValues(t, MagicIndex, binary.BigEndian.Uint32(v2Data))
	})

	t.Run("unreadable v1 file falls back to bucket", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("chmod 0000 does not block root reads")
		}
		blockDir := t.TempDir()
		require.NoError(t, WriteBinary(ctx, bkt, id, blockDir, BinaryFormatV1))
		headers, err := IndexHeadersOnDisk(blockDir)
		require.NoError(t, err)

		v1Path := indexHeaderPath(blockDir, BinaryFormatV1)
		require.NoError(t, os.Chmod(v1Path, 0000))
		t.Cleanup(func() { require.NoError(t, os.Chmod(v1Path, 0600)) })

		recorded := &rangeRecordingBucket{Bucket: bkt}
		require.NoError(t, buildRequiredIndexHeader(ctx, recorded, id, blockDir, BinaryFormatV2, headers, log.NewNopLogger()))
		require.Positive(t, recorded.calls.Load())

		v2Data, err := os.ReadFile(indexHeaderPath(blockDir, BinaryFormatV2))
		require.NoError(t, err)
		require.EqualValues(t, MagicIndex, binary.BigEndian.Uint32(v2Data))
	})
}

type intermittentEmptyReader struct {
	data         []byte
	emptyBetween int
	emptiesLeft  int
}

func (r *intermittentEmptyReader) Read(p []byte) (int, error) {
	if r.emptiesLeft > 0 {
		r.emptiesLeft--
		return 0, nil
	}
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.data[:min(len(p), 3)])
	r.data = r.data[n:]
	r.emptiesLeft = r.emptyBetween
	return n, nil
}

type cancelAfterEmptyReadsReader struct {
	cancelAfter int
	reads       int
	cancel      context.CancelFunc
}

func (r *cancelAfterEmptyReadsReader) Read([]byte) (int, error) {
	r.reads++
	if r.reads >= r.cancelAfter {
		r.cancel()
	}
	return 0, nil
}

func TestCopyExactContext_EmptyReadsAndEmptyBuffer(t *testing.T) {
	ctx := t.Context()

	t.Run("tolerates transient zero-byte reads", func(t *testing.T) {
		src := &intermittentEmptyReader{data: []byte("hello world"), emptyBetween: 3, emptiesLeft: 3}
		var dst bytes.Buffer
		// Hide io.ReaderFrom so io.CopyBuffer uses buf and exercises the len(buf)==0 guard.
		require.NoError(t, copyExactContext(ctx, struct{ io.Writer }{&dst}, src, int64(len("hello world")), []byte{}))
		require.Equal(t, "hello world", dst.String())
	})

	t.Run("honors context cancellation on sustained zero-byte reads", func(t *testing.T) {
		cancelCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		src := &cancelAfterEmptyReadsReader{cancelAfter: 5, cancel: cancel}
		var dst bytes.Buffer
		err := copyExactContext(cancelCtx, struct{ io.Writer }{&dst}, src, 5, make([]byte, 16))
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 5, src.reads)
	})
}

func BenchmarkV4IndexHeaderSymbols(b *testing.B) {
	ctx := b.Context()
	id := ulid.MustNew(1, nil)
	bkt := objstore.WithNoopInstr(objstore.NewInMemBucket())
	require.NoError(b, bkt.Upload(ctx, id.String()+"/index", bytes.NewReader(writeV4SymbolFixture(b, 131072))))
	logger := log.NewNopLogger()
	metrics := NewStreamBinaryReaderMetrics(nil)
	for _, version := range []int{BinaryFormatV1, BinaryFormatV2} {
		local := b.TempDir()
		blockDir := filepath.Join(local, id.String())
		require.NoError(b, os.Mkdir(blockDir, 0700))
		cfg := Config{Version: version}
		b.Run(fmt.Sprintf("header-%d/build", version), func(b *testing.B) {
			for b.Loop() {
				if err := WriteBinary(ctx, bkt, id, blockDir, version); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("header-%d/reload", version), func(b *testing.B) {
			if err := WriteBinary(ctx, bkt, id, blockDir, version); err != nil {
				b.Fatal(err)
			}
			for b.Loop() {
				r, err := NewStreamBinaryReader(ctx, id, bkt, local, cfg, streamindex.SamplingConfig{Factor: 32}, logger, metrics)
				if err != nil {
					b.Fatal(err)
				}
				if err := r.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestV4IndexHeaderBeyond64GiB(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("Large index-headers require 64-bit offsets.")
	}
	dir := t.TempDir()
	data := writeV4SymbolFixture(t, 32)
	toc, err := index.NewTOCFromByteSlice(realByteSlice(data))
	require.NoError(t, err)
	syms := data[toc.Symbols:toc.Series]
	openSymbols := func() (io.ReadCloser, int64, error) {
		return io.NopCloser(bytes.NewReader(syms)), int64(len(syms)), nil
	}
	copyPostings := func(w io.Writer, _ []byte) error {
		// Simulate a large postings table with a sparse file to test publication and TOC framing.
		fw := w.(*binaryWriter).f
		require.NoError(t, fw.Flush())
		pos, err := fw.f.Seek(16*math.MaxUint32, io.SeekStart)
		require.NoError(t, err)
		fw.pos = uint64(pos)
		_, err = w.Write([]byte{1})
		return err
	}
	require.NoError(t, writeIndexHeaderFile(t.Context(), dir, BinaryFormatV1, index.FormatV4, toc.LabelIndicesTable, make([]byte, 32768), openSymbols, copyPostings))
	factory := streamencoding.NewFileDecbufFactory(indexHeaderPath(dir, BinaryFormatV1))
	t.Cleanup(func() { require.NoError(t, factory.Close()) })
	got, version, err := TOCFromIndexHeader(t.Context(), castagnoliTable, factory, log.NewNopLogger())
	require.NoError(t, err)
	require.Equal(t, BinaryFormatV1, version)
	require.Equal(t, index.FormatV4, got.IndexVersion)
	require.Equal(t, uint64(HeaderLen+len(syms)), got.SymbolsEnd)
}
