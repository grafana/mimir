// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/thanos-io/thanos/blob/main/pkg/block/indexheader/binary_reader.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Thanos Authors.

package indexheader

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/multierror"
	"github.com/grafana/dskit/runutil"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/thanos-io/objstore"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
	streamindex "github.com/grafana/mimir/pkg/storage/indexheader/index"
	"github.com/grafana/mimir/pkg/storage/indexheader/indexheaderpb"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
	"github.com/grafana/mimir/pkg/storage/tsdb/bucketcache"
	"github.com/grafana/mimir/pkg/util/spanlogger"
)

type StreamBinaryReaderMetrics struct{}

func NewStreamBinaryReaderMetrics(prometheus.Registerer) *StreamBinaryReaderMetrics {
	return &StreamBinaryReaderMetrics{}
}

// StreamBinaryReader reads each index-header section from the configured source.
//
// The two main sections of the index-header are the Symbols table and Postings Offsets table.
// The reader currently supports either:
//  1. Reading both sections from the v1 index-header file format on disk,
//     which is built from the Symbols table and Postings Offsets table
//     of the full block index in the bucket, or
//  2. Reading only the Symbols table from the v2 index-header file format on disk,
//     and reading the Postings Offset table directly from the full block index in the bucket.
type StreamBinaryReader struct {
	indexHeaderVersion int
	symbolsTOC         *TOCCompat
	postingsOffsetsTOC *TOCCompat

	symbolsDecbufFactory         streamencoding.DecbufFactory
	postingsOffsetsDecbufFactory streamencoding.DecbufFactory

	symbolsTable        *streamindex.SymbolsTable
	postingsOffsetTable streamindex.PostingsOffsetsTable
	sparseSampleFactor  int

	// In-memory table of symbol lookups for all label names present in block;
	// Populated either from SparseFormatV2's pre-encoded NameSymbolIDs (0 disk preads)
	// or by reverse lookups on the Symbols Table for legacy V2 blocks.
	nameSymbols map[uint32]string

	// Direct cache of resolved symbol lookups values;
	// Much faster than an LRU cache and still provides a reasonable cache hit ratio.
	valueSymbolsMx sync.Mutex
	valueSymbols   [valueSymbolsCacheSize]struct {
		index  uint32
		symbol string
	}
}

// newSetupSpan starts a child span for a setup phase of NewStreamBinaryReader,
// but only when index header version is BinaryFormatV2, which reads the postings offsets table from object storage.
func newSetupSpan(ctx context.Context, l log.Logger, cfg Config, name string) (*spanlogger.SpanLogger, context.Context, func()) {
	if cfg.Version != BinaryFormatV2 {
		return spanlogger.FromContext(ctx, l), ctx, func() {}
	}
	spanLog, ctx := spanlogger.New(ctx, l, tracer, name)
	return spanLog, ctx, spanLog.Finish
}

func NewStreamBinaryReader(
	ctx context.Context,
	blockID ulid.ULID,
	bkt objstore.InstrumentedBucketReader,
	dir string,
	cfg Config,
	sampling streamindex.SamplingConfig,
	l log.Logger,
	_ *StreamBinaryReaderMetrics,
) (_ *StreamBinaryReader, returnErr error) {
	var err error
	spanLog, ctx := spanlogger.New(ctx, l, tracer, "indexheader.NewStreamBinaryReader")
	defer spanLog.Finish()

	localBlockDir := filepath.Join(dir, blockID.String())
	// Ensure local block directory exists on disk to hold the sparse index-header
	// and any sections of the full index-header which are not read from the bucket.
	if f, err := os.Open(localBlockDir); err != nil && os.IsNotExist(err) {
		if err := os.MkdirAll(localBlockDir, os.ModePerm); err != nil {
			return nil, fmt.Errorf("cannot create local block dir: %w", err)
		}
	} else {
		_ = f.Close()
	}

	headers, err := IndexHeadersOnDisk(localBlockDir)
	if err != nil {
		level.Warn(spanLog).Log(
			"msg", "error while cleaning up index headers, disk space may not have been freed",
			"err", fmt.Errorf("list index-headers on disk: %w", err),
		)
	}

	// Step 1: Ensure local index-header[-v2] exists and read/validate its TOC first.
	localIndexHeaderPath := indexHeaderPath(localBlockDir, cfg.Version)
	if _, err = os.Stat(localIndexHeaderPath); err != nil {
		buildErr := func() error {
			spanLog, ctx, finish := newSetupSpan(ctx, l, cfg, "indexheader.buildIndexHeader")
			defer finish()

			level.Info(spanLog).Log(
				"msg", "index-header not found on local disk; will create from bucket block index",
				"path", localIndexHeaderPath, "err", err,
			)
			start := time.Now()
			if err = buildRequiredIndexHeader(ctx, bkt, blockID, localBlockDir, cfg.Version, headers, spanLog); err != nil {
				return fmt.Errorf("failed to write index header: %w", err)
			}
			level.Info(spanLog).Log(
				"msg", "created index-header on local disk from bucket block index",
				"path", localIndexHeaderPath, "elapsed", time.Since(start),
			)
			// Remove any existing index-header versions not required by the current config.
			if err = removeIndexHeaders(localBlockDir, headers...); err != nil {
				return fmt.Errorf("failed to remove other index-header versions: %w", err)
			}
			return nil
		}()
		if buildErr != nil {
			return nil, buildErr
		}
	}

	fileDecbufFactory := streamencoding.NewFileDecbufFactory(localIndexHeaderPath)
	defer func() {
		if returnErr != nil {
			_ = fileDecbufFactory.Close()
		}
	}()
	var indexHeaderTOC *TOCCompat
	var indexHeaderVersion int
	initialTOCErr := func() error {
		_, ctx, finish := newSetupSpan(ctx, l, cfg, "indexheader.initialTOCFromIndexHeader")
		defer finish()
		var tocErr error
		indexHeaderTOC, indexHeaderVersion, tocErr = TOCFromIndexHeader(ctx, castagnoliTable, fileDecbufFactory, l)
		return tocErr
	}()

	// If we can't read the index header, or it's an unsupported version for the current config, rebuild it.
	if initialTOCErr != nil || indexHeaderVersion != cfg.Version {
		rebuildErr := func() error {
			spanLog, ctx, finish := newSetupSpan(ctx, l, cfg, "indexheader.rebuildIndexHeader")
			defer finish()

			level.Debug(spanLog).Log(
				"msg", "failed to read table of contents from index-header on disk; will recreate from bucket block index",
				"path", localIndexHeaderPath, "indexHeaderVersion", indexHeaderVersion, "err", initialTOCErr,
			)
			start := time.Now()
			if err := WriteBinary(ctx, bkt, blockID, localBlockDir, cfg.Version); err != nil {
				return fmt.Errorf("failed to write index header: %w", err)
			}
			level.Info(spanLog).Log(
				"msg", "created index-header on local disk from bucket block index",
				"path", localIndexHeaderPath, "elapsed", time.Since(start),
			)
			otherHeaders := slices.DeleteFunc(headers, func(h OnDiskIndexHeader) bool { return h.Path == localIndexHeaderPath })
			if err := removeIndexHeaders(localBlockDir, otherHeaders...); err != nil {
				return fmt.Errorf("failed to remove other index-header versions: %w", err)
			}

			if err := fileDecbufFactory.Close(); err != nil {
				return fmt.Errorf("failed to close index-header file after rebuilding index-header: %w", err)
			}
			fileDecbufFactory = streamencoding.NewFileDecbufFactory(localIndexHeaderPath)

			var tocErr error
			indexHeaderTOC, indexHeaderVersion, tocErr = TOCFromIndexHeader(ctx, castagnoliTable, fileDecbufFactory, l)
			if tocErr != nil {
				return fmt.Errorf("failed to read table of contents from index-header on disk after recreate from bucket block index: %w", tocErr)
			}
			if indexHeaderVersion != cfg.Version {
				return fmt.Errorf("unexpected index-header format version %d on disk (expected %d)", indexHeaderVersion, cfg.Version)
			}
			return nil
		}()
		if rebuildErr != nil {
			return nil, rebuildErr
		}
	}

	indexHeaderStat, err := os.Stat(localIndexHeaderPath)
	if err != nil {
		return nil, fmt.Errorf("stat local index-header: %w", err)
	}
	indexHeaderSize := indexHeaderStat.Size()

	streamBinaryReader := &StreamBinaryReader{
		sparseSampleFactor:   sampling.Factor,
		indexHeaderVersion:   indexHeaderVersion,
		symbolsDecbufFactory: fileDecbufFactory,
		symbolsTOC:           indexHeaderTOC,
	}

	localSparseHeaderPath := filepath.Join(localBlockDir, block.SparseIndexHeaderFilename)

	// Step 2 & 3: Load and cross-validate local sparse-index-header; on missing/corrupt/mismatched sidecar,
	// try object storage before falling back to reconstruction.
	expectedSparseFormat := SparseFormatV1
	if indexHeaderTOC.IndexVersion == index.FormatV4 {
		expectedSparseFormat = SparseFormatV2
	}
	validator := newSparseHeaderValidator(ctx, blockID, indexHeaderTOC, indexHeaderVersion, indexHeaderSize, fileDecbufFactory)

	var loaded *LoadedSparseHeader
	if diskLoaded, diskErr := loadSparseHeaderFromFileWithValidation(
		localSparseHeaderPath, sampling, expectedSparseFormat, validator.validateHeader, l,
	); diskErr == nil {
		if valErr := validator.validateLoaded(diskLoaded); valErr == nil {
			loaded = diskLoaded
		} else {
			level.Info(spanLog).Log("msg", "local sparse index-header failed cross-validation; will try bucket", "err", valErr)
		}
	} else {
		level.Info(spanLog).Log("msg", "sparse index-header not usable from local disk; will try bucket", "path", localSparseHeaderPath, "err", diskErr)
	}

	if loaded == nil {
		bucketLoaded, bucketErr := downloadAndLoadSparseHeaderFromBucket(
			ctx, blockID, bkt, localBlockDir, sampling, expectedSparseFormat, validator.validateHeader, validator.validateLoaded, spanLog,
		)
		if bucketErr == nil {
			loaded = bucketLoaded
		} else {
			level.Info(spanLog).Log("msg", "failed to load sparse header from local disk or bucket; must recreate", "err", bucketErr)
		}
	}

	// TSDB index v4 path (SparseFormatV2 + embedded-directory fallback).
	if indexHeaderTOC.IndexVersion == index.FormatV4 {
		return initStreamBinaryReaderV4(
			ctx,
			streamBinaryReader,
			blockID,
			bkt,
			localBlockDir,
			localIndexHeaderPath,
			localSparseHeaderPath,
			indexHeaderSize,
			cfg,
			sampling,
			loaded,
			spanLog,
		)
	}

	// Legacy TSDB index v2 path (SparseFormatV1).
	if cfg.Version == BinaryFormatV2 {
		bucketReaderErr := func() error {
			spanLog, ctx := spanlogger.New(ctx, l, tracer, "indexheader.setUpBucketReader")
			defer spanLog.Finish()

			bucketBlockIndexPath := filepath.Join(blockID.String(), block.IndexFilename)
			bucketBlockIndexDecbufFactory := streamencoding.NewBucketDecbufFactory(bkt, bucketBlockIndexPath)
			indexAttrs, err := bkt.Attributes(ctx, bucketBlockIndexPath)
			if err != nil {
				return fmt.Errorf("get index file attributes: %w", err)
			}
			bucketBlockTOC, err := TOCFromBucketTSDBIndex(ctx, bkt, bucketBlockIndexPath, indexAttrs)
			if err != nil {
				return err
			}

			streamBinaryReader.postingsOffsetsDecbufFactory = bucketBlockIndexDecbufFactory
			streamBinaryReader.postingsOffsetsTOC = bucketBlockTOC
			return nil
		}()
		if bucketReaderErr != nil {
			return nil, bucketReaderErr
		}
	} else {
		streamBinaryReader.postingsOffsetsDecbufFactory = fileDecbufFactory
		streamBinaryReader.postingsOffsetsTOC = indexHeaderTOC
	}

	var (
		sparseSymbols         streamindex.SparseSymbols
		sparsePostingsOffsets map[string]*streamindex.SparseTableOffsetsForLabel
	)
	if loaded != nil {
		sparseSymbols = loaded.Symbols
		sparsePostingsOffsets = loaded.V2Postings
	} else {
		sparseHeaderBuildErr := func() error {
			spanLog, ctx, finish := newSetupSpan(ctx, l, cfg, "indexheader.buildSparseHeaderFromIndexHeader")
			defer finish()

			start := time.Now()
			sparseSymbols, sparsePostingsOffsets, err = buildInMemorySparseHeaderFromIndexHeader(
				ctx,
				sectionSource{streamBinaryReader.symbolsTOC, streamBinaryReader.symbolsDecbufFactory},
				sectionSource{streamBinaryReader.postingsOffsetsTOC, streamBinaryReader.postingsOffsetsDecbufFactory},
				sampling.Factor, cfg.VerifyOnLoad, l,
			)
			if err != nil {
				return fmt.Errorf("cannot build sparse index-header values from full index-header: %w", err)
			}

			level.Info(spanLog).Log("msg", "built sparse index-header values from full index-header",
				"elapsed", time.Since(start),
			)

			sparseHeaderProto := &indexheaderpb.Sparse{
				Symbols:             streamindex.SparseSymbolsToProto(sparseSymbols),
				PostingsOffsetTable: streamindex.SparsePostingsOffsetsTableToProto(sparsePostingsOffsets, sampling.Factor),
			}
			if err = writeSparseHeaderProtoToDisk(localSparseHeaderPath, sparseHeaderProto, l); err != nil {
				level.Error(spanLog).Log(
					"msg", "failed to write bucket sparse index-header to disk", "err", err,
				)
			}
			return nil
		}()
		if sparseHeaderBuildErr != nil {
			return nil, sparseHeaderBuildErr
		}
	}

	streamBinaryReader.postingsOffsetTable, err = streamindex.NewPostingsOffsetsTableReader(
		streamBinaryReader.postingsOffsetsTOC.IndexVersion,
		streamBinaryReader.postingsOffsetsDecbufFactory,
		int(streamBinaryReader.postingsOffsetsTOC.PostingsOffsetTable),
		sparsePostingsOffsets, sampling.Factor,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize postings offset table reader: %w", err)
	}

	labelNames, err := streamBinaryReader.postingsOffsetTable.LabelNames()
	if err != nil {
		return nil, fmt.Errorf("load label names: %w", err)
	}
	if streamBinaryReader.symbolsTable, err = streamindex.NewSymbolsTableReader(
		streamBinaryReader.symbolsTOC.IndexVersion,
		streamBinaryReader.symbolsDecbufFactory,
		int(streamBinaryReader.symbolsTOC.Symbols),
		sparseSymbols,
	); err != nil {
		return nil, fmt.Errorf("failed to initialize symbols table reader: %w", err)
	}

	streamBinaryReader.nameSymbols = make(map[uint32]string, len(labelNames))
	if err = streamBinaryReader.symbolsTable.ForEachSymbol(labelNames, func(sym string, offset uint32) error {
		streamBinaryReader.nameSymbols[offset] = sym
		return nil
	}); err != nil {
		return nil, fmt.Errorf("failed to build symbols cache for label names: %w", err)
	}

	return streamBinaryReader, nil
}

type v4LocalSourceIdentity struct {
	payloadLen           uint64
	symbolCount          uint32
	symbolsPayloadCRC32C uint32
	dirOffsetRel         uint64
	postingsDirCRC32C    uint32
}

// sparseHeaderValidator cross-validates candidate SparseFormatV1/V2 sidecars against the local
// index-header, lazily reading and memoizing V4 local source identity at most once across local
// and bucket attempts so mismatches reject before decoding Section 1 or decompressing Section 2.
type sparseHeaderValidator struct {
	ctx                context.Context
	blockID            ulid.ULID
	indexHeaderTOC     *TOCCompat
	indexHeaderVersion int
	indexHeaderSize    int64
	fileDecbufFactory  streamencoding.DecbufFactory

	v4IDLoaded bool
	v4ID       v4LocalSourceIdentity
	v4IDErr    error
}

func newSparseHeaderValidator(
	ctx context.Context,
	blockID ulid.ULID,
	indexHeaderTOC *TOCCompat,
	indexHeaderVersion int,
	indexHeaderSize int64,
	fileDecbufFactory streamencoding.DecbufFactory,
) *sparseHeaderValidator {
	return &sparseHeaderValidator{
		ctx:                ctx,
		blockID:            blockID,
		indexHeaderTOC:     indexHeaderTOC,
		indexHeaderVersion: indexHeaderVersion,
		indexHeaderSize:    indexHeaderSize,
		fileDecbufFactory:  fileDecbufFactory,
	}
}

func (v *sparseHeaderValidator) loadV4LocalIdentity() (v4LocalSourceIdentity, error) {
	if v.v4IDLoaded {
		return v.v4ID, v.v4IDErr
	}
	v.v4IDLoaded = true
	v.v4ID, v.v4IDErr = readV4LocalSourceIdentity(
		v.ctx, v.indexHeaderTOC, v.indexHeaderVersion, v.indexHeaderSize, v.fileDecbufFactory,
	)
	return v.v4ID, v.v4IDErr
}

func readV4LocalSourceIdentity(
	ctx context.Context,
	indexHeaderTOC *TOCCompat,
	indexHeaderVersion int,
	indexHeaderSize int64,
	fileDecbufFactory streamencoding.DecbufFactory,
) (id v4LocalSourceIdentity, err error) {
	if indexHeaderSize < HeaderLen+sparseV2MinV4SymbolsBytes+BinaryTOCLen || uint64(indexHeaderSize) > uint64(math.MaxInt) {
		return v4LocalSourceIdentity{}, streamencoding.ErrInvalidSize
	}
	tocOffset := uint64(indexHeaderSize - BinaryTOCLen)
	if indexHeaderTOC.Symbols < HeaderLen ||
		indexHeaderTOC.Symbols > indexHeaderTOC.SymbolsEnd ||
		indexHeaderTOC.SymbolsEnd > tocOffset {
		return v4LocalSourceIdentity{}, streamencoding.ErrInvalidSize
	}
	symbolsBytes := indexHeaderTOC.SymbolsEnd - indexHeaderTOC.Symbols
	if symbolsBytes < sparseV2MinV4SymbolsBytes {
		return v4LocalSourceIdentity{}, streamencoding.ErrInvalidSize
	}

	raw := fileDecbufFactory.NewRawDecbuf(ctx)
	defer runutil.CloseWithErrCapture(&err, &raw, "read local V4 source identity")
	if err := raw.Err(); err != nil {
		return v4LocalSourceIdentity{}, err
	}
	if uint64(raw.Len()) < tocOffset {
		return v4LocalSourceIdentity{}, streamencoding.ErrInvalidSize
	}

	raw.ResetAt(int(indexHeaderTOC.Symbols))
	var symPrefix [12]byte
	raw.ReadInto(symPrefix[:])
	if err := raw.Err(); err != nil {
		return v4LocalSourceIdentity{}, err
	}
	payloadLen := binary.BigEndian.Uint64(symPrefix[0:8])
	symbolCount := binary.BigEndian.Uint32(symPrefix[8:12])
	// Bounds-check payloadLen before computing the CRC offset to prevent uint64 wraparound or negative int offsets.
	if payloadLen < 4 || payloadLen > symbolsBytes-24 {
		return v4LocalSourceIdentity{}, streamencoding.ErrInvalidSize
	}
	crcOff := indexHeaderTOC.Symbols + 8 + payloadLen
	raw.ResetAt(int(crcOff))
	var crcBuf [4]byte
	raw.ReadInto(crcBuf[:])
	if err := raw.Err(); err != nil {
		return v4LocalSourceIdentity{}, err
	}
	id = v4LocalSourceIdentity{
		payloadLen:           payloadLen,
		symbolCount:          symbolCount,
		symbolsPayloadCRC32C: binary.BigEndian.Uint32(crcBuf[:]),
	}

	if indexHeaderVersion == BinaryFormatV1 {
		const minPostingsTail = sparseV2PPOTHeaderLen + sparseV2MinPPOTDirBytes + indexTOCLen // 88
		if tocOffset < indexHeaderTOC.SymbolsEnd+16+minPostingsTail ||
			indexHeaderTOC.PostingsOffsetTable < indexHeaderTOC.SymbolsEnd+16 ||
			indexHeaderTOC.PostingsOffsetTable > tocOffset-minPostingsTail {
			return v4LocalSourceIdentity{}, streamencoding.ErrInvalidSize
		}
		copiedLen := tocOffset - indexHeaderTOC.PostingsOffsetTable
		if copiedLen > math.MaxUint64-indexHeaderTOC.PostingsTableOrigin {
			return v4LocalSourceIdentity{}, streamencoding.ErrInvalidSize
		}

		raw.ResetAt(int(indexHeaderTOC.PostingsOffsetTable))
		var ppotHdr [sparseV2PPOTHeaderLen]byte
		raw.ReadInto(ppotHdr[:])
		if err := raw.Err(); err != nil {
			return v4LocalSourceIdentity{}, err
		}
		dirOffAbs, dirSize, err := streamindex.ReadPPOT0002Header(
			ppotHdr[:], indexHeaderTOC.PostingsTableOrigin, indexHeaderTOC.PostingsTableOrigin+copiedLen,
		)
		if err != nil {
			return v4LocalSourceIdentity{}, err
		}
		dirOffsetRel := dirOffAbs - indexHeaderTOC.PostingsTableOrigin
		dirCRCOff := indexHeaderTOC.PostingsOffsetTable + dirOffsetRel + dirSize - 4
		raw.ResetAt(int(dirCRCOff))
		raw.ReadInto(crcBuf[:])
		if err := raw.Err(); err != nil {
			return v4LocalSourceIdentity{}, err
		}
		id.dirOffsetRel = dirOffsetRel
		id.postingsDirCRC32C = binary.BigEndian.Uint32(crcBuf[:])
	}

	return id, nil
}

func (v *sparseHeaderValidator) validateHeader(hdr SparseHeaderV2) error {
	if v.indexHeaderTOC.IndexVersion != index.FormatV4 {
		return fmt.Errorf("sparse format %d does not match index v%d header", SparseFormatV2, v.indexHeaderTOC.IndexVersion)
	}
	if hdr.SourceBlockID != v.blockID {
		return fmt.Errorf("sparse v2 block ID %s does not match expected %s", hdr.SourceBlockID, v.blockID)
	}
	if hdr.TSDBPostingsEndOffset != v.indexHeaderTOC.PostingsListEnd {
		return errors.New("sparse v2 postings end offset does not match index-header")
	}
	if v.indexHeaderSize < HeaderLen+sparseV2MinV4SymbolsBytes+BinaryTOCLen || uint64(v.indexHeaderSize) > uint64(math.MaxInt) {
		return streamencoding.ErrInvalidSize
	}
	tocOffset := uint64(v.indexHeaderSize - BinaryTOCLen)
	if v.indexHeaderTOC.Symbols < HeaderLen ||
		v.indexHeaderTOC.Symbols > v.indexHeaderTOC.SymbolsEnd ||
		v.indexHeaderTOC.SymbolsEnd > tocOffset {
		return streamencoding.ErrInvalidSize
	}
	symbolsBytes := v.indexHeaderTOC.SymbolsEnd - v.indexHeaderTOC.Symbols
	if symbolsBytes < sparseV2MinV4SymbolsBytes {
		return streamencoding.ErrInvalidSize
	}
	if hdr.HasCompleteTSDBTOC() && hdr.TSDBSeriesOffset-hdr.TSDBSymbolsOffset != symbolsBytes {
		return errors.New("sparse v2 symbols section length does not match local index-header")
	}

	if v.indexHeaderVersion == BinaryFormatV1 {
		const minPostingsTail = sparseV2PPOTHeaderLen + sparseV2MinPPOTDirBytes + indexTOCLen // 88
		const minDirAndTOC = sparseV2MinPPOTDirBytes + indexTOCLen                            // 60
		if hdr.TSDBPostingsOffset != v.indexHeaderTOC.PostingsStart ||
			hdr.TSDBPostingsTableOffset != v.indexHeaderTOC.PostingsTableOrigin {
			return errors.New("sparse v2 postings origin does not match BinaryFormatV1 index-header")
		}
		if tocOffset < v.indexHeaderTOC.SymbolsEnd+16+minPostingsTail ||
			v.indexHeaderTOC.PostingsOffsetTable < v.indexHeaderTOC.SymbolsEnd+16 ||
			v.indexHeaderTOC.PostingsOffsetTable > tocOffset-minPostingsTail {
			return streamencoding.ErrInvalidSize
		}
		copiedLen := tocOffset - v.indexHeaderTOC.PostingsOffsetTable
		if copiedLen > math.MaxUint64-v.indexHeaderTOC.PostingsTableOrigin || hdr.PagesEndRelOffset > copiedLen-minDirAndTOC {
			return streamencoding.ErrInvalidSize
		}
		if hdr.HasCompleteTSDBTOC() && copiedLen != hdr.TSDBIndexSize-hdr.TSDBPostingsTableOffset {
			return errors.New("sparse v2 TSDB index size does not match BinaryFormatV1 index-header")
		}
	}

	id, err := v.loadV4LocalIdentity()
	if err != nil {
		return err
	}
	if hdr.SourceSymbolsPayloadCRC32C != id.symbolsPayloadCRC32C {
		return errors.New("sparse v2 symbols payload checksum does not match local index-header")
	}
	if v.indexHeaderVersion == BinaryFormatV1 {
		if hdr.PagesEndRelOffset != id.dirOffsetRel {
			return errors.New("sparse v2 postings directory offset does not match BinaryFormatV1 index-header")
		}
		if hdr.SourcePostingsDirCRC32C != id.postingsDirCRC32C {
			return errors.New("sparse v2 postings directory checksum does not match BinaryFormatV1 index-header")
		}
	}
	return nil
}

func (v *sparseHeaderValidator) validateLoaded(loaded *LoadedSparseHeader) error {
	if loaded == nil {
		return errors.New("nil sparse index-header")
	}
	if v.indexHeaderTOC.IndexVersion == index.FormatV2 {
		if loaded.SparseFormatVersion != SparseFormatV1 || loaded.TSDBIndexVersion != index.FormatV2 {
			return fmt.Errorf("sparse format %d (index v%d) does not match V2 index-header", loaded.SparseFormatVersion, loaded.TSDBIndexVersion)
		}
		return nil
	}
	if v.indexHeaderTOC.IndexVersion != index.FormatV4 {
		return fmt.Errorf("unsupported index version %d", v.indexHeaderTOC.IndexVersion)
	}
	if loaded.SparseFormatVersion != SparseFormatV2 || loaded.TSDBIndexVersion != index.FormatV4 || loaded.V4Postings == nil {
		return fmt.Errorf("sparse format %d (index v%d) does not match V4 index-header", loaded.SparseFormatVersion, loaded.TSDBIndexVersion)
	}
	id, err := v.loadV4LocalIdentity()
	if err != nil {
		return err
	}
	if loaded.Symbols.PayloadEnd() != 8+id.payloadLen || uint32(loaded.Symbols.Count()) != id.symbolCount {
		return errors.New("sparse v2 symbols header does not match local index-header")
	}
	return nil
}

func initStreamBinaryReaderV4(
	ctx context.Context,
	r *StreamBinaryReader,
	blockID ulid.ULID,
	bkt objstore.InstrumentedBucketReader,
	localBlockDir string,
	localIndexHeaderPath string,
	localSparseHeaderPath string,
	indexHeaderSize int64,
	cfg Config,
	sampling streamindex.SamplingConfig,
	loaded *LoadedSparseHeader,
	l log.Logger,
) (*StreamBinaryReader, error) {
	bucketBlockIndexPath := filepath.Join(blockID.String(), block.IndexFilename)

	if loaded != nil {
		// Step 4: Fast path with valid SparseFormatV2 sidecar (0 remote RPCs in BinaryFormatV2).
		if cfg.Version == BinaryFormatV2 {
			hdr := loaded.HeaderV2
			r.postingsOffsetsDecbufFactory = streamencoding.NewBucketDecbufFactory(bkt, bucketBlockIndexPath)
			r.postingsOffsetsTOC = &TOCCompat{
				IndexVersion:        index.FormatV4,
				Symbols:             hdr.TSDBSymbolsOffset,
				SymbolsEnd:          hdr.TSDBSeriesOffset,
				PostingsListEnd:     hdr.TSDBPostingsEndOffset,
				PostingsOffsetTable: hdr.TSDBPostingsTableOffset,
				PostingsTableOrigin: hdr.TSDBPostingsTableOffset,
				PostingsStart:       hdr.TSDBPostingsOffset,
			}
		} else {
			r.postingsOffsetsDecbufFactory = r.symbolsDecbufFactory
			r.postingsOffsetsTOC = r.symbolsTOC
		}

		// Step 6: VerifyOnLoad checks local index-header symbols and (on V1) local PPOT0002 CRC32C.
		if cfg.VerifyOnLoad {
			symCount, symOffsets, symPayloadEnd, err := streamindex.SparseValuesFromV4SymbolsTableWithPayloadEnd(
				ctx, r.symbolsDecbufFactory, int(r.symbolsTOC.Symbols), int(r.symbolsTOC.SymbolsEnd), true,
			)
			if err != nil {
				return nil, fmt.Errorf("verify local V4 symbols table: %w", err)
			}
			verifiedSyms, err := streamindex.NewSparseSymbolsWithPayloadEnd(symCount, symOffsets, symPayloadEnd)
			if err != nil {
				return nil, fmt.Errorf("build verified V4 sparse symbols: %w", err)
			}
			if !verifiedSyms.Equal(loaded.Symbols) || verifiedSyms.PayloadEnd() != loaded.Symbols.PayloadEnd() {
				return nil, errors.New("sparse v2 symbols directory does not match verified local index-header")
			}
			if cfg.Version == BinaryFormatV1 {
				if err := streamindex.VerifyPPOT0002HeaderAndDirectoryCRC(
					ctx, r.postingsOffsetsDecbufFactory, r.postingsOffsetsTOC.PostingsOffsetTable,
					r.postingsOffsetsTOC.PostingsTableOrigin, r.postingsOffsetsTOC.PostingsListEnd,
				); err != nil {
					return nil, fmt.Errorf("verify local V4 postings directory: %w", err)
				}
			}
		}
	} else {
		// Step 5: Reconstruct SparseFormatV2 once from embedded V4 directories and persist locally.
		reconstructed, postingsFactory, postingsTOC, err := reconstructSparseHeaderV2(
			ctx,
			r.symbolsTOC,
			r.symbolsDecbufFactory,
			blockID,
			bkt,
			localBlockDir,
			localIndexHeaderPath,
			localSparseHeaderPath,
			indexHeaderSize,
			cfg,
			sampling,
			l,
		)
		if err != nil {
			return nil, err
		}
		loaded = reconstructed
		r.postingsOffsetsDecbufFactory = postingsFactory
		r.postingsOffsetsTOC = postingsTOC
	}

	var err error
	r.postingsOffsetTable, err = streamindex.NewPostingsOffsetsTableV4FromDirectory(
		r.postingsOffsetsDecbufFactory,
		r.postingsOffsetsTOC.PostingsOffsetTable,
		r.postingsOffsetsTOC.PostingsTableOrigin,
		loaded.V4Postings,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize V4 postings offset table reader: %w", err)
	}
	r.symbolsTable, err = streamindex.NewSymbolsTableReader(
		index.FormatV4,
		r.symbolsDecbufFactory,
		int(r.symbolsTOC.Symbols),
		loaded.Symbols,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize symbols table reader: %w", err)
	}
	r.nameSymbols = loaded.NameSymbols
	return r, nil
}

func reconstructSparseHeaderV2(
	ctx context.Context,
	symbolsTOC *TOCCompat,
	symbolsFactory streamencoding.DecbufFactory,
	blockID ulid.ULID,
	bkt objstore.InstrumentedBucketReader,
	localBlockDir string,
	localIndexHeaderPath string,
	localSparseHeaderPath string,
	indexHeaderSize int64,
	cfg Config,
	sampling streamindex.SamplingConfig,
	l log.Logger,
) (
	loaded *LoadedSparseHeader,
	postingsFactory streamencoding.DecbufFactory,
	postingsTOC *TOCCompat,
	err error,
) {
	spanLog, ctx, finish := newSetupSpan(ctx, l, cfg, "indexheader.buildSparseHeaderV2FromV4Index")
	defer finish()
	start := time.Now()

	symCount, symOffsets, symPayloadEnd, err := streamindex.SparseValuesFromV4SymbolsTableWithPayloadEnd(
		ctx, symbolsFactory, int(symbolsTOC.Symbols), int(symbolsTOC.SymbolsEnd), cfg.VerifyOnLoad,
	)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("load embedded symbol directory: %w", err)
	}
	symPayloadCRC, err := readV4SymbolsPayloadCRC32C(ctx, symbolsFactory, symbolsTOC.Symbols, symbolsTOC.SymbolsEnd, symPayloadEnd)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("read embedded symbols payload CRC: %w", err)
	}
	sparseSymbols, err := streamindex.NewSparseSymbolsWithPayloadEnd(symCount, symOffsets, symPayloadEnd)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("build embedded symbol offsets: %w", err)
	}
	symbolsTable, err := streamindex.NewSymbolsTableReader(index.FormatV4, symbolsFactory, int(symbolsTOC.Symbols), sparseSymbols)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to initialize symbols table reader: %w", err)
	}

	var (
		headerBase SparseHeaderV2
		encOpts    streamindex.PostingsV4EncodeOptions
		cleanupFn  func()
	)
	defer func() {
		if cleanupFn != nil {
			cleanupFn()
		}
	}()

	if cfg.Version == BinaryFormatV2 {
		bucketBlockIndexPath := filepath.Join(blockID.String(), block.IndexFilename)
		postingsFactory = streamencoding.NewBucketDecbufFactory(bkt, bucketBlockIndexPath)

		// Bypass CachingBucket for one-time sidecar reconstruction so we do not pollute block caches.
		uncachedCtx := bucketcache.WithSkipCacheLookup(ctx)
		uncachedCtx = bucketcache.WithSkipCacheStore(uncachedCtx)

		indexAttrs, err := bkt.Attributes(uncachedCtx, bucketBlockIndexPath)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("get index file attributes: %w", err)
		}
		if indexAttrs.Size < sparseV2MinTSDBIndexSize || uint64(indexAttrs.Size) > uint64(math.MaxInt) {
			return nil, nil, nil, streamencoding.ErrInvalidSize
		}
		postingsTOC, err = TOCFromBucketTSDBIndex(uncachedCtx, bkt, bucketBlockIndexPath, indexAttrs)
		if err != nil {
			return nil, nil, nil, err
		}
		if postingsTOC.IndexVersion != index.FormatV4 {
			return nil, nil, nil, fmt.Errorf("bucket index version %d does not match local V4 index-header", postingsTOC.IndexVersion)
		}

		tableEnd := uint64(indexAttrs.Size) - indexTOCLen
		ppotHdr, err := fetchRange(uncachedCtx, bkt, bucketBlockIndexPath, int64(postingsTOC.PostingsTableOrigin), sparseV2PPOTHeaderLen)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("read remote PPOT0002 header: %w", err)
		}
		dirOff, dirSize, err := streamindex.ReadPPOT0002Header(ppotHdr, postingsTOC.PostingsTableOrigin, tableEnd)
		if err != nil {
			return nil, nil, nil, err
		}

		var dirReader io.ReaderAt
		const maxInMemDirBytes = 1 << 20
		if dirSize <= maxInMemDirBytes {
			dirBytes, err := fetchRange(uncachedCtx, bkt, bucketBlockIndexPath, int64(dirOff), int64(dirSize))
			if err != nil {
				return nil, nil, nil, fmt.Errorf("read remote PPOT0002 directory: %w", err)
			}
			dirReader = bytes.NewReader(dirBytes)
		} else {
			tmpDirFile, tmpErr := os.CreateTemp(localBlockDir, "ppot-dir-*.tmp")
			if tmpErr != nil {
				// Fallback to in-memory if local disk cannot create a temporary file.
				dirBytes, err := fetchRange(uncachedCtx, bkt, bucketBlockIndexPath, int64(dirOff), int64(dirSize))
				if err != nil {
					return nil, nil, nil, fmt.Errorf("read remote PPOT0002 directory: %w", err)
				}
				dirReader = bytes.NewReader(dirBytes)
			} else {
				tmpDirPath := tmpDirFile.Name()
				cleanupFn = func() {
					_ = tmpDirFile.Close()
					_ = os.Remove(tmpDirPath)
				}
				rc, err := bkt.GetRange(uncachedCtx, bucketBlockIndexPath, int64(dirOff), int64(dirSize))
				if err != nil {
					return nil, nil, nil, fmt.Errorf("get remote PPOT0002 directory: %w", err)
				}
				copied, copyErr := io.Copy(tmpDirFile, rc)
				closeErr := rc.Close()
				if copyErr != nil {
					return nil, nil, nil, fmt.Errorf("stream remote PPOT0002 directory: %w", copyErr)
				}
				if closeErr != nil {
					return nil, nil, nil, fmt.Errorf("close remote PPOT0002 directory stream: %w", closeErr)
				}
				if uint64(copied) != dirSize {
					return nil, nil, nil, fmt.Errorf("short read of remote PPOT0002 directory: got %d, want %d", copied, dirSize)
				}
				dirReader = tmpDirFile
			}
		}

		headerBase = SparseHeaderV2{
			SparseFormatVersion:        SparseFormatV2,
			TSDBIndexVersion:           index.FormatV4,
			HeaderFlags:                SparseHeaderV2FlagCompleteTSDBTOC,
			SymbolSamplingFactor:       sparseV2SymbolSamplingFactor,
			TSDBIndexSize:              uint64(indexAttrs.Size),
			TSDBSymbolsOffset:          postingsTOC.Symbols,
			TSDBSeriesOffset:           postingsTOC.SymbolsEnd,
			TSDBPostingsOffset:         postingsTOC.PostingsStart,
			TSDBPostingsEndOffset:      postingsTOC.PostingsListEnd,
			TSDBPostingsTableOffset:    postingsTOC.PostingsTableOrigin,
			SourceBlockID:              blockID,
			SourceSymbolsPayloadCRC32C: symPayloadCRC,
		}
		encOpts = streamindex.PostingsV4EncodeOptions{
			DirReader:           dirReader,
			DirSize:             dirSize,
			PostingsStart:       postingsTOC.PostingsStart,
			PostingsTableOrigin: postingsTOC.PostingsTableOrigin,
			DirOffsetInTSDB:     dirOff,
			TargetSampleFactor:  sparseV2MinPostingsSampleFactor,
			PageReader:          nil, // Never issue per-group Page-0 RPCs on remote fallback.
			StrictPage0:         false,
			SymbolsTable:        symbolsTable,
		}
	} else {
		// Local BinaryFormatV1 fallback: read PPOT0002 and local Page 0s directly from index-header.
		postingsFactory = symbolsFactory
		postingsTOC = symbolsTOC

		hdrFile, err := os.Open(localIndexHeaderPath)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("open local BinaryFormatV1 index-header: %w", err)
		}
		cleanupFn = func() { _ = hdrFile.Close() }

		if indexHeaderSize < HeaderLen+sparseV2MinV4SymbolsBytes+BinaryTOCLen {
			return nil, nil, nil, streamencoding.ErrInvalidSize
		}
		tocOffset := uint64(indexHeaderSize - BinaryTOCLen)
		if postingsTOC.PostingsOffsetTable > tocOffset || tocOffset-postingsTOC.PostingsOffsetTable < sparseV2PPOTHeaderLen {
			return nil, nil, nil, streamencoding.ErrInvalidSize
		}
		copiedLen := tocOffset - postingsTOC.PostingsOffsetTable
		if copiedLen > math.MaxUint64-postingsTOC.PostingsTableOrigin {
			return nil, nil, nil, streamencoding.ErrInvalidSize
		}
		var ppotHdr [sparseV2PPOTHeaderLen]byte
		if err := readFullAt(hdrFile, ppotHdr[:], int64(postingsTOC.PostingsOffsetTable)); err != nil {
			return nil, nil, nil, fmt.Errorf("read local PPOT0002 header: %w", err)
		}
		localEndOrigin := postingsTOC.PostingsTableOrigin + copiedLen
		dirOffAbs, dirSize, err := streamindex.ReadPPOT0002Header(ppotHdr[:], postingsTOC.PostingsTableOrigin, localEndOrigin)
		if err != nil {
			return nil, nil, nil, err
		}
		dirOffLocal := postingsTOC.PostingsOffsetTable + (dirOffAbs - postingsTOC.PostingsTableOrigin)

		// Extract the trailing 52-byte TSDB TOC copied at [fileSize-72 : fileSize-20) to set CompleteTSDBTOC = 1.
		headerBase = SparseHeaderV2{
			SparseFormatVersion:        SparseFormatV2,
			TSDBIndexVersion:           index.FormatV4,
			SymbolSamplingFactor:       sparseV2SymbolSamplingFactor,
			TSDBPostingsOffset:         postingsTOC.PostingsStart,
			TSDBPostingsEndOffset:      postingsTOC.PostingsListEnd,
			TSDBPostingsTableOffset:    postingsTOC.PostingsTableOrigin,
			SourceBlockID:              blockID,
			SourceSymbolsPayloadCRC32C: symPayloadCRC,
		}
		const minPostingsTail = sparseV2PPOTHeaderLen + sparseV2MinPPOTDirBytes + indexTOCLen // 88
		if copiedLen >= minPostingsTail && postingsTOC.PostingsTableOrigin <= uint64(math.MaxInt)-copiedLen {
			var tsdbTOCBytes [indexTOCLen]byte
			if err := readFullAt(hdrFile, tsdbTOCBytes[:], int64(tocOffset-indexTOCLen)); err == nil {
				if tsdbTOC, tocErr := index.NewTOCFromByteSlice(realByteSlice(tsdbTOCBytes[:])); tocErr == nil {
					if tsdbTOC.Symbols >= index.HeaderLen &&
						tsdbTOC.Series >= tsdbTOC.Symbols &&
						tsdbTOC.Series-tsdbTOC.Symbols >= sparseV2MinV4SymbolsBytes &&
						tsdbTOC.Series-tsdbTOC.Symbols == symbolsTOC.SymbolsEnd-symbolsTOC.Symbols &&
						tsdbTOC.LabelIndices == tsdbTOC.Postings &&
						tsdbTOC.Postings == postingsTOC.PostingsStart &&
						tsdbTOC.LabelIndicesTable == tsdbTOC.PostingsTable &&
						tsdbTOC.PostingsTable == postingsTOC.PostingsTableOrigin &&
						tsdbTOC.PostingsTable == postingsTOC.PostingsListEnd {
						headerBase.HeaderFlags = SparseHeaderV2FlagCompleteTSDBTOC
						headerBase.TSDBIndexSize = postingsTOC.PostingsTableOrigin + copiedLen
						headerBase.TSDBSymbolsOffset = tsdbTOC.Symbols
						headerBase.TSDBSeriesOffset = tsdbTOC.Series
					}
				}
			}
		}

		encOpts = streamindex.PostingsV4EncodeOptions{
			DirReader:           io.NewSectionReader(hdrFile, int64(dirOffLocal), int64(dirSize)),
			DirSize:             dirSize,
			PostingsStart:       postingsTOC.PostingsStart,
			PostingsTableOrigin: postingsTOC.PostingsTableOrigin,
			DirOffsetInTSDB:     dirOffAbs,
			TargetSampleFactor:  sparseV2MinPostingsSampleFactor,
			StrictPage0:         false, // Degrade only corrupt Page-0 groups so query-time reads return ErrInvalidChecksum.
			SymbolsTable:        symbolsTable,
			PageReader: func(_ context.Context, relOffset, size uint64) ([]byte, error) {
				if size > uint64(math.MaxInt) || relOffset > copiedLen || size > copiedLen-relOffset {
					return nil, streamencoding.ErrInvalidSize
				}
				buf := make([]byte, int(size))
				if err := readFullAt(hdrFile, buf, int64(postingsTOC.PostingsOffsetTable+relOffset)); err != nil {
					return nil, err
				}
				return buf, nil
			},
		}
	}

	// Persist reconstructed SparseFormatV2 to disk, falling back to an in-memory buffer ONLY on
	// local output-file write/sync/rename errors (never on source validation or bucket read errors).
	tmpFile, tmpPath, tmpErr := createTempSparseFile(localBlockDir)
	if tmpErr == nil {
		cleanupTmp := true
		defer func() {
			if tmpFile != nil {
				_ = tmpFile.Close()
			}
			if cleanupTmp {
				_ = os.Remove(tmpPath)
			}
		}()

		var writeErr error
		out := &trackedWriteSeeker{w: tmpFile}
		if err := writeSparseHeaderV2(ctx, out, headerBase, sparseSymbols, encOpts); err != nil {
			// Fall back to memory only when the local output file write/seek itself failed.
			if out.err != nil {
				writeErr = out.err
			} else {
				return nil, nil, nil, fmt.Errorf("cannot build V4 sparse index-header: %w", err)
			}
		}
		if writeErr == nil {
			if syncErr := tmpFile.Sync(); syncErr != nil {
				writeErr = syncErr
			}
		}
		if writeErr == nil {
			if closeErr := tmpFile.Close(); closeErr != nil {
				tmpFile = nil
				writeErr = closeErr
			} else {
				tmpFile = nil
			}
		}
		if writeErr == nil {
			if renameErr := os.Rename(tmpPath, localSparseHeaderPath); renameErr != nil {
				writeErr = renameErr
			} else {
				cleanupTmp = false
				loaded, err = loadSparseHeaderFromFile(localSparseHeaderPath, sampling, spanLog)
				if err != nil {
					return nil, nil, nil, fmt.Errorf("load reconstructed V4 sparse index-header: %w", err)
				}
				level.Info(spanLog).Log("msg", "built V4 sparse index-header from embedded directories", "elapsed", time.Since(start))
				return loaded, postingsFactory, postingsTOC, nil
			}
		}
		level.Error(spanLog).Log("msg", "failed to persist V4 sparse index-header to disk; falling back to memory", "err", writeErr)
	} else {
		level.Error(spanLog).Log("msg", "failed to create temp file for V4 sparse index-header; falling back to memory", "err", tmpErr)
	}

	var mem memWriteSeeker
	if err := writeSparseHeaderV2(ctx, &mem, headerBase, sparseSymbols, encOpts); err != nil {
		return nil, nil, nil, fmt.Errorf("cannot build V4 sparse index-header in memory: %w", err)
	}
	loaded, err = loadSparseHeader(mem.buf, sampling, spanLog)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("load reconstructed V4 sparse index-header from memory: %w", err)
	}
	level.Info(spanLog).Log("msg", "built V4 sparse index-header in memory", "elapsed", time.Since(start))
	return loaded, postingsFactory, postingsTOC, nil
}

type trackedWriteSeeker struct {
	w   io.WriteSeeker
	err error
}

func (t *trackedWriteSeeker) Write(p []byte) (int, error) {
	n, err := t.w.Write(p)
	if err != nil {
		t.err = err
	}
	return n, err
}

func (t *trackedWriteSeeker) Seek(offset int64, whence int) (int64, error) {
	pos, err := t.w.Seek(offset, whence)
	if err != nil {
		t.err = err
	}
	return pos, err
}

func (r *StreamBinaryReader) IndexVersion(context.Context) (int, error) {
	return r.symbolsTOC.IndexVersion, nil
}

func (r *StreamBinaryReader) IndexHeaderVersion() int {
	return r.indexHeaderVersion
}

func (r *StreamBinaryReader) PostingsOffset(ctx context.Context, name string, value string) (rng index.Range, returnErr error) {
	if r.postingsOffsetTable.IsRemote() {
		// Only create span if we need to track latency to remote storage.
		var span trace.Span
		ctx, span = tracer.Start(ctx, "PostingsOffset()")
		defer func() {
			span.SetAttributes(
				attribute.String("name", name),
				attribute.String("value", value),
			)
			if returnErr != nil {
				span.RecordError(returnErr)
			}
			span.End()
		}()
	}

	rng, found, err := r.postingsOffsetTable.PostingsOffset(ctx, name, value)
	if err != nil {
		return index.Range{}, err
	}
	if !found {
		return index.Range{}, NotFoundRangeErr
	}
	return rng, nil
}

func (r *StreamBinaryReader) LookupSymbol(_ context.Context, o uint32) (string, error) {
	if s, ok := r.nameSymbols[o]; ok {
		return s, nil
	}

	cacheIndex := o % valueSymbolsCacheSize
	r.valueSymbolsMx.Lock()
	if cached := r.valueSymbols[cacheIndex]; cached.index == o && cached.symbol != "" {
		v := cached.symbol
		r.valueSymbolsMx.Unlock()
		return v, nil
	}
	r.valueSymbolsMx.Unlock()

	s, err := r.symbolsTable.Lookup(o)
	if err != nil {
		return s, err
	}

	r.valueSymbolsMx.Lock()
	r.valueSymbols[cacheIndex].index = o
	r.valueSymbols[cacheIndex].symbol = s
	r.valueSymbolsMx.Unlock()

	return s, nil
}

type cachedLabelNamesSymbolsReader struct {
	labelNames map[uint32]string
	r          streamindex.SymbolsReader
}

func (c cachedLabelNamesSymbolsReader) Close() error {
	return c.r.Close()
}

func (c cachedLabelNamesSymbolsReader) Read(u uint32) (string, error) {
	if s, ok := c.labelNames[u]; ok {
		return s, nil
	}
	return c.r.Read(u)
}

func (r *StreamBinaryReader) SymbolsReader(context.Context) (streamindex.SymbolsReader, error) {
	return cachedLabelNamesSymbolsReader{
		labelNames: r.nameSymbols,
		r:          r.symbolsTable.Reader(),
	}, nil
}

func (r *StreamBinaryReader) LabelValuesOffsets(ctx context.Context, name string, prefix string, filter func(string) bool) (offsets []streamindex.PostingListOffset, returnErr error) {
	if r.postingsOffsetTable.IsRemote() {
		// Only create span if we need to track latency to remote storage.
		var span trace.Span
		ctx, span = tracer.Start(ctx, "LabelValuesOffsets()")
		defer func() {
			span.SetAttributes(
				attribute.String("name", name),
				attribute.String("prefix", prefix),
			)
			if returnErr != nil {
				span.RecordError(returnErr)
			}
			span.End()
		}()
	}
	return r.postingsOffsetTable.LabelValuesOffsets(ctx, name, prefix, filter)
}

func (r *StreamBinaryReader) LabelNames(context.Context) ([]string, error) {
	return r.postingsOffsetTable.LabelNames()
}

func (r *StreamBinaryReader) Close() error {
	merr := multierror.New()
	if r.symbolsDecbufFactory != nil {
		merr.Add(r.symbolsDecbufFactory.Close())
	}
	if r.postingsOffsetsDecbufFactory != nil && r.postingsOffsetsDecbufFactory != r.symbolsDecbufFactory {
		// When both Symbols and Postings offset are read from disk,
		// they use the same DecbufFactory object; avoid double-close.
		merr.Add(r.postingsOffsetsDecbufFactory.Close())
	}
	return merr.Err()
}

// TOC returns the table of contents for the index-header.
func (r *StreamBinaryReader) TOC() *TOCCompat {
	return r.symbolsTOC
}

// EstimatePostings implements streamindex.PostingsEstimator when the index supports it.
func (r *StreamBinaryReader) EstimatePostings(ctx context.Context, name, prefix string, values []string) (streamindex.PostingsEstimate, bool, error) {
	if estimator, ok := r.postingsOffsetTable.(streamindex.PostingsEstimator); ok {
		return estimator.EstimatePostings(ctx, name, prefix, values)
	}
	return streamindex.PostingsEstimate{}, false, ctx.Err()
}

// PostingsOffsetsForValues batches exact lookups when the underlying table supports it.
func (r *StreamBinaryReader) PostingsOffsetsForValues(ctx context.Context, name string, values []string) ([]streamindex.PostingListOffset, bool, error) {
	if batch, ok := r.postingsOffsetTable.(streamindex.PostingsBatchReader); ok {
		return batch.PostingsOffsetsForValues(ctx, name, values)
	}
	return nil, false, ctx.Err()
}

// V4LabelStats returns per-label metadata from the in-memory V4 postings directory without reading value pages.
func (r *StreamBinaryReader) V4LabelStats() ([]streamindex.V4LabelStat, bool) {
	if v4, ok := r.postingsOffsetTable.(interface {
		Directory() *streamindex.SparsePostingsDirectoryV4
	}); ok {
		return v4.Directory().LabelStats(), true
	}
	return nil, false
}
