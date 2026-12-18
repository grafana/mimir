// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/thanos-io/thanos/blob/main/pkg/block/indexheader/binary_reader.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Thanos Authors.

package indexheader

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/runutil"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/thanos-io/objstore"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
	streamindex "github.com/grafana/mimir/pkg/storage/indexheader/index"
	"github.com/grafana/mimir/pkg/storage/indexheader/indexheaderpb"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
	"github.com/grafana/mimir/pkg/storage/tsdb/bucketcache"
	"github.com/grafana/mimir/pkg/util/atomicfs"
	"github.com/grafana/mimir/pkg/util/spanlogger"
)

const gzipMagic0, gzipMagic1 = 0x1f, 0x8b

// LoadedSparseHeader holds the decoded in-memory sparse index-header for either SparseFormatV1 (TSDB v2)
// or SparseFormatV2 (TSDB v4).
type LoadedSparseHeader struct {
	SparseFormatVersion int
	TSDBIndexVersion    int
	HeaderV2            SparseHeaderV2
	Symbols             streamindex.SparseSymbols
	NameSymbols         map[uint32]string
	V2Postings          map[string]*streamindex.SparseTableOffsetsForLabel
	V4Postings          *streamindex.SparsePostingsDirectoryV4
}

// downloadSparseHeaderToDisk writes the sparse index-header to disk from the bucket if not already on disk.
// It performs only a lightweight magic / fixed-header CRC check and does not unmarshal the full file into memory.
func downloadSparseHeaderToDisk(
	ctx context.Context,
	blockID ulid.ULID,
	bkt objstore.InstrumentedBucketReader,
	dir string,
	l log.Logger,
) error {
	spanLog, ctx := spanlogger.New(ctx, l, tracer, "indexheader.DownloadSparseHeaderToDisk")
	defer spanLog.Finish()

	localBlockDir := filepath.Join(dir, blockID.String())
	localSparseHeaderPath := filepath.Join(localBlockDir, block.SparseIndexHeaderFilename)

	if f, err := os.Open(localSparseHeaderPath); err == nil {
		var valid bool
		if stat, statErr := f.Stat(); statErr == nil {
			if valErr := validateSparseHeaderPrefix(f, stat.Size(), blockID); valErr == nil {
				valid = true
			} else {
				level.Info(l).Log("msg", "existing local sparse index-header failed prefix validation; will try bucket", "path", localSparseHeaderPath, "err", valErr)
			}
		}
		_ = f.Close()
		if valid {
			return nil
		}
	}

	level.Debug(l).Log("msg", "sparse index-header does not exist on disk; will try bucket")
	reader, err := openBucketSparseHeader(ctx, blockID, bkt)
	if err != nil {
		return err
	}
	defer runutil.CloseWithLogOnErr(l, reader, "failed to close sparse index-header bucket read")

	// Stream to a unique temporary file and verify the prefix/header before renaming into place.
	tmpFile, tmpPath, err := createTempSparseFile(localBlockDir)
	if err != nil {
		return err
	}
	cleanup := true
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	written, err := io.Copy(tmpFile, reader)
	if err != nil {
		return err
	}
	if err := validateSparseHeaderPrefix(tmpFile, written, blockID); err != nil {
		return fmt.Errorf("invalid sparse index-header downloaded from bucket: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		return err
	}
	if err := tmpFile.Close(); err != nil {
		tmpFile = nil
		return err
	}
	tmpFile = nil

	if err := os.Rename(tmpPath, localSparseHeaderPath); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func validateSparseHeaderPrefix(r io.ReaderAt, fileSize int64, blockID ulid.ULID) error {
	if fileSize < 4 {
		return streamencoding.ErrInvalidSize
	}
	var magic [4]byte
	if err := readFullAt(r, magic[:], 0); err != nil {
		return err
	}
	if binary.BigEndian.Uint32(magic[:]) == MagicSparseIndexHeader {
		return validateSparseHeaderV2Prefix(r, fileSize, blockID)
	}
	if magic[0] == gzipMagic0 && magic[1] == gzipMagic1 {
		return nil
	}
	return fmt.Errorf("unknown sparse index-header magic %#x", binary.BigEndian.Uint32(magic[:]))
}

func validateSparseHeaderV2BlockID(blockID ulid.ULID) func(SparseHeaderV2) error {
	return func(hdr SparseHeaderV2) error {
		if hdr.SourceBlockID != blockID {
			return fmt.Errorf("sparse index-header v2 block ID %s does not match expected %s", hdr.SourceBlockID, blockID)
		}
		return nil
	}
}

// LoadSparseIndexHeaderFromDisk loads an existing on-disk sparse index-header (SparseFormatV1 or SparseFormatV2)
// into memory; returns an error if the file does not exist or fails validation.
func LoadSparseIndexHeaderFromDisk(
	ctx context.Context,
	blockID ulid.ULID,
	dir string,
	sampling streamindex.SamplingConfig,
	l log.Logger,
) (*LoadedSparseHeader, error) {
	spanLog, _ := spanlogger.New(ctx, l, tracer, "indexheader.LoadSparseIndexHeaderFromDisk")
	defer spanLog.Finish()

	localBlockDir := filepath.Join(dir, blockID.String())
	localSparseHeaderPath := filepath.Join(localBlockDir, block.SparseIndexHeaderFilename)

	loaded, err := loadSparseHeaderFromFileWithValidation(localSparseHeaderPath, sampling, 0, validateSparseHeaderV2BlockID(blockID), l)
	if err != nil {
		level.Error(spanLog).Log(
			"msg", "failed to load sparse index-header from disk",
			"err", err,
		)
		return nil, err
	}
	return loaded, nil
}

func loadSparseHeaderFromFile(path string, sampling streamindex.SamplingConfig, l log.Logger) (*LoadedSparseHeader, error) {
	return loadSparseHeaderFromFileWithValidation(path, sampling, 0, nil, l)
}

func loadSparseHeaderFromFileWithValidation(
	path string,
	sampling streamindex.SamplingConfig,
	expectedFormat int,
	validateHeader func(SparseHeaderV2) error,
	l log.Logger,
) (*LoadedSparseHeader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	stat, err := f.Stat()
	if err != nil {
		return nil, err
	}
	return loadSparseHeaderFromReaderAt(f, stat.Size(), sampling, expectedFormat, validateHeader, l)
}

func loadSparseHeader(data []byte, sampling streamindex.SamplingConfig, l log.Logger) (*LoadedSparseHeader, error) {
	return loadSparseHeaderFromReaderAt(bytes.NewReader(data), int64(len(data)), sampling, 0, nil, l)
}

func loadSparseHeaderFromReaderAt(
	r io.ReaderAt,
	fileSize int64,
	sampling streamindex.SamplingConfig,
	expectedFormat int,
	validateHeader func(SparseHeaderV2) error,
	l log.Logger,
) (*LoadedSparseHeader, error) {
	if fileSize < 4 {
		return nil, streamencoding.ErrInvalidSize
	}
	var magic [4]byte
	if err := readFullAt(r, magic[:], 0); err != nil {
		return nil, err
	}
	if binary.BigEndian.Uint32(magic[:]) == MagicSparseIndexHeader {
		if expectedFormat != 0 && expectedFormat != SparseFormatV2 {
			return nil, fmt.Errorf("sparse format %d does not match expected format %d", SparseFormatV2, expectedFormat)
		}
		return loadSparseHeaderV2(r, fileSize, sampling, validateHeader)
	}
	if magic[0] == gzipMagic0 && magic[1] == gzipMagic1 {
		if expectedFormat != 0 && expectedFormat != SparseFormatV1 {
			return nil, fmt.Errorf("sparse format %d does not match expected format %d", SparseFormatV1, expectedFormat)
		}
		raw, err := io.ReadAll(io.NewSectionReader(r, 0, fileSize))
		if err != nil {
			return nil, err
		}
		return loadSparseHeaderV1(raw, sampling, l)
	}
	return nil, fmt.Errorf("unknown sparse index-header magic %#x", binary.BigEndian.Uint32(magic[:]))
}

func loadSparseHeaderV1(
	gzipSparseHeaderBytes []byte,
	sampling streamindex.SamplingConfig,
	l log.Logger,
) (*LoadedSparseHeader, error) {
	sparseHeaderBytes, err := unzipSparseHeader(gzipSparseHeaderBytes, l)
	if err != nil {
		return nil, fmt.Errorf("failed to unzip sparse index-header file: %w", err)
	}

	sparseHeaderProto := &indexheaderpb.Sparse{}
	if err := sparseHeaderProto.Unmarshal(sparseHeaderBytes); err != nil {
		return nil, fmt.Errorf("failed to unmarshall zipped sparse index-header to proto: %w", err)
	}

	sparseSymbols, err := streamindex.SparseSymbolsFromProto(sparseHeaderProto.Symbols)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize in-memory sparse symbols from proto: %w", err)
	}
	sparsePostingsOffsets, err := streamindex.SparsePostingsOffsetsTableFromProto(
		sparseHeaderProto.PostingsOffsetTable, sampling,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize in-memory sparse index-header from proto: %w", err)
	}
	return &LoadedSparseHeader{
		SparseFormatVersion: SparseFormatV1,
		TSDBIndexVersion:    index.FormatV2,
		Symbols:             sparseSymbols,
		V2Postings:          sparsePostingsOffsets,
	}, nil
}

func loadSparseHeaderV2(
	r io.ReaderAt,
	fileSize int64,
	sampling streamindex.SamplingConfig,
	validateHeader func(SparseHeaderV2) error,
) (*LoadedSparseHeader, error) {
	if fileSize < SparseHeaderV2MinFileSize {
		return nil, streamencoding.ErrInvalidSize
	}
	var hdrBuf [SparseHeaderV2FixedLen]byte
	if err := readFullAt(r, hdrBuf[:], 0); err != nil {
		return nil, err
	}
	hdr, err := DecodeSparseHeaderV2(hdrBuf[:], uint64(fileSize))
	if err != nil {
		return nil, err
	}
	if validateHeader != nil {
		if err := validateHeader(hdr); err != nil {
			return nil, err
		}
	}

	// Section 1: SymbolsDirectory (always uncompressed).
	sec1, err := openSparseV2Section(r, hdr.SymbolsSectionOffset, hdr.SymbolsSectionLength, SparseSectionSymbolsDirectory)
	if err != nil {
		return nil, fmt.Errorf("open symbols directory section: %w", err)
	}
	defer sec1.Close()

	var maxPayloadEnd uint64
	if hdr.HasCompleteTSDBTOC() {
		// Reserve 16B for the 4B payload CRC + >= 12B embedded V4 symbol directory.
		maxPayloadEnd = (hdr.TSDBSeriesOffset - hdr.TSDBSymbolsOffset) - 16
	}
	sparseSymbols, decoded1, err := streamindex.DecodeSymbolsDirectory(sec1.Reader(), sec1.UncompressedLength(), maxPayloadEnd)
	if err != nil {
		return nil, fmt.Errorf("decode symbols directory section: %w", err)
	}
	if err := sec1.VerifyEOFAndCRC(decoded1); err != nil {
		return nil, fmt.Errorf("verify symbols directory section: %w", err)
	}

	// Section 2: PostingsV4Paged (None or S2).
	sec2, err := openSparseV2Section(r, hdr.PostingsSectionOffset, hdr.PostingsSectionLength, SparseSectionPostingsV4Paged)
	if err != nil {
		return nil, fmt.Errorf("open postings v4 section: %w", err)
	}
	defer sec2.Close()

	v4Dir, nameSymbols, decoded2, err := streamindex.DecodePostingsV4Paged(
		sec2.Reader(),
		streamindex.PostingsV4DecodeParams{
			UncompressedLen:          sec2.UncompressedLength(),
			Compressed:               sec2.Codec() == SparseCodecS2,
			SymbolCount:              uint32(sparseSymbols.Count()),
			PostingsSamplingFactor:   hdr.PostingsSamplingFactor,
			TSDBPostingsOffset:       hdr.TSDBPostingsOffset,
			TSDBPostingsEndOffset:    hdr.TSDBPostingsEndOffset,
			GroupCount:               hdr.GroupCount,
			TotalSpans:               hdr.TotalSpans,
			TotalUnpackedStringBytes: hdr.TotalUnpackedStringBytes,
			PagesEndRelOffset:        hdr.PagesEndRelOffset,
		},
		sampling,
	)
	if err != nil {
		return nil, fmt.Errorf("decode postings v4 section: %w", err)
	}
	if err := sec2.VerifyEOFAndCRC(decoded2); err != nil {
		return nil, fmt.Errorf("verify postings v4 section: %w", err)
	}

	return &LoadedSparseHeader{
		SparseFormatVersion: SparseFormatV2,
		TSDBIndexVersion:    index.FormatV4,
		HeaderV2:            hdr,
		Symbols:             sparseSymbols,
		NameSymbols:         nameSymbols,
		V4Postings:          v4Dir,
	}, nil
}

// DownloadAndLoadSparseHeader loads the sparse index-header (SparseFormatV1 or SparseFormatV2)
// from local disk or object storage into memory.
func DownloadAndLoadSparseHeader(
	ctx context.Context,
	blockID ulid.ULID,
	bkt objstore.InstrumentedBucketReader,
	dir string,
	sampling streamindex.SamplingConfig,
	l log.Logger,
) (*LoadedSparseHeader, error) {
	spanLog, ctx := spanlogger.New(ctx, l, tracer, "indexheader.DownloadAndLoadSparseHeader")
	defer spanLog.Finish()

	localBlockDir := filepath.Join(dir, blockID.String())
	localSparseHeaderPath := filepath.Join(localBlockDir, block.SparseIndexHeaderFilename)

	validateHdr := validateSparseHeaderV2BlockID(blockID)
	loaded, err := loadSparseHeaderFromFileWithValidation(localSparseHeaderPath, sampling, 0, validateHdr, l)
	if err == nil {
		return loaded, nil
	}

	level.Info(spanLog).Log(
		"msg", "sparse index-header not usable from local disk; will try bucket",
		"path", localSparseHeaderPath, "err", err,
	)
	return downloadAndLoadSparseHeaderFromBucket(ctx, blockID, bkt, localBlockDir, sampling, 0, validateHdr, nil, spanLog)
}

func downloadAndLoadSparseHeaderFromBucket(
	ctx context.Context,
	blockID ulid.ULID,
	bkt objstore.InstrumentedBucketReader,
	localBlockDir string,
	sampling streamindex.SamplingConfig,
	expectedFormat int,
	validateHeader func(SparseHeaderV2) error,
	validateLoaded func(*LoadedSparseHeader) error,
	l log.Logger,
) (*LoadedSparseHeader, error) {
	reader, err := openBucketSparseHeader(ctx, blockID, bkt)
	if err != nil {
		if bkt != nil && bkt.IsObjNotFoundErr(err) {
			level.Info(l).Log("msg", "sparse index-header not found in bucket")
		} else {
			level.Error(l).Log("msg", "failed to read existing sparse index-header from bucket", "err", err)
		}
		return nil, err
	}

	localSparseHeaderPath := filepath.Join(localBlockDir, block.SparseIndexHeaderFilename)
	tmpFile, tmpPath, tmpErr := createTempSparseFile(localBlockDir)
	if tmpErr != nil {
		// Cannot create temp file on local disk (e.g. EROFS/ENOSPC): decode directly in memory from reader.
		level.Error(l).Log("msg", "failed to create temp file for bucket sparse index-header", "err", tmpErr)
		data, readErr := readAllAndClose(reader, l)
		if readErr != nil {
			return nil, readErr
		}
		loaded, loadErr := loadSparseHeaderFromReaderAt(bytes.NewReader(data), int64(len(data)), sampling, expectedFormat, validateHeader, l)
		if loadErr != nil {
			return nil, loadErr
		}
		if validateLoaded != nil {
			if valErr := validateLoaded(loaded); valErr != nil {
				return nil, valErr
			}
		}
		return loaded, nil
	}

	cleanup := true
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	written, copyErr := io.Copy(tmpFile, reader)
	runutil.CloseWithLogOnErr(l, reader, "failed to close sparse index-header bucket read")
	if copyErr != nil {
		// A mid-write disk error may have consumed the non-seekable bucket stream; retry once in memory.
		_ = tmpFile.Close()
		tmpFile = nil
		_ = os.Remove(tmpPath)
		cleanup = false
		level.Error(l).Log("msg", "failed to write bucket sparse index-header to disk; retrying in memory", "err", copyErr)
		retryReader, retryOpenErr := openBucketSparseHeader(ctx, blockID, bkt)
		if retryOpenErr != nil {
			return nil, copyErr
		}
		data, readErr := readAllAndClose(retryReader, l)
		if readErr != nil {
			return nil, readErr
		}
		loaded, loadErr := loadSparseHeaderFromReaderAt(bytes.NewReader(data), int64(len(data)), sampling, expectedFormat, validateHeader, l)
		if loadErr != nil {
			return nil, loadErr
		}
		if validateLoaded != nil {
			if valErr := validateLoaded(loaded); valErr != nil {
				return nil, valErr
			}
		}
		return loaded, nil
	}

	loaded, loadErr := loadSparseHeaderFromReaderAt(tmpFile, written, sampling, expectedFormat, validateHeader, l)
	if loadErr != nil {
		return nil, loadErr
	}
	if validateLoaded != nil {
		if valErr := validateLoaded(loaded); valErr != nil {
			return nil, valErr
		}
	}

	if err := tmpFile.Sync(); err != nil {
		level.Error(l).Log("msg", "failed to sync bucket sparse index-header to disk", "err", err)
		return loaded, nil
	}
	if err := tmpFile.Close(); err != nil {
		tmpFile = nil
		level.Error(l).Log("msg", "failed to close bucket sparse index-header temp file", "err", err)
		return loaded, nil
	}
	tmpFile = nil

	if err := os.Rename(tmpPath, localSparseHeaderPath); err != nil {
		level.Error(l).Log("msg", "failed to rename bucket sparse index-header onto local path", "err", err)
		return loaded, nil
	}
	cleanup = false
	return loaded, nil
}

func openBucketSparseHeader(
	ctx context.Context,
	blockID ulid.ULID,
	bkt objstore.InstrumentedBucketReader,
) (io.ReadCloser, error) {
	if bkt == nil {
		return nil, fmt.Errorf("bucket is nil")
	}
	sparseHeaderObjPath := filepath.Join(blockID.String(), block.SparseIndexHeaderFilename)

	// Do not look up or store the sparse header in a wrapped CachingBucket.
	ctx = bucketcache.WithSkipCacheLookup(ctx)
	ctx = bucketcache.WithSkipCacheStore(ctx)
	return bkt.ReaderWithExpectedErrs(bkt.IsObjNotFoundErr).Get(ctx, sparseHeaderObjPath)
}

func readAllAndClose(rc io.ReadCloser, l log.Logger) ([]byte, error) {
	defer runutil.CloseWithLogOnErr(l, rc, "failed to close sparse index-header bucket read")
	return io.ReadAll(rc)
}

func createTempSparseFile(dir string) (*os.File, string, error) {
	f, err := os.CreateTemp(dir, block.SparseIndexHeaderFilename+".tmp-*")
	if err != nil {
		return nil, "", err
	}
	return f, f.Name(), nil
}

func unzipSparseHeader(gZippedSparseData []byte, l log.Logger) ([]byte, error) {
	gzipReader, err := gzip.NewReader(bytes.NewReader(gZippedSparseData))
	if err != nil {
		return nil, fmt.Errorf("failed to create sparse index-header gzip reader: %w", err)
	}
	defer runutil.CloseWithLogOnErr(l, gzipReader, "failed to close sparse index-header gzip reader")

	sparseData, err := io.ReadAll(gzipReader)
	if err != nil {
		return nil, fmt.Errorf("failed to unzip sparse index-header: %w", err)
	}

	return sparseData, err
}

// BuildAndWriteSparseHeaderFromTSDBIndex builds the sparse index-header from the full Prometheus block index on disk
// and writes it to disk in the same directory (SparseFormatV1 for V2 indexes, SparseFormatV2 for V4 indexes).
func BuildAndWriteSparseHeaderFromTSDBIndex(
	ctx context.Context,
	blockID ulid.ULID,
	dir string,
	sparseSampleFactor int,
	l log.Logger,
) (err error) {
	blockDir := filepath.Join(dir, blockID.String())
	indexPath := filepath.Join(blockDir, block.IndexFilename)
	sparseHeaderPath := filepath.Join(blockDir, block.SparseIndexHeaderFilename)

	filePoolDecbufFactory := streamencoding.NewFileDecbufFactory(indexPath)
	defer runutil.CloseWithErrCapture(&err, filePoolDecbufFactory, "build sparse index header")

	indexTOC, indexSize, err := tocAndSizeFromDiskTSDBIndex(blockID, dir)
	if err != nil {
		return err
	}

	if indexTOC.IndexVersion == index.FormatV4 {
		return buildAndWriteSparseHeaderV2FromDiskTSDBIndex(ctx, blockID, indexPath, sparseHeaderPath, indexTOC, indexSize, filePoolDecbufFactory, sparseSampleFactor)
	}

	sparseSymbols, sparsePostingsOffsets, err := buildInMemorySparseHeaderFromIndexHeader(
		ctx, sectionSource{indexTOC, filePoolDecbufFactory}, sectionSource{indexTOC, filePoolDecbufFactory}, sparseSampleFactor, false, l,
	)
	if err != nil {
		return fmt.Errorf("cannot build sparse index-header values from full index: %w", err)
	}

	sparseHeaderProto := &indexheaderpb.Sparse{
		Symbols:             streamindex.SparseSymbolsToProto(sparseSymbols),
		PostingsOffsetTable: streamindex.SparsePostingsOffsetsTableToProto(sparsePostingsOffsets, sparseSampleFactor),
	}

	if err := writeSparseHeaderProtoToDisk(sparseHeaderPath, sparseHeaderProto, l); err != nil {
		return fmt.Errorf("failed to write sparse index-header to disk in protobuf format: %w", err)
	}

	return nil
}

func buildAndWriteSparseHeaderV2FromDiskTSDBIndex(
	ctx context.Context,
	blockID ulid.ULID,
	indexPath string,
	sparseHeaderPath string,
	indexTOC *TOCCompat,
	indexSize uint64,
	decbufFactory streamencoding.DecbufFactory,
	sparseSampleFactor int,
) (err error) {
	if indexSize < sparseV2MinTSDBIndexSize || indexSize > uint64(math.MaxInt) {
		return streamencoding.ErrInvalidSize
	}

	symCount, symOffsets, symPayloadEnd, err := streamindex.SparseValuesFromV4SymbolsTableWithPayloadEnd(
		ctx, decbufFactory, int(indexTOC.Symbols), int(indexTOC.SymbolsEnd), false,
	)
	if err != nil {
		return fmt.Errorf("load V4 symbol directory: %w", err)
	}
	sparseSymbols, err := streamindex.NewSparseSymbolsWithPayloadEnd(symCount, symOffsets, symPayloadEnd)
	if err != nil {
		return fmt.Errorf("build V4 sparse symbols: %w", err)
	}
	symbolsTable, err := streamindex.NewSymbolsTableReader(index.FormatV4, decbufFactory, int(indexTOC.Symbols), sparseSymbols)
	if err != nil {
		return fmt.Errorf("init V4 symbols table reader: %w", err)
	}

	indexFile, err := os.Open(indexPath)
	if err != nil {
		return fmt.Errorf("open V4 index file: %w", err)
	}
	defer runutil.CloseWithErrCapture(&err, indexFile, "close V4 index file")

	if indexTOC.SymbolsEnd < indexTOC.Symbols ||
		indexTOC.SymbolsEnd-indexTOC.Symbols < sparseV2MinV4SymbolsBytes ||
		symPayloadEnd < 12 ||
		symPayloadEnd > indexTOC.SymbolsEnd-indexTOC.Symbols-16 {
		return streamencoding.ErrInvalidSize
	}
	var symCRCBuf [4]byte
	if err := readFullAt(indexFile, symCRCBuf[:], int64(indexTOC.Symbols+symPayloadEnd)); err != nil {
		return fmt.Errorf("read V4 symbols payload CRC: %w", err)
	}
	symPayloadCRC := binary.BigEndian.Uint32(symCRCBuf[:])

	var ppotHdr [sparseV2PPOTHeaderLen]byte
	if err := readFullAt(indexFile, ppotHdr[:], int64(indexTOC.PostingsTableOrigin)); err != nil {
		return fmt.Errorf("read PPOT0002 header: %w", err)
	}
	tableEnd := indexSize - indexTOCLen
	dirOff, dirSize, err := streamindex.ReadPPOT0002Header(ppotHdr[:], indexTOC.PostingsTableOrigin, tableEnd)
	if err != nil {
		return err
	}

	headerBase := SparseHeaderV2{
		SparseFormatVersion:        SparseFormatV2,
		TSDBIndexVersion:           index.FormatV4,
		HeaderFlags:                SparseHeaderV2FlagCompleteTSDBTOC,
		SymbolSamplingFactor:       sparseV2SymbolSamplingFactor,
		TSDBIndexSize:              indexSize,
		TSDBSymbolsOffset:          indexTOC.Symbols,
		TSDBSeriesOffset:           indexTOC.SymbolsEnd,
		TSDBPostingsOffset:         indexTOC.PostingsStart,
		TSDBPostingsEndOffset:      indexTOC.PostingsListEnd,
		TSDBPostingsTableOffset:    indexTOC.PostingsTableOrigin,
		SourceBlockID:              blockID,
		SourceSymbolsPayloadCRC32C: symPayloadCRC,
	}

	encOpts := streamindex.PostingsV4EncodeOptions{
		DirReader:           io.NewSectionReader(indexFile, int64(dirOff), int64(dirSize)),
		DirSize:             dirSize,
		PostingsStart:       indexTOC.PostingsStart,
		PostingsTableOrigin: indexTOC.PostingsTableOrigin,
		DirOffsetInTSDB:     dirOff,
		TargetSampleFactor:  sparseSampleFactor,
		StrictPage0:         true,
		SymbolsTable:        symbolsTable,
		PageReader: func(_ context.Context, relOffset, size uint64) ([]byte, error) {
			if size > uint64(math.MaxInt) || relOffset > tableEnd-indexTOC.PostingsTableOrigin || size > (tableEnd-indexTOC.PostingsTableOrigin)-relOffset {
				return nil, streamencoding.ErrInvalidSize
			}
			buf := make([]byte, int(size))
			if err := readFullAt(indexFile, buf, int64(indexTOC.PostingsTableOrigin+relOffset)); err != nil {
				return nil, err
			}
			return buf, nil
		},
	}

	return writeSparseHeaderV2ToDisk(ctx, sparseHeaderPath, headerBase, sparseSymbols, encOpts)
}

func writeSparseHeaderV2ToDisk(
	ctx context.Context,
	path string,
	headerBase SparseHeaderV2,
	sparseSymbols streamindex.SparseSymbols,
	encOpts streamindex.PostingsV4EncodeOptions,
) error {
	tmpFile, tmpPath, err := createTempSparseFile(filepath.Dir(path))
	if err != nil {
		return err
	}
	cleanup := true
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := writeSparseHeaderV2(ctx, tmpFile, headerBase, sparseSymbols, encOpts); err != nil {
		return err
	}
	if err := tmpFile.Sync(); err != nil {
		return err
	}
	if err := tmpFile.Close(); err != nil {
		tmpFile = nil
		return err
	}
	tmpFile = nil
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// readV4SymbolsPayloadCRC32C reads the stored 4-byte Castagnoli CRC32C trailer immediately following
// the V4 symbol payload at symbolsOffset + payloadEnd.
func readV4SymbolsPayloadCRC32C(
	ctx context.Context,
	factory streamencoding.DecbufFactory,
	symbolsOffset, symbolsEnd, payloadEnd uint64,
) (crc uint32, err error) {
	if symbolsEnd < symbolsOffset ||
		symbolsEnd-symbolsOffset < sparseV2MinV4SymbolsBytes ||
		payloadEnd < 12 ||
		payloadEnd > symbolsEnd-symbolsOffset-16 ||
		symbolsOffset > uint64(math.MaxInt)-payloadEnd-4 {
		return 0, streamencoding.ErrInvalidSize
	}
	raw := factory.NewRawDecbuf(ctx)
	defer runutil.CloseWithErrCapture(&err, &raw, "read V4 symbols payload CRC")
	if err := raw.Err(); err != nil {
		return 0, err
	}
	crcOff := symbolsOffset + payloadEnd
	if crcOff+4 > uint64(raw.Len()) {
		return 0, streamencoding.ErrInvalidSize
	}
	raw.ResetAt(int(crcOff))
	var buf [4]byte
	raw.ReadInto(buf[:])
	if err := raw.Err(); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(buf[:]), nil
}

// writeSparseHeaderV2 writes a complete SparseFormatV2 file (160B header + Section 1 + Section 2)
// and patches the fixed header at offset 0 once section sizes and aggregate counts are known.
func writeSparseHeaderV2(
	ctx context.Context,
	out io.WriteSeeker,
	headerBase SparseHeaderV2,
	sparseSymbols streamindex.SparseSymbols,
	encOpts streamindex.PostingsV4EncodeOptions,
) error {
	if headerBase.SourceBlockID == (ulid.ULID{}) {
		return errors.New("missing source block ID in sparse index-header v2")
	}

	var placeholder [SparseHeaderV2FixedLen]byte
	if _, err := out.Write(placeholder[:]); err != nil {
		return err
	}

	// Section 1: SymbolsDirectory (always uncompressed).
	sec1Writer := newSparseV2SectionWriter(out, SparseSectionSymbolsDirectory, false)
	if _, err := streamindex.EncodeSymbolsDirectory(sec1Writer, sparseSymbols); err != nil {
		sec1Writer.releaseS2()
		return err
	}
	sec1Len, _, err := sec1Writer.Close()
	if err != nil {
		return err
	}

	// Section 2: PostingsV4Paged (None < 4 KiB, S2 >= 4 KiB).
	sec2Writer := newSparseV2SectionWriter(out, SparseSectionPostingsV4Paged, true)
	summary, err := streamindex.EncodePostingsV4PagedFromPPOT(ctx, sec2Writer, encOpts)
	if err != nil {
		sec2Writer.releaseS2()
		return err
	}
	sec2Len, _, err := sec2Writer.Close()
	if err != nil {
		return err
	}

	headerBase.SparseFormatVersion = SparseFormatV2
	headerBase.TSDBIndexVersion = index.FormatV4
	headerBase.SymbolSamplingFactor = sparseV2SymbolSamplingFactor
	headerBase.PostingsSamplingFactor = summary.PostingsSamplingFactor
	headerBase.SymbolsSectionOffset = SparseHeaderV2FixedLen
	headerBase.SymbolsSectionLength = sec1Len
	headerBase.PostingsSectionOffset = SparseHeaderV2FixedLen + sec1Len
	headerBase.PostingsSectionLength = sec2Len
	headerBase.GroupCount = summary.GroupCount
	headerBase.TotalSpans = summary.TotalSpans
	headerBase.TotalUnpackedStringBytes = summary.TotalUnpackedStringBytes
	headerBase.PagesEndRelOffset = summary.PagesEndRelOffset
	headerBase.SourcePostingsDirCRC32C = summary.PostingsDirCRC32C

	if _, err := out.Seek(0, io.SeekStart); err != nil {
		return err
	}
	finalHdr := headerBase.MarshalBinary()
	if _, err := out.Write(finalHdr[:]); err != nil {
		return err
	}
	return nil
}

// memWriteSeeker supports writing SparseFormatV2 to memory when local disk writes fail (e.g. ENOSPC/EROFS).
type memWriteSeeker struct {
	buf []byte
	pos int64
}

func (m *memWriteSeeker) Write(p []byte) (int, error) {
	if m.pos < 0 {
		return 0, streamencoding.ErrInvalidSize
	}
	if len(p) == 0 {
		return 0, nil
	}
	if m.pos > int64(math.MaxInt) || int64(len(p)) > int64(math.MaxInt)-m.pos {
		return 0, streamencoding.ErrInvalidSize
	}
	end := int(m.pos) + len(p)
	if end > len(m.buf) {
		oldLen := len(m.buf)
		m.buf = slices.Grow(m.buf, end-oldLen)[:end]
		if int(m.pos) > oldLen {
			clear(m.buf[oldLen:m.pos])
		}
	}
	copy(m.buf[m.pos:end], p)
	m.pos = int64(end)
	return len(p), nil
}

func (m *memWriteSeeker) Seek(offset int64, whence int) (int64, error) {
	var base int64
	switch whence {
	case io.SeekStart:
		base = 0
	case io.SeekCurrent:
		if m.pos < 0 {
			return 0, streamencoding.ErrInvalidSize
		}
		base = m.pos
	case io.SeekEnd:
		base = int64(len(m.buf))
	default:
		return 0, errors.New("invalid seek whence")
	}
	if offset > math.MaxInt64-base {
		return 0, fmt.Errorf("seek offset overflow: %w", streamencoding.ErrInvalidSize)
	}
	next := base + offset
	if next < 0 {
		return 0, errors.New("negative seek offset")
	}
	m.pos = next
	return next, nil
}

type sectionSource struct {
	toc           *TOCCompat
	decbufFactory streamencoding.DecbufFactory
}

func buildInMemorySparseHeaderFromIndexHeader(
	ctx context.Context,
	symbols sectionSource,
	postingsOffsets sectionSource,
	sparseSampleFactor int,
	doChecksum bool,
	l log.Logger,
) (
	sparseSymbols streamindex.SparseSymbols,
	sparsePostingsOffsets map[string]*streamindex.SparseTableOffsetsForLabel,
	err error,
) {
	start := time.Now()
	defer func() {
		if err != nil {
			level.Info(l).Log("msg", "created sparse index-header from full index-header", "elapsed", time.Since(start))
		}
	}()
	level.Info(l).Log("msg", "creating sparse index-header from full index-header")

	if symbols.toc.IndexVersion == index.FormatV4 {
		allSymbolsCount, sparseSymbolsOffsets, payloadEnd, err := streamindex.SparseValuesFromV4SymbolsTableWithPayloadEnd(
			ctx, symbols.decbufFactory, int(symbols.toc.Symbols), int(symbols.toc.SymbolsEnd), doChecksum,
		)
		if err != nil {
			return streamindex.SparseSymbols{}, nil, err
		}
		sparseSymbols, err = streamindex.NewSparseSymbolsWithPayloadEnd(allSymbolsCount, sparseSymbolsOffsets, payloadEnd)
		return sparseSymbols, nil, err
	}

	sparseSymbols, err = streamindex.SparseValuesFromSymbolsTableWithVersion(
		ctx, symbols.decbufFactory, int(symbols.toc.Symbols), doChecksum, symbols.toc.IndexVersion,
	)
	if err != nil {
		return streamindex.SparseSymbols{}, nil, err
	}

	sparsePostingsOffsets, err = streamindex.SparseValuesFromPostingsOffsetsTable(ctx, postingsOffsets.decbufFactory, int(postingsOffsets.toc.PostingsOffsetTable), postingsOffsets.toc.PostingsListEnd, sparseSampleFactor, doChecksum)
	if err != nil {
		return streamindex.SparseSymbols{}, nil, err
	}

	return sparseSymbols, sparsePostingsOffsets, nil
}

func writeSparseHeaderProtoToDisk(path string, sparseHeaders *indexheaderpb.Sparse, l log.Logger) (err error) {
	start := time.Now()
	defer func() {
		if err != nil {
			level.Info(l).Log("msg", "wrote sparse index-header to disk in protobuf format", "elapsed", time.Since(start))
		}
	}()
	level.Info(l).Log("msg", "writing sparse index-header to disk in protobuf format")

	gzipped, err := gzipSparseHeaderProto(sparseHeaders)
	if err != nil {
		return err
	}

	return atomicfs.CreateFile(path, gzipped)
}

// gzipSparseHeaderProto serializes the sparse index-header proto the way it is stored on disk.
func gzipSparseHeaderProto(sparseHeaders *indexheaderpb.Sparse) (*bytes.Buffer, error) {
	out, err := sparseHeaders.Marshal()
	if err != nil {
		return nil, fmt.Errorf("failed to marshall sparse index-header: %w", err)
	}

	gzipped := &bytes.Buffer{}
	gzipWriter := gzip.NewWriter(gzipped)

	if _, err := gzipWriter.Write(out); err != nil {
		return nil, fmt.Errorf("failed to gzip sparse index-header: %w", err)
	}
	if err := gzipWriter.Close(); err != nil {
		return nil, fmt.Errorf("failed to close sparse index-header gzip writer: %w", err)
	}

	return gzipped, nil
}
