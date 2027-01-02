// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/thanos-io/thanos/blob/main/pkg/block/indexheader/binary_reader.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Thanos Authors.

package indexheader

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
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

// downloadSparseHeaderToDisk writes the sparse index-header to disk from the bucket if not already on disk.
// It does not load the sparse header values into memory - to do so, use DownloadAndLoadSparseHeader.
//
// It intended for only a best-effort attempt to get the file downloaded during initial lazy reader creation.
// The lazy reader can ignore the failure to find the sparse header on disk or in the bucket
// and later trigger a full rebuild of the sparse header with buildInMemorySparseHeaderFromIndexHeader.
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

	_, err := os.Stat(localSparseHeaderPath)
	if err == nil {
		// The header is already on disk
		return nil
	}

	level.Debug(l).Log("msg", "sparse index-header does not exist on disk; will try bucket")
	bucketSparseHeaderBytes, err := getBucketSparseHeaderBytes(ctx, blockID, bkt, l)
	if err != nil {
		return err
	}

	return atomicfs.CreateFile(localSparseHeaderPath, bytes.NewReader(bucketSparseHeaderBytes))
}

// LoadSparseIndexHeaderFromDisk unmarshalls gzipped proto sparse index-header to the in-memory representation,
// only if the sparse header already exists on disk; otherwise it returns error.
func LoadSparseIndexHeaderFromDisk(
	ctx context.Context,
	blockID ulid.ULID,
	dir string,
	sampling streamindex.SamplingConfig,
	l log.Logger,
) (
	sparseSymbols streamindex.SparseSymbols,
	sparsePostingsOffsets map[string]*streamindex.SparseTableOffsetsForLabel,
	err error,
) {
	spanLog, _ := spanlogger.New(ctx, l, tracer, "indexheader.DownloadAndLoadSparseHeader")
	defer spanLog.Finish()

	localBlockDir := filepath.Join(dir, blockID.String())
	localSparseHeaderPath := filepath.Join(localBlockDir, block.SparseIndexHeaderFilename)

	gzipSparseHeaderBytes, err := os.ReadFile(localSparseHeaderPath)
	if err != nil {
		level.Error(spanLog).Log(
			"msg", "sparse index-header does not exist on disk",
			"err", err,
		)
		return streamindex.SparseSymbols{}, nil, err
	}

	sparseSymbols, sparsePostingsOffsets, err = loadSparseHeader(gzipSparseHeaderBytes, sampling, l)
	if err != nil {
		level.Error(spanLog).Log(
			"msg", "failed to load sparse index-header from disk",
			"err", err,
		)
		return streamindex.SparseSymbols{}, nil, err
	}
	return sparseSymbols, sparsePostingsOffsets, nil
}

// loadSparseHeader converts the gzipped protobuf encoding of the sparse index-header
// into the in-memory representation used by index-header readers.
func loadSparseHeader(gzipSparseHeaderBytes []byte, sampling streamindex.SamplingConfig, l log.Logger) (
	sparseSymbols streamindex.SparseSymbols,
	sparsePostingsOffsets map[string]*streamindex.SparseTableOffsetsForLabel,
	err error,
) {
	sparseHeaderBytes, err := unzipSparseHeader(gzipSparseHeaderBytes, l)
	if err != nil {
		return streamindex.SparseSymbols{}, nil, fmt.Errorf("failed to unzip sparse index-header file: %w", err)
	}

	sparseHeaderProto := &indexheaderpb.Sparse{}
	if err := sparseHeaderProto.Unmarshal(sparseHeaderBytes); err != nil {
		return streamindex.SparseSymbols{}, nil, fmt.Errorf("failed to unmarshall zipped sparse index-header to proto: %w", err)
	}

	sparseSymbols, err = streamindex.SparseSymbolsFromProto(sparseHeaderProto.Symbols)
	if err != nil {
		return streamindex.SparseSymbols{}, nil, fmt.Errorf("failed to initialize in-memory sparse symbols from proto: %w", err)
	}
	sparsePostingsOffsets, err = streamindex.SparsePostingsOffsetsTableFromProto(
		sparseHeaderProto.PostingsOffsetTable, sampling,
	)
	if err != nil {
		return streamindex.SparseSymbols{}, nil, fmt.Errorf("failed to initialize in-memory sparse index-header from proto: %w", err)
	}
	return sparseSymbols, sparsePostingsOffsets, nil
}

// DownloadAndLoadSparseHeader unmarshalls gzipped proto sparse index-header to the in-memory representation,
// after loading from the existing file on disk or downloading the file from the bucket.
//
// The in-memory representation is required to initialize a StreamBinaryReader for querying.
// If this fails, the caller must trigger a full rebuild of the sparse header with buildInMemorySparseHeaderFromIndexHeader.
//
// This method is more efficient than calling downloadSparseHeaderToDisk followed by LoadSparseIndexHeaderFromDisk,
// as it returns the in-memory representation from the bucket directly, rather than writing to disk then reading from disk.
func DownloadAndLoadSparseHeader(
	ctx context.Context,
	blockID ulid.ULID,
	bkt objstore.InstrumentedBucketReader,
	dir string,
	sampling streamindex.SamplingConfig,
	l log.Logger,
) (
	sparseSymbols streamindex.SparseSymbols,
	sparsePostingsOffsets map[string]*streamindex.SparseTableOffsetsForLabel,
	err error,
) {
	spanLog, ctx := spanlogger.New(ctx, l, tracer, "indexheader.DownloadAndLoadSparseHeader")
	defer spanLog.Finish()

	localBlockDir := filepath.Join(dir, blockID.String())
	localSparseHeaderPath := filepath.Join(localBlockDir, block.SparseIndexHeaderFilename)

	// First, try to read sparse index-header gzipped proto from previous write to local disk
	gzipSparseHeaderBytes, err := os.ReadFile(localSparseHeaderPath)
	if err != nil {
		// Not on disk, next try to read from bucket
		level.Info(spanLog).Log(
			"msg", "sparse index-header not found on local disk; will try bucket",
			"path", localSparseHeaderPath, "err", err,
		)
		gzipSparseHeaderBytes, err = getBucketSparseHeaderBytes(ctx, blockID, bkt, l)
		if err != nil {
			// Not present or not readable from bucket either
			if bkt.IsObjNotFoundErr(err) {
				level.Info(spanLog).Log("msg", "sparse index-header not found in bucket")
			} else {
				// Any other error besides object does not exist should be logged at error level
				level.Error(spanLog).Log(
					"msg", "failed to read existing sparse index-header from bucket",
					"err", err,
				)
			}
			return streamindex.SparseSymbols{}, nil, err
		}

		// Successfully read gzipped proto bytes from bucket; attempt to write to disk.
		if err := atomicfs.CreateFile(localSparseHeaderPath, bytes.NewReader(gzipSparseHeaderBytes)); err != nil {
			// Log an error in case there are disk issues, but we can still continue.
			level.Error(spanLog).Log(
				"msg", "failed to write bucket sparse index-header to disk",
				"err", err,
			)
		}
	}

	// If we reach this point, we got the zipped sparse header from disk or bucket.
	// Convert it to the in-memory representation used by index-header readers.
	sparseSymbols, sparsePostingsOffsets, err = loadSparseHeader(gzipSparseHeaderBytes, sampling, l)
	if err != nil {
		level.Error(spanLog).Log(
			"msg", "failed to load sparse index-header",
			"err", err,
		)
		return streamindex.SparseSymbols{}, nil, err
	}
	return sparseSymbols, sparsePostingsOffsets, nil
}

// getBucketSparseHeaderBytes reads the raw sparse header bytes from object storage.
// The bucket reader passed in must be prefixed with the tenant ID TSDB path in the object storage.
// This does not write the header bytes to local disk.
func getBucketSparseHeaderBytes(
	ctx context.Context,
	blockID ulid.ULID,
	bkt objstore.InstrumentedBucketReader,
	l log.Logger,
) ([]byte, error) {
	if bkt == nil {
		return nil, fmt.Errorf("bucket is nil")
	}
	sparseHeaderObjPath := filepath.Join(blockID.String(), block.SparseIndexHeaderFilename)

	// If the BucketReader implementation passed here is a (wrapped) CachingBucket,
	// we do not want to look up or store the sparse header with the cache.
	ctx = bucketcache.WithSkipCacheLookup(ctx)
	ctx = bucketcache.WithSkipCacheStore(ctx)
	reader, err := bkt.ReaderWithExpectedErrs(bkt.IsObjNotFoundErr).Get(ctx, sparseHeaderObjPath)
	if err != nil {
		return nil, err
	}
	defer runutil.CloseWithLogOnErr(l, reader, "failed to close sparse index-header bucket read")

	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	return data, nil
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
// and writes it to disk in the same directory for legacy index formats.
// V4 embeds its directories in the index and does not need a sparse sidecar.
// This can be used to generate sparse headers in components with a full block index on disk:
// classic ingesters, block-builders, and compactors.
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

	indexTOC, err := tocFromDiskTSDBIndex(blockID, dir)
	if err != nil {
		return err
	}

	if indexTOC.IndexVersion == index.FormatV4 {
		// Remove an obsolete derived sidecar if this block directory is being reused.
		if err := os.Remove(sparseHeaderPath); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove obsolete V4 sparse index-header: %w", err)
		}
		return nil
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
		allSymbolsCount, sparseSymbolsOffsets, err := streamindex.SparseValuesFromV4SymbolsTable(
			ctx, symbols.decbufFactory, int(symbols.toc.Symbols), int(symbols.toc.SymbolsEnd), doChecksum,
		)
		if err != nil {
			return streamindex.SparseSymbols{}, nil, err
		}
		sparseSymbols, err = streamindex.NewSparseSymbols(allSymbolsCount, sparseSymbolsOffsets)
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
