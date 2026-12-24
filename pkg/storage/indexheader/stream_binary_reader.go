// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/thanos-io/thanos/blob/main/pkg/block/indexheader/binary_reader.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Thanos Authors.

package indexheader

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/multierror"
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
//  2. Reading only the Symbols table from the v1 index-header file format on disk,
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
	// Populated in the constructor by pulling all label names from the Postings Offsets table
	// and performing reverse symbol lookups with the Symbols Table.
	//
	// The reverse lookups require significant I/O on the Symbols Table,
	// which is the reason why reading the Symbols Table from the bucket is not yet supported.
	//
	// Label names account for ~half of all symbol lookups and total size of this table is minimal.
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

	// Ensure full index-header is downloaded to local block directory.
	// If we did not get an existing sparse index-header from disk or bucket,
	// we have to consume the full index-header to build the sparse header.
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
			// Remove any existing index-header versions not required by the current config
			if err = removeIndexHeaders(localBlockDir, headers...); err != nil {
				return fmt.Errorf("failed to remove other index-header versions: %w", err)
			}
			return nil
		}()
		if buildErr != nil {
			return nil, buildErr
		}
	}

	// Initialize the local-disk-backed decbuf factory and read the TOC.
	// The index-header's TOC is also required to build the sparse index-header if one does not already exist.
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

	// If we can't read the index header, or it's an unsupported version for the current config, we need to rebuild it.
	if initialTOCErr != nil || indexHeaderVersion != cfg.Version {
		rebuildErr := func() error {
			spanLog, ctx, finish := newSetupSpan(ctx, l, cfg, "indexheader.rebuildIndexHeader")
			defer finish()

			// TOC read checks CRC32; assume a failure here is due to file corruption or version mismatch.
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

			// fileDecbufFactory may be holding a stale version of the index header, so if we're rebuilding,
			// we close it and open a new one.
			if err := fileDecbufFactory.Close(); err != nil {
				return fmt.Errorf("failed to close index-header file after rebuilding index-header: %w", err)
			}
			fileDecbufFactory = streamencoding.NewFileDecbufFactory(localIndexHeaderPath)

			var tocErr error
			indexHeaderTOC, indexHeaderVersion, tocErr = TOCFromIndexHeader(ctx, castagnoliTable, fileDecbufFactory, l)
			if tocErr != nil {
				// Failure after recreating index-header from bucket; assume this is unrecoverable.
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

	// Everything is now loaded from bucket or disk.
	streamBinaryReader := &StreamBinaryReader{
		sparseSampleFactor: sampling.Factor,
		indexHeaderVersion: indexHeaderVersion,
	}

	// Set up each of the Symbols table and Postings Offsets table readers
	// and their respective table of contents and DecbufFactory implementation.
	// With index-header version 2, the postings offsets table is read from the TSDB index in the bucket.
	// Symbols are always read from disk, so we can assign the TOC and DecbufFactory here already.
	streamBinaryReader.symbolsDecbufFactory = fileDecbufFactory
	streamBinaryReader.symbolsTOC = indexHeaderTOC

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
		// We will read everything from full index-header on disk
		streamBinaryReader.postingsOffsetsDecbufFactory = fileDecbufFactory
		streamBinaryReader.postingsOffsetsTOC = indexHeaderTOC
	}

	var (
		sparseSymbols         streamindex.SparseSymbols
		sparsePostingsOffsets map[string]*streamindex.SparseTableOffsetsForLabel
	)
	sparseHeaderLoaded := false
	if indexHeaderTOC.IndexVersion == index.FormatV4 {
		// V4 carries both directories in the index, so never fetch or create a sparse sidecar.
		allSymbolsCount, sparseSymbolsOffsets, err := streamindex.SparseValuesFromV4SymbolsTable(
			ctx, fileDecbufFactory, int(indexHeaderTOC.Symbols), int(indexHeaderTOC.SymbolsEnd), cfg.VerifyOnLoad,
		)
		if err != nil {
			return nil, fmt.Errorf("load embedded symbol directory: %w", err)
		}
		sparseSymbols, err = streamindex.NewSparseSymbols(allSymbolsCount, sparseSymbolsOffsets)
		if err != nil {
			return nil, fmt.Errorf("build embedded symbol offsets: %w", err)
		}
		sparseHeaderLoaded = true
	} else {
		sparseSymbols, sparsePostingsOffsets, err = DownloadAndLoadSparseHeader(
			ctx, blockID, bkt, dir, sampling, l,
		)
		if err != nil {
			level.Info(spanLog).Log("msg", "failed to load sparse header from local disk or bucket; must recreate")
		} else {
			sparseHeaderLoaded = true
		}
	}

	// Required index-header section(s) are now on disk.
	// If we previously failed to load the sparse index-header, build it now from the index-header.
	// With index-header version 2, the Postings Offsets table is not on disk and is read from the bucket.
	// Bucket reads to build the sparse postings offset table may be slow,
	// so we offload building the sparse index-header to the block builder and compactor.
	if !sparseHeaderLoaded {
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
				// Exhausted all options to load sparse index-header to memory. Not recoverable.
				return fmt.Errorf("cannot build sparse index-header values from full index-header: %w", err)
			}

			level.Info(spanLog).Log("msg", "built sparse index-header values from full index-header",
				"elapsed", time.Since(start),
			)

			// Try to write to disk so we do not have to repeat this all again.
			sparseHeaderProto := &indexheaderpb.Sparse{
				Symbols:             streamindex.SparseSymbolsToProto(sparseSymbols),
				PostingsOffsetTable: streamindex.SparsePostingsOffsetsTableToProto(sparsePostingsOffsets, sampling.Factor),
			}
			localSparseHeaderPath := filepath.Join(localBlockDir, block.SparseIndexHeaderFilename)
			if err = writeSparseHeaderProtoToDisk(localSparseHeaderPath, sparseHeaderProto, l); err != nil {
				// Log an error in case there are disk issues, but we can still continue.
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

	// DecbufFactory and TOC for each section are now assigned according to their configured sources.
	// Finally, initialize the readers for each index-header section.
	if streamBinaryReader.postingsOffsetsTOC.IndexVersion == index.FormatV4 {
		toc := streamBinaryReader.postingsOffsetsTOC
		streamBinaryReader.postingsOffsetTable, err = streamindex.NewPostingsOffsetsTableV4(ctx, streamBinaryReader.postingsOffsetsDecbufFactory, toc.PostingsOffsetTable, toc.PostingsTableOrigin, toc.PostingsStart, toc.PostingsListEnd)
	} else {
		streamBinaryReader.postingsOffsetTable, err = streamindex.NewPostingsOffsetsTableReader(
			streamBinaryReader.postingsOffsetsTOC.IndexVersion,
			streamBinaryReader.postingsOffsetsDecbufFactory,
			int(streamBinaryReader.postingsOffsetsTOC.PostingsOffsetTable),
			sparsePostingsOffsets, sampling.Factor,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to initialize postings offset table reader: %w", err)
	}

	// Preload the symbols cache for all label names in the block.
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
