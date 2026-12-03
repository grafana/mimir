// SPDX-License-Identifier: AGPL-3.0-only

package indexheader

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/runutil"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/thanos-io/objstore"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
	"github.com/grafana/mimir/pkg/util/filepool"
)

// TOCCompat unifies the Prometheus TSDB index TOC values available from different index types,
// containing only the TOC offsets required for index-header reads of the Symbols and Postings Offsets.
//
// TOCCompat can be built from one of:
//   - Prometheus TSDB block index in object storage
//   - Prometheus TSDB block index on disk
//   - a Mimir index-header on disk (either BinaryFormatV1 or BinaryFormatV2)
//
// Because offsets will differ depending on the source of information (Prometheus TSDB index file vs Mimir block index-header),
// the relevant DecbufFactory gets bundled with TOCCompat in sectionSource when resolving the offsets referenced by TOCCompat.
type TOCCompat struct {
	IndexVersion int

	Symbols uint64

	// SymbolsEnd bounds the V4 symbol payload and its embedded directory.
	SymbolsEnd uint64

	// PostingsListEnd is not a standard part of a block index TOC,
	// but is required by pkg/storage/indexheader/index.PostingOffsetTable
	// to mark the end of the last postings list entry in the index.
	//
	// Supported Prometheus index formats share the postings section layout,
	// in which the end of the Postings list is the beginning of the Label Indices table.
	// Prometheus block index TOC only contains start offsets for sections, not end offsets,
	// so we use Label Indices Table offset as the end bound of the Postings List.
	PostingsListEnd uint64

	// If PostingsOffsetTable is 0, the index or index-header this TOCCompat represents should not be used to resolve postings offsets
	PostingsOffsetTable uint64

	// PostingsTableOrigin is the absolute TSDB offset before copying into an index-header.
	PostingsTableOrigin uint64

	// PostingsStart bounds the original TSDB postings section.
	PostingsStart uint64
}

// TOCFromBucketTSDBIndex builds the TOCCompat from the full Prometheus block index TOC in the bucket.
// This can be used to generate sparse headers in components without a full block index on disk, e.g. store-gateways.
// A plain bucket reader is used rather than a bucket-based Decbuf to reduce object storage operations,
// as the Decbuf interface and implementations are designed for forward scanning.
func TOCFromBucketTSDBIndex(
	ctx context.Context,
	bkt objstore.BucketReader,
	indexPath string,
	indexAttrs objstore.ObjectAttributes,
) (*TOCCompat, error) {
	headerBytes, err := fetchRange(ctx, bkt, indexPath, 0, index.HeaderLen)
	if err != nil {
		return nil, fmt.Errorf("read index file header: %w", err)
	}

	if magic := binary.BigEndian.Uint32(headerBytes[0:4]); magic != index.MagicIndex {
		return nil, fmt.Errorf("invalid magic number %x", magic)
	}

	indexVersion := int(headerBytes[4])
	if indexVersion != index.FormatV2 && indexVersion != index.FormatV4 {
		return nil, fmt.Errorf("unknown or unsupported index format version %d", indexVersion)
	}

	tocBytes, err := fetchRange(ctx, bkt, indexPath, indexAttrs.Size-indexTOCLen-crc32.Size, indexTOCLen+crc32.Size)
	if err != nil {
		return nil, fmt.Errorf("read index TOC: %w", err)
	}

	tsdbTOC, err := index.NewTOCFromByteSlice(realByteSlice(tocBytes))
	if err != nil {
		return nil, fmt.Errorf("parse index TOC: %w", err)
	}

	postingsListEnd := tsdbTOC.LabelIndicesTable
	var symbolsEnd uint64
	if indexVersion == index.FormatV4 {
		symbolsEnd = tsdbTOC.Series
	}

	return &TOCCompat{
		IndexVersion:        indexVersion,
		Symbols:             tsdbTOC.Symbols,
		SymbolsEnd:          symbolsEnd,
		PostingsListEnd:     postingsListEnd,
		PostingsOffsetTable: tsdbTOC.PostingsTable,
		PostingsTableOrigin: tsdbTOC.PostingsTable,
		PostingsStart:       tsdbTOC.Postings,
	}, nil
}

var errInvalidIndexHeaderFormat = errors.New("invalid index-header format")

func isIndexHeaderFormatError(err error) bool {
	return errors.Is(err, errInvalidIndexHeaderFormat) ||
		errors.Is(err, streamencoding.ErrInvalidSize) ||
		errors.Is(err, streamencoding.ErrInvalidChecksum)
}

// TOCFromIndexHeader builds a TOCCompat from the on-disk Mimir BinaryFormatV1 or BinaryFormatV2.
// These formats currently only exist on-disk in the store-gateways.
// The BinaryFormatV1 only has two main sections, which are copies of the Symbols and PostingsOffsets tables,
// and it has a different layout for the header/metadata and TOC.
// This results in different offsets for the relevant sections than a full Prometheus block index in the bucket.
// BinaryFormatV2 does not copy the postings offsets table.
func TOCFromIndexHeader(
	ctx context.Context,
	castagnoliTable *crc32.Table,
	decbufFactory streamencoding.DecbufFactory,
	l log.Logger,
) (toc *TOCCompat, indexHeaderVersion int, err error) {
	// Create a new raw decoding buffer with access to the entire index-header file to
	// read initial version information and the table of contents.
	return tocFromIndexHeaderDecbuf(decbufFactory.NewRawDecbuf(ctx), castagnoliTable, l)
}

func tocFromIndexHeaderFile(
	f *os.File,
	size int64,
	castagnoliTable *crc32.Table,
	l log.Logger,
) (*TOCCompat, int, error) {
	return tocFromIndexHeaderDecbuf(streamencoding.NewRawDecbufFromFile(f, size), castagnoliTable, l)
}

func tocFromIndexHeaderDecbuf(
	decbuf streamencoding.Decbuf,
	castagnoliTable *crc32.Table,
	l log.Logger,
) (toc *TOCCompat, indexHeaderVersion int, err error) {
	defer runutil.CloseWithErrCapture(&err, &decbuf, "index TOC from index header")
	if err = decbuf.Err(); err != nil {
		return nil, 0, fmt.Errorf("cannot create decoding buffer: %w", err)
	}

	// Grab the full length of the index header before we read any of it. This is needed
	// so that we can skip directly to the table of contents at the end of file.
	indexHeaderSize := decbuf.Len()
	magic := decbuf.Be32()
	if err = decbuf.Err(); err != nil {
		return nil, 0, fmt.Errorf("cannot read magic number: %w", err)
	}
	if magic != MagicIndex {
		return nil, 0, fmt.Errorf("%w: invalid magic number %x", errInvalidIndexHeaderFormat, magic)
	}

	level.Debug(l).Log("msg", "index header file size", "bytes", indexHeaderSize)

	indexHeaderVersion = int(decbuf.Byte())
	if err = decbuf.Err(); err != nil {
		return nil, 0, fmt.Errorf("cannot read index header version: %w", err)
	}
	switch indexHeaderVersion {
	case BinaryFormatV1, BinaryFormatV2:
		indexVersion := int(decbuf.Byte())
		if err = decbuf.Err(); err != nil {
			return nil, indexHeaderVersion, fmt.Errorf("cannot read version and index version: %w", err)
		}
		if indexVersion != index.FormatV2 && indexVersion != index.FormatV4 {
			return nil, indexHeaderVersion, fmt.Errorf("%w: unknown or unsupported index format version %d", errInvalidIndexHeaderFormat, indexVersion)
		}

		postingsListEnd := decbuf.Be64()
		if err = decbuf.Err(); err != nil {
			return nil, indexHeaderVersion, fmt.Errorf("cannot read version and index version: %w", err)
		}
		if indexHeaderSize < HeaderLen+BinaryTOCLen {
			return nil, indexHeaderVersion, streamencoding.ErrInvalidSize
		}

		indexHeaderTOCOffset := indexHeaderSize - BinaryTOCLen
		if decbuf.ResetAt(indexHeaderTOCOffset); decbuf.Err() != nil {
			return nil, indexHeaderVersion, decbuf.Err()
		}

		if decbuf.CheckCrc32(castagnoliTable); decbuf.Err() != nil {
			return nil, indexHeaderVersion, decbuf.Err()
		}
		decbuf.ResetAt(indexHeaderTOCOffset)
		symbols := decbuf.Be64()
		postingsOffsetTable := decbuf.Be64()

		if err := decbuf.Err(); err != nil {
			return nil, indexHeaderVersion, err
		}

		// Index-header version of 2 must have a zero-offset postings offset table,
		// all other versions must have a non-zero offset postings offset table.
		if (indexHeaderVersion == BinaryFormatV2) != (postingsOffsetTable == 0) {
			return nil, indexHeaderVersion, fmt.Errorf("%w: index-header format version %d has offset %d for postings offsets table", errInvalidIndexHeaderFormat, indexHeaderVersion, postingsOffsetTable)
		}

		var symbolsEnd uint64
		if indexVersion == index.FormatV4 {
			symbolsEnd = uint64(indexHeaderTOCOffset)
			if indexHeaderVersion == BinaryFormatV1 {
				symbolsEnd = postingsOffsetTable
			}
		}

		var postingsTableOrigin, postingsStart uint64
		if indexVersion == index.FormatV4 && postingsOffsetTable != 0 {
			if postingsOffsetTable > uint64(indexHeaderTOCOffset) || uint64(indexHeaderTOCOffset)-postingsOffsetTable < 16 {
				return nil, indexHeaderVersion, streamencoding.ErrInvalidSize
			}
			decbuf.ResetAt(int(postingsOffsetTable))
			postingsTableOrigin = decbuf.Be64()
			postingsStart = decbuf.Be64()
			if decbuf.Err() != nil {
				return nil, indexHeaderVersion, decbuf.Err()
			}
			postingsOffsetTable += 16
		}
		return &TOCCompat{
			IndexVersion:        indexVersion,
			Symbols:             symbols,
			SymbolsEnd:          symbolsEnd,
			PostingsListEnd:     postingsListEnd,
			PostingsOffsetTable: postingsOffsetTable,
			PostingsTableOrigin: postingsTableOrigin,
			PostingsStart:       postingsStart,
		}, indexHeaderVersion, nil
	default:
		return nil, indexHeaderVersion, fmt.Errorf("%w: unknown or unsupported index header format version %d", errInvalidIndexHeaderFormat, indexHeaderVersion)
	}
}

func fetchRange(ctx context.Context, bkt objstore.BucketReader, objectPath string, offset, length int64) (data []byte, err error) {
	rc, err := bkt.GetRange(ctx, objectPath, offset, length)
	if err != nil {
		return nil, fmt.Errorf("get range [%d, %d): %w", offset, offset+length, err)
	}
	defer runutil.CloseWithErrCapture(&err, rc, "close range reader %s", objectPath)

	data, err = io.ReadAll(rc)
	if err != nil {
		return nil, fmt.Errorf("read range data: %w", err)
	}

	if int64(len(data)) != length {
		return nil, fmt.Errorf("expected %d bytes, got %d", length, len(data))
	}

	return data, err
}

// tocFromDiskTSDBIndex builds a TOCCompat from the full Prometheus block index TOC on disk.
// This can be used to generate sparse headers in components with a full block index on disk:
// classic ingesters, block-builders, and compactors.
func tocFromDiskTSDBIndex(blockID ulid.ULID, dir string) (toc *TOCCompat, err error) {
	localBlockDir := filepath.Join(dir, blockID.String())
	localIndexPath := filepath.Join(localBlockDir, block.IndexFilename)

	f, err := os.Open(localIndexPath) // file will be closed by streamencoding.FileReader wrapper
	if err != nil {
		return nil, fmt.Errorf("cannot open index file: %w", err)
	}
	defer runutil.CloseWithErrCapture(&err, f, "index TOC from block index file")

	stat, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("cannot stat index file: %w", err)
	}
	indexSize := stat.Size()

	indexReader, err := streamencoding.NewFileReader(f, 0, int(indexSize), filepool.SingleFilePoolNoopCloser{})
	if err != nil {
		return nil, fmt.Errorf("cannot create reader at offset 0 from index file: %w", err)
	}
	defer runutil.CloseWithErrCapture(&err, indexReader, "index TOC from block index file")

	magicBytes, err := indexReader.Read(4)
	if err != nil {
		return nil, fmt.Errorf("cannot read magic number bytes: %w", err)
	}

	if magic := binary.BigEndian.Uint32(magicBytes); int(magic) != index.MagicIndex {
		return nil, fmt.Errorf("invalid magic number %x", magic)
	}

	indexVersionByte, err := indexReader.Read(1)
	if err != nil {
		return nil, fmt.Errorf("cannot read index version byte: %w", err)
	}

	indexVersion := int(indexVersionByte[0])
	if indexVersion != index.FormatV2 && indexVersion != index.FormatV4 {
		return nil, fmt.Errorf("unknown or unsupported index format version %d", indexVersion)
	}

	tocStartOffset := indexSize - indexTOCLen - crc32.Size
	tocLen := indexTOCLen + crc32.Size

	if err := indexReader.ResetAt(int(tocStartOffset)); err != nil {
		return nil, fmt.Errorf("cannot reset reader to index TOC offset: %w", err)
	}

	tocBytes, err := indexReader.Read(tocLen)
	if err != nil {
		return nil, fmt.Errorf("cannot read toc bytes: %w", err)
	}

	tsdbTOC, err := index.NewTOCFromByteSlice(realByteSlice(tocBytes))
	if err != nil {
		return nil, fmt.Errorf("parse index TOC: %w", err)
	}

	postingsListEnd := tsdbTOC.LabelIndicesTable
	var symbolsEnd uint64
	if indexVersion == index.FormatV4 {
		symbolsEnd = tsdbTOC.Series
	}

	return &TOCCompat{
		IndexVersion: indexVersion,
		Symbols:      tsdbTOC.Symbols,
		SymbolsEnd:   symbolsEnd,

		PostingsListEnd:     postingsListEnd,
		PostingsOffsetTable: tsdbTOC.PostingsTable,
		PostingsTableOrigin: tsdbTOC.PostingsTable,
		PostingsStart:       tsdbTOC.Postings,
	}, nil

}
