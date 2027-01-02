// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/prometheus/prometheus/blob/main/tsdb/index/postings.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Prometheus Authors.

package index

import (
	"context"
	"fmt"
	"hash/crc32"
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/grafana/dskit/runutil"
	"github.com/pkg/errors"
	"github.com/prometheus/prometheus/tsdb/index"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
)

const (
	postingLengthFieldSize = 4
	// CheckContextEveryNIterations is used in some tight loops to check if the context is done.
	CheckContextEveryNIterations = 1024
)

// PostingListOffset contains the start and end offset of a posting list.
// The Start is inclusive and is the byte offset of the number_of_entries field of a posting list.
// The End is exclusive and is typically the byte offset of the CRC32 field.
// The End might be bigger than the actual posting ending, but not larger than the whole index file.
type PostingListOffset struct {
	LabelValue string
	Off        index.Range
}

type PostingsOffsetsTable interface {
	// IsRemote flags if the Postings Offset table is accessed via a bucket reader
	// or other remote storage which may introduce extra read latency;
	// may be used to conditionally enable optimizations or set spans.
	IsRemote() bool

	// PostingsOffset returns the byte range of the postings section for the label with the given name and value.
	// The Start is inclusive and is the byte offset of the number_of_entries field of a posting list.
	// The End is exclusive and is typically the byte offset of the CRC32 field.
	// The End might be bigger than the actual posting ending, but not larger than the whole index file.
	PostingsOffset(ctx context.Context, name string, value string) (rng index.Range, found bool, err error)

	// LabelValuesOffsets returns all postings lists for the label named name that match filter and have the prefix provided.
	// The ranges of each posting list are the same as returned by PostingsOffset.
	// The returned label values are sorted lexicographically (which the same as sorted by posting offset).
	LabelValuesOffsets(ctx context.Context, name, prefix string, filter func(string) bool) ([]PostingListOffset, error)

	// ForEachLabelValueOffset calls collector.Collect for each posting list that LabelValuesOffsets would return, in the same order.
	// Unlike LabelValuesOffsets, it does not collect the label values in a slice.
	ForEachLabelValueOffset(ctx context.Context, name, prefix string, filter func(string) bool, collector LabelValueCollector) error

	// LabelNames returns a sorted list of all label names in this table.
	LabelNames() ([]string, error)

	// PostingsOffsetsInMemSampling returns the inverse of the fraction of postings held in memory.
	// A lower value indicates postings are sampled more frequently.
	PostingsOffsetsInMemSampling() int
}

// LabelValueCollector holds the functions that ForEachLabelValueOffset calls.
type LabelValueCollector struct {
	// MaxValuesHint is called first and only once, with the max possible count of label values
	// which can match the prefix and filter in ForEachLabelValueOffset.
	// This provides the caller an inclusive upper bound for pre-allocation of the data structure
	// which Collect will be used to copy matching values into.
	//
	// The value is estimated from the in-memory sparse header label values without reading the index.
	// If ForEachLabelValueOffset is called with a non-empty prefix,
	// the max value count will be narrowed down with a binary search through the sparse header values.
	// If no prefix is provided, the max value count is the max count of all values for the label.
	MaxValuesHint func(maxValues int)

	// Collect is called for each label value that matches the filter in ForEachLabelValueOffset.
	// Callers must copy the value to retain it; it will be invalidated after Collect returns.
	Collect func(value []byte, off index.Range)
}

func NewPostingsOffsetsTableReader(
	indexVersion int,
	decbufFactory streamencoding.DecbufFactory,
	tableOffset int,
	sparsePostingsOffsets map[string]*SparseTableOffsetsForLabel,
	sparseSampleFactor int,
) (PostingsOffsetsTable, error) {
	_, isRemote := decbufFactory.(*streamencoding.BucketDecbufFactory)

	switch indexVersion {
	case index.FormatV2:
		return &PostingsOffsetsTableV2{
			isRemote:              isRemote,
			decbufFactory:         decbufFactory,
			tableOffset:           tableOffset,
			SparsePostingsOffsets: sparsePostingsOffsets,
			SparseSampleFactor:    sparseSampleFactor,
		}, nil
	}
	return nil, fmt.Errorf("unknown or unsupported index version %v", indexVersion)
}

type PostingsOffsetsTableV2 struct {
	// Map of LabelName to a list of some LabelValues's position in the offset table.
	// The first and last values for each name are always present,
	// we keep only 1/SparseSampleFactor of the rest.
	SparsePostingsOffsets map[string]*SparseTableOffsetsForLabel

	SparseSampleFactor int

	isRemote      bool
	decbufFactory streamencoding.DecbufFactory
	tableOffset   int
}

func (t *PostingsOffsetsTableV2) IsRemote() bool {
	return t.isRemote
}

func (t *PostingsOffsetsTableV2) PostingsOffset(ctx context.Context, name string, value string) (rng index.Range, found bool, err error) {
	e, ok := t.SparsePostingsOffsets[name]
	if !ok {
		return index.Range{}, false, nil
	}

	if value < e.value(0) {
		// The desired value sorts before the first known value.
		return index.Range{}, false, nil
	}

	i := sort.Search(e.numSparseOffsets(), func(i int) bool { return e.value(i) >= value })

	if i == e.numSparseOffsets() {
		// The desired value sorts after the last known value.
		return index.Range{}, false, nil
	}

	if i > 0 && e.value(i) != value {
		// Need to look from previous entry.
		i--
	}

	var d streamencoding.Decbuf
	if t.IsRemote() {
		var sectionEndOffset int
		// In order to correctly set Range.End, we need to read the next entry beyond the one we are looking for.
		// In the worst case where the value is found right before the next (i+1'th) sparse table offset,
		// we need to read the entry that starts at the i+1'th offset. To account for this, we create the reader up to the i+2'th sparse table offset.
		if i+2 < e.numSparseOffsets() {
			sectionEndOffset = e.tableOffset(i + 2)
		} else {
			// Set this to something that will always be greater than the length of the table
			sectionEndOffset = math.MaxInt
		}
		// At this point we know that our value is somewhere between the i-th offset and the next one;
		// we shouldn't need to read/cache bucket ops beyond that.
		d = t.decbufFactory.NewDecbufInSection(ctx, t.tableOffset, e.tableOffset(i), sectionEndOffset)
	} else {
		d = t.decbufFactory.NewDecbufAtUnchecked(ctx, t.tableOffset)
		d.ResetAt(e.tableOffset(i))
	}
	defer runutil.CloseWithErrCapture(&err, &d, "get sparsePostingsOffsets SparseTableOffsets")
	if err := d.Err(); err != nil {
		return index.Range{}, false, err
	}

	nAndNameSize := 0

	for d.Err() == nil {
		// Posting format entry is as follows:
		// │ ┌────────────────────────────────────────┐ │
		// │ │  n = 2 <1b>                            │ │
		// │ ├──────────────────────┬─────────────────┤ │
		// │ │ len(name) <uvarint>  │ name <bytes>    │ │
		// │ ├──────────────────────┼─────────────────┤ │
		// │ │ len(value) <uvarint> │ value <bytes>   │ │
		// │ ├──────────────────────┴─────────────────┤ │
		// │ │  offset <uvarint64>                    │ │
		// │ └────────────────────────────────────────┘ │
		skipNAndName(&d, &nAndNameSize)
		currentValue := d.UvarintStr()
		postingOffset := int64(d.Uvarint64())

		if currentValue > value {
			// There is no entry for value.
			return index.Range{}, false, nil
		}

		if currentValue == value {
			rng := index.Range{Start: postingOffset + postingLengthFieldSize}

			if i+1 == e.numSparseOffsets() {
				// No more sampled offsets for this name.
				rng.End = e.LastValOffset
			} else {
				// There's at least one more value for this name, use that as the end of the range.
				skipNAndName(&d, &nAndNameSize)
				d.SkipUvarintBytes() // Label value.
				postingOffset := int64(d.Uvarint64())
				rng.End = postingOffset - crc32.Size
			}

			if d.Err() != nil {
				return index.Range{}, false, errors.Wrap(d.Err(), "get sparsePostingsOffsets offset entry")
			}

			return rng, true, nil
		}
	}

	if d.Err() != nil {
		return index.Range{}, false, errors.Wrap(d.Err(), "get sparsePostingsOffsets offset entry")
	}

	// If we get to here, there is no entry for value.
	return index.Range{}, false, nil
}

func (t *PostingsOffsetsTableV2) LabelValuesOffsets(ctx context.Context, name, prefix string, filter func(string) bool) ([]PostingListOffset, error) {
	var offsets []PostingListOffset
	err := t.ForEachLabelValueOffset(ctx, name, prefix, filter, LabelValueCollector{
		MaxValuesHint: func(maxValues int) {
			offsets = make([]PostingListOffset, 0, maxValues)
		},
		Collect: func(value []byte, off index.Range) {
			offsets = append(offsets, PostingListOffset{LabelValue: string(value), Off: off})
		},
	})
	if err != nil {
		return nil, err
	}
	return offsets, nil
}

func (t *PostingsOffsetsTableV2) ForEachLabelValueOffset(
	ctx context.Context, name, prefix string, filter func(string) bool, collector LabelValueCollector,
) (err error) {
	e, ok := t.SparsePostingsOffsets[name]
	if !ok {
		return nil
	}
	if e.numSparseOffsets() == 0 {
		return nil
	}

	offsetsStartIdx, offsetsEndIdx := 0, e.numSparseOffsets()
	if prefix != "" {
		offsetsStartIdx, offsetsEndIdx, ok = e.labelValuePrefixOffsets(prefix)
		if !ok {
			return nil
		}
	}
	if collector.MaxValuesHint != nil {
		// Each sampled entry from offsetsStartIdx up to offsetsEndIdx starts a group of at most
		// e.maxValuesBetweenOffsets label values, so the scan calls Collect at most
		// (offsetsEndIdx-offsetsStartIdx)*e.maxValuesBetweenOffsets values.
		// e.MaxValues() is an upper bound for all values of the label, so it also caps that number.
		collector.MaxValuesHint(min((offsetsEndIdx-offsetsStartIdx)*e.maxValuesBetweenOffsets, e.MaxValues()))
	}

	var d streamencoding.Decbuf
	if t.IsRemote() {
		var sectionEndOffset int
		if offsetsEndIdx+1 < e.numSparseOffsets() {
			// We buffer the end with the distance to one more sparse offset in case the last matching entry is right at the end of the section.
			sectionEndOffset = e.tableOffset(offsetsEndIdx + 1)
		} else {
			sectionEndOffset = math.MaxInt
		}
		// For the BucketDecbufFactory, we only read the section we care about to optimize
		// the size of cached GetRange bucket ops.
		d = t.decbufFactory.NewDecbufInSection(ctx, t.tableOffset, e.tableOffset(offsetsStartIdx), sectionEndOffset)
	} else {
		// Don't Crc32 the entire postings offset table, this is very slow
		// so hope any issues were caught at startup.
		d = t.decbufFactory.NewDecbufAtUnchecked(ctx, t.tableOffset)
		d.ResetAt(e.tableOffset(offsetsStartIdx))
	}
	defer runutil.CloseWithErrCapture(&err, &d, "get label values")

	// The last value of a label gets its own sampled offset.
	// If that value matches, then later we should use e.LastValOffset
	// as the end offset of the value instead of reading the next value (because there will be no next value).
	lastValMatches := offsetsEndIdx == e.numSparseOffsets()
	// noMoreMatchesMarkerVal is the value after which we know there are no more matching values.
	// noMoreMatchesMarkerVal itself may or may not match.
	noMoreMatchesMarkerVal := e.value(e.numSparseOffsets() - 1)
	if !lastValMatches {
		noMoreMatchesMarkerVal = e.value(offsetsEndIdx)
	}

	type pEntry struct {
		labelValue      []byte
		off             index.Range
		isLast, matches bool
	}

	var skip int
	// readNextList reads the next posting list into e, copying the value only if it matches filter.
	// It re-uses an existing pEntry in order to not re-allocate its byte slice.
	readNextList := func(e *pEntry) error {
		*e = pEntry{labelValue: e.labelValue[:0]} // Reset e as a fresh pEntry but retain the byte slice.

		if skip == 0 {
			// These are always the same number of bytes, since it's the same label name each time.
			// It's faster to skip than parse.
			skip = d.Len()
			d.Uvarint()          // Keycount.
			d.SkipUvarintBytes() // Label name.
			skip -= d.Len()
		} else {
			d.Skip(skip)
		}

		unsafeValue := yoloString(d.UnsafeUvarintBytes())

		prefixMatches := prefix == "" || strings.HasPrefix(unsafeValue, prefix)
		e.matches = prefixMatches && (filter == nil || filter(unsafeValue))
		e.isLast = unsafeValue == noMoreMatchesMarkerVal || (!prefixMatches && prefix < unsafeValue)

		if e.matches {
			e.labelValue = append(e.labelValue, unsafeValue...) // unsafeValue will be invalidated; copy into e.value.
		}
		// In the postings section of the index the information in each posting list for length and number
		// of entries is redundant, because every entry in the list is a fixed number of bytes (4).
		// So we can omit the first one - length - and return
		// the offset of the number_of_entries field.
		e.off.Start = int64(d.Uvarint64()) + postingLengthFieldSize
		return d.Err()
	}

	var (
		currEntry pEntry
		nextEntry pEntry
		hasNext   bool
	)

	count := 1
	for !currEntry.isLast {
		if count%CheckContextEveryNIterations == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		count++
		// Populate the current list either reading it from the pre-populated "next" or reading it from the index.
		if hasNext {
			currEntry, nextEntry = nextEntry, currEntry // Swap entry vars to re-use without slice re-alloc.
			hasNext = false
		} else {
			if err := readNextList(&currEntry); err != nil {
				return err
			}
		}

		// If the current value matches, we need to also populate its end offset and then call collector.Collect.
		if !currEntry.matches {
			continue
		}
		// We peek at the next list, so we can use its offset as the end offset of the current one.
		if string(currEntry.labelValue) == noMoreMatchesMarkerVal && lastValMatches {
			// There is no next value though. Since we only need the offset, we can use what we have in the sampled postings.
			currEntry.off.End = e.LastValOffset
		} else {
			if err := readNextList(&nextEntry); err != nil {
				return err
			}
			hasNext = true

			// The end we want for the current posting list should be the byte offset of the CRC32 field.
			// The start of the next posting list is the byte offset of the number_of_entries field.
			// Between these two there is the posting list length field of the next list, and the CRC32 of the current list.
			currEntry.off.End = nextEntry.off.Start - crc32.Size - postingLengthFieldSize
		}
		collector.Collect(currEntry.labelValue, currEntry.off)
	}
	return d.Err()
}

func (t *PostingsOffsetsTableV2) LabelNames() ([]string, error) {
	labelNames := make([]string, 0, len(t.SparsePostingsOffsets))
	allPostingsKeyName, _ := index.AllPostingsKey()

	for name := range t.SparsePostingsOffsets {
		if name == allPostingsKeyName {
			continue
		}

		labelNames = append(labelNames, name)
	}

	slices.Sort(labelNames)

	return labelNames, nil
}

func (t *PostingsOffsetsTableV2) PostingsOffsetsInMemSampling() int {
	if t != nil {
		return t.SparseSampleFactor
	}
	return 0
}

func skipNAndName(d *streamencoding.Decbuf, buf *int) {
	if *buf == 0 {
		// Keycount+LabelName are always the same number of bytes,
		// and it's faster to skip than parse.
		*buf = d.Len()
		d.Uvarint()          // Keycount.
		d.SkipUvarintBytes() // Label name.
		*buf -= d.Len()
		return
	}
	d.Skip(*buf)
}
