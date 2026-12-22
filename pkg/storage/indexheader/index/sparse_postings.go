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

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
	"github.com/grafana/mimir/pkg/storage/indexheader/indexheaderpb"
)

// SparseTableOffsetsForLabel contains offsets within the Postings Offsets table
// for a sampled set of table entries with the same label name.
//
// This in-memory sampling enables fast in-memory binary search of table entries
// to bound the size of the scans of the full Postings Offset table.
//
// Each entry in the full Postings Offsets table contains a "key": a label (name, value) pair
// and a "value": the start offset in the Postings List for that label (name, value):
// │                    . . .                   │
// │ ┌────────────────────────────────────────┐ │
// │ │  n = 2 <1b>                            │ │
// │ ├──────────────────────┬─────────────────┤ │
// │ │ len(name) <uvarint>  │ name <bytes>    │ │
// │ ├──────────────────────┼─────────────────┤ │
// │ │ len(value) <uvarint> │ value <bytes>   │ │
// │ ├──────────────────────┴─────────────────┤ │
// │ │  offset <uvarint64>                    │ │
// │ └────────────────────────────────────────┘ │
// │                    . . .                   │
// The sampled table offsets do _not_ capture the last "offset" value in the entry, which points to the Postings list.
// They only capture an offset pointing _into_ the Postings Offsets table itself to quickly reach the table entries.
//
// To keep the resident memory footprint and the number of live heap objects low,
// the sampled entries are stored in a pointer-free, columnar layout:
// all sampled values are concatenated into a single byte blob,
// and per-entry data is limited to two uint32s (value end and table offset).
type SparseTableOffsetsForLabel struct {
	// valueBlob holds all sampled label values concatenated in sorted order.
	valueBlob []byte
	// valueEnds holds the end of each sampled value within valueBlob;
	// each value starts where the previous one ends.
	valueEnds []uint32
	// tableOffsets holds, for each sampled entry, its encoded offset within the postings offset table.
	tableOffsets []uint32
	// cardinalityBound is an upper bound for the number of values of the label.
	// It is exact if the table was built from the full postings offsets table.
	cardinalityBound int
	// maxValuesBetweenOffsets is an upper bound for the number of label values
	// from one sampled entry up to, but not including, the next sampled entry.
	maxValuesBetweenOffsets int

	LastValOffset int64
}

// CardinalityBound returns an upper bound for the actual number of values of the label.
//
// The count is exact if the table was built from the full postings offsets table.
//
// If the table was loaded from a sparse header, the count is an upper bound.
// The sparse header samples values where index % sample factor == 0, and MUST retain the last value.
// Example: Sparse sample factor of 8.
// * With 8 actual label values: |0|1|2|3|4|5|6|7|
//   - Value index 0 is sampled. Next sampled would be index 8, which does not exist.
//   - Last value must be sampled, so index 7 is included. Sparse header has 2 sampled values.
//   - ((sampled values-1) * sample factor) + 1 = ((2-1) * 8) + 1 = 9. Over-estimated by 1.
//
// * With 9 actual label values: |0|1|2|3|4|5|6|7|8|
//   - Value index 0 is sampled, then index 8 is sampled.
//   - Last value must be sampled, index 8 is already included. Sparse header has 2 sampled values.
//   - ((sampled values-1) * sample factor) + 1 = ((2-1) * 8) + 1 = 9. Estimate is exact.
//
// * With 10 actual label values: |0|1|2|3|4|5|6|7|8|9|
//   - Value index 0 is sampled, then index 8 is sampled. Next sampled would be index 16, which does not exist.
//   - Last value must be sampled, so index 9 is included. Sparse header has 3 sampled values.
//   - ((sampled values-1) * sample factor) + 1 = ((3-1) * 8) + 1 = 17. Over-estimated by 7.
//
// * Pattern continues: actual=11, estimate=17, over-estimated by 6.
// * ...
// * Until: actual=17, estimate=17, estimate is exact.
// * Pattern repeats: actual=18, estimate=25. Over-estimated by 7. Etc.
//func (e *SparseTableOffsetsForLabel) CardinalityBound() int {
//	return e.cardinalityBound
//}

func (e *SparseTableOffsetsForLabel) numSparseOffsets() int {
	return len(e.tableOffsets)
}

// value returns a string that references memory shared with valueBlob, valid as long as e is alive:
// it's meant for comparisons, callers should copy it (e.g. with strings.Clone) before retaining it.
func (e *SparseTableOffsetsForLabel) value(i int) string {
	start := uint32(0)
	if i > 0 {
		start = e.valueEnds[i-1]
	}
	return yoloString(e.valueBlob[start:e.valueEnds[i]])
}

func (e *SparseTableOffsetsForLabel) tableOffset(i int) int {
	return decodeTableOffset(e.tableOffsets[i])
}

// tableLengthFieldSize is the size of the length field leading each index table:
// a 4-byte big-endian uint32 holding the byte length of the table's content.
const tableLengthFieldSize = 4

// encodeTableOffset converts tableOff, an offset relative to the start of the symbols table
// or the postings offset table, to its in-memory uint32 representation,
// which is relative to the start of the table's content:
//
//	┌──────────┬───────────────────────────────────────┬────────────┐
//	│ len <4b> │ content <len bytes, at most 2^32-1>   │ CRC32 <4b> │
//	└──────────┴───────────────────────────────────────┴────────────┘
//	^          ^                                       ^
//	tableOff 0 tableOff 4                              tableOff 4+len
//	           encoded 0                               encoded len
//
// Every entry starts inside the content, so its encoded offset always fits in uint32,
// while tableOff can be up to 2^32+3 and would not.
// An offset outside these bounds can only come from corrupt data, and returns an error.
func encodeTableOffset(tableOff int64, table string) (uint32, error) {
	offset := tableOff - tableLengthFieldSize
	if offset < 0 || offset > math.MaxUint32 {
		return 0, fmt.Errorf("sparse index-header %s table offset %d out of bounds", table, tableOff)
	}
	return uint32(offset), nil
}

// decodeTableOffset is the inverse of encodeTableOffset.
func decodeTableOffset(offset uint32) int {
	return int(offset) + tableLengthFieldSize
}

// appendOffsetFromDecbuf reads the next label value from d and appends it at the given table offset.
func (e *SparseTableOffsetsForLabel) appendOffsetFromDecbuf(d *streamencoding.Decbuf, tableOff int) error {
	// The unsafe value is only valid until the next read from d; appendOffset copies it.
	return e.appendOffset(yoloString(d.UnsafeUvarintBytes()), int64(tableOff))
}

func (e *SparseTableOffsetsForLabel) appendOffset(value string, tableOff int64) error {
	off, err := encodeTableOffset(tableOff, "postings offset")
	if err != nil {
		return err
	}
	end := len(e.valueBlob) + len(value)
	if end > math.MaxUint32 {
		return fmt.Errorf("sparse index-header postings offset table values for a label exceed %d bytes", math.MaxUint32)
	}
	e.valueBlob = append(e.valueBlob, value...)
	e.valueEnds = append(e.valueEnds, uint32(end))
	e.tableOffsets = append(e.tableOffsets, off)
	return nil
}

// grow pre-allocates space for numOffsets sampled entries totalling valueBytes of label values.
func (e *SparseTableOffsetsForLabel) grow(numOffsets, valueBytes int) {
	e.valueBlob = make([]byte, 0, valueBytes)
	e.valueEnds = make([]uint32, 0, numOffsets)
	e.tableOffsets = make([]uint32, 0, numOffsets)
}

// compact re-allocates the underlying storage to exactly fit the appended entries,
// releasing any extra capacity accumulated while growing through appendOffset.
func (e *SparseTableOffsetsForLabel) compact() {
	e.valueBlob = clipExact(e.valueBlob)
	e.valueEnds = clipExact(e.valueEnds)
	e.tableOffsets = clipExact(e.tableOffsets)
}

// clipExact returns s re-allocated to exactly fit its elements, or s itself if it has no extra capacity.
func clipExact[E any](s []E) []E {
	if cap(s) == len(s) {
		return s
	}
	return slices.Clone(s)
}

// labelValueOffsetsBounds returns the sampled entries to scan for the label values with prefix,
// and an upper bound for the number of label values with prefix.
// start is the index of the first sampled entry to scan, and end is the index of the first sampled entry that does not match.
// If the range runs to the last sampled entry, end is the number of sampled entries.
// With an empty prefix, the range is all sampled entries.
// The upper bound is at most e.cardinalityBound.
// labelValueOffsetsBounds returns false when no label values have prefix.
func (e *SparseTableOffsetsForLabel) labelValueOffsetsBounds(prefix string) (start, end, cardinalityBound int, found bool) {
	start, end = 0, e.numSparseOffsets()
	if end == 0 {
		return 0, 0, 0, false
	}

	// Every value has the empty prefix, so with an empty prefix, the range is all sampled entries.
	if prefix != "" {
		// Find the first offset that is greater or equal to the value.
		start = sort.Search(e.numSparseOffsets(), func(i int) bool {
			return prefix <= e.value(i)
		})

		// We always include the last value in the sampled offsets,
		// and given that prefix is always less or equal than the value,
		// we can conclude that there are no values with this prefix.
		if start == e.numSparseOffsets() {
			return 0, 0, 0, false
		}

		// Prefix is lower than the first value in the sampled offsets, and that first value doesn't have this prefix.
		// Next values won't have the prefix, so we can return early.
		if first := e.value(0); start == 0 && prefix < first && !strings.HasPrefix(first, prefix) {
			return 0, 0, 0, false
		}

		// If the value is not equal to the prefix, this value might have the prefix.
		// But maybe the values in the previous offset also had the prefix,
		// so we need to step back one offset to find all values with this prefix.
		// Unless, of course, we are at the first offset.
		if start > 0 && e.value(start) != prefix {
			start--
		}

		// Find the first offset which is larger than the prefix and doesn't have the prefix.
		// All values at and after that offset will not match the prefix.
		end = sort.Search(e.numSparseOffsets()-start, func(i int) bool {
			v := e.value(i + start)
			return prefix < v && !strings.HasPrefix(v, prefix)
		})
		end += start
	}

	if end == e.numSparseOffsets() {
		// The range ends at the last sampled entry, which is the last value of the label.
		// So the values are in the end-1-start intervals from start to the last value, plus the last value.
		return start, end, min((end-1-start)*e.maxValuesBetweenOffsets+1, e.cardinalityBound), true
	}
	// The value at end does not have prefix, so the values with prefix are in the end-start intervals from start to end.
	return start, end, min((end-start)*e.maxValuesBetweenOffsets, e.cardinalityBound), true
}

func SparseValuesFromPostingsOffsetsTable(
	ctx context.Context,
	decbufFactory streamencoding.DecbufFactory,
	tableOffset int,
	postingsListEnd uint64,
	sparseSampleFactor int,
	doChecksum bool,
) (sparsePostingsOffsets map[string]*SparseTableOffsetsForLabel, err error) {
	var decbuf streamencoding.Decbuf
	if doChecksum {
		decbuf = decbufFactory.NewDecbufAtChecked(ctx, tableOffset, castagnoliTable)
	} else {
		decbuf = decbufFactory.NewDecbufAtUnchecked(ctx, tableOffset)
	}

	defer runutil.CloseWithErrCapture(&err, &decbuf, "decode postings offsets table")
	if err := decbuf.Err(); err != nil {
		return nil, fmt.Errorf("init postings offsets table decoding buffer: %w", decbuf.Err())
	}

	// Postings Offsets table format:
	// ┌─────────────────────┬──────────────────────┐
	// │ len <4b>            │ #entries <4b>        │
	// ├─────────────────────┴──────────────────────┤
	// │ ┌────────────────────────────────────────┐ │
	// │ │  n = 2 <1b>                            │ │
	// │ ├──────────────────────┬─────────────────┤ │
	// │ │ len(name) <uvarint>  │ name <bytes>    │ │
	// │ ├──────────────────────┼─────────────────┤ │
	// │ │ len(value) <uvarint> │ value <bytes>   │ │
	// │ ├──────────────────────┴─────────────────┤ │
	// │ │  offset <uvarint64>                    │ │
	// │ └────────────────────────────────────────┘ │
	// │                    . . .                   │
	// ├────────────────────────────────────────────┤
	// │  CRC32 <4b>                                │
	// └────────────────────────────────────────────┘

	sparsePostingsOffsets = map[string]*SparseTableOffsetsForLabel{}

	remainingCount := decbuf.Be32()
	currentName := ""
	valuesForCurrentKey := 0
	lastEntryOffsetInTable := -1

	for decbuf.Err() == nil && remainingCount > 0 {
		lastName := currentName
		offsetInTable := decbuf.Offset()
		keyCount := decbuf.Uvarint()

		// The Postings offset table takes only 2 keys per entry (name and value of label).
		if keyCount != 2 {
			return nil, errors.Errorf("unexpected key length for posting table %d", keyCount)
		}

		// Important: this value is only valid as long as we don't perform any further reads from decbuf.
		// If we need to retain its value, we must copy it before performing another read.
		if unsafeName := decbuf.UnsafeUvarintBytes(); len(sparsePostingsOffsets) == 0 || lastName != string(unsafeName) {
			newName := string(unsafeName)

			if lastEntryOffsetInTable != -1 {
				// We haven't recorded the last offset for the last value of the previous name.
				// Go back and read the last value for the previous name.
				newValueOffsetInTable := decbuf.Offset()
				decbuf.ResetAt(lastEntryOffsetInTable)
				decbuf.Uvarint()          // Skip the key count
				decbuf.SkipUvarintBytes() // Skip the name
				if err := sparsePostingsOffsets[lastName].appendOffsetFromDecbuf(&decbuf, lastEntryOffsetInTable); err != nil {
					return nil, err
				}

				// Skip ahead to where we were before we called ResetAt() above.
				decbuf.Skip(newValueOffsetInTable - decbuf.Offset())
			}

			currentName = newName
			// The loop keeps every sparseSampleFactor-th value and the last value,
			// so there are at most sparseSampleFactor values from one sampled entry to the next.
			sparsePostingsOffsets[currentName] = &SparseTableOffsetsForLabel{maxValuesBetweenOffsets: sparseSampleFactor}
			valuesForCurrentKey = 0
		}

		// Retain every 1-in-sparseSampleFactor entries, starting with the first one.
		if valuesForCurrentKey%sparseSampleFactor == 0 {
			if err := sparsePostingsOffsets[currentName].appendOffsetFromDecbuf(&decbuf, offsetInTable); err != nil {
				return nil, err
			}
			off := decbuf.Uvarint64()

			if lastName != currentName {
				sparsePostingsOffsets[lastName].LastValOffset = int64(off - crc32.Size)
			}

			// If the current value is the last one for this name, we don't need to record it again.
			lastEntryOffsetInTable = -1
		} else {
			// We only need to store this value if it's the last one for this name.
			// Record our current position in the table and come back to it if it turns out this is the last value.
			lastEntryOffsetInTable = offsetInTable

			// Skip over the value and offset.
			decbuf.SkipUvarintBytes()
			decbuf.Uvarint64()
		}

		sparsePostingsOffsets[currentName].cardinalityBound++
		valuesForCurrentKey++
		remainingCount--
	}

	if lastEntryOffsetInTable != -1 {
		// We haven't recorded the last offset for the last value of the last key
		// Go back and read the last value for the last key.
		decbuf.ResetAt(lastEntryOffsetInTable)
		decbuf.Uvarint()          // Skip the key count
		decbuf.SkipUvarintBytes() // Skip the key
		if err := sparsePostingsOffsets[currentName].appendOffsetFromDecbuf(&decbuf, lastEntryOffsetInTable); err != nil {
			return nil, err
		}
	}

	if decbuf.Err() != nil {
		return nil, errors.Wrap(decbuf.Err(), "read sparsePostingsOffsets table")
	}

	if len(sparsePostingsOffsets) > 0 {
		// In case LastValOffset is unknown as we don't have next posting anymore. Guess from the index table of contents.
		// The last posting list ends before the label offset table.
		// In worst case we will overfetch a few bytes.
		sparsePostingsOffsets[currentName].LastValOffset = int64(postingsListEnd) - crc32.Size
	}

	// Trim any extra space in the slices.
	for _, v := range sparsePostingsOffsets {
		v.compact()
	}

	return sparsePostingsOffsets, nil
}

// SparsePostingsOffsetsTableToProto loads in-memory sparse postings offset table data into the protobuf format
func SparsePostingsOffsetsTableToProto(
	sparsePostingsOffsets map[string]*SparseTableOffsetsForLabel,
	sparseSampleFactor int,
) *indexheaderpb.PostingOffsetTable {
	proto := &indexheaderpb.PostingOffsetTable{
		Postings:                      make(map[string]*indexheaderpb.PostingValueOffsets, len(sparsePostingsOffsets)),
		PostingOffsetInMemorySampling: int64(sparseSampleFactor),
	}

	for labelName, offsets := range sparsePostingsOffsets {
		proto.Postings[labelName] = &indexheaderpb.PostingValueOffsets{}
		postingOffsets := make([]*indexheaderpb.PostingOffset, offsets.numSparseOffsets())

		for i := range postingOffsets {
			postingOffsets[i] = &indexheaderpb.PostingOffset{Value: strings.Clone(offsets.value(i)), TableOff: int64(offsets.tableOffset(i))}
		}
		proto.Postings[labelName].Offsets = postingOffsets
		proto.Postings[labelName].LastValOffset = offsets.LastValOffset
	}

	return proto
}

// SamplingConfig controls which postings offsets table entries the sparse index-header keeps in memory.
type SamplingConfig struct {
	// Factor is the ratio of postings offsets kept in memory: one in every Factor entries.
	Factor int
	// CardinalityThreshold is the estimated label cardinality above which a label keeps fewer sampled entries.
	CardinalityThreshold int
}

// SparsePostingsOffsetsTableFromProto loads the protobuf format to in-memory sparse postings offsets data.
func SparsePostingsOffsetsTableFromProto(proto *indexheaderpb.PostingOffsetTable, sampling SamplingConfig) (
	sparsePostingsOffsets map[string]*SparseTableOffsetsForLabel, err error,
) {
	protoSampleFactor := int(proto.GetPostingOffsetInMemorySampling())
	if protoSampleFactor == 0 {
		return nil, fmt.Errorf("sparse index-header sampling rate not set")
	}

	if protoSampleFactor > sampling.Factor {
		return nil, fmt.Errorf("sparse index-header sampling rate exceeds in-mem-sampling rate")
	}

	// if the sampling rate in the sparse index-header is set lower (more frequent) than
	// the configured sampling factor we downsample to the configured rate
	step, ok := stepSize(protoSampleFactor, sampling.Factor)
	if !ok {
		return nil, fmt.Errorf("sparse index-header sampling rate not compatible with in-mem-sampling rate")
	}

	sparsePostingsOffsets = make(map[string]*SparseTableOffsetsForLabel, len(proto.Postings))
	for sName, sOffsets := range proto.Postings {
		protoOffsetsLen := len(sOffsets.Offsets)
		downsampledLen := (protoOffsetsLen + step - 1) / step
		if (protoOffsetsLen > 1) && (downsampledLen == 1) {
			downsampledLen++
		}

		offsets := &SparseTableOffsetsForLabel{LastValOffset: sOffsets.LastValOffset}
		sparsePostingsOffsets[sName] = offsets

		// The sparse header keeps every protoSampleFactor-th value and the last value.
		// So the values before the last entry are at most protoSampleFactor for each entry, plus the last value.
		offsets.cardinalityBound = protoOffsetsLen
		if protoOffsetsLen > 1 {
			offsets.cardinalityBound = (protoOffsetsLen-1)*protoSampleFactor + 1
		}

		// The downsampled entries are every step-th entry, except the last one,
		// which is always the last entry of the full-resolution table.
		srcIdx := func(k int) int {
			if k == downsampledLen-1 {
				return protoOffsetsLen - 1
			}
			return k * step
		}

		// Lookups don't assume a fixed stride between sampled entries, so out of the downsampled entries
		// we pick retainedLen evenly spaced ones, including the first and the last.
		retainedLen := cardinalityCappedLen(downsampledLen, sampling.Factor, sampling.CardinalityThreshold)
		retainedIdx := func(k int) int {
			if retainedLen <= 1 {
				return srcIdx(0)
			}
			return srcIdx(k * (downsampledLen - 1) / (retainedLen - 1))
		}

		valueBytes := 0
		for k := range retainedLen {
			valueBytes += len(sOffsets.Offsets[retainedIdx(k)].Value)
		}
		offsets.grow(retainedLen, valueBytes)

		// A label with one sampled entry has one value.
		offsets.maxValuesBetweenOffsets = 1
		for k := range retainedLen {
			sPostingOff := sOffsets.Offsets[retainedIdx(k)]
			if err := offsets.appendOffset(sPostingOff.Value, sPostingOff.TableOff); err != nil {
				return nil, err
			}
			if k > 0 {
				// There are at most protoSampleFactor values from one entry of the sparse header to the next.
				// The cardinality cap and the downsampling skip entries of the sparse header,
				// so multiply by the number of entries from the previous retained entry to this one.
				valuesBetweenOffsets := (retainedIdx(k) - retainedIdx(k-1)) * protoSampleFactor
				offsets.maxValuesBetweenOffsets = max(offsets.maxValuesBetweenOffsets, valuesBetweenOffsets)
			}
		}
	}
	return sparsePostingsOffsets, err
}

// cardinalityCappedLen returns the number of sampled entries to retain for a label with n sampled entries.
// The label's cardinality is estimated as n*sampleFactor. Up to the threshold, all n entries are retained.
// Above it, the retained count grows logarithmically. Both the count and its slope are continuous at the threshold,
// so a label with more values never retains fewer entries than a label with fewer values.
func cardinalityCappedLen(n, sampleFactor, threshold int) int {
	if threshold <= 0 {
		return n
	}
	// At least the first and the last entries are always retained.
	nCap := max(threshold/sampleFactor, 2)
	if n <= nCap {
		return n
	}
	// Above nCap, the retained count is nCap*(1+ln(n/nCap)).
	// At n = nCap it equals nCap, the same as the uncapped count n, so there is no jump at the threshold.
	// Each extra sampled entry adds nCap/n retained entries: 1 at the threshold, and less as n grows.
	// So the retained count always increases with n, but slower and slower.
	// Because ln(x) <= x-1, the formula never exceeds n; min only guards against float rounding.
	return min(n, int(float64(nCap)*(1+math.Log(float64(n)/float64(nCap)))))
}

func stepSize(cur, tgt int) (int, bool) {
	if cur > tgt || cur <= 0 || tgt <= 0 || tgt%cur != 0 {
		return 0, false
	}
	return tgt / cur, true
}
