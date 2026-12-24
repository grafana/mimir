// SPDX-License-Identifier: AGPL-3.0-only

package index

import (
	"bytes"
	"context"
	"fmt"
	"hash/crc32"
	"os"
	"path"
	"testing"

	"github.com/grafana/regexp"
	"github.com/prometheus/prometheus/tsdb/encoding"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/providers/filesystem"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
)

type postingEntry struct {
	name   string
	value  string
	offset uint64
}

func TestPostingsOffsetsTableV2_PostingsOffset(t *testing.T) {
	encBuf, postingsListEnd, tableStart := setupPostingsOffsetsTableEncbuf()
	factories := setupFactoriesWithPostingsOffsetsTable(t, encBuf)

	// Put every other entry in the sparse offsets table. This way,
	// any entry we search for which isn't already in the sparse offsets table is also the "worst-case" scenario,
	// where the found entry is the last one before the next sparse offset.
	sparseSampleFactor := 2

	tests := []struct {
		labelName  string
		labelValue string
		found      bool
		expected   index.Range
	}{
		// Sparse offset entry exactly
		{"job", "foo", true, index.Range{Start: 500 + postingLengthFieldSize, End: 600 - crc32.Size}},
		// Value between sparse offset entries
		{"__name__", "baz", true, index.Range{Start: 200 + postingLengthFieldSize, End: 300 - crc32.Size}},
		// Nonexistent values
		{"__name__", "aaa", false, index.Range{}},
		{"__name__", "zzz", false, index.Range{}},
		{"__name__", "bzz", false, index.Range{}},
		// Nonexistent label
		{"pod", "foo", false, index.Range{}},
	}

	for factoryName, factory := range factories {
		sparseOffsets, err := SparseValuesFromPostingsOffsetsTable(context.Background(), factory, tableStart, postingsListEnd, sparseSampleFactor, true)
		require.NoError(t, err)

		tbl, err := NewPostingsOffsetsTableReader(index.FormatV2, factory, tableStart, sparseOffsets, sparseSampleFactor)
		require.NoError(t, err)

		for _, tt := range tests {
			t.Run(fmt.Sprintf("DecbufFactory=%s/%s=%s", factoryName, tt.labelName, tt.labelValue), func(t *testing.T) {
				rng, found, err := tbl.PostingsOffset(context.Background(), tt.labelName, tt.labelValue)
				require.NoError(t, err)
				require.Equal(t, tt.found, found)
				if tt.found {
					require.Equal(t, tt.expected, rng)
				}
			})
		}
	}
}

func TestSparseValuesFromPostingsOffsetsTable_MaxValues(t *testing.T) {
	encBuf, postingsListEnd, tableStart := setupPostingsOffsetsTableEncbuf()
	factories := setupFactoriesWithPostingsOffsetsTable(t, encBuf)
	sparseSampleFactor := 2

	for factoryName, factory := range factories {
		t.Run(factoryName, func(t *testing.T) {
			sparseOffsets, err := SparseValuesFromPostingsOffsetsTable(t.Context(), factory, tableStart, postingsListEnd, sparseSampleFactor, true)
			require.NoError(t, err)

			// The table keeps 3 entries for the 4 values of __name__, but maxValues counts every value.
			require.Equal(t, 3, sparseOffsets["__name__"].numSparseOffsets())
			require.Equal(t, 4, sparseOffsets["__name__"].maxValues)
			require.Equal(t, 1, sparseOffsets["job"].maxValues)
			require.Equal(t, 1, sparseOffsets[""].maxValues) // index.AllPostingsKey
		})
	}
}

func TestPostingsOffsetsTableV2_LabelValuesOffsets(t *testing.T) {
	encBuf, postingsListEnd, tableStart := setupPostingsOffsetsTableEncbuf()
	factories := setupFactoriesWithPostingsOffsetsTable(t, encBuf)
	sparseSampleFactor := 2

	tests := []struct {
		testName    string
		labelName   string
		prefix      string
		filter      func(string) bool
		expected    []PostingListOffset
		expectedErr bool
	}{
		{
			testName:  "fetch all values without prefix or filter",
			labelName: "__name__",
			expected: []PostingListOffset{
				{LabelValue: "bar", Off: index.Range{Start: 100 + postingLengthFieldSize, End: 200 - crc32.Size}},
				{LabelValue: "baz", Off: index.Range{Start: 204, End: 296}},
				{LabelValue: "foo", Off: index.Range{Start: 304, End: 396}},
				{LabelValue: "zip", Off: index.Range{Start: 404, End: 496}},
			},
		},
		{
			testName:  "fetch all values with prefix",
			labelName: "__name__",
			prefix:    "b",
			expected: []PostingListOffset{
				{LabelValue: "bar", Off: index.Range{Start: 104, End: 196}},
				{LabelValue: "baz", Off: index.Range{Start: 204, End: 296}},
			},
		},
		{
			testName:  "prefix matches last value for name",
			labelName: "__name__",
			prefix:    "z",
			expected: []PostingListOffset{
				{LabelValue: "zip", Off: index.Range{Start: 404, End: 496}},
			},
		},
		{
			testName:  "prefix matches no value for name",
			labelName: "__name__",
			prefix:    "q",
			expected:  []PostingListOffset{},
		},
		{
			testName:  "filter matches single value",
			labelName: "__name__",
			filter: func(v string) bool {
				r, err := regexp.Compile("..o")
				require.NoError(t, err)
				return r.MatchString(v)
			},
			expected: []PostingListOffset{
				{LabelValue: "foo", Off: index.Range{Start: 304, End: 396}},
			},
		},
		{
			testName:  "filter matches no value",
			labelName: "__name__",
			filter: func(v string) bool {
				r, err := regexp.Compile(".*q.*")
				require.NoError(t, err)
				return r.MatchString(v)
			},
			expected: []PostingListOffset{},
		},
		{
			testName:  "nonexistent label",
			labelName: "pod",
			expected:  nil,
		},
	}

	for factoryName, factory := range factories {
		sparseOffsets, err := SparseValuesFromPostingsOffsetsTable(context.Background(), factory, tableStart, postingsListEnd, sparseSampleFactor, true)
		require.NoError(t, err)

		tbl, err := NewPostingsOffsetsTableReader(index.FormatV2, factory, tableStart, sparseOffsets, sparseSampleFactor)
		require.NoError(t, err)

		for _, tt := range tests {
			t.Run(fmt.Sprintf("DecbufFactory=%s/%s", factoryName, tt.testName), func(t *testing.T) {
				result, err := tbl.LabelValuesOffsets(context.Background(), tt.labelName, tt.prefix, tt.filter)
				if tt.expectedErr {
					require.Error(t, err)
				}

				require.Equal(t, tt.expected, result)
			})
		}
	}
}

func TestPostingsOffsetsTableV2_ForEachLabelValueOffset(t *testing.T) {
	encBuf, postingsListEnd, tableStart := setupPostingsOffsetsTableEncbuf()
	factories := setupFactoriesWithPostingsOffsetsTable(t, encBuf)
	sparseSampleFactor := 2

	tests := []struct {
		testName  string
		labelName string
		prefix    string
		filter    func(string) bool
		// expectedMaxValuesHint is 0 when MaxValuesHint must not be called.
		expectedMaxValuesHint int
		expected              []PostingListOffset
	}{
		{
			testName:              "collect all values without prefix or filter",
			labelName:             "__name__",
			expectedMaxValuesHint: 4,
			expected: []PostingListOffset{
				{LabelValue: "bar", Off: index.Range{Start: 104, End: 196}},
				{LabelValue: "baz", Off: index.Range{Start: 204, End: 296}},
				{LabelValue: "foo", Off: index.Range{Start: 304, End: 396}},
				{LabelValue: "zip", Off: index.Range{Start: 404, End: 496}},
			},
		},
		{
			testName:              "collect values with prefix",
			labelName:             "__name__",
			prefix:                "b",
			expectedMaxValuesHint: 2,
			expected: []PostingListOffset{
				{LabelValue: "bar", Off: index.Range{Start: 104, End: 196}},
				{LabelValue: "baz", Off: index.Range{Start: 204, End: 296}},
			},
		},
		{
			testName:              "prefix matches last value for name",
			labelName:             "__name__",
			prefix:                "z",
			expectedMaxValuesHint: 4,
			expected: []PostingListOffset{
				{LabelValue: "zip", Off: index.Range{Start: 404, End: 496}},
			},
		},
		{
			testName:              "filter matches every other value",
			labelName:             "__name__",
			filter:                func(v string) bool { return v == "bar" || v == "foo" },
			expectedMaxValuesHint: 4,
			expected: []PostingListOffset{
				{LabelValue: "bar", Off: index.Range{Start: 104, End: 196}},
				{LabelValue: "foo", Off: index.Range{Start: 304, End: 396}},
			},
		},
		{
			testName:              "prefix matches no value for name",
			labelName:             "__name__",
			prefix:                "q",
			expectedMaxValuesHint: 2,
		},
		{
			testName:              "last label with a single value",
			labelName:             "job",
			expectedMaxValuesHint: 1,
			expected: []PostingListOffset{
				{LabelValue: "foo", Off: index.Range{Start: 504, End: 596}},
			},
		},
		{
			testName:  "prefix sorts before the first value",
			labelName: "__name__",
			prefix:    "a",
		},
		{
			testName:  "nonexistent label",
			labelName: "pod",
		},
	}

	for factoryName, factory := range factories {
		sparseOffsets, err := SparseValuesFromPostingsOffsetsTable(t.Context(), factory, tableStart, postingsListEnd, sparseSampleFactor, true)
		require.NoError(t, err)

		tbl, err := NewPostingsOffsetsTableReader(index.FormatV2, factory, tableStart, sparseOffsets, sparseSampleFactor)
		require.NoError(t, err)

		for _, tt := range tests {
			t.Run(fmt.Sprintf("DecbufFactory=%s/%s", factoryName, tt.testName), func(t *testing.T) {
				var (
					maxValuesHintCalls int
					maxValuesHint      int
					collected          []PostingListOffset
				)
				err := tbl.ForEachLabelValueOffset(t.Context(), tt.labelName, tt.prefix, tt.filter, LabelValueCollector{
					MaxValuesHint: func(maxValues int) {
						require.Empty(t, collected, "MaxValuesHint must be called before Collect")
						maxValuesHintCalls++
						maxValuesHint = maxValues
					},
					Collect: func(value []byte, off index.Range) {
						collected = append(collected, PostingListOffset{LabelValue: string(value), Off: off})
					},
				})
				require.NoError(t, err)
				if tt.expectedMaxValuesHint == 0 {
					require.Zero(t, maxValuesHintCalls, "MaxValuesHint must not be called")
				} else {
					require.Equal(t, 1, maxValuesHintCalls, "MaxValuesHint must be called once")
					require.Equal(t, tt.expectedMaxValuesHint, maxValuesHint)
				}
				require.Equal(t, tt.expected, collected)
			})
		}
	}
}

func TestPostingsOffsetsTableV2_ForEachLabelValueOffset_ReadError(t *testing.T) {
	encBuf, postingsListEnd, tableStart := setupPostingsOffsetsTableEncbuf()
	factories := setupFactoriesWithPostingsOffsetsTable(t, encBuf)
	sparseSampleFactor := 2
	sparseOffsets, err := SparseValuesFromPostingsOffsetsTable(t.Context(), factories["disk"], tableStart, postingsListEnd, sparseSampleFactor, true)
	require.NoError(t, err)

	// Cut the file after the first byte of the posting list offset of "zip".
	// The scan needs the posting list offset of "zip" to find where the posting list of "foo" ends.
	var zipEntry encoding.Encbuf
	zipEntry.PutUvarint(2)
	zipEntry.PutUvarintStr("__name__")
	zipEntry.PutUvarintStr("zip")
	cut := bytes.Index(encBuf.Get(), zipEntry.Get()) + zipEntry.Len() + 1
	filePath := path.Join(t.TempDir(), "index")
	require.NoError(t, os.WriteFile(filePath, encBuf.Get()[:cut], 0700))
	factory := streamencoding.NewFileDecbufFactory(filePath)
	t.Cleanup(func() { require.NoError(t, factory.Close()) })

	tbl, err := NewPostingsOffsetsTableReader(index.FormatV2, factory, tableStart, sparseOffsets, sparseSampleFactor)
	require.NoError(t, err)

	var collected []PostingListOffset
	err = tbl.ForEachLabelValueOffset(t.Context(), "__name__", "", nil, LabelValueCollector{
		Collect: func(value []byte, off index.Range) {
			collected = append(collected, PostingListOffset{LabelValue: string(value), Off: off})
		},
	})
	require.ErrorIs(t, err, streamencoding.ErrInvalidSize)
	// The end of the posting list of "foo" is unknown, so the scan returns the error and does not call Collect for "foo".
	require.Equal(t, []PostingListOffset{
		{LabelValue: "bar", Off: index.Range{Start: 104, End: 196}},
		{LabelValue: "baz", Off: index.Range{Start: 204, End: 296}},
	}, collected)
}

func setupFactoriesWithPostingsOffsetsTable(t *testing.T, postingsOffsetsEncbuf encoding.Encbuf) map[string]streamencoding.DecbufFactory {
	dir := t.TempDir()
	filePath := path.Join(dir, "index")
	require.NoError(t, os.WriteFile(filePath, postingsOffsetsEncbuf.Get(), 0700))

	bkt, err := filesystem.NewBucket(dir)
	require.NoError(t, err)
	instBkt := objstore.WithNoopInstr(bkt)
	t.Cleanup(func() {
		require.NoError(t, bkt.Close())
	})

	diskDecbufFactory := streamencoding.NewFileDecbufFactory(filePath)
	bucketDecbufFactory := streamencoding.NewBucketDecbufFactory(instBkt, "index")

	return map[string]streamencoding.DecbufFactory{
		"disk":   diskDecbufFactory,
		"bucket": bucketDecbufFactory,
	}
}

func setupPostingsOffsetsTableEncbuf() (e encoding.Encbuf, postingsListEnd uint64, tableOffset int) {
	entries := []postingEntry{
		{"", "", 0}, // index.AllPostingsKey
		{"__name__", "bar", 100},
		{"__name__", "baz", 200},
		{"__name__", "foo", 300},
		{"__name__", "zip", 400},
		{"job", "foo", 500},
	}
	var postingsList encoding.Encbuf
	postingsList.PutBE32int(len(entries))
	for _, entry := range entries {
		postingsList.PutUvarint(2)
		postingsList.PutUvarintStr(entry.name)
		postingsList.PutUvarintStr(entry.value)
		postingsList.PutUvarint64(entry.offset)
	}
	postingsListEnd = 600
	e.PutUvarintStr("filler") // simulate table being part of a larger file; we don't want to read these bytes
	tableStart := e.Len()
	e.PutBE32int(postingsList.Len())
	e.PutBytes(postingsList.Get())
	e.PutBE32(crc32.Checksum(postingsList.Get(), castagnoliTable))

	return e, postingsListEnd, tableStart
}
