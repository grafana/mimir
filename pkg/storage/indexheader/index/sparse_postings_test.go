// SPDX-License-Identifier: AGPL-3.0-only

package index

import (
	"fmt"
	"hash/crc32"
	"math"
	"sort"
	"strings"
	"testing"

	"github.com/prometheus/prometheus/tsdb/encoding"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/storage/indexheader/indexheaderpb"
)

func TestSparsePostingsOffsetsTableFromProto(t *testing.T) {
	testCases := map[string]struct {
		existingOffsetsLen              int
		postingOffsetsInMemSamplingRate int
		protoSamplingRate               int64
		cardinalityThreshold            int
		expectedLen                     int
		expectedMaxValues               int
		expectErr                       bool
		firstTableOff                   int64
		expectedErr                     string
	}{
		"downsample_noop_proto_has_equal_sampling_rate": {
			existingOffsetsLen:              100,
			postingOffsetsInMemSamplingRate: 32,
			protoSamplingRate:               32,
			expectedLen:                     100,
			expectedMaxValues:               3169,
		},
		"downsample_noop_preserve": {
			existingOffsetsLen:              1,
			postingOffsetsInMemSamplingRate: 32,
			protoSamplingRate:               16,
			expectedLen:                     1,
			expectedMaxValues:               1,
		},
		"downsample_noop_retain_first_and_last_posting": {
			existingOffsetsLen:              2,
			postingOffsetsInMemSamplingRate: 32,
			protoSamplingRate:               16,
			expectedLen:                     2,
			expectedMaxValues:               17,
		},
		"downsample_noop_retain_first_and_last_posting_larger_sampling_rates_ratio": {
			existingOffsetsLen:              2,
			postingOffsetsInMemSamplingRate: 32,
			protoSamplingRate:               8,
			expectedLen:                     2,
			expectedMaxValues:               9,
		},
		"downsample_short_offsets": {
			existingOffsetsLen:              2,
			postingOffsetsInMemSamplingRate: 32,
			protoSamplingRate:               16,
			expectedLen:                     2,
			expectedMaxValues:               17,
		},
		"downsample_noop_short_offsets": {
			existingOffsetsLen:              1,
			postingOffsetsInMemSamplingRate: 32,
			protoSamplingRate:               16,
			expectedLen:                     1,
			expectedMaxValues:               1,
		},
		"downsample_proto_has_divisible_sampling_rate": {
			existingOffsetsLen:              100,
			postingOffsetsInMemSamplingRate: 32,
			protoSamplingRate:               16,
			expectedLen:                     50,
			expectedMaxValues:               1585,
		},
		"cannot_downsample_proto_has_no_sampling_rate": {
			existingOffsetsLen:              100,
			postingOffsetsInMemSamplingRate: 32,
			protoSamplingRate:               0,
			expectErr:                       true,
		},
		"cannot_upsample_proto_has_less_frequent_sampling_rate": {
			existingOffsetsLen:              100,
			postingOffsetsInMemSamplingRate: 32,
			protoSamplingRate:               64,
			expectErr:                       true,
		},
		"cannot_downsample_proto_has_non_divisible_sampling_rate": {
			existingOffsetsLen:              100,
			postingOffsetsInMemSamplingRate: 32,
			protoSamplingRate:               10,
			expectErr:                       true,
		},
		"downsample_sampling_rates_ratio_does_not_divide_offsets": {
			existingOffsetsLen:              33,
			postingOffsetsInMemSamplingRate: 32,
			protoSamplingRate:               16,
			expectedLen:                     17,
			expectedMaxValues:               513,
		},
		"downsample_sampling_rates_ratio_exceeds_offset_len": {
			existingOffsetsLen:              10,
			postingOffsetsInMemSamplingRate: 1024,
			protoSamplingRate:               8,
			expectedLen:                     2,
			expectedMaxValues:               73,
		},
		"table_offset_before_table_content": {
			existingOffsetsLen:              1,
			postingOffsetsInMemSamplingRate: 32,
			protoSamplingRate:               32,
			firstTableOff:                   3,
			expectedErr:                     "sparse index-header postings offset table offset 3 out of bounds",
		},
		"table_offset_exceeds_uint32": {
			existingOffsetsLen:              1,
			postingOffsetsInMemSamplingRate: 32,
			protoSamplingRate:               32,
			firstTableOff:                   math.MaxUint32 + 5,
			expectedErr:                     "sparse index-header postings offset table offset 4294967300 out of bounds",
		},
		"downsample_sampling_rates_ratio_equals_offset_len": {
			existingOffsetsLen:              100,
			postingOffsetsInMemSamplingRate: 100,
			protoSamplingRate:               1,
			expectedLen:                     2,
			expectedMaxValues:               100,
		},
		"cardinality_threshold_noop_at_threshold": {
			existingOffsetsLen:              100,
			postingOffsetsInMemSamplingRate: 32,
			protoSamplingRate:               32,
			cardinalityThreshold:            3200,
			expectedLen:                     100,
			expectedMaxValues:               3169,
		},
		"cardinality_threshold_exceeded": {
			existingOffsetsLen:              1000,
			postingOffsetsInMemSamplingRate: 32,
			protoSamplingRate:               32,
			cardinalityThreshold:            3200,
			expectedLen:                     330, // 100 * (1 + ln(1000/100))
			expectedMaxValues:               31969,
		},
		"cardinality_threshold_exceeded_after_downsample": {
			existingOffsetsLen:              2000,
			postingOffsetsInMemSamplingRate: 32,
			protoSamplingRate:               16,
			cardinalityThreshold:            3200,
			expectedLen:                     330, // downsampled 2000/2 = 1000, then 100 * (1 + ln(1000/100))
			expectedMaxValues:               31985,
		},
	}

	for testName, testCase := range testCases {
		t.Run(testName, func(t *testing.T) {
			postingsMap := make(map[string]*indexheaderpb.PostingValueOffsets)
			postingsMap["__name__"] = &indexheaderpb.PostingValueOffsets{
				Offsets:       createPostingsOffsetsProto(testCase.existingOffsetsLen),
				LastValOffset: 12345,
			}
			if testCase.firstTableOff != 0 {
				postingsMap["__name__"].Offsets[0].TableOff = testCase.firstTableOff
			}

			protoTbl := indexheaderpb.PostingOffsetTable{
				Postings:                      postingsMap,
				PostingOffsetInMemorySampling: testCase.protoSamplingRate,
			}

			sampling := SamplingConfig{
				Factor:               testCase.postingOffsetsInMemSamplingRate,
				CardinalityThreshold: testCase.cardinalityThreshold,
			}
			sparseTable, err := SparsePostingsOffsetsTableFromProto(&protoTbl, sampling)

			if testCase.expectedErr != "" {
				assert.EqualError(t, err, testCase.expectedErr)
			} else if testCase.expectErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				offsets := sparseTable["__name__"]
				assert.Equal(t, testCase.expectedLen, offsets.numSparseOffsets())
				// maxValues does not depend on the downsampling or the cardinality threshold.
				assert.Equal(t, testCase.expectedMaxValues, offsets.maxValues)
				assert.Equal(t, int64(12345), offsets.LastValOffset)
				assert.Equal(t, "0", offsets.value(0))
				assert.Equal(t, fmt.Sprintf("%d", testCase.existingOffsetsLen-1), offsets.value(offsets.numSparseOffsets()-1))
			}

		})
	}
}

func createPostingsOffsetsProto(n int) []*indexheaderpb.PostingOffset {
	offsets := make([]*indexheaderpb.PostingOffset, n)
	for i := 0; i < n; i++ {
		offsets[i] = &indexheaderpb.PostingOffset{Value: fmt.Sprintf("%d", i), TableOff: int64(8 + i)}
	}
	return offsets
}

func TestSparsePostingsOffsetsForLabelValuePrefix(t *testing.T) {
	testCases := map[string]struct {
		existingOffsets []string
		prefix          string
		expectedFound   bool
		expectedStart   int
		expectedEnd     int
	}{
		"prefix not found": {
			existingOffsets: []string{
				"010",
				"019",
				"030",
				"031",
			},
			prefix:        "a",
			expectedFound: false,
		},
		"prefix matches only one sampled offset": {
			existingOffsets: []string{
				"010",
				"019",
				"030",
				"031",
			},
			prefix:        "02",
			expectedFound: true,
			expectedStart: 1,
			expectedEnd:   2,
		},
		"prefix matches all sampled offsets": {
			existingOffsets: []string{
				"010",
				"019",
				"030",
				"031",
			},
			prefix:        "0",
			expectedFound: true,
			expectedStart: 0,
			expectedEnd:   4,
		},
		"prefix matches only last offset": {
			existingOffsets: []string{
				"010",
				"019",
				"030",
				"031",
			},
			prefix:        "031",
			expectedFound: true,
			expectedStart: 3,
			expectedEnd:   4,
		},
		"prefix matches multiple sampled offsets": {
			existingOffsets: []string{
				"010",
				"019",
				"020",
				"030",
				"031",
			},
			prefix:        "02",
			expectedFound: true,
			expectedStart: 1,
			expectedEnd:   3,
		},
		"prefix matches only first offset": {
			existingOffsets: []string{
				"010",
				"019",
				"020",
				"030",
				"031",
			},
			prefix:        "015",
			expectedFound: true,
			expectedStart: 0,
			expectedEnd:   1,
		},
	}

	for testName, testCase := range testCases {
		t.Run(testName, func(t *testing.T) {
			offsets := SparseTableOffsetsForLabel{}
			for _, value := range testCase.existingOffsets {
				require.NoError(t, offsets.appendOffset(value, 8))
			}
			start, end, found := offsets.labelValuePrefixOffsets(testCase.prefix)
			assert.Equal(t, testCase.expectedStart, start)
			assert.Equal(t, testCase.expectedEnd, end)
			assert.Equal(t, testCase.expectedFound, found)
		})
	}
}

func TestSparseTableOffsetsForLabel_MaxValuesBetweenOffsets(t *testing.T) {
	// The label values are the numbers from 0 to 54,320, with 5 digits, so that they sort like the numbers.
	values := make([]string, 54_321)
	for i := range values {
		values[i] = fmt.Sprintf("%05d", i)
	}

	tables := map[string]*SparseTableOffsetsForLabel{}
	for _, sampleFactor := range []int{1, 8, 32} {
		tables[fmt.Sprintf("full table, sample factor %d", sampleFactor)] = sparseTableFromFullTable(t, values, sampleFactor)
	}
	for _, tc := range []struct {
		protoSampleFactor int
		sampling          SamplingConfig
	}{
		{protoSampleFactor: 32, sampling: SamplingConfig{Factor: 32}},
		{protoSampleFactor: 8, sampling: SamplingConfig{Factor: 32}},
		{protoSampleFactor: 32, sampling: SamplingConfig{Factor: 32, CardinalityThreshold: 1000}},
		{protoSampleFactor: 8, sampling: SamplingConfig{Factor: 32, CardinalityThreshold: 1000}},
		{protoSampleFactor: 4, sampling: SamplingConfig{Factor: 64, CardinalityThreshold: 5000}},
	} {
		name := fmt.Sprintf("sparse header, sample factor %d, in-memory sample factor %d, cardinality threshold %d",
			tc.protoSampleFactor, tc.sampling.Factor, tc.sampling.CardinalityThreshold)
		tables[name] = sparseTableFromProto(t, values, tc.protoSampleFactor, tc.sampling)
	}

	// The prefixes are the empty prefix, each prefix of each value, and some prefixes that no value has.
	prefixes := map[string]struct{}{"": {}, "6": {}, "9": {}, "54321": {}, "543210": {}, "a": {}, "/": {}}
	for _, v := range values {
		for l := 1; l <= len(v); l++ {
			prefixes[v[:l]] = struct{}{}
		}
	}

	for name, table := range tables {
		t.Run(name, func(t *testing.T) {
			for prefix := range prefixes {
				// The values with prefix are consecutive, because values is sorted.
				first := sort.SearchStrings(values, prefix)
				count := sort.Search(len(values)-first, func(i int) bool { return !strings.HasPrefix(values[first+i], prefix) })

				start, end := 0, table.numSparseOffsets()
				if prefix != "" {
					var found bool
					start, end, found = table.labelValuePrefixOffsets(prefix)
					if !found {
						require.Zero(t, count, "prefix %q", prefix)
						continue
					}
				}
				require.LessOrEqual(t, count, (end-start)*table.maxValuesBetweenOffsets, "prefix %q", prefix)
				require.LessOrEqual(t, count, table.maxValues, "prefix %q", prefix)
			}
		})
	}

	// With the cardinality threshold, the retained entries are farther apart than the in-memory sample factor.
	// So (end-start)*Factor is too low for some prefixes, and maxValuesBetweenOffsets must be larger than Factor.
	capped := sparseTableFromProto(t, values, 32, SamplingConfig{Factor: 32, CardinalityThreshold: 1000})
	require.Less(t, capped.numSparseOffsets()*32, len(values))
	start, end, found := capped.labelValuePrefixOffsets("1")
	require.True(t, found)
	require.Less(t, (end-start)*32, 10_000, "the values with prefix 1 are 10000 to 19999")
	require.GreaterOrEqual(t, (end-start)*capped.maxValuesBetweenOffsets, 10_000)
}

// sparseTableFromFullTable writes a postings offsets table for the label pod with values,
// and returns the sparse table that SparseValuesFromPostingsOffsetsTable builds from it.
func sparseTableFromFullTable(t *testing.T, values []string, sampleFactor int) *SparseTableOffsetsForLabel {
	// A postings offsets table starts with the entry of index.AllPostingsKey.
	var table encoding.Encbuf
	table.PutBE32int(len(values) + 1)
	table.PutUvarint(2)
	table.PutUvarintStr("")
	table.PutUvarintStr("")
	table.PutUvarint64(0)
	for i, v := range values {
		table.PutUvarint(2)
		table.PutUvarintStr("pod")
		table.PutUvarintStr(v)
		table.PutUvarint64(uint64(100 * (i + 1)))
	}
	var file encoding.Encbuf
	file.PutBE32int(table.Len())
	file.PutBytes(table.Get())
	file.PutBE32(crc32.Checksum(table.Get(), castagnoliTable))

	factory := setupFactoriesWithPostingsOffsetsTable(t, file)["disk"]
	sparse, err := SparseValuesFromPostingsOffsetsTable(t.Context(), factory, 0, uint64(100*(len(values)+1)), sampleFactor, true)
	require.NoError(t, err)
	return sparse["pod"]
}

// sparseTableFromProto makes a sparse header for the label pod with values,
// and returns the sparse table that SparsePostingsOffsetsTableFromProto loads from it.
func sparseTableFromProto(t *testing.T, values []string, protoSampleFactor int, sampling SamplingConfig) *SparseTableOffsetsForLabel {
	// A sparse header keeps every protoSampleFactor-th value and the last value.
	var offsets []*indexheaderpb.PostingOffset
	for i := 0; i < len(values); i += protoSampleFactor {
		offsets = append(offsets, &indexheaderpb.PostingOffset{Value: values[i], TableOff: int64(8 + i)})
	}
	if last := len(values) - 1; last%protoSampleFactor != 0 {
		offsets = append(offsets, &indexheaderpb.PostingOffset{Value: values[last], TableOff: int64(8 + last)})
	}
	sparse, err := SparsePostingsOffsetsTableFromProto(&indexheaderpb.PostingOffsetTable{
		Postings:                      map[string]*indexheaderpb.PostingValueOffsets{"pod": {Offsets: offsets}},
		PostingOffsetInMemorySampling: int64(protoSampleFactor),
	}, sampling)
	require.NoError(t, err)
	return sparse["pod"]
}
