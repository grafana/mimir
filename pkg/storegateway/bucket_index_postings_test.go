// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/thanos-io/thanos/blob/main/pkg/store/bucket_test.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Thanos Authors.

package storegateway

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/storage/fixtures"
	"github.com/grafana/mimir/pkg/storage/indexheader"
	streamindex "github.com/grafana/mimir/pkg/storage/indexheader/index"
	mimir_tsdb "github.com/grafana/mimir/pkg/storage/tsdb"
)

func TestBigEndianPostingsCount(t *testing.T) {
	const count = 1000
	raw := make([]byte, count*4)

	for ix := 0; ix < count; ix++ {
		binary.BigEndian.PutUint32(raw[4*ix:], rand.Uint32())
	}

	p := newBigEndianPostings(raw)
	assert.Equal(t, count, p.length())

	c := 0
	for p.Next() {
		c++
	}
	assert.Equal(t, count, c)
}

func TestWorstCaseFetchedDataStrategy(t *testing.T) {
	testCases := map[string]struct {
		input            []postingGroup
		expectedSelected []postingGroup
		expectedOmitted  []postingGroup
	}{
		"single posting group is selected": {
			input: []postingGroup{
				{totalSize: 128},
			},
			expectedSelected: []postingGroup{
				{totalSize: 128},
			},
		},
		"only all-postings & subtracting groups": {
			input: []postingGroup{
				{totalSize: 0 /* all-postings doesn't have a size at the moment */, keys: []labels.Label{allPostingsKey}},
				{isSubtract: true, totalSize: 128},
				{isSubtract: true, totalSize: 64 * 1024 * 1024},
			},
			expectedSelected: []postingGroup{
				{totalSize: 0, keys: []labels.Label{allPostingsKey}},
				{isSubtract: true, totalSize: 128},
				{isSubtract: true, totalSize: 64 * 1024 * 1024},
			},
		},
		"only small posting lists": {
			input: []postingGroup{
				{totalSize: 1024},
				{totalSize: 256},
				{totalSize: 128},
			},
			expectedSelected: []postingGroup{
				{totalSize: 1024},
				{totalSize: 256},
				{totalSize: 128},
			},
		},
		"two small and one large list": {
			input: []postingGroup{
				{totalSize: 64 * 1024 * 1024},
				{totalSize: 256},
				{totalSize: 128},
			},
			expectedSelected: []postingGroup{
				{totalSize: 256},
				{totalSize: 128},
			},
			expectedOmitted: []postingGroup{
				{totalSize: 64 * 1024 * 1024},
			},
		},
		"if smallest group is subtractive it's not used as min size": {
			input: []postingGroup{
				{totalSize: 64 * 1024 * 1024},
				{totalSize: 1024 * 1024},
				{isSubtract: true, totalSize: 128},
			},
			expectedSelected: []postingGroup{
				{totalSize: 64 * 1024 * 1024},
				{totalSize: 1024 * 1024},
				{isSubtract: true, totalSize: 128},
			},
		},
		"one small and two mid size lists are all selected": {
			input: []postingGroup{
				{totalSize: 128},
				{totalSize: 4 * 1024},
				{totalSize: 4 * 1024},
			},
			expectedSelected: []postingGroup{
				{totalSize: 128},
				{totalSize: 4 * 1024},
				{totalSize: 4 * 1024},
			},
		},
		"two small, one large list, one with __name__": {
			input: []postingGroup{
				{totalSize: 64 * 1024 * 1024},
				{totalSize: 64 * 1024 * 1024, keys: []labels.Label{{Name: model.MetricNameLabel, Value: "foo"}}},
				{totalSize: 256},
				{totalSize: 128},
			},
			expectedSelected: []postingGroup{
				// Even though the __name__ group is too large it is still selected
				// in order to minimize the sparseness of the selected series.
				{totalSize: 64 * 1024 * 1024, keys: []labels.Label{{Name: model.MetricNameLabel, Value: "foo"}}},
				{totalSize: 256},
				{totalSize: 128},
			},
			expectedOmitted: []postingGroup{
				{totalSize: 64 * 1024 * 1024},
			},
		},
	}

	for testName, testCase := range testCases {
		t.Run(testName, func(t *testing.T) {
			actualSelected, actualOmitted := worstCaseFetchedDataStrategy{1.0}.selectPostings(testCase.input)
			assert.ElementsMatch(t, testCase.expectedSelected, actualSelected)
			assert.ElementsMatch(t, testCase.expectedOmitted, actualOmitted)
		})
	}
}

func TestLabelValuesPostingsStrategy(t *testing.T) {
	testCases := map[string]struct {
		postingLists           []streamindex.PostingListOffset
		input                  []postingGroup
		expectedSelected       []postingGroup
		expectedOmitted        []postingGroup
		expectedToPreferSeries bool
	}{
		"posting lists are shortcuttable and per-value lists are very large": {
			postingLists: []streamindex.PostingListOffset{
				{Off: index.Range{Start: 0, End: 1024 * 1024}},
			},
			input: []postingGroup{
				{totalSize: 128},
				{totalSize: 256},
				{totalSize: 1024 * 1024},
			},
			expectedSelected: []postingGroup{
				{totalSize: 128},
				{totalSize: 256},
			},
			expectedOmitted: []postingGroup{
				{totalSize: 1024 * 1024},
			},
			expectedToPreferSeries: true,
		},
		"posting lists are small enough to not be able to do shortcuts, but per-value lists are very large": {
			postingLists: []streamindex.PostingListOffset{
				{Off: index.Range{Start: 0, End: 1024 * 1024}},
			},
			input: []postingGroup{
				{totalSize: 128},
				{totalSize: 256},
				{totalSize: 1024},
			},
			expectedSelected: []postingGroup{
				{totalSize: 128},
				{totalSize: 256},
				{totalSize: 1024},
			},
			expectedOmitted:        nil,
			expectedToPreferSeries: true,
		},
		"posting lists are shortcuttable, but per-value posting list is much smaller than series, so we prefer per-value postings": {
			postingLists: []streamindex.PostingListOffset{
				{Off: index.Range{Start: 0, End: 1024}},
			},
			input: []postingGroup{
				{totalSize: 4 * 1024 * 1024},
				{totalSize: 33 * 1024},
				{totalSize: 33 * 1024},
			},
			expectedSelected: []postingGroup{
				{totalSize: 4 * 1024 * 1024},
				{totalSize: 33 * 1024},
				{totalSize: 33 * 1024},
			},
			expectedOmitted:        nil,
			expectedToPreferSeries: false,
		},
	}

	for testName, testCase := range testCases {
		t.Run(testName, func(t *testing.T) {
			strategy := labelValuesPostingsStrategy{
				matchersStrategy: worstCaseFetchedDataStrategy{1},
				allLabelValues:   testCase.postingLists,
			}
			actualSelected, actualOmitted := strategy.selectPostings(testCase.input)
			assert.ElementsMatch(t, testCase.expectedSelected, actualSelected)
			assert.ElementsMatch(t, testCase.expectedOmitted, actualOmitted)

			// The posting values don't matter. Only their size does.
			actualPreferSeries := strategy.preferSeriesToPostings(make([]storage.SeriesRef, numSeriesInSmallestIntersectingPostingGroup(actualSelected)))
			assert.Equal(t, testCase.expectedToPreferSeries, actualPreferSeries)
		})
	}
}

func TestToRawPostingGroup_RegexpWithEmptyAlternative(t *testing.T) {
	// This test verifies that toRawPostingGroup correctly handles MatchRegexp
	// matchers where the regex includes an empty-string alternative (e.g. "|val1|val2").
	// Such matchers match the empty string, which means they should also match
	// series where the label is completely absent. This requires a subtracting
	// posting group (allPostings minus non-matching), NOT an intersecting one
	// (which only looks up specific label values and misses absent labels).
	//
	// Background: the binary operation exclude-hints optimization generates matchers
	// like service=~"|checkout|payments" for labels that are absent from some LHS
	// series. The empty alternative ensures RHS series without that label are included.
	// If toRawPostingGroup creates an intersecting group, it looks up postings for
	// {service,""} (explicit empty — rarely exists in the index) but NOT the implicit
	// "no service label" postings, causing series without the label to be incorrectly
	// filtered out.

	testCases := map[string]struct {
		matcher          *labels.Matcher
		expectIsSubtract bool
		expectIsLazy     bool
	}{
		"MatchRegexp with empty alternative should use subtraction": {
			matcher:          labels.MustNewMatcher(labels.MatchRegexp, "service", "|checkout|payments"),
			expectIsSubtract: true,
			expectIsLazy:     true,
		},
		"MatchRegexp without empty alternative should use intersection": {
			matcher:          labels.MustNewMatcher(labels.MatchRegexp, "service", "checkout|payments"),
			expectIsSubtract: false,
			expectIsLazy:     false,
		},
		"MatchRegexp with only empty value should use subtraction": {
			matcher:          labels.MustNewMatcher(labels.MatchRegexp, "service", ""),
			expectIsSubtract: true,
			expectIsLazy:     true,
		},
		"MatchNotRegexp with empty alternative should use lazy intersection": {
			matcher:          labels.MustNewMatcher(labels.MatchNotRegexp, "service", "|checkout"),
			expectIsSubtract: false,
			expectIsLazy:     true,
		},
		"MatchNotRegexp without empty alternative should use fast subtraction": {
			matcher:          labels.MustNewMatcher(labels.MatchNotRegexp, "service", "checkout|payments"),
			expectIsSubtract: true,
			expectIsLazy:     false,
		},
		"MatchRegexp with many alternatives including empty should use subtraction": {
			matcher:          labels.MustNewMatcher(labels.MatchRegexp, "node", "|host-1|host-2|host-3"),
			expectIsSubtract: true,
			expectIsLazy:     true,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			group := toRawPostingGroup(tc.matcher)
			assert.Equal(t, tc.expectIsSubtract, group.isSubtract)
			assert.Equal(t, tc.expectIsLazy, group.isLazy)
		})
	}
}

func TestRawPostingGroup_ToPostingGroup_Lazy(t *testing.T) {
	// The pod label has more values than lazyPostingGroupInitialCapacity, so that the keys and offsets of some matchers grow during the scan.
	labelValues := map[string][]string{"job": {"test"}}
	for i := range 3 * lazyPostingGroupInitialCapacity {
		labelValues["pod"] = append(labelValues["pod"], fmt.Sprintf("pod-%05d", i))
	}

	testBlock := fixtures.SetupTestBlock(t, func(tb testing.TB, appenderFactory func() storage.AppenderV2) {
		app := appenderFactory()
		for _, pod := range labelValues["pod"] {
			_, err := app.Append(0, labels.FromStrings("job", "test", "pod", pod), 0, 0, 0, nil, nil, storage.AOptions{})
			require.NoError(tb, err)
		}
		require.NoError(tb, app.Commit())
	})

	matchers := []*labels.Matcher{
		// For each of these matchers, the keys are all the pod values.
		// pod="", pod=~"" and pod!~".+" match no pod value, but group.isSubtract is true, so the keys are the pod values that the matcher rejects.
		labels.MustNewMatcher(labels.MatchNotEqual, "pod", ""),
		labels.MustNewMatcher(labels.MatchNotRegexp, "pod", ""),
		labels.MustNewMatcher(labels.MatchRegexp, "pod", ".+"),
		labels.MustNewMatcher(labels.MatchEqual, "pod", ""),
		labels.MustNewMatcher(labels.MatchRegexp, "pod", ""),
		labels.MustNewMatcher(labels.MatchNotRegexp, "pod", ".+"),
		// For each of these matchers, there are more keys than lazyPostingGroupInitialCapacity.
		// The keys and offsets start at lazyPostingGroupInitialCapacity, so they grow during the scan.
		labels.MustNewMatcher(labels.MatchRegexp, "pod", "pod-.+"),
		labels.MustNewMatcher(labels.MatchRegexp, "pod", ".*[0-4]"),
		// For each of these matchers, there are fewer keys than lazyPostingGroupInitialCapacity.
		labels.MustNewMatcher(labels.MatchRegexp, "pod", "pod-01.*"),
		labels.MustNewMatcher(labels.MatchNotRegexp, "pod", "pod-01.*"),
		labels.MustNewMatcher(labels.MatchRegexp, "pod", ".*7"),
		labels.MustNewMatcher(labels.MatchRegexp, "pod", "no-such-value.+"),
		labels.MustNewMatcher(labels.MatchNotEqual, "job", ""),
		labels.MustNewMatcher(labels.MatchNotEqual, "unknown", ""),
	}

	for name, headerConfig := range map[string]indexheader.Config{
		"index-header v1": testIndexHeaderV1Config(),
		"index-header v2": indexHeaderBucketReaderConfig(),
	} {
		t.Run(name, func(t *testing.T) {
			block := testBlockToBucketBlock(t, testBlock, headerConfig)()
			t.Cleanup(func() { require.NoError(t, block.indexHeaderReader.Close()) })

			for _, m := range matchers {
				t.Run(m.String(), func(t *testing.T) {
					group := toRawPostingGroup(m)
					require.True(t, group.isLazy)

					filter := m.Matches
					if group.isSubtract {
						filter = not(filter)
					}
					var (
						expectedKeys      []labels.Label
						expectedOffsets   []index.Range
						expectedTotalSize int64
					)
					for _, value := range labelValues[m.Name] {
						if !filter(value) {
							continue
						}
						off, err := block.indexHeaderReader.PostingsOffset(t.Context(), m.Name, value)
						require.NoError(t, err)
						expectedKeys = append(expectedKeys, labels.Label{Name: m.Name, Value: value})
						expectedOffsets = append(expectedOffsets, off)
						expectedTotalSize += off.End - off.Start
					}

					actual, err := group.toPostingGroup(t.Context(), block.indexHeaderReader)
					require.NoError(t, err)
					require.Equal(t, group.isSubtract, actual.isSubtract)
					require.Same(t, m, actual.matcher)
					require.Equal(t, expectedTotalSize, actual.totalSize)
					if len(expectedKeys) == 0 {
						require.Empty(t, actual.keys)
						require.Empty(t, actual.offsets)
						return
					}
					require.Equal(t, expectedKeys, actual.keys)
					require.Equal(t, expectedOffsets, actual.offsets)

					// If a matcher has few keys, its keys and offsets must not have capacity for all the pod values.
					require.LessOrEqual(t, cap(actual.keys), max(lazyPostingGroupInitialCapacity, 2*len(actual.keys)))
					require.LessOrEqual(t, cap(actual.offsets), max(lazyPostingGroupInitialCapacity, 2*len(actual.offsets)))
				})
			}
		})
	}
}

func TestRawPostingGroup_ToPostingGroup_LazyCapacity(t *testing.T) {
	everyLabelValueIsAKey := []*labels.Matcher{
		labels.MustNewMatcher(labels.MatchNotEqual, "pod", ""),
		labels.MustNewMatcher(labels.MatchNotRegexp, "pod", ""),
		labels.MustNewMatcher(labels.MatchRegexp, "pod", ".+"),
		labels.MustNewMatcher(labels.MatchEqual, "pod", ""),
		labels.MustNewMatcher(labels.MatchRegexp, "pod", ""),
		labels.MustNewMatcher(labels.MatchNotRegexp, "pod", ".+"),
	}
	canRejectLabelValues := labels.MustNewMatcher(labels.MatchRegexp, "pod", "pod-.+")

	type testCase struct {
		matcher     *labels.Matcher
		maxValues   int
		values      int
		expectedCap int
	}
	var tests []testCase
	for _, m := range everyLabelValueIsAKey {
		// For these matchers, toPostingGroup knows before the scan that every label value is a key.
		// So the keys and offsets start with a capacity of maxValues.
		tests = append(tests, testCase{matcher: m, maxValues: 5000, values: 2048, expectedCap: 5000})
	}
	tests = append(tests,
		// The capacity of the keys and offsets starts at the lower of maxValues and lazyPostingGroupInitialCapacity.
		// When the keys and offsets are full, the capacity doubles, up to maxValues.
		testCase{matcher: canRejectLabelValues, maxValues: 5000, values: 10, expectedCap: lazyPostingGroupInitialCapacity},
		testCase{matcher: canRejectLabelValues, maxValues: 5000, values: 3000, expectedCap: 4096},
		testCase{matcher: canRejectLabelValues, maxValues: 3000, values: 3000, expectedCap: 3000},
		testCase{matcher: canRejectLabelValues, maxValues: 500, values: 10, expectedCap: 500},
	)

	for _, tc := range tests {
		t.Run(fmt.Sprintf("%s/maxValues=%d/values=%d", tc.matcher, tc.maxValues, tc.values), func(t *testing.T) {
			actual, err := toRawPostingGroup(tc.matcher).toPostingGroup(t.Context(), fixedScanReader{maxValues: tc.maxValues, values: tc.values})
			require.NoError(t, err)
			require.Len(t, actual.keys, tc.values)
			require.Len(t, actual.offsets, tc.values)
			require.Equal(t, int64(tc.values), actual.totalSize)
			require.Equal(t, tc.expectedCap, cap(actual.keys))
			require.Equal(t, tc.expectedCap, cap(actual.offsets))
		})
	}

	for _, m := range []*labels.Matcher{everyLabelValueIsAKey[0], canRejectLabelValues} {
		t.Run(fmt.Sprintf("%s/maxValues is too low", m), func(t *testing.T) {
			const values = 2001
			actual, err := toRawPostingGroup(m).toPostingGroup(t.Context(), fixedScanReader{maxValues: 1000, values: values})
			require.NoError(t, err)
			require.Len(t, actual.keys, values)
			require.Len(t, actual.offsets, values)
			require.Equal(t, int64(values), actual.totalSize)

			// Beyond maxValues, append grows the slices in smaller steps. If the capacity doubled, it would be 4000.
			require.LessOrEqual(t, cap(actual.keys), 3*values/2)
			require.LessOrEqual(t, cap(actual.offsets), 3*values/2)
		})
	}
}

// fixedScanReader is an indexheader.Reader whose ForEachLabelValueOffset passes a fixed maxValues to MaxValuesHint,
// and then calls Collect for a fixed number of label values.
type fixedScanReader struct {
	indexheader.Reader
	maxValues, values int
}

func (r fixedScanReader) ForEachLabelValueOffset(_ context.Context, _ string, _ string, _ func(string) bool, collector streamindex.LabelValueCollector) error {
	collector.MaxValuesHint(r.maxValues)
	for i := range r.values {
		collector.Collect(fmt.Appendf(nil, "pod-%05d", i), index.Range{Start: int64(i), End: int64(i + 1)})
	}
	return nil
}

// BenchmarkRawPostingGroup_ToPostingGroup_Lazy measures toPostingGroup for matchers that scan the values of a label.
// It also measures the memory of one call with measurePeakLiveHeap, and reports two values:
//   - peak-live-B/op is the most memory that the call uses at one time.
//   - retained-B/op is the memory that the returned posting group still holds after the call.
//
// B/op is the total memory that the call allocates.
// B/op is more than the peak if the call frees some of that memory before it returns.
func BenchmarkRawPostingGroup_ToPostingGroup_Lazy(b *testing.B) {
	const podCount = 1_000_000

	testBlock := fixtures.SetupTestBlock(b, func(tb testing.TB, appenderFactory func() storage.AppenderV2) {
		app := appenderFactory()
		for i := range podCount {
			pod := fmt.Sprintf("pod-%07d-%s", i, fixtures.LabelLongSuffix)
			_, err := app.Append(0, labels.FromStrings("pod", pod), 0, 0, 0, nil, nil, storage.AOptions{})
			require.NoError(tb, err)
		}
		require.NoError(tb, app.Commit())
	})

	matchers := []*labels.Matcher{
		// pod!="" selects all 1,000,000 pod values.
		// toPostingGroup knows this before the scan, so it allocates the keys and offsets for all the values at the start of the scan.
		labels.MustNewMatcher(labels.MatchNotEqual, "pod", ""),
		// pod=~"pod-.+" also selects all 1,000,000 pod values.
		// toPostingGroup does not know this before the scan, so the keys and offsets grow during the scan.
		labels.MustNewMatcher(labels.MatchRegexp, "pod", "pod-.+"),
		// pod=~".*5.*" selects the 468,559 pod values whose number contains a 5, which is about half of the values.
		// 468,559 is 10^6 - 9^6, the count of numbers below 10^6 that contain a 5.
		labels.MustNewMatcher(labels.MatchRegexp, "pod", ".*5.*"),
		// pod=~".*-0000042-.*" selects 1 pod value. The regexp has no literal prefix, so the scan reads all 1,000,000 pod values.
		labels.MustNewMatcher(labels.MatchRegexp, "pod", ".*-0000042-.*"),
	}

	// With a cardinality threshold of 100,000, the sparse index-header keeps about 10,000 of the 31,251 sampled entries of pod.
	// So the sampled entries of pod are about 100 values apart, instead of 32.
	const cardinalityThreshold = 100_000

	for _, headerConfig := range []struct {
		name                 string
		config               indexheader.Config
		cardinalityThreshold int
	}{
		{name: "index-header v1", config: testIndexHeaderV1Config()},
		{name: "index-header v2", config: indexHeaderBucketReaderConfig()},
		{name: "index-header v1, cardinality threshold", config: testIndexHeaderV1Config(), cardinalityThreshold: cardinalityThreshold},
		{name: "index-header v2, cardinality threshold", config: indexHeaderBucketReaderConfig(), cardinalityThreshold: cardinalityThreshold},
	} {
		b.Run(headerConfig.name, func(b *testing.B) {
			sampling := streamindex.SamplingConfig{Factor: mimir_tsdb.DefaultPostingOffsetInMemorySampling}
			dir := b.TempDir()
			readerMetrics := indexheader.NewStreamBinaryReaderMetrics(nil)
			if headerConfig.cardinalityThreshold > 0 {
				// A reader applies the cardinality threshold only when it loads the sparse index-header from dir.
				// So the first reader builds the sparse index-header from the full index-header and writes it to dir.
				uncapped, err := indexheader.NewStreamBinaryReader(b.Context(), testBlock.Meta.ULID, testBlock.InstrBkt, dir, headerConfig.config, sampling, log.NewNopLogger(), readerMetrics)
				require.NoError(b, err)
				require.NoError(b, uncapped.Close())
				sampling.CardinalityThreshold = headerConfig.cardinalityThreshold
			}
			reader, err := indexheader.NewStreamBinaryReader(b.Context(), testBlock.Meta.ULID, testBlock.InstrBkt, dir, headerConfig.config, sampling, log.NewNopLogger(), readerMetrics)
			require.NoError(b, err)
			b.Cleanup(func() { require.NoError(b, reader.Close()) })

			for _, m := range matchers {
				b.Run(m.String(), func(b *testing.B) {
					group := toRawPostingGroup(m)
					require.True(b, group.isLazy)

					// Measure the memory in a separate call, because the measurement makes the call slower.
					peak, retained := measurePeakLiveHeap(func() any {
						postingGroup, err := group.toPostingGroup(b.Context(), reader)
						require.NoError(b, err)
						return postingGroup
					})

					b.ReportAllocs()
					for b.Loop() {
						_, err := group.toPostingGroup(b.Context(), reader)
						require.NoError(b, err)
					}
					// Report the metrics after b.Loop, because the first call of b.Loop deletes the reported metrics.
					b.ReportMetric(peak, "peak-live-B/op")
					b.ReportMetric(retained, "retained-B/op")
				})
			}
		})
	}
}

// measurePeakLiveHeap calls f once and returns two values in bytes, both relative to the live heap before f:
//   - peak is the highest live heap while f runs.
//   - retained is the live heap after f returns, while the result of f is still in use.
//     So retained is the memory that the result of f holds.
//
// The live heap is the memory of the objects that the program can still use.
// Only a garbage collection measures the live heap, and the runtime publishes the value when the garbage collection ends.
//
// With a GOMAXPROCS of 2 or less, peak can be lower than the real peak, for two reasons:
//   - A garbage collection counts an object only if the object is still in use when the garbage collection reaches it.
//     With fewer CPUs, the garbage collection is slower, so the garbage collection can miss memory that f uses for only a short time.
//   - With a GOMAXPROCS of 1, f and the goroutine that reads the live heap share one CPU, so the goroutine can miss values.
func measurePeakLiveHeap(f func() any) (peak, retained float64) {
	// With GOGC 2, a garbage collection starts each time that the heap grows by 2%, instead of 100% by default.
	// So the live heap is measured often while f runs.
	previousGOGC := debug.SetGCPercent(2)
	defer debug.SetGCPercent(previousGOGC)

	// The first read of runtime metrics in a process allocates memory that the runtime keeps.
	// Read once now, so that this memory is part of the live heap before f.
	readLiveHeap()

	// A sync.Pool keeps its unused objects through one garbage collection, and the next garbage collection frees these objects.
	// So after two garbage collections, the live heap before f does not include the unused objects of a sync.Pool.
	runtime.GC()
	runtime.GC()
	before := readLiveHeap()

	// The runtime does not keep the highest live heap. Each garbage collection replaces the value of the previous garbage collection.
	// So a goroutine reads the live heap again and again, and keeps the highest value.
	// The goroutine must read each value before the next garbage collection ends, or it can miss the peak.
	// The goroutine asks to sleep only 10µs between two reads, so it reads many times while one garbage collection runs.
	var highest uint64
	var stop atomic.Bool
	defer stop.Store(true) // Stop the goroutine also if f fails the benchmark.
	var wg sync.WaitGroup
	wg.Go(func() {
		// The goroutine uses one sample for all its reads, so that the reads do not allocate memory.
		sample := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
		for !stop.Load() {
			metrics.Read(sample)
			highest = max(highest, sample[0].Value.Uint64())
			time.Sleep(10 * time.Microsecond)
		}
	})

	result := f()

	// f can put objects back in a sync.Pool before it returns, for example a read buffer.
	// The first garbage collection after f still counts these objects, so its live heap is part of the peak.
	// The second garbage collection frees these objects, so its live heap is only the memory that result holds.
	// The goroutine reads until both garbage collections end, because a garbage collection that started during f can end here.
	runtime.GC()
	atReturn := readLiveHeap()
	runtime.GC()
	after := readLiveHeap()
	runtime.KeepAlive(result) // result is in use until here, so both garbage collections count it.

	stop.Store(true)
	wg.Wait() // After wg.Wait returns, the goroutine has stopped, so highest is safe to read.

	// after is in max so that peak is never lower than retained.
	peak = float64(max(highest, atReturn, after)) - float64(before)
	retained = float64(after) - float64(before)
	return peak, retained
}

// readLiveHeap returns the live heap in bytes, as the last garbage collection measured it.
func readLiveHeap() uint64 {
	sample := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	metrics.Read(sample)
	return sample[0].Value.Uint64()
}
