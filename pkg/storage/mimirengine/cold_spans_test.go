// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"fmt"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

// A series' span says it has chunks in a range, or none, only when its chunks do, whatever the range and the table's.
func TestColdSpansAgreeWithTheChunks(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for _, width := range []int64{1, 1000, 13 * 3_600_000, 400 * 86_400_000, math.MaxInt64} {
		t.Run(fmt.Sprint(width), func(t *testing.T) {
			base := []int64{0, -width / 2, math.MinInt64}[r.IntN(3)]
			at := func() int64 { return base + r.Int64N(width) }
			var rows []frozenSeries
			for n := range 300 {
				var bounds [][2]int64
				for range 1 + r.IntN(6) {
					from := at()
					to := from + r.Int64N(max(1, min(width/8, math.MaxInt64-from)))
					bounds = append(bounds, [2]int64{from, to})
				}
				rows = append(rows, frozen("synthetic", [][2]string{{"__name__", "up"}, {"pod", fmt.Sprint(n)}}, bounds...))
			}
			block, err := writeColdBlock(t.TempDir(), 1, rows)
			require.NoError(t, err)
			table := block.tenant("synthetic")
			spans := table.seriesSpans()
			for index := range table.seriesCount {
				series := block.seriesIn(table, index)
				minTime, maxTime := int64(math.MaxInt64), int64(math.MinInt64)
				it := series.chunkIter()
				for chunk, more := it.next(); more; chunk, more = it.next() {
					minTime, maxTime = min(minTime, chunk.MinTime), max(maxTime, chunk.MaxTime)
				}
				spans.keep(uint32(index), minTime, maxTime)
				require.NotZero(t, spans.of(uint32(index)))
			}
			edges := []int64{math.MinInt64, table.minTime - 1, table.minTime, table.maxTime, table.maxTime + 1, math.MaxInt64}
			verdicts := map[spanVerdict]int{}
			for range 2000 {
				var start, end int64
				switch r.IntN(3) {
				case 0:
					start, end = edges[r.IntN(len(edges))], edges[r.IntN(len(edges))]
				case 1:
					start = at()
					end = start + r.Int64N(max(1, min(width/50, math.MaxInt64-start)))
				default:
					start, end = at(), at()
				}
				if start > end {
					start, end = end, start
				}
				window := spans.rangeOf(start, end)
				for index := range table.seriesCount {
					series := block.seriesIn(table, index)
					has := series.hasData(start, end)
					verdict := window.verdict(spans.of(uint32(index)))
					verdicts[verdict]++
					switch verdict {
					case spanOutside:
						require.False(t, has, "series %d in [%d, %d]", index, start, end)
					case spanInside:
						require.True(t, has, "series %d in [%d, %d]", index, start, end)
					case spanUnknown:
						t.Fatal("a kept span is unknown")
					}
				}
			}
			if width > 1 {
				require.Positive(t, verdicts[spanOutside])
			}
			require.Positive(t, verdicts[spanInside])
		})
	}
}

// A series without chunks, or outside its table's range, keeps no span, and is decoded again.
func TestColdSpansOfSeriesTheyCannotTell(t *testing.T) {
	block, err := writeColdBlock(t.TempDir(), 1, []frozenSeries{
		frozen("synthetic", [][2]string{{"__name__", "up"}, {"pod", "a"}}, [2]int64{10, 20}),
		frozen("synthetic", [][2]string{{"__name__", "up"}, {"pod", "b"}}, [2]int64{30, 40}),
	})
	require.NoError(t, err)
	table := block.tenant("synthetic")
	spans := table.seriesSpans()
	for _, bounds := range [][2]int64{{math.MaxInt64, math.MinInt64}, {5, 20}, {10, 45}} {
		spans.keep(0, bounds[0], bounds[1])
		require.Equal(t, spanUnknown, spans.rangeOf(0, 100).verdict(spans.of(0)))
	}
	spans.keep(0, 10, 20)
	spans.keep(1, 30, 40)
	require.Equal(t, spanInside, spans.rangeOf(0, 100).verdict(spans.of(0)))
	require.Equal(t, spanOutside, spans.rangeOf(25, 100).verdict(spans.of(0)))
	require.Equal(t, spanInside, spans.rangeOf(25, 100).verdict(spans.of(1)))
	require.Equal(t, spanOutside, spans.rangeOf(0, 25).verdict(spans.of(1)))
	require.Equal(t, spanAcross, spans.rangeOf(32, 38).verdict(spans.of(1)))
}

// BenchmarkColdSelectionFirstAfterChurn is BenchmarkColdSelectionAfterChurn's first select of the blocks, which finds out
// the spans of the series it decodes, as the first select of a merged block does.
func BenchmarkColdSelectionFirstAfterChurn(b *testing.B) {
	cold := churnColdState(b)
	for _, q := range churnQueries() {
		compiled, err := compilePromMatchers(nil, q.matchers)
		require.NoError(b, err)
		b.Run(q.name, func(b *testing.B) {
			selection := takeColdSelection()
			defer selection.give()
			b.ReportAllocs()
			for b.Loop() {
				for _, block := range cold.blocks {
					block.tenant("synthetic").spans.Store(nil)
				}
				selection.reset()
				new(Store).selectCold("synthetic", cold, compiled, compiled, nil, selectorID(compiled), nil, q.start, q.end, retainedEverything, 0, selection)
			}
		})
	}
}
