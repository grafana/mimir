// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"fmt"
	"log/slog"
	"slices"
	"testing"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/labels"
)

// The selects that find the blocks of a name and their candidates in the shard's layout select what each block's own
// lookups do, as freezes, merges and retention change the blocks.
func TestColdLayoutSelectsAsBlocks(t *testing.T) {
	cold := &coldState{logger: slog.Default(), directory: t.TempDir()}
	t.Cleanup(func() { require.NoError(t, cold.close()) })
	serial := 0
	freeze := func(names, pods int, from, to int64) {
		var series []frozenSeries
		for name := range names {
			for range pods {
				serial++
				series = append(series, tinyColdSeries(tinyName(name), fmt.Sprintf("pod-%d", serial), serial, from, to, uint64(serial), 10))
			}
		}
		block, err := writeColdBlock(cold.directory, cold.nextID, series)
		require.NoError(t, err)
		cold.nextID++
		cold.blocks = append(cold.blocks, block)
		cold.changed()
	}
	var queries [][]compiledMatcher
	for name := range 12 {
		for _, matchers := range [][]*promlabels.Matcher{
			{eq("__name__", tinyName(name))},
			{eq("__name__", tinyName(name)), eq("job", "job-1")},
			{eq("__name__", tinyName(name)), re("namespace", "ns-1|ns-2|ns-9")},
			{eq("__name__", tinyName(name)), promlabels.MustNewMatcher(promlabels.MatchNotEqual, "env", "prod")},
			{re("__name__", tinyName(name)+"|"+tinyName(name+1))},
		} {
			compiled, err := compilePromMatchers(nil, matchers)
			require.NoError(t, err)
			queries = append(queries, compiled)
		}
	}
	check := func(stage string) {
		for _, compiled := range queries {
			// Thrice: the second select of a selector keeps what its candidates matched, which the third uses.
			for round := range 3 {
				for _, window := range [][2]int64{{0, tinyNow}, {tinyNow - realisticHoursMs, tinyNow}, {tinyNow - 3*realisticHoursMs, tinyNow - 2*realisticHoursMs}} {
					var want []string
					cold.matching("synthetic", compiled, window[0], window[1], func(series *coldSeries) {
						want = append(want, string(series.labels()))
					})
					slices.Sort(want)
					want = slices.Compact(want)
					selection := takeColdSelection()
					new(Store).selectCold("synthetic", cold, compiled, compiled, nil, selectorID(compiled), nil, window[0], window[1], retainedEverything, 0, selection)
					var got []string
					for _, candidate := range selection.candidates {
						got = append(got, string(candidate.labels))
					}
					selection.give()
					slices.Sort(got)
					require.Equal(t, want, got, "%s, round %d", stage, round)
				}
			}
		}
		require.NotNil(t, cold.layoutOf("synthetic"), stage)
	}
	freeze(10, 3, tinyNow-13*realisticHoursMs, tinyNow-4*realisticHoursMs)
	freeze(12, 2, tinyNow-4*realisticHoursMs, tinyNow-2*realisticHoursMs)
	freeze(3, 2, tinyNow-2*realisticHoursMs, tinyNow-30*60_000)
	check("frozen")
	// The freezes of the compactions after, each a block after the others.
	freeze(2, 1, tinyNow-90*60_000, tinyNow-25*60_000)
	check("one more")
	freeze(5, 1, tinyNow-80*60_000, tinyNow-20*60_000)
	check("another")
	// A merge of the blocks in the middle, then retention dropping the oldest.
	require.NoError(t, cold.merge(1, 3))
	check("merged")
	cold.prune(&retained{cutoff: tinyNow - 3*realisticHoursMs}, 0)
	check("pruned")
	require.Len(t, cold.blocks, 3)
}

// A shard holds series of a name when a block of its layout does.
func TestColdLayoutNames(t *testing.T) {
	cold := &coldState{}
	for id, names := range [][]int{{0, 1, 2}, {2, 3}, {5}} {
		var series []frozenSeries
		for _, name := range names {
			series = append(series, tinyColdSeries(tinyName(name), "pod", name, 0, 1000, uint64(name), 10))
		}
		block, err := writeColdBlock(t.TempDir(), uint64(id), series)
		require.NoError(t, err)
		cold.blocks = append(cold.blocks, block)
	}
	layout := cold.layoutOf("synthetic")
	require.NotNil(t, layout)
	for name, want := range map[int]uint64{0: 0b001, 1: 0b001, 2: 0b011, 3: 0b010, 4: 0, 5: 0b100} {
		require.Equal(t, blockMask{want}, layout.names[labels.ValueHash(tinyName(name))], tinyName(name))
	}
	require.Nil(t, cold.layoutOf("other").tables[0])
}
