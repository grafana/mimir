// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWindowSeenRecordsFromTheSecondAsk(t *testing.T) {
	table := &coldTenantIndex{seriesCount: 100}
	key := windowKey{start: 1, end: 2, blocks: 3}
	require.Nil(t, table.windowSeenBy(key), "a window asked once has no record")
	record := table.windowSeenBy(key)
	require.NotNil(t, record)
	require.Same(t, record, table.windowSeenBy(key))
	require.Equal(t, int32(2), record.uses.Load())

	checks := 0
	seen := func() bool { checks++; return true }
	require.True(t, record.sees(7, seen))
	require.True(t, record.sees(7, seen))
	require.Equal(t, 1, checks, "a series is checked once")
	require.False(t, record.sees(8, func() bool { return false }))
	require.False(t, record.sees(8, func() bool { panic("known") }))
}

func TestWindowSeenForgetsTheOldestWindows(t *testing.T) {
	table := &coldTenantIndex{seriesCount: 10}
	for n := range maxWindowsSeen + 1 {
		key := windowKey{start: int64(n)}
		table.windowSeenBy(key)
		require.NotNil(t, table.windowSeenBy(key))
	}
	require.Len(t, table.windowsSeen, maxWindowsSeen)
	require.Nil(t, table.windowSeenBy(windowKey{start: 0}), "the oldest window was forgotten")
}

func TestWindowSeenCompletesWithTheFewSeries(t *testing.T) {
	const series = 1000
	for _, tc := range []struct {
		name     string
		sees     func(int) bool
		want     []uint32
		wantsFew bool
	}{
		{"none", func(int) bool { return false }, nil, true},
		{"few", func(index int) bool { return index%100 == 3 }, []uint32{3, 103, 203, 303, 403, 503, 603, 703, 803, 903}, true},
		{"many", func(index int) bool { return index%2 == 0 }, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := &coldTenantIndex{seriesCount: series}
			table.windowSeenBy(windowKey{})
			record := table.windowSeenBy(windowKey{})
			// Series checked before completion keep what they were found to be.
			require.Equal(t, tc.sees(3), record.sees(3, func() bool { return tc.sees(3) }))
			var wg sync.WaitGroup
			for range 4 {
				wg.Go(func() {
					list, few := record.complete(series, func(index int) bool {
						if index == 3 {
							panic("known")
						}
						return tc.sees(index)
					})
					require.Equal(t, tc.wantsFew, few)
					if few {
						require.Equal(t, tc.want, list)
					}
				})
			}
			wg.Wait()
			for index := range series {
				// Past few, completion stops checking: the rest are checked as lookups reach them.
				require.Equal(t, tc.sees(index), record.sees(index, func() bool {
					if tc.wantsFew {
						panic(fmt.Sprint("unknown ", index))
					}
					return tc.sees(index)
				}))
			}
		})
	}
}

// The window's data range and the idle blocks it sees are part of its key: new blocks, such as written or pruned, aren't
// answered with what the old ones saw.
func TestKeyOfWindowChangesWithItsBlocks(t *testing.T) {
	block := emulatedBlock{minTime: 0, maxTime: 10, series: []uint64{1, 2, 3}, createdMs: 5, idleEvicted: true}
	window := func(blocks ...emulatedBlock) labelWindow {
		w := dataWindow(0, 10)
		w.headIdle = blocks
		return w
	}
	base := keyOfWindow(window(block))
	require.Equal(t, base, keyOfWindow(window(block)))
	for name, changed := range map[string]emulatedBlock{
		"series":     {minTime: 0, maxTime: 10, series: []uint64{1, 2, 3, 4}, createdMs: 5, idleEvicted: true},
		"no series":  {minTime: 0, maxTime: 10, createdMs: 5, idleEvicted: true},
		"created":    {minTime: 0, maxTime: 10, series: []uint64{1, 2, 3}, createdMs: 6, idleEvicted: true},
		"range":      {minTime: 0, maxTime: 11, series: []uint64{1, 2, 3}, createdMs: 5, idleEvicted: true},
		"other hash": {minTime: 0, maxTime: 10, series: []uint64{0, 2, 3}, createdMs: 5, idleEvicted: true},
	} {
		require.NotEqual(t, base, keyOfWindow(window(changed)), name)
	}
	require.NotEqual(t, base, keyOfWindow(window(block, block)))
	require.NotEqual(t, base, keyOfWindow(window()))
	other := dataWindow(0, 20)
	other.headIdle = []emulatedBlock{block}
	require.NotEqual(t, base, keyOfWindow(other))
}
