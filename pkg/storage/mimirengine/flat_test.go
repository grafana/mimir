// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

// The ref table answers like a Go map through growth, deletions that move refs back into the
// holes, and shrinking.
func TestRefIndexMatchesAMap(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	var table refIndex
	want := map[uint64]refLocation{}
	var live []uint64
	next := uint64(0)
	for step := range 200_000 {
		switch {
		// Mostly new refs, counting up like the engine's, early on; mostly removals later.
		case len(live) == 0 || rng.IntN(10) < 6-step/50_000*2:
			next++
			ref := next<<refShardBits | 3
			location := refLocation{uint32(rng.IntN(50)), int32(rng.IntN(1 << 20))}
			table.set(ref, location)
			want[ref] = location
			live = append(live, ref)
		case rng.IntN(4) == 0:
			ref := live[rng.IntN(len(live))]
			location := refLocation{uint32(rng.IntN(50)), int32(rng.IntN(1 << 20))}
			table.set(ref, location)
			want[ref] = location
		default:
			at := rng.IntN(len(live))
			ref := live[at]
			live[at] = live[len(live)-1]
			live = live[:len(live)-1]
			table.delete(ref)
			delete(want, ref)
		}
		if step%997 == 0 {
			require.Equal(t, len(want), table.len())
			for ref, location := range want {
				got, ok := table.get(ref)
				require.True(t, ok, ref)
				require.Equal(t, location, got)
			}
			for range 100 {
				_, ok := table.get((next+uint64(rng.IntN(1000))+1)<<refShardBits | 3)
				require.False(t, ok)
			}
		}
	}
	require.Less(t, len(table.slots), 8*max(table.len(), 8)+1, "it gave back the slots of removed refs")
	table.delete(12345 << refShardBits)
	require.Equal(t, len(want), table.len(), "deleting a missing ref changes nothing")
}

// The hash table finds each hash's latest entry, also among hashes sharing their tag or their
// slot, which only the entries' full hashes tell apart.
func TestHashIndexMatchesAMap(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	var (
		index   hashIndex
		entries []seriesEntry
		want    = map[uint64]int32{}
	)
	hashes := make([]uint64, 0, 3000)
	for range 1000 {
		hash := rng.Uint64()
		// Same tag, other slot; same slot, other tag.
		hashes = append(hashes, hash, hash^0xffff, hash^(0xffff<<40))
	}
	for range 20_000 {
		hash := hashes[rng.IntN(len(hashes))]
		entries = append(entries, seriesEntry{hash: hash})
		index.set(hash, int32(len(entries)-1), entries)
		want[hash] = int32(len(entries) - 1)
	}
	for _, hash := range hashes {
		got, ok := index.get(hash, entries)
		expected, present := want[hash]
		require.Equal(t, present, ok)
		require.Equal(t, expected, got)
	}
	_, ok := index.get(rng.Uint64(), entries)
	require.False(t, ok)
	require.Equal(t, len(want), index.used)
	require.False(t, tableFull(index.used, len(index.slots)))
}

// Looking a batch of hashes up level by level finds what looking each up does: series the cache has, series it
// doesn't, slots of another series of the same tag, and slots past what their group holds.
func TestLocationCandidatesOfMatchCandidate(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	groups := make([]group, 4)
	var cache locationCache
	var hashes []uint64
	for g := range groups {
		for range 500 {
			hash := rng.Uint64()
			groups[g].entries = append(groups[g].entries, seriesEntry{hash: hash})
			hashes = append(hashes, hash)
		}
	}
	for g := range groups {
		for index, entry := range groups[g].entries {
			switch rng.IntN(4) {
			case 0:
				// Not cached.
			case 1:
				// A series of the bucket and tag of this one's comes first.
				twin := entry.hash ^ 1<<40
				groups[g].entries = append(groups[g].entries, seriesEntry{hash: twin})
				cache.remember(entry.hash, uint32(g), index, 4000)
				cache.remember(twin, uint32(g), len(groups[g].entries)-1, 4000)
			case 2:
				// Where the group no longer reaches.
				cache.remember(entry.hash, uint32(g), 10_000, 4000)
			default:
				cache.remember(entry.hash, uint32(g), index, 4000)
			}
		}
	}
	for range 200 {
		var batch [lookupBatch]uint64
		count := 1 + rng.IntN(lookupBatch)
		for k := range count {
			if rng.IntN(8) == 0 {
				batch[k] = rng.Uint64()
			} else {
				batch[k] = hashes[rng.IntN(len(hashes))]
			}
		}
		got := cache.candidatesOf(&batch, count, groups, nil)
		require.Len(t, got, count)
		for k := range count {
			want := cache.candidate(batch[k], groups)
			require.Equal(t, want.entry, got[k].entry)
			if want.entry != nil {
				require.Equal(t, want.group, got[k].group)
				require.Equal(t, want.index, got[k].index)
			}
		}
	}
}
