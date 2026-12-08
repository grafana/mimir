// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/storage/mimirengine/labels"
)

func TestHeadEvictionsTrackInsertReviveAndRemoval(t *testing.T) {
	b := newSeriesByName()
	insert := func(pod string, evicted bool) {
		stored := labels.FromSorted([][2]string{{"__name__", "up"}, {"pod", pod}})
		require.True(t, b.insert(labels.StableHash(stored), stored, Series{headEvicted: evicted}))
	}
	insert("active", false)
	insert("restored-evicted", true)
	sees := func(seen bool) entryFilter { return seesAll(seen) }
	headLabelNames := func(epoch uint64, sees entryFilter) []string {
		names := map[string]struct{}{}
		b.headLabelNames(epoch, sees, names)
		return slices.Collect(maps.Keys(names))
	}
	require.ElementsMatch(t, []string{"__name__", "pod"}, headLabelNames(0, sees(false)))
	// The evicted series' ids and counts, which the head's label lookups visit and answer by, are those of a recount.
	check := func() {
		count := 0
		ids := map[uint32]struct{}{}
		var groups, names []uint32
		bump := func(counts []uint32, index uint32) []uint32 {
			for int(index) >= len(counts) {
				counts = append(counts, 0)
			}
			counts[index]++
			return counts
		}
		b.forEach(func(entry *seriesEntry) {
			if entry.series.headEvicted {
				count++
				ids[entry.id] = struct{}{}
				groups = bump(groups, b.refs[entry.id].group)
				entry.labels.RangeNameIDs(func(name uint32) bool {
					if name != metricNameID {
						names = bump(names, name)
					}
					return true
				})
			}
		})
		require.Equal(t, count, b.headEvicted)
		require.Equal(t, len(ids), len(b.evictedIDs))
		for id := range ids {
			require.Contains(t, b.evictedIDs, id)
		}
		trim := func(counts []uint32) []uint32 {
			for len(counts) > 0 && counts[len(counts)-1] == 0 {
				counts = counts[:len(counts)-1]
			}
			if len(counts) == 0 {
				return nil
			}
			return counts
		}
		require.Equal(t, trim(groups), trim(slices.Clone(b.groupEvicted)))
		require.Equal(t, trim(names), trim(slices.Clone(b.evictedLabels)))
	}
	check()
	b.forEach(func(entry *seriesEntry) {
		b.setHeadEvicted(entry, true)
		b.setHeadEvicted(entry, true)
	})
	check()
	check()
	require.Empty(t, headLabelNames(0, sees(false)), "every series left the head, and the lookup sees none")
	require.ElementsMatch(t, []string{"__name__", "pod"}, headLabelNames(0, sees(true)))
	b.forEach(func(entry *seriesEntry) { b.setHeadEvicted(entry, false) })
	check()
	require.ElementsMatch(t, []string{"__name__", "pod"}, headLabelNames(0, sees(false)))
	b.forEach(func(entry *seriesEntry) { b.setHeadEvicted(entry, true) })
	b.retainGroups(nil, func(*seriesEntry) bool { return false })
	check()
	require.Zero(t, b.headEvicted)
	insert("new", false)
	check()
	require.ElementsMatch(t, []string{"__name__", "pod"}, headLabelNames(1, sees(false)))
}

// seesAll is a lookup that sees every series, or only those in the head.
type seesAll bool

func (s seesAll) includes(entry *seriesEntry) bool { return bool(s) || !entry.series.headEvicted }
