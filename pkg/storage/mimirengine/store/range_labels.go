// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/grafana/mimir/pkg/storage/mimirengine/labels"
)

// rangeLabels are the label names and values of the series with data in a block range, head and cold ones, each
// found the first time a lookup without matchers needed it: such a lookup unions those of the ranges its window covers
// before the head, rather than checking every series' data against the window, as the TSDB's blocks' indexes answer
// it.
type rangeLabels struct {
	start, end int64
	// The prunes before the range was first looked up.
	prunes uint64
	// Held while finding the range's names or a label's values: lookups needing the same wait for the one finding them
	// rather than doing it again.
	mu sync.Mutex
	// The names, sorted, once a lookup found them.
	names atomic.Pointer[[]string]
	// By label name id, the values lookups found, replaced whole under mu.
	values atomic.Pointer[map[uint32]rangeValues]
}

// rangeValues are the values of a label in a range: all of them, or as many as the limit of the lookup that found them.
type rangeValues struct {
	values   []string
	complete bool
}

// valuesOf returns the values of label name id, if the range has as many as a lookup with limit needs.
func (r *rangeLabels) valuesOf(id uint32, limit int) ([]string, bool) {
	byID := r.values.Load()
	if byID == nil {
		return nil, false
	}
	found, ok := (*byID)[id]
	if !ok || !found.complete && (limit <= 0 || len(found.values) < limit) {
		return nil, false
	}
	return found.values, true
}

// rangeLabelSets are the ranges lookups needed. A range is looked up once the head was truncated past it: no in-order
// sample goes there anymore, and series leaving the head take their data to the cold blocks, which the range has too.
// Out-of-order compactions and the retention change it, which drop it. Out-of-order samples don't: like the TSDB's,
// lookups only see them once a compaction wrote them to a block.
type rangeLabelSets struct {
	// The ranges by start, replaced whole under mu: a lookup that finds its window's loads them without a lock.
	built atomic.Pointer[map[int64]*rangeLabels]
	mu    sync.Mutex
	// prunes counts the prunes; before prunedBefore, a prune may have dropped data: retention keeps whatever ends at or
	// after the cutoffs, its series' too, so the ranges after it stay.
	prunes       atomic.Uint64
	prunedBefore atomic.Int64
}

// touch drops the ranges overlapping [minTime, maxTime], to which an out-of-order compaction wrote.
func (c *rangeLabelSets) touch(minTime, maxTime int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	built := c.sets()
	kept := make(map[int64]*rangeLabels, len(built))
	for start, set := range built {
		if minTime > set.end || maxTime < start {
			kept[start] = set
		}
	}
	if len(kept) != len(built) {
		c.publish(kept)
	}
}

// sets returns the published ranges, which callers must not change.
func (c *rangeLabelSets) sets() map[int64]*rangeLabels {
	if built := c.built.Load(); built != nil {
		return *built
	}
	return nil
}

// publish replaces the ranges with built.
func (c *rangeLabelSets) publish(built map[int64]*rangeLabels) {
	c.built.Store(&built)
}

// pruned records a prune of the data before before.
func (c *rangeLabelSets) pruned(before int64) {
	for {
		previous := c.prunedBefore.Load()
		if before <= previous || c.prunedBefore.CompareAndSwap(previous, before) {
			break
		}
	}
	c.prunes.Add(1)
}

// closedLabels returns the ranges of the window's data range that the head was truncated past, and the window without
// them, which lookups still check series against, if anything is left.
func (s *Store) closedLabels(view headView, w labelWindow) ([]*rangeLabels, labelWindow) {
	rangeMs := view.rangeMs
	closedEnd := min(rangeStart(view.truncatedTo, rangeMs), satAdd(w.dataEnd, 1))
	if !w.scans() || closedEnd <= w.dataStart {
		return nil, w
	}
	c := &s.rangeLabels
	prunes, prunedBefore := c.prunes.Load(), c.prunedBefore.Load()
	stale := func(start int64, set *rangeLabels) bool { return set.prunes != prunes && start < prunedBefore }
	if sets, ok := windowSets(c.sets(), w.dataStart, closedEnd, rangeMs, stale); ok {
		return sets, w.withoutClosed(closedEnd)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	built := c.sets()
	kept := make(map[int64]*rangeLabels, len(built)+int((closedEnd-w.dataStart)/rangeMs))
	for start, set := range built {
		if !stale(start, set) {
			kept[start] = set
		}
	}
	var sets []*rangeLabels
	for start := w.dataStart; start < closedEnd; start += rangeMs {
		set, ok := kept[start]
		if !ok {
			set = &rangeLabels{start: start, end: start + rangeMs - 1, prunes: prunes}
			kept[start] = set
		}
		sets = append(sets, set)
	}
	c.publish(kept)
	return sets, w.withoutClosed(closedEnd)
}

// windowSets returns the ranges from start to before end, if all are there and none is stale.
func windowSets(built map[int64]*rangeLabels, start, end, rangeMs int64, stale func(int64, *rangeLabels) bool) ([]*rangeLabels, bool) {
	sets := make([]*rangeLabels, 0, (end-start+rangeMs-1)/rangeMs)
	for ; start < end; start += rangeMs {
		set, ok := built[start]
		if !ok || stale(start, set) {
			return nil, false
		}
		sets = append(sets, set)
	}
	return sets, true
}

// withoutClosed is the window without the ranges before closedEnd, which their sets answer for.
func (w labelWindow) withoutClosed(closedEnd int64) labelWindow {
	w.dataStart = closedEnd
	w.scanStart = w.dataStart
	for i := range w.headIdle {
		w.scanStart = min(w.scanStart, w.headIdle[i].minTime)
	}
	return w
}

// rangeWindow is the label window of a range the head was truncated past: the series with data in it, as the TSDB's
// block of it has them.
func (h headView) rangeWindow(start int64) labelWindow {
	end := start + h.rangeMs - 1
	return labelWindow{rangeStart: start, rEnd: end, dataStart: start, dataEnd: end, scanStart: start, scanEnd: end, headMin: max(h.headMin, h.minTime), outOfOrder: outOfOrderRanges(h.blocks, start, end)}
}

// rangeNames returns the label names of the ranges, finding those of the ranges no lookup found them of yet.
func (s *Store) rangeNames(view headView, sets []*rangeLabels, names map[string]struct{}) {
	for _, set := range sets {
		found := set.names.Load()
		if found == nil {
			set.mu.Lock()
			if found = set.names.Load(); found == nil {
				inRange := s.labelNamesIn(view.rangeWindow(set.start), nil)
				sorted := make([]string, 0, len(inRange))
				for name := range inRange {
					// Cold blocks' names are their memory, which goes with them.
					sorted = append(sorted, labels.Name(labels.Intern(name)))
				}
				slices.Sort(sorted)
				found = &sorted
				set.names.Store(found)
			}
			set.mu.Unlock()
		}
		for _, name := range *found {
			names[name] = struct{}{}
		}
	}
}

// rangeValues returns the values of label name id in each range, as many as limit when positive, finding them in the
// ranges no lookup found as many in yet.
func (s *Store) rangeValues(view headView, sets []*rangeLabels, name string, id uint32, limit int) [][]string {
	lists := make([][]string, 0, len(sets))
	for i, set := range sets {
		values, ok := set.valuesOf(id, limit)
		if !ok {
			set.mu.Lock()
			if values, ok = set.valuesOf(id, limit); !ok {
				values = mergeSorted(s.labelValuesIn(view.rangeWindow(set.start), name, id, true, nil, limit), limit)
				// The values are series' buffers and cold blocks' memory, which go with them: the neighbouring ranges'
				// mostly have them already.
				var shared [][]string
				for _, other := range [...]int{i - 1, i + 1} {
					if other >= 0 && other < len(sets) {
						if found, ok := sets[other].valuesOf(id, 0); ok {
							shared = append(shared, found)
						}
					}
				}
				for j, value := range values {
					values[j] = intern(shared, value)
				}
				byID := map[uint32]rangeValues{}
				if previous := set.values.Load(); previous != nil {
					byID = maps.Clone(*previous)
				}
				byID[id] = rangeValues{values: values, complete: limit <= 0 || len(values) < limit}
				set.values.Store(&byID)
			}
			set.mu.Unlock()
		}
		lists = append(lists, values)
	}
	return lists
}

// intern returns value as shared has it, or a copy.
func intern(shared [][]string, value string) string {
	for _, values := range shared {
		if index, found := slices.BinarySearch(values, value); found {
			return values[index]
		}
	}
	return strings.Clone(value)
}

// mergeSorted is the union of the sorted lists, in order, the first limit when limit is positive: merged in pairs,
// halving the lists each round. A lookup merges a list per shard, cold block and range, which mostly have the same
// values: a pass over every list's next value for each value out cost the number of lists for each.
func mergeSorted(lists [][]string, limit int) []string {
	kept := make([][]string, 0, len(lists))
	for _, list := range lists {
		if len(list) > 0 {
			if limit > 0 && len(list) > limit {
				list = list[:limit]
			}
			kept = append(kept, list)
		}
	}
	switch len(kept) {
	case 0:
		return nil
	case 1:
		return slices.Clone(kept[0])
	}
	for len(kept) > 1 {
		next := kept[:0]
		for i := 0; i < len(kept); i += 2 {
			if i+1 == len(kept) {
				next = append(next, kept[i])
				continue
			}
			next = append(next, mergeTwo(kept[i], kept[i+1], limit))
		}
		kept = next
	}
	return kept[0]
}

// mergeTwo is the union of the sorted a and b, the first limit when limit is positive.
func mergeTwo(a, b []string, limit int) []string {
	size := len(a) + len(b)
	if limit > 0 {
		size = min(size, limit)
	}
	merged := make([]string, 0, size)
	i, j := 0, 0
	for i < len(a) && j < len(b) && len(merged) < size {
		switch {
		case a[i] < b[j]:
			merged = append(merged, a[i])
			i++
		case a[i] > b[j]:
			merged = append(merged, b[j])
			j++
		default:
			merged = append(merged, a[i])
			i, j = i+1, j+1
		}
	}
	merged = append(merged, a[i:min(len(a), i+size-len(merged))]...)
	merged = append(merged, b[j:min(len(b), j+size-len(merged))]...)
	return merged
}
