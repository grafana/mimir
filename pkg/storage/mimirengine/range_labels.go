// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"cmp"
	"maps"
	"math"
	"math/bits"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// rangeLabels are the label names and values of the series with data in a block range, head and cold ones, each
// found the first time a lookup without matchers needed it: such a lookup unions those of the ranges its window covers
// before the head, rather than checking every series' data against the window, as the TSDB's blocks' indexes answer
// it.
type rangeLabels struct {
	start, end int64
	// The prunes before the range was first looked up.
	prunes uint64
	// mu guards finding and the replacement of values. finding is held, by label name id or namesKey, while a lookup
	// finds the range's names or a label's values: lookups needing the same wait for it rather than doing it again,
	// and those of other labels don't, which a label crawl's concurrent first lookups of a window did.
	mu      sync.Mutex
	finding map[uint32]*sync.Mutex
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

// namesKey is the key of finding of the range's names.
const namesKey = math.MaxUint32

// lockFinding locks the finding of key, which the caller unlocks.
func (r *rangeLabels) lockFinding(key uint32) *sync.Mutex {
	r.mu.Lock()
	if r.finding == nil {
		r.finding = map[uint32]*sync.Mutex{}
	}
	finding := r.finding[key]
	if finding == nil {
		finding = &sync.Mutex{}
		r.finding[key] = finding
	}
	r.mu.Unlock()
	finding.Lock()
	return finding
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

// closedLabels returns the ranges of the window's data range that the head was truncated past and a block has data of,
// and the window without them, which lookups still check series against, if anything is left. The TSDB has no block of
// the others, which a range would only find nothing in after checking every series: a lookup of a week found the
// labels of the ranges of the days before the retention.
func (s *Store) closedLabels(view headView, w labelWindow) ([]*rangeLabels, labelWindow) {
	rangeMs := view.rangeMs
	closedEnd := min(rangeStart(view.truncatedTo, rangeMs), satAdd(w.dataEnd, 1))
	if !w.scans() || closedEnd <= w.dataStart {
		return nil, w
	}
	c := &s.rangeLabels
	prunes, prunedBefore := c.prunes.Load(), c.prunedBefore.Load()
	stale := func(start int64, set *rangeLabels) bool { return set.prunes != prunes && start < prunedBefore }
	var starts []int64
	for start := w.dataStart; start < closedEnd; start += rangeMs {
		for i := range view.blocks {
			if view.blocks[i].minTime <= start+rangeMs-1 && view.blocks[i].maxTime > start {
				starts = append(starts, start)
				break
			}
		}
	}
	if len(starts) == 0 {
		return nil, w.withoutClosed(closedEnd)
	}
	if sets, ok := windowSets(c.sets(), starts, stale); ok {
		return sets, w.withoutClosed(closedEnd)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	built := c.sets()
	kept := make(map[int64]*rangeLabels, len(built)+len(starts))
	for start, set := range built {
		if !stale(start, set) {
			kept[start] = set
		}
	}
	sets := make([]*rangeLabels, 0, len(starts))
	for _, start := range starts {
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

// windowSets returns the ranges starting at starts, if all are there and none is stale.
func windowSets(built map[int64]*rangeLabels, starts []int64, stale func(int64, *rangeLabels) bool) ([]*rangeLabels, bool) {
	sets := make([]*rangeLabels, 0, len(starts))
	for _, start := range starts {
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
func (s *Store) rangeNames(view headView, sets []*rangeLabels, names []string) []string {
	for _, set := range sets {
		found := set.names.Load()
		if found == nil {
			finding := set.lockFinding(namesKey)
			if found = set.names.Load(); found == nil {
				sorted := sortedNameKeys(s.labelNamesIn(view.rangeWindow(set.start), nil))
				found = &sorted
				set.names.Store(found)
			}
			finding.Unlock()
		}
		names = mergeLabelNames(names, *found)
	}
	return names
}

// Adjacent ranges often have identical names. Keep the caller's owned
// slice in that case, and never expose a cached slice for mutation.
func mergeLabelNames(names, cached []string) []string {
	if len(cached) == 0 || slices.Equal(names, cached) {
		return names
	}
	if len(names) == 0 {
		return slices.Clone(cached)
	}
	return mergeTwo(names, cached, 0)
}

// rangeValues returns the values of label name id in each range, as many as limit when positive, finding them in the
// ranges no lookup found as many in yet.
func (s *Store) rangeValues(view headView, sets []*rangeLabels, name string, id uint32, limit int) [][]string {
	lists := make([][]string, 0, len(sets))
	for i, set := range sets {
		values, ok := set.valuesOf(id, limit)
		if !ok {
			finding := set.lockFinding(id)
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
				set.mu.Lock()
				byID := map[uint32]rangeValues{}
				if previous := set.values.Load(); previous != nil {
					byID = maps.Clone(*previous)
				}
				byID[id] = rangeValues{values: values, complete: limit <= 0 || len(values) < limit}
				set.values.Store(&byID)
				set.mu.Unlock()
			}
			finding.Unlock()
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
	if len(kept) == 0 {
		return nil
	}
	result := mergeLists(kept, limit, true)
	if result.borrowed || result.scratch != nil {
		defer result.release()
		return slices.Clone(result.values)
	}
	return result.values
}

// mergeAny is mergeSorted when any limit of the lists' values will do: it merges only the longest lists it takes to have
// as many, where the smallest limit values took merging every shard's.
func mergeAny(lists [][]string, limit int) []string {
	if limit <= 0 || len(lists) < 2 {
		return mergeSorted(lists, limit)
	}
	lists = slices.Clone(lists)
	slices.SortStableFunc(lists, func(a, b []string) int { return cmp.Compare(len(b), len(a)) })
	total, needed := 0, 0
	for needed < len(lists) && total < limit {
		total += len(lists[needed])
		needed++
	}
	merged := mergeSorted(lists[:needed], limit)
	if len(merged) >= limit || needed == len(lists) {
		return merged
	}
	// The lists shared values.
	return mergeSorted(append(lists[needed:], merged), limit)
}

// Intermediate unions live only until their parent is merged. Size classes keep
// small queries from retaining a large query's scratch space.
var mergeBuffers [10]sync.Pool

type mergedValues struct {
	values   []string
	scratch  *[]string
	borrowed bool
}

func (m mergedValues) release() {
	if m.scratch != nil {
		clear(m.values)
		mergeBuffers[bits.Len(uint(cap(m.values)-1))-8].Put(m.scratch)
	}
}

// Equal subtrees can share a cached input. Only the final result must be
// owned by the caller, who may overwrite its elements.
func mergeLists(lists [][]string, limit int, root bool) mergedValues {
	if len(lists) == 1 {
		return mergedValues{values: lists[0], borrowed: true}
	}
	mid := len(lists) / 2
	left := mergeLists(lists[:mid], limit, false)
	right := mergeLists(lists[mid:], limit, false)
	a, b := left.values, right.values
	if slices.Equal(a, b) {
		right.release()
		return left
	}
	size := len(a) + len(b)
	if limit > 0 {
		size = min(limit, size)
	}
	var result mergedValues
	if !root && size >= 256 && size <= 1<<17 {
		class := bits.Len(uint(size-1)) - 8
		buf, _ := mergeBuffers[class].Get().(*[]string)
		if buf == nil {
			v := make([]string, 0, 256<<class)
			buf = &v
		}
		result.scratch = buf
		result.values = mergeInto(*buf, a, b, size)
	} else {
		result.values = mergeInto(make([]string, 0, size), a, b, size)
	}
	left.release()
	right.release()
	return result
}

// mergeTwo is the union of the sorted a and b, the first limit when limit is positive.
func mergeTwo(a, b []string, limit int) []string {
	size := len(a) + len(b)
	if limit > 0 {
		size = min(size, limit)
	}
	return mergeInto(make([]string, 0, size), a, b, size)
}

func mergeInto(merged, a, b []string, size int) []string {
	i, j := 0, 0
	for i < len(a) && j < len(b) && len(merged) < size {
		switch strings.Compare(a[i], b[j]) {
		case -1:
			merged = append(merged, a[i])
			i++
		case 1:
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
