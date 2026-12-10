// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/grafana/mimir/pkg/storage/mimirengine/labels"
)

// rangeLabels are the label names and values of the series with data in a block range, head and cold ones: a lookup
// without matchers unions those of the ranges its window covers before the head, rather than checking every series'
// data against the window, as the TSDB's blocks' indexes answer it.
type rangeLabels struct {
	// By label name id, the distinct values, sorted.
	values map[uint32][]string
	// The prunes before the set was built.
	prunes uint64
}

// rangeLabelSets are the sets of the ranges lookups needed. A range's set is built once a lookup needed it, after the
// head was truncated past it: no in-order sample goes there anymore, and series leaving the head take their data to the
// cold blocks, which the set has too. Out-of-order samples, their compactions and the retention change it, which drop
// it.
type rangeLabelSets struct {
	// The sets by range start, replaced whole under mu and never changed once published: a lookup that finds its
	// window's sets loads them without a lock, where every lookup of the tenant took one.
	built atomic.Pointer[map[int64]*rangeLabels]
	mu    sync.Mutex
	// Whether a build runs, in the background: a lookup doesn't wait on one, which held every lookup of the tenant
	// for the seconds a build of a large tenant's ranges took, but checks series instead.
	building bool
	// The out-of-order ranges lookups dropped sets for while a build ran, whose sets it built too early.
	touchedWhileBuilding [][2]int64
	// The builds running, which the store's close waits for, and whether it closed, after which none starts.
	builds sync.WaitGroup
	closed bool
	// The ranges of the out-of-order samples appended since a lookup last looked, whose sets go: appends don't wait on
	// a set being built.
	touchedMu sync.Mutex
	touched   [][2]int64
	// Whether touched has ranges, which only a lookup taking mu drops sets for.
	touchedPending atomic.Bool
	prunes         atomic.Uint64
	// Before it, a prune may have dropped data: retention keeps whatever ends at or after the cutoffs, its series' too,
	// so the sets of the ranges after it stay.
	prunedBefore atomic.Int64
}

// touch records out-of-order samples over [minTime, maxTime].
func (c *rangeLabelSets) touch(minTime, maxTime int64) {
	c.touchedMu.Lock()
	c.touched = append(c.touched, [2]int64{minTime, maxTime})
	c.touchedPending.Store(true)
	c.touchedMu.Unlock()
}

// sets returns the published sets, which callers must not change.
func (c *rangeLabelSets) sets() map[int64]*rangeLabels {
	if built := c.built.Load(); built != nil {
		return *built
	}
	return nil
}

// publish replaces the sets with built.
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

// closedLabels returns the sets of the ranges of the window's data range that the head was truncated past, and the
// window without them, which lookups still check series against, if anything is left. Without all of them it returns
// none, and builds the missing ones in the background.
func (s *Store) closedLabels(view headView, w labelWindow) ([]*rangeLabels, labelWindow) {
	rangeMs := view.rangeMs
	closedEnd := min(rangeStart(view.truncatedTo, rangeMs), satAdd(w.dataEnd, 1))
	if !w.scans() || closedEnd <= w.dataStart {
		return nil, w
	}
	c := &s.rangeLabels
	prunes, prunedBefore := c.prunes.Load(), c.prunedBefore.Load()
	stale := func(start int64, set *rangeLabels) bool { return set.prunes != prunes && start < prunedBefore }
	// Without out-of-order samples to drop sets for, a window whose sets are all there takes no lock.
	if !c.touchedPending.Load() {
		if sets, ok := windowSets(c.sets(), w.dataStart, closedEnd, rangeMs, stale); ok {
			return sets, w.withoutClosed(closedEnd)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.touchedMu.Lock()
	touched := c.touched
	c.touched = nil
	c.touchedPending.Store(false)
	c.touchedMu.Unlock()
	if c.building {
		c.touchedWhileBuilding = append(c.touchedWhileBuilding, touched...)
	}
	built := c.sets()
	kept := make(map[int64]*rangeLabels, len(built))
	for start, set := range built {
		end := start + rangeMs - 1
		dropped := stale(start, set)
		for _, t := range touched {
			dropped = dropped || t[0] <= end && t[1] >= start
		}
		if !dropped {
			kept[start] = set
		}
	}
	if len(kept) != len(built) {
		c.publish(kept)
	}
	var sets []*rangeLabels
	var missing []int64
	for start := w.dataStart; start < closedEnd; start += rangeMs {
		if set, ok := kept[start]; ok {
			sets = append(sets, set)
		} else {
			missing = append(missing, start)
		}
	}
	if len(missing) > 0 {
		if !c.building && !c.closed {
			c.building = true
			c.builds.Add(1)
			go s.buildMissingRangeLabels(missing, rangeMs, prunes, view.blocks, sets)
		}
		return nil, w
	}
	return sets, w.withoutClosed(closedEnd)
}

// windowSets returns the sets of the ranges from start to before end, if all are there and none is stale.
func windowSets(built map[int64]*rangeLabels, start, end, rangeMs int64, stale func(int64, *rangeLabels) bool) ([]*rangeLabels, bool) {
	var sets []*rangeLabels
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

// buildMissingRangeLabels builds the sets of the ranges starting at missing and keeps those nothing changed meanwhile.
func (s *Store) buildMissingRangeLabels(missing []int64, rangeMs int64, prunes uint64, blocks []emulatedBlock, shared []*rangeLabels) {
	defer s.rangeLabels.builds.Done()
	began := time.Now()
	sets := s.buildRangeLabels(missing, rangeMs, prunes, blocks, shared)
	fmt.Fprintf(os.Stderr, "phase=range_labels_built tenant=%s ranges=%d first_ms=%d duration_ms=%d\n", s.tenantID, len(missing), missing[0], time.Since(began).Milliseconds())
	c := &s.rangeLabels
	c.mu.Lock()
	defer c.mu.Unlock()
	prunedBefore := c.prunedBefore.Load()
	built := maps.Clone(c.sets())
	if built == nil {
		built = map[int64]*rangeLabels{}
	}
	for i, start := range missing {
		end := start + rangeMs - 1
		stale := c.prunes.Load() != prunes && start < prunedBefore
		for _, t := range c.touchedWhileBuilding {
			stale = stale || t[0] <= end && t[1] >= start
		}
		if !stale {
			built[start] = sets[i]
		}
	}
	c.publish(built)
	c.building, c.touchedWhileBuilding = false, nil
	if rangeLabelsBuiltHook != nil {
		rangeLabelsBuiltHook()
	}
}

// close waits for the builds running and keeps new ones from starting.
func (c *rangeLabelSets) close() {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.builds.Wait()
}

// rangeLabelsBuiltHook is called after each build, for tests.
var rangeLabelsBuiltHook func()

// rangeLabelsBuilder collects the labels of the series with data in a range, by label name id.
type rangeLabelsBuilder struct {
	values []map[string]struct{}
	// Sets already built, whose strings the new one shares rather than copying the values ranges have in common.
	shared []*rangeLabels
}

func (b *rangeLabelsBuilder) add(id uint32, value string) {
	if int(id) >= len(b.values) {
		b.values = append(b.values, make([]map[string]struct{}, int(id)+1-len(b.values))...)
	}
	set := b.values[id]
	if set == nil {
		set = map[string]struct{}{}
		b.values[id] = set
	}
	if _, seen := set[value]; !seen {
		// The value is a series' buffer or a cold block's memory, neither of which outlives the set.
		set[b.intern(id, value)] = struct{}{}
	}
}

func (b *rangeLabelsBuilder) intern(id uint32, value string) string {
	for _, shared := range b.shared {
		if values := shared.values[id]; len(values) > 0 {
			if index, found := slices.BinarySearch(values, value); found {
				return values[index]
			}
		}
	}
	return strings.Clone(value)
}

// buildRangeLabels builds the sets of the ranges starting at starts, in one pass over the head's series and the cold
// ones.
func (s *Store) buildRangeLabels(starts []int64, rangeMs int64, prunes uint64, blocks []emulatedBlock, shared []*rangeLabels) []*rangeLabels {
	first, last := starts[0], starts[len(starts)-1]+rangeMs-1
	// The ranges end before the head's truncation, so a head series' in-order data in them is the TSDB's blocks'.
	inTSDB := func(series *Series, start, end int64, outOfOrder [][2]int64) bool {
		if series.headEvicted {
			return series.hasDataIn(start, end)
		}
		return series.inTSDBBlocks(start, end, outOfOrder)
	}
	allOutOfOrder := outOfOrderRanges(blocks, first, last)
	outOfOrder := make([][][2]int64, len(starts))
	for i, start := range starts {
		outOfOrder[i] = outOfOrderRanges(blocks, start, start+rangeMs-1)
	}
	perShard := make([][]rangeLabelsBuilder, len(s.shards))
	// One shard after the other: a build is in the background, and a goroutine per shard took every core for the seconds
	// a large tenant's build takes, which queries waited on.
	s.perShardWithColdMaybeParallel(false, func(shard int, t *tenant, read *shardRead) {
		builders := make([]rangeLabelsBuilder, len(starts))
		for i := range builders {
			builders[i].shared = shared
		}
		perShard[shard] = builders
		// Visiting a series again after a restart of the read adds nothing.
		for read.again() {
			t.series.forEachWhile(func(entry *seriesEntry) bool {
				if !read.pause() {
					return false
				}
				if !inTSDB(&entry.series, first, last, allOutOfOrder) {
					return true
				}
				for i, start := range starts {
					if len(starts) == 1 || inTSDB(&entry.series, start, start+rangeMs-1, outOfOrder[i]) {
						entry.labels.RangeIDs(func(id uint32, value string) bool {
							builders[i].add(id, value)
							return true
						})
					}
				}
				return true
			})
		}
		read.headDone()
		var globalIDs []uint32
		for _, block := range read.cold {
			if !block.overlaps(s.tenantID, first, last) {
				continue
			}
			table := block.tenant(s.tenantID)
			globalIDs = globalIDs[:0]
			for _, name := range block.names {
				globalIDs = append(globalIDs, labels.Intern(name))
			}
			for index := range table.seriesCount {
				series := block.seriesIn(table, index)
				for i, start := range starts {
					if table.minTime > start+rangeMs-1 || table.maxTime < start || !series.hasData(start, start+rangeMs-1) {
						continue
					}
					rest := string(series.encoded)
					for len(rest) > 0 {
						local := takeUvarintString(&rest)
						size := takeUvarintString(&rest)
						builders[i].add(globalIDs[local], rest[:size])
						rest = rest[size:]
					}
				}
			}
		}
	})
	sets := make([]*rangeLabels, len(starts))
	for i := range starts {
		merged := map[uint32]map[string]struct{}{}
		for _, builders := range perShard {
			if builders == nil {
				continue
			}
			for id, values := range builders[i].values {
				if values == nil {
					continue
				}
				into := merged[uint32(id)]
				if into == nil {
					merged[uint32(id)] = values
					continue
				}
				for value := range values {
					into[value] = struct{}{}
				}
			}
		}
		set := &rangeLabels{values: make(map[uint32][]string, len(merged)), prunes: prunes}
		for id, values := range merged {
			sorted := make([]string, 0, len(values))
			for value := range values {
				sorted = append(sorted, value)
			}
			slices.Sort(sorted)
			set.values[id] = sorted
		}
		sets[i] = set
	}
	return sets
}

// addNames adds the sets' label names to names.
func addNames(sets []*rangeLabels, names map[string]struct{}) {
	for _, set := range sets {
		for id := range set.values {
			names[labels.Name(id)] = struct{}{}
		}
	}
}

// addValues adds the sets' values of the label with id to values, up to limit.
// mergeValues is the sets' sorted values of label name id, the first limit when limit is positive: merged as sorted
// lists, as the TSDB merges its blocks', where adding them to a set and sorting it took five times the TSDB's time.
func mergeValues(sets []*rangeLabels, id uint32, limit int) []string {
	lists := make([][]string, 0, len(sets))
	for _, set := range sets {
		lists = append(lists, set.values[id])
	}
	return mergeSorted(lists, limit)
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
