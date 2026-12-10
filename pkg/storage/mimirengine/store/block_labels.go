// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"maps"
	"math"
	"slices"
	"sync"

	"github.com/grafana/mimir/pkg/storage/mimirengine/labels"
)

// blockLabels are the label names and values of a block's series, as the TSDB's block index has them: a lookup without
// matchers unions those of the blocks its window sees, rather than looking each series up in each block.
type blockLabels struct {
	// By label name, the metric name's too: sorted and distinct.
	values map[string][]string
}

// blockLabelsBuilder collects the labels of a block's series.
type blockLabelsBuilder struct {
	values map[string]map[string]struct{}
	// The newest block's labels, whose strings the block shares rather than copying the values blocks have in common.
	previous *blockLabels
}

func newBlockLabelsBuilder(previous *blockLabels) *blockLabelsBuilder {
	return &blockLabelsBuilder{values: map[string]map[string]struct{}{}, previous: previous}
}

func (b *blockLabelsBuilder) add(ls labels.Labels) {
	it := ls.Iter()
	for name, value, ok := it.Next(); ok; name, value, ok = it.Next() {
		b.addPair(name, value)
	}
}

// addPair adds a label, whose strings may be a cold block's memory or a series' buffer.
func (b *blockLabelsBuilder) addPair(name, value string) {
	set, known := b.values[name]
	if !known {
		set = map[string]struct{}{}
		b.values[b.intern(name, "", false)] = set
	}
	if _, seen := set[value]; !seen {
		set[b.intern(name, value, true)] = struct{}{}
	}
}

// intern returns the previous block's copy of the name or value, or a copy of its own: the series' label buffers don't
// outlive the series, where the block outlives them.
func (b *blockLabelsBuilder) intern(name, value string, isValue bool) string {
	if b.previous != nil {
		if !isValue {
			for known := range b.previous.values {
				if known == name {
					return known
				}
			}
		} else if values, ok := b.previous.values[name]; ok {
			if index, found := slices.BinarySearch(values, value); found {
				return values[index]
			}
		}
	}
	if isValue {
		return detach(value)
	}
	return detach(name)
}

func (b *blockLabelsBuilder) build() *blockLabels {
	built := &blockLabels{values: make(map[string][]string, len(b.values))}
	for name, set := range b.values {
		built.values[name] = slices.Sorted(maps.Keys(set))
	}
	return built
}

// mergeBlockLabels is the union of two blocks' labels.
func mergeBlockLabels(a, b *blockLabels) *blockLabels {
	merged := &blockLabels{values: make(map[string][]string, max(len(a.values), len(b.values)))}
	for name, values := range a.values {
		merged.values[name] = values
	}
	for name, values := range b.values {
		existing, ok := merged.values[name]
		if !ok {
			merged.values[name] = values
			continue
		}
		union := make([]string, 0, len(existing)+len(values))
		i, j := 0, 0
		for i < len(existing) && j < len(values) {
			switch {
			case existing[i] < values[j]:
				union = append(union, existing[i])
				i++
			case existing[i] > values[j]:
				union = append(union, values[j])
				j++
			default:
				union = append(union, existing[i])
				i, j = i+1, j+1
			}
		}
		union = append(union, existing[i:]...)
		union = append(union, values[j:]...)
		merged.values[name] = slices.Clip(union)
	}
	return merged
}

// blockLabelKey is a block's record: a block written again for its range is a new one, with other series.
type blockLabelKey struct {
	minTime, maxTime, createdMs, dataEnd int64
	kind                                 byte
	count                                int
	first, last                          uint64
}

func keyOfBlock(b *emulatedBlock) blockLabelKey {
	key := blockLabelKey{minTime: b.minTime, maxTime: b.maxTime, createdMs: b.createdMs, dataEnd: b.dataEnd, kind: b.kind(), count: len(b.series)}
	if len(b.series) > 0 {
		key.first, key.last = b.series[0], b.series[len(b.series)-1]
	}
	return key
}

// blockLabelSets are the labels of the blocks lookups needed, built the first time from the blocks' hashes: most
// blocks are never asked for without matchers, and those written before a restart would otherwise have none.
type blockLabelSets struct {
	mu    sync.Mutex
	built map[blockLabelKey]*blockLabels
}

// blockLabelsOf returns the labels of each of the window's blocks, nil for a block without series, building those it
// doesn't have yet. A block's series are the head's that are still there and the cold ones that left it: one pass over
// both builds every missing block at once.
func (s *Store) blockLabelsOf(window labelWindow) []*blockLabels {
	sets := &s.blockLabels
	sets.mu.Lock()
	defer sets.mu.Unlock()
	if sets.built == nil {
		sets.built = map[blockLabelKey]*blockLabels{}
	}
	out := make([]*blockLabels, len(window.blocks))
	var missing []int
	var previous *blockLabels
	start, end := int64(math.MaxInt64), int64(math.MinInt64)
	for index := range window.blocks {
		block := &window.blocks[index]
		if len(block.series) == 0 {
			continue
		}
		if built, ok := sets.built[keyOfBlock(block)]; ok {
			out[index], previous = built, built
			continue
		}
		missing = append(missing, index)
		start, end = min(start, block.minTime), max(end, block.maxTime)
	}
	if len(missing) == 0 {
		return out
	}
	perShard := make([][]*blockLabelsBuilder, len(s.shards))
	s.perShardWithColdParallel(func(shard int, t *tenant, read *shardRead) {
		builders := make([]*blockLabelsBuilder, len(missing))
		for i := range builders {
			builders[i] = newBlockLabelsBuilder(previous)
		}
		perShard[shard] = builders
		// Visiting a series again after a restart of the read adds nothing.
		for read.again() {
			t.series.forEachWhile(func(entry *seriesEntry) bool {
				if !read.pause() {
					return false
				}
				for i, index := range missing {
					if window.blocks[index].holds(entry.hash) {
						builders[i].add(entry.labels)
					}
				}
				return true
			})
		}
		read.headDone()
		for _, block := range read.cold {
			if !block.overlaps(s.tenantID, start, end) {
				continue
			}
			table := block.tenant(s.tenantID)
			for index := range table.seriesCount {
				hash := block.labelsHash(table, index)
				loaded := false
				var series coldSeries
				for i, at := range missing {
					if !window.blocks[at].holds(hash) {
						continue
					}
					if !loaded {
						series, loaded = block.seriesIn(table, index), true
					}
					series.Range(builders[i].addPair)
				}
			}
		}
	})
	for i, index := range missing {
		merged := &blockLabels{values: map[string][]string{}}
		for _, builders := range perShard {
			if builders != nil {
				merged = mergeBlockLabels(merged, builders[i].build())
			}
		}
		out[index] = merged
		sets.built[keyOfBlock(&window.blocks[index])] = merged
	}
	// The sets of blocks the engine no longer has go with them.
	current := map[blockLabelKey]struct{}{}
	for _, block := range s.headView().blocks {
		current[keyOfBlock(&block)] = struct{}{}
	}
	for key := range sets.built {
		if _, ok := current[key]; !ok {
			delete(sets.built, key)
		}
	}
	return out
}

// labelNamesOfBlocks is LabelNames without matchers of a window that doesn't see the head, under full block emulation:
// the head's series it sees are in its blocks, but for the series that left the head, which it may see by their data.
// Windows that see the head have the head's cached names instead.
func (s *Store) labelNamesOfBlocks(window labelWindow) []string {
	names := map[string]struct{}{}
	for _, blockLabels := range s.blockLabelsOf(window) {
		if blockLabels != nil {
			for name := range blockLabels.values {
				names[name] = struct{}{}
			}
		}
	}
	s.forEachEvictedSeen(window, func(entry *seriesEntry) {
		entry.labels.Range(func(name, _ string) { names[name] = struct{}{} })
	})
	return sortedKeys(names)
}

// labelValuesOfBlocks is labelNamesOfBlocks for a label's values.
func (s *Store) labelValuesOfBlocks(name string, window labelWindow, limit valueLimit) []string {
	values := map[string]struct{}{}
	for _, blockLabels := range s.blockLabelsOf(window) {
		if blockLabels != nil {
			for _, value := range blockLabels.values[name] {
				if limit.reached(values) {
					break
				}
				values[value] = struct{}{}
			}
		}
	}
	s.forEachEvictedSeen(window, func(entry *seriesEntry) {
		if value := entry.labels.Get(name); value != "" && !limit.reached(values) {
			values[value] = struct{}{}
		}
	})
	return sortedKeys(values)
}

// forEachEvictedSeen calls visit with each series that left the head that the window sees, with its shard locked.
func (s *Store) forEachEvictedSeen(window labelWindow, visit func(*seriesEntry)) {
	for _, shard := range s.shards {
		shard.RLock()
		if t := shard.tenant.Load(); t != nil && t.series.headEvicted > 0 {
			for id := range t.series.evictedIDs {
				if entry := t.series.entryOf(id); entry != nil && window.includes(entry) {
					visit(entry)
				}
			}
		}
		shard.RUnlock()
	}
}
