// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"maps"
	"slices"

	"github.com/grafana/mimir/pkg/storage/mimirengine/labels"
)

// blockLabels are the label names and values of a block's series, as the TSDB's block index has them: a lookup without
// matchers unions those of the blocks its window sees, rather than looking each series up in each block.
type blockLabels struct {
	// By label name, the metric name's too: sorted and distinct.
	values map[string][]string
}

// blockLabelsBuilder collects the labels of a block's series as the block is written.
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
		set, known := b.values[name]
		if !known {
			set = map[string]struct{}{}
			b.values[b.intern(name, "", false)] = set
		}
		if _, seen := set[value]; !seen {
			set[b.intern(name, value, true)] = struct{}{}
		}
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

// mergeBlockLabels is the labels of a block rewritten with more series: nil, when either has none.
func mergeBlockLabels(a, b *blockLabels) *blockLabels {
	if a == nil || b == nil {
		return nil
	}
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

// labeled reports whether every block the window sees has its labels: those of the engine's state when it started
// don't, nor those of the out-of-order head, which the lookups then look up series by series.
func (w labelWindow) labeled() bool {
	for index := range w.blocks {
		if w.blocks[index].labels == nil && len(w.blocks[index].series) > 0 {
			return false
		}
	}
	return true
}

// labelNamesOfBlocks is LabelNames without matchers, of a window whose blocks have their labels: those of the head's
// series, when the window sees the head, and of the blocks', which have those of the series that left the head and of
// the cold ones.
func (s *Store) labelNamesOfBlocks(window labelWindow) []string {
	names := map[string]struct{}{}
	for index := range window.blocks {
		if blockLabels := window.blocks[index].labels; blockLabels != nil {
			for name := range blockLabels.values {
				names[name] = struct{}{}
			}
		}
	}
	if window.head {
		epoch := s.evictEpoch.Load()
		for _, shard := range s.shards {
			shard.RLock()
			if t := shard.tenant.Load(); t != nil {
				t.series.headLabelNames(epoch, nil, names)
			}
			shard.RUnlock()
		}
	}
	return sortedKeys(names)
}

// labelValuesOfBlocks is labelNamesOfBlocks for a label's values, or false when the head keeps too many of them to
// answer without visiting its series.
func (s *Store) labelValuesOfBlocks(name string, window labelWindow, limit valueLimit) ([]string, bool) {
	values := map[string]struct{}{}
	for index := range window.blocks {
		if blockLabels := window.blocks[index].labels; blockLabels != nil {
			for _, value := range blockLabels.values[name] {
				if limit.reached(values) {
					break
				}
				values[value] = struct{}{}
			}
		}
	}
	if window.head && !limit.reached(values) {
		id, known := labels.Lookup(name)
		epoch := s.evictEpoch.Load()
		for _, shard := range s.shards {
			shard.RLock()
			t := shard.tenant.Load()
			ok := true
			switch {
			case t == nil:
			case name == metricNameLabel:
				for groupID := range t.series.groups {
					if limit.reached(values) {
						break
					}
					if len(t.series.groups[groupID].entries) > 0 {
						values[t.series.groupNames[groupID]] = struct{}{}
					}
				}
			case known:
				var cached map[string]struct{}
				if cached, ok = t.series.headLabelValuesWithEvicted(id, epoch); ok {
					for value := range cached {
						if limit.reached(values) {
							break
						}
						values[value] = struct{}{}
					}
				}
			}
			shard.RUnlock()
			if !ok {
				return nil, false
			}
		}
	}
	return sortedKeys(values), true
}
