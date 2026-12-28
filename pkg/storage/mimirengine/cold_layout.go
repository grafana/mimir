// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"maps"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
)

// maxLayoutBlocks is how many cold blocks a shard can have for its layout to be made: a block is a bit of a name's. Twice
// what a word has: a large tenant's shards fall behind their merges past one, and every select then looked at every
// block, which took twice as long.
const maxLayoutBlocks = 128

// blockMask is a bit for each block of a layout.
type blockMask [maxLayoutBlocks / 64]uint64

// allBlocks has every block's bit.
var allBlocks = blockMask{^uint64(0), ^uint64(0)}

func (m *blockMask) set(position int) {
	m[position/64] |= 1 << (position % 64)
}

func (m blockMask) empty() bool {
	return m == blockMask{}
}

// next returns the first position from position whose bit is set, or -1.
func (m blockMask) next(position int) int {
	for word := position / 64; word < len(m); word++ {
		rest := m[word]
		if word == position/64 {
			rest >>= position % 64
			if rest != 0 {
				return position + bits.TrailingZeros64(rest)
			}
			continue
		}
		if rest != 0 {
			return word*64 + bits.TrailingZeros64(rest)
		}
	}
	return -1
}

// coldLayout is what the selects of a shard need of its cold blocks as they are, for a tenant: which blocks have series of
// each metric name. A select of a name looked at every block for it, which for the many names that are in few blocks was
// a few cache misses in each block of each shard for nothing.
type coldLayout struct {
	// The blocks it is of: writers never change a slice of blocks they published, so the same first block and count are
	// the same blocks.
	blocks []*coldBlock
	tenant string
	// By block, the tenant's table in it, or nil.
	tables []*coldTenantIndex
	// By metric name hash, a bit for each block whose table has series of a name of the hash.
	names map[uint64]blockMask
	// The candidates of the selectors that came in, by their id, in each block: one lookup a shard for a select, where
	// each block's own lookup was a few cache misses of every block the select read.
	selectors *layoutSelectors
	// The selectors of the layout before, whose candidates a selector that comes in again takes for the blocks both have,
	// and by position the position each block had in it, or -1: compactions change the blocks every minute, about as
	// often as rulers send a selector again. Only the last one's, which the next layout clears, and not the layout: it
	// would keep the blocks merges dropped.
	from          atomic.Pointer[layoutSelectors]
	fromPositions []int8
}

type layoutSelectors struct {
	sync.RWMutex
	byID map[uint64]*layoutSelector
}

func (s *layoutSelectors) get(id uint64) *layoutSelector {
	s.RLock()
	defer s.RUnlock()
	return s.byID[id]
}

// maxLayoutSelectors is how many selectors a layout keeps the candidates of: at this many they are all dropped, which the
// selectors in use fill again.
const maxLayoutSelectors = 1024

// layoutSelector is a selector's candidates in each block of a layout, with the selector's matchers, which tell it apart
// from another of the same id.
type layoutSelector struct {
	parts []selectorPart
	// By block position, nil until a select found them, or when there were too many to keep.
	blocks []atomic.Pointer[cachedCandidates]
}

// noCandidates is the kept candidates of a block that has none for a selector, which most blocks with the selector's
// metric name are for one of a matcher besides it.
var noCandidates = matchedCandidates(nil, 0)

// matchedCandidates is kept candidates whose match bits are known.
func matchedCandidates(list []uint32, matched uint64) *cachedCandidates {
	kept := &cachedCandidates{list: list}
	kept.matched.Store(matched)
	kept.matchedSet.Store(true)
	return kept
}

func (l *coldLayout) of(blocks []*coldBlock, tenant string) bool {
	return len(l.blocks) == len(blocks) && len(blocks) > 0 && &l.blocks[0] == &blocks[0] && l.tenant == tenant
}

// extends reports whether blocks are l's with more after them, as a freeze leaves them.
func (l *coldLayout) extends(blocks []*coldBlock, tenant string) bool {
	return len(l.blocks) < len(blocks) && len(l.blocks) > 0 && &l.blocks[0] == &blocks[0] && l.tenant == tenant
}

// layoutOf returns the layout of the shard's blocks for the tenant, made by the first select after they changed, or nil
// when there are too many blocks or another select is making it: the caller then looks at each block. Callers hold the
// shard's lock, read or written.
func (c *coldState) layoutOf(tenant string) *coldLayout {
	blocks := c.blocks
	if len(blocks) == 0 || len(blocks) > maxLayoutBlocks {
		return nil
	}
	current := c.layout.Load()
	if current != nil && current.of(blocks, tenant) {
		return current
	}
	// The selects meanwhile look at each block rather than wait.
	if !c.layoutBuild.TryLock() {
		return nil
	}
	defer c.layoutBuild.Unlock()
	if current = c.layout.Load(); current != nil && current.of(blocks, tenant) {
		return current
	}
	layout := newColdLayout(blocks, tenant, current)
	c.layout.Store(layout)
	return layout
}

// newColdLayout makes the layout of blocks, from previous when they are its with a block after, which is how a freeze
// changes them every compaction: only the new block's names are read.
func newColdLayout(blocks []*coldBlock, tenant string, previous *coldLayout) *coldLayout {
	layout := &coldLayout{blocks: blocks, tenant: tenant, tables: make([]*coldTenantIndex, len(blocks)), selectors: &layoutSelectors{}}
	if previous != nil && previous.tenant == tenant {
		layout.from.Store(previous.selectors)
		layout.fromPositions = make([]int8, len(blocks))
		for position, block := range blocks {
			layout.fromPositions[position] = int8(slices.Index(previous.blocks, block))
		}
		// No chain of layouts stays reachable.
		previous.from.Store(nil)
	}
	from := 0
	if previous != nil && previous.extends(blocks, tenant) {
		from = len(previous.blocks)
		copy(layout.tables, previous.tables)
		layout.names = maps.Clone(previous.names)
	}
	if layout.names == nil {
		layout.names = map[uint64]blockMask{}
	}
	for position := from; position < len(blocks); position++ {
		block := blocks[position]
		table := block.tenant(tenant)
		layout.tables[position] = table
		if table == nil {
			continue
		}
		local, ok := block.localIDs[metricNameLabel]
		if !ok {
			continue
		}
		start, end := block.nameRange(table, local)
		for index := start; index < end; index++ {
			_, hash, _ := block.entry(table, index)
			mask := layout.names[hash]
			mask.set(position)
			layout.names[hash] = mask
		}
	}
	return layout
}

// selector returns what the layout keeps of the selector, which it then keeps, or nil when it keeps another selector of
// the same id: the caller then uses each block's own.
func (l *coldLayout) selector(s *coldSelector) *layoutSelector {
	kept := l.selectors.get(s.id)
	if kept != nil {
		if s.same(kept.parts) {
			return kept
		}
		return nil
	}
	fresh := &layoutSelector{blocks: make([]atomic.Pointer[cachedCandidates], len(l.blocks))}
	if from := l.from.Load(); from != nil {
		if old := from.get(s.id); old != nil && s.same(old.parts) {
			fresh.parts = old.parts
			for position, was := range l.fromPositions {
				if was >= 0 {
					fresh.blocks[position].Store(old.blocks[was].Load())
				}
			}
		}
	}
	if fresh.parts == nil {
		fresh.parts = s.keptParts()
	}
	l.selectors.Lock()
	defer l.selectors.Unlock()
	if kept = l.selectors.byID[s.id]; kept != nil {
		if s.same(kept.parts) {
			return kept
		}
		return nil
	}
	if l.selectors.byID == nil || len(l.selectors.byID) >= maxLayoutSelectors {
		l.selectors.byID = map[uint64]*layoutSelector{}
	}
	l.selectors.byID[s.id] = fresh
	return fresh
}

// candidates is coldBlock.matchedCachedIn for the block at position, with what the layout keeps of the selector.
func (k *layoutSelector) candidates(position int, block *coldBlock, table *coldTenantIndex, tenant string, selector *coldSelector, matchers []compiledMatcher) (list []uint32, hit bool, matched uint64, ready bool) {
	slot := &k.blocks[position]
	if kept := slot.Load(); kept != nil {
		if ready := kept.matchedSet.Load(); ready || len(kept.list) > 64 {
			return kept.list, true, kept.matched.Load(), ready
		}
		// One bit per candidate, found the second time the selector reads the block: most selectors come in once.
		verdicts := newRegexVerdicts(selector.matchers)
		for i, at := range kept.list {
			series := block.seriesIn(table, int(at))
			if matchesWithVerdicts(&series, selector.matchers, verdicts) {
				matched |= uint64(1) << i
			}
		}
		slot.Store(matchedCandidates(kept.list, matched))
		return kept.list, true, matched, true
	}
	list, _, inRoom := block.candidatesInto(tenant, matchers, selector.room)
	switch {
	case len(list) == 0:
		slot.Store(noCandidates)
	case len(list) <= maxCachedCandidates:
		if inRoom {
			// The next block's candidates go in the room.
			list = slices.Clone(list)
		}
		slot.Store(&cachedCandidates{list: list})
	}
	return list, false, 0, false
}
