// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"maps"
	"sync"
	"sync/atomic"
)

// maxWindowsSeen is how many label windows a tenant's table of a cold block remembers which series they see, past
// which it forgets the oldest.
const maxWindowsSeen = 8

// windowKey identifies a label window by the range of its blocks and the blocks themselves, which are never modified:
// each change of the engine's blocks makes new ones.
type windowKey struct {
	start, end int64
	blocks     uint64
}

func keyOfWindow(w labelWindow) windowKey {
	hash := mixWindowKey(uint64(w.scanStart), uint64(w.scanEnd), uint64(len(w.headIdle)))
	for i := range w.headIdle {
		b := &w.headIdle[i]
		hash = mixWindowKey(hash, uint64(b.minTime), uint64(b.maxTime), uint64(b.createdMs), uint64(b.dataEnd), uint64(len(b.series)))
		if len(b.series) > 0 {
			hash = mixWindowKey(hash, b.series[0], b.series[len(b.series)-1])
		}
	}
	return windowKey{start: w.dataStart, end: w.dataEnd, blocks: hash}
}

func mixWindowKey(hash uint64, values ...uint64) uint64 {
	for _, v := range values {
		hash ^= v + 0x9e3779b97f4a7c15 + hash<<6 + hash>>2
	}
	return hash
}

// windowSeen is, for a label window, whether it sees each series of a tenant's table of a cold block: two bits each,
// whether it is known, and whether the window sees it, set by the first lookup that checks the series. A client
// walking every label name asks each one's values over the same few windows, which checked every series again for
// each name.
type windowSeen struct {
	key   windowKey
	words []atomic.Uint64
	// How many lookups asked for the record since it was made, which the second one completes.
	uses atomic.Int32
	// The series the window sees, once every series was checked, when they are few of the table's.
	completing sync.Once
	list       []uint32
	few        bool
	// By label name, the values of the series the window sees, for lookups without matchers: a block doesn't change,
	// and a window's next lookup of the label, like a dashboard's refresh, checked the same series again. Replaced whole
	// under valuesMu, so a lookup of a label already there takes no lock.
	valuesMu sync.Mutex
	values   atomic.Pointer[map[string][]string]
}

// valuesOf returns the label's values of the series the window sees, from compute the first time.
func (w *windowSeen) valuesOf(name string, compute func() []string) []string {
	if published := w.values.Load(); published != nil {
		if values, ok := (*published)[name]; ok {
			return values
		}
	}
	w.valuesMu.Lock()
	defer w.valuesMu.Unlock()
	var next map[string][]string
	if published := w.values.Load(); published != nil {
		if values, ok := (*published)[name]; ok {
			return values
		}
		next = maps.Clone(*published)
	} else {
		next = map[string][]string{}
	}
	values := compute()
	next[name] = values
	w.values.Store(&next)
	return values
}

// fewSeenFraction is the share of a table's series below which a window's lookups visit the series it sees rather than
// the label's postings or index.
const fewSeenFraction = 16

// complete checks every series the window wasn't known to see or not with seen, once, and returns those it sees when
// they are few: a lookup without matchers then visits them only, like the TSDB's index of a small block.
func (w *windowSeen) complete(seriesCount int, seen func(index int) bool) ([]uint32, bool) {
	w.completing.Do(func() {
		var list []uint32
		for index := range seriesCount {
			if w.sees(index, func() bool { return seen(index) }) {
				if len(list) >= seriesCount/fewSeenFraction {
					return
				}
				list = append(list, uint32(index))
			}
		}
		w.list, w.few = list, true
	})
	return w.list, w.few
}

// sees is whether the window sees the series at index, which seen tells the first time.
func (w *windowSeen) sees(index int, seen func() bool) bool {
	word := &w.words[index/32]
	shift := uint(index%32) * 2
	if bits := word.Load() >> shift; bits&1 != 0 {
		return bits&2 != 0
	}
	ok := seen()
	known := uint64(1)
	if ok {
		known |= 2
	}
	word.Or(known << shift)
	return ok
}

// windowSeenBy returns the table's record of which series the window sees, or nil the first time the window is asked:
// lookups over windows that move with time, most of them, ask each once, and would make a record of every series for
// nothing.
func (t *coldTenantIndex) windowSeenBy(key windowKey) *windowSeen {
	t.windowsSeenLock.Lock()
	defer t.windowsSeenLock.Unlock()
	for _, seen := range t.windowsSeen {
		if seen.key != key {
			continue
		}
		if seen.words == nil {
			seen.words = make([]atomic.Uint64, (t.seriesCount+31)/32)
		}
		seen.uses.Add(1)
		return seen
	}
	if len(t.windowsSeen) >= maxWindowsSeen {
		t.windowsSeen = append(t.windowsSeen[:0:0], t.windowsSeen[1:]...)
	}
	t.windowsSeen = append(t.windowsSeen, &windowSeen{key: key})
	return nil
}
