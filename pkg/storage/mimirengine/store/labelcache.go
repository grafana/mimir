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

// maxCachedValues is how many distinct values of one label a shard caches: a label with more is
// looked up by scanning the series.
const maxCachedValues = 1 << 20

// headLabels answers label names and values lookups over every series of a shard without a
// matcher, which would otherwise visit each series. A series that left the head is not part of
// the answer, so it only answers while no series of the shard is evicted from it.
type headLabels struct {
	mu       sync.Mutex
	removals uint64
	epoch    uint64
	// The postings' ids the dictionaries were taken by: a rebuild of the postings, once many series were removed,
	// numbers the series anew, and the dictionaries start over.
	dictionaryEpoch uint64
	values          map[uint32]*labelValueSet
	// The values of each label in the shard, with those of series removed since, which only select none: apart from
	// values, which a removal clears, so that idle eviction doesn't have every lookup visit the shard's series again.
	dictionaries map[uint32]*labelValueSet
	// The name groups' ids by name, replaced whole: groups are never removed, so a lookup that finds as many as the
	// shard has takes no lock.
	groupsByName atomic.Pointer[[]uint32]
	// By label name id, its values in order as of the shard's series, replaced whole: a lookup the shard's series
	// didn't change since takes no lock.
	sortedValues atomic.Pointer[map[uint32]sortedValues]
	// The metric names of the groups with a series in the head, as of groupsChanged.
	headNames atomic.Pointer[headMetricNameGroups]
}

// headMetricNameGroups are a shard's metric names in order: those of the groups with a series in the head, which every
// lookup whose window has the head sees, and the groups of only series that left it, which only those whose window
// sees one of them do.
type headMetricNameGroups struct {
	changes     uint64
	names       []string
	evictedOnly []uint32
}

// sortedValues are a label's values in order, as of the series the shard had: its removals, the evictions, and how
// many it added.
type sortedValues struct {
	removals, epoch uint64
	added           int
	values          []string
}

type labelValueSet struct {
	upto     int
	set      map[string]struct{}
	overflow bool
	// The set's values in order, once a lookup needed them so.
	sorted []string
}

// refresh brings the cache up to date with the shard's series. Callers hold the shard's lock, so its series don't
// change meanwhile.
func (h *headLabels) refresh(b *seriesByName, epoch uint64) {
	if h.removals != b.removals || h.epoch != epoch {
		h.removals, h.epoch, h.values = b.removals, epoch, nil
	}
}

// entryFilter says which series a lookup sees: a lookup's window, by pointer, which converts without allocating.
type entryFilter interface {
	includes(entry *seriesEntry) bool
}

// headLabelNames adds the label names of the shard's series that sees says the lookup sees to names, without
// visiting them: the series in the head by their counts, and only the series that left the head but not the index by
// sees.
func (b *seriesByName) headLabelNames(epoch uint64, sees entryFilter, names map[string]struct{}) {
	b.headLabels.mu.Lock()
	defer b.headLabels.mu.Unlock()
	b.headLabels.refresh(b, epoch)
	// The names only evicted series have, which they only add if the lookup sees one of them.
	var onlyEvicted map[uint32]struct{}
	if b.len > b.headEvicted {
		names[metricNameLabel] = struct{}{}
	} else if b.len > 0 {
		onlyEvicted = map[uint32]struct{}{metricNameID: {}}
	}
	for id, count := range b.labelSeries {
		if count == 0 {
			continue
		}
		if id >= len(b.evictedLabels) || count > b.evictedLabels[id] {
			names[labels.Name(uint32(id))] = struct{}{}
			continue
		}
		if onlyEvicted == nil {
			onlyEvicted = map[uint32]struct{}{}
		}
		onlyEvicted[uint32(id)] = struct{}{}
	}
	// Without a filter, the caller has the names of the series that left the head otherwise.
	if len(onlyEvicted) > 0 && sees != nil {
		b.evictedNames(names, onlyEvicted, sees)
	}
}

// evictedNames adds the names of onlyEvicted that a series that left the head has, and the lookup sees, to names. Its
// own function: what its closure captures escapes, which the lookups without such names don't pay for.
func (b *seriesByName) evictedNames(names map[string]struct{}, onlyEvicted map[uint32]struct{}, sees entryFilter) {
	for id := range b.evictedIDs {
		if len(onlyEvicted) == 0 {
			break
		}
		entry := b.entryOf(id)
		if entry == nil || !sees.includes(entry) {
			continue
		}
		entry.labels.RangeNameIDs(func(name uint32) bool {
			if _, ok := onlyEvicted[name]; ok {
				names[labels.Name(name)] = struct{}{}
				delete(onlyEvicted, name)
			}
			return true
		})
	}
}

// valueSet brings the values of the label in the cache up to date with the shard's series, and
// returns them, or nil when there are too many to keep. Callers hold the shard's lock and the
// cache's.
func (h *headLabels) valueSet(b *seriesByName, id uint32) *labelValueSet {
	return valueSetIn(&h.values, b, id)
}

// valueSetIn is valueSet over the sets, the head's values or its dictionaries.
func valueSetIn(sets *map[uint32]*labelValueSet, b *seriesByName, id uint32) *labelValueSet {
	vs := (*sets)[id]
	if vs == nil {
		vs = b.valuesFromPostings(id)
		if *sets == nil {
			*sets = map[uint32]*labelValueSet{}
		}
		(*sets)[id] = vs
	}
	if vs.overflow {
		return nil
	}
	// Only the series added since the last lookup.
	for ; vs.upto < len(b.refs); vs.upto++ {
		b.visitRefs(b.refs[vs.upto:vs.upto+1], func(entry *seriesEntry) bool {
			if value, ok := labelValue(entry.labels, id); ok {
				if _, seen := vs.set[value]; !seen {
					vs.set[detach(value)] = struct{}{}
				}
			}
			return true
		})
		if len(vs.set) > maxCachedValues {
			vs.overflow, vs.set, vs.sorted = true, nil, nil
			return nil
		}
	}
	return vs
}

// headLabelValues returns the values of the label of the shard's series, as a set that callers must not change, when
// it can without visiting every series each time: while no series that left the head but not the index has the label,
// whose values the lookup may not see, and which the postings then answer for by a series of each value.
func (b *seriesByName) headLabelValues(id uint32, epoch uint64) (map[string]struct{}, bool) {
	if int(id) < len(b.evictedLabels) && b.evictedLabels[id] > 0 {
		return nil, false
	}
	return b.headLabelValuesWithEvicted(id, epoch)
}

// headLabelValuesSorted is headLabelValues in order, which callers must not change: lookups merge the shards' lists
// rather than sorting their union, which took most of a lookup's time.
func (b *seriesByName) headLabelValuesSorted(id uint32, epoch uint64) ([]string, bool) {
	if int(id) < len(b.evictedLabels) && b.evictedLabels[id] > 0 {
		return nil, false
	}
	h := &b.headLabels
	// Callers hold the shard's lock, so its series don't change while the cached list is checked against them.
	current := func(cached sortedValues) bool {
		return cached.removals == b.removals && cached.epoch == epoch && cached.added == len(b.refs)
	}
	if published := h.sortedValues.Load(); published != nil {
		if cached, ok := (*published)[id]; ok && current(cached) {
			return cached.values, true
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if published := h.sortedValues.Load(); published != nil {
		if cached, ok := (*published)[id]; ok && current(cached) {
			return cached.values, true
		}
	}
	h.refresh(b, epoch)
	vs := h.valueSet(b, id)
	if vs == nil {
		return nil, false
	}
	// The set only grows until a refresh starts it over.
	if len(vs.sorted) != len(vs.set) {
		vs.sorted = slices.Sorted(maps.Keys(vs.set))
	}
	var next map[uint32]sortedValues
	if published := h.sortedValues.Load(); published != nil {
		next = maps.Clone(*published)
	} else {
		next = map[uint32]sortedValues{}
	}
	next[id] = sortedValues{removals: b.removals, epoch: epoch, added: len(b.refs), values: vs.sorted}
	h.sortedValues.Store(&next)
	return vs.sorted, true
}

// headMetricNameGroups returns the shard's metric names as of its series, which the caller holds the lock of.
func (b *seriesByName) headMetricNameGroups() *headMetricNameGroups {
	h := &b.headLabels
	changes := b.groupsChanged.Load()
	if found := h.headNames.Load(); found != nil && found.changes == changes {
		return found
	}
	byName := b.groupsByName()
	found := &headMetricNameGroups{changes: changes}
	for _, groupID := range byName {
		entries := b.groups[groupID].entries
		switch {
		case len(entries) == 0:
		case b.headEvicted > 0 && int(groupID) < len(b.groupEvicted) && len(entries) <= int(b.groupEvicted[groupID]):
			found.evictedOnly = append(found.evictedOnly, groupID)
		default:
			found.names = append(found.names, b.groupNames[groupID])
		}
	}
	h.headNames.Store(found)
	return found
}

// evictedOnlyNames is the names of the groups of only series that left the head that window sees one of, in order.
func (b *seriesByName) evictedOnlyNames(groups *headMetricNameGroups, window *labelWindow) []string {
	var names []string
	for _, groupID := range groups.evictedOnly {
		if window.includesAny(b.groups[groupID].entries) {
			names = append(names, b.groupNames[groupID])
		}
	}
	return names
}

// groupsByName returns the name groups' ids by name, which callers must not change.
func (b *seriesByName) groupsByName() []uint32 {
	h := &b.headLabels
	var byName []uint32
	if published := h.groupsByName.Load(); published != nil {
		byName = *published
	}
	if len(byName) != len(b.groupNames) {
		h.mu.Lock()
		if published := h.groupsByName.Load(); published != nil {
			byName = *published
		}
		if len(byName) != len(b.groupNames) {
			// A new list: lookups may be going over the published one.
			next := slices.Grow(slices.Clone(byName), len(b.groupNames)-len(byName))
			for id := len(byName); id < len(b.groupNames); id++ {
				next = append(next, uint32(id))
			}
			slices.SortFunc(next, func(a, c uint32) int { return strings.Compare(b.groupNames[a], b.groupNames[c]) })
			h.groupsByName.Store(&next)
			byName = next
		}
		h.mu.Unlock()
	}
	return byName
}

// headMetricNames is the metric names of the shard's series window sees, in order, when it sees every head series:
// from the name groups by name, rather than sorting them for each lookup.
func (b *seriesByName) headMetricNames(window *labelWindow, limit int) []string {
	byName := b.groupsByName()
	size := len(byName)
	if limit > 0 {
		size = min(size, limit)
	}
	names := make([]string, 0, size)
	for _, groupID := range byName {
		if limit > 0 && len(names) >= limit {
			break
		}
		entries := b.groups[groupID].entries
		if len(entries) == 0 {
			continue
		}
		// A group of only series that left the head has its name if the window sees one of them.
		if b.headEvicted > 0 && int(groupID) < len(b.groupEvicted) && len(entries) <= int(b.groupEvicted[groupID]) && !window.includesAny(entries) {
			continue
		}
		names = append(names, b.groupNames[groupID])
	}
	return names
}

// headLabelValuesWithEvicted is headLabelValues with the values of the series that left the head, for callers that
// see them.
func (b *seriesByName) headLabelValuesWithEvicted(id uint32, epoch uint64) (map[string]struct{}, bool) {
	h := &b.headLabels
	h.mu.Lock()
	defer h.mu.Unlock()
	h.refresh(b, epoch)
	vs := h.valueSet(b, id)
	if vs == nil {
		return nil, false
	}
	return vs.set, true
}

// labelDictionary returns the distinct values of the label in the shard, sorted, which callers
// must not change, or false when there are too many to keep. Series that left the shard may
// still be among them: a value only selects the series that have it.
func (b *seriesByName) labelDictionary(id uint32) ([]string, bool) {
	h := &b.headLabels
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.dictionaryEpoch != b.idEpoch {
		h.dictionaryEpoch, h.dictionaries = b.idEpoch, nil
	}
	if h.dictionaries[id] == nil {
		b.startDictionary(id)
	}
	vs := valueSetIn(&h.dictionaries, b, id)
	if vs != nil && len(vs.set) > 2*b.seriesWith(id, true)+1024 {
		// Mostly the values of removed series, of a label of many: started over from the series there are.
		b.startDictionary(id)
		vs = valueSetIn(&h.dictionaries, b, id)
	}
	if vs == nil {
		return nil, false
	}
	if len(vs.sorted) != len(vs.set) {
		vs.sorted = slices.Sorted(maps.Keys(vs.set))
	}
	return vs.sorted, true
}

// startDictionary starts the label's dictionary from its postings: the value of a series of each, rather than of every
// series of the shard, of which most share their value with many others. Callers hold the cache's lock.
func (b *seriesByName) startDictionary(id uint32) {
	h := &b.headLabels
	if h.dictionaries == nil {
		h.dictionaries = map[uint32]*labelValueSet{}
	}
	h.dictionaries[id] = b.valuesFromPostings(id)
}

// Rebuild from distinct values instead of revisiting every series after invalidation.
func (b *seriesByName) valuesFromPostings(id uint32) *labelValueSet {
	var postings map[uint64]uint32
	if int(id) < len(b.postings) {
		postings = b.postings[id]
	}
	if len(postings) > maxCachedValues {
		return &labelValueSet{overflow: true}
	}
	// The postings have every series of the refs: the series added after them are the cache's to add.
	vs := &labelValueSet{set: make(map[string]struct{}, len(postings)), upto: len(b.refs)}
	add := func(seriesID uint32) bool {
		entry := b.entryOf(seriesID)
		if entry == nil {
			return false
		}
		if value, ok := labelValue(entry.labels, id); ok {
			vs.set[detach(value)] = struct{}{}
		}
		return true
	}
	for _, posting := range postings {
		one, many := b.posting(posting)
		if many == nil {
			add(one)
			continue
		}
		// The first series still there: the others were removed since the postings were built.
		for _, seriesID := range many {
			if add(seriesID) {
				break
			}
		}
	}
	return vs
}

// maxValuesByPostings is how many values a label can have for labelValuesByPostings to look each up: dashboard
// variables' labels have few, under matchers that select most of a tenant's series, or none.
const maxValuesByPostings = 1024

// labelValuesByPostings adds to values those of the label that a series the matchers select and include accepts has,
// finding one such series in each value's postings rather than visiting every series the matchers select, as
// Prometheus's head does. It reports false, having added none, when the label has too many values, or when the series
// it checks that don't match outnumber what visiting the selected series would likely take: then the matchers are
// narrow, and the caller visits them. Callers hold the shard's lock.
//
// pause, called for each posting the lookup without matchers reads, stops it when it returns false.
func (b *seriesByName) labelValuesByPostings(id uint32, matchers []compiledMatcher, include func(*seriesEntry) bool, pause pauser, values map[string]struct{}) bool {
	// The metric name has no postings: its series are a group, which without matchers has its name once one of its
	// series is included. Without matchers, this answers once a series of the shard left the head, when the head's
	// cached values don't.
	if labels.Name(id) == metricNameLabel {
		if len(matchers) > 0 {
			return false
		}
		b.metricNamesIncluded(include, pause, values)
		return true
	}
	// Label names are numbered for the process, as they first appear: one past the shard's postings is on none of its
	// series, which a lookup of every label of a tenant asks each shard for.
	if int(id) >= len(b.postings) {
		return true
	}
	if len(matchers) == 0 {
		b.labelValuesOfPostings(id, include, pause, values)
		return true
	}
	if len(matchers) == 1 && matchers[0].kind == kindRegex && matchers[0].name == labels.Name(id) {
		return b.labelValuesOfMatchingPostings(id, &matchers[0], include, pause, values)
	}
	dictionary, ok := b.labelDictionary(id)
	if !ok || len(dictionary) > maxValuesByPostings {
		return false
	}
	// Each value's first series matches when the matchers are wide; narrow ones spend this and fall back.
	budget := 64 + 4*len(dictionary)
	// Visiting the series an equality selects costs less than the budget: the matchers are narrow.
	if b.selectedAtMost(matchers) <= budget {
		return false
	}
	postings := b.postings[id]
	found := make([]string, 0, len(dictionary))
	for _, value := range dictionary {
		posting, ok := postings[postingKey(value)]
		if !ok {
			continue
		}
		one, many := b.posting(posting)
		if many == nil {
			many = []uint32{one}
		}
		for _, seriesID := range many {
			entry := b.entryOf(seriesID)
			if entry == nil {
				continue
			}
			// The postings are by the value's hash: another value can share it.
			if got, ok := labelValue(entry.labels, id); !ok || got != value {
				continue
			}
			if matches(entry.labels, matchers) && include(entry) {
				found = append(found, value)
				break
			}
			if budget--; budget < 0 {
				return false
			}
		}
	}
	for _, value := range found {
		values[value] = struct{}{}
	}
	return true
}

// Keep the returned-label predicate out of the general lookup's hot loop.
func (b *seriesByName) labelValuesOfMatchingPostings(id uint32, matcher *compiledMatcher, include func(*seriesEntry) bool, pause pauser, values map[string]struct{}) bool {
	dictionary, ok := b.labelDictionary(id)
	if !ok || len(dictionary) > maxValuesByPostings {
		return false
	}
	for _, value := range dictionary {
		if pause != nil && !pause.pause() {
			return true
		}
		if !matcher.matchesValue(value) {
			continue
		}
		posting, ok := b.postings[id][postingKey(value)]
		if !ok {
			continue
		}
		one, many := b.posting(posting)
		if many == nil {
			many = []uint32{one}
		}
		for _, seriesID := range many {
			if pause != nil && !pause.pause() {
				return true
			}
			entry := b.entryOf(seriesID)
			if entry == nil {
				continue
			}
			// Postings are keyed by hash, so a witness must have the actual value.
			if got, ok := labelValue(entry.labels, id); ok && got == value && include(entry) {
				values[value] = struct{}{}
				break
			}
		}
	}
	return true
}

// labelValuesOfPostings adds the values of the label of a series that include accepts, from each posting's first such
// series, as Prometheus's head lists a label's values from its index: the postings are by a 64-bit hash of the value,
// which two values of a label share too rarely to matter, so the lookup reads one series per value however many the
// label has, rather than every series of the shard. Callers hold the shard's lock.
func (b *seriesByName) labelValuesOfPostings(id uint32, include func(*seriesEntry) bool, pause pauser, values map[string]struct{}) {
	add := func(seriesID uint32) bool {
		entry := b.entryOf(seriesID)
		if entry == nil || !include(entry) {
			return false
		}
		if value, ok := labelValue(entry.labels, id); ok {
			values[value] = struct{}{}
		}
		return true
	}
	for _, posting := range b.postings[id] {
		if pause != nil && !pause.pause() {
			return
		}
		one, many := b.posting(posting)
		if many == nil {
			add(one)
			continue
		}
		for _, seriesID := range many {
			if add(seriesID) {
				break
			}
		}
	}
}

// metricNamesIncluded adds the names of the name groups that have a series include accepts: the first of a group that it
// does, which is most often its first, has its name, rather than every series of the shard being looked up for it.
// Callers hold the shard's lock.
func (b *seriesByName) metricNamesIncluded(include func(*seriesEntry) bool, pause pauser, values map[string]struct{}) {
	for groupID := range b.groups {
		name := b.groupNames[groupID]
		if _, seen := values[name]; seen {
			continue
		}
		for index := 0; index < len(b.groups[groupID].entries); index++ {
			if pause != nil && !pause.pause() {
				return
			}
			if include(&b.groups[groupID].entries[index]) {
				values[name] = struct{}{}
				break
			}
		}
	}
}

// selectedAtMost returns how many series the matchers' equalities select at most, by their postings and the metric's
// series, without visiting them: the number of series of the shard when no equality narrows them.
func (b *seriesByName) selectedAtMost(matchers []compiledMatcher) int {
	most := b.len
	for index := range matchers {
		matcher := &matchers[index]
		if matcher.kind != kindEqual || matcher.value == "" {
			continue
		}
		if matcher.name == metricNameLabel {
			group, ok := b.names[matcher.value]
			if !ok {
				return 0
			}
			most = min(most, len(b.groups[group].entries))
			continue
		}
		name, known := labels.Lookup(matcher.name)
		if !known || int(name) >= len(b.postings) {
			return 0
		}
		posting, ok := b.postings[name][postingKey(matcher.value)]
		if !ok {
			return 0
		}
		most = min(most, b.postingLen(posting))
	}
	return most
}
