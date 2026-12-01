// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"cmp"
	"encoding/base64"
	"encoding/binary"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/prometheus/prometheus/storage"
	"github.com/zeebo/xxh3"
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/grafana/mimir/pkg/mimirpb"
)

// The engine's native resources: the OTel resource attributes of each series, as versions over time, in two levels.
// A series has runs of an identity, a resource's identifying attributes, and an identity has versions of its
// description, the resource's other attributes. Identities and descriptions are values of dictionaries, by id: a
// series' runs hold references to their identities, and an identity's versions to their descriptions.

// encodeResourceAttributes appends to into the canonical encoding of the attributes that are identifying, or not:
// sorted by key, each its key, type and value. Its hash is the dictionaries' key, and it's what their values decode
// from. order is scratch.
func encodeResourceAttributes(into []byte, attributes []mimirpb.ResourceAttribute, identifying bool, order []int) ([]byte, []int) {
	order = order[:0]
	for i := range attributes {
		if isIdentifyingResourceAttribute(attributes[i].Key) == identifying {
			order = append(order, i)
		}
	}
	slices.SortStableFunc(order, func(a, b int) int { return strings.Compare(attributes[a].Key, attributes[b].Key) })
	for _, i := range order {
		a := &attributes[i]
		into = binary.AppendUvarint(into, uint64(len(a.Key)))
		into = append(into, a.Key...)
		into = append(into, byte(a.Type))
		switch a.Type {
		case mimirpb.RESOURCE_ATTRIBUTE_BOOL:
			if a.BoolValue {
				into = append(into, 1)
			} else {
				into = append(into, 0)
			}
		case mimirpb.RESOURCE_ATTRIBUTE_INT:
			into = binary.AppendVarint(into, a.IntValue)
		case mimirpb.RESOURCE_ATTRIBUTE_DOUBLE:
			into = binary.LittleEndian.AppendUint64(into, math.Float64bits(a.DoubleValue))
		case mimirpb.RESOURCE_ATTRIBUTE_BYTES:
			into = binary.AppendUvarint(into, uint64(len(a.BytesValue)))
			into = append(into, a.BytesValue...)
		default:
			into = binary.AppendUvarint(into, uint64(len(a.StringValue)))
			into = append(into, a.StringValue...)
		}
	}
	return into, order
}

// decodeResourceAttributes appends to into the attributes of a canonical encoding, whose strings refer to it.
func decodeResourceAttributes(encoded string, into []mimirpb.ResourceAttribute) []mimirpb.ResourceAttribute {
	for len(encoded) > 0 {
		var a mimirpb.ResourceAttribute
		var n int
		a.Key, encoded = readEncodedString(encoded)
		a.Type, encoded = mimirpb.ResourceAttribute_Type(encoded[0]), encoded[1:]
		switch a.Type {
		case mimirpb.RESOURCE_ATTRIBUTE_BOOL:
			a.BoolValue, encoded = encoded[0] == 1, encoded[1:]
		case mimirpb.RESOURCE_ATTRIBUTE_INT:
			a.IntValue, n = binary.Varint([]byte(encoded[:min(len(encoded), binary.MaxVarintLen64)]))
			encoded = encoded[n:]
		case mimirpb.RESOURCE_ATTRIBUTE_DOUBLE:
			a.DoubleValue, encoded = math.Float64frombits(binary.LittleEndian.Uint64([]byte(encoded[:8]))), encoded[8:]
		case mimirpb.RESOURCE_ATTRIBUTE_BYTES:
			var value string
			value, encoded = readEncodedString(encoded)
			a.BytesValue = []byte(value)
		default:
			a.StringValue, encoded = readEncodedString(encoded)
		}
		into = append(into, a)
	}
	return into
}

func readEncodedString(encoded string) (string, string) {
	length, n := binary.Uvarint([]byte(encoded[:min(len(encoded), binary.MaxVarintLen64)]))
	end := n + int(length)
	return encoded[n:end], encoded[end:]
}

// decodeResourceEntry appends to into the attributes of a record's ResourceEntry, as its Unmarshal reads them, with
// strings and bytes that refer to encoded: a record's resources are only read to intern them, which copies what it
// keeps, so decoding one allocates nothing. It's false for a malformed entry.
func decodeResourceEntry(encoded []byte, into []mimirpb.ResourceAttribute) ([]mimirpb.ResourceAttribute, bool) {
	for len(encoded) > 0 {
		field, wire, body, rest, ok := protoField(encoded)
		if !ok {
			return into, false
		}
		encoded = rest
		switch {
		case field == 1 && wire == 2:
			var a mimirpb.ResourceAttribute
			if !decodeResourceAttribute(body, &a) {
				return into, false
			}
			into = append(into, a)
		case field == 1:
			return into, false
		}
	}
	return into, true
}

// decodeResourceAttribute reads an attribute into a, which is zero: a known field of another wire type than its own
// is malformed, and unknown fields are skipped, as by Unmarshal.
func decodeResourceAttribute(encoded []byte, a *mimirpb.ResourceAttribute) bool {
	for len(encoded) > 0 {
		field, wire, body, rest, ok := protoField(encoded)
		if !ok {
			return false
		}
		encoded = rest
		switch {
		case field == 1 && wire == 2:
			a.Key = unsafe.String(unsafe.SliceData(body), len(body))
		case field == 2 && wire == 0:
			v, _ := binary.Uvarint(body)
			a.Type = mimirpb.ResourceAttribute_Type(v)
		case field == 3 && wire == 2:
			a.StringValue = unsafe.String(unsafe.SliceData(body), len(body))
		case field == 4 && wire == 0:
			v, _ := binary.Uvarint(body)
			a.BoolValue = v != 0
		case field == 5 && wire == 0:
			v, _ := binary.Uvarint(body)
			a.IntValue = int64(v)
		case field == 6 && wire == 1:
			a.DoubleValue = math.Float64frombits(binary.LittleEndian.Uint64(body))
		case field == 7 && wire == 2:
			a.BytesValue = body
		case field >= 1 && field <= 7:
			return false
		}
	}
	return true
}

// ResourceHash is a native resource value's reference: the 128-bit xxh3 hash of its canonical encoding, seeded by its
// kind and the encoding's version. A value of one kind has the same hash on every ingester, and an engine's
// dictionary holds one value at most under a hash, so that a lookup can answer by reference.
type ResourceHash struct{ Hi, Lo uint64 }

// ResourceKind is a native resource value's kind, which seeds its hash.
type ResourceKind uint8

const (
	ResourceIdentity ResourceKind = iota + 1
	ResourceDescription
)

// resourceHashVersion is the version of the canonical encoding, and of the split of a resource's attributes into
// identifying and descriptive ones, that the hashes are of. A change to either changes the version, so that the values
// it encodes otherwise get other hashes rather than colliding with those of the old.
const resourceHashVersion = 1

// HashResourceValue returns the hash of a native resource value of kind, encoded canonically.
func HashResourceValue(kind ResourceKind, encoded []byte) ResourceHash {
	h := xxh3.Hash128Seed(encoded, resourceHashSeed(kind))
	return ResourceHash{Hi: h.Hi, Lo: h.Lo}
}

// Bytes is the hash as a lookup by reference answers it: 16 bytes, big-endian, the high half first.
// AppendBytes appends the hash's 16 bytes, as Bytes has them, to b.
func (h ResourceHash) AppendBytes(b []byte) []byte {
	return binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(b, h.Hi), h.Lo)
}

func (h ResourceHash) Bytes() []byte {
	b := make([]byte, 16)
	binary.BigEndian.PutUint64(b, h.Hi)
	binary.BigEndian.PutUint64(b[8:], h.Lo)
	return b
}

// ResourceHashFromBytes is the hash b holds, as Bytes gives it, and whether b is one.
func ResourceHashFromBytes(b []byte) (ResourceHash, bool) {
	if len(b) != 16 {
		return ResourceHash{}, false
	}
	return ResourceHash{Hi: binary.BigEndian.Uint64(b), Lo: binary.BigEndian.Uint64(b[8:])}, true
}

func hashResourceValueString(kind ResourceKind, encoded string) ResourceHash {
	h := xxh3.HashString128Seed(encoded, resourceHashSeed(kind))
	return ResourceHash{Hi: h.Hi, Lo: h.Lo}
}

func resourceHashSeed(kind ResourceKind) uint64 {
	return resourceHashVersion<<8 | uint64(kind)
}

// resourceDictionary holds an engine's distinct values of one kind, identities or descriptions, each once as its
// canonical encoding, by id: like the metric metadata dictionary, ids are handed out with a reference, and a value
// with none left goes at the next compaction. Values are indexed by their hash, so that intern, a lookup by reference
// and a fetch of values by their hashes share one index.
type resourceDictionary struct {
	mu   sync.Mutex
	kind ResourceKind
	ids  map[ResourceHash]uint32
	free []uint32
	// The next id never given out; 0 is no value.
	next  uint32
	pages atomic.Pointer[[]*resourcePage]

	values atomic.Int64
	bytes  atomic.Int64
}

const resourcePageSize = 1024

type resourcePage [resourcePageSize]resourceValue

type resourceValue struct {
	encoded string
	hash    ResourceHash
	refs    atomic.Int64
}

// resourceUnknown marks a run or a version as coalesced: what changed over a limit, which it stands for. Its id is
// the latest value's, or 0 when it's unknown.
const resourceUnknown = uint32(1) << 31

func newResourceDictionary(kind ResourceKind) *resourceDictionary {
	d := &resourceDictionary{kind: kind, ids: map[ResourceHash]uint32{}, next: 1}
	d.pages.Store(&[]*resourcePage{})
	return d
}

func (d *resourceDictionary) entry(id uint32) *resourceValue {
	id &^= resourceUnknown
	pages := *d.pages.Load()
	return &pages[id/resourcePageSize][id%resourcePageSize]
}

// intern returns the id of the value encoded, with a reference that the caller releases, and whether it's new. A new
// value isn't taken past maxBytes of the dictionaries' values, which total counts, when allowNew refuses it, or when
// another value has its hash: its id is then 0.
func (d *resourceDictionary) intern(encoded []byte, total *atomic.Int64, maxBytes int64, allowNew func() bool) (uint32, bool) {
	hash := HashResourceValue(d.kind, encoded)
	d.mu.Lock()
	defer d.mu.Unlock()
	if id, ok := d.ids[hash]; ok {
		value := d.entry(id)
		if value.encoded != string(encoded) {
			// A reference has to name one value, so the other is refused, as over a limit. At 128 bits, that takes a
			// crafted collision rather than a chance one.
			return 0, false
		}
		value.refs.Add(1)
		return id, false
	}
	if maxBytes > 0 && total.Load()+int64(len(encoded)) > maxBytes || allowNew != nil && !allowNew() {
		return 0, false
	}
	var id uint32
	if n := len(d.free); n > 0 {
		id, d.free = d.free[n-1], d.free[:n-1]
	} else {
		id = d.next
		if id == resourceUnknown {
			panic("native resource dictionary has no ids left")
		}
		d.next++
		if pages := *d.pages.Load(); int(id/resourcePageSize) >= len(pages) {
			grown := append(slices.Clip(pages), &resourcePage{})
			d.pages.Store(&grown)
		}
	}
	value := d.entry(id)
	// Copied, so that it refers to nothing of the request or record it came from.
	value.encoded = string(encoded)
	value.hash = hash
	value.refs.Store(1)
	d.ids[hash] = id
	d.values.Add(1)
	d.bytes.Add(int64(len(encoded)))
	total.Add(int64(len(encoded)))
	return id, true
}

func (d *resourceDictionary) acquire(id uint32) {
	if id&^resourceUnknown != 0 {
		d.entry(id).refs.Add(1)
	}
}

func (d *resourceDictionary) release(id uint32) {
	if id&^resourceUnknown != 0 {
		d.entry(id).refs.Add(-1)
	}
}

// hasValue reports whether id is one of the dictionary's values, or none, which a run of unknown resource has.
func (d *resourceDictionary) hasValue(id uint32) bool {
	id &^= resourceUnknown
	if id == 0 {
		return true
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if id >= d.next || int(id/resourcePageSize) >= len(*d.pages.Load()) {
		return false
	}
	got, ok := d.ids[d.entry(id).hash]
	return ok && got == id
}

func (d *resourceDictionary) value(id uint32) string {
	if id&^resourceUnknown == 0 {
		return ""
	}
	return d.entry(id).encoded
}

// hashOf returns the hash of the value id, and false for no value, for a caller that keeps the value from being
// reclaimed, as a reference does.
func (d *resourceDictionary) hashOf(id uint32) (ResourceHash, bool) {
	if id&^resourceUnknown == 0 {
		return ResourceHash{}, false
	}
	return d.entry(id).hash, true
}

// byHash returns the encoding of the value with hash, if the dictionary holds it. It's read under the lock, since a
// reclaim can hand the value's id to another value after; the encoding itself never changes.
func (d *resourceDictionary) byHash(hash ResourceHash) (string, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	id, ok := d.ids[hash]
	if !ok {
		return "", false
	}
	return d.entry(id).encoded, true
}

// reclaim drops the values without references, calling dropped with each one's id first, and returns how many.
func (d *resourceDictionary) reclaim(total *atomic.Int64, dropped func(id uint32)) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	reclaimed := 0
	for hash, id := range d.ids {
		value := d.entry(id)
		if value.refs.Load() > 0 {
			continue
		}
		if dropped != nil {
			dropped(id)
		}
		delete(d.ids, hash)
		d.free = append(d.free, id)
		d.bytes.Add(-int64(len(value.encoded)))
		total.Add(-int64(len(value.encoded)))
		*value = resourceValue{}
		reclaimed++
	}
	d.values.Add(-int64(reclaimed))
	return reclaimed
}

func (l ResourceLimits) windowOf(t int64) int64 {
	return t - ((t%l.WindowMs)+l.WindowMs)%l.WindowMs
}

// resourceStats are an engine's counters of what its native resources didn't keep as they came.
type resourceStats struct {
	// Each range coalesced over a limit, by the limit, and the values the limits on new identities and on bytes
	// refused.
	coalescedIdentityChanges, coalescedVersions, refused atomic.Uint64
	// Observations older than their shard's base, whose runs start at the base instead.
	clamped atomic.Uint64
	// Lookups of a resource by a batch's memo, and the ones it didn't have yet.
	memoHits, memoMisses atomic.Uint64
	// The older runs and versions evicted past maxResourceRunsPerSeries.
	evictions atomic.Uint64
	// The idle records that series took back, and those that expired.
	idleTakenBack, idleExpired atomic.Uint64
	// Called with each change over a limit, once set at the engine's open.
	onLimited func(ResourceLimit)
}

func (s *resourceStats) limited(limit ResourceLimit) {
	switch limit {
	case ResourceIdentityChangeLimit:
		s.coalescedIdentityChanges.Add(1)
	case ResourceVersionLimit:
		s.coalescedVersions.Add(1)
	case ResourceDictionaryLimit:
		s.refused.Add(1)
	}
	if s.onLimited != nil {
		s.onLimited(limit)
	}
}

// maxResourceRunsPerSeries bounds a series' older runs and an identity's older versions, whatever the limits let
// through, such as out-of-order changes: past it, the oldest go, and are counted.
const maxResourceRunsPerSeries = 64

// resourceRun is a value from a time until the next run's start, or for the current one, on.
type resourceRun struct {
	from int64
	id   uint32
}

// resourceChanges are a series' or an identity's changes in the window it last changed in, and when its current run
// is a coalesced one, the end of its window.
type resourceChanges struct {
	window, coalescedEnd int64
	count                int
}

func (c *resourceChanges) charge(t int64, max int, l ResourceLimits) bool {
	if max <= 0 || l.WindowMs <= 0 {
		return true
	}
	window := l.windowOf(t)
	switch {
	case window < c.window:
		// An out-of-order change, which an older window doesn't count again.
		return true
	case window > c.window:
		*c = resourceChanges{window: window}
	}
	if c.count >= max {
		return false
	}
	c.count++
	return true
}

// resourceIdentities is the engine's identities' state: their versions, and the reverse index from attributes to
// identities to series. Its lock is taken once per batch for each resource, and for each series whose identity
// changes.
type resourceIdentities struct {
	mu       sync.Mutex
	versions map[uint32][]resourceRun
	changes  map[uint32]resourceChanges
	// The identities with an indexed attribute, by the attribute's encoding, and the series whose runs have each
	// identity.
	byAttribute map[string]*roaring64.Bitmap
	series      map[uint32]*roaring64.Bitmap
	// The new identities' count in the window of the newest.
	newWindow int64
	newCount  int
}

func newResourceIdentities() *resourceIdentities {
	return &resourceIdentities{versions: map[uint32][]resourceRun{}, changes: map[uint32]resourceChanges{}, byAttribute: map[string]*roaring64.Bitmap{}, series: map[uint32]*roaring64.Bitmap{}}
}

// resources is an engine's native resources, which every shard's series refer to.
type resources struct {
	identities, descriptions *resourceDictionary
	// The bytes of both dictionaries' values.
	bytes atomic.Int64
	state *resourceIdentities
	stats resourceStats
	// The descriptive attributes the reverse index has, besides the identifying ones.
	indexed atomic.Pointer[map[string]struct{}]
	limits  atomic.Pointer[ResourceLimits]
}

// newResources returns an engine's native resources, whose reverse index has the indexed descriptive attributes, and
// which call onLimited, if set, with each change over a limit.
func newResources(indexed []string, onLimited func(ResourceLimit)) *resources {
	r := &resources{identities: newResourceDictionary(ResourceIdentity), descriptions: newResourceDictionary(ResourceDescription), state: newResourceIdentities()}
	set := make(map[string]struct{}, len(indexed))
	for _, name := range indexed {
		set[name] = struct{}{}
	}
	r.indexed.Store(&set)
	r.limits.Store(&ResourceLimits{})
	r.stats.onLimited = onLimited
	return r
}

// indexIdentity puts the identity under each of its identifying attributes, and the indexed ones of description, in
// the reverse index. The caller holds the state's lock.
func (r *resources) indexIdentityLocked(identity, description uint32) {
	indexed := *r.indexed.Load()
	var attributes [16]mimirpb.ResourceAttribute
	add := func(encoded string, only map[string]struct{}) {
		var buf []byte
		for _, a := range decodeResourceAttributes(encoded, attributes[:0]) {
			if only != nil {
				if _, ok := only[a.Key]; !ok {
					continue
				}
			}
			buf, _ = encodeResourceAttributes(buf[:0], []mimirpb.ResourceAttribute{a}, isIdentifyingResourceAttribute(a.Key), nil)
			bitmap, ok := r.state.byAttribute[string(buf)]
			if !ok {
				bitmap = roaring64.New()
				r.state.byAttribute[string(buf)] = bitmap
			}
			bitmap.Add(uint64(identity))
		}
	}
	add(r.identities.value(identity), nil)
	if len(indexed) > 0 && description&^resourceUnknown != 0 {
		add(r.descriptions.value(description), indexed)
	}
}

// observeIdentity records that identity has description from t on, as a new identity or a version of one, within the
// limit on versions. The caller holds a reference to both.
func (r *resources) observeIdentity(identity, description uint32, t int64, isNew bool) {
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	versions := r.state.versions[identity]
	if isNew || len(versions) == 0 {
		r.descriptions.acquire(description)
		r.state.versions[identity] = []resourceRun{{from: t, id: description}}
		r.indexIdentityLocked(identity, description)
		return
	}
	current := &versions[len(versions)-1]
	if current.id&resourceUnknown != 0 {
		c := r.state.changes[identity]
		if t < c.coalescedEnd {
			// Within the coalesced version's window: the latest description stands for it.
			if current.id&^resourceUnknown != description {
				r.descriptions.acquire(description)
				r.descriptions.release(current.id)
				current.id = description | resourceUnknown
			}
			return
		}
		// The window ended: the latest description goes on as a version of its own.
		latest := current.id &^ resourceUnknown
		r.descriptions.acquire(latest)
		versions = append(versions, resourceRun{from: c.coalescedEnd, id: latest})
		current = &versions[len(versions)-1]
		r.state.changes[identity] = resourceChanges{window: c.coalescedEnd}
	}
	if current.id == description || t < current.from {
		// The usual observation; or an out-of-order one, which an identity's versions don't take.
		r.state.versions[identity] = versions
		return
	}
	limits := r.limits.Load()
	c := r.state.changes[identity]
	r.descriptions.acquire(description)
	if !c.charge(t, limits.MaxVersionsPerIdentity, *limits) {
		window := limits.windowOf(t)
		c = resourceChanges{window: window, coalescedEnd: window + limits.WindowMs, count: limits.MaxVersionsPerIdentity}
		versions = append(versions, resourceRun{from: t, id: description | resourceUnknown})
		r.stats.limited(ResourceVersionLimit)
	} else {
		versions = append(versions, resourceRun{from: t, id: description})
	}
	r.state.changes[identity] = c
	if evict := len(versions) - 1 - maxResourceRunsPerSeries; evict > 0 {
		for _, v := range versions[:evict] {
			r.descriptions.release(v.id)
		}
		versions = slices.Delete(versions, 0, evict)
		r.stats.evictions.Add(uint64(evict))
	}
	r.state.versions[identity] = versions
	if indexed := *r.indexed.Load(); len(indexed) > 0 {
		r.indexIdentityLocked(identity, description)
	}
}

// allowNewIdentity counts a new identity at t against the limit on new identities, and reports whether it's within
// it. The caller holds the identities dictionary's lock.
func (r *resources) allowNewIdentity(t int64) bool {
	limits := r.limits.Load()
	if limits.MaxNewIdentities <= 0 || limits.WindowMs <= 0 {
		return true
	}
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	if window := limits.windowOf(t); window > r.state.newWindow {
		r.state.newWindow, r.state.newCount = window, 0
	}
	if r.state.newCount >= limits.MaxNewIdentities {
		return false
	}
	r.state.newCount++
	return true
}

// addSeries and removeSeries keep the reverse index's series of an identity, as a series' runs take it or give it up.
func (r *resources) addSeries(identity uint32, ref uint64) {
	if identity&^resourceUnknown == 0 {
		return
	}
	identity &^= resourceUnknown
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	bitmap, ok := r.state.series[identity]
	if !ok {
		bitmap = roaring64.New()
		r.state.series[identity] = bitmap
	}
	bitmap.Add(ref)
}

func (r *resources) removeSeries(identity uint32, ref uint64) {
	if identity&^resourceUnknown == 0 {
		return
	}
	identity &^= resourceUnknown
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	if bitmap, ok := r.state.series[identity]; ok {
		bitmap.Remove(ref)
	}
}

// seriesWithAttribute returns the series whose runs have an identity with the attribute, as the reverse index has it.
func (r *resources) seriesWithAttribute(a mimirpb.ResourceAttribute) *roaring64.Bitmap {
	encoded, _ := encodeResourceAttributes(nil, []mimirpb.ResourceAttribute{a}, isIdentifyingResourceAttribute(a.Key), nil)
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	out := roaring64.New()
	identities, ok := r.state.byAttribute[string(encoded)]
	if !ok {
		return out
	}
	for it := identities.Iterator(); it.HasNext(); {
		if series, ok := r.state.series[uint32(it.Next())]; ok {
			out.Or(series)
		}
	}
	return out
}

// trim drops the identities' versions that end at or before minTime, the head's min time, and reclaims the values
// without references, dropping reclaimed identities from the reverse index.
func (r *resources) trim(minTime int64) {
	r.state.mu.Lock()
	for identity, versions := range r.state.versions {
		keep := 0
		for keep+1 < len(versions) && versions[keep+1].from <= minTime {
			r.descriptions.release(versions[keep].id)
			keep++
		}
		if keep > 0 {
			r.state.versions[identity] = slices.Clone(versions[keep:])
		}
	}
	r.state.mu.Unlock()

	r.identities.reclaim(&r.bytes, func(identity uint32) {
		r.state.mu.Lock()
		defer r.state.mu.Unlock()
		for _, v := range r.state.versions[identity] {
			r.descriptions.release(v.id)
		}
		delete(r.state.versions, identity)
		delete(r.state.changes, identity)
		delete(r.state.series, identity)
		for encoded, bitmap := range r.state.byAttribute {
			if bitmap.Remove(uint64(identity)); bitmap.IsEmpty() {
				delete(r.state.byAttribute, encoded)
			}
		}
	})
	r.descriptions.reclaim(&r.bytes, nil)
}

// shardResources is a shard's part of an engine's native resources: the identity runs of its series, guarded by the
// shard's lock. A series' current run is inline in it, as an identity id and the start of its run, an offset from the
// shard's base; the older runs of the series whose identity ever changed are here, by series reference, oldest first.
// Every run holds a reference to its identity.
type shardResources struct {
	r *resources
	// What run starts are offsets from, in sample time; set by the first observation.
	base    int64
	baseSet bool
	older   map[uint64][]resourceRun
	changes map[uint64]resourceChanges
	// The series with an identity, and the older runs of all of them.
	series, runs int
	// The resources of the shard's series the engine evicted for being idle, while the head's emulation still covers
	// them, by their labels' hash; and the newest samples that the series that took theirs back carried from them, by
	// ref, until their own reach them.
	idle    map[uint64]*idleRecord
	carried map[uint64]int64
}

// seriesResource is a series' current identity: its id, or 0 for none, and the start of its run.
type seriesResource struct {
	resourceID, resourceStart uint32
}

func newShardResources(r *resources) *shardResources {
	return &shardResources{r: r, older: map[uint64][]resourceRun{}, changes: map[uint64]resourceChanges{}}
}

func (m *shardResources) start(series *Series) int64 {
	return m.base + int64(series.resourceStart)
}

// offset is t as an offset from the base, which it sets on the first observation; t before the base clamps to it.
func (m *shardResources) offset(t, oooWindowMs int64) uint32 {
	if !m.baseSet {
		m.base, m.baseSet = t-metadataBaseMargin(oooWindowMs), true
	}
	switch delta := t - m.base; {
	case delta < 0:
		m.r.stats.clamped.Add(1)
		return 0
	case delta > math.MaxUint32:
		m.r.stats.clamped.Add(1)
		return math.MaxUint32
	default:
		return uint32(delta)
	}
}

// observe records that series has identity id from t on, an id the caller holds a reference to, within the limit on
// the series' identity changes: past it, the series' run is of unknown resource until the window ends, with the latest
// identity. Equal neighbouring runs merge, and an observation older than the current run goes among the older ones.
func (m *shardResources) observe(series *Series, id uint32, t, oooWindowMs int64) {
	if series.resourceID == 0 {
		m.r.identities.acquire(id)
		m.r.addSeries(id, series.ref)
		series.resourceID, series.resourceStart = id, m.offset(t, oooWindowMs)
		m.series++
		return
	}
	start := m.start(series)
	if t >= start && series.resourceID == id {
		return
	}
	limits := m.r.limits.Load()
	if series.resourceID&resourceUnknown != 0 {
		c := m.changes[series.ref]
		if t >= start && t < c.coalescedEnd {
			if latest := series.resourceID &^ resourceUnknown; latest != id {
				m.r.identities.acquire(id)
				m.r.addSeries(id, series.ref)
				m.r.identities.release(latest)
				series.resourceID = id | resourceUnknown
			}
			return
		}
		if latest := series.resourceID &^ resourceUnknown; t >= c.coalescedEnd && latest != 0 {
			// The window ended: the latest identity goes on as a run of its own. A resource the limits refused has no
			// identity to go on with, so its run just ends with the next observation.
			m.r.identities.acquire(latest)
			m.older[series.ref] = append(m.older[series.ref], resourceRun{from: start, id: series.resourceID})
			m.runs++
			series.resourceID, series.resourceStart = latest, m.offset(c.coalescedEnd, oooWindowMs)
			m.changes[series.ref] = resourceChanges{window: c.coalescedEnd}
			start = m.start(series)
			if series.resourceID == id {
				return
			}
		}
	}
	if t >= start {
		c := m.changes[series.ref]
		m.r.identities.acquire(id)
		m.r.addSeries(id, series.ref)
		m.older[series.ref] = append(m.older[series.ref], resourceRun{from: start, id: series.resourceID})
		m.runs++
		if !c.charge(t, limits.MaxIdentityChangesPerSeries, *limits) {
			window := limits.windowOf(t)
			c = resourceChanges{window: window, coalescedEnd: window + limits.WindowMs, count: limits.MaxIdentityChangesPerSeries}
			series.resourceID = id | resourceUnknown
			m.r.stats.limited(ResourceIdentityChangeLimit)
		} else {
			series.resourceID = id
		}
		series.resourceStart = m.offset(t, oooWindowMs)
		m.changes[series.ref] = c
		m.capRuns(series)
		return
	}
	// Before the current run: put among the series' runs, unless a run of the same identity or a coalesced one
	// already covers t.
	runs := append(m.older[series.ref], resourceRun{from: start, id: series.resourceID})
	at, found := slices.BinarySearchFunc(runs, t, func(r resourceRun, t int64) int { return cmp.Compare(r.from, t) })
	switch {
	case found && runs[at].id == id:
		return
	case found && runs[at].id&resourceUnknown != 0 || !found && at > 0 && (runs[at-1].id == id || runs[at-1].id&resourceUnknown != 0):
		return
	case found:
		m.r.removeSeriesIfGone(series.ref, runs[at].id, runs, at)
		m.r.identities.release(runs[at].id)
		runs[at].id = id
	default:
		runs = slices.Insert(runs, at, resourceRun{from: t, id: id})
	}
	m.r.identities.acquire(id)
	m.r.addSeries(id, series.ref)
	merged := runs[:1]
	for _, run := range runs[1:] {
		if last := merged[len(merged)-1]; last.id == run.id {
			m.r.identities.release(run.id)
			continue
		}
		merged = append(merged, run)
	}
	newest := merged[len(merged)-1]
	series.resourceID, series.resourceStart = newest.id, m.offset(newest.from, oooWindowMs)
	m.runs -= len(m.older[series.ref])
	if older := merged[:len(merged)-1]; len(older) > 0 {
		m.older[series.ref] = slices.Clip(older)
		m.runs += len(older)
		m.capRuns(series)
	} else {
		delete(m.older, series.ref)
	}
}

// removeSeriesIfGone drops the series from the reverse index's series of identity, the identity of runs[at], when no
// other run of the series has it.
func (r *resources) removeSeriesIfGone(ref uint64, identity uint32, runs []resourceRun, at int) {
	for i, run := range runs {
		if i != at && run.id&^resourceUnknown == identity&^resourceUnknown {
			return
		}
	}
	r.removeSeries(identity, ref)
}

// capRuns evicts the series' oldest runs past maxResourceRunsPerSeries.
func (m *shardResources) capRuns(series *Series) {
	older := m.older[series.ref]
	evict := len(older) - maxResourceRunsPerSeries
	if evict <= 0 {
		return
	}
	m.releaseRuns(series, older[:evict], older[evict:])
	kept := copy(older, older[evict:])
	clear(older[kept:])
	m.older[series.ref] = older[:kept]
	m.runs -= evict
	m.r.stats.evictions.Add(uint64(evict))
}

// releaseRuns gives up the gone runs' identities, and the reverse index's series of those the series' kept runs and
// current run don't have.
func (m *shardResources) releaseRuns(series *Series, gone, kept []resourceRun) {
	for _, run := range gone {
		m.r.identities.release(run.id)
		has := series.resourceID&^resourceUnknown == run.id&^resourceUnknown
		for _, k := range kept {
			has = has || k.id&^resourceUnknown == run.id&^resourceUnknown
		}
		if !has {
			m.r.removeSeries(run.id, series.ref)
		}
	}
}

// trim drops series' older runs that end at or before minTime.
func (m *shardResources) trim(series *Series, minTime int64) {
	older := m.older[series.ref]
	keep := 0
	for keep < len(older) {
		end := m.start(series)
		if keep+1 < len(older) {
			end = older[keep+1].from
		}
		if end > minTime {
			break
		}
		keep++
	}
	if keep == 0 {
		return
	}
	m.releaseRuns(series, older[:keep], older[keep:])
	m.runs -= keep
	if keep == len(older) {
		delete(m.older, series.ref)
		return
	}
	m.older[series.ref] = slices.Clone(older[keep:])
}

// drop gives up series' resources, as the series leaves the engine's memory.
func (m *shardResources) drop(series *Series) {
	delete(m.carried, series.ref)
	if series.resourceID == 0 {
		return
	}
	for _, run := range m.older[series.ref] {
		m.r.identities.release(run.id)
		m.r.removeSeries(run.id, series.ref)
	}
	m.runs -= len(m.older[series.ref])
	delete(m.older, series.ref)
	delete(m.changes, series.ref)
	m.r.identities.release(series.resourceID)
	m.r.removeSeries(series.resourceID, series.ref)
	series.resourceID, series.resourceStart = 0, 0
	m.series--
}

// has reports whether series has a resource.
func (m *shardResources) has(series *Series) bool {
	return series.resourceID != 0
}

func (m *shardResources) runsOf(series *Series, into []resourceRun) []resourceRun {
	if series.resourceID == 0 {
		return into
	}
	into = append(into, m.older[series.ref]...)
	return append(into, resourceRun{from: m.start(series), id: series.resourceID})
}

// idleRecord is a series' native resources once the engine evicted it for being idle, detached from it while the
// head's emulation still covers the series, so that a lookup of its samples finds its resource: its runs, oldest first,
// the last its current run, all with absolute starts; its changes, which a coalesced current run needs; and its newest
// sample. It holds its runs' references to their identities, but isn't in the reverse index, which has the series in
// memory only.
type idleRecord struct {
	runs       []resourceRun
	changes    resourceChanges
	hasChanges bool
	newest     int64
	// The series' labels' StableHash, which tells the series from another whose labels' Hash, the record's key,
	// collides with its.
	stableHash uint64
}

// newestOf is the series' newest sample: the later of its own and the one it carried back from its idle record.
func (m *shardResources) newestOf(series *Series) (int64, bool) {
	newest, ok := series.newestSample()
	if len(m.carried) == 0 {
		return newest, ok
	}
	if carried, has := m.carried[series.ref]; has && (!ok || carried > newest) {
		return carried, true
	}
	return newest, ok
}

// detach takes the series' resources off it into an idle record under hash, its labels' hash, as the engine evicts it
// while the head's emulation covers it: the runs keep their references, newest is the series' newest sample, and the
// series leaves the reverse index. A record under hash already, of a series whose labels' hash collides, is released.
func (m *shardResources) detach(series *Series, hash uint64, newest int64) {
	if series.resourceID == 0 {
		return
	}
	runs := m.runsOf(series, nil)
	for _, run := range runs {
		m.r.removeSeries(run.id, series.ref)
	}
	changes, hasChanges := m.changes[series.ref]
	if carried, ok := m.carried[series.ref]; ok {
		newest = max(newest, carried)
		delete(m.carried, series.ref)
	}
	m.runs -= len(m.older[series.ref])
	delete(m.older, series.ref)
	delete(m.changes, series.ref)
	series.resourceID, series.resourceStart = 0, 0
	m.series--
	if m.idle == nil {
		m.idle = map[uint64]*idleRecord{}
	}
	if old, ok := m.idle[hash]; ok {
		m.releaseRecord(old)
	}
	m.idle[hash] = &idleRecord{runs: slices.Clip(runs), changes: changes, hasChanges: hasChanges, newest: newest, stableHash: series.shardHash}
}

// releaseRecord gives up an idle record's references to its runs' identities.
func (m *shardResources) releaseRecord(record *idleRecord) {
	for _, run := range record.runs {
		m.r.identities.release(run.id)
	}
}

// takeBack gives a series just created, without a resource yet, the resources that its idle record under hash, its
// labels' hash, kept since the engine evicted it, if its StableHash tells the record is the series': the runs become
// the series' again with their references, the record's newest sample is carried until the series' own reaches it, and
// the record goes.
func (m *shardResources) takeBack(series *Series, hash uint64, oooWindowMs int64) {
	record, ok := m.idle[hash]
	if !ok || record.stableHash != series.shardHash || series.resourceID != 0 {
		return
	}
	delete(m.idle, hash)
	for _, run := range record.runs {
		m.r.addSeries(run.id, series.ref)
	}
	last := record.runs[len(record.runs)-1]
	series.resourceID, series.resourceStart = last.id, m.offset(last.from, oooWindowMs)
	m.series++
	if older := record.runs[:len(record.runs)-1]; len(older) > 0 {
		m.older[series.ref] = slices.Clip(older)
		m.runs += len(older)
	}
	if record.hasChanges {
		m.changes[series.ref] = record.changes
	}
	if m.carried == nil {
		m.carried = map[uint64]int64{}
	}
	m.carried[series.ref] = record.newest
	m.r.stats.idleTakenBack.Add(1)
}

// trimRecord drops the idle record's older runs that end at or before minTime, as trim does a series'.
func (m *shardResources) trimRecord(record *idleRecord, minTime int64) {
	keep := 0
	for keep+1 < len(record.runs) && record.runs[keep+1].from <= minTime {
		m.r.identities.release(record.runs[keep].id)
		keep++
	}
	if keep > 0 {
		record.runs = slices.Clone(record.runs[keep:])
	}
}

// lowerBase moves the shard's base down to base, or sets it if it isn't set, shifting the series' current run starts by
// the difference so that they start where they did: trimResourcesLocked's rebase, downwards. A start the shift takes
// past the offsets' range clamps to it, counted as offset counts its clamps.
func (m *shardResources) lowerBase(t *tenant, base int64) {
	if !m.baseSet {
		m.base, m.baseSet = base, true
		return
	}
	if base >= m.base {
		return
	}
	delta := m.base - base
	t.series.forEach(func(entry *seriesEntry) {
		if series := &entry.series; series.resourceID != 0 {
			start := int64(series.resourceStart) + delta
			if start > math.MaxUint32 {
				start = math.MaxUint32
				m.r.stats.clamped.Add(1)
			}
			series.resourceStart = uint32(start)
		}
	})
	m.base = base
}

// knownRuns reports whether every identity the runs have is a value of the identities' dictionary, or none, as a
// restored snapshot's check accepts them.
func (r *resources) knownRuns(runs []resourceRun) bool {
	for _, run := range runs {
		if !r.identities.hasValue(run.id) {
			return false
		}
	}
	return true
}

// resourceObservation is a batch's resource: its identity and description ids, which the memo holds a reference to,
// 0 for an identity the limits refused, and whether the identity's version is recorded yet.
type resourceObservation struct {
	identity, description uint32
	isNew, recorded       bool
}

// resourceMemo is a batch's resources, by the record's resource ref or by entry, each with references it holds until
// release.
type resourceMemo struct {
	r         *resources
	byRef     map[uint32]*resourceObservation
	byEntry   map[*mimirpb.ResourceEntry]*resourceObservation
	byContext map[*storage.ResourceContext]*resourceObservation
	buf       []byte
	order     []int
	scratch   []mimirpb.ResourceAttribute
}

// resourceMemos keep the memos' maps and buffers from batch to batch, which a memo of each batch's own would grow again.
var resourceMemos = sync.Pool{New: func() any { return &resourceMemo{} }}

func (e *Engine) newResourceMemo() *resourceMemo {
	m := resourceMemos.Get().(*resourceMemo)
	m.r = e.resources
	return m
}

// resolve interns attributes for an observation at t.
func (m *resourceMemo) resolve(attributes []mimirpb.ResourceAttribute, t int64) *resourceObservation {
	m.r.stats.memoMisses.Add(1)
	limits := m.r.limits.Load()
	o := &resourceObservation{}
	m.buf, m.order = encodeResourceAttributes(m.buf[:0], attributes, true, m.order)
	o.identity, o.isNew = m.r.identities.intern(m.buf, &m.r.bytes, limits.MaxBytes, func() bool { return m.r.allowNewIdentity(t) })
	if o.identity == 0 {
		m.r.stats.limited(ResourceDictionaryLimit)
		return o
	}
	m.buf, m.order = encodeResourceAttributes(m.buf[:0], attributes, false, m.order)
	if o.description, _ = m.r.descriptions.intern(m.buf, &m.r.bytes, limits.MaxBytes, nil); o.description == 0 {
		// The identity is known, its description isn't.
		o.description = resourceUnknown
		m.r.stats.limited(ResourceDictionaryLimit)
	}
	return o
}

// byRecordRef is the observation of a record's resource, by its ref into the record's table, whose entry decodes from
// encoded.
func (m *resourceMemo) byRecordRef(ref uint32, encoded []byte, t int64) *resourceObservation {
	if o, ok := m.byRef[ref]; ok {
		m.r.stats.memoHits.Add(1)
		return o
	}
	var ok bool
	if m.scratch, ok = decodeResourceEntry(encoded, m.scratch[:0]); !ok {
		return nil
	}
	o := m.resolve(m.scratch, t)
	if m.byRef == nil {
		m.byRef = map[uint32]*resourceObservation{}
	}
	m.byRef[ref] = o
	return o
}

// byResourceEntry is the observation of a decoded series' resource.
func (m *resourceMemo) byResourceEntry(entry *mimirpb.ResourceEntry, t int64) *resourceObservation {
	if o, ok := m.byEntry[entry]; ok {
		m.r.stats.memoHits.Add(1)
		return o
	}
	o := m.resolve(entry.Attributes, t)
	if m.byEntry == nil {
		m.byEntry = map[*mimirpb.ResourceEntry]*resourceObservation{}
	}
	m.byEntry[entry] = o
	return o
}

// byResourceContext is the observation of the resource an appender got, from its typed attributes: without them,
// it's none.
func (m *resourceMemo) byResourceContext(rc *storage.ResourceContext, t int64) *resourceObservation {
	if len(rc.Attributes) == 0 {
		return nil
	}
	if o, ok := m.byContext[rc]; ok {
		m.r.stats.memoHits.Add(1)
		return o
	}
	m.scratch = m.scratch[:0]
	for _, a := range rc.Attributes {
		m.scratch = append(m.scratch, mimirpb.ResourceAttribute{
			Key: a.Key, Type: mimirpb.ResourceAttribute_Type(a.Type), StringValue: a.String, BoolValue: a.Bool, IntValue: a.Int, DoubleValue: a.Double, BytesValue: a.Bytes,
		})
	}
	o := m.resolve(m.scratch, t)
	if m.byContext == nil {
		m.byContext = map[*storage.ResourceContext]*resourceObservation{}
	}
	m.byContext[rc] = o
	return o
}

// release gives back the memo's references and the memo, which can't be used after.
func (m *resourceMemo) release() {
	for _, o := range m.byRef {
		m.releaseObservation(o)
	}
	for _, o := range m.byEntry {
		m.releaseObservation(o)
	}
	for _, o := range m.byContext {
		m.releaseObservation(o)
	}
	clear(m.byRef)
	clear(m.byEntry)
	clear(m.byContext)
	// The scratch refers to the batch's records and requests, which the pool mustn't keep.
	clear(m.scratch[:cap(m.scratch)])
	m.r = nil
	resourceMemos.Put(m)
}

func (m *resourceMemo) releaseObservation(o *resourceObservation) {
	if o != nil {
		m.r.identities.release(o.identity)
		m.r.descriptions.release(o.description)
	}
}

// observeResourceLocked records that series has the observation's resource from timestamp on, for a caller holding
// its shard's lock and, through the memo, references to its values. A resource the limits refused is a run of
// unknown resource.
func (e *Engine) observeResourceLocked(t *tenant, series *Series, o *resourceObservation, timestamp int64) {
	if o == nil {
		return
	}
	// A series' first observation, or any once the coverage started again.
	if series.resourceID == 0 || e.resourcesObservedFrom.Load() == math.MaxInt64 {
		e.resourceObservedAt(timestamp)
	}
	id := o.identity
	if id == 0 {
		id = resourceUnknown
	} else if !o.recorded {
		e.resources.observeIdentity(o.identity, o.description, timestamp, o.isNew)
		o.recorded = true
	}
	if t.nativeResources == nil {
		t.nativeResources = newShardResources(e.resources)
	}
	t.nativeResources.observe(series, id, timestamp, e.oooWindow.Load())
}

// trimResourcesLocked drops the older runs of the shard's series that end by minTime, and rebases the shard's run
// starts onto minTime once the head's max time nears the end of the offsets' range, for a caller holding the shard's
// lock. Its idle records whose series' newest sample is before minTime expire, as the head's collection would drop the
// series, and the others are trimmed as series are; the carried newest samples that the series' own reached go.
func (e *Engine) trimResourcesLocked(t *tenant, minTime, maxTime int64) {
	m := t.nativeResources
	if m == nil {
		return
	}
	for ref := range m.older {
		if entry, ok := e.lookupLocked(t, ref); ok {
			m.trim(&entry.series, minTime)
		}
	}
	for hash, record := range m.idle {
		if record.newest < minTime {
			m.releaseRecord(record)
			delete(m.idle, hash)
			m.r.stats.idleExpired.Add(1)
			continue
		}
		m.trimRecord(record, minTime)
	}
	for ref, carried := range m.carried {
		entry, ok := e.lookupLocked(t, ref)
		if !ok {
			delete(m.carried, ref)
			continue
		}
		if newest, has := entry.series.newestSample(); has && newest >= carried {
			delete(m.carried, ref)
		}
	}
	if !m.baseSet || maxTime-m.base < metadataRebaseAfter {
		return
	}
	base := minTime - metadataBaseMargin(e.oooWindow.Load())
	for group := range t.series.groups {
		entries := t.series.groups[group].entries
		for index := range entries {
			if series := &entries[index].series; series.resourceID != 0 {
				series.resourceStart = uint32(max(0, m.base+int64(series.resourceStart)-base))
			}
		}
	}
	// A record's runs are absolute, but its current run becomes an offset from the base when its series takes it back:
	// it starts at the base at the earliest, as a series' current run does. Its older runs end after minTime, as the
	// trim above left them, so they start before the clamped one.
	for _, record := range m.idle {
		if last := &record.runs[len(record.runs)-1]; last.from < base {
			last.from = base
		}
	}
	m.base = base
}

// SetResourceLimits sets the native resources' soft limits, from the next batch on.
func (e *Engine) SetResourceLimits(limits ResourceLimits) {
	if *e.resources.limits.Load() != limits {
		e.resources.limits.Store(&limits)
	}
}

// versionsLocked appends the series' resource versions in force during [mint, maxt], oldest first, joining its
// identity runs with their identities' versions, for a caller holding its shard's lock.
func (e *Engine) resourceVersionsLocked(m *shardResources, series *Series, mint, maxt int64, into []ResourceVersion) []ResourceVersion {
	var buf [8]resourceRun
	return e.resourceVersionsOfRuns(m.runsOf(series, buf[:0]), mint, maxt, into)
}

// resourceVersionsOfRuns is resourceVersionsLocked of runs, a series' or an idle record's.
func (e *Engine) resourceVersionsOfRuns(runs []resourceRun, mint, maxt int64, into []ResourceVersion) []ResourceVersion {
	r := e.resources
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	for i, run := range runs {
		end := int64(math.MaxInt64)
		if i+1 < len(runs) {
			end = runs[i+1].from
		}
		if run.from > maxt || end <= mint {
			continue
		}
		identity := run.id &^ resourceUnknown
		if identity == 0 {
			into = append(into, ResourceVersion{EffectiveFrom: run.from, Coalesced: true})
			continue
		}
		identifying := decodeResourceAttributes(r.identities.value(identity), nil)
		versions := r.state.versions[identity]
		if len(versions) == 0 {
			into = append(into, ResourceVersion{EffectiveFrom: run.from, Identifying: identifying, Coalesced: run.id&resourceUnknown != 0})
			continue
		}
		for j, v := range versions {
			// An identity's first version is its description since the identity's start, whichever series' sample
			// the version took its time from.
			from, to := run.from, end
			if j > 0 {
				from = max(from, v.from)
			}
			if j+1 < len(versions) {
				to = min(to, versions[j+1].from)
			}
			if from >= to || from > maxt || to <= mint {
				continue
			}
			into = append(into, ResourceVersion{
				EffectiveFrom: from,
				Identifying:   identifying,
				Descriptive:   decodeResourceAttributes(r.descriptions.value(v.id), nil),
				Coalesced:     run.id&resourceUnknown != 0 || v.id&resourceUnknown != 0,
			})
		}
	}
	return into
}

// lookupAttributesMemo decodes a lookup's encoded attributes once each, keyed by their encoding rather than their dictionary
// id: a trim, which runs without the shards' locks, can reclaim an id between shards, and intern hand it to another
// value. The versions of one value share its decoded attributes, which nothing changes. They refer to the key, which
// keeps it.
type lookupAttributesMemo map[string][]mimirpb.ResourceAttribute

func (m lookupAttributesMemo) decode(encoded string) []mimirpb.ResourceAttribute {
	if encoded == "" {
		return nil
	}
	if attributes, ok := m[encoded]; ok {
		return attributes
	}
	attributes := decodeResourceAttributes(encoded, nil)
	m[encoded] = attributes
	return attributes
}

// encodedVersion is a resource version as resourceVersionsMemoized copies it under the resources' lock.
type encodedVersion struct {
	from                     int64
	identifying, descriptive string
	coalesced                bool
}

// resourceVersionsMemoized is resourceVersionsLocked with only the versions' starts and encoded values copied under the
// resources' lock, which writers observing a resource take under their shard's write lock, and the values decoded
// after releasing it, through the lookup's memo. The encoded values are immutable strings, which the series' runs keep
// from being reclaimed while the lock is held. scratch is the copies' room, reused between series.
func (e *Engine) resourceVersionsMemoized(m *shardResources, series *Series, mint, maxt int64, into []ResourceVersion, memo lookupAttributesMemo, scratch *[]encodedVersion) []ResourceVersion {
	var buf [8]resourceRun
	return e.resourceVersionsMemoizedOfRuns(m.runsOf(series, buf[:0]), mint, maxt, into, memo, scratch)
}

// resourceVersionsMemoizedOfRuns is resourceVersionsMemoized of runs, a series' or an idle record's.
func (e *Engine) resourceVersionsMemoizedOfRuns(runs []resourceRun, mint, maxt int64, into []ResourceVersion, memo lookupAttributesMemo, scratch *[]encodedVersion) []ResourceVersion {
	r := e.resources
	copied := (*scratch)[:0]
	r.state.mu.Lock()
	for i, run := range runs {
		end := int64(math.MaxInt64)
		if i+1 < len(runs) {
			end = runs[i+1].from
		}
		if run.from > maxt || end <= mint {
			continue
		}
		identity := run.id &^ resourceUnknown
		if identity == 0 {
			copied = append(copied, encodedVersion{from: run.from, coalesced: true})
			continue
		}
		identifying := r.identities.value(identity)
		versions := r.state.versions[identity]
		if len(versions) == 0 {
			copied = append(copied, encodedVersion{from: run.from, identifying: identifying, coalesced: run.id&resourceUnknown != 0})
			continue
		}
		for j, v := range versions {
			// As in resourceVersionsLocked.
			from, to := run.from, end
			if j > 0 {
				from = max(from, v.from)
			}
			if j+1 < len(versions) {
				to = min(to, versions[j+1].from)
			}
			if from >= to || from > maxt || to <= mint {
				continue
			}
			copied = append(copied, encodedVersion{
				from:        from,
				identifying: identifying,
				descriptive: r.descriptions.value(v.id),
				coalesced:   run.id&resourceUnknown != 0 || v.id&resourceUnknown != 0,
			})
		}
	}
	r.state.mu.Unlock()
	for _, v := range copied {
		into = append(into, ResourceVersion{EffectiveFrom: v.from, Identifying: memo.decode(v.identifying), Descriptive: memo.decode(v.descriptive), Coalesced: v.coalesced})
	}
	*scratch = copied
	return into
}

// resourceVersionsByReference is resourceVersionsLocked with each version's values by their hashes, which it copies
// under the resources' lock, as resourceVersionsMemoized copies their encodings, rather than decoding them. The
// series' runs and the identities' versions keep the values from being reclaimed while the lock is held.
func (e *Engine) resourceVersionsByReference(m *shardResources, series *Series, mint, maxt int64, into []ResourceVersion) []ResourceVersion {
	var buf [8]resourceRun
	return e.resourceVersionsByReferenceOfRuns(m.runsOf(series, buf[:0]), mint, maxt, into)
}

// resourceVersionsByReferenceOfRuns is resourceVersionsByReference of runs, a series' or an idle record's.
func (e *Engine) resourceVersionsByReferenceOfRuns(runs []resourceRun, mint, maxt int64, into []ResourceVersion) []ResourceVersion {
	r := e.resources
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	for i, run := range runs {
		end := int64(math.MaxInt64)
		if i+1 < len(runs) {
			end = runs[i+1].from
		}
		if run.from > maxt || end <= mint {
			continue
		}
		identity, hasIdentity := r.identities.hashOf(run.id)
		if !hasIdentity {
			into = append(into, ResourceVersion{EffectiveFrom: run.from, Coalesced: true})
			continue
		}
		versions := r.state.versions[run.id&^resourceUnknown]
		if len(versions) == 0 {
			into = append(into, ResourceVersion{EffectiveFrom: run.from, IdentityHash: identity, HasIdentity: true, Coalesced: run.id&resourceUnknown != 0})
			continue
		}
		for j, v := range versions {
			// As in resourceVersionsLocked.
			from, to := run.from, end
			if j > 0 {
				from = max(from, v.from)
			}
			if j+1 < len(versions) {
				to = min(to, versions[j+1].from)
			}
			if from >= to || from > maxt || to <= mint {
				continue
			}
			description, hasDescription := r.descriptions.hashOf(v.id)
			into = append(into, ResourceVersion{
				EffectiveFrom:   from,
				IdentityHash:    identity,
				HasIdentity:     true,
				DescriptionHash: description,
				HasDescription:  hasDescription,
				Coalesced:       run.id&resourceUnknown != 0 || v.id&resourceUnknown != 0,
			})
		}
	}
	return into
}

// NativeResourceValue returns the canonical encoding of the engine's native resource value of kind with hash, as a
// lookup by reference answers it, if the engine still holds it. DecodeResourceAttributes decodes it.
func (e *Engine) NativeResourceValue(kind ResourceKind, hash ResourceHash) (string, bool) {
	switch kind {
	case ResourceIdentity:
		return e.resources.identities.byHash(hash)
	case ResourceDescription:
		return e.resources.descriptions.byHash(hash)
	}
	return "", false
}

// EncodeResourceAttributes returns the canonical encoding of the attributes that are identifying, or not: the value a
// dictionary holds, and its hash is of, as for a test of a resolver of lookups by reference.
func EncodeResourceAttributes(attributes []mimirpb.ResourceAttribute, identifying bool) []byte {
	encoded, _ := encodeResourceAttributes(nil, attributes, identifying, nil)
	return encoded
}

// DecodeResourceAttributes decodes a native resource value's canonical encoding, as NativeResourceValue returns it.
func DecodeResourceAttributes(encoded string) []mimirpb.ResourceAttribute {
	return decodeResourceAttributes(encoded, nil)
}

// ResourceAttributeString is an attribute's value as a string, as OTLP's AsString gives it, which is how #17740 stores
// values, and the lookups answer them.
func ResourceAttributeString(a mimirpb.ResourceAttribute) string {
	switch a.Type {
	case mimirpb.RESOURCE_ATTRIBUTE_BOOL:
		return strconv.FormatBool(a.BoolValue)
	case mimirpb.RESOURCE_ATTRIBUTE_INT:
		return strconv.FormatInt(a.IntValue, 10)
	case mimirpb.RESOURCE_ATTRIBUTE_DOUBLE:
		return pcommon.NewValueDouble(a.DoubleValue).AsString()
	case mimirpb.RESOURCE_ATTRIBUTE_BYTES:
		return base64.StdEncoding.EncodeToString(a.BytesValue)
	default:
		return a.StringValue
	}
}

// ResourceAttributesAsStrings is attributes as #17740 keeps them, with values as strings; nil without any.
func ResourceAttributesAsStrings(attributes []mimirpb.ResourceAttribute) map[string]string {
	if len(attributes) == 0 {
		return nil
	}
	out := make(map[string]string, len(attributes))
	for _, a := range attributes {
		out[a.Key] = ResourceAttributeString(a)
	}
	return out
}

// ResourceStats returns the engine's native resources as its metrics report them.
func (e *Engine) ResourceStats() ResourceStats {
	r := e.resources
	stats := ResourceStats{
		Identities:               r.identities.values.Load(),
		Descriptions:             r.descriptions.values.Load(),
		Bytes:                    r.bytes.Load(),
		CoalescedIdentityChanges: r.stats.coalescedIdentityChanges.Load(),
		CoalescedVersions:        r.stats.coalescedVersions.Load(),
		Refused:                  r.stats.refused.Load(),
		Clamped:                  r.stats.clamped.Load(),
		MemoHits:                 r.stats.memoHits.Load(),
		MemoMisses:               r.stats.memoMisses.Load(),
		Evictions:                r.stats.evictions.Load(),
		IdleTakenBack:            r.stats.idleTakenBack.Load(),
		IdleExpired:              r.stats.idleExpired.Load(),
	}
	r.state.mu.Lock()
	for _, versions := range r.state.versions {
		stats.Versions += int64(len(versions))
	}
	r.state.mu.Unlock()
	for index, state := range e.store.shards {
		state.RLock()
		if t := e.tenant(index); t != nil && t.nativeResources != nil {
			stats.Series += int64(t.nativeResources.series)
			stats.Runs += int64(t.nativeResources.series + t.nativeResources.runs)
			stats.IdleRecords += int64(len(t.nativeResources.idle))
		}
		state.RUnlock()
	}
	return stats
}
