// SPDX-License-Identifier: AGPL-3.0-only
package labels

import (
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"
)

// The dictionary interns label values so a series' labels hold ids instead: most values belong to many series, like
// the target labels every series of a scrape target has. It is process-wide, which keeps encoded labels
// self-describing, and ids never change or go away, so that a label pair has one encoding for the life of the process:
// ingest compares stored labels with keys it builds, and queries dedupe series of the head and blocks, as bytes.
const (
	// Shorter values take about as many bytes inline as their id; longer ones are rare and mostly unique.
	minInternedValueBytes = 8
	maxInternedValueBytes = 256
	maxValueNameID        = 1 << 16
	// Bound what values that turn out to be single series' cost, since they are never freed: with their map entry and
	// string header, about 60 bytes each beyond their own.
	maxInternedValues     = 1 << 20
	maxInternedValueSpace = 32 << 20
	valueChunkBits        = 7
	valueChunkSize        = 1 << valueChunkBits
)

// valueUsesCheckedFrom is how many values a name has before it is checked, each time it doubles, that its values are
// shared: one whose values are mostly each a few series' stops taking new ones, which then stay inline. A value costs
// about as much in the dictionary as inline in five series, which the check is of: each series but the first that
// encodes a value is a use of it. Checking only once a name has many values keeps a restore, which may encode a
// metric's series of every target before any other, from closing names whose values every metric shares.
var valueUsesCheckedFrom = uint32(1 << 16)

const minUsesPerValue = 4

type valueChunk [valueChunkSize]string

// valueTable is a label name's values, which reads find without locking. It costs a value its bytes, a string header
// and a map entry: a value of a few series costs less in it than inline in each.
type valueTable struct {
	// The values' ids as of the last fold, which is never changed once stored: lookups read it without locking, at a
	// map lookup's cost, which ingest pays for the values of every request.
	ids atomic.Pointer[map[string]uint32]
	// The values by id, in chunks that never move.
	chunks atomic.Pointer[[]*valueChunk]
	// The ids of the values added since the last fold, until there are enough of them for folding to cost amortized
	// constant time a value: recent values, like a new scrape target's, are read without locking too.
	pending atomic.Pointer[sync.Map]
	// Whether pending has values: most lookups of values the table doesn't have then read only the map.
	hasPending atomic.Bool
	// How many lookups found their value pending since the last fold, which folds once they cost more than folding:
	// a table that stopped growing would otherwise keep its last values pending.
	pendingHits atomic.Int64
	// How many values the table has, for lookups.
	size atomic.Int64
	// Whether the table takes no more values, as its name's values were mostly unshared or the dictionary is full.
	closed atomic.Bool
	// How many times a value was encoded with an id the table already had, which closing is decided by.
	uses atomic.Uint64

	lock         sync.Mutex
	pendingCount int
	count        uint32
	// The block values are appended to, packed so they don't each round up to an allocation size.
	arena []byte
}

const maxArenaBlock = 16 << 10

// valueTablePage is the tables of 256 consecutive name ids: names are added for good, a few thousand per process.
type valueTablePage [256]atomic.Pointer[valueTable]

var (
	valueTables [maxValueNameID / 256]atomic.Pointer[valueTablePage]
	// Serializes adding tables.
	valueTablesLock sync.Mutex
	internedValues  atomic.Int64
	internedSpace   atomic.Int64
	// Set once the dictionary reached its bounds: it then takes no more values.
	valuesFull atomic.Bool
)

func valueTableOf(name uint32) *valueTable {
	if name >= maxValueNameID {
		return nil
	}
	page := valueTables[name/256].Load()
	if page == nil {
		return nil
	}
	return page[name%256].Load()
}

func (t *valueTable) lookup(value string) (uint32, bool) {
	if id, ok := (*t.ids.Load())[value]; ok {
		return id, true
	}
	// A value folded since ids was loaded isn't in the pending map that replaced its own: adding finds it again under
	// the lock, and a lookup for a key only sees a key that matches no series.
	if !t.hasPending.Load() {
		return 0, false
	}
	id, ok := t.pending.Load().Load(value)
	if !ok {
		return 0, false
	}
	if t.pendingHits.Add(1) >= t.size.Load() && t.lock.TryLock() {
		t.fold()
		t.lock.Unlock()
	}
	return id.(uint32), true
}

func knownValue(name uint32, value string) (uint32, bool) {
	if len(value) < minInternedValueBytes || len(value) > maxInternedValueBytes {
		return 0, false
	}
	t := valueTableOf(name)
	if t == nil {
		return 0, false
	}
	return t.lookup(value)
}

func internValue[V ~string | ~[]byte](name uint32, value V) (uint32, bool) {
	if len(value) < minInternedValueBytes || len(value) > maxInternedValueBytes || name >= maxValueNameID {
		return 0, false
	}
	t := valueTableOf(name)
	if t != nil {
		if id, ok := t.lookup(string(value)); ok {
			t.uses.Add(1)
			return id, true
		}
		// Closed tables are immutable; high-cardinality labels must stay lock-free.
		if t.closed.Load() {
			return 0, false
		}
	}
	// Sort keys end values with a zero byte, which interned values are then known not to have.
	if valuesFull.Load() || strings.IndexByte(string(value), 0) >= 0 {
		return 0, false
	}
	if t == nil {
		t = addValueTable(name)
	}
	return t.add(string(value))
}

func addValueTable(name uint32) *valueTable {
	valueTablesLock.Lock()
	defer valueTablesLock.Unlock()
	page := valueTables[name/256].Load()
	if page == nil {
		page = new(valueTablePage)
		valueTables[name/256].Store(page)
	}
	if t := page[name%256].Load(); t != nil {
		return t
	}
	t := &valueTable{}
	t.ids.Store(&map[string]uint32{})
	t.pending.Store(&sync.Map{})
	t.chunks.Store(&[]*valueChunk{})
	page[name%256].Store(t)
	return t
}

func (t *valueTable) add(value string) (uint32, bool) {
	t.lock.Lock()
	defer t.lock.Unlock()
	if id, ok := t.lookup(value); ok {
		return id, true
	}
	if t.closed.Load() {
		return 0, false
	}
	if valuesFull.Load() || internedValues.Load() >= maxInternedValues || internedSpace.Load()+int64(len(value)) > maxInternedValueSpace {
		valuesFull.Store(true)
		t.close()
		return 0, false
	}
	if t.count >= valueUsesCheckedFrom && t.count&(t.count-1) == 0 && t.uses.Load() < minUsesPerValue*uint64(t.count) {
		t.close()
		return 0, false
	}
	if len(t.arena)+len(value) > cap(t.arena) {
		// Blocks grow with the table, so a name of a few values doesn't hold a large one.
		t.arena = make([]byte, 0, min(maxArenaBlock, max(2*cap(t.arena), 4*maxInternedValueBytes)))
	}
	at := len(t.arena)
	t.arena = append(t.arena, value...)
	// The arena's bytes are never written again once appended.
	owned := unsafe.String(&t.arena[at], len(value))
	id := t.count
	chunks := *t.chunks.Load()
	if int(id>>valueChunkBits) == len(chunks) {
		grown := make([]*valueChunk, len(chunks)+1)
		copy(grown, chunks)
		grown[len(chunks)] = new(valueChunk)
		t.chunks.Store(&grown)
		chunks = grown
	}
	// Written before the id is returned or in a map, which readers have it from.
	chunks[id>>valueChunkBits][id&(valueChunkSize-1)] = owned
	t.count++
	t.size.Store(int64(t.count))
	internedValues.Add(1)
	internedSpace.Add(int64(len(value)))
	t.pending.Load().Store(owned, id)
	t.hasPending.Store(true)
	t.pendingCount++
	if t.pendingCount >= max(64, int(t.count)/8) {
		t.fold()
	}
	return id, true
}

// fold moves the pending values into a new map of every value's id, with the table locked.
func (t *valueTable) fold() {
	if t.pendingCount == 0 {
		return
	}
	old := *t.ids.Load()
	ids := make(map[string]uint32, len(old)+t.pendingCount)
	for value, id := range old {
		ids[value] = id
	}
	t.pending.Load().Range(func(value, id any) bool {
		ids[value.(string)] = id.(uint32)
		return true
	})
	t.ids.Store(&ids)
	t.pending.Store(&sync.Map{})
	t.hasPending.Store(false)
	t.pendingHits.Store(0)
	t.pendingCount = 0
}

// close stops the table taking values, with it locked.
func (t *valueTable) close() {
	t.fold()
	t.closed.Store(true)
}

func sharedValue(name uint32, id uint64) string {
	chunks := *valueTables[name/256].Load()[name%256].Load().chunks.Load()
	return chunks[id>>valueChunkBits][id&(valueChunkSize-1)]
}

// IsSharedValue reports whether value is the interned value id of name: comparing a series' labels with encoded ones
// then reads the one interned value, where KnownValueTag looks the value up in the name's table.
func IsSharedValue(name uint32, id uint64, value string) bool {
	return sharedValue(name, id) == value
}

// NextEncoded splits the encoded label at the start of rest: its name id, its value's tag, whose low bit tells an
// interned value's id from a raw value's size, and what follows the tag, which a raw value starts.
func NextEncoded(rest string) (name uint32, tag uint64, after string) {
	if len(rest) >= 2 && rest[0] < 0x80 && rest[1] < 0x80 {
		return uint32(rest[0]), uint64(rest[1]), rest[2:]
	}
	name = uint32(takeVarintString(&rest))
	tag = takeVarintString(&rest)
	return name, tag, rest
}

// AppendPairBytes encodes a label without retaining its input, so callers may
// pass bytes from a mapped block.
func AppendPairBytes(dst []byte, name string, value []byte) []byte {
	id := Intern(name)
	dst = PutVarint(dst, uint64(id))
	if valueID, ok := internValue(id, value); ok {
		return PutVarint(dst, uint64(valueID)<<1|1)
	}
	dst = PutVarint(dst, uint64(len(value))<<1)
	return append(dst, value...)
}

// AppendKnownPair matches FromSorted without admitting values or retaining the input buffer.
func AppendKnownPair(dst []byte, name uint32, value string) []byte {
	dst = PutVarint(dst, uint64(name))
	tag := KnownValueTag(name, value)
	dst = PutVarint(dst, tag)
	if tag&1 == 0 {
		dst = append(dst, value...)
	}
	return dst
}

// KnownValueTag can be cached while preparing a record's repeated symbol pairs.
func KnownValueTag(name uint32, value string) uint64 {
	if id, ok := knownValue(name, value); ok {
		return uint64(id)<<1 | 1
	}
	return uint64(len(value)) << 1
}

// AppendCanonical writes process-independent values for persistence; name IDs are supplied by the snapshot table.
func (l Labels) AppendCanonical(dst []byte) []byte {
	l.RangeIDs(func(id uint32, value string) bool {
		dst = PutVarint(dst, uint64(id))
		dst = PutVarint(dst, uint64(len(value)))
		dst = append(dst, value...)
		return true
	})
	return dst
}

// TakeValue consumes the value following a name ID in the in-memory encoding.
func TakeValue(name uint32, rest *string) string {
	tag := takeVarintString(rest)
	if tag&1 != 0 {
		return sharedValue(name, tag>>1)
	}
	size := tag >> 1
	value := (*rest)[:size]
	*rest = (*rest)[size:]
	return value
}
