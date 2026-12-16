// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"math"
	"math/bits"
	"slices"
	"sort"

	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/chunks"
)

// ChunkMeta is a completed chunk in the chunk files, like Prometheus's `mmappedChunk`.
type ChunkMeta struct {
	Ref     chunks.Ref
	MinTime int64
	MaxTime int64
	Len     uint32
	// The wire encoding: chunks.EncodingXOR and the histogram encodings.
	Encoding uint8
	// Out-of-order chunks sort after in-order ones with the same min time when merging.
	OutOfOrder bool
}

// chunkList is a series' completed chunks, in write order, as varint deltas: most stored series
// are older than the head, and their chunk references are what they keep in memory.
type chunkList []byte

func chunkListFromMetas(metas []ChunkMeta) chunkList {
	if len(metas) == 0 {
		return nil
	}
	// Size exactly to avoid growth slack in each series' chunk list.
	size := 0
	var reference, minTime int64
	for _, meta := range metas {
		size += uvarintLen(zigzag(int64(meta.Ref)-reference)) + uvarintLen(zigzag(meta.MinTime-minTime)) +
			uvarintLen(uint64(meta.MaxTime-meta.MinTime)) + uvarintLen(uint64(meta.Len)) + 1
		reference, minTime = int64(meta.Ref), meta.MinTime
	}
	out := make([]byte, 0, size)
	reference, minTime = 0, 0
	for _, meta := range metas {
		out = putUvarint(out, zigzag(int64(meta.Ref)-reference))
		out = putUvarint(out, zigzag(meta.MinTime-minTime))
		out = putUvarint(out, uint64(meta.MaxTime-meta.MinTime))
		out = putUvarint(out, uint64(meta.Len))
		flags := meta.Encoding & 0x7f
		if meta.OutOfOrder {
			flags |= 0x80
		}
		out = append(out, flags)
		reference = int64(meta.Ref)
		minTime = meta.MinTime
	}
	return out
}

// chunkIter decodes a chunk list.
type chunkIter struct {
	rest      []byte
	reference int64
	minTime   int64
}

func (l chunkList) iter() chunkIter {
	if countersEnabled {
		chunkListDecodes.Add(1)
	}
	return chunkIter{rest: l}
}

// iterFrom is iter of the chunks from skip on.
func (l chunkList) iterFrom(skip chunkSkip) chunkIter {
	if countersEnabled {
		chunkListDecodes.Add(1)
	}
	return chunkIter{rest: l[skip.at:], reference: skip.reference, minTime: skip.minTime}
}

// count returns how many chunks the list has.
func (l chunkList) count() int {
	rest := []byte(l)
	count := 0
	for len(rest) > 0 {
		for range 4 {
			skipUvarint(&rest)
		}
		rest = rest[1:]
		count++
	}
	return count
}

func (it *chunkIter) next() (ChunkMeta, bool) {
	if len(it.rest) == 0 {
		return ChunkMeta{}, false
	}
	it.reference += unzigzag(takeUvarint(&it.rest))
	it.minTime += unzigzag(takeUvarint(&it.rest))
	duration := int64(takeUvarint(&it.rest))
	length := uint32(takeUvarint(&it.rest))
	flags := it.rest[0]
	it.rest = it.rest[1:]
	return ChunkMeta{
		Ref:        chunks.Ref(it.reference),
		MinTime:    it.minTime,
		MaxTime:    it.minTime + duration,
		Len:        length,
		Encoding:   flags & 0x7f,
		OutOfOrder: flags&0x80 != 0,
	}, true
}

// appendTo appends the decoded chunks to metas.
func (l chunkList) appendTo(metas []ChunkMeta) []ChunkMeta {
	it := l.iter()
	for meta, ok := it.next(); ok; meta, ok = it.next() {
		metas = append(metas, meta)
	}
	return metas
}

// appendOverlapping appends the chunks overlapping [start, end] to metas, like appendTo of what overlaps. A query of the
// last minutes of a series with hours of chunks keeps one or two: each chunk's deltas are still read, but the others
// are no longer decoded, copied and classified only to be dropped.
func (l chunkList) appendOverlapping(metas []ChunkMeta, start, end int64) []ChunkMeta {
	return l.appendOverlappingFrom(metas, chunkSkip{}, start, end)
}

// appendOverlappingFrom is appendOverlapping of the chunks from skip on.
func (l chunkList) appendOverlappingFrom(metas []ChunkMeta, skip chunkSkip, start, end int64) []ChunkMeta {
	if countersEnabled {
		chunkListDecodes.Add(1)
	}
	rest := []byte(l[skip.at:])
	reference, minTime := skip.reference, skip.minTime
	for len(rest) > 0 {
		reference += unzigzag(takeUvarint(&rest))
		minTime += unzigzag(takeUvarint(&rest))
		duration := int64(takeUvarint(&rest))
		if minTime > end || minTime+duration < start {
			skipUvarint(&rest)
			rest = rest[1:]
			continue
		}
		length := uint32(takeUvarint(&rest))
		flags := rest[0]
		rest = rest[1:]
		metas = append(metas, ChunkMeta{
			Ref:        chunks.Ref(reference),
			MinTime:    minTime,
			MaxTime:    minTime + duration,
			Len:        length,
			Encoding:   flags & 0x7f,
			OutOfOrder: flags&0x80 != 0,
		})
	}
	return metas
}

// appendOverlappingFromEnd is appendOverlapping of a list without out-of-order chunks, whose chunks end no sooner
// than the ones before them, and whose last chunk has reference lastReference and min time lastMinTime. It reads the
// list back from its end, and stops at the first chunk that ends before start, as all those before it do: a query of
// the last minutes reads the newest chunk or two of hours of them.
func (l chunkList) appendOverlappingFromEnd(metas []ChunkMeta, lastReference, lastMinTime, start, end int64) ([]ChunkMeta, chunkIter) {
	if countersEnabled {
		chunkListDecodes.Add(1)
	}
	from := len(metas)
	reference, minTime := lastReference, lastMinTime
	at, to := len(l), len(l)
	for at > 0 {
		flags := l[at-1]
		length, lengthAt := uvarintBefore(l, at-1)
		duration, durationAt := uvarintBefore(l, lengthAt)
		if minTime+int64(duration) < start {
			break
		}
		minTimeDelta, minTimeAt := uvarintBefore(l, durationAt)
		referenceDelta, referenceAt := uvarintBefore(l, minTimeAt)
		if minTime <= end {
			metas = append(metas, ChunkMeta{Ref: chunks.Ref(reference), MinTime: minTime, MaxTime: minTime + int64(duration), Len: uint32(length), Encoding: flags & 0x7f})
		} else if len(metas) == from {
			to = referenceAt
		} else {
			// Max times are ordered, but min times can leave gaps in the selection.
			to = -1
		}
		reference -= unzigzag(referenceDelta)
		minTime -= unzigzag(minTimeDelta)
		at = referenceAt
	}
	slices.Reverse(metas[from:])
	if at >= to {
		return metas, chunkIter{}
	}
	// Appends only extend the encoded list, and retention replaces it. A stream
	// can keep this range after dropping the shard lock.
	return metas, chunkIter{rest: l[at:to:to], reference: reference, minTime: minTime}
}

// overlapsFromEnd reports whether a chunk overlaps [start, end], of a list appendOverlappingFromEnd reads, whose last
// chunk has min time lastMinTime.
func (l chunkList) overlapsFromEnd(lastMinTime, start, end int64) bool {
	if countersEnabled {
		chunkListDecodes.Add(1)
	}
	minTime := lastMinTime
	for at := len(l); at > 0; {
		_, lengthAt := uvarintBefore(l, at-1)
		duration, durationAt := uvarintBefore(l, lengthAt)
		if minTime+int64(duration) < start {
			return false
		}
		if minTime <= end {
			return true
		}
		minTimeDelta, minTimeAt := uvarintBefore(l, durationAt)
		_, at = uvarintBefore(l, minTimeAt)
		minTime -= unzigzag(minTimeDelta)
	}
	return false
}

// uvarintBefore decodes the varint ending at at, read back to where it starts, which it returns: only a varint's last
// byte is below 0x80, and the byte before its first is either another varint's last or a chunk's flags, which are
// below 0x80 for an in-order chunk.
func uvarintBefore(l chunkList, at int) (value uint64, from int) {
	at--
	value = uint64(l[at])
	for at > 0 && l[at-1] >= 0x80 {
		at--
		value = value<<7 | uint64(l[at]&0x7f)
	}
	return value, at
}

// lastDuration is the last chunk's max time less its min time, read back from the end of the list, which its length
// and flags end.
func (l chunkList) lastDuration() int64 {
	_, lengthAt := uvarintBefore(l, len(l)-1)
	duration, _ := uvarintBefore(l, lengthAt)
	return int64(duration)
}

func (l chunkList) toSlice() []ChunkMeta {
	return l.appendTo(nil)
}

func (l chunkList) isEmpty() bool {
	return len(l) == 0
}

// last is the last chunk's reference and min time, which the next chunk's deltas are from.
func (l chunkList) last() (reference, minTime int64) {
	it := chunkIter{rest: l}
	for len(it.rest) > 0 {
		it.next()
	}
	return it.reference, it.minTime
}

// pushAfter appends a chunk's delta from the last chunk, whose reference and min time are given,
// instead of decoding the list into chunks and encoding it again.
// chunkSkip is where a list that isn't in order can be decoded from: at is the offset of a chunk, reference and minTime
// are those of the chunk before it, which its deltas are from, and maxEnd is when the chunks before it end, the latest.
// That only grows along the list, whatever the order of its chunks: a query finds the last skip ending before its
// range, and decodes only the chunks after it, rather than hours of chunks before.
type chunkSkip struct {
	at                 int
	reference, minTime int64
	maxEnd             int64
}

// chunkSkipEvery is how many chunks apart a list's skips are, and the fewest chunks a list has skips for: decoding as
// many costs less than a query's other work for the series.
const chunkSkipEvery = 16

// chunkSkips are a list's skips, and what pushing a chunk after them needs: how many chunks the list has, and when
// they end, the latest.
type chunkSkips struct {
	points []chunkSkip
	count  int
	maxEnd int64
}

// buildChunkSkips finds the skips of l.
func buildChunkSkips(l chunkList) chunkSkips {
	skips := chunkSkips{maxEnd: math.MinInt64}
	rest := []byte(l)
	var reference, minTime int64
	for len(rest) > 0 {
		skips.addBefore(len(l)-len(rest), reference, minTime)
		reference += unzigzag(takeUvarint(&rest))
		minTime += unzigzag(takeUvarint(&rest))
		skips.maxEnd = max(skips.maxEnd, minTime+int64(takeUvarint(&rest)))
		skipUvarint(&rest)
		rest = rest[1:]
		skips.count++
	}
	return skips
}

// addBefore adds a skip before the list's next chunk, at offset at after the chunk with reference and minTime, when it
// is one.
func (s *chunkSkips) addBefore(at int, reference, minTime int64) {
	if s.count > 0 && s.count%chunkSkipEvery == 0 {
		s.points = append(s.points, chunkSkip{at: at, reference: reference, minTime: minTime, maxEnd: s.maxEnd})
	}
}

// from returns the last skip before which every chunk ends before start, or the list's start.
func (s *chunkSkips) from(start int64) chunkSkip {
	if s == nil {
		return chunkSkip{}
	}
	if i := sort.Search(len(s.points), func(i int) bool { return s.points[i].maxEnd >= start }); i > 0 {
		return s.points[i-1]
	}
	return chunkSkip{}
}

func (l *chunkList) pushAfter(meta ChunkMeta, lastReference, lastMinTime int64) {
	reference := zigzag(int64(meta.Ref) - lastReference)
	minTime := zigzag(meta.MinTime - lastMinTime)
	duration := uint64(meta.MaxTime - meta.MinTime)
	size := len(*l) + uvarintLen(reference) + uvarintLen(minTime) + uvarintLen(duration) + uvarintLen(uint64(meta.Len)) + 1
	out := *l
	if cap(out) < size {
		// A quarter more room than needed: copying the whole list on every push cost a dense series hours of chunks
		// squared in allocations. Lists set whole, as retention and cold blocks do, are still sized exactly.
		out = make([]byte, len(*l), size+size/4)
		copy(out, *l)
	}
	out = putUvarint(out, reference)
	out = putUvarint(out, minTime)
	out = putUvarint(out, duration)
	out = putUvarint(out, uint64(meta.Len))
	flags := meta.Encoding & 0x7f
	if meta.OutOfOrder {
		flags |= 0x80
	}
	*l = append(out, flags)
}

func zigzag(value int64) uint64 {
	return uint64((value << 1) ^ (value >> 63))
}

func unzigzag(value uint64) int64 {
	return int64(value>>1) ^ -int64(value&1)
}

func putUvarint(out []byte, value uint64) []byte {
	for value >= 0x80 {
		out = append(out, byte(value)|0x80)
		value >>= 7
	}
	return append(out, byte(value))
}

func takeUvarint(bytes *[]byte) uint64 {
	b := *bytes
	var value uint64
	var shift uint
	for i := 0; ; i++ {
		c := b[i]
		value |= uint64(c&0x7f) << shift
		if c < 0x80 {
			*bytes = b[i+1:]
			return value
		}
		shift += 7
	}
}

// skipUvarint is takeUvarint of a value that isn't needed.
func skipUvarint(bytes *[]byte) {
	b := *bytes
	for i := 0; ; i++ {
		if b[i] < 0x80 {
			*bytes = b[i+1:]
			return
		}
	}
}

func takeUvarintString(s *string) uint64 {
	b := *s
	var value uint64
	var shift uint
	for i := 0; ; i++ {
		c := b[i]
		value |= uint64(c&0x7f) << shift
		if c < 0x80 {
			*s = b[i+1:]
			return value
		}
		shift += 7
	}
}

// uvarintLen is how many bytes putUvarint writes for value.
func uvarintLen(value uint64) int {
	return (bits.Len64(value|1) + 6) / 7
}
