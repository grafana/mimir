// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/chunks"
)

// The wire encoding of float chunks.
const xorEncoding = uint8(chunks.EncodingXOR)

const (
	samplesPerChunk              = 120
	chunkRangeMs                 = int64(2 * 60 * 60 * 1000)
	outOfOrderCapacity           = 32
	targetBytesPerHistogramChunk = 1024
	minSamplesPerHistogramChunk  = 10
	// Like Prometheus's `MaxBytesPerXORChunkBeforeAppend`: past this, the head and merged chunks
	// start a new chunk, so no chunk exceeds 1024 bytes whatever its samples.
	maxXORBytesBeforeAppend = 1024 - 19
)

// floatHead is a series' open float chunk.
type floatHead struct {
	appender chunks.XORAppender
	minTime  int64
	nextAt   int64
}

func (h *floatHead) lastTimestamp() int64 {
	timestamp, _ := h.appender.LastTimestamp()
	return timestamp
}

// oooSample is a sample of the open out-of-order chunk: a float, or a histogram when h is set.
type oooSample = chunks.Sample

// Series keeps only its open chunks on the heap; completed chunks are referenced in the chunk
// files.
type Series struct {
	// The engine's series reference, never reused; 0 outside an engine.
	ref    uint64
	chunks chunkList
	// The last chunk's reference and min time, which the next chunk's deltas are from, for the
	// chunk list ending at chunksTailEnd: dense histogram series cut a chunk every few samples,
	// and finding the last chunk otherwise means decoding the whole list on every cut.
	chunksTailRef, chunksTailMinTime int64
	floatHead                        *floatHead
	// What few series have, off the series: most are floats without out-of-order samples, and the
	// slot is paid for by every series.
	extra          *seriesExtra
	lastIngestedMs int64
	// Mimir's `ShardByAllLabels`, which decides which partition owns the series.
	ownedHash       uint32
	lastBucketCount uint32
	// The custom trackers the series matches, as a bit for each of the first 32, computed for the tenant's tracker
	// generation: most series match some, and an allocation each costs more than the slot's other fields.
	trackerBits       uint32
	trackerGeneration uint32
	// Which chunk list's end chunksTailRef and chunksTailMinTime are for. Here, not by them, for the padding.
	chunksTailEnd int32
	// When an owned series recompute first found it non-owned, in Unix seconds, or 0.
	nonOwnedSinceS uint32
	// Whether the last request's samples ended with a native histogram, as Mimir's active series
	// tracker records it.
	nativeHistogram bool
	// Whether the last request that had samples for the series came by OTLP, as Mimir's active series tracker records it.
	otlp bool
	// Whether the series is in the emulated Go head window, as of the last head tick.
	inHead bool
	// Whether Mimir's owned series recompute cleared the tenant's active series (it owned no
	// ranges) since this series' last sample. Unlike deleting one series, clearing leaves the cost
	// attribution counts in place.
	activeCleared bool
	// Whether the cost attribution tracker counts the series as active, which Engine.ActiveSeries keeps up to date.
	counted bool
	// Evicted from the emulated head as non-owned, like Mimir's early compaction of non-owned
	// series, until its next sample; its data stays queryable as a compacted block's.
	headEvicted bool
	// Whether out-of-order samples were written out to chunks since the out-of-order compaction last went over the
	// series, so a pass that doesn't hold the shard locked all along still finds what was written after it looked.
	oooChunked bool
	// Whether a chunk of the list is out of order, or ends before one before it. A list without one ends with its
	// newest chunk, from which a query of the last minutes reads it back, rather than decoding the hours before. In
	// what was the padding before shardHash.
	chunksUnordered bool
	// Cache labels.StableHash so sharded queries need not rehash each series.
	shardHash uint64
}

// seriesExtra is the state of a series that has histograms, out-of-order samples or custom tracker matches.
type seriesExtra struct {
	// The open histogram chunk, kept encoded like Prometheus's head chunk.
	histogramHead   *chunks.HistogramAppender
	histogramNextAt int64
	// Whether histogramNextAt was already estimated from the chunk's fill rate.
	histogramEndComputed bool
	// The open out-of-order chunk, like Prometheus's OOO head chunk, sorted by timestamp.
	outOfOrder []oooSample
	// The native histogram buckets the cost attribution tracker counted the series with, plus one: zero is none.
	countedBuckets int32
	// How many of the out-of-order samples are histograms, which a query merges as they are when none is.
	oooHistograms int32
	// What fewer series still have, off the extra state, which every histogram series has.
	rare *seriesRare
}

// seriesRare is the state of a series that few have.
type seriesRare struct {
	// The newest in-order sample of the series' cold chunks that appenders still accept samples as old as, for a series
	// created again after it left the head, until it takes one of its own: Prometheus's head still has the series.
	coldLast *lastInOrder
	// The skips of a chunk list that isn't in order, once it has enough chunks for them.
	skips *chunkSkips
}

func (s *Series) histogram() *chunks.HistogramAppender {
	if s.extra == nil {
		return nil
	}
	return s.extra.histogramHead
}

func (s *Series) setHistogram(head *chunks.HistogramAppender) {
	if s.extra == nil {
		if head == nil {
			return
		}
		s.extra = &seriesExtra{}
	}
	s.extra.histogramHead = head
	s.dropEmptyExtra()
}

func (s *Series) histogramNextAtValue() int64 {
	if s.extra == nil {
		return 0
	}
	return s.extra.histogramNextAt
}

func (s *Series) setHistogramNextAt(at int64) {
	if s.extra == nil {
		if at == 0 {
			return
		}
		s.extra = &seriesExtra{}
	}
	s.extra.histogramNextAt = at
}

func (s *Series) histogramEndComputedValue() bool {
	return s.extra != nil && s.extra.histogramEndComputed
}

func (s *Series) setHistogramEndComputed(computed bool) {
	if s.extra == nil {
		if !computed {
			return
		}
		s.extra = &seriesExtra{}
	}
	s.extra.histogramEndComputed = computed
}

func (s *Series) ooo() []oooSample {
	if s.extra == nil {
		return nil
	}
	return s.extra.outOfOrder
}

func (s *Series) setOutOfOrder(samples []oooSample) {
	if s.extra == nil {
		if len(samples) == 0 {
			return
		}
		s.extra = &seriesExtra{}
	}
	s.extra.outOfOrder = samples
	s.extra.oooHistograms = 0
	for index := range samples {
		if samples[index].H != nil {
			s.extra.oooHistograms++
		}
	}
	s.dropEmptyExtra()
}

// oooFloatsOnly reports whether the out-of-order samples are all floats.
func (s *Series) oooFloatsOnly() bool {
	return s.extra == nil || s.extra.oooHistograms == 0
}

// bitTrackers is how many custom trackers a series keeps its matches of in its slot as bits. The slot's last bit says
// it holds the id of the set of the matches in trackerSets instead, for a series that matches one past them.
const (
	bitTrackers   = 31
	trackerSetBit = uint32(1) << 31
)

// trackerSets holds each set of matches of more custom trackers than a series' bits, once for every series that has
// it: series match the same few sets, and a copy each is an allocation of every one of millions of series.
var trackerSets struct {
	sync.Mutex
	ids map[string]uint32
	// Read without the lock: replaced, never changed.
	sets atomic.Pointer[[][]uint16]
}

// trackerSetID is the id of the set of matches, which is kept from then on.
func trackerSetID(matches []uint16) uint32 {
	var scratch [128]byte
	key := scratch[:0]
	for _, match := range matches {
		key = binary.LittleEndian.AppendUint16(key, match)
	}
	trackerSets.Lock()
	defer trackerSets.Unlock()
	if id, ok := trackerSets.ids[string(key)]; ok {
		return id
	}
	var sets [][]uint16
	if current := trackerSets.sets.Load(); current != nil {
		sets = *current
	}
	id := uint32(len(sets))
	next := append(sets[:len(sets):len(sets)], slices.Clone(matches))
	trackerSets.sets.Store(&next)
	if trackerSets.ids == nil {
		trackerSets.ids = map[string]uint32{}
	}
	trackerSets.ids[string(key)] = id
	return id
}

// matchedTrackersInto appends the custom trackers the series matches to buf[:0].
func (s *Series) matchedTrackersInto(buf []uint16) []uint16 {
	buf = buf[:0]
	if s.trackerBits&trackerSetBit != 0 {
		return append(buf, (*trackerSets.sets.Load())[s.trackerBits&^trackerSetBit]...)
	}
	for bits := s.trackerBits; bits != 0; bits &= bits - 1 {
		buf = append(buf, uint16(bits2index(bits)))
	}
	return buf
}

func bits2index(b uint32) int { return bits.TrailingZeros32(b) }

func (s *Series) setMatchedTrackers(matches []uint16) {
	s.trackerBits = 0
	for _, match := range matches {
		if match >= bitTrackers {
			s.trackerBits = trackerSetBit | trackerSetID(matches)
			return
		}
		s.trackerBits |= 1 << match
	}
}

// countedBucketCount is the buckets the cost attribution tracker counted the series with, or -1 for a float.
func (s *Series) countedBucketCount() int {
	if s.extra == nil {
		return -1
	}
	return int(s.extra.countedBuckets) - 1
}

func (s *Series) setCountedBucketCount(buckets int) {
	if s.extra == nil {
		if buckets < 0 {
			return
		}
		s.extra = &seriesExtra{}
	}
	s.extra.countedBuckets = int32(max(buckets, -1) + 1)
	s.dropEmptyExtra()
}

func (s *Series) coldLastValue() (lastInOrder, bool) {
	if s.extra == nil || s.extra.rare == nil || s.extra.rare.coldLast == nil {
		return lastInOrder{}, false
	}
	return *s.extra.rare.coldLast, true
}

func (s *Series) setColdLast(last lastInOrder) {
	s.rareState().coldLast = &last
}

// dropColdLast forgets the cold chunks' last sample once the series has an in-order sample of its own, which is newer.
func (s *Series) dropColdLast() {
	if s.extra != nil && s.extra.rare != nil && s.extra.rare.coldLast != nil {
		s.extra.rare.coldLast = nil
		s.dropEmptyRare()
	}
}

func (s *Series) rareState() *seriesRare {
	if s.extra == nil {
		s.extra = &seriesExtra{}
	}
	if s.extra.rare == nil {
		s.extra.rare = &seriesRare{}
	}
	return s.extra.rare
}

func (s *Series) chunkSkips() *chunkSkips {
	if s.extra == nil || s.extra.rare == nil {
		return nil
	}
	return s.extra.rare.skips
}

func (s *Series) setChunkSkips(skips *chunkSkips) {
	if skips != nil {
		s.rareState().skips = skips
	} else if s.chunkSkips() != nil {
		s.extra.rare.skips = nil
		s.dropEmptyRare()
	}
}

func (s *Series) dropEmptyRare() {
	if r := s.extra.rare; r.coldLast == nil && r.skips == nil {
		s.extra.rare = nil
		s.dropEmptyExtra()
	}
}

// dropEmptyExtra frees the extra state once a series has none of it, as a histogram series that went idle.
func (s *Series) dropEmptyExtra() {
	if e := s.extra; e.histogramHead == nil && e.histogramNextAt == 0 && !e.histogramEndComputed && len(e.outOfOrder) == 0 && e.countedBuckets == 0 && e.rare == nil {
		s.extra = nil
	}
}

func (s *Series) isActive(cutoff int64) bool {
	return !s.activeCleared && s.lastIngestedMs >= cutoff
}

func (s *Series) hasSamples() bool {
	return s.floatHead != nil || s.histogram() != nil || !s.chunks.isEmpty() || len(s.ooo()) > 0
}

// maxTime is the newest in-order sample, float or histogram, like the head chunk's max time.
func (s *Series) maxTime() (int64, bool) {
	var (
		newest int64
		ok     bool
	)
	if s.floatHead != nil {
		newest, ok = s.floatHead.lastTimestamp(), true
	}
	if s.histogram() != nil {
		if last := s.histogram().Last().Timestamp; !ok || last > newest {
			newest, ok = last, true
		}
	}
	return newest, ok
}

// hasDataIn reports whether any chunk, completed or open, overlaps [start, end].
func (s *Series) hasDataIn(start, end int64) bool {
	return s.completedChunkIn(start, end) || s.headOverlaps(start, end)
}

// inTSDBBlocks reports whether the TSDB's blocks hold the series' data in [start, end], as of a head starting after
// inOrderEnd: its in-order data before, and its out-of-order chunks in the out-of-order blocks' ranges, which an
// out-of-order compaction wrote them to. The open out-of-order samples are the TSDB's out-of-order head's, which its
// lookups only see over the head's range.
func (s *Series) inTSDBBlocks(start, inOrderEnd int64, outOfOrder [][2]int64) bool {
	if start <= inOrderEnd {
		if s.floatHead != nil && s.floatHead.minTime <= inOrderEnd && s.floatHead.lastTimestamp() >= start {
			return true
		}
		if s.histogram() != nil && s.histogram().FirstTimestamp() <= inOrderEnd && s.histogram().Last().Timestamp >= start {
			return true
		}
	}
	if !s.chunksUnordered {
		// Without an out-of-order chunk, the list's fast path.
		return start <= inOrderEnd && s.completedChunkIn(start, inOrderEnd)
	}
	it := s.chunks.iterFrom(s.chunkSkips().from(start))
	for chunk, more := it.next(); more; chunk, more = it.next() {
		if !chunk.OutOfOrder {
			if chunk.MinTime <= inOrderEnd && chunk.MaxTime >= start {
				return true
			}
			continue
		}
		for _, r := range outOfOrder {
			if chunk.MinTime <= r[1] && chunk.MaxTime >= r[0] {
				return true
			}
		}
	}
	return false
}

// completedChunkIn reports whether a completed chunk overlaps [start, end], read from the end of the list like
// appendChunksOverlapping's.
func (s *Series) completedChunkIn(start, end int64) bool {
	if !s.chunksUnordered && int(s.chunksTailEnd) == len(s.chunks) {
		return s.chunks.overlapsFromEnd(s.chunksTailMinTime, start, end)
	}
	it := s.chunks.iterFrom(s.chunkSkips().from(start))
	for chunk, more := it.next(); more; chunk, more = it.next() {
		if chunk.MinTime <= end && chunk.MaxTime >= start {
			return true
		}
	}
	return false
}

// hasChunkIn is hasDataIn with the open out-of-order chunk split by encoding, as Prometheus's
// reads split its out-of-order head chunk: a query only sees a series through chunks overlapping
// its range, and a mixed chunk's first and last samples can straddle a range none of its parts do.
func (s *Series) hasChunkIn(start, end int64) bool {
	// A recent labels-only query can often skip decoding the completed chunk list entirely.
	if s.floatHead != nil && s.floatHead.minTime <= end && s.floatHead.lastTimestamp() >= start {
		return true
	}
	if s.histogram() != nil && s.histogram().FirstTimestamp() <= end && s.histogram().Last().Timestamp >= start {
		return true
	}
	if s.completedChunkIn(start, end) {
		return true
	}
	if n := len(s.ooo()); n > 0 && s.ooo()[0].T <= end && s.ooo()[n-1].T >= start {
		encoded, err := chunks.EncodeOutOfOrder(s.ooo())
		if err != nil {
			return true
		}
		for _, chunk := range encoded {
			if chunk.MinTime <= end && chunk.MaxTime >= start {
				return true
			}
		}
	}
	return false
}

func (s *Series) headOverlaps(start, end int64) bool {
	if s.floatHead != nil && s.floatHead.minTime <= end && s.floatHead.lastTimestamp() >= start {
		return true
	}
	if s.histogram() != nil && s.histogram().FirstTimestamp() <= end && s.histogram().Last().Timestamp >= start {
		return true
	}
	if n := len(s.ooo()); n > 0 && s.ooo()[0].T <= end && s.ooo()[n-1].T >= start {
		return true
	}
	return false
}

// setChunks replaces the series' chunk list with metas; every assignment goes through it, so the
// tail kept for pushChunk never describes another list, and whether the list is in order is the
// list's. Both are taken from metas, which restoring every series' list from a snapshot decoded
// again otherwise.
func (s *Series) setChunks(metas []ChunkMeta) {
	s.chunks = chunkListFromMetas(metas)
	s.chunksTailRef, s.chunksTailMinTime, s.chunksUnordered = 0, 0, false
	maxTime := int64(math.MinInt64)
	for index := range metas {
		meta := &metas[index]
		s.chunksUnordered = s.chunksUnordered || meta.OutOfOrder || meta.MaxTime < maxTime
		maxTime = max(maxTime, meta.MaxTime)
		s.chunksTailRef, s.chunksTailMinTime = int64(meta.Ref), meta.MinTime
	}
	s.chunksTailEnd = int32(len(s.chunks))
	s.updateChunkSkips(len(metas))
}

// updateChunkSkips finds the skips of the series' list of count chunks again, or drops them, when it is in order or
// has too few chunks for them.
func (s *Series) updateChunkSkips(count int) {
	if !s.chunksUnordered || count < 2*chunkSkipEvery {
		s.setChunkSkips(nil)
		return
	}
	skips := buildChunkSkips(s.chunks)
	s.setChunkSkips(&skips)
}

// pushChunk adds a chunk after the series' others.
func (s *Series) pushChunk(meta ChunkMeta) {
	if int(s.chunksTailEnd) != len(s.chunks) {
		s.chunksTailRef, s.chunksTailMinTime = s.chunks.last()
	}
	switch {
	case s.chunks.isEmpty():
		s.chunksUnordered = meta.OutOfOrder
	case !s.chunksUnordered:
		s.chunksUnordered = meta.OutOfOrder || meta.MaxTime < s.chunksTailMinTime+s.chunks.lastDuration()
	}
	at := len(s.chunks)
	s.chunks.pushAfter(meta, s.chunksTailRef, s.chunksTailMinTime)
	if skips := s.chunkSkips(); skips != nil {
		skips.addBefore(at, s.chunksTailRef, s.chunksTailMinTime)
		skips.count++
		skips.maxEnd = max(skips.maxEnd, meta.MaxTime)
	} else if s.chunksUnordered {
		// Counting the chunks of a list too short for skips costs less than the queries that decode it.
		s.updateChunkSkips(s.chunks.count())
	}
	s.chunksTailRef, s.chunksTailMinTime = int64(meta.Ref), meta.MinTime
	s.chunksTailEnd = int32(len(s.chunks))
}

// retainChunks keeps the chunks keep accepts.
func (s *Series) retainChunks(keep func(*ChunkMeta) bool) {
	metas := s.chunks.toSlice()
	kept := metas[:0]
	for index := range metas {
		if keep(&metas[index]) {
			kept = append(kept, metas[index])
		}
	}
	if len(kept) < len(metas) {
		s.setChunks(kept)
	}
}

// appendChunksOverlapping appends the series' completed chunks overlapping [start, end] to metas, in the list's order.
// A contiguous range in an ordered list can also be decoded later, without a copy.
func (s *Series) appendChunksOverlapping(metas []ChunkMeta, start, end int64) ([]ChunkMeta, chunkIter) {
	if s.chunksUnordered || int(s.chunksTailEnd) != len(s.chunks) {
		return s.chunks.appendOverlappingFrom(metas, s.chunkSkips().from(start), start, end), chunkIter{}
	}
	return s.chunks.appendOverlappingFromEnd(metas, s.chunksTailRef, s.chunksTailMinTime, start, end)
}
