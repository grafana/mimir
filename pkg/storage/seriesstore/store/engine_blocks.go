// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"slices"

	"github.com/grafana/mimir/pkg/storage/seriesstore/chunks"
)

// emulatedBlock is a block Prometheus would have written over [minTime, maxTime): label lookups
// overlapping it see every series it holds, whatever their samples' times. The samples themselves
// stay in the store's chunks.
type emulatedBlock struct {
	minTime, maxTime int64
	// Written by an out-of-order compaction, from the out-of-order head's chunks.
	outOfOrder bool
	// Written by the engine's own eviction of idle series, which Prometheus's head keeps until a head compaction leaves
	// them without samples: its head-only lookups still see them.
	idleEvicted bool
	// Written by an early compaction of the series it holds, like the ingester's of the series a partition no longer
	// owns: the TSDB's block of them expires with only their samples, the ones before dataEnd, which the series had
	// then, where the block's range ends at maxTime.
	selected bool
	dataEnd  int64
	// Its series' label hashes, sorted: a block holds label sets, whichever series ref wrote them.
	series []uint64
	// When it was written: Mimir's ingesters without shipping delete a block once it was written
	// longer than the retention period ago, whatever its samples' times. A head block written
	// while replaying a backlog is dated by its data instead, as EngineOptions.Replaying says.
	createdMs int64
}

// The kinds of blocks, in the engine state: an image that doesn't know a kind reads it as an in-order block.
const (
	blockInOrder     byte = 0
	blockOutOfOrder  byte = 1
	blockIdleEvicted byte = 2
	blockSelected    byte = 3
)

func (b *emulatedBlock) kind() byte {
	switch {
	case b.outOfOrder:
		return blockOutOfOrder
	case b.idleEvicted:
		return blockIdleEvicted
	case b.selected:
		return blockSelected
	}
	return blockInOrder
}

// sameKind reports whether the blocks are of the same kind, which a block written again for its range merges with.
func (b *emulatedBlock) sameKind(other *emulatedBlock) bool {
	return b.kind() == other.kind()
}

// overlaps is Prometheus's Block.OverlapsClosedInterval.
func (b *emulatedBlock) overlaps(start, end int64) bool {
	return b.minTime <= end && start < b.maxTime
}

func (b *emulatedBlock) holds(hash uint64) bool {
	return containsHash(b.series, hash)
}

// containsHash reports whether the sorted hashes have hash. They are uniform, so where a hash is in them is about where
// its value is in the range of 64 bits: the search starts there and widens until it brackets the hash, which is a few
// reads close to each other where a binary search of millions of them reads a dozen of them far apart.
func containsHash(sorted []uint64, hash uint64) bool {
	n := len(sorted)
	if n == 0 {
		return false
	}
	guess, _ := bits.Mul64(hash, uint64(n))
	low, high := int(guess), int(guess)+1
	step := 4
	if sorted[low] < hash {
		// Widen to the right until a hash that isn't smaller, or the end.
		for high < n && sorted[high] < hash {
			low = high
			high = min(n, high+step)
			step *= 2
		}
		return searchHash(sorted[low:min(n, high+1)], hash)
	}
	// Widen to the left until a hash that isn't larger, or the start.
	for low > 0 && sorted[low-1] >= hash {
		high = low + 1
		low = max(0, low-step)
		step *= 2
	}
	return searchHash(sorted[low:high], hash)
}

// searchHash is a binary search that reads a short run in order, as the bracket of a hash nearly always is.
func searchHash(sorted []uint64, hash uint64) bool {
	if len(sorted) > 16 {
		_, found := slices.BinarySearch(sorted, hash)
		return found
	}
	for _, candidate := range sorted {
		if candidate >= hash {
			return candidate == hash
		}
	}
	return false
}

// writeBlock records the block over [minTime, maxTime) of the head series holds picks, unless it
// picks none: Prometheus writes no empty block, and reports whether it did. No shard lock is held.
func (e *Engine) writeBlock(minTime, maxTime, dataEnd int64, kind byte, holds func(shard int, series *Series) bool) bool {
	var hashes []uint64
	for index, shard := range e.store.shards {
		shard.RLock()
		if t := shard.tenant.Load(); t != nil {
			t.series.forEach(func(entry *seriesEntry) {
				if holds(index, &entry.series) {
					hashes = append(hashes, entry.hash)
				}
			})
		}
		shard.RUnlock()
	}
	return e.recordBlock(minTime, maxTime, dataEnd, kind, hashes)
}

// recordBlock records the block over [minTime, maxTime) of the series with hashes, in any order and repeated, of their
// samples before dataEnd, unless there are none, and reports whether it did.
func (e *Engine) recordBlock(minTime, maxTime, dataEnd int64, kind byte, hashes []uint64) bool {
	if len(hashes) == 0 {
		return false
	}
	slices.Sort(hashes)
	block := emulatedBlock{minTime: minTime, maxTime: maxTime, dataEnd: min(dataEnd, maxTime), outOfOrder: kind == blockOutOfOrder, idleEvicted: kind == blockIdleEvicted, selected: kind == blockSelected, series: slices.Compact(hashes), createdMs: nowMs()}
	// With samples on time, the head writes a range's block within a range of the range's end.
	if kind == blockInOrder && e.opts.Replaying != nil && e.opts.Replaying() {
		block.createdMs = min(block.createdMs, maxTime+(maxTime-minTime))
	}
	home, t := e.home()
	home.Lock()
	defer home.Unlock()
	// A block of the same range is the one that was written for the same range before, as the series that leave on their own are
	// each time: a block each time would make every lookup of label names read hundreds. Lookups read their copy of the
	// slice, whose elements change in a copy of it.
	for index := len(t.blocks) - 1; index >= 0; index-- {
		existing := &t.blocks[index]
		if existing.minTime == minTime && existing.maxTime == maxTime && existing.sameKind(&block) {
			merged := block
			merged.series = mergeSortedHashes(existing.series, block.series)
			// Retention counts from when the range was first written, as the TSDB's block of it was at head
			// compaction: taking each rewrite's time kept a range idle series keep leaving from ever expiring.
			merged.createdMs = existing.createdMs
			merged.dataEnd = max(existing.dataEnd, block.dataEnd)
			blocks := slices.Clone(t.blocks)
			blocks[index] = merged
			t.blocks = blocks
			return true
		}
	}
	// Appending never changes the elements a lookup's copy of the slice reads.
	t.blocks = append(t.blocks, block)
	return true
}

// deletable reports whether the ingester deletes an early compaction's block: written before deadline, and, as the
// TSDB's time retention has it, ending at least retentionMs before the block with the newest samples ends. Written while
// its range is still in the head, it outlives its creation by that much: a block of the head's series, written once the
// head is past its range, meets both about at once, which expiredBefore takes from its creation alone.
func deletable(block *emulatedBlock, blocks []emulatedBlock, deadline, retentionMs int64) bool {
	if block.createdMs >= deadline {
		return false
	}
	newest := 0
	for index := range blocks {
		if blocks[index].minTime > blocks[newest].minTime {
			newest = index
		}
	}
	return blocks[newest].maxTime-block.maxTime >= retentionMs
}

// expiredBefore is the time before which every series' data goes: the end of the newest in-order block of the head's
// series the ingester deletes, or math.MinInt64 when there's none. Out-of-order blocks expire on their own: one of
// samples older than the in-order data still goes only once it was written before deadline. The blocks of the series
// the engine evicts while idle aren't the TSDB's, whose head keeps them until it compacts their range into the block
// that then expires: their samples go with it. And a block of some series only, an early compaction's, takes only
// theirs, which expiredBySeries has.
func expiredBefore(blocks []emulatedBlock, deadline int64) int64 {
	cutoff := int64(math.MinInt64)
	for index := range blocks {
		block := &blocks[index]
		if !block.outOfOrder && !block.idleEvicted && !block.selected && block.createdMs < deadline {
			cutoff = max(cutoff, block.maxTime)
		}
	}
	return cutoff
}

// expiredBySeries is, by series label hash, the time before which the series' data goes for the early compactions'
// blocks the ingester deletes, past what cutoff takes from every series. A block's record stays until cutoff passes it,
// so this is the same however many times it is computed, and across restarts.
func expiredBySeries(blocks []emulatedBlock, deadline, retentionMs, cutoff int64) map[uint64]int64 {
	var bySeries map[uint64]int64
	for index := range blocks {
		block := &blocks[index]
		if !block.selected || block.maxTime <= cutoff || !deletable(block, blocks, deadline, retentionMs) {
			continue
		}
		if bySeries == nil {
			bySeries = map[uint64]int64{}
		}
		for _, hash := range block.series {
			bySeries[hash] = max(bySeries[hash], block.dataEnd)
		}
	}
	return bySeries
}

// pruneBlocks drops the blocks whose data is all older than cutoff, but the out-of-order ones written since deadline,
// into a new slice: lookups may still read the old one. The newest in-order block that expired stays, without its
// series, for expiredBefore to find the cutoff again after a restart: the idle evictions' blocks it no longer comes
// from hold samples older than it.
func pruneBlocks(blocks []emulatedBlock, cutoff, deadline int64) []emulatedBlock {
	var kept []emulatedBlock
	newestExpired := -1
	for index, block := range blocks {
		if block.maxTime > cutoff || block.outOfOrder && block.createdMs >= deadline {
			kept = append(kept, block)
		} else if block.kind() == blockInOrder && block.createdMs < deadline && (newestExpired < 0 || block.maxTime > blocks[newestExpired].maxTime) {
			newestExpired = index
		}
	}
	if newestExpired >= 0 {
		block := blocks[newestExpired]
		block.series = nil
		kept = append(kept, block)
	}
	return kept
}

// inOrderIn is whether a series has in-order chunks still in the head overlapping [start, end],
// which a head block of that range holds. Chunks ending before the head's min time were collected
// into earlier blocks.
func inOrderIn(series *Series, start, end, headMin int64) bool {
	it := series.chunks.iter()
	for chunk, more := it.next(); more; chunk, more = it.next() {
		if !chunk.OutOfOrder && chunk.MaxTime >= headMin && chunk.MinTime <= end && chunk.MaxTime >= start {
			return true
		}
	}
	if fh := series.floatHead; fh != nil && fh.minTime <= end && fh.lastTimestamp() >= start {
		return true
	}
	if hh := series.histogram(); hh != nil && hh.FirstTimestamp() <= end && hh.Last().Timestamp >= start {
		return true
	}
	return false
}

// The engine's own state beside the store's snapshot: what Prometheus keeps in its blocks and
// out-of-order head.
const (
	engineStateFileName = "engine-state"
	engineStateMagic    = "SSENGINE4"
	// Without the blocks' data ends, which a restore then takes as their ranges' ends.
	engineStateMagicV3 = "SSENGINE3"
	// Without the out-of-order compactions, which a restore then has keep every out-of-order chunk until the
	// out-of-order blocks expire.
	engineStateMagicV2 = "SSENGINE2"
	// Without the blocks' creation times either, which a restore then sets to its own time.
	engineStateMagicV1 = "SSENGINE1"
)

// encodeState is the out-of-order head's watermarks and bounds, the blocks and the out-of-order compactions, which
// the head snapshot keeps for the next Open. The compaction lock keeps them as they are.
func (e *Engine) encodeState() []byte {
	home, t := e.home()
	home.RLock()
	var buf []byte
	buf = append(buf, engineStateMagic...)
	if e.oooWasEnabled.Load() {
		buf = append(buf, 1)
	} else {
		buf = append(buf, 0)
	}
	buf = binary.AppendVarint(buf, t.minOOOTime)
	buf = binary.AppendVarint(buf, t.maxOOOTime)
	buf = binary.AppendUvarint(buf, uint64(len(e.oooWatermarks)))
	for _, watermark := range e.oooWatermarks {
		buf = binary.AppendUvarint(buf, watermark)
	}
	buf = binary.AppendUvarint(buf, uint64(len(t.blocks)))
	for _, block := range t.blocks {
		buf = binary.AppendVarint(buf, block.minTime)
		buf = binary.AppendVarint(buf, block.maxTime)
		buf = append(buf, block.kind())
		buf = binary.AppendUvarint(buf, uint64(len(block.series)))
		for _, hash := range block.series {
			buf = binary.LittleEndian.AppendUint64(buf, hash)
		}
		buf = binary.AppendVarint(buf, block.createdMs)
		buf = binary.AppendVarint(buf, block.dataEnd)
	}
	buf = binary.AppendUvarint(buf, uint64(len(t.oooCompactions)))
	for _, compaction := range t.oooCompactions {
		buf = binary.AppendVarint(buf, compaction.createdMs)
		buf = binary.AppendUvarint(buf, uint64(len(compaction.watermarks)))
		for _, watermark := range compaction.watermarks {
			buf = binary.AppendUvarint(buf, watermark)
		}
	}
	home.RUnlock()
	buf = e.appendIdleRecords(buf)
	return binary.LittleEndian.AppendUint32(buf, crc32.ChecksumIEEE(buf))
}

// idleRecordsMagic opens the engine state's section of idle records, after the out-of-order compactions, where an older
// engine's restoreState stops reading: one rolled back to restores the rest of the state as it did.
const idleRecordsMagic = "SSIDLE1"

// appendIdleRecords appends each shard's idle records to the engine state, a shard at a time under its read lock, after
// encodeState released the home shard's: the home shard's read lock taken again inside it would wait behind a queued
// writer, as a checkpoint runs beside ingestion. A record is its labels' hash and StableHash, its newest sample, its
// changes, if any, and its runs.
func (e *Engine) appendIdleRecords(buf []byte) []byte {
	buf = append(buf, idleRecordsMagic...)
	buf = binary.AppendUvarint(buf, uint64(len(e.store.shards)))
	for index, shard := range e.store.shards {
		shard.RLock()
		var idle map[uint64]*idleRecord
		if t := e.tenant(index); t != nil && t.nativeResources != nil {
			idle = t.nativeResources.idle
		}
		buf = binary.AppendUvarint(buf, uint64(len(idle)))
		for hash, record := range idle {
			buf = binary.LittleEndian.AppendUint64(buf, hash)
			buf = binary.LittleEndian.AppendUint64(buf, record.stableHash)
			buf = binary.AppendVarint(buf, record.newest)
			if record.hasChanges {
				buf = append(buf, 1)
				buf = binary.AppendVarint(buf, record.changes.window)
				buf = binary.AppendVarint(buf, record.changes.coalescedEnd)
				buf = binary.AppendUvarint(buf, uint64(record.changes.count))
			} else {
				buf = append(buf, 0)
			}
			buf = binary.AppendUvarint(buf, uint64(len(record.runs)))
			for _, run := range record.runs {
				buf = binary.AppendVarint(buf, run.from)
				buf = binary.AppendUvarint(buf, uint64(run.id))
			}
		}
		shard.RUnlock()
	}
	return buf
}

// shardIdleRecord is an idle record of the engine state, as read before any is attached.
type shardIdleRecord struct {
	hash   uint64
	record idleRecord
}

// readIdleRecords reads the engine state's idle records, by shard, from what follows its out-of-order compactions.
func readIdleRecords(r *bytes.Reader, shards int) ([][]shardIdleRecord, error) {
	magic := make([]byte, len(idleRecordsMagic))
	if _, err := io.ReadFull(r, magic); err != nil || string(magic) != idleRecordsMagic {
		return nil, errors.New("bad magic")
	}
	count, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err
	}
	if count != uint64(shards) {
		return nil, fmt.Errorf("%d shards, not %d", count, shards)
	}
	out := make([][]shardIdleRecord, shards)
	for index := range out {
		count, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, err
		}
		// A record takes at least the two hashes' bytes.
		if count > uint64(r.Len())/16 {
			return nil, errors.New("truncated")
		}
		for range count {
			var raw [16]byte
			if _, err := io.ReadFull(r, raw[:]); err != nil {
				return nil, err
			}
			idle := shardIdleRecord{hash: binary.LittleEndian.Uint64(raw[:8])}
			record := &idle.record
			record.stableHash = binary.LittleEndian.Uint64(raw[8:])
			if record.newest, err = binary.ReadVarint(r); err != nil {
				return nil, err
			}
			hasChanges, err := r.ReadByte()
			if err != nil {
				return nil, err
			}
			if record.hasChanges = hasChanges == 1; record.hasChanges {
				if record.changes.window, err = binary.ReadVarint(r); err != nil {
					return nil, err
				}
				if record.changes.coalescedEnd, err = binary.ReadVarint(r); err != nil {
					return nil, err
				}
				changes, err := binary.ReadUvarint(r)
				if err != nil {
					return nil, err
				}
				record.changes.count = int(min(changes, math.MaxInt32))
			}
			runs, err := binary.ReadUvarint(r)
			if err != nil {
				return nil, err
			}
			// A run takes at least two bytes, and a record has its current run.
			if runs == 0 || runs > uint64(r.Len())/2 {
				return nil, errors.New("truncated runs")
			}
			record.runs = make([]resourceRun, runs)
			for i := range record.runs {
				if record.runs[i].from, err = binary.ReadVarint(r); err != nil {
					return nil, err
				}
				id, err := binary.ReadUvarint(r)
				if err != nil {
					return nil, err
				}
				if id > math.MaxUint32 {
					return nil, errors.New("invalid id")
				}
				record.runs[i].id = uint32(id)
			}
			out[index] = append(out[index], idle)
		}
	}
	return out, nil
}

// attachIdleRecords gives each shard the idle records of the engine state, once adoptRestoredNative restored the
// dictionaries and the series' runs, which the snapshot's check covered: these it checks itself.
//   - A record with an identity the dictionary lacks is dropped: its id could be another value's, or past the
//     dictionary.
//   - A record whose series is in the restored head is dropped, and the series' own runs win: the series took it back
//     while the snapshot wrote its series, after the records were encoded.
//
// The shard's base is lowered below the kept records' current runs, as a series' is below its first observation, so
// that a record taken back starts where it did.
func (e *Engine) attachIdleRecords(records [][]shardIdleRecord) {
	oooWindow := e.oooWindow.Load()
	dropped := 0
	for index, shard := range e.store.shards {
		if len(records[index]) == 0 {
			continue
		}
		shard.Lock()
		t := shard.createTenant()
		inMemory := make(map[uint64]struct{}, t.series.len)
		t.series.forEach(func(entry *seriesEntry) { inMemory[entry.hash] = struct{}{} })
		kept := records[index][:0]
		oldest := int64(math.MaxInt64)
		for _, idle := range records[index] {
			if _, ok := inMemory[idle.hash]; ok || !e.resources.knownRuns(idle.record.runs) {
				dropped++
				continue
			}
			kept = append(kept, idle)
			oldest = min(oldest, idle.record.runs[len(idle.record.runs)-1].from)
		}
		if len(kept) > 0 {
			if t.nativeResources == nil {
				t.nativeResources = newShardResources(e.resources)
			}
			m := t.nativeResources
			m.lowerBase(t, satSub(oldest, metadataBaseMargin(oooWindow)))
			if m.idle == nil {
				m.idle = make(map[uint64]*idleRecord, len(kept))
			}
			for _, idle := range kept {
				for _, run := range idle.record.runs {
					e.resources.identities.acquire(run.id)
				}
				record := idle.record
				m.idle[idle.hash] = &record
			}
		}
		shard.Unlock()
	}
	if dropped > 0 {
		fmt.Fprintf(os.Stderr, "phase=idle_records_dropped tenant=%s records=%d\n", e.tenantID, dropped)
	}
}

// takeState reads and removes the state file older engines wrote beside the store's snapshot: like the snapshot, it
// only describes the head once.
func takeState(dir string) ([]byte, error) {
	path := filepath.Join(dir, engineStateFileName)
	buf, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := os.Remove(path); err != nil {
		return nil, err
	}
	return buf, nil
}

// restoreState applies a state takeState read; the head was restored with it.
func (e *Engine) restoreState(buf []byte) error {
	withDataEnds := bytes.HasPrefix(buf, []byte(engineStateMagic))
	withCompactions := withDataEnds || bytes.HasPrefix(buf, []byte(engineStateMagicV3))
	withCreation := withCompactions || bytes.HasPrefix(buf, []byte(engineStateMagicV2))
	if len(buf) < len(engineStateMagic)+4 || !withCreation && !bytes.HasPrefix(buf, []byte(engineStateMagicV1)) {
		return errors.New("engine state: bad magic")
	}
	body := buf[:len(buf)-4]
	if crc32.ChecksumIEEE(body) != binary.LittleEndian.Uint32(buf[len(buf)-4:]) {
		return errors.New("engine state: bad checksum")
	}
	r := bytes.NewReader(body[len(engineStateMagic):])
	enabled, err := r.ReadByte()
	if err != nil {
		return err
	}
	minOOOTime, err := binary.ReadVarint(r)
	if err != nil {
		return err
	}
	maxOOOTime, err := binary.ReadVarint(r)
	if err != nil {
		return err
	}
	count, err := binary.ReadUvarint(r)
	if err != nil {
		return err
	}
	if count != uint64(len(e.oooWatermarks)) {
		return fmt.Errorf("engine state: %d shards, not %d", count, len(e.oooWatermarks))
	}
	watermarks := make([]uint64, count)
	for i := range watermarks {
		if watermarks[i], err = binary.ReadUvarint(r); err != nil {
			return err
		}
	}
	if count, err = binary.ReadUvarint(r); err != nil {
		return err
	}
	var blocks []emulatedBlock
	for range count {
		var block emulatedBlock
		if block.minTime, err = binary.ReadVarint(r); err != nil {
			return err
		}
		if block.maxTime, err = binary.ReadVarint(r); err != nil {
			return err
		}
		kind, err := r.ReadByte()
		if err != nil {
			return err
		}
		block.outOfOrder, block.idleEvicted, block.selected = kind == blockOutOfOrder, kind == blockIdleEvicted, kind == blockSelected
		series, err := binary.ReadUvarint(r)
		if err != nil {
			return err
		}
		if series > uint64(r.Len())/8 {
			return errors.New("engine state: truncated block")
		}
		block.series = make([]uint64, series)
		for i := range block.series {
			var raw [8]byte
			if _, err := r.Read(raw[:]); err != nil {
				return err
			}
			block.series[i] = binary.LittleEndian.Uint64(raw[:])
		}
		block.createdMs = nowMs()
		if withCreation {
			if block.createdMs, err = binary.ReadVarint(r); err != nil {
				return err
			}
		}
		block.dataEnd = block.maxTime
		if withDataEnds {
			if block.dataEnd, err = binary.ReadVarint(r); err != nil {
				return err
			}
		}
		blocks = append(blocks, block)
	}
	var compactions []outOfOrderCompaction
	if withCompactions {
		if count, err = binary.ReadUvarint(r); err != nil {
			return err
		}
		for range count {
			var compaction outOfOrderCompaction
			if compaction.createdMs, err = binary.ReadVarint(r); err != nil {
				return err
			}
			shards, err := binary.ReadUvarint(r)
			if err != nil {
				return err
			}
			if shards != uint64(len(watermarks)) {
				return fmt.Errorf("engine state: a compaction of %d shards, not %d", shards, len(watermarks))
			}
			compaction.watermarks = make([]uint64, shards)
			for i := range compaction.watermarks {
				if compaction.watermarks[i], err = binary.ReadUvarint(r); err != nil {
					return err
				}
			}
			compactions = append(compactions, compaction)
		}
	} else {
		// Every out-of-order chunk is kept until the newest out-of-order block expires, as a compaction from no
		// watermarks then.
		for _, block := range blocks {
			if block.outOfOrder && (compactions == nil || block.createdMs > compactions[0].createdMs) {
				compactions = []outOfOrderCompaction{{createdMs: block.createdMs, watermarks: make([]uint64, len(watermarks))}}
			}
		}
	}
	// The idle records follow, from an engine that keeps them. They're decoded whole before any takes its references, and
	// a section that doesn't decode is dropped rather than failing the open: without them, the series idle at the
	// snapshot miss their resources until the head's collection, as before the engine kept them.
	var records [][]shardIdleRecord
	if withDataEnds && r.Len() > 0 {
		if records, err = readIdleRecords(r, len(e.oooWatermarks)); err != nil {
			fmt.Fprintf(os.Stderr, "phase=idle_records_unreadable tenant=%s error=%v\n", e.tenantID, err)
			records = nil
		}
	}
	if enabled == 1 {
		e.oooWasEnabled.Store(true)
	}
	copy(e.oooWatermarks, watermarks)
	home, t := e.home()
	home.Lock()
	t.blocks = blocks
	t.oooCompactions = compactions
	t.minOOOTime, t.maxOOOTime = minOOOTime, maxOOOTime
	home.Unlock()
	if records != nil {
		e.attachIdleRecords(records)
	}
	return nil
}

// splitChunks re-encodes the series' chunks that cuts gives boundaries inside of into one chunk
// per boundary interval, like the pieces Prometheus's compactions write in each block: once a
// chunk leaves the head, a query sees the series through the pieces overlapping its range, not
// the whole chunk. With the shard locked.
func splitChunks(series *Series, disk *chunks.DiskMapper, cuts func(meta ChunkMeta) []int64) error {
	var (
		out     []ChunkMeta
		changed bool
	)
	it := series.chunks.iter()
	for meta, more := it.next(); more; meta, more = it.next() {
		boundaries := cuts(meta)
		if len(boundaries) == 0 {
			out = append(out, meta)
			continue
		}
		samples, err := chunks.Decode(int32(meta.Encoding), disk.Read(meta.Ref, meta.Len))
		if err != nil {
			return err
		}
		changed = true
		for len(samples) > 0 {
			end := len(samples)
			for _, boundary := range boundaries {
				if boundary > samples[0].T {
					end, _ = slices.BinarySearchFunc(samples, boundary, func(sample chunks.Sample, t int64) int { return cmp.Compare(sample.T, t) })
					break
				}
			}
			encoded, err := chunks.EncodeOutOfOrder(samples[:end])
			if err != nil {
				return err
			}
			for _, chunk := range encoded {
				ref, err := disk.Write(chunk.Data, chunk.MaxTime)
				if err != nil {
					return err
				}
				if meta.OutOfOrder {
					disk.NoteOutOfOrder(ref)
				}
				out = append(out, ChunkMeta{Ref: ref, MinTime: chunk.MinTime, MaxTime: chunk.MaxTime, Len: uint32(len(chunk.Data)), Encoding: uint8(chunk.Encoding), OutOfOrder: meta.OutOfOrder})
			}
			samples = samples[end:]
		}
	}
	if changed {
		series.setChunks(chunkListFromMetas(out))
	}
	return nil
}

// alignedCuts are the block range starts inside a chunk: out-of-order and selected series blocks
// are aligned on block ranges.
func alignedCuts(meta ChunkMeta) []int64 {
	var cuts []int64
	for boundary := rangeStart(meta.MinTime) + chunkRangeMs; boundary <= meta.MaxTime; boundary += chunkRangeMs {
		cuts = append(cuts, boundary)
	}
	return cuts
}

// inOrderCuts are the in-order blocks' boundaries inside a chunk, sorted.
func inOrderCuts(blocks []emulatedBlock, meta ChunkMeta) []int64 {
	var cuts []int64
	inside := func(boundary int64) bool { return boundary > meta.MinTime && boundary <= meta.MaxTime }
	for index := range blocks {
		block := &blocks[index]
		if block.outOfOrder {
			continue
		}
		// Chunks end on block boundaries but for the ones a boundary moved into, so this finds none for nearly every
		// chunk of every series, and doesn't allocate for it.
		if inside(block.minTime) {
			cuts = append(cuts, block.minTime)
		}
		if inside(block.maxTime) {
			cuts = append(cuts, block.maxTime)
		}
	}
	if len(cuts) == 0 {
		return nil
	}
	slices.Sort(cuts)
	return slices.Compact(cuts)
}

// mergeSortedHashes is the union of two sorted lists of hashes, sorted.
func mergeSortedHashes(a, b []uint64) []uint64 {
	out := make([]uint64, 0, len(a)+len(b))
	for len(a) > 0 && len(b) > 0 {
		switch {
		case a[0] < b[0]:
			out, a = append(out, a[0]), a[1:]
		case a[0] > b[0]:
			out, b = append(out, b[0]), b[1:]
		default:
			out, a, b = append(out, a[0]), a[1:], b[1:]
		}
	}
	out = append(out, a...)
	return append(out, b...)
}
