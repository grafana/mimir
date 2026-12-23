// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"cmp"
	"encoding/binary"
	"maps"
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/chunks"
	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/labels"
)

type coldCandidateSeries struct {
	labels labels.Labels
	chunks []ChunkMeta
	// Its series in memory took its chunks.
	taken bool
}

// coldSelection groups a shard's candidates by labels because the same series
// can occur in multiple blocks and in the head. Reuse its chunk lists across queries.
type coldSelection struct {
	byLabels   map[labels.Labels]int32
	candidates []coldCandidateSeries
	// How many candidates the selection had at most, which give clears.
	written int
	// The series of a block a select looks at, when the block doesn't keep them.
	room []uint32
}

var coldSelections sync.Pool

// maxColdRoom is the most candidates a selection kept for another query has room for.
const maxColdRoom = 1 << 16

func takeColdSelection() *coldSelection {
	if selection, ok := coldSelections.Get().(*coldSelection); ok {
		return selection
	}
	return &coldSelection{}
}

// reset empties the selection for another shard.
func (c *coldSelection) reset() {
	if len(c.byLabels) > 0 {
		clear(c.byLabels)
	}
	c.written = max(c.written, len(c.candidates))
	c.candidates = c.candidates[:0]
}

// candidate returns the candidate with the labels, added without chunks when there's none yet.
func (c *coldSelection) candidate(stored labels.Labels) *coldCandidateSeries {
	if index, ok := c.byLabels[stored]; ok {
		return &c.candidates[index]
	}
	if c.byLabels == nil {
		c.byLabels = map[labels.Labels]int32{}
	}
	c.byLabels[stored] = int32(len(c.candidates))
	if len(c.candidates) < cap(c.candidates) {
		c.candidates = c.candidates[:len(c.candidates)+1]
	} else {
		c.candidates = append(c.candidates, coldCandidateSeries{})
	}
	candidate := &c.candidates[len(c.candidates)-1]
	// The chunk list an earlier candidate grew is reused.
	candidate.labels, candidate.chunks, candidate.taken = stored, candidate.chunks[:0], false
	return candidate
}

// take returns the chunks of the cold series with the labels, which then aren't among the ones left.
func (c *coldSelection) take(stored labels.Labels) ([]ChunkMeta, bool) {
	if len(c.candidates) == 0 {
		return nil, false
	}
	index, ok := c.byLabels[stored]
	if !ok {
		return nil, false
	}
	candidate := &c.candidates[index]
	candidate.taken = true
	return candidate.chunks, true
}

// give keeps the selection for another query, unless it is large, with the labels cleared: they point into one tenant's
// cold blocks, which are unmapped once merged.
func (c *coldSelection) give() {
	c.reset()
	if c.written > 1<<14 {
		return
	}
	written := c.candidates[:c.written]
	for index := range written {
		written[index].labels = ""
		if cap(written[index].chunks) > 1<<10 {
			written[index].chunks = nil
		}
	}
	c.written = 0
	if cap(c.room) > maxColdRoom {
		c.room = nil
	}
	coldSelections.Put(c)
}

// selectCold returns the tenant's cold series of store shard shard that match, by labels, with
// the chunks the retention kept.
// coldParts are the parts of coldLabels when the caller has them made, which the blocks' candidates caches then keep.
func (s *Store) selectCold(tenantID string, cold *coldState, compiled, coldLabels, coldShard []compiledMatcher, coldKey uint64, coldParts []selectorPart, start, end int64, kept *retained, shard int, into *coldSelection) {
	if !cold.overlaps(start, end) {
		return
	}
	// Like the head's, each regex matcher's result for the label values it saw.
	remembered := make([]map[string]bool, len(coldLabels))
	var labelBuf []byte
	// Most selectors name one metric, and most blocks have few of the metrics.
	nameHash, byName := metricNameHash(compiled)
	// One for every series, as matches gets its address and so it lives on the heap: made at the first candidate, as
	// most calls skip every block.
	var series *coldSeries
	selector := coldSelector{id: coldKey, matchers: coldLabels, parts: coldParts, room: &into.room}
	var hits, misses int64
	if len(coldParts) > 0 {
		selector.verified = &coldParts[0]
	}
	// The blocks with series of the name, found at once, rather than block by block.
	layout := cold.layoutOf(tenantID)
	mask := allBlocks
	if layout != nil && byName {
		mask = layout.names[nameHash]
	}
	blocks := cold.blocks
	// What the layout keeps of the selector, found at the first block the select reads.
	var layoutKept *layoutSelector
	collided := false
	for position := 0; position < len(blocks); position++ {
		var table *coldTenantIndex
		if layout != nil {
			if position = mask.next(position); position < 0 {
				break
			}
			table = layout.tables[position]
		}
		block := blocks[position]
		if layout == nil {
			table = block.tenant(tenantID)
		}
		if table == nil || table.minTime > end || table.maxTime < start {
			continue
		}
		if layout == nil && byName && !block.mayHaveName(table, nameHash) {
			continue
		}
		var (
			candidates         []uint32
			hit, labelsChecked bool
			matchedBits        uint64
		)
		if layout != nil && layoutKept == nil && !collided {
			if layoutKept = layout.selector(&selector); layoutKept == nil {
				collided = true
			}
		}
		if layoutKept != nil {
			candidates, hit, matchedBits, labelsChecked = layoutKept.candidates(position, block, table, tenantID, &selector, compiled)
		} else {
			candidates, hit, matchedBits, labelsChecked = block.matchedCachedIn(table, tenantID, &selector, compiled)
		}
		if hit {
			hits++
		} else {
			misses++
		}
		if len(candidates) == 0 {
			continue
		}
		// Only a table a select has candidates in has its series' spans made: they are memory for each of its series.
		spans := table.seriesSpans()
		window := spans.rangeOf(start, end)
		for position, index := range candidates {
			if labelsChecked && matchedBits&(uint64(1)<<position) == 0 {
				continue
			}
			// The series' span, where its chunk list would be decoded: most of a merged block's ended long before.
			verdict := window.verdict(spans.of(index))
			if verdict == spanOutside {
				continue
			}
			// A hash comparison, where the rest decodes the series.
			if len(coldShard) > 0 && !inQueryShard(block.shardHash(table, int(index)), coldShard) {
				continue
			}
			if series == nil {
				series = new(coldSeries)
			}
			*series = block.seriesIn(table, int(index))
			if !spans.hasData(verdict, index, series, start, end) {
				continue
			}
			matched := true
			if !labelsChecked {
				// Each matcher reads the series' label, rather than a list of the series with it: one for each label of
				// a matcher that accepts the empty value, in each block, kept 4 bytes of heap for each series with the
				// label, to save a lookup in labels the select decodes anyway.
				for m := range coldLabels {
					matcher := &coldLabels[m]
					countLabelValueRead()
					value, _ := series.lookupBytes(matcher.name)
					if matcher.kind != kindRegex && matcher.kind != kindNotRegex {
						if !matcher.matchesBytes(value) {
							matched = false
							break
						}
						continue
					}
					result, ok := remembered[m][string(value)]
					if !ok {
						if countersEnabled {
							regexEvaluations.Add(1)
						}
						text := string(value)
						result = matcher.matchesValue(text)
						if remembered[m] == nil {
							remembered[m] = map[string]bool{}
						}
						if len(remembered[m]) < rememberedValues {
							remembered[m][text] = result
						}
					}
					if !result {
						matched = false
						break
					}
				}
			}
			if !matched {
				continue
			}
			candidate := into.candidate(series.labelsInto(&labelBuf))
			hash := block.labelsHash(table, int(index))
			it := series.chunkIter()
			if verdict != spanUnknown {
				for chunk, more := it.next(); more; chunk, more = it.next() {
					if chunk.MinTime <= end && chunk.MaxTime >= start && kept.keepsSeries(chunk, shard, hash) {
						candidate.chunks = append(candidate.chunks, chunk)
					}
				}
				continue
			}
			// Every chunk is decoded, which tells the span of a series that had none: in a loop of its own, as keeping
			// the bounds in the loop of the series that have one cost it a few percent.
			minTime, maxTime := int64(math.MaxInt64), int64(math.MinInt64)
			for chunk, more := it.next(); more; chunk, more = it.next() {
				minTime, maxTime = min(minTime, chunk.MinTime), max(maxTime, chunk.MaxTime)
				if chunk.MinTime <= end && chunk.MaxTime >= start && kept.keepsSeries(chunk, shard, hash) {
					candidate.chunks = append(candidate.chunks, chunk)
				}
			}
			spans.keep(index, minTime, maxTime)
		}
	}
	countColdCandidates(cold.metricStripe, hits, misses)
}

// queryRawChunks appends to out the series' chunks in [start, end], as queryChunks returns them.
// Their data may point into the chunk files or the series' open chunks: callers copy it before
// releasing the shard's lock.
//
// Reuse the caller's candidates buffer to avoid a heap allocation per series.
func queryRawChunks(series *Series, stored, coldChunks []ChunkMeta, disk *chunks.DiskMapper, start, end int64, out []chunks.Chunk, buffer *[]chunks.Candidate) []chunks.Chunk {
	overlaps := func(minTime, maxTime int64) bool { return minTime <= end && maxTime >= start }
	var (
		candidates    = (*buffer)[:0]
		inOrder, ooo  int
		anyOutOfOrder bool
	)
	defer func() {
		clear(candidates)
		*buffer = candidates[:0]
	}()
	add := func(chunk chunks.Chunk, outOfOrder bool) {
		counter := &inOrder
		if outOfOrder {
			counter = &ooo
		}
		*counter++
		if overlaps(chunk.MinTime, chunk.MaxTime) {
			candidates = append(candidates, chunks.Candidate{Chunk: chunk, OutOfOrder: outOfOrder, Index: *counter})
			if outOfOrder {
				anyOutOfOrder = true
			}
		}
	}
	// A series' cold chunks come first: they are older than what it has in memory, like a block's
	// before the head's. A chunk's data stays where it is, in the chunk files or the series, until
	// a merge needs it.
	for _, list := range [2][]ChunkMeta{coldChunks, stored} {
		for index := range list {
			meta := &list[index]
			chunk := chunks.Chunk{MinTime: meta.MinTime, MaxTime: meta.MaxTime, Encoding: int32(meta.Encoding)}
			if overlaps(meta.MinTime, meta.MaxTime) {
				chunk.Data = disk.Read(meta.Ref, meta.Len)
				chunk.DiskBacked = true
			}
			add(chunk, meta.OutOfOrder)
		}
	}
	if series != nil {
		if fh := series.floatHead; fh != nil {
			add(chunks.Chunk{MinTime: fh.minTime, MaxTime: fh.lastTimestamp(), Encoding: int32(xorEncoding), Data: fh.appender.Bytes()}, false)
		}
		if hh := series.histogram(); hh != nil && overlaps(hh.FirstTimestamp(), hh.Last().Timestamp) {
			encoded := hh.Encoded()
			add(chunks.Chunk{MinTime: hh.FirstTimestamp(), MaxTime: hh.Last().Timestamp, Encoding: encoded.Encoding, Data: encoded.Data}, false)
		}
		// The open out-of-order chunk shares one position, like Prometheus's OOO head chunk.
		ooo++
		if samples := series.ooo(); len(samples) > 0 && series.oooFloatsOnly() {
			// Encoded only if it overlaps no other chunk: merged with one, it is read as it is.
			if first, last := samples[0].T, samples[len(samples)-1].T; overlaps(first, last) {
				candidates = append(candidates, chunks.Candidate{Chunk: chunks.Chunk{MinTime: first, MaxTime: last, Encoding: int32(xorEncoding)}, OutOfOrder: true, Index: ooo, Floats: samples})
				anyOutOfOrder = true
			}
		} else if len(series.ooo()) > 0 {
			head, err := chunks.EncodeOutOfOrder(series.ooo())
			if err == nil {
				for _, chunk := range head {
					if overlaps(chunk.MinTime, chunk.MaxTime) {
						candidates = append(candidates, chunks.Candidate{Chunk: chunk, OutOfOrder: true, Index: ooo})
						anyOutOfOrder = true
					}
				}
			}
		}
	}
	if anyOutOfOrder {
		merged, err := chunks.MergeOverlapping(candidates)
		if err != nil {
			return out
		}
		return append(out, merged...)
	}
	slices.SortStableFunc(candidates, func(x, y chunks.Candidate) int { return cmp.Compare(x.Chunk.MinTime, y.Chunk.MinTime) })
	for index := range candidates {
		out = append(out, candidates[index].Chunk)
	}
	return out
}

// headView is the emulated Go head of a tenant, which is all that the Go ingester's head-only APIs
// see.
type headView struct {
	headMin, minTime, maxTime int64
	// Where the head was last truncated: no in-order sample goes before it.
	truncatedTo int64
	blocks      []emulatedBlock
	rangeMs     int64
}

// labelWindow is which series a label lookup over [start, end] sees: like Prometheus's head index, every head series
// once the range overlaps the head, and, like the TSDB's blocks overlapping the range, every series with data in the
// range widened to block range boundaries.
type labelWindow struct {
	head             bool
	rangeStart, rEnd int64
	// The range widened to block range boundaries, which a series' data overlaps for the window to see it.
	dataStart, dataEnd int64
	// The blocks of the series the engine evicted idle that the TSDB's head still has, which a window overlapping the
	// head sees whatever their data's times.
	headIdle []emulatedBlock
	// The range the data of every series the window sees overlaps, but the head's.
	scanStart, scanEnd int64
	// Before it, the head's series' data is the TSDB's blocks', which the window sees them by: after, the TSDB's head
	// has it, which only the series that left the head aren't in.
	headMin int64
	// The ranges of the out-of-order blocks in the data range, which hold the head series' out-of-order chunks there.
	outOfOrder [][2]int64
}

// The head's index is included when the range overlaps its in-order bounds, even for out-of-order queries.
func (h headView) labelWindow(start, end int64) labelWindow {
	w := labelWindow{head: h.minTime != math.MaxInt64 && end >= h.minTime && start <= h.maxTime, rangeStart: start, rEnd: end, headMin: max(h.headMin, h.minTime)}
	w.dataStart, w.dataEnd = rangeStart(start, h.rangeMs), satSub(rangeEnd(end, h.rangeMs), 1)
	w.scanStart, w.scanEnd = w.dataStart, w.dataEnd
	w.outOfOrder = outOfOrderRanges(h.blocks, w.dataStart, w.dataEnd)
	if w.head {
		for _, block := range h.blocks {
			// Prometheus's head still holds the series the engine evicted for being idle, and its index has them whatever
			// the range.
			if block.idleEvicted && block.maxTime > h.headMin {
				w.headIdle = append(w.headIdle, block)
				w.scanStart, w.scanEnd = min(w.scanStart, block.minTime), max(w.scanEnd, block.maxTime)
			}
		}
	}
	return w
}

// outOfOrderRanges is the ranges of the out-of-order blocks overlapping [start, end], within it.
func outOfOrderRanges(blocks []emulatedBlock, start, end int64) [][2]int64 {
	var ranges [][2]int64
	for _, block := range blocks {
		if block.outOfOrder && block.minTime <= end && block.maxTime > start {
			ranges = append(ranges, [2]int64{max(block.minTime, start), min(block.maxTime-1, end)})
		}
	}
	return ranges
}

// scans reports whether the window sees series by their data, which an empty data range has none of.
func (w labelWindow) scans() bool {
	return w.dataStart <= w.dataEnd
}

// dataRange is what the data of every series the window sees overlaps, but the head's.
func (w labelWindow) dataRange() (start, end int64) {
	return w.scanStart, w.scanEnd
}

// seesCold reports whether the window sees the cold series with hash.
func (w labelWindow) seesCold(series *coldSeries, hash uint64) bool {
	return w.scans() && series.hasData(w.dataStart, w.dataEnd) || len(w.headIdle) > 0 && inBlocks(w.headIdle, hash)
}

// seesColdInRange is seesCold of a series with data in the data range.
func (w labelWindow) seesColdInRange(series *coldSeries, hash uint64) bool {
	return len(w.headIdle) == 0 || w.seesCold(series, hash)
}

func inBlocks(blocks []emulatedBlock, hash uint64) bool {
	for i := range blocks {
		if blocks[i].holds(hash) {
			return true
		}
	}
	return false
}

// coldMatching calls visit for the cold series matching matchers the window sees, of those useful says would add to
// the result: whether the window sees a series is a search in the hashes of every block, where most series of a
// lookup add nothing, having the names or the value of one before them.
func (w labelWindow) coldMatching(cold coldView, tenantID string, matchers []compiledMatcher, useful func(*coldSeries) bool, visit func(*coldSeries)) {
	if !w.scans() && len(w.headIdle) == 0 {
		return
	}
	start, end := w.dataRange()
	cold.matchingIndexed(tenantID, matchers, start, end, func(table *coldTenantIndex, index int, series *coldSeries) {
		if useful(series) && w.seesColdInRange(series, series.block.labelsHash(table, index)) {
			visit(series)
		}
	})
}

// Unfiltered names need one included series per name, rather than every series' labels.
func (w labelWindow) coldLabelNames(cold coldView, tenantID string, names map[string]struct{}) {
	if !w.scans() && len(w.headIdle) == 0 {
		return
	}
	start, end := w.dataRange()
	for _, block := range cold {
		if !block.overlaps(tenantID, start, end) {
			continue
		}
		table := block.tenant(tenantID)
		budget := 128
	namesLoop:
		for local, name := range block.names {
			if _, seen := names[name]; seen {
				continue
			}
			low, high := block.nameRange(table, uint32(local))
			found := false
			for at := low; at < high && !found; at++ {
				_, _, offset := block.entry(table, at)
				list := block.postingData(table, offset)
				for len(list) > 0 {
					index := int(binary.LittleEndian.Uint32(list))
					list = list[4:]
					if budget == 0 {
						break namesLoop
					}
					series := block.seriesIn(table, index)
					if w.seesCold(&series, block.labelsHash(table, index)) {
						names[name] = struct{}{}
						found = true
						break
					}
					budget--
				}
			}
		}
		if budget == 0 {
			// A narrow window can reject every series of several names. Scan once
			// after bounded probes instead of revisiting those series for each name.
			w.coldMatching(coldView{block}, tenantID, nil, func(series *coldSeries) bool { return true }, func(series *coldSeries) {
				series.rangeNameIDs(func(id uint64) { names[block.names[id]] = struct{}{} })
			})
		}
	}
}

// coldLabelValues adds to values those of the label that the cold series the window sees and the matchers select have.
// A block's index of the label's values says which series have each value, and one of them that the window and the
// matchers accept says the value is there, rather than every series of the block being visited. A block whose label has
// too many values, or whose series checked that aren't accepted outnumber the budget, has its series visited instead.
func (w labelWindow) coldLabelValues(cold coldView, tenantID, name string, matchers []compiledMatcher, values map[string]struct{}, limit valueLimit) {
	w.coldLabelValuesInto(cold, tenantID, name, matchers, values, limit, nil)
}

// coldLabelValuesInto is coldLabelValues that adds the values a block's table has cached for the window to sorted
// instead, when it is set: the caller merges them in order, where adding them to values grew it for every lookup.
func (w labelWindow) coldLabelValuesInto(cold coldView, tenantID, name string, matchers []compiledMatcher, values map[string]struct{}, limit valueLimit, sorted *[][]string) {
	if !w.scans() && len(w.headIdle) == 0 {
		return
	}
	start, end := w.dataRange()
	verdicts := newRegexVerdicts(matchers)
	// Whether the window sees a series is the same whatever the label and matchers: the tables remember it.
	// The blocks are visited one after the other: the record of the last one's table spares a lookup per series.
	// Both made when a lookup first checks a series: most finish without, from postings of a value or skipped blocks.
	var key windowKey
	keyed := false
	var lastTable *coldTenantIndex
	var lastSeen *windowSeen
	recordOf := func(table *coldTenantIndex) *windowSeen {
		if table != lastTable {
			if !keyed {
				key, keyed = keyOfWindow(w), true
			}
			lastTable, lastSeen = table, table.windowSeenBy(key)
		}
		return lastSeen
	}
	seen := func(block *coldBlock, table *coldTenantIndex, index int, series *coldSeries) bool {
		check := func() bool { return w.seesCold(series, block.labelsHash(table, index)) }
		if record := recordOf(table); record != nil {
			return record.sees(index, check)
		}
		return check()
	}
	accept := func(block *coldBlock, table *coldTenantIndex, index int, series *coldSeries) bool {
		return seen(block, table, index, series) && matchesWithVerdicts(series, matchers, verdicts)
	}
	nameHash, byName := metricNameHash(matchers)
	var series coldSeries
	for _, block := range cold {
		if limit.reached(values) {
			return
		}
		if !block.overlaps(tenantID, start, end) {
			continue
		}
		table := block.tenant(tenantID)
		if byName && !block.mayHaveName(table, nameHash) {
			continue
		}
		blockMatchers, none := withoutAbsentLabels(block, matchers)
		if none {
			continue
		}
		check := accept
		if len(blockMatchers) != len(matchers) {
			blockVerdicts := newRegexVerdicts(blockMatchers)
			check = func(block *coldBlock, table *coldTenantIndex, index int, series *coldSeries) bool {
				return seen(block, table, index, series) && matchesWithVerdicts(series, blockMatchers, blockVerdicts)
			}
		}
		// Every series of a block inside the window's data range has samples in it, so without matchers its values are
		// all the label's in the block, like a TSDB block's index has them, without a series checked against the window:
		// a lookup of the metric names over a day checked every series of every block.
		if len(blockMatchers) == 0 && len(w.headIdle) == 0 && table.minTime >= w.dataStart && table.maxTime <= w.dataEnd {
			coldBlockValues(block, table, name, values, limit)
			continue
		}
		// A window asked again without matchers, like a label crawl's, of which the table's series it sees are few:
		// those only. Matchers' postings select fewer still.
		if _, has := block.localIDs[name]; !has && len(blockMatchers) == 0 {
			// None of the block's series has the label.
			continue
		} else if len(blockMatchers) == 0 {
			if record := recordOf(table); record != nil && record.uses.Load() >= 2 {
				cached := record.valuesOf(name, func() []string {
					into := map[string]struct{}{}
					if index := block.valueIndex(table, name); index == nil || !coldValuesByIndex(block, table, index, check, into, 0) {
						coldValuesByPostings(block, table, name, check, into, 0, nil)
					}
					return slices.Sorted(maps.Keys(into))
				})
				if sorted != nil {
					*sorted = append(*sorted, cached)
					continue
				}
				for _, value := range cached {
					if limit.reached(values) {
						return
					}
					values[value] = struct{}{}
				}
				continue
			}
		}
		if _, has := block.localIDs[name]; has && len(blockMatchers) == 0 {
			if record := recordOf(table); record != nil && record.uses.Load() >= 2 {
				few, isFew := record.complete(table.seriesCount, func(index int) bool {
					s := block.seriesIn(table, index)
					return w.seesCold(&s, block.labelsHash(table, index))
				})
				if isFew {
					local := block.localIDs[name]
					for _, at := range few {
						if limit.reached(values) {
							return
						}
						series = block.seriesIn(table, int(at))
						value, ok := series.lookupLocal(local)
						if !ok {
							continue
						}
						if _, dup := values[string(value)]; !dup && check(block, table, int(at), &series) {
							values[string(value)] = struct{}{}
						}
					}
					continue
				}
			}
		}
		if len(blockMatchers) == 1 && name != metricNameLabel {
			matcher := &blockMatchers[0]
			if matcherName, ok := matcher.labelName(); ok && matcherName == name && coldValuesFromMatchingPostings(block, table, name, check, values, limit, matcher, &series) {
				continue
			}
		}
		var candidates []uint32
		satisfied := -1
		haveCandidates := false
		if hasPostingsMatcher(blockMatchers) {
			candidates, satisfied = block.candidatesSatisfying(tenantID, blockMatchers)
			haveCandidates = true
		}
		// A selective request should not first build a value index across the whole block.
		var index *coldValueIndex
		if !haveCandidates || len(candidates) > 64 && len(candidates) >= table.seriesCount/8 {
			index = block.valueIndex(table, name)
		}
		if index != nil && haveCandidates {
			// A value's series that the matchers don't select are each checked, which is most of them for a matcher of
			// a few metrics: their postings are fewer than the series the index would check, the most it checks.
			if len(candidates) > coldValueIndexBudget(index) && coldValuesByIndex(block, table, index, check, values, limit) {
				continue
			}
		} else if index != nil && coldValuesByIndex(block, table, index, check, values, limit) {
			continue
		}
		if len(blockMatchers) == 0 {
			// Without matchers, a series of each of the label's postings: the label has too many values for an index,
			// or the index's series the window doesn't see outnumbered its budget, where the block's every series would
			// otherwise be decoded, which a window over past blocks made most lookups of a label crawl do.
			coldValuesByPostings(block, table, name, check, values, limit, nil)
			continue
		}
		if !haveCandidates {
			candidates, satisfied = block.candidatesSatisfying(tenantID, blockMatchers)
		}
		if satisfied >= 0 {
			// The candidates' names are the regex's: the other matchers are left to check.
			rest := slices.Delete(slices.Clone(blockMatchers), satisfied, satisfied+1)
			restVerdicts := newRegexVerdicts(rest)
			check = func(block *coldBlock, table *coldTenantIndex, index int, series *coldSeries) bool {
				return seen(block, table, index, series) && matchesWithVerdicts(series, rest, restVerdicts)
			}
		}
		local, ok := block.localIDs[name]
		if !ok {
			continue
		}
		for _, at := range candidates {
			if limit.reached(values) {
				return
			}
			series = block.seriesIn(table, int(at))
			value, ok := series.lookupLocal(local)
			if !ok {
				continue
			}
			if _, seen := values[string(value)]; seen {
				continue
			}
			if check(block, table, int(at), &series) {
				values[string(value)] = struct{}{}
			}
		}
	}
}

// withoutAbsentLabels drops the matchers of labels none of the block's series have, which read them as empty: each
// accepts every series of the block or none, which none reports, rather than being checked against each of them.
func withoutAbsentLabels(block *coldBlock, matchers []compiledMatcher) (kept []compiledMatcher, none bool) {
	absent := func(matcher *compiledMatcher) bool {
		name, ok := matcher.labelName()
		if !ok {
			return false
		}
		_, has := block.localIDs[name]
		return !has
	}
	dropped := false
	for index := range matchers {
		if absent(&matchers[index]) {
			if !matchers[index].matchesValue("") {
				return nil, true
			}
			dropped = true
		}
	}
	if !dropped {
		return matchers, false
	}
	for index := range matchers {
		if !absent(&matchers[index]) {
			kept = append(kept, matchers[index])
		}
	}
	return kept, false
}

// coldBlockValues adds every value of the label in the tenant's table of the block: the metric names from the block's
// list of them, the others from its index of the label's values, or from a series of each of the label's postings,
// which are by the value's 64-bit hash.
func coldBlockValues(block *coldBlock, table *coldTenantIndex, name string, values map[string]struct{}, limit valueLimit) {
	if name == metricNameLabel {
		for _, metric := range block.metricNamesOf(table) {
			if limit.reached(values) {
				return
			}
			values[metric.name] = struct{}{}
		}
		return
	}
	if index := block.valueIndex(table, name); index != nil {
		for _, value := range index.values {
			if limit.reached(values) {
				return
			}
			values[value] = struct{}{}
		}
		return
	}
	local, ok := block.localIDs[name]
	if !ok {
		return
	}
	low, _ := block.nameRange(table, local)
	var list []uint32
	for at := low; at < table.postingsCount && !limit.reached(values); at++ {
		entryName, _, offset := block.entry(table, at)
		if entryName != local {
			break
		}
		if list = block.list(table, offset, list[:0]); len(list) == 0 {
			continue
		}
		series := block.seriesIn(table, int(list[0]))
		if value, ok := series.lookupLocal(local); ok {
			if _, seen := values[string(value)]; !seen {
				values[string(value)] = struct{}{}
			}
		}
	}
}

// coldValuesByPostings adds the values of the label that a series accept accepts has, from each of the block's postings
// of the label: they are by the value's 64-bit hash, so one series of each that accept accepts has its value.
func coldValuesByPostings(block *coldBlock, table *coldTenantIndex, name string, accept func(*coldBlock, *coldTenantIndex, int, *coldSeries) bool, values map[string]struct{}, limit valueLimit, matcher *compiledMatcher) {
	local, ok := block.localIDs[name]
	if !ok {
		return
	}
	low, _ := block.nameRange(table, local)
	var series coldSeries
	for at := low; at < table.postingsCount && !limit.reached(values); at++ {
		entryName, _, offset := block.entry(table, at)
		if entryName != local {
			break
		}
		list := block.postingData(table, offset)
		if len(list) == 0 {
			continue
		}
		// Every series of a posting has its value: one the lookup has, of the head or another block, needs no series
		// of the posting checked against the window, which most values of a label of many are.
		series = block.seriesIn(table, int(binary.LittleEndian.Uint32(list)))
		value, ok := series.lookupLocal(local)
		if !ok || matcher != nil && !matcher.matchesBytes(value) {
			continue
		}
		if _, seen := values[string(value)]; seen {
			continue
		}
		for len(list) > 0 {
			index := binary.LittleEndian.Uint32(list)
			list = list[4:]
			series = block.seriesIn(table, int(index))
			if accept(block, table, int(index), &series) {
				values[string(value)] = struct{}{}
				break
			}
		}
	}
}

func coldValuesFromMatchingPostings(block *coldBlock, table *coldTenantIndex, name string, accept func(*coldBlock, *coldTenantIndex, int, *coldSeries) bool, values map[string]struct{}, limit valueLimit, matcher *compiledMatcher, series *coldSeries) bool {
	var accepted []string
	switch matcher.kind {
	case kindEqual:
		if matcher.value == "" {
			return false
		}
		accepted = []string{matcher.value}
	case kindRegex:
		var finite bool
		accepted, finite = matcher.re.acceptedValues()
		if !finite || matcher.re.isMatch("") {
			// Test values before decoding their series or filling a per-series regex memo.
			coldValuesByPostings(block, table, name, accept, values, limit, matcher)
			return true
		}
	default:
		return false
	}
	local, ok := block.localIDs[name]
	if !ok {
		return true
	}
	if matcher.kind == kindRegex {
		low, high := block.nameRange(table, local)
		// Seeking a wide set can visit more index entries than enumerating a small dictionary.
		if len(accepted) > 1 && len(accepted)*bits.Len(uint(high-low)) >= high-low {
			return false
		}
	}
	// A finite returned-label predicate needs no value index or copied candidate list.
	for _, wanted := range accepted {
		if limit.reached(values) {
			break
		}
		if _, seen := values[wanted]; seen {
			continue
		}
		offset, count := block.postingRef(table, name, wanted)
		if count == 0 {
			continue
		}
		for list := block.postingData(table, offset); len(list) > 0; list = list[4:] {
			index := int(binary.LittleEndian.Uint32(list))
			*series = block.seriesIn(table, index)
			value, ok := series.lookupLocal(local)
			// A hash bucket may also contain other values; only the requested value is a witness.
			if ok && string(value) == wanted && accept(block, table, index, series) {
				values[wanted] = struct{}{}
				break
			}
		}
	}
	return true
}

// coldValueIndexBudget is how many of the index's series that aren't accepted coldValuesByIndex checks.
func coldValueIndexBudget(index *coldValueIndex) int {
	return 64 + 4*len(index.values)
}

// coldValuesByIndex adds the values of the index that one of their series accept accepts, and reports false when the
// series it checked that weren't accepted outnumber the budget, when visiting the block's selected series costs less.
func coldValuesByIndex(block *coldBlock, table *coldTenantIndex, index *coldValueIndex, accept func(*coldBlock, *coldTenantIndex, int, *coldSeries) bool, values map[string]struct{}, limit valueLimit) bool {
	budget := coldValueIndexBudget(index)
	var series coldSeries
	for position, value := range index.values {
		if limit.reached(values) {
			return true
		}
		if _, seen := values[value]; seen {
			continue
		}
		for list := block.postingData(table, index.lists[position]); len(list) > 0; list = list[4:] {
			at := binary.LittleEndian.Uint32(list)
			series = block.seriesIn(table, int(at))
			if accept(block, table, int(at), &series) {
				values[value] = struct{}{}
				break
			}
			if budget--; budget < 0 {
				return false
			}
		}
	}
	return true
}

// seesInHead reports whether the window sees the series by the head alone, which takes no lookup in its blocks.
func (w labelWindow) seesInHead(entry *seriesEntry) bool {
	return w.head && !entry.series.headEvicted
}

// cheaplySees reports whether the window decides on the series without looking its data up: a lookup checks a series'
// labels first otherwise, which costs less than walking its chunks.
func (w labelWindow) cheaplySees(entry *seriesEntry) bool {
	return !w.scans() && len(w.headIdle) == 0 || w.seesInHead(entry)
}

func (w labelWindow) includes(entry *seriesEntry) bool {
	if w.seesInHead(entry) {
		return true
	}
	if w.scans() {
		if entry.series.headEvicted {
			// Evicted series are in their own compacted block.
			if entry.series.hasDataIn(w.dataStart, w.dataEnd) {
				return true
			}
		} else if entry.series.inTSDBBlocks(w.dataStart, min(w.dataEnd, satSub(w.headMin, 1)), w.outOfOrder) {
			return true
		}
	}
	return len(w.headIdle) > 0 && inBlocks(w.headIdle, entry.hash)
}

func (w labelWindow) includesAny(entries []seriesEntry) bool {
	for index := range entries {
		if w.includes(&entries[index]) {
			return true
		}
	}
	return false
}

func (s *Store) headView() headView {
	home := s.shards[0]
	home.RLock()
	defer home.RUnlock()
	t := home.tenant.Load()
	return headView{headMin: t.headMin, minTime: t.minTime, maxTime: t.maxTime, truncatedTo: t.truncatedTo, blocks: t.blocks, rangeMs: s.blockRangeMs}
}

const (
	// maxSerialSeries is about how many series of a metric a lookup visits one shard after the other: up to there, waking
	// a goroutine per shard takes longer than it saves, and several times the CPU time.
	maxSerialSeries = 512
	// maxSerialSeriesWithCold is maxSerialSeries of the lookups that read cold blocks too, where a metric has more series
	// than in memory, each slower to look up.
	maxSerialSeriesWithCold = 32
	// maxSerialTime is how long such a lookup may take over all shards: as soon as those done say that it takes longer,
	// the shards left get a goroutine each. The estimate of its series is from one shard, and doesn't have the cold
	// blocks', which most of a lookup of past hours is.
	maxSerialTime = 40 * time.Microsecond
)

// perShardOfMatchers runs the query with a goroutine per shard, starting with the shards one after the other when the matchers select
// a metric of few series.
func (s *Store) perShardOfMatchers(window labelWindow, matchers []compiledMatcher, query func(shard int, t *tenant, read *shardRead)) {
	budget := time.Duration(0)
	for index := range matchers {
		if matcher := &matchers[index]; matcher.kind == kindEqual && matcher.name == metricNameLabel {
			// A metric's series are spread over the shards by their labels' hash: one shard tells about how many it has.
			series, cold := s.shards[0].seriesOfName(matcher.value, window)
			limit := maxSerialSeries
			if cold {
				limit = maxSerialSeriesWithCold
			}
			if series*len(s.shards) <= limit {
				budget = maxSerialTime
			}
			break
		}
	}
	s.perShardWithColdWithin(budget, query)
}

// seriesOfName returns how many series in memory the shard has of the metric, and whether the window reads its cold blocks.
func (s *shardState) seriesOfName(name string, window labelWindow) (series int, cold bool) {
	s.RLock()
	defer s.RUnlock()
	cold = window.scans() && s.cold.overlaps(window.dataStart, window.dataEnd)
	t := s.tenant.Load()
	if t == nil {
		return 0, cold
	}
	id, ok := t.series.names[name]
	if !ok {
		return 0, cold
	}
	return len(t.series.groups[id].entries), cold
}

// perShardWithColdWithin runs the query on the shards one after the other while all of them would take no longer than
// the budget, then on those left with a goroutine each. Each query is given its shard's index and writes only to its own results.
func (s *Store) perShardWithColdWithin(budget time.Duration, query func(shard int, t *tenant, read *shardRead)) {
	timer := startReadTimer(phaseLabels)
	run := func(index int, shard *shardState) {
		shard.RLock()
		t := shard.tenant.Load()
		if t == nil {
			shard.RUnlock()
			return
		}
		// The cold blocks as of the series the head part reads, which the cold part reads with the shard unlocked:
		// a scan of cold blocks held the lock for up to a second, which pushes to the shard, and the reads after
		// them, waited for.
		read := shardRead{shard: shard, t: t, locked: true, removals: t.series.removals, moved: t.series.entriesMoved, cold: shard.cold.snapshot(), timer: timer, heldAt: timer.held()}
		defer read.endCold()
		defer read.headDone()
		query(index, t, &read)
	}
	next := 0
	if budget > 0 {
		started := time.Now()
		for next < len(s.shards) {
			run(next, s.shards[next])
			next++
			// Using up the budget first would add it to the lookups that need the goroutines.
			if time.Since(started) > budget/time.Duration(len(s.shards))*time.Duration(next) {
				break
			}
		}
	}
	var wg sync.WaitGroup
	for index := next; index < len(s.shards); index++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			run(index, s.shards[index])
		}()
	}
	wg.Wait()
}

// shardRead is a read of a shard whose head part holds the shard's lock, until headDone, but for the moments pause
// lets the pushes waiting on it through.
type shardRead struct {
	shard *shardState
	t     *tenant
	// The read's lock holds are timed for a sample of the reads: each from heldAt.
	timer  readTimer
	heldAt time.Time
	locked bool
	// The cold blocks the cold part reads: those as of the head part's last start.
	cold coldView
	// The shard's series removals and moves as of the head part's start, which a pause that sees them change starts
	// again.
	removals, moved uint64
	visits          int
	restarts        int
	started         bool
	stale           bool
}

const (
	// pauseEvery is how many series the head part of a read visits between letting the pushes waiting on the shard
	// through, a power of two: a walk of every series of a shard held its lock for up to a second, which pushes, and
	// every read after them, waited for.
	pauseEvery = 128
	// maxReadRestarts is how many times series removed during its pauses start a read's head part again, before it
	// pauses no more: removals as frequent as its pauses don't keep it from finishing.
	maxReadRestarts = 3
)

// again reports whether the head part has to run, first or again: a pause saw series removed, which moved the series
// it had yet to visit. The values it found stay: a series' values are its own whether or not it was removed since.
// The cold snapshot is taken again too, as the removed series may have left for a new cold block.
func (r *shardRead) again() bool {
	if !r.started {
		r.started = true
		return true
	}
	if !r.stale {
		return false
	}
	r.stale = false
	r.restarts++
	if countersEnabled {
		readRestarts.Add(1)
	}
	r.removals, r.moved = r.t.series.removals, r.t.series.entriesMoved
	r.shard.cold.endSnapshot()
	r.cold = r.shard.cold.snapshot()
	return true
}

// pause lets the pushes waiting on the shard through every pauseEvery calls, and reports whether the head part can
// carry on: false when series were removed meanwhile, which the head part stops for, to start again.
func (r *shardRead) pause() bool {
	// Small enough to be inlined into the visits of every series.
	r.visits++
	if r.visits&(pauseEvery-1) != 0 && !r.stale {
		return true
	}
	return r.pauseNow()
}

// pauseNow is pause, every pauseEvery calls or once the read is stale.
func (r *shardRead) pauseNow() bool {
	if r.stale {
		return false
	}
	if r.restarts >= maxReadRestarts || !r.locked {
		return true
	}
	// A writer waiting on the shard holds the read here until it is done.
	r.timer.release(r.heldAt)
	r.shard.RUnlock()
	r.shard.RLock()
	r.heldAt = r.timer.held()
	if countersEnabled {
		readPauses.Add(1)
	}
	if r.t.series.removals != r.removals || r.t.series.entriesMoved != r.moved {
		r.stale = true
		return false
	}
	return true
}

// headDone releases the shard's lock: what follows only reads the snapshot of the cold blocks.
func (r *shardRead) headDone() {
	r.stale = false
	if r.locked {
		r.locked = false
		r.timer.release(r.heldAt)
		r.shard.RUnlock()
	}
}

// endCold ends the read of the cold snapshot.
func (r *shardRead) endCold() {
	r.shard.cold.endSnapshot()
}

// LabelNames returns the label names of the matching series the label window of [start, end]
// sees, sorted.
func (s *Store) LabelNames(start, end int64, matchers []LabelMatcher) ([]string, error) {
	compiled, err := compileMatchers(matchers)
	if err != nil {
		return nil, err
	}
	view := s.headView()
	window := view.labelWindow(start, end)
	if len(compiled) > 0 {
		return s.labelNamesIn(window, compiled), nil
	}
	closed, window := s.closedLabels(view, window)
	names := []string{}
	switch {
	case window.head:
		names = s.headWindowNames(window)
	case window.scans() || len(window.headIdle) > 0:
		names = s.labelNamesIn(window, nil)
	}
	return s.rangeNames(view, closed, names), nil
}

// The serial shard walk can share one set of interned IDs. Resolve each
// distinct name once, even when every shard has the same labels.
func (s *Store) headWindowNames(window labelWindow) []string {
	key, changes := coldValuesKey{window: keyOfWindow(window)}, s.coldChanges()
	cold, cached := s.cachedColdValues(key, changes, 0)
	var seen []bool
	var missing map[string]struct{}
	if !cached {
		missing = make(map[string]struct{})
	}
	s.perShardWithColdWithin(math.MaxInt64, func(_ int, t *tenant, read *shardRead) {
		var filter entryFilter
		if t.series.headEvicted > 0 {
			sees := window
			filter = &sees
		}
		seen = t.series.headLabelNames(filter, seen)
		read.headDone()
		if !cached {
			window.coldLabelNames(read.cold, s.tenantID, missing)
		}
	})
	if !cached {
		cold = sortedNameKeys(missing)
		s.keepColdValues(key, changes, cold, 0, cold)
	}
	return mergeLabelNames(slices.Clone(s.sortedHeadNames(seen)), cold)
}

// sortedHeadNames are the names of a set of label name ids, sorted.
type sortedHeadNames struct {
	seen  []bool
	names []string
}

// sortedHeadNames is sortedLabelNames, sorting them only when they aren't the last lookup's: a tenant's names rarely
// change, and sorting them took most of a lookup. The result is shared and must not be changed.
func (s *Store) sortedHeadNames(seen []bool) []string {
	if last := s.headLabelNames.Load(); last != nil && slices.Equal(last.seen, seen) {
		return last.names
	}
	sorted := &sortedHeadNames{seen: seen, names: sortedLabelNames(seen)}
	s.headLabelNames.Store(sorted)
	return sorted.names
}

// Both head and cold block names are interned, so unlike label values
// they never need to be detached from a series buffer.
func sortedNameKeys(set map[string]struct{}) []string {
	names := make([]string, 0, len(set))
	for name := range set {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func sortedLabelNames(seen []bool) []string {
	count := 0
	for _, ok := range seen {
		if ok {
			count++
		}
	}
	names := make([]string, 0, count)
	table := labels.TakeSnapshot()
	for id, ok := range seen {
		if ok {
			names = append(names, table.Name(uint32(id)))
		}
	}
	slices.Sort(names)
	return names
}

// labelNamesIn scans windows that cannot be answered from head counts. The names are sorted.
func (s *Store) labelNamesIn(window labelWindow, compiled []compiledMatcher) []string {
	// By id over the shards, which mostly have the same names: a set of names for each took most of a small lookup.
	var (
		found     []uint64
		foundLock sync.Mutex
	)
	add := func(ids []uint64) {
		foundLock.Lock()
		defer foundLock.Unlock()
		if len(ids) > len(found) {
			found = append(found, make([]uint64, len(ids)-len(found))...)
		}
		for i, word := range ids {
			found[i] |= word
		}
	}
	addCold := func(names []string, has func(id int) bool) {
		var words [16]uint64
		ids := words[:0]
		for i, name := range names {
			if has(i) {
				// Blocks' names are interned when they are opened.
				ids = withLabelID(ids, labels.Intern(name))
			}
		}
		add(ids)
	}
	s.perShardOfMatchers(window, compiled, func(_ int, t *tenant, read *shardRead) {
		// Keep small lookups on the stack even when the IDs span several words.
		var words [16]uint64
		headIDs := words[:0]
		visit := func(entry *seriesEntry) bool {
			if !read.pause() {
				return false
			}
			if !window.cheaplySees(entry) {
				// A block lookup cannot add anything if all names are known.
				unseen := false
				entry.labels.RangeNameIDs(func(id uint32) bool {
					unseen = int(id/64) >= len(headIDs) || headIDs[id/64]&(1<<(id%64)) == 0
					return !unseen
				})
				if !unseen {
					return true
				}
			}
			if window.includes(entry) {
				forEachLabelID(entry.labels, func(id uint32) {
					// Inlined for every label of every series, unlike withLabelID.
					if word := int(id / 64); word < len(headIDs) {
						headIDs[word] |= 1 << (id % 64)
						return
					}
					headIDs = withLabelID(headIDs, id)
				})
			}
			return true
		}
		for read.again() {
			if len(compiled) == 0 {
				t.series.forEachWhile(visit)
			} else {
				t.series.matchingPaused(compiled, read, visit)
			}
		}
		read.headDone()
		add(headIDs)
		cold := read.cold
		if len(compiled) == 0 {
			names := make(map[string]struct{}, len(headIDs))
			for i, word := range headIDs {
				for ; word != 0; word &= word - 1 {
					names[labels.Name(uint32(i*64+bits.TrailingZeros64(word)))] = struct{}{}
				}
			}
			window.coldLabelNames(cold, s.tenantID, names)
			addCold(slices.Collect(maps.Keys(names)), func(int) bool { return true })
			return
		}
		// Names are collected by block-local id, without decoding the values or inserting every
		// series' names: a block's names are the same few for most of its series.
		var seen map[*coldBlock][]bool
		idsOf := func(block *coldBlock) []bool {
			ids, ok := seen[block]
			if !ok {
				if seen == nil {
					seen = map[*coldBlock][]bool{}
				}
				ids = make([]bool, len(block.names))
				seen[block] = ids
			}
			return ids
		}
		window.coldMatching(cold, s.tenantID, compiled, func(series *coldSeries) bool {
			ids, unseen := idsOf(series.block), false
			series.rangeNameIDs(func(id uint64) { unseen = unseen || !ids[id] })
			return unseen
		}, func(series *coldSeries) {
			ids := idsOf(series.block)
			series.rangeNameIDs(func(id uint64) { ids[id] = true })
		})
		for block, ids := range seen {
			addCold(block.names, func(id int) bool { return ids[id] })
		}
	})
	names := []string{}
	table := labels.TakeSnapshot()
	for i, word := range found {
		for ; word != 0; word &= word - 1 {
			names = append(names, table.Name(uint32(i*64+bits.TrailingZeros64(word))))
		}
	}
	slices.Sort(names)
	return names
}

// withLabelID adds the label name id to a set of them, a bit for each.
func withLabelID(ids []uint64, id uint32) []uint64 {
	if word := int(id / 64); word >= len(ids) {
		ids = append(ids, make([]uint64, word+1-len(ids))...)
	}
	ids[id/64] |= 1 << (id % 64)
	return ids
}

// labelValuesHook runs with the sets of values found in each shard, once the shards are unlocked, for tests.
var labelValuesHook func(sets []map[string]struct{})

// LabelValues returns the values of name of the matching series the label window of [start, end]
// sees, sorted.
func (s *Store) LabelValues(name string, start, end int64, matchers []LabelMatcher) ([]string, error) {
	return s.LabelValuesLimited(name, start, end, matchers, 0)
}

// valueLimit is a lookup's limit on how many values each shard finds, 0 for none.
type valueLimit int

func (l valueLimit) reached(values map[string]struct{}) bool {
	return l > 0 && len(values) >= int(l)
}

// limitedPauser is a read's pauser that also stops a lookup once it found as many values as the limit.
type limitedPauser struct {
	read   *shardRead
	values map[string]struct{}
	limit  valueLimit
}

func (p limitedPauser) pause() bool {
	return !p.limit.reached(p.values) && p.read.pause()
}

// LabelValuesLimited is LabelValues returning at least limit of the values when it has that many, sorted, as the
// TSDB's ingester does when the caller doesn't ask for the smallest: any limit of them, so each shard stops looking
// once it found that many, where a limited lookup of a label of many values found them all. 0 for no limit.
func (s *Store) LabelValuesLimited(name string, start, end int64, matchers []LabelMatcher, limit int) ([]string, error) {
	compiled, err := compileMatchers(matchers)
	if err != nil {
		return nil, err
	}
	view := s.headView()
	window := view.labelWindow(start, end)
	id, known := labels.Lookup(name)
	var closed [][]string
	if len(compiled) == 0 {
		var sets []*rangeLabels
		sets, window = s.closedLabels(view, window)
		if known {
			closed = s.rangeValues(view, sets, name, id, limit)
		}
		if !window.head && !window.scans() && len(window.headIdle) == 0 {
			return mergeAny(closed, limit), nil
		}
	}
	return mergeAny(append(s.labelValuesIn(window, name, id, known, compiled, limit), closed...), limit), nil
}

// labelValuesIn returns the values of label name, of id when known, of the matching series the window sees, in sorted
// lists, at least limit of them when positive and there are that many.
func (s *Store) labelValuesIn(window labelWindow, name string, id uint32, known bool, compiled []compiledMatcher, limit int) [][]string {
	perShard := make([]map[string]struct{}, len(s.shards))
	sortedPerShard := make([][][]string, len(s.shards))
	// Every shard's metric names of the groups with a series in the head, merged once for the lookups after, as the
	// TSDB's index has them: merging the shards' for each lookup took twenty times its lookup.
	var headNames []*headMetricNameGroups
	if len(compiled) == 0 && window.head && name == metricNameLabel {
		headNames = make([]*headMetricNameGroups, len(s.shards))
	}
	// The cold blocks' values of a lookup the head's caches answer, merged over the shards once for the lookups of the
	// same window after: merging every shard's blocks' lists took most of such a lookup.
	fast := len(compiled) == 0 && window.head && (known || name == metricNameLabel)
	var coldKey coldValuesKey
	var coldChanges []uint64
	var cachedCold []string
	coldCached := false
	if fast {
		coldKey, coldChanges = coldValuesKey{name: name, window: keyOfWindow(window)}, s.coldChanges()
		cachedCold, coldCached = s.cachedColdValues(coldKey, coldChanges, limit)
	}
	var coldPerShard [][][]string
	if fast && !coldCached {
		coldPerShard = make([][][]string, len(s.shards))
	}
	// Whether a shard's cold values are missing from coldPerShard, which then isn't kept.
	var coldPartial atomic.Bool
	shardCold := func(shard int, read *shardRead, enough bool) {
		if coldCached {
			return
		}
		if enough {
			coldPartial.Store(true)
			return
		}
		values := map[string]struct{}{}
		var lists [][]string
		window.coldLabelValuesInto(read.cold, s.tenantID, name, compiled, values, valueLimit(limit), &lists)
		if len(values) > 0 {
			lists = append(lists, sortedKeys(values))
		}
		coldPerShard[shard] = lists
	}
	s.perShardOfMatchers(window, compiled, func(shard int, t *tenant, read *shardRead) {
		if len(compiled) == 0 && window.head && name == metricNameLabel {
			groups := t.series.headMetricNameGroups()
			headNames[shard] = groups
			var lists [][]string
			if evicted := t.series.evictedOnlyNames(groups, &window); len(evicted) > 0 {
				lists = append(lists, evicted)
			}
			sortedPerShard[shard] = lists
			read.headDone()
			shardCold(shard, read, limit > 0 && len(groups.names) >= limit)
			return
		}
		if len(compiled) == 0 && known && window.head && name != metricNameLabel {
			if sorted, ok := t.series.headLabelValuesSorted(id, s.evictEpoch.Load()); ok {
				sortedPerShard[shard] = [][]string{sorted}
				read.headDone()
				shardCold(shard, read, limit > 0 && len(sorted) >= limit)
				return
			}
			// The lookup of the shard below finds its cold values itself.
			coldPartial.Store(true)
		}
		size := 0
		if len(compiled) == 0 && known && int(id) < len(t.series.postings) {
			// Without matchers the shard has about as many values as postings of the label, which growing the set
			// to would rehash it each time it doubles; a limited lookup has as many as its limit.
			size = len(t.series.postings[id])
			if limit > 0 {
				size = min(size, limit)
			}
		}
		values := make(map[string]struct{}, size)
		perShard[shard] = values
		limit := valueLimit(limit)
		for read.again() {
			if cached, ok := s.headLabelValues(t, name, id, known, compiled, window, limit, values); ok {
				for value := range cached {
					if limit.reached(values) {
						break
					}
					values[value] = struct{}{}
				}
			} else if known && !t.series.labelValuesByPostings(id, compiled, window.includes, limitedPauser{read, values, limit}, values) {
				// A series' value is most often the previous series' value, which is already in the set.
				previous := ""
				t.series.matchingPaused(compiled, read, func(entry *seriesEntry) bool {
					if limit.reached(values) || !read.pause() {
						return false
					}
					// The value first: when it is known, the series adds nothing whether the window sees it or not.
					if value, ok := labelValue(entry.labels, id); ok && value != previous {
						if _, seen := values[value]; !seen && window.includes(entry) {
							values[value] = struct{}{}
							previous = value
						}
					}
					return true
				})
			}
		}
		read.headDone()
		if !limit.reached(values) {
			window.coldLabelValues(read.cold, s.tenantID, name, compiled, values, limit)
		}
	})
	if labelValuesHook != nil {
		labelValuesHook(perShard)
	}
	merged := mergeSets(perShard)
	lists := [][]string{sortedKeys(merged)}
	var head []string
	if slices.ContainsFunc(headNames, func(groups *headMetricNameGroups) bool { return groups != nil }) {
		head = s.mergedHeadMetricNames(headNames)
		lists = append(lists, head)
	}
	if fast {
		if !coldCached {
			var all [][]string
			for _, shardLists := range coldPerShard {
				all = append(all, shardLists...)
			}
			cachedCold = mergeSorted(all, limit)
			if !coldPartial.Load() {
				s.keepColdValues(coldKey, coldChanges, cachedCold, limit, head)
			}
		}
		lists = append(lists, cachedCold)
	}
	for _, shardLists := range sortedPerShard {
		lists = append(lists, shardLists...)
	}
	return lists
}

// mergedHeadMetricNames are the shards' metric names of the groups with a series in the head, merged.
type mergedHeadMetricNames struct {
	shards []*headMetricNameGroups
	names  []string
}

// mergedHeadMetricNames returns the union of the shards' groups' names, merging them only when a shard's changed.
func (s *Store) mergedHeadMetricNames(shards []*headMetricNameGroups) []string {
	if found := s.headMetricNames.Load(); found != nil && slices.Equal(found.shards, shards) {
		return found.names
	}
	lists := make([][]string, 0, len(shards))
	for _, groups := range shards {
		if groups != nil {
			lists = append(lists, groups.names)
		}
	}
	merged := &mergedHeadMetricNames{shards: shards, names: mergeSorted(lists, 0)}
	s.headMetricNames.Store(merged)
	return merged.names
}

// headLabelValues uses cached values for unfiltered head windows. Metric names are special:
// the head has them by its name groups rather than cached, which a copy would only add to.
func (s *Store) headLabelValues(t *tenant, name string, id uint32, known bool, matchers []compiledMatcher, window labelWindow, limit valueLimit, values map[string]struct{}) (map[string]struct{}, bool) {
	if len(matchers) > 0 || !window.head {
		return nil, false
	}
	if name == metricNameLabel {
		b := t.series
		for groupID := range b.groups {
			if limit.reached(values) {
				break
			}
			entries := b.groups[groupID].entries
			if len(entries) == 0 {
				continue
			}
			// A group of only series that left the head has its name if the window sees one of them: the others have
			// it by a series the head's window sees.
			if b.headEvicted > 0 && groupID < len(b.groupEvicted) && len(entries) <= int(b.groupEvicted[groupID]) && !window.includesAny(entries) {
				continue
			}
			values[b.groupNames[groupID]] = struct{}{}
		}
		return nil, true
	}
	if !known {
		return map[string]struct{}{}, true
	}
	return t.series.headLabelValues(id, s.evictEpoch.Load())
}

// mergeSets returns the union of sets, reusing the largest.
func mergeSets(sets []map[string]struct{}) map[string]struct{} {
	largest := 0
	for index, set := range sets {
		if len(set) > len(sets[largest]) {
			largest = index
		}
	}
	merged := sets[largest]
	if merged == nil {
		return map[string]struct{}{}
	}
	for index, set := range sets {
		if index != largest {
			for value := range set {
				merged[value] = struct{}{}
			}
		}
	}
	return merged
}

// forEachLabelID calls visit with the name id of each of the stored labels.
func forEachLabelID(stored labels.Labels, visit func(id uint32)) {
	stored.RangeNameIDs(func(id uint32) bool { visit(id); return true })
}

// labelValue returns the value of the label with name id, and whether the labels have it.
func labelValue(stored labels.Labels, id uint32) (string, bool) {
	return stored.Lookup(id)
}

func sortedKeys[V any](set map[string]V) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, detach(key))
	}
	slices.Sort(keys)
	return keys
}

// detach copies a string that may share a series' label buffer, so results don't keep it alive.
func detach(s string) string {
	return string([]byte(s))
}

// NumSeries returns the tenant's series in memory.
func (s *Store) NumSeries() uint64 {
	var total uint64
	for _, shard := range s.shards {
		shard.RLock()
		if t := shard.tenant.Load(); t != nil {
			total += uint64(t.series.len)
		}
		shard.RUnlock()
	}
	return total
}

func compareMetadataKeys(a, b metadataKey) int {
	switch {
	case a.metricType != b.metricType:
		if a.metricType < b.metricType {
			return -1
		}
		return 1
	case a.help != b.help:
		if a.help < b.help {
			return -1
		}
		return 1
	case a.unit != b.unit:
		if a.unit < b.unit {
			return -1
		}
		return 1
	}
	return 0
}

// compareLabels orders labels like labels.Compare, pair by pair by name then value, reading
// the encoded ids: labels of one query mostly share their names, which then need no lookup.
func compareLabels(names labels.Snapshot, a, b labels.Labels) int {
	start, equal := labels.SharedPairs(a, b)
	if equal {
		return 0
	}
	x, y := string(a)[start:], string(b)[start:]
	for {
		switch {
		case len(x) == 0 && len(y) == 0:
			return 0
		case len(x) == 0:
			return -1
		case len(y) == 0:
			return 1
		}
		xName, yName := uint32(takeUvarintString(&x)), uint32(takeUvarintString(&y))
		if xName != yName {
			if c := cmpStrings(names.Name(xName), names.Name(yName)); c != 0 {
				return c
			}
		}
		xValue, yValue := labels.TakeValue(xName, &x), labels.TakeValue(yName, &y)
		if c := cmpStrings(xValue, yValue); c != 0 {
			return c
		}
	}
}

func cmpStrings(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// coldValuesKey is what the cold values of a lookup without matchers whose window has the head are by.
type coldValuesKey struct {
	name   string
	window windowKey
}

// coldValues are the cold values of a lookup, as of the shards' cold blocks' changes: all of them, or as many as the
// limit of the lookup that found them.
type coldValues struct {
	changes  []uint64
	values   []string
	complete bool
}

// maxColdValues is how many lookups' cold values the store keeps: windows move on with the ranges.
const maxColdValues = 256

// coldChanges returns the changes of the shards' cold blocks.
func (s *Store) coldChanges() []uint64 {
	changes := make([]uint64, len(s.shards))
	for i, shard := range s.shards {
		changes[i] = shard.cold.changes.Load()
	}
	return changes
}

// cachedColdValues returns the kept cold values of key, if the cold blocks didn't change since and they are as many as
// a lookup with limit needs.
func (s *Store) cachedColdValues(key coldValuesKey, changes []uint64, limit int) ([]string, bool) {
	byKey := s.coldValues.Load()
	if byKey == nil {
		return nil, false
	}
	found, ok := (*byKey)[key]
	if !ok || !slices.Equal(found.changes, changes) || !found.complete && (limit <= 0 || len(found.values) < limit) {
		return nil, false
	}
	return found.values, true
}

// keepColdValues keeps values as key's, copying them from the cold blocks, which merges and retention close: from head
// instead when it has them.
func (s *Store) keepColdValues(key coldValuesKey, changes []uint64, values []string, limit int, head []string) {
	for i, value := range values {
		values[i] = intern([][]string{head}, value)
	}
	s.coldValuesMu.Lock()
	defer s.coldValuesMu.Unlock()
	next := map[coldValuesKey]*coldValues{}
	if byKey := s.coldValues.Load(); byKey != nil && len(*byKey) < maxColdValues {
		for k, kept := range *byKey {
			if slices.Equal(kept.changes, changes) {
				next[k] = kept
			}
		}
	}
	next[key] = &coldValues{changes: changes, values: values, complete: limit <= 0 || len(values) < limit}
	s.coldValues.Store(&next)
}
