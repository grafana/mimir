// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"cmp"
	"hash/maphash"
	"math"
	"slices"
	"sync"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/storage"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/labels"
	"github.com/grafana/mimir/pkg/util/globalerror"
)

// FloatSink is told what happens to the series AppendFloats ingests, which are identified by their index in the
// slice it was given.
type FloatSink interface {
	DiscardedSamples(storage.DiscardedSampleStats)
	// Error reports a sample that wasn't ingested. It returns whether the error is soft: the ingestion goes on
	// after a soft error, and stops after another.
	Error(series int, err error, timestampMs int64) (soft bool)
	// Ingested reports a series that got a sample, with its labels, which are valid only during the call, and
	// only built if NeedsLabels says so.
	Ingested(series int, lbls promlabels.Labels, ref storage.SeriesRef)
	// NeedsLabels reports whether Ingested wants the labels of a series, which cost building.
	NeedsLabels() bool
}

// RefSink is a FloatSink that may know a series by its ref already: Ingested is then called, with the series' labels
// built, only for the series IngestedRef doesn't know.
type RefSink interface {
	IngestedRef(series int, ref storage.SeriesRef) bool
}

type floatSeries struct {
	index int
	hash  uint64
	// The series' metric name, and where its label pairs are in the pairs of the call.
	name             string
	pairsAt, pairsTo int32
	// Where the series' labels, encoded, are in the keys of the call, when keyTo isn't negative.
	keyAt, keyTo int32
}

// floatError is a sample that wasn't ingested, which the sink hears of once the shards are unlocked.
type floatError struct {
	series      int
	err         error
	timestampMs int64
}

// floatIngested is a series that got a sample.
type floatIngested struct {
	series int
	ref    storage.SeriesRef
}

// AppendFloats appends the float samples of the series at indices to the series the engine already has, and
// returns the indices, in order, of those it didn't handle, which the caller appends another way: series it doesn't have
// yet, and series with a staleness marker, whose type follows the series' last sample. Samples are appended and
// visible when it returns, and the series that got samples are marked ingested at ingestedAtMs. It takes each store shard's lock once, where an appender takes it for every sample
// twice. Series need floats and no histograms or exemplars, and the head needs to have its first sample.
// A request may have a series in more than one entry, which are appended in order: deferred are the indices of the
// series the caller appends another way, and an entry after a deferred or leftover one of its series is a leftover too.
func (e *Engine) AppendFloats(timeseries []mimirpb.PreallocTimeseries, indices, deferred []int, minTimestampMs, maxTimestampMs, ingestedAtMs int64, otlp bool, sink FloatSink) (leftover []int, ingested int, err error) {
	return e.appendFloats(adapterSource(timeseries), indices, deferred, minTimestampMs, maxTimestampMs, ingestedAtMs, otlp, sink)
}

// floatSource is the series appendFloats ingests, by their index.
type floatSource interface {
	// pairs appends the series' label pairs to into, and returns its metric name.
	pairs(index int, into [][2]string) ([][2]string, string)
	// metricName is the series' metric name, without its other labels.
	metricName(index int) string
	samples(index int) []mimirpb.Sample
}

// adapterSource is the series of a decoded request.
type adapterSource []mimirpb.PreallocTimeseries

func (s adapterSource) pairs(index int, into [][2]string) ([][2]string, string) {
	var name string
	for _, adapter := range s[index].Labels {
		into = append(into, [2]string{adapter.Name, adapter.Value})
		if adapter.Name == metricNameLabel {
			name = adapter.Value
		}
	}
	return into, name
}

func (s adapterSource) metricName(index int) string {
	for _, adapter := range s[index].Labels {
		if adapter.Name == metricNameLabel {
			return adapter.Value
		}
	}
	return ""
}

func (s adapterSource) samples(index int) []mimirpb.Sample { return s[index].Samples }

// preparedFloatSource hashes a series without expanding its labels into pairs, which the known-series path never
// reads, and compares it with an entry's labels.
type preparedFloatSource interface {
	// prepare returns the series' hash and metric name, or known false when the engine can't have the series.
	prepare(index int, hashBytes []byte) (hashInput []byte, name string, hash uint64, known bool)
	matches(index int, l labels.Labels) bool
}

// keySource encodes labels for a single byte comparison instead of resolving every name in EqPairs.
type keySource interface {
	// key appends the series' encoded labels to into, or reports false when the engine can't have the series.
	key(index int, into []byte) ([]byte, bool)
}

// preparedKey is the keyTo of a series that preparedFloatSource prepared, which it compares.
const preparedKey = -2

// sameLabels reports whether l are the labels of series.
func sameLabels(l labels.Labels, series *floatSeries, keys []byte, pairs [][2]string, source preparedFloatSource) bool {
	if series.keyTo == preparedKey {
		return source.matches(series.index, l)
	}
	if series.keyTo >= 0 {
		return string(l) == string(keys[series.keyAt:series.keyTo])
	}
	return l.EqPairs(pairs[series.pairsAt:series.pairsTo])
}

func (e *Engine) appendFloats(source floatSource, indices, deferred []int, minTimestampMs, maxTimestampMs, ingestedAtMs int64, otlp bool, sink FloatSink) (leftover []int, ingested int, err error) {
	buffers := floatBuffers.Get().(*floatScratch)
	defer floatBuffers.Put(buffers)
	return e.appendFloatsWithScratch(buffers, source, indices, deferred, minTimestampMs, maxTimestampMs, ingestedAtMs, otlp, sink)
}

func (e *Engine) appendFloatsWithScratch(buffers *floatScratch, source floatSource, indices, deferred []int, minTimestampMs, maxTimestampMs, ingestedAtMs int64, otlp bool, sink FloatSink) (leftover []int, ingested int, err error) {
	defer buffers.reset()
	minTime, maxTime, minValid := e.headTimes()
	if minTime == math.MaxInt64 {
		return indices, 0, nil
	}
	var (
		headMaxt     = maxTime
		minValidTime = appendableMinValidTime(maxTime, minValid, e.store.blockRangeMs)
		oooWindow    = e.oooWindow.Load()
		appender     = &engineAppender{e: e, headMaxt: headMaxt, minValidTime: minValidTime, oooWindow: oooWindow}
	)

	// Group the series by their store shard, which the labels' hash decides, before taking any lock.
	shards := len(e.store.shards)
	var (
		builder  promlabels.ScratchBuilder
		scratch  promlabels.Labels
		pairs    = buffers.pairs
		keys     = buffers.keys[:0]
		prepared = buffers.prepared[:0]
		counts   = slices.Grow(buffers.counts[:0], shards+1)[:shards+1]
	)
	clear(counts)
	pairs = pairs[:0]
	keyed, _ := source.(keySource)
	preparedSource, _ := source.(preparedFloatSource)
	hashBytes := buffers.hashBytes[:0]
	// The first entry of each series that isn't appended here, by the series' hash: its later entries aren't either. A
	// shard's entries are appended in the order of the request, and a series' entries are all in one shard.
	var after map[uint64]int
	// Hashing every deferred entry's labels, for the few requests with a series in more than one entry, made a record
	// with a histogram in every fourth series a fifth slower to append here (BenchmarkIngestRecordMixed). A series'
	// entries share its metric name: the labels are hashed only once an entry appended here has a deferred one's name.
	deferredNames := &buffers.deferredNames
	for _, index := range deferred {
		deferredNames.add(source.metricName(index))
	}
	afterDeferred := func() {
		deferredNames.reset()
		if after == nil {
			after = make(map[uint64]int, len(deferred))
		}
		for _, index := range deferred {
			buffers.labelPairs, _ = source.pairs(index, buffers.labelPairs[:0])
			var hash uint64
			if adapterHashMatches() {
				hash = labels.HashPairs(buffers.labelPairs)
			} else {
				hash = pairsLabels(&builder, buffers.labelPairs).Hash()
			}
			if at, ok := after[hash]; !ok || index < at {
				after[hash] = index
			}
		}
	}
	for _, index := range indices {
		if preparedSource != nil && adapterHashMatches() {
			var name string
			var hash uint64
			var ok bool
			hashBytes, name, hash, ok = preparedSource.prepare(index, hashBytes[:0])
			if ok {
				prepared = append(prepared, floatSeries{index: index, hash: hash, name: name, pairsAt: -1, pairsTo: -1, keyTo: preparedKey})
				counts[shardFor(hash, shards)+1]++
				continue
			}
		}
		at := len(pairs)
		var name string
		pairs, name = source.pairs(index, pairs)
		var hash uint64
		if adapterHashMatches() {
			// Without building the labels, which an appender does only to hash them.
			hash = labels.HashPairs(pairs[at:])
		} else {
			scratch = pairsLabels(&builder, pairs[at:])
			hash = scratch.Hash()
		}
		keyAt, keyTo := len(keys), -1
		if keyed != nil {
			var ok bool
			if keys, ok = keyed.key(index, keys); ok {
				keyTo = len(keys)
			} else {
				keys = keys[:keyAt]
			}
		}
		prepared = append(prepared, floatSeries{index: index, hash: hash, name: name, pairsAt: int32(at), pairsTo: int32(len(pairs)), keyAt: int32(keyAt), keyTo: int32(keyTo)})
		counts[shardFor(hash, shards)+1]++
	}
	for shard := range shards {
		counts[shard+1] += counts[shard]
	}
	ordered := slices.Grow(buffers.ordered[:0], len(prepared))[:len(prepared)]
	next := append(buffers.next[:0], counts[:shards]...)
	for position := range prepared {
		shard := shardFor(prepared[position].hash, shards)
		ordered[next[shard]] = int32(position)
		next[shard]++
	}

	var (
		inOrderMin, inOrderMax = int64(math.MaxInt64), int64(math.MinInt64)
		oooMin, oooMax         = int64(math.MaxInt64), int64(math.MinInt64)
		stop                   bool
		failures               = buffers.failures[:0]
		accepted               = buffers.accepted[:0]
		touched                = buffers.touched[:0]
	)
	// Appenders walk the shards from different ones, and one that finds a shard locked comes back to it after the
	// others: they would otherwise queue up on each shard in turn.
	pending := buffers.pending[:0]
	start := int(e.ingestStart.Add(1))
	for offset := range shards {
		if shardIndex := (start + offset) % shards; counts[shardIndex+1] > counts[shardIndex] {
			pending = append(pending, shardIndex)
		}
	}
	for pass := 0; pass < 2 && len(pending) > 0 && !stop; pass++ {
		busy := buffers.busy[:0]
		for _, shardIndex := range pending {
			if stop {
				break
			}
			positions := ordered[counts[shardIndex]:counts[shardIndex+1]]
			state := e.store.shards[shardIndex]
			if pass == 0 {
				if !state.TryLock() {
					busy = append(busy, shardIndex)
					continue
				}
			} else {
				state.Lock()
			}
			state.as(phasePush)
			t := e.tenant(shardIndex)
			if t == nil {
				state.Unlock()
				for _, position := range positions {
					leftover = append(leftover, prepared[position].index)
				}
				continue
			}
			var layout []refLocation
			if len(positions) >= 16 && t.series.len >= 4096 {
				if t.ingestLayouts == nil {
					t.ingestLayouts = &ingestLayoutCache{}
				}
				layout = t.ingestLayouts.get(prepared, positions, t.series.len)
			}
			// A request has a metric's series in the order they first came in, which is their order in the metric's
			// group, so a series is likely the entry after the last one of its metric: reading it is sequential, where
			// the location cache and the group's table are reads anywhere.
			// Only serialize lookups through a predictor when the first entries are physically adjacent.
			predict := false
			if layout == nil && len(positions) > 1 && prepared[positions[0]].name == prepared[positions[1]].name {
				first := t.series.locs.candidate(prepared[positions[0]].hash, t.series.groups)
				if first.entry != nil {
					entries := t.series.groups[first.group].entries
					predict = first.index+1 < len(entries) && entries[first.index+1].hash == prepared[positions[1]].hash
				}
			}
			var (
				nextName  string
				nextGroup uint32
				nextIndex = -1
			)
			for chunkAt := 0; chunkAt < len(positions) && !stop; chunkAt += lookupBatch {
				chunk := positions[chunkAt:min(chunkAt+lookupBatch, len(positions))]
				// The series' entries are found for the whole batch before any is checked and appended to: the cache
				// misses of the series overlap, where looking each up when its turn comes waits for them one by one.
				candidates := buffers.candidates[:0]
				if layout != nil {
					for k, position := range chunk {
						prep := prepared[position]
						location := layout[chunkAt+k]
						var candidate locationCandidate
						if int(location.group) < len(t.series.groups) && location.index >= 0 {
							entries := t.series.groups[location.group].entries
							if int(location.index) < len(entries) && entries[location.index].hash == prep.hash {
								candidate = prefetchCandidate(&entries[location.index], location.group, int(location.index))
							}
						}
						if candidate.entry == nil {
							candidate = t.series.locs.candidate(prep.hash, t.series.groups)
						}
						candidates = append(candidates, candidate)
					}
				} else if predict {
					name, group, index := nextName, nextGroup, nextIndex
					for _, position := range chunk {
						prep := prepared[position]
						var candidate locationCandidate
						if index >= 0 && prep.name == name {
							if entries := t.series.groups[group].entries; index < len(entries) && entries[index].hash == prep.hash {
								candidate = prefetchCandidate(&entries[index], group, index)
							}
						}
						if candidate.entry == nil {
							candidate = t.series.locs.candidate(prep.hash, t.series.groups)
						}
						if candidate.entry != nil {
							name, group, index = prep.name, candidate.group, candidate.index+1
						} else {
							index = -1
						}
						candidates = append(candidates, candidate)
					}
				} else {
					var hashes [lookupBatch]uint64
					for k, position := range chunk {
						hashes[k] = prepared[position].hash
					}
					candidates = t.series.locs.candidatesOf(&hashes, len(chunk), t.series.groups, candidates)
				}
				buffers.candidates = candidates
				for k, position := range chunk {
					prep := prepared[position]
					seriesSamples := source.samples(prep.index)
					var (
						entry      *seriesEntry
						foundGroup uint32
						foundIndex int
					)
					if nextIndex >= 0 && prep.name == nextName {
						if entries := t.series.groups[nextGroup].entries; nextIndex < len(entries) {
							if candidate := &entries[nextIndex]; candidate.hash == prep.hash && sameLabels(candidate.labels, &prep, keys, pairs, preparedSource) {
								entry, foundGroup, foundIndex = candidate, nextGroup, nextIndex
							}
						}
					}
					if candidate := candidates[k]; entry == nil && candidate.entry != nil && sameLabels(candidate.entry.labels, &prep, keys, pairs, preparedSource) {
						entry, foundGroup, foundIndex = candidate.entry, candidate.group, candidate.index
					}
					if entry == nil {
						// Where the series was last found is one read; its name group and the group's table are more.
						t.series.locs.findAll(prep.hash, func(group uint32, index int) bool {
							if entries := t.series.groups[group].entries; index < len(entries) {
								if candidate := &entries[index]; candidate.hash == prep.hash && sameLabels(candidate.labels, &prep, keys, pairs, preparedSource) {
									entry, foundGroup, foundIndex = candidate, group, index
									return true
								}
							}
							return false
						})
					}
					if entry == nil {
						if groupID, ok := t.series.names[prep.name]; ok {
							g := &t.series.groups[groupID]
							for index, ok := g.first.get(prep.hash, g.entries); ok && index >= 0; index = g.entries[index].next {
								if candidate := &g.entries[index]; candidate.hash == prep.hash && sameLabels(candidate.labels, &prep, keys, pairs, preparedSource) {
									entry, foundGroup, foundIndex = candidate, groupID, int(index)
									t.series.locs.remember(prep.hash, groupID, int(index), t.series.len)
									break
								}
							}
						}
					}
					if entry != nil {
						nextName, nextGroup, nextIndex = prep.name, foundGroup, foundIndex+1
					}
					if layout != nil {
						location := refLocation{index: -1}
						if entry != nil {
							location = refLocation{group: foundGroup, index: int32(foundIndex)}
						}
						layout[chunkAt+k] = location
					}
					if !deferredNames.empty() && deferredNames.mayHave(prep.name) {
						afterDeferred()
					}
					if at, ok := after[prep.hash]; ok && at < prep.index {
						leftover = append(leftover, prep.index)
						continue
					}
					if entry == nil || entry.series.ref == 0 || hasStaleMarker(seriesSamples) {
						switch {
						case entry == nil:
							e.leftovers[0].Add(1)
						case entry.series.ref == 0:
							e.leftovers[1].Add(1)
						default:
							e.leftovers[2].Add(1)
							// A series' later entries are unknown or without a reference too, but may have no marker.
							if after == nil {
								after = make(map[uint64]int)
							}
							after[prep.hash] = prep.index
						}
						leftover = append(leftover, prep.index)
						continue
					}

					oldIngested := ingested
					// Every sample is checked against what the series held before the batch, as an appender does at
					// Append, and the ones that passed are applied in order, as it does at Commit.
					last := lastOf(&entry.series, e.store)
					accepted = accepted[:0]
					acceptedInOrder := true
					for _, sample := range seriesSamples {
						if sample.TimestampMs > maxTimestampMs {
							failures = append(failures, floatError{prep.index, globalerror.SampleTooFarInFuture, sample.TimestampMs})
							continue
						} else if sample.TimestampMs < minTimestampMs {
							failures = append(failures, floatError{prep.index, globalerror.SampleTooFarInPast, sample.TimestampMs})
							continue
						}
						isOOO, appendErr := appendableFloat(last, sample.TimestampMs, sample.Value, headMaxt, minValidTime, oooWindow)
						if appendErr != nil {
							failures = append(failures, floatError{prep.index, appendErr, sample.TimestampMs})
							continue
						}
						acceptedInOrder = acceptedInOrder && !isOOO && math.Float64bits(sample.Value) != value.QuietZeroNaN && !last.isHist && (!last.ok || sample.TimestampMs != last.t)
						accepted = append(accepted, sample)
					}
					ingested += len(accepted)
					if len(accepted) == 1 && acceptedInOrder {
						// The usual scrape: one in-order float, which the series' state still allows, so it is
						// appended without checking it again.
						sample := accepted[0]
						result, appendErr := appendFloatInOrder(&entry.series, state.disk, sample.TimestampMs, sample.Value, true, e.store.blockRangeMs)
						if appendErr != nil {
							stop, err = true, appendErr
						} else if !result.noop {
							inOrderMin, inOrderMax = min(inOrderMin, sample.TimestampMs), max(inOrderMax, sample.TimestampMs)
						}
						accepted = accepted[:0]
					}
					for _, sample := range accepted {
						pending := pendingSample{ref: entry.series.ref, t: sample.TimestampMs, v: sample.Value, kind: sampleFloat}
						inOrder, ooo, commitErr := appender.commitSample(entry, state, &pending)
						if commitErr != nil {
							stop, err = true, commitErr
							break
						}
						if inOrder {
							inOrderMin, inOrderMax = min(inOrderMin, sample.TimestampMs), max(inOrderMax, sample.TimestampMs)
						}
						if ooo {
							oooMin, oooMax = min(oooMin, sample.TimestampMs), max(oooMax, sample.TimestampMs)
						}
					}
					if ingested > oldIngested {
						// The series are active, as the active series counts tell, and not by a histogram.
						entry.series.markIngested(ingestedAtMs, otlp, -1)
						touched = append(touched, floatIngested{int(position), storage.SeriesRef(entry.series.ref)})
					}
					if stop {
						break
					}
				}
			}
			state.Unlock()
		}
		buffers.pending, buffers.busy = busy, pending
		pending = busy
	}
	if inOrderMax != math.MinInt64 {
		e.commitTimes(inOrderMin, inOrderMax)
	}
	if oooMax != math.MinInt64 {
		e.observeOOO(oooMin, oooMax)
	}
	buffers.prepared, buffers.counts, buffers.ordered, buffers.next = prepared, counts, ordered, next
	buffers.pairs, buffers.keys, buffers.failures, buffers.accepted, buffers.touched = pairs, keys, failures, accepted, touched
	buffers.hashBytes = hashBytes
	slices.Sort(leftover)
	if err != nil {
		return leftover, ingested, err
	}

	if appender.sameValue != nil || appender.differentValue != nil {
		sink.DiscardedSamples(appender.CommitStats().DiscardedSamples)
	}

	// The sink may look the series up, which it can't while a shard is locked. It hears of the failures in the
	// order of the request.
	slices.SortStableFunc(failures, func(a, b floatError) int { return cmp.Compare(a.series, b.series) })
	for _, failure := range failures {
		if !sink.Error(failure.series, failure.err, failure.timestampMs) {
			return leftover, ingested, failure.err
		}
	}
	// In the order of the request, which the prepared series are in: placed by position, a series ref never being 0,
	// rather than sorted.
	refs := slices.Grow(buffers.refs[:0], len(prepared))[:len(prepared)]
	clear(refs)
	for _, series := range touched {
		refs[series.series] = series.ref
	}
	buffers.refs = refs
	needsLabels := sink.NeedsLabels()
	refSink, byRef := sink.(RefSink)
	for position, ref := range refs {
		if ref == 0 {
			continue
		}
		prep := prepared[position]
		if byRef {
			if refSink.IngestedRef(prep.index, ref) {
				continue
			}
		}
		if byRef || needsLabels {
			if prep.pairsAt < 0 {
				buffers.labelPairs, _ = source.pairs(prep.index, buffers.labelPairs[:0])
				scratch = pairsLabels(&builder, buffers.labelPairs)
			} else {
				scratch = pairsLabels(&builder, pairs[prep.pairsAt:prep.pairsTo])
			}
		}
		sink.Ingested(prep.index, scratch, ref)
	}
	return leftover, ingested, nil
}

// pairsLabels builds the labels of the pairs, which are sorted, with builder.
func pairsLabels(builder *promlabels.ScratchBuilder, pairs [][2]string) promlabels.Labels {
	builder.Reset()
	for _, pair := range pairs {
		builder.Add(pair[0], pair[1])
	}
	return builder.Labels()
}

var (
	adapterHashOnce sync.Once
	adapterHashOK   bool
)

// adapterHashMatches reports whether hashing label pairs gives the hash of the Prometheus labels with them, which is
// the stringlabels one: a build with other labels hashes them another way.
func adapterHashMatches() bool {
	adapterHashOnce.Do(func() {
		sample := promlabels.FromStrings("__name__", "metric", "job", "a", "pod", "pod-1")
		adapterHashOK = labels.HashPairs([][2]string{{"__name__", "metric"}, {"job", "a"}, {"pod", "pod-1"}}) == sample.Hash()
	})
	return adapterHashOK
}

// floatScratch lets AppendFloats reuse its temporary buffers across batches.
type floatScratch struct {
	prepared      []floatSeries
	candidates    []locationCandidate
	refs          []storage.SeriesRef
	counts, next  []int
	ordered       []int32
	pairs         [][2]string
	keys          []byte
	hashBytes     []byte
	labelPairs    [][2]string
	failures      []floatError
	accepted      []mimirpb.Sample
	touched       []floatIngested
	pending, busy []int
	deferredNames nameFilter
}

func (s *floatScratch) reset() {
	// Errors hold what they were about. The names and pairs refer to the request, or to a whole fetched batch of
	// records for one read in place: kept in the pool, they kept all of it from being collected.
	clear(s.failures)
	clear(s.accepted)
	clear(s.labelPairs)
	clear(s.prepared)
	clear(s.pairs)
	s.deferredNames.reset()
}

// nameFilter is a Bloom filter of metric names: a lookup is a hash of the name and two bit reads, and it is cleared
// by clearing the words it set. With two bits of 64Ki per name, a hundred names set let another name pass about once
// in two hundred thousand.
type nameFilter struct {
	bits []uint64
	set  []uint32
}

const nameFilterBits = 1 << 16

var nameFilterSeed = maphash.MakeSeed()

func nameFilterBitsOf(name string) (uint32, uint32) {
	h := maphash.String(nameFilterSeed, name)
	return uint32(h) % nameFilterBits, uint32(h>>32) % nameFilterBits
}

func (f *nameFilter) add(name string) {
	if f.bits == nil {
		f.bits = make([]uint64, nameFilterBits/64)
	}
	first, second := nameFilterBitsOf(name)
	for _, bit := range [2]uint32{first, second} {
		if f.bits[bit/64]&(1<<(bit%64)) == 0 {
			f.bits[bit/64] |= 1 << (bit % 64)
			f.set = append(f.set, bit/64)
		}
	}
}

func (f *nameFilter) empty() bool { return len(f.set) == 0 }

func (f *nameFilter) mayHave(name string) bool {
	first, second := nameFilterBitsOf(name)
	return f.bits[first/64]&(1<<(first%64)) != 0 && f.bits[second/64]&(1<<(second%64)) != 0
}

func (f *nameFilter) reset() {
	for _, word := range f.set {
		f.bits[word] = 0
	}
	f.set = f.set[:0]
}

// lookupBatch is how many series of a shard the float fast path looks up together: about what the processor's
// outstanding misses and L1 cache hold.
const lookupBatch = 32

var floatBuffers = sync.Pool{New: func() any { return &floatScratch{} }}

// hasStaleMarker reports whether a sample is a staleness marker.
func hasStaleMarker(samples []mimirpb.Sample) bool {
	for _, sample := range samples {
		if value.IsStaleNaN(sample.Value) {
			return true
		}
	}
	return false
}
