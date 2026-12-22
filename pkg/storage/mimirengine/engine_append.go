// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"

	"github.com/prometheus/prometheus/model/exemplar"
	"github.com/prometheus/prometheus/model/histogram"
	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/chunks"
	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/exemplars"
	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/labels"
)

// EngineAppender is the appender Mimir's ingester pushes through: a Prometheus storage.AppenderV2
// that also takes exemplars on their own, with GetRef.
type EngineAppender interface {
	storage.ExemplarAppenderV2
	storage.GetRef
	storage.CommitStatsReporter
}

type sampleKind uint8

const (
	sampleFloat sampleKind = iota
	sampleHistogram
	sampleFloatHistogram
)

// pendingSample is a sample waiting for Commit, like a Prometheus appender batch entry.
type pendingSample struct {
	ref uint64
	// Where the series was at Append, which Commit checks before looking it up again.
	location       refLocation
	t              int64
	v              float64
	kind           sampleKind
	inputHistogram bool
	h              *histogram.Histogram
	fh             *histogram.FloatHistogram
}

type pendingExemplar struct {
	ref      uint64
	exemplar exemplar.Exemplar
}

// engineAppender follows Prometheus's head appender: samples are checked against their series as
// committed when appended, and applied at Commit, where those that no longer fit are dropped
// without an error.
type engineAppender struct {
	e *Engine
	// Taken when the appender starts, or at its first sample for a head without samples, like
	// Prometheus's initAppender.
	started      bool
	headMaxt     int64
	minValidTime int64
	oooWindow    int64
	samples      []pendingSample
	exemplars    []pendingExemplar
	// What each series last got from this appender, to type its staleness markers; built at the
	// first staleness marker, since most appends have none.
	types map[uint64]sampleKind
	pairs [][2]string
	// Commit's order of the samples, by shard.
	order []int32
	// The series the appender created, which stay until it commits or rolls back.
	created []uint64
	// The series refs of its samples, by store shard, which stay in the head until it commits or rolls back, and
	// whether it joined the store's samplePins for them.
	pinnedRefs [][]uint64
	pinning    bool

	ingestedAtMs              int64
	otlp                      bool
	sameValue, differentValue droppedSamples
}

// appendBuffers are an appender's buffers, which appenders reuse: the ingester opens one per
// request.
type appendBuffers struct {
	samples    []pendingSample
	exemplars  []pendingExemplar
	order      []int32
	pinnedRefs [][]uint64
}

var appendBufferPool = sync.Pool{New: func() any { return &appendBuffers{} }}

// Appender returns an appender for the head, like the TSDB's.
func (e *Engine) Appender(context.Context) EngineAppender {
	return e.IngestionAppender(0, false)
}

// IngestionAppender uses the request time for activity, independent of sample timestamps.
// A zero time leaves activity unchanged when loading historical data.
func (e *Engine) IngestionAppender(ingestedAtMs int64, otlp bool) EngineAppender {
	buffers := appendBufferPool.Get().(*appendBuffers)
	a := &engineAppender{
		e: e, ingestedAtMs: ingestedAtMs, otlp: otlp,
		samples: buffers.samples[:0], exemplars: buffers.exemplars[:0],
		order: buffers.order[:0], pinnedRefs: buffers.pinnedRefs,
	}
	if minTime, _, _ := e.headTimes(); minTime != math.MaxInt64 {
		a.start()
	}
	return a
}

func (a *engineAppender) start() {
	_, maxTime, minValid := a.e.headTimes()
	a.started = true
	a.headMaxt = maxTime
	a.minValidTime = appendableMinValidTime(maxTime, minValid, a.e.store.blockRangeMs)
	a.oooWindow = a.e.oooWindow.Load()
}

func (a *engineAppender) startAt(t int64) {
	if !a.started {
		a.e.initTime(t)
		a.start()
	}
}

// GetRef returns the series' reference, and labels Append can take without copying them.
func (a *engineAppender) GetRef(lset promlabels.Labels, hash uint64) (storage.SeriesRef, promlabels.Labels) {
	ref, ok := a.e.refOf(lset, hash, &a.pairs)
	if !ok {
		return 0, promlabels.EmptyLabels()
	}
	// The engine reads a known series' labels from its own copy; these are only used if the
	// series is gone by the time the sample is appended, to create it again.
	return storage.SeriesRef(ref), lset
}

// refOf finds the series with lset.
func (e *Engine) refOf(lset promlabels.Labels, hash uint64, scratch *[][2]string) (uint64, bool) {
	pairs := pairsOf(lset, scratch)
	shard := e.store.shards[shardFor(hash, len(e.store.shards))]
	shard.RLock()
	defer shard.RUnlock()
	t := shard.tenant.Load()
	if t == nil {
		return 0, false
	}
	groupID, ok := t.series.names[lset.Get(metricNameLabel)]
	if !ok {
		return 0, false
	}
	var ref uint64
	t.series.groups[groupID].lookup(hash, func(entry *seriesEntry) bool {
		if entry.hash == hash && entry.labels.EqPairs(pairs) {
			ref = entry.series.ref
			return true
		}
		return false
	})
	return ref, ref != 0
}

func pairsOf(lset promlabels.Labels, scratch *[][2]string) [][2]string {
	pairs := (*scratch)[:0]
	lset.Range(func(l promlabels.Label) { pairs = append(pairs, [2]string{l.Name, l.Value}) })
	*scratch = pairs
	return pairs
}

// getOrCreate finds the series ref, or the one with lset, creating it after the lifecycle
// callback allowed it, like the head's getOrCreate, for a sample at t.
func (a *engineAppender) getOrCreate(ref storage.SeriesRef, lset promlabels.Labels, t int64) (uint64, error) {
	if ref != 0 && a.e.exists(uint64(ref)) {
		return uint64(ref), nil
	}
	lset = lset.WithoutEmpty()
	if lset.IsEmpty() {
		return 0, fmt.Errorf("empty labelset: %w", tsdb.ErrInvalidSample)
	}
	if l, dup := lset.HasDuplicateLabelNames(); dup {
		return 0, fmt.Errorf(`label name "%s" is not unique: %w`, l, tsdb.ErrInvalidSample)
	}
	hash := lset.Hash()
	if found, ok := a.e.refOf(lset, hash, &a.pairs); ok {
		return found, nil
	}
	if err := a.e.callback.PreCreation(lset); err != nil {
		return 0, err
	}
	// A series that comes back after the engine evicted it for being idle comes back with samples newer than what it
	// had then, which can't be duplicates nor out of order: looking its cold samples up cost re-creating it as much
	// again as creating it. They are looked up for an older sample.
	coldBefore, idle := a.e.idleEvicted(hash, a.minValidTime)
	created, isNew := a.e.create(lset, hash, &a.pairs, a.minValidTime, idle && t < coldBefore)
	if isNew {
		a.created = append(a.created, created)
		// The callback may keep the labels: give it the engine's own copy.
		a.e.callback.PostCreation(lset.Copy())
	}
	return created, nil
}

// exists reports whether the series ref is in the head.
func (e *Engine) exists(ref uint64) bool {
	shardIndex := refShard(ref)
	if shardIndex >= len(e.store.shards) {
		return false
	}
	shard := e.store.shards[shardIndex]
	shard.RLock()
	defer shard.RUnlock()
	t := shard.tenant.Load()
	if t == nil {
		return false
	}
	_, ok := t.byRef.get(ref)
	return ok
}

// idleEvicted reports whether the engine evicted the series with hash for being idle with samples at or after
// minValidTime, which Prometheus's head would still have, unlike a series an early compaction took out of it, and the
// time its samples are all before.
func (e *Engine) idleEvicted(hash uint64, minValidTime int64) (before int64, ok bool) {
	home, t := e.home()
	if t == nil {
		return 0, false
	}
	home.RLock()
	blocks := t.blocks
	home.RUnlock()
	before = math.MinInt64
	for index := range blocks {
		if block := &blocks[index]; block.idleEvicted && block.maxTime > minValidTime && block.holds(hash) {
			before, ok = max(before, block.dataEnd), true
		}
	}
	return before, ok
}

// create adds the series with lset, unless another appender just did. With seedFromCold, for a series the engine
// evicted for being idle, it starts with the newest of its cold samples at or after minValidTime as its last, as
// Prometheus's head still has it.
func (e *Engine) create(lset promlabels.Labels, hash uint64, scratch *[][2]string, minValidTime int64, seedFromCold bool) (uint64, bool) {
	pairs := pairsOf(lset, scratch)
	index := shardFor(hash, len(e.store.shards))
	shard := e.store.shards[index]
	shard.Lock()
	shard.as(phaseSeriesCreate)
	defer shard.Unlock()
	t := shard.createTenant()
	entry, inserted := t.series.getOrInsert(lset.Get(metricNameLabel), hash, pairs, func() labels.Labels { return labels.FromSorted(pairs) })
	if !inserted {
		return entry.series.ref, false
	}
	ref := e.newRef(index)
	entry.series.ref = ref
	entry.series.inHead = true
	t.pin(ref)
	entry.series.shardHash = promlabels.StableHash(lset)
	if e.opts.SecondaryHashFunction != nil {
		entry.series.ownedHash = e.opts.SecondaryHashFunction(lset)
	}
	groupID := t.series.names[lset.Get(metricNameLabel)]
	t.byRef.set(ref, refLocation{groupID, int32(len(t.series.groups[groupID].entries) - 1)})
	if seedFromCold && shard.cold.overlaps(minValidTime, math.MaxInt64) {
		if meta, ok := coldView(shard.cold.blocks).newestInOrderOf(e.tenantID, entry.labels, pairs, hash, minValidTime); ok {
			if last := lastInChunk(meta, shard.disk); last.ok {
				entry.series.setColdLast(last)
			}
		}
	}
	return ref, true
}

// withSeries calls read with the series ref, its shard read-locked.
func (e *Engine) withSeries(ref uint64, read func(series *Series)) bool {
	_, ok := e.withSeriesAt(ref, read)
	return ok
}

// withSeriesAt is withSeries, also returning where the series is.
func (e *Engine) withSeriesAt(ref uint64, read func(series *Series)) (refLocation, bool) {
	index := refShard(ref)
	if index >= len(e.store.shards) {
		return refLocation{}, false
	}
	shard := e.store.shards[index]
	shard.RLock()
	defer shard.RUnlock()
	t := e.tenant(index)
	if t == nil {
		return refLocation{}, false
	}
	location, ok := t.byRef.get(ref)
	if !ok {
		return refLocation{}, false
	}
	entry, ok := e.locate(t, ref, location)
	if ok {
		read(&entry.series)
	}
	return location, ok
}

// checkSeriesAt is withSeriesAt for an appender's sample: when check takes it, the series stays in the head until the
// appender commits or rolls back, as Prometheus's head keeps a series pending a commit.
func (a *engineAppender) checkSeriesAt(ref uint64, check func(series *Series) bool) (refLocation, bool) {
	e := a.e
	index := refShard(ref)
	if index >= len(e.store.shards) {
		return refLocation{}, false
	}
	shard := e.store.shards[index]
	shard.RLock()
	defer shard.RUnlock()
	t := e.tenant(index)
	if t == nil {
		return refLocation{}, false
	}
	location, ok := t.byRef.get(ref)
	if !ok {
		return refLocation{}, false
	}
	entry, ok := e.locate(t, ref, location)
	if ok && check(&entry.series) {
		// Listed with the shard read-locked: a removal, which holds it write-locked, finds it there.
		if !a.pinning {
			a.startPinning()
		}
		a.pinnedRefs[index] = append(a.pinnedRefs[index], ref)
	}
	return location, ok
}

// startPinning joins the store's samplePins, at the appender's first sample.
func (a *engineAppender) startPinning() {
	// Sized before the registry can read it.
	if len(a.pinnedRefs) < len(a.e.store.shards) {
		a.pinnedRefs = make([][]uint64, len(a.e.store.shards))
	}
	a.e.store.samplePins.join(a)
	a.pinning = true
}

// unpinSamples lets its samples' series go, now that they have them or never will.
func (a *engineAppender) unpinSamples() {
	if !a.pinning {
		return
	}
	a.e.store.samplePins.leave(a)
	a.pinning = false
	for shard := range a.pinnedRefs {
		a.pinnedRefs[shard] = a.pinnedRefs[shard][:0]
	}
}

// lastInOrder is a series' newest in-order sample, like memSeries' last values: its time, and
// its value as a float or a histogram.
type lastInOrder struct {
	t      int64
	ok     bool
	float  float64
	isHist bool
	h      *mimirpb.Histogram
}

// lastOf is the series' newest in-order sample, with its shard locked: its open chunks', or, without one, that of its
// newest in-order chunk, as a series cut out of the head for a cold block has until the block is installed, or the one
// create found in its cold chunks.
func lastOf(series *Series, store *Store) lastInOrder {
	var last lastInOrder
	if fh := series.floatHead; fh != nil {
		last.t, last.ok = fh.lastTimestamp(), true
		last.float, _ = fh.appender.LastValue()
	}
	if hh := series.histogram(); hh != nil {
		if h := hh.Last(); !last.ok || h.Timestamp > last.t {
			// Not copied: an append replaces the appender's last histogram, it never changes it.
			last = lastInOrder{t: h.Timestamp, ok: true, isHist: true, h: h}
		}
	}
	if last.ok {
		return last
	}
	// Out of line, as most series have an open chunk: an append of a known series is mostly lookups like this one.
	return lastWithoutOpenChunk(series, store.shards[refShard(series.ref)].disk)
}

func lastWithoutOpenChunk(series *Series, disk *chunks.DiskMapper) lastInOrder {
	if meta, ok := newestInOrder(series.chunks.iter(), math.MinInt64); ok {
		if last := lastInChunk(meta, disk); last.ok {
			return last
		}
	}
	last, _ := series.coldLastValue()
	return last
}

// appendableFloat is Prometheus's memSeries.appendable.
func appendableFloat(last lastInOrder, t int64, v float64, headMaxt, minValidTime, oooWindow int64) (bool, error) {
	if t >= minValidTime {
		if !last.ok {
			return false, nil
		}
		if t > last.t {
			return false, nil
		}
		if t == last.t {
			if last.isHist {
				return false, storage.NewDuplicateHistogramToFloatErr(t, v)
			}
			if math.Float64bits(last.float) != math.Float64bits(v) && math.Float64bits(v) != value.QuietZeroNaN {
				return false, storage.NewDuplicateFloatErr(t, last.float, v)
			}
			return false, nil
		}
	}
	if math.Float64bits(v) == value.QuietZeroNaN {
		return true, nil
	}
	return outOfOrderOrError(t, headMaxt, minValidTime, oooWindow)
}

// appendableHistogram is Prometheus's memSeries.appendableHistogram and
// appendableFloatHistogram.
func appendableHistogram(last lastInOrder, t int64, h *histogram.Histogram, fh *histogram.FloatHistogram, headMaxt, minValidTime, oooWindow int64) (bool, error) {
	if t >= minValidTime {
		if !last.ok {
			return false, nil
		}
		if t > last.t {
			return false, nil
		}
		if t == last.t {
			if !equalLastHistogram(last, h, fh) {
				return false, storage.ErrDuplicateSampleForTimestamp
			}
			return false, nil
		}
	}
	return outOfOrderOrError(t, headMaxt, minValidTime, oooWindow)
}

func equalLastHistogram(last lastInOrder, h *histogram.Histogram, fh *histogram.FloatHistogram) bool {
	if !last.isHist {
		return false
	}
	if last.h.IsFloatHistogram() {
		return fh != nil && fh.Equals(mimirpb.FromFloatHistogramProtoToFloatHistogram(last.h))
	}
	return h != nil && h.Equals(mimirpb.FromHistogramProtoToHistogram(last.h))
}

func outOfOrderOrError(t, headMaxt, minValidTime, oooWindow int64) (bool, error) {
	if oooWindow > 0 && t >= headMaxt-oooWindow {
		return true, nil
	}
	if oooWindow > 0 {
		return true, storage.ErrTooOldSample
	}
	if t < minValidTime {
		return false, storage.ErrOutOfBounds
	}
	return false, storage.ErrOutOfOrderSample
}

// Append ignores st: the ingester appends the zero sample of a start time itself, as a sample that mustn't be out of
// order.
func (a *engineAppender) Append(ref storage.SeriesRef, lset promlabels.Labels, _, t int64, v float64, h *histogram.Histogram, fh *histogram.FloatHistogram, opts storage.AppendV2Options) (storage.SeriesRef, error) {
	var err error
	if h != nil || fh != nil {
		ref, err = a.appendHistogram(ref, lset, t, h, fh, opts.RejectOutOfOrder)
		// Storage can promote stale floats to histograms, but activity tracks the input type.
		if err == nil {
			a.samples[len(a.samples)-1].inputHistogram = true
		}
	} else {
		ref, err = a.appendFloat(ref, lset, t, v, opts.RejectOutOfOrder)
	}
	if err != nil || len(opts.Exemplars) == 0 {
		return ref, err
	}
	return a.AppendExemplars(ref, lset, opts.Exemplars)
}

func (a *engineAppender) appendFloat(ref storage.SeriesRef, lset promlabels.Labels, t int64, v float64, rejectOOO bool) (storage.SeriesRef, error) {
	a.startAt(t)
	// Fail fast without an out-of-order window, before looking the series up.
	if a.oooWindow == 0 && t < a.minValidTime {
		return 0, storage.ErrOutOfBounds
	}
	var isOOO bool
	var err error
	check := func(series *Series) bool {
		isOOO, err = appendableFloat(lastOf(series, a.e.store), t, v, a.headMaxt, a.minValidTime, a.oooWindow)
		return err == nil && (!isOOO || !rejectOOO)
	}
	id := uint64(ref)
	stale := value.IsStaleNaN(v)
	var location refLocation
	found := false
	if ref != 0 && !stale {
		// The ingester's appends of known series: one lookup.
		location, found = a.checkSeriesAt(id, check)
	}
	if !found {
		var createErr error
		if id, createErr = a.getOrCreate(ref, lset, t); createErr != nil {
			return 0, createErr
		}
		if stale {
			switch a.pendingKind(id) {
			case sampleHistogram:
				return a.appendHistogram(storage.SeriesRef(id), lset, t, &histogram.Histogram{Sum: v}, nil, rejectOOO)
			case sampleFloatHistogram:
				return a.appendHistogram(storage.SeriesRef(id), lset, t, nil, &histogram.FloatHistogram{Sum: v}, rejectOOO)
			}
		}
		if location, found = a.checkSeriesAt(id, check); !found {
			return 0, fmt.Errorf("series %d disappeared while appending", id)
		}
	}
	if isOOO && rejectOOO {
		return 0, storage.ErrOutOfOrderSample
	}
	if err != nil {
		return 0, err
	}
	a.push(pendingSample{ref: id, location: location, t: t, v: v, kind: sampleFloat})
	return storage.SeriesRef(id), nil
}

func (a *engineAppender) push(sample pendingSample) {
	a.samples = append(a.samples, sample)
	if a.types != nil {
		a.types[sample.ref] = sample.kind
	}
}

// pendingKind is the kind of the series' last sample in this appender, sampleFloat when none.
func (a *engineAppender) pendingKind(ref uint64) sampleKind {
	if a.types == nil {
		a.types = map[uint64]sampleKind{}
		for index := range a.samples {
			a.types[a.samples[index].ref] = a.samples[index].kind
		}
	}
	return a.types[ref]
}

// release gives the appender's buffers back for the next appender.
func (a *engineAppender) release() {
	const maxKept = 1 << 16
	if cap(a.samples) > maxKept {
		return
	}
	clear(a.samples[:cap(a.samples)])
	clear(a.exemplars[:cap(a.exemplars)])
	appendBufferPool.Put(&appendBuffers{samples: a.samples[:0], exemplars: a.exemplars[:0], order: a.order[:0], pinnedRefs: a.pinnedRefs})
	a.samples, a.exemplars, a.order, a.types, a.pinnedRefs = nil, nil, nil, nil, nil
}

func (a *engineAppender) appendHistogram(ref storage.SeriesRef, lset promlabels.Labels, t int64, h *histogram.Histogram, fh *histogram.FloatHistogram, rejectOOO bool) (storage.SeriesRef, error) {
	a.startAt(t)
	if a.oooWindow == 0 && t < a.minValidTime {
		return 0, storage.ErrOutOfBounds
	}
	if h != nil {
		if err := h.Validate(); err != nil {
			return 0, err
		}
	}
	if fh != nil {
		if err := fh.Validate(); err != nil {
			return 0, err
		}
	}
	id, err := a.getOrCreate(ref, lset, t)
	if err != nil {
		return 0, err
	}
	if h == nil && fh == nil {
		return storage.SeriesRef(id), nil
	}
	var isOOO bool
	location, found := a.checkSeriesAt(id, func(series *Series) bool {
		isOOO, err = appendableHistogram(lastOf(series, a.e.store), t, h, fh, a.headMaxt, a.minValidTime, a.oooWindow)
		return err == nil && (!isOOO || !rejectOOO)
	})
	if !found {
		return 0, fmt.Errorf("series %d disappeared while appending", id)
	}
	if isOOO && rejectOOO {
		return 0, storage.ErrOutOfOrderSample
	}
	if err != nil {
		return 0, err
	}
	if h != nil {
		a.push(pendingSample{ref: id, location: location, t: t, kind: sampleHistogram, h: h})
	} else {
		a.push(pendingSample{ref: id, location: location, t: t, kind: sampleFloatHistogram, fh: fh})
	}
	return storage.SeriesRef(id), nil
}

// AppendExemplars reports the exemplars it doesn't keep in a storage.AppendPartialError, like Prometheus's head.
func (a *engineAppender) AppendExemplars(ref storage.SeriesRef, lset promlabels.Labels, es []exemplar.Exemplar) (storage.SeriesRef, error) {
	id := uint64(ref)
	if id == 0 || !a.e.exists(id) {
		found, ok := a.e.refOf(lset, lset.Hash(), &a.pairs)
		if !ok {
			return 0, fmt.Errorf("unknown HeadSeriesRef when trying to add exemplars: %d: %w", ref, storage.ErrNotFound)
		}
		id = found
	}
	if a.e.maxExemplars.Load() <= 0 {
		return storage.SeriesRef(id), nil
	}
	var errs []storage.ExemplarError
	for i, e := range es {
		if err := a.appendExemplar(id, e); err != nil {
			errs = append(errs, storage.ExemplarError{Index: i, Err: err})
		}
	}
	if len(errs) > 0 {
		return storage.SeriesRef(id), &storage.AppendPartialError{ExemplarErrors: errs}
	}
	return storage.SeriesRef(id), nil
}

func (a *engineAppender) appendExemplar(id uint64, e exemplar.Exemplar) error {
	a.startAt(e.Ts)
	e.Labels = e.Labels.WithoutEmpty()
	stored := toStoreExemplar(e)
	hash, ok := a.e.hashOf(id)
	if !ok {
		return fmt.Errorf("unknown HeadSeriesRef when trying to add exemplar: %d: %w", id, storage.ErrNotFound)
	}
	// Checked against the series' newest stored exemplar, like Prometheus's ValidateExemplar.
	a.e.store.exemplarsLock.Lock()
	tenantExemplars := a.e.tenantExemplars()
	rejection := exemplars.Validate(tenantExemplars.Capacity(), tenantExemplars.Newest(hash), &stored, a.e.oooWindow.Load())
	a.e.store.exemplarsLock.Unlock()
	switch rejection {
	case exemplars.LabelLength:
		return storage.ErrExemplarLabelLength
	case exemplars.OutOfOrder:
		return storage.ErrOutOfOrderExemplar
	case exemplars.Disabled:
		return nil
	}
	a.exemplars = append(a.exemplars, pendingExemplar{ref: id, exemplar: e})
	return nil
}

// hashOf is the label hash of the series ref, which keys its exemplars.
func (e *Engine) hashOf(ref uint64) (uint64, bool) {
	shard := e.store.shards[refShard(ref)]
	shard.RLock()
	defer shard.RUnlock()
	t := shard.tenant.Load()
	if t == nil {
		return 0, false
	}
	entry, ok := e.lookupLocked(t, ref)
	if !ok {
		return 0, false
	}
	return entry.hash, true
}

func toStoreExemplar(e exemplar.Exemplar) exemplars.Exemplar {
	out := exemplars.Exemplar{Value: e.Value, TimestampMs: e.Ts}
	e.Labels.Range(func(l promlabels.Label) {
		out.Labels = append(out.Labels, exemplars.Label{Name: l.Name, Value: l.Value})
	})
	return out
}

func (a *engineAppender) Rollback() error {
	a.releaseCreated()
	a.unpinSamples()
	a.release()
	return nil
}

// releaseCreated lets the series the appender created go, now that they have its samples or never will.
func (a *engineAppender) releaseCreated() {
	a.e.unpin(a.created)
	a.created = a.created[:0]
}

// unpin lets the series refs go once nothing else keeps them in the head, a shard at a time.
func (e *Engine) unpin(refs []uint64) {
	if len(refs) == 0 {
		return
	}
	slices.SortFunc(refs, func(x, y uint64) int { return cmp.Compare(refShard(x), refShard(y)) })
	for start := 0; start < len(refs); {
		index := refShard(refs[start])
		end := start
		for end < len(refs) && refShard(refs[end]) == index {
			end++
		}
		shard := e.store.shards[index]
		shard.Lock()
		if t := shard.tenant.Load(); t != nil {
			for _, ref := range refs[start:end] {
				t.unpin(ref)
			}
		}
		shard.Unlock()
		start = end
	}
}

// Commit applies the appender's samples: those that still fit their series, as checked again with
// the appender's bounds, go in order or to the out-of-order chunk, the others are dropped without
// an error, like Prometheus's commit.
func (a *engineAppender) Commit() error {
	if len(a.samples) == 0 && len(a.exemplars) == 0 {
		a.releaseCreated()
		a.unpinSamples()
		a.release()
		return nil
	}
	shards := len(a.e.store.shards)
	inOrderMin, inOrderMax := int64(math.MaxInt64), int64(math.MinInt64)
	oooMin, oooMax := int64(math.MaxInt64), int64(math.MinInt64)
	var errs []error
	// Samples of a shard apply in their appended order, under one lock: a counting sort by shard.
	starts := make([]int, shards+1)
	for index := range a.samples {
		starts[refShard(a.samples[index].ref)+1]++
	}
	for shard := range shards {
		starts[shard+1] += starts[shard]
	}
	a.order = slices.Grow(a.order[:0], len(a.samples))[:len(a.samples)]
	next := slices.Clone(starts[:shards])
	for index := range a.samples {
		shard := refShard(a.samples[index].ref)
		a.order[next[shard]] = int32(index)
		next[shard]++
	}
	for index := range shards {
		positions := a.order[starts[index]:starts[index+1]]
		if len(positions) == 0 {
			continue
		}
		state := a.e.store.shards[index]
		state.Lock()
		state.as(phaseAppenderCommit)
		t := a.e.tenant(index)
		if t == nil {
			state.Unlock()
			continue
		}
		var active *seriesEntry
		var newest int64
		for _, position := range positions {
			sample := &a.samples[position]
			entry, ok := a.e.locate(t, sample.ref, sample.location)
			if !ok {
				entry, ok = a.e.lookupLocked(t, sample.ref)
			}
			if !ok {
				continue
			}
			inOrder, ooo, err := a.commitSample(entry, state, sample)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			// Floats precede histograms in a write request, even when the newest sample is a float.
			if a.ingestedAtMs != 0 && (active != entry || sample.t > newest) {
				active, newest = entry, sample.t
				buckets := -1
				if sample.inputHistogram && sample.h != nil {
					buckets = len(sample.h.PositiveBuckets) + len(sample.h.NegativeBuckets)
				} else if sample.inputHistogram && sample.fh != nil {
					buckets = len(sample.fh.PositiveBuckets) + len(sample.fh.NegativeBuckets)
				}
				entry.series.markIngested(a.ingestedAtMs, a.otlp, buckets)
			}
			if inOrder {
				inOrderMin, inOrderMax = min(inOrderMin, sample.t), max(inOrderMax, sample.t)
			}
			if ooo {
				oooMin, oooMax = min(oooMin, sample.t), max(oooMax, sample.t)
			}
		}
		state.Unlock()
	}
	if inOrderMax != math.MinInt64 {
		a.e.commitTimes(inOrderMin, inOrderMax)
	}
	if oooMax != math.MinInt64 {
		a.e.observeOOO(oooMin, oooMax)
	}
	a.commitExemplars()
	a.releaseCreated()
	a.unpinSamples()
	a.release()
	return errors.Join(errs...)
}

// Keep the store's immutable labels until after the shards are unlocked.
type droppedSamples map[labels.Labels]int

func (d *droppedSamples) add(lset labels.Labels) {
	if *d == nil {
		*d = make(droppedSamples)
	}
	(*d)[lset]++
}

func (d droppedSamples) stats() []storage.DiscardedSeriesSamples {
	if len(d) == 0 {
		return nil
	}
	result := make([]storage.DiscardedSeriesSamples, 0, len(d))
	builder := promlabels.NewScratchBuilder(16)
	for lset, count := range d {
		result = append(result, storage.DiscardedSeriesSamples{Labels: toPromLabels(lset, &builder), Count: count})
	}
	return result
}

func (a *engineAppender) CommitStats() storage.CommitStats {
	return storage.CommitStats{DiscardedSamples: storage.DiscardedSampleStats{
		SameTimestampSameValue:      a.sameValue.stats(),
		SameTimestampDifferentValue: a.differentValue.stats(),
	}}
}

// commitSample applies one sample, reporting whether it went in order or out of order. A storage
// failure is the only error.
func (a *engineAppender) commitSample(entry *seriesEntry, state *shardState, sample *pendingSample) (bool, bool, error) {
	series := &entry.series
	last := lastOf(series, a.e.store)
	switch sample.kind {
	case sampleFloat:
		// A staleness marker follows the type of the series' last sample.
		if value.IsStaleNaN(sample.v) && last.isHist {
			if last.h.IsFloatHistogram() {
				sample.kind, sample.fh = sampleFloatHistogram, &histogram.FloatHistogram{Sum: sample.v}
			} else {
				sample.kind, sample.h = sampleHistogram, &histogram.Histogram{Sum: sample.v}
			}
			return a.commitSample(entry, state, sample)
		}
		isOOO, err := appendableFloat(last, sample.t, sample.v, a.headMaxt, a.minValidTime, a.oooWindow)
		switch {
		case err != nil:
			if errors.Is(err, storage.ErrDuplicateSampleForTimestamp) {
				a.differentValue.add(entry.labels)
			}
			return false, false, nil
		case isOOO && math.Float64bits(sample.v) == value.QuietZeroNaN:
			return false, false, nil
		case isOOO:
			return a.commitOutOfOrder(entry, state, sample, oooSample{T: sample.t, F: sample.v})
		case last.ok && sample.t == last.t:
			a.sameValue.add(entry.labels)
			return false, false, nil
		}
		v := sample.v
		if math.Float64bits(v) == value.QuietZeroNaN {
			v = 0
		}
		result, err := appendFloatInOrder(series, state.disk, sample.t, v, true, a.e.store.blockRangeMs)
		return err == nil && !result.noop, false, err
	default:
		isOOO, err := appendableHistogram(last, sample.t, sample.h, sample.fh, a.headMaxt, a.minValidTime, a.oooWindow)
		if err != nil {
			if errors.Is(err, storage.ErrDuplicateSampleForTimestamp) {
				a.differentValue.add(entry.labels)
			}
			return false, false, nil
		}
		var proto mimirpb.Histogram
		if sample.h != nil {
			proto = mimirpb.FromHistogramToHistogramProto(sample.t, sample.h)
		} else {
			proto = mimirpb.FromFloatHistogramToHistogramProto(sample.t, sample.fh)
		}
		if isOOO {
			detached := detachedHistogram(&proto)
			return a.commitOutOfOrder(entry, state, sample, oooSample{T: sample.t, H: &detached})
		}
		// An exact duplicate of the last histogram is accepted without storing it again.
		if last.ok && sample.t == last.t {
			a.sameValue.add(entry.labels)
			return false, false, nil
		}
		result, err := appendHistogramInOrder(series, state.disk, &proto, true, a.e.store.blockRangeMs)
		return err == nil && !result.noop, false, err
	}
}

func (a *engineAppender) commitOutOfOrder(entry *seriesEntry, state *shardState, sample *pendingSample, incoming oooSample) (bool, bool, error) {
	existing, err := insertOutOfOrder(&entry.series, state.disk, incoming)
	if existing == nil {
		return false, err == nil, err
	}
	same := existing.H == nil && incoming.H == nil && math.Float64bits(existing.F) == math.Float64bits(incoming.F)
	if existing.H != nil && incoming.H != nil {
		same = equalLastHistogram(lastInOrder{isHist: true, h: existing.H}, sample.h, sample.fh)
	}
	if same {
		a.sameValue.add(entry.labels)
	} else {
		a.differentValue.add(entry.labels)
	}
	return false, false, nil
}

func (a *engineAppender) commitExemplars() {
	if len(a.exemplars) == 0 {
		return
	}
	type keyed struct {
		hash   uint64
		labels labels.Labels
	}
	resolved := make([]keyed, len(a.exemplars))
	for index := range a.exemplars {
		ref := a.exemplars[index].ref
		shard := a.e.store.shards[refShard(ref)]
		shard.RLock()
		if t := shard.tenant.Load(); t != nil {
			if entry, ok := a.e.lookupLocked(t, ref); ok {
				resolved[index] = keyed{entry.hash, entry.labels}
			}
		}
		shard.RUnlock()
	}
	window := a.e.oooWindow.Load()
	a.e.store.exemplarsLock.Lock()
	defer a.e.store.exemplarsLock.Unlock()
	tenantExemplars := a.e.tenantExemplars()
	for index := range a.exemplars {
		key := resolved[index]
		if key.labels == "" {
			continue
		}
		stored := toStoreExemplar(a.exemplars[index].exemplar)
		tenantExemplars.Add(key.hash, func() labels.Labels { return key.labels }, stored, window)
	}
}
