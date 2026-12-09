// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"fmt"
	"math"
	"os"
	"sync"
	"sync/atomic"
	"time"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

// The engine keeps what Mimir's active series tracker keeps in the series themselves: when each was last ingested,
// whether it was by OTLP, and its native histogram buckets. The tracker, a map of every series' reference, costs the
// ingester a quarter of its heap for what the series have already.

// ActiveCounts are the series ingested within the active window.
type ActiveCounts struct {
	Total, OTLP, NativeHistograms, NativeHistogramBuckets uint64
	// By custom tracker, in the order of ActiveTrackers.
	Trackers []TrackerCounts
}

// TrackerCounts are the active series that match a custom tracker.
type TrackerCounts struct {
	Total, NativeHistograms, NativeHistogramBuckets uint64
}

// ActiveTrackers are a tenant's custom trackers: how many there are, and which a series' labels match, by index.
type ActiveTrackers struct {
	Count int
	// Match is called concurrently.
	Match func(promlabels.Labels) []uint16
}

type activeTrackerSet struct {
	ActiveTrackers
	generation uint64
}

// SetActiveTrackers replaces the custom trackers, which series' cached matches follow by their generation.
func (e *Engine) SetActiveTrackers(trackers ActiveTrackers) {
	e.activeTrackers.Store(&activeTrackerSet{ActiveTrackers: trackers, generation: e.activeGeneration.Add(1)})
}

// IngestedSeries is a series that got samples.
type IngestedSeries struct {
	Ref storage.SeriesRef
	// The bucket count of its last native histogram, or -1 when it didn't end with one.
	HistogramBuckets int
}

type markIngestedScratch struct{ groups [][]IngestedSeries }

var markIngestedScratchPool = sync.Pool{New: func() any { return new(markIngestedScratch) }}

// MarkIngested records, for series ingested another way than AppendFloats, when and how they were.
func (e *Engine) MarkIngested(series []IngestedSeries, atMs int64, otlp bool) {
	shards := len(e.store.shards)
	scratch := markIngestedScratchPool.Get().(*markIngestedScratch)
	if len(scratch.groups) != shards {
		scratch.groups = make([][]IngestedSeries, shards)
	}
	byShard := scratch.groups
	defer func() {
		capacity := 0
		for i, g := range byShard {
			capacity += cap(g)
			byShard[i] = g[:0]
		}
		// Keep an unusually large push from inflating scratch for ordinary batches.
		if shards <= 256 && capacity <= 32768 {
			markIngestedScratchPool.Put(scratch)
		}
	}()
	for _, s := range series {
		if shard := refShard(uint64(s.Ref)); shard < shards {
			byShard[shard] = append(byShard[shard], s)
		}
	}
	for index, group := range byShard {
		if len(group) == 0 {
			continue
		}
		state := e.store.shards[index]
		state.Lock()
		state.as(phaseActiveSeries)
		if t := e.tenant(index); t != nil {
			for _, s := range group {
				if entry, ok := e.lookupLocked(t, uint64(s.Ref)); ok {
					entry.series.markIngested(atMs, otlp, s.HistogramBuckets)
				}
			}
		}
		state.Unlock()
	}
}

func (s *Series) markIngested(atMs int64, otlp bool, histogramBuckets int) {
	s.lastIngestedMs = atMs
	s.activeCleared = false
	s.otlp = otlp
	s.nativeHistogram = histogramBuckets >= 0
	if histogramBuckets >= 0 {
		s.lastBucketCount = uint32(histogramBuckets)
	}
}

// DeactivateSeries makes the series inactive until their next samples, like a tracker deleting them, and
// DeactivateAll like it clearing all.
func (e *Engine) DeactivateSeries(refs []storage.SeriesRef) {
	shards := len(e.store.shards)
	byShard := make([][]storage.SeriesRef, shards)
	for _, ref := range refs {
		if shard := refShard(uint64(ref)); shard < shards {
			byShard[shard] = append(byShard[shard], ref)
		}
	}
	for index, group := range byShard {
		if len(group) == 0 {
			continue
		}
		state := e.store.shards[index]
		state.Lock()
		state.as(phaseActiveSeries)
		if t := e.tenant(index); t != nil {
			for _, ref := range group {
				if entry, ok := e.lookupLocked(t, uint64(ref)); ok {
					entry.series.lastIngestedMs = math.MinInt64
				}
			}
		}
		state.Unlock()
	}
}

func (e *Engine) DeactivateAll() {
	for index, state := range e.store.shards {
		state.Lock()
		state.as(phaseActiveSeries)
		if t := e.tenant(index); t != nil {
			t.series.forEach(func(entry *seriesEntry) { entry.series.activeCleared = true })
		}
		state.Unlock()
	}
}

// ActiveSeries counts the series ingested at or after cutoffMs, and tells the cost attribution which series became
// active or stopped being since the last time.
func (e *Engine) ActiveSeries(cutoffMs int64) ActiveCounts {
	e.costMu.Lock()
	defer e.costMu.Unlock()
	sink := e.cost
	now := time.Now()
	timer := startReadTimer(phaseActiveSeries)
	trackers := e.activeTrackers.Load()
	count := 0
	if trackers != nil {
		count = trackers.Count
	}
	perShard := make([]ActiveCounts, len(e.store.shards))
	var wg sync.WaitGroup
	for index := range e.store.shards {
		wg.Add(1)
		go func() {
			defer wg.Done()
			counts := ActiveCounts{Trackers: make([]TrackerCounts, count)}
			var changes activeChanges
			var matched []uint16
			var ages activeAges
			state := e.store.shards[index]
			state.RLock()
			at := timer.held()
			if t := e.tenant(index); t != nil {
				changes.sink = sink != nil && t.cost != sink
				t.series.forEach(func(entry *seriesEntry) {
					series := &entry.series
					ages.observe(series, cutoffMs)
					if sink != nil && series.costChanged(cutoffMs) {
						changes.cost = append(changes.cost, series.ref)
					}
					if !series.isActive(cutoffMs) {
						return
					}
					buckets := uint64(0)
					histogram := uint64(0)
					if series.nativeHistogram {
						histogram, buckets = 1, uint64(series.lastBucketCount)
					}
					counts.Total++
					counts.NativeHistograms += histogram
					counts.NativeHistogramBuckets += buckets
					if series.otlp {
						counts.OTLP++
					}
					if count == 0 {
						return
					}
					matches := series.matchedTrackersInto(matched)
					matched = matches
					if series.trackerGeneration != uint32(trackers.generation) {
						matches = trackers.Match(toPromLabels(entry.labels, &promlabels.ScratchBuilder{}))
						changes.stale = append(changes.stale, series.ref)
						changes.matches = append(changes.matches, matches...)
						changes.matchesEnd = append(changes.matchesEnd, len(changes.matches))
					}
					for _, match := range matches {
						counts.Trackers[match].Total++
						counts.Trackers[match].NativeHistograms += histogram
						counts.Trackers[match].NativeHistogramBuckets += buckets
					}
				})
			}
			timer.release(at)
			state.RUnlock()
			if changes.sink || len(changes.cost) > 0 || len(changes.stale) > 0 {
				e.applyActiveChanges(index, trackers, sink, &changes, cutoffMs, now)
			}
			perShard[index] = counts
			if index == 0 {
				ages.log(cutoffMs)
			}
		}()
	}
	wg.Wait()

	total := ActiveCounts{Trackers: make([]TrackerCounts, count)}
	for _, counts := range perShard {
		total.Total += counts.Total
		total.OTLP += counts.OTLP
		total.NativeHistograms += counts.NativeHistograms
		total.NativeHistogramBuckets += counts.NativeHistogramBuckets
		for i := range counts.Trackers {
			total.Trackers[i].Total += counts.Trackers[i].Total
			total.Trackers[i].NativeHistograms += counts.Trackers[i].NativeHistograms
			total.Trackers[i].NativeHistogramBuckets += counts.Trackers[i].NativeHistogramBuckets
		}
	}
	return total
}

// activeChanges is what a shard's active series pass found to change, under the read lock: walking every series under
// the write lock held up the shard's appends and, behind them, its queries.
type activeChanges struct {
	// Whether the shard's tenant has to be given the cost attribution.
	sink bool
	// The series that costChanged found.
	cost []uint64
	// The series whose tracker matches were stale, and their matches, which end at matchesEnd. A series' labels never
	// change, nor does a ref get reused, so the matches hold until the shard is locked again.
	stale      []uint64
	matches    []uint16
	matchesEnd []int
}

// applyActiveChanges caches the stale series' tracker matches, so the next passes only read them, and tells the cost
// attribution about the series whose cost changed.
func (e *Engine) applyActiveChanges(shard int, trackers *activeTrackerSet, sink CostAttribution, changes *activeChanges, cutoffMs int64, now time.Time) {
	state := e.store.shards[shard]
	state.Lock()
	state.as(phaseActiveSeries)
	defer state.Unlock()
	t := e.tenant(shard)
	if t == nil {
		return
	}
	if sink != nil {
		t.cost = sink
		var builder promlabels.ScratchBuilder
		for _, ref := range changes.cost {
			if entry, ok := e.lookupLocked(t, ref); ok {
				t.syncCost(entry, cutoffMs, now, &builder)
			}
		}
	}
	if e.activeTrackers.Load() != trackers {
		return
	}
	start := 0
	for i, ref := range changes.stale {
		end := changes.matchesEnd[i]
		if entry, ok := e.lookupLocked(t, ref); ok && entry.series.trackerGeneration != uint32(trackers.generation) {
			entry.series.setMatchedTrackers(changes.matches[start:end])
			entry.series.trackerGeneration = uint32(trackers.generation)
		}
		start = end
	}
}

// IsActive reports whether the series was ingested at or after cutoffMs, and its native histogram bucket count
// when its last samples ended with a histogram.
func (e *Engine) IsActive(ref storage.SeriesRef, cutoffMs int64) (active bool, buckets int, histogram bool) {
	e.withSeries(uint64(ref), func(series *Series) {
		if active = series.isActive(cutoffMs); active && series.nativeHistogram {
			buckets, histogram = int(series.lastBucketCount), true
		}
	})
	return active, buckets, histogram
}

// activeAges counts what the series' last ingests are, to find out why a count differs from another engine's. Temporary.
type activeAges struct {
	never, deactivated, cleared, older, active, recent int
	total                                              int
}

func (a *activeAges) observe(series *Series, cutoffMs int64) {
	a.total++
	switch {
	case series.lastIngestedMs == 0:
		a.never++
	case series.lastIngestedMs == math.MinInt64:
		a.deactivated++
	case series.activeCleared:
		a.cleared++
	case series.lastIngestedMs < cutoffMs-int64(20*60*1000):
		a.older++
	case series.lastIngestedMs < cutoffMs:
		a.recent++
	default:
		a.active++
	}
}

var lastActiveLog atomic.Int64

func (a *activeAges) log(cutoffMs int64) {
	now := time.Now().UnixNano()
	last := lastActiveLog.Load()
	if now-last < int64(3*time.Minute) || !lastActiveLog.CompareAndSwap(last, now) {
		return
	}
	fmt.Fprintf(os.Stderr, "activelog shard0 total=%d active=%d idle<20m=%d idle>20m=%d never=%d deactivated=%d cleared=%d\n", a.total, a.active, a.recent, a.older, a.never, a.deactivated, a.cleared)
}
