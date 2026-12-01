// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"time"

	promlabels "github.com/prometheus/prometheus/model/labels"
)

// CostAttribution is told which series are active, by their labels, as Mimir's cost attribution counts them. It is
// the ingester's tracker, which this replaces for counting by the series the engine has already.
type CostAttribution interface {
	// Increment is for a series that became active, with its native histogram bucket count or -1.
	Increment(lbls promlabels.Labels, now time.Time, histogramBuckets int)
	// Decrement is for one that is no longer active, with the bucket count it was incremented with.
	Decrement(lbls promlabels.Labels, histogramBuckets int)
}

// SetCostAttribution sets where the active series are reported to: every one of them again, as of the next
// ActiveSeries. A nil sink stops the reports. What the previous sink was told isn't taken back, as it is dropped.
func (e *Engine) SetCostAttribution(sink CostAttribution) {
	e.costMu.Lock()
	defer e.costMu.Unlock()
	e.cost = sink
	for index, state := range e.store.shards {
		state.Lock()
		state.as(phaseCost)
		if t := e.tenant(index); t != nil {
			t.cost = sink
			t.series.forEach(func(entry *seriesEntry) {
				entry.series.counted = false
				entry.series.setCountedBucketCount(-1)
			})
		}
		state.Unlock()
	}
}

// syncCost tells the cost attribution which series became active or stopped being, since the last time. Like the
// tracker's purge, the series idle since the cutoff stop being active at once, and the ones a clear left stay counted
// until they are ingested again, as clearing leaves the cost attribution's counts in place.
func (e *Engine) syncCost(cutoffMs int64, now time.Time) {
	e.costMu.Lock()
	defer e.costMu.Unlock()
	sink := e.cost
	if sink == nil {
		return
	}
	for index, state := range e.store.shards {
		state.Lock()
		state.as(phaseCost)
		if t := e.tenant(index); t != nil {
			t.cost = sink
			var builder promlabels.ScratchBuilder
			t.series.forEach(func(entry *seriesEntry) {
				series := &entry.series
				if series.activeCleared {
					return
				}
				active := series.lastIngestedMs >= cutoffMs
				buckets := -1
				if active && series.nativeHistogram {
					buckets = int(series.lastBucketCount)
				}
				switch {
				case active && !series.counted:
					sink.Increment(toPromLabels(entry.labels, &builder), now, buckets)
					series.counted = true
					series.setCountedBucketCount(buckets)
				case !active && series.counted:
					sink.Decrement(toPromLabels(entry.labels, &builder), series.countedBucketCount())
					series.counted = false
					series.setCountedBucketCount(-1)
				case active && series.countedBucketCount() != buckets:
					lbls := toPromLabels(entry.labels, &builder)
					sink.Decrement(lbls, series.countedBucketCount())
					sink.Increment(lbls, now, buckets)
					series.setCountedBucketCount(buckets)
				}
			})
		}
		state.Unlock()
	}
}

// release gives up what the tenant keeps of a series that leaves its memory: its cost attribution, and its native metric
// metadata and resources.
func (t *tenant) release(entry *seriesEntry, builder *promlabels.ScratchBuilder) {
	t.uncount(entry, builder)
	if t.nativeMetadata != nil {
		t.nativeMetadata.drop(&entry.series)
	}
	if t.nativeResources != nil {
		t.nativeResources.drop(&entry.series)
	}
}

// idleCoverage is what the head's emulation covers of the series the engine evicts for being idle: the idle blocks that
// end after the head's min valid time, as forEachIdleEvictedIn reads them. A release site reads them from the home shard
// before it locks a shard, since the home shard is one of those it locks.
type idleCoverage struct {
	blocks  []emulatedBlock
	headMin int64
}

// idleCoverageOf is the coverage of blocks, the home shard's, with headMin, its head's min valid time.
func idleCoverageOf(blocks []emulatedBlock, headMin int64) *idleCoverage {
	c := &idleCoverage{headMin: headMin}
	for _, block := range blocks {
		if block.idleEvicted && block.maxTime > headMin {
			c.blocks = append(c.blocks, block)
		}
	}
	return c
}

// covers reports whether the head's emulation still covers the series with hash, its labels' hash, whose newest sample
// is newest, if it has one: an idle block ending after the head's min time holds it, and it has a sample since then.
func (c *idleCoverage) covers(hash uint64, newest int64, ok bool) bool {
	if c == nil || !ok || newest < c.headMin {
		return false
	}
	for index := range c.blocks {
		if c.blocks[index].holds(hash) {
			return true
		}
	}
	return false
}

// releaseCovered is release, but a series with a resource that coverage covers keeps its resource as an idle record,
// for lookups of its samples while the head's emulation reads them. A nil coverage covers nothing.
func (t *tenant) releaseCovered(entry *seriesEntry, builder *promlabels.ScratchBuilder, coverage *idleCoverage) {
	if m := t.nativeResources; coverage != nil && m != nil && m.has(&entry.series) {
		if newest, ok := m.newestOf(&entry.series); coverage.covers(entry.hash, newest, ok) {
			t.uncount(entry, builder)
			if t.nativeMetadata != nil {
				t.nativeMetadata.drop(&entry.series)
			}
			m.detach(&entry.series, entry.hash, newest)
			return
		}
	}
	t.release(entry, builder)
}

// uncount tells the cost attribution that a series that is leaving the index isn't active any more.
func (t *tenant) uncount(entry *seriesEntry, builder *promlabels.ScratchBuilder) {
	if t.cost == nil || !entry.series.counted {
		return
	}
	t.cost.Decrement(toPromLabels(entry.labels, builder), entry.series.countedBucketCount())
	entry.series.counted = false
}
