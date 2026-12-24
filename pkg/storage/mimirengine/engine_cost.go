// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"time"

	promlabels "github.com/prometheus/prometheus/model/labels"
)

// CostAttribution is told which series are active, by their labels, as Mimir's cost attribution counts them. It is
// the ingester's tracker, which this replaces for counting by the series the engine has already. The shards report to
// it concurrently.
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

// costBuckets is the native histogram bucket count the cost attribution has for the series as of the cutoff, -1 for
// one that isn't a native histogram, and whether the series is active for it. Like the tracker's purge, the series
// idle since the cutoff stop being active at once, and the ones a clear left stay counted until they are ingested
// again, as clearing leaves the cost attribution's counts in place.
func (s *Series) costBuckets(cutoffMs int64) (buckets int, active bool) {
	active = s.lastIngestedMs >= cutoffMs
	if active && s.nativeHistogram {
		return int(s.lastBucketCount), true
	}
	return -1, active
}

// costChanged reports whether the cost attribution has to be told about the series as of the cutoff, which reading
// it under the shard's read lock finds, so that reporting it takes the write lock for the few series that changed.
func (s *Series) costChanged(cutoffMs int64) bool {
	if s.activeCleared {
		return false
	}
	buckets, active := s.costBuckets(cutoffMs)
	return active != s.counted || active && s.countedBucketCount() != buckets
}

// syncCost tells the cost attribution which of the series that costChanged found became active or stopped being,
// since the last time. It holds the shard's write lock, as the series may have changed since.
func (t *tenant) syncCost(entry *seriesEntry, cutoffMs int64, now time.Time, builder *promlabels.ScratchBuilder) {
	series := &entry.series
	if series.activeCleared {
		return
	}
	buckets, active := series.costBuckets(cutoffMs)
	switch {
	case active && !series.counted:
		t.cost.Increment(toPromLabels(entry.labels, builder), now, buckets)
		series.counted = true
		series.setCountedBucketCount(buckets)
	case !active && series.counted:
		t.cost.Decrement(toPromLabels(entry.labels, builder), series.countedBucketCount())
		series.counted = false
		series.setCountedBucketCount(-1)
	case active && series.countedBucketCount() != buckets:
		lbls := toPromLabels(entry.labels, builder)
		t.cost.Decrement(lbls, series.countedBucketCount())
		t.cost.Increment(lbls, now, buckets)
		series.setCountedBucketCount(buckets)
	}
}

// uncount tells the cost attribution that a series that is leaving the index isn't active any more.
func (t *tenant) uncount(entry *seriesEntry, builder *promlabels.ScratchBuilder) {
	if t.cost == nil || !entry.series.counted {
		return
	}
	t.cost.Decrement(toPromLabels(entry.labels, builder), entry.series.countedBucketCount())
	entry.series.counted = false
}
