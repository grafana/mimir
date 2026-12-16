// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"go.uber.org/atomic"

	"github.com/grafana/mimir/pkg/costattribution"
	"github.com/grafana/mimir/pkg/ingester/activeseries"
	asmodel "github.com/grafana/mimir/pkg/ingester/activeseries/model"
)

// activeSeriesHead is implemented by an engine that keeps which series are active in its series, from the samples it
// ingests, so the ingester's tracker, a map of every series, isn't needed to answer for it.
type activeSeriesHead interface {
	engineHead

	// ActiveSeries counts the series ingested at or after the cutoff.
	ActiveSeries(cutoff time.Time) activeCounts
	// SetActiveTrackers sets the custom trackers that ActiveSeries counts by.
	SetActiveTrackers(matchers *asmodel.Matchers)
	// SetCostAttribution sets where the series that are active are reported, by their labels, when ActiveSeries
	// is called: Increment for a series that became active and Decrement for one that isn't any more, so a tenant
	// with cost attribution doesn't need the tracker either. A nil sink stops the reports.
	SetCostAttribution(sink costAttributionSink)
	// DeactivateSeries makes the series inactive until their next samples, and DeactivateAll all of them.
	DeactivateSeries(refs []storage.SeriesRef)
	DeactivateAll()
	// ActiveRefs tells which series were ingested at or after the cutoff.
	ActiveRefs(cutoff time.Time) activeseries.ActiveRefs
}

// costAttributionSink is what an engine reports the active series to, which cost attribution's tracker is.
type costAttributionSink interface {
	// Increment is for a series that became active, with its native histogram bucket count or -1.
	Increment(lbls labels.Labels, now time.Time, nativeHistogramBucketNum int)
	// Decrement is for one that isn't active any more, with the bucket count it was incremented with.
	Decrement(lbls labels.Labels, nativeHistogramBucketNum int)
}

// setCostAttribution makes the engine report the tenant's active series to the cost attribution tracker, or stop.
func (u *userTSDB) setCostAttribution(tracker *costattribution.ActiveSeriesTracker) {
	if tracker == nil {
		u.nativeActive.SetCostAttribution(nil)
		return
	}
	u.nativeActive.SetCostAttribution(tracker)
}

// activeCounts are the active series, in all and by custom tracker, in the order of the trackers.
type activeCounts struct {
	Total, OTLP, NativeHistograms, NativeHistogramBuckets int
	Trackers                                              []trackerCounts
}

type trackerCounts struct {
	Total, NativeHistograms, NativeHistogramBuckets int
}

type activeSeriesTracking interface {
	purgeAndCountActiveSeries(now time.Time) int
	activeSeriesCounts(now time.Time) activeCounts
	activeSeriesTotal(now time.Time) int
	activeRefs(now time.Time) activeseries.ActiveRefs
}

// WAL replay can call PostDeletion before the engine opens.
func (opts tenantEngineOpenOptions) initActiveSeries() *asmodel.Matchers {
	u := opts.userDB
	matchers := asmodel.NewMatchers(opts.limits.ActiveSeriesCustomTrackersConfig(u.userID))
	u.activeSeries = activeseries.NewActiveSeries(matchers, u.cfg.ActiveSeriesMetrics.IdleTimeout, opts.costTracker)
	return matchers
}

func (u *userTSDB) initNativeActiveSeries(head activeSeriesHead, matchers *asmodel.Matchers) {
	u.nativeActive = head
	head.SetActiveTrackers(matchers)
	u.setCostAttribution(u.activeSeries.CostAttributionTracker())
	if u.cfg.ActiveSeriesMetrics.Enabled {
		u.activeSeriesTracking = &headActiveSeries{head: head, idleTimeout: u.cfg.ActiveSeriesMetrics.IdleTimeout}
		return
	}
	// Disabled metrics must yield empty reads even if the head records activity.
	u.activeSeriesTracking = trackerActiveSeries{head: head, tracker: u.activeSeries}
}

func (u *userTSDB) reloadActiveSeriesConfig(matchers *asmodel.Matchers, cost *costattribution.ActiveSeriesTracker, matchersChanged, costChanged bool) {
	idx := mustIndex(u.Head())
	u.activeSeries.ReloadSeriesConfig(matchers, cost, matchersChanged, costChanged, idx)
	_ = idx.Close()
	if u.nativeActive == nil {
		return
	}
	if matchersChanged {
		u.nativeActive.SetActiveTrackers(matchers)
	}
	if costChanged {
		u.setCostAttribution(cost)
	}
}

func (u *userTSDB) deactivateAllSeries() {
	u.activeSeries.Clear()
	if u.nativeActive != nil {
		u.nativeActive.DeactivateAll()
	}
}

func (u *userTSDB) deactivateNonOwnedSeries(head engineHead, nonOwned map[storage.SeriesRef]struct{}) int {
	if u.nativeActive != nil {
		// Defer head mutations until Ownership releases its locks.
		var refs []storage.SeriesRef
		count := head.Ownership(u.ownedTokenRanges, func(ref storage.SeriesRef) {
			refs = append(refs, ref)
			if nonOwned != nil {
				nonOwned[ref] = struct{}{}
			}
		})
		if len(refs) > 0 {
			u.nativeActive.DeactivateSeries(refs)
		}
		return count
	}

	idx := mustIndex(head)
	defer idx.Close()
	return head.Ownership(u.ownedTokenRanges, func(ref storage.SeriesRef) {
		u.activeSeries.Delete(chunks.HeadSeriesRef(ref), idx)
		if nonOwned != nil {
			nonOwned[ref] = struct{}{}
		}
	})
}

type trackerActiveSeries struct {
	head    engineHead
	tracker *activeseries.ActiveSeries
}

func (t trackerActiveSeries) purge(now time.Time) {
	idx := mustIndex(t.head)
	t.tracker.Purge(now, idx)
	_ = idx.Close()
}

func (t trackerActiveSeries) purgeAndCountActiveSeries(now time.Time) int {
	t.purge(now)
	return t.activeSeriesTotal(now)
}

func (t trackerActiveSeries) activeSeriesCounts(now time.Time) activeCounts {
	t.purge(now)
	total, matching, otlp, histograms, matchingHistograms, buckets, matchingBuckets := t.tracker.ActiveWithMatchers()
	counts := activeCounts{Total: total, OTLP: otlp, NativeHistograms: histograms, NativeHistogramBuckets: buckets, Trackers: make([]trackerCounts, len(matching))}
	for i := range matching {
		counts.Trackers[i] = trackerCounts{Total: matching[i], NativeHistograms: matchingHistograms[i], NativeHistogramBuckets: matchingBuckets[i]}
	}
	return counts
}

func (t trackerActiveSeries) activeSeriesTotal(time.Time) int {
	total, _, _, _ := t.tracker.Active()
	return total
}

func (t trackerActiveSeries) activeRefs(time.Time) activeseries.ActiveRefs {
	return t.tracker
}

type headActiveSeries struct {
	head        activeSeriesHead
	idleTimeout time.Duration
	activeAsOf  atomic.Int64
}

// Keep idle series visible until the next purge, matching the tracker.
func (h *headActiveSeries) activeCutoff(now time.Time) time.Time {
	if asOf := h.activeAsOf.Load(); asOf != 0 {
		now = time.Unix(0, asOf)
	}
	return now.Add(-h.idleTimeout)
}

func (h *headActiveSeries) purgeAndCountActiveSeries(now time.Time) int {
	return h.activeSeriesCounts(now).Total
}

func (h *headActiveSeries) activeSeriesCounts(now time.Time) activeCounts {
	// An earlier purge must not bring back series that already expired.
	for asOf := h.activeAsOf.Load(); now.UnixNano() > asOf && !h.activeAsOf.CompareAndSwap(asOf, now.UnixNano()); {
		asOf = h.activeAsOf.Load()
	}
	return h.head.ActiveSeries(h.activeCutoff(now))
}

func (h *headActiveSeries) activeSeriesTotal(now time.Time) int {
	return h.head.ActiveSeries(h.activeCutoff(now)).Total
}

func (h *headActiveSeries) activeRefs(now time.Time) activeseries.ActiveRefs {
	return h.head.ActiveRefs(h.activeCutoff(now))
}
