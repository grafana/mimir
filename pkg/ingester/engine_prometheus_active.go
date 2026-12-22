// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"time"

	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/ring"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunks"

	"github.com/grafana/mimir/pkg/costattribution"
	"github.com/grafana/mimir/pkg/ingester/activeseries"
	asmodel "github.com/grafana/mimir/pkg/ingester/activeseries/model"
)

// WAL replay can delete series before the tenant engine is available to userTSDB.
type prometheusSeriesLifecycle struct {
	tsdb.SeriesLifecycleCallback
	tracker *activeseries.ActiveSeries
}

func (l prometheusSeriesLifecycle) PostDeletion(metrics map[chunks.HeadSeriesRef]labels.Labels) {
	l.SeriesLifecycleCallback.PostDeletion(metrics)
	l.tracker.PostDeletion(metrics)
}

func (e *prometheusEngine) reloadActiveSeriesConfig(cfg asmodel.CustomTrackersConfig, cost *costattribution.ActiveSeriesTracker) []string {
	matchersChanged := e.activeSeries.MatchersDiffer(cfg)
	costChanged := e.activeSeries.CostAttributionDiffers(cost)
	if !matchersChanged && !costChanged {
		return nil
	}
	level.Debug(e.logger).Log("msg", "active series config changed, reloading", "matchers_changed", matchersChanged, "cost_attribution_changed", costChanged)
	var oldNames []string
	if matchersChanged {
		oldNames = e.activeSeries.CurrentMatcherNames()
	}
	idx := mustIndex(e.Head())
	defer idx.Close()
	e.activeSeries.ReloadSeriesConfig(asmodel.NewMatchers(cfg), cost, matchersChanged, costChanged, idx)
	return oldNames
}

func (e *prometheusEngine) activeSeriesMatcherNames() []string {
	return e.activeSeries.CurrentMatcherNames()
}

func (e *prometheusEngine) activeSeriesAttributionFailures() float64 {
	return e.activeSeries.ActiveSeriesAttributionFailureCount()
}

func (e *prometheusEngine) deactivateAllSeries() {
	e.activeSeries.Clear()
}

func (e *prometheusEngine) deactivateNonOwnedSeries(owned ring.TokenRanges, nonOwned map[storage.SeriesRef]struct{}) int {
	head := e.Head()
	idx := mustIndex(head)
	defer idx.Close()
	return head.Ownership(owned, func(ref storage.SeriesRef) {
		e.activeSeries.Delete(chunks.HeadSeriesRef(ref), idx)
		if nonOwned != nil {
			nonOwned[ref] = struct{}{}
		}
	})
}

func (e *prometheusEngine) purgeActiveSeries(now time.Time) {
	idx := mustIndex(e.Head())
	e.activeSeries.Purge(now, idx)
	_ = idx.Close()
}

func (e *prometheusEngine) purgeAndCountActiveSeries(now time.Time) int {
	e.purgeActiveSeries(now)
	return e.activeSeriesTotal(now)
}

func (e *prometheusEngine) activeSeriesCounts(now time.Time) activeCounts {
	e.purgeActiveSeries(now)
	total, matching, otlp, histograms, matchingHistograms, buckets, matchingBuckets := e.activeSeries.ActiveWithMatchers()
	counts := activeCounts{Total: total, OTLP: otlp, NativeHistograms: histograms, NativeHistogramBuckets: buckets, Trackers: make([]trackerCounts, len(matching))}
	for i := range matching {
		counts.Trackers[i] = trackerCounts{Total: matching[i], NativeHistograms: matchingHistograms[i], NativeHistogramBuckets: matchingBuckets[i]}
	}
	return counts
}

func (e *prometheusEngine) activeSeriesTotal(time.Time) int {
	total, _, _, _ := e.activeSeries.Active()
	return total
}

func (e *prometheusEngine) activeRefs(time.Time) activeseries.ActiveRefs {
	return e.activeSeries
}
