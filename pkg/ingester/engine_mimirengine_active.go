// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/grafana/dskit/ring"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"go.uber.org/atomic"

	"github.com/grafana/mimir/pkg/costattribution"
	"github.com/grafana/mimir/pkg/ingester/activeseries"
	asmodel "github.com/grafana/mimir/pkg/ingester/activeseries/model"
	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/storage/mimirengine"
)

type mimirengineHead struct {
	*mimirengine.Engine
	idleTimeout time.Duration
	activeAsOf  atomic.Int64
	enabled     bool
	mu          sync.RWMutex
	matchers    *asmodel.Matchers
	cost        *costattribution.ActiveSeriesTracker
}

func (h *mimirengineHead) reloadActiveSeriesConfig(cfg asmodel.CustomTrackersConfig, cost *costattribution.ActiveSeriesTracker) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var old []string
	if h.matchers == nil || h.matchers.Config().String() != cfg.String() {
		if h.matchers != nil {
			old = h.matchers.MatcherNames()
		}
		h.matchers = asmodel.NewMatchers(cfg)
		h.setActiveTrackers(h.matchers)
	}
	if h.cost != cost {
		h.cost = cost
		if cost == nil {
			// A typed nil would still receive attribution calls.
			h.SetCostAttribution(nil)
		} else {
			h.SetCostAttribution(cost)
		}
	}
	return old
}

func (h *mimirengineHead) activeSeriesMatcherNames() []string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.matchers.MatcherNames()
}

// Attribution reads labels directly from each series, so no index lookup can fail.
func (h *mimirengineHead) activeSeriesAttributionFailures() float64 { return 0 }

func (h *mimirengineHead) deactivateAllSeries() { h.DeactivateAll() }

func (h *mimirengineHead) deactivateNonOwnedSeries(owned ring.TokenRanges, nonOwned map[storage.SeriesRef]struct{}) int {
	// Defer head mutations until Ownership releases its locks.
	var refs []storage.SeriesRef
	count := h.Ownership(owned, func(ref storage.SeriesRef) {
		refs = append(refs, ref)
		if nonOwned != nil {
			nonOwned[ref] = struct{}{}
		}
	})
	if len(refs) > 0 {
		h.DeactivateSeries(refs)
	}
	return count
}

// Keep idle series visible until the next purge, matching the tracker.
func (h *mimirengineHead) activeCutoffMs(now time.Time) int64 {
	if !h.enabled {
		return math.MaxInt64
	}
	if asOf := h.activeAsOf.Load(); asOf != 0 {
		now = time.Unix(0, asOf)
	}
	return now.Add(-h.idleTimeout).UnixMilli()
}

func (h *mimirengineHead) purgeAndCountActiveSeries(now time.Time) int {
	return h.activeSeriesCounts(now).Total
}

func (h *mimirengineHead) activeSeriesCounts(now time.Time) activeCounts {
	// An earlier purge must not bring back series that already expired.
	for asOf := h.activeAsOf.Load(); now.UnixNano() > asOf && !h.activeAsOf.CompareAndSwap(asOf, now.UnixNano()); {
		asOf = h.activeAsOf.Load()
	}
	return h.countActiveSeries(h.activeCutoffMs(now))
}

func (h *mimirengineHead) activeSeriesTotal(now time.Time) int {
	return h.countActiveSeries(h.activeCutoffMs(now)).Total
}

func (h *mimirengineHead) activeRefs(now time.Time) activeseries.ActiveRefs {
	return activeRefs{h.Engine, h.activeCutoffMs(now)}
}

func (h *mimirengineHead) Index() (tsdb.IndexReader, error) {
	idx := h.IndexAt(h.activeCutoffMs(time.Now()))
	var _ activeSeriesIndex = idx
	var _ activeLabelValueIndex = idx
	var _ nativeMatchersIndex = idx
	return idx, nil
}

func (h *mimirengineHead) countActiveSeries(cutoffMs int64) activeCounts {
	if !h.enabled {
		return activeCounts{Trackers: make([]trackerCounts, len(h.activeSeriesMatcherNames()))}
	}
	counts := h.ActiveSeries(cutoffMs)
	out := activeCounts{Total: int(counts.Total), OTLP: int(counts.OTLP), NativeHistograms: int(counts.NativeHistograms), NativeHistogramBuckets: int(counts.NativeHistogramBuckets), Trackers: make([]trackerCounts, len(counts.Trackers))}
	for i, tracker := range counts.Trackers {
		out.Trackers[i] = trackerCounts{Total: int(tracker.Total), NativeHistograms: int(tracker.NativeHistograms), NativeHistogramBuckets: int(tracker.NativeHistogramBuckets)}
	}
	return out
}

func (h *mimirengineHead) setActiveTrackers(matchers *asmodel.Matchers) {
	names := matchers.MatcherNames()
	h.SetActiveTrackers(mimirengine.ActiveTrackers{Count: len(names), Match: func(lset labels.Labels) []uint16 {
		matches := matchers.Matches(lset)
		out := make([]uint16, matches.Len())
		for i := range out {
			out[i] = matches.Get(i)
		}
		return out
	}})
}

// activeRefs answers for the series of an engine that were ingested at or after a time.
type activeRefs struct {
	engine   *mimirengine.Engine
	cutoffMs int64
}

func (a activeRefs) ContainsRef(ref storage.SeriesRef) bool {
	active, _, _ := a.engine.IsActive(ref, a.cutoffMs)
	return active
}

func (a activeRefs) NativeHistogramBuckets(ref storage.SeriesRef) (int, bool) {
	active, buckets, histogram := a.engine.IsActive(ref, a.cutoffMs)
	return buckets, active && histogram
}

func (e mimirengineEngine) queryActiveSeries(ctx context.Context, matchers []*labels.Matcher, histograms bool, stream client.Ingester_ActiveSeriesServer) error {
	idx := e.IndexAt(e.activeCutoffMs(time.Now()))
	defer idx.Close()
	if !hasShardMatcher(matchers) {
		batch := newActiveSeriesBatch(stream, histograms)
		defer batch.release()
		if err := idx.ActiveSeriesMatching(ctx, matchers, histograms, batch.add); err != nil {
			return fmt.Errorf("error listing active series: %w", err)
		}
		return batch.flush()
	}
	return queryActiveSeriesFromIndex(ctx, e, idx, matchers, histograms, stream)
}

func (e mimirengineEngine) queryLabelNamesAndValues(matchers []*labels.Matcher, activeOnly bool, stream client.Ingester_LabelNamesAndValuesServer) error {
	idx := e.IndexAt(e.activeCutoffMs(time.Now()))
	defer idx.Close()
	return labelNamesAndValues(idx, matchers, labelNamesAndValuesTargetSizeBytes, stream, func(name, value string) (bool, error) {
		if !activeOnly {
			return true, nil
		}
		return idx.IsLabelValueActive(stream.Context(), name, value)
	})
}

func (e mimirengineEngine) queryLabelValuesCardinality(names []string, matchers []*labels.Matcher, activeOnly bool, stream client.Ingester_LabelValuesCardinalityServer) error {
	idx := e.IndexAt(e.activeCutoffMs(time.Now()))
	defer idx.Close()
	counts, err := idx.LabelValuesCounts(stream.Context(), names, matchers, activeOnly)
	if err != nil {
		return err
	}
	return sendLabelValuesCounts(names, counts, labelValuesCardinalityTargetSizeBytes, stream)
}

func sendLabelValuesCounts(names []string, counts map[string]map[string]uint64, threshold int, stream client.Ingester_LabelValuesCardinalityServer) error {
	var items []*client.LabelValueSeriesCount
	size := 0
	for _, name := range names {
		if err := stream.Context().Err(); err != nil {
			return err
		}
		var item *client.LabelValueSeriesCount
		for value, count := range counts[name] {
			if count == 0 {
				continue
			}
			if item == nil {
				item = &client.LabelValueSeriesCount{LabelName: name, LabelValueSeries: make(map[string]uint64)}
				items = append(items, item)
			}
			item.LabelValueSeries[value] = count
			size += len(value)
			if size < threshold {
				continue
			}
			if err := client.SendLabelValuesCardinalityResponse(stream, &client.LabelValuesCardinalityResponse{Items: items}); err != nil {
				return err
			}
			items, item, size = nil, nil, 0
		}
	}
	if len(items) > 0 {
		return client.SendLabelValuesCardinalityResponse(stream, &client.LabelValuesCardinalityResponse{Items: items})
	}
	return nil
}
