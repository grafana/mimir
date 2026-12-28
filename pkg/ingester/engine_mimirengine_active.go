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
	"github.com/grafana/mimir/pkg/mimirpb"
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
	return h.IndexAt(h.activeCutoffMs(time.Now())), nil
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
	batch := newActiveSeriesBatch(stream, histograms)
	defer batch.release()
	if err := idx.ActiveSeriesMatching(ctx, matchers, histograms, batch.add); err != nil {
		return fmt.Errorf("error listing active series: %w", err)
	}
	return batch.flush()
}

var activeSeriesBatchPool = sync.Pool{New: func() any { return &activeSeriesBatch{} }}

type activeSeriesBatch struct {
	stream     client.Ingester_ActiveSeriesServer
	histograms bool
	size       int
	resp       client.ActiveSeriesResponse
	labels     []mimirpb.LabelAdapter
	metrics    []mimirpb.Metric
}

func newActiveSeriesBatch(stream client.Ingester_ActiveSeriesServer, histograms bool) *activeSeriesBatch {
	b := activeSeriesBatchPool.Get().(*activeSeriesBatch)
	b.stream = stream
	b.histograms = histograms
	return b
}

func (b *activeSeriesBatch) add(labels []mimirpb.LabelAdapter, buckets int) error {
	size := (&mimirpb.Metric{Labels: labels}).Size()
	if b.histograms {
		size += 8
	}
	if b.size+size > activeSeriesMaxSizeBytes {
		if err := b.flush(); err != nil {
			return err
		}
	}

	// The caller may reuse the label slice as soon as add returns.
	start := len(b.labels)
	b.labels = append(b.labels, labels...)
	b.metrics = append(b.metrics, mimirpb.Metric{Labels: b.labels[start:len(b.labels):len(b.labels)]})
	b.resp.Metric = append(b.resp.Metric, &b.metrics[len(b.metrics)-1])
	if b.histograms {
		b.resp.BucketCount = append(b.resp.BucketCount, uint64(buckets))
	}
	b.size += size
	return nil
}

func (b *activeSeriesBatch) flush() error {
	if len(b.resp.Metric) == 0 {
		return nil
	}
	if err := client.SendActiveSeriesResponse(b.stream, &b.resp); err != nil {
		return fmt.Errorf("error sending response: %w", err)
	}
	b.reset()
	return nil
}

func (b *activeSeriesBatch) reset() {
	// A shorter next batch must not keep the previous tenant's labels alive.
	clear(b.resp.Metric)
	clear(b.metrics)
	clear(b.labels)
	b.resp.Metric = b.resp.Metric[:0]
	b.resp.BucketCount = b.resp.BucketCount[:0]
	b.metrics = b.metrics[:0]
	b.labels = b.labels[:0]
	b.size = 0
}

func (b *activeSeriesBatch) release() {
	if cap(b.labels) > activeSeriesMaxSizeBytes/8 {
		return
	}
	b.reset()
	b.stream = nil
	activeSeriesBatchPool.Put(b)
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
