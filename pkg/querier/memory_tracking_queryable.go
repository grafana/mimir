// SPDX-License-Identifier: AGPL-3.0-only

package querier

import (
	"context"
	"fmt"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/metadata"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"

	querierapi "github.com/grafana/mimir/pkg/querier/api"
	"github.com/grafana/mimir/pkg/storage/series"
	"github.com/grafana/mimir/pkg/streaminglabelvalues"
	"github.com/grafana/mimir/pkg/util/limiter"
)

// NewMemoryTrackingQueryable creates a new MemoryTrackingQueryable that wraps the given queryable.
func NewMemoryTrackingQueryable(inner storage.Queryable, reg prometheus.Registerer) storage.Queryable {
	return &MemoryTrackingQueryable{
		inner:   inner,
		metrics: limiter.NewSeriesDeduplicatorMetrics(reg),
	}
}

// MemoryTrackingQueryable wraps a storage.Queryable to add memory tracking and
// label deduplication in a MemoryTrackingQuerier.
type MemoryTrackingQueryable struct {
	inner   storage.Queryable
	metrics *limiter.SeriesDeduplicatorMetrics
}

func (q *MemoryTrackingQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	querier, err := q.inner.Querier(mint, maxt)
	if err != nil {
		return nil, err
	}
	return &memoryTrackingQuerier{inner: querier, metrics: q.metrics}, nil
}

type trackedSelectLabels struct {
	deduplicator limiter.SeriesLabelsDeduplicator
	tracker      *limiter.MemoryConsumptionTracker
}

type memoryTrackingQuerier struct {
	inner   storage.Querier
	metrics *limiter.SeriesDeduplicatorMetrics

	mtx           sync.Mutex
	closed        bool
	trackedSelect []trackedSelectLabels
}

func (q *memoryTrackingQuerier) Select(ctx context.Context, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	memoryTracker, err := limiter.MemoryConsumptionTrackerFromContext(ctx)
	if err != nil {
		return storage.ErrSeriesSet(err)
	}

	deduplicator := limiter.NewSeriesLabelsDeduplicator(q.metrics)
	q.mtx.Lock()
	if q.closed {
		// Querier was already closed before this Select started; prevent tracking new label bytes.
		deduplicator.Release(memoryTracker)
	} else {
		q.trackedSelect = append(q.trackedSelect, trackedSelectLabels{
			deduplicator: deduplicator,
			tracker:      memoryTracker,
		})
	}
	q.mtx.Unlock()

	ctx = limiter.ContextWithSeriesLabelsDeduplicator(ctx, deduplicator)

	return series.NewMemoryTrackingSeriesSetWithDeduplicator(q.inner.Select(ctx, sortSeries, hints, matchers...), memoryTracker, deduplicator)
}

func (q *memoryTrackingQuerier) LabelValues(ctx context.Context, name string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return q.inner.LabelValues(ctx, name, hints, matchers...)
}

func (q *memoryTrackingQuerier) LabelNames(ctx context.Context, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return q.inner.LabelNames(ctx, hints, matchers...)
}

// SearchLabelNames passes through to the inner querier's mimirSearcher
// implementation. No memory tracking is applied to label search — the
// streaming SearchResultSet caps memory at the per-tenant Limit via the
// merge tree, so wrapping each emitted Value in a tracker would be
// redundant work on the hot path.
func (q *memoryTrackingQuerier) SearchLabelNames(ctx context.Context, params *streaminglabelvalues.Params, hints *storage.SearchHints, matchers ...*labels.Matcher) storage.SearchResultSet {
	s, ok := q.inner.(mimirSearcher)
	if !ok {
		return storage.ErrSearchResultSet(fmt.Errorf("inner querier %T does not implement search", q.inner))
	}
	return s.SearchLabelNames(ctx, params, hints, matchers...)
}

// SearchLabelValues mirrors SearchLabelNames; see that docstring for rationale.
func (q *memoryTrackingQuerier) SearchLabelValues(ctx context.Context, name string, params *streaminglabelvalues.Params, hints *storage.SearchHints, matchers ...*labels.Matcher) storage.SearchResultSet {
	s, ok := q.inner.(mimirSearcher)
	if !ok {
		return storage.ErrSearchResultSet(fmt.Errorf("inner querier %T does not implement search", q.inner))
	}
	return s.SearchLabelValues(ctx, name, params, hints, matchers...)
}

// FetchMetricMetadata passes through to the inner querier's metadata fetcher.
func (q *memoryTrackingQuerier) FetchMetricMetadata(ctx context.Context, names []string, matcherSets [][]*labels.Matcher) (map[string]metadata.Metadata, error) {
	f, ok := q.inner.(querierapi.MetricMetadataFetcher)
	if !ok {
		return nil, fmt.Errorf("inner querier %T does not support metric metadata fetch", q.inner)
	}
	return f.FetchMetricMetadata(ctx, names, matcherSets)
}

func (q *memoryTrackingQuerier) Close() error {
	err := q.inner.Close()

	q.mtx.Lock()
	q.closed = true
	tracked := q.trackedSelect
	q.trackedSelect = nil
	q.mtx.Unlock()

	for _, t := range tracked {
		t.deduplicator.Release(t.tracker)
	}

	return err
}
