// SPDX-License-Identifier: AGPL-3.0-only

package limiter

import (
	"context"
	"errors"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/prometheus/model/labels"
)

type seriesDeduplicatorCtxKey struct{}

var (
	sdCtxKey = seriesDeduplicatorCtxKey{}
)

// SeriesLabelsDeduplicator is used to deduplicate series and track the unique series memory consumption.
type SeriesLabelsDeduplicator interface {
	Deduplicate(newLabels labels.Labels, tracker *MemoryConsumptionTracker) (labels.Labels, error)
	// MarkReleased records that lbls has been consumed from the resulting SeriesSet.
	// It returns false if Release has already been called, in which case the caller must not
	// decrease the memory tracker again for lbls.
	MarkReleased(lbls labels.Labels) bool
	// Release decreases tracker for any tracked label bytes that were not already consumed via MarkReleased.
	// Calling Release multiple times is a no-op.
	Release(tracker *MemoryConsumptionTracker)
}

type SeriesDeduplicatorMetrics struct {
	seriesLabelsTotal        prometheus.Counter
	seriesLabelsDeduplicated prometheus.Counter
}

// NewSeriesDeduplicatorMetrics creates metrics for series label deduplication.
func NewSeriesDeduplicatorMetrics(reg prometheus.Registerer) *SeriesDeduplicatorMetrics {
	return &SeriesDeduplicatorMetrics{
		seriesLabelsTotal: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "cortex_querier_labels_deduplicator_processed_total",
			Help: "Total number of series labels processed by the deduplicator, including both unique and duplicate series.",
		}),
		seriesLabelsDeduplicated: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "cortex_querier_labels_deduplicator_deduplicated_total",
			Help: "Number of series labels that were deduplicated by reusing existing labels instead of creating new ones.",
		}),
	}
}

type seriesDeduplicator struct {
	uniqueSeriesMx  sync.Mutex
	uniqueSeries    map[uint64]labels.Labels
	conflictSeries  map[uint64][]labels.Labels
	unreleasedBytes uint64
	closed          bool

	// hashFunc as a function so that we can override in test.
	hashFunc func(labels.Labels) uint64

	metrics *SeriesDeduplicatorMetrics
}

// NewSeriesLabelsDeduplicator creates a new SeriesLabelsDeduplicator with the given shared metrics.
func NewSeriesLabelsDeduplicator(metrics *SeriesDeduplicatorMetrics) SeriesLabelsDeduplicator {
	return &seriesDeduplicator{
		uniqueSeriesMx: sync.Mutex{},
		uniqueSeries:   make(map[uint64]labels.Labels),
		hashFunc:       func(l labels.Labels) uint64 { return l.Hash() },
		metrics:        metrics,
	}
}

// ContextWithSeriesLabelsDeduplicator adds the provided SeriesLabelsDeduplicator to the context.
func ContextWithSeriesLabelsDeduplicator(ctx context.Context, sd SeriesLabelsDeduplicator) context.Context {
	return context.WithValue(ctx, sdCtxKey, sd)
}

// ContextWithNewSeriesLabelsDeduplicator adds a new SeriesLabelsDeduplicator to the context.
func ContextWithNewSeriesLabelsDeduplicator(ctx context.Context, metrics *SeriesDeduplicatorMetrics) context.Context {
	return ContextWithSeriesLabelsDeduplicator(ctx, NewSeriesLabelsDeduplicator(metrics))
}

func SeriesLabelsDeduplicatorFromContext(ctx context.Context) (SeriesLabelsDeduplicator, error) {
	sd, ok := ctx.Value(sdCtxKey).(SeriesLabelsDeduplicator)
	if !ok {
		return nil, errors.New("no series deduplicator in context")
	}
	return sd, nil
}

// Deduplicate checks if the given series has been seen before in this deduplicator's scope.
// If it's a duplicate, it returns the previously seen labels.
// If it's new, it returns the passed newLabels.
//
// This method handles hash collisions by checking label equality even when hashes match.
func (sd *seriesDeduplicator) Deduplicate(newLabels labels.Labels, tracker *MemoryConsumptionTracker) (labels.Labels, error) {
	fingerprint := sd.hashFunc(newLabels)

	sd.uniqueSeriesMx.Lock()
	defer sd.uniqueSeriesMx.Unlock()

	sd.metrics.seriesLabelsTotal.Inc()

	// Check if we've seen this hash before.
	if existingLabels, found := sd.uniqueSeries[fingerprint]; !found {
		// See newLabels for the first time. Track the series limit and its labels memory consumption.
		sd.uniqueSeries[fingerprint] = newLabels
		return sd.trackNewLabels(newLabels, tracker)
	} else if labels.Equal(existingLabels, newLabels) {
		// Already see newLabels before. Deduplicate it by returning existingLabels. No need to increase memory consumption.
		sd.metrics.seriesLabelsDeduplicated.Inc()
		return existingLabels, nil
	}

	// newLabels' hash conflicted with existingLabels.
	if sd.conflictSeries == nil {
		// Track only second labels' hash conflict onward in this map. The first conflict always in uniqueSeries map.
		sd.conflictSeries = make(map[uint64][]labels.Labels)
	}
	hashConflictLabels := sd.conflictSeries[fingerprint]
	for _, existingConflictedLabels := range hashConflictLabels {
		// See newLabels before in conflictSeries map, hence just return the existingConflictedLabels.
		// No need to increase memory consumption.
		if labels.Equal(existingConflictedLabels, newLabels) {
			sd.metrics.seriesLabelsDeduplicated.Inc()
			return existingConflictedLabels, nil
		}
	}
	// Despite there was a hash conflict, we see newLabels for the first time. Track the series limit and its labels memory consumption.
	sd.conflictSeries[fingerprint] = append(hashConflictLabels, newLabels)
	return sd.trackNewLabels(newLabels, tracker)
}

func (sd *seriesDeduplicator) trackNewLabels(newLabels labels.Labels, tracker *MemoryConsumptionTracker) (labels.Labels, error) {
	if sd.closed {
		return newLabels, nil
	}
	err := tracker.IncreaseMemoryConsumptionForLabels(newLabels)
	if err != nil {
		return labels.EmptyLabels(), err
	}
	sd.unreleasedBytes += newLabels.ByteSize()
	return newLabels, nil
}

func (sd *seriesDeduplicator) MarkReleased(lbls labels.Labels) bool {
	sd.uniqueSeriesMx.Lock()
	defer sd.uniqueSeriesMx.Unlock()

	if sd.closed {
		return false
	}

	b := lbls.ByteSize()
	if b <= sd.unreleasedBytes {
		sd.unreleasedBytes -= b
	} else {
		sd.unreleasedBytes = 0
	}
	return true
}

func (sd *seriesDeduplicator) Release(tracker *MemoryConsumptionTracker) {
	sd.uniqueSeriesMx.Lock()
	defer sd.uniqueSeriesMx.Unlock()

	if sd.closed {
		return
	}
	sd.closed = true
	if sd.unreleasedBytes > 0 {
		tracker.DecreaseMemoryConsumption(sd.unreleasedBytes, Labels)
		sd.unreleasedBytes = 0
	}
}
