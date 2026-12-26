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
	// For labels tracked by this deduplicator, it decrements the unreleased byte count and returns
	// false if lbls was already released (via MarkReleased or Release) or was never charged, so the
	// caller must not decrease the memory tracker again. For labels not tracked by this deduplicator
	// (e.g. charged manually), it leaves the deduplicator's balance unchanged and returns true.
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

type trackedSeriesLabels struct {
	lbls     labels.Labels
	charged  bool
	released bool
}

type seriesDeduplicator struct {
	uniqueSeriesMx  sync.Mutex
	uniqueSeries    map[uint64]trackedSeriesLabels
	conflictSeries  map[uint64][]trackedSeriesLabels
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
		uniqueSeries:   make(map[uint64]trackedSeriesLabels),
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
	if existing, found := sd.uniqueSeries[fingerprint]; !found {
		// See newLabels for the first time. Track the series limit and its labels memory consumption.
		lbls, charged, err := sd.trackNewLabels(newLabels, tracker)
		if err != nil {
			return labels.EmptyLabels(), err
		}
		sd.uniqueSeries[fingerprint] = trackedSeriesLabels{lbls: lbls, charged: charged}
		return lbls, nil
	} else if labels.Equal(existing.lbls, newLabels) {
		// Already see newLabels before. Deduplicate it by returning existingLabels. No need to increase memory consumption.
		sd.metrics.seriesLabelsDeduplicated.Inc()
		return existing.lbls, nil
	}

	// newLabels' hash conflicted with existingLabels.
	if sd.conflictSeries == nil {
		// Track only second labels' hash conflict onward in this map. The first conflict always in uniqueSeries map.
		sd.conflictSeries = make(map[uint64][]trackedSeriesLabels)
	}
	hashConflictLabels := sd.conflictSeries[fingerprint]
	for _, existingConflicted := range hashConflictLabels {
		// See newLabels before in conflictSeries map, hence just return the existingConflictedLabels.
		// No need to increase memory consumption.
		if labels.Equal(existingConflicted.lbls, newLabels) {
			sd.metrics.seriesLabelsDeduplicated.Inc()
			return existingConflicted.lbls, nil
		}
	}
	// Despite there was a hash conflict, we see newLabels for the first time. Track the series limit and its labels memory consumption.
	lbls, charged, err := sd.trackNewLabels(newLabels, tracker)
	if err != nil {
		return labels.EmptyLabels(), err
	}
	sd.conflictSeries[fingerprint] = append(hashConflictLabels, trackedSeriesLabels{lbls: lbls, charged: charged})
	return lbls, nil
}

func (sd *seriesDeduplicator) trackNewLabels(newLabels labels.Labels, tracker *MemoryConsumptionTracker) (labels.Labels, bool, error) {
	if sd.closed {
		return newLabels, false, nil
	}
	err := tracker.IncreaseMemoryConsumptionForLabels(newLabels)
	if err != nil {
		return labels.EmptyLabels(), false, err
	}
	sd.unreleasedBytes += newLabels.ByteSize()
	return newLabels, true, nil
}

func (sd *seriesDeduplicator) MarkReleased(lbls labels.Labels) bool {
	fingerprint := sd.hashFunc(lbls)

	sd.uniqueSeriesMx.Lock()
	defer sd.uniqueSeriesMx.Unlock()

	if existing, found := sd.uniqueSeries[fingerprint]; found {
		if labels.Equal(existing.lbls, lbls) {
			if sd.closed || !existing.charged || existing.released {
				return false
			}
			existing.released = true
			sd.uniqueSeries[fingerprint] = existing
			sd.unreleasedBytes -= existing.lbls.ByteSize()
			return true
		}

		hashConflictLabels := sd.conflictSeries[fingerprint]
		for i := range hashConflictLabels {
			if labels.Equal(hashConflictLabels[i].lbls, lbls) {
				if sd.closed || !hashConflictLabels[i].charged || hashConflictLabels[i].released {
					return false
				}
				hashConflictLabels[i].released = true
				sd.unreleasedBytes -= hashConflictLabels[i].lbls.ByteSize()
				return true
			}
		}
	}

	// Labels were not tracked by this deduplicator (e.g. charged manually via MemoryConsumptionTracker).
	// Leave unreleasedBytes untouched and let the caller decrease the tracker as usual.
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
