// SPDX-License-Identifier: AGPL-3.0-only

package querier

import (
	"context"
	"errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/storage/series"
	"github.com/grafana/mimir/pkg/streaminglabelvalues"
	"github.com/grafana/mimir/pkg/util/limiter"
)

// passThroughQuerier satisfies storage.Querier and mimirSearcher. The search
// methods record which one was called and return a single configured result so
// the test can verify pass-through happened without re-testing the merge logic.
type passThroughQuerier struct {
	searchNamesResults  []storage.SearchResult
	searchValuesResults []storage.SearchResult
	searchValuesName    string
	searchNamesCalls    int
	searchValuesCalls   int
}

func (p *passThroughQuerier) Select(_ context.Context, _ bool, _ *storage.SelectHints, _ ...*labels.Matcher) storage.SeriesSet {
	return storage.EmptySeriesSet()
}
func (p *passThroughQuerier) LabelValues(_ context.Context, _ string, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}
func (p *passThroughQuerier) LabelNames(_ context.Context, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}
func (p *passThroughQuerier) Close() error { return nil }

func (p *passThroughQuerier) SearchLabelNames(_ context.Context, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
	p.searchNamesCalls++
	return storage.NewSearchResultSetFromSlice(p.searchNamesResults, nil)
}

func (p *passThroughQuerier) SearchLabelValues(_ context.Context, name string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
	p.searchValuesCalls++
	p.searchValuesName = name
	return storage.NewSearchResultSetFromSlice(p.searchValuesResults, nil)
}

// nonSearcherQuerier deliberately omits the mimirSearcher methods so we can
// verify the graceful-degradation path through memoryTrackingQuerier.
type nonSearcherQuerier struct{}

func (n *nonSearcherQuerier) Select(_ context.Context, _ bool, _ *storage.SelectHints, _ ...*labels.Matcher) storage.SeriesSet {
	return storage.EmptySeriesSet()
}
func (n *nonSearcherQuerier) LabelValues(_ context.Context, _ string, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}
func (n *nonSearcherQuerier) LabelNames(_ context.Context, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}
func (n *nonSearcherQuerier) Close() error { return nil }

func TestMemoryTrackingQuerier_SearchLabelNames_PassesThrough(t *testing.T) {
	inner := &passThroughQuerier{searchNamesResults: []storage.SearchResult{{Value: "foo", Score: 1.0}}}
	q := &memoryTrackingQuerier{inner: inner}

	rs := q.SearchLabelNames(context.Background(), nil, nil)
	defer rs.Close()
	var got []string
	for rs.Next() {
		got = append(got, rs.At().Value)
	}
	require.NoError(t, rs.Err())
	assert.Equal(t, []string{"foo"}, got)
	assert.Equal(t, 1, inner.searchNamesCalls, "inner.SearchLabelNames must be called exactly once")
}

func TestMemoryTrackingQuerier_SearchLabelValues_PassesThroughLabelName(t *testing.T) {
	inner := &passThroughQuerier{searchValuesResults: []storage.SearchResult{{Value: "prod", Score: 1.0}}}
	q := &memoryTrackingQuerier{inner: inner}

	rs := q.SearchLabelValues(context.Background(), "env", nil, nil)
	defer rs.Close()
	var got []string
	for rs.Next() {
		got = append(got, rs.At().Value)
	}
	require.NoError(t, rs.Err())
	assert.Equal(t, []string{"prod"}, got)
	assert.Equal(t, "env", inner.searchValuesName, "label name must reach inner querier")
	assert.Equal(t, 1, inner.searchValuesCalls)
}

func TestMemoryTrackingQuerier_SearchLabelNames_InnerWithoutSearchReturnsErr(t *testing.T) {
	q := &memoryTrackingQuerier{inner: &nonSearcherQuerier{}}
	rs := q.SearchLabelNames(context.Background(), nil, nil)
	defer rs.Close()
	assert.False(t, rs.Next())
	require.Error(t, rs.Err())
}

func TestMemoryTrackingQuerier_SearchLabelValues_InnerWithoutSearchReturnsErr(t *testing.T) {
	q := &memoryTrackingQuerier{inner: &nonSearcherQuerier{}}
	rs := q.SearchLabelValues(context.Background(), "env", nil, nil)
	defer rs.Close()
	assert.False(t, rs.Next())
	require.Error(t, rs.Err())
}

type deduplicatingSelectQuerier struct {
	selectFn func(ctx context.Context) storage.SeriesSet
}

func (q *deduplicatingSelectQuerier) Select(ctx context.Context, _ bool, _ *storage.SelectHints, _ ...*labels.Matcher) storage.SeriesSet {
	return q.selectFn(ctx)
}

func (q *deduplicatingSelectQuerier) LabelValues(_ context.Context, _ string, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}

func (q *deduplicatingSelectQuerier) LabelNames(_ context.Context, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}

func (q *deduplicatingSelectQuerier) Close() error { return nil }

func TestMemoryTrackingQuerier_Close_ReleasesUnconsumedTrackedLabels(t *testing.T) {
	s1 := series.NewConcreteSeries(labels.FromStrings("__name__", "m", "id", "1"), nil, nil)
	s2 := series.NewConcreteSeries(labels.FromStrings("__name__", "m", "id", "2"), nil, nil)
	s3 := series.NewConcreteSeries(labels.FromStrings("__name__", "m", "id", "3"), nil, nil)
	allSeries := []storage.Series{s1, s2, s3}
	errSelectFailed := errors.New("select limit exceeded")

	tests := map[string]struct {
		selectFn     func(ctx context.Context) storage.SeriesSet
		consumeCount int
		expectErr    error
	}{
		"early stop before exhausting series set": {
			selectFn: func(ctx context.Context) storage.SeriesSet {
				tracker, err := limiter.MemoryConsumptionTrackerFromContext(ctx)
				require.NoError(t, err)
				dedup, err := limiter.SeriesLabelsDeduplicatorFromContext(ctx)
				require.NoError(t, err)
				for _, s := range allSeries {
					_, err := dedup.Deduplicate(s.Labels(), tracker)
					require.NoError(t, err)
				}
				return series.NewConcreteSeriesSetFromUnsortedSeries(allSeries)
			},
			consumeCount: 1,
		},
		"mid-Select error after deduplicating series": {
			selectFn: func(ctx context.Context) storage.SeriesSet {
				tracker, err := limiter.MemoryConsumptionTrackerFromContext(ctx)
				require.NoError(t, err)
				dedup, err := limiter.SeriesLabelsDeduplicatorFromContext(ctx)
				require.NoError(t, err)
				for _, s := range allSeries[:2] {
					_, err := dedup.Deduplicate(s.Labels(), tracker)
					require.NoError(t, err)
				}
				return storage.ErrSeriesSet(errSelectFailed)
			},
			consumeCount: 0,
			expectErr:    errSelectFailed,
		},
		"full consumption with double Close": {
			selectFn: func(ctx context.Context) storage.SeriesSet {
				tracker, err := limiter.MemoryConsumptionTrackerFromContext(ctx)
				require.NoError(t, err)
				dedup, err := limiter.SeriesLabelsDeduplicatorFromContext(ctx)
				require.NoError(t, err)
				for _, s := range allSeries {
					_, err := dedup.Deduplicate(s.Labels(), tracker)
					require.NoError(t, err)
				}
				return series.NewConcreteSeriesSetFromUnsortedSeries(allSeries)
			},
			consumeCount: len(allSeries),
		},
		"manual label memory tracking without deduplicator stays balanced": {
			selectFn: func(ctx context.Context) storage.SeriesSet {
				tracker, err := limiter.MemoryConsumptionTrackerFromContext(ctx)
				require.NoError(t, err)
				for _, s := range allSeries {
					require.NoError(t, tracker.IncreaseMemoryConsumptionForLabels(s.Labels()))
				}
				return series.NewConcreteSeriesSetFromUnsortedSeries(allSeries)
			},
			consumeCount: len(allSeries),
		},
		"mixed manual and deduplicated labels with early stop after manual series": {
			selectFn: func(ctx context.Context) storage.SeriesSet {
				tracker, err := limiter.MemoryConsumptionTrackerFromContext(ctx)
				require.NoError(t, err)
				dedup, err := limiter.SeriesLabelsDeduplicatorFromContext(ctx)
				require.NoError(t, err)
				// s1 is charged manually and sorts first; s2 and s3 are charged through dedup.
				// Stopping after consuming s1 must still release s2 and s3 on Close().
				require.NoError(t, tracker.IncreaseMemoryConsumptionForLabels(s1.Labels()))
				for _, s := range allSeries[1:] {
					_, err := dedup.Deduplicate(s.Labels(), tracker)
					require.NoError(t, err)
				}
				return series.NewConcreteSeriesSetFromUnsortedSeries(allSeries)
			},
			consumeCount: 1,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tracker := limiter.NewMemoryConsumptionTracker(t.Context(), 1<<20, nil, "test query")
			ctx := limiter.AddMemoryTrackerToContext(t.Context(), tracker)

			queryable := NewMemoryTrackingQueryable(storage.QueryableFunc(func(_, _ int64) (storage.Querier, error) {
				return &deduplicatingSelectQuerier{selectFn: tc.selectFn}, nil
			}), prometheus.NewPedanticRegistry())

			q, err := queryable.Querier(0, 1000)
			require.NoError(t, err)

			ss := q.Select(ctx, true, nil)
			for range tc.consumeCount {
				require.True(t, ss.Next())
				_ = ss.At()
			}
			if tc.expectErr != nil {
				require.ErrorIs(t, ss.Err(), tc.expectErr)
			} else {
				require.NoError(t, ss.Err())
			}

			require.NoError(t, q.Close())
			assert.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytes())

			// Closing a second time must be idempotent.
			require.NoError(t, q.Close())
			assert.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytes())
		})
	}
}
