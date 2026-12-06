// SPDX-License-Identifier: AGPL-3.0-only

package selectors

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/grafana/dskit/httpgrpc"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/util/annotations"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/storage/series"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
)

func TestSeriesList_BasicListOperations(t *testing.T) {
	list := newSeriesList(limiter.NewUnlimitedMemoryConsumptionTracker(context.Background()))
	require.Equal(t, 0, list.Len())

	series1 := mockSeries{labels.FromStrings("series", "1")}
	series2 := mockSeries{labels.FromStrings("series", "2")}
	series3 := mockSeries{labels.FromStrings("series", "3")}
	series4 := mockSeries{labels.FromStrings("series", "4")}

	list.Add(series1)
	requireSeriesListContents(t, list, series1)

	list.Add(series2)
	list.Add(series3)
	list.Add(series4)
	requireSeriesListContents(t, list, series1, series2, series3, series4)

	require.Equal(t, series1, list.Pop())
	require.Equal(t, series2, list.Pop())
	require.Equal(t, series3, list.Pop())
	require.Equal(t, series4, list.Pop())

	list.Close()
}

func TestSeriesList_OperationsNearBatchBoundaries(t *testing.T) {
	cases := []int{
		seriesBatchSize - 1,
		seriesBatchSize,
		seriesBatchSize + 1,
		(seriesBatchSize * 2) - 1,
		seriesBatchSize * 2,
		(seriesBatchSize * 2) + 1,
	}

	ctx := context.Background()

	for _, seriesCount := range cases {
		t.Run(fmt.Sprintf("N=%v", seriesCount), func(t *testing.T) {
			list := newSeriesList(limiter.NewUnlimitedMemoryConsumptionTracker(ctx))

			seriesAdded := make([]storage.Series, 0, seriesCount)

			for i := 0; i < seriesCount; i++ {
				s := mockSeries{labels.FromStrings("series", strconv.Itoa(i))}
				list.Add(s)
				seriesAdded = append(seriesAdded, s)
			}

			requireSeriesListContents(t, list, seriesAdded...)

			seriesPopped := make([]storage.Series, 0, seriesCount)

			for i := 0; i < seriesCount; i++ {
				seriesPopped = append(seriesPopped, list.Pop())
			}

			require.Equal(t, seriesAdded, seriesPopped)
		})
	}
}

func requireSeriesListContents(t *testing.T, list *seriesList, series ...storage.Series) {
	require.Equal(t, len(series), list.Len())

	expectedMetadata := make([]types.SeriesMetadata, 0, len(series))
	for _, s := range series {
		expectedMetadata = append(expectedMetadata, types.SeriesMetadata{Labels: s.Labels()})
	}

	metadata, err := list.ToSeriesMetadata()
	require.NoError(t, err)

	require.Equal(t, expectedMetadata, metadata)
}

type mockSeries struct {
	labels labels.Labels
}

func (m mockSeries) Labels() labels.Labels {
	return m.labels
}

func (m mockSeries) Iterator(chunkenc.Iterator) chunkenc.Iterator {
	panic("mockSeries: Iterator() not supported")
}

func TestSelector_QueryRanges(t *testing.T) {
	start := time.Date(2024, 12, 11, 3, 12, 45, 0, time.UTC)
	end := start.Add(time.Hour)
	timeRange := types.NewRangeQueryTimeRange(start, end, time.Minute)
	ctx := context.Background()

	t.Run("instant vector selector", func(t *testing.T) {
		queryable := &mockQueryable{}
		lookbackDelta := 5 * time.Minute
		matchers := types.Matchers{{Type: labels.MatchRegexp, Name: "env", Value: "prod"}}
		s := &Selector{
			Queryable:                queryable,
			TimeRange:                timeRange,
			LookbackDelta:            lookbackDelta,
			Matchers:                 matchers,
			MemoryConsumptionTracker: limiter.NewUnlimitedMemoryConsumptionTracker(ctx),
		}

		_, err := s.SeriesMetadata(ctx, nil)
		require.NoError(t, err)

		expectedMinT := timestamp.FromTime(start.Add(-lookbackDelta).Add(time.Millisecond)) // Add a millisecond to exclude the beginning of the range.
		expectedMaxT := timestamp.FromTime(end)
		requireMinAndMaxTimes(t, queryable, expectedMinT, expectedMaxT)
		requireMatchers(t, queryable, matchers)
	})

	t.Run("instant vector selector with runtime matchers", func(t *testing.T) {
		queryable := &mockQueryable{}
		lookbackDelta := 5 * time.Minute
		matchers := types.Matchers{
			{Type: labels.MatchRegexp, Name: "env", Value: "prod"},
			{Type: labels.MatchRegexp, Name: "region", Value: "us-east-1"},
		}
		s := &Selector{
			Queryable:                queryable,
			TimeRange:                timeRange,
			LookbackDelta:            lookbackDelta,
			Matchers:                 matchers,
			MemoryConsumptionTracker: limiter.NewUnlimitedMemoryConsumptionTracker(ctx),
		}

		runtimeMatchers := types.Matchers{
			{Type: labels.MatchRegexp, Name: "env", Value: "prod"},
			{Type: labels.MatchRegexp, Name: "container", Value: "querier"},
		}
		_, err := s.SeriesMetadata(ctx, runtimeMatchers)
		require.NoError(t, err)

		expectedMinT := timestamp.FromTime(start.Add(-lookbackDelta).Add(time.Millisecond)) // Add a millisecond to exclude the beginning of the range.
		expectedMaxT := timestamp.FromTime(end)
		requireMinAndMaxTimes(t, queryable, expectedMinT, expectedMaxT)
		requireMatchers(t, queryable, types.Matchers{
			{Type: labels.MatchRegexp, Name: "env", Value: "prod"},
			{Type: labels.MatchRegexp, Name: "region", Value: "us-east-1"},
			{Type: labels.MatchRegexp, Name: "container", Value: "querier"},
		})
	})

	t.Run("range vector selector", func(t *testing.T) {
		queryable := &mockQueryable{}
		selectorRange := 15 * time.Minute
		matchers := types.Matchers{{Type: labels.MatchRegexp, Name: "env", Value: "prod"}}
		s := &Selector{
			Queryable:                queryable,
			TimeRange:                timeRange,
			Range:                    selectorRange,
			Matchers:                 matchers,
			MemoryConsumptionTracker: limiter.NewUnlimitedMemoryConsumptionTracker(ctx),
		}

		_, err := s.SeriesMetadata(ctx, nil)
		require.NoError(t, err)

		expectedMinT := timestamp.FromTime(start.Add(-selectorRange).Add(time.Millisecond)) // Add a millisecond to exclude the beginning of the range.
		expectedMaxT := timestamp.FromTime(end)
		requireMinAndMaxTimes(t, queryable, expectedMinT, expectedMaxT)
		requireMatchers(t, queryable, matchers)
	})

	t.Run("range vector selector with runtime matchers", func(t *testing.T) {
		queryable := &mockQueryable{}
		selectorRange := 15 * time.Minute
		matchers := types.Matchers{
			{Type: labels.MatchRegexp, Name: "env", Value: "prod"},
			{Type: labels.MatchRegexp, Name: "region", Value: "us-east-1"},
		}
		s := &Selector{
			Queryable:                queryable,
			TimeRange:                timeRange,
			Range:                    selectorRange,
			Matchers:                 matchers,
			MemoryConsumptionTracker: limiter.NewUnlimitedMemoryConsumptionTracker(ctx),
		}

		runtimeMatchers := types.Matchers{
			{Type: labels.MatchRegexp, Name: "env", Value: "prod"},
			{Type: labels.MatchRegexp, Name: "container", Value: "querier"},
		}
		_, err := s.SeriesMetadata(ctx, runtimeMatchers)
		require.NoError(t, err)

		expectedMinT := timestamp.FromTime(start.Add(-selectorRange).Add(time.Millisecond)) // Add a millisecond to exclude the beginning of the range.
		expectedMaxT := timestamp.FromTime(end)
		requireMinAndMaxTimes(t, queryable, expectedMinT, expectedMaxT)
		requireMatchers(t, queryable, types.Matchers{
			{Type: labels.MatchRegexp, Name: "env", Value: "prod"},
			{Type: labels.MatchRegexp, Name: "region", Value: "us-east-1"},
			{Type: labels.MatchRegexp, Name: "container", Value: "querier"},
		})
	})
}

func TestSelector_ReportsCardinality(t *testing.T) {
	storage := promqltest.LoadedStorage(t, `
		load 1m
			foo{env="prod", instance="a"} 0 1 2 3 4 5
			foo{env="prod", instance="b"} 0 1 2 3 4 5
			foo{env="dev", instance="c"}  0 1 2 3 4 5
	`)

	start := timestamp.Time(0)
	end := start.Add(5 * time.Minute)
	timeRange := types.NewRangeQueryTimeRange(start, end, time.Minute)
	lookbackDelta := 5 * time.Minute

	baseMatchers := types.Matchers{{Type: labels.MatchEqual, Name: "__name__", Value: "foo"}}
	expectedMinT, expectedMaxT := ComputeQueriedTimeRange(timeRange, nil, 0, 0, lookbackDelta, false, false)

	newSelector := func(ctx context.Context) *Selector {
		return &Selector{
			Queryable:                storage,
			TimeRange:                timeRange,
			LookbackDelta:            lookbackDelta,
			Matchers:                 baseMatchers,
			MemoryConsumptionTracker: limiter.NewUnlimitedMemoryConsumptionTracker(ctx),
		}
	}

	t.Run("without subsets", func(t *testing.T) {
		t.Run("SeriesMetadata() called", func(t *testing.T) {
			qs, ctx := stats.ContextWithEmptyStats(context.Background())
			s := newSelector(ctx)
			defer s.Close()

			_, err := s.SeriesMetadata(ctx, nil)
			require.NoError(t, err)

			s.FinishedReading(ctx)

			require.Equal(t, []stats.SelectorCardinality{
				{
					Matchers:    []stats.LabelMatcher{{Type: labels.MatchEqual, Name: "__name__", Value: "foo"}},
					MinT:        expectedMinT,
					MaxT:        expectedMaxT,
					SeriesCount: 3,
				},
			}, qs.LoadSeenSelectorCardinalities())
		})

		t.Run("SeriesMetadata() not called", func(t *testing.T) {
			qs, ctx := stats.ContextWithEmptyStats(context.Background())
			s := newSelector(ctx)
			defer s.Close()

			s.FinishedReading(ctx)

			require.Equal(t, []stats.SelectorCardinality{
				{
					Matchers:    []stats.LabelMatcher{{Type: labels.MatchEqual, Name: "__name__", Value: "foo"}},
					MinT:        expectedMinT,
					MaxT:        expectedMaxT,
					SeriesCount: 0,
				},
			}, qs.LoadSeenSelectorCardinalities())
		})
	})

	t.Run("with subsets", func(t *testing.T) {
		t.Run("SeriesMetadata() called", func(t *testing.T) {
			qs, ctx := stats.ContextWithEmptyStats(context.Background())
			s := newSelector(ctx)
			s.Subsets = []Subset{
				{
					Filter: []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "env", "prod")},
					AllMatchers: types.Matchers{
						{Type: labels.MatchEqual, Name: "__name__", Value: "foo"},
						{Type: labels.MatchEqual, Name: "env", Value: "prod"},
						{Type: labels.MatchEqual, Name: "full-matchers", Value: "some-matcher-dropped-during-cse"},
					},
				},
				{
					Filter: []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "env", "dev")},
					AllMatchers: types.Matchers{
						{Type: labels.MatchEqual, Name: "__name__", Value: "foo"},
						{Type: labels.MatchEqual, Name: "env", Value: "dev"},
						{Type: labels.MatchEqual, Name: "full-matchers", Value: "some-matcher-dropped-during-cse"},
					},
				},
			}

			defer s.Close()

			_, err := s.SeriesMetadata(ctx, nil)
			require.NoError(t, err)

			s.FinishedReading(ctx)

			require.Equal(t, []stats.SelectorCardinality{
				{
					Matchers:    []stats.LabelMatcher{{Type: labels.MatchEqual, Name: "__name__", Value: "foo"}},
					MinT:        expectedMinT,
					MaxT:        expectedMaxT,
					SeriesCount: 3,
				},
				{
					Matchers: []stats.LabelMatcher{
						{Type: labels.MatchEqual, Name: "__name__", Value: "foo"},
						{Type: labels.MatchEqual, Name: "env", Value: "prod"},
						{Type: labels.MatchEqual, Name: "full-matchers", Value: "some-matcher-dropped-during-cse"},
					},
					MinT:        expectedMinT,
					MaxT:        expectedMaxT,
					SeriesCount: 2,
				},
				{
					Matchers: []stats.LabelMatcher{
						{Type: labels.MatchEqual, Name: "__name__", Value: "foo"},
						{Type: labels.MatchEqual, Name: "env", Value: "dev"},
						{Type: labels.MatchEqual, Name: "full-matchers", Value: "some-matcher-dropped-during-cse"},
					},
					MinT:        expectedMinT,
					MaxT:        expectedMaxT,
					SeriesCount: 1,
				},
			}, qs.LoadSeenSelectorCardinalities())
		})

		t.Run("SeriesMetadata() not called", func(t *testing.T) {
			qs, ctx := stats.ContextWithEmptyStats(context.Background())
			s := newSelector(ctx)
			s.Subsets = []Subset{
				{
					Filter: []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "env", "prod")},
					AllMatchers: types.Matchers{
						{Type: labels.MatchEqual, Name: "__name__", Value: "foo"},
						{Type: labels.MatchEqual, Name: "env", Value: "prod"},
						{Type: labels.MatchEqual, Name: "full-matchers", Value: "some-matcher-dropped-during-cse"},
					},
				},
				{
					Filter: []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "env", "dev")},
					AllMatchers: types.Matchers{
						{Type: labels.MatchEqual, Name: "__name__", Value: "foo"},
						{Type: labels.MatchEqual, Name: "env", Value: "dev"},
						{Type: labels.MatchEqual, Name: "full-matchers", Value: "some-matcher-dropped-during-cse"},
					},
				},
			}

			defer s.Close()

			s.FinishedReading(ctx)

			require.Equal(t, []stats.SelectorCardinality{
				{
					Matchers:    []stats.LabelMatcher{{Type: labels.MatchEqual, Name: "__name__", Value: "foo"}},
					MinT:        expectedMinT,
					MaxT:        expectedMaxT,
					SeriesCount: 0,
				},
				{
					Matchers: []stats.LabelMatcher{
						{Type: labels.MatchEqual, Name: "__name__", Value: "foo"},
						{Type: labels.MatchEqual, Name: "env", Value: "prod"},
						{Type: labels.MatchEqual, Name: "full-matchers", Value: "some-matcher-dropped-during-cse"},
					},
					MinT:        expectedMinT,
					MaxT:        expectedMaxT,
					SeriesCount: 0,
				},
				{
					Matchers: []stats.LabelMatcher{
						{Type: labels.MatchEqual, Name: "__name__", Value: "foo"},
						{Type: labels.MatchEqual, Name: "env", Value: "dev"},
						{Type: labels.MatchEqual, Name: "full-matchers", Value: "some-matcher-dropped-during-cse"},
					},
					MinT:        expectedMinT,
					MaxT:        expectedMaxT,
					SeriesCount: 0,
				},
			}, qs.LoadSeenSelectorCardinalities())
		})
	})

	t.Run("no stats in context", func(t *testing.T) {
		for _, callSeriesMetadata := range []bool{true, false} {
			t.Run(fmt.Sprintf("SeriesMetadata() called = %v", callSeriesMetadata), func(t *testing.T) {
				// Should not panic when there are no stats in the context.
				ctx := context.Background()
				s := newSelector(ctx)

				if callSeriesMetadata {
					_, err := s.SeriesMetadata(ctx, nil)
					require.NoError(t, err)
				}

				s.FinishedReading(ctx)
			})
		}
	})
}

func requireMinAndMaxTimes(t *testing.T, queryable *mockQueryable, expectedMinT, expectedMaxT int64) {
	require.Equal(t, expectedMinT, queryable.mint)
	require.Equal(t, expectedMaxT, queryable.maxt)
	require.Equal(t, expectedMinT, queryable.hints.Start)
	require.Equal(t, expectedMaxT, queryable.hints.End)
}

func requireMatchers(t *testing.T, queryable *mockQueryable, expected types.Matchers) {
	observed := make([]types.Matcher, 0, len(queryable.matchers))
	for _, m := range queryable.matchers {
		observed = append(observed, types.Matcher{
			Type:  m.Type,
			Name:  m.Name,
			Value: m.Value,
		})
	}

	require.ElementsMatch(t, expected, observed)
}

type mockQueryable struct {
	mint, maxt int64
	hints      *storage.SelectHints
	matchers   []*labels.Matcher
}

func (m *mockQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	m.mint = mint
	m.maxt = maxt

	return &mockQuerier{m}, nil
}

type mockQuerier struct {
	q *mockQueryable
}

func (m *mockQuerier) Select(_ context.Context, _ bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	m.q.hints = hints
	m.q.matchers = matchers

	return storage.EmptySeriesSet()
}

func (m *mockQuerier) LabelValues(context.Context, string, *storage.LabelHints, ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	panic("not supported")
}

func (m *mockQuerier) LabelNames(context.Context, *storage.LabelHints, ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	panic("not supported")
}

func (m *mockQuerier) Close() error {
	panic("not supported")
}

type scriptedSelectResult struct {
	series []storage.Series
	err    error
}

type scriptedQueryable struct {
	results      []scriptedSelectResult
	seenLimits   []int
	seenContexts []context.Context
	closeCount   int
	selectCount  int
}

func (q *scriptedQueryable) Querier(_, _ int64) (storage.Querier, error) {
	return &scriptedQuerier{parent: q}, nil
}

type scriptedQuerier struct {
	parent *scriptedQueryable
}

func (q *scriptedQuerier) Select(ctx context.Context, _ bool, hints *storage.SelectHints, _ ...*labels.Matcher) storage.SeriesSet {
	idx := q.parent.selectCount
	q.parent.selectCount++
	limit := 0
	if hints != nil {
		limit = hints.Limit
	}
	q.parent.seenLimits = append(q.parent.seenLimits, limit)
	q.parent.seenContexts = append(q.parent.seenContexts, ctx)

	res := q.parent.results[idx]
	if res.err != nil {
		return storage.ErrSeriesSet(res.err)
	}
	return series.NewConcreteSeriesSetFromUnsortedSeries(res.series)
}

func (q *scriptedQuerier) LabelValues(context.Context, string, *storage.LabelHints, ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}

func (q *scriptedQuerier) LabelNames(context.Context, *storage.LabelHints, ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}

func (q *scriptedQuerier) Close() error {
	q.parent.closeCount++
	return nil
}

func TestSelector_SeriesMetadataWithLimit(t *testing.T) {
	makeSeries := func(n int) []storage.Series {
		out := make([]storage.Series, 0, n)
		for i := range n {
			out = append(out, series.NewConcreteSeries(labels.FromStrings("__name__", "target_info", "id", strconv.Itoa(i)), nil, nil))
		}
		return out
	}

	newSelector := func(q storage.Queryable, eagerLoad bool) (*Selector, *limiter.MemoryConsumptionTracker) {
		tracker := limiter.NewMemoryConsumptionTracker(t.Context(), 1<<20, nil, "test")
		return &Selector{
			Queryable:                q,
			TimeRange:                types.NewInstantQueryTimeRange(timestamp.Time(1000)),
			Matchers:                 types.Matchers{{Type: labels.MatchEqual, Name: "__name__", Value: "target_info"}},
			EagerLoad:                eagerLoad,
			MemoryConsumptionTracker: tracker,
		}, tracker
	}

	t.Run("at exact limit succeeds and reports cardinality", func(t *testing.T) {
		q := &scriptedQueryable{results: []scriptedSelectResult{{series: makeSeries(3)}}}
		s, tracker := newSelector(q, false)
		defer s.Close()

		qs, ctx := stats.ContextWithEmptyStats(t.Context())
		meta, overflow, err := s.SeriesMetadataWithLimit(ctx, nil, 3)
		require.NoError(t, err)
		require.False(t, overflow)
		require.Len(t, meta, 3)
		require.Equal(t, []int{4}, q.seenLimits)
		require.Len(t, qs.LoadSeenSelectorCardinalities(), 1)
		require.Equal(t, uint64(3), qs.LoadSeenSelectorCardinalities()[0].SeriesCount)

		types.SeriesMetadataSlicePool.Put(&meta, tracker)
		require.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytes())
	})

	t.Run("above limit overflows, closes querier, and allows fallback SeriesMetadata", func(t *testing.T) {
		q := &scriptedQueryable{results: []scriptedSelectResult{
			{series: makeSeries(4)},
			{series: makeSeries(4)},
		}}
		s, tracker := newSelector(q, false)
		defer s.Close()

		qs, ctx := stats.ContextWithEmptyStats(t.Context())
		meta, overflow, err := s.SeriesMetadataWithLimit(ctx, nil, 3)
		require.NoError(t, err)
		require.True(t, overflow)
		require.Nil(t, meta)
		require.Equal(t, 1, q.closeCount, "aborted speculative select must close its querier")
		require.ErrorIs(t, q.seenContexts[0].Err(), context.Canceled, "aborted speculative select must cancel its child stream context")
		require.True(t, limiter.RejectionMetricsSuppressed(q.seenContexts[0]), "speculative select must suppress rejection metrics")
		require.Empty(t, qs.LoadSeenSelectorCardinalities(), "aborted speculative select must not report cardinality")
		require.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytes())

		// Subsequent unbounded fallback select must succeed on the reset selector.
		fallbackMeta, err := s.SeriesMetadata(ctx, nil)
		require.NoError(t, err)
		require.Len(t, fallbackMeta, 4)
		require.Equal(t, []int{4, 0}, q.seenLimits)
		require.Len(t, qs.LoadSeenSelectorCardinalities(), 1)
		require.Equal(t, uint64(4), qs.LoadSeenSelectorCardinalities()[0].SeriesCount)

		types.SeriesMetadataSlicePool.Put(&fallbackMeta, tracker)
		require.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytes())
	})

	t.Run("empty result succeeds without overflow", func(t *testing.T) {
		q := &scriptedQueryable{results: []scriptedSelectResult{{series: nil}}}
		s, tracker := newSelector(q, false)
		defer s.Close()

		meta, overflow, err := s.SeriesMetadataWithLimit(t.Context(), nil, 3)
		require.NoError(t, err)
		require.False(t, overflow)
		require.Empty(t, meta)

		types.SeriesMetadataSlicePool.Put(&meta, tracker)
		require.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytes())
	})

	t.Run("storage validation limit error triggers overflow fallback", func(t *testing.T) {
		q := &scriptedQueryable{results: []scriptedSelectResult{
			{err: limiter.NewMaxSeriesHitLimitError(10)},
			{series: makeSeries(2)},
		}}
		s, tracker := newSelector(q, false)
		defer s.Close()

		meta, overflow, err := s.SeriesMetadataWithLimit(t.Context(), nil, 3)
		require.NoError(t, err)
		require.True(t, overflow)
		require.Nil(t, meta)
		require.Equal(t, 1, q.closeCount)

		fallbackMeta, err := s.SeriesMetadata(t.Context(), nil)
		require.NoError(t, err)
		require.Len(t, fallbackMeta, 2)

		types.SeriesMetadataSlicePool.Put(&fallbackMeta, tracker)
		require.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytes())
	})

	t.Run("gRPC 422 limit error triggers overflow fallback", func(t *testing.T) {
		q := &scriptedQueryable{results: []scriptedSelectResult{
			{err: httpgrpc.Errorf(http.StatusUnprocessableEntity, "series limit exceeded")},
		}}
		s, _ := newSelector(q, false)
		defer s.Close()

		meta, overflow, err := s.SeriesMetadataWithLimit(t.Context(), nil, 3)
		require.NoError(t, err)
		require.True(t, overflow)
		require.Nil(t, meta)
		require.Equal(t, 1, q.closeCount)
	})

	t.Run("non-limit storage error is propagated", func(t *testing.T) {
		storageErr := errors.New("backend unavailable")
		q := &scriptedQueryable{results: []scriptedSelectResult{{err: storageErr}}}
		s, _ := newSelector(q, false)
		defer s.Close()

		meta, overflow, err := s.SeriesMetadataWithLimit(t.Context(), nil, 3)
		require.ErrorIs(t, err, storageErr)
		require.False(t, overflow)
		require.Nil(t, meta)
	})

	t.Run("limit error with canceled context is propagated", func(t *testing.T) {
		limitErr := limiter.NewMaxSeriesHitLimitError(10)
		q := &scriptedQueryable{results: []scriptedSelectResult{{err: limitErr}}}
		s, _ := newSelector(q, false)
		defer s.Close()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		meta, overflow, err := s.SeriesMetadataWithLimit(ctx, nil, 3)
		require.ErrorIs(t, err, limitErr)
		require.False(t, overflow)
		require.Nil(t, meta)
	})

	t.Run("EagerLoad returns error", func(t *testing.T) {
		q := &scriptedQueryable{}
		s, _ := newSelector(q, true)
		defer s.Close()

		meta, overflow, err := s.SeriesMetadataWithLimit(t.Context(), nil, 3)
		require.Error(t, err)
		require.False(t, overflow)
		require.Nil(t, meta)
	})

	t.Run("ToSeriesMetadata memory limit error falls back without leaking or recording rejection", func(t *testing.T) {
		allSeries := makeSeries(3)
		// Allow the pooled SeriesMetadata slice (rounded up by BucketedPool to at least 4 slots)
		// plus the first series's labels, so AppendSeriesMetadata fails on the second series.
		probeTracker := limiter.NewMemoryConsumptionTracker(t.Context(), 1<<20, nil, "probe")
		probeSlice, err := types.SeriesMetadataSlicePool.Get(len(allSeries), probeTracker)
		require.NoError(t, err)
		sliceBytes := probeTracker.CurrentEstimatedMemoryConsumptionBytes()
		types.SeriesMetadataSlicePool.Put(&probeSlice, probeTracker)

		tightBudget := sliceBytes + allSeries[0].Labels().ByteSize()
		reg := prometheus.NewPedanticRegistry()
		rejected := promauto.With(reg).NewCounter(prometheus.CounterOpts{Name: "test_memory_rejected_total"})
		tracker := limiter.NewMemoryConsumptionTracker(t.Context(), tightBudget, rejected, "test")

		q := &scriptedQueryable{results: []scriptedSelectResult{{series: allSeries}}}
		s := &Selector{
			Queryable:                q,
			TimeRange:                types.NewInstantQueryTimeRange(timestamp.Time(1000)),
			Matchers:                 types.Matchers{{Type: labels.MatchEqual, Name: "__name__", Value: "target_info"}},
			MemoryConsumptionTracker: tracker,
		}
		defer s.Close()

		meta, overflow, err := s.SeriesMetadataWithLimit(t.Context(), nil, 5)
		require.NoError(t, err)
		require.True(t, overflow)
		require.Nil(t, meta)
		require.Equal(t, 1, q.closeCount)
		require.ErrorIs(t, q.seenContexts[0].Err(), context.Canceled)
		require.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytes(), "partially populated metadata slice and labels must be released on ToSeriesMetadata fallback")
		require.Equal(t, float64(0), testutil.ToFloat64(rejected), "recoverable speculative memory limit hit must not increment rejection metric")
	})
}

// errAfterFirstSampleSeries yields one valid float sample at t=0 and then fails with iterErr on
// subsequent Seek calls, simulating a deferred chunk-byte or stream error mid-series.
type errAfterFirstSampleSeries struct {
	lbls    labels.Labels
	iterErr error
}

func (s *errAfterFirstSampleSeries) Labels() labels.Labels { return s.lbls }

func (s *errAfterFirstSampleSeries) Iterator(_ chunkenc.Iterator) chunkenc.Iterator {
	inner := series.NewConcreteSeries(s.lbls, []model.SamplePair{{Timestamp: 0, Value: 1}}, nil).Iterator(nil)
	return &errAfterFirstSampleIterator{Iterator: inner, iterErr: s.iterErr}
}

type errAfterFirstSampleIterator struct {
	chunkenc.Iterator
	iterErr  error
	advanced bool
	failed   bool
}

func (it *errAfterFirstSampleIterator) Next() chunkenc.ValueType {
	if it.advanced {
		it.failed = true
		return chunkenc.ValNone
	}
	it.advanced = true
	return it.Iterator.Next()
}

func (it *errAfterFirstSampleIterator) Seek(t int64) chunkenc.ValueType {
	if t > 0 {
		it.failed = true
		return chunkenc.ValNone
	}
	it.advanced = true
	return it.Iterator.Seek(t)
}

func (it *errAfterFirstSampleIterator) Err() error {
	if it.failed {
		return it.iterErr
	}
	return it.Iterator.Err()
}

func TestInstantVectorSelector_NextSeries_ErrorReleasesPoolAndResetAllowsRetry(t *testing.T) {
	timeRange := types.NewRangeQueryTimeRange(timestamp.Time(0), timestamp.Time(2*60*1000), time.Minute)
	lbls := labels.FromStrings("__name__", "target_info", "job", "j1", "instance", "i1")
	chunkLimitErr := limiter.NewMaxChunkBytesHitLimitError(10)

	q := &scriptedQueryable{
		results: []scriptedSelectResult{
			// First (speculative) select returns a series that yields step 0 (allocating FPointSlicePool
			// and per-node evaluation stats) and then fails on step 1 with a chunk-bytes limit error.
			{series: []storage.Series{&errAfterFirstSampleSeries{lbls: lbls, iterErr: chunkLimitErr}}},
			// Second (non-speculative fallback) select returns a clean series across all 3 steps.
			{series: []storage.Series{series.NewConcreteSeries(lbls, []model.SamplePair{
				{Timestamp: 0, Value: 1},
				{Timestamp: 60 * 1000, Value: 1},
				{Timestamp: 120 * 1000, Value: 1},
			}, nil)}},
		},
	}

	tracker := limiter.NewMemoryConsumptionTracker(t.Context(), 1<<20, nil, "test")
	sel := &Selector{
		Queryable:                q,
		TimeRange:                timeRange,
		LookbackDelta:            5 * time.Minute,
		Matchers:                 types.Matchers{{Type: labels.MatchEqual, Name: "__name__", Value: "target_info"}},
		MemoryConsumptionTracker: tracker,
	}
	// Non-zero planningNodeId exercises lazy per-node OperatorEvaluationStats allocation and Reset.
	ivs := NewInstantVectorSelector(sel, tracker, false, true, 7)
	defer ivs.Close()

	qs, ctx := stats.ContextWithEmptyStats(t.Context())
	require.NoError(t, ivs.Prepare(ctx, &types.PrepareParams{}))

	meta, overflow, err := ivs.SeriesMetadataWithLimit(ctx, nil, 3)
	require.NoError(t, err)
	require.False(t, overflow)
	require.Len(t, meta, 1)

	_, err = ivs.NextSeries(ctx)
	require.ErrorIs(t, err, chunkLimitErr)
	require.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.FPointSlices), "NextSeries error must return allocated FPoint slice to pool")

	// Reset and release speculative metadata, then retry via non-speculative SeriesMetadata + NextSeries.
	ivs.ResetAfterAbortedLoad()
	types.SeriesMetadataSlicePool.Put(&meta, tracker)
	require.ErrorIs(t, q.seenContexts[0].Err(), context.Canceled)

	fallbackMeta, err := ivs.SeriesMetadata(ctx, nil)
	require.NoError(t, err)
	require.Len(t, fallbackMeta, 1)
	require.Len(t, qs.LoadSeenSelectorCardinalities(), 1, "fallback after deferred reset must not append duplicate selector cardinality")

	data, err := ivs.NextSeries(ctx)
	require.NoError(t, err)
	require.Len(t, data.Floats, 3)
	types.PutInstantVectorSeriesData(data, tracker)
	types.SeriesMetadataSlicePool.Put(&fallbackMeta, tracker)

	require.NoError(t, ivs.FinishedReading(ctx))
	evalStats, _, err := ivs.Finalize(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(3), evalStats.GetTotalSamplesProcessed(), "Reset must clear aborted speculative sample counts so fallback stats are not doubled")
	evalStats.Close()

	require.Equal(t, uint64(0), tracker.CurrentEstimatedMemoryConsumptionBytes())
}
