// SPDX-License-Identifier: AGPL-3.0-only

package querier

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/metadata"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streaminglabelvalues"
	"github.com/grafana/mimir/pkg/util/validation"
)

// mockSearchQuerier satisfies storage.Querier and mimirSearcher. The search
// methods return either an err or the configured slice; non-search methods
// return zero values (not used in these tests).
//
// When metadata is non-nil the mock also satisfies querierapi.MetricMetadataFetcher,
// standing in for the distributor querier's ingester metadata fan-out.
type mockSearchQuerier struct {
	namesResults  []storage.SearchResult
	namesErr      error
	valuesResults []storage.SearchResult
	valuesErr     error

	metadata          map[string]metadata.Metadata
	metadataErr       error
	metadataFetchCall int // number of fetchMetricMetadata calls
}

func (m *mockSearchQuerier) Select(_ context.Context, _ bool, _ *storage.SelectHints, _ ...*labels.Matcher) storage.SeriesSet {
	return storage.EmptySeriesSet()
}
func (m *mockSearchQuerier) LabelValues(_ context.Context, _ string, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}
func (m *mockSearchQuerier) LabelNames(_ context.Context, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}
func (m *mockSearchQuerier) Close() error { return nil }

func (m *mockSearchQuerier) SearchLabelNames(_ context.Context, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
	if m.namesErr != nil {
		return storage.ErrSearchResultSet(m.namesErr)
	}
	return storage.NewSearchResultSetFromSlice(m.namesResults, nil)
}

func (m *mockSearchQuerier) SearchLabelValues(_ context.Context, _ string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
	if m.valuesErr != nil {
		return storage.ErrSearchResultSet(m.valuesErr)
	}
	return storage.NewSearchResultSetFromSlice(m.valuesResults, nil)
}

func (m *mockSearchQuerier) FetchMetricMetadata(_ context.Context, names []string, _ [][]*labels.Matcher) (map[string]metadata.Metadata, error) {
	m.metadataFetchCall++
	if m.metadataErr != nil {
		return nil, m.metadataErr
	}
	out := make(map[string]metadata.Metadata, len(names))
	for _, n := range names {
		if md, ok := m.metadata[n]; ok {
			out[n] = md
		}
	}
	return out, nil
}

// mockSearchQueryable returns its configured mockSearchQuerier for any (mint, maxt).
type mockSearchQueryable struct {
	q *mockSearchQuerier
}

func (qq *mockSearchQueryable) Querier(_, _ int64) (storage.Querier, error) {
	return qq.q, nil
}

// nonMetadataSearchQuerier implements mimirSearcher and storage.Querier but NOT
// querierapi.MetricMetadataFetcher, standing in for a source that can't supply metadata
// (e.g. the blocks-store querier).
type nonMetadataSearchQuerier struct{ values []storage.SearchResult }

func (nonMetadataSearchQuerier) Select(_ context.Context, _ bool, _ *storage.SelectHints, _ ...*labels.Matcher) storage.SeriesSet {
	return storage.EmptySeriesSet()
}
func (nonMetadataSearchQuerier) LabelValues(_ context.Context, _ string, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}
func (nonMetadataSearchQuerier) LabelNames(_ context.Context, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}
func (nonMetadataSearchQuerier) Close() error { return nil }
func (nonMetadataSearchQuerier) SearchLabelNames(_ context.Context, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
	return storage.EmptySearchResultSet()
}
func (q nonMetadataSearchQuerier) SearchLabelValues(_ context.Context, _ string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
	return storage.NewSearchResultSetFromSlice(q.values, nil)
}

type nonMetadataSearchQueryable struct{ q storage.Querier }

func (qq nonMetadataSearchQueryable) Querier(_, _ int64) (storage.Querier, error) { return qq.q, nil }

// buildSearchTestMultiQuerier wires a multiQuerier with two child queryables.
// Setting either to nil simulates that source not being configured.
func buildSearchTestMultiQuerier(t *testing.T, distQ, blockQ *mockSearchQuerier, opts ...func(*validation.Limits)) *multiQuerier {
	t.Helper()
	limits := defaultLimitsConfig()
	limits.QueryIngestersWithin = 0
	for _, opt := range opts {
		opt(&limits)
	}
	overrides := validation.NewOverrides(limits, nil)

	var cfg Config
	flagext.DefaultValues(&cfg)
	mq := &multiQuerier{
		queryMetrics: stats.NewQueryMetrics(prometheus.NewRegistry()),
		cfg:          cfg,
		minT:         0,
		maxT:         1000,
		limits:       overrides,
		logger:       log.NewNopLogger(),
	}
	if distQ != nil {
		mq.distributor = &mockSearchQueryable{q: distQ}
	}
	if blockQ != nil {
		mq.blockStore = &mockSearchQueryable{q: blockQ}
	}
	return mq
}

func searchResult(v string, score float64) storage.SearchResult {
	return storage.SearchResult{Value: v, Score: score}
}

func drainSearchResultSet(t *testing.T, rs storage.SearchResultSet) (vals []string, scores []float64, warns []string, err error) {
	t.Helper()
	defer rs.Close()
	for rs.Next() {
		r := rs.At()
		vals = append(vals, r.Value)
		scores = append(scores, r.Score)
	}
	err = rs.Err()
	for _, w := range rs.Warnings() {
		warns = append(warns, w.Error())
	}
	return
}

func TestMultiQuerier_SearchLabelNames_BothChildrenOK(t *testing.T) {
	distQ := &mockSearchQuerier{namesResults: []storage.SearchResult{searchResult("a", 1.0), searchResult("c", 1.0)}}
	blockQ := &mockSearchQuerier{namesResults: []storage.SearchResult{searchResult("b", 1.0), searchResult("d", 1.0)}}
	mq := buildSearchTestMultiQuerier(t, distQ, blockQ)

	ctx := user.InjectOrgID(context.Background(), "user-1")
	rs := mq.SearchLabelNames(ctx, nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc})
	vals, _, _, err := drainSearchResultSet(t, rs)
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "c", "d"}, vals)
}

func TestMultiQuerier_SearchLabelNames_DistributorErrorSurfacesViaMerge(t *testing.T) {
	wantErr := errors.New("boom from distributor")
	distQ := &mockSearchQuerier{namesErr: wantErr}
	blockQ := &mockSearchQuerier{namesResults: []storage.SearchResult{searchResult("b", 1.0)}}
	mq := buildSearchTestMultiQuerier(t, distQ, blockQ)

	ctx := user.InjectOrgID(context.Background(), "user-1")
	rs := mq.SearchLabelNames(ctx, nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc})
	_, _, _, err := drainSearchResultSet(t, rs)
	require.Error(t, err)
	assert.ErrorIs(t, err, wantErr)
}

func TestMultiQuerier_SearchLabelNames_BlockStoreErrorSurfacesViaMerge(t *testing.T) {
	wantErr := errors.New("boom from blockstore")
	distQ := &mockSearchQuerier{namesResults: []storage.SearchResult{searchResult("a", 1.0)}}
	blockQ := &mockSearchQuerier{namesErr: wantErr}
	mq := buildSearchTestMultiQuerier(t, distQ, blockQ)

	ctx := user.InjectOrgID(context.Background(), "user-1")
	rs := mq.SearchLabelNames(ctx, nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc})
	_, _, _, err := drainSearchResultSet(t, rs)
	require.Error(t, err)
	assert.ErrorIs(t, err, wantErr)
}

func TestMultiQuerier_SearchLabelNames_BothChildrenEmptyReturnsEmpty(t *testing.T) {
	mq := buildSearchTestMultiQuerier(t, &mockSearchQuerier{}, &mockSearchQuerier{})
	ctx := user.InjectOrgID(context.Background(), "user-1")
	rs := mq.SearchLabelNames(ctx, nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc})
	vals, _, _, err := drainSearchResultSet(t, rs)
	require.NoError(t, err)
	assert.Empty(t, vals)
}

func TestMultiQuerier_SearchLabelNames_TimeRangeShortCircuit(t *testing.T) {
	// MaxLabelsQueryLength clamps minT to maxT - duration. With minT > maxT after
	// the implicit nothing-changes path, we can force errEmptyTimeRange via
	// minT > maxT directly.
	distQ := &mockSearchQuerier{namesResults: []storage.SearchResult{searchResult("a", 1.0)}}
	mq := buildSearchTestMultiQuerier(t, distQ, nil)
	mq.minT = 1000
	mq.maxT = 500 // minT > maxT triggers validateQueryTimeRange's empty-range path.

	ctx := user.InjectOrgID(context.Background(), "user-1")
	rs := mq.SearchLabelNames(ctx, nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc})
	vals, _, _, err := drainSearchResultSet(t, rs)
	require.NoError(t, err)
	assert.Empty(t, vals)
}

func TestMultiQuerier_SearchLabelNames_LimitClampTriggersWarning(t *testing.T) {
	distQ := &mockSearchQuerier{namesResults: []storage.SearchResult{searchResult("a", 1.0), searchResult("b", 1.0), searchResult("c", 1.0)}}
	mq := buildSearchTestMultiQuerier(t, distQ, nil, func(l *validation.Limits) {
		l.MaxLabelNamesLimit = 100
	})

	ctx := user.InjectOrgID(context.Background(), "user-1")
	rs := mq.SearchLabelNames(ctx, nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc, Limit: 10_000})
	_, _, warns, err := drainSearchResultSet(t, rs)
	require.NoError(t, err)
	require.Len(t, warns, 1, "expected one clamp warning")
	assert.Contains(t, warns[0], validation.MaxLabelNamesLimitFlag)
}

func TestMultiQuerier_SearchLabelNames_LimitClampNotTriggered(t *testing.T) {
	distQ := &mockSearchQuerier{namesResults: []storage.SearchResult{searchResult("a", 1.0)}}
	mq := buildSearchTestMultiQuerier(t, distQ, nil, func(l *validation.Limits) {
		l.MaxLabelNamesLimit = 100
	})

	ctx := user.InjectOrgID(context.Background(), "user-1")
	rs := mq.SearchLabelNames(ctx, nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc, Limit: 50})
	_, _, warns, err := drainSearchResultSet(t, rs)
	require.NoError(t, err)
	assert.Empty(t, warns)
}

func TestMultiQuerier_SearchLabelNames_DedupAcrossSourcesKeepsHighestScoreUnderValueOrder(t *testing.T) {
	// Same value "foo" appears in both sources. Under OrderByValueAsc the merge
	// collapses to one entry, keeping the higher score.
	distQ := &mockSearchQuerier{namesResults: []storage.SearchResult{searchResult("bar", 1.0), searchResult("foo", 0.7)}}
	blockQ := &mockSearchQuerier{namesResults: []storage.SearchResult{searchResult("baz", 1.0), searchResult("foo", 0.9)}}
	mq := buildSearchTestMultiQuerier(t, distQ, blockQ)

	ctx := user.InjectOrgID(context.Background(), "user-1")
	rs := mq.SearchLabelNames(ctx, nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc})
	vals, scores, _, err := drainSearchResultSet(t, rs)
	require.NoError(t, err)
	assert.Equal(t, []string{"bar", "baz", "foo"}, vals)
	require.Len(t, scores, 3)
	assert.InDelta(t, 0.9, scores[2], 1e-9, "duplicate value collapses to higher score under value ordering")
}

func TestMultiQuerier_SearchLabelNames_OrderByValueDesc(t *testing.T) {
	distQ := &mockSearchQuerier{namesResults: []storage.SearchResult{searchResult("c", 1.0), searchResult("a", 1.0)}}
	blockQ := &mockSearchQuerier{namesResults: []storage.SearchResult{searchResult("d", 1.0), searchResult("b", 1.0)}}
	mq := buildSearchTestMultiQuerier(t, distQ, blockQ)

	ctx := user.InjectOrgID(context.Background(), "user-1")
	rs := mq.SearchLabelNames(ctx, nil, &storage.SearchHints{OrderBy: storage.OrderByValueDesc})
	vals, _, _, err := drainSearchResultSet(t, rs)
	require.NoError(t, err)
	assert.Equal(t, []string{"d", "c", "b", "a"}, vals)
}

func TestMultiQuerier_SearchLabelNames_OrderByScoreDesc(t *testing.T) {
	// Sources pre-sorted by (Score desc, Value asc).
	distQ := &mockSearchQuerier{namesResults: []storage.SearchResult{searchResult("alpha", 0.95), searchResult("delta", 0.5)}}
	blockQ := &mockSearchQuerier{namesResults: []storage.SearchResult{searchResult("beta", 0.9), searchResult("gamma", 0.6)}}
	mq := buildSearchTestMultiQuerier(t, distQ, blockQ)

	ctx := user.InjectOrgID(context.Background(), "user-1")
	rs := mq.SearchLabelNames(ctx, nil, &storage.SearchHints{OrderBy: storage.OrderByScoreDesc})
	vals, _, _, err := drainSearchResultSet(t, rs)
	require.NoError(t, err)
	assert.Equal(t, []string{"alpha", "beta", "gamma", "delta"}, vals)
}

func TestMultiQuerier_SearchLabelValues_ForwardsLabelName(t *testing.T) {
	distQ := &mockSearchQuerier{valuesResults: []storage.SearchResult{searchResult("prod", 1.0), searchResult("staging", 1.0)}}
	blockQ := &mockSearchQuerier{valuesResults: []storage.SearchResult{searchResult("dev", 1.0), searchResult("prod", 1.0)}}
	mq := buildSearchTestMultiQuerier(t, distQ, blockQ)

	ctx := user.InjectOrgID(context.Background(), "user-1")
	rs := mq.SearchLabelValues(ctx, "env", nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc})
	vals, _, _, err := drainSearchResultSet(t, rs)
	require.NoError(t, err)
	assert.Equal(t, []string{"dev", "prod", "staging"}, vals)
}

func TestMultiQuerier_SearchLabelValues_LimitClampUsesValuesLimit(t *testing.T) {
	distQ := &mockSearchQuerier{valuesResults: []storage.SearchResult{searchResult("a", 1.0), searchResult("b", 1.0), searchResult("c", 1.0)}}
	mq := buildSearchTestMultiQuerier(t, distQ, nil, func(l *validation.Limits) {
		l.MaxLabelValuesLimit = 100
		l.MaxLabelNamesLimit = 50 // distinct value so we can assert which one fired.
	})

	ctx := user.InjectOrgID(context.Background(), "user-1")
	rs := mq.SearchLabelValues(ctx, "env", nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc, Limit: 10_000})
	_, _, warns, err := drainSearchResultSet(t, rs)
	require.NoError(t, err)
	require.Len(t, warns, 1)
	assert.Contains(t, warns[0], validation.MaxLabelValuesLimitFlag)
	assert.NotContains(t, warns[0], validation.MaxLabelNamesLimitFlag)
}

// TestMultiQuerier_FetchMetricMetadata covers the delegation to the
// metadata-capable source (the distributor querier). The end-to-end enrichment
// is exercised at the handler level (see search_handler_test.go).
func TestMultiQuerier_FetchMetricMetadata(t *testing.T) {
	ctx := user.InjectOrgID(t.Context(), "user-1")

	t.Run("delegates to the distributor child and returns its metadata by name", func(t *testing.T) {
		distQ := &mockSearchQuerier{metadata: map[string]metadata.Metadata{
			"a": {Type: model.MetricTypeCounter, Help: "help a", Unit: "s"},
		}}
		// A blocks-store-like source (no fetcher) is also configured and must be
		// ignored by the fetch.
		mq := buildSearchTestMultiQuerier(t, distQ, nil)
		mq.blockStore = nonMetadataSearchQueryable{q: nonMetadataSearchQuerier{}}

		got, err := mq.FetchMetricMetadata(ctx, []string{"a", "b"}, nil)
		require.NoError(t, err)
		assert.Equal(t, map[string]metadata.Metadata{"a": {Type: model.MetricTypeCounter, Help: "help a", Unit: "s"}}, got)
	})

	t.Run("returns nil when no metadata-capable source is queried", func(t *testing.T) {
		mq := buildSearchTestMultiQuerier(t, nil, nil)
		mq.blockStore = nonMetadataSearchQueryable{q: nonMetadataSearchQuerier{}}

		got, err := mq.FetchMetricMetadata(ctx, []string{"a"}, nil)
		require.NoError(t, err)
		assert.Nil(t, got)
	})
}

func TestMetadataEnrichingSearchResultSet_Next(t *testing.T) {
	md := func(help string) metadata.Metadata {
		return metadata.Metadata{Type: model.MetricTypeCounter, Help: help, Unit: "s"}
	}

	// drain iterates the set, asserting At() is idempotent between Next() calls,
	// and returns the emitted results plus the batches of names passed to fetch.
	drain := func(t *testing.T, rs *metadataEnrichingSearchResultSet) []storage.SearchResult {
		t.Helper()
		var got []storage.SearchResult
		for rs.Next() {
			a := rs.At()
			require.Equal(t, a, rs.At(), "At() must be idempotent between Next() calls")
			got = append(got, a)
		}
		return got
	}

	newInner := func(warn string, vals ...string) storage.SearchResultSet {
		results := make([]storage.SearchResult, len(vals))
		for i, v := range vals {
			results[i] = searchResult(v, 1.0)
		}
		var warns annotations.Annotations
		if warn != "" {
			warns.Add(errors.New(warn))
		}
		return storage.NewSearchResultSetFromSlice(results, warns)
	}

	t.Run("empty inner emits nothing, never fetches, and At() is the zero value", func(t *testing.T) {
		fetched := false
		fetch := func(context.Context, []string) (map[string]metadata.Metadata, error) {
			fetched = true
			return nil, nil
		}
		rs := newMetadataEnrichingSearchResultSet(t.Context(), newInner(""), fetch, 10, 0, log.NewNopLogger())

		assert.Equal(t, storage.SearchResult{}, rs.At(), "At() before Next() must be the zero value")
		require.False(t, rs.Next())
		assert.False(t, fetched, "an empty inner must not trigger a metadata fetch")
	})

	t.Run("attaches metadata by value and leaves unmatched results nil", func(t *testing.T) {
		fetch := func(_ context.Context, _ []string) (map[string]metadata.Metadata, error) {
			return map[string]metadata.Metadata{"a": md("help a")}, nil
		}
		rs := newMetadataEnrichingSearchResultSet(t.Context(), newInner("", "a", "b"), fetch, 10, 0, log.NewNopLogger())

		got := drain(t, rs)
		require.Len(t, got, 2)
		assert.Equal(t, "a", got[0].Value)
		require.NotNil(t, got[0].Metadata)
		assert.Equal(t, "help a", got[0].Metadata.Help)
		assert.Equal(t, "b", got[1].Value)
		assert.Nil(t, got[1].Metadata, "values missing from the fetch result stay un-enriched")
	})

	t.Run("buffers one batch at a time and fetches once per batch", func(t *testing.T) {
		var calls [][]string
		fetch := func(_ context.Context, names []string) (map[string]metadata.Metadata, error) {
			calls = append(calls, append([]string(nil), names...))
			out := map[string]metadata.Metadata{}
			for _, n := range names {
				out[n] = md("help " + n)
			}
			return out, nil
		}
		rs := newMetadataEnrichingSearchResultSet(t.Context(), newInner("", "a", "b", "c", "d", "e"), fetch, 2, 0, log.NewNopLogger())

		got := drain(t, rs)
		var vals []string
		for _, r := range got {
			vals = append(vals, r.Value)
			require.NotNil(t, r.Metadata, "%q must be enriched", r.Value)
			assert.Equal(t, "help "+r.Value, r.Metadata.Help)
		}
		assert.Equal(t, []string{"a", "b", "c", "d", "e"}, vals)
		assert.Equal(t, [][]string{{"a", "b"}, {"c", "d"}, {"e"}}, calls, "each response batch must trigger exactly one fetch of that batch's names")
	})

	t.Run("fetches each value and family name once, whatever the result order", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			vals []string
			want []string
		}{
			{name: "family after its suffixed name", vals: []string{"x_bucket", "x"}, want: []string{"x_bucket", "x"}},
			{name: "family before its suffixed name", vals: []string{"x", "x_bucket"}, want: []string{"x", "x_bucket"}},
			{name: "family shared by two suffixed names", vals: []string{"x_bucket", "x_sum", "x"}, want: []string{"x_bucket", "x", "x_sum"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var calls [][]string
				fetch := func(_ context.Context, names []string) (map[string]metadata.Metadata, error) {
					calls = append(calls, append([]string(nil), names...))
					return nil, nil
				}
				rs := newMetadataEnrichingSearchResultSet(t.Context(), newInner("", tc.vals...), fetch, 10, 0, log.NewNopLogger())

				drain(t, rs)
				assert.Equal(t, [][]string{tc.want}, calls)
			})
		}
	})

	t.Run("each result gets its own metadata when the first results do not match", func(t *testing.T) {
		fetch := func(context.Context, []string) (map[string]metadata.Metadata, error) {
			return map[string]metadata.Metadata{"b": md("help b"), "c": md("help c"), "d": md("help d")}, nil
		}
		rs := newMetadataEnrichingSearchResultSet(t.Context(), newInner("", "a", "b", "c", "d"), fetch, 10, 0, log.NewNopLogger())

		got := drain(t, rs)
		require.Len(t, got, 4)
		assert.Nil(t, got[0].Metadata)
		for i, v := range []string{"b", "c", "d"} {
			require.NotNil(t, got[i+1].Metadata, "%q must be enriched", v)
			assert.Equal(t, "help "+v, got[i+1].Metadata.Help)
		}
	})

	t.Run("allocates only the names slice, the metadata slice and the dedupe map per batch", func(t *testing.T) {
		// enrich runs once per batch on the search path. A pointer to a
		// per-result variable, such as &m, escapes to the heap and adds one
		// allocation per enriched result. This test catches that regression.
		const n = 1000
		batch := make([]storage.SearchResult, n)
		fetched := make(map[string]metadata.Metadata, n)
		for i := range batch {
			v := fmt.Sprintf("metric_%04d", i)
			batch[i] = searchResult(v, 1.0)
			fetched[v] = md("help " + v)
		}
		fetch := func(context.Context, []string) (map[string]metadata.Metadata, error) {
			return fetched, nil
		}
		rs := newMetadataEnrichingSearchResultSet(t.Context(), newInner(""), fetch, n, 0, log.NewNopLogger())

		allocs := testing.AllocsPerRun(10, func() { rs.enrich(batch) })
		// The map allocation count grows with its capacity, so measure it
		// instead of hard-coding it. This map escapes to the heap, so it also
		// counts the map header, which makes it an upper bound.
		var requested map[string]struct{}
		mapAllocs := testing.AllocsPerRun(10, func() { requested = make(map[string]struct{}, 2*n) })
		require.NotNil(t, requested)
		assert.LessOrEqual(t, allocs, 2+mapAllocs)
		for i := range batch {
			require.NotNil(t, batch[i].Metadata)
			assert.Equal(t, "help "+batch[i].Value, batch[i].Metadata.Help)
		}
	})

	t.Run("results past the limit are emitted without metadata and without a fetch", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			batchSize int
			calls     [][]string
		}{
			// The (limit+1)-th result starts a new batch, which must not fetch.
			{name: "past the limit in a new batch", batchSize: 2, calls: [][]string{{"a", "b"}}},
			{name: "past the limit in the same batch", batchSize: 10, calls: [][]string{{"a", "b"}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var calls [][]string
				fetch := func(_ context.Context, names []string) (map[string]metadata.Metadata, error) {
					calls = append(calls, append([]string(nil), names...))
					out := map[string]metadata.Metadata{}
					for _, n := range names {
						out[n] = md("help " + n)
					}
					return out, nil
				}
				rs := newMetadataEnrichingSearchResultSet(t.Context(), newInner("", "a", "b", "c"), fetch, tc.batchSize, 2, log.NewNopLogger())

				got := drain(t, rs)
				require.Len(t, got, 3, "results past the limit must still be emitted")
				require.NotNil(t, got[0].Metadata)
				require.NotNil(t, got[1].Metadata)
				assert.Equal(t, "c", got[2].Value)
				assert.Nil(t, got[2].Metadata)
				assert.Equal(t, tc.calls, calls)
			})
		}
	})

	t.Run("a fetch error emits the batch un-enriched, with a warning", func(t *testing.T) {
		fetch := func(context.Context, []string) (map[string]metadata.Metadata, error) {
			return nil, errors.New("ingesters unavailable")
		}
		rs := newMetadataEnrichingSearchResultSet(t.Context(), newInner("", "a", "b"), fetch, 10, 0, log.NewNopLogger())

		got := drain(t, rs)
		require.Len(t, got, 2)
		assert.Nil(t, got[0].Metadata)
		assert.Nil(t, got[1].Metadata)
		require.NoError(t, rs.Err(), "a fetch error does not fail the search")
		assert.Equal(t, []error{errSearchMetadataFetchFailed}, rs.Warnings().AsErrors())
	})

	t.Run("a fetch error with partial metadata enriches the batch with it, with a warning", func(t *testing.T) {
		fetch := func(context.Context, []string) (map[string]metadata.Metadata, error) {
			return map[string]metadata.Metadata{"a": md("help a")}, errors.New("tenant t2: ingesters unavailable")
		}
		rs := newMetadataEnrichingSearchResultSet(t.Context(), newInner("", "a", "b"), fetch, 10, 0, log.NewNopLogger())

		got := drain(t, rs)
		require.Len(t, got, 2)
		require.NotNil(t, got[0].Metadata)
		assert.Equal(t, "help a", got[0].Metadata.Help)
		assert.Nil(t, got[1].Metadata)
		require.NoError(t, rs.Err(), "a fetch error does not fail the search")
		assert.Equal(t, []error{errSearchMetadataFetchFailed}, rs.Warnings().AsErrors())
	})

	t.Run("fetch errors in several batches add one warning, next to the inner warnings", func(t *testing.T) {
		fetch := func(context.Context, []string) (map[string]metadata.Metadata, error) {
			return nil, errors.New("ingesters unavailable")
		}
		inner := newInner("inner warn", "a", "b", "c")
		rs := newMetadataEnrichingSearchResultSet(t.Context(), inner, fetch, 1, 0, log.NewNopLogger())

		require.Len(t, drain(t, rs), 3)
		assert.ElementsMatch(t, []string{errSearchMetadataFetchFailed.Error(), "inner warn"}, slices.Collect(maps.Keys(rs.Warnings())))
		assert.Len(t, inner.Warnings(), 1, "the inner warnings are not changed")
	})

	t.Run("a per-batch fetch error only de-enriches that batch", func(t *testing.T) {
		fetch := func(_ context.Context, names []string) (map[string]metadata.Metadata, error) {
			if names[0] == "a" {
				return nil, errors.New("boom")
			}
			out := map[string]metadata.Metadata{}
			for _, n := range names {
				out[n] = md("help " + n)
			}
			return out, nil
		}
		rs := newMetadataEnrichingSearchResultSet(t.Context(), newInner("", "a", "b", "c", "d"), fetch, 2, 0, log.NewNopLogger())

		got := drain(t, rs)
		require.Len(t, got, 4)
		assert.Nil(t, got[0].Metadata, "first batch failed the fetch")
		assert.Nil(t, got[1].Metadata)
		require.NotNil(t, got[2].Metadata, "second batch fetched successfully")
		require.NotNil(t, got[3].Metadata)
	})

	t.Run("inner warnings are propagated", func(t *testing.T) {
		fetch := func(context.Context, []string) (map[string]metadata.Metadata, error) {
			return nil, nil
		}
		rs := newMetadataEnrichingSearchResultSet(t.Context(), newInner("inner warn", "a"), fetch, 10, 0, log.NewNopLogger())

		_ = drain(t, rs)
		var warns []string
		for _, w := range rs.Warnings() {
			warns = append(warns, w.Error())
		}
		assert.Equal(t, []string{"inner warn"}, warns)
	})

	t.Run("surfaces the inner source error via Err and enriches partial results", func(t *testing.T) {
		innerErr := errors.New("source failed")
		inner := storage.NewSearchResultSetFromSliceAndError([]storage.SearchResult{searchResult("a", 1.0)}, nil, innerErr)
		fetch := func(_ context.Context, names []string) (map[string]metadata.Metadata, error) {
			out := make(map[string]metadata.Metadata, len(names))
			for _, n := range names {
				out[n] = md("help " + n)
			}
			return out, nil
		}
		rs := newMetadataEnrichingSearchResultSet(t.Context(), inner, fetch, 10, 0, log.NewNopLogger())

		got := drain(t, rs)
		require.Len(t, got, 1)
		require.NotNil(t, got[0].Metadata, "partial results before the error are still enriched")
		require.ErrorIs(t, rs.Err(), innerErr, "the wrapper must surface the inner source error via Err()")
		require.NoError(t, rs.Close(), "Close delegates to the inner set")
	})

	t.Run("with requireMetadata, a fetch error fails the set and emits nothing of that batch", func(t *testing.T) {
		fetchErr := errors.New("ingesters unavailable")
		calls := 0
		fetch := func(_ context.Context, names []string) (map[string]metadata.Metadata, error) {
			calls++
			if calls == 2 {
				return map[string]metadata.Metadata{"c": md("help c")}, fetchErr
			}
			out := make(map[string]metadata.Metadata, len(names))
			for _, n := range names {
				out[n] = md("help " + n)
			}
			return out, nil
		}
		rs := newMetadataEnrichingSearchResultSet(t.Context(), newInner("inner warn", "a", "b", "c", "d", "e"), fetch, 2, 0, log.NewNopLogger())
		rs.requireMetadata = true

		got := drain(t, rs)
		require.Len(t, got, 2, "the set stops at the failed batch, even with partial metadata")
		assert.Equal(t, []string{"a", "b"}, []string{got[0].Value, got[1].Value})
		require.EqualError(t, rs.Err(), "failed to fetch metric metadata: ingesters unavailable")
		require.ErrorIs(t, rs.Err(), fetchErr)
		assert.Equal(t, 2, calls, "the set does not fetch after a failed fetch")
		assert.Equal(t, []error{errors.New("inner warn")}, rs.Warnings().AsErrors(), "a failed fetch is an error, not a warning")
		require.NoError(t, rs.Close())
	})

	t.Run("with requireMetadata, a result without a record adds a warning", func(t *testing.T) {
		fetch := func(context.Context, []string) (map[string]metadata.Metadata, error) {
			return map[string]metadata.Metadata{"a": md("help a")}, nil
		}
		rs := newMetadataEnrichingSearchResultSet(t.Context(), newInner("", "a", "b"), fetch, 10, 0, log.NewNopLogger())
		rs.requireMetadata = true

		got := drain(t, rs)
		require.Len(t, got, 2)
		require.NotNil(t, got[0].Metadata)
		assert.Nil(t, got[1].Metadata)
		require.NoError(t, rs.Err())
		assert.Equal(t, []error{errSearchMetadataMissing}, rs.Warnings().AsErrors())
	})

	t.Run("with requireMetadata, the fetch and the lookup use only the exact family name", func(t *testing.T) {
		var fetched []string
		fetch := func(_ context.Context, names []string) (map[string]metadata.Metadata, error) {
			fetched = names
			return map[string]metadata.Metadata{"queue": {Type: model.MetricTypeCounter, Help: "help queue"}}, nil
		}
		rs := newMetadataEnrichingSearchResultSet(t.Context(), newInner("", "queue_total"), fetch, 10, 0, log.NewNopLogger())
		rs.requireMetadata = true

		got := drain(t, rs)
		require.Len(t, got, 1)
		assert.Nil(t, got[0].Metadata, "the counter family queue must not give its record to the family queue_total")
		assert.Equal(t, []string{"queue_total"}, fetched)
		assert.Equal(t, []error{errSearchMetadataMissing}, rs.Warnings().AsErrors())
	})

	t.Run("with requireMetadata, the result past the limit is not checked for a record", func(t *testing.T) {
		fetch := func(context.Context, []string) (map[string]metadata.Metadata, error) {
			return map[string]metadata.Metadata{"a": md("help a")}, nil
		}
		rs := newMetadataEnrichingSearchResultSet(t.Context(), newInner("", "a", "b"), fetch, 10, 1, log.NewNopLogger())
		rs.requireMetadata = true

		require.Len(t, drain(t, rs), 2)
		require.NoError(t, rs.Err())
		assert.Empty(t, rs.Warnings())
	})

	t.Run("without requireMetadata, a result without a record adds no warning", func(t *testing.T) {
		fetch := func(context.Context, []string) (map[string]metadata.Metadata, error) {
			return nil, nil
		}
		rs := newMetadataEnrichingSearchResultSet(t.Context(), newInner("", "a"), fetch, 10, 0, log.NewNopLogger())

		require.Len(t, drain(t, rs), 1)
		assert.Empty(t, rs.Warnings())
	})
}

// TestMetricTypeHasSuffixes checks that mimirpb.MetricTypeHasSuffixes is true exactly for the types that
// typeAllowsSuffix accepts a suffix for.
func TestMetricTypeHasSuffixes(t *testing.T) {
	types := []model.MetricType{
		model.MetricTypeCounter, model.MetricTypeGauge, model.MetricTypeHistogram, model.MetricTypeGaugeHistogram,
		model.MetricTypeSummary, model.MetricTypeInfo, model.MetricTypeStateset, model.MetricTypeUnknown,
	}
	suffixes := []string{"_total", "_bucket", "_sum", "_count", "_gsum", "_gcount", "_info", "_created"}
	for _, typ := range types {
		allowsAny := slices.ContainsFunc(suffixes, func(suffix string) bool { return typeAllowsSuffix(typ, suffix) })
		assert.Equal(t, allowsAny, mimirpb.MetricTypeHasSuffixes(typ), "type %q", typ)
	}
}
