// SPDX-License-Identifier: AGPL-3.0-only

package querier

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/metadata"
	"github.com/prometheus/prometheus/scrape"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/querier/worker"
	"github.com/grafana/mimir/pkg/streaminglabelvalues"
	"github.com/grafana/mimir/pkg/util/validation"
)

// searchMockQuerier satisfies storage.Querier and mimirSearcher. The search
// methods return whatever ResultSet was wired in via the closure-based
// fields, letting each test express exactly the iterator behaviour it wants
// (results, mid-stream error, warnings, etc.).
//
// When metadata is non-nil the mock also satisfies querierapi.MetricMetadataFetcher, so
// the metric-names handler can enrich results from it (mirroring the querier's
// ingester metadata fan-out). fetchedNames and fetchedMatcherSets record the
// names and selector sets passed on each fetch (one entry per call).
type searchMockQuerier struct {
	namesFn            func(params *streaminglabelvalues.Params, hints *storage.SearchHints, matchers ...*labels.Matcher) storage.SearchResultSet
	valuesFn           func(name string, params *streaminglabelvalues.Params, hints *storage.SearchHints, matchers ...*labels.Matcher) storage.SearchResultSet
	metadata           map[string]metadata.Metadata
	fetchedNames       [][]string
	fetchedMatcherSets [][][]*labels.Matcher
	lastName           string
	lastParams         *streaminglabelvalues.Params
	lastHints          *storage.SearchHints
	lastMatchers       []*labels.Matcher
}

func (s *searchMockQuerier) Select(_ context.Context, _ bool, _ *storage.SelectHints, _ ...*labels.Matcher) storage.SeriesSet {
	return storage.EmptySeriesSet()
}
func (s *searchMockQuerier) LabelValues(_ context.Context, _ string, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}
func (s *searchMockQuerier) LabelNames(_ context.Context, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}
func (s *searchMockQuerier) Close() error { return nil }

func (s *searchMockQuerier) SearchLabelNames(_ context.Context, params *streaminglabelvalues.Params, hints *storage.SearchHints, matchers ...*labels.Matcher) storage.SearchResultSet {
	s.lastParams = params
	s.lastHints = hints
	s.lastMatchers = matchers
	if s.namesFn == nil {
		return storage.EmptySearchResultSet()
	}
	return s.namesFn(params, hints, matchers...)
}

func (s *searchMockQuerier) SearchLabelValues(_ context.Context, name string, params *streaminglabelvalues.Params, hints *storage.SearchHints, matchers ...*labels.Matcher) storage.SearchResultSet {
	s.lastName = name
	s.lastParams = params
	s.lastHints = hints
	s.lastMatchers = matchers
	if s.valuesFn == nil {
		return storage.EmptySearchResultSet()
	}
	return s.valuesFn(name, params, hints, matchers...)
}

// FetchMetricMetadata is only present (as far as the querierapi.MetricMetadataFetcher
// type-assert is concerned) to let the handler enrich; it returns metadata for
// the requested names found in the configured map.
func (s *searchMockQuerier) FetchMetricMetadata(_ context.Context, names []string, matcherSets [][]*labels.Matcher) (map[string]metadata.Metadata, error) {
	s.fetchedNames = append(s.fetchedNames, append([]string(nil), names...))
	s.fetchedMatcherSets = append(s.fetchedMatcherSets, matcherSets)
	out := make(map[string]metadata.Metadata, len(names))
	for _, n := range names {
		if md, ok := s.metadata[n]; ok {
			out[n] = md
		}
	}
	return out, nil
}

type searchMockQueryable struct {
	q *searchMockQuerier
}

func (q *searchMockQueryable) Querier(_, _ int64) (storage.Querier, error) {
	return q.q, nil
}

func newSearchMockQueryable(q *searchMockQuerier) *searchMockQueryable {
	return &searchMockQueryable{q: q}
}

func sr(v string, score float64) storage.SearchResult {
	return storage.SearchResult{Value: v, Score: score}
}

// srMD constructs a SearchResult decorated with metadata — the fixture
// that simulates what the wire-decode boundary in distributor_search.go
// produces when the ingester returns a result with inline MetricMetadata.
func srMD(v string, score float64, mt model.MetricType, help, unit string) storage.SearchResult {
	return storage.SearchResult{
		Value: v,
		Score: score,
		Metadata: &metadata.Metadata{
			Type: mt,
			Help: help,
			Unit: unit,
		},
	}
}

// erroringQueryable returns an error from Querier(); used to exercise the
// searcherForRequest open-error branch.
type erroringQueryable struct{ err error }

func (e *erroringQueryable) Querier(_, _ int64) (storage.Querier, error) {
	return nil, e.err
}

// plainQueryable returns a storage.Querier that deliberately does NOT
// implement mimirSearcher; exercises searcherForRequest's type-assertion
// failure branch.
type plainQueryable struct{}

func (plainQueryable) Querier(_, _ int64) (storage.Querier, error) {
	return plainQuerier{}, nil
}

type plainQuerier struct{}

func (plainQuerier) Select(_ context.Context, _ bool, _ *storage.SelectHints, _ ...*labels.Matcher) storage.SeriesSet {
	return storage.EmptySeriesSet()
}
func (plainQuerier) LabelValues(_ context.Context, _ string, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}
func (plainQuerier) LabelNames(_ context.Context, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}
func (plainQuerier) Close() error { return nil }

// tooManySearchTerms returns a "search[]=tN&..." query fragment with n terms.
// Used to drive the maxSearchTermsPerRequest cap test.
func tooManySearchTerms(n int) string {
	parts := make([]string, 0, n)
	for i := 0; i < n; i++ {
		parts = append(parts, fmt.Sprintf("search[]=t%d", i))
	}
	return strings.Join(parts, "&")
}

func newSearchHandlerRequest(t *testing.T, target string) *http.Request {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, target, nil)
	return r.WithContext(user.InjectOrgID(r.Context(), "test"))
}

func enabledSearchConfig() Config {
	return Config{ExperimentalSearchAPIEnabled: true}
}

// drainNDJSON returns each emitted JSON object as a map[string]any, in
// emission order.
func drainNDJSON(t *testing.T, body string) []map[string]any {
	t.Helper()
	if body == "" {
		return nil
	}
	scanner := bufio.NewScanner(strings.NewReader(body))
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var out []map[string]any
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var m map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &m), "decoding NDJSON line: %s", line)
		out = append(out, m)
	}
	require.NoError(t, scanner.Err())
	return out
}

func TestSearchLabelNamesHandler_FlagOff_Returns404(t *testing.T) {
	mq := &searchMockQuerier{}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), Config{ExperimentalSearchAPIEnabled: false}, validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a"))

	assert.Equal(t, http.StatusNotFound, w.Code)
	lines := drainNDJSON(t, w.Body.String())
	require.Len(t, lines, 1)
	assert.Equal(t, "error", lines[0]["status"])
	assert.Equal(t, "feature_not_enabled", lines[0]["errorType"])
}

func TestSearchLabelNamesHandler_HappyPath(t *testing.T) {
	results := []storage.SearchResult{sr("a", 1.0), sr("b", 0.9)}
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice(results, nil)
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a"))

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, searchAPIContentType, w.Header().Get("Content-Type"))
	lines := drainNDJSON(t, w.Body.String())
	require.Len(t, lines, 2, "one batch + one trailer")
	// batch line
	batchResults := lines[0]["results"].([]any)
	require.Len(t, batchResults, 2)
	assert.Equal(t, "a", batchResults[0].(map[string]any)["name"])
	_, hasScore := batchResults[0].(map[string]any)["score"]
	assert.False(t, hasScore, "score must be omitted by default (include_score=false)")
	// trailer
	assert.Equal(t, "success", lines[1]["status"])
}

func TestSearchLabelNamesHandler_IncludeScoreEmitsScore(t *testing.T) {
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("foo", 0.75)}, nil)
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&include_score=true"))

	lines := drainNDJSON(t, w.Body.String())
	require.Len(t, lines, 2)
	rec := lines[0]["results"].([]any)[0].(map[string]any)
	assert.Equal(t, "foo", rec["name"])
	require.Contains(t, rec, "score")
	assert.InDelta(t, 0.75, rec["score"], 1e-9)
}

func TestSearchLabelNamesHandler_BatchBoundaries(t *testing.T) {
	// 5 results, batch_size=2 → 3 batch lines + 1 trailer = 4 lines.
	results := []storage.SearchResult{
		sr("a", 1.0), sr("b", 1.0), sr("c", 1.0),
		sr("d", 1.0), sr("e", 1.0),
	}
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice(results, nil)
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&batch_size=2"))

	lines := drainNDJSON(t, w.Body.String())
	require.Len(t, lines, 4)
	// batches
	for i, expectLen := range []int{2, 2, 1} {
		batch := lines[i]["results"].([]any)
		assert.Lenf(t, batch, expectLen, "batch %d", i)
	}
	assert.Equal(t, "success", lines[3]["status"])
}

// TestSearchLabelNamesHandler_HasMoreWhenLimitHit pins the limit+1 probe:
// the data has more records than the user's limit, so the iterator's
// (limit+1)-th step lets the handler signal has_more=true while the
// wire response is still capped at exactly limit records.
func TestSearchLabelNamesHandler_HasMoreWhenLimitHit(t *testing.T) {
	results := []storage.SearchResult{sr("a", 1.0), sr("b", 1.0), sr("c", 1.0)}
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice(results, nil)
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&limit=2"))

	lines := drainNDJSON(t, w.Body.String())
	require.NotEmpty(t, lines)
	// The wire response holds at most limit records — the (limit+1)-th
	// probe is dropped before encoding.
	emitted := 0
	for _, ln := range lines[:len(lines)-1] {
		emitted += len(ln["results"].([]any))
	}
	assert.Equal(t, 2, emitted, "wire output must be capped at the user limit; probe record is dropped")
	trailer := lines[len(lines)-1]
	assert.Equal(t, "success", trailer["status"])
	assert.Equal(t, true, trailer["has_more"])
	assert.Equal(t, float64(2), trailer["returned"], "returned must not count the probe record")
}

// TestSearchLabelNamesHandler_HasMoreFalseWhenDataExactlyFillsLimit
// pins the precision improvement from the limit+1 probe: when the data
// has *exactly* req.limit records the iterator runs out without
// producing a probe record, so has_more must be false. Without the +1
// probe this case would read as has_more=true (the old "emitted >=
// limit" approximation).
func TestSearchLabelNamesHandler_HasMoreFalseWhenDataExactlyFillsLimit(t *testing.T) {
	results := []storage.SearchResult{sr("a", 1.0), sr("b", 1.0)}
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice(results, nil)
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&limit=2"))

	lines := drainNDJSON(t, w.Body.String())
	require.NotEmpty(t, lines)
	trailer := lines[len(lines)-1]
	assert.Equal(t, "success", trailer["status"])
	assert.Equal(t, false, trailer["has_more"],
		"data length == limit must not be reported as has_more (limit+1 probe distinguishes this from a real overflow)")
	assert.Equal(t, float64(2), trailer["returned"])
}

func TestSearchLabelNamesHandler_HasMoreFalseWhenUnderLimit(t *testing.T) {
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("a", 1.0)}, nil)
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&limit=10"))

	lines := drainNDJSON(t, w.Body.String())
	trailer := lines[len(lines)-1]
	assert.Equal(t, "success", trailer["status"])
	assert.Equal(t, false, trailer["has_more"])
	assert.Equal(t, float64(1), trailer["returned"])
}

func TestSearchLabelNamesHandler_ReturnedCountsEveryBatch(t *testing.T) {
	results := []storage.SearchResult{sr("a", 1), sr("b", 1), sr("c", 1), sr("d", 1), sr("e", 1)}
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice(results, nil)
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&limit=10&batch_size=2"))

	lines := drainNDJSON(t, w.Body.String())
	require.Len(t, lines, 4, "three batches and the trailer")
	trailer := lines[len(lines)-1]
	assert.Equal(t, false, trailer["has_more"])
	assert.Equal(t, float64(len(results)), trailer["returned"])
}

func TestSearchLabelNamesHandler_ReturnedIsZeroForNoResults(t *testing.T) {
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice(nil, nil)
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&limit=10"))

	assert.Equal(t, `{"status":"success","has_more":false,"returned":0}`+"\n", w.Body.String())
}

// TestSearchLabelNamesHandler_HintsLimitIsLimitPlusOne pins that the
// downstream Searcher sees hints.Limit set to userLimit+1 so the +1
// probe survives all the way to the iterator. limit=0 ("no limit") is
// passed through as hints.Limit=0.
func TestSearchLabelNamesHandler_HintsLimitIsLimitPlusOne(t *testing.T) {
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.EmptySearchResultSet()
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&limit=50"))
	assert.Equal(t, 51, mq.lastHints.Limit, "user limit must arrive at the searcher as limit+1 (the has_more probe)")

	w = httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&limit=0"))
	assert.Equal(t, 0, mq.lastHints.Limit, "limit=0 (no limit) must pass through unchanged — no probe added")
}

// TestSearchLabelNamesHandler_HintsLimitAtMaxIntDoesNotOverflow pins
// the guard against the +1 probe wrapping to a negative number when
// the caller supplies math.MaxInt. A negative hints.Limit would be
// treated as "no limit" by the merger, defeating the cap.
func TestSearchLabelNamesHandler_HintsLimitAtMaxIntDoesNotOverflow(t *testing.T) {
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.EmptySearchResultSet()
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, fmt.Sprintf("/api/v1/search/label_names?search[]=a&limit=%d", math.MaxInt)))
	assert.Equal(t, math.MaxInt, mq.lastHints.Limit,
		"limit=math.MaxInt must not wrap to a negative hints.Limit")
}

func TestSearchLabelNamesHandler_WarningsRideOnTrailer(t *testing.T) {
	var warns annotations.Annotations
	warns.Add(errors.New("source-warning"))
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("a", 1.0)}, warns)
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a"))

	lines := drainNDJSON(t, w.Body.String())
	trailer := lines[len(lines)-1]
	warnsField := trailer["warnings"].([]any)
	require.Len(t, warnsField, 1)
	assert.Equal(t, "source-warning", warnsField[0])
	// An arbitrary warning must NOT flip has_more — only the
	// MaxLimitError clamp warning signals truncation.
	assert.Equal(t, false, trailer["has_more"])
}

// TestSearchLabelNamesHandler_HasMoreWhenClampFires pins the fix for the
// case where a per-tenant max-label-names ceiling clamps the request
// limit below what the client asked for: emitted < req.hints.Limit but
// the result set was still truncated, so has_more must be true.
func TestSearchLabelNamesHandler_HasMoreWhenClampFires(t *testing.T) {
	var warns annotations.Annotations
	warns.Add(NewMaxLimitError(10_000, 5, validation.MaxLabelNamesLimitFlag))
	results := []storage.SearchResult{sr("a", 1), sr("b", 1), sr("c", 1), sr("d", 1), sr("e", 1)}
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice(results, warns)
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&limit=10000"))

	lines := drainNDJSON(t, w.Body.String())
	trailer := lines[len(lines)-1]
	assert.Equal(t, "success", trailer["status"])
	assert.Equal(t, true, trailer["has_more"],
		"clamp warning must flip has_more even when emitted (%d) < requested limit", len(results))
	assert.Equal(t, float64(len(results)), trailer["returned"])
	warnsField := trailer["warnings"].([]any)
	require.Len(t, warnsField, 1)
	assert.Contains(t, warnsField[0], validation.MaxLabelNamesLimitFlag)
}

// TestSearchLabelValuesHandler_HasMoreWhenClampFires mirrors the label-
// names test for the label-values path.
func TestSearchLabelValuesHandler_HasMoreWhenClampFires(t *testing.T) {
	var warns annotations.Annotations
	warns.Add(NewMaxLimitError(10_000, 5, validation.MaxLabelValuesLimitFlag))
	results := []storage.SearchResult{sr("a", 1), sr("b", 1), sr("c", 1), sr("d", 1), sr("e", 1)}
	mq := &searchMockQuerier{
		valuesFn: func(_ string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice(results, warns)
		},
	}
	h := SearchLabelValuesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_values?label=instance&limit=10000"))

	lines := drainNDJSON(t, w.Body.String())
	trailer := lines[len(lines)-1]
	assert.Equal(t, "success", trailer["status"])
	assert.Equal(t, true, trailer["has_more"],
		"clamp warning must flip has_more even when emitted (%d) < requested limit", len(results))
	warnsField := trailer["warnings"].([]any)
	require.Len(t, warnsField, 1)
	assert.Contains(t, warnsField[0], validation.MaxLabelValuesLimitFlag)
}

// TestSearchLabelNamesHandler_UnrelatedLimitErrorDoesNotFlipHasMore pins
// that LimitErrors *other* than the MaxLimitError search clamps (e.g. a
// series-query length limit) do not flip has_more — only the search
// clamps signal label-list truncation.
func TestSearchLabelNamesHandler_UnrelatedLimitErrorDoesNotFlipHasMore(t *testing.T) {
	var warns annotations.Annotations
	warns.Add(NewMaxLimitError(10_000, 5, validation.MaxSeriesQueryLimitFlag))
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("a", 1.0)}, warns)
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&limit=100"))

	lines := drainNDJSON(t, w.Body.String())
	trailer := lines[len(lines)-1]
	assert.Equal(t, false, trailer["has_more"],
		"non-search MaxLimitError must not be treated as a search-result truncation signal")
}

// TestSearchHandlers_ResultJSONKey verifies that the wire-format JSON response conforms to spec.
// The label_names and metric_names return a result with `name` as the key. Where-as label_values
// returns a result with `value` as the key. This test confirms that the expected result shape is returned
// for each API.
func TestSearchHandlers_ResultJSONKey(t *testing.T) {
	resultSet := func() storage.SearchResultSet {
		return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("prod", 0.9)}, nil)
	}
	tests := []struct {
		name       string
		newHandler func(storage.Queryable) http.Handler
		url        string
		wantKey    string // key that must be present
		absentKey  string // key that must not be present
	}{
		{
			name: "label_names emits name",
			newHandler: func(q storage.Queryable) http.Handler {
				return SearchLabelNamesHandler(q, enabledSearchConfig(), validation.MockDefaultOverrides())
			},
			url:       "/api/v1/search/label_names?search[]=a&include_score=true",
			wantKey:   "name",
			absentKey: "value",
		},
		{
			name: "label_values emits value",
			newHandler: func(q storage.Queryable) http.Handler {
				return SearchLabelValuesHandler(q, enabledSearchConfig(), validation.MockDefaultOverrides())
			},
			url:       "/api/v1/search/label_values?label=env&include_score=true",
			wantKey:   "value",
			absentKey: "name",
		},
		{
			name: "metric_names emits name",
			newHandler: func(q storage.Queryable) http.Handler {
				return SearchMetricNamesHandler(q, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())
			},
			url:       "/api/v1/search/metric_names?search[]=a&include_score=true",
			wantKey:   "name",
			absentKey: "value",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mq := &searchMockQuerier{
				namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
					return resultSet()
				},
				valuesFn: func(_ string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
					return resultSet()
				},
			}
			h := tc.newHandler(newSearchMockQueryable(mq))

			w := httptest.NewRecorder()
			h.ServeHTTP(w, newSearchHandlerRequest(t, tc.url))
			require.Equal(t, http.StatusOK, w.Code)

			lines := drainNDJSON(t, w.Body.String())
			require.Len(t, lines, 2, "one batch + one trailer")
			rec := lines[0]["results"].([]any)[0].(map[string]any)
			require.Contains(t, rec, tc.wantKey, "endpoint must emit %q as the JSON key per upstream contract", tc.wantKey)
			assert.Equal(t, "prod", rec[tc.wantKey])
			_, hasAbsent := rec[tc.absentKey]
			assert.False(t, hasAbsent, "endpoint must not emit %q; that is a different endpoint's contract", tc.absentKey)
			assert.InDelta(t, 0.9, rec["score"], 1e-9)
		})
	}
}

// TestSearchLabelValuesHandler_HasMoreVsClampWarning exercises the full
// decision matrix for `has_more` against the per-tenant clamp warning.
func TestSearchLabelValuesHandler_HasMoreVsClampWarning(t *testing.T) {
	const resultCount = 5

	tests := []struct {
		name        string
		urlLimit    string
		emitWarning bool
		tenantCap   int // only meaningful when emitWarning is true
		wantHasMore bool
		wantWarning bool
		why         string
	}{
		{
			name:        "limit=0 result count below tenant cap",
			urlLimit:    "0",
			emitWarning: true,
			tenantCap:   10_000,
			wantHasMore: false,
			wantWarning: true,
			why:         "requested unlimited but although tenant cap exists the result count is below the cap",
		},
		{
			name:        "requested limit under tenant cap",
			urlLimit:    "100",
			emitWarning: false,
			wantHasMore: false,
			wantWarning: false,
			why:         "requested limit is below the tenant cap",
		},
		{
			name:        "requested limit over tenant cap",
			urlLimit:    "200",
			emitWarning: true,
			tenantCap:   resultCount,
			wantHasMore: true,
			wantWarning: true,
			//   clampEnforcedMin >= 0 && emitted >= clampEnforcedMin - hasMore=true
			why: "requested 200 which is above the tenant cap of 5 and there were 5 results.",
		},
		{
			name:        "limit=0 with no tenant cap configured",
			urlLimit:    "0",
			emitWarning: false,
			wantHasMore: false,
			wantWarning: false,
			why:         "requested unlimited but there is no tenant cap configured",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			results := make([]storage.SearchResult, 0, resultCount)
			for i := 0; i < resultCount; i++ {
				results = append(results, sr(fmt.Sprintf("v%d", i), 1))
			}
			var warns annotations.Annotations
			if tc.emitWarning {
				warns.Add(NewMaxLimitError(0, tc.tenantCap, validation.MaxLabelValuesLimitFlag))
			}
			mq := &searchMockQuerier{
				valuesFn: func(_ string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
					return storage.NewSearchResultSetFromSlice(results, warns)
				},
			}
			h := SearchLabelValuesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

			w := httptest.NewRecorder()
			h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_values?label=instance&limit="+tc.urlLimit))

			lines := drainNDJSON(t, w.Body.String())
			trailer := lines[len(lines)-1]
			assert.Equal(t, "success", trailer["status"])
			assert.Equal(t, tc.wantHasMore, trailer["has_more"], tc.why)

			warnsField, _ := trailer["warnings"].([]any)
			if tc.wantWarning {
				require.Len(t, warnsField, 1, "the clamp warning must always be relayed so clients know a cap was applied")
				assert.Contains(t, warnsField[0], validation.MaxLabelValuesLimitFlag)
			} else {
				assert.Empty(t, warnsField, "no clamp adjustment occurred; trailer must carry no warning")
			}
		})
	}
}

// errSearchResultSet emits one result then surfaces an error from Err().
type errSearchResultSet struct {
	results []storage.SearchResult
	idx     int
	err     error
}

func (e *errSearchResultSet) Next() bool {
	if e.idx >= len(e.results) {
		return false
	}
	e.idx++
	return true
}
func (e *errSearchResultSet) At() storage.SearchResult          { return e.results[e.idx-1] }
func (e *errSearchResultSet) Warnings() annotations.Annotations { return nil }
func (e *errSearchResultSet) Err() error                        { return e.err }
func (e *errSearchResultSet) Close() error                      { return nil }

func TestSearchLabelNamesHandler_MidStreamErrorRendersErrorTrailer(t *testing.T) {
	wantErr := errors.New("midstream boom")
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return &errSearchResultSet{
				results: []storage.SearchResult{sr("a", 1.0)},
				err:     wantErr,
			}
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a"))

	// HTTP 200 because headers were already on the wire when the error
	// surfaced; the failure is in the NDJSON trailer instead.
	assert.Equal(t, http.StatusOK, w.Code)
	lines := drainNDJSON(t, w.Body.String())
	require.Len(t, lines, 2)
	trailer := lines[1]
	assert.Equal(t, "error", trailer["status"])
	assert.Equal(t, "internal", trailer["errorType"])
	assert.Contains(t, trailer["error"], "midstream boom")
}

// TestSearchLabelNamesHandler_PreFlushErrorReturnsJSONEnvelope pins the
// pre-flush error response shape. Headers haven't been sent at the
// point the error fires, so the response uses Content-Type:
// application/json and carries the same envelope the post-flush path
// emits as an NDJSON trailer (status / errorType / error). NDJSON
// headers must NOT leak onto the response — that was the original bug
// (http.Error overriding Content-Type with text/plain).
func TestSearchLabelNamesHandler_PreFlushErrorReturnsJSONEnvelope(t *testing.T) {
	wantErr := errors.New("pre-flush boom")
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			// No results so nothing flushes before Err() is read.
			return &errSearchResultSet{err: wantErr}
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a"))

	assert.Equal(t, http.StatusInternalServerError, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"),
		"pre-flush error must not advertise the streaming NDJSON content type")
	assert.Empty(t, w.Header().Get(worker.ResponseStreamingEnabledHeader),
		"pre-flush error must not advertise streaming-enabled")

	var env map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &env))
	assert.Equal(t, "error", env["status"])
	assert.Equal(t, "internal", env["errorType"])
	assert.Contains(t, env["error"], "pre-flush boom")
}

// TestSearchLabelNamesHandler_PreFlushContextCanceledReturns499 pins
// that a client-cancelled iterator surfaces as Prometheus' 499 status
// with errorType=canceled, matching getDefaultErrorCode(errorCanceled).
func TestSearchLabelNamesHandler_PreFlushContextCanceledReturns499(t *testing.T) {
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return &errSearchResultSet{err: context.Canceled}
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a"))

	assert.Equal(t, 499, w.Code)
	var env map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &env))
	assert.Equal(t, "canceled", env["errorType"])
}

// TestSearchLabelNamesHandler_PreFlushContextDeadlineReturns503 pins
// that an iterator failing with context.DeadlineExceeded maps to a
// 503 with errorType=timeout, matching getDefaultErrorCode(errorTimeout).
func TestSearchLabelNamesHandler_PreFlushContextDeadlineReturns503(t *testing.T) {
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return &errSearchResultSet{err: context.DeadlineExceeded}
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a"))

	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
	var env map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &env))
	assert.Equal(t, "timeout", env["errorType"])
}

func TestSearchLabelNamesHandler_BadParams_Return400(t *testing.T) {
	mq := &searchMockQuerier{}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	tests := []struct {
		name  string
		query string
	}{
		{name: "invalid fuzz_alg", query: "fuzz_alg=banana"},
		{name: "invalid fuzz_threshold (non-integer)", query: "fuzz_threshold=abc"},
		{name: "invalid fuzz_threshold (out of range)", query: "fuzz_threshold=200"},
		{name: "invalid sort_by", query: "sort_by=cosine"},
		// Include a search[] term so parseSortOrder validates the sort_dir+score combination.
		{name: "sort_dir with sort_by=score rejected", query: "search[]=foo&sort_by=score&sort_dir=asc"},
		{name: "invalid sort_dir", query: "sort_dir=sideways"},
		{name: "negative limit", query: "limit=-1"},
		{name: "negative batch_size", query: "batch_size=-1"},
		{name: "non-integer batch_size", query: "batch_size=abc"},
		{name: "batch_size above maximum", query: "batch_size=1000000000"},
		{name: "too many search[] terms", query: tooManySearchTerms(maxSearchTermsPerRequest + 1)},
		{name: "invalid include_score", query: "include_score=maybe"},
		{name: "invalid case_sensitive", query: "case_sensitive=maybe"},
		{name: "unparseable start", query: "start=not-a-time"},
		{name: "invalid match selector", query: "match[]=foo%7Bbar"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&"+tc.query))
			assert.Equal(t, http.StatusBadRequest, w.Code)
		})
	}
}

func TestSearchLabelValuesHandler_RequiresLabel(t *testing.T) {
	mq := &searchMockQuerier{}
	h := SearchLabelValuesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_values"))
	assert.Equal(t, http.StatusBadRequest, w.Code)
	lines := drainNDJSON(t, w.Body.String())
	require.Len(t, lines, 1)
	assert.Contains(t, lines[0]["error"], `"label"`)
}

func TestSearchLabelValuesHandler_ForwardsLabel(t *testing.T) {
	mq := &searchMockQuerier{
		valuesFn: func(_ string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("prod", 1.0)}, nil)
		},
	}
	h := SearchLabelValuesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_values?label=env"))
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "env", mq.lastName)
}

func TestSearchHandlers_RequireSearchParameter(t *testing.T) {
	const missingErr = "a search[] or search_expr parameter is required"
	queryable := newSearchMockQueryable(&searchMockQuerier{})
	labelNames := SearchLabelNamesHandler(queryable, enabledSearchConfig(), validation.MockDefaultOverrides())
	metricNames := SearchMetricNamesHandler(queryable, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())
	tests := []struct {
		name    string
		handler http.Handler
		target  string
		wantErr string
	}{
		{name: "label_names without search", handler: labelNames, target: "/api/v1/search/label_names", wantErr: missingErr},
		{name: "label_names with misspelled search_expr", handler: labelNames, target: "/api/v1/search/label_names?search_expression=foo", wantErr: missingErr + `; ignored unknown parameters: "search_expression"`},
		{name: "label_names with match[] only", handler: labelNames, target: "/api/v1/search/label_names?match[]=up", wantErr: missingErr},
		{name: "metric_names without search", handler: metricNames, target: "/api/v1/search/metric_names?limit=5", wantErr: missingErr},
		{name: "metric_names with empty search_expr", handler: metricNames, target: "/api/v1/search/metric_names?search_expr=", wantErr: missingErr},
		{name: "metric_names with empty search[]", handler: metricNames, target: "/api/v1/search/metric_names?search[]=", wantErr: "invalid search params: search term 0 is empty"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			tc.handler.ServeHTTP(w, newSearchHandlerRequest(t, tc.target))
			assert.Equal(t, http.StatusBadRequest, w.Code)
			lines := drainNDJSON(t, w.Body.String())
			require.Len(t, lines, 1)
			assert.Equal(t, tc.wantErr, lines[0]["error"])
		})
	}
}

func TestSearchLabelValuesHandler_DoesNotRequireSearchParameter(t *testing.T) {
	req, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?label=env"), true, 0)
	require.NoError(t, err)
	assert.Empty(t, req.params.Terms)
	assert.Empty(t, req.params.Expression())

	// sort_by=score still needs a search, because there is no other source of a score.
	_, err = parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?label=env&sort_by=score"), true, 0)
	require.EqualError(t, err, "sort_by=score requires search[] or search_expr to be set")
}

func TestParseSearchRequest_UnknownParameters(t *testing.T) {
	tests := map[string]struct {
		query       string
		wantWarning string
	}{
		"known parameters only": {
			query: "search[]=a&limit=5&label=env",
		},
		"misspelled parameter": {
			query:       "search[]=a&fuz_alg=substring",
			wantWarning: `ignored unknown parameters: "fuz_alg"`,
		},
		"repeated misspelled parameter is named once": {
			query:       "search[]=a&fuz_alg=substring&fuz_alg=jarowinkler&fuz_alg=subsequence",
			wantWarning: `ignored unknown parameters: "fuz_alg"`,
		},
		"several parameters are sorted, and a repeated one is named once": {
			query:       "search[]=a&zz=1&case_sensitiv=false&zz=2",
			wantWarning: `ignored unknown parameters: "case_sensitiv", "zz"`,
		},
		"empty name": {
			query:       "search[]=a&=x",
			wantWarning: `ignored unknown parameters: ""`,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			req, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_names?"+tc.query), false, 0)
			require.NoError(t, err)
			if tc.wantWarning == "" {
				require.NoError(t, req.unknownParamsWarning)
				return
			}
			require.EqualError(t, req.unknownParamsWarning, tc.wantWarning)
		})
	}

	t.Run("POST form body", func(t *testing.T) {
		body := strings.NewReader("search[]=a&body_param=1")
		r := httptest.NewRequest(http.MethodPost, "/api/v1/search/label_names?url_param=1", body)
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req, err := parseSearchRequest(r, false, 0)
		require.NoError(t, err)
		require.EqualError(t, req.unknownParamsWarning, `ignored unknown parameters: "body_param", "url_param"`)
	})

	t.Run("parse error names the unknown parameters", func(t *testing.T) {
		_, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?lable=job"), true, 0)
		require.EqualError(t, err, `missing required parameter "label"; ignored unknown parameters: "lable"`)
	})

	t.Run("parse error without unknown parameters", func(t *testing.T) {
		_, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values"), true, 0)
		require.EqualError(t, err, `missing required parameter "label"`)
	})
}

// TestSearchRequestParams_MatchParser checks that each parameter list holds exactly the parameters that its parser
// reads. Otherwise a new parameter gets the unknown parameter warning, and a parameter that the parser no longer
// reads is ignored without a warning.
func TestSearchRequestParams_MatchParser(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "search_handler.go", nil, 0)
	require.NoError(t, err)

	formSelectors := map[*ast.SelectorExpr]bool{}
	for fnName, want := range map[string]map[string]struct{}{
		"parseSearchRequest":         searchRequestParams,
		"parseSearchMetadataRequest": searchMetadataRequestParams,
	} {
		idx := slices.IndexFunc(f.Decls, func(d ast.Decl) bool {
			fn, ok := d.(*ast.FuncDecl)
			return ok && fn.Name.Name == fnName
		})
		require.GreaterOrEqual(t, idx, 0, "%s not found", fnName)
		body := f.Decls[idx].(*ast.FuncDecl).Body

		isQ := func(e ast.Expr) bool {
			id, ok := e.(*ast.Ident)
			return ok && id.Name == "q"
		}
		read := map[string]struct{}{}
		addRead := func(e ast.Expr) {
			lit, ok := e.(*ast.BasicLit)
			require.True(t, ok && lit.Kind == token.STRING, "parameter name at %s is not a string literal", fset.Position(e.Pos()))
			name, err := strconv.Unquote(lit.Value)
			require.NoError(t, err)
			read[name] = struct{}{}
		}
		// Every use of q must be one of the forms below, so that a read through another helper fails the test.
		recognised := map[*ast.Ident]bool{}
		var formSelector *ast.SelectorExpr
		ast.Inspect(body, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.AssignStmt: // q := r.Form
				if len(n.Lhs) == 1 && isQ(n.Lhs[0]) {
					recognised[n.Lhs[0].(*ast.Ident)] = true
					formSelector, _ = n.Rhs[0].(*ast.SelectorExpr)
				}
			case *ast.IndexExpr: // q["name"]
				if isQ(n.X) {
					addRead(n.Index)
					recognised[n.X.(*ast.Ident)] = true
				}
			case *ast.CallExpr:
				if sel, ok := n.Fun.(*ast.SelectorExpr); ok && isQ(sel.X) && sel.Sel.Name == "Get" { // q.Get("name")
					addRead(n.Args[0])
					recognised[sel.X.(*ast.Ident)] = true
				}
				if fn, ok := n.Fun.(*ast.Ident); ok && fn.Name == "parseBoolParam" && isQ(n.Args[0]) { // parseBoolParam(q, "name", def)
					addRead(n.Args[1])
					recognised[n.Args[0].(*ast.Ident)] = true
				}
				if fn, ok := n.Fun.(*ast.Ident); ok && fn.Name == "unknownSearchParamsWarning" && isQ(n.Args[0]) { // unknownSearchParamsWarning(q, known)
					recognised[n.Args[0].(*ast.Ident)] = true
				}
			}
			return true
		})
		ast.Inspect(body, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok && id.Name == "q" {
				assert.True(t, recognised[id], "unrecognised use of q in %s at %s", fnName, fset.Position(id.Pos()))
			}
			return true
		})
		require.NotNil(t, formSelector, "q := r.Form not found in %s", fnName)
		formSelectors[formSelector] = true

		assert.Equal(t, slices.Sorted(maps.Keys(want)), slices.Sorted(maps.Keys(read)), fnName)
	}

	// The handlers must read parameters only through q, so that a read through the request, in a parser or in a
	// handler, fails the test.
	ast.Inspect(f, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok && !formSelectors[sel] {
			switch sel.Sel.Name {
			case "Form", "PostForm", "MultipartForm", "FormValue", "PostFormValue", "FormFile", "URL":
				assert.Fail(t, "parameter read outside q", "%s at %s", sel.Sel.Name, fset.Position(sel.Pos()))
			}
		}
		return true
	})
}

func TestSearchHandlers_UnknownParametersWarning(t *testing.T) {
	const wantWarning = `ignored unknown parameters: "fuz_alg"`
	for _, iterErr := range []error{nil, errors.New("iteration failed")} {
		results := func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSliceAndError([]storage.SearchResult{sr("a", 1)}, nil, iterErr)
		}
		valueResults := func(_ string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSliceAndError([]storage.SearchResult{sr("a", 1)}, nil, iterErr)
		}

		for name, tc := range map[string]struct {
			handler http.Handler
			target  string
		}{
			"label names": {
				handler: SearchLabelNamesHandler(newSearchMockQueryable(&searchMockQuerier{namesFn: results}), enabledSearchConfig(), validation.MockDefaultOverrides()),
				target:  "/api/v1/search/label_names?search[]=a&fuz_alg=substring",
			},
			"label values": {
				handler: SearchLabelValuesHandler(newSearchMockQueryable(&searchMockQuerier{valuesFn: valueResults}), enabledSearchConfig(), validation.MockDefaultOverrides()),
				target:  "/api/v1/search/label_values?label=job&fuz_alg=substring",
			},
			"metric names": {
				handler: SearchMetricNamesHandler(newSearchMockQueryable(&searchMockQuerier{valuesFn: valueResults}), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()),
				target:  "/api/v1/search/metric_names?search[]=a&fuz_alg=substring",
			},
		} {
			t.Run(fmt.Sprintf("%s, iteration error: %v", name, iterErr), func(t *testing.T) {
				w := httptest.NewRecorder()
				tc.handler.ServeHTTP(w, newSearchHandlerRequest(t, tc.target))
				require.Equal(t, http.StatusOK, w.Code)

				lines := drainNDJSON(t, w.Body.String())
				require.Len(t, lines, 2)
				assert.Len(t, lines[0]["results"], 1)
				trailer := lines[1]
				if iterErr == nil {
					assert.Equal(t, "success", trailer["status"])
				} else {
					assert.Equal(t, "error", trailer["status"])
					assert.Equal(t, iterErr.Error(), trailer["error"])
				}
				assert.Equal(t, []any{wantWarning}, trailer["warnings"])
			})
		}
	}
}

func TestSearchMetricNamesHandler_ForwardsMetricNameLabel(t *testing.T) {
	mq := &searchMockQuerier{
		valuesFn: func(_ string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("metric_a", 1.0)}, nil)
		},
	}
	h := SearchMetricNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search[]=a"))
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, model.MetricNameLabel, mq.lastName, "metric_names endpoint must search the __name__ label")
}

func TestParseSortOrder_Cases(t *testing.T) {
	tests := []struct {
		name, sortBy, sortDir string
		dirExplicit           bool
		want                  storage.Ordering
		wantErr               bool
	}{
		{name: "alpha asc default", sortBy: "alpha", sortDir: "asc", want: storage.OrderByValueAsc},
		{name: "alpha dsc", sortBy: "alpha", sortDir: "dsc", want: storage.OrderByValueDesc},
		{name: "alpha desc (alias)", sortBy: "alpha", sortDir: "desc", want: storage.OrderByValueDesc},
		{name: "score with no explicit dir", sortBy: "score", sortDir: "", want: storage.OrderByScoreDesc},
		{name: "score with explicit dir rejected", sortBy: "score", sortDir: "asc", dirExplicit: true, wantErr: true},
		{name: "unknown sort_by rejected", sortBy: "magic", sortDir: "asc", wantErr: true},
		{name: "unknown sort_dir under alpha rejected", sortBy: "alpha", sortDir: "sideways", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseSortOrder(tc.sortBy, tc.sortDir, tc.dirExplicit)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

// TestParseSearchRequest_DefaultTimeRange pins the one-hour default window
// matched against Prometheus PR #18573. If either default ever drifts (e.g.
// back to model.Earliest/Latest), this test fails: an unspecified start/end
// must return endMs == "now" and startMs == "now - 1h".
func TestParseSearchRequest_DefaultTimeRange(t *testing.T) {
	r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=foo")
	before := time.Now().UnixMilli()
	req, err := parseSearchRequest(r, false, 0)
	after := time.Now().UnixMilli()
	require.NoError(t, err)

	assert.Equal(t, int64(3600000), req.endMs-req.startMs, "default window must be exactly one hour")
	// endMs should fall in [before, after] modulo the small slack of the
	// internal model.Now() call between us reading "before" and the handler
	// stamping the default. Add a 1s tolerance either side.
	assert.GreaterOrEqual(t, req.endMs, before-1000, "endMs must not predate the test start")
	assert.LessOrEqual(t, req.endMs, after+1000, "endMs must not exceed the test end")
}

// TestParseSearchRequest_RejectsInvertedTimeRange pins the upstream behaviour
// from Prometheus PR #18573: end < start is HTTP 400 with the exact error
// message clients are documented to expect, but end == start is fine.
func TestParseSearchRequest_RejectsInvertedTimeRange(t *testing.T) {
	t.Run("end before start is rejected", func(t *testing.T) {
		r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&start=7200&end=3600")
		_, err := parseSearchRequest(r, false, 0)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "end timestamp must not be before start timestamp")
	})
	t.Run("end equal to start is permitted", func(t *testing.T) {
		r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&start=3600&end=3600")
		req, err := parseSearchRequest(r, false, 0)
		require.NoError(t, err)
		assert.Equal(t, req.startMs, req.endMs)
	})
}

func TestParseSearchRequest_MetadataDefaultTimeRange(t *testing.T) {
	const defaultTimeRange = 2 * time.Hour

	t.Run("no start and no end ends the range now", func(t *testing.T) {
		r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a")
		before := time.Now().UnixMilli()
		req, err := parseSearchRequest(r, false, defaultTimeRange)
		after := time.Now().UnixMilli()
		require.NoError(t, err)

		assert.GreaterOrEqual(t, req.endMs, before)
		assert.LessOrEqual(t, req.endMs, after)
		assert.Equal(t, defaultTimeRange.Milliseconds(), req.endMs-req.startMs)
		require.EqualError(t, req.rangeWarning, newMetadataDefaultTimeRangeWarning(req.startMs, req.endMs).Error())
	})

	t.Run("only end ends the range at end", func(t *testing.T) {
		r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&end=10800")
		req, err := parseSearchRequest(r, false, defaultTimeRange)
		require.NoError(t, err)

		assert.Equal(t, int64(3600_000), req.startMs)
		assert.Equal(t, int64(10800_000), req.endMs)
		require.EqualError(t, req.rangeWarning, "start or end not given, applied a default: start=1970-01-01T01:00:00Z, end=1970-01-01T03:00:00Z")
	})

	t.Run("only start ends the range now", func(t *testing.T) {
		r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&start=3600")
		before := time.Now().UnixMilli()
		req, err := parseSearchRequest(r, false, defaultTimeRange)
		after := time.Now().UnixMilli()
		require.NoError(t, err)

		assert.Equal(t, int64(3600_000), req.startMs)
		assert.GreaterOrEqual(t, req.endMs, before)
		assert.LessOrEqual(t, req.endMs, after)
		require.EqualError(t, req.rangeWarning, newMetadataDefaultTimeRangeWarning(req.startMs, req.endMs).Error())
	})

	t.Run("start and end are unchanged", func(t *testing.T) {
		r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&start=3600&end=7200")
		req, err := parseSearchRequest(r, false, defaultTimeRange)
		require.NoError(t, err)

		assert.Equal(t, int64(3600_000), req.startMs)
		assert.Equal(t, int64(7200_000), req.endMs)
		assert.NoError(t, req.rangeWarning)
	})

	t.Run("disabled keeps the one hour default without a warning", func(t *testing.T) {
		r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a")
		req, err := parseSearchRequest(r, false, 0)
		require.NoError(t, err)

		assert.Equal(t, time.Hour.Milliseconds(), req.endMs-req.startMs)
		assert.NoError(t, req.rangeWarning)
	})
}

func TestSearchHandlers_MetadataDefaultTimeRangeWarning(t *testing.T) {
	limits := validation.MockOverrides(func(_ *validation.Limits, tenantLimits map[string]*validation.Limits) {
		tenantLimits["test"] = validation.MockDefaultLimits()
		tenantLimits["test"].MetadataDefaultTimeRange = model.Duration(2 * time.Hour)
	})

	for _, iterErr := range []error{nil, errors.New("iteration failed")} {
		results := func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSliceAndError([]storage.SearchResult{sr("a", 1)}, nil, iterErr)
		}
		valueResults := func(_ string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSliceAndError([]storage.SearchResult{sr("a", 1)}, nil, iterErr)
		}

		for name, tc := range map[string]struct {
			handler http.Handler
			target  string
		}{
			"label names": {
				handler: SearchLabelNamesHandler(newSearchMockQueryable(&searchMockQuerier{namesFn: results}), enabledSearchConfig(), limits),
				target:  "/api/v1/search/label_names?search[]=a&end=10800",
			},
			"label values": {
				handler: SearchLabelValuesHandler(newSearchMockQueryable(&searchMockQuerier{valuesFn: valueResults}), enabledSearchConfig(), limits),
				target:  "/api/v1/search/label_values?label=job&end=10800",
			},
			"metric names": {
				handler: SearchMetricNamesHandler(newSearchMockQueryable(&searchMockQuerier{valuesFn: valueResults}), enabledSearchConfig(), limits, log.NewNopLogger()),
				target:  "/api/v1/search/metric_names?search[]=a&end=10800",
			},
		} {
			t.Run(fmt.Sprintf("%s, iteration error: %v", name, iterErr), func(t *testing.T) {
				w := httptest.NewRecorder()
				tc.handler.ServeHTTP(w, newSearchHandlerRequest(t, tc.target))
				require.Equal(t, http.StatusOK, w.Code)

				lines := drainNDJSON(t, w.Body.String())
				require.Len(t, lines, 2)
				assert.Len(t, lines[0]["results"], 1)
				trailer := lines[1]
				if iterErr == nil {
					assert.Equal(t, "success", trailer["status"])
				} else {
					// The client already has results from the default range, so the error trailer also has the warning.
					assert.Equal(t, "error", trailer["status"])
					assert.Equal(t, iterErr.Error(), trailer["error"])
				}
				assert.Equal(t, []any{"start or end not given, applied a default: start=1970-01-01T01:00:00Z, end=1970-01-01T03:00:00Z"}, trailer["warnings"])
			})
		}
	}
}

func TestParseSearchRequest_ParamRoundTrip(t *testing.T) {
	r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=foo&search[]=bar&case_sensitive=false&fuzz_alg=jarowinkler&fuzz_threshold=75&sort_by=alpha&sort_dir=dsc&include_score=true&limit=42&batch_size=7&match[]={job=\"prom\"}")
	req, err := parseSearchRequest(r, false, 0)
	require.NoError(t, err)
	assert.Equal(t, []string{"foo", "bar"}, req.params.Terms)
	assert.False(t, req.params.CaseSensitive)
	assert.Equal(t, streaminglabelvalues.FuzzAlgJaroWinkler, req.params.FuzzAlg)
	assert.Equal(t, 75, req.params.FuzzThreshold)
	assert.Equal(t, storage.OrderByValueDesc, req.hints.OrderBy)
	assert.True(t, req.includeScore)
	assert.Equal(t, 42, req.limit, "user-facing limit is the URL value")
	assert.Equal(t, 43, req.hints.Limit, "downstream hint is limit+1 (the has_more probe)")
	assert.Equal(t, 7, req.batchSize)
	require.Len(t, req.matchers, 1, "one match[] entry → one matcher set")
	require.Len(t, req.matchers[0], 1)
	assert.Equal(t, "job", req.matchers[0][0].Name)
	assert.Equal(t, "prom", req.matchers[0][0].Value)
}

func TestParseSearchRequest_FuzzAlg(t *testing.T) {
	for value, want := range map[string]streaminglabelvalues.FuzzAlg{
		"":               streaminglabelvalues.FuzzAlgSubsequence,
		"subsequence":    streaminglabelvalues.FuzzAlgSubsequence,
		"jarowinkler":    streaminglabelvalues.FuzzAlgJaroWinkler,
		"substring":      streaminglabelvalues.FuzzAlgSubstring,
		"substring_left": streaminglabelvalues.FuzzAlgSubstringLeft,
	} {
		t.Run(value, func(t *testing.T) {
			r := newSearchHandlerRequest(t, "/api/v1/search/label_names?"+url.Values{"search[]": {"foo"}, "fuzz_alg": {value}}.Encode())
			req, err := parseSearchRequest(r, false, 0)
			require.NoError(t, err)
			assert.Equal(t, want, req.params.FuzzAlg)
		})
	}

	r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&fuzz_alg=banana")
	_, err := parseSearchRequest(r, false, 0)
	require.EqualError(t, err, `invalid fuzz_alg "banana" (allowed: subsequence, jarowinkler, substring, substring_left)`)
}

func TestParseSearchRequest_SearchExpr(t *testing.T) {
	tests := map[string]struct {
		query          url.Values
		wantTerms      []string
		wantExpression string
		wantOrder      storage.Ordering
	}{
		"expression": {
			query:          url.Values{"search_expr": {"foo AND NOT bar"}},
			wantExpression: "foo AND NOT bar",
		},
		"empty search[] values do not conflict": {
			query:          url.Values{"search[]": {"", ""}, "search_expr": {"foo"}},
			wantExpression: "foo",
		},
		"empty search_expr counts as absent": {
			query:     url.Values{"search[]": {"foo"}, "search_expr": {""}},
			wantTerms: []string{"foo"},
		},
		"only the first search_expr counts": {
			query:          url.Values{"search_expr": {"foo", "("}},
			wantExpression: "foo",
		},
		"sort_by=score accepts search_expr": {
			query:          url.Values{"search_expr": {"foo OR bar"}, "sort_by": {"score"}},
			wantExpression: "foo OR bar",
			wantOrder:      storage.OrderByScoreDesc,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			req, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_names?"+tc.query.Encode()), false, 0)
			require.NoError(t, err)
			assert.Equal(t, tc.wantTerms, req.params.Terms)
			assert.Equal(t, tc.wantExpression, req.params.Expression())
			assert.Equal(t, tc.wantOrder, req.hints.OrderBy)
		})
	}
}

func TestParseSearchRequest_SearchExprPOSTBodyBeforeURL(t *testing.T) {
	body := strings.NewReader(url.Values{"search_expr": {"from_body"}}.Encode())
	r := httptest.NewRequest(http.MethodPost, "/api/v1/search/label_names?search_expr=from_url", body)
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r = r.WithContext(user.InjectOrgID(r.Context(), "test"))

	req, err := parseSearchRequest(r, false, 0)
	require.NoError(t, err)
	assert.Equal(t, "from_body", req.params.Expression())
}

func TestParseSearchRequest_SearchExprErrors(t *testing.T) {
	tests := map[string]struct {
		query   url.Values
		wantErr string
	}{
		"search[] and search_expr": {
			query:   url.Values{"search[]": {"", "foo"}, "search_expr": {"bar"}},
			wantErr: "search[] and search_expr are mutually exclusive",
		},
		"only a negated term": {
			query:   url.Values{"search_expr": {"NOT go"}},
			wantErr: "invalid search_expr: search expression: every accepting path must require a positive term",
		},
		"parse error": {
			query:   url.Values{"search_expr": {"foo AND"}},
			wantErr: "invalid search_expr: search expression: expected term or (, got end of expression at position 7",
		},
		"only spaces": {
			query:   url.Values{"search_expr": {"  "}},
			wantErr: "invalid search_expr: search expression is empty",
		},
		"sort_by=score without search[] or search_expr": {
			query:   url.Values{"sort_by": {"score"}},
			wantErr: "sort_by=score requires search[] or search_expr to be set",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			// label_values, because only there can sort_by=score come without a search.
			_, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?label=job&"+tc.query.Encode()), true, 0)
			require.EqualError(t, err, tc.wantErr)
		})
	}
}

// TestSearchLabelNamesHandler_InvalidSearchExprReturns400BeforeQuerier proves
// that the handler rejects an invalid expression before it opens a querier.
func TestSearchLabelNamesHandler_InvalidSearchExprReturns400BeforeQuerier(t *testing.T) {
	h := SearchLabelNamesHandler(&erroringQueryable{err: errors.New("querier must not be opened")}, enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?"+url.Values{"search_expr": {"NOT go"}}.Encode()))
	assert.Equal(t, http.StatusBadRequest, w.Code)
	lines := drainNDJSON(t, w.Body.String())
	require.Len(t, lines, 1)
	assert.Equal(t, "bad_data", lines[0]["errorType"])
	assert.Equal(t, "invalid search_expr: search expression: every accepting path must require a positive term", lines[0]["error"])
}

func TestSearchLabelValuesHandler_ForwardsSearchExpr(t *testing.T) {
	mq := &searchMockQuerier{}
	h := SearchLabelValuesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_values?"+url.Values{"label": {"job"}, "search_expr": {"api AND NOT test"}, "fuzz_alg": {"substring"}}.Encode()))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.NotNil(t, mq.lastParams)
	assert.Empty(t, mq.lastParams.Terms)
	assert.Equal(t, "api AND NOT test", mq.lastParams.Expression())
	assert.Equal(t, streaminglabelvalues.FuzzAlgSubstring, mq.lastParams.FuzzAlg)
}

// TestParseSearchRequest_BatchSizeZeroKeepsDefault pins the post-rename
// contract: batch_size=0 means "server-determined" and falls back to
// searchDefaultBatchSize. Previously Mimir rejected 0; upstream accepts it.
func TestParseSearchRequest_BatchSizeZeroKeepsDefault(t *testing.T) {
	r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&batch_size=0")
	req, err := parseSearchRequest(r, false, 0)
	require.NoError(t, err)
	assert.Equal(t, searchDefaultBatchSize, req.batchSize)
}

// TestSearchLabelNamesHandler_AcceptsPOSTForm covers the spec parity case:
// the routes are registered for POST and the query parameters can ride on
// the form body. r.ParseForm() should reach them.
func TestSearchLabelNamesHandler_AcceptsPOSTForm(t *testing.T) {
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("a", 1.0)}, nil)
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	body := strings.NewReader("search[]=foo&include_score=true")
	r := httptest.NewRequest(http.MethodPost, "/api/v1/search/label_names", body)
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r = r.WithContext(user.InjectOrgID(r.Context(), "test"))

	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	assert.Equal(t, http.StatusOK, w.Code)
	require.NotNil(t, mq.lastParams)
	assert.Equal(t, []string{"foo"}, mq.lastParams.Terms, "POST form body must reach the parser")
}

func TestSearchLabelNamesHandler_MissingTenantReturns400(t *testing.T) {
	// Deliberately do not inject org ID — searcherForRequest must reject.
	mq := &searchMockQuerier{}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())
	r := httptest.NewRequest(http.MethodGet, "/api/v1/search/label_names?search[]=a", nil)

	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))
	lines := drainNDJSON(t, w.Body.String())
	require.Len(t, lines, 1)
	assert.Equal(t, "error", lines[0]["status"])
	assert.Equal(t, "bad_data", lines[0]["errorType"])
}

func TestSearchLabelNamesHandler_QueryableOpenErrorReturns500(t *testing.T) {
	wantErr := errors.New("open boom")
	h := SearchLabelNamesHandler(&erroringQueryable{err: wantErr}, enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a"))
	assert.Equal(t, http.StatusInternalServerError, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))
	lines := drainNDJSON(t, w.Body.String())
	require.Len(t, lines, 1)
	assert.Equal(t, "error", lines[0]["status"])
	assert.Equal(t, "internal", lines[0]["errorType"])
	assert.Contains(t, lines[0]["error"], "open querier")
}

func TestSearchLabelNamesHandler_QuerierNotMimirSearcherReturns500(t *testing.T) {
	h := SearchLabelNamesHandler(plainQueryable{}, enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a"))
	assert.Equal(t, http.StatusInternalServerError, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))
	lines := drainNDJSON(t, w.Body.String())
	require.Len(t, lines, 1)
	assert.Equal(t, "error", lines[0]["status"])
	assert.Equal(t, "internal", lines[0]["errorType"])
	assert.Contains(t, lines[0]["error"], "does not support search")
}

// TestSearchLabelNamesHandler_EmptyResultsEmitsTrailerOnly pins that the
// handler does not emit an empty {"results":[]} batch line when the iterator
// has nothing to yield — only the success trailer reaches the wire.
func TestSearchLabelNamesHandler_EmptyResultsEmitsTrailerOnly(t *testing.T) {
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.EmptySearchResultSet()
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a"))
	assert.Equal(t, http.StatusOK, w.Code)
	lines := drainNDJSON(t, w.Body.String())
	require.Len(t, lines, 1, "no batch line; only the success trailer")
	assert.Equal(t, "success", lines[0]["status"])
}

// TestSearchLabelNamesHandler_RepeatedMatchUnionsSelectors pins the OR
// semantics for repeated match[] selectors: each selector is run independently
// and the resulting SearchResultSets are merged (with dedup), matching the
// upstream /api/v1/labels and Prometheus PR #18573 behaviour.
func TestSearchLabelNamesHandler_RepeatedMatchUnionsSelectors(t *testing.T) {
	// The mock returns different results per matcher set so we can verify
	// both calls happened AND the union was emitted.
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, matchers ...*labels.Matcher) storage.SearchResultSet {
			require.Len(t, matchers, 1, "each call sees exactly one selector's matchers")
			switch matchers[0].Name {
			case "job":
				return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("a", 1.0), sr("shared", 1.0)}, nil)
			case "env":
				return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("b", 1.0), sr("shared", 1.0)}, nil)
			default:
				t.Fatalf("unexpected matcher %s=%q", matchers[0].Name, matchers[0].Value)
				return nil
			}
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&match[]={job=%22api%22}&match[]={env=%22prod%22}"))
	assert.Equal(t, http.StatusOK, w.Code)

	lines := drainNDJSON(t, w.Body.String())
	require.NotEmpty(t, lines)
	// Collect every result value across all batch lines (everything but the trailer).
	var got []string
	for _, line := range lines[:len(lines)-1] {
		for _, r := range line["results"].([]any) {
			got = append(got, r.(map[string]any)["name"].(string))
		}
	}
	assert.ElementsMatch(t, []string{"a", "b", "shared"}, got, "selectors unioned and duplicates collapsed")
}

func TestSearchMetricNamesHandler_MetadataEnrichesRecords(t *testing.T) {
	// The search returns bare metric names; the handler enriches them from the
	// querier's FetchMetricMetadata (the metadata fan-out) above every merge.
	mq := &searchMockQuerier{
		valuesFn: func(_ string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice([]storage.SearchResult{
				sr("http_requests_total", 1.0),
				sr("cpu_usage_seconds", 1.0),
			}, nil)
		},
		metadata: map[string]metadata.Metadata{
			"http_requests_total": {Type: model.MetricTypeCounter, Help: "Total HTTP requests."},
			"cpu_usage_seconds":   {Type: model.MetricTypeGauge, Help: "CPU usage.", Unit: "seconds"},
		},
	}
	h := SearchMetricNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search[]=a&include_metadata=true"))
	assert.Equal(t, http.StatusOK, w.Code)
	require.NotEmpty(t, mq.fetchedNames, "the handler must fetch metadata for the returned names")
	lines := drainNDJSON(t, w.Body.String())
	require.Len(t, lines, 2)
	batch := lines[0]["results"].([]any)
	require.Len(t, batch, 2)
	first := batch[0].(map[string]any)
	assert.Equal(t, "http_requests_total", first["name"])
	assert.Equal(t, "counter", first["type"])
	assert.Equal(t, "Total HTTP requests.", first["help"])
	_, hasUnit := first["unit"]
	assert.False(t, hasUnit, "empty unit must omit field")
	second := batch[1].(map[string]any)
	assert.Equal(t, "cpu_usage_seconds", second["name"])
	assert.Equal(t, "gauge", second["type"])
	assert.Equal(t, "seconds", second["unit"])
}

func TestSearchMetricNamesHandler_MetadataFetchScopedByMatchers(t *testing.T) {
	// The handler must thread the request's selector into the metadata fetch, so
	// a tenant-federation-aware fetcher can scope metadata to the same tenants
	// each selector's search touched (via a __tenant_id__ matcher).
	mq := &searchMockQuerier{
		valuesFn: func(_ string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("http_requests_total", 1.0)}, nil)
		},
		metadata: map[string]metadata.Metadata{
			"http_requests_total": {Type: model.MetricTypeCounter},
		},
	}
	h := SearchMetricNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())

	target := "/api/v1/search/metric_names?search[]=a&include_metadata=true&" + url.Values{"match[]": {`{job="api"}`}}.Encode()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, target))
	assert.Equal(t, http.StatusOK, w.Code)

	require.NotEmpty(t, mq.fetchedMatcherSets, "the handler must fetch metadata")
	require.Len(t, mq.fetchedMatcherSets[0], 1, "the request's one selector set must be forwarded to the metadata fetch")
	require.Len(t, mq.fetchedMatcherSets[0][0], 1, "the selector's single matcher must be forwarded")
	got := mq.fetchedMatcherSets[0][0][0]
	assert.Equal(t, labels.MatchEqual, got.Type)
	assert.Equal(t, "job", got.Name)
	assert.Equal(t, "api", got.Value)
}

func TestSearchMetricNamesHandler_MissingMetadataLeavesFieldsEmpty(t *testing.T) {
	// Result without inline metadata — simulates store-gateway-sourced
	// hits (no metadata available) or metrics the ingester didn't have
	// recorded metadata for. The handler must leave Type/Help/Unit absent.
	mq := &searchMockQuerier{
		valuesFn: func(_ string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("orphan_metric", 1.0)}, nil)
		},
	}
	h := SearchMetricNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search[]=a&include_metadata=true"))
	assert.Equal(t, http.StatusOK, w.Code)
	lines := drainNDJSON(t, w.Body.String())
	require.Len(t, lines, 2)
	rec := lines[0]["results"].([]any)[0].(map[string]any)
	assert.Equal(t, "orphan_metric", rec["name"])
	_, hasType := rec["type"]
	assert.False(t, hasType, "missing metadata leaves enrichment fields absent")
	_, hasWarns := lines[1]["warnings"]
	assert.False(t, hasWarns)
}

func TestSearchMetricNamesHandler_IncludeScoreAndMetadataCompose(t *testing.T) {
	mq := &searchMockQuerier{
		valuesFn: func(_ string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("http_requests_total", 0.92)}, nil)
		},
		metadata: map[string]metadata.Metadata{"http_requests_total": {Type: model.MetricTypeCounter, Help: "h"}},
	}
	h := SearchMetricNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search[]=a&include_metadata=true&include_score=true"))
	lines := drainNDJSON(t, w.Body.String())
	rec := lines[0]["results"].([]any)[0].(map[string]any)
	assert.Equal(t, "http_requests_total", rec["name"])
	assert.InDelta(t, 0.92, rec["score"], 1e-9)
	assert.Equal(t, "counter", rec["type"])
	assert.Equal(t, "h", rec["help"])
}

func TestSearchMetricNamesHandler_ShouldFetchMetadataFromIngesters(t *testing.T) {
	makeQueryable := func(dist Distributor) storage.Queryable {
		var cfg Config
		flagext.DefaultValues(&cfg)

		limits := defaultLimitsConfig()
		limits.QueryIngestersWithin = 0 // Always query the ingester leaf, regardless of time range.
		overrides := validation.NewOverrides(limits, nil)

		distQueryable := NewDistributorQueryable(dist, newMockConfigProvider(0), stats.NewQueryMetrics(nil), log.NewNopLogger())
		return newMultiQueryable(cfg, distQueryable, nil, overrides, stats.NewQueryMetrics(nil), log.NewNopLogger())
	}

	searchValues := func(results ...string) func(context.Context, model.Time, model.Time, string, *streaminglabelvalues.Params, *storage.SearchHints, []*labels.Matcher) storage.SearchResultSet {
		set := make([]storage.SearchResult, len(results))
		for i, v := range results {
			set[i] = storage.SearchResult{Value: v, Score: 1.0}
		}
		return func(context.Context, model.Time, model.Time, string, *streaminglabelvalues.Params, *storage.SearchHints, []*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice(set, nil)
		}
	}

	t.Run("enriches metric names via the metadata fan-out across the full querier stack", func(t *testing.T) {
		var gotReq *client.MetricsMetadataRequest
		// Results are ascending (the merge assumes each source is pre-sorted).
		dist := &mockDistributor{searchLabelValuesFn: searchValues("cpu_usage_seconds", "http_requests_total")}
		// Metadata is produced only by the metadata fan-out RPC, never alongside
		// the series results: enrichment working therefore proves the handler
		// does not rely on metadata riding along with series (the original bug).
		dist.On("MetricsMetadata", mock.Anything, mock.Anything).
			Run(func(args mock.Arguments) { gotReq = args.Get(1).(*client.MetricsMetadataRequest) }).
			Return([]scrape.MetricMetadata{
				{MetricFamily: "cpu_usage_seconds", Type: model.MetricTypeGauge, Help: "CPU usage.", Unit: "seconds"},
				{MetricFamily: "http_requests_total", Type: model.MetricTypeCounter, Help: "Total HTTP requests."},
			}, nil)

		h := SearchMetricNamesHandler(makeQueryable(dist), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())
		w := httptest.NewRecorder()
		h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search[]=a&include_metadata=true"))

		require.Equal(t, http.StatusOK, w.Code)
		lines := drainNDJSON(t, w.Body.String())
		require.Len(t, lines, 2)
		batch := lines[0]["results"].([]any)
		require.Len(t, batch, 2)

		cpuRec := batch[0].(map[string]any)
		assert.Equal(t, "cpu_usage_seconds", cpuRec["name"])
		assert.Equal(t, "gauge", cpuRec["type"])
		assert.Equal(t, "CPU usage.", cpuRec["help"])
		assert.Equal(t, "seconds", cpuRec["unit"])

		httpRec := batch[1].(map[string]any)
		assert.Equal(t, "http_requests_total", httpRec["name"])
		assert.Equal(t, "counter", httpRec["type"])
		assert.Equal(t, "Total HTTP requests.", httpRec["help"])

		require.NotNil(t, gotReq, "the metadata fan-out RPC must be invoked")
		// http_requests is the family name an OpenMetrics counter would be stored under.
		assert.Equal(t, []string{"cpu_usage_seconds", "http_requests_total", "http_requests"}, gotReq.MetricNames)
	})

	t.Run("leaves results un-enriched when the metadata fetch fails", func(t *testing.T) {
		dist := &mockDistributor{searchLabelValuesFn: searchValues("http_requests_total")}
		dist.On("MetricsMetadata", mock.Anything, mock.Anything).Return([]scrape.MetricMetadata(nil), errors.New("boom"))

		h := SearchMetricNamesHandler(makeQueryable(dist), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())
		w := httptest.NewRecorder()
		h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search[]=a&include_metadata=true"))

		require.Equal(t, http.StatusOK, w.Code, "a metadata fetch failure must not fail the request")
		lines := drainNDJSON(t, w.Body.String())
		require.Len(t, lines, 2)
		rec := lines[0]["results"].([]any)[0].(map[string]any)
		assert.Equal(t, "http_requests_total", rec["name"])
		_, hasType := rec["type"]
		assert.False(t, hasType, "a failed metadata fetch leaves enrichment fields absent")
	})

	// Ported from the Prometheus search API tests (prometheus/prometheus#19824, prometheus/prometheus#19910).
	t.Run("resolves metric family metadata for suffixed metric names", func(t *testing.T) {
		gauge := metadata.Metadata{Type: model.MetricTypeGauge, Help: "Number of goroutines."}
		counter := metadata.Metadata{Type: model.MetricTypeCounter, Help: "Total CPU time.", Unit: "seconds"}
		histogram := metadata.Metadata{Type: model.MetricTypeHistogram, Help: "Request duration.", Unit: "seconds"}
		summary := metadata.Metadata{Type: model.MetricTypeSummary, Help: "GC duration.", Unit: "seconds"}
		gaugeHistogram := metadata.Metadata{Type: model.MetricTypeGaugeHistogram, Help: "Queue size."}
		info := metadata.Metadata{Type: model.MetricTypeInfo, Help: "Target information."}
		unknown := metadata.Metadata{Type: model.MetricTypeUnknown, Help: "Custom metric."}

		for _, tc := range []struct {
			name string
			// stored is the ingester metadata, keyed by metric family name. Each
			// record comes from a different ingester, in the order that they answer.
			stored   map[string][]metadata.Metadata
			matching map[string]metadata.Metadata
			missing  []string
		}{
			{
				name:     "gauge",
				stored:   map[string][]metadata.Metadata{"go_goroutines": {gauge}},
				matching: map[string]metadata.Metadata{"go_goroutines": gauge},
				missing:  []string{"go_goroutines_total", "go_goroutines_count", "go_goroutines_bucket", "go_goroutines_info"},
			},
			{
				name:     "name without underscore",
				stored:   map[string][]metadata.Metadata{"up": {gauge}},
				matching: map[string]metadata.Metadata{"up": gauge},
				missing:  []string{"uptime"},
			},
			{
				name:     "OpenMetrics counter",
				stored:   map[string][]metadata.Metadata{"process_cpu_seconds": {counter}},
				matching: map[string]metadata.Metadata{"process_cpu_seconds_total": counter},
				missing:  []string{"process_cpu_seconds_created", "process_cpu_seconds_sum", "process_cpu_seconds_bucket", "process_cpu_seconds_total_total"},
			},
			{
				name:     "Prometheus counter",
				stored:   map[string][]metadata.Metadata{"process_cpu_seconds_total": {counter}},
				matching: map[string]metadata.Metadata{"process_cpu_seconds_total": counter},
				missing:  []string{"process_cpu_seconds"},
			},
			{
				// x_total_total is not a series of the x_total family.
				name:     "Prometheus counter with doubled suffix",
				stored:   map[string][]metadata.Metadata{"process_cpu_seconds_total": {counter}},
				matching: map[string]metadata.Metadata{"process_cpu_seconds_total": counter},
				missing:  []string{"process_cpu_seconds_total_total"},
			},
			{
				name:     "info with doubled suffix",
				stored:   map[string][]metadata.Metadata{"build_info": {info}},
				matching: map[string]metadata.Metadata{"build_info": info},
				missing:  []string{"build_info_info"},
			},
			{
				name: "exact metadata for doubled suffix",
				stored: map[string][]metadata.Metadata{
					"requests_total_total": {{Type: model.MetricTypeGauge, Help: "Independent gauge."}},
					"requests_total":       {{Type: model.MetricTypeCounter, Help: "Requests."}},
				},
				matching: map[string]metadata.Metadata{"requests_total_total": {Type: model.MetricTypeGauge, Help: "Independent gauge."}},
			},
			{
				// A record whose type allows a suffix wins over a smaller HELP.
				name: "conflicting types with compatible type first",
				stored: map[string][]metadata.Metadata{"requests": {
					{Type: model.MetricTypeCounter, Help: "Requests."},
					{Type: model.MetricTypeGauge, Help: "In-flight requests."},
				}},
				matching: map[string]metadata.Metadata{"requests_total": {Type: model.MetricTypeCounter, Help: "Requests."}},
			},
			{
				name: "conflicting types with compatible type last",
				stored: map[string][]metadata.Metadata{"requests": {
					{Type: model.MetricTypeGauge, Help: "In-flight requests."},
					{Type: model.MetricTypeCounter, Help: "Requests."},
				}},
				matching: map[string]metadata.Metadata{"requests_total": {Type: model.MetricTypeCounter, Help: "Requests."}},
			},
			{
				name: "exact metadata takes precedence",
				stored: map[string][]metadata.Metadata{
					"http_request_duration_seconds_count": {{Type: model.MetricTypeGauge, Help: "Independent gauge."}},
					"http_request_duration_seconds":       {histogram},
				},
				matching: map[string]metadata.Metadata{"http_request_duration_seconds_count": {Type: model.MetricTypeGauge, Help: "Independent gauge."}},
			},
			{
				name:   "histogram",
				stored: map[string][]metadata.Metadata{"http_request_duration_seconds": {histogram}},
				matching: map[string]metadata.Metadata{
					"http_request_duration_seconds":        histogram,
					"http_request_duration_seconds_bucket": histogram,
					"http_request_duration_seconds_sum":    histogram,
					"http_request_duration_seconds_count":  histogram,
				},
				missing: []string{"http_request_duration_seconds_created", "http_request_duration_seconds_total", "http_request_duration_seconds_gsum", "http_request_duration_seconds_gcount"},
			},
			{
				name:   "summary",
				stored: map[string][]metadata.Metadata{"go_gc_duration_seconds": {summary}},
				matching: map[string]metadata.Metadata{
					"go_gc_duration_seconds":       summary,
					"go_gc_duration_seconds_sum":   summary,
					"go_gc_duration_seconds_count": summary,
				},
				missing: []string{"go_gc_duration_seconds_created", "go_gc_duration_seconds_bucket", "go_gc_duration_seconds_total"},
			},
			{
				// OpenMetrics text uses _gsum and _gcount, the protobuf format
				// uses _sum and _count.
				name:   "gauge histogram",
				stored: map[string][]metadata.Metadata{"queue_size": {gaugeHistogram}},
				matching: map[string]metadata.Metadata{
					"queue_size":        gaugeHistogram,
					"queue_size_bucket": gaugeHistogram,
					"queue_size_gsum":   gaugeHistogram,
					"queue_size_gcount": gaugeHistogram,
					"queue_size_sum":    gaugeHistogram,
					"queue_size_count":  gaugeHistogram,
				},
				missing: []string{"queue_size_total", "queue_size_created"},
			},
			{
				name:     "info",
				stored:   map[string][]metadata.Metadata{"target": {info}},
				matching: map[string]metadata.Metadata{"target_info": info},
				missing:  []string{"target_total", "target_created"},
			},
			{
				name:     "unknown type",
				stored:   map[string][]metadata.Metadata{"custom_metric": {unknown}},
				matching: map[string]metadata.Metadata{"custom_metric": unknown},
				missing:  []string{"custom_metric_total", "custom_metric_sum", "custom_metric_count", "custom_metric_created"},
			},
			{
				// x_count matches both its own family and the x family, so the
				// ingester finds more families than there are results. The fetch
				// limit must still leave room for the y family.
				name: "fetch limit covers family names",
				stored: map[string][]metadata.Metadata{
					"x_count": {gauge},
					"x":       {histogram},
					"y":       {summary},
				},
				matching: map[string]metadata.Metadata{"x_count": gauge, "y_sum": summary},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var series []string
				for name := range tc.matching {
					series = append(series, name)
				}
				series = append(series, tc.missing...)
				// The merge requires each source to be sorted.
				slices.Sort(series)

				dist := &ingesterMetadataDistributor{
					mockDistributor:   &mockDistributor{searchLabelValuesFn: searchValues(series...)},
					stored:            map[string][]scrape.MetricMetadata{},
					recordPerIngester: true,
				}
				for family, mds := range tc.stored {
					for _, md := range mds {
						dist.stored[family] = append(dist.stored[family], scrape.MetricMetadata{MetricFamily: family, Type: md.Type, Help: md.Help, Unit: md.Unit})
					}
				}

				h := SearchMetricNamesHandler(makeQueryable(dist), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())
				w := httptest.NewRecorder()
				h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search[]=a&include_metadata=true"))
				require.Equal(t, http.StatusOK, w.Code)

				lines := drainNDJSON(t, w.Body.String())
				require.NotEmpty(t, lines)
				got := map[string]map[string]any{}
				for _, line := range lines[:len(lines)-1] {
					for _, r := range line["results"].([]any) {
						rec := r.(map[string]any)
						got[rec["name"].(string)] = rec
					}
				}
				require.Len(t, got, len(series))

				for name, want := range tc.matching {
					rec := got[name]
					assert.Equal(t, string(want.Type), rec["type"], "type of %s", name)
					assert.Equal(t, want.Help, rec["help"], "help of %s", name)
					if want.Unit == "" {
						assert.NotContains(t, rec, "unit", "unit of %s", name)
					} else {
						assert.Equal(t, want.Unit, rec["unit"], "unit of %s", name)
					}
				}
				for _, name := range tc.missing {
					rec := got[name]
					assert.NotContains(t, rec, "type", "%s must not be enriched", name)
					assert.NotContains(t, rec, "help", "%s must not be enriched", name)
					assert.NotContains(t, rec, "unit", "%s must not be enriched", name)
				}

				require.NotEmpty(t, dist.requests, "the metadata fan-out RPC must be invoked")
				for _, req := range dist.requests {
					unique := slices.Clone(req.MetricNames)
					slices.Sort(unique)
					assert.Equal(t, len(req.MetricNames), len(slices.Compact(unique)), "requested metric names must not repeat: %v", req.MetricNames)
				}
			})
		}
	})

	t.Run("does not fetch metadata for the has_more probe result", func(t *testing.T) {
		// The handler reads limit+1 results to detect has_more. With the default
		// limit equal to the fetch batch size, the probe result is alone in the
		// second batch, which must not fan out to the ingesters.
		series := make([]string, 0, searchDefaultLimit+1)
		for i := range searchDefaultLimit + 1 {
			series = append(series, fmt.Sprintf("m%03d", i))
		}

		dist := &ingesterMetadataDistributor{
			mockDistributor: &mockDistributor{searchLabelValuesFn: searchValues(series...)},
			stored:          map[string][]scrape.MetricMetadata{},
		}

		h := SearchMetricNamesHandler(makeQueryable(dist), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())
		w := httptest.NewRecorder()
		h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search[]=a&include_metadata=true"))
		require.Equal(t, http.StatusOK, w.Code)

		require.Len(t, dist.requests, 1, "only the results within the limit may be fetched")
		assert.Equal(t, series[:searchDefaultLimit], dist.requests[0].MetricNames)

		lines := drainNDJSON(t, w.Body.String())
		require.NotEmpty(t, lines)
		assert.Equal(t, true, lines[len(lines)-1]["has_more"])
	})

	t.Run("enriches a family and its suffixed name in different batches", func(t *testing.T) {
		// x is in the first batch and x_bucket is in the second.
		series := []string{"x"}
		for i := range searchDefaultBatchSize {
			series = append(series, fmt.Sprintf("x_a%03d", i))
		}
		series = append(series, "x_bucket")
		require.True(t, slices.IsSorted(series))

		dist := &ingesterMetadataDistributor{
			mockDistributor: &mockDistributor{searchLabelValuesFn: searchValues(series...)},
			stored: map[string][]scrape.MetricMetadata{
				"x": {{MetricFamily: "x", Type: model.MetricTypeHistogram, Help: "Histogram."}},
			},
		}

		h := SearchMetricNamesHandler(makeQueryable(dist), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())
		w := httptest.NewRecorder()
		h.ServeHTTP(w, newSearchHandlerRequest(t, fmt.Sprintf("/api/v1/search/metric_names?search[]=a&include_metadata=true&batch_size=%d&limit=%d", searchDefaultBatchSize, len(series))))
		require.Equal(t, http.StatusOK, w.Code)

		require.Len(t, dist.requests, 2, "x and x_bucket must be in different batches")

		lines := drainNDJSON(t, w.Body.String())
		got := map[string]map[string]any{}
		for _, line := range lines[:len(lines)-1] {
			for _, r := range line["results"].([]any) {
				rec := r.(map[string]any)
				got[rec["name"].(string)] = rec
			}
		}
		for _, name := range []string{"x", "x_bucket"} {
			require.Contains(t, got, name)
			assert.Equal(t, "histogram", got[name]["type"], "type of %s", name)
		}
	})
}

// ingesterMetadataDistributor serves MetricsMetadata the way the ingester's
// userMetricsMetadata.toClientMetadata does for a MetricNames request: exact
// lookups by family name, where Limit caps the number of families found and
// LimitPerMetric caps the records per family. With LimitPerMetric 1, it returns
// the record that mimirpb.CompareMetricMetadata orders first.
type ingesterMetadataDistributor struct {
	*mockDistributor
	stored map[string][]scrape.MetricMetadata
	// recordPerIngester makes each stored record of a family come from a different ingester. With LimitPerMetric 1,
	// the distributor then returns all records of the family, so the querier pick decides between them.
	recordPerIngester bool
	requests          []*client.MetricsMetadataRequest
}

func (d *ingesterMetadataDistributor) MetricsMetadata(_ context.Context, req *client.MetricsMetadataRequest) ([]scrape.MetricMetadata, error) {
	d.requests = append(d.requests, req)
	if req.Limit == 0 {
		return nil, nil
	}
	var (
		out        []scrape.MetricMetadata
		numMetrics int32
	)
	for _, name := range req.MetricNames {
		if req.Limit > 0 && numMetrics >= req.Limit {
			break
		}
		mds, ok := d.stored[name]
		if !ok {
			continue
		}
		switch {
		case req.LimitPerMetric == 1 && d.recordPerIngester:
			// Each ingester holds one record, so each returns it.
		case req.LimitPerMetric == 1 && len(mds) > 1:
			mds = []scrape.MetricMetadata{slices.MinFunc(mds, func(a, b scrape.MetricMetadata) int {
				return mimirpb.CompareMetricMetadata(
					metadata.Metadata{Type: a.Type, Help: a.Help, Unit: a.Unit},
					metadata.Metadata{Type: b.Type, Help: b.Help, Unit: b.Unit},
				)
			})}
		case req.LimitPerMetric > 0 && int32(len(mds)) > req.LimitPerMetric:
			mds = mds[:req.LimitPerMetric]
		}
		out = append(out, mds...)
		numMetrics++
	}
	return out, nil
}

func TestSearchLabelNamesHandler_MetadataParamSilentlyIgnored(t *testing.T) {
	// include_metadata=true on the label-names endpoint is accepted (no 400) but the
	// supplier is never wired into label-names — the param is metric-specific
	// and silently ignored for forward-compatibility.
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("env", 1.0)}, nil)
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&include_metadata=true"))
	assert.Equal(t, http.StatusOK, w.Code)
	lines := drainNDJSON(t, w.Body.String())
	rec := lines[0]["results"].([]any)[0].(map[string]any)
	_, hasType := rec["type"]
	assert.False(t, hasType, "label_names must never emit type/help/unit even with include_metadata=true")
}

func TestSearchMetricNamesHandler_InvalidMetadataParamReturns400(t *testing.T) {
	h := SearchMetricNamesHandler(newSearchMockQueryable(&searchMockQuerier{}), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())
	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search[]=a&include_metadata=maybe"))
	assert.Equal(t, http.StatusBadRequest, w.Code)
}

func TestSearchLabelValuesHandler_NameLabelNotEnrichedWithMetadata(t *testing.T) {
	// label_values?label=__name__ looks like metric_names, but its record shape
	// can't carry Type/Help/Unit, so include_metadata must be ignored. Only the
	// metric-names handler enriches, so the label-values handler must never call
	// the metadata fetcher.
	mq := &searchMockQuerier{
		valuesFn: func(_ string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("metric_a", 1.0)}, nil)
		},
		metadata: map[string]metadata.Metadata{"metric_a": {Type: model.MetricTypeCounter, Help: "h"}},
	}
	h := SearchLabelValuesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_values?label=__name__&include_metadata=true"))
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "__name__", mq.lastName, "sanity: the searcher was invoked for __name__")
	assert.Empty(t, mq.fetchedNames, "label_values must not fetch metadata, even for label=__name__")
	rec := drainNDJSON(t, w.Body.String())[0]["results"].([]any)[0].(map[string]any)
	_, hasType := rec["type"]
	assert.False(t, hasType, "label_values records must never carry type/help/unit")
}

func TestSearchLabelValuesHandler_MalformedMetadataParamReturns400(t *testing.T) {
	// include_metadata is parsed on every endpoint, so a malformed value is a 400
	// even where the param has no effect on the response.
	h := SearchLabelValuesHandler(newSearchMockQueryable(&searchMockQuerier{}), enabledSearchConfig(), validation.MockDefaultOverrides())
	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_values?label=env&include_metadata=maybe"))
	assert.Equal(t, http.StatusBadRequest, w.Code)
}

// newBenchmarkSearchResults builds n SearchResults with uniform-length names
// and a non-zero score. When withMetadata is true each result also carries
// the same Type/Help/Unit fixture so the metadata-encoding cost shows up
// across all batches.
func newBenchmarkSearchResults(n int, withMetadata bool) []storage.SearchResult {
	out := make([]storage.SearchResult, n)
	for i := 0; i < n; i++ {
		if withMetadata {
			out[i] = srMD(fmt.Sprintf("v%07d", i), 0.5, model.MetricTypeCounter, "help text", "seconds")
		} else {
			out[i] = sr(fmt.Sprintf("v%07d", i), 0.5)
		}
	}
	return out
}

// benchmarkSearchHandlerRequest builds an authenticated GET request for the
// given handler path; the benchmark counterpart of newSearchHandlerRequest.
func benchmarkSearchHandlerRequest(target string) *http.Request {
	r := httptest.NewRequest(http.MethodGet, target, nil)
	return r.WithContext(user.InjectOrgID(r.Context(), "test"))
}

// BenchmarkSearchLabelNamesHandler_Encoding isolates the NDJSON encoding +
// batching cost of the streaming handler using an in-process mock searcher.
// Results are pre-built once per sub-case and recycled per request via a
// fresh NewSearchResultSetFromSlice iterator, so the timed loop reflects the
// per-record encoder + per-batch flush path, not data generation.
func BenchmarkSearchLabelNamesHandler_Encoding(b *testing.B) {
	type benchCase struct {
		results      int
		batchSize    int
		includeScore bool
	}
	cases := []benchCase{
		{10, 100, false},
		{100, 100, false},
		{1000, 100, false},
		{10_000, 100, false},
		{1000, 1, false},    // smallest batch_size: per-batch flush dominates
		{1000, 1000, false}, // single big batch
		{1000, 100, true},   // include_score adds a JSON field per record
	}

	for _, c := range cases {
		c := c
		fixture := newBenchmarkSearchResults(c.results, false)
		mq := &searchMockQuerier{
			namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
				return storage.NewSearchResultSetFromSlice(fixture, nil)
			},
		}
		h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

		// limit must be >= len(fixture) so the iterator emits every result.
		target := fmt.Sprintf("/api/v1/search/label_names?search[]=a&batch_size=%d&limit=%d", c.batchSize, c.results)
		if c.includeScore {
			target += "&include_score=true"
		}
		name := fmt.Sprintf("results=%d/batch=%d/include_score=%t", c.results, c.batchSize, c.includeScore)

		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, benchmarkSearchHandlerRequest(target))
				if w.Code != http.StatusOK {
					b.Fatalf("unexpected status %d", w.Code)
				}
			}
		})
	}
}

// BenchmarkSearchMetricNamesHandler_MetadataEncoding pins the marginal cost
// of the optional include_metadata=true path on /search/metric_names. The
// underlying mock returns results carrying inline metadata; the handler
// must serialise Type/Help/Unit when include_metadata=true and elide them
// when it is false.
func BenchmarkSearchMetricNamesHandler_MetadataEncoding(b *testing.B) {
	for _, results := range []int{100, 1000} {
		for _, withMetadata := range []bool{false, true} {
			results, withMetadata := results, withMetadata
			fixture := newBenchmarkSearchResults(results, withMetadata)
			mq := &searchMockQuerier{
				valuesFn: func(_ string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
					return storage.NewSearchResultSetFromSlice(fixture, nil)
				},
			}
			h := SearchMetricNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())

			target := fmt.Sprintf("/api/v1/search/metric_names?search[]=a&limit=%d&include_metadata=%t", results, withMetadata)
			name := fmt.Sprintf("results=%d/include_metadata=%t", results, withMetadata)

			b.Run(name, func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					w := httptest.NewRecorder()
					h.ServeHTTP(w, benchmarkSearchHandlerRequest(target))
					if w.Code != http.StatusOK {
						b.Fatalf("unexpected status %d", w.Code)
					}
				}
			})
		}
	}
}

func TestSearchMetadataHandler_BadRequest(t *testing.T) {
	for name, tc := range map[string]struct {
		query   string
		wantErr string
	}{
		"no search": {
			query:   "limit=10",
			wantErr: "a search parameter is required",
		},
		"empty search": {
			query:   "search=",
			wantErr: "a search parameter is required",
		},
		"old search parameters": {
			query:   "search[]=a&search_expr=a",
			wantErr: `a search parameter is required; ignored unknown parameters: "search[]", "search_expr"`,
		},
		"invalid search": {
			query:   "search=a%20b",
			wantErr: `invalid search: search expression: unexpected term "b" at position 2`,
		},
		"invalid algorithm": {
			query:   "search=a&algorithm=subsequence",
			wantErr: `invalid algorithm "subsequence" (allowed: substring)`,
		},
		"score order": {
			query:   "search=a&sort_by=score",
			wantErr: "sort_by=score is not supported by metadata search, because every match scores 1.0",
		},
		"invalid order": {
			query:   "search=a&sort_by=x",
			wantErr: `invalid sort_by "x" (allowed: alpha)`,
		},
		"newline in a search term": {
			query:   "search=" + url.QueryEscape("x AND \"a\nb\""),
			wantErr: "a metadata search term must not contain a newline",
		},
		"invalid case_sensitive": {
			query:   "search=a&case_sensitive=x",
			wantErr: `invalid case_sensitive: strconv.ParseBool: parsing "x": invalid syntax`,
		},
		"invalid sort_dir": {
			query:   "search=a&sort_dir=x",
			wantErr: `invalid sort_dir "x" (allowed: asc, dsc)`,
		},
		"invalid limit": {
			query:   "search=a&limit=x",
			wantErr: `invalid limit: strconv.Atoi: parsing "x": invalid syntax`,
		},
		"negative limit": {
			query:   "search=a&limit=-1",
			wantErr: "invalid limit: must be >= 0",
		},
		"invalid batch_size": {
			query:   "search=a&batch_size=x",
			wantErr: `invalid batch_size "x": must be non-negative integer`,
		},
		"batch_size above the maximum": {
			query:   "search=a&batch_size=10001",
			wantErr: "batch_size 10001 exceeds maximum 10000",
		},
		"bad request and unknown parameters": {
			query:   "search=a&algorithm=x&fuz_alg=x",
			wantErr: `invalid algorithm "x" (allowed: substring); ignored unknown parameters: "fuz_alg"`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			dist := &mockDistributor{searchMetricsMetadataFn: func(context.Context, *streaminglabelvalues.Params, *storage.SearchHints) storage.SearchResultSet {
				require.Fail(t, "the handler must not search after a bad request")
				return storage.EmptySearchResultSet()
			}}
			w := httptest.NewRecorder()
			SearchMetadataHandler(dist, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()).ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?"+tc.query))

			require.Equal(t, http.StatusBadRequest, w.Code)
			var got searchErrorEnvelope
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
			assert.Equal(t, searchErrorEnvelope{Status: "error", ErrorType: "bad_data", Error: tc.wantErr}, got)
		})
	}

	t.Run("several tenants", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/api/v1/search/metadata?search=a", nil)
		r = r.WithContext(user.InjectOrgID(r.Context(), "a|b"))
		w := httptest.NewRecorder()
		SearchMetadataHandler(&mockDistributor{}, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()).ServeHTTP(w, r)

		require.Equal(t, http.StatusBadRequest, w.Code)
		var got searchErrorEnvelope
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		assert.Equal(t, searchErrorEnvelope{Status: "error", ErrorType: "bad_data", Error: "metadata search does not support more than one tenant: multiple org IDs present"}, got)
	})

	t.Run("several tenants and unknown parameters", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/api/v1/search/metadata?search=a&fuz_alg=x", nil)
		r = r.WithContext(user.InjectOrgID(r.Context(), "a|b"))
		w := httptest.NewRecorder()
		SearchMetadataHandler(&mockDistributor{}, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()).ServeHTTP(w, r)

		require.Equal(t, http.StatusBadRequest, w.Code)
		var got searchErrorEnvelope
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		assert.Equal(t, searchErrorEnvelope{Status: "error", ErrorType: "bad_data", Error: `metadata search does not support more than one tenant: multiple org IDs present; ignored unknown parameters: "fuz_alg"`}, got)
	})
}

func TestSearchMetadataHandler_FeatureDisabled(t *testing.T) {
	w := httptest.NewRecorder()
	SearchMetadataHandler(&mockDistributor{}, Config{}, validation.MockDefaultOverrides(), log.NewNopLogger()).ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?search=a"))

	require.Equal(t, http.StatusNotFound, w.Code)
	assert.Contains(t, w.Body.String(), `"errorType":"feature_not_enabled"`)
}

func TestSearchMetadataHandler_TenantLimitClampsLimit(t *testing.T) {
	results := []storage.SearchResult{sr("a_total", 1), sr("b_total", 1), sr("c_total", 1)}
	limits := validation.MockOverrides(func(defaults *validation.Limits, _ map[string]*validation.Limits) {
		defaults.MaxLabelValuesLimit = 2
	})
	for name, tc := range map[string]struct {
		query        string
		wantReturned int
		wantWarning  bool
	}{
		"no limit":                      {query: "search=a&limit=0", wantReturned: 2, wantWarning: true},
		"limit above the tenant limit":  {query: "search=a&limit=5", wantReturned: 2, wantWarning: true},
		"limit within the tenant limit": {query: "search=a&limit=1", wantReturned: 1},
	} {
		t.Run(name, func(t *testing.T) {
			var gotHints *storage.SearchHints
			dist := &mockDistributor{searchMetricsMetadataFn: func(_ context.Context, _ *streaminglabelvalues.Params, hints *storage.SearchHints) storage.SearchResultSet {
				gotHints = hints
				return storage.NewSearchResultSetFromSlice(results[:hints.Limit], nil)
			}}
			dist.On("MetricsMetadata", mock.Anything, mock.Anything).Return([]scrape.MetricMetadata{
				{MetricFamily: "a_total", Type: model.MetricTypeCounter},
				{MetricFamily: "b_total", Type: model.MetricTypeCounter},
			}, nil)
			w := httptest.NewRecorder()
			SearchMetadataHandler(dist, enabledSearchConfig(), limits, log.NewNopLogger()).ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?"+tc.query))

			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			assert.Equal(t, &storage.SearchHints{OrderBy: storage.OrderByValueAsc, Limit: 2}, gotHints)
			lines := drainNDJSON(t, w.Body.String())
			trailer := lines[len(lines)-1]
			assert.Equal(t, "success", trailer["status"])
			assert.Equal(t, true, trailer["has_more"])
			assert.Equal(t, float64(tc.wantReturned), trailer["returned"])
			if !tc.wantWarning {
				assert.NotContains(t, trailer, "warnings")
				return
			}
			warnings := trailer["warnings"].([]any)
			require.Len(t, warnings, 1)
			assert.Contains(t, warnings[0], validation.MaxLabelValuesLimitFlag)
		})
	}
}

func TestSearchMetadataHandler(t *testing.T) {
	counter := metadata.Metadata{Type: model.MetricTypeCounter, Help: "Requests.", Unit: "requests"}
	gauge := metadata.Metadata{Type: model.MetricTypeGauge, Help: "Memory in use."}

	for name, tc := range map[string]struct {
		query             string
		results           []string
		wantExpression    string
		wantCaseSensitive bool
		wantHints         *storage.SearchHints
		wantNames         []string
		wantHasMore       bool
		wantMDRequests    int
	}{
		"defaults": {
			query:             "search=requests",
			results:           []string{"memory_bytes", "requests_total"},
			wantExpression:    "requests",
			wantCaseSensitive: true,
			wantHints:         &storage.SearchHints{OrderBy: storage.OrderByValueAsc, Limit: searchDefaultLimit + 1},
			wantNames:         []string{"memory_bytes", "requests_total"},
			wantMDRequests:    1,
		},
		"case insensitive, substring, descending, limited": {
			query:          "search=" + url.QueryEscape("Requests OR memory") + "&case_sensitive=false&algorithm=substring&sort_dir=desc&limit=1",
			results:        []string{"requests_total", "memory_bytes"},
			wantExpression: "Requests OR memory",
			wantHints:      &storage.SearchHints{OrderBy: storage.OrderByValueDesc, Limit: 2},
			wantNames:      []string{"requests_total"},
			wantHasMore:    true,
			wantMDRequests: 1,
		},
		"explicit alpha order, descending": {
			query:             "search=requests&sort_by=alpha&sort_dir=dsc",
			results:           []string{"requests_total", "memory_bytes"},
			wantExpression:    "requests",
			wantCaseSensitive: true,
			wantHints:         &storage.SearchHints{OrderBy: storage.OrderByValueDesc, Limit: searchDefaultLimit + 1},
			wantNames:         []string{"requests_total", "memory_bytes"},
			wantMDRequests:    1,
		},
		"no results": {
			query:             "search=requests",
			wantExpression:    "requests",
			wantCaseSensitive: true,
			wantHints:         &storage.SearchHints{OrderBy: storage.OrderByValueAsc, Limit: searchDefaultLimit + 1},
			wantNames:         []string{},
		},
	} {
		t.Run(name, func(t *testing.T) {
			var gotParams *streaminglabelvalues.Params
			var gotHints *storage.SearchHints
			dist := &ingesterMetadataDistributor{
				mockDistributor: &mockDistributor{searchMetricsMetadataFn: func(_ context.Context, params *streaminglabelvalues.Params, hints *storage.SearchHints) storage.SearchResultSet {
					gotParams, gotHints = params, hints
					results := make([]storage.SearchResult, 0, len(tc.results))
					for _, v := range tc.results {
						results = append(results, sr(v, 1))
					}
					return storage.NewSearchResultSetFromSlice(results, nil)
				}},
				stored: map[string][]scrape.MetricMetadata{
					"requests_total": {{MetricFamily: "requests_total", Type: counter.Type, Help: counter.Help, Unit: counter.Unit}},
					"memory_bytes":   {{MetricFamily: "memory_bytes", Type: gauge.Type, Help: gauge.Help}},
				},
			}
			// A default time range would add a warning to the other search endpoints.
			limits := validation.MockOverrides(func(defaults *validation.Limits, _ map[string]*validation.Limits) {
				defaults.MetadataDefaultTimeRange = model.Duration(time.Hour)
			})
			w := httptest.NewRecorder()
			SearchMetadataHandler(dist, enabledSearchConfig(), limits, log.NewNopLogger()).ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?"+tc.query))

			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			assert.Equal(t, searchAPIContentType, w.Header().Get("Content-Type"))
			require.NotNil(t, gotParams)
			assert.Equal(t, tc.wantExpression, gotParams.Expression())
			assert.Empty(t, gotParams.Terms)
			assert.Equal(t, tc.wantCaseSensitive, gotParams.CaseSensitive)
			assert.Equal(t, streaminglabelvalues.FuzzAlgSubstring, gotParams.FuzzAlg)
			assert.Zero(t, gotParams.FuzzThreshold)
			assert.Equal(t, tc.wantHints, gotHints)
			assert.Len(t, dist.requests, tc.wantMDRequests)

			lines := drainNDJSON(t, w.Body.String())
			require.NotEmpty(t, lines)
			names := []string{}
			for _, line := range lines[:len(lines)-1] {
				for _, r := range line["results"].([]any) {
					rec := r.(map[string]any)
					names = append(names, rec["name"].(string))
					assert.NotContains(t, rec, "score")
					switch rec["name"] {
					case "requests_total":
						assert.Equal(t, map[string]any{"name": "requests_total", "type": "counter", "help": "Requests.", "unit": "requests"}, rec)
					case "memory_bytes":
						assert.Equal(t, map[string]any{"name": "memory_bytes", "type": "gauge", "help": "Memory in use."}, rec)
					}
				}
			}
			assert.Equal(t, tc.wantNames, names)
			trailer := lines[len(lines)-1]
			assert.Equal(t, "success", trailer["status"])
			assert.Equal(t, tc.wantHasMore, trailer["has_more"])
			assert.Equal(t, float64(len(tc.wantNames)), trailer["returned"])
			assert.NotContains(t, trailer, "warnings", "metadata search has no default time range warning")
		})
	}
}

func TestSearchMetadataHandler_MetadataFetchFails(t *testing.T) {
	t.Run("before the first batch", func(t *testing.T) {
		dist := &mockDistributor{searchMetricsMetadataFn: func(context.Context, *streaminglabelvalues.Params, *storage.SearchHints) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("requests_total", 1)}, nil)
		}}
		dist.On("MetricsMetadata", mock.Anything, mock.Anything).Return([]scrape.MetricMetadata(nil), errors.New("ingesters unavailable"))
		w := httptest.NewRecorder()
		SearchMetadataHandler(dist, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()).ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?search=requests"))

		require.Equal(t, http.StatusInternalServerError, w.Code)
		var got searchErrorEnvelope
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		assert.Equal(t, searchErrorEnvelope{Status: "error", ErrorType: "internal", Error: "failed to fetch metric metadata: ingesters unavailable"}, got)
	})

	t.Run("after the first batch", func(t *testing.T) {
		// More results than the fetch batch floor, so the second fetch runs after the first batch is written.
		results := make([]storage.SearchResult, 0, searchDefaultBatchSize+1)
		for i := range searchDefaultBatchSize + 1 {
			results = append(results, sr(fmt.Sprintf("m%03d", i), 1))
		}
		dist := &mockDistributor{searchMetricsMetadataFn: func(context.Context, *streaminglabelvalues.Params, *storage.SearchHints) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice(results, nil)
		}}
		dist.On("MetricsMetadata", mock.Anything, mock.Anything).Return([]scrape.MetricMetadata(nil), nil).Once()
		dist.On("MetricsMetadata", mock.Anything, mock.Anything).Return([]scrape.MetricMetadata(nil), errors.New("ingesters unavailable")).Once()
		w := httptest.NewRecorder()
		SearchMetadataHandler(dist, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()).ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?search=m&limit=0"))

		require.Equal(t, http.StatusOK, w.Code)
		lines := drainNDJSON(t, w.Body.String())
		require.Len(t, lines, 2)
		assert.Len(t, lines[0]["results"], searchDefaultBatchSize)
		assert.Equal(t, map[string]any{"status": "error", "errorType": "internal", "error": "failed to fetch metric metadata: ingesters unavailable"}, lines[1])
		dist.AssertNumberOfCalls(t, "MetricsMetadata", 2)
	})
}

// TestSearchMetadataHandler_ResultWithoutRecordWarns removes the record of the gauge family queue_total between the
// search and the fetch. The counter family queue must not give its record to queue_total.
func TestSearchMetadataHandler_ResultWithoutRecordWarns(t *testing.T) {
	dist := &ingesterMetadataDistributor{
		mockDistributor: &mockDistributor{searchMetricsMetadataFn: func(context.Context, *streaminglabelvalues.Params, *storage.SearchHints) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("memory_bytes", 1), sr("queue_total", 1)}, nil)
		}},
		stored: map[string][]scrape.MetricMetadata{
			"memory_bytes": {{MetricFamily: "memory_bytes", Type: model.MetricTypeGauge, Help: "Memory in use."}},
			"queue":        {{MetricFamily: "queue", Type: model.MetricTypeCounter, Help: "Queued items."}},
		},
	}
	w := httptest.NewRecorder()
	SearchMetadataHandler(dist, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()).ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?search=m"))

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Len(t, dist.requests, 1)
	assert.Equal(t, []string{"memory_bytes", "queue_total"}, dist.requests[0].MetricNames, "the fetch asks only for the result family names")
	lines := drainNDJSON(t, w.Body.String())
	require.Len(t, lines, 2)
	assert.Equal(t, []any{
		map[string]any{"name": "memory_bytes", "type": "gauge", "help": "Memory in use."},
		map[string]any{"name": "queue_total"},
	}, lines[0]["results"])
	assert.Equal(t, "success", lines[1]["status"])
	assert.Equal(t, []any{errSearchMetadataMissing.Error()}, lines[1]["warnings"])
}

func TestSearchMetadataHandler_FetchBatchSize(t *testing.T) {
	newDistributor := func(n int) *ingesterMetadataDistributor {
		results := make([]storage.SearchResult, 0, n)
		stored := make(map[string][]scrape.MetricMetadata, n)
		for i := range n {
			name := fmt.Sprintf("m%03d", i)
			results = append(results, sr(name, 1))
			stored[name] = []scrape.MetricMetadata{{MetricFamily: name, Type: model.MetricTypeGauge}}
		}
		return &ingesterMetadataDistributor{
			mockDistributor: &mockDistributor{searchMetricsMetadataFn: func(context.Context, *streaminglabelvalues.Params, *storage.SearchHints) storage.SearchResultSet {
				return storage.NewSearchResultSetFromSlice(results, nil)
			}},
			stored: stored,
		}
	}

	t.Run("a batch_size below the floor still fetches the metadata of all results in one request", func(t *testing.T) {
		dist := newDistributor(3)
		w := httptest.NewRecorder()
		SearchMetadataHandler(dist, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()).ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?search=m&batch_size=1"))

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		lines := drainNDJSON(t, w.Body.String())
		require.Len(t, lines, 4, "three batches of one result and the trailer")
		for _, line := range lines[:3] {
			assert.Len(t, line["results"], 1)
		}
		require.Len(t, dist.requests, 1)
		assert.Equal(t, []string{"m000", "m001", "m002"}, dist.requests[0].MetricNames)
	})

	t.Run("the default limit does not fetch the metadata of the result past the limit", func(t *testing.T) {
		dist := newDistributor(searchDefaultLimit + 1)
		w := httptest.NewRecorder()
		SearchMetadataHandler(dist, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()).ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?search=m"))

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		lines := drainNDJSON(t, w.Body.String())
		trailer := lines[len(lines)-1]
		assert.Equal(t, true, trailer["has_more"])
		assert.Equal(t, float64(searchDefaultLimit), trailer["returned"])
		require.Len(t, dist.requests, 1)
		assert.Len(t, dist.requests[0].MetricNames, searchDefaultLimit)
	})
}

func TestSearchMetadataHandler_SearchFails(t *testing.T) {
	dist := &mockDistributor{searchMetricsMetadataFn: func(context.Context, *streaminglabelvalues.Params, *storage.SearchHints) storage.SearchResultSet {
		return storage.ErrSearchResultSet(errors.New("an ingester does not support metric metadata search"))
	}}
	w := httptest.NewRecorder()
	SearchMetadataHandler(dist, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()).ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?search=requests"))

	require.Equal(t, http.StatusInternalServerError, w.Code)
	var got searchErrorEnvelope
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	assert.Equal(t, searchErrorEnvelope{Status: "error", ErrorType: "internal", Error: "an ingester does not support metric metadata search"}, got)
}

func TestSearchMetadataHandler_OtherParametersAreUnknown(t *testing.T) {
	var gotParams *streaminglabelvalues.Params
	dist := &ingesterMetadataDistributor{
		mockDistributor: &mockDistributor{searchMetricsMetadataFn: func(_ context.Context, params *streaminglabelvalues.Params, _ *storage.SearchHints) storage.SearchResultSet {
			gotParams = params
			return storage.NewSearchResultSetFromSlice([]storage.SearchResult{sr("requests_total", 1)}, nil)
		}},
		stored: map[string][]scrape.MetricMetadata{
			"requests_total": {{MetricFamily: "requests_total", Type: model.MetricTypeCounter, Help: "Requests."}},
		},
	}
	w := httptest.NewRecorder()
	SearchMetadataHandler(dist, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()).ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?search=requests&search[]=memory&search_expr=memory&fuzz_alg=jarowinkler"+
		"&match[]=%7B&start=x&end=x&label=job&include_metadata=x&include_score=true&fuzz_threshold=999"))

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.NotNil(t, gotParams)
	assert.Equal(t, "requests", gotParams.Expression())
	assert.Empty(t, gotParams.Terms)
	assert.Equal(t, streaminglabelvalues.FuzzAlgSubstring, gotParams.FuzzAlg)
	assert.Zero(t, gotParams.FuzzThreshold)
	lines := drainNDJSON(t, w.Body.String())
	require.Len(t, lines, 2)
	assert.Equal(t, []any{map[string]any{"name": "requests_total", "type": "counter", "help": "Requests."}}, lines[0]["results"], "include_score must not add a score")
	assert.Equal(t, []any{`ignored unknown parameters: "end", "fuzz_alg", "fuzz_threshold", "include_metadata", "include_score", "label", "match[]", "search[]", "search_expr", "start"`}, lines[len(lines)-1]["warnings"])
}

func TestParseSearchRequest_MetadataParameterNamesUnknownOutsideMetadata(t *testing.T) {
	req, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a&search=b&algorithm=jarowinkler"), false, 0)
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, req.params.Terms)
	assert.Equal(t, streaminglabelvalues.FuzzAlgSubsequence, req.params.FuzzAlg)
	require.EqualError(t, req.unknownParamsWarning, `ignored unknown parameters: "algorithm", "search"`)
}

func TestParseSearchRequest_NewlineAllowedOutsideMetadata(t *testing.T) {
	_, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_names?search[]=a%0Ab"), false, 0)
	require.NoError(t, err)
}
