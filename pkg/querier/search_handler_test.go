// SPDX-License-Identifier: AGPL-3.0-only

package querier

import (
	"bufio"
	"context"
	"encoding/base64"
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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a"))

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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a"))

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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&include_score=true"))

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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&batch_size=2"))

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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&limit=2"))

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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&limit=2"))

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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&limit=10"))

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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&limit=10&batch_size=2"))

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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&limit=10"))

	assert.Equal(t, `{"status":"success","has_more":false,"returned":0}`+"\n", w.Body.String())
}

// TestSearchLabelNamesHandler_HintsLimitIsLimitPlusOne pins that the
// downstream Searcher sees hints.Limit set to userLimit+1 so the +1
// probe survives all the way to the iterator.
func TestSearchLabelNamesHandler_HintsLimitIsLimitPlusOne(t *testing.T) {
	mq := &searchMockQuerier{
		namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.EmptySearchResultSet()
		},
	}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&limit=50"))
	assert.Equal(t, 51, mq.lastHints.Limit, "user limit must arrive at the searcher as limit+1 (the has_more probe)")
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
	h.ServeHTTP(w, newSearchHandlerRequest(t, fmt.Sprintf("/api/v1/search/label_names?search=a&limit=%d", math.MaxInt)))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a"))

	lines := drainNDJSON(t, w.Body.String())
	trailer := lines[len(lines)-1]
	warnsField := trailer["warnings"].([]any)
	require.Len(t, warnsField, 1)
	assert.Equal(t, "source-warning", warnsField[0])
	// A warning must not flip has_more. Only the probe record sets it.
	assert.Equal(t, false, trailer["has_more"])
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
			url:       "/api/v1/search/label_names?search=a&include_score=true",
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
			url:       "/api/v1/search/metric_names?search=a&include_score=true",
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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a"))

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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a"))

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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a"))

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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a"))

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
		{name: "invalid algorithm", query: "algorithm=banana"},
		{name: "invalid threshold (non-integer)", query: "threshold=abc"},
		{name: "invalid threshold (out of range)", query: "threshold=200"},
		{name: "invalid sort_by", query: "sort_by=cosine"},
		// Include a search so parseSortOrder validates the sort_dir+score combination.
		{name: "sort_dir with sort_by=score rejected", query: "search=foo&sort_by=score&sort_dir=asc"},
		{name: "invalid sort_dir", query: "sort_dir=sideways"},
		{name: "negative limit", query: "limit=-1"},
		{name: "negative batch_size", query: "batch_size=-1"},
		{name: "non-integer batch_size", query: "batch_size=abc"},
		{name: "batch_size above maximum", query: "batch_size=1000000000"},
		{name: "invalid include_score", query: "include_score=maybe"},
		{name: "invalid case_sensitive", query: "case_sensitive=maybe"},
		{name: "unparseable start", query: "start=not-a-time"},
		{name: "invalid match selector", query: "match[]=foo%7Bbar"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&"+tc.query))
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
	const missingErr = "a search parameter is required"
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
		{name: "label_names with misspelled search", handler: labelNames, target: "/api/v1/search/label_names?search_expression=foo", wantErr: missingErr + `; ignored unknown parameters: "search_expression"`},
		{name: "label_names with match[] only", handler: labelNames, target: "/api/v1/search/label_names?match[]=up", wantErr: missingErr},
		{name: "metric_names without search", handler: metricNames, target: "/api/v1/search/metric_names?limit=5", wantErr: missingErr},
		{name: "metric_names with empty search", handler: metricNames, target: "/api/v1/search/metric_names?search=", wantErr: missingErr},
		{name: "metric_names with the old search names", handler: metricNames, target: "/api/v1/search/metric_names?search[]=a&search_expr=a", wantErr: missingErr + `; ignored unknown parameters: "search[]", "search_expr"`},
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
	req, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?label=env"), searchEndpointLabelValues, 0)
	require.NoError(t, err)
	assert.Empty(t, req.params.Terms)
	assert.Empty(t, req.params.Expression())

	// sort_by=score still needs a search, because there is no other source of a score.
	_, err = parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?label=env&sort_by=score"), searchEndpointLabelValues, 0)
	require.EqualError(t, err, "sort_by=score requires search to be set")
}

func TestParseSearchRequest_UnknownParameters(t *testing.T) {
	tests := map[string]struct {
		query       string
		wantWarning string
	}{
		"known parameters only": {
			query: "search=a&limit=5&label=env",
		},
		"misspelled parameter": {
			query:       "search=a&fuz_alg=substring",
			wantWarning: `ignored unknown parameters: "fuz_alg"`,
		},
		"repeated misspelled parameter is named once": {
			query:       "search=a&fuz_alg=substring&fuz_alg=jarowinkler&fuz_alg=subsequence",
			wantWarning: `ignored unknown parameters: "fuz_alg"`,
		},
		"several parameters are sorted, and a repeated one is named once": {
			query:       "search=a&zz=1&case_sensitiv=false&zz=2",
			wantWarning: `ignored unknown parameters: "case_sensitiv", "zz"`,
		},
		"empty name": {
			query:       "search=a&=x",
			wantWarning: `ignored unknown parameters: ""`,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			req, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_names?"+tc.query), searchEndpointLabelNames, 0)
			require.NoError(t, err)
			if tc.wantWarning == "" {
				require.NoError(t, req.unknownParamsWarning)
				return
			}
			require.EqualError(t, req.unknownParamsWarning, tc.wantWarning)
		})
	}

	t.Run("POST form body", func(t *testing.T) {
		body := strings.NewReader("search=a&body_param=1")
		r := httptest.NewRequest(http.MethodPost, "/api/v1/search/label_names?url_param=1", body)
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req, err := parseSearchRequest(r, searchEndpointLabelNames, 0)
		require.NoError(t, err)
		require.EqualError(t, req.unknownParamsWarning, `ignored unknown parameters: "body_param", "url_param"`)
	})

	t.Run("parse error names the unknown parameters", func(t *testing.T) {
		_, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?lable=job"), searchEndpointLabelValues, 0)
		require.EqualError(t, err, `missing required parameter "label"; ignored unknown parameters: "lable"`)
	})

	t.Run("parse error without unknown parameters", func(t *testing.T) {
		_, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values"), searchEndpointLabelValues, 0)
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
			case *ast.AssignStmt:
				if len(n.Lhs) != 1 || !isQ(n.Lhs[0]) {
					break
				}
				switch rhs := n.Rhs[0].(type) {
				case *ast.SelectorExpr: // q := r.Form
					require.Nil(t, formSelector, "second q := r.Form in %s at %s", fnName, fset.Position(n.Pos()))
					formSelector = rhs
					recognised[n.Lhs[0].(*ast.Ident)] = true
				case *ast.CallExpr: // q = cursor.formValues(); TestSearchCursor_FormValuesAreKnownParams checks its keys.
					if sel, ok := rhs.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "formValues" {
						recognised[n.Lhs[0].(*ast.Ident)] = true
					}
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
				if fn, ok := n.Fun.(*ast.Ident); ok && fn.Name == "decodeSearchCursor" && isQ(n.Args[0]) { // decodeSearchCursor(q, endpoint, known)
					read["cursor"] = struct{}{}
					recognised[n.Args[0].(*ast.Ident)] = true
				}
				if fn, ok := n.Fun.(*ast.Ident); ok && fn.Name == "parseSearchLimit" && isQ(n.Args[0]) { // parseSearchLimit(q)
					read["limit"] = struct{}{}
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
		metadataDist := &mockDistributor{searchMetricsMetadataFn: func(context.Context, *streaminglabelvalues.Params, *storage.SearchHints) storage.SearchResultSet {
			return storage.NewSearchResultSetFromSliceAndError([]storage.SearchResult{sr("a", 1)}, nil, iterErr)
		}}
		metadataDist.On("MetricsMetadata", mock.Anything, mock.Anything).Return([]scrape.MetricMetadata{{MetricFamily: "a", Type: model.MetricTypeGauge}}, nil)

		for name, tc := range map[string]struct {
			handler http.Handler
			target  string
		}{
			"label names": {
				handler: SearchLabelNamesHandler(newSearchMockQueryable(&searchMockQuerier{namesFn: results}), enabledSearchConfig(), validation.MockDefaultOverrides()),
				target:  "/api/v1/search/label_names?search=a&fuz_alg=substring",
			},
			"label values": {
				handler: SearchLabelValuesHandler(newSearchMockQueryable(&searchMockQuerier{valuesFn: valueResults}), enabledSearchConfig(), validation.MockDefaultOverrides()),
				target:  "/api/v1/search/label_values?label=job&fuz_alg=substring",
			},
			"metric names": {
				handler: SearchMetricNamesHandler(newSearchMockQueryable(&searchMockQuerier{valuesFn: valueResults}), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()),
				target:  "/api/v1/search/metric_names?search=a&fuz_alg=substring",
			},
			"metadata": {
				handler: SearchMetadataHandler(metadataDist, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()),
				target:  "/api/v1/search/metadata?search=a&fuz_alg=substring",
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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search=a"))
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
	r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search=foo")
	before := time.Now().UnixMilli()
	req, err := parseSearchRequest(r, searchEndpointLabelNames, 0)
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
		r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&start=7200&end=3600")
		_, err := parseSearchRequest(r, searchEndpointLabelNames, 0)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "end timestamp must not be before start timestamp")
	})
	t.Run("end equal to start is permitted", func(t *testing.T) {
		r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&start=3600&end=3600")
		req, err := parseSearchRequest(r, searchEndpointLabelNames, 0)
		require.NoError(t, err)
		assert.Equal(t, req.startMs, req.endMs)
	})
}

func TestParseSearchRequest_MetadataDefaultTimeRange(t *testing.T) {
	const defaultTimeRange = 2 * time.Hour

	t.Run("no start and no end ends the range now", func(t *testing.T) {
		r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a")
		before := time.Now().UnixMilli()
		req, err := parseSearchRequest(r, searchEndpointLabelNames, defaultTimeRange)
		after := time.Now().UnixMilli()
		require.NoError(t, err)

		assert.GreaterOrEqual(t, req.endMs, before)
		assert.LessOrEqual(t, req.endMs, after)
		assert.Equal(t, defaultTimeRange.Milliseconds(), req.endMs-req.startMs)
		require.EqualError(t, req.rangeWarning, newMetadataDefaultTimeRangeWarning(req.startMs, req.endMs).Error())
	})

	t.Run("only end ends the range at end", func(t *testing.T) {
		r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&end=10800")
		req, err := parseSearchRequest(r, searchEndpointLabelNames, defaultTimeRange)
		require.NoError(t, err)

		assert.Equal(t, int64(3600_000), req.startMs)
		assert.Equal(t, int64(10800_000), req.endMs)
		require.EqualError(t, req.rangeWarning, "start or end not given, applied a default: start=1970-01-01T01:00:00Z, end=1970-01-01T03:00:00Z")
	})

	t.Run("only start ends the range now", func(t *testing.T) {
		r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&start=3600")
		before := time.Now().UnixMilli()
		req, err := parseSearchRequest(r, searchEndpointLabelNames, defaultTimeRange)
		after := time.Now().UnixMilli()
		require.NoError(t, err)

		assert.Equal(t, int64(3600_000), req.startMs)
		assert.GreaterOrEqual(t, req.endMs, before)
		assert.LessOrEqual(t, req.endMs, after)
		require.EqualError(t, req.rangeWarning, newMetadataDefaultTimeRangeWarning(req.startMs, req.endMs).Error())
	})

	t.Run("start and end are unchanged", func(t *testing.T) {
		r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&start=3600&end=7200")
		req, err := parseSearchRequest(r, searchEndpointLabelNames, defaultTimeRange)
		require.NoError(t, err)

		assert.Equal(t, int64(3600_000), req.startMs)
		assert.Equal(t, int64(7200_000), req.endMs)
		assert.NoError(t, req.rangeWarning)
	})

	t.Run("disabled keeps the one hour default without a warning", func(t *testing.T) {
		r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a")
		req, err := parseSearchRequest(r, searchEndpointLabelNames, 0)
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
				target:  "/api/v1/search/label_names?search=a&end=10800",
			},
			"label values": {
				handler: SearchLabelValuesHandler(newSearchMockQueryable(&searchMockQuerier{valuesFn: valueResults}), enabledSearchConfig(), limits),
				target:  "/api/v1/search/label_values?label=job&end=10800",
			},
			"metric names": {
				handler: SearchMetricNamesHandler(newSearchMockQueryable(&searchMockQuerier{valuesFn: valueResults}), enabledSearchConfig(), limits, log.NewNopLogger()),
				target:  "/api/v1/search/metric_names?search=a&end=10800",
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
	r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search=foo&case_sensitive=false&algorithm=jarowinkler&threshold=75&sort_by=alpha&sort_dir=dsc&include_score=true&limit=42&batch_size=7&match[]={job=\"prom\"}")
	req, err := parseSearchRequest(r, searchEndpointLabelNames, 0)
	require.NoError(t, err)
	assert.Empty(t, req.params.Terms)
	assert.Equal(t, "foo", req.params.Expression())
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

func TestParseSearchRequest_Algorithm(t *testing.T) {
	for value, want := range map[string]streaminglabelvalues.FuzzAlg{
		"":               streaminglabelvalues.FuzzAlgSubsequence,
		"subsequence":    streaminglabelvalues.FuzzAlgSubsequence,
		"jarowinkler":    streaminglabelvalues.FuzzAlgJaroWinkler,
		"substring":      streaminglabelvalues.FuzzAlgSubstring,
		"substring_left": streaminglabelvalues.FuzzAlgSubstringLeft,
	} {
		t.Run(value, func(t *testing.T) {
			r := newSearchHandlerRequest(t, "/api/v1/search/label_names?"+url.Values{"search": {"foo"}, "algorithm": {value}}.Encode())
			req, err := parseSearchRequest(r, searchEndpointLabelNames, 0)
			require.NoError(t, err)
			assert.Equal(t, want, req.params.FuzzAlg)
		})
	}

	r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&algorithm=banana")
	_, err := parseSearchRequest(r, searchEndpointLabelNames, 0)
	require.EqualError(t, err, `unsupported algorithm "banana": must be one of [subsequence jarowinkler substring substring_left]`)
}

func TestParseSearchRequest_Search(t *testing.T) {
	tests := map[string]struct {
		query          url.Values
		wantExpression string
		wantOrder      storage.Ordering
	}{
		"expression": {
			query:          url.Values{"search": {"foo AND NOT bar"}},
			wantExpression: "foo AND NOT bar",
		},
		"only the first search counts": {
			query:          url.Values{"search": {"foo", "("}},
			wantExpression: "foo",
		},
		"sort_by=score accepts search": {
			query:          url.Values{"search": {"foo OR bar"}, "sort_by": {"score"}},
			wantExpression: "foo OR bar",
			wantOrder:      storage.OrderByScoreDesc,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			req, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_names?"+tc.query.Encode()), searchEndpointLabelNames, 0)
			require.NoError(t, err)
			assert.Empty(t, req.params.Terms)
			assert.Equal(t, tc.wantExpression, req.params.Expression())
			assert.Equal(t, tc.wantOrder, req.hints.OrderBy)
		})
	}
}

func TestParseSearchRequest_SearchPOSTBodyBeforeURL(t *testing.T) {
	body := strings.NewReader(url.Values{"search": {"from_body"}}.Encode())
	r := httptest.NewRequest(http.MethodPost, "/api/v1/search/label_names?search=from_url", body)
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r = r.WithContext(user.InjectOrgID(r.Context(), "test"))

	req, err := parseSearchRequest(r, searchEndpointLabelNames, 0)
	require.NoError(t, err)
	assert.Equal(t, "from_body", req.params.Expression())
}

func TestParseSearchRequest_SearchErrors(t *testing.T) {
	tests := map[string]struct {
		query   url.Values
		wantErr string
	}{
		"only a negated term": {
			query:   url.Values{"search": {"NOT go"}},
			wantErr: "invalid search: search expression: every accepting path must require a positive term",
		},
		"parse error": {
			query:   url.Values{"search": {"foo AND"}},
			wantErr: "invalid search: search expression: expected term or (, got end of expression at position 7",
		},
		"only spaces": {
			query:   url.Values{"search": {"  "}},
			wantErr: "invalid search: search expression is empty",
		},
		"sort_by=score without search": {
			query:   url.Values{"sort_by": {"score"}},
			wantErr: "sort_by=score requires search to be set",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			// label_values, because only there can sort_by=score come without a search.
			_, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?label=job&"+tc.query.Encode()), searchEndpointLabelValues, 0)
			require.EqualError(t, err, tc.wantErr)
		})
	}
}

// TestSearchLabelNamesHandler_InvalidSearchReturns400BeforeQuerier proves
// that the handler rejects an invalid expression before it opens a querier.
func TestSearchLabelNamesHandler_InvalidSearchReturns400BeforeQuerier(t *testing.T) {
	h := SearchLabelNamesHandler(&erroringQueryable{err: errors.New("querier must not be opened")}, enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?"+url.Values{"search": {"NOT go"}}.Encode()))
	assert.Equal(t, http.StatusBadRequest, w.Code)
	lines := drainNDJSON(t, w.Body.String())
	require.Len(t, lines, 1)
	assert.Equal(t, "bad_data", lines[0]["errorType"])
	assert.Equal(t, "invalid search: search expression: every accepting path must require a positive term", lines[0]["error"])
}

func TestSearchLabelValuesHandler_ForwardsSearch(t *testing.T) {
	mq := &searchMockQuerier{}
	h := SearchLabelValuesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_values?"+url.Values{"label": {"job"}, "search": {"api AND NOT test"}, "algorithm": {"substring"}}.Encode()))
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
	r := newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&batch_size=0")
	req, err := parseSearchRequest(r, searchEndpointLabelNames, 0)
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

	body := strings.NewReader("search=foo&include_score=true")
	r := httptest.NewRequest(http.MethodPost, "/api/v1/search/label_names", body)
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r = r.WithContext(user.InjectOrgID(r.Context(), "test"))

	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	assert.Equal(t, http.StatusOK, w.Code)
	require.NotNil(t, mq.lastParams)
	assert.Equal(t, "foo", mq.lastParams.Expression(), "POST form body must reach the parser")
}

func TestSearchLabelNamesHandler_MissingTenantReturns400(t *testing.T) {
	// Deliberately do not inject org ID — searcherForRequest must reject.
	mq := &searchMockQuerier{}
	h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())
	r := httptest.NewRequest(http.MethodGet, "/api/v1/search/label_names?search=a", nil)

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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a"))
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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a"))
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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a"))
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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&match[]={job=%22api%22}&match[]={env=%22prod%22}"))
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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search=a&include_metadata=true"))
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

	target := "/api/v1/search/metric_names?search=a&include_metadata=true&" + url.Values{"match[]": {`{job="api"}`}}.Encode()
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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search=a&include_metadata=true"))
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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search=a&include_metadata=true&include_score=true"))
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
		overrides := validation.NewLimitsOverrides(limits, nil)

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
		h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search=a&include_metadata=true"))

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
		h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search=a&include_metadata=true"))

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
				h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search=a&include_metadata=true"))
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
		h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search=a&include_metadata=true"))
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
		h.ServeHTTP(w, newSearchHandlerRequest(t, fmt.Sprintf("/api/v1/search/metric_names?search=a&include_metadata=true&batch_size=%d&limit=%d", searchDefaultBatchSize, len(series))))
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
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&include_metadata=true"))
	assert.Equal(t, http.StatusOK, w.Code)
	lines := drainNDJSON(t, w.Body.String())
	rec := lines[0]["results"].([]any)[0].(map[string]any)
	_, hasType := rec["type"]
	assert.False(t, hasType, "label_names must never emit type/help/unit even with include_metadata=true")
}

func TestSearchMetricNamesHandler_InvalidMetadataParamReturns400(t *testing.T) {
	h := SearchMetricNamesHandler(newSearchMockQueryable(&searchMockQuerier{}), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())
	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?search=a&include_metadata=maybe"))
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
		target := fmt.Sprintf("/api/v1/search/label_names?search=a&batch_size=%d&limit=%d", c.batchSize, c.results)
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

			target := fmt.Sprintf("/api/v1/search/metric_names?search=a&limit=%d&include_metadata=%t", results, withMetadata)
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

// cursorSearchMock returns a searchMockQuerier whose searches behave like a
// backend: they apply the terms and the cursor of params, then the ordering
// and the limit of hints, to values.
func cursorSearchMock(values []string, md map[string]metadata.Metadata) *searchMockQuerier {
	search := func(params *streaminglabelvalues.Params, hints *storage.SearchHints) storage.SearchResultSet {
		vs, filter, err := streaminglabelvalues.BuildSortedSearch(values, params, hints.OrderBy)
		if err != nil {
			return storage.ErrSearchResultSet(err)
		}
		results, err := storage.ApplySearchHints(context.Background(), vs, &storage.SearchHints{Filter: filter, OrderBy: hints.OrderBy, Limit: hints.Limit})
		if err != nil {
			return storage.ErrSearchResultSet(err)
		}
		return storage.NewSearchResultSetFromSlice(results, nil)
	}
	return &searchMockQuerier{
		namesFn: func(params *streaminglabelvalues.Params, hints *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return search(params, hints)
		},
		valuesFn: func(_ string, params *streaminglabelvalues.Params, hints *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return search(params, hints)
		},
		metadata: md,
	}
}

// walkSearchPages requests target, then follows next_cursor until a page has
// none. It returns the records of every page, and the number of pages.
func walkSearchPages(t *testing.T, h http.Handler, path, target string) ([]map[string]any, int) {
	t.Helper()
	var records []map[string]any
	for pages := 1; pages <= 100; pages++ {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, newSearchHandlerRequest(t, target))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		lines := drainNDJSON(t, w.Body.String())
		require.NotEmpty(t, lines)
		for _, ln := range lines[:len(lines)-1] {
			for _, r := range ln["results"].([]any) {
				records = append(records, r.(map[string]any))
			}
		}
		trailer := lines[len(lines)-1]
		require.Equal(t, "success", trailer["status"])
		assert.NotContains(t, trailer, "warnings")
		next, ok := trailer["next_cursor"].(string)
		if !ok {
			assert.Equal(t, false, trailer["has_more"])
			return records, pages
		}
		assert.Equal(t, true, trailer["has_more"])
		target = path + "?cursor=" + url.QueryEscape(next)
	}
	require.FailNow(t, "the cursor walk did not end")
	return nil, 0
}

func TestSearchHandlers_CursorPagination(t *testing.T) {
	values := []string{"a1", "a2", "a3", "a4", "a5", "b1"}
	endpoints := []struct {
		name    string
		path    string
		query   string
		key     string
		handler func(storage.Queryable) http.Handler
	}{
		{
			name:  searchEndpointLabelNames,
			path:  "/api/v1/search/label_names",
			query: "search=a&algorithm=substring",
			key:   "name",
			handler: func(q storage.Queryable) http.Handler {
				return SearchLabelNamesHandler(q, enabledSearchConfig(), validation.MockDefaultOverrides())
			},
		},
		{
			// A label values search without terms pages on the cursor alone.
			name:  searchEndpointLabelValues,
			path:  "/api/v1/search/label_values",
			query: "label=job&match[]=up",
			key:   "value",
			handler: func(q storage.Queryable) http.Handler {
				return SearchLabelValuesHandler(q, enabledSearchConfig(), validation.MockDefaultOverrides())
			},
		},
		{
			name:  searchEndpointMetricNames,
			path:  "/api/v1/search/metric_names",
			query: "search=a&algorithm=substring",
			key:   "name",
			handler: func(q storage.Queryable) http.Handler {
				return SearchMetricNamesHandler(q, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())
			},
		},
	}
	for _, ep := range endpoints {
		for _, dir := range []string{"asc", "dsc"} {
			t.Run(ep.name+"/"+dir, func(t *testing.T) {
				want := slices.Clone(values)
				if ep.name != searchEndpointLabelValues {
					want = want[:5]
				}
				if dir == "dsc" {
					slices.Reverse(want)
				}
				mq := cursorSearchMock(values, nil)
				h := ep.handler(newSearchMockQueryable(mq))

				records, pages := walkSearchPages(t, h, ep.path, ep.path+"?"+ep.query+"&limit=2&sort_by=alpha&sort_dir="+dir)

				got := make([]string, 0, len(records))
				for _, r := range records {
					got = append(got, r[ep.key].(string))
				}
				assert.Equal(t, want, got)
				assert.Equal(t, (len(want)+1)/2, pages)
				// The last page resumes after the last value of the page before it.
				assert.Equal(t, want[(pages-1)*2-1], mq.lastParams.ResumeAfter)
				assert.Empty(t, mq.lastHints.ResumeAfter, "the cursor travels in params only")
				assert.Equal(t, 3, mq.lastHints.Limit)
				if dir == "dsc" {
					assert.Equal(t, storage.OrderByValueDesc, mq.lastHints.OrderBy)
				}
			})
		}
	}
}

// TestSearchHandlers_CursorWithUnknownParameters checks that a cursor request
// with parameters that the search endpoints do not read gets the next page and
// a trailer warning that names the parameters. Clients such as the Grafana
// Prometheus data source add their own parameters to every request.
func TestSearchHandlers_CursorWithUnknownParameters(t *testing.T) {
	values := []string{"a1", "a2", "a3", "a4", "a5", "b1"}
	const wantWarning = `ignored unknown parameters: "dashboardUID", "panelId"`
	endpoints := []struct {
		name    string
		path    string
		query   string
		key     string
		handler func(storage.Queryable) http.Handler
	}{
		{
			name:  searchEndpointLabelNames,
			path:  "/api/v1/search/label_names",
			query: "search=a&algorithm=substring",
			key:   "name",
			handler: func(q storage.Queryable) http.Handler {
				return SearchLabelNamesHandler(q, enabledSearchConfig(), validation.MockDefaultOverrides())
			},
		},
		{
			name:  searchEndpointLabelValues,
			path:  "/api/v1/search/label_values",
			query: "label=job&match[]=up",
			key:   "value",
			handler: func(q storage.Queryable) http.Handler {
				return SearchLabelValuesHandler(q, enabledSearchConfig(), validation.MockDefaultOverrides())
			},
		},
		{
			name:  searchEndpointMetricNames,
			path:  "/api/v1/search/metric_names",
			query: "search=a&algorithm=substring",
			key:   "name",
			handler: func(q storage.Queryable) http.Handler {
				return SearchMetricNamesHandler(q, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())
			},
		},
	}
	for _, ep := range endpoints {
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			t.Run(ep.name+"/"+method, func(t *testing.T) {
				mq := cursorSearchMock(values, nil)
				h := ep.handler(newSearchMockQueryable(mq))

				w := httptest.NewRecorder()
				h.ServeHTTP(w, newSearchHandlerRequest(t, ep.path+"?"+ep.query+"&limit=2"))
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				lines := drainNDJSON(t, w.Body.String())
				cursor, ok := lines[len(lines)-1]["next_cursor"].(string)
				require.True(t, ok, "the first page must have a next_cursor")

				// For a POST, one unknown parameter is in the URL and one is in the body.
				var r *http.Request
				if method == http.MethodGet {
					r = httptest.NewRequest(method, ep.path+"?cursor="+url.QueryEscape(cursor)+"&dashboardUID=x&panelId=7", nil)
				} else {
					r = httptest.NewRequest(method, ep.path+"?panelId=7", strings.NewReader("cursor="+url.QueryEscape(cursor)+"&dashboardUID=x"))
					r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				}
				r = r.WithContext(user.InjectOrgID(r.Context(), "test"))
				w = httptest.NewRecorder()
				h.ServeHTTP(w, r)
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())

				lines = drainNDJSON(t, w.Body.String())
				var got []string
				for _, ln := range lines[:len(lines)-1] {
					for _, res := range ln["results"].([]any) {
						got = append(got, res.(map[string]any)[ep.key].(string))
					}
				}
				assert.Equal(t, []string{"a3", "a4"}, got)
				assert.Equal(t, "a2", mq.lastParams.ResumeAfter)
				trailer := lines[len(lines)-1]
				assert.Equal(t, "success", trailer["status"])
				assert.Equal(t, true, trailer["has_more"])
				assert.NotEmpty(t, trailer["next_cursor"])
				assert.Equal(t, []any{wantWarning}, trailer["warnings"])
			})
		}
	}
}

func TestSearchHandlers_ScoreCursorPagination(t *testing.T) {
	values := []string{"a_b", "aab", "ab", "abab", "ba", "bab", "xab", "zz"}
	endpoints := []struct {
		name    string
		path    string
		query   string
		key     string
		handler func(storage.Queryable) http.Handler
	}{
		{
			name:  searchEndpointLabelNames,
			path:  "/api/v1/search/label_names",
			query: "search=ab",
			key:   "name",
			handler: func(q storage.Queryable) http.Handler {
				return SearchLabelNamesHandler(q, enabledSearchConfig(), validation.MockDefaultOverrides())
			},
		},
		{
			name:  searchEndpointLabelValues,
			path:  "/api/v1/search/label_values",
			query: "label=job&search=ab",
			key:   "value",
			handler: func(q storage.Queryable) http.Handler {
				return SearchLabelValuesHandler(q, enabledSearchConfig(), validation.MockDefaultOverrides())
			},
		},
		{
			name:  searchEndpointMetricNames,
			path:  "/api/v1/search/metric_names",
			query: "search=ab",
			key:   "name",
			handler: func(q storage.Queryable) http.Handler {
				return SearchMetricNamesHandler(q, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())
			},
		},
	}
	for _, ep := range endpoints {
		t.Run(ep.name, func(t *testing.T) {
			query := ep.query + "&algorithm=subsequence&sort_by=score&include_score=true"
			mq := cursorSearchMock(values, nil)
			h := ep.handler(newSearchMockQueryable(mq))

			want, pages := walkSearchPages(t, h, ep.path, ep.path+"?"+query)
			require.Equal(t, 1, pages)
			// The page boundaries must fall both between two scores and
			// between two values of one score.
			scores := map[float64]int{}
			for _, r := range want {
				scores[r["score"].(float64)]++
			}
			require.Greater(t, len(scores), 2, "the values must have more than two scores")
			require.Less(t, len(scores), len(want), "some values must have the same score")

			got, pages := walkSearchPages(t, h, ep.path, ep.path+"?"+query+"&limit=2")

			assert.Equal(t, want, got)
			assert.Equal(t, (len(want)+1)/2, pages)
			// The last page resumes after the last result of the page before it.
			last := want[(pages-1)*2-1]
			assert.Equal(t, last[ep.key], mq.lastParams.ResumeAfter)
			assert.Equal(t, last["score"], mq.lastParams.ScoreAfter)
			assert.Equal(t, storage.OrderByScoreDesc, mq.lastHints.OrderBy)
			assert.Empty(t, mq.lastHints.ResumeAfter, "the cursor travels in params only")
			assert.Zero(t, mq.lastHints.ScoreAfter, "the cursor travels in params only")
		})
	}
}

func TestCheckSearchLimit(t *testing.T) {
	limits := validation.MockOverrides(func(_ *validation.Limits, tenantLimits map[string]*validation.Limits) {
		for tenantID, v := range map[string]int{"five": 5, "three": 3, "fivehundred": 500, "unlimited": 0} {
			l := validation.MockDefaultLimits()
			l.MaxSearchLimit = v
			tenantLimits[tenantID] = l
		}
	})
	tooLarge := func(limit, maxLimit int) string {
		return fmt.Sprintf("limit %d exceeds the configured maximum of %d (err-mimir-max-search-limit). To adjust the related per-tenant limit, configure -querier.max-search-limit, or contact your service administrator.", limit, maxLimit)
	}
	tests := map[string]struct {
		orgID     string
		limit     int
		limitSet  bool
		wantLimit int
		wantErr   string
	}{
		"limit above the maximum fails":      {orgID: "five", limit: 6, limitSet: true, wantLimit: 6, wantErr: tooLarge(6, 5)},
		"limit equal to the maximum":         {orgID: "five", limit: 5, limitSet: true, wantLimit: 5},
		"limit below the maximum":            {orgID: "five", limit: 4, limitSet: true, wantLimit: 4},
		"default limit gets the maximum":     {orgID: "five", limit: searchDefaultLimit, wantLimit: 5},
		"default limit below the maximum":    {orgID: "fivehundred", limit: searchDefaultLimit, wantLimit: searchDefaultLimit},
		"smallest maximum of the tenants":    {orgID: "five|three", limit: 4, limitSet: true, wantLimit: 4, wantErr: tooLarge(4, 3)},
		"unlimited tenant does not count":    {orgID: "unlimited|three", limit: searchDefaultLimit, wantLimit: 3},
		"unlimited tenant keeps the limit":   {orgID: "unlimited", limit: 1_000_000, limitSet: true, wantLimit: 1_000_000},
		"unlimited tenant keeps the default": {orgID: "unlimited", limit: searchDefaultLimit, wantLimit: searchDefaultLimit},
		"no tenant fails":                    {limit: 4, limitSet: true, wantLimit: 4, wantErr: user.ErrNoOrgID.Error()},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			if tc.orgID != "" {
				ctx = user.InjectOrgID(ctx, tc.orgID)
			}
			req := &searchRequest{
				limit:    tc.limit,
				limitSet: tc.limitSet,
				hints:    &storage.SearchHints{Limit: tc.limit + 1},
				cursor:   &searchCursor{Limit: tc.limit},
			}
			err := checkSearchLimit(ctx, req, func(userID string) int { return limits.ForUser(userID).MaxSearchLimit })
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantLimit, req.limit)
			assert.Equal(t, &storage.SearchHints{Limit: tc.wantLimit + 1}, req.hints)
			assert.Equal(t, tc.wantLimit, req.cursor.Limit, "next_cursor must resume with the limit of this page")
		})
	}
}

func TestSearchHandlers_MaxSearchLimit(t *testing.T) {
	values := []string{"a1", "a2", "a3", "a4", "a5", "b1"}
	endpoints := []struct {
		name    string
		path    string
		query   string
		key     string
		handler func(storage.Queryable, *validation.LimitsOverrides) http.Handler
	}{
		{
			name:  searchEndpointLabelNames,
			path:  "/api/v1/search/label_names",
			query: "search=a&algorithm=substring",
			key:   "name",
			handler: func(q storage.Queryable, limits *validation.LimitsOverrides) http.Handler {
				return SearchLabelNamesHandler(q, enabledSearchConfig(), limits)
			},
		},
		{
			name:  searchEndpointLabelValues,
			path:  "/api/v1/search/label_values",
			query: "label=job&search=a&algorithm=substring",
			key:   "value",
			handler: func(q storage.Queryable, limits *validation.LimitsOverrides) http.Handler {
				return SearchLabelValuesHandler(q, enabledSearchConfig(), limits)
			},
		},
		{
			name:  searchEndpointMetricNames,
			path:  "/api/v1/search/metric_names",
			query: "search=a&algorithm=substring",
			key:   "name",
			handler: func(q storage.Queryable, limits *validation.LimitsOverrides) http.Handler {
				return SearchMetricNamesHandler(q, enabledSearchConfig(), limits, log.NewNopLogger())
			},
		},
	}
	limits := validation.MockOverrides(func(defaults *validation.Limits, _ map[string]*validation.Limits) {
		defaults.MaxSearchLimit = 2
		// The label limits no longer apply to a search.
		defaults.MaxLabelNamesLimit = 1
		defaults.MaxLabelValuesLimit = 1
	})
	for _, ep := range endpoints {
		t.Run(ep.name, func(t *testing.T) {
			h := ep.handler(newSearchMockQueryable(cursorSearchMock(values, nil)), limits)

			t.Run("limit above the maximum fails", func(t *testing.T) {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, newSearchHandlerRequest(t, ep.path+"?"+ep.query+"&limit=3"))
				require.Equal(t, http.StatusBadRequest, w.Code)
				var env searchErrorEnvelope
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &env))
				assert.Equal(t, "limit 3 exceeds the configured maximum of 2 (err-mimir-max-search-limit). To adjust the related per-tenant limit, configure -querier.max-search-limit, or contact your service administrator.", env.Error)
			})

			t.Run("limit above the maximum names unknown parameters", func(t *testing.T) {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, newSearchHandlerRequest(t, ep.path+"?"+ep.query+"&limit=3&sortby=score"))
				require.Equal(t, http.StatusBadRequest, w.Code)
				var env searchErrorEnvelope
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &env))
				assert.Equal(t, `limit 3 exceeds the configured maximum of 2 (err-mimir-max-search-limit). To adjust the related per-tenant limit, configure -querier.max-search-limit, or contact your service administrator.; ignored unknown parameters: "sortby"`, env.Error)
			})

			t.Run("zero limit fails", func(t *testing.T) {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, newSearchHandlerRequest(t, ep.path+"?"+ep.query+"&limit=0"))
				require.Equal(t, http.StatusBadRequest, w.Code)
				var env searchErrorEnvelope
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &env))
				assert.Equal(t, `invalid limit "0": must be a positive integer`, env.Error)
			})

			t.Run("no limit pages by the maximum", func(t *testing.T) {
				// Each next_cursor holds the limit of its page.
				w := httptest.NewRecorder()
				h.ServeHTTP(w, newSearchHandlerRequest(t, ep.path+"?"+ep.query))
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				lines := drainNDJSON(t, w.Body.String())
				next, ok := lines[len(lines)-1]["next_cursor"].(string)
				require.True(t, ok, "the first page has a next_cursor")
				cursor, err := decodeSearchCursor(url.Values{"cursor": {next}}, ep.name, searchRequestParams)
				require.NoError(t, err)
				assert.Equal(t, 2, cursor.Limit)

				records, pages := walkSearchPages(t, h, ep.path, ep.path+"?"+ep.query)
				got := make([]string, 0, len(records))
				for _, r := range records {
					got = append(got, r[ep.key].(string))
				}
				assert.Equal(t, values[:5], got)
				assert.Equal(t, 3, pages)
			})

			t.Run("cursor limit above the maximum pages by the maximum", func(t *testing.T) {
				// The cursor is unsigned, so a client can send any limit in it. The maximum can also drop between
				// two pages.
				first, err := parseSearchRequest(newSearchHandlerRequest(t, ep.path+"?"+ep.query+"&limit=1000"), ep.name, 0)
				require.NoError(t, err)
				cursor, err := encodeSearchCursor(*first.cursor, "a1", 0)
				require.NoError(t, err)

				records, pages := walkSearchPages(t, h, ep.path, ep.path+"?cursor="+url.QueryEscape(cursor))
				got := make([]string, 0, len(records))
				for _, r := range records {
					got = append(got, r[ep.key].(string))
				}
				assert.Equal(t, values[1:5], got)
				assert.Equal(t, 2, pages)
			})
		})
	}
}

// multiQuerierQueryable returns the same multiQuerier for every time range.
type multiQuerierQueryable struct{ mq *multiQuerier }

func (q multiQuerierQueryable) Querier(_, _ int64) (storage.Querier, error) { return q.mq, nil }

// TestSearchHandlers_MaxSearchLimitOverMultiQuerier runs the handlers over a
// real multiQuerier. -querier.max-search-limit sets the page size, and the
// label limits must not lower it. The mock sources ignore the cursor, so the
// test checks only the first page.
func TestSearchHandlers_MaxSearchLimitOverMultiQuerier(t *testing.T) {
	results := []storage.SearchResult{sr("a", 1), sr("b", 1), sr("c", 1)}
	endpoints := map[string]struct {
		target  string
		handler func(storage.Queryable, *validation.LimitsOverrides) http.Handler
	}{
		"label names": {
			target: "/api/v1/search/label_names?search=a",
			handler: func(q storage.Queryable, limits *validation.LimitsOverrides) http.Handler {
				return SearchLabelNamesHandler(q, enabledSearchConfig(), limits)
			},
		},
		"label values": {
			target: "/api/v1/search/label_values?label=job&search=a",
			handler: func(q storage.Queryable, limits *validation.LimitsOverrides) http.Handler {
				return SearchLabelValuesHandler(q, enabledSearchConfig(), limits)
			},
		},
		"metric names": {
			target: "/api/v1/search/metric_names?search=a",
			handler: func(q storage.Queryable, limits *validation.LimitsOverrides) http.Handler {
				return SearchMetricNamesHandler(q, enabledSearchConfig(), limits, log.NewNopLogger())
			},
		},
	}
	for name, ep := range endpoints {
		t.Run(name, func(t *testing.T) {
			mq := buildSearchTestMultiQuerier(t, &mockSearchQuerier{namesResults: results, valuesResults: results}, nil, func(l *validation.Limits) {
				l.MaxSearchLimit = 2
				l.MaxLabelNamesLimit = 1
				l.MaxLabelValuesLimit = 1
			})

			w := httptest.NewRecorder()
			ep.handler(multiQuerierQueryable{mq: mq}, mq.limits).ServeHTTP(w, newSearchHandlerRequest(t, ep.target))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())

			lines := drainNDJSON(t, w.Body.String())
			trailer := lines[len(lines)-1]
			assert.Equal(t, "success", trailer["status"])
			assert.Equal(t, float64(2), trailer["returned"])
			assert.Equal(t, true, trailer["has_more"])
			assert.NotContains(t, trailer, "warnings")
		})
	}
}

func TestSearchMetricNamesHandler_CursorKeepsIncludeMetadata(t *testing.T) {
	md := map[string]metadata.Metadata{
		"a1": {Type: model.MetricTypeCounter},
		"a2": {Type: model.MetricTypeCounter},
		"a3": {Type: model.MetricTypeGauge},
	}
	mq := cursorSearchMock([]string{"a1", "a2", "a3"}, md)
	h := SearchMetricNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())

	const path = "/api/v1/search/metric_names"
	records, pages := walkSearchPages(t, h, path, path+"?search=a&algorithm=substring&include_metadata=true&limit=2")

	require.Equal(t, 2, pages)
	require.Len(t, records, 3)
	assert.Equal(t, map[string]any{"name": "a3", "type": "gauge"}, records[2])
}

func TestSearchMetricNamesHandler_ScoreCursorKeepsIncludeMetadata(t *testing.T) {
	values := []string{"a_b", "aab", "ab", "abab", "ba", "bab", "xab", "zz"}
	md := map[string]metadata.Metadata{}
	for _, v := range values {
		md[v] = metadata.Metadata{Type: model.MetricTypeGauge, Help: "help " + v}
	}
	mq := cursorSearchMock(values, md)
	h := SearchMetricNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())

	const path = "/api/v1/search/metric_names"
	const query = "?search=ab&algorithm=subsequence&sort_by=score&include_score=true&include_metadata=true"
	want, pages := walkSearchPages(t, h, path, path+query)
	require.Equal(t, 1, pages)
	require.Greater(t, len(want), 2)
	for _, r := range want {
		require.Equal(t, "help "+r["name"].(string), r["help"])
	}

	got, pages := walkSearchPages(t, h, path, path+query+"&limit=2")

	assert.Equal(t, want, got)
	assert.Equal(t, (len(want)+1)/2, pages)
	last := want[(pages-1)*2-1]
	assert.Equal(t, last["name"], mq.lastParams.ResumeAfter)
	assert.Equal(t, last["score"], mq.lastParams.ScoreAfter)
}

func TestParseSearchRequest_CursorRestoresRequest(t *testing.T) {
	first, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?label=job&search="+url.QueryEscape("a OR b")+"&case_sensitive=false&algorithm=jarowinkler&threshold=40&sort_dir=dsc&limit=5&batch_size=3&include_score=true&start=100&end=200&match[]=up&match[]="+url.QueryEscape(`{job="x"}`)), searchEndpointLabelValues, 0)
	require.NoError(t, err)
	require.NotNil(t, first.cursor)
	cursor, err := encodeSearchCursor(*first.cursor, "a_z", 0)
	require.NoError(t, err)

	// A default time range must not replace the time range of the cursor.
	next, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?cursor="+cursor), searchEndpointLabelValues, time.Hour)
	require.NoError(t, err)

	assert.Equal(t, "a_z", next.params.ResumeAfter)
	assert.Zero(t, next.params.ScoreAfter)
	wantParams, err := first.params.WithCursor("a_z", 0)
	require.NoError(t, err)
	assert.Equal(t, wantParams, next.params)
	assert.Equal(t, first.matchers, next.matchers)
	assert.Equal(t, first.hints, next.hints)
	assert.Equal(t, int64(100_000), next.startMs)
	assert.Equal(t, int64(200_000), next.endMs)
	assert.NoError(t, next.rangeWarning)
	assert.NoError(t, next.unknownParamsWarning)
	assert.Equal(t, 5, next.limit)
	assert.True(t, first.limitSet)
	assert.False(t, next.limitSet, "checkSearchLimit must lower a cursor limit, not reject it")
	assert.Equal(t, 3, next.batchSize)
	assert.True(t, next.includeScore)
	assert.Equal(t, "job", next.labelName)
	// The cursor of the next page is the same search.
	assert.Equal(t, first.cursor, next.cursor)
}

func TestParseSearchRequest_CursorRestoresSearch(t *testing.T) {
	first, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?label=job&search="+url.QueryEscape("foo AND bar")+"&limit=5"), searchEndpointLabelValues, 0)
	require.NoError(t, err)
	require.NotNil(t, first.cursor)
	cursor, err := encodeSearchCursor(*first.cursor, "foo_bar", 0)
	require.NoError(t, err)

	next, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?cursor="+cursor), searchEndpointLabelValues, 0)
	require.NoError(t, err)

	wantParams, err := first.params.WithCursor("foo_bar", 0)
	require.NoError(t, err)
	assert.Equal(t, wantParams, next.params)
	assert.Equal(t, first.cursor, next.cursor)
}

// TestParseSearchRequest_CursorV1Golden decodes a fixed v1 cursor. It fails
// when a change to the payload breaks cursors that clients already hold, for
// example when a JSON key is renamed.
func TestParseSearchRequest_CursorV1Golden(t *testing.T) {
	const cursor = "eyJ2IjoxLCJlbmRwb2ludCI6ImxhYmVsX3ZhbHVlcyIsIm1hdGNoIjpbInVwIiwie2pvYj1cInhcIn0iXSwic2VhcmNoIjoiYSBPUiBiIiwidGhyZXNob2xkIjo0MCwiYWxnb3JpdGhtIjoiamFyb3dpbmtsZXIiLCJjYXNlX3NlbnNpdGl2ZSI6ZmFsc2UsInNvcnRfZGlyIjoiZHNjIiwiaW5jbHVkZV9zY29yZSI6dHJ1ZSwibGFiZWwiOiJqb2IiLCJzdGFydCI6MTAwMDAwLCJlbmQiOjIwMDAwMCwibGltaXQiOjUsImJhdGNoX3NpemUiOjMsInJlc3VtZV9hZnRlciI6ImFfeiJ9"

	fresh, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?label=job&search="+url.QueryEscape("a OR b")+"&case_sensitive=false&algorithm=jarowinkler&threshold=40&sort_dir=dsc&limit=5&batch_size=3&include_score=true&start=100&end=200&match[]=up&match[]="+url.QueryEscape(`{job="x"}`)), searchEndpointLabelValues, 0)
	require.NoError(t, err)
	got, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?cursor="+cursor), searchEndpointLabelValues, 0)
	require.NoError(t, err)

	wantParams, err := fresh.params.WithCursor("a_z", 0)
	require.NoError(t, err)
	assert.Equal(t, wantParams, got.params)
	assert.Equal(t, fresh.matchers, got.matchers)
	assert.Equal(t, fresh.hints, got.hints)
	assert.Equal(t, fresh.startMs, got.startMs)
	assert.Equal(t, fresh.endMs, got.endMs)
	assert.Equal(t, fresh.limit, got.limit)
	assert.Equal(t, fresh.batchSize, got.batchSize)
	assert.Equal(t, fresh.includeScore, got.includeScore)
	assert.Equal(t, fresh.includeMetadata, got.includeMetadata)
	assert.Equal(t, fresh.labelName, got.labelName)
	assert.Equal(t, fresh.cursor, got.cursor)
}

func TestParseSearchRequest_CursorWithUnknownParameter(t *testing.T) {
	first, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a"), searchEndpointLabelNames, 0)
	require.NoError(t, err)
	cursor, err := encodeSearchCursor(*first.cursor, "a1", 0)
	require.NoError(t, err)

	req, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_names?cursor="+cursor+"&dashboardUID=x"), searchEndpointLabelNames, 0)
	require.NoError(t, err)
	assert.Equal(t, "a1", req.params.ResumeAfter)
	assert.EqualError(t, req.unknownParamsWarning, `ignored unknown parameters: "dashboardUID"`)
}

func TestParseSearchRequest_ScoreCursorRestoresRequest(t *testing.T) {
	first, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?label=job&search="+url.QueryEscape("a OR b")+"&algorithm=jarowinkler&threshold=40&sort_by=score&limit=5&start=100&end=200"), searchEndpointLabelValues, 0)
	require.NoError(t, err)
	require.NotNil(t, first.cursor)
	assert.Equal(t, "score", first.cursor.SortBy)
	assert.Empty(t, first.cursor.SortDir)
	cursor, err := encodeSearchCursor(*first.cursor, "a_z", 0.75)
	require.NoError(t, err)

	next, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?cursor="+cursor), searchEndpointLabelValues, 0)
	require.NoError(t, err)

	wantParams, err := first.params.WithCursor("a_z", 0.75)
	require.NoError(t, err)
	assert.Equal(t, wantParams, next.params)
	assert.Equal(t, storage.OrderByScoreDesc, next.hints.OrderBy)
	assert.Equal(t, first.hints, next.hints)
	assert.NoError(t, next.unknownParamsWarning)
	// The cursor of the next page is the same search.
	assert.Equal(t, first.cursor, next.cursor)
}

// TestParseSearchRequest_ScoreCursorV1Golden decodes a fixed v1 sort_by=score
// cursor, as TestParseSearchRequest_CursorV1Golden does for sort_by=alpha.
func TestParseSearchRequest_ScoreCursorV1Golden(t *testing.T) {
	const cursor = "eyJ2IjoxLCJlbmRwb2ludCI6ImxhYmVsX3ZhbHVlcyIsIm1hdGNoIjpbInVwIiwie2pvYj1cInhcIn0iXSwic2VhcmNoIjoiYSBPUiBiIiwidGhyZXNob2xkIjo0MCwiYWxnb3JpdGhtIjoiamFyb3dpbmtsZXIiLCJjYXNlX3NlbnNpdGl2ZSI6ZmFsc2UsInNvcnRfYnkiOiJzY29yZSIsInNvcnRfZGlyIjoiIiwiaW5jbHVkZV9zY29yZSI6dHJ1ZSwibGFiZWwiOiJqb2IiLCJzdGFydCI6MTAwMDAwLCJlbmQiOjIwMDAwMCwibGltaXQiOjUsImJhdGNoX3NpemUiOjMsInJlc3VtZV9hZnRlciI6ImFfeiIsInNjb3JlX2FmdGVyIjowLjEyMzQ1Njc4OX0"

	fresh, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?label=job&search="+url.QueryEscape("a OR b")+"&case_sensitive=false&algorithm=jarowinkler&threshold=40&sort_by=score&limit=5&batch_size=3&include_score=true&start=100&end=200&match[]=up&match[]="+url.QueryEscape(`{job="x"}`)), searchEndpointLabelValues, 0)
	require.NoError(t, err)
	got, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?cursor="+cursor), searchEndpointLabelValues, 0)
	require.NoError(t, err)

	wantParams, err := fresh.params.WithCursor("a_z", 0.123456789)
	require.NoError(t, err)
	assert.Equal(t, wantParams, got.params)
	assert.Equal(t, fresh.matchers, got.matchers)
	assert.Equal(t, fresh.hints, got.hints)
	assert.Equal(t, storage.OrderByScoreDesc, got.hints.OrderBy)
	assert.Equal(t, fresh.startMs, got.startMs)
	assert.Equal(t, fresh.endMs, got.endMs)
	assert.Equal(t, fresh.limit, got.limit)
	assert.Equal(t, fresh.batchSize, got.batchSize)
	assert.Equal(t, fresh.includeScore, got.includeScore)
	assert.Equal(t, fresh.includeMetadata, got.includeMetadata)
	assert.Equal(t, fresh.labelName, got.labelName)
	assert.Equal(t, fresh.cursor, got.cursor)
}

// TestParseSearchRequest_CursorWithOldParameterNames decodes v1 cursors from a
// querier before the rename of search[], search_expr, fuzz_alg and
// fuzz_threshold. The decoder rejects them, so the client sends the first
// request again.
func TestParseSearchRequest_CursorWithOldParameterNames(t *testing.T) {
	for name, tc := range map[string]struct {
		cursor  string
		wantErr string
	}{
		"search[] terms": {
			cursor:  "eyJ2IjoxLCJlbmRwb2ludCI6ImxhYmVsX3ZhbHVlcyIsIm1hdGNoIjpbInVwIiwie2pvYj1cInhcIn0iXSwic2VhcmNoIjpbImEiLCJiIl0sImZ1enpfdGhyZXNob2xkIjo0MCwiZnV6el9hbGciOiJqYXJvd2lua2xlciIsImNhc2Vfc2Vuc2l0aXZlIjpmYWxzZSwic29ydF9kaXIiOiJkc2MiLCJpbmNsdWRlX3Njb3JlIjp0cnVlLCJsYWJlbCI6ImpvYiIsInN0YXJ0IjoxMDAwMDAsImVuZCI6MjAwMDAwLCJsaW1pdCI6NSwiYmF0Y2hfc2l6ZSI6MywicmVzdW1lX2FmdGVyIjoiYV96In0",
			wantErr: "invalid cursor: json: cannot unmarshal array into Go struct field searchCursor.search of type string",
		},
		"search_expr": {
			cursor:  "eyJ2IjoxLCJlbmRwb2ludCI6ImxhYmVsX3ZhbHVlcyIsIm1hdGNoIjpbInVwIiwie2pvYj1cInhcIn0iXSwic2VhcmNoX2V4cHIiOiJhIE9SIGIiLCJmdXp6X3RocmVzaG9sZCI6NDAsImZ1enpfYWxnIjoiamFyb3dpbmtsZXIiLCJjYXNlX3NlbnNpdGl2ZSI6ZmFsc2UsInNvcnRfYnkiOiJzY29yZSIsInNvcnRfZGlyIjoiIiwiaW5jbHVkZV9zY29yZSI6dHJ1ZSwibGFiZWwiOiJqb2IiLCJzdGFydCI6MTAwMDAwLCJlbmQiOjIwMDAwMCwibGltaXQiOjUsImJhdGNoX3NpemUiOjMsInJlc3VtZV9hZnRlciI6ImFfeiIsInNjb3JlX2FmdGVyIjowLjEyMzQ1Njc4OX0",
			wantErr: `invalid cursor: json: unknown field "search_expr"`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?cursor="+tc.cursor), searchEndpointLabelValues, 0)
			require.EqualError(t, err, tc.wantErr)
		})
	}
}

// TestEncodeSearchCursor_AlphaCursorHasNoScoreFields fails when an alpha
// cursor writes sort_by or score_after. A querier without score cursors
// rejects every unknown cursor field, so it could then not resume the cursor.
func TestEncodeSearchCursor_AlphaCursorHasNoScoreFields(t *testing.T) {
	first, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a"), searchEndpointLabelNames, 0)
	require.NoError(t, err)
	cursor, err := encodeSearchCursor(*first.cursor, "a1", 0.5)
	require.NoError(t, err)
	data, err := base64.RawURLEncoding.DecodeString(cursor)
	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(data, &fields))
	assert.NotContains(t, fields, "sort_by")
	assert.NotContains(t, fields, "score_after")
	assert.Equal(t, "asc", fields["sort_dir"])
}

func TestParseSearchRequest_CursorErrors(t *testing.T) {
	enc := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	valid := func(fields string) string {
		return enc(`{"v":1,"endpoint":"label_names","search":"a","threshold":0,"algorithm":"subsequence","case_sensitive":true,"sort_dir":"asc","include_score":false,"limit":10,"batch_size":10` + fields + `}`)
	}
	scoreCursor := func(fields string) string {
		return enc(`{"v":1,"endpoint":"label_names","search":"a","algorithm":"subsequence","sort_by":"score","sort_dir":"","start":0,"end":1` + fields + `}`)
	}
	tooManyMatchers := make([]string, maxSearchMatchersPerRequest+1)
	for i := range tooManyMatchers {
		tooManyMatchers[i] = strconv.Quote("up")
	}
	cases := map[string]struct {
		query   string
		wantErr string
	}{
		"other search parameter": {
			query:   "cursor=" + valid(`,"start":0,"end":1,"resume_after":"a1"`) + "&limit=5",
			wantErr: `cursor and other search parameters are mutually exclusive: "limit"`,
		},
		"two other search parameters": {
			query:   "cursor=" + valid(`,"start":0,"end":1,"resume_after":"a1"`) + "&sort_dir=dsc&limit=5&batch_size=2",
			wantErr: `cursor and other search parameters are mutually exclusive: "batch_size", "limit", "sort_dir"`,
		},
		"other search parameter and an unknown parameter": {
			query:   "cursor=" + valid(`,"start":0,"end":1,"resume_after":"a1"`) + "&limit=5&dashboardUID=x",
			wantErr: `cursor and other search parameters are mutually exclusive: "limit"; ignored unknown parameters: "dashboardUID"`,
		},
		"empty": {
			query:   "cursor=",
			wantErr: "invalid cursor: cursor must not be empty",
		},
		"given twice": {
			query:   "cursor=a&cursor=b",
			wantErr: "invalid cursor: cursor must be given once",
		},
		"too long": {
			query:   "cursor=" + strings.Repeat("A", maxSearchCursorBytes+1),
			wantErr: fmt.Sprintf("invalid cursor: length %d exceeds maximum of %d bytes", maxSearchCursorBytes+1, maxSearchCursorBytes),
		},
		"not base64": {
			query:   "cursor=" + url.QueryEscape("!!"),
			wantErr: "invalid cursor: illegal base64 data at input byte 0",
		},
		"unknown field": {
			query:   "cursor=" + valid(`,"start":0,"end":1,"resume_after":"a1","x":1`),
			wantErr: `invalid cursor: json: unknown field "x"`,
		},
		"no start": {
			query:   "cursor=" + valid(`,"end":1,"resume_after":"a1"`),
			wantErr: "invalid cursor: start and end must be set",
		},
		"no end": {
			query:   "cursor=" + valid(`,"start":0,"resume_after":"a1"`),
			wantErr: "invalid cursor: start and end must be set",
		},
		"other version": {
			query:   "cursor=" + enc(`{"v":2,"endpoint":"label_names","start":0,"end":1,"resume_after":"a1"}`),
			wantErr: "invalid cursor: unsupported version 2",
		},
		"other endpoint": {
			query:   "cursor=" + enc(`{"v":1,"endpoint":"label_values","label":"job","algorithm":"subsequence","sort_dir":"asc","start":0,"end":1,"resume_after":"a1"}`),
			wantErr: `invalid cursor: issued by "label_values", not "label_names"`,
		},
		"empty resume_after": {
			query:   "cursor=" + valid(`,"start":0,"end":1,"resume_after":""`),
			wantErr: "invalid cursor: resume_after must not be empty",
		},
		"invalid search parameter": {
			query:   "cursor=" + enc(`{"v":1,"endpoint":"label_names","search":"a","algorithm":"bogus","sort_dir":"asc","start":0,"end":1,"resume_after":"a1"}`),
			wantErr: `invalid cursor: unsupported algorithm "bogus": must be one of [subsequence jarowinkler substring substring_left]`,
		},
		"too many match[] selectors": {
			query:   "cursor=" + valid(`,"match":[`+strings.Join(tooManyMatchers, ",")+`],"start":0,"end":1,"resume_after":"a1"`),
			wantErr: fmt.Sprintf("invalid cursor: too many match[] selectors: got %d, maximum is %d", maxSearchMatchersPerRequest+1, maxSearchMatchersPerRequest),
		},
		"inverted time range": {
			query:   "cursor=" + valid(`,"start":1000,"end":0,"resume_after":"a1"`),
			wantErr: "invalid cursor: end timestamp must not be before start timestamp",
		},
		"score_after without sort_by": {
			query:   "cursor=" + enc(`{"v":1,"endpoint":"label_names","search":"a","algorithm":"subsequence","sort_dir":"asc","start":0,"end":1,"resume_after":"a1","score_after":0.5}`),
			wantErr: "invalid cursor: score_after is only valid with sort_by score",
		},
		"sort_by score without score_after": {
			query:   "cursor=" + scoreCursor(`,"resume_after":"a1"`),
			wantErr: "invalid cursor: score_after must be set with sort_by score",
		},
		"sort_by score with sort_dir": {
			query:   "cursor=" + enc(`{"v":1,"endpoint":"label_names","search":"a","algorithm":"subsequence","sort_by":"score","sort_dir":"asc","start":0,"end":1,"resume_after":"a1","score_after":0.5}`),
			wantErr: "invalid cursor: sort_dir is not supported for sort_by score",
		},
		"score_after above 1": {
			query:   "cursor=" + scoreCursor(`,"resume_after":"a1","score_after":1.5`),
			wantErr: "invalid cursor: score_after 1.5 is not in [0, 1]",
		},
		"score_after below 0": {
			query:   "cursor=" + scoreCursor(`,"resume_after":"a1","score_after":-0.5`),
			wantErr: "invalid cursor: score_after -0.5 is not in [0, 1]",
		},
		"score_after NaN": {
			query:   "cursor=" + scoreCursor(`,"resume_after":"a1","score_after":NaN`),
			wantErr: "invalid cursor: invalid character 'N' looking for beginning of value",
		},
		"unsupported sort_by": {
			query:   "cursor=" + enc(`{"v":1,"endpoint":"label_names","search":"a","algorithm":"subsequence","sort_by":"alpha","sort_dir":"asc","start":0,"end":1,"resume_after":"a1"}`),
			wantErr: `invalid cursor: unsupported sort_by "alpha"`,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_names?"+tc.query), searchEndpointLabelNames, 0)
			require.EqualError(t, err, tc.wantErr)
		})
	}
}

// TestSearchCursor_FormValuesAreKnownParams fails when formValues writes a
// parameter that is not in searchRequestParams. Every cursor page would then
// get the unknown parameter warning for it.
func TestSearchCursor_FormValuesAreKnownParams(t *testing.T) {
	start, end := int64(1), int64(2)
	c := searchCursor{
		Version:         searchCursorVersion,
		Endpoint:        searchEndpointLabelValues,
		Match:           []string{"up"},
		Search:          "a",
		IncludeMetadata: true,
		Label:           "job",
		Start:           &start,
		End:             &end,
		ResumeAfter:     "a1",
	}
	// The cursor holds start and end in their own fields, and cursor is the
	// parameter itself.
	got := map[string]struct{}{"start": {}, "end": {}, "cursor": {}}
	for name := range c.formValues() {
		got[name] = struct{}{}
	}
	assert.Equal(t, searchRequestParams, got)
}

func TestParseSearchMatchers_Cap(t *testing.T) {
	selectors := slices.Repeat([]string{"up"}, maxSearchMatchersPerRequest)
	got, err := parseSearchMatchers(selectors)
	require.NoError(t, err)
	assert.Len(t, got, maxSearchMatchersPerRequest)

	_, err = parseSearchMatchers(append(selectors, "up"))
	require.EqualError(t, err, fmt.Sprintf("too many match[] selectors: got %d, maximum is %d", maxSearchMatchersPerRequest+1, maxSearchMatchersPerRequest))
}

// TestSearchLabelNamesHandler_NextCursorOmitted checks the trailer of a page
// that has more results but cannot carry a cursor.
func TestSearchLabelNamesHandler_NextCursorOmitted(t *testing.T) {
	longSelector := `{job="` + strings.Repeat("x", maxSearchCursorBytes/maxSearchMatchersPerRequest) + `"}`
	var manyLongSelectors strings.Builder
	for range maxSearchMatchersPerRequest {
		manyLongSelectors.WriteString("&match[]=" + url.QueryEscape(longSelector))
	}
	cases := map[string]struct {
		results     []storage.SearchResult
		query       string
		wantWarning string
	}{
		"last value is empty": {
			results:     []storage.SearchResult{sr("", 1), sr("a", 1)},
			query:       "search=a&limit=1",
			wantWarning: errSearchCursorEmptyValue.Error(),
		},
		"last value is not UTF-8": {
			results:     []storage.SearchResult{sr("\xff", 1), sr("a", 1)},
			query:       "search=a&limit=1",
			wantWarning: errSearchCursorNotUTF8.Error(),
		},
		"cursor too large": {
			results:     []storage.SearchResult{sr("a", 1), sr("b", 1)},
			query:       "search=a&limit=1" + manyLongSelectors.String(),
			wantWarning: errSearchCursorTooLarge.Error(),
		},
		"score order, last value is empty": {
			results:     []storage.SearchResult{sr("", 1), sr("a", 0.5)},
			query:       "search=a&limit=1&sort_by=score",
			wantWarning: errSearchCursorEmptyValue.Error(),
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			mq := &searchMockQuerier{
				namesFn: func(_ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
					return storage.NewSearchResultSetFromSlice(tc.results, nil)
				},
			}
			h := SearchLabelNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides())
			w := httptest.NewRecorder()
			h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/label_names?"+tc.query))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())

			lines := drainNDJSON(t, w.Body.String())
			trailer := lines[len(lines)-1]
			assert.Equal(t, true, trailer["has_more"])
			assert.NotContains(t, trailer, "next_cursor")
			if tc.wantWarning == "" {
				assert.NotContains(t, trailer, "warnings")
			} else {
				assert.Equal(t, []any{tc.wantWarning}, trailer["warnings"])
			}
		})
	}
}

func TestSearchHandlers_InvalidUTF8ParameterIsBadRequest(t *testing.T) {
	queryable := newSearchMockQueryable(&searchMockQuerier{})
	labelNames := SearchLabelNamesHandler(queryable, enabledSearchConfig(), validation.MockDefaultOverrides())
	labelValues := SearchLabelValuesHandler(queryable, enabledSearchConfig(), validation.MockDefaultOverrides())
	for name, tc := range map[string]struct {
		handler http.Handler
		target  string
		wantErr string
	}{
		"search": {handler: labelNames, target: "/api/v1/search/label_names?search=%FF", wantErr: "invalid search: not valid UTF-8"},
		"label":  {handler: labelValues, target: "/api/v1/search/label_values?label=%FF", wantErr: "invalid label: not valid UTF-8"},
		// The PromQL parser does not check the UTF-8 of a comment.
		"match[] comment": {handler: labelNames, target: "/api/v1/search/label_names?search=a&match[]=up%20%23%20%FF", wantErr: "invalid match[] selector: not valid UTF-8"},
	} {
		t.Run(name, func(t *testing.T) {
			w := httptest.NewRecorder()
			tc.handler.ServeHTTP(w, newSearchHandlerRequest(t, tc.target))
			assert.Equal(t, http.StatusBadRequest, w.Code)
			lines := drainNDJSON(t, w.Body.String())
			require.Len(t, lines, 1)
			assert.Equal(t, tc.wantErr, lines[0]["error"])
		})
	}
}

// TestParseSearchRequest_CursorWithEveryKnownParameter checks that a cursor
// request fails with any other parameter in searchRequestParams.
func TestParseSearchRequest_CursorWithEveryKnownParameter(t *testing.T) {
	first, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a"), searchEndpointLabelNames, 0)
	require.NoError(t, err)
	cursor, err := encodeSearchCursor(*first.cursor, "a1", 0)
	require.NoError(t, err)

	for name := range searchRequestParams {
		if name == "cursor" {
			continue
		}
		t.Run(name, func(t *testing.T) {
			target := "/api/v1/search/label_names?" + url.Values{"cursor": {cursor}, name: {"1"}}.Encode()
			_, err := parseSearchRequest(newSearchHandlerRequest(t, target), searchEndpointLabelNames, 0)
			require.EqualError(t, err, fmt.Sprintf("cursor and other search parameters are mutually exclusive: %q", name))
		})
	}
}

func TestEncodeSearchCursor_InvalidUTF8(t *testing.T) {
	for name, c := range map[string]searchCursor{
		"match[]": {Match: []string{"up", "{job=\"\xff\"}"}},
		"search":  {Search: "\xff"},
		"label":   {Label: "\xff"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := encodeSearchCursor(c, "a", 0)
			require.ErrorIs(t, err, errSearchCursorNotUTF8)
		})
	}
}

// TestSearchMetricNamesHandler_CursorNotAppliedWithIncludeMetadata checks
// that the error of a backend that ignores the cursor reaches the client
// through the metadata enrichment wrapper.
func TestSearchMetricNamesHandler_CursorNotAppliedWithIncludeMetadata(t *testing.T) {
	mq := &searchMockQuerier{
		valuesFn: func(_ string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
			return storage.ErrSearchResultSet(errSearchCursorNotApplied)
		},
		metadata: map[string]metadata.Metadata{},
	}
	h := SearchMetricNamesHandler(newSearchMockQueryable(mq), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())

	first, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/metric_names?search=a&include_metadata=true"), searchEndpointMetricNames, 0)
	require.NoError(t, err)
	cursor, err := encodeSearchCursor(*first.cursor, "a1", 0)
	require.NoError(t, err)

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metric_names?cursor="+cursor))

	assert.Equal(t, http.StatusInternalServerError, w.Code)
	var body searchErrorEnvelope
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	assert.Equal(t, errSearchCursorNotApplied.Error(), body.Error)
	assert.Equal(t, "a1", mq.lastParams.ResumeAfter)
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
		"search is not UTF-8": {
			query:   "search=%FF",
			wantErr: "invalid search: not valid UTF-8",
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
			wantErr: `invalid limit "x": must be a positive integer`,
		},
		"negative limit": {
			query:   "search=a&limit=-1",
			wantErr: `invalid limit "-1": must be a positive integer`,
		},
		"zero limit": {
			query:   "search=a&limit=0",
			wantErr: `invalid limit "0": must be a positive integer`,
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

}

func TestSearchMetadataHandler_FeatureDisabled(t *testing.T) {
	w := httptest.NewRecorder()
	SearchMetadataHandler(&mockDistributor{}, Config{}, validation.MockDefaultOverrides(), log.NewNopLogger()).ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?search=a"))

	require.Equal(t, http.StatusNotFound, w.Code)
	assert.Contains(t, w.Body.String(), `"errorType":"feature_not_enabled"`)
}

func TestSearchMetadataHandler_MaxSearchLimit(t *testing.T) {
	results := []storage.SearchResult{sr("a_total", 1), sr("b_total", 1), sr("c_total", 1)}
	limits := validation.MockOverrides(func(defaults *validation.Limits, _ map[string]*validation.Limits) {
		defaults.MaxSearchLimit = 2
		// The label values limit no longer applies to a search.
		defaults.MaxLabelValuesLimit = 1
	})
	for name, tc := range map[string]struct {
		query          string
		wantHintsLimit int
		wantReturned   int
		wantHasMore    bool
		wantErr        string
	}{
		"no limit gets the maximum":                        {query: "search=a", wantHintsLimit: 3, wantReturned: 2, wantHasMore: true},
		"limit equal to the maximum":                       {query: "search=a&limit=2", wantHintsLimit: 3, wantReturned: 2, wantHasMore: true},
		"limit below the maximum":                          {query: "search=a&limit=1", wantHintsLimit: 2, wantReturned: 1, wantHasMore: true},
		"limit above the maximum fails":                    {query: "search=a&limit=3", wantErr: "limit 3 exceeds the configured maximum of 2 (err-mimir-max-search-limit). To adjust the related per-tenant limit, configure -querier.max-search-limit, or contact your service administrator."},
		"limit above the maximum names unknown parameters": {query: "search=a&limit=3&sortby=alpha", wantErr: `limit 3 exceeds the configured maximum of 2 (err-mimir-max-search-limit). To adjust the related per-tenant limit, configure -querier.max-search-limit, or contact your service administrator.; ignored unknown parameters: "sortby"`},
	} {
		t.Run(name, func(t *testing.T) {
			var gotHints *storage.SearchHints
			dist := &mockDistributor{searchMetricsMetadataFn: func(_ context.Context, _ *streaminglabelvalues.Params, hints *storage.SearchHints) storage.SearchResultSet {
				gotHints = hints
				return storage.NewSearchResultSetFromSlice(results[:min(hints.Limit, len(results))], nil)
			}}
			dist.On("MetricsMetadata", mock.Anything, mock.Anything).Return([]scrape.MetricMetadata{
				{MetricFamily: "a_total", Type: model.MetricTypeCounter},
				{MetricFamily: "b_total", Type: model.MetricTypeCounter},
			}, nil)
			w := httptest.NewRecorder()
			SearchMetadataHandler(dist, enabledSearchConfig(), limits, log.NewNopLogger()).ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?"+tc.query))

			if tc.wantErr != "" {
				require.Equal(t, http.StatusBadRequest, w.Code)
				var env searchErrorEnvelope
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &env))
				assert.Equal(t, tc.wantErr, env.Error)
				assert.Nil(t, gotHints, "a request above the maximum must not search")
				return
			}
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			assert.Equal(t, &storage.SearchHints{OrderBy: storage.OrderByValueAsc, Limit: tc.wantHintsLimit}, gotHints)
			lines := drainNDJSON(t, w.Body.String())
			trailer := lines[len(lines)-1]
			assert.Equal(t, "success", trailer["status"])
			assert.Equal(t, tc.wantHasMore, trailer["has_more"])
			assert.Equal(t, float64(tc.wantReturned), trailer["returned"])
			assert.NotContains(t, trailer, "warnings")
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
		SearchMetadataHandler(dist, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()).ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?search=m&limit=1000"))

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

// TestParseSearchRequest_OldParameterNamesAreUnknown checks that the names
// before the rename to match Prometheus PR #20791 have no effect, and that the
// warning names them.
func TestParseSearchRequest_OldParameterNamesAreUnknown(t *testing.T) {
	req, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_names?search=b&search[]=a&search_expr=c&fuzz_alg=jarowinkler&fuzz_threshold=40"), searchEndpointLabelNames, 0)
	require.NoError(t, err)
	assert.Empty(t, req.params.Terms)
	assert.Equal(t, "b", req.params.Expression())
	assert.Equal(t, streaminglabelvalues.FuzzAlgSubsequence, req.params.FuzzAlg)
	assert.Zero(t, req.params.FuzzThreshold)
	require.EqualError(t, req.unknownParamsWarning, `ignored unknown parameters: "fuzz_alg", "fuzz_threshold", "search[]", "search_expr"`)

	// label_values does not require a search, so a request with only the old
	// names lists every value of the label, and only the warning shows it.
	req, err = parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_values?label=job&search_expr=api"), searchEndpointLabelValues, 0)
	require.NoError(t, err)
	assert.Empty(t, req.params.Terms)
	assert.Empty(t, req.params.Expression())
	require.EqualError(t, req.unknownParamsWarning, `ignored unknown parameters: "search_expr"`)
}

func TestParseSearchRequest_InvalidThreshold(t *testing.T) {
	for _, value := range []string{"abc", "-1", "101"} {
		t.Run(value, func(t *testing.T) {
			_, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_names?search=a&threshold="+value), searchEndpointLabelNames, 0)
			require.EqualError(t, err, fmt.Sprintf("invalid threshold %q: must be 0-100", value))
		})
	}
}

func TestParseSearchRequest_NewlineAllowedOutsideMetadata(t *testing.T) {
	req, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/label_names?"+url.Values{"search": {`"a` + "\n" + `b"`}}.Encode()), searchEndpointLabelNames, 0)
	require.NoError(t, err)
	assert.True(t, req.params.HasTermContaining("\n"))
}

// metadataSearchRecorder holds the arguments of the last metadata search of cursorMetadataDistributor.
type metadataSearchRecorder struct {
	lastParams *streaminglabelvalues.Params
	lastHints  *storage.SearchHints
}

// cursorMetadataDistributor returns a distributor whose metadata search behaves like the ingesters: it applies the
// search and the cursor of params, then the ordering and the limit of hints, to names. Each name has a gauge record.
func cursorMetadataDistributor(names []string) (*ingesterMetadataDistributor, *metadataSearchRecorder) {
	rec := &metadataSearchRecorder{}
	stored := make(map[string][]scrape.MetricMetadata, len(names))
	for _, name := range names {
		stored[name] = []scrape.MetricMetadata{{MetricFamily: name, Type: model.MetricTypeGauge}}
	}
	return &ingesterMetadataDistributor{
		mockDistributor: &mockDistributor{searchMetricsMetadataFn: func(ctx context.Context, params *streaminglabelvalues.Params, hints *storage.SearchHints) storage.SearchResultSet {
			rec.lastParams, rec.lastHints = params, hints
			vs, filter, err := streaminglabelvalues.BuildSortedSearch(names, params, hints.OrderBy)
			if err != nil {
				return storage.ErrSearchResultSet(err)
			}
			results, err := storage.ApplySearchHints(ctx, vs, &storage.SearchHints{Filter: filter, OrderBy: hints.OrderBy, Limit: hints.Limit})
			if err != nil {
				return storage.ErrSearchResultSet(err)
			}
			return storage.NewSearchResultSetFromSlice(results, nil)
		}},
		stored: stored,
	}, rec
}

func TestSearchMetadataHandler_CursorPagination(t *testing.T) {
	for _, tc := range []struct {
		dir   string
		order storage.Ordering
	}{
		{dir: "asc", order: storage.OrderByValueAsc},
		{dir: "dsc", order: storage.OrderByValueDesc},
	} {
		t.Run(tc.dir, func(t *testing.T) {
			want := []string{"a1", "a2", "a3", "a4", "a5"}
			if tc.order == storage.OrderByValueDesc {
				slices.Reverse(want)
			}
			dist, rec := cursorMetadataDistributor([]string{"a1", "a2", "a3", "a4", "a5", "b1"})
			h := SearchMetadataHandler(dist, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())

			const path = "/api/v1/search/metadata"
			records, pages := walkSearchPages(t, h, path, path+"?search=a&limit=2&sort_dir="+tc.dir)

			got := make([]string, 0, len(records))
			for _, r := range records {
				got = append(got, r["name"].(string))
				assert.Equal(t, "gauge", r["type"], "each page has the metadata of its results")
			}
			assert.Equal(t, want, got)
			assert.Equal(t, 3, pages)
			// The last page resumes after the last name of the page before it.
			assert.Equal(t, want[3], rec.lastParams.ResumeAfter)
			assert.Equal(t, "a", rec.lastParams.Expression())
			assert.Empty(t, rec.lastHints.ResumeAfter, "the cursor travels in params only")
			assert.Equal(t, 3, rec.lastHints.Limit)
			assert.Equal(t, tc.order, rec.lastHints.OrderBy)
		})
	}
}

func TestSearchMetadataHandler_CursorMaxSearchLimit(t *testing.T) {
	limits := validation.MockOverrides(func(defaults *validation.Limits, _ map[string]*validation.Limits) {
		defaults.MaxSearchLimit = 2
	})
	dist, _ := cursorMetadataDistributor([]string{"a1", "a2", "a3", "a4", "a5", "b1"})
	h := SearchMetadataHandler(dist, enabledSearchConfig(), limits, log.NewNopLogger())
	const path = "/api/v1/search/metadata"
	names := func(records []map[string]any) []string {
		got := make([]string, 0, len(records))
		for _, r := range records {
			got = append(got, r["name"].(string))
		}
		return got
	}

	t.Run("no limit pages by the maximum", func(t *testing.T) {
		// Each next_cursor holds the limit of its page.
		w := httptest.NewRecorder()
		h.ServeHTTP(w, newSearchHandlerRequest(t, path+"?search=a"))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		lines := drainNDJSON(t, w.Body.String())
		next, ok := lines[len(lines)-1]["next_cursor"].(string)
		require.True(t, ok, "the first page has a next_cursor")
		cursor, err := decodeSearchCursor(url.Values{"cursor": {next}}, searchEndpointMetadata, searchMetadataRequestParams)
		require.NoError(t, err)
		assert.Equal(t, 2, cursor.Limit)

		records, pages := walkSearchPages(t, h, path, path+"?search=a")
		assert.Equal(t, []string{"a1", "a2", "a3", "a4", "a5"}, names(records))
		assert.Equal(t, 3, pages)
	})

	t.Run("cursor limit above the maximum pages by the maximum", func(t *testing.T) {
		// The cursor is unsigned, so a client can send any limit in it. The maximum can also drop between
		// two pages.
		first, err := parseSearchMetadataRequest(newSearchHandlerRequest(t, path+"?search=a&limit=1000"))
		require.NoError(t, err)
		cursor, err := encodeSearchCursor(*first.cursor, "a1", 0)
		require.NoError(t, err)

		records, pages := walkSearchPages(t, h, path, path+"?cursor="+url.QueryEscape(cursor))
		assert.Equal(t, []string{"a2", "a3", "a4", "a5"}, names(records))
		assert.Equal(t, 2, pages)
	})
}

func TestSearchMetadataHandler_CursorOfAnotherEndpoint(t *testing.T) {
	metricNames, err := parseSearchRequest(newSearchHandlerRequest(t, "/api/v1/search/metric_names?search=a"), searchEndpointMetricNames, 0)
	require.NoError(t, err)
	metricNamesCursor, err := encodeSearchCursor(*metricNames.cursor, "a1", 0)
	require.NoError(t, err)
	metadataReq, err := parseSearchMetadataRequest(newSearchHandlerRequest(t, "/api/v1/search/metadata?search=a"))
	require.NoError(t, err)
	metadataCursor, err := encodeSearchCursor(*metadataReq.cursor, "a1", 0)
	require.NoError(t, err)

	dist := &mockDistributor{searchMetricsMetadataFn: func(context.Context, *streaminglabelvalues.Params, *storage.SearchHints) storage.SearchResultSet {
		require.Fail(t, "the handler must not search with the cursor of another endpoint")
		return storage.EmptySearchResultSet()
	}}
	for name, tc := range map[string]struct {
		handler http.Handler
		target  string
		wantErr string
	}{
		"metric_names cursor on metadata": {
			handler: SearchMetadataHandler(dist, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()),
			target:  "/api/v1/search/metadata?cursor=" + metricNamesCursor,
			wantErr: `invalid cursor: issued by "metric_names", not "metadata"`,
		},
		"metadata cursor on metric_names": {
			handler: SearchMetricNamesHandler(newSearchMockQueryable(&searchMockQuerier{}), enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()),
			target:  "/api/v1/search/metric_names?cursor=" + metadataCursor,
			wantErr: `invalid cursor: issued by "metadata", not "metric_names"`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := httptest.NewRecorder()
			tc.handler.ServeHTTP(w, newSearchHandlerRequest(t, tc.target))

			require.Equal(t, http.StatusBadRequest, w.Code)
			var got searchErrorEnvelope
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
			assert.Equal(t, searchErrorEnvelope{Status: "error", ErrorType: "bad_data", Error: tc.wantErr}, got)
		})
	}
}

// TestSearchMetadataHandler_CursorWithOtherParameters checks that a metadata cursor request fails with any other
// parameter in searchMetadataRequestParams, and that it names every other parameter in a warning.
func TestSearchMetadataHandler_CursorWithOtherParameters(t *testing.T) {
	dist, rec := cursorMetadataDistributor([]string{"a1", "a2", "a3"})
	h := SearchMetadataHandler(dist, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger())
	first, err := parseSearchMetadataRequest(newSearchHandlerRequest(t, "/api/v1/search/metadata?search=a&limit=1"))
	require.NoError(t, err)
	cursor, err := encodeSearchCursor(*first.cursor, "a1", 0)
	require.NoError(t, err)

	for name := range searchMetadataRequestParams {
		if name == "cursor" {
			continue
		}
		t.Run(name, func(t *testing.T) {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?"+url.Values{"cursor": {cursor}, name: {"1"}}.Encode()))

			require.Equal(t, http.StatusBadRequest, w.Code)
			var got searchErrorEnvelope
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
			assert.Equal(t, fmt.Sprintf("cursor and other search parameters are mutually exclusive: %q", name), got.Error)
		})
	}

	// start and match[] are parameters of the other search endpoints, so metadata does not read them.
	t.Run("unknown parameters", func(t *testing.T) {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?cursor="+cursor+"&start=1&match[]=up&dashboardUID=x"))

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		lines := drainNDJSON(t, w.Body.String())
		require.Len(t, lines, 2)
		assert.Equal(t, []any{map[string]any{"name": "a2", "type": "gauge"}}, lines[0]["results"])
		assert.Equal(t, "a1", rec.lastParams.ResumeAfter)
		trailer := lines[1]
		assert.Equal(t, true, trailer["has_more"])
		assert.NotEmpty(t, trailer["next_cursor"])
		assert.Equal(t, []any{`ignored unknown parameters: "dashboardUID", "match[]", "start"`}, trailer["warnings"])
	})
}

// TestSearchMetadataHandler_CursorNotApplied checks that the error of an ingester that ignores the cursor reaches the
// client through the metadata enrichment wrapper.
func TestSearchMetadataHandler_CursorNotApplied(t *testing.T) {
	errNotApplied := errors.New("an ingester ignored the search cursor, possibly because it runs an older version")
	var gotParams *streaminglabelvalues.Params
	dist := &mockDistributor{searchMetricsMetadataFn: func(_ context.Context, params *streaminglabelvalues.Params, _ *storage.SearchHints) storage.SearchResultSet {
		gotParams = params
		return storage.ErrSearchResultSet(errNotApplied)
	}}
	first, err := parseSearchMetadataRequest(newSearchHandlerRequest(t, "/api/v1/search/metadata?search=a"))
	require.NoError(t, err)
	cursor, err := encodeSearchCursor(*first.cursor, "a1", 0)
	require.NoError(t, err)

	w := httptest.NewRecorder()
	SearchMetadataHandler(dist, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()).ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?cursor="+cursor))

	require.Equal(t, http.StatusInternalServerError, w.Code)
	var got searchErrorEnvelope
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	assert.Equal(t, searchErrorEnvelope{Status: "error", ErrorType: "internal", Error: errNotApplied.Error()}, got)
	require.NotNil(t, gotParams)
	assert.Equal(t, "a1", gotParams.ResumeAfter)
}

// TestSearchMetadataHandler_NextCursorOmitted checks the trailer of a page that has more results but cannot carry a
// cursor.
func TestSearchMetadataHandler_NextCursorOmitted(t *testing.T) {
	for name, tc := range map[string]struct {
		results     []string
		query       string
		wantWarning string
	}{
		"last name is not UTF-8": {
			results:     []string{"\xff", "a"},
			query:       "search=a&limit=1",
			wantWarning: errSearchCursorNotUTF8.Error(),
		},
		// The search expression has its own smaller cap, so only the last name can make the cursor too large.
		"cursor too large": {
			results:     []string{"a" + strings.Repeat("x", maxSearchCursorBytes), "b"},
			query:       "search=a&limit=1",
			wantWarning: errSearchCursorTooLarge.Error(),
		},
	} {
		t.Run(name, func(t *testing.T) {
			stored := map[string][]scrape.MetricMetadata{}
			results := make([]storage.SearchResult, 0, len(tc.results))
			for _, v := range tc.results {
				results = append(results, sr(v, 1))
				stored[v] = []scrape.MetricMetadata{{MetricFamily: v, Type: model.MetricTypeGauge}}
			}
			dist := &ingesterMetadataDistributor{
				mockDistributor: &mockDistributor{searchMetricsMetadataFn: func(context.Context, *streaminglabelvalues.Params, *storage.SearchHints) storage.SearchResultSet {
					return storage.NewSearchResultSetFromSlice(results, nil)
				}},
				stored: stored,
			}
			w := httptest.NewRecorder()
			SearchMetadataHandler(dist, enabledSearchConfig(), validation.MockDefaultOverrides(), log.NewNopLogger()).ServeHTTP(w, newSearchHandlerRequest(t, "/api/v1/search/metadata?"+tc.query))

			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			lines := drainNDJSON(t, w.Body.String())
			trailer := lines[len(lines)-1]
			assert.Equal(t, true, trailer["has_more"])
			assert.NotContains(t, trailer, "next_cursor")
			assert.Equal(t, []any{tc.wantWarning}, trailer["warnings"])
		})
	}
}

func TestParseSearchMetadataRequest_CursorRestoresRequest(t *testing.T) {
	first, err := parseSearchMetadataRequest(newSearchHandlerRequest(t, "/api/v1/search/metadata?search="+url.QueryEscape("a OR b")+"&case_sensitive=false&algorithm=substring&sort_by=alpha&sort_dir=dsc&limit=5&batch_size=3"))
	require.NoError(t, err)
	require.NotNil(t, first.cursor)
	cursor, err := encodeSearchCursor(*first.cursor, "a_z", 0)
	require.NoError(t, err)

	next, err := parseSearchMetadataRequest(newSearchHandlerRequest(t, "/api/v1/search/metadata?cursor="+cursor))
	require.NoError(t, err)

	wantParams, err := first.params.WithCursor("a_z", 0)
	require.NoError(t, err)
	assert.Equal(t, wantParams, next.params)
	assert.Equal(t, first.hints, next.hints)
	assert.Equal(t, 5, next.limit)
	assert.Equal(t, 3, next.batchSize)
	assert.NoError(t, next.unknownParamsWarning)
	// The cursor of the next page is the same search.
	assert.Equal(t, first.cursor, next.cursor)
}

// TestParseSearchMetadataRequest_CursorV1Golden fails when a change to the payload breaks metadata cursors that clients
// already hold. A metadata cursor has no start and end, because metadata has no time range.
func TestParseSearchMetadataRequest_CursorV1Golden(t *testing.T) {
	const payload = `{"v":1,"endpoint":"metadata","search":"a OR b","threshold":0,"algorithm":"substring","case_sensitive":false,"sort_dir":"dsc","include_score":false,"limit":5,"batch_size":3,"resume_after":"a_z"}`
	golden := base64.RawURLEncoding.EncodeToString([]byte(payload))

	fresh, err := parseSearchMetadataRequest(newSearchHandlerRequest(t, "/api/v1/search/metadata?search="+url.QueryEscape("a OR b")+"&case_sensitive=false&sort_dir=dsc&limit=5&batch_size=3"))
	require.NoError(t, err)
	encoded, err := encodeSearchCursor(*fresh.cursor, "a_z", 0)
	require.NoError(t, err)
	assert.Equal(t, golden, encoded)

	got, err := parseSearchMetadataRequest(newSearchHandlerRequest(t, "/api/v1/search/metadata?cursor="+golden))
	require.NoError(t, err)
	wantParams, err := fresh.params.WithCursor("a_z", 0)
	require.NoError(t, err)
	assert.Equal(t, wantParams, got.params)
	assert.Equal(t, fresh.hints, got.hints)
	assert.Equal(t, fresh.limit, got.limit)
	assert.Equal(t, fresh.batchSize, got.batchSize)
	assert.Equal(t, fresh.cursor, got.cursor)
}

func TestParseSearchMetadataRequest_CursorErrors(t *testing.T) {
	enc := func(fields string) string {
		return base64.RawURLEncoding.EncodeToString([]byte(`{"v":1,"endpoint":"metadata","threshold":0,"case_sensitive":true,"include_score":false,"limit":10,"batch_size":10,"resume_after":"a1"` + fields + `}`))
	}
	for name, tc := range map[string]struct {
		query   string
		wantErr string
	}{
		"other search parameter and an unknown parameter": {
			query:   "cursor=" + enc(`,"search":"a","algorithm":"substring","sort_dir":"asc"`) + "&limit=5&start=1",
			wantErr: `cursor and other search parameters are mutually exclusive: "limit"; ignored unknown parameters: "start"`,
		},
		"no search": {
			query:   "cursor=" + enc(`,"algorithm":"substring","sort_dir":"asc"`),
			wantErr: "invalid cursor: a search parameter is required",
		},
		"other algorithm": {
			query:   "cursor=" + enc(`,"search":"a","algorithm":"subsequence","sort_dir":"asc"`),
			wantErr: `invalid cursor: invalid algorithm "subsequence" (allowed: substring)`,
		},
		"score order": {
			query:   "cursor=" + enc(`,"search":"a","algorithm":"substring","sort_by":"score","sort_dir":"","score_after":0.5`),
			wantErr: "invalid cursor: sort_by=score is not supported by metadata search, because every match scores 1.0",
		},
		"newline in a search term": {
			query:   "cursor=" + enc(`,"search":"\"a\nb\"","algorithm":"substring","sort_dir":"asc"`),
			wantErr: "invalid cursor: a metadata search term must not contain a newline",
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseSearchMetadataRequest(newSearchHandlerRequest(t, "/api/v1/search/metadata?"+tc.query))
			require.EqualError(t, err, tc.wantErr)
		})
	}
}
