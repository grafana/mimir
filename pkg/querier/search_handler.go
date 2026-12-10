// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/prometheus/prometheus/blob/e8e25eb09e41bf295e0c9e847cd27cf9016a553a/web/api/v1/search.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Prometheus Authors

package querier

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/tenant"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/metadata"
	"github.com/prometheus/prometheus/storage"

	querierapi "github.com/grafana/mimir/pkg/querier/api"
	"github.com/grafana/mimir/pkg/querier/worker"
	"github.com/grafana/mimir/pkg/streaminglabelvalues"
	"github.com/grafana/mimir/pkg/util"
	"github.com/grafana/mimir/pkg/util/promqlext"
	"github.com/grafana/mimir/pkg/util/spanlogger"
	"github.com/grafana/mimir/pkg/util/validation"
)

const (
	// searchAPIContentType is the wire content type for NDJSON streaming
	// responses (one JSON object per line). Matches Prometheus PR #18573.
	searchAPIContentType = "application/x-ndjson; charset=utf-8"

	// Default values per Prometheus PR #18573 search API.
	searchDefaultLimit     = 100
	searchDefaultBatchSize = 100

	// maxSearchBatchSize caps user-supplied batch_size to keep the
	// pre-allocation of one batch worth of records bounded. Sized to match
	// the upstream --web.search.max-limit default (10000) so a batch can't
	// usefully exceed the largest reasonable in-flight result count.
	maxSearchBatchSize = 10000

	// maxSearchTermsPerRequest caps the number of search[] query parameters
	// a single request may carry; matches the 32-term upstream cap.
	maxSearchTermsPerRequest = 32

	// maxSearchMatchersPerRequest caps the number of match[] selectors. Each
	// selector is a separate search on every ingester and store-gateway.
	// Prometheus has no such cap.
	maxSearchMatchersPerRequest = 32

	// searchCursorVersion is the version of the cursor payload. A server
	// rejects any other version. A new field must decode from an older cursor
	// to the old behavior, so its zero value must mean the old default. Any
	// other change must bump the version.
	//
	// A server also rejects a cursor with an unknown field. So a release that
	// adds a field or a version must only accept it. A later release can
	// issue it. Otherwise, during a rolling upgrade, a querier that runs the
	// earlier release rejects the cursor of the next page. The exception is a
	// field that only a new kind of cursor carries, such as sort_by and
	// score_after. The earlier release cannot resume that kind of search, so
	// it rejects only those cursors. The client then sends the first request
	// again.
	// Matches Prometheus PR #20555.
	searchCursorVersion = 1

	// maxSearchCursorBytes caps the encoded cursor, which bounds the work to
	// decode one. The cursor holds every match[] selector, search[] term and
	// search_expr of the request, so the server omits next_cursor for a
	// request whose cursor would be longer. Matches Prometheus PR #20555.
	maxSearchCursorBytes = 16 << 10

	// The endpoint names that a cursor binds to. They match Prometheus PR
	// #20555.
	searchEndpointLabelNames  = "label_names"
	searchEndpointLabelValues = "label_values"
	searchEndpointMetricNames = "metric_names"
)

// The trailer warnings for a page that has more results but no next_cursor.
// They match Prometheus PR #20555.
var (
	errSearchCursorTooLarge   = fmt.Errorf("next_cursor omitted: the cursor for this search exceeds %d bytes; narrow match[], search[] or search_expr to paginate", maxSearchCursorBytes)
	errSearchCursorNotUTF8    = errors.New("next_cursor omitted: a matcher, search term, search expression, label or result of this search is not valid UTF-8")
	errSearchCursorEmptyValue = errors.New("next_cursor omitted: the last result of this page is an empty string")
)

// searchRequestParams lists every parameter parseSearchRequest reads, as searchMetadataRequestParams does for
// parseSearchMetadataRequest. The handlers ignore any other parameter, and
// name it in a trailer warning or in the HTTP 400 error. LLM agents that call the search API can send a misspelled
// or invented parameter, such as search_expression. Without the warning, the agent gets results that ignore that
// parameter, and has no signal to correct the request. The handlers do not reject an unknown parameter, because the
// Grafana Prometheus data source adds its custom query parameters to every request.
var searchRequestParams = map[string]struct{}{
	"search[]":         {},
	"search_expr":      {},
	"case_sensitive":   {},
	"fuzz_alg":         {},
	"fuzz_threshold":   {},
	"sort_by":          {},
	"sort_dir":         {},
	"limit":            {},
	"batch_size":       {},
	"include_score":    {},
	"include_metadata": {},
	"start":            {},
	"end":              {},
	"match[]":          {},
	"label":            {},
	"cursor":           {},
}

// searchMetadataRequestParams lists every parameter parseSearchMetadataRequest reads. Every other parameter gets the
// unknown parameter warning.
var searchMetadataRequestParams = map[string]struct{}{
	"search":         {},
	"case_sensitive": {},
	"algorithm":      {},
	"sort_by":        {},
	"sort_dir":       {},
	"limit":          {},
	"batch_size":     {},
}

// Per-(endpoint × score) pools for the per-request batch envelope. The
// pool stores the envelope wrapper (not just the slice) so the
// per-request wrapper alloc is also amortised, and so the encoded
// `*envelope` interface boxing is reused across flushes within a
// request. Each pool's slice is sized at construction to the default
// batch size; requests with a non-default batchSize get a fresh
// allocation (the pool would otherwise return undersized slices that
// the append loop would grow, defeating the point of pooling and
// re-poisoning the pool with ever-larger backing arrays).
var (
	searchLabelNamePool = sync.Pool{
		New: func() any {
			return &searchBatchEnvelope[searchLabelNameRecord]{Results: make([]searchLabelNameRecord, 0, searchDefaultBatchSize)}
		},
	}
	searchLabelNameWithScorePool = sync.Pool{
		New: func() any {
			return &searchBatchEnvelope[searchLabelNameRecordWithScore]{Results: make([]searchLabelNameRecordWithScore, 0, searchDefaultBatchSize)}
		},
	}
	searchLabelValuePool = sync.Pool{
		New: func() any {
			return &searchBatchEnvelope[searchLabelValueRecord]{Results: make([]searchLabelValueRecord, 0, searchDefaultBatchSize)}
		},
	}
	searchLabelValueWithScorePool = sync.Pool{
		New: func() any {
			return &searchBatchEnvelope[searchLabelValueRecordWithScore]{Results: make([]searchLabelValueRecordWithScore, 0, searchDefaultBatchSize)}
		},
	}
	searchMetricNamePool = sync.Pool{
		New: func() any {
			return &searchBatchEnvelope[searchMetricNameRecord]{Results: make([]searchMetricNameRecord, 0, searchDefaultBatchSize)}
		},
	}
	searchMetricNameWithScorePool = sync.Pool{
		New: func() any {
			return &searchBatchEnvelope[searchMetricNameRecordWithScore]{Results: make([]searchMetricNameRecordWithScore, 0, searchDefaultBatchSize)}
		},
	}
)

// Per-endpoint result records. The label-values endpoint uses "value" as
// its JSON key; label-names and metric-names use "name". Matches the
// upstream Prometheus result shapes (searchLabelNameResult,
// searchLabelValueResult, searchMetricNameResult).
//
// Each endpoint has two record variants: a no-score variant used when
// include_score=false (Score field absent from the wire), and a
// *WithScore variant used when include_score=true (Score is a non-pointer
// float64, unconditionally emitted). Two struct types let the encoder
// serialise the score inline without paying the per-record `*float64`
// heap allocation that `omitempty` on a pointer would require.

type searchLabelNameRecord struct {
	Name string `json:"name"`
}

type searchLabelNameRecordWithScore struct {
	Name  string  `json:"name"`
	Score float64 `json:"score"`
}

type searchLabelValueRecord struct {
	Value string `json:"value"`
}

type searchLabelValueRecordWithScore struct {
	Value string  `json:"value"`
	Score float64 `json:"score"`
}

// searchMetricNameRecord carries optional Type/Help/Unit fields for the
// metric-names endpoint.
type searchMetricNameRecord struct {
	Name string `json:"name"`
	Type string `json:"type,omitempty"`
	Help string `json:"help,omitempty"`
	Unit string `json:"unit,omitempty"`
}

type searchMetricNameRecordWithScore struct {
	Name  string  `json:"name"`
	Score float64 `json:"score"`
	Type  string  `json:"type,omitempty"`
	Help  string  `json:"help,omitempty"`
	Unit  string  `json:"unit,omitempty"`
}

// searchBatchEnvelope is the per-line JSON object for streaming result
// batches. Warnings (when any) ride on the trailer, not on the batches.
type searchBatchEnvelope[T any] struct {
	Results []T `json:"results"`
}

// searchTrailerEnvelope is the final NDJSON line on a successful stream.
type searchTrailerEnvelope struct {
	Status  string `json:"status"`
	HasMore bool   `json:"has_more"`
	// Returned is the number of records in this response. It excludes the
	// limit+1 has_more probe record.
	Returned int `json:"returned"`
	// NextCursor is the cursor parameter for the next page. It is set only
	// when HasMore is true.
	NextCursor string   `json:"next_cursor,omitempty"`
	Warnings   []string `json:"warnings,omitempty"`
}

// searchErrorEnvelope is the final NDJSON line when iteration fails after at
// least one batch has been flushed. It has the fields of the Prometheus error
// trailer, and also Warnings, which Prometheus does not have.
type searchErrorEnvelope struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`
	// Warnings holds the request warnings, for the metadata default time range and for unknown parameters, when
	// iteration fails after a batch, because the client already has results from that request.
	Warnings []string `json:"warnings,omitempty"`
}

// searchRequest holds the parsed, validated query parameters for one search
// RPC. Use parseSearchRequest or parseSearchMetadataRequest to construct one
// from an *http.Request.
type searchRequest struct {
	params *streaminglabelvalues.Params
	// matchers is one selector per match[] URL entry. Multiple entries are
	// unioned by the dispatcher (OR across selectors) — matching the upstream
	// /api/v1/labels semantics and Prometheus PR #18573.
	matchers [][]*labels.Matcher
	hints    *storage.SearchHints
	// limit is the number of records the handler writes: the limit query
	// param, lowered by clampSearchLimit to the per-tenant limit. limit==0
	// means "no limit" (Prometheus convention).
	// hints.Limit is limit+1, or 0 when limit is 0, so the iterator can return
	// a record past limit. That record sets
	// has_more.
	limit   int
	startMs int64
	endMs   int64
	// rangeWarning is set when the per-tenant metadata default time range replaced a missing start or end.
	rangeWarning error
	// unknownParamsWarning is set when the request has a parameter that is not in searchRequestParams, or not in
	// searchMetadataRequestParams for the metadata endpoint.
	unknownParamsWarning error
	// limitWarning is set when clampSearchLimit lowers limit.
	limitWarning error
	batchSize    int
	includeScore bool
	// includeMetadata specifies whether the response should include per-metric
	// metadata. parseSearchRequest always parses it, but only the metric-names
	// handler acts on it. parseSearchMetadataRequest does not parse it.
	includeMetadata bool
	// labelName is only set for the label-values endpoint; required there.
	labelName string
	// cursor is the search that next_cursor resumes. It is nil for the
	// metadata endpoint, which has no cursor.
	cursor *searchCursor
}

// parseSearchRequest reads the HTTP request and builds a searchRequest.
// endpoint is one of the searchEndpoint* names. On the label-values endpoint
// the `label` parameter is mandatory and search[] and search_expr are
// optional. defaultTimeRange is the per-tenant metadata default time range; 0
// keeps the one hour default. Returns a wrapped error suitable for surfacing
// as HTTP 400.
func parseSearchRequest(r *http.Request, endpoint string, defaultTimeRange time.Duration) (_ *searchRequest, err error) {
	if err := r.ParseForm(); err != nil {
		return nil, fmt.Errorf("parse form: %w", err)
	}
	labelValues := endpoint == searchEndpointLabelValues
	metricNames := endpoint == searchEndpointMetricNames

	q := r.Form

	unknownParamsWarning := unknownSearchParamsWarning(q, searchRequestParams)
	if unknownParamsWarning != nil {
		// A 400 response has no trailer, and a misspelled parameter can cause the error.
		defer func() {
			if err != nil {
				err = fmt.Errorf("%w; %w", err, unknownParamsWarning)
			}
		}()
	}

	var cursor *searchCursor
	if _, ok := q["cursor"]; ok {
		cursor, err = decodeSearchCursor(q, endpoint)
		if err != nil {
			return nil, err
		}
		// The parser below reads q, so replacing it gives the cursor the same
		// validation as a fresh request.
		q = cursor.formValues()
		defer func() {
			if err != nil {
				err = fmt.Errorf("invalid cursor: %w", err)
			}
		}()
	}

	// Search terms (search[]). Capped at maxSearchTermsPerRequest to bound
	// per-request filter construction cost; matches Prometheus PR #18573.
	terms := q["search[]"]
	if len(terms) > maxSearchTermsPerRequest {
		return nil, fmt.Errorf("too many search[] terms: got %d, maximum is %d", len(terms), maxSearchTermsPerRequest)
	}
	if !allValidUTF8(terms) {
		return nil, errors.New("invalid search[] term: not valid UTF-8")
	}

	// Only the first search_expr value counts, and an empty one counts as
	// absent. Matches Prometheus PR #20460.
	expression := q.Get("search_expr")
	if !utf8.ValidString(expression) {
		return nil, errors.New("invalid search_expr: not valid UTF-8")
	}
	if expression != "" {
		// Prometheus skips empty search[] terms, so they do not conflict.
		if slices.ContainsFunc(terms, func(t string) bool { return t != "" }) {
			return nil, errors.New("search[] and search_expr are mutually exclusive")
		}
		terms = nil
	}
	// Without a search, metric_names and label_names would list every
	// candidate, so a misspelled search parameter would look like a search.
	if !labelValues && len(terms) == 0 && expression == "" {
		return nil, errors.New("a search[] or search_expr parameter is required")
	}

	// Case sensitivity defaults to true per Prometheus URL polarity.
	caseSensitive, err := parseBoolParam(q, "case_sensitive", true)
	if err != nil {
		return nil, err
	}

	// Fuzz algorithm (default subsequence). Prometheus PR #20460 has no
	// substring or substring_left.
	alg := streaminglabelvalues.FuzzAlgSubsequence
	fuzzAlg := q.Get("fuzz_alg")
	switch fuzzAlg {
	case "":
		fuzzAlg = "subsequence"
	case "subsequence":
		// keep default
	case "jarowinkler":
		alg = streaminglabelvalues.FuzzAlgJaroWinkler
	case "substring":
		alg = streaminglabelvalues.FuzzAlgSubstring
	case "substring_left":
		alg = streaminglabelvalues.FuzzAlgSubstringLeft
	default:
		return nil, fmt.Errorf("invalid fuzz_alg %q (allowed: subsequence, jarowinkler, substring, substring_left)", q.Get("fuzz_alg"))
	}

	// Fuzz threshold (int 0-100, default 0).
	threshold := 0
	if v := q.Get("fuzz_threshold"); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("invalid fuzz_threshold: %w", err)
		}
		if parsed < 0 || parsed > 100 {
			return nil, fmt.Errorf("invalid fuzz_threshold: got %v but must be between 0 and 100", parsed)
		}
		threshold = parsed
	}

	// Ordering: sort_by + sort_dir
	sortBy := q.Get("sort_by")
	if sortBy == "" {
		sortBy = "alpha"
	}
	// sort_by=score sorts by relevance score, which is only meaningful when
	// search[] terms or a search_expr produce the scores. Matches Prometheus
	// PR #20460.
	if sortBy == "score" && len(terms) == 0 && expression == "" {
		return nil, errors.New("sort_by=score requires search[] or search_expr to be set")
	}
	sortDir := q.Get("sort_dir")
	if sortDir == "" {
		sortDir = "asc"
	}
	order, err := parseSortOrder(sortBy, sortDir, q.Get("sort_dir") != "")
	if err != nil {
		return nil, err
	}

	limit := searchDefaultLimit
	if v := q.Get("limit"); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("invalid limit: %w", err)
		}
		if parsed < 0 {
			return nil, fmt.Errorf("invalid limit: must be >= 0")
		}
		limit = parsed
	}

	batchSize := searchDefaultBatchSize
	if v := q.Get("batch_size"); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil || parsed < 0 {
			return nil, fmt.Errorf("invalid batch_size %q: must be non-negative integer", v)
		}
		if parsed > maxSearchBatchSize {
			return nil, fmt.Errorf("batch_size %d exceeds maximum %d", parsed, maxSearchBatchSize)
		}
		if parsed > 0 {
			batchSize = parsed
		}
	}

	includeScore, err := parseBoolParam(q, "include_score", false)
	if err != nil {
		return nil, err
	}

	// Time range. Defaults match Prometheus PR #18573: start defaults to one
	// hour before now, end defaults to now. Keeps the default window narrow
	// enough that searches over an unspecified range stay cheap.
	// A non-zero defaultTimeRange (-querier.metadata-default-time-range)
	// replaces these defaults.
	now := model.Now()
	startMs := int64(now.Add(-time.Hour))
	hasStart := q.Get("start") != ""
	if hasStart {
		startMs, err = util.ParseTime(q.Get("start"))
		if err != nil {
			return nil, fmt.Errorf("invalid start: %w", err)
		}
	}
	endMs := int64(now)
	hasEnd := q.Get("end") != ""
	if hasEnd {
		endMs, err = util.ParseTime(q.Get("end"))
		if err != nil {
			return nil, fmt.Errorf("invalid end: %w", err)
		}
	}
	var rangeWarning error
	if defaultTimeRange > 0 && (!hasStart || !hasEnd) {
		startMs, endMs = applyMetadataDefaultTimeRange(startMs, endMs, hasStart, hasEnd, int64(now), defaultTimeRange)
		rangeWarning = newMetadataDefaultTimeRangeWarning(startMs, endMs)
	}
	if cursor != nil {
		startMs, endMs = *cursor.Start, *cursor.End
		// formValues omits start and end, so the parser reports a default
		// range that this request does not use.
		rangeWarning = nil
	}
	// end == start is permitted (zero-duration snapshot); only strictly
	// inverted ranges are rejected, mirroring Prometheus PR #18573.
	if endMs < startMs {
		return nil, errors.New("end timestamp must not be before start timestamp")
	}

	// Matchers (match[]). Each entry is a PromQL series selector.
	matchers, err := parseSearchMatchers(q["match[]"])
	if err != nil {
		return nil, err
	}

	// The handler validates every other field above, so with an expression
	// only the expression can fail here.
	params, err := streaminglabelvalues.NewTermsOrExpressionParams(terms, expression, caseSensitive, alg, threshold)
	if err != nil {
		if expression != "" {
			return nil, fmt.Errorf("invalid search_expr: %w", err)
		}
		return nil, fmt.Errorf("invalid search params: %w", err)
	}
	if cursor != nil {
		var scoreAfter float64
		if cursor.ScoreAfter != nil {
			scoreAfter = *cursor.ScoreAfter
		}
		params, err = params.WithCursor(cursor.ResumeAfter, scoreAfter)
		if err != nil {
			return nil, err
		}
	}

	// URL param is "label"; required by the label-values endpoint.
	labelName := q.Get("label")
	if labelValues && labelName == "" {
		return nil, errors.New(`missing required parameter "label"`)
	}
	if labelValues && !utf8.ValidString(labelName) {
		return nil, errors.New("invalid label: not valid UTF-8")
	}

	// include_metadata is always parsed here (so a malformed value is a 400 on
	// the label_names, label_values and metric_names endpoints); only the
	// metric-names handler acts on it.
	includeMetadata, err := parseBoolParam(q, "include_metadata", false)
	if err != nil {
		return nil, err
	}

	// hintsLimit asks downstream for one result past the limit parameter.
	// clampSearchLimit can lower both limits later. 0 means no limit.
	hintsLimit := limit
	if limit > 0 && limit < math.MaxInt {
		hintsLimit = limit + 1
	}

	next := &searchCursor{
		Version:       searchCursorVersion,
		Endpoint:      endpoint,
		Match:         q["match[]"],
		Search:        terms,
		SearchExpr:    expression,
		FuzzThreshold: threshold,
		FuzzAlg:       fuzzAlg,
		CaseSensitive: caseSensitive,
		SortDir:       sortDir,
		IncludeScore:  includeScore,
		Start:         &startMs,
		End:           &endMs,
		Limit:         limit,
		BatchSize:     batchSize,
	}
	if order == storage.OrderByScoreDesc {
		next.SortBy = "score"
		// The parser defaults sort_dir to "asc", which sort_by=score does not
		// use.
		next.SortDir = ""
	}
	// The other endpoints ignore these parameters, so their cursors leave
	// them out.
	if labelValues {
		next.Label = labelName
	}
	if metricNames {
		next.IncludeMetadata = includeMetadata
	}

	return &searchRequest{
		params:               params,
		matchers:             matchers,
		hints:                &storage.SearchHints{OrderBy: order, Limit: hintsLimit},
		limit:                limit,
		startMs:              startMs,
		endMs:                endMs,
		rangeWarning:         rangeWarning,
		unknownParamsWarning: unknownParamsWarning,
		batchSize:            batchSize,
		includeScore:         includeScore,
		includeMetadata:      includeMetadata,
		labelName:            labelName,
		cursor:               next,
	}, nil
}

// searchCursor is the JSON payload of the opaque cursor parameter. It holds
// every parameter of the search that issued it, so that a cursor cannot
// resume a different search. An empty SortBy means sort_by=alpha, so a cursor
// from a querier without score cursors still decodes. It matches the cursor of
// Prometheus PRs #20555 and #20673.
type searchCursor struct {
	Version         int      `json:"v"`
	Endpoint        string   `json:"endpoint"`
	Match           []string `json:"match,omitempty"`
	Search          []string `json:"search,omitempty"`
	SearchExpr      string   `json:"search_expr,omitempty"`
	FuzzThreshold   int      `json:"fuzz_threshold"`
	FuzzAlg         string   `json:"fuzz_alg"`
	CaseSensitive   bool     `json:"case_sensitive"`
	SortBy          string   `json:"sort_by,omitempty"` // Empty or "score".
	SortDir         string   `json:"sort_dir"`          // Empty for sort_by=score.
	IncludeScore    bool     `json:"include_score"`
	IncludeMetadata bool     `json:"include_metadata,omitempty"`
	Label           string   `json:"label,omitempty"`
	// Start and End are pointers so that a cursor without them fails: the
	// request parser does not see them, so a zero value would pass.
	Start       *int64 `json:"start"`
	End         *int64 `json:"end"`
	Limit       int    `json:"limit"`
	BatchSize   int    `json:"batch_size"`
	ResumeAfter string `json:"resume_after"`
	// ScoreAfter is set only for sort_by=score. encoding/json writes the
	// shortest text that parses back to the same float64, so the score
	// survives the cursor exactly.
	ScoreAfter *float64 `json:"score_after,omitempty"`
}

// decodeSearchCursor decodes the cursor parameter of form and checks the
// fields that the request parser does not see. The cursor is unsigned, so the
// caller must also parse formValues with the same validation as a fresh
// request.
//
// Prometheus rejects a cursor request with any other parameter. This function
// rejects only the parameters in searchRequestParams, because the Grafana
// Prometheus data source adds its own parameters to every request. The caller
// names the other parameters in a warning.
func decodeSearchCursor(form url.Values, endpoint string) (*searchCursor, error) {
	var conflicting []string
	for name := range form {
		if _, ok := searchRequestParams[name]; ok && name != "cursor" {
			conflicting = append(conflicting, name)
		}
	}
	if len(conflicting) > 0 {
		// Sort, because map order changes between requests.
		slices.Sort(conflicting)
		var names []byte
		for i, name := range conflicting {
			if i > 0 {
				names = append(names, ", "...)
			}
			names = strconv.AppendQuote(names, name)
		}
		return nil, fmt.Errorf("cursor and other search parameters are mutually exclusive: %s", names)
	}
	values := form["cursor"]
	if len(values) != 1 {
		return nil, errors.New("invalid cursor: cursor must be given once")
	}
	raw := values[0]
	if raw == "" {
		return nil, errors.New("invalid cursor: cursor must not be empty")
	}
	if len(raw) > maxSearchCursorBytes {
		return nil, fmt.Errorf("invalid cursor: length %d exceeds maximum of %d bytes", len(raw), maxSearchCursorBytes)
	}
	data, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid cursor: %w", err)
	}
	var c searchCursor
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("invalid cursor: %w", err)
	}
	if c.Start == nil || c.End == nil {
		return nil, errors.New("invalid cursor: start and end must be set")
	}
	if c.Version != searchCursorVersion {
		return nil, fmt.Errorf("invalid cursor: unsupported version %d", c.Version)
	}
	if c.Endpoint != endpoint {
		return nil, fmt.Errorf("invalid cursor: issued by %q, not %q", c.Endpoint, endpoint)
	}
	if c.ResumeAfter == "" {
		return nil, errors.New("invalid cursor: resume_after must not be empty")
	}
	switch c.SortBy {
	case "":
		if c.ScoreAfter != nil {
			return nil, errors.New("invalid cursor: score_after is only valid with sort_by score")
		}
	case "score":
		if c.ScoreAfter == nil {
			return nil, errors.New("invalid cursor: score_after must be set with sort_by score")
		}
		if c.SortDir != "" {
			return nil, errors.New("invalid cursor: sort_dir is not supported for sort_by score")
		}
		// JSON has no NaN, so the decoder already rejected it.
		if *c.ScoreAfter < 0 || *c.ScoreAfter > 1 {
			return nil, fmt.Errorf("invalid cursor: score_after %v is not in [0, 1]", *c.ScoreAfter)
		}
	default:
		return nil, fmt.Errorf("invalid cursor: unsupported sort_by %q", c.SortBy)
	}
	return &c, nil
}

// formValues returns the request parameters that the cursor stands for,
// except start and end, which the caller sets from the exact millisecond
// values.
func (c *searchCursor) formValues() url.Values {
	v := url.Values{
		"fuzz_threshold": {strconv.Itoa(c.FuzzThreshold)},
		"fuzz_alg":       {c.FuzzAlg},
		"case_sensitive": {strconv.FormatBool(c.CaseSensitive)},
		"include_score":  {strconv.FormatBool(c.IncludeScore)},
		"limit":          {strconv.Itoa(c.Limit)},
		"batch_size":     {strconv.Itoa(c.BatchSize)},
	}
	if c.SortBy == "score" {
		v["sort_by"] = []string{"score"}
	} else {
		v["sort_by"] = []string{"alpha"}
		v["sort_dir"] = []string{c.SortDir}
	}
	if len(c.Match) > 0 {
		v["match[]"] = c.Match
	}
	if len(c.Search) > 0 {
		v["search[]"] = c.Search
	}
	if c.SearchExpr != "" {
		v["search_expr"] = []string{c.SearchExpr}
	}
	if c.IncludeMetadata {
		v["include_metadata"] = []string{"true"}
	}
	if c.Label != "" {
		v["label"] = []string{c.Label}
	}
	return v
}

// encodeSearchCursor returns the next_cursor that resumes the search of c
// after the result (resumeAfter, scoreAfter). Only a sort_by=score cursor
// keeps scoreAfter. The JSON encoder replaces invalid UTF-8, which would
// change the search, so such a search gets no cursor. An empty resumeAfter
// means "no resume point", so it gets no cursor either.
func encodeSearchCursor(c searchCursor, resumeAfter string, scoreAfter float64) (string, error) {
	if resumeAfter == "" {
		return "", errSearchCursorEmptyValue
	}
	c.ResumeAfter = resumeAfter
	if c.SortBy == "score" {
		c.ScoreAfter = &scoreAfter
	}
	if !utf8.ValidString(c.ResumeAfter) || !utf8.ValidString(c.Label) || !utf8.ValidString(c.SearchExpr) || !allValidUTF8(c.Match) || !allValidUTF8(c.Search) {
		return "", errSearchCursorNotUTF8
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	// HTML escaping writes each of <, > and & as a six-byte \u escape. Regex
	// matchers can hold these characters, so escaping makes the cursor larger
	// and it reaches maxSearchCursorBytes sooner. The decoder reads both forms.
	enc.SetEscapeHTML(false)
	if err := enc.Encode(c); err != nil {
		return "", err
	}
	data := bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	if base64.RawURLEncoding.EncodedLen(len(data)) > maxSearchCursorBytes {
		return "", errSearchCursorTooLarge
	}
	return base64.RawURLEncoding.EncodeToString(data), nil
}

func allValidUTF8(ss []string) bool {
	for _, s := range ss {
		if !utf8.ValidString(s) {
			return false
		}
	}
	return true
}

// parseSearchMetadataRequest reads the HTTP request for the metadata endpoint and builds a searchRequest. Metric
// metadata has no time range, series or score, so it reads none of those parameters. Returns a wrapped error
// suitable for surfacing as HTTP 400.
func parseSearchMetadataRequest(r *http.Request) (_ *searchRequest, err error) {
	if err := r.ParseForm(); err != nil {
		return nil, fmt.Errorf("parse form: %w", err)
	}

	q := r.Form

	unknownParamsWarning := unknownSearchParamsWarning(q, searchMetadataRequestParams)
	if unknownParamsWarning != nil {
		// A 400 response has no trailer, and a misspelled parameter can cause the error.
		defer func() {
			if err != nil {
				err = fmt.Errorf("%w; %w", err, unknownParamsWarning)
			}
		}()
	}

	// Only the first search value counts, and an empty one counts as absent.
	expression := q.Get("search")
	if expression == "" {
		return nil, errors.New("a search parameter is required")
	}

	// Case sensitivity defaults to true per Prometheus URL polarity.
	caseSensitive, err := parseBoolParam(q, "case_sensitive", true)
	if err != nil {
		return nil, err
	}

	// Ingesters accept only substring for metadata search.
	if v := q.Get("algorithm"); v != "" && v != "substring" {
		return nil, fmt.Errorf("invalid algorithm %q (allowed: substring)", v)
	}

	switch sortBy := q.Get("sort_by"); sortBy {
	case "", "alpha":
	case "score":
		return nil, errors.New("sort_by=score is not supported by metadata search, because every match scores 1.0")
	default:
		return nil, fmt.Errorf("invalid sort_by %q (allowed: alpha)", sortBy)
	}
	sortDir := q.Get("sort_dir")
	if sortDir == "" {
		sortDir = "asc"
	}
	order, err := parseSortOrder("alpha", sortDir, q.Get("sort_dir") != "")
	if err != nil {
		return nil, err
	}

	limit := searchDefaultLimit
	if v := q.Get("limit"); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("invalid limit: %w", err)
		}
		if parsed < 0 {
			return nil, fmt.Errorf("invalid limit: must be >= 0")
		}
		limit = parsed
	}

	batchSize := searchDefaultBatchSize
	if v := q.Get("batch_size"); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil || parsed < 0 {
			return nil, fmt.Errorf("invalid batch_size %q: must be non-negative integer", v)
		}
		if parsed > maxSearchBatchSize {
			return nil, fmt.Errorf("batch_size %d exceeds maximum %d", parsed, maxSearchBatchSize)
		}
		if parsed > 0 {
			batchSize = parsed
		}
	}

	params, err := streaminglabelvalues.NewTermsOrExpressionParams(nil, expression, caseSensitive, streaminglabelvalues.FuzzAlgSubstring, 0)
	if err != nil {
		return nil, fmt.Errorf("invalid search: %w", err)
	}
	// Ingesters search the metric name and its HELP texts joined by newlines, so they reject a term with a newline.
	// Reject it here too, else the distributor rejects it before the fan-out, and that error returns HTTP 500.
	if params.HasTermContaining("\n") {
		return nil, errors.New("a metadata search term must not contain a newline")
	}

	// See parseSearchRequest for why hintsLimit is one more than limit.
	hintsLimit := limit
	if limit > 0 && limit < math.MaxInt {
		hintsLimit = limit + 1
	}

	return &searchRequest{
		params:               params,
		hints:                &storage.SearchHints{OrderBy: order, Limit: hintsLimit},
		limit:                limit,
		unknownParamsWarning: unknownParamsWarning,
		batchSize:            batchSize,
	}, nil
}

// unknownSearchParamsWarning returns a warning that names each parameter in q that is not in known. It returns nil
// when q has no such parameter.
func unknownSearchParamsWarning(q url.Values, known map[string]struct{}) error {
	var unknownParams []string
	for name := range q {
		if _, ok := known[name]; !ok {
			unknownParams = append(unknownParams, name)
		}
	}
	if len(unknownParams) == 0 {
		return nil
	}
	// Sort, because map order changes between requests.
	slices.Sort(unknownParams)
	var names []byte
	for i, name := range unknownParams {
		if i > 0 {
			names = append(names, ", "...)
		}
		names = strconv.AppendQuote(names, name)
	}
	return fmt.Errorf("ignored unknown parameters: %s", names)
}

// parseBoolParam reads key from q and parses it with strconv.ParseBool. If
// the value is absent, def is returned. Parse errors are wrapped so the
// caller can surface them as HTTP 400.
func parseBoolParam(q url.Values, key string, def bool) (bool, error) {
	v := q.Get(key)
	if v == "" {
		return def, nil
	}
	parsed, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("invalid %s: %w", key, err)
	}
	return parsed, nil
}

func parseSortOrder(sortBy, sortDir string, sortDirExplicit bool) (storage.Ordering, error) {
	switch sortBy {
	case "alpha":
		switch sortDir {
		case "asc":
			return storage.OrderByValueAsc, nil
		case "dsc", "desc":
			return storage.OrderByValueDesc, nil
		default:
			return 0, fmt.Errorf("invalid sort_dir %q (allowed: asc, dsc)", sortDir)
		}
	case "score":
		if sortDirExplicit && sortDir != "" {
			return 0, errors.New("sort_dir cannot be combined with sort_by=score")
		}
		return storage.OrderByScoreDesc, nil
	default:
		return 0, fmt.Errorf("invalid sort_by %q (allowed: alpha, score)", sortBy)
	}
}

// parseSearchMatchers parses each entry of match[] as a PromQL series
// selector. Returns one matcher slice per input selector — repeated match[]
// entries stay separate so the dispatcher can union them (OR), not AND them.
// An empty input yields a nil slice.
func parseSearchMatchers(raw []string) ([][]*labels.Matcher, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if len(raw) > maxSearchMatchersPerRequest {
		return nil, fmt.Errorf("too many match[] selectors: got %d, maximum is %d", len(raw), maxSearchMatchersPerRequest)
	}
	// The PromQL parser does not check the UTF-8 of a # comment.
	if !allValidUTF8(raw) {
		return nil, errors.New("invalid match[] selector: not valid UTF-8")
	}
	p := promqlext.NewPromQLParser()
	out := make([][]*labels.Matcher, 0, len(raw))
	for i, sel := range raw {
		ms, err := p.ParseMetricSelector(sel)
		if err != nil {
			return nil, fmt.Errorf("invalid match[%d]=%q: %w", i, sel, err)
		}
		out = append(out, ms)
	}
	return out, nil
}

// dispatchSearchOverMatcherSets runs the per-selector fan-out for repeated
// match[] entries. 0 sets → one call with no matchers; 1 set → one call with
// that set; N sets → N calls whose SearchResultSets are merged via the
// pairwise k-way merger (OR semantics, dedup across selectors).
func dispatchSearchOverMatcherSets(matcherSets [][]*labels.Matcher, hints *storage.SearchHints, run func(matchers []*labels.Matcher) storage.SearchResultSet) storage.SearchResultSet {
	if len(matcherSets) <= 1 {
		var matchers []*labels.Matcher
		if len(matcherSets) == 1 {
			matchers = matcherSets[0]
		}
		return run(matchers)
	}
	sets := make([]storage.SearchResultSet, 0, len(matcherSets))
	for _, matchers := range matcherSets {
		sets = append(sets, run(matchers))
	}
	return storage.MergeSearchResultSets(sets, hints)
}

// clampSearchLimit lowers req.limit to the smallest per-tenant maxLimit. Each
// match[] set and each tenant clamps its own search to its maxLimit. Past the
// smallest one, a merge of their results is not a prefix of the sorted
// results, so a cursor after it skips values. It also lowers req.hints.Limit to
// req.limit+1, so that a tenant with a larger limit stops after the probe
// record. The source warning of the tenant with the smallest limit then shows
// req.limit+1 as the requested limit.
//
// A source warns only about the limit of its own tenant. The smallest limit can
// belong to a tenant that no source searched, for example when match[] excludes
// it or for the synthetic tenant ID label. So clampSearchLimit also sets
// req.limitWarning.
//
// It returns the error of tenant.TenantIDs. The caller returns it as HTTP 400,
// as searcherForRequest does.
func clampSearchLimit(ctx context.Context, req *searchRequest, maxLimit func(userID string) int, flag string) error {
	tenantIDs, err := tenant.TenantIDs(ctx)
	if err != nil {
		return err
	}
	if enforced := validation.SmallestPositiveNonZeroIntPerTenant(tenantIDs, maxLimit); enforced > 0 && (req.limit == 0 || req.limit > enforced) {
		req.limitWarning = NewMaxLimitError(req.limit, enforced, flag)
		req.limit = enforced
		req.hints.Limit = enforced
		if enforced < math.MaxInt {
			req.hints.Limit = enforced + 1
		}
	}
	return nil
}

// SearchLabelNamesHandler returns the handler for GET/POST /api/v1/search/label_names.
func SearchLabelNamesHandler(queryable storage.Queryable, querierCfg Config, limits *validation.Overrides) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !querierCfg.ExperimentalSearchAPIEnabled {
			writeSearchFeatureDisabled(w)
			return
		}
		req, err := parseSearchRequest(r, searchEndpointLabelNames, MetadataDefaultTimeRange(r.Context(), limits))
		if err != nil {
			writeSearchBadRequest(w, err)
			return
		}
		if err := clampSearchLimit(r.Context(), req, limits.MaxLabelNamesLimit, validation.MaxLabelNamesLimitFlag); err != nil {
			writeSearchBadRequest(w, err)
			return
		}
		searcher, querier, err := searcherForRequest(r.Context(), queryable, req.startMs, req.endMs)
		if err != nil {
			writeSearcherForRequestError(w, err)
			return
		}
		defer querier.Close()
		rs := dispatchSearchOverMatcherSets(req.matchers, req.hints, func(m []*labels.Matcher) storage.SearchResultSet {
			return searcher.SearchLabelNames(r.Context(), req.params, req.hints, m...)
		})
		defer rs.Close()
		if req.includeScore {
			env := getSearchEnvelope[searchLabelNameRecordWithScore](req, &searchLabelNameWithScorePool)
			defer putSearchEnvelope(env, &searchLabelNameWithScorePool, req)
			streamSearchNDJSON(w, rs, req, env, func(r storage.SearchResult) searchLabelNameRecordWithScore {
				return searchLabelNameRecordWithScore{Name: r.Value, Score: r.Score}
			})
			return
		}
		env := getSearchEnvelope[searchLabelNameRecord](req, &searchLabelNamePool)
		defer putSearchEnvelope(env, &searchLabelNamePool, req)
		streamSearchNDJSON(w, rs, req, env, func(r storage.SearchResult) searchLabelNameRecord {
			return searchLabelNameRecord{Name: r.Value}
		})
	})
}

// SearchLabelValuesHandler returns the handler for GET/POST /api/v1/search/label_values.
func SearchLabelValuesHandler(queryable storage.Queryable, querierCfg Config, limits *validation.Overrides) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !querierCfg.ExperimentalSearchAPIEnabled {
			writeSearchFeatureDisabled(w)
			return
		}
		req, err := parseSearchRequest(r, searchEndpointLabelValues, MetadataDefaultTimeRange(r.Context(), limits))
		if err != nil {
			writeSearchBadRequest(w, err)
			return
		}
		if err := clampSearchLimit(r.Context(), req, limits.MaxLabelValuesLimit, validation.MaxLabelValuesLimitFlag); err != nil {
			writeSearchBadRequest(w, err)
			return
		}
		searcher, querier, err := searcherForRequest(r.Context(), queryable, req.startMs, req.endMs)
		if err != nil {
			writeSearcherForRequestError(w, err)
			return
		}
		defer querier.Close()
		rs := dispatchSearchOverMatcherSets(req.matchers, req.hints, func(m []*labels.Matcher) storage.SearchResultSet {
			return searcher.SearchLabelValues(r.Context(), req.labelName, req.params, req.hints, m...)
		})
		defer rs.Close()
		if req.includeScore {
			env := getSearchEnvelope[searchLabelValueRecordWithScore](req, &searchLabelValueWithScorePool)
			defer putSearchEnvelope(env, &searchLabelValueWithScorePool, req)
			streamSearchNDJSON(w, rs, req, env, func(r storage.SearchResult) searchLabelValueRecordWithScore {
				return searchLabelValueRecordWithScore{Value: r.Value, Score: r.Score}
			})
			return
		}
		env := getSearchEnvelope[searchLabelValueRecord](req, &searchLabelValuePool)
		defer putSearchEnvelope(env, &searchLabelValuePool, req)
		streamSearchNDJSON(w, rs, req, env, func(r storage.SearchResult) searchLabelValueRecord {
			return searchLabelValueRecord{Value: r.Value}
		})
	})
}

// SearchMetricNamesHandler returns the handler for /api/v1/search/metric_names.
func SearchMetricNamesHandler(queryable storage.Queryable, querierCfg Config, limits *validation.Overrides, logger log.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !querierCfg.ExperimentalSearchAPIEnabled {
			writeSearchFeatureDisabled(w)
			return
		}

		req, err := parseSearchRequest(r, searchEndpointMetricNames, MetadataDefaultTimeRange(r.Context(), limits))
		if err != nil {
			writeSearchBadRequest(w, err)
			return
		}
		if err := clampSearchLimit(r.Context(), req, limits.MaxLabelValuesLimit, validation.MaxLabelValuesLimitFlag); err != nil {
			writeSearchBadRequest(w, err)
			return
		}
		ctx := r.Context()
		searcher, querier, err := searcherForRequest(ctx, queryable, req.startMs, req.endMs)
		if err != nil {
			writeSearcherForRequestError(w, err)
			return
		}
		defer querier.Close()

		rs := dispatchSearchOverMatcherSets(req.matchers, req.hints, func(m []*labels.Matcher) storage.SearchResultSet {
			return searcher.SearchLabelValues(ctx, model.MetricNameLabel, req.params, req.hints, m...)
		})

		// Metric metadata (include_metadata) is enriched here, above every merge,
		// so a single batched fetch covers the fully-deduped result.
		//
		// This handler stays tenant federation agnostic, but if the queryable is
		// tenant federation aware then the metadata will be fetched across the
		// tenants the request's selectors scope to.
		//
		// Metadata enrichment is best-effort: a missing fetcher or a fetch error
		// just leaves results un-enriched.
		if req.includeMetadata {
			if fetcher, ok := querier.(querierapi.MetricMetadataFetcher); ok {
				// Floor the fetch batch so a batch_size=1 (or, generally speaking a
				// small batch_size requested via the API) can't turn into one all-ingester
				// metadata fan-out per single/few results.
				fetchBatchSize := max(req.batchSize, searchDefaultBatchSize)
				// Pass down the request's selectors so a tenant-federation aware
				// fetcher scopes metadata to the union of tenants the selectors
				// touched.
				matcherSets := req.matchers
				fetch := func(ctx context.Context, names []string) (map[string]metadata.Metadata, error) {
					return fetcher.FetchMetricMetadata(ctx, names, matcherSets)
				}
				rs = newMetadataEnrichingSearchResultSet(ctx, rs, fetch, fetchBatchSize, req.limit, logger)
			}
		}

		// Ensure the result set gets closed (cascading when result sets are wrapped).
		defer rs.Close()

		if req.includeScore {
			env := getSearchEnvelope[searchMetricNameRecordWithScore](req, &searchMetricNameWithScorePool)
			defer putSearchEnvelope(env, &searchMetricNameWithScorePool, req)
			streamSearchNDJSON(w, rs, req, env, func(r storage.SearchResult) searchMetricNameRecordWithScore {
				rec := searchMetricNameRecordWithScore{Name: r.Value, Score: r.Score}
				if md := r.Metadata; md != nil {
					rec.Type = string(md.Type)
					rec.Help = md.Help
					rec.Unit = md.Unit
				}
				return rec
			})
			return
		}
		env := getSearchEnvelope[searchMetricNameRecord](req, &searchMetricNamePool)
		defer putSearchEnvelope(env, &searchMetricNamePool, req)
		streamSearchNDJSON(w, rs, req, env, newSearchMetricNameRecord)
	})
}

func newSearchMetricNameRecord(r storage.SearchResult) searchMetricNameRecord {
	rec := searchMetricNameRecord{Name: r.Value}
	if md := r.Metadata; md != nil {
		rec.Type = string(md.Type)
		rec.Help = md.Help
		rec.Unit = md.Unit
	}
	return rec
}

// SearchMetadataHandler returns the handler for GET/POST /api/v1/search/metadata. Prometheus has no such endpoint.
// It returns the metric names whose name and HELP text, searched together, match the search, with their metadata.
// Only ingesters hold metric metadata, so it queries the distributor and not the queryable.
func SearchMetadataHandler(distributor Distributor, querierCfg Config, limits *validation.Overrides, logger log.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !querierCfg.ExperimentalSearchAPIEnabled {
			writeSearchFeatureDisabled(w)
			return
		}
		req, err := parseSearchMetadataRequest(r)
		if err != nil {
			writeSearchBadRequest(w, err)
			return
		}
		ctx := r.Context()
		// Tenant federation would need a merge that keeps the metadata of each tenant apart.
		tenantID, err := tenant.TenantID(ctx)
		if err != nil {
			if errors.Is(err, user.ErrTooManyOrgIDs) {
				err = fmt.Errorf("metadata search does not support more than one tenant: %w", err)
			}
			writeSearchBadRequest(w, err)
			return
		}

		// The results are metric names, so the label values limit applies, as for search/metric_names.
		hints, clampWarn := clampSearchHintsLimit(spanlogger.FromContext(ctx, logger), req.hints, limits.MaxLabelValuesLimit(tenantID), validation.MaxLabelValuesLimitFlag)
		rs := distributor.SearchMetricsMetadata(ctx, req.params, hints)
		if len(clampWarn) > 0 {
			rs = storage.MergeSearchResultSets([]storage.SearchResultSet{rs, storage.NewSearchResultSetFromSlice(nil, clampWarn)}, hints)
		}
		fetch := func(ctx context.Context, names []string) (map[string]metadata.Metadata, error) {
			return fetchMetricMetadataFromDistributor(ctx, distributor, names)
		}
		// See SearchMetricNamesHandler for why the fetch batch size has a floor.
		enriching := newMetadataEnrichingSearchResultSet(ctx, rs, fetch, max(req.batchSize, searchDefaultBatchSize), req.limit, logger)
		// The metadata is the result, so a failed fetch fails the request.
		enriching.requireMetadata = true
		rs = enriching
		defer rs.Close()

		env := getSearchEnvelope[searchMetricNameRecord](req, &searchMetricNamePool)
		defer putSearchEnvelope(env, &searchMetricNamePool, req)
		streamSearchNDJSON(w, rs, req, env, newSearchMetricNameRecord)
	})
}

// searcherClientError marks an error from searcherForRequest as a
// client-side failure (e.g. missing or invalid tenant on the request
// context). Handlers map it to HTTP 400; everything else from
// searcherForRequest is a server-side failure and maps to HTTP 500/503/499
// via writePreFlushSearchError.
type searcherClientError struct{ err error }

func (e *searcherClientError) Error() string { return e.err.Error() }
func (e *searcherClientError) Unwrap() error { return e.err }

// searcherForRequest opens a querier for the time range and type-asserts it
// to mimirSearcher. The caller is responsible for calling querier.Close().
// Uses tenant.TenantIDs (plural) rather than TenantID so multi-tenant
// requests routed through tenantfederation.NewQueryable are not rejected
// here — the federation layer resolves per-tenant IDs internally.
//
// Tenant-resolution failures are wrapped in *searcherClientError so callers
// can route them to HTTP 400; other failures (Querier open, type-assertion)
// are server-side and returned bare.
func searcherForRequest(ctx context.Context, queryable storage.Queryable, startMs, endMs int64) (mimirSearcher, storage.Querier, error) {
	if _, err := tenant.TenantIDs(ctx); err != nil {
		return nil, nil, &searcherClientError{err: err}
	}
	q, err := queryable.Querier(startMs, endMs)
	if err != nil {
		return nil, nil, fmt.Errorf("open querier: %w", err)
	}
	s, ok := q.(mimirSearcher)
	if !ok {
		_ = q.Close()
		return nil, nil, fmt.Errorf("queryable does not support search (type %T)", q)
	}
	return s, q, nil
}

// writeSearcherForRequestError classifies err from searcherForRequest and
// routes it to the bad-request envelope (client error) or the pre-flush
// server-error envelope.
func writeSearcherForRequestError(w http.ResponseWriter, err error) {
	var ce *searcherClientError
	if errors.As(err, &ce) {
		writeSearchBadRequest(w, err)
		return
	}
	writePreFlushSearchError(w, err)
}

// getSearchEnvelope returns the per-batch envelope for the request. Uses
// the pool only when the batch size matches the pool's pre-allocated
// capacity; otherwise allocates a fresh envelope so an outsized user
// batch size does not grow the pool's backing slices indefinitely.
func getSearchEnvelope[T any](req *searchRequest, pool *sync.Pool) *searchBatchEnvelope[T] {
	if req.batchSize == searchDefaultBatchSize {
		return pool.Get().(*searchBatchEnvelope[T])
	}
	return &searchBatchEnvelope[T]{Results: make([]T, 0, req.batchSize)}
}

// putSearchEnvelope returns env to pool when the batch size matches the
// default; for non-default sizes the envelope is dropped on the floor
// (matches getSearchEnvelope's allocation rule).
func putSearchEnvelope[T any](env *searchBatchEnvelope[T], pool *sync.Pool, req *searchRequest) {
	if req.batchSize != searchDefaultBatchSize {
		return
	}
	env.Results = env.Results[:0]
	pool.Put(env)
}

// streamSearchNDJSON drains rs and writes NDJSON to w. One JSON object per
// line; results batched per req.batchSize; flusher.Flush() called after each
// batch line. NDJSON Content-Type is set lazily on the first batch flush so
// pre-flush errors can fall back to the standard application/json envelope
// per Prometheus PR #18573 (web/api/v1/search.go: respondPreStreamSearchError
// vs writeStreamSearchError). Once any batch has been flushed, headers are
// on the wire and a later iterator error rides on a status="error" NDJSON
// trailer instead of an HTTP error code.
//
// build maps each storage.SearchResult to the endpoint-specific record
// shape (label-names, label-values, metric-names). Score handling and
// any per-record enrichment (e.g. metadata Type/Help/Unit for
// metric-names) live in the per-endpoint builder so the wire-shape
// contract is enforced at the call site.
//
// env is the pre-built per-batch envelope. The caller pools it (or
// fresh-allocates it for non-default batch sizes) and is responsible for
// returning it to the pool on exit; this function only resets
// env.Results back to length zero between flushes.
func streamSearchNDJSON[T any](w http.ResponseWriter, rs storage.SearchResultSet, req *searchRequest, env *searchBatchEnvelope[T], build func(storage.SearchResult) T) {
	flusher, _ := w.(http.Flusher)
	enc := json.NewEncoder(w)
	// Don't HTML-escape — search values may legitimately contain <, >, & and
	// we're not emitting into an HTML context.
	enc.SetEscapeHTML(false)

	env.Results = env.Results[:0]

	flushedAny := false
	// emitted counts the records written to the wire. probeHit records that
	// the iterator produced the (req.limit+1)-th has_more probe record.
	emitted := 0
	probeHit := false
	// lastValue and lastScore are the last emitted record, where next_cursor
	// resumes.
	lastValue, lastScore := "", 0.0
	flushBatch := func() error {
		if len(env.Results) == 0 {
			return nil
		}
		if !flushedAny {
			w.Header().Set("Content-Type", searchAPIContentType)
			w.Header().Set(worker.ResponseStreamingEnabledHeader, "true")
		}
		if err := enc.Encode(env); err != nil {
			return err
		}
		if flusher != nil {
			flusher.Flush()
		}
		env.Results = env.Results[:0]
		flushedAny = true
		return nil
	}

	for rs.Next() {
		// req.hints.Limit is 0 or larger than req.limit, to probe for has_more.
		// When the iterator returns the (req.limit+1)-th record we now know
		// data extends past req.limit — record the signal and drop
		// the probe record so we never emit more than req.limit to the
		// wire.
		if req.limit > 0 && emitted == req.limit {
			probeHit = true
			break
		}
		emitted++
		res := rs.At()
		lastValue, lastScore = res.Value, res.Score
		env.Results = append(env.Results, build(res))
		if len(env.Results) >= req.batchSize {
			if err := flushBatch(); err != nil {
				return
			}
		}
	}
	// Flush any tail.
	if err := flushBatch(); err != nil {
		return
	}

	// Iterator-level error. If anything was flushed, surface as an NDJSON
	// error trailer — HTTP 200 headers are already on the wire. Otherwise
	// fall through to writePreFlushSearchError, which writes a standard
	// application/json envelope with a classified status code, mirroring
	// Prometheus' respondPreStreamSearchError.
	if err := rs.Err(); err != nil {
		if flushedAny {
			errEnv := searchErrorEnvelope{
				Status:    "error",
				ErrorType: searchErrorType(err),
				Error:     err.Error(),
			}
			if req.rangeWarning != nil {
				errEnv.Warnings = append(errEnv.Warnings, req.rangeWarning.Error())
			}
			if req.unknownParamsWarning != nil {
				errEnv.Warnings = append(errEnv.Warnings, req.unknownParamsWarning.Error())
			}
			if req.limitWarning != nil {
				errEnv.Warnings = append(errEnv.Warnings, req.limitWarning.Error())
			}
			_ = enc.Encode(errEnv)
			if flusher != nil {
				flusher.Flush()
			}
			return
		}
		writePreFlushSearchError(w, err)
		return
	}

	// If no batches were flushed (e.g. the result set is empty), ensure the
	// NDJSON content type and the internal streaming header are still set
	// before writing the trailer so clients see the expected Content-Type.
	if !flushedAny {
		w.Header().Set("Content-Type", searchAPIContentType)
		w.Header().Set(worker.ResponseStreamingEnabledHeader, "true")
	}
	trailer := searchTrailerEnvelope{Status: "success", Returned: emitted}
	if req.rangeWarning != nil {
		trailer.Warnings = append(trailer.Warnings, req.rangeWarning.Error())
	}
	if req.unknownParamsWarning != nil {
		trailer.Warnings = append(trailer.Warnings, req.unknownParamsWarning.Error())
	}
	// clampEnforcedMin tracks the smallest post-clamp cap observed across
	// per-source warnings. -1 means "no clamp fired".
	clampEnforcedMin := -1
	for _, warn := range rs.Warnings() {
		trailer.Warnings = append(trailer.Warnings, warn.Error())
		if enforced, ok := searchClampEnforced(warn); ok {
			if clampEnforcedMin < 0 || enforced < clampEnforcedMin {
				clampEnforcedMin = enforced
			}
		}
	}
	// A source that reported the same cap already explains it. The handler
	// warning does not set has_more: the probe record already does.
	if req.limitWarning != nil && clampEnforcedMin != req.limit {
		trailer.Warnings = append(trailer.Warnings, req.limitWarning.Error())
	}
	// has_more uses two signals OR'd together:
	//   1. probeHit. We asked the iterator for more than req.limit records
	//      as a probe; if it produced an extra one we know the data extends
	//      past req.limit. This avoids the false positive that
	//      "emitted >= limit" would have when the data exactly fills
	//      req.limit.
	//   2. A per-source clamp warning (*MaxLimitError on the search
	//      label-{names,values} flags) AND the iterator actually
	//      saturated the post-clamp cap. The clamp warning fires when the
	//      effective limit was cut (e.g. limit=0 raised to the tenant
	//      ceiling), but iteration may still finish below the cap with
	//      no truncation. Requiring emitted >= enforced avoids the false
	//      positive that "clamp fired" alone would have for limit=0
	//      requests against tenants with a positive ceiling.
	trailer.HasMore = probeHit || (clampEnforcedMin >= 0 && emitted >= clampEnforcedMin)
	if trailer.HasMore && req.cursor != nil {
		next, err := encodeSearchCursor(*req.cursor, lastValue, lastScore)
		if err != nil {
			trailer.Warnings = append(trailer.Warnings, err.Error())
		} else {
			trailer.NextCursor = next
		}
	}
	_ = enc.Encode(trailer)
	if flusher != nil {
		flusher.Flush()
	}
}

// searchClampEnforced reports whether warn is a per-source label-names /
// label-values clamp warning and, if so, returns the post-clamp cap
// (MaxLimitError.Enforced). Any other LimitError (e.g. series-query
// length) is ignored here — only clamps on the search result count
// participate in has_more.
func searchClampEnforced(warn error) (int, bool) {
	var mle *MaxLimitError
	if !errors.As(warn, &mle) {
		return 0, false
	}
	if mle.Flag != validation.MaxLabelNamesLimitFlag && mle.Flag != validation.MaxLabelValuesLimitFlag {
		return 0, false
	}
	return mle.Enforced, true
}

// statusClientClosedConnection mirrors Prometheus' 499 used for
// client-cancelled requests (web/api/v1/api.go).
const statusClientClosedConnection = 499

// searchErrorType classifies err into the Prometheus-style errorType
// string that rides on the JSON envelope. Mimir doesn't carry the full
// Prometheus apiError taxonomy; we map the cases that drive distinct
// HTTP status codes and bucket everything else as "internal".
func searchErrorType(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	default:
		return "internal"
	}
}

// searchErrorStatus picks the HTTP status code for a pre-flush search
// error. Mirrors Prometheus' getDefaultErrorCode mapping for the error
// types we currently emit: canceled → 499, timeout → 503, otherwise
// 500.
func searchErrorStatus(err error) int {
	switch {
	case errors.Is(err, context.Canceled):
		return statusClientClosedConnection
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

// writePreFlushSearchError writes the standard JSON error envelope when
// an iterator fails before any NDJSON batch has been flushed. Mirrors
// Prometheus PR #18573's respondPreStreamSearchError: Content-Type is
// application/json (not the streaming NDJSON type), the status code is
// classified, and the body is the same searchErrorEnvelope shape used
// for post-flush errors.
func writePreFlushSearchError(w http.ResponseWriter, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(searchErrorStatus(err))
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(searchErrorEnvelope{
		Status:    "error",
		ErrorType: searchErrorType(err),
		Error:     err.Error(),
	})
}

// writeSearchFeatureDisabled emits the 404 + feature_not_enabled body per
// Prometheus PR #18573.
func writeSearchFeatureDisabled(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusNotFound)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(searchErrorEnvelope{
		Status:    "error",
		ErrorType: "feature_not_enabled",
		Error:     "the experimental search API is not enabled",
	})
}

// writeSearchBadRequest emits a JSON 400 with the parser error.
func writeSearchBadRequest(w http.ResponseWriter, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(searchErrorEnvelope{
		Status:    "error",
		ErrorType: "bad_data",
		Error:     err.Error(),
	})
}
