// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"testing"

	"github.com/grafana/dskit/grpcutil"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/streaminglabelvalues"
	util_test "github.com/grafana/mimir/pkg/util/test"
)

type mockSearchLabelNamesStream struct {
	client.Ingester_SearchLabelNamesServer
	ctx  context.Context
	sent []*client.SearchResultBatch
}

func (m *mockSearchLabelNamesStream) Send(b *client.SearchResultBatch) error {
	m.sent = append(m.sent, b)
	return nil
}
func (m *mockSearchLabelNamesStream) Context() context.Context { return m.ctx }

func TestIngesterSearchLabelNames(t *testing.T) {
	series := []util_test.Series{
		{Labels: labels.FromStrings(model.MetricNameLabel, "metric_a", "status", "200"), Samples: []util_test.Sample{{TS: 100000, Val: 1}}},
		{Labels: labels.FromStrings(model.MetricNameLabel, "metric_b", "env", "prod"), Samples: []util_test.Sample{{TS: 110000, Val: 1}}},
	}
	registry := prometheus.NewRegistry()
	i := requireActiveIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), registry)
	ctx := user.InjectOrgID(context.Background(), "test")
	require.NoError(t, pushSeriesToIngester(ctx, t, i, series))

	tests := []struct {
		name        string
		filterTerms []string
		caseInsens  bool
		ordering    client.SearchOrdering
		limit       int64
		resumeAfter string
		wantValues  []string
	}{
		{name: "no filter returns all", wantValues: []string{"__name__", "env", "status"}},
		{name: "substring 'env' case-sensitive", filterTerms: []string{"env"}, wantValues: []string{"env"}},
		{name: "case-insensitive 'ENV' matches", filterTerms: []string{"ENV"}, caseInsens: true, wantValues: []string{"env"}},
		{name: "limit 1", limit: 1, wantValues: []string{"__name__"}},
		{name: "value desc", ordering: client.ORDER_BY_VALUE_DESC, wantValues: []string{"status", "env", "__name__"}},
		{name: "resume after", resumeAfter: "env", wantValues: []string{"status"}},
		{name: "resume after value desc applies before the limit", ordering: client.ORDER_BY_VALUE_DESC, resumeAfter: "status", limit: 1, wantValues: []string{"env"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := &client.SearchLabelNamesRequest{
				StartTimestampMs: 0,
				EndTimestampMs:   200_000,
				Filter:           &client.SearchFilter{Terms: tc.filterTerms, CaseInsensitive: tc.caseInsens, ResumeAfter: tc.resumeAfter},
				Ordering:         tc.ordering,
				Limit:            tc.limit,
			}
			s := &mockSearchLabelNamesStream{ctx: ctx}
			require.NoError(t, i.SearchLabelNames(req, s))

			var got []string
			for _, b := range s.sent {
				// Every batch says whether the server applied the cursor, so a
				// caller can tell it from a server that predates cursors.
				assert.Equal(t, tc.resumeAfter != "", b.CursorApplied)
				for _, r := range b.Results {
					got = append(got, r.Value)
				}
			}
			assert.Equal(t, tc.wantValues, got)
		})
	}
}

type mockSearchLabelValuesStream struct {
	client.Ingester_SearchLabelValuesServer
	ctx  context.Context
	sent []*client.SearchResultBatch
}

func (m *mockSearchLabelValuesStream) Send(b *client.SearchResultBatch) error {
	m.sent = append(m.sent, b)
	return nil
}
func (m *mockSearchLabelValuesStream) Context() context.Context { return m.ctx }

func TestIngesterSearchLabelValues(t *testing.T) {
	series := []util_test.Series{
		{Labels: labels.FromStrings(model.MetricNameLabel, "metric", "status", "200"), Samples: []util_test.Sample{{TS: 100000, Val: 1}}},
		{Labels: labels.FromStrings(model.MetricNameLabel, "metric", "status", "300"), Samples: []util_test.Sample{{TS: 110000, Val: 1}}},
		{Labels: labels.FromStrings(model.MetricNameLabel, "metric", "status", "500"), Samples: []util_test.Sample{{TS: 120000, Val: 1}}},
	}
	registry := prometheus.NewRegistry()
	i := requireActiveIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), registry)
	ctx := user.InjectOrgID(context.Background(), "test")
	require.NoError(t, pushSeriesToIngester(ctx, t, i, series))

	tests := []struct {
		name          string
		labelName     string
		filterTerms   []string
		caseInsens    bool
		fuzzAlg       client.SearchFilter_FuzzAlg
		fuzzThreshold int32
		ordering      client.SearchOrdering
		limit         int64
		resumeAfter   string
		scoreAfter    float64
		want          []string
	}{
		{name: "all status values", labelName: "status", want: []string{"200", "300", "500"}},
		{name: "substring '0'", labelName: "status", filterTerms: []string{"0"}, want: []string{"200", "300", "500"}},
		{name: "substring '20'", labelName: "status", filterTerms: []string{"20"}, want: []string{"200"}},
		{name: "limit 2", labelName: "status", limit: 2, want: []string{"200", "300"}},
		{name: "value desc", labelName: "status", ordering: client.ORDER_BY_VALUE_DESC, want: []string{"500", "300", "200"}},
		{name: "missing label returns empty", labelName: "missing"},
		{name: "resume after skips values at or before the cursor", labelName: "status", resumeAfter: "200", want: []string{"300", "500"}},
		{name: "resume after applies before the limit", labelName: "status", resumeAfter: "200", limit: 1, want: []string{"300"}},
		{name: "resume after value desc", labelName: "status", ordering: client.ORDER_BY_VALUE_DESC, resumeAfter: "500", want: []string{"300", "200"}},
		{name: "resume after score desc", labelName: "status", ordering: client.ORDER_BY_SCORE_DESC, resumeAfter: "200", scoreAfter: 1, want: []string{"300", "500"}},
		{name: "resume after value desc applies before the limit", labelName: "status", ordering: client.ORDER_BY_VALUE_DESC, resumeAfter: "500", limit: 1, want: []string{"300"}},
		{name: "resume after score desc applies before the limit", labelName: "status", ordering: client.ORDER_BY_SCORE_DESC, resumeAfter: "200", scoreAfter: 1, limit: 1, want: []string{"300"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := &client.SearchLabelValuesRequest{
				StartTimestampMs: 0,
				EndTimestampMs:   200_000,
				Name:             tc.labelName,
				Filter: &client.SearchFilter{
					Terms:           tc.filterTerms,
					CaseInsensitive: tc.caseInsens,
					FuzzAlg:         tc.fuzzAlg,
					FuzzThreshold:   tc.fuzzThreshold,
					ResumeAfter:     tc.resumeAfter,
					ScoreAfter:      tc.scoreAfter,
				},
				Ordering: tc.ordering,
				Limit:    tc.limit,
			}
			s := &mockSearchLabelValuesStream{ctx: ctx}
			require.NoError(t, i.SearchLabelValues(req, s))

			var got []string
			for _, b := range s.sent {
				// Every batch says whether the server applied the cursor, so a
				// caller can tell it from a server that predates cursors.
				assert.Equal(t, tc.resumeAfter != "", b.CursorApplied)
				for _, r := range b.Results {
					got = append(got, r.Value)
				}
			}
			assert.Equal(t, tc.want, got)
		})
	}
}

// TestIngesterSearchLabelValuesWithFilterAndMatchers covers searches that
// have both a filter and a matcher for another label. Only these searches let
// TSDB drop the values that the filter rejects before it intersects postings.
func TestIngesterSearchLabelValuesWithFilterAndMatchers(t *testing.T) {
	series := []util_test.Series{
		{Labels: labels.FromStrings(model.MetricNameLabel, "metric_a", "status", "200"), Samples: []util_test.Sample{{TS: 100000, Val: 1}}},
		{Labels: labels.FromStrings(model.MetricNameLabel, "metric_a", "status", "201"), Samples: []util_test.Sample{{TS: 100000, Val: 1}}},
		{Labels: labels.FromStrings(model.MetricNameLabel, "metric_a", "status", "500"), Samples: []util_test.Sample{{TS: 100000, Val: 1}}},
		{Labels: labels.FromStrings(model.MetricNameLabel, "metric_b", "status", "202"), Samples: []util_test.Sample{{TS: 100000, Val: 1}}},
		{Labels: labels.FromStrings(model.MetricNameLabel, "metric_b", "status", "404"), Samples: []util_test.Sample{{TS: 100000, Val: 1}}},
	}
	i := requireActiveIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	ctx := user.InjectOrgID(t.Context(), "test")
	require.NoError(t, pushSeriesToIngester(ctx, t, i, series))

	metricA := &client.LabelMatcher{Type: client.EQUAL, Name: model.MetricNameLabel, Value: "metric_a"}
	tests := []struct {
		name        string
		filterTerms []string
		matchers    []*client.LabelMatcher
		ordering    client.SearchOrdering
		limit       int64
		resumeAfter string
		want        []string
	}{
		{name: "no filter", matchers: []*client.LabelMatcher{metricA}, want: []string{"200", "201", "500"}},
		{name: "filter and matcher each reject values", filterTerms: []string{"20"}, matchers: []*client.LabelMatcher{metricA}, want: []string{"200", "201"}},
		{name: "matcher selects other series", filterTerms: []string{"20"}, matchers: []*client.LabelMatcher{{Type: client.EQUAL, Name: model.MetricNameLabel, Value: "metric_b"}}, want: []string{"202"}},
		{name: "not-equal matcher", filterTerms: []string{"20"}, matchers: []*client.LabelMatcher{{Type: client.NOT_EQUAL, Name: model.MetricNameLabel, Value: "metric_a"}}, want: []string{"202"}},
		{name: "filter accepts only values of unmatched series", filterTerms: []string{"40"}, matchers: []*client.LabelMatcher{metricA}},
		{name: "filter rejects every value", filterTerms: []string{"9"}, matchers: []*client.LabelMatcher{metricA}},
		{name: "matcher for the searched label too", filterTerms: []string{"1"}, matchers: []*client.LabelMatcher{metricA, {Type: client.REGEX_MATCH, Name: "status", Value: "2.."}}, want: []string{"201"}},
		{name: "score desc", filterTerms: []string{"20"}, matchers: []*client.LabelMatcher{metricA}, ordering: client.ORDER_BY_SCORE_DESC, want: []string{"200", "201"}},
		{name: "value desc applies the filter before the limit", filterTerms: []string{"20"}, matchers: []*client.LabelMatcher{metricA}, ordering: client.ORDER_BY_VALUE_DESC, limit: 1, want: []string{"201"}},
		{name: "resume after", matchers: []*client.LabelMatcher{metricA}, resumeAfter: "200", want: []string{"201", "500"}},
	}

	runAll := func(t *testing.T) {
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				req := &client.SearchLabelValuesRequest{
					StartTimestampMs: 0,
					EndTimestampMs:   200_000,
					Name:             "status",
					Matchers:         tc.matchers,
					Filter:           &client.SearchFilter{Terms: tc.filterTerms, ResumeAfter: tc.resumeAfter},
					Ordering:         tc.ordering,
					Limit:            tc.limit,
				}
				s := &mockSearchLabelValuesStream{ctx: ctx}
				require.NoError(t, i.SearchLabelValues(req, s))

				var got []string
				for _, b := range s.sent {
					for _, r := range b.Results {
						got = append(got, r.Value)
					}
				}
				assert.Equal(t, tc.want, got)
			})
		}
	}

	// The head and a persistent block read label values through different
	// index readers.
	t.Run("head", runAll)

	i.compactBlocks(t.Context(), true, math.MaxInt64, nil)
	db := i.getTSDB("test")
	require.Equal(t, uint64(0), db.Head().NumSeries())
	require.Len(t, db.Blocks(), 1)

	t.Run("block", runAll)
}

// fakeSearchResultSet is a test SearchResultSet backed by an in-memory slice
// plus an optional terminal error and pre-populated annotations. Used to
// exercise streamSearchResults without spinning up a real TSDB.
type fakeSearchResultSet struct {
	results []storage.SearchResult
	idx     int
	err     error
	warns   annotations.Annotations
}

func (s *fakeSearchResultSet) Next() bool {
	if s.idx >= len(s.results) {
		return false
	}
	s.idx++
	return true
}
func (s *fakeSearchResultSet) At() storage.SearchResult          { return s.results[s.idx-1] }
func (s *fakeSearchResultSet) Warnings() annotations.Annotations { return s.warns }
func (s *fakeSearchResultSet) Err() error                        { return s.err }
func (s *fakeSearchResultSet) Close() error                      { return nil }

func TestStreamSearchResultsPropagatesWarnings(t *testing.T) {
	tests := []struct {
		name     string
		results  []storage.SearchResult
		warns    annotations.Annotations
		wantSent []*client.SearchResultBatch
	}{
		{
			name:    "results with warnings: warnings ride on the final batch",
			results: []storage.SearchResult{{Value: "a", Score: 1.0}, {Value: "b", Score: 0.5}},
			warns:   addAnnotation(nil, "limit reached"),
			wantSent: []*client.SearchResultBatch{
				{
					Results: []client.SearchResultBatch_Result{
						{Value: "a", Score: 1.0},
						{Value: "b", Score: 0.5},
					},
					Warnings: []string{"limit reached"},
				},
			},
		},
		{
			name:    "warnings only, no results: still sends a batch",
			results: nil,
			warns:   addAnnotation(nil, "no series matched"),
			wantSent: []*client.SearchResultBatch{
				{Results: []client.SearchResultBatch_Result{}, Warnings: []string{"no series matched"}},
			},
		},
		{
			name:     "no results, no warnings: sends nothing",
			results:  nil,
			warns:    nil,
			wantSent: nil,
		},
		{
			name:    "results, no warnings: warnings field stays nil",
			results: []storage.SearchResult{{Value: "x", Score: 1.0}},
			warns:   nil,
			wantSent: []*client.SearchResultBatch{
				{Results: []client.SearchResultBatch_Result{{Value: "x", Score: 1.0}}},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rs := &fakeSearchResultSet{results: tc.results, warns: tc.warns}
			var sent []*client.SearchResultBatch
			send := func(b *client.SearchResultBatch) error {
				sent = append(sent, b)
				return nil
			}
			require.NoError(t, streamSearchResults(context.Background(), rs, false, send))
			assert.Equal(t, tc.wantSent, sent)
		})
	}
}

func TestStreamSearchResultsPropagatesErrInsteadOfWarnings(t *testing.T) {
	// Use exactly searchBatchSize results so the producer flushes one full
	// batch mid-iteration before rs.Err() is observed. Without the error,
	// streamSearchResults would then emit a trailer batch carrying the
	// warnings (since len(batch.Warnings) > 0 alone triggers a send); with
	// the error, that trailer must be suppressed. So len(sent)==1 is the
	// direct observation of suppression, and the single sent batch — being
	// a mid-iteration flush — must not carry the warnings either.
	const total = searchBatchSize
	results := make([]storage.SearchResult, total)
	for i := 0; i < total; i++ {
		results[i] = storage.SearchResult{Value: fmt.Sprintf("v%04d", i), Score: 1.0}
	}
	want := errors.New("boom")
	rs := &fakeSearchResultSet{
		results: results,
		err:     want,
		warns:   addAnnotation(nil, "should not appear"),
	}
	var sent []*client.SearchResultBatch
	send := func(b *client.SearchResultBatch) error {
		// Defensive copy: the producer reuses the batch struct between sends.
		out := make([]client.SearchResultBatch_Result, len(b.Results))
		copy(out, b.Results)
		sent = append(sent, &client.SearchResultBatch{Results: out, Warnings: b.Warnings})
		return nil
	}
	require.ErrorIs(t, streamSearchResults(context.Background(), rs, false, send), want)
	require.Len(t, sent, 1, "trailer batch carrying warnings must be suppressed when rs.Err() is non-nil")
	assert.Len(t, sent[0].Results, searchBatchSize, "the mid-iteration flush carried the full batch")
	assert.Empty(t, sent[0].Warnings, "warnings must never ride on mid-iteration batches")
}

func addAnnotation(a annotations.Annotations, msg string) annotations.Annotations {
	return a.Add(errors.New(msg))
}

func TestStreamSearchResultsBatching(t *testing.T) {
	// 257 results forces a batch boundary at 256, producing exactly two batches:
	// a full one of 256 followed by a trailer of 1.
	const total = searchBatchSize + 1
	results := make([]storage.SearchResult, total)
	for i := 0; i < total; i++ {
		results[i] = storage.SearchResult{Value: fmt.Sprintf("v%04d", i), Score: 1.0}
	}
	rs := &fakeSearchResultSet{results: results}
	var sent []*client.SearchResultBatch
	send := func(b *client.SearchResultBatch) error {
		// Defensive copy: the producer reuses the batch struct between sends.
		results := make([]client.SearchResultBatch_Result, len(b.Results))
		copy(results, b.Results)
		sent = append(sent, &client.SearchResultBatch{Results: results, Warnings: b.Warnings})
		return nil
	}
	require.NoError(t, streamSearchResults(context.Background(), rs, false, send))
	require.Len(t, sent, 2, "257 results must split into 2 batches at the searchBatchSize=256 boundary")
	assert.Len(t, sent[0].Results, searchBatchSize, "first batch is full")
	assert.Len(t, sent[1].Results, 1, "second batch carries the remainder")
	// Order preserved end-to-end.
	assert.Equal(t, "v0000", sent[0].Results[0].Value)
	assert.Equal(t, fmt.Sprintf("v%04d", searchBatchSize-1), sent[0].Results[searchBatchSize-1].Value)
	assert.Equal(t, fmt.Sprintf("v%04d", searchBatchSize), sent[1].Results[0].Value)
}

// TestIngesterSearchLabelValuesRejectsInvalidFuzzThresholdAsInvalidArgument
// locks in the contract that wire-shape errors surface as
// codes.InvalidArgument rather than codes.Internal. Without this test,
// moving the validation back below the deferred mapReadErrorToErrorWithStatus
// would silently downgrade the error code and no other test would notice.
func TestIngesterSearchLabelValuesRejectsInvalidFuzzThresholdAsInvalidArgument(t *testing.T) {
	series := []util_test.Series{
		{Labels: labels.FromStrings(model.MetricNameLabel, "metric"), Samples: []util_test.Sample{{TS: 100000, Val: 1}}},
	}
	i := requireActiveIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	ctx := user.InjectOrgID(context.Background(), "test")
	require.NoError(t, pushSeriesToIngester(ctx, t, i, series))

	req := &client.SearchLabelValuesRequest{
		StartTimestampMs: 0,
		EndTimestampMs:   200_000,
		Name:             "status",
		Filter:           &client.SearchFilter{Terms: []string{"x"}, FuzzThreshold: 200},
	}
	s := &mockSearchLabelValuesStream{ctx: ctx}
	err := i.SearchLabelValues(req, s)
	require.Error(t, err)
	st, ok := grpcutil.ErrorToStatus(err)
	require.True(t, ok, "expected gRPC status error, got %T: %v", err, err)
	assert.Equal(t, codes.InvalidArgument, st.Code(), "wire-shape errors must surface as codes.InvalidArgument, not codes.Internal")
}

func TestIngesterSearchLabelValuesRejectsUnknownFuzzAlgAsInvalidArgument(t *testing.T) {
	series := []util_test.Series{
		{Labels: labels.FromStrings(model.MetricNameLabel, "metric"), Samples: []util_test.Sample{{TS: 100000, Val: 1}}},
	}
	i := requireActiveIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	ctx := user.InjectOrgID(t.Context(), "test")
	require.NoError(t, pushSeriesToIngester(ctx, t, i, series))

	req := &client.SearchLabelValuesRequest{
		StartTimestampMs: 0,
		EndTimestampMs:   200_000,
		Name:             "status",
		Filter:           &client.SearchFilter{Terms: []string{"x"}, FuzzAlg: client.SearchFilter_FuzzAlg(99)},
	}
	s := &mockSearchLabelValuesStream{ctx: ctx}
	err := i.SearchLabelValues(req, s)
	require.Error(t, err)
	st, ok := grpcutil.ErrorToStatus(err)
	require.True(t, ok, "expected gRPC status error, got %T: %v", err, err)
	assert.Equal(t, codes.InvalidArgument, st.Code())
	assert.Equal(t, "unknown fuzz algorithm 99", st.Message())
}

// TestIngesterSearchRejectsInvalidCursorAsInvalidArgument also covers a value
// ordering, because the server validates score_after for every ordering.
func TestIngesterSearchRejectsInvalidCursorAsInvalidArgument(t *testing.T) {
	i := requireActiveIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	ctx := user.InjectOrgID(t.Context(), "test")
	filter := &client.SearchFilter{ResumeAfter: "200", ScoreAfter: 1.5}

	for name, search := range map[string]func() error{
		"label names": func() error {
			req := &client.SearchLabelNamesRequest{Filter: filter, Ordering: client.ORDER_BY_VALUE_ASC}
			return i.SearchLabelNames(req, &mockSearchLabelNamesStream{ctx: ctx})
		},
		"label values": func() error {
			req := &client.SearchLabelValuesRequest{Name: "status", Filter: filter, Ordering: client.ORDER_BY_SCORE_DESC}
			return i.SearchLabelValues(req, &mockSearchLabelValuesStream{ctx: ctx})
		},
	} {
		t.Run(name, func(t *testing.T) {
			st, ok := grpcutil.ErrorToStatus(search())
			require.True(t, ok, "expected gRPC status error")
			assert.Equal(t, codes.InvalidArgument, st.Code())
			assert.Equal(t, "score after 1.5 out of [0,1]", st.Message())
		})
	}
}

type mockSearchMetricsMetadataStream struct {
	client.Ingester_SearchMetricsMetadataServer
	ctx  context.Context
	sent []*client.SearchResultBatch
}

func (m *mockSearchMetricsMetadataStream) Send(b *client.SearchResultBatch) error {
	m.sent = append(m.sent, b)
	return nil
}
func (m *mockSearchMetricsMetadataStream) Context() context.Context { return m.ctx }

func (m *mockSearchMetricsMetadataStream) values() []string {
	var values []string
	for _, b := range m.sent {
		for _, r := range b.Results {
			values = append(values, r.Value)
		}
	}
	return values
}

func pushMetadataToIngester(ctx context.Context, t testing.TB, i *Ingester, metadata []*mimirpb.MetricMetadata) {
	t.Helper()
	_, err := i.Push(ctx, mimirpb.ToWriteRequest(nil, nil, nil, metadata, mimirpb.API))
	require.NoError(t, err)
}

func TestIngesterSearchMetricsMetadata(t *testing.T) {
	i := requireActiveIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	ctx := user.InjectOrgID(t.Context(), "test")
	pushMetadataToIngester(ctx, t, i, []*mimirpb.MetricMetadata{
		{MetricFamilyName: "compression_ratio", Help: "Compression ratio of requests.", Type: mimirpb.HISTOGRAM},
		{MetricFamilyName: "discarded_series_ratio", Help: "Ratio of dropped series in the ingester.", Type: mimirpb.HISTOGRAM},
		{MetricFamilyName: "discarded_series_ratio", Help: "Deprecated: ratio of dropped series.", Type: mimirpb.HISTOGRAM},
		{MetricFamilyName: "sync_duration_seconds", Help: "Duration of the sync operations.", Type: mimirpb.HISTOGRAM},
	})

	tests := map[string]struct {
		filter   *client.SearchFilter
		ordering client.SearchOrdering
		limit    int64
		want     []string
	}{
		"term matches inside a word": {
			filter: &client.SearchFilter{Terms: []string{"ratio"}, CaseInsensitive: true},
			want:   []string{"compression_ratio", "discarded_series_ratio", "sync_duration_seconds"},
		},
		"case-sensitive term matches a HELP word in the same case": {
			filter: &client.SearchFilter{Terms: []string{"Deprecated"}},
			want:   []string{"discarded_series_ratio"},
		},
		"case-sensitive term does not match a HELP word in another case": {
			filter: &client.SearchFilter{Terms: []string{"deprecated"}},
		},
		"term matches the metric name": {
			filter: &client.SearchFilter{Terms: []string{"seconds"}},
			want:   []string{"sync_duration_seconds"},
		},
		"AND across name and HELP": {
			filter: &client.SearchFilter{Expression: "compression AND requests", CaseInsensitive: true},
			want:   []string{"compression_ratio"},
		},
		"NOT rejects a metric when any of its HELP texts holds the term": {
			filter: &client.SearchFilter{Expression: "ratio AND NOT deprecated", CaseInsensitive: true},
			want:   []string{"compression_ratio", "sync_duration_seconds"},
		},
		"descending with limit": {
			filter:   &client.SearchFilter{Terms: []string{"of"}},
			ordering: client.ORDER_BY_VALUE_DESC,
			limit:    2,
			want:     []string{"sync_duration_seconds", "discarded_series_ratio"},
		},
		"no match": {
			filter: &client.SearchFilter{Terms: []string{"absent"}},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tc.filter.FuzzAlg = client.FUZZ_ALG_SUBSTRING
			s := &mockSearchMetricsMetadataStream{ctx: ctx}
			require.NoError(t, i.SearchMetricsMetadata(&client.SearchMetricsMetadataRequest{Filter: tc.filter, Ordering: tc.ordering, Limit: tc.limit}, s))
			assert.Equal(t, tc.want, s.values())
			for _, b := range s.sent {
				assert.False(t, b.CursorApplied)
			}
		})
	}
}

func TestIngesterSearchMetricsMetadataCursorPagination(t *testing.T) {
	i := requireActiveIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	ctx := user.InjectOrgID(t.Context(), "test")
	pushMetadataToIngester(ctx, t, i, []*mimirpb.MetricMetadata{
		{MetricFamilyName: "metric_a", Help: "alpha help", Type: mimirpb.COUNTER},
		{MetricFamilyName: "metric_b", Help: "beta help", Type: mimirpb.COUNTER},
		{MetricFamilyName: "metric_c", Help: "gamma", Type: mimirpb.COUNTER},
		{MetricFamilyName: "metric_d", Help: "delta help", Type: mimirpb.COUNTER},
	})

	for ordering, want := range map[client.SearchOrdering][]string{
		client.ORDER_BY_VALUE_ASC:  {"metric_a", "metric_b", "metric_d"},
		client.ORDER_BY_VALUE_DESC: {"metric_d", "metric_b", "metric_a"},
	} {
		t.Run(ordering.String(), func(t *testing.T) {
			var got []string
			resumeAfter := ""
			for {
				req := &client.SearchMetricsMetadataRequest{
					Filter:   &client.SearchFilter{Terms: []string{"help"}, FuzzAlg: client.FUZZ_ALG_SUBSTRING, ResumeAfter: resumeAfter},
					Ordering: ordering,
					Limit:    1,
				}
				s := &mockSearchMetricsMetadataStream{ctx: ctx}
				require.NoError(t, i.SearchMetricsMetadata(req, s))
				page := s.values()
				if len(page) == 0 {
					break
				}
				require.Len(t, page, 1)
				for _, b := range s.sent {
					assert.Equal(t, resumeAfter != "", b.CursorApplied)
				}
				got = append(got, page...)
				resumeAfter = page[0]
			}
			assert.Equal(t, want, got)
		})
	}
}

func TestIngesterSearchMetricsMetadataRejectsInvalidRequestsAsInvalidArgument(t *testing.T) {
	i := requireActiveIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	ctx := user.InjectOrgID(t.Context(), "test")
	pushMetadataToIngester(ctx, t, i, []*mimirpb.MetricMetadata{
		{MetricFamilyName: "cpu_seconds_total", Help: "Total CPU time", Type: mimirpb.COUNTER},
	})
	const noTerms = "metric metadata search requires search terms or an expression"

	tests := map[string]struct {
		req     *client.SearchMetricsMetadataRequest
		wantMsg string
	}{
		"score ordering": {
			req:     &client.SearchMetricsMetadataRequest{Filter: &client.SearchFilter{Terms: []string{"cpu"}, FuzzAlg: client.FUZZ_ALG_SUBSTRING}, Ordering: client.ORDER_BY_SCORE_DESC},
			wantMsg: "ORDER_BY_SCORE_DESC is not supported by metric metadata search, because every match scores 1.0",
		},
		"unknown ordering": {
			req:     &client.SearchMetricsMetadataRequest{Filter: &client.SearchFilter{Terms: []string{"cpu"}, FuzzAlg: client.FUZZ_ALG_SUBSTRING}, Ordering: client.SearchOrdering(99)},
			wantMsg: "unknown search ordering 99",
		},
		"other fuzz algorithm": {
			req:     &client.SearchMetricsMetadataRequest{Filter: &client.SearchFilter{Terms: []string{"cpu"}, FuzzAlg: client.FUZZ_ALG_JARO_WINKLER}},
			wantMsg: "metric metadata search requires fuzz algorithm FUZZ_ALG_SUBSTRING, got FUZZ_ALG_JARO_WINKLER",
		},
		"unknown fuzz algorithm": {
			req:     &client.SearchMetricsMetadataRequest{Filter: &client.SearchFilter{Terms: []string{"cpu"}, FuzzAlg: client.SearchFilter_FuzzAlg(99)}},
			wantMsg: "metric metadata search requires fuzz algorithm FUZZ_ALG_SUBSTRING, got 99",
		},
		"nil filter": {
			req:     &client.SearchMetricsMetadataRequest{},
			wantMsg: "metric metadata search requires fuzz algorithm FUZZ_ALG_SUBSTRING, got FUZZ_ALG_SUBSEQUENCE",
		},
		"no terms": {
			req:     &client.SearchMetricsMetadataRequest{Filter: &client.SearchFilter{FuzzAlg: client.FUZZ_ALG_SUBSTRING}},
			wantMsg: noTerms,
		},
		"cursor only": {
			req:     &client.SearchMetricsMetadataRequest{Filter: &client.SearchFilter{FuzzAlg: client.FUZZ_ALG_SUBSTRING, ResumeAfter: "a"}},
			wantMsg: noTerms,
		},
		"terms and expression": {
			req:     &client.SearchMetricsMetadataRequest{Filter: &client.SearchFilter{Terms: []string{"cpu"}, Expression: "cpu", FuzzAlg: client.FUZZ_ALG_SUBSTRING}},
			wantMsg: "invalid search parameters: " + streaminglabelvalues.ErrTermsAndExpression.Error(),
		},
		"term with a newline": {
			req:     &client.SearchMetricsMetadataRequest{Filter: &client.SearchFilter{Expression: "cpu AND NOT \"a\nb\"", FuzzAlg: client.FUZZ_ALG_SUBSTRING}},
			wantMsg: "a metric metadata search term must not contain a newline",
		},
		"negative limit": {
			req:     &client.SearchMetricsMetadataRequest{Filter: &client.SearchFilter{Terms: []string{"cpu"}, FuzzAlg: client.FUZZ_ALG_SUBSTRING}, Limit: -1},
			wantMsg: "limit must be >= 0, got -1",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			s := &mockSearchMetricsMetadataStream{ctx: ctx}
			st, ok := grpcutil.ErrorToStatus(i.SearchMetricsMetadata(tc.req, s))
			require.True(t, ok, "expected gRPC status error")
			assert.Equal(t, codes.InvalidArgument, st.Code())
			assert.Equal(t, tc.wantMsg, st.Message())
			assert.Empty(t, s.sent)
		})
	}
}

func TestIngesterSearchMetricsMetadataWithoutMetadataReturnsEmptyStream(t *testing.T) {
	series := []util_test.Series{
		{Labels: labels.FromStrings(model.MetricNameLabel, "metric_a"), Samples: []util_test.Sample{{TS: 100000, Val: 1}}},
	}
	i := requireActiveIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	ctx := user.InjectOrgID(t.Context(), "test")
	require.NoError(t, pushSeriesToIngester(ctx, t, i, series))

	req := &client.SearchMetricsMetadataRequest{Filter: &client.SearchFilter{Terms: []string{"metric"}, FuzzAlg: client.FUZZ_ALG_SUBSTRING}}
	s := &mockSearchMetricsMetadataStream{ctx: ctx}
	require.NoError(t, i.SearchMetricsMetadata(req, s))
	assert.Empty(t, s.sent)
}

func TestProtoToParamsFuzzAlg(t *testing.T) {
	tests := []struct {
		wire client.SearchFilter_FuzzAlg
		want streaminglabelvalues.FuzzAlg
	}{
		{wire: client.FUZZ_ALG_SUBSEQUENCE, want: streaminglabelvalues.FuzzAlgSubsequence},
		{wire: client.FUZZ_ALG_JARO_WINKLER, want: streaminglabelvalues.FuzzAlgJaroWinkler},
		{wire: client.FUZZ_ALG_SUBSTRING_LEFT, want: streaminglabelvalues.FuzzAlgSubstringLeft},
		{wire: client.FUZZ_ALG_SUBSTRING, want: streaminglabelvalues.FuzzAlgSubstring},
	}
	require.Len(t, tests, len(client.SearchFilter_FuzzAlg_name), "every wire FuzzAlg value must have a case")
	for _, tc := range tests {
		t.Run(tc.wire.String(), func(t *testing.T) {
			params, err := protoToParams(&client.SearchFilter{Terms: []string{"foo"}, FuzzAlg: tc.wire})
			require.NoError(t, err)
			assert.Equal(t, tc.want, params.FuzzAlg)
		})
	}

	t.Run("unknown value is rejected", func(t *testing.T) {
		_, err := protoToParams(&client.SearchFilter{Terms: []string{"foo"}, FuzzAlg: client.SearchFilter_FuzzAlg(99)})
		require.EqualError(t, err, "unknown fuzz algorithm 99")
	})
}

func TestProtoToParamsExpression(t *testing.T) {
	t.Run("expression is decoded", func(t *testing.T) {
		params, err := protoToParams(&client.SearchFilter{
			Expression:      "kube AND NOT test",
			CaseInsensitive: true,
			FuzzAlg:         client.FUZZ_ALG_SUBSTRING,
			FuzzThreshold:   10,
		})
		require.NoError(t, err)
		require.NotNil(t, params)
		assert.Empty(t, params.Terms)
		assert.False(t, params.CaseSensitive)
		assert.Equal(t, streaminglabelvalues.FuzzAlgSubstring, params.FuzzAlg)
		assert.Equal(t, 10, params.FuzzThreshold)

		filter, err := streaminglabelvalues.BuildFilter(params)
		require.NoError(t, err)
		accepted, _ := filter.Accept("KUBE-prod")
		assert.True(t, accepted)
		accepted, _ = filter.Accept("kube-test")
		assert.False(t, accepted)
	})

	t.Run("terms and expression together are rejected", func(t *testing.T) {
		params, err := protoToParams(&client.SearchFilter{Terms: []string{"foo"}, Expression: "bar"})
		require.ErrorIs(t, err, streaminglabelvalues.ErrTermsAndExpression)
		require.EqualError(t, err, "invalid search parameters: search terms and search expression are mutually exclusive")
		assert.Nil(t, params)
	})

	t.Run("expression with an unknown fuzz algorithm is rejected", func(t *testing.T) {
		_, err := protoToParams(&client.SearchFilter{Expression: "foo", FuzzAlg: client.SearchFilter_FuzzAlg(99)})
		require.EqualError(t, err, "unknown fuzz algorithm 99")
	})

	t.Run("expression keeps the cursor", func(t *testing.T) {
		params, err := protoToParams(&client.SearchFilter{Expression: "foo AND bar", ResumeAfter: "foo_bar", ScoreAfter: 0.5})
		require.NoError(t, err)
		assert.Equal(t, "foo_bar", params.ResumeAfter)
		assert.Equal(t, 0.5, params.ScoreAfter)
	})

	t.Run("expression with an invalid cursor is rejected", func(t *testing.T) {
		_, err := protoToParams(&client.SearchFilter{Expression: "foo", ScoreAfter: 0.5})
		require.EqualError(t, err, "score after 0.5 requires resume after")
	})
}

// TestStreamSearchResults covers streamSearchResults' batching and warnings
// behaviour.
func TestStreamSearchResults(t *testing.T) {
	t.Run("splits into fixed-size wire batches", func(t *testing.T) {
		const total = searchBatchSize + 1
		results := make([]storage.SearchResult, total)
		for i := 0; i < total; i++ {
			results[i] = storage.SearchResult{Value: fmt.Sprintf("metric_%04d", i), Score: 1.0}
		}
		rs := &fakeSearchResultSet{results: results}
		var sent []*client.SearchResultBatch
		send := func(b *client.SearchResultBatch) error {
			out := make([]client.SearchResultBatch_Result, len(b.Results))
			copy(out, b.Results)
			sent = append(sent, &client.SearchResultBatch{Results: out, Warnings: b.Warnings})
			return nil
		}
		require.NoError(t, streamSearchResults(context.Background(), rs, false, send))
		require.Len(t, sent, 2)
		require.Len(t, sent[0].Results, searchBatchSize)
		require.Len(t, sent[1].Results, 1)
	})

	t.Run("warnings-only batch is sent", func(t *testing.T) {
		rs := &fakeSearchResultSet{warns: addAnnotation(nil, "all clamped")}
		var sent []*client.SearchResultBatch
		send := func(b *client.SearchResultBatch) error {
			sent = append(sent, &client.SearchResultBatch{Results: append([]client.SearchResultBatch_Result(nil), b.Results...), Warnings: b.Warnings})
			return nil
		}
		require.NoError(t, streamSearchResults(context.Background(), rs, false, send))
		require.Len(t, sent, 1)
		assert.Empty(t, sent[0].Results)
		assert.Equal(t, []string{"all clamped"}, sent[0].Warnings)
	})
}

func TestStreamSearchResultsHonoursCtxCancellation(t *testing.T) {
	// Drive the loop with results, cancel ctx between iterations, and assert
	// streamSearchResults returns the cancellation error before draining the
	// rest of the iterator.
	results := make([]storage.SearchResult, 10)
	for i := range results {
		results[i] = storage.SearchResult{Value: fmt.Sprintf("v%d", i), Score: 1.0}
	}
	ctx, cancel := context.WithCancel(context.Background())
	rs := &fakeSearchResultSet{results: results}
	send := func(_ *client.SearchResultBatch) error { return nil }
	cancel()
	err := streamSearchResults(ctx, rs, false, send)
	require.ErrorIs(t, err, context.Canceled)
}

func TestBuildSearchHintsLimitGuard(t *testing.T) {
	tests := []struct {
		name    string
		limit   int64
		wantErr bool
		want    int
	}{
		{name: "zero is no-limit", limit: 0, want: 0},
		{name: "positive passes through", limit: 1000, want: 1000},
		{name: "negative is rejected", limit: -1, wantErr: true},
		{name: "min int64 is rejected", limit: math.MinInt64, wantErr: true},
		{name: "max int64 clamps to math.MaxInt", limit: math.MaxInt64, want: math.MaxInt},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			hints, _, err := buildSearchHints(nil, client.ORDER_BY_VALUE_ASC, tc.limit, nil)
			if tc.wantErr {
				require.Error(t, err)
				require.Nil(t, hints)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, hints)
			assert.Equal(t, tc.want, hints.Limit)
		})
	}
}

// TestBuildSearchHintsCursor checks that a value ordering resumes through
// hints.ResumeAfter, so that a search without terms has no filter and keeps the
// TSDB limit pushdown.
func TestBuildSearchHintsCursor(t *testing.T) {
	tests := map[string]struct {
		filter          *client.SearchFilter
		ordering        client.SearchOrdering
		wantResumeAfter string
		wantNilFilter   bool
		// accepted and rejected are values that the filter must accept or reject.
		accepted, rejected []string
	}{
		"no cursor": {
			filter:        &client.SearchFilter{},
			wantNilFilter: true,
		},
		"value asc without terms": {
			filter:          &client.SearchFilter{ResumeAfter: "b"},
			wantResumeAfter: "b",
			wantNilFilter:   true,
		},
		"value desc without terms": {
			filter:          &client.SearchFilter{ResumeAfter: "b"},
			ordering:        client.ORDER_BY_VALUE_DESC,
			wantResumeAfter: "b",
			wantNilFilter:   true,
		},
		"value asc with terms leaves the cursor out of the filter": {
			filter:          &client.SearchFilter{Terms: []string{"a"}, FuzzAlg: client.FUZZ_ALG_SUBSTRING, ResumeAfter: "b"},
			wantResumeAfter: "b",
			accepted:        []string{"a", "ca"},
			rejected:        []string{"c"},
		},
		"score desc keeps the cursor in the filter": {
			filter:   &client.SearchFilter{Terms: []string{"a"}, FuzzAlg: client.FUZZ_ALG_SUBSTRING, ResumeAfter: "b", ScoreAfter: 1},
			ordering: client.ORDER_BY_SCORE_DESC,
			accepted: []string{"ca"},
			rejected: []string{"a"},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			hints, _, err := buildSearchHints(tc.filter, tc.ordering, 10, nil)
			require.NoError(t, err)
			assert.Equal(t, tc.wantResumeAfter, hints.ResumeAfter)
			if tc.wantNilFilter {
				assert.Nil(t, hints.Filter)
				return
			}
			require.NotNil(t, hints.Filter)
			for _, v := range tc.accepted {
				accepted, _ := hints.Filter.Accept(v)
				assert.True(t, accepted, v)
			}
			for _, v := range tc.rejected {
				accepted, _ := hints.Filter.Accept(v)
				assert.False(t, accepted, v)
			}
		})
	}
}

// Benchmark fixture shape mirrors BenchmarkIngester_LabelValuesCardinality
// (pkg/ingester/label_names_and_values_test.go) so cardinality buckets line
// up across the legacy and search benchmarks. Prime moduli ensure each
// labelset is a distinct series and produce 10 / 77 / 4199 unique values
// for the mod_10 / mod_77 / mod_4199 labels respectively.
const (
	searchBenchUserID      = "test"
	searchBenchNumSeries   = 10e6
	searchBenchMetricName  = "metric_name"
	searchBenchEndTimeMs   = 200_000
	searchBenchLimitLarge  = 10_000
	searchBenchLimitSmall  = 100
	searchBenchFuzzPercent = 70
)

// prepareSearchBenchmarkIngester builds a healthy ingester and pushes
// searchBenchNumSeries series. The 10M-series push dominates fixture cost
// (~tens of seconds); it runs once per Benchmark* invocation and feeds all
// sub-benchmarks of that invocation.
func prepareSearchBenchmarkIngester(b *testing.B) (*Ingester, context.Context) {
	in := prepareHealthyIngester(b, nil)
	ctx := user.InjectOrgID(context.Background(), searchBenchUserID)

	writeReq := &mimirpb.WriteRequest{Source: mimirpb.API}
	for s := 0; s < searchBenchNumSeries; s++ {
		writeReq.Timeseries = append(writeReq.Timeseries, mimirpb.PreallocTimeseries{
			TimeSeries: &mimirpb.TimeSeries{
				Labels: mimirpb.FromLabelsToLabelAdapters(labels.FromStrings(
					model.MetricNameLabel, searchBenchMetricName,
					"mod_10", strconv.Itoa(s%(2*5)),
					"mod_77", strconv.Itoa(s%(7*11)),
					"mod_4199", strconv.Itoa(s%(13*17*19)))),
				// Make a new slice for each series: Push returns the series to a pool that keeps their slices for reuse,
				// so the series must not share a backing array.
				Samples: []mimirpb.Sample{{TimestampMs: 1_000, Value: 1}},
			},
		})
	}
	_, err := in.Push(ctx, writeReq)
	require.NoError(b, err)
	return in, ctx
}

// BenchmarkIngester_SearchLabelValues exercises the new streaming
// SearchLabelValues RPC across representative axes: label cardinality,
// filter (none / substring / fuzzy Jaro-Winkler), ordering (alpha asc /
// alpha desc / score desc), and limit. The matrix is intentionally pruned
// to representative combinations rather than a full cross-product to keep
// benchmark wall time bounded; the helper is reused by the parity
// benchmark below.
func BenchmarkIngester_SearchLabelValues(b *testing.B) {
	in, ctx := prepareSearchBenchmarkIngester(b)

	runOnce := func(b *testing.B, req *client.SearchLabelValuesRequest) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			s := &mockSearchLabelValuesStream{ctx: ctx}
			if err := in.SearchLabelValues(req, s); err != nil {
				b.Fatal(err)
			}
		}
	}

	// Baseline (no filter): pure scan cost per cardinality bucket.
	for _, c := range []struct {
		name  string
		label string
	}{
		{"mod_10__10_values", "mod_10"},
		{"mod_77__77_values", "mod_77"},
		{"mod_4199__4199_values", "mod_4199"},
		{"__name__1_value", model.MetricNameLabel},
	} {
		b.Run(fmt.Sprintf("card=%s/filter=none/order=alpha_asc/limit=%d", c.name, searchBenchLimitLarge), func(b *testing.B) {
			runOnce(b, &client.SearchLabelValuesRequest{
				StartTimestampMs: 0,
				EndTimestampMs:   searchBenchEndTimeMs,
				Name:             c.label,
				Ordering:         client.ORDER_BY_VALUE_ASC,
				Limit:            searchBenchLimitLarge,
			})
		})
	}

	// Filter / ordering / limit variation on the highest-cardinality label.
	// The "1" term matches a large fraction of mod_4199 values so the filter
	// path is exercised non-trivially without becoming pathological.
	const fuzzyTerm, substringTerm = "11", "1"
	const heavyCardLabel = "mod_4199"

	b.Run(fmt.Sprintf("card=mod_4199__4199_values/filter=substring/order=alpha_asc/limit=%d", searchBenchLimitLarge), func(b *testing.B) {
		runOnce(b, &client.SearchLabelValuesRequest{
			StartTimestampMs: 0,
			EndTimestampMs:   searchBenchEndTimeMs,
			Name:             heavyCardLabel,
			Filter:           &client.SearchFilter{Terms: []string{substringTerm}},
			Ordering:         client.ORDER_BY_VALUE_ASC,
			Limit:            searchBenchLimitLarge,
		})
	})
	b.Run(fmt.Sprintf("card=mod_4199__4199_values/filter=substring/order=alpha_desc/limit=%d", searchBenchLimitLarge), func(b *testing.B) {
		runOnce(b, &client.SearchLabelValuesRequest{
			StartTimestampMs: 0,
			EndTimestampMs:   searchBenchEndTimeMs,
			Name:             heavyCardLabel,
			Filter:           &client.SearchFilter{Terms: []string{substringTerm}},
			Ordering:         client.ORDER_BY_VALUE_DESC,
			Limit:            searchBenchLimitLarge,
		})
	})
	b.Run(fmt.Sprintf("card=mod_4199__4199_values/filter=substring/order=score_desc/limit=%d", searchBenchLimitLarge), func(b *testing.B) {
		runOnce(b, &client.SearchLabelValuesRequest{
			StartTimestampMs: 0,
			EndTimestampMs:   searchBenchEndTimeMs,
			Name:             heavyCardLabel,
			Filter:           &client.SearchFilter{Terms: []string{substringTerm}},
			Ordering:         client.ORDER_BY_SCORE_DESC,
			Limit:            searchBenchLimitLarge,
		})
	})
	b.Run(fmt.Sprintf("card=mod_4199__4199_values/filter=substring/order=alpha_asc/limit=%d", searchBenchLimitSmall), func(b *testing.B) {
		runOnce(b, &client.SearchLabelValuesRequest{
			StartTimestampMs: 0,
			EndTimestampMs:   searchBenchEndTimeMs,
			Name:             heavyCardLabel,
			Filter:           &client.SearchFilter{Terms: []string{substringTerm}},
			Ordering:         client.ORDER_BY_VALUE_ASC,
			Limit:            searchBenchLimitSmall,
		})
	})
	b.Run(fmt.Sprintf("card=mod_4199__4199_values/filter=fuzzy_jw%d/order=score_desc/limit=%d", searchBenchFuzzPercent, searchBenchLimitLarge), func(b *testing.B) {
		runOnce(b, &client.SearchLabelValuesRequest{
			StartTimestampMs: 0,
			EndTimestampMs:   searchBenchEndTimeMs,
			Name:             heavyCardLabel,
			Filter: &client.SearchFilter{
				Terms:         []string{fuzzyTerm},
				FuzzAlg:       client.FUZZ_ALG_JARO_WINKLER,
				FuzzThreshold: searchBenchFuzzPercent,
			},
			Ordering: client.ORDER_BY_SCORE_DESC,
			Limit:    searchBenchLimitLarge,
		})
	})

	// The single-value __name__ bucket has the shortest per-call body, so
	// the streaming path's fixed overhead shows up most clearly here.
	// (Metric metadata enrichment is no longer done at the ingester; it
	// happens on the querier — see pkg/querier/multi_searcher.go.)
	b.Run(fmt.Sprintf("card=__name__1_value/order=alpha_asc/limit=%d", searchBenchLimitLarge), func(b *testing.B) {
		runOnce(b, &client.SearchLabelValuesRequest{
			StartTimestampMs: 0,
			EndTimestampMs:   searchBenchEndTimeMs,
			Name:             model.MetricNameLabel,
			Ordering:         client.ORDER_BY_VALUE_ASC,
			Limit:            searchBenchLimitLarge,
		})
	})
}

// BenchmarkIngester_SearchLabelNames exercises the SearchLabelNames RPC.
// Label-name cardinality on this fixture is fixed at four (__name__,
// mod_10, mod_77, mod_4199), so the per-call cost is dominated by the
// scan + filter setup rather than result-set size.
func BenchmarkIngester_SearchLabelNames(b *testing.B) {
	in, ctx := prepareSearchBenchmarkIngester(b)

	run := func(b *testing.B, req *client.SearchLabelNamesRequest) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			s := &mockSearchLabelNamesStream{ctx: ctx}
			if err := in.SearchLabelNames(req, s); err != nil {
				b.Fatal(err)
			}
		}
	}

	b.Run("filter=none", func(b *testing.B) {
		run(b, &client.SearchLabelNamesRequest{
			StartTimestampMs: 0,
			EndTimestampMs:   searchBenchEndTimeMs,
			Ordering:         client.ORDER_BY_VALUE_ASC,
			Limit:            searchBenchLimitLarge,
		})
	})
	b.Run("filter=substring_mod", func(b *testing.B) {
		run(b, &client.SearchLabelNamesRequest{
			StartTimestampMs: 0,
			EndTimestampMs:   searchBenchEndTimeMs,
			Filter:           &client.SearchFilter{Terms: []string{"mod"}},
			Ordering:         client.ORDER_BY_VALUE_ASC,
			Limit:            searchBenchLimitLarge,
		})
	})
	b.Run("matcher=__name__=metric_name", func(b *testing.B) {
		run(b, &client.SearchLabelNamesRequest{
			StartTimestampMs: 0,
			EndTimestampMs:   searchBenchEndTimeMs,
			Matchers: []*client.LabelMatcher{
				{Type: client.EQUAL, Name: model.MetricNameLabel, Value: searchBenchMetricName},
			},
			Ordering: client.ORDER_BY_VALUE_ASC,
			Limit:    searchBenchLimitLarge,
		})
	})
}

// BenchmarkIngester_LegacyVsSearchLabelValues is the load-bearing parity
// comparison for the new RPC. Sub-case names are keyed on /impl=legacy and
// /impl=new so benchstat can render the comparison directly:
//
//	go test ./pkg/ingester -run='^$' -bench='BenchmarkIngester_LegacyVsSearchLabelValues' \
//	    -count=10 -benchmem > parity.txt
//	benchstat -col '/impl' parity.txt
//
// Both sub-cases run on the same head, with no filter, alpha-asc ordering,
// and a limit large enough not to clamp the result set. This isolates the
// streaming-RPC overhead vs the unary RPC at functional parity.
func BenchmarkIngester_LegacyVsSearchLabelValues(b *testing.B) {
	in, ctx := prepareSearchBenchmarkIngester(b)

	cards := []struct {
		name  string
		label string
	}{
		{"mod_10__10_values", "mod_10"},
		{"mod_4199__4199_values", "mod_4199"},
	}

	for _, c := range cards {
		// Build the legacy LabelValuesRequest once per cardinality bucket.
		legacyReq, err := client.ToLabelValuesRequest(
			model.LabelName(c.label),
			0,
			model.Time(searchBenchEndTimeMs),
			&storage.LabelHints{Limit: searchBenchLimitLarge},
			nil,
		)
		require.NoError(b, err)

		b.Run(fmt.Sprintf("card=%s/impl=legacy", c.name), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := in.LabelValues(ctx, legacyReq); err != nil {
					b.Fatal(err)
				}
			}
		})

		newReq := &client.SearchLabelValuesRequest{
			StartTimestampMs: 0,
			EndTimestampMs:   searchBenchEndTimeMs,
			Name:             c.label,
			Ordering:         client.ORDER_BY_VALUE_ASC,
			Limit:            searchBenchLimitLarge,
		}
		b.Run(fmt.Sprintf("card=%s/impl=new", c.name), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s := &mockSearchLabelValuesStream{ctx: ctx}
				if err := in.SearchLabelValues(newReq, s); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestIngesterSearchWithExpression(t *testing.T) {
	series := []util_test.Series{
		{Labels: labels.FromStrings(model.MetricNameLabel, "metric", "status", "200"), Samples: []util_test.Sample{{TS: 100000, Val: 1}}},
		{Labels: labels.FromStrings(model.MetricNameLabel, "metric", "status", "300"), Samples: []util_test.Sample{{TS: 110000, Val: 1}}},
		{Labels: labels.FromStrings(model.MetricNameLabel, "metric", "status", "500", "env", "prod"), Samples: []util_test.Sample{{TS: 120000, Val: 1}}},
	}
	i := requireActiveIngesterWithBlocksStorage(t, defaultIngesterTestConfig(t), prometheus.NewRegistry())
	ctx := user.InjectOrgID(t.Context(), "test")
	require.NoError(t, pushSeriesToIngester(ctx, t, i, series))

	collect := func(sent []*client.SearchResultBatch) []string {
		var got []string
		for _, b := range sent {
			for _, r := range b.Results {
				got = append(got, r.Value)
			}
		}
		return got
	}

	t.Run("label values", func(t *testing.T) {
		tests := []struct {
			name       string
			expression string
			want       []string
		}{
			{name: "AND NOT excludes a value", expression: "0 AND NOT 3", want: []string{"200", "500"}},
			{name: "OR matches either term", expression: "20 OR 50", want: []string{"200", "500"}},
			{name: "AND needs both terms", expression: "2 AND 0", want: []string{"200"}},
			{name: "no match returns empty", expression: "9 AND 0"},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				req := &client.SearchLabelValuesRequest{
					StartTimestampMs: 0,
					EndTimestampMs:   200_000,
					Name:             "status",
					Filter:           &client.SearchFilter{Expression: tc.expression, FuzzAlg: client.FUZZ_ALG_SUBSTRING},
				}
				s := &mockSearchLabelValuesStream{ctx: ctx}
				require.NoError(t, i.SearchLabelValues(req, s))
				assert.Equal(t, tc.want, collect(s.sent))
			})
		}
	})

	t.Run("label names", func(t *testing.T) {
		tests := []struct {
			name       string
			expression string
			caseInsens bool
			want       []string
		}{
			{name: "OR matches either term", expression: "env OR stat", want: []string{"env", "status"}},
			{name: "AND NOT excludes a name", expression: "a AND NOT n", want: []string{"status"}},
			{name: "case-insensitive expression", expression: "ENV OR STAT", caseInsens: true, want: []string{"env", "status"}},
			{name: "case-sensitive expression misses a case difference", expression: "ENV OR STAT"},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				req := &client.SearchLabelNamesRequest{
					StartTimestampMs: 0,
					EndTimestampMs:   200_000,
					Filter:           &client.SearchFilter{Expression: tc.expression, CaseInsensitive: tc.caseInsens, FuzzAlg: client.FUZZ_ALG_SUBSTRING},
				}
				s := &mockSearchLabelNamesStream{ctx: ctx}
				require.NoError(t, i.SearchLabelNames(req, s))
				assert.Equal(t, tc.want, collect(s.sent))
			})
		}
	})

	t.Run("invalid filters are rejected as InvalidArgument", func(t *testing.T) {
		tests := []struct {
			name    string
			filter  *client.SearchFilter
			wantMsg string
		}{
			{
				name:    "unparseable expression",
				filter:  &client.SearchFilter{Expression: "foo AND"},
				wantMsg: "search expression: expected term or (, got end of expression at position 7",
			},
			{
				name:    "terms and expression together",
				filter:  &client.SearchFilter{Terms: []string{"foo"}, Expression: "bar"},
				wantMsg: "invalid search parameters: search terms and search expression are mutually exclusive",
			},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				errs := map[string]error{
					"label names":  i.SearchLabelNames(&client.SearchLabelNamesRequest{EndTimestampMs: 200_000, Filter: tc.filter}, &mockSearchLabelNamesStream{ctx: ctx}),
					"label values": i.SearchLabelValues(&client.SearchLabelValuesRequest{EndTimestampMs: 200_000, Name: "status", Filter: tc.filter}, &mockSearchLabelValuesStream{ctx: ctx}),
				}
				for rpc, err := range errs {
					require.Error(t, err, rpc)
					st, ok := grpcutil.ErrorToStatus(err)
					require.True(t, ok, "%s: expected gRPC status error, got %T: %v", rpc, err, err)
					assert.Equal(t, codes.InvalidArgument, st.Code(), rpc)
					assert.Equal(t, tc.wantMsg, st.Message(), rpc)
				}
			})
		}
	})
}
