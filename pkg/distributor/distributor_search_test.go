// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/grpcutil"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	tracesdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/atomic"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/grafana/mimir/pkg/ingester/client"
	mimirstorage "github.com/grafana/mimir/pkg/storage"
	"github.com/grafana/mimir/pkg/streaminglabelvalues"
	"github.com/grafana/mimir/pkg/util/spanlogger"
)

func TestDistributor_SearchLabelNames_FanOutAndMerge(t *testing.T) {
	// Replicas return pre-filtered, pre-scored results — the distributor
	// only does cross-replica dedup + ordering.
	replicaResponses := map[int][]scoredValue{
		0: {{"foo", 1.0}, {"footer", 1.0}},
		1: {{"foo", 1.0}, {"foobar", 1.0}},
		2: {{"foobar", 1.0}},
	}
	ds, _, _, _ := prepare(t, prepConfig{
		numDistributors:   1,
		numIngesters:      3,
		happyIngesters:    3,
		replicationFactor: 1,
		searchLabelNamesHook: func(ingesterIdx int, _ *client.SearchLabelNamesRequest) []*client.SearchResultBatch {
			return makeScoredSearchBatches(replicaResponses[ingesterIdx])
		},
	})
	params := &streaminglabelvalues.Params{
		Terms:         []string{"fo"},
		CaseSensitive: true,
		FuzzAlg:       streaminglabelvalues.FuzzAlgJaroWinkler,
		FuzzThreshold: 0,
	}
	filter, err := streaminglabelvalues.BuildFilter(params)
	require.NoError(t, err)
	hints := &storage.SearchHints{Filter: filter, OrderBy: storage.OrderByValueAsc, Limit: 100}

	rs := ds[0].SearchLabelNames(
		user.InjectOrgID(context.Background(), "user-1"),
		model.Earliest,
		model.Latest,
		params,
		hints,
		[]*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "metric")},
	)
	defer rs.Close()
	var got []storage.SearchResult
	for rs.Next() {
		got = append(got, rs.At())
	}
	require.NoError(t, rs.Err())
	// Cross-replica dedup; scores carried verbatim.
	assert.Equal(t, []storage.SearchResult{
		{Value: "foo", Score: 1.0},
		{Value: "foobar", Score: 1.0},
		{Value: "footer", Score: 1.0},
	}, got)
}

// TestDistributor_SearchLabelNames_PreservesLeafScores: non-1.0 leaf scores
// propagate to the SearchResultSet unchanged (no re-filtering at the merge).
func TestDistributor_SearchLabelNames_PreservesLeafScores(t *testing.T) {
	// 0.7 stands in for a sub-prefix substring score.
	scored := []scoredValue{{"alpha", 0.7}, {"beta", 1.0}}
	ds, _, _, _ := prepare(t, prepConfig{
		numDistributors:   1,
		numIngesters:      2,
		happyIngesters:    2,
		replicationFactor: 1,
		searchLabelNamesHook: func(_ int, _ *client.SearchLabelNamesRequest) []*client.SearchResultBatch {
			return makeScoredSearchBatches(scored)
		},
	})
	rs := ds[0].SearchLabelNames(
		user.InjectOrgID(context.Background(), "user-1"),
		model.Earliest,
		model.Latest,
		nil,
		&storage.SearchHints{OrderBy: storage.OrderByValueAsc, Limit: 10},
		nil,
	)
	defer rs.Close()
	var got []storage.SearchResult
	for rs.Next() {
		got = append(got, rs.At())
	}
	require.NoError(t, rs.Err())
	assert.Equal(t, []storage.SearchResult{
		{Value: "alpha", Score: 0.7}, // non-1.0 leaf score survives the merge layer
		{Value: "beta", Score: 1.0},
	}, got)
}

func TestIngesterSearchResultSet_AtIsIdempotent(t *testing.T) {
	stream := &mockSearchStream{batches: []*client.SearchResultBatch{
		{Results: []client.SearchResultBatch_Result{
			{Value: "a", Score: 1.0},
			{Value: "b", Score: 0.9},
		}},
	}}
	rs := newIngesterSearchResultSet(stream, false, "", log.NewNopLogger(), nil, nil)
	require.True(t, rs.Next())
	first := rs.At()
	second := rs.At()
	assert.Equal(t, first, second)
	assert.Equal(t, "a", first.Value)
	require.True(t, rs.Next())
	assert.Equal(t, "b", rs.At().Value)
}

// scoredValue is a {value, score} test-fixture pair.
type scoredValue struct {
	value string
	score float64
}

func makeScoredSearchBatches(values []scoredValue) []*client.SearchResultBatch {
	results := make([]client.SearchResultBatch_Result, len(values))
	for i, sv := range values {
		results[i] = client.SearchResultBatch_Result{Value: sv.value, Score: sv.score}
	}
	return []*client.SearchResultBatch{{Results: results}}
}

// makeSearchBatches emits each value with Score 1.0.
func makeSearchBatches(values []string) []*client.SearchResultBatch {
	scored := make([]scoredValue, len(values))
	for i, v := range values {
		scored[i] = scoredValue{value: v, score: 1.0}
	}
	return makeScoredSearchBatches(scored)
}

func TestDistributor_SearchLabelNames_AllReplicasFail(t *testing.T) {
	ds, _, _, _ := prepare(t, prepConfig{numDistributors: 1, numIngesters: 3, happyIngesters: 0})
	rs := ds[0].SearchLabelNames(
		user.InjectOrgID(context.Background(), "user-1"),
		model.Earliest,
		model.Latest,
		nil,
		&storage.SearchHints{Limit: 10},
		nil,
	)
	defer rs.Close()
	assert.False(t, rs.Next())
	assert.Error(t, rs.Err())
}

func TestDistributor_SearchLabelNames_WarningsPropagated(t *testing.T) {
	ds, _, _, _ := prepare(t, prepConfig{
		numDistributors:   1,
		numIngesters:      1,
		happyIngesters:    1,
		replicationFactor: 1,
		searchLabelNamesHook: func(_ int, _ *client.SearchLabelNamesRequest) []*client.SearchResultBatch {
			return []*client.SearchResultBatch{
				{Results: []client.SearchResultBatch_Result{{Value: "x"}}, Warnings: []string{"replica-warn"}},
			}
		},
	})
	rs := ds[0].SearchLabelNames(
		user.InjectOrgID(context.Background(), "user-1"),
		model.Earliest,
		model.Latest,
		nil,
		&storage.SearchHints{Limit: 10},
		nil,
	)
	defer rs.Close()
	for rs.Next() {
		_ = rs.At()
	}
	require.NoError(t, rs.Err())
	msgs := make([]string, 0, 1)
	for _, w := range rs.Warnings() {
		msgs = append(msgs, w.Error())
	}
	assert.Equal(t, []string{"replica-warn"}, msgs)
}

func TestDistributor_SearchLabelNames_QuorumShortCircuit(t *testing.T) {
	// RF=3 with all replicas serving identical shard data — DoUntilQuorum
	// short-circuits the third. Quorum-reached replicas' values must
	// survive merge+dedup.
	shared := []string{"alpha", "beta", "gamma"}
	ds, _, _, _ := prepare(t, prepConfig{
		numDistributors: 1,
		numIngesters:    3,
		happyIngesters:  3,
		searchLabelNamesHook: func(_ int, _ *client.SearchLabelNamesRequest) []*client.SearchResultBatch {
			return makeSearchBatches(shared)
		},
	})
	rs := ds[0].SearchLabelNames(
		user.InjectOrgID(context.Background(), "user-1"),
		0, model.Time(time.Now().UnixMilli()),
		nil,
		&storage.SearchHints{Limit: 100, OrderBy: storage.OrderByValueAsc},
		nil,
	)
	defer rs.Close()
	var got []string
	for rs.Next() {
		got = append(got, rs.At().Value)
	}
	require.NoError(t, rs.Err())
	assert.ElementsMatch(t, shared, got, "every value returned by the quorum-reached replicas must survive merge+dedup")
}

// TestDistributor_SearchLabelNames_WarningsPreservedUnderLimit pins the
// concurrentSearchResultSet warning-snapshot contract under hints.Limit:
// the merger short-circuits before draining all per-replica results, so the
// prefetcher's producer goroutine is still alive (blocked on ch <- r) when
// the caller reads Warnings(). Without the producer's incremental warnings
// snapshot, c.warns is still its zero value at this point and the warning
// is silently dropped.
func TestDistributor_SearchLabelNames_WarningsPreservedUnderLimit(t *testing.T) {
	// Need more results than the prefetch buffer (256) so the producer blocks
	// on ch <- r once the buffer fills and limit halts the consumer.
	const total = 1024
	scored := make([]scoredValue, total)
	for i := range total {
		scored[i] = scoredValue{value: fmt.Sprintf("v%04d", i), score: 1.0}
	}
	ds, _, _, _ := prepare(t, prepConfig{
		numDistributors:   1,
		numIngesters:      1,
		happyIngesters:    1,
		replicationFactor: 1,
		searchLabelNamesHook: func(_ int, _ *client.SearchLabelNamesRequest) []*client.SearchResultBatch {
			batches := makeScoredSearchBatches(scored)
			batches[0].Warnings = []string{"replica-warn"}
			return batches
		},
	})
	rs := ds[0].SearchLabelNames(
		user.InjectOrgID(context.Background(), "user-1"),
		model.Earliest, model.Latest,
		nil,
		&storage.SearchHints{OrderBy: storage.OrderByValueAsc, Limit: 5},
		nil,
	)
	defer rs.Close()

	var got []storage.SearchResult
	for rs.Next() {
		got = append(got, rs.At())
	}
	require.NoError(t, rs.Err())
	require.Len(t, got, 5, "merger must surface exactly hints.Limit results")

	// Read Warnings BEFORE Close — the bug is that c.warns is only populated
	// in the producer's terminal defer, which hasn't fired yet under limit.
	msgs := make([]string, 0, 1)
	for _, w := range rs.Warnings() {
		msgs = append(msgs, w.Error())
	}
	assert.Equal(t, []string{"replica-warn"}, msgs,
		"per-replica warnings must surface even when hints.Limit prevents the producer from exiting naturally")
}

// TestDistributor_SearchLabelNames_ContextCancelledMidStream verifies the
// distributor's stream lifecycle on caller-initiated cancellation: continued
// iteration must terminate, and Close must return promptly. Otherwise the
// prefetcher goroutines leak.
func TestDistributor_SearchLabelNames_ContextCancelledMidStream(t *testing.T) {
	// >256 results forces producer to block on ch <- r once the prefetch
	// channel fills; the cancel-cause path is the only way for it to exit.
	const total = 1024
	scored := make([]scoredValue, total)
	for i := range total {
		scored[i] = scoredValue{value: fmt.Sprintf("v%04d", i), score: 1.0}
	}
	ds, _, _, _ := prepare(t, prepConfig{
		numDistributors:   1,
		numIngesters:      1,
		happyIngesters:    1,
		replicationFactor: 1,
		searchLabelNamesHook: func(_ int, _ *client.SearchLabelNamesRequest) []*client.SearchResultBatch {
			return makeScoredSearchBatches(scored)
		},
	})

	ctx, cancel := context.WithCancel(user.InjectOrgID(context.Background(), "user-1"))
	rs := ds[0].SearchLabelNames(
		ctx,
		model.Earliest, model.Latest,
		nil,
		&storage.SearchHints{OrderBy: storage.OrderByValueAsc, Limit: total + 1},
		nil,
	)

	// Read a few results, then cancel mid-stream.
	for range 5 {
		require.True(t, rs.Next())
	}
	cancel()

	// Continued iteration must terminate within a deadline; otherwise the
	// prefetcher would have leaked its producer goroutine indefinitely.
	done := make(chan struct{})
	go func() {
		defer close(done)
		for rs.Next() { //nolint:revive // intentional drain after cancel
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("rs.Next did not terminate within 5s after ctx cancel")
	}

	// Close must not hang — it depends on the producer goroutine exiting.
	closeDone := make(chan error, 1)
	go func() { closeDone <- rs.Close() }()
	select {
	case err := <-closeDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("rs.Close hung after ctx cancel")
	}
}

func TestDistributor_SearchLabelValues_FanOutAndMerge(t *testing.T) {
	// Replicas return pre-filtered, pre-scored results.
	replicaResponses := map[int][]scoredValue{
		0: {{"prod-a", 1.0}, {"prod-b", 1.0}},
		1: {{"prod-b", 1.0}},
		2: {{"prod-c", 1.0}},
	}
	ds, _, _, _ := prepare(t, prepConfig{
		numDistributors:   1,
		numIngesters:      3,
		happyIngesters:    3,
		replicationFactor: 1,
		searchLabelValuesHook: func(ingesterIdx int, _ *client.SearchLabelValuesRequest) []*client.SearchResultBatch {
			return makeScoredSearchBatches(replicaResponses[ingesterIdx])
		},
	})
	params := &streaminglabelvalues.Params{
		Terms:         []string{"prod"},
		CaseSensitive: true,
	}
	filter, err := streaminglabelvalues.BuildFilter(params)
	require.NoError(t, err)
	hints := &storage.SearchHints{Filter: filter, OrderBy: storage.OrderByValueAsc, Limit: 100}

	rs := ds[0].SearchLabelValues(
		user.InjectOrgID(context.Background(), "user-1"),
		0, model.Time(time.Now().UnixMilli()),
		"env",
		params,
		hints,
		[]*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "metric")},
	)
	defer rs.Close()
	var got []storage.SearchResult
	for rs.Next() {
		got = append(got, rs.At())
	}
	require.NoError(t, rs.Err())
	// Cross-replica dedup carries scores verbatim from each leaf.
	assert.Equal(t, []storage.SearchResult{
		{Value: "prod-a", Score: 1.0},
		{Value: "prod-b", Score: 1.0},
		{Value: "prod-c", Score: 1.0},
	}, got)
}

func TestDistributor_SearchLabelValues_PassesLabelName(t *testing.T) {
	var observedName string
	ds, _, _, _ := prepare(t, prepConfig{
		numDistributors:   1,
		numIngesters:      1,
		happyIngesters:    1,
		replicationFactor: 1,
		searchLabelValuesHook: func(_ int, req *client.SearchLabelValuesRequest) []*client.SearchResultBatch {
			observedName = req.Name
			return nil
		},
	})
	rs := ds[0].SearchLabelValues(
		user.InjectOrgID(context.Background(), "user-1"),
		0, model.Time(time.Now().UnixMilli()),
		"env",
		nil,
		&storage.SearchHints{Limit: 10},
		nil,
	)
	defer rs.Close()
	for rs.Next() {
		_ = rs.At()
	}
	require.NoError(t, rs.Err())
	assert.Equal(t, "env", observedName, "the wire request must carry the label name being searched")
}

func TestParamsToProto(t *testing.T) {
	cases := []struct {
		name string
		in   *streaminglabelvalues.Params
		want *client.SearchFilter
	}{
		{name: "nil", in: nil, want: nil},
		{name: "empty terms", in: &streaminglabelvalues.Params{}, want: nil},
		{
			name: "case-sensitive inverts polarity to CaseInsensitive=false",
			in:   &streaminglabelvalues.Params{Terms: []string{"foo"}, CaseSensitive: true},
			want: &client.SearchFilter{Terms: []string{"foo"}, CaseInsensitive: false, FuzzAlg: client.FUZZ_ALG_SUBSEQUENCE},
		},
		{
			name: "case-insensitive inverts polarity to CaseInsensitive=true",
			in:   &streaminglabelvalues.Params{Terms: []string{"foo"}, CaseSensitive: false},
			want: &client.SearchFilter{Terms: []string{"foo"}, CaseInsensitive: true, FuzzAlg: client.FUZZ_ALG_SUBSEQUENCE},
		},
		{
			name: "JaroWinkler fuzz alg",
			in:   &streaminglabelvalues.Params{Terms: []string{"foo"}, CaseSensitive: true, FuzzAlg: streaminglabelvalues.FuzzAlgJaroWinkler, FuzzThreshold: 70},
			want: &client.SearchFilter{Terms: []string{"foo"}, CaseInsensitive: false, FuzzAlg: client.FUZZ_ALG_JARO_WINKLER, FuzzThreshold: 70},
		},
		{
			name: "SubstringLeft fuzz alg",
			in:   &streaminglabelvalues.Params{Terms: []string{"foo"}, CaseSensitive: true, FuzzAlg: streaminglabelvalues.FuzzAlgSubstringLeft},
			want: &client.SearchFilter{Terms: []string{"foo"}, CaseInsensitive: false, FuzzAlg: client.FUZZ_ALG_SUBSTRING_LEFT},
		},
		{
			name: "Substring fuzz alg",
			in:   &streaminglabelvalues.Params{Terms: []string{"foo"}, CaseSensitive: true, FuzzAlg: streaminglabelvalues.FuzzAlgSubstring, FuzzThreshold: 100},
			want: &client.SearchFilter{Terms: []string{"foo"}, CaseInsensitive: false, FuzzAlg: client.FUZZ_ALG_SUBSTRING, FuzzThreshold: 100},
		},
		{
			name: "Subsequence is the default (zero-value FuzzAlg)",
			in:   &streaminglabelvalues.Params{Terms: []string{"foo"}, CaseSensitive: true, FuzzThreshold: 50},
			want: &client.SearchFilter{Terms: []string{"foo"}, CaseInsensitive: false, FuzzAlg: client.FUZZ_ALG_SUBSEQUENCE, FuzzThreshold: 50},
		},
		{
			// Params without terms must still send its expression, or the
			// ingester returns every value.
			name: "expression without terms",
			in:   mustExpressionParams(t, "foo AND NOT bar", false, streaminglabelvalues.FuzzAlgSubstringLeft, 0),
			want: &client.SearchFilter{Expression: "foo AND NOT bar", CaseInsensitive: true, FuzzAlg: client.FUZZ_ALG_SUBSTRING_LEFT},
		},
		{
			// A cursor search without terms must still send its cursor, or
			// the ingester returns the first page again. Only label_values
			// accepts a request without a search, so this is every page
			// after the first of a label_values listing.
			name: "cursor without terms",
			in:   &streaminglabelvalues.Params{CaseSensitive: true, ResumeAfter: "b"},
			want: &client.SearchFilter{FuzzAlg: client.FUZZ_ALG_SUBSEQUENCE, ResumeAfter: "b"},
		},
		{
			name: "cursor with terms",
			in:   &streaminglabelvalues.Params{Terms: []string{"foo"}, CaseSensitive: true, ResumeAfter: "foo_b", ScoreAfter: 0.5},
			want: &client.SearchFilter{Terms: []string{"foo"}, FuzzAlg: client.FUZZ_ALG_SUBSEQUENCE, ResumeAfter: "foo_b", ScoreAfter: 0.5},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := paramsToProto(tc.in)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func mustExpressionParams(t *testing.T, expression string, caseSensitive bool, alg streaminglabelvalues.FuzzAlg, threshold int) *streaminglabelvalues.Params {
	t.Helper()
	p, err := streaminglabelvalues.NewExpressionParams(expression, caseSensitive, alg, threshold)
	require.NoError(t, err)
	return p
}

// TestParamsToProtoEncodesEveryValidFuzzAlg fails when NewParams accepts an
// algorithm that paramsToProto cannot encode.
func TestParamsToProtoEncodesEveryValidFuzzAlg(t *testing.T) {
	for alg := range streaminglabelvalues.FuzzAlg(math.MaxUint8) {
		p, err := streaminglabelvalues.NewParams([]string{"foo"}, true, alg, 0)
		if err != nil {
			continue
		}
		_, err = paramsToProto(p)
		require.NoError(t, err, "fuzz algorithm %d", alg)
	}
}

func TestBuildSearchRequestsRejectUnknownFuzzAlg(t *testing.T) {
	params := &streaminglabelvalues.Params{Terms: []string{"foo"}, FuzzAlg: streaminglabelvalues.FuzzAlg(99)}

	_, err := buildSearchLabelNamesRequest(0, 1, params, nil, nil)
	require.EqualError(t, err, "unknown fuzz algorithm 99")

	_, err = buildSearchLabelValuesRequest(0, 1, "env", params, nil, nil)
	require.EqualError(t, err, "unknown fuzz algorithm 99")
}

func TestOrderingToProto(t *testing.T) {
	cases := []struct {
		name  string
		hints *storage.SearchHints
		want  client.SearchOrdering
	}{
		{name: "nil hints defaults to ValueAsc", hints: nil, want: client.ORDER_BY_VALUE_ASC},
		{name: "ValueAsc", hints: &storage.SearchHints{OrderBy: storage.OrderByValueAsc}, want: client.ORDER_BY_VALUE_ASC},
		{name: "ValueDesc", hints: &storage.SearchHints{OrderBy: storage.OrderByValueDesc}, want: client.ORDER_BY_VALUE_DESC},
		{name: "ScoreDesc", hints: &storage.SearchHints{OrderBy: storage.OrderByScoreDesc}, want: client.ORDER_BY_SCORE_DESC},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, orderingToProto(tc.hints))
		})
	}
}

func TestDistributor_SearchMetricsMetadata_FanOutAndMerge(t *testing.T) {
	replicaResponses := map[int][]string{
		0: {"http_requests_total", "process_cpu_seconds_total"},
		1: {"http_requests_total", "up_total"},
		2: {"process_cpu_seconds_total"},
	}
	var (
		reqsMx sync.Mutex
		reqs   []*client.SearchMetricsMetadataRequest
	)
	ds, _, _, _ := prepare(t, prepConfig{
		numDistributors:   1,
		numIngesters:      3,
		happyIngesters:    3,
		replicationFactor: 1,
		searchMetricsMetadataHook: func(ingesterIdx int, req *client.SearchMetricsMetadataRequest) ([]*client.SearchResultBatch, error) {
			reqsMx.Lock()
			reqs = append(reqs, req)
			reqsMx.Unlock()
			return makeSearchBatches(replicaResponses[ingesterIdx]), nil
		},
	})
	params, err := streaminglabelvalues.NewParams([]string{"_total"}, false, streaminglabelvalues.FuzzAlgSubstring, 0)
	require.NoError(t, err)

	rs := ds[0].SearchMetricsMetadata(user.InjectOrgID(t.Context(), "user-1"), params, &storage.SearchHints{OrderBy: storage.OrderByValueAsc, Limit: 2})
	var got []string
	for rs.Next() {
		got = append(got, rs.At().Value)
	}
	require.NoError(t, rs.Err())
	require.NoError(t, rs.Close())

	assert.Equal(t, []string{"http_requests_total", "process_cpu_seconds_total"}, got)
	want := &client.SearchMetricsMetadataRequest{
		Filter:   &client.SearchFilter{Terms: []string{"_total"}, CaseInsensitive: true, FuzzAlg: client.FUZZ_ALG_SUBSTRING},
		Ordering: client.ORDER_BY_VALUE_ASC,
		Limit:    2,
	}
	require.Len(t, reqs, 3)
	for _, req := range reqs {
		assert.Equal(t, want, req)
	}
}

func TestDistributor_SearchMetricsMetadata_StreamError(t *testing.T) {
	unimplemented := status.Error(codes.Unimplemented, "unknown method SearchMetricsMetadata for service cortex.Ingester")
	internal := status.Error(codes.Internal, "boom")

	for name, tc := range map[string]struct {
		streamErr   error
		unsupported bool
	}{
		"Unimplemented means the ingester predates the RPC": {streamErr: unimplemented, unsupported: true},
		"other errors are not wrapped":                      {streamErr: internal},
	} {
		t.Run(name, func(t *testing.T) {
			ds, _, _, _ := prepare(t, prepConfig{
				numDistributors:   1,
				numIngesters:      3,
				happyIngesters:    3,
				replicationFactor: 1,
				searchMetricsMetadataHook: func(ingesterIdx int, _ *client.SearchMetricsMetadataRequest) ([]*client.SearchResultBatch, error) {
					if ingesterIdx == 1 {
						return nil, tc.streamErr
					}
					return makeSearchBatches([]string{"up_total"}), nil
				},
			})
			params, err := streaminglabelvalues.NewParams([]string{"up"}, true, streaminglabelvalues.FuzzAlgSubstring, 0)
			require.NoError(t, err)

			rs := ds[0].SearchMetricsMetadata(user.InjectOrgID(t.Context(), "user-1"), params, nil)
			for rs.Next() { //nolint:revive // drain to reach the stream error
			}
			err = rs.Err()
			require.ErrorIs(t, err, tc.streamErr)
			assert.Equal(t, grpcutil.ErrorToStatusCode(tc.streamErr), grpcutil.ErrorToStatusCode(err))
			if tc.unsupported {
				require.ErrorIs(t, err, errMetadataSearchUnsupported)
			} else {
				require.NotErrorIs(t, err, errMetadataSearchUnsupported)
			}
			require.NoError(t, rs.Close())
		})
	}
}

func TestDistributor_SearchMetricsMetadata_InvalidRequestDoesNotFanOut(t *testing.T) {
	ds, ingesters, _, _ := prepare(t, prepConfig{
		numDistributors:   1,
		numIngesters:      3,
		happyIngesters:    3,
		replicationFactor: 1,
	})

	rs := ds[0].SearchMetricsMetadata(user.InjectOrgID(t.Context(), "user-1"), nil, nil)
	require.False(t, rs.Next())
	require.EqualError(t, rs.Err(), "metric metadata search requires search terms or an expression")
	require.NoError(t, rs.Close())
	for _, ing := range ingesters {
		assert.Zero(t, ing.countCalls("SearchMetricsMetadata"))
	}
}

// TestDistributor_SearchMetricsMetadata_SpanEndsOnClose replaces the package
// tracer, not the global TracerProvider. The package tracer delegates only to
// the first global provider, so a second run in the same process would record
// no spans.
func TestDistributor_SearchMetricsMetadata_SpanEndsOnClose(t *testing.T) {
	const spanName = "Distributor.SearchMetricsMetadata"
	exporter := tracetest.NewInMemoryExporter()
	tp := tracesdk.NewTracerProvider(tracesdk.WithSyncer(exporter))
	prev := tracer
	tracer = tp.Tracer("pkg/distributor")
	t.Cleanup(func() {
		tracer = prev
		assert.NoError(t, tp.Shutdown(context.Background()))
	})
	endedSpans := func() []tracetest.SpanStub {
		var spans []tracetest.SpanStub
		for _, s := range exporter.GetSpans() {
			if s.Name == spanName {
				spans = append(spans, s)
			}
		}
		return spans
	}

	unimplemented := status.Error(codes.Unimplemented, "unknown method SearchMetricsMetadata for service cortex.Ingester")
	for name, tc := range map[string]struct {
		streamErr  error
		wantStatus otelcodes.Code
		wantResult int
	}{
		"success":     {wantStatus: otelcodes.Unset, wantResult: 2},
		"stream fail": {streamErr: unimplemented, wantStatus: otelcodes.Error, wantResult: 0},
	} {
		t.Run(name, func(t *testing.T) {
			exporter.Reset()
			ds, _, _, _ := prepare(t, prepConfig{
				numDistributors:   1,
				numIngesters:      1,
				happyIngesters:    1,
				replicationFactor: 1,
				searchMetricsMetadataHook: func(int, *client.SearchMetricsMetadataRequest) ([]*client.SearchResultBatch, error) {
					if tc.streamErr != nil {
						return nil, tc.streamErr
					}
					return makeSearchBatches([]string{"a_total", "b_total"}), nil
				},
			})
			params, err := streaminglabelvalues.NewParams([]string{"_total"}, true, streaminglabelvalues.FuzzAlgSubstring, 0)
			require.NoError(t, err)

			rs := ds[0].SearchMetricsMetadata(user.InjectOrgID(t.Context(), "user-1"), params, nil)
			for rs.Next() { //nolint:revive // drain before Close
			}
			require.Empty(t, endedSpans(), "the span must stay open until Close")
			require.NoError(t, rs.Close())
			require.NoError(t, rs.Close(), "Close must be idempotent")

			spans := endedSpans()
			require.Len(t, spans, 1)
			assert.Equal(t, tc.wantStatus, spans[0].Status.Code)
			assert.Contains(t, spans[0].Attributes, attribute.Int("replication_sets", 1))
			assert.Contains(t, spans[0].Attributes, attribute.Int("results", tc.wantResult))
		})
	}
}

func TestBuildSearchMetricsMetadataRequest(t *testing.T) {
	mustParams := func(p *streaminglabelvalues.Params, err error) *streaminglabelvalues.Params {
		require.NoError(t, err)
		return p
	}
	substring := mustParams(streaminglabelvalues.NewParams([]string{"http"}, true, streaminglabelvalues.FuzzAlgSubstring, 0))
	withCursor := mustParams(mustParams(streaminglabelvalues.NewParams([]string{"http"}, false, streaminglabelvalues.FuzzAlgSubstring, 50)).WithCursor("http_requests_total", 0))

	cases := map[string]struct {
		params  *streaminglabelvalues.Params
		hints   *storage.SearchHints
		want    *client.SearchMetricsMetadataRequest
		wantErr string
	}{
		"nil params": {
			wantErr: "metric metadata search requires search terms or an expression",
		},
		"no terms and no expression": {
			params:  &streaminglabelvalues.Params{FuzzAlg: streaminglabelvalues.FuzzAlgSubstring},
			wantErr: "metric metadata search requires search terms or an expression",
		},
		"expression term with a newline": {
			params:  mustParams(streaminglabelvalues.NewExpressionParams("http AND \"a\nb\"", true, streaminglabelvalues.FuzzAlgSubstring, 0)),
			wantErr: "a metric metadata search term must not contain a newline",
		},
		"expression is sent": {
			params: mustParams(streaminglabelvalues.NewExpressionParams("http AND NOT bucket", true, streaminglabelvalues.FuzzAlgSubstring, 0)),
			want: &client.SearchMetricsMetadataRequest{
				Filter:   &client.SearchFilter{Expression: "http AND NOT bucket", FuzzAlg: client.FUZZ_ALG_SUBSTRING},
				Ordering: client.ORDER_BY_VALUE_ASC,
			},
		},
		"fuzz algorithm other than substring": {
			params:  mustParams(streaminglabelvalues.NewParams([]string{"http"}, true, streaminglabelvalues.FuzzAlgSubsequence, 0)),
			wantErr: "metric metadata search requires the substring fuzz algorithm, got fuzz algorithm 0",
		},
		"term with a newline": {
			params:  mustParams(streaminglabelvalues.NewParams([]string{"http\nrequests"}, true, streaminglabelvalues.FuzzAlgSubstring, 0)),
			wantErr: "a metric metadata search term must not contain a newline",
		},
		"score order": {
			params:  substring,
			hints:   &storage.SearchHints{OrderBy: storage.OrderByScoreDesc},
			wantErr: "metric metadata search does not support score order, because every match scores 1.0",
		},
		"negative limit": {
			params:  substring,
			hints:   &storage.SearchHints{Limit: -1},
			wantErr: "metric metadata search limit must be >= 0, got -1",
		},
		"unknown order": {
			params:  substring,
			hints:   &storage.SearchHints{OrderBy: storage.Ordering(99)},
			wantErr: "unknown search ordering 99",
		},
		"nil hints default to ascending order and no limit": {
			params: substring,
			want: &client.SearchMetricsMetadataRequest{
				Filter:   &client.SearchFilter{Terms: []string{"http"}, FuzzAlg: client.FUZZ_ALG_SUBSTRING},
				Ordering: client.ORDER_BY_VALUE_ASC,
			},
		},
		"cursor, descending order and limit are sent": {
			params: withCursor,
			hints:  &storage.SearchHints{OrderBy: storage.OrderByValueDesc, Limit: 10},
			want: &client.SearchMetricsMetadataRequest{
				Filter: &client.SearchFilter{
					Terms:           []string{"http"},
					CaseInsensitive: true,
					FuzzAlg:         client.FUZZ_ALG_SUBSTRING,
					FuzzThreshold:   50,
					ResumeAfter:     "http_requests_total",
				},
				Ordering: client.ORDER_BY_VALUE_DESC,
				Limit:    10,
			},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := buildSearchMetricsMetadataRequest(tc.params, tc.hints)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestWrapMetadataSearchError(t *testing.T) {
	unimplemented := status.Error(codes.Unimplemented, "unknown method")
	internal := status.Error(codes.Internal, "boom")
	plain := errors.New("boom")

	require.NoError(t, wrapMetadataSearchError(nil))
	require.Same(t, plain, wrapMetadataSearchError(plain))
	require.Same(t, internal, wrapMetadataSearchError(internal))
	notUnimplemented := errors.Join(plain, internal)
	require.Same(t, notUnimplemented, wrapMetadataSearchError(notUnimplemented))

	for name, tc := range map[string]struct {
		err      error
		wantCode codes.Code
	}{
		"status error":                    {err: unimplemented, wantCode: codes.Unimplemented},
		"wrapped status error":            {err: fmt.Errorf("ingester 1: %w", unimplemented), wantCode: codes.Unimplemented},
		"joined with a plain error":       {err: errors.Join(plain, unimplemented), wantCode: codes.Unimplemented},
		"joined after an Internal status": {err: errors.Join(internal, unimplemented), wantCode: codes.Internal},
		"joined before an Internal status": {
			err:      errors.Join(unimplemented, internal),
			wantCode: codes.Unimplemented,
		},
		"nested join": {err: errors.Join(internal, errors.Join(plain, unimplemented)), wantCode: codes.Internal},
	} {
		t.Run(name, func(t *testing.T) {
			got := wrapMetadataSearchError(tc.err)
			require.ErrorIs(t, got, errMetadataSearchUnsupported)
			require.ErrorIs(t, got, unimplemented)
			assert.Equal(t, tc.wantCode, grpcutil.ErrorToStatusCode(got))
		})
	}
}

// cancelOnCloseSet reports err while it is open, and err joined with
// context.Canceled after Close, like an ingester stream that Close cancels
// while it waits in Recv.
type cancelOnCloseSet struct {
	storage.SearchResultSet
	err    error
	closed bool
}

func (s *cancelOnCloseSet) Err() error {
	if s.closed {
		return errors.Join(s.err, context.Canceled)
	}
	return s.err
}

func (s *cancelOnCloseSet) Close() error {
	s.closed = true
	return nil
}

func TestMetadataSearchResultSet_ErrAfterCloseIgnoresCancellation(t *testing.T) {
	unimplemented := status.Error(codes.Unimplemented, "unknown method")
	for name, searchErr := range map[string]error{
		"no error before Close": nil,
		"error before Close":    unimplemented,
	} {
		t.Run(name, func(t *testing.T) {
			spanLog, _ := spanlogger.New(t.Context(), log.NewNopLogger(), tracer, "test")
			rs := &metadataSearchResultSet{
				rs:      &cancelOnCloseSet{SearchResultSet: storage.EmptySearchResultSet(), err: searchErr},
				spanLog: spanLog,
			}
			require.NoError(t, rs.Close())
			require.NoError(t, rs.Close())

			err := rs.Err()
			require.NotErrorIs(t, err, context.Canceled)
			if searchErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, errMetadataSearchUnsupported)
			require.ErrorIs(t, err, unimplemented)
		})
	}
}

// closeCountingSet is a minimal storage.SearchResultSet whose only contract
// is to bump a counter on Close. Used by collectOrCleanupSearchSets tests
// to assert that survivor streams are properly torn down on the error path.
type closeCountingSet struct {
	closed *atomic.Int32
}

func (c *closeCountingSet) Next() bool                        { return false }
func (c *closeCountingSet) At() storage.SearchResult          { return storage.SearchResult{} }
func (c *closeCountingSet) Warnings() annotations.Annotations { return nil }
func (c *closeCountingSet) Err() error                        { return nil }
func (c *closeCountingSet) Close() error                      { c.closed.Inc(); return nil }

func TestCollectOrCleanupSearchSets_ClosesSurvivorsOnAnyError(t *testing.T) {
	// Two jobs: job 0 returns three mock sets; job 1 errors. After the
	// helper returns the error, all three mock sets must have been Close()d
	// — otherwise the original bug (ForEachJobMergeResults discarding the
	// accumulated slice on a sibling job's failure) would leak survivor
	// streams rooted in the caller's ctx.
	var closeCount atomic.Int32
	mk := func() storage.SearchResultSet { return &closeCountingSet{closed: &closeCount} }

	wantErr := errors.New("boom")
	got, err := collectOrCleanupSearchSets(context.Background(), 2, func(_ context.Context, idx int) ([]storage.SearchResultSet, error) {
		switch idx {
		case 0:
			return []storage.SearchResultSet{mk(), mk(), mk()}, nil
		default:
			return nil, wantErr
		}
	})
	require.ErrorIs(t, err, wantErr)
	require.Nil(t, got)
	assert.Equal(t, int32(3), closeCount.Load(), "every survivor set must be closed when a sibling job fails")
}

func TestCollectOrCleanupSearchSets_NoCloseOnSuccess(t *testing.T) {
	// All jobs succeed — the returned sets must NOT be closed by the helper.
	// The caller is responsible for Close on success; if the helper closed
	// here, the caller would receive zombie sets.
	var closeCount atomic.Int32
	mk := func() storage.SearchResultSet { return &closeCountingSet{closed: &closeCount} }

	got, err := collectOrCleanupSearchSets(context.Background(), 2, func(_ context.Context, idx int) ([]storage.SearchResultSet, error) {
		return []storage.SearchResultSet{mk()}, nil
	})
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, int32(0), closeCount.Load(), "successful sets must not be closed by the helper")
}

func TestCollectOrCleanupSearchSets_AllJobsErrorBeforeOpening(t *testing.T) {
	// No survivors to clean up, but the helper must still surface the error
	// cleanly without panicking on the empty slice.
	wantErr := errors.New("nothing opened")
	got, err := collectOrCleanupSearchSets(context.Background(), 3, func(_ context.Context, _ int) ([]storage.SearchResultSet, error) {
		return nil, wantErr
	})
	require.ErrorIs(t, err, wantErr)
	require.Nil(t, got)
}

// generateBenchmarkSearchValues returns numIngesters slices of valuesPerStream
// sorted strings. dedup controls cross-stream overlap:
//
//   - "disjoint": stream k holds values [k*N, (k+1)*N) — zero overlap; the
//     k-way merge emits k*N unique results.
//   - "half_overlap": each stream shares half its values with its neighbour;
//     overlap region rotates around the streams.
//   - "fully_overlapping": every stream holds the same values 0..N-1; the
//     merge emits N unique results with k-1 duplicates dropped per value.
//
// Values are pre-formatted as zero-padded decimals so alphabetic order
// equals numeric order — no surprises in alpha_asc result ordering.
func generateBenchmarkSearchValues(numIngesters, valuesPerStream int, dedup string) [][]string {
	streams := make([][]string, numIngesters)
	switch dedup {
	case "disjoint":
		for k := 0; k < numIngesters; k++ {
			s := make([]string, valuesPerStream)
			base := k * valuesPerStream
			for i := 0; i < valuesPerStream; i++ {
				s[i] = fmt.Sprintf("v%09d", base+i)
			}
			streams[k] = s
		}
	case "half_overlap":
		// Stream k holds [k*N/2, k*N/2 + N): adjacent streams share their
		// second/first half respectively.
		half := valuesPerStream / 2
		for k := 0; k < numIngesters; k++ {
			s := make([]string, valuesPerStream)
			base := k * half
			for i := 0; i < valuesPerStream; i++ {
				s[i] = fmt.Sprintf("v%09d", base+i)
			}
			streams[k] = s
		}
	case "fully_overlapping":
		shared := make([]string, valuesPerStream)
		for i := 0; i < valuesPerStream; i++ {
			shared[i] = fmt.Sprintf("v%09d", i)
		}
		for k := 0; k < numIngesters; k++ {
			// Hand each ingester its own slice header so an accidental
			// in-place mutation by one consumer can't poison the others.
			s := make([]string, valuesPerStream)
			copy(s, shared)
			streams[k] = s
		}
	default:
		panic("generateBenchmarkSearchValues: unknown dedup " + dedup)
	}
	return streams
}

// runDistributorSearchBenchmark drives ds[0].SearchLabelValues b.N times,
// draining every result set fully. The hook closure reads from prebuilt so
// per-iteration cost stays inside the timed loop.
func runDistributorSearchBenchmark(b *testing.B, ds *Distributor, hints *storage.SearchHints, name string) {
	ctx := user.InjectOrgID(context.Background(), "user-1")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rs := ds.SearchLabelValues(ctx, 0, model.Latest, name, nil, hints, nil)
		for rs.Next() {
			_ = rs.At()
		}
		if err := rs.Err(); err != nil {
			b.Fatal(err)
		}
		rs.Close()
	}
}

// BenchmarkDistributor_SearchLabelValues exercises the distributor's
// fan-out + cross-replica MergeSearchResultSets merge against mock
// ingesters returning prebuilt SearchResultBatches. The mock-ingester
// hooks are populated outside the timed loop so per-iteration cost
// reflects the merge + adapter cost, not the data generation.
func BenchmarkDistributor_SearchLabelValues(b *testing.B) {
	type benchCase struct {
		numIngesters    int
		valuesPerStream int
		dedup           string
		ordering        storage.Ordering
	}

	cases := []benchCase{
		{3, 1000, "disjoint", storage.OrderByValueAsc},
		{3, 1000, "half_overlap", storage.OrderByValueAsc},
		{3, 1000, "fully_overlapping", storage.OrderByValueAsc},
		{3, 10_000, "disjoint", storage.OrderByValueAsc},
		{3, 10_000, "half_overlap", storage.OrderByValueAsc},
		{3, 10_000, "fully_overlapping", storage.OrderByValueAsc},
		{5, 10_000, "disjoint", storage.OrderByValueAsc},
		{5, 10_000, "half_overlap", storage.OrderByValueAsc},
		{5, 10_000, "fully_overlapping", storage.OrderByValueAsc},
		// Score-desc swaps the heap comparator; same data, different cost.
		{3, 10_000, "half_overlap", storage.OrderByScoreDesc},
	}

	// Group by numIngesters so prepare() only runs once per ring topology.
	for _, numIngesters := range []int{3, 5} {
		var (
			batchesByIngester [][]*client.SearchResultBatch
			lastIngesterCount int
		)
		ds, _, _, _ := prepare(b, prepConfig{
			numDistributors:   1,
			numIngesters:      numIngesters,
			happyIngesters:    numIngesters,
			replicationFactor: 1,
			searchLabelValuesHook: func(ingesterIdx int, _ *client.SearchLabelValuesRequest) []*client.SearchResultBatch {
				if ingesterIdx >= lastIngesterCount {
					return nil
				}
				return batchesByIngester[ingesterIdx]
			},
		})

		for _, c := range cases {
			if c.numIngesters != numIngesters {
				continue
			}
			c := c
			streams := generateBenchmarkSearchValues(c.numIngesters, c.valuesPerStream, c.dedup)
			batchesByIngester = make([][]*client.SearchResultBatch, c.numIngesters)
			for k, vals := range streams {
				batchesByIngester[k] = makeSearchBatches(vals)
			}
			lastIngesterCount = c.numIngesters

			name := fmt.Sprintf("ingesters=%d/values=%d/dedup=%s/order=%s",
				c.numIngesters, c.valuesPerStream, c.dedup, orderingShortName(c.ordering))
			b.Run(name, func(b *testing.B) {
				hints := &storage.SearchHints{OrderBy: c.ordering, Limit: c.numIngesters * c.valuesPerStream}
				runDistributorSearchBenchmark(b, ds[0], hints, "env")
			})
		}
	}
}

// BenchmarkDistributor_SearchLabelNames mirrors the SearchLabelValues
// benchmark with the label-names RPC. Label-name cardinality is small in
// practice so valuesPerStream stays modest; the merge cost characteristic
// is the same shape.
func BenchmarkDistributor_SearchLabelNames(b *testing.B) {
	type benchCase struct {
		numIngesters    int
		valuesPerStream int
		dedup           string
	}
	cases := []benchCase{
		{3, 100, "disjoint"},
		{3, 100, "half_overlap"},
		{3, 100, "fully_overlapping"},
		{3, 1000, "disjoint"},
		{3, 1000, "fully_overlapping"},
	}

	var (
		batchesByIngester [][]*client.SearchResultBatch
	)
	ds, _, _, _ := prepare(b, prepConfig{
		numDistributors:   1,
		numIngesters:      3,
		happyIngesters:    3,
		replicationFactor: 1,
		searchLabelNamesHook: func(ingesterIdx int, _ *client.SearchLabelNamesRequest) []*client.SearchResultBatch {
			if ingesterIdx >= len(batchesByIngester) {
				return nil
			}
			return batchesByIngester[ingesterIdx]
		},
	})

	for _, c := range cases {
		c := c
		streams := generateBenchmarkSearchValues(c.numIngesters, c.valuesPerStream, c.dedup)
		batchesByIngester = make([][]*client.SearchResultBatch, c.numIngesters)
		for k, vals := range streams {
			batchesByIngester[k] = makeSearchBatches(vals)
		}

		name := fmt.Sprintf("ingesters=%d/values=%d/dedup=%s", c.numIngesters, c.valuesPerStream, c.dedup)
		b.Run(name, func(b *testing.B) {
			ctx := user.InjectOrgID(context.Background(), "user-1")
			hints := &storage.SearchHints{OrderBy: storage.OrderByValueAsc, Limit: c.numIngesters * c.valuesPerStream}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rs := ds[0].SearchLabelNames(ctx, 0, model.Latest, nil, hints, nil)
				for rs.Next() {
					_ = rs.At()
				}
				if err := rs.Err(); err != nil {
					b.Fatal(err)
				}
				rs.Close()
			}
		})
	}
}

// BenchmarkDistributor_SearchMetricsMetadata mirrors the SearchLabelValues
// benchmark with the metadata RPC, plus a limit of 100 and a 100k-name case.
func BenchmarkDistributor_SearchMetricsMetadata(b *testing.B) {
	params, err := streaminglabelvalues.NewParams([]string{"v"}, true, streaminglabelvalues.FuzzAlgSubstring, 0)
	require.NoError(b, err)

	for _, numIngesters := range []int{3, 5} {
		var batchesByIngester [][]*client.SearchResultBatch
		ds, _, _, _ := prepare(b, prepConfig{
			numDistributors:   1,
			numIngesters:      numIngesters,
			happyIngesters:    numIngesters,
			replicationFactor: 1,
			searchMetricsMetadataHook: func(ingesterIdx int, _ *client.SearchMetricsMetadataRequest) ([]*client.SearchResultBatch, error) {
				return batchesByIngester[ingesterIdx], nil
			},
		})

		for _, namesPerIngester := range []int{1000, 10_000, 100_000} {
			for _, dedup := range []string{"disjoint", "half_overlap", "fully_overlapping"} {
				streams := generateBenchmarkSearchValues(numIngesters, namesPerIngester, dedup)
				batchesByIngester = make([][]*client.SearchResultBatch, numIngesters)
				for k, names := range streams {
					batchesByIngester[k] = makeSearchBatches(names)
				}

				for _, limit := range []int{100, 0} {
					limitName := strconv.Itoa(limit)
					if limit == 0 {
						limitName = "none"
					}
					name := fmt.Sprintf("ingesters=%d/names=%d/dedup=%s/limit=%s", numIngesters, namesPerIngester, dedup, limitName)
					b.Run(name, func(b *testing.B) {
						ctx := user.InjectOrgID(context.Background(), "user-1")
						hints := &storage.SearchHints{OrderBy: storage.OrderByValueAsc, Limit: limit}
						b.ReportAllocs()
						for b.Loop() {
							rs := ds[0].SearchMetricsMetadata(ctx, params, hints)
							for rs.Next() {
								_ = rs.At()
							}
							if err := rs.Err(); err != nil {
								b.Fatal(err)
							}
							if err := rs.Close(); err != nil {
								b.Fatal(err)
							}
						}
					})
				}
			}
		}
	}
}

func orderingShortName(o storage.Ordering) string {
	switch o {
	case storage.OrderByValueAsc:
		return "alpha_asc"
	case storage.OrderByValueDesc:
		return "alpha_desc"
	case storage.OrderByScoreDesc:
		return "score_desc"
	default:
		return "unknown"
	}
}

func TestIngesterSearchResultSet_CursorApplied(t *testing.T) {
	results := []client.SearchResultBatch_Result{{Value: "c", Score: 1.0}}
	cases := map[string]struct {
		cursorSent bool
		batches    []*client.SearchResultBatch
		want       []string
		wantErr    error
	}{
		"cursor applied": {
			cursorSent: true,
			batches:    []*client.SearchResultBatch{{Results: results, CursorApplied: true}},
			want:       []string{"c"},
		},
		"cursor not applied": {
			cursorSent: true,
			batches:    []*client.SearchResultBatch{{Results: results}},
			wantErr:    errSearchCursorNotApplied,
		},
		"cursor not applied after a warning-only batch": {
			cursorSent: true,
			batches:    []*client.SearchResultBatch{{Warnings: []string{"w"}}, {Results: results}},
			wantErr:    errSearchCursorNotApplied,
		},
		// An empty first page means that every later page is empty too.
		"cursor not applied to an empty response": {
			cursorSent: true,
			batches:    []*client.SearchResultBatch{{Warnings: []string{"w"}}},
		},
		"no cursor": {
			batches: []*client.SearchResultBatch{{Results: results}},
			want:    []string{"c"},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			rs := newIngesterSearchResultSet(&mockSearchStream{batches: tc.batches}, tc.cursorSent, "ingester-1", log.NewNopLogger(), nil, nil)
			var got []string
			for rs.Next() {
				got = append(got, rs.At().Value)
			}
			if tc.wantErr != nil {
				require.ErrorIs(t, rs.Err(), tc.wantErr)
			} else {
				require.NoError(t, rs.Err())
			}
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestIngesterSearchResultSet_CursorNotAppliedCancelsStream(t *testing.T) {
	streamCtx, streamCancel := context.WithCancelCause(t.Context())
	dscCtx, dscCancel := context.WithCancelCause(t.Context())
	stream := &mockSearchStream{batches: []*client.SearchResultBatch{
		{Results: []client.SearchResultBatch_Result{{Value: "c", Score: 1.0}}},
	}}
	var logs bytes.Buffer
	rs := newIngesterSearchResultSet(stream, true, "ingester-1", log.NewLogfmtLogger(&logs), streamCancel, dscCancel)

	require.False(t, rs.Next())
	// The HTTP client receives the error, so only the log names the instance.
	require.EqualError(t, rs.Err(), errSearchCursorNotApplied.Error())
	require.Equal(t, `level=warn msg="ingester ignored the search cursor" instance=ingester-1`+"\n", logs.String())
	require.ErrorIs(t, context.Cause(streamCtx), errSearchCursorNotApplied)
	require.NoError(t, dscCtx.Err())

	require.NoError(t, rs.Close())
	require.Error(t, dscCtx.Err())
}

// TestIngesterSearchResultSet_CursorNotAppliedWhilePrefetchCloses runs the cursor check on the prefetch goroutine
// while Close runs on the test goroutine, as the k-way merge does. Run it with -race.
func TestIngesterSearchResultSet_CursorNotAppliedWhilePrefetchCloses(t *testing.T) {
	_, streamCancel := context.WithCancelCause(t.Context())
	dscCtx, dscCancel := context.WithCancelCause(t.Context())
	stream := &mockSearchStream{batches: []*client.SearchResultBatch{
		{Results: []client.SearchResultBatch_Result{{Value: "c", Score: 1.0}}},
	}}
	rs := mimirstorage.NewConcurrentSearchResultSet(t.Context(), newIngesterSearchResultSet(stream, true, "ingester-1", log.NewNopLogger(), streamCancel, dscCancel), 1)

	require.NoError(t, rs.Close())
	require.False(t, rs.Next())
	require.ErrorIs(t, rs.Err(), errSearchCursorNotApplied)
	require.Error(t, dscCtx.Err())
}

// TestDistributor_SearchCursor checks that the distributor sends the cursor of
// a search without terms, and fails the search when an ingester does not apply
// it.
func TestDistributor_SearchCursor(t *testing.T) {
	params, err := streaminglabelvalues.NewParams(nil, true, streaminglabelvalues.FuzzAlgSubsequence, 0)
	require.NoError(t, err)
	params, err = params.WithCursor("b", 0)
	require.NoError(t, err)

	for _, labelNames := range []bool{true, false} {
		for _, applied := range []bool{true, false} {
			t.Run(fmt.Sprintf("labelNames=%t/applied=%t", labelNames, applied), func(t *testing.T) {
				var (
					mtx     sync.Mutex
					filters []*client.SearchFilter
				)
				record := func(filter *client.SearchFilter) []*client.SearchResultBatch {
					mtx.Lock()
					filters = append(filters, filter)
					mtx.Unlock()
					return []*client.SearchResultBatch{{
						Results:       []client.SearchResultBatch_Result{{Value: "c", Score: 1.0}},
						CursorApplied: applied,
					}}
				}
				ds, _, _, _ := prepare(t, prepConfig{
					numDistributors:   1,
					numIngesters:      2,
					happyIngesters:    2,
					replicationFactor: 1,
					searchLabelNamesHook: func(_ int, req *client.SearchLabelNamesRequest) []*client.SearchResultBatch {
						return record(req.Filter)
					},
					searchLabelValuesHook: func(_ int, req *client.SearchLabelValuesRequest) []*client.SearchResultBatch {
						return record(req.Filter)
					},
				})
				ctx := user.InjectOrgID(t.Context(), "user-1")
				var rs storage.SearchResultSet
				if labelNames {
					rs = ds[0].SearchLabelNames(ctx, model.Earliest, model.Latest, params, &storage.SearchHints{Limit: 10}, nil)
				} else {
					rs = ds[0].SearchLabelValues(ctx, model.Earliest, model.Latest, "job", params, &storage.SearchHints{Limit: 10}, nil)
				}
				defer rs.Close()
				var got []string
				for rs.Next() {
					got = append(got, rs.At().Value)
				}
				if applied {
					require.NoError(t, rs.Err())
					assert.Equal(t, []string{"c"}, got)
				} else {
					require.ErrorIs(t, rs.Err(), errSearchCursorNotApplied)
				}
				mtx.Lock()
				defer mtx.Unlock()
				require.Len(t, filters, 2)
				for _, filter := range filters {
					require.NotNil(t, filter)
					assert.Equal(t, "b", filter.ResumeAfter)
					assert.Empty(t, filter.Terms)
				}
			})
		}
	}
}

// TestDistributor_SearchMetricsMetadata_Cursor checks that the distributor sends the cursor of a metadata search, and
// fails the search when an ingester does not apply it.
func TestDistributor_SearchMetricsMetadata_Cursor(t *testing.T) {
	params, err := streaminglabelvalues.NewParams([]string{"a"}, true, streaminglabelvalues.FuzzAlgSubstring, 0)
	require.NoError(t, err)
	params, err = params.WithCursor("a1", 0)
	require.NoError(t, err)

	for _, applied := range []bool{true, false} {
		t.Run(fmt.Sprintf("applied=%t", applied), func(t *testing.T) {
			var (
				mtx     sync.Mutex
				filters []*client.SearchFilter
			)
			ds, _, _, _ := prepare(t, prepConfig{
				numDistributors:   1,
				numIngesters:      2,
				happyIngesters:    2,
				replicationFactor: 1,
				searchMetricsMetadataHook: func(_ int, req *client.SearchMetricsMetadataRequest) ([]*client.SearchResultBatch, error) {
					mtx.Lock()
					filters = append(filters, req.Filter)
					mtx.Unlock()
					return []*client.SearchResultBatch{{
						Results:       []client.SearchResultBatch_Result{{Value: "a2", Score: 1.0}},
						CursorApplied: applied,
					}}, nil
				},
			})
			rs := ds[0].SearchMetricsMetadata(user.InjectOrgID(t.Context(), "user-1"), params, &storage.SearchHints{OrderBy: storage.OrderByValueAsc, Limit: 10})
			defer func() { require.NoError(t, rs.Close()) }()
			var got []string
			for rs.Next() {
				got = append(got, rs.At().Value)
			}
			if applied {
				require.NoError(t, rs.Err())
				assert.Equal(t, []string{"a2"}, got)
			} else {
				require.ErrorIs(t, rs.Err(), errSearchCursorNotApplied)
			}
			mtx.Lock()
			defer mtx.Unlock()
			require.Len(t, filters, 2)
			for _, filter := range filters {
				require.NotNil(t, filter)
				assert.Equal(t, "a1", filter.ResumeAfter)
			}
		})
	}
}
