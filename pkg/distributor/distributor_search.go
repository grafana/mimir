// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/concurrency"
	"github.com/grafana/dskit/ring"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ingester_client "github.com/grafana/mimir/pkg/ingester/client"
	mimirstorage "github.com/grafana/mimir/pkg/storage"
	"github.com/grafana/mimir/pkg/streaminglabelvalues"
	"github.com/grafana/mimir/pkg/util/spanlogger"
)

type searchWarning string

func (w searchWarning) Error() string { return string(w) }

// ingesterSearchPrefetchBuffer sizes the per-replica prefetch channel to
// match pkg/ingester.searchBatchSize — kept as a literal to avoid pulling
// pkg/ingester into the distributor's import graph.
const ingesterSearchPrefetchBuffer = 256

// SearchLabelNames fans the search RPC out across the quorum-many ingesters,
// wraps each open stream in a prefetcher, and returns a k-way streaming
// merger. Per-replica memory is bounded (prefetch channel + one in-flight
// wire batch); the merger does not re-score. params is converted to the
// wire SearchFilter via paramsToProto; hints.Filter is not read here, only
// hints.OrderBy and hints.Limit at the merge layer.
func (d *Distributor) SearchLabelNames(
	ctx context.Context,
	from, to model.Time,
	params *streaminglabelvalues.Params,
	hints *storage.SearchHints,
	matchers []*labels.Matcher,
) storage.SearchResultSet {
	replicationSets, err := d.getIngesterReplicationSetsForQuery(ctx, from, to, time.Now(), matchers)
	if err != nil {
		return storage.ErrSearchResultSet(err)
	}
	req, err := buildSearchLabelNamesRequest(from, to, params, hints, matchers)
	if err != nil {
		return storage.ErrSearchResultSet(err)
	}
	sources, err := d.openIngesterSearchStreams(ctx, replicationSets, req.Filter.GetResumeAfter() != "", func(rpcCtx context.Context, c ingester_client.IngesterClient) (searchStream, error) {
		return c.SearchLabelNames(rpcCtx, req)
	})
	if err != nil {
		return storage.ErrSearchResultSet(err)
	}
	return storage.MergeSearchResultSets(sources, hints)
}

// SearchLabelValues mirrors SearchLabelNames; the wire request additionally
// carries the label name whose values are being searched.
func (d *Distributor) SearchLabelValues(
	ctx context.Context,
	from, to model.Time,
	name string,
	params *streaminglabelvalues.Params,
	hints *storage.SearchHints,
	matchers []*labels.Matcher,
) storage.SearchResultSet {
	replicationSets, err := d.getIngesterReplicationSetsForQuery(ctx, from, to, time.Now(), matchers)
	if err != nil {
		return storage.ErrSearchResultSet(err)
	}
	req, err := buildSearchLabelValuesRequest(from, to, name, params, hints, matchers)
	if err != nil {
		return storage.ErrSearchResultSet(err)
	}
	sources, err := d.openIngesterSearchStreams(ctx, replicationSets, req.Filter.GetResumeAfter() != "", func(rpcCtx context.Context, c ingester_client.IngesterClient) (searchStream, error) {
		return c.SearchLabelValues(rpcCtx, req)
	})
	if err != nil {
		return storage.ErrSearchResultSet(err)
	}
	return storage.MergeSearchResultSets(sources, hints)
}

// errSearchCursorNotApplied fails a cursor search when an ingester returns
// results without applying the cursor. Such an ingester ignores resume_after
// and returns the first page again.
var errSearchCursorNotApplied = errors.New("an ingester ignored the search cursor, possibly because it runs an older version")

// errMetadataSearchUnsupported wraps the Unimplemented error of an ingester
// that predates the SearchMetricsMetadata RPC.
var errMetadataSearchUnsupported = errors.New("an ingester does not support metric metadata search, possibly because it runs an older version")

// SearchMetricsMetadata fans the metadata search RPC out to the same
// ingesters as MetricsMetadata, because metric metadata has no time range
// and no series to match.
//
// An ingester that predates the RPC fails the search: it reports
// Unimplemented on the first Recv, after the quorum counted it as a success,
// and a partial list of metric names would look complete.
func (d *Distributor) SearchMetricsMetadata(
	ctx context.Context,
	params *streaminglabelvalues.Params,
	hints *storage.SearchHints,
) storage.SearchResultSet {
	spanLog, ctx := spanlogger.New(ctx, d.log, tracer, "Distributor.SearchMetricsMetadata")
	fail := func(err error) storage.SearchResultSet {
		spanLog.Error(err)
		spanLog.Finish()
		return storage.ErrSearchResultSet(err)
	}

	req, err := buildSearchMetricsMetadataRequest(params, hints)
	if err != nil {
		return fail(err)
	}
	// model.Earliest is clamped to the ingester lookback, so compartment epochs that ended before it are not queried.
	replicationSets, err := d.getIngesterReplicationSetsForQuery(ctx, model.Earliest, model.Latest, time.Now(), nil)
	if err != nil {
		return fail(err)
	}
	spanLog.SetTag("replication_sets", len(replicationSets))
	sources, err := d.openIngesterSearchStreams(ctx, replicationSets, req.Filter.GetResumeAfter() != "", func(rpcCtx context.Context, c ingester_client.IngesterClient) (searchStream, error) {
		return c.SearchMetricsMetadata(rpcCtx, req)
	})
	if err != nil {
		return fail(wrapMetadataSearchError(err))
	}
	return &metadataSearchResultSet{rs: storage.MergeSearchResultSets(sources, hints), spanLog: spanLog}
}

// metadataSearchResultSet keeps the span of SearchMetricsMetadata open until
// Close, because the caller reads the ingester streams after
// SearchMetricsMetadata returns.
//
// It does not embed storage.SearchResultSet, because a microbenchmark showed
// that At promoted from an embedded interface costs more per result than an
// explicit At.
type metadataSearchResultSet struct {
	rs      storage.SearchResultSet
	spanLog *spanlogger.SpanLogger
	results int
	closed  bool
	// err is the error of the search, which Close reads before it cancels the
	// streams.
	err error
}

func (s *metadataSearchResultSet) Next() bool {
	if !s.rs.Next() {
		return false
	}
	s.results++
	return true
}

func (s *metadataSearchResultSet) At() storage.SearchResult { return s.rs.At() }

func (s *metadataSearchResultSet) Warnings() annotations.Annotations { return s.rs.Warnings() }

func (s *metadataSearchResultSet) Err() error {
	if s.closed {
		return s.err
	}
	return wrapMetadataSearchError(s.rs.Err())
}

// Close keeps the error that Err returns before it closes the streams. A
// stream that Close cancels can report the cancellation, which is not an error
// of the search.
func (s *metadataSearchResultSet) Close() error {
	if s.closed {
		return s.rs.Close()
	}
	s.err = s.Err()
	s.closed = true
	s.spanLog.SetTag("results", s.results)
	if s.err != nil {
		s.spanLog.Error(s.err)
	}
	err := s.rs.Close()
	s.spanLog.Finish()
	return err
}

func wrapMetadataSearchError(err error) error {
	if !hasUnimplementedStatus(err) {
		return err
	}
	return fmt.Errorf("%w: %w", errMetadataSearchUnsupported, err)
}

// hasUnimplementedStatus reports whether any error in the tree of err has the
// gRPC code Unimplemented. grpcutil.ErrorToStatusCode reads only the first
// status in the tree, so in an errors.Join an earlier status hides a later one.
func hasUnimplementedStatus(err error) bool {
	if gs, ok := err.(interface{ GRPCStatus() *status.Status }); ok {
		if st := gs.GRPCStatus(); st != nil && st.Code() == codes.Unimplemented {
			return true
		}
	}
	switch e := err.(type) {
	case interface{ Unwrap() error }:
		return hasUnimplementedStatus(e.Unwrap())
	case interface{ Unwrap() []error }:
		for _, inner := range e.Unwrap() {
			if hasUnimplementedStatus(inner) {
				return true
			}
		}
	}
	return false
}

// searchStream is the Recv surface shared by Ingester_SearchLabelNamesClient,
// Ingester_SearchLabelValuesClient and Ingester_SearchMetricsMetadataClient.
type searchStream interface {
	Recv() (*ingester_client.SearchResultBatch, error)
}

// openIngesterSearchStreams fans the open-stream call across the quorum-many
// ingesters and returns each as a pre-fetching SearchResultSet. cursorSent
// tells each result set that the request carries a cursor.
//
// Critical lifecycle invariant: survivor streams MUST be rooted in the
// caller's ctx, not in any context owned by ring.DoUntilQuorum or
// concurrency.ForEachJob — both helpers cancel their internal contexts on
// return, and a cancelled ctx racing the prefetcher's
// `select { case ch <- r: case <-ctx.Done() }` can silently drop values.
// Close() on the returned set cancels the per-stream ctx (terminating the
// gRPC RPC) AND signals DoUntilQuorum's CancelCauseFunc (resource tracking
// — failing to call it leaks).
//
// Cross-set cleanup: ForEachJob short-circuits on the first job error and
// never returns accumulated results. Survivor streams opened by earlier
// jobs would otherwise leak (their context is the caller's, so ForEachJob's
// internal cancellation does not reach them). The deferred cleanup closes
// anything we have already collected when the function returns an error.
//
// We do not use ring.DoMultiUntilQuorumWithoutSuccessfulContextCancellation
// (as pkg/distributor/query.go does) because it drops the per-set result
// slice when a sibling set errors, with no cleanup hook — which would leak
// the gRPC streams rooted in the caller's ctx. ForEachJob plus a per-set
// DoUntilQuorum plus collectOrCleanupSearchSets gives us the cross-set
// teardown the multi variant lacks.
func (d *Distributor) openIngesterSearchStreams(
	ctx context.Context,
	replicationSets []ring.ReplicationSet,
	cursorSent bool,
	open func(rpcCtx context.Context, c ingester_client.IngesterClient) (searchStream, error),
) ([]storage.SearchResultSet, error) {
	quorumConfig := d.queryQuorumConfigForReplicationSets(ctx, replicationSets)

	wrappedF := func(_ context.Context, ingester *ring.InstanceDesc, dscCancel context.CancelCauseFunc) (storage.SearchResultSet, error) {
		client, err := d.ingesterPool.GetClientForInstance(*ingester)
		if err != nil {
			dscCancel(err)
			return nil, err
		}
		// Survivor streams must root in the caller's ctx — see godoc.
		streamCtx, streamCancel := context.WithCancelCause(ctx)
		stream, err := open(streamCtx, client.(ingester_client.IngesterClient))
		if err != nil {
			streamCancel(err)
			dscCancel(err)
			return nil, err
		}
		// Embed the two cancel funcs directly on the result-set struct so
		// the per-ingester closure that used to capture them no longer
		// allocates.
		inner := newIngesterSearchResultSet(stream, cursorSent, ingester.Id, d.log, streamCancel, dscCancel)
		return mimirstorage.NewConcurrentSearchResultSet(ctx, inner, ingesterSearchPrefetchBuffer), nil
	}

	cleanup := func(rs storage.SearchResultSet) {
		_ = rs.Close()
	}

	return collectOrCleanupSearchSets(ctx, len(replicationSets), func(jobCtx context.Context, idx int) ([]storage.SearchResultSet, error) {
		return ring.DoUntilQuorumWithoutSuccessfulContextCancellation(jobCtx, replicationSets[idx], quorumConfig, wrappedF, cleanup)
	})
}

// collectOrCleanupSearchSets runs n jobs in parallel via concurrency.ForEachJob,
// accumulating each job's returned SearchResultSets into a single slice. On
// success it returns the merged slice; if any job errors, every SearchResultSet
// accumulated from already-completed jobs is Close()d before the error returns
// to the caller — preventing stranded gRPC streams when one fan-out branch
// fails after another has already opened streams rooted in the caller's ctx.
func collectOrCleanupSearchSets(
	ctx context.Context,
	n int,
	runJob func(jobCtx context.Context, idx int) ([]storage.SearchResultSet, error),
) ([]storage.SearchResultSet, error) {
	var (
		sourcesMx sync.Mutex
		sources   []storage.SearchResultSet
		succeeded bool
	)
	defer func() {
		if succeeded {
			return
		}
		for _, rs := range sources {
			_ = rs.Close()
		}
	}()

	err := concurrency.ForEachJob(ctx, n, 0, func(jobCtx context.Context, idx int) error {
		sets, jobErr := runJob(jobCtx, idx)
		if jobErr != nil {
			return jobErr
		}
		sourcesMx.Lock()
		sources = append(sources, sets...)
		sourcesMx.Unlock()
		return nil
	})
	if err != nil {
		return nil, err
	}
	succeeded = true
	return sources, nil
}

// ingesterSearchResultSet adapts an ingester search stream client to
// storage.SearchResultSet. Per-batch Warnings accumulate across the full
// stream, including warning-only trailer batches. Not safe for concurrent
// use, except that Close can run while Next runs: the prefetching wrapper
// closes its child before the producer goroutine exits. So the cancel funcs
// never change after construction. cancel runs on Close to tear down the RPC.
//
// When cursorSent is true, a batch with results and without CursorApplied
// fails the result set with errSearchCursorNotApplied, and logs instance. The
// error does not name instance, because the HTTP client receives it.
type ingesterSearchResultSet struct {
	stream       searchStream
	cursorSent   bool
	instance     string
	logger       log.Logger
	streamCancel context.CancelCauseFunc
	dscCancel    context.CancelCauseFunc

	batch *ingester_client.SearchResultBatch
	idx   int
	cur   storage.SearchResult

	warnings annotations.Annotations
	err      error
	done     bool
}

// newIngesterSearchResultSet requires streamCancel and dscCancel to
// either both be non-nil (the production path: see
// openIngesterSearchStreams above) or both be nil (the in-process test
// path, where there's no gRPC stream or ring resource to release).
// Close uses streamCancel as the guard for both, so a mismatched pair
// would NPE on Close.
func newIngesterSearchResultSet(stream searchStream, cursorSent bool, instance string, logger log.Logger, streamCancel, dscCancel context.CancelCauseFunc) *ingesterSearchResultSet {
	return &ingesterSearchResultSet{stream: stream, cursorSent: cursorSent, instance: instance, logger: logger, streamCancel: streamCancel, dscCancel: dscCancel}
}

// Next advances and caches the result in s.cur so At is idempotent (the
// SearchResultSet contract requires multiple At calls between Next calls
// to return the same value).
func (s *ingesterSearchResultSet) Next() bool {
	if s.done || s.err != nil {
		return false
	}
	if s.batch != nil && s.idx < len(s.batch.Results) {
		r := s.batch.Results[s.idx]
		s.cur = storage.SearchResult{Value: r.Value, Score: r.Score}
		s.idx++
		return true
	}
	for {
		batch, err := s.stream.Recv()
		if errors.Is(err, io.EOF) {
			s.done = true
			return false
		}
		if err != nil {
			s.err = err
			return false
		}
		for _, w := range batch.Warnings {
			s.warnings.Add(searchWarning(w))
		}
		if len(batch.Results) > 0 {
			if s.cursorSent && !batch.CursorApplied {
				level.Warn(s.logger).Log("msg", "ingester ignored the search cursor", "instance", s.instance)
				s.err = errSearchCursorNotApplied
				if s.streamCancel != nil {
					s.streamCancel(errSearchCursorNotApplied)
				}
				return false
			}
			s.batch = batch
			s.cur = storage.SearchResult{Value: batch.Results[0].Value, Score: batch.Results[0].Score}
			s.idx = 1
			return true
		}
		// Warning-only batch — keep pulling.
	}
}

func (s *ingesterSearchResultSet) At() storage.SearchResult { return s.cur }

func (s *ingesterSearchResultSet) Warnings() annotations.Annotations { return s.warnings }
func (s *ingesterSearchResultSet) Err() error                        { return s.err }
func (s *ingesterSearchResultSet) Close() error {
	if s.streamCancel != nil {
		s.streamCancel(nil)
		s.dscCancel(nil)
	}
	return nil
}

func buildSearchLabelNamesRequest(from, to model.Time, params *streaminglabelvalues.Params, hints *storage.SearchHints, matchers []*labels.Matcher) (*ingester_client.SearchLabelNamesRequest, error) {
	wireMatchers, err := ingester_client.ToLabelMatchers(matchers)
	if err != nil {
		return nil, err
	}
	filter, err := paramsToProto(params)
	if err != nil {
		return nil, err
	}
	req := &ingester_client.SearchLabelNamesRequest{
		StartTimestampMs: int64(from),
		EndTimestampMs:   int64(to),
		Matchers:         wireMatchers,
		Filter:           filter,
		Ordering:         orderingToProto(hints),
	}
	if hints != nil {
		req.Limit = int64(hints.Limit)
	}
	return req, nil
}

func buildSearchLabelValuesRequest(from, to model.Time, name string, params *streaminglabelvalues.Params, hints *storage.SearchHints, matchers []*labels.Matcher) (*ingester_client.SearchLabelValuesRequest, error) {
	wireMatchers, err := ingester_client.ToLabelMatchers(matchers)
	if err != nil {
		return nil, err
	}
	filter, err := paramsToProto(params)
	if err != nil {
		return nil, err
	}
	req := &ingester_client.SearchLabelValuesRequest{
		Name:             name,
		StartTimestampMs: int64(from),
		EndTimestampMs:   int64(to),
		Matchers:         wireMatchers,
		Filter:           filter,
		Ordering:         orderingToProto(hints),
	}
	if hints != nil {
		req.Limit = int64(hints.Limit)
	}
	return req, nil
}

// buildSearchMetricsMetadataRequest rejects a request that every ingester
// rejects for its terms, fuzz algorithm, ordering or limit, so that such a
// request does not fan out.
func buildSearchMetricsMetadataRequest(params *streaminglabelvalues.Params, hints *storage.SearchHints) (*ingester_client.SearchMetricsMetadataRequest, error) {
	if params == nil || (len(params.Terms) == 0 && params.Expression() == "") {
		return nil, errors.New("metric metadata search requires search terms or an expression")
	}
	if params.FuzzAlg != streaminglabelvalues.FuzzAlgSubstring {
		return nil, fmt.Errorf("metric metadata search requires the substring fuzz algorithm, got fuzz algorithm %d", params.FuzzAlg)
	}
	if params.HasTermContaining("\n") {
		return nil, errors.New("a metric metadata search term must not contain a newline")
	}
	ordering, err := metadataOrderingToProto(hints)
	if err != nil {
		return nil, err
	}
	if hints != nil && hints.Limit < 0 {
		return nil, fmt.Errorf("metric metadata search limit must be >= 0, got %d", hints.Limit)
	}
	req := &ingester_client.SearchMetricsMetadataRequest{
		Filter: &ingester_client.SearchFilter{
			Terms:           params.Terms,
			Expression:      params.Expression(),
			CaseInsensitive: !params.CaseSensitive,
			FuzzAlg:         ingester_client.FUZZ_ALG_SUBSTRING,
			FuzzThreshold:   int32(params.FuzzThreshold),
			ResumeAfter:     params.ResumeAfter,
			ScoreAfter:      params.ScoreAfter,
		},
		Ordering: ordering,
	}
	if hints != nil {
		req.Limit = int64(hints.Limit)
	}
	return req, nil
}

// paramsToProto returns nil for nil Params and for Params with no terms, no
// expression and no cursor — the ingester treats a nil filter as accept-all.
// A cursor search can have no terms, so the cursor alone also gets a filter.
// An unknown FuzzAlg is an error, so that an algorithm with no wire value is
// not sent as subsequence.
func paramsToProto(p *streaminglabelvalues.Params) (*ingester_client.SearchFilter, error) {
	if p == nil || (len(p.Terms) == 0 && p.Expression() == "" && p.ResumeAfter == "") {
		return nil, nil
	}
	wf := &ingester_client.SearchFilter{
		Terms:           p.Terms,
		Expression:      p.Expression(),
		CaseInsensitive: !p.CaseSensitive,
		FuzzThreshold:   int32(p.FuzzThreshold),
		ResumeAfter:     p.ResumeAfter,
		ScoreAfter:      p.ScoreAfter,
	}
	switch p.FuzzAlg {
	case streaminglabelvalues.FuzzAlgJaroWinkler:
		wf.FuzzAlg = ingester_client.FUZZ_ALG_JARO_WINKLER
	case streaminglabelvalues.FuzzAlgSubstringLeft:
		wf.FuzzAlg = ingester_client.FUZZ_ALG_SUBSTRING_LEFT
	case streaminglabelvalues.FuzzAlgSubstring:
		wf.FuzzAlg = ingester_client.FUZZ_ALG_SUBSTRING
	case streaminglabelvalues.FuzzAlgSubsequence:
		wf.FuzzAlg = ingester_client.FUZZ_ALG_SUBSEQUENCE
	default:
		return nil, fmt.Errorf("unknown fuzz algorithm %d", p.FuzzAlg)
	}
	return wf, nil
}

// orderingToProto defaults nil hints to ORDER_BY_VALUE_ASC
func orderingToProto(hints *storage.SearchHints) ingester_client.SearchOrdering {
	if hints == nil {
		return ingester_client.ORDER_BY_VALUE_ASC
	}
	switch hints.OrderBy {
	case storage.OrderByValueDesc:
		return ingester_client.ORDER_BY_VALUE_DESC
	case storage.OrderByScoreDesc:
		return ingester_client.ORDER_BY_SCORE_DESC
	default:
		return ingester_client.ORDER_BY_VALUE_ASC
	}
}

// metadataOrderingToProto defaults nil hints to ORDER_BY_VALUE_ASC. Unlike
// orderingToProto, it rejects an unknown ordering instead of sending
// ascending order.
func metadataOrderingToProto(hints *storage.SearchHints) (ingester_client.SearchOrdering, error) {
	if hints == nil {
		return ingester_client.ORDER_BY_VALUE_ASC, nil
	}
	switch hints.OrderBy {
	case storage.OrderByValueAsc:
		return ingester_client.ORDER_BY_VALUE_ASC, nil
	case storage.OrderByValueDesc:
		return ingester_client.ORDER_BY_VALUE_DESC, nil
	case storage.OrderByScoreDesc:
		return 0, errors.New("metric metadata search does not support score order, because every match scores 1.0")
	default:
		return 0, fmt.Errorf("unknown search ordering %d", hints.OrderBy)
	}
}
