// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/querier/queryrange/limits.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package querymiddleware

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/cancellation"
	"github.com/grafana/dskit/tenant"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/semaphore"

	apierror "github.com/grafana/mimir/pkg/api/error"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/requestoptions"
	"github.com/grafana/mimir/pkg/util"
	"github.com/grafana/mimir/pkg/util/propagation"
	"github.com/grafana/mimir/pkg/util/spanlogger"
	"github.com/grafana/mimir/pkg/util/validation"
)

var errExecutingParallelQueriesFinished = cancellation.NewErrorf("executing parallel queries finished")

// Limits allows us to specify per-tenant runtime limits on the behavior of
// the query handling code.
type Limits interface {
	// ForUser returns the limits of a tenant.
	ForUser(userID string) validation.EffectiveLimits
}

type limitsMiddleware struct {
	Limits
	next   MetricsQueryHandler
	logger log.Logger
}

// newLimitsMiddleware creates a new MetricsQueryMiddleware that enforces query limits.
func newLimitsMiddleware(l Limits, logger log.Logger) MetricsQueryMiddleware {
	return MetricsQueryMiddlewareFunc(func(next MetricsQueryHandler) MetricsQueryHandler {
		return limitsMiddleware{
			next:   next,
			Limits: l,
			logger: logger,
		}
	})
}

func (l limitsMiddleware) Do(ctx context.Context, r MetricsQueryRequest) (Response, error) {
	log, ctx := spanlogger.New(ctx, l.logger, tracer, "limits")
	defer log.Finish()

	tenantIDs, err := tenant.TenantIDs(ctx)
	if err != nil {
		return nil, apierror.New(apierror.TypeBadData, err.Error())
	}

	// Clamp the time range based on the max query lookback and block retention period.
	blocksRetentionPeriod := validation.LargestPositiveNonZeroDurationPerTenant(tenantIDs, func(userID string) time.Duration { return l.ForUser(userID).CompactorBlocksRetentionPeriod() })
	maxQueryLookback := validation.SmallestPositiveNonZeroDurationPerTenant(tenantIDs, func(userID string) time.Duration { return l.ForUser(userID).MaxQueryLookback() })
	maxLookback := smallestPositiveNonZeroDuration(blocksRetentionPeriod, maxQueryLookback)
	if maxLookback > 0 {
		minStartTime := util.TimeToMillis(time.Now().Add(-maxLookback))

		if r.GetEnd() < minStartTime {
			// The request is fully outside the allowed range, so we can return an
			// empty response.
			level.Debug(log).Log(
				"msg", "skipping the execution of the query because its time range is before the 'max query lookback' or 'blocks retention period' setting",
				"reqStart", util.FormatTimeMillis(r.GetStart()),
				"redEnd", util.FormatTimeMillis(r.GetEnd()),
				"maxQueryLookback", maxQueryLookback,
				"blocksRetentionPeriod", blocksRetentionPeriod)

			return NewEmptyPrometheusResponse(), nil
		}

		if r.GetStart() < minStartTime {
			// Replace the start time in the request.
			level.Debug(log).Log(
				"msg", "the start time of the query has been manipulated because of the 'max query lookback' or 'blocks retention period' setting",
				"original", util.FormatTimeMillis(r.GetStart()),
				"updated", util.FormatTimeMillis(minStartTime),
				"maxQueryLookback", maxQueryLookback,
				"blocksRetentionPeriod", blocksRetentionPeriod)

			r, err = r.WithStartEnd(minStartTime, r.GetEnd())
			if err != nil {
				return nil, apierror.New(apierror.TypeInternal, err.Error())
			}
		}
	}

	// Enforce max query size, in bytes.
	if maxQuerySize := validation.SmallestPositiveNonZeroIntPerTenant(tenantIDs, func(userID string) int { return l.ForUser(userID).MaxQueryExpressionSizeBytes }); maxQuerySize > 0 {
		querySize := len(r.GetQuery())
		if querySize > maxQuerySize {
			return nil, newMaxQueryExpressionSizeBytesError(querySize, maxQuerySize)
		}
	}

	// Enforce the max query length.
	if maxQueryLength := validation.SmallestPositiveNonZeroDurationPerTenant(tenantIDs, func(userID string) time.Duration { return l.ForUser(userID).MaxTotalQueryLength() }); maxQueryLength > 0 {
		// For range queries, use the explicit start/end for backwards compatibility.
		// For instant queries (start == end), use GetMinT/GetMaxT which account for range selectors,
		// subqueries, offsets, and lookback delta, so that queries like [30d:1m] are also checked.
		minT, maxT := r.GetStart(), r.GetEnd()
		if minT == maxT {
			minT, maxT = r.GetMinT(), r.GetMaxT()
		}
		queryLen := timestamp.Time(maxT).Sub(timestamp.Time(minT))
		if queryLen > maxQueryLength {
			return nil, newMaxTotalQueryLengthError(queryLen, maxQueryLength)
		}
	}
	return l.next.Do(ctx, r)
}

type limitedParallelismRoundTripper struct {
	queryHandler           MetricsQueryHandler
	limits                 LimitedParallelismLimits
	remoteExecutionEnabled bool

	codec      Codec
	middleware MetricsQueryMiddleware
}

type LimitedParallelismLimits interface {
	// ForUser returns the limits of a tenant.
	ForUser(userID string) validation.EffectiveLimits
}

// NewLimitedParallelismRoundTripper creates a new roundtripper that enforces MaxQueryParallelism to the `MetricsQueryHandler` across `middlewares`.
func NewLimitedParallelismRoundTripper(handler MetricsQueryHandler, codec Codec, limits LimitedParallelismLimits, remoteExecutionEnabled bool, middlewares ...MetricsQueryMiddleware) http.RoundTripper {
	return limitedParallelismRoundTripper{
		queryHandler:           handler,
		codec:                  codec,
		limits:                 limits,
		remoteExecutionEnabled: remoteExecutionEnabled,
		middleware:             MergeMetricsQueryMiddlewares(middlewares...),
	}
}

func (rt limitedParallelismRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithCancelCause(r.Context())
	defer cancel(errExecutingParallelQueriesFinished)

	request, err := rt.codec.DecodeMetricsQueryRequest(ctx, r)
	if err != nil {
		return nil, err
	}

	// We only support adding cost information to JSON responses when remote execution via MQE
	// is enabled. Return an error otherwise instead of silently not including cost information.
	// FIXME(56quarters): This is a layering violation but having this check here allows us to
	//  avoid executing a query that we know we can't correctly encode.
	contentType, _ := rt.codec.NegotiateContentType(r.Header.Get("Accept"))
	if len(request.GetExplain()) > 0 && (contentType != jsonMimeType || !rt.remoteExecutionEnabled) {
		return nil, apierror.New(apierror.TypeBadData, "query cost information is only supported for JSON responses when MQE remote execution is enabled")
	}

	request.AddSpanTags(trace.SpanFromContext(ctx))
	tenantIDs, err := tenant.TenantIDs(ctx)
	if err != nil {
		return nil, apierror.New(apierror.TypeBadData, err.Error())
	}

	// Limit the number of parallel sub-requests according to the MaxQueryParallelism tenant setting.
	maxParallelism := validation.SmallestPositiveIntPerTenant(tenantIDs, func(userID string) int { return rt.limits.ForUser(userID).MaxQueryParallelism })
	limiter := NewParallelismLimiter(maxParallelism)
	ctx = ContextWithParallelismLimiter(ctx, limiter)

	// Wraps middlewares with a final handler, which will receive sub-requests in
	// parallel from upstream handlers and ensure that no more than MaxQueryParallelism
	// sub-requests run in parallel.
	response, err := rt.middleware.Wrap(
		HandlerFunc(func(ctx context.Context, r MetricsQueryRequest) (Response, error) {
			// If remote execution is disabled, apply the parallelism limit here.
			// If remote execution is enabled, we'll enforce the limit in Frontend.DoProtobufRequest instead.
			// We need to enforce the limit in DoProtobufRequest because the requests we see here are before sharding is applied if sharding inside MQE is enabled.
			// If we were to enforce the limit here with remote execution enabled, then we'll count requests twice: once here, and again in Frontend.DoProtobufRequest.
			if !rt.remoteExecutionEnabled {
				if err := limiter.BeginRequest(ctx); err != nil {
					return nil, err
				}
				defer limiter.RequestFinished()
			}

			return rt.queryHandler.Do(ctx, r)
		})).Do(ctx, request)
	if err != nil {
		return nil, err
	}

	// EncodeMetricsQueryResponse handles closing the response
	return rt.codec.EncodeMetricsQueryResponse(ctx, r, response)
}

type ParallelismLimiter struct {
	sem            *semaphore.Weighted
	maxParallelism int
}

func NewParallelismLimiter(maxParallelism int) *ParallelismLimiter {
	return &ParallelismLimiter{
		sem:            semaphore.NewWeighted(int64(maxParallelism)),
		maxParallelism: maxParallelism,
	}
}

// MaxParallelism returns the maximum number of requests that can run at the same time.
func (l *ParallelismLimiter) MaxParallelism() int {
	return l.maxParallelism
}

func (l *ParallelismLimiter) BeginRequest(ctx context.Context) error {
	if err := l.sem.Acquire(ctx, 1); err != nil {
		// Acquire returns ctx.Err(), rather than context.Cause(ctx).
		// We want to return the cause if there is one.
		if errors.Is(err, ctx.Err()) {
			err = context.Cause(ctx)
		}
		return fmt.Errorf("could not acquire work: %w", err)
	}

	return nil
}

func (l *ParallelismLimiter) RequestFinished() {
	l.sem.Release(1)
}

func NewHTTPQueryRequestRoundTripperHandler(next http.RoundTripper, codec Codec, logger log.Logger) MetricsQueryHandler {
	return httpQueryRequestRoundTripperHandler{
		next:   next,
		codec:  codec,
		logger: logger,
	}
}

// httpQueryRequestRoundTripperHandler is an adapter that implements the MetricsQueryHandler interface using a http.RoundTripper to perform
// the requests and a Codec to translate between http Request/Response model and this package's Request/Response model.
// It basically encodes a MetricsQueryRequest from MetricsQueryHandler.Do and decodes response from next roundtripper.
type httpQueryRequestRoundTripperHandler struct {
	logger log.Logger
	next   http.RoundTripper
	codec  Codec
}

func (rth httpQueryRequestRoundTripperHandler) Do(ctx context.Context, r MetricsQueryRequest) (resp Response, err error) {
	spanLogger, ctx := spanlogger.New(ctx, rth.logger, tracer, "httpQueryRequestRoundTripperHandler.Do")
	defer func() {
		if err != nil {
			spanLogger.Error(err)
		}
		spanLogger.Finish()
	}()

	request, err := rth.codec.EncodeMetricsQueryRequest(ctx, r)
	if err != nil {
		return nil, err
	}

	response, err := rth.next.RoundTrip(request)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()

	return rth.codec.DecodeMetricsQueryResponse(ctx, response, r, rth.logger)
}

type engineQueryRequestRoundTripperHandler struct {
	engine  *streamingpromql.Engine
	storage storage.Queryable
	codec   Codec
	logger  log.Logger

	useQueueReservation bool
}

func NewEngineQueryRequestRoundTripperHandler(engine *streamingpromql.Engine, codec Codec, useQueueReservation bool, logger log.Logger) MetricsQueryHandler {
	return &engineQueryRequestRoundTripperHandler{
		engine:              engine,
		storage:             unqueryableQueryable{},
		codec:               codec,
		logger:              logger,
		useQueueReservation: useQueueReservation,
	}
}

func (rth *engineQueryRequestRoundTripperHandler) Do(ctx context.Context, r MetricsQueryRequest) (resp Response, err error) {
	spanLogger, ctx := spanlogger.New(ctx, rth.logger, tracer, "engineQueryRequestRoundTripperHandler.Do")
	defer func() {
		if err != nil {
			// TypeForError handles both apierror.APIError instances as well as context.Canceled instances, so we don't need to check for both below.
			if apierror.TypeForError(err, apierror.TypeNone) == apierror.TypeCanceled {
				spanLogger.DebugLog("msg", "request returned cancellation error", "err", err)
			} else {
				spanLogger.Error(err)
			}
		}
		spanLogger.Finish()
	}()

	headers := map[string][]string{}
	if err := rth.codec.AddHeadersForMetricQueryRequest(ctx, r, propagation.MapCarrier(headers)); err != nil {
		return nil, err
	}

	ctx = ContextWithHeadersToPropagate(ctx, headers)
	ctx = ContextWithRequestHints(ctx, r.GetHints())
	ctx = requestoptions.ContextWithOptions(ctx, r.GetOptions())

	if rth.useQueueReservation {
		scope := NewRemoteExecutionReservationScope()
		defer func() { scope.Close(err != nil) }()
		ctx = ContextWithRemoteExecutionReservationScope(ctx, scope)
	}

	opts, err := r.GetQueryOpts()
	if err != nil {
		return nil, err
	}

	var q promql.Query

	switch r := r.(type) {
	case *PrometheusRangeQueryRequest:
		q, err = rth.engine.NewRangeQuery(ctx, rth.storage, opts, r.GetQuery(), timestamp.Time(r.GetStart()), timestamp.Time(r.GetEnd()), time.Duration(r.GetStep())*time.Millisecond)
	case *PrometheusInstantQueryRequest:
		q, err = rth.engine.NewInstantQuery(ctx, rth.storage, opts, r.GetQuery(), timestamp.Time(r.GetTime()))
	default:
		return nil, fmt.Errorf("unknown metrics query request type: %T", r)
	}

	if err != nil {
		err = convertToAPIError(err, apierror.TypeInternal)
		return nil, err
	}

	// Ownership of q is transferred to the response finalizer on success. On any
	// failure path before that hand-off we must Close q ourselves, otherwise the
	// query's resources (memory consumption tracker, pooled buffers, evaluator
	// context) leak.
	shouldCloseQuery := true
	defer func() {
		if shouldCloseQuery {
			q.Close()
		}
	}()

	res := q.Exec(ctx)
	if res.Err != nil {
		err := convertToAPIError(res.Err, apierror.TypeExec)
		return nil, err
	}

	data, err := promqlResultToSamples(res)
	if err != nil {
		err = convertToAPIError(err, apierror.TypeInternal)
		return nil, err
	}

	warnings, infos := res.Warnings.AsStrings(r.GetQuery(), 0, 0)

	if localStats := stats.FromContext(ctx); localStats != nil {
		engineStats := q.Stats()
		localStats.AddSamplesProcessed(uint64(engineStats.Samples.TotalSamples))
		localStats.AddEquivalentSamplesRead(uint64(engineStats.Samples.SamplesRead))
	}

	var nodeCost []NodeQueryCost
	if streamingQuery, ok := q.(*streamingpromql.Query); ok {
		for _, perNode := range streamingQuery.NodeCosts() {
			nodeCost = append(nodeCost, NodeQueryCost{
				NodeId:      perNode.NodeId,
				SamplesRead: perNode.SamplesRead,
			})
		}
	} else {
		// It should never be the case that the Streaming engine doesn't return
		// the streaming query type so return an error here to make that obvious.
		assert.Unreachable("unknown engine query type", map[string]any{
			"type":  fmt.Sprintf("%T", q),
			"query": r.GetQuery(),
			"start": r.GetStart(),
			"end":   r.GetEnd(),
		})
		return nil, apierror.New(apierror.TypeInternal, fmt.Sprintf("unknown engine query type: %T (this is a bug)", q))
	}

	resp = &PrometheusResponseWithFinalizer{
		PrometheusResponse: &PrometheusResponse{
			Status: statusSuccess,
			Data: &PrometheusData{
				ResultType: string(res.Value.Type()),
				Result:     data,
			},
			Warnings: warnings,
			Infos:    infos,
			NodeCost: nodeCost,
		},
		finalizer: q.Close,
	}

	shouldCloseQuery = false
	return resp, nil
}

func convertToAPIError(err error, fallbackErrorType apierror.Type) error {
	var apiError *apierror.APIError
	if errors.As(err, &apiError) {
		return apiError
	}

	if validation.IsLimitError(err) {
		// A limit error means the request exceeded a configured limit, so it's caused by the request
		// and not by an internal failure. Classify it as an execution error (HTTP 422) whatever
		// fallback type the caller asked for, so that callers using apierror.TypeInternal as their
		// fallback don't report limit errors as HTTP 500.
		return apierror.New(apierror.TypeExec, err.Error())
	}

	t := apierror.TypeForError(err, fallbackErrorType)
	return apierror.New(t, err.Error())
}

type unqueryableQueryable struct{}

var errShouldNeverBeQueried = errors.New("this Queryable should never be queried as all selectors should be evaluated remotely: if you are seeing this, this is a bug")

func (u unqueryableQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	return nil, errShouldNeverBeQueried
}

// smallestPositiveNonZeroDuration returns the smallest positive and non-zero value
// in the input values. If the input values slice is empty or they only contain
// non-positive numbers, then this function will return 0.
func smallestPositiveNonZeroDuration(values ...time.Duration) time.Duration {
	smallest := time.Duration(0)

	for _, value := range values {
		if value > 0 && (smallest == 0 || smallest > value) {
			smallest = value
		}
	}

	return smallest

}

type requestContextKeyType int

const (
	requestHintsKey requestContextKeyType = iota
	parallelismLimiterKey
	remoteExecutionReservationScopeKey
	remoteExecutionReservationMemberKey
)

func ContextWithRequestHints(ctx context.Context, hints *Hints) context.Context {
	return context.WithValue(ctx, requestHintsKey, hints)
}

func RequestHintsFromContext(ctx context.Context) *Hints {
	if v := ctx.Value(requestHintsKey); v != nil {
		return v.(*Hints)
	}

	return nil
}

func ContextWithParallelismLimiter(ctx context.Context, limiter *ParallelismLimiter) context.Context {
	return context.WithValue(ctx, parallelismLimiterKey, limiter)
}

func ParallelismLimiterFromContext(ctx context.Context) *ParallelismLimiter {
	if v := ctx.Value(parallelismLimiterKey); v != nil {
		return v.(*ParallelismLimiter)
	}

	return nil
}
