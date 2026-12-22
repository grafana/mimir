// SPDX-License-Identifier: AGPL-3.0-only

package streamingpromql

import (
	"context"
	"fmt"
	"time"

	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/cancellation"
	"github.com/grafana/dskit/tracing"
	"github.com/pkg/errors"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
	"github.com/grafana/mimir/pkg/util/rootqueryid"
	"github.com/grafana/mimir/pkg/util/spanlogger"
)

var errQueryCancelled = cancellation.NewErrorf("query execution cancelled")
var errQueryClosed = cancellation.NewErrorf("Query.Close() called")
var errQueryFinished = cancellation.NewErrorf("query execution finished")

// newQueryTimeoutCause returns the cause used when a query exceeds its timeout.
func newQueryTimeoutCause() error {
	return fmt.Errorf("%w: query timed out", context.DeadlineExceeded)
}

type Evaluator struct {
	nodeRequests       []NodeEvaluationRequest
	engine             *Engine
	originalExpression string

	MemoryConsumptionTracker *limiter.MemoryConsumptionTracker

	// RemoteResponseStats is optional. The observer updates it synchronously during Evaluate,
	// and the evaluator reads it when logging the final stats on the same goroutine.
	RemoteResponseStats *RemoteEvaluationResponseStats

	// deadline is when the query's timeout expires, if the timeout started before evaluation did (when the query was created).
	// If it is zero, Evaluate starts the timeout when it is called, unless the engine has no timeout. This is the case for a
	// query received from a query-frontend, which sends no deadline.
	deadline time.Time

	cancel context.CancelCauseFunc
}

// RemoteEvaluationResponseStats describes data sent by the querier for one remote evaluation sub-request.
// A successful stream write does not confirm receipt by the query-frontend.
type RemoteEvaluationResponseStats struct {
	SeriesCount  uint64
	SamplesCount uint64

	// Bytes are uncompressed protobuf payload sizes, excluding response wrappers and transport overhead.
	SeriesBytes  uint64
	SamplesBytes uint64
}

func NewEvaluator(nodeRequests []NodeEvaluationRequest, params *planning.OperatorParameters, engine *Engine, originalExpression string) (*Evaluator, error) {
	return &Evaluator{
		nodeRequests:       nodeRequests,
		engine:             engine,
		originalExpression: originalExpression,

		MemoryConsumptionTracker: params.MemoryConsumptionTracker,
	}, nil
}

// Evaluate evaluates the query.
//
// Evaluate will always call observer.EvaluationCompleted before returning nil.
// It may return a non-nil error after calling observer.EvaluationCompleted if observer.EvaluationCompleted returned a non-nil error.
func (e *Evaluator) Evaluate(ctx context.Context, observer EvaluationObserver) (err error) {
	logger, ctx := spanlogger.New(ctx, e.engine.logger, tracer, "Evaluator.Evaluate")
	defer logger.Finish()

	// Identifies the user query this evaluation belongs to. In a querier this comes from the
	// query-scheduler request; in the query-frontend it comes from the HTTP transport handler.
	rootQueryID := rootqueryid.IDFromContext(ctx)

	// Wrapped in a closure so that err is read when the evaluation finishes,
	// not when this deferred call is registered.
	defer func() { e.logEvaluationStats(logger, rootQueryID, err) }()

	// Registered after logEvaluationStats, so that it runs first and sets err.
	defer handleEvaluationPanic(&err)

	// Add the memory consumption tracker to the context of this query before executing it so
	// that we can pass it to the rest of the read path and keep track of memory used loading
	// chunks from store-gateways or ingesters.
	ctx = limiter.AddMemoryTrackerToContext(ctx, e.MemoryConsumptionTracker)

	ctx, cancel := context.WithCancelCause(ctx)
	e.cancel = cancel

	// Evaluation gets only the time that is left if the query's timeout started when it was created, and starts the
	// timeout now if it did not.
	deadline := e.deadline
	if deadline.IsZero() && e.engine.timeout != 0 {
		deadline = time.Now().Add(e.engine.timeout)
	}

	if !deadline.IsZero() {
		var cancelTimeoutCtx context.CancelFunc
		ctx, cancelTimeoutCtx = context.WithDeadlineCause(ctx, deadline, newQueryTimeoutCause())

		defer cancelTimeoutCtx()
	}

	queryID, err := e.engine.activeQueryTracker.InsertWithDetails(ctx, e.originalExpression, "evaluation", len(e.nodeRequests) == 1, e.nodeRequests[0].TimeRange)
	if err != nil {
		return err
	}

	defer e.engine.activeQueryTracker.Delete(queryID)

	// The order of the deferred cancellations is important: we want to close all operators first, then
	// cancel with errQueryFinished and not a timeout, so we must defer this function last
	// (so that it runs before the cancellation of the context with timeout created above).
	defer func() {
		e.closeOperators()
		cancel(errQueryFinished)
	}()

	if e.engine.pedantic {
		// Close all operators a second time to ensure all operators behave correctly if Close is called multiple times.
		defer e.closeOperators()
	}

	return e.runEvaluation(ctx, observer)
}

// logEvaluationStats logs the stats for this evaluation and records its peak memory consumption.
func (e *Evaluator) logEvaluationStats(logger *spanlogger.SpanLogger, rootQueryID string, err error) {
	msg := make([]interface{}, 0, 2*(4+4+2+1+4)) // Base fields, time range, status and error, root query ID, and remote response stats.

	msg = append(msg,
		"msg", "evaluation stats",
		"estimatedPeakMemoryConsumption", int64(e.MemoryConsumptionTracker.PeakEstimatedMemoryConsumptionBytes()),
		"nodeCount", len(e.nodeRequests),
	)

	msg = rootqueryid.AppendLogFields(msg, rootQueryID)

	if e.RemoteResponseStats != nil {
		msg = append(msg,
			"remoteResponseSeriesCount", e.RemoteResponseStats.SeriesCount,
			"remoteResponseSamplesCount", e.RemoteResponseStats.SamplesCount,
			"remoteResponseSeriesBytes", e.RemoteResponseStats.SeriesBytes,
			"remoteResponseSamplesBytes", e.RemoteResponseStats.SamplesBytes,
		)
	}

	if len(e.nodeRequests) == 1 {
		timeRange := e.nodeRequests[0].TimeRange

		if timeRange.IsInstant {
			msg = append(msg,
				"timeRangeType", "instant",
				"time", timeRange.StartT,
			)
		} else {
			msg = append(msg,
				"timeRangeType", "range",
				"start", timeRange.StartT,
				"end", timeRange.EndT,
				"step", timeRange.IntervalMilliseconds,
			)
		}
	}

	if err == nil {
		msg = append(msg, "status", "success")
	} else {
		msg = append(msg,
			"status", "failed",
			"err", err,
		)
	}

	// Put the expression last, so that the other fields stay readable when the expression is long.
	msg = append(msg, "originalExpression", e.originalExpression)

	level.Info(logger).Log(msg...)
	e.engine.estimatedPeakMemoryConsumption.Observe(float64(e.MemoryConsumptionTracker.PeakEstimatedMemoryConsumptionBytes()))
}

// handleEvaluationPanic recovers from panics during evaluation so that logEvaluationStats reports
// the query as failed instead of successful.
// It re-panics afterward to crash.
//
// Evaluate must defer this function directly, not inside a closure.
// recover() returns nil if a deferred function does not call it directly.
func handleEvaluationPanic(err *error) {
	if r := recover(); r != nil {
		if *err == nil {
			*err = fmt.Errorf("panic during query evaluation: %v", r)
		}
		panic(r)
	}
}

// runEvaluation evaluates every node request and reports the results to observer.
// It returns nil only after observer.EvaluationCompleted returns nil.
func (e *Evaluator) runEvaluation(ctx context.Context, observer EvaluationObserver) error {
	if err := e.prepare(ctx); err != nil {
		return err
	}

	for _, req := range e.nodeRequests {
		if err := req.operator.AfterPrepare(ctx); err != nil {
			return err
		}
	}

	remainingOperatorEvaluators := make([]operatorEvaluator, 0, len(e.nodeRequests))

	for _, req := range e.nodeRequests {
		switch op := req.operator.(type) {
		case types.InstantVectorOperator:
			remainingOperatorEvaluators = append(remainingOperatorEvaluators, &instantVectorEvaluator{node: req.Node, operator: op})
		case types.RangeVectorOperator:
			remainingOperatorEvaluators = append(remainingOperatorEvaluators, &rangeVectorEvaluator{node: req.Node, operator: op})
		case types.ScalarOperator:
			remainingOperatorEvaluators = append(remainingOperatorEvaluators, &scalarEvaluator{node: req.Node, operator: op})
		case types.StringOperator:
			remainingOperatorEvaluators = append(remainingOperatorEvaluators, &stringEvaluator{node: req.Node, operator: op})
		default:
			return fmt.Errorf("operator type %T produces unknown result type", op)
		}
	}

	for len(remainingOperatorEvaluators) > 0 {
		for i := 0; i < len(remainingOperatorEvaluators); i++ {
			evaluator := remainingOperatorEvaluators[i]
			haveMoreWork, err := evaluator.performWork(ctx, e, observer)
			if err != nil {
				return err
			}

			if !haveMoreWork {
				if err := evaluator.finishedReading(ctx); err != nil {
					return err
				}

				remainingOperatorEvaluators = append(remainingOperatorEvaluators[:i], remainingOperatorEvaluators[i+1:]...)
				i--
			}
		}
	}

	if e.engine.pedantic {
		// Call FinishedReading on all operators a second time to ensure all operators behave correctly if FinishedReading is called multiple times.
		for _, req := range e.nodeRequests {
			if err := req.operator.FinishedReading(ctx); err != nil {
				return fmt.Errorf("pedantic mode: failed to call FinishedReading on the operator a second time after successfully finishedReading the first time: %w", err)
			}
		}
	}

	nodeInfo, err := e.finalize(ctx)
	if err != nil {
		return err
	}

	return observer.EvaluationCompleted(ctx, e, nodeInfo)
}

func (e *Evaluator) prepare(ctx context.Context) error {
	span, ctx := tracing.StartSpanFromContext(ctx, "Evaluator.prepare")
	defer span.Finish()

	prepareParams := &types.PrepareParams{}

	for _, req := range e.nodeRequests {
		if err := req.operator.Prepare(ctx, prepareParams); err != nil {
			return fmt.Errorf("failed to prepare query: %w", err)
		}
	}
	return nil
}

func (e *Evaluator) finalize(ctx context.Context) (map[planning.Node]NodeCompletionInfo, error) {
	span, ctx := tracing.StartSpanFromContext(ctx, "Evaluator.finalize")
	defer span.Finish()

	nodeInfo := make(map[planning.Node]NodeCompletionInfo, len(e.nodeRequests))
	for _, req := range e.nodeRequests {
		s, a, err := req.operator.Finalize(ctx)
		if err != nil {
			return nil, err
		}

		nodeInfo[req.Node] = NodeCompletionInfo{
			Annotations: a,
			Stats:       s,
		}
	}

	return nodeInfo, nil
}

func (e *Evaluator) closeOperators() {
	for _, req := range e.nodeRequests {
		req.operator.Close()
	}
}

type operatorEvaluator interface {
	// performWork performs the next piece of work for this operator.
	//
	// performWork returns true if there is more work remaining for this operator, or false otherwise.
	performWork(ctx context.Context, evaluator *Evaluator, observer EvaluationObserver) (bool, error)

	finishedReading(ctx context.Context) error
}

type instantVectorEvaluator struct {
	node            planning.Node
	operator        types.InstantVectorOperator
	seriesCount     int
	nextSeriesIndex int
}

func (e *instantVectorEvaluator) performWork(ctx context.Context, evaluator *Evaluator, observer EvaluationObserver) (bool, error) {
	if e.seriesCount == 0 {
		// First call: get series metadata.
		// If the operator returns no series, performWork won't be called a second time.

		series, err := e.operator.SeriesMetadata(ctx, nil)
		if err != nil {
			return false, err
		}

		e.seriesCount = len(series) // Take the length now, as the observer takes ownership of the slice when SeriesMetadataEvaluated is called.

		if err := observer.SeriesMetadataEvaluated(ctx, evaluator, e.node, series); err != nil {
			return false, err
		}

		return e.seriesCount > 0, nil
	}

	thisSeriesIndex := e.nextSeriesIndex

	d, err := e.operator.NextSeries(ctx)
	if err != nil {
		if errors.Is(err, types.EOS) {
			return false, fmt.Errorf("expected %v series, but only received %v", e.seriesCount, thisSeriesIndex)
		}

		return false, err
	}

	if err := observer.InstantVectorSeriesDataEvaluated(ctx, evaluator, e.node, thisSeriesIndex, e.seriesCount, d); err != nil {
		return false, err
	}

	e.nextSeriesIndex++
	haveMoreSeries := e.nextSeriesIndex < e.seriesCount

	return haveMoreSeries, nil
}

func (e *instantVectorEvaluator) finishedReading(ctx context.Context) error {
	return e.operator.FinishedReading(ctx)
}

type rangeVectorEvaluator struct {
	node            planning.Node
	operator        types.RangeVectorOperator
	seriesCount     int
	nextSeriesIndex int
}

func (e *rangeVectorEvaluator) performWork(ctx context.Context, evaluator *Evaluator, observer EvaluationObserver) (bool, error) {
	if e.seriesCount == 0 {
		// First call: get series metadata.
		// If the operator returns no series, performWork won't be called a second time.

		series, err := e.operator.SeriesMetadata(ctx, nil)
		if err != nil {
			return false, err
		}

		e.seriesCount = len(series) // Take the length now, as the observer takes ownership of the slice when SeriesMetadataEvaluated is called.

		if err := observer.SeriesMetadataEvaluated(ctx, evaluator, e.node, series); err != nil {
			return false, err
		}

		return e.seriesCount > 0, nil
	}

	thisSeriesIndex := e.nextSeriesIndex

	err := e.operator.NextSeries(ctx)
	if err != nil {
		if errors.Is(err, types.EOS) {
			return false, fmt.Errorf("expected %v series, but only received %v", e.seriesCount, thisSeriesIndex)
		}

		return false, err
	}

	stepIdx := 0
	for {
		step, err := e.operator.NextStepSamples(ctx)

		// nolint:errorlint // errors.Is introduces a performance overhead, and NextStepSamples is guaranteed to return exactly EOS, never a wrapped error.
		if err == types.EOS {
			break
		}

		if err != nil {
			return false, err
		}

		if err := observer.RangeVectorStepSamplesEvaluated(ctx, evaluator, e.node, thisSeriesIndex, stepIdx, step); err != nil {
			return false, err
		}

		stepIdx++
	}

	e.nextSeriesIndex++
	haveMoreSeries := e.nextSeriesIndex < e.seriesCount

	return haveMoreSeries, nil
}

func (e *rangeVectorEvaluator) finishedReading(ctx context.Context) error {
	return e.operator.FinishedReading(ctx)
}

type scalarEvaluator struct {
	node     planning.Node
	operator types.ScalarOperator
}

func (e *scalarEvaluator) performWork(ctx context.Context, evaluator *Evaluator, observer EvaluationObserver) (bool, error) {
	d, err := e.operator.GetValues(ctx)
	if err != nil {
		return false, err
	}

	return false, observer.ScalarEvaluated(ctx, evaluator, e.node, d)
}

func (e *scalarEvaluator) finishedReading(ctx context.Context) error {
	return e.operator.FinishedReading(ctx)
}

type stringEvaluator struct {
	node     planning.Node
	operator types.StringOperator
}

func (e *stringEvaluator) performWork(ctx context.Context, evaluator *Evaluator, observer EvaluationObserver) (bool, error) {
	v := e.operator.GetValue()

	return false, observer.StringEvaluated(ctx, evaluator, e.node, v)
}

func (e *stringEvaluator) finishedReading(ctx context.Context) error {
	return e.operator.FinishedReading(ctx)
}

func (e *Evaluator) Cancel() {
	if e.cancel != nil {
		e.cancel(errQueryCancelled)
	}
}

func (e *Evaluator) Close() {
	if e.cancel != nil {
		e.cancel(errQueryClosed)
	}
	e.engine.memoryConsumptionTrackerFactory.Deregister(e.MemoryConsumptionTracker)
}

type EvaluationObserver interface {
	// SeriesMetadataEvaluated notifies this observer when series metadata has been evaluated.
	// Implementations of this method are responsible for returning the series slice to the pool when it is no longer needed.
	// Implementations of this method may mutate the series slice before returning it to the pool.
	SeriesMetadataEvaluated(ctx context.Context, evaluator *Evaluator, node planning.Node, series []types.SeriesMetadata) error

	// InstantVectorSeriesDataEvaluated notifies this observer when samples for an instant vector series have been evaluated.
	// Implementations of this method are responsible for returning seriesData to the pool when it is no longer needed.
	// Implementations of this method may mutate seriesData before returning it to the pool.
	InstantVectorSeriesDataEvaluated(ctx context.Context, evaluator *Evaluator, node planning.Node, seriesIndex int, seriesCount int, seriesData types.InstantVectorSeriesData) error

	// RangeVectorStepSamplesEvaluated notifies this observer when samples for a range vector step have been evaluated.
	// Implementations of this method must not mutate stepData, and should copy any data they wish to retain from stepData before returning.
	RangeVectorStepSamplesEvaluated(ctx context.Context, evaluator *Evaluator, node planning.Node, seriesIndex int, stepIndex int, stepData *types.RangeVectorStepData) error

	// ScalarEvaluated notifies this observer when a scalar has been evaluated.
	// Implementations of this method are responsible for returning data to the pool when it is no longer needed.
	// Implementations of this method may mutate data before returning it to the pool.
	ScalarEvaluated(ctx context.Context, evaluator *Evaluator, node planning.Node, data types.ScalarData) error

	// StringEvaluated notifies this observer when a string has been evaluated.
	StringEvaluated(ctx context.Context, evaluator *Evaluator, node planning.Node, data string) error

	// EvaluationCompleted notifies this observer when evaluation is complete.
	// Implementations of this method are responsible for closing the OperatorEvaluationStats instances when they are no longer needed.
	EvaluationCompleted(ctx context.Context, evaluator *Evaluator, nodeInfo map[planning.Node]NodeCompletionInfo) error
}

type NodeCompletionInfo struct {
	Annotations annotations.Annotations
	Stats       *types.OperatorEvaluationStats
}
