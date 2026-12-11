// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/scheduler/queue/queue.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package scheduler

import (
	"context"
	"time"

	"github.com/grafana/dskit/httpgrpc"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/atomic"

	"github.com/grafana/mimir/pkg/queue"
	"github.com/grafana/mimir/pkg/scheduler/schedulerpb"
	"github.com/grafana/mimir/pkg/util/rootqueryid"
)

type RequestKey struct {
	frontendAddr string
	queryID      uint64
}

func NewSchedulerRequestKey(frontendAddr string, queryID uint64) RequestKey {
	return RequestKey{
		frontendAddr: frontendAddr,
		queryID:      queryID,
	}
}

type SchedulerRequest struct {
	FrontendAddr string
	UserID       string
	QueryID      uint64
	// RootQueryID identifies the user query this request is a sub-request of, as reported by the
	// frontend. It is a random UUID, so it is globally unique. Empty means unknown.
	RootQueryID               string
	HttpRequest               *httpgrpc.HTTPRequest
	ProtobufRequest           *schedulerpb.ProtobufRequest
	StatsEnabled              bool
	AdditionalQueueDimensions []string

	EnqueueTime time.Time
	// Dispatched is set once the request has sent to a querier for execution.
	Dispatched atomic.Bool

	Ctx        context.Context
	CancelFunc context.CancelCauseFunc
	QueueSpan  trace.Span

	ParentSpanContext trace.SpanContext

	// reservation is set when the request is a sub-request of a queue reservation. The success
	// function of the enqueue sets it on the dispatcher goroutine, before a querier can receive the
	// request.
	reservation *queue.Reservation
}

// finishReservedSubRequest tells the request's reservation that the request is finished or
// skipped. QuerierLoop calls it once for each dequeued request. A second call does nothing, because
// a second ItemFinished would let the reaper close a busy reservation.
func (sr *SchedulerRequest) finishReservedSubRequest() {
	if sr.reservation != nil {
		sr.reservation.ItemFinished(time.Now())
		sr.reservation = nil
	}
}

func (sr *SchedulerRequest) Key() RequestKey {
	return RequestKey{
		frontendAddr: sr.FrontendAddr,
		queryID:      sr.QueryID,
	}
}

// LogFields returns the fields that identify this request, for inclusion in request-scoped log
// lines.
func (sr *SchedulerRequest) LogFields() []any {
	return requestLogFields(sr.UserID, sr.QueryID, sr.RootQueryID)
}

// requestLogFields returns the fields that identify a request, for inclusion in request-scoped log
// lines. rootQueryID is omitted when it is empty.
func requestLogFields(userID string, queryID uint64, rootQueryID string) []any {
	return rootqueryid.AppendLogFields([]any{"user", userID, "query_id", queryID}, rootQueryID)
}

// ExpectedQueryComponentName parses the expected query component from annotations by the frontend.
// It returns the strong read consistency queue dimension when the second queue dimension is
// strong-read-consistency, so the request goes to the strong read consistency queue.
// With preferred query components and no strong-read-consistency entry, the queue files the request under unknown.
func (sr *SchedulerRequest) ExpectedQueryComponentName() string {
	component, strong := sr.ExpectedTargetQueryComponentNameWithConsistency()
	switch {
	case strong:
		return strongReadConsistencyQueueDimension
	case component == "":
		return queue.UnknownDimension
	}
	return component
}

// ExpectedTargetQueryComponentNameWithConsistency returns the query component that the request reads,
// and whether the request has strong read consistency. The query component is empty when the
// query-frontend sent no queue dimension.
func (sr *SchedulerRequest) ExpectedTargetQueryComponentNameWithConsistency() (string, bool) {
	if len(sr.AdditionalQueueDimensions) > 1 && sr.AdditionalQueueDimensions[1] == strongReadConsistencyQueueDimension {
		return sr.AdditionalQueueDimensions[0], true
	}
	if len(sr.AdditionalQueueDimensions) > 0 {
		return sr.AdditionalQueueDimensions[0], false
	}
	return "", false
}
