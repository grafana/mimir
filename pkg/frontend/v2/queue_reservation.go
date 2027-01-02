// SPDX-License-Identifier: AGPL-3.0-only

package v2

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/google/uuid"
	"github.com/grafana/dskit/httpgrpc"

	apierror "github.com/grafana/mimir/pkg/api/error"
	"github.com/grafana/mimir/pkg/frontend/querymiddleware"
	"github.com/grafana/mimir/pkg/scheduler/schedulerpb"
	"github.com/grafana/mimir/pkg/util/rootqueryid"
)

const (
	reservationOutcomeOK              = "ok"
	reservationOutcomeTooManyRequests = "too_many_requests"
	reservationOutcomeShuttingDown    = "shutting_down"
	reservationOutcomeSchedulerError  = "scheduler_error"
	reservationOutcomeSendFailed      = "send_failed"
)

var (
	errNoReservationStreams  = errors.New("no query-scheduler stream supports queue reservation")
	errReservationTargetGone = errors.New("the chosen query-scheduler has no stream that supports queue reservation")
)

type reserveRequest struct {
	userID        string
	rootQueryID   string
	reservationID string
	slots         int

	// Buffered with a size of 1, so the worker never blocks on the reply.
	reply chan reserveResult
}

type reserveResult struct {
	// worker is the worker whose stream sent the reservation.
	worker *frontendSchedulerWorker
	// streamsGone is the gone channel of worker.reservationStreams.
	streamsGone <-chan struct{}
	// transportErr is set when the stream failed before the reply came.
	transportErr error
	status       schedulerpb.SchedulerToFrontendStatus
	schedulerErr string
}

// queueReservation reserves query-scheduler queue slots for the remote execution sub-requests of
// one MQE evaluation, then sends each sub-request to the query-scheduler that granted the
// reservation. Each remote execution group of the evaluation sends one sub-request. The
// ParallelismLimiter keeps at most slots sub-requests of the evaluation in flight on the
// query-frontend.
//
// A query-scheduler returns a slot only when it dequeues a sub-request, so a cancelled queued
// sub-request keeps its slot while the ParallelismLimiter releases its permit. With more
// sub-requests than slots, the next ENQUEUE then gets no idle slot and the evaluation fails. MQE
// closes remote streams only at the end of the evaluation, so this cannot happen today.
type queueReservation struct {
	f           *Frontend
	userID      string
	rootQueryID string
	slots       int
	// allStreamsGone is closed when no stream to any query-scheduler supports queue reservation.
	allStreamsGone <-chan struct{}

	// done is closed when the result of the reservation is known. worker, reservationID,
	// streamsGone, plainPath, err and errOutcome do not change after that.
	done          chan struct{}
	worker        *frontendSchedulerWorker
	reservationID string
	// streamsGone is closed when the query-scheduler has removed the reservation, because all
	// streams of worker that support queue reservation ended.
	streamsGone <-chan struct{}
	// plainPath is true when no RESERVE could go out or the query-scheduler returned ERROR before any
	// TOO_MANY_REQUESTS_PER_TENANT, so the sub-requests use the plain path.
	plainPath bool
	err       error
	// errOutcome is the cortex_query_frontend_enqueue_requests_total outcome of each sub-request
	// that fails with err.
	errOutcome string

	mu sync.Mutex
	// closed is true after Close. closeAborted is the argument of Close.
	closed       bool
	closeAborted bool
	// closeSent is true after the query-frontend tried to send the close of the granted reservation.
	// closeReservation can drop the close.
	closeSent bool
}

// queueReservationForRequest returns the queue reservation that a remote execution sub-request
// uses, or nil when the sub-request uses the plain path.
func (f *Frontend) queueReservationForRequest(ctx context.Context, userID string) *queueReservation {
	if !f.cfg.QueueReservationEnabled {
		return nil
	}

	member := querymiddleware.RemoteExecutionReservationMemberFromContext(ctx)
	if member == nil {
		return nil
	}

	r, _ := member.SealAndReserve(func(groups int) querymiddleware.RemoteExecutionReservation {
		return f.newQueueReservation(ctx, userID, groups, querymiddleware.ParallelismLimiterFromContext(ctx).MaxParallelism())
	}).(*queueReservation)
	return r
}

// newQueueReservation starts the reservation of min(groups, maxParallelism) slots in the
// background. It returns nil when the evaluation has one group, the reservation has no slots or
// no query-scheduler supports queue reservation, so that the sub-requests use the plain path. It
// must not block, because it runs with the lock of the scope held.
func (f *Frontend) newQueueReservation(ctx context.Context, userID string, groups, maxParallelism int) querymiddleware.RemoteExecutionReservation {
	// A plain ENQUEUE has the same admission check as a RESERVE of one slot, and it skips the
	// RESERVE round trip. Unlike a reservation, the plain path does not retry a 429 on another
	// query-scheduler.
	if groups == 1 {
		return nil
	}

	slots := min(groups, maxParallelism)
	if slots <= 0 {
		return nil
	}

	allStreamsGone := f.schedulerWorkers.reservationStreams.gone()
	select {
	case <-allStreamsGone:
		return nil
	default:
	}

	r := &queueReservation{
		f:              f,
		userID:         userID,
		rootQueryID:    rootqueryid.IDFromContext(ctx),
		slots:          slots,
		allStreamsGone: allStreamsGone,
		done:           make(chan struct{}),
	}
	go r.run(ctx)
	return r
}

// run makes the queue reservation for the sub-requests in these steps:
//
//  1. run sends the first RESERVE to the first free stream that supports queue reservation, of
//     any query-scheduler.
//  2. After TOO_MANY_REQUESTS_PER_TENANT, run adds the query-scheduler to the rejected set and
//     retries. The per-tenant limit applies per query-scheduler, so another one can have room.
//  3. After SHUTTING_DOWN, a transport error or an unknown status, run retries.
//  4. While the rejected set is empty, a retry goes to the first free stream of any
//     query-scheduler. After that, each retry goes to a random query-scheduler outside the set.
//  5. After ERROR while the rejected set is empty, or when no query-scheduler supports queue
//     reservation any more, the sub-requests use the plain path. After ERROR while the set is
//     not empty, run adds the query-scheduler to the set and retries.
//  6. run stops after WorkerConcurrency+1 attempts, as a plain sub-request does, or when no
//     query-scheduler outside the rejected set has a stream that supports queue reservation.
//     Then each sub-request fails with too many requests if the set is not empty, or with an
//     internal error if the set is empty.
//
// When ctx ends, each sub-request fails with the cause of ctx.
func (r *queueReservation) run(ctx context.Context) {
	defer close(r.done)

	// rejected has the addresses of the query-schedulers that returned TOO_MANY_REQUESTS_PER_TENANT,
	// and of the query-schedulers that returned ERROR after that.
	var rejected map[string]struct{}
	// retryAfterTooManyRequests is true when the last attempt got TOO_MANY_REQUESTS_PER_TENANT.
	var retryAfterTooManyRequests bool

	maxAttempts := r.f.cfg.WorkerConcurrency + 1 // To make sure we hit at least two different schedulers.
	attempt := 0
	for attempt < maxAttempts {
		var target *frontendSchedulerWorker
		if len(rejected) > 0 {
			// The sub-requests do not use the plain path here. A plain ENQUEUE has a weaker limit
			// than a RESERVE, so a query-scheduler that rejected the reservation can take some
			// sub-requests and reject the rest.
			if target = r.f.schedulerWorkers.pickReservationWorker(rejected); target == nil {
				break
			}
		}

		// Each attempt needs a new ID. With the same ID, the abort of a failed attempt could close the
		// next reservation, or the next RESERVE could get the duplicate rejection.
		reservationID := uuid.NewString()
		res, err := r.reserve(ctx, reservationID, target, retryAfterTooManyRequests)
		if errors.Is(err, errReservationTargetGone) {
			// No RESERVE went out, so this is not an attempt. The next pick skips target.
			continue
		}
		attempt++
		retryAfterTooManyRequests = false
		if errors.Is(err, errNoReservationStreams) {
			// For example, the query-schedulers restarted without queue reservation. No sub-request
			// uses the reservation yet, so the plain path cannot queue a sub-request twice.
			level.Warn(r.f.log).Log(rootqueryid.AppendLogFields([]any{"msg", "no query-scheduler supports queue reservation any more, sub-requests use the plain path", "user", r.userID}, r.rootQueryID)...)
			r.plainPath = true
			return
		}
		if err != nil {
			r.err = err
			r.errOutcome = "cancelled"
			return
		}

		// No sub-request uses the reservation yet, so another attempt cannot queue a sub-request twice.
		switch {
		case res.transportErr != nil:
			r.f.queueReservations.WithLabelValues(reservationOutcomeSendFailed).Inc()
			level.Warn(r.logger(res.worker, reservationID)).Log("msg", "failed to send queue reservation to query-scheduler", "err", res.transportErr)
			// The query-scheduler can have granted the reservation before the stream failed.
			r.f.closeReservation(res.worker, reservationID, r.rootQueryID, true)
			continue

		case res.status == schedulerpb.OK:
			r.f.queueReservations.WithLabelValues(reservationOutcomeOK).Inc()
			r.mu.Lock()
			r.worker = res.worker
			r.reservationID = reservationID
			r.streamsGone = res.streamsGone
			closed, aborted := r.closed, r.closeAborted
			r.mu.Unlock()
			if closed {
				r.sendClose(aborted)
			}
			return

		case res.status == schedulerpb.TOO_MANY_REQUESTS_PER_TENANT:
			r.f.queueReservations.WithLabelValues(reservationOutcomeTooManyRequests).Inc()
			// The next attempt can get a grant, so the Warn comes only when the reservation fails.
			level.Debug(r.logger(res.worker, reservationID)).Log("msg", "query-scheduler rejected queue reservation because the tenant has too many outstanding requests")
			// The query-scheduler did not open the reservation, and no sub-request uses it yet, so
			// another query-scheduler cannot queue a sub-request twice.
			if rejected == nil {
				rejected = map[string]struct{}{}
			}
			rejected[res.worker.schedulerAddr] = struct{}{}
			retryAfterTooManyRequests = true
			continue

		case res.status == schedulerpb.SHUTTING_DOWN:
			r.f.queueReservations.WithLabelValues(reservationOutcomeShuttingDown).Inc()
			level.Warn(r.logger(res.worker, reservationID)).Log("msg", "query-scheduler reported that it is shutting down")
			// The query-scheduler did not open the reservation, and the stream ends.
			continue

		case res.status == schedulerpb.ERROR:
			r.f.queueReservations.WithLabelValues(reservationOutcomeSchedulerError).Inc()
			if len(rejected) > 0 {
				// A query-scheduler that returned TOO_MANY_REQUESTS_PER_TENANT has a cap of at least the
				// slots, so another query-scheduler can grant the reservation. For example, a rollout
				// changes -query-scheduler.max-outstanding-requests-per-tenant. The plain path could
				// send sub-requests to the query-scheduler that rejected the reservation.
				level.Debug(r.logger(res.worker, reservationID)).Log("msg", "query-scheduler returned error for queue reservation after a rejection for too many outstanding requests, trying another query-scheduler", "err", res.schedulerErr)
				rejected[res.worker.schedulerAddr] = struct{}{}
				continue
			}
			// For example, the slots exceed -query-scheduler.max-outstanding-requests-per-tenant, which
			// the query-frontend does not know. So no query-scheduler can grant the reservation.
			// The query-scheduler did not open the reservation, and no sub-request uses it yet, so the
			// plain path cannot queue a sub-request twice.
			level.Debug(r.logger(res.worker, reservationID)).Log("msg", "query-scheduler returned error for queue reservation, sub-requests use the plain path", "err", res.schedulerErr)
			r.plainPath = true
			return

		default:
			r.f.queueReservations.WithLabelValues(reservationOutcomeSchedulerError).Inc()
			level.Error(r.logger(res.worker, reservationID)).Log("msg", "unknown response status from the query-scheduler for queue reservation", "status", res.status)
			// The query-scheduler can have granted the reservation.
			r.f.closeReservation(res.worker, reservationID, r.rootQueryID, true)
			continue
		}
	}

	if len(rejected) > 0 {
		level.Warn(r.f.log).Log(rootqueryid.AppendLogFields([]any{"msg", "queue reservation failed because query-schedulers rejected it for too many outstanding requests from the tenant", "user", r.userID, "slots", r.slots, "attempts", attempt, "rejected_query_schedulers", strings.Join(slices.Sorted(maps.Keys(rejected)), ",")}, r.rootQueryID)...)
		r.err = apierror.New(apierror.TypeTooManyRequests, "too many outstanding requests").WithRetryAfterFromConfig().WithRetryTarget(apierror.RetryTargetZone)
		r.errOutcome = "too_many_requests"
		return
	}
	r.err = apierror.New(apierror.TypeInternal, "failed to enqueue request")
	r.errOutcome = "retries_exhausted"
}

func (r *queueReservation) logger(w *frontendSchedulerWorker, reservationID string) log.Logger {
	return log.With(r.f.log, rootqueryid.AppendLogFields([]any{"user", r.userID, "scheduler_address", w.schedulerAddr, "reservation_id", reservationID, "slots", r.slots}, r.rootQueryID)...)
}

// reserve sends one RESERVE. When target is nil, the first free stream of any query-scheduler takes
// it, and reserve returns errNoReservationStreams when no stream supports queue reservation any
// more. Otherwise, the first free stream of target takes it, and reserve returns
// errReservationTargetGone when target stops or has no stream that supports queue reservation any
// more. Like a plain sub-request, it waits for a stream until ctx is done, and then returns the
// cause of ctx. When retry is true, reserve counts the RESERVE as a retry when a stream takes it.
func (r *queueReservation) reserve(ctx context.Context, reservationID string, target *frontendSchedulerWorker, retry bool) (reserveResult, error) {
	req := &reserveRequest{
		userID:        r.userID,
		rootQueryID:   r.rootQueryID,
		reservationID: reservationID,
		slots:         r.slots,
		reply:         make(chan reserveResult, 1),
	}

	if target == nil {
		select {
		case <-ctx.Done():
			return reserveResult{}, context.Cause(ctx)
		case <-r.allStreamsGone:
			return reserveResult{}, errNoReservationStreams
		case r.f.reserveCh <- req:
		}
	} else {
		select {
		case <-ctx.Done():
			return reserveResult{}, context.Cause(ctx)
		case <-target.ctx.Done():
			return reserveResult{}, errReservationTargetGone
		case <-target.reservationStreams.gone():
			return reserveResult{}, errReservationTargetGone
		case target.targetedReserveCh <- req:
		}
	}
	if retry {
		// A retry that the query cancels before the reply also counts.
		r.f.queueReservationRetries.Inc()
	}

	select {
	case res := <-req.reply:
		return res, nil
	case <-ctx.Done():
		// The query-scheduler can still grant the reservation. It ignores an abort that comes
		// before its reply, so abort only after the reply. A failed stream can follow a grant too.
		go func() {
			if res := <-req.reply; res.transportErr != nil || !reservationRejected(res.status) {
				r.f.closeReservation(res.worker, reservationID, r.rootQueryID, true)
			}
		}()
		return reserveResult{}, context.Cause(ctx)
	}
}

// reservationRejected returns true when status shows that the query-scheduler did not open the
// reservation.
func reservationRejected(status schedulerpb.SchedulerToFrontendStatus) bool {
	switch status {
	case schedulerpb.TOO_MANY_REQUESTS_PER_TENANT, schedulerpb.SHUTTING_DOWN, schedulerpb.ERROR:
		return true
	default:
		return false
	}
}

// enqueue sends freq as a sub-request of the reservation, once the reservation is granted. The
// sub-request does not retry on another query-scheduler, because the reservation is valid only on
// the query-scheduler that granted it.
func (r *queueReservation) enqueue(ctx context.Context, freq *frontendRequest) (chan<- cancelRequest, error) {
	select {
	case <-r.done:
	case <-ctx.Done():
		r.f.enqueueRequests.WithLabelValues("cancelled").Inc()
		return nil, context.Cause(ctx)
	}

	if r.plainPath {
		return r.f.enqueueRequestWithRetries(ctx, freq)
	}

	// The reserved path does not retry, so a lost stream or reservation counts as reservation_lost.
	outcome := "reservation_lost"
	defer func() {
		r.f.enqueueRequests.WithLabelValues(outcome).Inc()
	}()

	// A select picks at random among ready cases, and the ParallelismLimiter can grant a slot after
	// ctx is done. This check makes it less likely that a cancelled sub-request sends an ENQUEUE,
	// while the cancelled sub-requests in the queue hold all the reserved slots.
	if ctx.Err() != nil {
		outcome = "cancelled"
		return nil, context.Cause(ctx)
	}

	if r.err != nil {
		outcome = r.errOutcome
		return nil, r.err
	}

	freq.reservationID = r.reservationID
	w := r.worker

	select {
	case <-ctx.Done():
		outcome = "cancelled"
		return nil, context.Cause(ctx)
	case <-w.ctx.Done():
		r.abort()
		return nil, apierror.New(apierror.TypeInternal, "failed to enqueue request")
	case <-r.streamsGone:
		r.abort()
		return nil, apierror.New(apierror.TypeInternal, "failed to enqueue request")
	case w.reservedRequestsCh <- freq:
	}

	enqRes := <-freq.enqueue
	if enqRes.status == waitForResponse {
		outcome = "enqueued"
		return enqRes.cancelCh, nil
	}

	// Read before the abort below: a close that this query-frontend sent, or a loss of all streams,
	// also removes the reservation, so then the scheduler did not time it out.
	r.mu.Lock()
	closeSent := r.closeSent
	r.mu.Unlock()
	streamsLost := false
	select {
	case <-r.streamsGone:
		streamsLost = true
	default:
	}

	// The parent query fails, so the idle slots of the reservation are not needed any more.
	r.abort()

	// ctx can end after the check above, while the ENQUEUE is in flight.
	if ctx.Err() != nil {
		outcome = "cancelled"
		return nil, context.Cause(ctx)
	}

	switch enqRes.status {
	case failed:
		if enqRes.clientErr != nil {
			outcome = "invalid_request"
			return nil, httpgrpc.Errorf(http.StatusBadRequest, "failed to enqueue request: %s", enqRes.clientErr.Error())
		}
	case schedulerReturnedError:
		outcome = "scheduler_error"
		return nil, apierror.New(apierror.TypeInternal, enqRes.schedulerErr)
	case reservationNotFound:
		switch {
		case closeSent:
			// This query-frontend closed the reservation, because another sub-request of the
			// evaluation failed or the evaluation ended.
			outcome = "cancelled"
		case !streamsLost:
			outcome = "reservation_timed_out"
		}
		return nil, apierror.New(apierror.TypeInternal, enqRes.schedulerErr)
	case tooManyRequests:
		outcome = "too_many_requests"
	}

	// The other failures are a lost stream, a SHUTTING_DOWN or an unknown status, which count as
	// reservation_lost, and a 429. A reserved ENQUEUE cannot fail on the per-tenant limit, so a 429 is
	// unexpected here. All these failures after a granted reservation are internal.
	return nil, apierror.New(apierror.TypeInternal, "failed to enqueue request")
}

// Close closes the granted reservation once: an abort when aborted is true, otherwise a
// COMPLETE_RESERVATION. When the reservation is not granted yet, run sends the close after the grant.
func (r *queueReservation) Close(aborted bool) {
	r.mu.Lock()
	r.closed = true
	r.closeAborted = aborted
	granted := r.worker != nil
	r.mu.Unlock()

	if granted {
		r.sendClose(aborted)
	}
}

// abort aborts the granted reservation, unless the query-frontend already sent its close.
func (r *queueReservation) abort() {
	r.sendClose(true)
}

func (r *queueReservation) sendClose(aborted bool) {
	r.mu.Lock()
	if r.closeSent || r.worker == nil {
		r.mu.Unlock()
		return
	}
	r.closeSent = true
	w, reservationID := r.worker, r.reservationID
	r.mu.Unlock()

	r.f.closeReservation(w, reservationID, r.rootQueryID, aborted)
}

// closeReservation puts the close of the reservation on the cancel channel of w, and does not
// block. When aborted is true, the close is a CANCEL with the reservation ID and no query ID.
// Otherwise, the close is a COMPLETE_RESERVATION.
//
// When the channel is full, closeReservation drops the close, as DoProtobufRequest drops the
// CANCEL of a query. The query-scheduler then closes the reservation when it is idle for
// -query-scheduler.queue-reservation-timeout.
func (f *Frontend) closeReservation(w *frontendSchedulerWorker, reservationID, rootQueryID string, aborted bool) {
	select {
	case w.cancelCh <- cancelRequest{reservationID: reservationID, rootQueryID: rootQueryID, complete: !aborted}:
	default:
		level.Warn(f.log).Log(rootqueryid.AppendLogFields([]any{"msg", "failed to send queue reservation close to query-scheduler, queue full", "scheduler_address", w.schedulerAddr, "reservation_id", reservationID, "aborted", aborted}, rootQueryID)...)
	}
}
