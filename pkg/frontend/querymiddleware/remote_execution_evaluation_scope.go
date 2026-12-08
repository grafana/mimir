// SPDX-License-Identifier: AGPL-3.0-only

package querymiddleware

import (
	"context"
	"errors"
	"sync"
)

var (
	errRemoteExecutionEvaluationScopeSealed = errors.New("remote execution group registered after the evaluation scope was sealed")
	errRemoteExecutionEvaluationScopeClosed = errors.New("remote execution group registered after the evaluation scope was closed")
)

// RemoteExecutionOptions configures remote execution in the query-frontend middlewares.
type RemoteExecutionOptions struct {
	// Enabled sends the queries to queriers as remote execution sub-requests of an MQE evaluation
	// in the query-frontend.
	Enabled bool

	// QueueReservationEnabled reserves query-scheduler queue slots for the sub-requests of an evaluation.
	QueueReservationEnabled bool

	// StopEagerLoadingAfterStart stops the eager loading of the responses of an evaluation when
	// every sub-request of the evaluation has started to receive its response.
	StopEagerLoadingAfterStart bool
}

// RemoteExecutionEvaluationScope collects the remote execution groups of one MQE evaluation on the
// query-frontend. The query-frontend uses it for two purposes:
//   - To reserve query-scheduler queue slots for the sub-requests of the groups.
//   - To find out when every group has started to receive its response.
//
// The query-frontend eagerly loads the response of a group when the evaluation can need the first
// messages of every group before it reads the rest of any group. Without eager loading, the groups
// that have a querier can wait for the query-frontend to read their responses, while the
// query-frontend waits for a group that cannot get a querier. When every group has started, every
// group has a querier, so the query-frontend can stop eager loading and read each response when the
// evaluation needs it.
//
// The query-frontend reports the start of a group when the first querier message of its response
// arrives, before the evaluation reads it. A request that ends before a querier message arrives also
// reports the start, because it never holds a querier.
//
// The RemoteExecutionGroupEvaluator of each group calls Register in Prepare, and Seal when
// AfterPrepare sends its sub-request. The query-frontend calls SealAndReserve when it sends the
// sub-request. MQE calls AfterPrepare only after Prepare returned for all operators, so the scope
// counts every group of the evaluation.
//
// Use NewRemoteExecutionEvaluationScope to create a scope. The zero value is not usable.
type RemoteExecutionEvaluationScope struct {
	mu               sync.Mutex
	groups           int
	pendingStarts    int
	sealed           bool
	reserved         bool
	closed           bool
	reservation      RemoteExecutionReservation
	allStarted       chan struct{}
	allStartedClosed bool
}

// RemoteExecutionReservation is the queue reservation of a sealed RemoteExecutionEvaluationScope.
type RemoteExecutionReservation interface {
	// Close tells the query-scheduler that the evaluation sends no more sub-requests, so that it
	// releases the idle slots. It aborts the reservation when aborted is true, and completes it
	// otherwise. It must not block.
	Close(aborted bool)
}

// RemoteExecutionEvaluationMember is the registration of one group, which Register returns.
type RemoteExecutionEvaluationMember struct {
	scope *RemoteExecutionEvaluationScope

	// started is guarded by scope.mu.
	started bool
}

// NewRemoteExecutionEvaluationScope returns the scope of one MQE evaluation, with no groups.
func NewRemoteExecutionEvaluationScope() *RemoteExecutionEvaluationScope {
	return &RemoteExecutionEvaluationScope{allStarted: make(chan struct{})}
}

// Register adds one group to the scope. It returns an error when the scope is already sealed or
// closed, because then the scope cannot count the group. MQE calls Prepare for all operators
// before AfterPrepare, so this error shows a bug.
func (s *RemoteExecutionEvaluationScope) Register() (*RemoteExecutionEvaluationMember, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, errRemoteExecutionEvaluationScopeClosed
	}
	if s.sealed {
		return nil, errRemoteExecutionEvaluationScopeSealed
	}

	s.groups++
	s.pendingStarts++
	return &RemoteExecutionEvaluationMember{scope: s}, nil
}

// Seal stops the registration of groups. AllStarted fires only after the scope is sealed, so that
// it cannot fire before every group has registered.
func (m *RemoteExecutionEvaluationMember) Seal() {
	s := m.scope
	s.mu.Lock()
	defer s.mu.Unlock()

	s.sealed = true
	s.closeAllStartedIfDone()
}

// SealAndReserve stops the registration of groups and returns the reservation of the scope. The
// first call calls newReservation with the number of registered groups. Later calls return the
// same reservation. The reservation is nil when newReservation returns nil, or when the scope is
// closed. newReservation runs with the lock of the scope held, so it must not block.
func (m *RemoteExecutionEvaluationMember) SealAndReserve(newReservation func(groups int) RemoteExecutionReservation) RemoteExecutionReservation {
	s := m.scope
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.reserved {
		s.reserved = true
		s.sealed = true
		if !s.closed {
			s.reservation = newReservation(s.groups)
		}
		s.closeAllStartedIfDone()
	}

	return s.reservation
}

// Started records that the group has received the first message of its response, or that it
// never will, for example because its request failed or all of its nodes closed. Only the first
// call has an effect.
func (m *RemoteExecutionEvaluationMember) Started() {
	s := m.scope
	s.mu.Lock()
	defer s.mu.Unlock()

	if m.started {
		return
	}

	m.started = true
	s.pendingStarts--
	s.closeAllStartedIfDone()
}

// AllStarted returns a channel that the scope closes when every group of the evaluation has started.
func (m *RemoteExecutionEvaluationMember) AllStarted() <-chan struct{} {
	return m.scope.allStarted
}

// closeAllStartedIfDone must be called with s.mu held. Seal, SealAndReserve and Started all call it,
// also after allStarted is closed, so closeAllStartedIfDone must close allStarted only once.
func (s *RemoteExecutionEvaluationScope) closeAllStartedIfDone() {
	if s.allStartedClosed || !s.sealed || s.pendingStarts > 0 {
		return
	}

	s.allStartedClosed = true
	close(s.allStarted)
}

// Close stops the scope, and closes its reservation if it has one. The evaluation calls it when
// it is done, with aborted true when the evaluation failed or was cancelled.
func (s *RemoteExecutionEvaluationScope) Close(aborted bool) {
	s.mu.Lock()
	s.closed = true
	r := s.reservation
	s.mu.Unlock()

	if r != nil {
		r.Close(aborted)
	}
}

// ContextWithRemoteExecutionEvaluationScope returns a copy of ctx that carries the scope of the
// evaluation. The RemoteExecutionGroupEvaluator of each group registers in it.
func ContextWithRemoteExecutionEvaluationScope(ctx context.Context, scope *RemoteExecutionEvaluationScope) context.Context {
	return context.WithValue(ctx, remoteExecutionEvaluationScopeKey, scope)
}

// RemoteExecutionEvaluationScopeFromContext returns the scope that ctx carries, or nil when ctx
// has no scope.
func RemoteExecutionEvaluationScopeFromContext(ctx context.Context) *RemoteExecutionEvaluationScope {
	if v := ctx.Value(remoteExecutionEvaluationScopeKey); v != nil {
		return v.(*RemoteExecutionEvaluationScope)
	}

	return nil
}

// ContextWithRemoteExecutionEvaluationMember returns a copy of ctx that carries the registration
// of one group. The query-frontend reads it when it sends the sub-request of the group.
func ContextWithRemoteExecutionEvaluationMember(ctx context.Context, member *RemoteExecutionEvaluationMember) context.Context {
	return context.WithValue(ctx, remoteExecutionEvaluationMemberKey, member)
}

// RemoteExecutionEvaluationMemberFromContext returns the registration that ctx carries, or nil
// when ctx has none.
func RemoteExecutionEvaluationMemberFromContext(ctx context.Context) *RemoteExecutionEvaluationMember {
	if v := ctx.Value(remoteExecutionEvaluationMemberKey); v != nil {
		return v.(*RemoteExecutionEvaluationMember)
	}

	return nil
}
