package circuitbreaker

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/failsafe-go/failsafe-go"
	"github.com/failsafe-go/failsafe-go/internal/util"
	"github.com/failsafe-go/failsafe-go/policy"
)

// ErrOpen is returned when an execution is attempted against a circuit breaker that is open.
var ErrOpen = errors.New("circuit breaker open")

// State of a CircuitBreaker.
type State int

func (s State) String() string {
	switch s {
	case ClosedState:
		return "closed"
	case OpenState:
		return "open"
	case HalfOpenState:
		return "half-open"
	default:
		return "unknown"
	}
}

const (
	// ClosedState indicates the circuit is closed and fully functional, allowing executions to occur.
	ClosedState State = iota

	// OpenState indicates the circuit is opened and not allowing executions to occur.
	OpenState

	// HalfOpenState indicates the circuit is temporarily allowing executions to occur.
	HalfOpenState
)

/*
CircuitBreaker is a policy that temporarily blocks execution when a configured number of failures are exceeded. Circuit
breakers have three states: closed, open, and half-open. When a circuit breaker is in the ClosedState (default),
executions are allowed. If a configurable number of failures occur, optionally over some time period, the circuit
breaker transitions to OpenState. In the OpenState a circuit breaker will fail executions with ErrOpen.
After a configurable delay, the circuit breaker will transition to HalfOpenState. The delay can be fixed, computed via a
DelayFunc, or randomized, and can be jittered to desynchronize the half-open probes of breakers that opened together. In
the HalfOpenState a configurable number of trial executions will be allowed, after which the circuit breaker will
transition to either ClosedState or OpenState depending on how many were successful.

A circuit breaker can be count based or time based:

  - Count based circuit breakers will transition between states when recent execution results exceed a threshold.
  - Time based circuit breakers will transition between states when recent execution results exceed a threshold within a time
    period. A minimum number of executions must be performed in order for a state transition to occur. Time based circuit breakers
    use a sliding window to aggregate execution results. The window is divided into 10 time slices, each representing 1/10th
    of the failureThresholdingPeriod. As time progresses, statistics for old time slices are gradually discarded, which
    smoothes the calculation of success and failure rates.

R is the execution result type. This type is concurrency safe.
*/
type CircuitBreaker[R any] interface {
	failsafe.ResultAgnosticPolicy[R]

	// Open opens the CircuitBreaker.
	Open()

	// HalfOpen half-opens the CircuitBreaker.
	HalfOpen()

	// Close closes the CircuitBreaker.
	Close()

	// IsOpen returns whether the CircuitBreaker is open.
	IsOpen() bool

	// IsHalfOpen returns whether the CircuitBreaker is half-open.
	IsHalfOpen() bool

	// IsClosed returns whether the CircuitBreaker is closed.
	IsClosed() bool

	// State returns the State of the CircuitBreaker.
	State() State

	// RemainingDelay returns the remaining delay until the circuit is half-opened and allows another execution, when in the
	// OpenState, else returns 0 when in other states.
	RemainingDelay() time.Duration

	// Metrics returns metrics for the CircuitBreaker.
	Metrics() Metrics

	// TryAcquirePermit tries to acquire a permit to use the circuit breaker and returns whether a permit was acquired.
	// Permission will be automatically released when a result or failure is recorded.
	//
	// Results recorded directly are applied to the circuit breaker's current state, so callers should only record
	// results for permits they acquired in that state. Executions run through failsafe.With handle this automatically.
	TryAcquirePermit() bool

	// RecordResult records an execution result as a success or failure based on the failure handling configuration.
	RecordResult(result R)

	// RecordError records an error as a success or failure based on the failure handling configuration.
	RecordError(err error)

	// RecordSuccess records an execution success.
	RecordSuccess()

	// RecordFailure records an execution failure.
	RecordFailure()
}

type Metrics interface {
	// Executions returns the number of executions recorded in the current state when the state is ClosedState or
	// HalfOpenState. When the state is OpenState, this returns the executions recorded during the previous ClosedState.
	//
	// For count based thresholding, the max number of executions is limited to the execution threshold. For time based
	// thresholds, the number of executions may vary within the thresholding period.
	Executions() uint

	// Failures returns the number of failures recorded in the current state when in a ClosedState or HalfOpenState. When
	// in OpenState, this returns the failures recorded during the previous ClosedState.
	//
	// For count based thresholds, the max number of failures is based on the failure threshold. For time based thresholds,
	// the number of failures may vary within the failure thresholding period.
	Failures() uint

	// FailureRate returns the rate of failed executions in the current state when in a ClosedState or HalfOpenState. When
	// in OpenState, this returns the rate recorded during the previous ClosedState.
	//
	// The rate is based on the configured failure thresholding capacity.
	FailureRate() float64

	// Successes returns the number of successes recorded in the current state when in a ClosedState or HalfOpenState.
	// When in OpenState, this returns the successes recorded during the previous ClosedState.
	//
	// The max number of successes is based on the success threshold.
	Successes() uint

	// SuccessRate returns rate of successful executions in the current state when in a ClosedState or HalfOpenState. When
	// in OpenState, this returns the successes recorded during the previous ClosedState.
	//
	// The rate is based on the configured success thresholding capacity.
	SuccessRate() float64
}

// StateChangedEvent indicates a CircuitBreaker's state has changed.
type StateChangedEvent struct {
	OldState State
	NewState State
	metrics  *eventMetrics
	context  context.Context
}

// Metrics returns metrics from the CircuitBreaker old state.
func (e *StateChangedEvent) Metrics() Metrics {
	return e.metrics
}

// Context returns the context configured for the execution, else context.Background if none was configured. For
// executions involving a timeout or hedge, each attempt will get a separate child context.
func (e *StateChangedEvent) Context() context.Context {
	return e.context
}

type circuitBreaker[R any] struct {
	config[R]
	mu sync.Mutex

	// Guarded by mu
	state circuitState[R]
}

func (*circuitBreaker[R]) ResultAgnostic() {}

func (cb *circuitBreaker[R]) TryAcquirePermit() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.tryAcquirePermit()
}

func (cb *circuitBreaker[R]) Open() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.open(nil)
}

func (cb *circuitBreaker[R]) HalfOpen() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.halfOpen()
}

func (cb *circuitBreaker[R]) Close() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.close()
}

func (cb *circuitBreaker[R]) State() State {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state.state()
}

func (cb *circuitBreaker[R]) RemainingDelay() time.Duration {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state.remainingDelay()
}

func (cb *circuitBreaker[R]) Metrics() Metrics {
	return cb
}

func (cb *circuitBreaker[R]) IsOpen() bool {
	return cb.State() == OpenState
}

func (cb *circuitBreaker[R]) IsHalfOpen() bool {
	return cb.State() == HalfOpenState
}

func (cb *circuitBreaker[R]) IsClosed() bool {
	return cb.State() == ClosedState
}

func (cb *circuitBreaker[R]) Executions() uint {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state.ExecutionCount()
}

func (cb *circuitBreaker[R]) Failures() uint {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state.FailureCount()
}

func (cb *circuitBreaker[R]) FailureRate() float64 {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state.FailureRate()
}

func (cb *circuitBreaker[R]) Successes() uint {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state.SuccessCount()
}

func (cb *circuitBreaker[R]) SuccessRate() float64 {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state.SuccessRate()
}

func (cb *circuitBreaker[R]) RecordFailure() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.recordFailure(nil)
}

func (cb *circuitBreaker[R]) RecordError(err error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.recordResult(*new(R), err)
}

func (cb *circuitBreaker[R]) RecordResult(result R) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.recordResult(result, nil)
}

func (cb *circuitBreaker[R]) RecordSuccess() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.recordSuccess()
}

func (cb *circuitBreaker[R]) ToExecutor(_ R) any {
	cbe := &executor[R]{
		BaseExecutor: policy.BaseExecutor[R]{
			BaseFailurePolicy: &cb.BaseFailurePolicy,
		},
		circuitBreaker: cb,
	}
	cbe.Executor = cbe
	return cbe
}

// Transitions to the newState if not already in that state and calls listener after transitioning.
//
// Requires external locking.
func (cb *circuitBreaker[R]) transitionTo(newState State, exec failsafe.Execution[R], listener func(StateChangedEvent)) {
	currentState := cb.state
	if currentState.state() != newState {
		switch newState {
		case ClosedState:
			cb.state = newClosedState(cb)
		case OpenState:
			cb.state = newOpenState(cb, cb.state, cb.getDelay(exec))
		case HalfOpenState:
			cb.state = newHalfOpenState(cb)
		}

		if listener != nil || cb.stateChangedListener != nil {
			ctx := context.Background()
			if exec != nil {
				ctx = exec.Context()
			}
			event := StateChangedEvent{
				OldState: currentState.state(),
				NewState: newState,
				metrics:  &eventMetrics{currentState},
				context:  ctx,
			}

			cb.mu.Unlock()
			if listener != nil {
				listener(event)
			}
			if cb.stateChangedListener != nil {
				cb.stateChangedListener(event)
			}
			cb.mu.Lock()
		}
	}
}

type eventMetrics struct {
	stats util.ExecutionStats
}

func (m *eventMetrics) Executions() uint {
	return m.stats.ExecutionCount()
}

func (m *eventMetrics) Failures() uint {
	return m.stats.FailureCount()
}

func (m *eventMetrics) FailureRate() float64 {
	return m.stats.FailureRate()
}

func (m *eventMetrics) Successes() uint {
	return m.stats.SuccessCount()
}

func (m *eventMetrics) SuccessRate() float64 {
	return m.stats.SuccessRate()
}

// Requires external locking.
func (cb *circuitBreaker[R]) tryAcquirePermit() bool {
	return cb.state.tryAcquirePermit()
}

// acquirePermit tries to acquire a permit and returns the state that granted it, else nil. The state is used later to
// verify that the breaker hasn't changed state before recording an execution result.
func (cb *circuitBreaker[R]) acquirePermit() circuitState[R] {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if !cb.tryAcquirePermit() {
		return nil
	}
	// Read after acquiring, since acquiring may transition from an open to a half-open state
	return cb.state
}

// recordSuccessInState records a success if the breaker is still in the admitted state. Otherwise the result is
// dropped, since the current state did not admit the execution and has no permit for it.
func (cb *circuitBreaker[R]) recordSuccessInState(admitted circuitState[R]) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.state == admitted {
		cb.recordSuccess()
	}
}

// recordFailureInState records a failure if the breaker is still in the admitted state. Otherwise the result is
// dropped, since the current state did not admit the execution and has no permit for it.
func (cb *circuitBreaker[R]) recordFailureInState(admitted circuitState[R], exec failsafe.Execution[R]) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.state == admitted {
		cb.recordFailure(exec)
	}
}

// releasePermitInState returns a permit without recording a result, if the breaker is still in the admitted state.
// Otherwise there's nothing to release, since the current state did not admit the execution.
func (cb *circuitBreaker[R]) releasePermitInState(admitted circuitState[R]) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.state == admitted {
		cb.state.releasePermit()
	}
}

// getDelay returns the delay to wait in the OpenState before transitioning to HalfOpenState. It resolves the base
// delay from the DelayFunc, else the fixed delay, else a configured random delay range, and then applies any configured
// jitter. Jitter desynchronizes the half-open probes of many breakers that opened at the same time.
func (cb *circuitBreaker[R]) getDelay(exec failsafe.Execution[R]) time.Duration {
	var delay time.Duration
	if computed := cb.ComputeDelay(exec); computed != -1 {
		delay = computed
	} else if cb.Delay != 0 {
		delay = cb.Delay
	} else if cb.delayMin != 0 && cb.delayMax != 0 {
		delay = time.Duration(util.RandomDelayInRange(cb.delayMin.Nanoseconds(), cb.delayMax.Nanoseconds(), rand.Float64()))
	}
	if delay != 0 {
		delay = util.ApplyJitter(delay, cb.jitter, cb.jitterFactor)
	}
	return max(0, delay)
}

// Opens the circuit breaker and considers the execution when computing the delay before the circuit breaker
// will transition to half open.
//
// Requires external locking.
func (cb *circuitBreaker[R]) open(execution failsafe.Execution[R]) {
	cb.transitionTo(OpenState, execution, cb.openListener)
}

// Requires external locking.
func (cb *circuitBreaker[R]) close() {
	cb.transitionTo(ClosedState, nil, cb.closeListener)
}

// Requires external locking.
func (cb *circuitBreaker[R]) halfOpen() {
	cb.transitionTo(HalfOpenState, nil, cb.halfOpenListener)
}

// Requires external locking.
func (cb *circuitBreaker[R]) recordResult(result R, err error) {
	if cb.IsFailure(result, err) {
		cb.recordFailure(nil)
	} else {
		cb.recordSuccess()
	}
}

// Requires external locking.
func (cb *circuitBreaker[R]) recordSuccess() {
	cb.state.RecordSuccess()
	cb.state.checkThresholdAndReleasePermit(nil)
}

// Requires external locking.
func (cb *circuitBreaker[R]) recordFailure(exec failsafe.Execution[R]) {
	cb.state.RecordFailure()
	cb.state.checkThresholdAndReleasePermit(exec)
}

func (cb *circuitBreaker[R]) Reset() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.close()
	cb.state.Reset()
}
