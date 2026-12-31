package circuitbreaker

import (
	"time"

	"github.com/failsafe-go/failsafe-go"
	"github.com/failsafe-go/failsafe-go/internal/util"
)

// The default number of buckets to aggregate time-based stats into.
const defaultBucketCount = 10

func newStats[R any](config *config[R], supportsTimeBased bool, capacity uint) util.ExecutionStats {
	if supportsTimeBased && config.failureThresholdingPeriod != 0 {
		return util.NewTimedStats(defaultBucketCount, config.failureThresholdingPeriod, config.clock)
	}
	return util.NewCountingStats(capacity)
}

// State of a CircuitBreaker.
// Implementations are not concurrency safe and must be guarded externally.
type circuitState[R any] interface {
	util.ExecutionStats
	state() State
	remainingDelay() time.Duration
	tryAcquirePermit() bool
	checkThresholdAndReleasePermit(exec failsafe.Execution[R])

	// releasePermit returns a permit that was acquired but will never be recorded, without recording a result.
	releasePermit()
}

type closedState[R any] struct {
	breaker *circuitBreaker[R]
	util.ExecutionStats
}

func newClosedState[R any](breaker *circuitBreaker[R]) *closedState[R] {
	var capacity uint
	if breaker.failureExecutionThreshold != 0 {
		capacity = breaker.failureExecutionThreshold
	} else {
		capacity = breaker.failureThresholdingCapacity
	}
	return &closedState[R]{
		breaker:        breaker,
		ExecutionStats: newStats(&breaker.config, true, capacity),
	}
}

func (s *closedState[R]) state() State {
	return ClosedState
}

func (s *closedState[R]) remainingDelay() time.Duration {
	return 0
}

func (s *closedState[R]) tryAcquirePermit() bool {
	return true
}

func (s *closedState[R]) releasePermit() {
}

// Checks to see if the executions and failure thresholds have been exceeded, opening the circuit if so.
func (s *closedState[R]) checkThresholdAndReleasePermit(exec failsafe.Execution[R]) {
	// Execution threshold can only be set for time based thresholding
	if s.ExecutionCount() >= s.breaker.failureExecutionThreshold {
		// Failure rate threshold can only be set for time based thresholding
		failureRateThreshold := s.breaker.failureRateThreshold
		if (failureRateThreshold != 0 && s.FailureRate() >= failureRateThreshold) ||
			(failureRateThreshold == 0 && s.FailureCount() >= s.breaker.failureThreshold) {
			s.breaker.open(exec)
		}
	}
}

type openState[R any] struct {
	breaker *circuitBreaker[R]
	util.ExecutionStats
	startTime time.Time
	delay     time.Duration
}

func newOpenState[R any](breaker *circuitBreaker[R], previousState circuitState[R], delay time.Duration) *openState[R] {
	return &openState[R]{
		breaker:        breaker,
		ExecutionStats: previousState,
		startTime:      breaker.clock.Now(),
		delay:          delay,
	}
}

func (s *openState[R]) state() State {
	return OpenState
}

func (s *openState[R]) remainingDelay() time.Duration {
	return max(0, s.delay-s.breaker.clock.Now().Sub(s.startTime))
}

func (s *openState[R]) tryAcquirePermit() bool {
	if s.breaker.clock.Now().Sub(s.startTime) >= s.delay {
		s.breaker.halfOpen()
		return s.breaker.tryAcquirePermit()
	}
	return false
}

func (s *openState[R]) checkThresholdAndReleasePermit(_ failsafe.Execution[R]) {
}

func (s *openState[R]) releasePermit() {
}

type halfOpenState[R any] struct {
	breaker *circuitBreaker[R]
	util.ExecutionStats
	permittedExecutions uint
}

func newHalfOpenState[R any](breaker *circuitBreaker[R]) *halfOpenState[R] {
	capacity := breaker.successThresholdingCapacity
	if capacity == 0 {
		capacity = breaker.failureExecutionThreshold
	}
	if capacity == 0 {
		capacity = breaker.failureThresholdingCapacity
	}
	return &halfOpenState[R]{
		breaker:             breaker,
		ExecutionStats:      newStats[R](&breaker.config, false, capacity),
		permittedExecutions: capacity,
	}
}

func (s *halfOpenState[R]) state() State {
	return HalfOpenState
}

func (s *halfOpenState[R]) remainingDelay() time.Duration {
	return 0
}

func (s *halfOpenState[R]) tryAcquirePermit() bool {
	if s.permittedExecutions > 0 {
		s.permittedExecutions--
		return true
	}
	return false
}

func (s *halfOpenState[R]) releasePermit() {
	s.permittedExecutions++
}

/*
Checks to determine if a threshold has been met and the circuit should be opened or closed.
  - If a success threshold is configured, the circuit is opened or closed based on whether the ratio was exceeded.
  - Else the circuit is opened or closed based on whether the failure threshold was exceeded.

A permit is released before returning.
*/
func (s *halfOpenState[R]) checkThresholdAndReleasePermit(exec failsafe.Execution[R]) {
	var successesExceeded bool
	var failuresExceeded bool

	successThreshold := s.breaker.successThreshold
	if successThreshold != 0 {
		successThresholdingCapacity := s.breaker.successThresholdingCapacity
		successesExceeded = s.SuccessCount() >= successThreshold
		failuresExceeded = s.FailureCount() > successThresholdingCapacity-successThreshold
	} else {
		// Failure rate threshold can only be set for time based thresholding
		failureRateThreshold := s.breaker.failureRateThreshold
		if failureRateThreshold != 0 {
			// Execution threshold can only be set for time based thresholding
			executionThresholdExceeded := s.ExecutionCount() >= s.breaker.failureExecutionThreshold
			failuresExceeded = executionThresholdExceeded && s.FailureRate() >= failureRateThreshold
			successesExceeded = executionThresholdExceeded && s.SuccessRate() > 1-failureRateThreshold
		} else {
			failureThresholdingCapacity := s.breaker.failureThresholdingCapacity
			failureThreshold := s.breaker.failureThreshold
			failuresExceeded = s.FailureCount() >= failureThreshold
			successesExceeded = s.SuccessCount() > failureThresholdingCapacity-failureThreshold
		}
	}

	if successesExceeded {
		s.breaker.close()
	} else if failuresExceeded {
		s.breaker.open(exec)
	}
	s.permittedExecutions++
}
