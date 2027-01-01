package circuitbreaker

import (
	"github.com/failsafe-go/failsafe-go"
	"github.com/failsafe-go/failsafe-go/common"
	"github.com/failsafe-go/failsafe-go/internal"
	"github.com/failsafe-go/failsafe-go/internal/util"
	"github.com/failsafe-go/failsafe-go/policy"
)

// executor is a policy.Executor that handles failures according to a CircuitBreaker.
type executor[R any] struct {
	policy.BaseExecutor[R]
	*circuitBreaker[R]

	// The state that admitted an attempt. Only set on per-attempt executors, since hedges share the original.
	admitted circuitState[R]
}

var _ policy.Executor[any] = &executor[any]{}

// Apply acquires a permit before each attempt and records the attempt's result against the state that granted it. A
// result is dropped if the breaker has since transitioned, so that an execution admitted in an earlier state doesn't
// release a permit or count toward a threshold of the current state.
func (e *executor[R]) Apply(innerFn func(failsafe.Execution[R]) *common.PolicyResult[R]) func(failsafe.Execution[R]) *common.PolicyResult[R] {
	return func(exec failsafe.Execution[R]) *common.PolicyResult[R] {
		admitted := e.acquirePermit()
		if admitted == nil {
			return internal.FailureResult[R](ErrOpen)
		}

		result := util.ReleaseOnPanic(func() *common.PolicyResult[R] {
			return innerFn(exec)
		}, func() {
			e.releasePermitInState(admitted)
		})

		attempt := &executor[R]{BaseExecutor: e.BaseExecutor, circuitBreaker: e.circuitBreaker, admitted: admitted}
		attempt.Executor = attempt
		return attempt.PostExecute(exec.(policy.ExecutionInternal[R]), result)
	}
}

func (e *executor[R]) OnSuccess(exec policy.ExecutionInternal[R], result *common.PolicyResult[R]) {
	e.BaseExecutor.OnSuccess(exec, result)
	e.recordSuccessInState(e.admitted)
}

func (e *executor[R]) OnFailure(exec policy.ExecutionInternal[R], result *common.PolicyResult[R]) *common.PolicyResult[R] {
	e.BaseExecutor.OnFailure(exec, result)

	// Wrap the result in the execution, so it's available when computing a delay
	e.recordFailureInState(e.admitted, exec.CopyWithResult(result))
	return result
}
