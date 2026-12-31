package common

// PolicyResult represents an execution result for a policy. If a policy is done handling a result or is no longer able
// to handle a result, such as when retries are exceeded, the PolicyResult should be marked as done.
type PolicyResult[R any] struct {
	Result R
	Error  error
	// Done indicates whether an execution is done or if retries may be needed.
	Done bool
	// Success indicates that a failure did not occur, or the policy was successful in handling the failure/
	Success bool
	// SuccessAll indicates whether the policy and all inner policies were successful.
	SuccessAll bool
	// DiscardFn, if set, releases resources held by Result, such as an HTTP response body.
	DiscardFn func()
}

// WithDone returns a new Result for the done and success values.
func (pr *PolicyResult[R]) WithDone(done bool, success bool) *PolicyResult[R] {
	c := *pr
	c.Done = done
	c.Success = success
	c.SuccessAll = success && c.SuccessAll
	return &c
}

// WithFailure returns a new Result that is marked as not successful.
func (pr *PolicyResult[R]) WithFailure() *PolicyResult[R] {
	c := *pr
	c.Success = false
	c.SuccessAll = false
	return &c
}
