## 0.9.9

### Bug Fixes

- Fixed #147 - `failsafehttp` should close response bodies that policies discard. Responses that a `RetryPolicy` retries, that a `HedgePolicy` or `Timeout` doesn't return, or that a `Fallback` replaces, previously leaked their connections. Discarded bodies are now drained, up to 4KB, and closed, so their connections can be reused. Retried bodies are released before the retry delay.
- Fixed #144 - Canceling a merged context now stops its watcher goroutine. Previously, each request that merged a request context with an executor context left a goroutine running until one of those contexts ended. Thanks to @2748109647 for the report and fix in #145.
- Fixed #146 - `failsafehttp` now closes request bodies that it buffers for retries, including when reading them fails.
- Fixed #150 - `WithAny` and `ComposeAny` now pass the inner policy's execution to the user function, so cancellation from a `Timeout` reaches `exec.Canceled()`.
- Fixed #148 - A `CircuitBreaker` now ignores results from executions that were admitted in an earlier state. Previously, a late result could release a half-open permit it never took, allowing extra trial executions, and count toward the half-open thresholds.
- Fixed #155 - A bursty `RateLimiter` no longer accumulates more than one period's permits after a deficit. Thanks to @RajivRanganath for the fix.
- Fixed #149 - An `AdaptiveThrottler` now counts the executions it rejects, so it no longer admits more than `1 / (1 - failureRateThreshold)` executions per accepted one. A `PriorityThrottler` also now records the levels of rejected executions. Thanks to @nicdumz for the report and fix.
- A prioritized `AdaptiveLimiter` now records the levels of rejected executions while it's full, not just admitted ones, so its `Prioritizer`'s rejection threshold reflects the traffic offered rather than only what was admitted. This is the same issue that #149 fixed for `PriorityThrottler`.
- Fixed #153 - Executions that panic now release their `Bulkhead`, `AdaptiveLimiter`, `CircuitBreaker`, and retry budget permits, and stop their `Timeout` timer. Thanks to @susheelg1197 for the fix for `Bulkhead` and `AdaptiveLimiter`.

### Changes

- An `AdaptiveThrottler` now rejects more aggressively under sustained overload, since rejected executions count toward its failure rate. See #149.
- When retries are exceeded, the response in `retrypolicy.ExceededError.LastResult` now has a closed body. Use `ReturnLastFailure` to receive the last response with its body intact.
- `OnRetry` listeners now receive a response whose body has already been closed. `OnRetryScheduled` and `OnRetriesExceeded` listeners may still read the body.

## 0.9.8

### Improvements

- Added #142 - Random and jitter delay support added for circuit breakers.
- Added #143 - `OnAcquired` and `OnReleased` listeners to `Bulkhead` for tracking executions that hold a permit.

### Changes

- Upgraded Go dependency to 1.22.

## 0.9.7

### Bug Fixes

- Fixed #136 - `failsafegrpc.NewUnaryClientInterceptor` should preserve per request contexts.
- Fixed #139 - Budgets should correctly threshold against min concurrency.
- Fixed #141 - An exceeded budget should not cause hedges to fail.

### Improvements

- Added dynamic delay support for hedge policies.

## 0.9.6

### Bug Fixes

- Fixed #134 - Avoid leaking child contexts when an executor context is configured.

### Improvements

- Added `WithMaxLimitStabilizationWindow` to provide support for stabilization windows that mitigate fluctuating limits when setting the max limit.
- Added `WithMaxLimitFunc` to `AdaptiveLimiter`, allowing the max limit to be configured as desired based on current inflights.

### API Changes

- `adaptivelimiter.Builder.WithMaxLimitFactorDecay` now expects a second parameter: `minLimitFactor`, which allows you configure the min limit factor when decay is used.

## 0.9.5

- Added `MaxLimitFactorDecay` to `AdaptiveLimiter`, allowing the limit's headroom to vary relative to inflights.

## 0.9.4

### Improvements

- Added `AdaptiveLimiter.MaxInflight` metric, to indicate the max executions that were inflight during the last sampling period.

## 0.9.3

### Bug Fixes

- Fixed #123 - `failsafehttp` client should not cancel merged contexts until response Body is closed.

## 0.9.2

### Bug Fixes

- Fixed #122 - better preserving context information when using a gRPC client interceptor.
- Fixed `AdaptiveLimiter` not dropping permits when an execution is canceled and the `failsafe.With` API is used.

## 0.9.1

### Improvements

- Changed the level tracker, which is used for execution prioritization, to use a windowed data structure rather than a TDigest, for tracking level distributions. This is more performant and accurate in most cases.

## 0.9.0

### API Changes

- `failsafe.Get`, `Run`, and similar methods were removed. `failsafe.With` is now the standard way of using Failsafe. `failsafe.NewExecutor` was also removed in favor of `failsafe.With`.
  - This consolidation was meant to provide a single way of using the API, and better matches how Failsafe-go composes policies around a function, ex: `failsafe.With(retryPolicy, circuitBreaker).Get(fn)` creates a composition that can be read from left to right: `retryPolicy(circuitBreaker(fn))`. The original purpose for the `failsafe.Get` function was to workaround a limitation in Go's generic type inference, which is no longer needed after Go 1.21.
- `Executor.RunWithExecutionAsync` was renamed to `Executor.RunAsyncWithExecution`, and similar for get.

## 0.8.5

### Improvements

- Add support for `failsafe.WithAny` and `ComposeAny` which allows shared policies with `any` as the result type, such as common circuit breakers, to be composed with policies that have specific result types.

## 0.8.4

### Improvements

- `Budget` can be configured directly on retry and hedge policies.

## 0.8.3

### Improvements

- New `Budget` policy, which can set a max budget for retries or hedges across a system.

## 0.8.2

### Improvements

- Improve `UsageTracker` performance.

## 0.8.1

### Improvements

- New `UsageTracker` which can track usage and enforce fairness when prioritizing executions.

## 0.8.0

### Improvements

- New `AdaptiveThrottler` policy.
- Improved gRPC `tap.ServerInHandle` support to perform `CanAcquirePermit` checks on policies, when possible, so as to not block execution.

### API Changes

- Breaking change: the `circuitbreaker.Builder` `WithFailureRateThreshold` method now expects the `failureRateThreshold` parameter to be a `float64`, rather than an int representing a percentage. This brings the circuit breaker's API inline with the rest of the library, where rates are represented with `float64`. The `WithFailureRateThreshold` method will panic if a value > 1 is provided.
- Similarly, the `circuitbreaker.Metrics` `SuccessRate` and `FailureRate` methods now return a `float64` instead of an int representing a percentage.

## 0.7.0

### Improvements

- New `AdaptiveLimiter` policy.
- Added grpc and http integration for adaptive limiters.
- Added support for failsafehttp server Handlers.

### API Changes

- The builder creation methods through the library had their names changed from `Builder()` to `NewBuilder()`, and so on.
- The policy builder types were renamed from, for example: `RetryPolicyBuilder` to `Builder`.

## 0.6.9

### Bug Fixes

- Fixed #73 - Retries should re-read request bodies.

## 0.6.8

### Bug Fixes

- Fixed #65 - Mixing `failsafehttp.RetryPolicy` with `HedgePolicy` causes contexts to be canceled early.

### Improvements

- Added `Context()` to `circuitbreaker.StateChangedEvent`.

## 0.6.7

### Improvements

- Added `HandleErrorTypes` to match errors by type in retry policies, circuit breakers, and fallbacks. This is similar to the matching that `errors.As` does.
- Added `RetryPolicyBuilder.AbortOnErrorTypes`.
- Added `HedgePolicyBuilder.CancelOnErrorTypes`.

### API Changes

- Renamed the `retrypolicy.ExceededError` `LastResult()` to `LastResult` and `LastError()` to `LastError`.

## 0.6.6

### Bug Fixes

- Always expose metrics from old state in `StateChangedEvent`.

## 0.6.5

### Improvements

- Added gRPC unary client, unary server, and server inHandle support.
- Expose `Context()` in event listeners.
- Improve HTTP context cancellation.
- Add `Metrics()` to `circuitbreaker.StateChangedEvent`.
- Default `failsafehttp.RetryPolicyBuilder()` to abort on `context.Canceled`.

## 0.6.4

### Bug Fixes

- Improve bulkhead handling of short max wait times.

## 0.6.3

### Improvements

- Optimized memory usage in time based circuit breakers.

## 0.6.2

### Improvements

- New CachePolicy.

## 0.6.1

### Improvements

- Better support for `HedgePolicy` and `Timeout` composition

## 0.6.0

### Improvements

- Added HTTP support via `failsafehttp.NewRoundTripper`

### Bug Fixes

- Fixed #32 - `RetryPolicy` with no max retries.

## 0.5.0

### Improvements

- Added a new `HedgePolicy`

## 0.4.5

### Bug Fixes

- Fixed #29 - `RetryPolicy` `WithMaxDuration` not working

## 0.4.4

### Improvements

- Added `CircuitBreaker.RemainingDelay()`

### API Changes

- Renamed `retrypolicy.ErrRetriesExceeded` to `retrypolicy.ErrExceeded`
- Renamed `retrypolicy.RetriesExceededError` to `retrypolicy.ExceededError`
- Renamed `circuitbreaker.ErrCircuitBreakerOpen` to `circuitbreaker.ErrOpen`
- Renamed `bulkhead.ErrBulkheadFull` to `bulkhead.ErrFull`
- Renamed `ratelimiter.ErrRateLimitExceeded` to `ratelimiter.ErrExceeded`
- Renamed `timeout.ErrTimeoutExceeded` to `timeout.ErrExceeded`
- Renamed `BulkheadBuilder.OnBulkheadFull` to `OnFull`

## 0.4.2

### Bug Fixes

- Fixed #23 - `RetryPolicy` backoff not computing

## 0.4.1

### Bug Fixes

- Fixed #22 - `RetryPolicy` with `ReturnLastFailure` returning too late

## 0.4.0

### Improvements

- Always cancel Context on when a Timeout policy is exceeded

### API changes

- Rename Fn -> Func and DelayFunction -> DelayFunc
- Change some params from int to uint

## 0.3.1

### Improvements

- Lazily create canceled channels.
- Propagate cancellations to contexts.

## 0.3.0

- Initial Release