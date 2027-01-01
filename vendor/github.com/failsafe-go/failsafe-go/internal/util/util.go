package util

import (
	"context"
	"math"
	"math/rand/v2"
	"reflect"
	"time"
)

type number interface {
	~int | ~int64 | ~uint | ~uint64
}

func noop(_ error) {}

var errorType = reflect.TypeFor[error]()

// ErrorTypesMatch indicates whether the err or any unwrapped causes of the err are assignable to the target type. This is
// similar to the test that errors.As performs, but does not actually assign a value and allows a non-pointer target.
// This method also allows a non-pointer target for an error that's implemented with pointer receivers.
// Panics if target is nil or not an error.
func ErrorTypesMatch(err error, target any) bool {
	if err == nil {
		return false
	}
	if target == nil {
		panic("target cannot be nil")
	}
	targetType := reflect.TypeOf(target)
	if targetType.Kind() == reflect.Ptr {
		targetType = targetType.Elem()
	}
	if targetType.Kind() != reflect.Interface && !targetType.Implements(errorType) {
		// If targetType is not an error, convert it to a pointer and check again
		targetType = reflect.PointerTo(targetType)
		if !targetType.Implements(errorType) {
			panic("target must be interface or implement error")
		}
	}
	return errorAs(err, targetType)
}

func errorAs(err error, targetType reflect.Type) bool {
	for {
		if reflect.TypeOf(err).AssignableTo(targetType) {
			return true
		}
		switch x := err.(type) {
		case interface{ Unwrap() error }:
			err = x.Unwrap()
			if err == nil {
				return false
			}
		case interface{ Unwrap() []error }:
			for _, err := range x.Unwrap() {
				if err == nil {
					continue
				}
				if errorAs(err, targetType) {
					return true
				}
			}
			return false
		default:
			return false
		}
	}
}

// MergeContexts returns a context that is canceled when either ctx1 or ctx2 are Done.
func MergeContexts(ctx1, ctx2 context.Context) (context.Context, context.CancelCauseFunc) {
	if ctx1 == ctx2 {
		return ctx1, noop
	}
	bgContext := context.Background()
	if ctx1 == bgContext {
		return ctx2, noop
	}
	if ctx2 == bgContext {
		return ctx1, noop
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	merged := &mergedContext{
		Context: ctx,
		ctx1:    ctx1,
		ctx2:    ctx2,
	}
	go func() {
		select {
		case <-ctx.Done():
			return
		case <-ctx1.Done():
			cancel(ctx1.Err())
		case <-ctx2.Done():
			cancel(ctx2.Err())
		}
	}()
	return merged, cancel
}

// mergedContext wraps two parent contexts and checks both for values.
type mergedContext struct {
	context.Context // For Done(), Err()
	ctx1, ctx2      context.Context
}

// Value checks ctx1 first, then ctx2.
func (m *mergedContext) Value(key any) any {
	if val := m.ctx1.Value(key); val != nil {
		return val
	}
	return m.ctx2.Value(key)
}

// Deadline returns the earliest deadline from both parent contexts.
func (m *mergedContext) Deadline() (deadline time.Time, ok bool) {
	d1, ok1 := m.ctx1.Deadline()
	d2, ok2 := m.ctx2.Deadline()

	switch {
	case ok1 && ok2:
		if d1.Before(d2) {
			return d1, true
		}
		return d2, true
	case ok1:
		return d1, true
	case ok2:
		return d2, true
	default:
		return time.Time{}, false
	}
}

// AppliesToAny returns true if any of the biPredicates evaluate to true for the values.
func AppliesToAny[A any, B any](biPredicates []func(A, B) bool, value1 A, value2 B) bool {
	for _, p := range biPredicates {
		if p(value1, value2) {
			return true
		}
	}
	return false
}

// IsSame returns whether a and b are the same comparable value, such as the same pointer. Values that aren't comparable,
// such as slices, are never the same.
func IsSame[T any](a, b T) bool {
	av, bv := any(a), any(b)
	t := reflect.TypeOf(av)
	return t != nil && t == reflect.TypeOf(bv) && t.Comparable() && av == bv
}

// RoundDown returns the input rounded down to the nearest interval.
func RoundDown[T number](input T, interval T) T {
	return input - input%interval
}

func RandomDelayInRange[T number](delayMin T, delayMax T, random float64) T {
	min64 := float64(delayMin)
	max64 := float64(delayMax)
	return T(random*(max64-min64) + min64)
}

func RandomDelay[T number](delay T, jitter T, random float64) T {
	randomAddend := (1 - random*2) * float64(jitter)
	return delay + T(randomAddend)
}

func RandomDelayFactor[T number](delay T, jitterFactor float64, random float64) T {
	randomFactor := 1 + (1-random*2)*jitterFactor
	return T(float64(delay) * randomFactor)
}

func ApplyJitter[T number](delay T, jitter T, jitterFactor float64) T {
	if jitter != 0 {
		delay = RandomDelay(delay, jitter, rand.Float64())
	} else if jitterFactor != 0 {
		delay = RandomDelayFactor(delay, jitterFactor, rand.Float64())
	}
	return delay
}

// Smooth returns a value that is decreased by some portion of the oldValue, and increased by some portion of the
// newValue, based on the factor.
func Smooth(oldValue, newValue, factor float64) float64 {
	return oldValue*(1-factor) + newValue*factor
}

var log10Values []int

func init() {
	for range 100 {
		log10Values = append(log10Values, 1)
	}
	for i := 100; i < 1000; i++ {
		log10Values = append(log10Values, 2)
	}
}

func Log10Func(factor int) func(limit int) int {
	return func(limit int) int {
		if limit < len(log10Values) {
			return factor * log10Values[limit]
		}
		return factor * int(math.Log10(float64(limit)))
	}
}

type Clock interface {
	Now() time.Time
}

var WallClock = &wallClock{}

type wallClock struct {
}

func (wc *wallClock) Now() time.Time {
	return time.Now()
}

type Stopwatch interface {
	ElapsedTime() time.Duration

	Reset()
}

type wallClockStopwatch struct {
	startTime time.Time
}

func NewStopwatch() Stopwatch {
	return &wallClockStopwatch{
		startTime: time.Now(),
	}
}

func (s *wallClockStopwatch) ElapsedTime() time.Duration {
	return time.Since(s.startTime)
}

func (s *wallClockStopwatch) Reset() {
	s.startTime = time.Now()
}

func Round(v float64) float64 {
	return math.Round(v*100) / 100
}

// ReleaseOnPanic returns the result of fn, calling release first if fn panics. The panic is not recovered.
func ReleaseOnPanic[T any](fn func() T, release func()) T {
	returned := false
	defer func() {
		if !returned {
			release()
		}
	}()
	result := fn()
	returned = true
	return result
}
