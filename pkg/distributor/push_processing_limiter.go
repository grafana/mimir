// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"context"
	"flag"
	"runtime"
	"sync"
	"time"

	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.uber.org/atomic"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/util/globalerror"
)

const (
	pushProcessingLimitEnabledFlag   = "distributor.push-processing-limit.enabled"
	pushProcessingMaxConcurrencyFlag = "distributor.push-processing-limit.max-concurrency"
	pushProcessingMaxWaitFlag        = "distributor.push-processing-limit.max-wait"
)

var (
	errInvalidPushProcessingLimit = errors.Errorf("-%s and -%s must not be negative", pushProcessingMaxConcurrencyFlag, pushProcessingMaxWaitFlag)

	errPushProcessingMaxWaitReached = pushProcessingMaxWaitReachedError{errors.New(globalerror.DistributorMaxPushProcessingWait.MessageWithPerInstanceLimitConfig(
		"the write request has been rejected because the distributor is too busy to start processing it in time", pushProcessingMaxWaitFlag, pushProcessingMaxConcurrencyFlag))}
)

// pushProcessingMaxWaitReachedError is retryable, because the request was rejected before doing any work.
type pushProcessingMaxWaitReachedError struct{ error }

func (e pushProcessingMaxWaitReachedError) Cause() mimirpb.ErrorCause {
	return mimirpb.ERROR_CAUSE_INSTANCE_LIMIT
}

func (e pushProcessingMaxWaitReachedError) IsSoft() bool { return false }

var _ Error = pushProcessingMaxWaitReachedError{}

type PushProcessingLimitConfig struct {
	Enabled        bool          `yaml:"enabled" category:"experimental"`
	MaxConcurrency int           `yaml:"max_concurrency" category:"experimental"`
	MaxWait        time.Duration `yaml:"max_wait" category:"experimental"`
}

func (cfg *PushProcessingLimitConfig) RegisterFlags(f *flag.FlagSet) {
	f.BoolVar(&cfg.Enabled, pushProcessingLimitEnabledFlag, false, "Limit how many write requests this distributor decodes and processes at the same time. The time spent waiting for the network, such as when writing to the backend, doesn't count towards the limit. Requests over the limit wait for their turn before they're decoded. Only applies when ingest storage is enabled and is the only write backend.")
	f.IntVar(&cfg.MaxConcurrency, pushProcessingMaxConcurrencyFlag, 0, "Maximum number of write requests that are decoded and processed at the same time. 0 to use GOMAXPROCS.")
	f.DurationVar(&cfg.MaxWait, pushProcessingMaxWaitFlag, 2*time.Second, "How long a write request can wait for its turn to be processed before it's rejected with a retryable error.")
}

func (cfg *PushProcessingLimitConfig) Validate() error {
	if cfg.MaxConcurrency < 0 || cfg.MaxWait < 0 {
		return errInvalidPushProcessingLimit
	}
	return nil
}

// pushProcessingLimiter bounds how many write requests are decoded and processed at the same time.
//
// The other limits on inflight requests cover a request until the backend has acknowledged it. Most of that time is
// spent waiting, so they have to allow far more requests than there are CPUs. When the CPU is short, all the admitted
// requests would then be decoded together, hold their decoded data while they compete for the CPU, and time out.
type pushProcessingLimiter struct {
	slots   chan struct{}
	maxWait time.Duration

	// resume passes a slot on to a request that has already been processed in part. See pushProcessingSlot.waitForNetwork.
	resume chan struct{}

	waiting      atomic.Int64
	waitDuration prometheus.Histogram
}

// newPushProcessingLimiter returns nil if the limit is disabled.
func newPushProcessingLimiter(cfg PushProcessingLimitConfig, reg prometheus.Registerer) *pushProcessingLimiter {
	if !cfg.Enabled {
		return nil
	}

	maxConcurrency := cfg.MaxConcurrency
	if maxConcurrency == 0 {
		maxConcurrency = runtime.GOMAXPROCS(0)
	}

	l := &pushProcessingLimiter{
		slots:   make(chan struct{}, maxConcurrency),
		maxWait: cfg.MaxWait,
		resume:  make(chan struct{}),
		waitDuration: promauto.With(reg).NewHistogram(prometheus.HistogramOpts{
			Name:                            "cortex_distributor_push_processing_wait_duration_seconds",
			Help:                            "How long write requests waited for their turn to be processed, including the ones that were rejected.",
			NativeHistogramBucketFactor:     1.1,
			NativeHistogramMinResetDuration: 1 * time.Hour,
			NativeHistogramMaxBucketNumber:  100,
		}),
	}
	promauto.With(reg).NewGaugeFunc(prometheus.GaugeOpts{
		Name:        instanceLimitsMetric,
		Help:        instanceLimitsMetricHelp,
		ConstLabels: map[string]string{limitLabel: "max_push_processing_concurrency"},
	}, func() float64 { return float64(cap(l.slots)) })
	promauto.With(reg).NewGaugeFunc(prometheus.GaugeOpts{
		Name: "cortex_distributor_push_processing_requests",
		Help: "Current number of write requests being decoded and processed.",
	}, func() float64 { return float64(len(l.slots)) })
	promauto.With(reg).NewGaugeFunc(prometheus.GaugeOpts{
		Name: "cortex_distributor_push_processing_waiting_requests",
		Help: "Current number of write requests waiting for their turn to be processed.",
	}, func() float64 { return float64(l.waiting.Load()) })

	return l
}

// acquire waits until the request can be processed, in order of arrival. The returned slot must be released when the
// decoded data has been released.
func (l *pushProcessingLimiter) acquire(ctx context.Context) (*pushProcessingSlot, error) {
	// The client may have gone while the request was waiting for another limit.
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}

	select {
	case l.slots <- struct{}{}:
		l.waitDuration.Observe(0)
	default:
		if err := l.wait(ctx); err != nil {
			return nil, err
		}
	}
	return &pushProcessingSlot{limiter: l, held: true, processing: 1}, nil
}

func (l *pushProcessingLimiter) wait(ctx context.Context) error {
	start := time.Now()
	l.waiting.Inc()
	defer func() {
		l.waiting.Dec()
		l.waitDuration.Observe(time.Since(start).Seconds())
	}()

	timeout := time.NewTimer(l.maxWait)
	defer timeout.Stop()

	select {
	case l.slots <- struct{}{}:
		return nil
	case <-timeout.C:
		return errPushProcessingMaxWaitReached
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// pushProcessingSlot is what a request holds while it's processed. All methods can be called on nil, which is the slot
// of a request that isn't limited.
type pushProcessingSlot struct {
	limiter *pushProcessingLimiter

	mu   sync.Mutex
	held bool
	// processing is how many parts of the request are being processed. A request has more than one part when it's split
	// by read compartment, and all the parts share its slot.
	processing int
}

// pushProcessingSlotFromContext returns the slot of the request that ctx belongs to, or nil if it isn't limited.
func pushProcessingSlotFromContext(ctx context.Context) *pushProcessingSlot {
	if rs, ok := ctx.Value(requestStateKey).(*requestState); ok {
		return rs.pushProcessingSlot
	}
	return nil
}

// release frees the slot. It's safe to call it more than once.
func (s *pushProcessingSlot) release() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.releaseLocked()
}

func (s *pushProcessingSlot) releaseLocked() {
	if !s.held {
		return
	}
	s.held = false

	select {
	case s.limiter.resume <- struct{}{}:
	default:
		<-s.limiter.slots
	}
}

// split must be called before the request is split into parts that are processed concurrently. partDone must then be
// called once for each of them.
func (s *pushProcessingSlot) split(parts int) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.processing += parts - 1
}

// partDone frees the slot if no other part of the request is being processed.
func (s *pushProcessingSlot) partDone() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.processing--
	if s.processing == 0 {
		s.releaseLocked()
	}
}

// waitForNetwork runs call, which waits for the network, without holding the slot. Otherwise, slow calls could take up
// all the slots, and other requests would be rejected while the CPU is idle.
//
// If call succeeds, the request waits for a slot again. It goes before the requests that haven't been decoded yet, because
// it holds decoded data. The wait has no time limit other than ctx, because rejecting the request at this point would
// waste the work that has been done for it.
func (s *pushProcessingSlot) waitForNetwork(ctx context.Context, call func() error) error {
	if s == nil {
		return call()
	}

	s.partDone()
	err := call()

	// It's fine to hold the lock while waiting for the slot, because no other part is being processed at that point.
	s.mu.Lock()
	defer s.mu.Unlock()
	s.processing++
	if err != nil || s.held {
		return err
	}

	s.limiter.waiting.Inc()
	defer s.limiter.waiting.Dec()
	select {
	case s.limiter.slots <- struct{}{}:
	case <-s.limiter.resume:
	case <-ctx.Done():
		return context.Cause(ctx)
	}
	s.held = true
	return nil
}
