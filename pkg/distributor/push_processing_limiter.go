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

	"github.com/grafana/mimir/pkg/util/globalerror"
)

const (
	pushProcessingLimitEnabledFlag   = "distributor.push-processing-limit.enabled"
	pushProcessingMaxConcurrencyFlag = "distributor.push-processing-limit.max-concurrency"
	pushProcessingMaxWaitFlag        = "distributor.push-processing-limit.max-wait"
)

var (
	errInvalidPushProcessingLimit = errors.Errorf("-%s and -%s must not be negative", pushProcessingMaxConcurrencyFlag, pushProcessingMaxWaitFlag)

	errPushProcessingMaxWaitReached = newInstanceLimitExceededError(errors.New(globalerror.DistributorMaxPushProcessingWait.MessageWithPerInstanceLimitConfig(
		"the write request has been rejected because the distributor is too busy to start processing it in time", pushProcessingMaxWaitFlag, pushProcessingMaxConcurrencyFlag)))
)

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
	slots        chan struct{}
	resume       chan struct{} // Passes a slot on to a request that waits for it after waitForNetwork.
	maxWait      time.Duration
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
		resume:  make(chan struct{}),
		maxWait: cfg.MaxWait,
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

// acquire waits for a slot, in order of arrival. Requests that resume after waitForNetwork go first, because they hold
// decoded data, and they aren't rejected, because that would waste the work that has been done for them.
func (l *pushProcessingLimiter) acquire(ctx context.Context, resumes bool) error {
	// The client may have gone while the request was waiting for something else.
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}

	select {
	case l.slots <- struct{}{}:
		l.waitDuration.Observe(0)
		return nil
	default:
	}

	start := time.Now()
	l.waiting.Inc()
	defer func() {
		l.waiting.Dec()
		l.waitDuration.Observe(time.Since(start).Seconds())
	}()

	var (
		resume  <-chan struct{}
		timeout <-chan time.Time
	)
	if resumes {
		resume = l.resume
	} else {
		timeout = time.After(l.maxWait)
	}
	select {
	case l.slots <- struct{}{}:
		return nil
	case <-resume:
		return nil
	case <-timeout:
		return errPushProcessingMaxWaitReached
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// pushProcessingSlot is what a request holds while it's processed. A request that is split by read compartment has more
// than one part, and they share its slot.
type pushProcessingSlot struct {
	limiter *pushProcessingLimiter

	mu    sync.Mutex
	held  bool
	parts int // How many parts are being processed. The slot is freed when there are none.
}

// addParts can be called on nil, which is the slot of a request that isn't limited.
func (s *pushProcessingSlot) addParts(n int) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	s.parts += n
	if s.parts == 0 && s.held {
		s.held = false
		select {
		case s.limiter.resume <- struct{}{}:
		default:
			<-s.limiter.slots
		}
	}
}

// waitForNetwork runs call, which waits for the network, without holding the push processing slot of the request that ctx
// belongs to. Otherwise, slow calls could take up all the slots, and other requests would be rejected while the CPU is
// idle. If call succeeds, the request then waits for a slot again.
func waitForNetwork(ctx context.Context, call func() error) error {
	rs, _ := ctx.Value(requestStateKey).(*requestState)
	if rs == nil || rs.pushProcessingSlot == nil {
		return call()
	}

	s := rs.pushProcessingSlot
	s.addParts(-1)
	err := call()

	// It's fine to hold the lock while waiting for the slot, because no other part is being processed at that point.
	s.mu.Lock()
	defer s.mu.Unlock()
	s.parts++
	if err == nil && !s.held {
		err = s.limiter.acquire(ctx, true)
		s.held = err == nil
	}
	return err
}
