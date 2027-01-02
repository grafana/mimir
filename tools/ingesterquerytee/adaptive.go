// SPDX-License-Identifier: AGPL-3.0-only

package ingesterquerytee

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-kit/log/level"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/time/rate"
	"google.golang.org/grpc/metadata"
)

const (
	// The most the replay rate changes by in one step, either way: the CPU it causes shows a step later.
	maxRateStep = 2
	// How much of the CPU's relative distance to the target the replay rate covers in one step, on a log scale.
	rateGain = 0.5
)

type sampledRead struct {
	fullMethod, method string
	req                frame
	md                 metadata.MD
	at                 time.Time
}

// readSampler keeps the latest reads, to replay ones from the last window.
type readSampler struct {
	mu     sync.Mutex
	reads  []sampledRead
	next   int
	window time.Duration
	// Reads recorded since the last take, for the replay's first rate.
	recorded int
}

func newReadSampler(capacity int, window time.Duration) *readSampler {
	return &readSampler{reads: make([]sampledRead, 0, capacity), window: window}
}

// record keeps the read, in place of the oldest once full. The request and metadata are the read's own, which nothing
// modifies.
func (s *readSampler) record(read sampledRead) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Assign timestamps under the lock so the ring stays ordered across concurrent reads.
	read.at = time.Now()
	s.recorded++
	if len(s.reads) < cap(s.reads) {
		s.reads = append(s.reads, read)
		return
	}
	s.reads[s.next] = read
	s.next = (s.next + 1) % len(s.reads)
}

// sample returns a uniformly selected read from the current replay window.
func (s *readSampler) sample(now time.Time) (sampledRead, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(s.reads)
	cutoff := now.Add(-s.window)
	first := sort.Search(n, func(i int) bool {
		return !s.reads[(s.next+i)%n].at.Before(cutoff)
	})
	if first == n {
		return sampledRead{}, false
	}
	fraction, ok := randomFraction()
	if !ok {
		return sampledRead{}, false
	}
	index := first + int(fraction*float64(n-first))
	return s.reads[(s.next+index)%n], true
}

func (s *readSampler) hasRecentReads(now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(s.reads)
	if n == 0 {
		return false
	}
	newest := s.reads[(s.next+n-1)%n]
	return !newest.at.Before(now.Add(-s.window))
}

func (s *readSampler) takeRecorded() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.recorded
	s.recorded = 0
	return n
}

// nextReplayRate moves the replay rate towards the one that keeps the CPU at the target: by the CPU's relative
// distance to it, damped, on a log scale, as the CPU of replays grows with their rate but not in proportion to it.
func nextReplayRate(current, cpu, target, minRate, maxRate float64) float64 {
	distance := math.Max(-1, math.Min(1, (target-cpu)/target))
	step := math.Max(1/maxRateStep, math.Min(maxRateStep, math.Exp(rateGain*distance)))
	return math.Max(minRate, math.Min(maxRate, math.Max(current, minRate)*step))
}

// cpuScraper reads a process's CPU from the process_cpu_seconds_total of its metrics endpoint.
type cpuScraper struct {
	url    string
	client *http.Client
}

func (s cpuScraper) cpuSeconds(ctx context.Context) (float64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.url, nil)
	if err != nil {
		return 0, err
	}
	// The text format, which is read line by line until the metric.
	req.Header.Set("Accept", "text/plain")
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("metrics endpoint returned %s", resp.Status)
	}
	return parseCPUSeconds(bufio.NewScanner(resp.Body))
}

func parseCPUSeconds(scanner *bufio.Scanner) (float64, error) {
	// Ingesters expose long label sets.
	scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for scanner.Scan() {
		value, ok := strings.CutPrefix(scanner.Text(), "process_cpu_seconds_total ")
		if !ok {
			continue
		}
		// A timestamp may follow the value.
		value, _, _ = strings.Cut(value, " ")
		seconds, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return 0, err
		}
		if math.IsNaN(seconds) || math.IsInf(seconds, 0) || seconds < 0 {
			return 0, errors.New("process_cpu_seconds_total must be finite and nonnegative")
		}
		return seconds, nil
	}
	if err := scanner.Err(); err != nil {
		return 0, err
	}
	return 0, errors.New("process_cpu_seconds_total not found")
}

type adaptiveReplay struct {
	p        *Proxy
	sampler  *readSampler
	scraper  cpuScraper
	limiter  *rate.Limiter
	inFlight chan struct{}

	rate     prometheus.Gauge
	cpu      prometheus.Gauge
	replays  *prometheus.CounterVec
	failures prometheus.Counter
}

func newAdaptiveReplay(p *Proxy) (*adaptiveReplay, []prometheus.Collector) {
	cfg := p.cfg
	a := &adaptiveReplay{
		p:       p,
		sampler: newReadSampler(cfg.AdaptiveSamples, cfg.AdaptiveWindow),
		scraper: cpuScraper{url: cfg.PrimaryMetricsURL, client: &http.Client{Timeout: cfg.AdaptiveInterval / 2}},
		// No replay until the first step sets a rate.
		limiter:  rate.NewLimiter(0, 0),
		inFlight: make(chan struct{}, cfg.AdaptiveMaxInFlight),
		rate: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "ingester_query_tee_adaptive_replay_rate", Help: "Reads a second -amplification-target-cpu replays to all backends.",
		}),
		cpu: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "ingester_query_tee_adaptive_primary_cpu", Help: "The primary ingester's CPU, in cores, that -amplification-target-cpu keeps at its target.",
		}),
		replays: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingester_query_tee_adaptive_replays_total", Help: "Reads -amplification-target-cpu replayed, by outcome: sent, no_sample when no read of the last window was found, or dropped at -amplification-max-in-flight.",
		}, []string{"result"}),
		failures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingester_query_tee_adaptive_scrape_failures_total", Help: "Failed reads of the primary ingester's CPU.",
		}),
	}
	return a, []prometheus.Collector{a.rate, a.cpu, a.replays, a.failures}
}

func (a *adaptiveReplay) record(fullMethod, method string, req frame, md metadata.MD) {
	a.sampler.record(sampledRead{fullMethod: fullMethod, method: method, req: req, md: md})
}

func (a *adaptiveReplay) run(ctx context.Context) {
	go a.replay(ctx)
	a.control(ctx)
}

// control sets the replay rate every -amplification-interval from the primary's CPU over it.
func (a *adaptiveReplay) control(ctx context.Context) {
	cfg := a.p.cfg
	ticker := time.NewTicker(cfg.AdaptiveInterval)
	defer ticker.Stop()
	var lastSeconds float64
	var lastAt time.Time
	var started bool
	current := 0.0
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		seconds, err := a.scraper.cpuSeconds(ctx)
		now := time.Now()
		hasReads := a.sampler.hasRecentReads(now)
		if !hasReads {
			// Without eligible reads, lower CPU does not indicate capacity for more replay.
			a.sampler.takeRecorded()
			if started {
				a.setReplayRate(0)
				started = false
			}
		}
		if err != nil {
			a.failures.Inc()
			level.Warn(a.p.logger).Log("msg", "failed to read the primary ingester's CPU", "err", err)
			continue
		}
		// A restart resets the counter: start the interval over.
		if lastAt.IsZero() || seconds < lastSeconds {
			lastSeconds, lastAt = seconds, now
			if !started {
				a.sampler.takeRecorded()
			}
			continue
		}
		elapsed := now.Sub(lastAt).Seconds()
		cpu := (seconds - lastSeconds) / elapsed
		lastSeconds, lastAt = seconds, now
		a.cpu.Set(cpu)
		if !hasReads {
			continue
		}
		if !started {
			// Use the read rate over the same interval as CPU, which may span missed scrapes.
			current = float64(a.sampler.takeRecorded()) / elapsed
			started = true
		}
		current = nextReplayRate(current, cpu, cfg.AdaptiveTargetCPU, 1, cfg.AdaptiveMaxRate)
		a.setReplayRate(current)
	}
}

func (a *adaptiveReplay) setReplayRate(current float64) {
	a.rate.Set(current)
	a.limiter.SetLimit(rate.Limit(current))
	burst := 0
	if current > 0 {
		burst = max(1, int(current/10))
	}
	a.limiter.SetBurst(burst)
}

// replay sends reads sampled from the last window to all backends at the limiter's rate.
func (a *adaptiveReplay) replay(ctx context.Context) {
	for {
		if err := a.limiter.Wait(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			// There's no rate before the first step.
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		read, ok := a.sampler.sample(time.Now())
		if !ok {
			a.replays.WithLabelValues("no_sample").Inc()
			continue
		}
		select {
		case a.inFlight <- struct{}{}:
		default:
			a.replays.WithLabelValues("dropped").Inc()
			continue
		}
		a.replays.WithLabelValues("sent").Inc()
		go func() {
			defer func() { <-a.inFlight }()
			a.p.sendCopy(read.fullMethod, read.method, read.req, read.md)
		}()
	}
}
