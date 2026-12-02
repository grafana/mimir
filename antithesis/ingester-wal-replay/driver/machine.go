// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"context"
	"fmt"
	"log"
	"math"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"hegel.dev/go/hegel"
)

// The workload has no model of what Mimir stores: the property it tests, that a WAL replay finds a
// series record for every record it replays, is asserted in the TSDB's own code. The driver's job
// is to produce the WAL histories that could break it: series churn, series revived after the head
// dropped them, stale markers, out-of-order and rejected samples, the same new series appended by
// concurrent appenders, compactions, idle tenants, and restarts at any of those moments.

const (
	kindGauge = iota
	kindCounter
	kindHistogram
	kindFloatHistogram
	kindCustomBuckets
)

type family struct {
	name       string
	kind       int
	metricType int // MetricMetadata.MetricType.
	unit, help string
}

var families = []family{
	{"walrp_gauge", kindGauge, 2, "", "A gauge."},
	{"walrp_requests_total", kindCounter, 1, "", "A counter, with exemplars."},
	{"walrp_latency_seconds", kindHistogram, 3, "seconds", "A native histogram with integer counts."},
	{"walrp_size_bytes", kindFloatHistogram, 3, "bytes", "A native histogram with float counts."},
	{"walrp_duration_seconds", kindCustomBuckets, 3, "seconds", "A native histogram with custom buckets."},
}

// seriesPerFamily is the number of series of each family in one generation of a tenant.
const seriesPerFamily = 20

var staleNaN = math.Float64frombits(0x7ff0000000000002)

type tenant struct {
	id string

	mu           sync.Mutex
	gen          int
	dormantUntil time.Time
	wokeUp       bool // A push after a dormant period hasn't been accepted yet.
}

type ingester struct {
	host string

	mu          sync.Mutex
	lastRestart time.Time
	cooldown    time.Duration
	restarted   bool // Restarted, and not yet seen ready.
	lastFlush   time.Time
}

type machine struct {
	c       *cluster
	tenants []*tenant
	ings    []*ingester

	raceSeq      atomic.Int64
	eventuallyMu sync.Mutex
	inEventually atomic.Bool
	eventuallyOn bool

	failuresMu   sync.Mutex
	failureLogAt map[string]time.Time
}

func newMachine(c *cluster, tenantIDs []string, eventuallyOn bool) *machine {
	m := &machine{c: c, eventuallyOn: eventuallyOn, failureLogAt: map[string]time.Time{}}
	for _, id := range tenantIDs {
		m.tenants = append(m.tenants, &tenant{id: id})
	}
	for _, host := range c.ingesters {
		m.ings = append(m.ings, &ingester{host: host})
	}
	return m
}

// waitIfEventually blocks a rule for good once an eventually started. The eventually exits the
// driver, and rules that returned at once would make the engine spin.
func (m *machine) waitIfEventually() {
	if m.inEventually.Load() {
		select {}
	}
}

// skip is how a rule that decides not to act returns. The engine starts the next round as soon as
// every worker's rule returns, so rounds where no rule waits for the system would spin, and use
// the CPU that the system needs.
func skip() {
	time.Sleep(25 * time.Millisecond)
}

// logFailure logs a failure at most once a minute per key, so that a down component doesn't
// flood the log.
func (m *machine) logFailure(key, format string, args ...any) {
	m.failuresMu.Lock()
	defer m.failuresMu.Unlock()
	if time.Since(m.failureLogAt[key]) < time.Minute {
		return
	}
	m.failureLogAt[key] = time.Now()
	log.Printf(format, args...)
}

func seriesLabels(f family, gen, idx int, extra ...label) []label {
	ls := []label{
		{"__name__", f.name},
		{"gen", strconv.Itoa(gen)},
		{"idx", strconv.Itoa(idx)},
	}
	return append(ls, extra...)
}

// drawTimestamp draws a sample timestamp relative to now: mostly recent, sometimes out of order
// within the 5m out-of-order window, too old for it, or ahead of the clock.
func drawTimestamp(tc hegel.TestCase, now int64) int64 {
	switch mode := hegel.Draw(tc, hegel.Integers(0, 19)); {
	case mode < 13:
		return now - hegel.Draw(tc, hegel.Integers[int64](0, 2_000))
	case mode < 17:
		return now - hegel.Draw(tc, hegel.Integers[int64](5_000, 240_000))
	case mode < 18:
		return now - hegel.Draw(tc, hegel.Integers[int64](360_000, 1_200_000))
	default:
		return now + hegel.Draw(tc, hegel.Integers[int64](1_000, 120_000))
	}
}

// histogramAt returns a valid histogram of the family's kind. Its counts are a function of the
// timestamp, so that a retried sample is an exact duplicate.
func histogramAt(kind int, ts int64, schema int32) histogram {
	k := uint64(ts/1000%50) + 1
	switch kind {
	case kindCustomBuckets:
		// Buckets (-Inf, 0.1], (0.1, 0.5], (0.5, 1], (1, 5], (5, +Inf].
		return histogram{
			countInt:       k + 4,
			sum:            float64(k) * 0.3,
			schema:         -53,
			positiveSpans:  []bucketSpan{{0, 5}},
			positiveDeltas: []int64{int64(k), 1 - int64(k), 0, 0, 0},
			customValues:   []float64{0.1, 0.5, 1, 5},
			ts:             ts,
		}
	case kindFloatHistogram:
		return histogram{
			isFloat:        true,
			countFloat:     float64(3*k+1) + 0.5,
			sum:            float64(k) * 1.5,
			schema:         schema,
			zeroThreshold:  0.001,
			zeroCountFloat: 1.5,
			positiveSpans:  []bucketSpan{{0, 2}, {1, 1}},
			positiveCounts: []float64{float64(k), float64(k + 1), float64(k) - 1},
			ts:             ts,
		}
	default:
		return histogram{
			countInt:       3*k + 2,
			sum:            float64(k) * 1.5,
			schema:         schema,
			zeroThreshold:  0.001,
			zeroCountInt:   1,
			positiveSpans:  []bucketSpan{{0, 3}},
			positiveDeltas: []int64{int64(k), 1, -1},
			ts:             ts,
		}
	}
}

// addSample adds one sample of the series' family at ts to s. A stale marker is a float sample
// on every kind of series, as Prometheus writes it.
func addSample(s *timeSeries, f family, ts int64, stale bool, schema int32) {
	switch {
	case stale:
		s.samples = append(s.samples, sample{staleNaN, ts})
	case f.kind == kindGauge:
		s.samples = append(s.samples, sample{float64(ts%100_000) / 8, ts})
	case f.kind == kindCounter:
		s.samples = append(s.samples, sample{float64(ts) / 1000, ts})
	default:
		s.histograms = append(s.histograms, histogramAt(f.kind, ts, schema))
	}
}

func (m *machine) drawTenant(tc hegel.TestCase) *tenant {
	return m.tenants[hegel.Draw(tc, hegel.Integers(0, len(m.tenants)-1))]
}

func (m *machine) drawIngester(tc hegel.TestCase) *ingester {
	return m.ings[hegel.Draw(tc, hegel.Integers(0, len(m.ings)-1))]
}

func drawSource(tc hegel.TestCase) int {
	return hegel.Draw(tc, hegel.SampledFrom([]int{sourceAPI, sourceAPI, sourceAPI, sourceOTLP, sourceRule}))
}

// RulePush writes samples of the tenant's current series, and sometimes of series of earlier
// generations, which the head may have dropped already.
func (m *machine) RulePush(tc hegel.TestCase) {
	m.waitIfEventually()
	t := m.drawTenant(tc)
	t.mu.Lock()
	gen, dormant := t.gen, time.Now().Before(t.dormantUntil)
	t.mu.Unlock()
	if dormant {
		skip()
		return
	}

	now := time.Now().UnixMilli()
	req := writeRequest{source: drawSource(tc)}
	used := map[int]bool{}
	nSeries := hegel.Draw(tc, hegel.Integers(1, 60))
	for range nSeries {
		fi := hegel.Draw(tc, hegel.Integers(0, len(families)-1))
		f := families[fi]
		used[fi] = true
		idx := hegel.Draw(tc, hegel.Integers(0, seriesPerFamily-1))
		g := gen
		switch r := hegel.Draw(tc, hegel.Integers(0, 9)); {
		case r == 7 || r == 8:
			g = max(0, gen-1)
		case r == 9:
			g = hegel.Draw(tc, hegel.Integers(0, gen))
		}
		s := timeSeries{labels: seriesLabels(f, g, idx)}
		schema := int32(idx % 4)
		ts := drawTimestamp(tc, now)
		for i := range hegel.Draw(tc, hegel.Integers(1, 3)) {
			if i > 0 {
				// Later samples of a series in the same request: newer, a duplicate timestamp, or
				// older, which the head only finds out of order when it commits.
				switch hegel.Draw(tc, hegel.Integers(0, 3)) {
				case 0, 1:
					ts += hegel.Draw(tc, hegel.Integers[int64](1, 15_000))
				case 2:
				case 3:
					ts -= hegel.Draw(tc, hegel.Integers[int64](1, 15_000))
				}
			}
			addSample(&s, f, ts, hegel.Draw(tc, hegel.WeightedBooleans(0.03)), schema)
		}
		if f.kind == kindCounter && len(s.samples) > 0 && hegel.Draw(tc, hegel.WeightedBooleans(0.3)) {
			last := s.samples[len(s.samples)-1]
			s.exemplars = append(s.exemplars, exemplar{
				labels: []label{{"trace_id", fmt.Sprintf("%016x", hegel.Draw(tc, hegel.Integers[int64](0, 1<<40)))}},
				value:  last.value,
				ts:     last.ts,
			})
		}
		req.series = append(req.series, s)
	}
	if hegel.Draw(tc, hegel.WeightedBooleans(0.2)) {
		for fi := range used {
			f := families[fi]
			req.metadata = append(req.metadata, metricMetadata{f.metricType, f.name, f.help, f.unit})
		}
	}

	status, msg, err := push(context.Background(), m.c.client, m.c.pushURL(), t.id, req)
	switch {
	case err != nil:
		m.logFailure("push-error", "push to %s failed: %v", t.id, err)
	case status/100 == 2:
		assert.Reachable("a push was accepted", map[string]any{"source": sourceNames[req.source]})
		t.mu.Lock()
		woke := t.wokeUp
		t.wokeUp = false
		t.mu.Unlock()
		if woke {
			assert.Reachable("a push to a tenant was accepted after it was idle", map[string]any{"tenant": t.id})
		}
	default:
		m.logFailure(fmt.Sprintf("push-%d", status), "push to %s rejected: %s", t.id, msg)
	}
}

// RulePushFromTwoSources writes the same new series twice at once, with two sources. Ingesters
// append the writes of each source with their own appenders, so the series is appended by two
// appenders concurrently, one of which creates it.
func (m *machine) RulePushFromTwoSources(tc hegel.TestCase) {
	m.waitIfEventually()
	t := m.drawTenant(tc)
	t.mu.Lock()
	dormant := time.Now().Before(t.dormantUntil)
	t.mu.Unlock()
	if dormant {
		skip()
		return
	}
	pairs := [][2]int{{sourceAPI, sourceOTLP}, {sourceAPI, sourceRule}, {sourceOTLP, sourceRule}}
	pair := pairs[hegel.Draw(tc, hegel.Integers(0, len(pairs)-1))]

	race := strconv.FormatInt(m.raceSeq.Add(1), 10)
	now := time.Now().UnixMilli()
	var series []timeSeries
	for idx := range hegel.Draw(tc, hegel.Integers(1, 20)) {
		f := families[hegel.Draw(tc, hegel.Integers(0, len(families)-1))]
		s := timeSeries{labels: seriesLabels(f, 0, idx, label{"race", race})}
		addSample(&s, f, now, false, 0)
		series = append(series, s)
	}
	// The second write is an exact duplicate, or a newer sample, so that both are appended.
	offset := hegel.Draw(tc, hegel.SampledFrom([]int64{0, 1, 1000}))

	var wg sync.WaitGroup
	var accepted atomic.Int32
	for i, source := range pair {
		req := writeRequest{source: source}
		for _, s := range series {
			c := timeSeries{labels: s.labels}
			for _, smp := range s.samples {
				c.samples = append(c.samples, sample{smp.value, smp.ts + int64(i)*offset})
			}
			for _, h := range s.histograms {
				h.ts += int64(i) * offset
				c.histograms = append(c.histograms, h)
			}
			req.series = append(req.series, c)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			status, msg, err := push(context.Background(), m.c.client, m.c.pushURL(), t.id, req)
			switch {
			case err != nil:
				m.logFailure("race-push-error", "push from two sources to %s failed: %v", t.id, err)
			case status/100 == 2:
				accepted.Add(1)
			default:
				m.logFailure(fmt.Sprintf("race-push-%d", status), "push from two sources to %s rejected: %s", t.id, msg)
			}
		}()
	}
	wg.Wait()
	if accepted.Load() == 2 {
		assert.Reachable("the same new series were pushed from two sources at once", map[string]any{
			"sources": sourceNames[pair[0]] + "," + sourceNames[pair[1]],
			"series":  len(series),
		})
	}
}

// RuleChurn starts a new generation of a tenant's series, and marks some of the previous
// generation's series stale, as Prometheus does when targets go away.
func (m *machine) RuleChurn(tc hegel.TestCase) {
	m.waitIfEventually()
	if !hegel.Draw(tc, hegel.WeightedBooleans(0.2)) {
		skip()
		return
	}
	t := m.drawTenant(tc)
	t.mu.Lock()
	if time.Now().Before(t.dormantUntil) {
		t.mu.Unlock()
		skip()
		return
	}
	t.gen++
	gen := t.gen
	t.mu.Unlock()

	now := time.Now().UnixMilli()
	req := writeRequest{source: drawSource(tc)}
	staleAll := hegel.Draw(tc, hegel.Booleans())
	for _, f := range families {
		for idx := range seriesPerFamily {
			if staleAll || hegel.Draw(tc, hegel.WeightedBooleans(0.3)) {
				s := timeSeries{labels: seriesLabels(f, gen-1, idx)}
				addSample(&s, f, now, true, 0)
				req.series = append(req.series, s)
			}
		}
	}
	log.Printf("churn: tenant %s starts generation %d, marks %d series of generation %d stale", t.id, gen, len(req.series), gen-1)
	if len(req.series) == 0 {
		skip()
		return
	}
	if status, msg, err := push(context.Background(), m.c.client, m.c.pushURL(), t.id, req); err != nil || status/100 != 2 {
		m.logFailure("stale-push", "stale markers for %s not accepted: %d %s %v", t.id, status, msg, err)
	}
}

// RuleDormancy stops the writes to a tenant for a while, so that its TSDB goes idle: ingesters
// compact idle heads, and close and delete idle TSDBs.
func (m *machine) RuleDormancy(tc hegel.TestCase) {
	m.waitIfEventually()
	defer skip()
	if !hegel.Draw(tc, hegel.WeightedBooleans(0.01)) {
		return
	}
	// The first tenant is never dormant, so that some tenant always takes writes.
	t := m.tenants[hegel.Draw(tc, hegel.Integers(1, len(m.tenants)-1))]
	d := hegel.Draw(tc, hegel.SampledFrom([]time.Duration{90 * time.Second, 4 * time.Minute, 8 * time.Minute}))
	t.mu.Lock()
	defer t.mu.Unlock()
	if time.Now().Before(t.dormantUntil) {
		return
	}
	t.dormantUntil = time.Now().Add(d)
	t.wokeUp = true
	log.Printf("dormancy: tenant %s stops for %s", t.id, d)
}

// RuleFlush asks an ingester to compact heads and ship blocks now.
func (m *machine) RuleFlush(tc hegel.TestCase) {
	m.waitIfEventually()
	if !hegel.Draw(tc, hegel.WeightedBooleans(0.1)) {
		skip()
		return
	}
	ing := m.drawIngester(tc)
	tenantID := ""
	if hegel.Draw(tc, hegel.Booleans()) {
		tenantID = m.drawTenant(tc).id
	}
	ing.mu.Lock()
	if time.Since(ing.lastFlush) < 15*time.Second {
		ing.mu.Unlock()
		skip()
		return
	}
	ing.lastFlush = time.Now()
	ing.mu.Unlock()

	if err := m.c.flush(context.Background(), ing.host, tenantID); err != nil {
		m.logFailure("flush-"+ing.host, "flush of %s (tenant %q) failed: %v", ing.host, tenantID, err)
		return
	}
	log.Printf("flush: %s (tenant %q)", ing.host, tenantID)
	assert.Reachable("an ingester accepted a flush", map[string]any{"host": ing.host, "tenant": tenantID})
}

// RuleRestart kills or stops Mimir in an ingester container, and the supervisor starts it again,
// so that the ingester replays its WAL. A restart can land at any point: during appends, a
// compaction, a checkpoint, the replay of the previous restart, or the closing of an idle TSDB.
func (m *machine) RuleRestart(tc hegel.TestCase) {
	m.waitIfEventually()
	if !hegel.Draw(tc, hegel.WeightedBooleans(0.2)) {
		skip()
		return
	}
	ing := m.drawIngester(tc)
	signal := hegel.Draw(tc, hegel.SampledFrom([]string{"KILL", "KILL", "TERM"}))
	cooldown := hegel.Draw(tc, hegel.SampledFrom([]time.Duration{2 * time.Second, 15 * time.Second, 45 * time.Second, 2 * time.Minute, 5 * time.Minute}))

	ing.mu.Lock()
	if time.Since(ing.lastRestart) < ing.cooldown {
		ing.mu.Unlock()
		skip()
		return
	}
	ing.lastRestart = time.Now()
	ing.cooldown = cooldown
	ing.mu.Unlock()

	ready := m.c.ingesterReady(context.Background(), ing.host) == nil
	if err := m.c.restart(context.Background(), ing.host, signal); err != nil {
		m.logFailure("restart-"+ing.host, "restart of %s with %s failed: %v", ing.host, signal, err)
		return
	}
	log.Printf("restart: %s with %s (was ready: %t)", ing.host, signal, ready)
	ing.mu.Lock()
	ing.restarted = true
	ing.mu.Unlock()
	if ready {
		assert.Reachable("a ready ingester was restarted", map[string]any{"host": ing.host, "signal": signal})
	} else {
		assert.Reachable("an ingester was restarted before it was ready again", map[string]any{"host": ing.host, "signal": signal})
	}
}

// RuleObserveIngesters notes the ingesters that are ready again after a restart.
func (m *machine) RuleObserveIngesters(tc hegel.TestCase) {
	m.waitIfEventually()
	defer skip()
	for _, ing := range m.ings {
		ing.mu.Lock()
		restarted, since := ing.restarted, time.Since(ing.lastRestart)
		ing.mu.Unlock()
		if !restarted || m.c.ingesterReady(context.Background(), ing.host) != nil {
			continue
		}
		ing.mu.Lock()
		observed := ing.restarted
		ing.restarted = false
		ing.mu.Unlock()
		if !observed {
			// Another worker noted it.
			continue
		}
		log.Printf("ready: %s, %s after its restart", ing.host, since.Round(time.Second))
		assert.Reachable("an ingester was ready again after a restart", map[string]any{"host": ing.host, "after_s": since.Seconds()})
	}
}

// RuleEventually rarely ends the timeline with an eventually.
func (m *machine) RuleEventually(tc hegel.TestCase) {
	m.waitIfEventually()
	if !m.eventuallyOn || !hegel.Draw(tc, hegel.WeightedBooleans(0.0005)) {
		skip()
		return
	}
	m.eventually()
}

// eventually stops faults for good, waits for every ingester to serve again, then restarts each
// once more and waits for it, so that every timeline that gets here ends with a replay of
// everything before it. It exits the driver.
func (m *machine) eventually() {
	if !m.eventuallyMu.TryLock() {
		return
	}
	m.inEventually.Store(true)
	log.Printf("eventually: stopping faults")
	if stop := os.Getenv("ANTITHESIS_STOP_FAULTS"); stop != "" {
		if out, err := exec.Command(stop, "3600").CombinedOutput(); err != nil {
			log.Printf("eventually: %s failed: %v: %s", stop, err, out)
		}
	}

	ctx := context.Background()
	waitReady := func(host string) (time.Duration, bool) {
		start := time.Now()
		for time.Since(start) < 10*time.Minute {
			if m.c.ingesterReady(ctx, host) == nil {
				return time.Since(start), true
			}
			time.Sleep(time.Second)
		}
		return time.Since(start), false
	}

	recovered := true
	details := map[string]any{}
	for _, ing := range m.ings {
		d, ok := waitReady(ing.host)
		details[ing.host+"_ready_after_faults_s"] = d.Seconds()
		recovered = recovered && ok
	}
	if recovered {
		for _, ing := range m.ings {
			if err := m.c.restart(ctx, ing.host, "KILL"); err != nil {
				log.Printf("eventually: restart of %s failed: %v", ing.host, err)
				recovered = false
				continue
			}
			// Let the supervisor see the exit before waiting for readiness.
			time.Sleep(2 * time.Second)
			d, ok := waitReady(ing.host)
			details[ing.host+"_ready_after_restart_s"] = d.Seconds()
			recovered = recovered && ok
		}
	}
	log.Printf("eventually: asserting recovery: %v", details)
	assert.Always(recovered, "ingesters serve again after faults stop and a final restart", details)
	log.Printf("eventually: ending the timeline")
	os.Exit(0)
}
