// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2" //#nosec G404 -- Synthetic data and reads, reproducible from a seed: no need for a CSPRNG -- nosemgrep: math-random-used
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"go.uber.org/atomic"
)

// driver sends the bench's reads to every ingester and compares their answers with A's.
type driver struct {
	gen        *queryGen
	feed       *feed
	ingesters  []*ingesterProcess
	slots      chan struct{}
	timeout    time.Duration
	retryDelay time.Duration
	// Rechecking differences during another isolated case would contaminate its profile.
	retryGate chan struct{}
	retries   int
	// The share of reads whose responses are compared.
	compareFraction float64
	itemLimit       int
	// Offsets of reads are this old, so that the ingesters already consumed them and reads don't wait.
	offsetAge time.Duration

	measuring atomic.Bool
	// Reads slower than slowRead, written as they end.
	slowLog  io.Writer
	slowMu   sync.Mutex
	slowest  []SlowRead
	recorder *recorder
	mu       sync.Mutex
	stats    map[string]*apiStats
	examples []string
	pending  sync.WaitGroup
}

type apiStats struct {
	sent, dropped, compared, match, matchAfterRetry, mismatch, tooLarge int
	// Per ingester: its errors and persistent comparison failures.
	errors      []int
	mismatchOf  []int
	firstErrors []string
	latencies   [][]time.Duration
	items       int64
	itemReads   int
	// The slowest reads of the window on each ingester, slowest first.
	slowest [][]timedRead
}

func newAPIStats(n int) *apiStats {
	return &apiStats{errors: make([]int, n), mismatchOf: make([]int, n), firstErrors: make([]string, n), latencies: make([][]time.Duration, n), slowest: make([][]timedRead, n)}
}

type timedRead struct {
	took    []time.Duration
	request string
}

// slowestKept is how many of each API's slowest reads on each ingester the report has.
const slowestKept = 10

// keepSlowest keeps the read among the slowest on ingester i.
func (s *apiStats) keepSlowest(i int, took []time.Duration, req *request) {
	kept := s.slowest[i]
	if len(kept) == slowestKept && kept[len(kept)-1].took[i] >= took[i] {
		return
	}
	position := sort.Search(len(kept), func(j int) bool { return kept[j].took[i] < took[i] })
	kept = slices.Insert(kept, position, timedRead{took: took, request: req.String()})
	s.slowest[i] = kept[:min(len(kept), slowestKept)]
}

func newDriver(gen *queryGen, f *feed, ingesters []*ingesterProcess, concurrency int, retryDelay time.Duration) *driver {
	return &driver{
		gen: gen, feed: f, ingesters: ingesters, slots: make(chan struct{}, concurrency), timeout: time.Minute,
		retryDelay: retryDelay, retries: 2, offsetAge: 2 * time.Second, stats: map[string]*apiStats{}, compareFraction: 1, itemLimit: maxItems,
	}
}

// slowRead is how long a read takes before the bench logs it, with its request, to find what an ingester struggles with.
const slowRead = 5 * time.Second

func (d *driver) logSlow(ingester string, took time.Duration, err error, req *request) {
	d.slowMu.Lock()
	defer d.slowMu.Unlock()
	line := fmt.Sprintf("%s slow read on %s: %s err=%v %s\n", time.Now().UTC().Format(time.TimeOnly), ingester, took.Round(time.Millisecond), err, req)
	if d.slowLog != nil {
		_, _ = io.WriteString(d.slowLog, line)
	}
	// The slowest reads, for the report.
	errText := ""
	if err != nil {
		errText = err.Error()
	}
	d.slowest = append(d.slowest, SlowRead{At: time.Now().Unix(), Ingester: ingester, Ms: float64(took.Microseconds()) / 1000, Error: errText, Request: req.String()})
	sort.Slice(d.slowest, func(a, b int) bool { return d.slowest[a].Ms > d.slowest[b].Ms })
	d.slowest = d.slowest[:min(len(d.slowest), 200)]
	log.Print(strings.TrimSpace(line[:min(len(line), 2000)]))
}

func (d *driver) statsOf(api string) *apiStats {
	s, ok := d.stats[api]
	if !ok {
		s = newAPIStats(len(d.ingesters))
		d.stats[api] = s
	}
	return s
}

// run sends each RPC's reads at its rate, as Poisson arrivals, until ctx is done. Their retries wait on retries
// instead, so that the differences found last still get theirs once reads stop.
func (d *driver) run(ctx, retries context.Context, rates map[string]float64, seed uint64) {
	var wg sync.WaitGroup
	rpcs := make([]string, 0, len(rates))
	for rpc := range rates {
		rpcs = append(rpcs, rpc)
	}
	sort.Strings(rpcs)
	for i, rpc := range rpcs {
		rate := rates[rpc]
		if rate <= 0 {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(seed, uint64(i)))
			next := time.Now()
			for {
				next = next.Add(time.Duration(r.ExpFloat64() / rate * float64(time.Second)))
				if wait := time.Until(next); wait > 0 {
					select {
					case <-ctx.Done():
						return
					case <-time.After(wait):
					}
				} else if ctx.Err() != nil {
					return
				}
				// Shapes that read only what's older than the ingesters' data go elsewhere: draw another.
				var req *request
				for range 20 {
					if req = d.gen.next(r, rpc); req != nil {
						break
					}
				}
				if req == nil {
					continue
				}
				select {
				case d.slots <- struct{}{}:
				default:
					// The bench can't send this many reads at once: they would queue and measure the queue.
					d.mu.Lock()
					d.statsOf(rpc).dropped++
					d.mu.Unlock()
					continue
				}
				d.pending.Add(1)
				go func() {
					defer d.pending.Done()
					defer func() { <-d.slots }()
					d.compare(retries, req, nil, 0)
				}()
			}
		}()
	}
	wg.Wait()
}

// An overflow has a direction just like an item difference, but no item hash.
type responseDiff struct {
	invalid      string
	items        map[uint64]int
	oversized    rune
	inconclusive bool
}

func (d responseDiff) differs() bool {
	return d.invalid != "" || d.oversized != 0 || len(d.items) > 0
}

// compare reads the request from every ingester, and compares each one's answer with A's. A retry only keeps the
// differences that were there before, and differ the same way, of before's ingesters.
func (d *driver) compare(ctx context.Context, req *request, before []responseDiff, attempt int) {
	// Every read is sent and timed; only some are compared, whose normalizing takes the bench more CPU than the reads
	// take the ingesters.
	comparing := attempt > 0 || rand.Float64() < d.compareFraction
	shared := req.reference != nil && attempt == 0
	// Refresh after late arrivals. Never replace the reference shared by concurrent retries.
	if comparing && (attempt > 0 || req.reference == nil) {
		ref, err := d.limitReference(ctx, req)
		if err != nil {
			d.mu.Lock()
			s := d.statsOf(req.api)
			if errors.Is(err, errTooLarge) {
				s.tooLarge++
			} else {
				s.errors[0]++
				if s.firstErrors[0] == "" {
					s.firstErrors[0] = "unlimited reference: " + err.Error()
				}
			}
			d.mu.Unlock()
			return
		}
		if ref != nil {
			copyReq := *req
			copyReq.reference = ref
			req = &copyReq
		}
	}
	offset := d.feed.offsetProducedBefore(d.offsetAge)
	n := len(d.ingesters)
	results := make([][]uint64, n)
	oversized := make([]bool, n)
	errs := make([]error, n)
	latencies := make([]time.Duration, n)
	var wg sync.WaitGroup
	for i, ing := range d.ingesters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			readCtx, cancel := context.WithTimeout(readContext(context.Background(), req.tenant, offset), d.timeout)
			defer cancel()
			start := time.Now()
			var responses []any
			responses, errs[i] = fetch(readCtx, ing.client, req)
			latencies[i] = time.Since(start)
			if latencies[i] > slowRead {
				d.logSlow(ing.name, latencies[i], errs[i], req)
			}
			if errs[i] == nil && comparing {
				results[i], errs[i] = normalize(req, responses, nil, d.itemLimit)
				if errors.Is(errs[i], errTooLarge) {
					// The RPC succeeded, so its latency still belongs in the report.
					oversized[i], errs[i] = true, nil
				}
			}
		}()
	}
	wg.Wait()
	measuring := d.measuring.Load()
	if attempt == 0 && d.recorder != nil {
		d.recorder.read(req.api, latencies, errs)
	}
	d.mu.Lock()
	s := d.statsOf(req.api)
	if attempt == 0 {
		s.sent++
		if slices.Contains(oversized, true) {
			s.tooLarge++
		}
		for i := range errs {
			if errs[i] != nil {
				s.errors[i]++
				if s.firstErrors[i] == "" {
					s.firstErrors[i] = errs[i].Error()
				}
			}
			if measuring && errs[i] == nil {
				s.latencies[i] = append(s.latencies[i], latencies[i])
				s.keepSlowest(i, latencies, req)
			}
		}
	}
	d.mu.Unlock()
	if !comparing || slices.ContainsFunc(errs, func(err error) bool { return err != nil }) {
		return
	}
	// When every response exceeds the limit there's no evidence of a match or a difference.
	if !slices.Contains(oversized, false) {
		return
	}
	diffs := make([]responseDiff, n)
	unseen := false
	for i := range n {
		if i == 0 && req.reference == nil {
			continue
		}
		if before != nil && !before[i].differs() {
			diffs[i].inconclusive = before[i].inconclusive
			continue
		}
		var diff responseDiff
		switch {
		case req.reference != nil:
			if oversized[i] {
				diff.inconclusive = true
			} else {
				diff = req.reference.check(results[i])
				if len(diff.items) > 0 {
					if shared {
						unseen = true
					} else {
						diff.invalid = "returned an item outside A's unlimited response"
					}
				}
				// Below the cap the two ingesters must return the same complete set.
				short := int64(min(len(results[0]), len(results[i]))) < req.reference.limit
				if i > 0 && short && !oversized[0] && diff.invalid == "" && diffs[0].invalid == "" && !slices.Equal(results[0], results[i]) {
					diff.invalid = "differed from A before reaching the limit"
				}
			}
		case oversized[0] && oversized[i]:
			diffs[i].inconclusive = true
			continue
		case oversized[0]:
			diff.oversized = 'A'
		case oversized[i]:
			diff.oversized = 'A' + rune(i)
		default:
			diff.items = difference(results[0], results[i])
		}
		if before != nil {
			if diff.oversized != before[i].oversized && diff.differs() {
				// A different kind of failure cannot confirm or clear the original difference.
				diffs[i].inconclusive = true
				continue
			}
			for item, sign := range diff.items {
				if before[i].items[item] != sign {
					delete(diff.items, item)
				}
			}
		}
		diffs[i] = diff
	}
	count := len(results[0])
	if oversized[0] {
		count = -1
	}
	if unseen {
		req.reference.pending = append(req.reference.pending, pendingSubset{diffs: diffs, count: count})
		return
	}
	d.recordComparison(ctx, req, diffs, attempt, count)
}

func (d *driver) recordComparison(ctx context.Context, req *request, diffs []responseDiff, attempt, count int) {
	differs := slices.ContainsFunc(diffs, responseDiff.differs)
	if !differs && slices.ContainsFunc(diffs, func(diff responseDiff) bool { return diff.inconclusive }) {
		return
	}
	d.mu.Lock()
	s := d.statsOf(req.api)
	if attempt == 0 {
		s.compared++
		if count >= 0 {
			s.items += int64(count)
			s.itemReads++
		}
	}
	switch {
	case !differs && attempt == 0:
		s.match++
	case !differs:
		s.matchAfterRetry++
		if d.recorder != nil {
			d.recorder.outcome(req.api, false)
		}
	case attempt < d.retries:
		d.mu.Unlock()
		// Late samples and the active series' updates settle within the delay; what still differs after is a bug.
		d.pending.Add(1)
		go func() {
			defer d.pending.Done()
			select {
			case <-time.After(d.retryDelay):
			case <-ctx.Done():
				return
			}
			if d.retryGate != nil {
				select {
				case <-d.retryGate:
				case <-ctx.Done():
					return
				}
				select {
				case d.slots <- struct{}{}:
					defer func() { <-d.slots }()
				case <-ctx.Done():
					return
				}
			}
			d.compare(ctx, req, diffs, attempt+1)
		}()
		return
	default:
		s.mismatch++
		for i, diff := range diffs {
			if diff.differs() {
				s.mismatchOf[i]++
			}
		}
		if d.recorder != nil {
			d.recorder.outcome(req.api, true)
		}
		if len(d.examples) < 50 {
			d.mu.Unlock()
			example := d.describeMismatch(req, diffs)
			d.mu.Lock()
			d.examples = append(d.examples, example)
		}
	}
	d.mu.Unlock()
}

// describeMismatch reads the request once more for what the differing hashes are, of each ingester that differs from A.
func (d *driver) describeMismatch(req *request, diffs []responseDiff) string {
	explain := make([]map[uint64]string, len(d.ingesters))
	for i, ing := range d.ingesters {
		explain[i] = map[uint64]string{}
		for _, diff := range diffs {
			for h := range diff.items {
				explain[i][h] = ""
			}
		}
		if len(explain[i]) == 0 {
			continue
		}
		ctx, cancel := context.WithTimeout(readContext(context.Background(), req.tenant, -1), d.timeout)
		_, _ = read(ctx, ing.client, req, explain[i])
		cancel()
	}
	var b strings.Builder
	b.WriteString(req.String())
	for i, diff := range diffs {
		if diff.invalid != "" {
			fmt.Fprintf(&b, "\n  %c: %s", 'A'+rune(i), diff.invalid)
			continue
		}
		if diff.oversized != 0 {
			fmt.Fprintf(&b, "\n  A vs %c: only %c exceeded the comparison limit of %d items", 'A'+rune(i), diff.oversized, d.itemLimit)
			continue
		}
		if len(diff.items) == 0 {
			continue
		}
		var onlyA, onlyOther []string
		for h, sign := range diff.items {
			item := explain[0][h] + explain[i][h]
			if item == "" {
				item = fmt.Sprintf("(gone since: %x)", h)
			}
			if sign > 0 {
				onlyA = append(onlyA, item)
			} else {
				onlyOther = append(onlyOther, item)
			}
		}
		sort.Strings(onlyA)
		sort.Strings(onlyOther)
		letter := 'A' + rune(i)
		fmt.Fprintf(&b, "\n  only in A, not %c (%d): %s\n  only in %c (%d): %s", letter, len(onlyA), strings.Join(onlyA[:min(5, len(onlyA))], " | "),
			letter, len(onlyOther), strings.Join(onlyOther[:min(5, len(onlyOther))], " | "))
	}
	return b.String()
}

func (d *driver) resetLatencies() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, s := range d.stats {
		s.latencies = make([][]time.Duration, len(d.ingesters))
		s.slowest = make([][]timedRead, len(d.ingesters))
	}
}

// SlowRead is a read that took over slowRead on an ingester.
type SlowRead struct {
	At       int64   `json:"t"`
	Ingester string  `json:"ingester"`
	Ms       float64 `json:"ms"`
	Error    string  `json:"error,omitempty"`
	Request  string  `json:"request"`
}

func (d *driver) slowReads() []SlowRead {
	d.slowMu.Lock()
	defer d.slowMu.Unlock()
	return append([]SlowRead(nil), d.slowest...)
}
